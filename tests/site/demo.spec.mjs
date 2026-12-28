import { readFileSync } from "node:fs";
import AxeBuilder from "@axe-core/playwright";
import { expect, test as base } from "@playwright/test";

const LABELS = ["Recorded AI answer", "Rule-based, no AI", "Simulated agent", "Live AI answer"];
const read = (path) => JSON.parse(readFileSync(new URL(`../../${path}`, import.meta.url)));
const number = (value) => value.toLocaleString("en-US");

// Every test fails on a console error, a crash or a request to another host
const test = base.extend({
  allowed: [[], { option: true }],
  page: async ({ page, allowed }, use) => {
    const problems = [];
    page.on("console", (m) => m.type() === "error" && !allowed.some((a) => a.test(m.text())) && problems.push(m.text()));
    page.on("pageerror", (error) => problems.push(String(error)));
    page.on("request", (r) => /^(data|blob):/.test(r.url()) || new URL(r.url()).host === "127.0.0.1:8123" || problems.push(r.url()));
    await use(page);
    expect(problems).toEqual([]);
  },
});

const live = (page) => expect(page.locator("html")).toHaveAttribute("data-engine", "live", { timeout: 60_000 });
const end = (page) => expect(page.locator("#verdict")).not.toBeEmpty({ timeout: 30_000 });
const wrongRows = (page, lane) => page.locator(`#lane-${lane} dd`).first();
const noSidewaysScroll = async (page) =>
  expect(await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)).toBeLessThanOrEqual(0);

test("the page works before the engine is ready", async ({ page }) => {
  await page.route("**/engine/**", async () => {}); // never answers
  await page.goto("/");
  await expect(page.getByRole("heading", { level: 1 })).toBeVisible();
  await expect(page.getByLabel("What goes wrong")).toBeVisible();
  await expect(page.locator("#lane-0 .state")).toHaveText("Testing the repair");
  await expect(page.locator("#source")).toContainText("Recorded run");
  const before = await page.locator("#batch").inputValue();
  await expect(page.locator("#batch")).not.toHaveValue(before);
  await noSidewaysScroll(page);
});

test("the default run ends with a person, inside the budget, with the numbers of the trace", async ({ page }) => {
  await page.goto("/");
  await live(page);
  await page.getByRole("button", { name: "Break the pipeline" }).click();
  await expect(page.locator("#source")).toContainText("Live run in your browser");
  await end(page);
  const trace = read("site/traces/cents-dial.json");
  for (const [i, policy] of ["harm_budget", "copy_test"].entries()) {
    const { totals } = trace.lanes.find((lane) => lane.policy === policy);
    const wrong = totals.wrong_in_trial + totals.wrong_after;
    await expect(wrongRows(page, i)).toHaveText(number(wrong));
    await expect(page.locator(`#lane-${i} dd`).nth(1)).toHaveText(number(totals.held));
    if (i === 0) expect(wrong).toBeLessThanOrEqual(100);
    const paths = await page.locator(`#lane-${i} .cross`).evaluateAll((all) => all.map((p) => p.getAttribute("d")));
    expect(paths.join("").match(/M/g)?.length).toBe(wrong);
  }
  await expect(page.locator("#lane-0 .state")).toHaveText("Waiting for a person");
  await noSidewaysScroll(page);
});

test("every decision carries one of the four labels", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("/");
  await live(page);
  for (const [choice, label] of [["wrong on purpose", LABELS[2]], ["recorded answers", LABELS[0]]]) {
    await page.getByLabel(choice).check();
    await expect(page.locator("#agent-label")).toHaveText(label);
    await expect(page.locator("#again")).toBeEnabled({ enabled: label === LABELS[2] });
    await page.getByRole("button", { name: "Break the pipeline" }).click();
    await expect(page.locator("#log-0 .proposal .tag").first()).toHaveText(label);
    const decisions = page.locator(".log li:not(.world, .sensor, .replayed, .escalated)");
    const tags = await decisions.evaluateAll((all) => all.map((li) => li.querySelector(".tag")?.textContent));
    expect(tags.length).toBeGreaterThan(4);
    expect(new Set(tags)).toEqual(new Set([label]));
  }
});

test("a second press replaces the first run", async ({ page }) => {
  await page.goto("/");
  await live(page);
  const go = page.getByRole("button", { name: "Break the pipeline" });
  await go.click();
  await page.getByLabel("What goes wrong").selectOption("amount_renamed");
  await go.click();
  await expect(page.locator("#log-0")).toContainText("renames amount to total_amount");
  await end(page);
  const log = await page.locator("#log-0").innerText();
  expect(log).not.toContain("in cents");
  expect(log.match(/The producer breaks the data/g)).toHaveLength(1);
  await expect(page.locator("#source")).toContainText("a column gets a new name");
});

test("a run that was waiting for the engine never replaces a newer one", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  // A stand-in for the engine: it gets ready when the test says so, and answers with this run
  await page.addInitScript((trace) => {
    window.Worker = class {
      constructor() {
        window.engineIsReady = () => this.onmessage({ data: { ready: true } });
      }
      postMessage({ id }) {
        const lanes = trace.lanes.filter((l) => ["harm_budget", "copy_test"].includes(l.policy)).reverse();
        this.onmessage({ data: { id, answer: JSON.stringify({ ...trace, lanes }) } });
        window.engineAnswered = true;
      }
    };
  }, read("site/traces/cents-dial.json"));
  await page.goto("/");
  const go = page.getByRole("button", { name: "Break the pipeline" });
  await page.getByLabel("undoes its change").check();
  await go.click();
  await expect(page.locator("#engine")).toContainText("needs the live engine");
  await page.getByLabel("undoes its change").uncheck();
  await page.getByLabel("What goes wrong").selectOption("amount_renamed");
  await go.click();
  await expect(page.locator("#source")).toContainText("a column gets a new name");
  await page.evaluate(() => window.engineIsReady());
  await page.waitForFunction(() => window.engineAnswered); // the first request is back
  await page.waitForTimeout(200);
  await expect(page.locator("#source")).toContainText("a column gets a new name");
  await expect(page.locator("#log-0")).toContainText("renames amount to total_amount");
  await expect(page.locator("#log-0")).not.toContainText("in cents");
});

test("the log never tells the story of an earlier run", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("/");
  await live(page);
  await page.getByLabel("What goes wrong").selectOption("clock_shift");
  await page.evaluate(() => {
    document.getElementById("go").click();
    const batch = document.getElementById("batch"); // moved while the new run is computed
    batch.value = 59;
    batch.dispatchEvent(new Event("input"));
  });
  await expect(page.locator("#source")).toContainText("the clock is five hours ahead");
  await expect(page.locator("#log-0")).toContainText("changes its time zone");
  await expect(page.locator("#log-0")).not.toContainText("in cents");
});

test("the shop undoing its change breaks the budget, and the page says so", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("/");
  await live(page);
  await page.getByLabel("recorded answers").check();
  await page.getByLabel("undoes its change").check();
  await page.getByRole("button", { name: "Break the pipeline" }).click();
  await expect(page.locator("#log-0")).toContainText("the harm budget doesn't cover this");
  const wrong = Number((await wrongRows(page, 0).innerText()).replace(",", ""));
  expect(wrong).toBeGreaterThan(100);
});

test("other rows and another policy", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("/");
  await live(page);
  await page.locator("#policy").selectOption("strict_test");
  await expect(page.locator("#verdict")).toContainText("One strict test on a copy");
  const first = await page.locator("#log-0").innerText();
  await page.getByRole("button", { name: "Again with other rows" }).click();
  await expect(page.locator("#log-0")).not.toHaveText(first, { useInnerText: true });
});

test.describe("without the engine", () => {
  test.use({ allowed: [/ERR_FAILED|Failed to load resource/] });
  test("a recorded run plays and the page says why", async ({ page }) => {
    await page.route("**/engine/**", (route) => route.abort());
    await page.goto("/");
    await expect(page.locator("#engine")).toContainText("The live engine couldn't load, so this is a recorded run.");
    await page.getByLabel("What goes wrong").selectOption("duplicates");
    await page.getByLabel("How often it is wrong").fill("50");
    await page.getByRole("button", { name: "Break the pipeline" }).click();
    await expect(page.locator("#log-0")).toContainText("sent a second time");
    await expect(page.locator("#source")).toContainText("Recorded run");
    await expect(page.locator("#engine")).toContainText("not your settings");
    await end(page);
  });
});

test("the keyboard is enough", async ({ page }) => {
  await page.goto("/");
  await live(page);
  const tabTo = async (id) => {
    for (let i = 0; i < 20; i += 1) {
      await page.keyboard.press("Tab");
      if ((await page.evaluate(() => document.activeElement.id)) === id) return;
    }
    throw new Error(`Tab never reaches ${id}`);
  };
  await tabTo("fault");
  await page.keyboard.press("ArrowDown");
  const fault = await page.locator("#fault").inputValue();
  expect(fault).not.toBe("cents");
  await tabTo("dial");
  await page.keyboard.press("ArrowLeft");
  await expect(page.locator("#dial-value")).toHaveText("90%");
  await tabTo("go");
  await page.keyboard.press("Enter");
  await expect(page.locator("#source")).toContainText("wrong in 90%");
});

test("reduced motion shows the end at once", async ({ page }) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.goto("/");
  await expect(page.locator("#clock")).toHaveText("Batch 60 of 60");
  await expect(page.locator("#verdict")).not.toBeEmpty();
});

test("the benchmark on the page is the committed benchmark", async ({ page }) => {
  await page.goto("/");
  const data = read("results/benchmark.json");
  for (const kinds of ["mixed", "subtle"]) {
    await page.locator("#kinds").selectOption(kinds);
    for (const metric of ["mean_wrong", "max_wrong", "rows_held"]) {
      await page.locator("#metric").selectOption(metric);
      const cells = page.locator("#chart tbody td");
      await expect(cells).toHaveCount(36);
      const shown = await cells.evaluateAll((all) => all.map((c) => [Number(c.dataset.value), c.innerText.trim()]));
      const names = await page.locator("#policy option").evaluateAll((all) => all.map((o) => o.value));
      const expected = ["harm_budget", ...names].flatMap((p) => data[kinds].filter((r) => r.policy === p).map((r) => r[metric]));
      expect(shown.map(([value]) => value)).toEqual(expected);
      for (const [value, text] of shown) expect(Math.abs(Number(text.replaceAll(",", "")) - value)).toBeLessThanOrEqual(0.5);
    }
  }
  const losing = readFileSync(new URL("../../results/README.md", import.meta.url), "utf8")
    .split("## What speaks against the harm budget")[1].split("\n## ")[0]
    .split("\n").filter((line) => line.startsWith("- ")).map((line) => line.slice(2));
  expect(losing.length).toBeGreaterThan(5);
  expect(await page.locator("#losing li").allInnerTexts()).toEqual(losing);
});

test("the replay loop swings past its limit", async ({ page }) => {
  await page.goto("/");
  await expect(page.locator("#ring-text")).toContainText("settles");
  await page.locator("#gain").fill("0.6");
  await expect(page.locator("#ring-text")).toContainText("Past the limit");
});

for (const colorScheme of ["light", "dark"]) {
  test(`accessibility and picture, ${colorScheme}`, async ({ page }, info) => {
    await page.emulateMedia({ reducedMotion: "reduce", colorScheme });
    await page.goto("/");
    await live(page);
    await expect(page.locator("#chart tbody td")).toHaveCount(36);
    const { violations } = await new AxeBuilder({ page }).analyze();
    expect(violations.map((v) => `${v.id}: ${v.nodes[0].target}`)).toEqual([]);
    const small = await page.locator("button, select, summary, input[type=range], .choice").evaluateAll((all) =>
      all.filter((e) => e.checkVisibility() && e.getBoundingClientRect().height < 43.9).map((e) => e.id || e.className));
    expect(small).toEqual([]);
    await noSidewaysScroll(page);
    await page.screenshot({ path: `test-results/pictures/${info.project.name}-${colorScheme}.png`, fullPage: true });
  });
}
