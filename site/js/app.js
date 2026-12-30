import { crosses, make, number, policyTable, ringChart, stream } from "./charts.js";
import { board } from "./case.js";
import * as engine from "./engine.js";
import { outcome, yourTurn } from "./handoff.js";
import { play, stop } from "./player.js";

const LABEL = { dial: "Simulated agent", recorded: "Recorded AI answer" };
const BLOCKED = "The live engine couldn't load, so this is a recorded run.";
const START = 5;
const STORIES = {
  works: { fault: "pesos_old_accounts", agent: "recorded" },
  wrong: { fault: "cents", agent: "dial" },
  call: { fault: "most_missing", agent: "recorded" },
};
const HARM = { value: "harm_budget", text: "Harm budget" };
const $ = (id) => document.getElementById(id);
const calm = matchMedia("(prefers-reduced-motion: reduce)");

let engineState = "loading";
let seed = "demo";
let newest = 0;
let shown = null; // the run on the page: { answer, lanes, views, k, ... }
let turn = null; // tells "Your turn" that the engine is ready

const traces = new Map();
function recorded(name) {
  if (!traces.has(name)) {
    const file = fetch(`traces/${name}.json`).then((answer) => answer.json());
    file.catch(() => traces.delete(name));
    traces.set(name, file);
  }
  return traces.get(name);
}

// ---- getting a run ----

function asked() {
  const agent = document.querySelector("input[name=agent]:checked").value;
  return {
    fault: $("fault").value,
    proposer: agent,
    error: Number($("dial").value) / 100,
    policy: $("policy").value,
    revert: $("revert").checked,
    memory: agent === "recorded" ? $("memory").value : "none",
  };
}

function requestFor(want) {
  const request = { op: "run", fault: want.fault, proposer: want.proposer, policies: ["harm_budget", want.policy], seed };
  if (want.proposer === "dial") request.error = want.error;
  if (want.revert) request.revert_at = START + 10;
  if (want.memory !== "none") request.memory = want.memory;
  return request;
}

async function compute(request) {
  const answer = await engine.run(request);
  if (answer.error) throw new Error(answer.error);
  return { ...answer, request };
}

async function fetchRun(want) {
  const name = `${want.fault}-${want.proposer}`;
  const usual = !want.revert && want.memory === "none" && (want.proposer === "recorded" || (want.error === 1 && seed === "demo"));
  const request = requestFor(want);
  if (engineState === "loading" && !usual) {
    say("This run needs the live engine. It starts as soon as the engine has loaded.");
    await engine.ready;
  }
  if (engineState !== "live") {
    const answer = await recorded(name);
    const lanes = ["harm_budget", want.policy].map((p) => answer.lanes.find((lane) => lane.policy === p));
    return { ...answer, lanes, request, recorded: true, asExpected: usual };
  }
  say("Computing the run…");
  return compute(request);
}

async function start() {
  const mine = ++newest;
  stop();
  $("go").setAttribute("aria-busy", "true");
  try {
    const answer = await fetchRun(asked());
    if (mine !== newest) return;
    show(answer);
  } catch (problem) {
    if (mine === newest) say(`This run didn't work: ${problem.message}`);
  } finally {
    if (mine === newest) $("go").removeAttribute("aria-busy");
  }
}

function say(text) {
  $("engine").textContent = text;
}

// ---- showing a run ----

const sum = (list, k) => list.slice(0, k + 1).reduce((a, b) => a + b, 0);

function state(steps, k) {
  if (k < START) return "Everything is normal";
  return {
    healthy: "All rows flow",
    trial: "Testing the repair",
    replaying: "Repair accepted. Held rows go out",
    escalated: "Waiting for a person",
    asking: "Looking into it",
  }[steps.state[k]];
}

function counter(name) {
  const value = make("dd");
  return { value, row: make("div", {}, make("dt", {}, name), value) };
}

// A person who picks a repair signs for a second budget, and its crosses are counted anew
function budgetView(steps, budget, from, to) {
  const before = from ? sum(steps.wrong, from - 1) : 0;
  const { box, show } = crosses(sum(steps.wrong, to) - before, budget);
  return { box, show: (k, assumed) => show(Math.max(0, sum(steps.wrong, Math.min(k, to)) - before), assumed) };
}

function laneView(root, lane, budget, planned, most, batches) {
  const flow = stream(lane.steps, most, batches);
  const last = lane.steps.k.length - 1;
  const second = lane.budgets > 1 ? lane.entries.find((e) => e.kind === "decision").data.k : null;
  const budgets = second === null
    ? [budgetView(lane.steps, budget, 0, last)]
    : [budgetView(lane.steps, budget, 0, second - 1), budgetView(lane.steps, budget, second, last)];
  const title = make("p", { class: "blocks-title" });
  const status = make("p", { class: "state" });
  const facts = [counter("Wrong rows let through"), counter("Rows held back"), counter("Batches until all rows flowed")];
  const readout = make("p", { class: "hint readout" });
  const guess = make("p", { class: "hint guess" });
  const ours = lane.policy === "harm_budget";
  root.replaceChildren(
    status,
    make("dl", {}, ...facts.map((f) => f.row)),
    title,
    make("div", { class: "budgets" }, ...budgets.map((b) => b.box)),
    guess,
    make("p", { class: "side above", "aria-hidden": "true" }, "Held back"),
    flow.svg,
    make("p", { class: "side below", "aria-hidden": "true" }, "Let through"),
    readout,
  );
  return (now, ended) => {
    const { steps, totals } = lane;
    const k = Math.min(now, last); // after a person's decision, only one of the runs goes on
    const [held, out, bad, late] = [steps.held[k], steps.released[k], steps.wrong[k], steps.replayed[k]];
    const count = sum(steps.wrong, k);
    const current = second !== null && k >= second ? 1 : 0;
    title.textContent = current
      ? `Second budget of ${budget}, signed for by a person. Each cross is one wrong row since then.`
      : `Each cross is one wrong row that got out. The outlined block is the budget of ${budget}.`;
    status.textContent = state(steps, k);
    root.parentElement.dataset.state = k < START ? "normal" : steps.state[k];
    flow.show(k);
    const room = steps.room[k];
    const assumed = ours && room !== null ? Math.round(planned - room) : 0;
    budgets.forEach((b, i) => {
      b.box.hidden = i !== current;
      if (i === current) b.show(k, assumed);
    });
    facts[0].value.textContent = number(count);
    facts[1].value.textContent = number(sum(steps.held, k));
    const full = totals.batches_to_full;
    facts[2].value.textContent = k < START ? "0" : full !== null && k >= START + full ? number(full) : ended ? "never" : "not yet";
    if (now > last) readout.textContent = `This run ended in batch ${last + 1}. Only the one with a decision goes on.`;
    else readout.textContent = `This batch: ${number(held)} held, ${number(out)} let through` +
      `${late ? `, ${number(late)} held rows sent later` : ""}, ${number(bad)} wrong.`;
    guess.textContent = !ours
      ? "This way of working has no budget."
      : room === null
        ? "The controller never sees the crosses. It only sees the checks."
        : `The controller never sees the crosses. From its checks it must reckon with up to ${assumed} (shaded). It stops at ${planned}.`;
  };
}

function show(answer, from = 0, before = null) {
  const { lanes, budget } = answer;
  const batches = Math.max(...lanes.map((l) => l.steps.k.length));
  const most = Math.max(500, ...lanes.flatMap((l) => l.steps.k.map((_, i) => l.steps.released[i] + l.steps.replayed[i])));
  const views = lanes.map((lane, i) => laneView($(`lane-${i}`).querySelector(".lane-body"), lane, budget, answer.planned, most, batches));
  shown = { id: newest, answer, lanes, views, k: 0, before, batches, onBoard: board($("case"), lanes[0]) };
  turn = null;
  $("turn").hidden = true;
  $("log-1-name").textContent = lanes[1].label;
  $("batch").max = batches - 1;
  $("source").textContent = `${answer.recorded ? "Recorded run" : "Live run in your browser"}: ${answer.fault.title.toLowerCase()}, ` +
    (answer.proposer === "dial" ? `agent wrong in ${Math.round(answer.error_rate * 100)}% of its proposals.` : "repair by the recorded AI.") +
    (answer.remembers.length ? ` It remembers one repair: ${answer.remembers[0]}.` : "");
  if (engineState === "failed") say(BLOCKED + (answer.asExpected === false ? " It uses an agent that is always wrong and a fault that stays, not your settings." : ""));
  else if (engineState === "live") say("The live engine is ready. Every run is computed in your browser.");
  resume(from);
}

// ---- your turn ----

function openTurn(k) {
  const lane = shown.lanes[0];
  const stuck = lane.entries.find((e) => e.kind === "escalated");
  const decided = lane.entries.some((e) => e.kind === "decision");
  const open = decided ? k === shown.batches - 1 : Boolean(stuck && k >= stuck.data.k);
  $("turn").hidden = !open;
  if (!open || shown.turnIsOpen) return;
  shown.turnIsOpen = true;
  if (decided) outcome($("turn"), lane, chooseAgain);
  else turn = yourTurn($("turn"), lane, { ready: engineState, decide });
}

async function decide(decision) {
  const { answer, id } = shown;
  const next = await compute({ ...answer.request, decision });
  if (id !== newest) return; // another run was started meanwhile
  const at = next.lanes[0].entries.find((e) => e.kind === "decision").data.k;
  newest += 1;
  show(next, at, answer);
  $("watch-title").scrollIntoView({ block: "start", behavior: calm.matches ? "auto" : "smooth" });
}

function chooseAgain() {
  newest += 1;
  show(shown.before, shown.before.lanes[0].steps.k.length - 1);
  $("turn-title").focus();
}

function resume(from) {
  $("play").textContent = "Pause";
  play(shown.lanes, { speed: calm.matches ? 0 : 140, onStep: render, from });
}

function render(k, ended) {
  shown.k = k;
  shown.views.forEach((view) => view(k, ended));
  $("batch").value = k;
  $("clock").textContent = `Batch ${k + 1} of ${shown.batches}`;
  $("batch").setAttribute("aria-valuetext", $("clock").textContent);
  shown.lanes.forEach((lane, i) => log($(`log-${i}`), lane.entries, k));
  example(shown.lanes[0].entries, k);
  shown.onBoard(k);
  openTurn(k);
  $("verdict").textContent = ended ? verdict() : "";
  if (ended) $("play").textContent = "Play again";
}

function verdict() {
  const [ours, other] = shown.lanes.map((lane) => ({ lane, wrong: lane.totals.wrong_in_trial + lane.totals.wrong_after }));
  const rows = (n) => `${number(n)} wrong ${n === 1 ? "row" : "rows"}`;
  if (ours.lane.policy === other.lane.policy) return `Harm budget: ${rows(ours.wrong)} let through.`;
  return `In this run the harm budget let ${rows(ours.wrong)} through and held ${number(ours.lane.totals.held)} back. ` +
    `“${other.lane.label}” let ${rows(other.wrong)} through and held ${number(other.lane.totals.held)} back.`;
}

function log(list, entries, k) {
  const visible = entries.filter((e) => e.data.k <= k);
  if (list.dataset.run === String(shown.id) && Number(list.dataset.count) === visible.length) return;
  list.dataset.run = shown.id;
  list.dataset.count = visible.length;
  list.replaceChildren(
    ...visible.map((e) => {
      const item = make("li", { class: e.kind }, make("span", { class: "when" }, `Batch ${e.data.k + 1}`), make("p", {}, e.text));
      if (e.label) item.append(make("span", { class: "tag" }, e.label));
      return item;
    }),
  );
  if (!visible.length) list.append(make("li", { class: "nothing" }, make("p", {}, "Nothing has happened yet.")));
}

function example(entries, k) {
  const past = entries.filter((e) => e.data.k <= k);
  const entry = past.findLast((e) => e.data.before);
  const box = $("example");
  const never = !entries.some((e) => e.data.before);
  box.classList.toggle("short", never);
  if (never) return box.replaceChildren(make("p", { class: "hint" }, "No repair was tried, so there is no repaired row to show."));
  if (!entry) return box.replaceChildren(make("p", { class: "hint" }, "As soon as a repair is tried, one of its rows appears here."));
  const proposal = past.slice(0, past.indexOf(entry)).findLast((e) => e.kind === "proposal");
  const { before, after } = entry.data;
  const text = (row, name) => (!row ? "held back" : !(name in row) ? "missing" : row[name] === null ? "empty" : String(row[name]).replace(/^(\d{4}-\d\d-\d\d)T(\d\d:\d\d).*/, "$1 $2"));
  const names = [...new Set([...Object.keys(before), ...Object.keys(after ?? {})])].filter((n) => n !== "event_id");
  const lines = names.map((name) => {
    const [a, b] = [text(before, name), text(after, name)];
    return make("tr", { class: a === b ? "" : "changed" }, make("th", { scope: "row" }, name.replaceAll("_", " ")), make("td", {}, a), make("td", {}, b));
  });
  const heads = ["Column", "As it arrived", "After the repair"].map((t) => make("th", { scope: "col" }, t));
  box.replaceChildren(
    make("table", {},
      make("caption", {}, `One row under the harm budget. ${proposal.text}`),
      make("thead", {}, make("tr", {}, ...heads)),
      make("tbody", {}, ...lines)),
  );
}

// ---- controls ----

function describe() {
  const { proposer } = asked();
  $("agent-label").textContent = LABEL[proposer];
  $("dial-field").hidden = proposer !== "dial";
  const kinds = $("fault").selectedOptions[0].dataset.memory.split(" ").filter(Boolean);
  for (const option of $("memory").options) option.hidden = option.disabled = option.value !== "none" && !kinds.includes(option.value);
  if ($("memory").selectedOptions[0]?.disabled ?? true) $("memory").value = "none";
  $("memory-field").hidden = proposer !== "recorded" || !kinds.length;
  $("again").disabled = proposer !== "dial"; // a recorded answer belongs to one set of rows
  $("dial-value").textContent = proposer === "dial" ? `${$("dial").value}%` : "as recorded";
}

function story() {
  $("story").textContent = $("fault").selectedOptions[0].dataset.story;
}

$("controls").addEventListener("submit", (event) => {
  event.preventDefault();
  start();
  $("watch-title").scrollIntoView({ block: "start", behavior: calm.matches ? "auto" : "smooth" });
});
$("controls").addEventListener("input", () => {
  describe();
  mark(null);
});
$("fault").addEventListener("change", story);

const buttons = [...document.querySelectorAll("[data-start]")];
const mark = (name) => buttons.forEach((b) => b.setAttribute("aria-pressed", String(b.dataset.start === name)));
for (const button of buttons) {
  button.addEventListener("click", () => {
    const { fault, agent } = STORIES[button.dataset.start];
    $("fault").value = fault;
    document.querySelector(`input[name=agent][value=${agent}]`).checked = true;
    $("dial").value = 100;
    $("revert").checked = false;
    $("memory").value = "none";
    seed = "demo";
    describe();
    story();
    mark(button.dataset.start);
    start();
    $("watch-title").scrollIntoView({ block: "start", behavior: calm.matches ? "auto" : "smooth" });
  });
}
$("again").addEventListener("click", () => {
  seed = `demo-${Math.random().toString(36).slice(2, 8)}`;
  start();
});
$("policy").addEventListener("change", start);
$("batch").addEventListener("input", () => {
  if (!shown) return;
  stop();
  const k = Number($("batch").value);
  render(k, k === Number($("batch").max));
  if (k < Number($("batch").max)) $("play").textContent = "Play";
});
$("play").addEventListener("click", () => {
  if (!shown) return;
  if ($("play").textContent === "Pause") {
    stop();
    $("play").textContent = "Play";
  } else {
    resume($("play").textContent === "Play" ? shown.k : 0);
  }
});

async function results() {
  const data = await fetch("results/benchmark.json").then((answer) => answer.json());
  const draw = () => policyTable($("chart"), data[$("kinds").value], $("metric").value, [HARM, ...$("policy").options].map((o) => [o.value, o.text]));
  $("chart-controls").addEventListener("change", draw);
  draw();
}

async function rings() {
  const data = await fetch("results/ring.json").then((answer) => answer.json());
  const draw = () => {
    const gain = Number($("gain").value);
    const { limit, values } = data[gain.toFixed(2)];
    const percent = (share) => `${Math.round(share * 100)}%`;
    $("gain-value").textContent = percent(gain);
    const [low, high] = [Number($("gain").min), Number($("gain").max)];
    $("limit-mark").style.left = `${((limit - low) / (high - low)) * 100}%`;
    $("limit-mark").textContent = `Limit ${(limit * 100).toFixed(1)}%`;
    $("ring-text").textContent = gain > limit
      ? "Past the limit. Each swing is bigger than the one before, so it never settles."
      : gain > limit / 2
        ? "Below the limit, but it overshoots. The pipeline refuses anything above half the limit."
        : "The backlog settles. The pipeline only accepts shares in this range.";
    ringChart($("ring-figure"), values);
  };
  $("gain").addEventListener("input", draw);
  draw();
}

engine.ready.then((live) => {
  engineState = live ? "live" : "failed";
  document.documentElement.dataset.engine = engineState;
  turn?.(engineState);
  say(live ? "The live engine is ready. Every run is computed in your browser." : BLOCKED);
});
$("second-log").open = matchMedia("(min-width: 48rem)").matches;
describe();
story();
start();
results();
rings();
