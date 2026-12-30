// The case board: what the agent suspected, what it tested, and what it concluded.
import { make } from "./charts.js";
import { describe, sentence } from "./words.js";

const STATE = { supported: ["✓", "supported"], ruled_out: ["✕", "ruled out"], open: ["?", "open"] };
const ORDER = ["supported", "open", "ruled_out"];
const FIRST = 8;
const numbers = (ids) => ids.map((id) => id.replace(/^p/, "")).join(", ");

function suspect(s) {
  const [sign, word] = STATE[s.state];
  const item = make("li", { class: s.state },
    make("span", { class: "sign", "aria-hidden": "true" }, sign),
    make("strong", {}, s.name),
    make("span", { class: "hint" }, s.because.length ? `${word}, test${s.because.length > 1 ? "s" : ""} ${numbers(s.because)}` : word));
  if (s.state === "supported") item.append(make("p", {}, s.claim));
  return item;
}

function test(t) {
  const [text, ...lines] = sentence(t);
  const item = make("li", {}, text);
  if (lines.length) item.append(make("ul", {}, ...lines.map((line) => make("li", {}, line))));
  return item;
}

function conclusion(found) {
  if (found.verdict === "data_is_right") return ["Its answer: the data is right.", found.why];
  if (found.verdict === "hand_over") return ["Its answer: a person has to decide.", found.why];
  if (!found.proposals.length) return ["It found no repair.", found.why];
  const [first, ...rest] = found.proposals;
  const more = rest.length ? ` If that fails: ${rest.map((p) => describe(p.plan)).join("; ")}.` : "";
  return [`Its answer: ${describe(first.plan)}.${more}`, first.reason];
}

// Shows the investigation that is the latest at batch k
export function board(section, lane) {
  const box = section.querySelector("#case-body");
  const starts = lane.entries.filter((e) => e.kind === "investigated");
  let shown = -1;
  section.hidden = !starts.length;
  box.replaceChildren(make("p", { class: "hint" }, "The board fills when the sensors stop the stream."));
  return (k) => {
    const now = starts.findLastIndex((e) => e.data.k <= k);
    if (now === shown) return;
    shown = now;
    if (now < 0) return box.replaceChildren(make("p", { class: "hint" }, "The board fills when the sensors stop the stream."));
    const found = lane.investigations[now];
    const suspects = [...found.suspects].sort((a, b) => ORDER.indexOf(a.state) - ORDER.indexOf(b.state));
    const tests = make("ol", { class: "tests" }, ...found.tests.map(test));
    [...tests.children].slice(FIRST).forEach((item) => (item.hidden = true));
    const [answer, why] = conclusion(found);
    const right = make("div", {}, make("h3", {}, "Tests"), tests);
    if (found.tests.length > FIRST) {
      const all = make("button", { type: "button" }, `Show all ${found.tests.length}`);
      all.addEventListener("click", () => {
        [...tests.children].forEach((item) => (item.hidden = false));
        all.remove();
      });
      right.append(all);
    }
    box.replaceChildren(
      ...(now ? [make("p", { class: "hint" }, "Second look, after a failed repair and with the rows that were checked.")] : []),
      make("div", { class: "answer" }, make("p", {}, make("strong", {}, answer)), ...(why ? [make("p", {}, why)] : []), make("span", { class: "tag" }, starts[now].label)),
      make("div", { class: "board" }, make("div", {}, make("h3", {}, "Suspects"), make("ul", { class: "suspects" }, ...suspects.map(suspect))), right),
    );
  };
}
