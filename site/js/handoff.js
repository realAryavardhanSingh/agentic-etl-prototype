// "Your turn": the report for a person, and the three choices. The visitor's text is never read as HTML.
import { make, number } from "./charts.js";
import { describe } from "./words.js";

const LABELS = { event_type: ["view", "click", "purchase"], device: ["mobile", "desktop", "tablet"] };
const BASIC = ["event_id", "event_timestamp", "event_type", "user_id", "amount", "device"];

// What each action needs: a list of [field, label, kind]
const ACTIONS = {
  ScaleColumn: ["Multiply a number", ["col", "Column", ["amount", "user_id"]], ["factor", "By", "number"]],
  ShiftTime: ["Move the time", ["col", "Column", ["event_timestamp"]], ["hours", "By how many hours", "number"]],
  FillMissing: ["Fill empty values", ["col", "Column", ["amount", "device", "event_type"]], ["value", "With", "value"]],
  CastColumn: ["Read text as an amount", ["col", "Column", ["amount"]]],
  MapEnum: ["Relabel", ["col", "Column", ["event_type", "device"]], ["from", "From", "text"], ["to", "To", "label"]],
  RenameColumn: ["Rename a column", ["old", "Column", "any"], ["new", "To", BASIC]],
  SwapColumns: ["Swap two columns", ["a", "Column", BASIC], ["b", "With", BASIC]],
  Dedup: ["Keep one row for each event"],
  AddColumn: ["Accept a new column", ["col", "Column", "any"]],
  Quarantine: ["Hold back some rows"],
};
const CONDITIONAL = ["ScaleColumn", "ShiftTime", "Quarantine"];
const TESTS = { "==": "is", ">": "is above", "<": "is below", missing: "is missing", not_number: "is not a number" };

const text = (row, name) => (!row ? "held back" : !(name in row) ? "missing" : row[name] === null ? "empty" : String(row[name]).slice(0, 60).replace(/^(\d{4}-\d\d-\d\d)T(\d\d:\d\d).*/, "$1 $2"));
const options = (names, words = {}) => names.map((name) => make("option", { value: name }, words[name] ?? name));
let fields = 0;

function field(label, control) {
  control.id = `turn-field-${(fields += 1)}`;
  return make("div", { class: "field" }, make("label", { for: control.id }, label), control);
}

function rowsTable(rows) {
  const heads = ["Checked row", "Column", "Arrived", "After the repair", "At the source"];
  const body = rows.map(({ arrived, repaired, source }) => {
    const name = Object.keys(source).find((c) => !repaired || repaired[c] !== source[c]);
    const who = `${source.event_type}, ${source.device}, account ${source.user_id}`;
    const cells = name && repaired
      ? [name.replaceAll("_", " "), text(arrived, name), text(repaired, name), text(source, name)]
      : ["all", "second copy", "still twice", "only once"];
    return make("tr", {}, make("th", { scope: "row", "data-head": heads[0] }, who), ...cells.map((cell, i) => make("td", { "data-head": heads[i + 1] }, cell)));
  });
  return make("table", { class: "checked" },
    make("caption", {}, "Rows that the checks found wrong after a repair"),
    make("thead", {}, make("tr", {}, ...heads.map((h) => make("th", { scope: "col" }, h)))),
    make("tbody", {}, ...body));
}

function part(title, ...lines) {
  return make("div", {}, make("h3", {}, title), ...(lines.length > 1 ? [make("ul", {}, ...lines.map((l) => make("li", {}, l)))] : [make("p", {}, lines[0])]));
}

function report(handoff) {
  const { since_batch: since, rows_waiting: waiting } = handoff.impact;
  return make("div", { class: "report" },
    part("What happened", `The stream stopped in batch ${since + 1}: ${handoff.detected_by.slice(0, 2).join("; ")}. When the agent gave up, ${number(waiting)} rows were waiting.`),
    part("What was tried", ...(handoff.tried.length ? handoff.tried.map((t) => `${t.repair}. ${t.text}.`) : ["No repair went on trial."])),
    part("What is ruled out", ...(handoff.ruled_out.length ? handoff.ruled_out : ["Nothing yet."])),
    part("Open question", handoff.question));
}

// The form behind "Change it". Returns the form's parts and a function that reads a plan from them.
function changeForm(columns) {
  const action = make("select", {}, ...options(Object.keys(ACTIONS), Object.fromEntries(Object.entries(ACTIONS).map(([k, [words]]) => [k, words]))));
  const about = make("div", { class: "row" });
  const some = make("input", { type: "checkbox" });
  const someLabel = make("label", { class: "choice" }, some, "Only some rows");
  const condition = make("div", { class: "row" });
  let inputs = {};
  let where = {};

  const valueInput = (column) => (LABELS[column] ? make("select", {}, ...options(LABELS[column])) : make("input", { type: "number", step: "any", required: "" }));
  const control = (kind) => {
    if (kind === "number") return make("input", { type: "number", step: "any", required: "" });
    if (kind === "text") return make("input", { type: "text", maxlength: 40, required: "" });
    if (kind === "any") return make("select", {}, ...options(columns.any));
    if (Array.isArray(kind)) return make("select", {}, ...options(kind));
    return valueInput(inputs.col.value);
  };

  function drawCondition() {
    const always = action.value === "Quarantine";
    someLabel.hidden = always || !CONDITIONAL.includes(action.value);
    if (!always && (someLabel.hidden || !some.checked)) {
      where = {};
      return condition.replaceChildren();
    }
    const col = make("select", {}, ...options(["amount", "user_id", "device", "event_type"]));
    const rest = make("div", { class: "row" });
    const drawTest = () => {
      const ops = LABELS[col.value] ? ["==", "missing"] : ["<", ">", "==", "missing", "not_number"];
      const op = make("select", {}, ...options(ops, TESTS));
      const operand = make("div");
      const drawOperand = () => {
        const none = ["missing", "not_number"].includes(op.value);
        where = { col, op, value: none ? null : valueInput(col.value) };
        operand.replaceChildren(...(none ? [] : [field("Value", where.value)]));
      };
      op.addEventListener("change", drawOperand);
      rest.replaceChildren(field("Test", op), operand);
      drawOperand();
    };
    col.addEventListener("change", drawTest);
    condition.replaceChildren(field("Only where", col), rest);
    drawTest();
  }

  function draw() {
    inputs = {};
    const parts = [];
    for (const [name, label, kind] of ACTIONS[action.value].slice(1)) {
      inputs[name] = control(kind);
      parts.push(field(label, inputs[name]));
    }
    about.replaceChildren(...parts);
    if (["FillMissing", "MapEnum"].includes(action.value)) {
      inputs.col.addEventListener("change", () => {
        const last = action.value === "MapEnum" ? "to" : "value";
        inputs[last] = valueInput(inputs.col.value);
        about.lastChild.replaceWith(field(last === "to" ? "To" : "With", inputs[last]));
      });
    }
    drawCondition();
  }
  action.addEventListener("change", draw);
  some.addEventListener("change", drawCondition);
  draw();

  const read = (input) => (input.type === "number" ? Number(input.value) : input.value);
  function plan() {
    const values = Object.fromEntries(Object.entries(inputs).map(([name, input]) => [name, read(input)]));
    const made = { action: action.value, ...values };
    if (made.action === "CastColumn") made.how = "strip_currency";
    if (made.action === "Dedup") made.key = "event_id";
    if (made.action === "MapEnum") {
      made.mapping = { [made.from]: made.to };
      delete made.from;
      delete made.to;
    }
    if (CONDITIONAL.includes(made.action)) made.where = where.col ? { col: where.col.value, op: where.op.value, value: where.value && read(where.value) } : null;
    return [made];
  }
  return { parts: [field("What to do", action), about, someLabel, condition], plan };
}

export function yourTurn(section, lane, { ready, decide }) {
  const box = section.querySelector("#turn-body");
  const { handoff } = lane;
  const seen = new Set([...BASIC, ...lane.entries.flatMap((e) => Object.keys(e.data.before ?? {})), ...handoff.checked_rows.flatMap((r) => Object.keys(r.arrived))]);
  const columns = { any: [...seen].sort((a, b) => BASIC.includes(a) - BASIC.includes(b)) };

  const suggestion = make("div", { class: "suggestion", role: "status" });
  const show = make("button", { type: "button" }, "Show the suggestion");
  const approve = make("button", { type: "button", id: "approve", disabled: "" }, "Approve the suggestion");
  const change = make("button", { type: "button", id: "change", "aria-expanded": "false" }, "Change it");
  const reject = make("button", { type: "button", id: "reject" }, "Reject, keep the rows held");
  const reason = make("input", { type: "text", maxlength: 200, autocomplete: "off" });
  const problem = make("p", { class: "problem", role: "alert" });
  const why = make("p", { class: "hint", id: "turn-why" });
  const form = make("form", { class: "change", hidden: "" });
  const { parts, plan } = changeForm(columns);
  const go = make("button", { type: "submit", class: "primary" }, "Test my repair");
  form.append(...parts, go);
  const buttons = [show, change, reject, go];

  show.addEventListener("click", () => {
    show.hidden = true;
    suggestion.replaceChildren(
      ...(handoff.suggestion
        ? [make("p", {}, make("strong", {}, `${handoff.suggestion.repair}.`), " It fits the rows that were checked."), make("span", { class: "tag" }, handoff.suggestion.by)]
        : [make("p", {}, handoff.checked_rows.length ? "There is no suggestion. No simple repair fits the rows that were checked." : "There is no suggestion. No repair was tested, so there are no checked rows to learn from.")]));
    approve.disabled = !handoff.suggestion;
  });
  change.addEventListener("click", () => {
    form.hidden = !form.hidden;
    change.setAttribute("aria-expanded", String(!form.hidden));
  });
  const send = async (decision) => {
    problem.textContent = "";
    const all = [...box.querySelectorAll("button")].filter((b) => !b.disabled);
    all.forEach((b) => (b.disabled = true));
    try {
      await decide({ ...decision, reason: reason.value });
    } catch (error) {
      problem.textContent = `That didn't work: ${error.message}`;
      all.forEach((b) => (b.disabled = false));
    }
  };
  approve.addEventListener("click", () => send({ kind: "approve" }));
  reject.addEventListener("click", () => send({ kind: "reject" }));
  form.addEventListener("submit", (event) => {
    event.preventDefault();
    send({ kind: "change", plan: plan() });
  });

  const engine = (state) => {
    buttons.forEach((b) => (b.disabled = state !== "live"));
    why.hidden = state === "live";
    why.textContent = state === "failed" ? "The live engine couldn't load, so you can read the report but not decide." : "You can decide as soon as the live engine has loaded.";
  };
  engine(ready);
  box.replaceChildren(
    make("p", { class: "measure" }, "The agent is stuck and every row is held. A repair you choose is tested like any other, on a second budget. You can be wrong too."),
    report(handoff),
    ...(handoff.checked_rows.length ? [rowsTable(handoff.checked_rows)] : []),
    make("div", { class: "decide" }, show, suggestion, field("Your reason (optional)", reason), make("div", { class: "actions" }, approve, change, reject), why, form, problem));
  return engine;
}

// After the decision: what came of it
export function outcome(section, lane, again) {
  const entry = lane.entries.find((e) => e.kind === "decision");
  const later = lane.entries.slice(lane.entries.indexOf(entry) + 1);
  const wrong = lane.steps.wrong.slice(entry.data.k).reduce((a, b) => a + b, 0);
  const has = (kind) => later.some((e) => e.kind === kind);
  const repair = later.find((e) => e.kind === "proposal")?.data.plan;
  const rows = `${number(wrong)} wrong ${wrong === 1 ? "row" : "rows"}`;
  const result = !repair
    ? "You kept every row held. Nothing wrong goes out, and readers wait until the shop fixes the source."
    : has("refused")
      ? "Your repair was refused before any test, because too few rows came out usable. Every row stays held."
      : has("alarm")
        ? `Your repair passed its test, but the audit watch stopped it later, after ${rows}.`
        : has("promoted")
          ? `Your repair passed its test. ${rows} went out on the second budget and after it.`
          : `Your repair failed its test. ${wrong ? `The second budget stopped it after ${rows}` : "It was stopped before a wrong row went out"}, and every row stays held.`;
  const button = make("button", { type: "button" }, "Choose again");
  button.addEventListener("click", again);
  section.querySelector("#turn-body").replaceChildren(
    ...(repair ? [make("p", {}, `You chose: ${describe(repair)}.`)] : []),
    ...(entry.data.reason ? [make("p", {}, `Your reason: ${entry.data.reason}`)] : []),
    make("p", { class: "result" }, result),
    make("span", { class: "tag" }, entry.label),
    make("div", { class: "actions" }, button));
}
