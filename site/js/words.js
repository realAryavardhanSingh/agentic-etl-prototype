// Puts repairs, conditions and test results into words. Nothing here decides anything.
import { number } from "./charts.js";

const COLUMNS = { amount: "amounts", event_timestamp: "times", user_id: "account numbers", event_type: "kinds of event", device: "devices" };
const GROUPS = { none: "", device: " by device", event_type: " by kind of event", user_id: " by account number" };
const short = (value) => Number(value.toPrecision(6)).toString();

export function condition(where) {
  if (where.all) return where.all.map(condition).join(" and ");
  const { col, op, value } = where;
  return { "==": `${col} is ${value}`, ">": `${col} is above ${value}`, "<": `${col} is below ${value}`, missing: `${col} is missing`, not_number: `${col} is not a number` }[op];
}

function action(a) {
  const where = a.where ? ` where ${condition(a.where)}` : "";
  return {
    RenameColumn: () => `rename ${a.old} to ${a.new}`,
    CastColumn: () => `read ${a.col} as money text${a.how === "strip_currency_int" ? " and drop the cents" : ""}`,
    ScaleColumn: () => `multiply ${a.col} by ${short(a.factor)}${where}`,
    AddColumn: () => `accept the column ${a.col}`,
    MapEnum: () => `relabel ${a.col}: ${Object.entries(a.mapping).map(([from, to]) => `${from} to ${to}`).join(", ")}`,
    SwapColumns: () => `swap ${a.a} and ${a.b}`,
    ShiftTime: () => `move ${a.col} by ${a.hours < 0 ? "" : "+"}${a.hours} hours${where}`,
    FillMissing: () => `fill missing ${a.col} with ${a.value}`,
    Dedup: () => `keep one row for each ${a.key}`,
    Quarantine: () => `hold back rows${where}`,
  }[a.action]();
}

export const describe = (plan) => plan.map(action).join(", then ") || "leave the data as it is";

// ---- one sentence for each test ----

const list = (names) => (names.length < 2 ? names.join("") : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`);
const percent = (share) => `${Math.round(share * 100)}%`;
const times = (ratio) => (ratio >= 10 ? Math.round(ratio) : Number(ratio.toPrecision(2)));

// "1000 to 1999" and "2000 to 2999" become "1000 to 2999"
function together(names, by) {
  if (by !== "user_id") return list(names);
  const spans = [];
  for (const name of names) {
    const [low, high] = name.split(" to ").map(Number);
    if (spans.length && spans.at(-1)[1] + 1 === low) spans.at(-1)[1] = high;
    else spans.push([low, high]);
  }
  return list(spans.map(([low, high]) => (high ? `${low} to ${high}` : "others")));
}

function typical(groups, by) {
  const off = { high: [], low: [], empty: [] };
  for (const g of groups) {
    const counted = g.rows - g.without_a_number;
    if (g.without_a_number / g.rows > 0.05) off.empty.push(g);
    // a few rows can differ a lot by chance
    if (!g.ratio || Math.abs(Math.log(g.ratio)) < Math.max(0.25, 3 / Math.sqrt(counted))) continue;
    off[g.ratio > 1 ? "high" : "low"].push(g);
  }
  const range = (some) => {
    const all = some.map((g) => times(g.ratio));
    const [least, most] = [Math.min(...all), Math.max(...all)];
    return least === most ? `${number(least)}` : `${number(least)} to ${number(most)}`;
  };
  const who = (some) => (by === "none" || some.length === groups.length ? "all of them" : together(some.map((g) => g.group), by));
  const parts = [];
  if (off.high.length) parts.push(`${who(off.high)} at ${range(off.high)} times the usual`);
  if (off.low.length) parts.push(`${who(off.low)} at ${range(off.low)} times the usual`);
  if (off.empty.length) {
    const rows = off.empty.reduce((sum, g) => sum + g.rows, 0);
    const empty = off.empty.reduce((sum, g) => sum + g.without_a_number, 0);
    parts.push(`${percent(empty / rows)} without a number in ${who(off.empty)}`);
  }
  return parts.join("; ") || "nothing unusual";
}

function hours(groups, by) {
  const off = groups.filter((g) => g.difference !== null && Math.abs(g.difference) > 0.5);
  if (!off.length) return "nothing unusual";
  const sizes = [...new Set(off.map((g) => times(g.difference)))];
  return sizes.map((size) => {
    const same = off.filter((g) => times(g.difference) === size);
    const who = by === "none" || same.length === groups.length ? "all of them" : together(same.map((g) => g.group), by);
    return `${who} ${Math.abs(size)} hours ${size < 0 ? "ahead" : "behind"}`;
  }).join("; ");
}

function shares(groups, by) {
  const changes = groups.flatMap((g) =>
    [...new Set([...Object.keys(g.now), ...Object.keys(g.healthy)])].map((name) => ({ name, group: g.group, now: g.now[name] ?? 0, usual: g.healthy[name] ?? 0, rows: g.rows })));
  const off = changes.filter((c) => Math.abs(c.now - c.usual) > Math.max(0.05, 1.5 / Math.sqrt(c.rows)));
  off.sort((a, b) => Math.abs(b.now - b.usual) - Math.abs(a.now - a.usual));
  return off.slice(0, 2).map((c) => `${c.name.length > 40 ? "one long text" : c.name} is ${percent(c.now)} of rows${by === "none" ? "" : ` in ${c.group}`}, usually ${percent(c.usual)}`).join("; ") || "nothing unusual";
}

const compared = { "typical value": typical, "hours from the event to its arrival": hours, "share of rows": shares };

// Returns the sentence, and lines of text that belong under it
export function sentence({ probe, found }) {
  switch (probe.probe) {
    case "compare": {
      const only = probe.where ? ` where ${condition(probe.where)}` : "";
      return [`Compared ${COLUMNS[probe.column] ?? probe.column}${GROUPS[probe.by]}${only}: ${compared[found.measure](found.groups, probe.by)}.`];
    }
    case "sample":
      return [`Looked at ${found.rows.length} of ${number(found.matching)} rows${probe.where ? ` where ${condition(probe.where)}` : ""}.`];
    case "try_repair": {
      const result = found.clean
        ? "the data looks normal again"
        : found.still_off.length
          ? `still off for ${list(found.still_off.slice(0, 2).map((o) => o.group))}`
          : `only ${percent(found.usable)} of rows usable`;
      return [`Tried on a copy, “${describe(probe.plan)}”: ${result}.`];
    }
    case "read_notes":
      return ["Read the shop’s change log:", ...found.notes.map((n) => `${n.author}: ${n.text}`)];
    case "recall": {
      const past = found.cases.map((c) => describe(c.plan));
      return [past.length ? `Looked for past incidents like this one. Then it helped to ${list(past)}.` : "Looked for past incidents like this one: none."];
    }
    default:
      return ["Asked for something that isn't allowed, and got no answer."];
  }
}
