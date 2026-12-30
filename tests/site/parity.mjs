// The browser's Python and ordinary Python must take the same decisions.
import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";
import { loadPyodide } from "pyodide";

const requests = [
  { op: "run", fault: "cents", error: 1, policies: ["harm_budget", "apply_at_once"], seed: "demo" },
  { op: "run", fault: "cents_tablet", error: 0.5, policies: ["harm_budget", "copy_test"], seed: "a" },
  { op: "run", fault: "duplicates", error: 0.5, policies: ["harm_budget", "fixed_canary"], seed: "b" },
  { op: "run", fault: "labels_swapped", proposer: "recorded", policies: ["harm_budget", "strict_test"] },
  { op: "run", fault: "cents", error: 0, revert_at: 20, policies: ["harm_budget", "shadow_only"], seed: "c" },
  { op: "run", fault: "quarter_desktop_views", proposer: "recorded", policies: ["harm_budget"] },
  { op: "run", fault: "clock_phones", proposer: "recorded", policies: ["harm_budget"], memory: "look_alike" },
  {
    op: "run", fault: "cents", error: 1, policies: ["harm_budget"], seed: "demo",
    decision: { kind: "change", reason: "They told me.", plan: [{ action: "FillMissing", col: "amount", value: 30 }] },
  },
  { op: "ring", gain: 0.5, d: 3 },
];

function copyInto(fs, from, to) {
  fs.mkdirTree(to);
  for (const name of readdirSync(from)) {
    if (name === "__pycache__") continue;
    const [source, target] = [join(from, name), `${to}/${name}`];
    if (statSync(source).isDirectory()) copyInto(fs, source, target);
    else fs.writeFile(target, readFileSync(source));
  }
}

function differences(a, b, path = "") {
  if (typeof a === "number" && typeof b === "number") return Math.abs(a - b) <= 1e-9 ? [] : [path];
  if (a === null || b === null || typeof a !== "object" || typeof b !== "object")
    return a === b ? [] : [path];
  const names = new Set([...Object.keys(a), ...Object.keys(b)]);
  return [...names].flatMap((name) => differences(a[name], b[name], `${path}/${name}`));
}

const python = execFileSync(
  "uv",
  ["run", "python", "-c", "import sys\nfrom agentic_etl.web_api import handle\nfor line in sys.stdin: print(handle(line))"],
  { input: requests.map((r) => JSON.stringify(r)).join("\n"), maxBuffer: 1 << 28 },
);
const expected = python.toString().trim().split("\n").map((line) => JSON.parse(line));

const pyodide = await loadPyodide();
copyInto(pyodide.FS, "src", "/app/src");
copyInto(pyodide.FS, "recordings", "/app/recordings");
const handle = pyodide.runPython(
  "import sys\nsys.path.insert(0, '/app/src')\nfrom agentic_etl.web_api import handle\nhandle",
);

let failed = false;
requests.forEach((request, i) => {
  const start = performance.now();
  const answer = JSON.parse(handle(JSON.stringify(request)));
  const seconds = ((performance.now() - start) / 1000).toFixed(2);
  const found = answer.error ? [answer.error] : differences(answer, expected[i]);
  failed ||= found.length > 0;
  console.log(`${found.length ? "DIFFERENT" : "same"}  ${seconds} s  ${JSON.stringify(request)}`);
  for (const path of found.slice(0, 10)) console.log(`  ${path}`);
});
process.exit(failed ? 1 : 0);
