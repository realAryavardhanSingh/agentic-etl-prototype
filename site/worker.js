// Runs the same Python package as the tests, in the visitor's browser.
let handle;

async function start() {
  const { loadPyodide } = await import("./engine/pyodide.mjs");
  const [pyodide, bundle] = await Promise.all([
    loadPyodide({ indexURL: new URL("./engine/", import.meta.url).href }),
    fetch("./engine/package.zip").then((answer) => {
      if (!answer.ok) throw new Error("package.zip is missing");
      return answer.arrayBuffer();
    }),
  ]);
  pyodide.unpackArchive(bundle, "zip", { extractDir: "/app" });
  handle = pyodide.runPython(
    "import sys\nsys.path.insert(0, '/app/src')\nfrom agentic_etl.web_api import handle\nhandle",
  );
}

const started = start().then(
  () => true,
  () => false,
);
started.then((ready) => postMessage({ ready }));

onmessage = async ({ data }) => {
  if (!(await started)) return;
  let answer;
  try {
    answer = handle(data.request);
  } catch (problem) {
    answer = JSON.stringify({ error: String(problem) });
  }
  postMessage({ id: data.id, answer });
};
