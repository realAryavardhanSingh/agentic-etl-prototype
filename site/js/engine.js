// Talks to the worker that runs the Python package.
const waiting = new Map();
let worker;
let next = 0;

function failAll() {
  for (const { reject } of waiting.values()) reject(new Error("The live engine stopped."));
  waiting.clear();
}

export const ready = new Promise((resolve) => {
  try {
    worker = new Worker("worker.js", { type: "module" });
  } catch {
    resolve(false);
    return;
  }
  worker.onerror = () => {
    resolve(false);
    failAll();
  };
  worker.onmessage = ({ data }) => {
    if ("ready" in data) return resolve(data.ready);
    waiting.get(data.id)?.resolve(JSON.parse(data.answer));
    waiting.delete(data.id);
  };
});

export function run(request) {
  return new Promise((resolve, reject) => {
    next += 1;
    waiting.set(next, { resolve, reject });
    worker.postMessage({ id: next, request: JSON.stringify(request) });
  });
}
