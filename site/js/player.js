// Steps through a run, one batch at a time. Starting a new run ends the one before.
let timer = 0;

export function stop() {
  clearInterval(timer);
  timer = 0;
}

export function play(traces, { speed, onStep, from = 0 }) {
  stop();
  const last = Math.max(...traces.map((t) => t.steps.k.length)) - 1;
  if (speed === 0) return onStep(last, true);
  let k = from;
  onStep(k, k >= last);
  if (k >= last) return;
  timer = setInterval(() => {
    k += 1;
    if (k >= last) stop();
    onStep(k, k >= last);
  }, speed);
}
