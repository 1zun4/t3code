const wait = globalThis.setTimeout;
globalThis.setTimeout = Object.assign(
  (run, delay, ...rest) => wait(run, delay === 180_000 ? 1_000 : delay, ...rest),
  wait,
);
