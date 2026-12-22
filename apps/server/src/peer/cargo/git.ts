import * as Effect from "effect/Effect";

import * as VcsProcess from "../../vcs/VcsProcess.ts";

const NON_INTERACTIVE: NodeJS.ProcessEnv = {
  GCM_INTERACTIVE: "never",
  GIT_ASKPASS: "",
  GIT_OPTIONAL_LOCKS: "0",
  GIT_TERMINAL_PROMPT: "0",
  SSH_ASKPASS: "",
  SSH_ASKPASS_REQUIRE: "never",
};

export const git = Effect.fn("Cargo.git")(function* (cwd: string, args: ReadonlyArray<string>) {
  const processes = yield* VcsProcess.VcsProcess;
  const result = yield* processes.run({
    operation: "Cargo.git",
    command: "git",
    cwd,
    args: ["-c", "core.hooksPath=/dev/null", "-c", "core.fsmonitor=false", ...args],
    env: NON_INTERACTIVE,
    timeoutMs: 120_000,
    maxOutputBytes: 64 * 1024 * 1024,
  });
  return result.stdout;
});
