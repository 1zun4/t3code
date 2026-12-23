import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import type * as VcsProcess from "../../vcs/VcsProcess.ts";
import { parseGitmodulesPaths } from "../../workspace/WorkspaceFolders.ts";
import { git } from "./git.ts";

export const nestedRepositories = Effect.fn("nestedRepositories")(function* (topLevel: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const untracked = yield* git(topLevel, ["ls-files", "-z", "--others", "--exclude-standard"]);
  const declared = yield* fileSystem.readFileString(path.join(topLevel, ".gitmodules")).pipe(
    Effect.map(parseGitmodulesPaths),
    Effect.orElseSucceed((): ReadonlyArray<string> => []),
  );
  return untracked
    .split("\0")
    .filter((entry) => entry.endsWith("/") && !declared.includes(entry.slice(0, -1)))
    .map((entry) => entry.slice(0, -1));
});

export const withoutNested = Effect.map(
  Effect.context<FileSystem.FileSystem | Path.Path | VcsProcess.VcsProcess>(),
  (services) => (topLevel: string) =>
    nestedRepositories(topLevel).pipe(
      Effect.map((nested) => nested.map((entry) => `:(top,literal,exclude)${entry}`)),
      Effect.catchCause((cause) =>
        Effect.logWarning("peer-cargo.nested-repositories-not-read", { cause }).pipe(Effect.as([])),
      ),
      Effect.provideContext(services),
    ),
);
