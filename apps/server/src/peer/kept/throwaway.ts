import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { git, gitLine } from "../cargo/git.ts";
import { repositoryOf } from "../cargo/workingTree.ts";

export const throwawayOf = Effect.fn("throwaway.throwawayOf")(function* (
  topLevel: string,
  gitDir: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const common = yield* repositoryOf(topLevel);
  const own = yield* gitLine(topLevel, ["rev-parse", "--absolute-git-dir"]);
  const format = yield* gitLine(topLevel, ["rev-parse", "--show-object-format"]);
  const init = ["init", "--quiet", "--bare", "--template=", `--object-format=${format}`, gitDir];
  yield* git(path.dirname(gitDir), init);
  const write = (name: string, text: string) =>
    fileSystem.writeFileString(path.join(gitDir, name), text);

  const settings = (yield* fileSystem.readFileString(path.join(gitDir, "config")))
    .replace("bare = true", "bare = false")
    .replace(/^\s*filemode = .*\n/m, "");
  const included = [path.join(common, "config"), path.join(own, "config.worktree")]
    .map((file) => `[include]\n\tpath = ${JSON.stringify(file)}\n`)
    .join("");
  yield* write("config", `${included}${settings}`);

  const branch = yield* gitLine(topLevel, ["symbolic-ref", "--quiet", "HEAD"]).pipe(
    Effect.orElseSucceed(() => null),
  );
  const tip = yield* gitLine(topLevel, ["rev-parse", "HEAD"]);
  yield* write("HEAD", branch === null ? `${tip}\n` : `ref: ${branch}\n`);
  const refs = ["refs/remotes", ...(branch === null ? [] : [branch])];
  yield* write(
    "packed-refs",
    yield* git(topLevel, ["for-each-ref", "--format=%(objectname) %(refname)", ...refs]),
  );
  yield* fileSystem.makeDirectory(path.join(gitDir, "objects", "info"), { recursive: true });
  yield* write("objects/info/alternates", `${path.join(common, "objects")}\n`);

  yield* fileSystem.makeDirectory(path.join(gitDir, "info"), { recursive: true });
  const beside = (yield* fileSystem.readDirectory(own)).filter(
    (name) => name === "index" || name.startsWith("sharedindex."),
  );
  for (const [from, name] of [
    [common, "shallow"],
    [common, "info/exclude"],
    [common, "info/attributes"],
    [own, "info/sparse-checkout"],
    ...beside.map((file) => [own, file] as const),
  ] as const) {
    const file = path.join(from, name);
    if (!(yield* fileSystem.exists(file))) continue;
    yield* fileSystem.copy(file, path.join(gitDir, name), { preserveTimestamps: true });
  }
  return { GIT_DIR: gitDir, GIT_WORK_TREE: topLevel };
});
