import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import type * as HandoffGit from "../handoff/HandoffGit.ts";
import { Allowance } from "./Allowance.ts";
import * as Cargo from "./Cargo.ts";
import { entries, git, gitLine } from "./git.ts";
import { withoutNested } from "./nestedRepositories.ts";

type State = NonNullable<(typeof Cargo.Counterpart.Type)["checkout"]>;

const UNFINISHED = [
  ["rebase-merge", "rebase"],
  ["rebase-apply", "rebase"],
  ["MERGE_HEAD", "merge"],
  ["CHERRY_PICK_HEAD", "cherry-pick"],
  ["REVERT_HEAD", "revert"],
] as const;

export const unfinishedIn = Effect.fn("workingTree.unfinishedIn")(function* (cwd: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const gitDir = yield* gitLine(cwd, ["rev-parse", "--absolute-git-dir"]);
  for (const [name, step] of UNFINISHED) {
    if (yield* fileSystem.exists(path.join(gitDir, name))) return step;
  }
  return null;
});

export const checkoutOf = Effect.fn("workingTree.checkoutOf")(function* (cwd: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const topLevel = yield* gitLine(cwd, ["rev-parse", "--show-toplevel"]);
  return (yield* fileSystem.realPath(cwd)) === topLevel ? cwd : topLevel;
});

export const repositoryOf = (cwd: string) =>
  gitLine(cwd, ["rev-parse", "--path-format=absolute", "--git-common-dir"]);

export const branchOf = (cwd: string) =>
  gitLine(cwd, ["symbolic-ref", "--quiet", "--short", "HEAD"]).pipe(
    Effect.orElseSucceed(() => null),
  );

export const stateOf = Effect.fn("workingTree.stateOf")(function* (
  pack: HandoffGit.HandoffGit["Service"]["pack"],
  cwd: string,
  handoffId: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const outDir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-move-" });
  const exclude = yield* withoutNested;
  const packed = yield* pack({ cwd, handoffId, outDir }).pipe(
    Effect.provideService(Allowance, { exclude, known: ["HEAD"], maxBytes: Cargo.MAX_BYTES }),
  );
  const tree = yield* gitLine(cwd, ["rev-parse", `${packed.snapshot}^{tree}`]);
  return { branch: packed.branch, tip: packed.tip, tree };
}, Effect.scoped);

const canChange = Effect.fn("workingTree.canChange")(function* (
  folder: string,
  before: string,
  after: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const sparse = yield* gitLine(folder, ["config", "--type=bool", "core.sparseCheckout"]).pipe(
    Effect.orElseSucceed(() => "false"),
  );
  if (sparse === "true") return false;
  const changes = entries(
    yield* git(folder, ["diff-tree", "-r", "-z", "--no-renames", before, after]),
  );
  for (let index = 0; index < changes.length; index += 2) {
    const [change = "", file = ""] = changes.slice(index, index + 2);
    if (/^:(?:160000 \d+|\d+ 160000) /.test(change)) return false;
    if (change.endsWith("A") && (yield* fileSystem.exists(path.join(folder, file)))) return false;
  }
  return true;
});

export const bringForward = Effect.fn("workingTree.bringForward")(function* <E, R>(
  pack: HandoffGit.HandoffGit["Service"]["pack"],
  isInUse: Effect.Effect<boolean, E, R>,
  folder: string,
  base: State & { readonly belongsTo: string | null },
  arrived: State & {
    readonly attached: boolean;
    readonly handoffId: string;
    readonly worktree: string;
  },
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const now = yield* stateOf(pack, folder, `${arrived.handoffId}-look`);
  const isLetGo =
    now.branch === null &&
    base.branch !== null &&
    arrived.branch !== null &&
    (yield* branchOf(arrived.worktree)) === arrived.branch;
  const staysOn = !isLetGo && arrived.branch === base.belongsTo;
  if (now.tip === arrived.tip && now.tree === arrived.tree) {
    if (now.branch === arrived.branch || staysOn || !arrived.attached) return true;
  }
  if (now.branch !== base.branch && !isLetGo) return false;
  if (now.tip !== base.tip || now.tree !== base.tree) return false;
  if ((yield* isInUse) || (yield* unfinishedIn(folder)) !== null) return false;
  if (!(yield* canChange(folder, base.tree, arrived.tree))) return false;

  if (!staysOn && (yield* branchOf(arrived.worktree)) !== arrived.branch) return false;
  if (staysOn && !arrived.attached && base.branch !== null) {
    const shared = yield* gitLine(folder, ["merge-base", base.tip, arrived.tip]);
    if (shared !== base.tip) return false;
  }

  const staged = yield* gitLine(arrived.worktree, ["write-tree"]);
  const index = yield* gitLine(folder, [
    "rev-parse",
    "--path-format=absolute",
    "--git-path",
    "index",
  ]);
  const kept = `${index}.before-move`;
  const pointersOnly = ["smudge=", "process=", "required=false"].flatMap((setting) => [
    "-c",
    `filter.lfs.${setting}`,
  ]);
  yield* fileSystem.copyFile(index, kept);
  yield* Effect.gen(function* () {
    yield* git(folder, ["read-tree", "--reset", base.tree]);
    yield* git(folder, ["update-index", "-q", "--refresh"]);
    yield* git(folder, [...pointersOnly, "read-tree", "-m", "-u", base.tree, arrived.tree]);
  }).pipe(Effect.onError(() => fileSystem.copyFile(kept, index).pipe(Effect.ignore)));
  const because = ["-m", "T3 Code move"];
  if (staysOn) {
    yield* git(folder, ["update-ref", ...because, "HEAD", arrived.tip, base.tip]);
  } else {
    yield* git(arrived.worktree, ["checkout", "--quiet", "--detach"]);
    yield* git(folder, ["symbolic-ref", ...because, "HEAD", `refs/heads/${arrived.branch}`]);
  }
  yield* git(folder, ["read-tree", "--reset", staged]);
  yield* git(folder, ["update-index", "-q", "--refresh"]);
  yield* fileSystem.remove(kept, { force: true });
  return true;
});
