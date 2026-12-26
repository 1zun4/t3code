import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { StorageCleanupReportEntry } from "@t3tools/contracts/settings";
import { isSameOrInsideProjectPath } from "@t3tools/shared/path";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import type * as VcsProcess from "../../vcs/VcsProcess.ts";
import { withWorkspaceLease } from "../../workspace/workspaceLease.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as Cargo from "./Cargo.ts";
import { git } from "./git.ts";
import * as Leftovers from "./leftovers.ts";
import * as Logbook from "./Logbook.ts";
import { nestedRepositories } from "./nestedRepositories.ts";
import { movesDirectory } from "./Staging.ts";
import { branchOf, stateOf, unfinishedIn } from "./workingTree.ts";

type Check = (folder: string) => Effect.Effect<boolean>;

export const Neighbours = Context.Reference<{
  readonly used: Effect.Effect<ReadonlyArray<string>>;
  readonly sweep: (
    isTaken: Check,
    hidesWork: Check,
  ) => Effect.Effect<ReadonlyArray<StorageCleanupReportEntry>>;
}>("t3/peer/cargo/neighbours/Neighbours", {
  defaultValue: () => ({ used: Effect.succeed([]), sweep: () => Effect.succeed([]) }),
});

const isOurs = (folder: string) => /[/\\]moved-[0-9a-f]{8}(?:-\d+)?$/.test(folder);

const owned = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const logbook = yield* Logbook.Logbook;
  const { threads: active, archivedThreads } = yield* threads.getShellSnapshot();
  const here = [...active, ...archivedThreads].filter(
    ({ handoff }) => handoff?.state !== "departed",
  );
  const ids = new Set<string>(here.map(({ id }) => id));
  const used: Array<string> = [];
  const orphaned = new Set<string>();
  for (const [threadId, { neighbours }] of Object.entries(yield* logbook.threads)) {
    for (const { path: folder } of Object.values(neighbours)) {
      if (folder === null) continue;
      if (ids.has(threadId)) used.push(folder);
      else orphaned.add(folder);
    }
  }
  return { here, used, orphaned };
});

const detach = Effect.fn("neighbours.detach")(
  function* (folder: string) {
    const logbook = yield* Logbook.Logbook;
    const record = (yield* logbook.folders)[folder];
    const branch = yield* branchOf(folder);
    if (branch === null || record?.branch !== branch) return;
    yield* git(folder, ["checkout", "--quiet", "--detach"]);
    yield* logbook.noteFolder(folder, { ...record, branch: null });
  },
  Effect.ignoreCause({ log: true }),
);

export const leave = Effect.fn("neighbours.leave")(
  function* <R>(
    threadId: ThreadId,
    arrivedOf: (
      environmentId: EnvironmentId,
      move: string,
      source: { readonly environmentId: EnvironmentId; readonly threadId: ThreadId },
    ) => Effect.Effect<typeof Cargo.Arrived.Type.arrived, never, R>,
  ) {
    const environment = yield* ServerEnvironment.ServerEnvironment;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const logbook = yield* Logbook.Logbook;
    const { handoff } = (yield* threads.getThreadRecords(threadId, [])).thread;
    if (handoff?.state !== "departed") return;
    const { neighbours, sent = {} } = yield* logbook.thread(threadId);
    const { used } = yield* owned;
    const left = Object.values(neighbours).flatMap(({ path: folder }) =>
      folder === null || !isOurs(folder) || used.includes(folder) ? [] : [folder],
    );
    if (left.length === 0) return;
    yield* Effect.forEach(left, detach, { discard: true });
    const source = { environmentId: yield* environment.getEnvironmentId, threadId };
    const arrived = yield* arrivedOf(handoff.environmentId, handoff.handoffId, source);
    for (const folder of left) {
      const [state, files] = [sent[folder], arrived[folder]];
      if (state === undefined || files === undefined) continue;
      const known = (yield* logbook.folders)[folder] ?? { branch: null, counterparts: {} };
      yield* logbook.noteFolder(folder, { ...known, sent: { ...state, files } });
    }
  },
  Effect.ignoreCause({ log: true }),
);

const isSpare = Effect.fn("neighbours.isSpare")(function* (
  folder: string,
  sent: Logbook.Folder["sent"],
) {
  const checkouts = yield* HandoffGit.HandoffGit;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  if ((yield* unfinishedIn(folder)) !== null) return false;
  if ((yield* nestedRepositories(folder)).length > 0) return false;
  const ignored = Leftovers.withoutRebuilt(yield* Leftovers.ignoredIn(folder), []);
  if (ignored.length === 0 && !(yield* Leftovers.hasWork(folder))) return true;
  if (sent === undefined || ignored.some((entry) => entry.endsWith("/"))) return false;
  for (const entry of ignored) {
    if (sent.files[entry] !== (yield* Cargo.digest(path.join(folder, entry)))) return false;
  }
  const { tip, tree } = yield* stateOf(checkouts.pack, folder, yield* random.uuidV4());
  return sent.tip === tip && sent.tree === tree;
});

export const layer = Layer.effect(
  Neighbours,
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const logbook = yield* Logbook.Logbook;
    const path = yield* Path.Path;
    const services = yield* Effect.context<
      | FileSystem.FileSystem
      | HandoffGit.HandoffGit
      | Logbook.Logbook
      | Path.Path
      | SecureRandom.SecureRandom
      | ThreadManagement.ThreadManagementService
      | VcsProcess.VcsProcess
    >();

    const used = owned.pipe(
      Effect.map((folders) => folders.used),
      Effect.orElseSucceed(() => []),
      Effect.provideContext(services),
    );

    const remove = Effect.fn("neighbours.remove")(function* (
      folder: string,
      isTaken: Check,
      hidesWork: Check,
    ) {
      const { here, orphaned, used: taken } = yield* owned;
      const inside = [...taken, ...here.flatMap(({ worktreePath }) => worktreePath ?? [])];
      if (inside.some((one) => isSameOrInsideProjectPath(folder, one))) return [];
      if (yield* isTaken(folder)) return [];
      yield* detach(folder);
      if (!(yield* isSpare(folder, (yield* logbook.folders)[folder]?.sent))) return [];
      if (yield* hidesWork(folder)) return [];
      const [main = folder] = yield* Leftovers.worktreesOf(folder);
      yield* git(main, ["worktree", "remove", "--force", folder]);
      const entry: StorageCleanupReportEntry = {
        kind: "worktree",
        outcome: "removed",
        reason: orphaned.has(folder)
          ? "Its thread was deleted"
          : "Its thread continues on another machine",
        path: folder,
        projectPath: main,
        threadId: null,
        threadTitle: null,
        bytes: null,
        files: null,
      };
      return [entry];
    });

    const sweep = Effect.fn("neighbours.sweep")(
      function* (isTaken: Check, hidesWork: Check) {
        const landing = yield* fileSystem
          .readDirectory(movesDirectory(config, path))
          .pipe(Effect.orElseSucceed(() => []));
        if (landing.length > 0) return [];
        const folders = Object.keys(yield* logbook.folders).filter(isOurs);
        const present = yield* Effect.filter(folders, (folder) => fileSystem.exists(folder));
        const removed = yield* Effect.forEach(present, (folder) =>
          withWorkspaceLease(folder, remove(folder, isTaken, hidesWork)).pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("peer-cargo.neighbour-not-removed", { cause }).pipe(Effect.as([])),
            ),
          ),
        );
        return removed.flat();
      },
      Effect.orElseSucceed(() => []),
      Effect.provideContext(services),
    );

    return { used, sweep };
  }),
);
