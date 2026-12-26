import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { isSameOrInsideProjectPath } from "@t3tools/shared/path";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import type * as Cargo from "./Cargo.ts";
import { git, gitLine } from "./git.ts";
import * as Logbook from "./Logbook.ts";
import { bringForward, repositoryOf } from "./workingTree.ts";

type Checkout = typeof Cargo.Checkout.Type;

interface Workspace {
  readonly worktreePath: string | null;
}

interface Arriving<A extends Workspace, E, R> {
  readonly source: EnvironmentId;
  readonly move: string;
  readonly root: string;
  readonly checkout: Checkout;
  readonly unpacked: Effect.Effect<A, E, R>;
}

export class Berths extends Context.Service<
  Berths,
  {
    readonly copies: (
      source: EnvironmentId,
      folder: string,
      checkout: Checkout,
    ) => Effect.Effect<ReadonlyArray<string>>;
    readonly land: <A extends Workspace, E, R>(
      arriving: Arriving<A, E, R>,
    ) => Effect.Effect<{ readonly folder: string; readonly made: A }, E, R>;
    readonly bases: (
      source: EnvironmentId,
      folder: string,
      checkout: Checkout,
    ) => Effect.Effect<ReadonlyArray<Readonly<Record<string, string>>>>;
    readonly record: (
      source: EnvironmentId,
      folder: string,
      checkout: Checkout,
      files?: Readonly<Record<string, string>>,
    ) => Effect.Effect<void>;
  }
>()("t3/peer/cargo/Berths") {}

const make = Effect.gen(function* () {
  const checkouts = yield* HandoffGit.HandoffGit;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const logbook = yield* Logbook.Logbook;
  const projects = yield* ProjectService.ProjectService;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const services = yield* Effect.context<
    FileSystem.FileSystem | Path.Path | VcsProcess.VcsProcess
  >();
  const locks = yield* KeyedLock.make<string>();
  const here = yield* environment.getEnvironmentId;

  const treeOf = (folder: string, snapshot: string) =>
    gitLine(folder, ["rev-parse", "--verify", "--quiet", `${snapshot}^{tree}`]);

  const isInUse = Effect.fn("Berths.isInUse")(function* (folder: string) {
    const { threads: shells } = yield* threads.getShellSnapshot({ activityCandidatesOnly: true });
    const page = yield* projects.listPage({ cursor: 0, limit: Number.MAX_SAFE_INTEGER });
    const roots = new Map(page.projects.map(({ id, workspaceRoot }) => [id, workspaceRoot]));
    return shells.some(
      ({ activityRunStatus, projectId, worktreePath }) =>
        activityRunStatus != null &&
        isSameOrInsideProjectPath(folder, worktreePath ?? roots.get(projectId) ?? ""),
    );
  });

  const knownCopies = Effect.fn("Berths.knownCopies")(function* (
    source: EnvironmentId,
    checkout: Checkout,
  ) {
    const folders = yield* logbook.folders;
    const recorded = Object.entries(folders).flatMap(([path, { counterparts }]) => {
      const one = counterparts[source];
      return one?.path === checkout.path ? [{ ...one, path, wasLeft: false }] : [];
    });
    const left = checkout.counterparts[here];
    const copies = left === undefined ? recorded : [{ ...left, wasLeft: true }, ...recorded];
    return copies.map((one) => ({ ...one, branch: folders[one.path]?.branch ?? null }));
  });

  const holdsAll = Effect.fn("Berths.holdsAll")(function* (
    folder: string,
    { snapshot, tip }: Checkout,
  ) {
    if ((yield* treeOf(folder, snapshot)) !== (yield* treeOf(folder, tip))) return false;
    return (yield* gitLine(folder, ["merge-base", tip, "HEAD"])) === tip;
  });

  const counterpart = Effect.fn("Berths.counterpart")(
    function* (
      { checkout, move, root, source }: Omit<Arriving<Workspace, never, never>, "unpacked">,
      worktree: string,
    ) {
      const { attached, branch, tip } = checkout;
      const tree = yield* treeOf(root, checkout.snapshot);
      const repository = yield* repositoryOf(root);
      for (const { path: folder, checkout: base, ...known } of yield* knownCopies(
        source,
        checkout,
      )) {
        if (base === null || folder === worktree) continue;
        const owner = yield* repositoryOf(folder).pipe(Effect.orElseSucceed(() => null));
        if (owner !== repository) continue;
        const belongsTo = base.branch ?? known.branch;
        const isForward = yield* bringForward(
          checkouts.pack,
          isInUse(folder),
          folder,
          { ...base, belongsTo },
          { attached, branch, handoffId: move, tip, tree, worktree },
        ).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("peer-cargo.folder-not-brought-forward", { cause }).pipe(
              Effect.as(false),
            ),
          ),
        );
        if (isForward) return folder;
        const isUnchangedThere =
          base.tip === tip && base.tree === tree && (!attached || branch === belongsTo);
        if (known.wasLeft && isUnchangedThere && (yield* holdsAll(folder, checkout))) return folder;
      }
      return null;
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("peer-cargo.counterpart-not-checked", { cause }).pipe(Effect.as(null)),
    ),
  );

  const record: Berths["Service"]["record"] = Effect.fn("Berths.record")(
    function* (source, folder, checkout, files) {
      const { attached, branch, tip } = checkout;
      const known = (yield* logbook.folders)[folder]?.counterparts;
      const tree = yield* treeOf(folder, checkout.snapshot).pipe(Effect.orElseSucceed(() => null));
      const { [here]: _own, ...counterparts } = {
        ...known,
        ...checkout.counterparts,
        [source]: {
          path: checkout.path,
          checkout: tree === null ? null : { branch: attached ? branch : null, tip, tree },
          files: files ?? known?.[source]?.files ?? {},
        },
      };
      yield* logbook.noteFolder(folder, { branch, counterparts });
    },
    Effect.provideContext(services),
    Effect.ignoreCause({ log: true }),
  );

  const land: Berths["Service"]["land"] = Effect.fn("Berths.land")(function* ({
    unpacked,
    ...arriving
  }) {
    const { checkout, root, source } = arriving;
    const key = yield* repositoryOf(root).pipe(
      Effect.provideContext(services),
      Effect.orElseSucceed(() => root),
    );
    return yield* locks.withLock(
      key,
      Effect.gen(function* () {
        const made = yield* unpacked;
        const worktree = made.worktreePath ?? root;
        const folder = yield* counterpart(arriving, worktree).pipe(Effect.provideContext(services));
        yield* record(source, folder ?? worktree, checkout);
        if (folder === null) return { folder: worktree, made };
        yield* git(root, ["worktree", "remove", "--force", worktree]).pipe(
          Effect.provideContext(services),
          Effect.ignore({ log: true }),
        );
        return { folder, made };
      }),
    );
  });

  const copies: Berths["Service"]["copies"] = Effect.fn("Berths.copies")(
    function* (source, folder, checkout) {
      const known = (yield* knownCopies(source, checkout)).map(({ path }) => path);
      const fileSystem = yield* FileSystem.FileSystem;
      return yield* Effect.filter(
        [...new Set(known)].filter((path) => path !== folder),
        (path) => fileSystem.exists(path),
      );
    },
    Effect.provideContext(services),
    Effect.orElseSucceed(() => []),
  );

  const bases: Berths["Service"]["bases"] = (source, folder, checkout) =>
    Effect.map(logbook.folders, (folders) =>
      [checkout.counterparts[here], folders[folder]?.counterparts[source]].flatMap((one) =>
        one === undefined ? [] : [one.files],
      ),
    );

  return Berths.of({ copies, land, bases, record });
});

export const layer = Layer.effect(Berths, make);
