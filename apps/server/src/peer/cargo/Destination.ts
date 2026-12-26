import { CommandId, ProjectId } from "@t3tools/contracts/baseSchemas";
import { repositoryGroupingKeyOf } from "@t3tools/contracts/environment";
import { PROVIDER_DISPLAY_NAMES } from "@t3tools/contracts/model";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { Project } from "@t3tools/contracts/project";
import type { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { isProviderAvailable, type ServerProvider } from "@t3tools/contracts/server";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import { cloneUrlRepositoryPath } from "@t3tools/shared/cloneUrl";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import type * as Duration from "effect/Duration";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";

import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ManagedProjectFolders from "../../project/ManagedProjectFolders.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as RepositoryIdentityResolver from "../../project/RepositoryIdentityResolver.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as SourceControlRepositoryService from "../../sourceControl/SourceControlRepositoryService.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as Cargo from "./Cargo.ts";
import { git, gitLine, lines } from "./git.ts";
import { selectionOn } from "./modelSelection.ts";

type Order = typeof Cargo.Order.Type;
type Repository = typeof Cargo.Repository.Type;

export const CloneSilence = Context.Reference<Duration.Input>(
  "t3/peer/cargo/Destination/CloneSilence",
  { defaultValue: () => "2 minutes" },
);

export class DestinationError extends Schema.TaggedError<DestinationError>()("DestinationError", {
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.detail;
  }
}

export interface Prepared {
  readonly projectId: ProjectId;
  readonly instanceId: ProviderInstanceId;
  readonly roots: Readonly<Record<string, string>>;
  readonly missing: Readonly<Record<string, string>>;
  readonly commits: Readonly<Record<string, ReadonlyArray<string>>>;
}

export class Destination extends Context.Service<
  Destination,
  {
    readonly selection: (
      wanted: ModelSelection,
      instanceId: ProviderInstanceId,
      driver: ProviderDriverKind | undefined,
    ) => Effect.Effect<ModelSelection>;
    readonly provider: (
      driver: ProviderDriverKind,
      instanceId: ProviderInstanceId,
      options?: { readonly fresh: boolean },
    ) => Effect.Effect<ProviderInstanceId, DestinationError>;
    readonly prepare: (
      order: Order,
      options?: { readonly isReading: boolean },
    ) => Effect.Effect<Prepared, DestinationError>;
  }
>()("t3/peer/cargo/Destination") {}

const make = Effect.gen(function* () {
  const projects = yield* ProjectService.ProjectService;
  const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
  const repositories = yield* SourceControlRepositoryService.SourceControlRepositoryService;
  const identities = yield* RepositoryIdentityResolver.RepositoryIdentityResolver;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const settings = yield* ServerSettings.ServerSettingsService;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const processes = yield* VcsProcess.VcsProcess;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const cloneSilence = yield* CloneSilence;
  const locks = yield* KeyedLock.make<string>();
  const taken = new Set<string>();

  const here = environment.getDescriptor.pipe(Effect.map(({ label }) => label));
  const run = (cwd: string, args: ReadonlyArray<string>) =>
    git(cwd, args).pipe(Effect.provideService(VcsProcess.VcsProcess, processes));

  const defaultSelection = settings.getSettings.pipe(
    Effect.map(({ defaultModelSelection }) => defaultModelSelection),
    Effect.orElseSucceed(() => null),
  );

  const provider: Destination["Service"]["provider"] = Effect.fn("Destination.provider")(
    function* (driver, instanceId, options) {
      const preferred = yield* defaultSelection;
      const candidates = (providers: ReadonlyArray<ServerProvider>) => {
        const enabled = providers.filter((candidate) => candidate.enabled);
        const own = enabled.filter((candidate) => candidate.driver === driver);
        if (own.length > 0) return own;
        return enabled.length === 1
          ? enabled
          : enabled.filter((candidate) => candidate.instanceId === preferred?.instanceId);
      };
      const usable = (providers: ReadonlyArray<ServerProvider>) => {
        const ready = candidates(providers).filter(
          (candidate) =>
            candidate.installed &&
            isProviderAvailable(candidate) &&
            (candidate.status === "ready" || candidate.status === "warning") &&
            candidate.auth.status !== "unauthenticated",
        );
        return ready.find((candidate) => candidate.instanceId === instanceId) ?? ready[0];
      };
      const known = yield* registry.getProviders;
      const cached = options?.fresh === true ? undefined : usable(known);
      if (cached !== undefined) return cached.instanceId;
      const [candidate] = candidates(known);
      const checked = yield* candidate === undefined || candidate.driver === driver
        ? registry.refresh(driver)
        : registry.refreshInstance(candidate.instanceId);
      const found = usable(checked);
      if (found !== undefined) return found.instanceId;
      const installed = checked.some(
        (candidate) => candidate.driver === driver && candidate.enabled && candidate.installed,
      );
      return yield* new DestinationError({
        detail: `${PROVIDER_DISPLAY_NAMES[driver] ?? driver} is not ${installed ? "signed in" : "installed"} on ${yield* here}.`,
      });
    },
  );

  const selection: Destination["Service"]["selection"] = Effect.fn("Destination.selection")(
    function* (wanted, instanceId, driver) {
      const found = (yield* registry.getProviders).find((one) => one.instanceId === instanceId);
      return found === undefined
        ? { ...wanted, instanceId }
        : selectionOn(found, wanted, yield* defaultSelection, driver);
    },
  );

  const isDirectory = (target: string) =>
    fileSystem.stat(target).pipe(
      Effect.map((info) => info.type === "Directory"),
      Effect.orElseSucceed(() => false),
    );
  const isCheckout = (root: string) =>
    fileSystem.exists(path.join(root, ".git")).pipe(Effect.orElseSucceed(() => false));
  const isFree = (root: string) =>
    fileSystem.readDirectory(root).pipe(
      Effect.map((entries) => entries.length === 0),
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(true)),
      Effect.orElseSucceed(() => false),
    );
  const keyOf = (root: string) =>
    identities.resolve(root).pipe(
      Effect.map((identity) => (identity === null ? null : repositoryGroupingKeyOf(identity))),
      Effect.orElseSucceed(() => null),
    );
  const commitsIn = (root: string, args: ReadonlyArray<string>) =>
    run(root, ["rev-list", ...args]).pipe(Effect.map(lines));
  const presentIn = (root: string, wanted: ReadonlyArray<string>) =>
    wanted.length === 0
      ? Effect.succeed([])
      : commitsIn(root, ["--no-walk=unsorted", "--ignore-missing", ...wanted]);
  const isSame = Effect.fn("Destination.isSame")(
    function* (root: string, origin: Pick<Repository, "key" | "commits">) {
      if (!(yield* isCheckout(root)) || (yield* keyOf(root)) !== origin.key) return false;
      if (origin.key !== null) return true;
      const own = yield* commitsIn(root, ["--max-count=1", "--all"]);
      return own.length === 0 || (yield* presentIn(root, origin.commits)).length > 0;
    },
    Effect.orElseSucceed(() => false),
  );

  const locate = Effect.fn("Destination.locate")(function* (
    { name: wanted, key, url }: Pick<Repository, "name" | "key" | "url">,
    matches: (root: string) => Effect.Effect<boolean>,
  ) {
    const { addProjectBaseDirectory, ghqCloneLayout } = yield* settings.getSettings.pipe(
      Effect.mapError(
        (cause) => new DestinationError({ detail: "The settings could not be read.", cause }),
      ),
    );
    const home = yield* HostProcess.HomeDirectory;
    const base = path.resolve(home, expandHomePath(addProjectBaseDirectory || "~", home));
    const names = yield* fileSystem.readDirectory(base).pipe(Effect.orElseSucceed(() => []));
    const byHost = ghqCloneLayout && url !== null ? cloneUrlRepositoryPath(url) : null;
    const preferred = path.join(base, byHost ?? wanted);
    const others = key === null ? [] : names.map((name) => path.join(base, name));
    for (const root of new Set([preferred, path.join(base, wanted), ...others])) {
      if (yield* matches(root)) return { root, exists: true };
    }
    let root = preferred;
    for (let copy = 2; !(yield* isFree(root)) || taken.has(root); copy++) {
      root = `${preferred}-${copy}`;
    }
    taken.add(root);
    return { root, exists: false };
  });
  const releasing = (root: string) => Effect.ensuring(Effect.sync(() => void taken.delete(root)));

  const registered = projects.listPage({ cursor: 0, limit: Number.MAX_SAFE_INTEGER }).pipe(
    Effect.map((page) => page.projects.toReversed()),
    Effect.mapError(
      (cause) => new DestinationError({ detail: "The projects could not be read.", cause }),
    ),
  );
  const hasKey = (project: Project, key: string) =>
    project.repositoryIdentity != null &&
    repositoryGroupingKeyOf(project.repositoryIdentity) === key;

  const create = Effect.fn("Destination.create")(
    function* ({ url, branch }: Pick<Repository, "url" | "branch">, root: string) {
      if (url !== null) {
        const input = { remoteUrl: url, destinationPath: root };
        const heard = yield* Queue.sliding<void>(1);
        const cloned = yield* repositories
          .cloneRepository(input, {
            timeoutMs: null,
            onProgress: () => Effect.asVoid(Queue.offer(heard, undefined)),
          })
          .pipe(
            Effect.raceFirst(Queue.take(heard).pipe(Effect.timeout(cloneSilence), Effect.forever)),
            Effect.option,
          );
        if (Option.isSome(cloned)) {
          if (branch !== null) {
            yield* run(root, ["checkout", "--quiet", branch]).pipe(Effect.ignore);
          }
          return;
        }
        yield* repositories.discardClone(root);
      }
      yield* fileSystem.makeDirectory(root, { recursive: true });
      yield* run(root, ["init", "--quiet"]);
      if (url !== null) yield* run(root, ["remote", "add", "origin", url]);
    },
    Effect.mapError(
      (cause) => new DestinationError({ detail: "The repository could not be created.", cause }),
    ),
  );

  const project = Effect.fn("Destination.project")(function* (order: Order) {
    if (order.kind === "scratch") {
      const scratch = yield* folders.ensureScratchProject.pipe(
        Effect.mapError((cause) => new DestinationError({ detail: cause.message, cause })),
      );
      return scratch.projectId;
    }
    const known = yield* registered;
    if (order.chosen !== null && known.some(({ id }) => id === order.chosen)) return order.chosen;
    const matches = (root: string) =>
      order.kind === "repository"
        ? isSame(root, order)
        : Effect.all([isDirectory(root), isCheckout(root)]).pipe(
            Effect.map(([directory, checkout]) => directory && !checkout),
          );
    const subdirectoryOf = ({ workspaceRoot, repositoryIdentity }: Project) =>
      Cargo.innerPath(repositoryIdentity?.rootPath ?? workspaceRoot, workspaceRoot);
    const same = yield* Effect.filter(known, (candidate) =>
      order.key !== null
        ? Effect.succeed(
            hasKey(candidate, order.key) && subdirectoryOf(candidate) === order.subdirectory,
          )
        : path.basename(candidate.workspaceRoot) === order.name ||
            (order.kind === "repository" && candidate.title === order.title)
          ? matches(candidate.workspaceRoot)
          : Effect.succeed(false),
    );
    const rank = (candidate: Project) =>
      (candidate.archivedAt == null ? 4 : 0) +
      (candidate.title === order.title ? 2 : 0) +
      (path.basename(candidate.workspaceRoot) === order.name ? 1 : 0);
    const [found] = same.toSorted((left, right) => rank(right) - rank(left));
    if (found !== undefined) return found.id;

    const { root, exists } = yield* locate(order, matches);
    const workspaceRoot = path.join(root, order.subdirectory ?? "");
    if (!exists && order.kind === "repository") {
      yield* create({ url: order.url, branch: null }, root).pipe(releasing(root));
    }
    const id = yield* random.uuidV4().pipe(Effect.orDie);
    const added = yield* fileSystem.makeDirectory(workspaceRoot, { recursive: true }).pipe(
      releasing(root),
      Effect.andThen(
        projects.bootstrap({
          commandId: CommandId.make(`peer-cargo-project:${id}`),
          projectId: ProjectId.make(id),
          title: order.title,
          workspaceRoot,
        }),
      ),
      Effect.mapError(
        (cause) => new DestinationError({ detail: "The project could not be added.", cause }),
      ),
    );
    return added.project.id;
  });

  const sibling = Effect.fn("Destination.sibling")(function* (
    repository: Repository,
    { workspaceRoot, trackedFolders = [] }: Project,
  ) {
    const matches = (root: string) => isSame(root, repository);
    let target: { readonly root: string; readonly exists: boolean };
    if (repository.within !== null) {
      const root = path.join(workspaceRoot, repository.within);
      target = { root, exists: yield* matches(root) };
    } else {
      for (const folder of trackedFolders) if (yield* matches(folder.path)) return folder.path;
      const { key } = repository;
      const known = key === null ? undefined : (yield* registered).find((one) => hasKey(one, key));
      if (known !== undefined) return known.repositoryIdentity?.rootPath ?? known.workspaceRoot;
      target = yield* locate(repository, matches);
    }
    if (target.exists) return target.root;
    if (!(yield* isFree(target.root))) {
      return yield* new DestinationError({ detail: "another folder is in its place there" });
    }
    yield* create(repository, target.root).pipe(releasing(target.root));
    return target.root;
  });

  const commitsOf = Effect.fn("Destination.commitsOf")(function* (
    root: string,
    wanted: ReadonlyArray<string>,
  ) {
    const present = yield* presentIn(root, wanted);
    if (present.length === 0) return [];
    const unreferenced = new Set(yield* commitsIn(root, [...present, "--not", "--all"]));
    return present.filter((commit) => !unreferenced.has(commit));
  });

  const prepare: Destination["Service"]["prepare"] = Effect.fn("Destination.prepare")(
    function* (order, options) {
      const instanceId = yield* provider(order.driver, order.instanceId, { fresh: true }).pipe(
        Effect.catch((error) =>
          options?.isReading === true ? Effect.succeed(order.instanceId) : Effect.fail(error),
        ),
      );
      const projectId = yield* locks.withLock(order.key ?? order.name, project(order));
      const unreadable = (cause: unknown) =>
        new DestinationError({ detail: "The project could not be read.", cause });
      const landing = yield* projects
        .getById(projectId)
        .pipe(Effect.flatMap(Effect.fromOption), Effect.mapError(unreadable));
      const roots: Record<string, string> = {};
      const missing: Record<string, string> = {};
      if (order.kind === "repository") {
        roots["."] = yield* gitLine(landing.workspaceRoot, ["rev-parse", "--show-toplevel"]).pipe(
          Effect.provideService(VcsProcess.VcsProcess, processes),
          Effect.mapError(unreadable),
        );
      }
      yield* Effect.forEach(
        order.repositories.filter(({ worktreeOf }) => worktreeOf === null),
        (repository) =>
          locks.withLock(repository.key ?? repository.name, sibling(repository, landing)).pipe(
            Effect.match({
              onSuccess: (root) => void (roots[repository.id] = root),
              onFailure: (error) => void (missing[repository.id] = error.detail),
            }),
          ),
        { concurrency: 4, discard: true },
      );
      for (const { id, worktreeOf } of order.repositories) {
        if (worktreeOf === null) continue;
        const root = roots[worktreeOf];
        if (root === undefined) missing[id] = missing[worktreeOf] ?? "its repository is not there";
        else roots[id] = root;
      }
      yield* Effect.forEach(
        new Set(Object.values(roots)),
        (root) =>
          run(root, ["fetch", "--all", "--quiet", "--no-recurse-submodules"]).pipe(Effect.ignore),
        { concurrency: 4, discard: true },
      );
      const wanted = (id: string) =>
        (id === "." ? order : order.repositories.find((repository) => repository.id === id))
          ?.commits ?? [];
      const commits = yield* Effect.forEach(
        Object.entries(roots),
        ([id, root]) => Effect.map(commitsOf(root, wanted(id)), (found) => [id, found] as const),
        { concurrency: 4 },
      ).pipe(Effect.mapError(unreadable));
      return { projectId, instanceId, roots, missing, commits: Object.fromEntries(commits) };
    },
  );

  return Destination.of({ selection, provider, prepare });
});

export const layer = Layer.effect(Destination, make);
