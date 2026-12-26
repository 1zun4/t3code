import { ThreadId } from "@t3tools/contracts/baseSchemas";
import { PROVIDER_SEND_TURN_MAX_INPUT_CHARS } from "@t3tools/contracts/chatAttachment";
import {
  linkOriginIsFenced,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import * as PendingUploadOwners from "../../assets/PendingUploadOwners.ts";
import * as ServerConfig from "../../config.ts";
import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadImportService from "../../orchestration-v2/ThreadImportService.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ManagedProjectFolders from "../../project/ManagedProjectFolders.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as HandoffImport from "../handoff/HandoffImport.ts";
import { Allowance } from "./Allowance.ts";
import * as Berths from "./Berths.ts";
import * as Cargo from "./Cargo.ts";
import * as Destination from "./Destination.ts";
import { git } from "./git.ts";
import { Landing } from "./Landing.ts";
import * as Logbook from "./Logbook.ts";
import { noteFor } from "./note.ts";
import * as Staging from "./Staging.ts";
import {
  adoptSession,
  leaveNote,
  linkPullRequests,
  placeAttachments,
  placeFiles,
  placeSiblings,
  quietly,
  showAttached,
} from "./unload.ts";
import { branchOf, checkoutOf } from "./workingTree.ts";

const isMcpFailure = Schema.is(OrchestratorMcpFailure);
const LOST_UPLOAD = / pending upload |^The upload was not found\./;

const refused = (message: string) =>
  Effect.fail(new OrchestratorMcpFailure({ code: "invalid_request", message }));

export const applying = Effect.gen(function* () {
  const stock = yield* HandoffGit.HandoffGit;
  const staging = yield* Staging.Staging;
  const path = yield* Path.Path;
  const processes = yield* VcsProcess.VcsProcess;
  const run = (cwd: string, args: ReadonlyArray<string>) =>
    git(cwd, args).pipe(Effect.provideService(VcsProcess.VcsProcess, processes));

  const apply: HandoffGit.HandoffGit["Service"]["apply"] = Effect.fn("Arrival.apply")(
    function* (input) {
      const cargo = yield* staging.staged(input.handoffId.slice(0, 32));
      if (cargo === null) return yield* stock.apply(input);
      const empty = yield* run(input.repoRoot, ["rev-parse", "--verify", "--quiet", "HEAD"]).pipe(
        Effect.as(false),
        Effect.orElseSucceed(() => true),
      );
      const sentAs = cargo.manifest.kept?.bundle ?? input.handoffId;
      const sent = { ...input, bundlePath: path.join(cargo.folder, `${sentAs}.bundle`) };
      const applied = yield* stock.apply(sent).pipe(
        Effect.catchTags({
          HandoffBranchDivergedError: () => stock.apply({ ...sent, branch: null }),
        }),
        Effect.provideService(Allowance, {
          exclude: () => Effect.succeed([]),
          timeoutMs: 30 * 60 * 1000,
          sentAs,
        }),
      );
      if (empty) {
        yield* run(input.repoRoot, ["symbolic-ref", "--short", "HEAD"]).pipe(
          Effect.flatMap((unborn) =>
            run(input.repoRoot, [
              "checkout",
              "--quiet",
              ...(unborn.trim() === input.branch ? ["-B", input.branch] : ["--detach"]),
              input.tip,
            ]),
          ),
          Effect.ignore,
        );
      }
      return applied;
    },
  );
  return { apply };
});

const layerImport = Layer.effect(
  HandoffImport.HandoffImport,
  Effect.gen(function* () {
    const stock = yield* HandoffImport.HandoffImport;
    const staging = yield* Staging.Staging;
    const berths = yield* Berths.Berths;
    const uploadOwners = yield* PendingUploadOwners.PendingUploadOwners;
    const folders = yield* ManagedProjectFolders.ManagedProjectFolders;
    const fileSystem = yield* FileSystem.FileSystem;
    const services = yield* Effect.context<FileSystem.FileSystem | VcsProcess.VcsProcess>();

    const landCheckout = Effect.fn("Arrival.landCheckout")(function* (
      { manifest, move }: Staging.Staged,
      input: Parameters<HandoffImport.HandoffImport["Service"]["applyBundle"]>[0],
    ) {
      const { folder, made } = yield* berths.land({
        source: move.source.environmentId,
        move: input.handoffId,
        root: input.repoRoot,
        checkout: manifest.checkout,
        unpacked: stock.applyBundle(input),
      });
      if (folder === made.worktreePath) return made;
      const projectFolder = yield* checkoutOf(input.repoRoot).pipe(
        Effect.orElseSucceed(() => input.repoRoot),
      );
      return {
        ...made,
        worktreePath: folder === projectFolder ? null : folder,
        branch: yield* branchOf(folder),
        undo: Effect.void,
      };
    });

    const destination: HandoffImport.HandoffImport["Service"]["destination"] = Effect.fn(
      "Arrival.destination",
    )(function* (input, uploadOwner) {
      if (!Cargo.isThere(input.projectId)) return yield* stock.destination(input, uploadOwner);
      const { handoffId } = input.source;
      const thread = yield* staging
        .landed(input.source, handoffId)
        .pipe(
          Effect.mapError(
            ({ message }) => new OrchestratorMcpFailure({ code: "orchestration_error", message }),
          ),
        );
      if (thread !== null) return { projectId: thread.projectId };
      const cargo = yield* staging.staged(handoffId);
      return cargo === null
        ? yield* refused(Cargo.FILES_GONE)
        : { projectId: cargo.move.projectId };
    });

    const applyBundle: HandoffImport.HandoffImport["Service"]["applyBundle"] = Effect.fn(
      "Arrival.applyBundle",
    )(function* (input) {
      const cargo = yield* staging.staged(input.handoffId);
      if (cargo !== null && !uploadOwners.isOwned(input.bundle.attachmentId)) {
        yield* uploadOwners.record(input.bundle.attachmentId, input.uploadOwner);
      }
      if (cargo?.move.kind === "repository") {
        return yield* landCheckout(cargo, input).pipe(Effect.provideContext(services));
      }
      if (cargo?.move.kind !== "scratch") return yield* stock.applyBundle(input);
      const folder = yield* folders
        .folderForThread({
          projectId: input.projectId,
          threadId: ThreadId.make(input.handoffId),
          text: cargo.manifest.title,
        })
        .pipe(Effect.catch((error) => refused(error.message)));
      if (Option.isNone(folder)) {
        return yield* refused("Could not create a No project folder.");
      }
      const undo = fileSystem.remove(folder.value, { recursive: true }).pipe(Effect.ignore);
      yield* Effect.gen(function* () {
        const sent = yield* Cargo.unpack(cargo.archive, "folder", folder.value);
        const written = new Set(yield* Cargo.walk(folder.value));
        if (sent.every((entry) => written.has(entry))) return;
        return yield* refused(
          "The destination cannot preserve all file names in this folder. Check for names that differ only by case.",
        );
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.catchTags({
          CargoArchiveError: ({ message }) => refused(message),
          PlatformError: ({ message }) => refused(message),
        }),
        Effect.onError(() => undo),
      );
      return { worktreePath: folder.value, branch: null, undo };
    });

    return HandoffImport.HandoffImport.of({ destination, applyBundle });
  }),
).pipe(Layer.provide(PendingUploadOwners.layer));

const settleIn = Effect.fn("Arrival.settleIn")(function* (
  cargo: Staging.Staged,
  move: string,
  shell: OrchestrationV2ThreadShell,
) {
  const berths = yield* Berths.Berths;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const logbook = yield* Logbook.Logbook;
  const projects = yield* ProjectService.ProjectService;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const path = yield* Path.Path;
  const { manifest } = cargo;
  const { workspaceRoot } = yield* projects
    .getById(cargo.move.projectId)
    .pipe(Effect.flatMap(Effect.fromOption));
  const cwd = shell.worktreePath ?? workspaceRoot;
  const lost: Array<string> = [];
  const differing = [...(yield* quietly("siblings", placeSiblings(cargo, move, shell.id), []))];
  let aside: string | null = null;
  if (cargo.move.kind === "folder") {
    const from = manifest.from.label.replace(/[^\p{L}\p{N}_-]+/gu, "-");
    const folder = path.join(workspaceRoot, `${Cargo.ASIDE}${from}`);
    const place = placeFiles(cargo, "folder", workspaceRoot, manifest.checkout, folder);
    const kept = yield* quietly("files", place, null);
    if (kept === null) lost.push("loose files (they could not be written here)");
    else if (kept.length > 0) aside = folder;
  }
  let copies: ReadonlyArray<string> = [];
  if (cargo.move.kind === "repository") {
    const folder = yield* checkoutOf(cwd).pipe(Effect.orElseSucceed(() => cwd));
    copies = yield* berths.copies(cargo.move.source.environmentId, folder, manifest.checkout);
    const place = placeFiles(cargo, "env/0", folder, manifest.checkout);
    const kept = yield* quietly("env", place, null);
    if (kept === null) lost.push("env files (they could not be written here)");
    else differing.push(...kept);
  }
  const session = yield* quietly("session", adoptSession(cargo, shell.id, cwd), null);
  const attachments = yield* quietly("attachments", placeAttachments(cargo, shell.id), {});
  const attached = yield* quietly("attached", showAttached(cargo, shell.id, attachments), []);
  yield* quietly("pull requests", linkPullRequests(cargo, shell), undefined);
  const { neighbours } = yield* logbook.thread(shell.id);
  const { label, platform } = yield* environment.getDescriptor;
  const { instanceId, model } = shell.modelSelection;
  const provider = (yield* registry.getProviders).find((one) => one.instanceId === instanceId);
  return noteFor({
    manifest,
    here: { label, platform: platform.os, driver: provider?.driver, model },
    cwd,
    branch: shell.branch,
    copies,
    neighbours,
    aside,
    differing,
    lost,
    session,
    attachments,
    attached,
  });
});

const layerLanding = Layer.effect(
  Landing,
  Effect.gen(function* () {
    const scope = yield* Scope.Scope;
    const destination = yield* Destination.Destination;
    const staging = yield* Staging.Staging;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const locks = yield* KeyedLock.make<string>();
    const services = yield* Effect.context<
      | Berths.Berths
      | EventSink.EventSinkV2
      | FileSystem.FileSystem
      | HandoffGit.HandoffGit
      | Logbook.Logbook
      | Path.Path
      | ProjectService.ProjectService
      | ProviderRegistry.ProviderRegistry
      | ServerConfig.ServerConfig
      | ServerEnvironment.ServerEnvironment
      | ServerSettings.ServerSettingsService
      | ThreadCommandExecutor.ThreadCommandExecutor
      | ThreadManagement.ThreadManagementService
      | VcsProcess.VcsProcess
    >();

    const landingOn =
      (
        stock: ThreadImportService.ThreadImportService["Service"],
      ): ThreadImportService.ThreadImportService["Service"]["importThread"] =>
      (input) => {
        const move = input.source.handoffId;
        const landing = Effect.gen(function* () {
          const cargo = yield* staging.staged(move);
          const landed = yield* staging
            .landed(input.source, move)
            .pipe(Effect.orElseSucceed(() => null));
          const { continuationPrompt, workspace, linkOrigin, ...thread } = input;
          const isTrusted = linkOrigin !== undefined && !linkOriginIsFenced(linkOrigin);
          if (cargo === null) {
            return landed !== null &&
              isTrusted &&
              landed.linkOrigin?.sessionId !== linkOrigin.sessionId
              ? { threadId: landed.id, projectId: landed.projectId, created: false, runId: null }
              : yield* stock.importThread(input);
          }
          if (landed === null && linkOrigin?.sessionId !== cargo.move.sessionId) {
            return yield* refused(
              "The files of this move were sent over another link. Move the thread again.",
            );
          }
          const modelSelection = yield* destination.selection(
            input.modelSelection,
            cargo.move.instanceId,
            cargo.manifest.from.agent?.driver,
          );
          const arriving = {
            ...thread,
            linkOrigin: landed?.linkOrigin ?? linkOrigin,
            modelSelection: landed?.modelSelection ?? modelSelection,
            ...(workspace === undefined || cargo.move.kind === "folder" ? {} : { workspace }),
          };
          const imported = yield* stock
            .importThread(arriving)
            .pipe(
              Effect.tapError((error) =>
                isMcpFailure(error) &&
                error.code !== "orchestration_error" &&
                !LOST_UPLOAD.test(error.message)
                  ? staging.discard(move)
                  : Effect.void,
              ),
            );
          const note = yield* quietly(
            "settle-in",
            Effect.gen(function* () {
              const shell = yield* threads.getThreadShell(imported.threadId);
              if (shell === null) return "";
              const written = yield* settleIn(cargo, move, shell);
              if (continuationPrompt === undefined) yield* leaveNote(shell, written);
              return written;
            }).pipe(Effect.provideContext(services)),
            "",
          );
          const continued =
            continuationPrompt === undefined
              ? imported
              : yield* stock.importThread({
                  ...arriving,
                  continuationPrompt: [
                    note.slice(
                      0,
                      Math.max(
                        0,
                        PROVIDER_SEND_TURN_MAX_INPUT_CHARS - 2 - continuationPrompt.length,
                      ),
                    ),
                    continuationPrompt,
                  ]
                    .filter(Boolean)
                    .join("\n\n"),
                });
          yield* staging.discard(move);
          return { ...continued, created: imported.created };
        });
        return locks
          .withLock(move, landing)
          .pipe(
            Effect.forkIn(scope),
            Effect.flatMap(Fiber.join),
            Effect.withSpan("Arrival.importThread"),
          );
      };

    return (stock: ThreadImportService.ThreadImportService["Service"]) =>
      ThreadImportService.ThreadImportService.of({ importThread: landingOn(stock) });
  }),
).pipe(Layer.provide(ThreadCommandExecutor.layer));

export const layer = Layer.merge(layerImport, layerLanding);
