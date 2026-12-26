import {
  CommandId,
  ContextHandoffId,
  EventId,
  ProviderThreadId,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2ThreadShell,
} from "@t3tools/contracts/orchestrationV2";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { remapComposerContextAttachments } from "@t3tools/shared/composerContextReferences";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import { attachmentRelativePath, createAttachmentId } from "../../attachmentStore.ts";
import * as ServerConfig from "../../config.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProviderRegistry from "../../provider/ProviderRegistry.ts";
import * as ServerSettings from "../../serverSettings.ts";
import { resolveWorktreesDirectory } from "../../worktreesDirectory.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as Berths from "./Berths.ts";
import * as Cargo from "./Cargo.ts";
import { git } from "./git.ts";
import * as Logbook from "./Logbook.ts";
import type * as Staging from "./Staging.ts";
import * as Transcript from "./Transcript.ts";
import { branchOf } from "./workingTree.ts";

export const quietly = <A, E, R>(step: string, effect: Effect.Effect<A, E, R>, otherwise: A) =>
  effect.pipe(
    Effect.catchCause(() =>
      Effect.logWarning("peer-cargo.arrival-step-failed", { step }).pipe(Effect.as(otherwise)),
    ),
  );

const LINK = "link to ";
const markOf = Effect.fn("unload.markOf")(function* (file: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const info = Option.getOrUndefined(yield* Effect.option(fileSystem.lstat(file)));
  if (info?.type === "SymbolicLink") return `${LINK}${yield* fileSystem.readLink(file)}`;
  return info?.type === "File" ? yield* Cargo.digest(file) : info?.type;
});

const put = Effect.fn("unload.put")(function* (from: string, to: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const part = `${to}.t3-part`;
  yield* fileSystem.makeDirectory(path.dirname(to), { recursive: true });
  yield* fileSystem.remove(part, { force: true });
  if ((yield* fileSystem.lstat(from)).type === "SymbolicLink") {
    yield* fileSystem.symlink(yield* fileSystem.readLink(from), part);
  } else {
    yield* fileSystem.copyFile(from, part);
  }
  yield* fileSystem.rename(part, to);
});

export const placeFiles = Effect.fn("unload.placeFiles")(function* (
  cargo: Staging.Staged,
  prefix: string,
  folder: string,
  checkout: typeof Cargo.Checkout.Type,
  aside?: string,
) {
  const berths = yield* Berths.Berths;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { environmentId } = cargo.move.source;
  const bases = yield* berths.bases(environmentId, folder, checkout);
  const arrived = path.join(cargo.folder, "files");
  yield* fileSystem.remove(arrived, { recursive: true, force: true });
  yield* fileSystem.makeDirectory(arrived, { mode: 0o700 });
  yield* Cargo.unpack(cargo.archive, prefix, arrived);
  if (aside !== undefined) yield* fileSystem.remove(aside, { recursive: true, force: true });

  const files: Record<string, string> = {};
  const differing: Array<string> = [];
  for (const entry of yield* Cargo.walk(arrived)) {
    const incoming = path.join(arrived, entry);
    const present = path.join(folder, entry);
    const theirs = yield* markOf(incoming);
    if (theirs === undefined || theirs === "Directory") continue;
    const mine = yield* markOf(present);
    const isSame =
      mine === theirs ||
      (mine?.startsWith(LINK) === true &&
        (yield* Cargo.digest(present).pipe(Effect.orElseSucceed(() => mine))) === theirs);
    const isOutdated = mine === undefined || bases.some((base) => base[entry] === mine);
    if (
      isSame ||
      (isOutdated &&
        (yield* put(incoming, present).pipe(
          Effect.as(true),
          Effect.orElseSucceed(() => false),
        )))
    ) {
      files[entry] = theirs;
      continue;
    }
    differing.push(entry);
    if (aside !== undefined) yield* put(incoming, path.join(aside, entry));
  }
  yield* fileSystem.remove(arrived, { recursive: true, force: true });
  yield* berths.record(environmentId, folder, checkout, files);
  return differing;
});

export const placeSiblings = Effect.fn("unload.placeSiblings")(function* (
  cargo: Staging.Staged,
  move: string,
  threadId: ThreadId,
) {
  const berths = yield* Berths.Berths;
  const checkouts = yield* HandoffGit.HandoffGit;
  const config = yield* ServerConfig.ServerConfig;
  const settings = yield* ServerSettings.ServerSettingsService;
  const logbook = yield* Logbook.Logbook;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { worktreesDirectory } = yield* settings.getSettings;
  const home = yield* HostProcess.HomeDirectory;
  const parent =
    resolveWorktreesDirectory(worktreesDirectory, config.worktreesDir, path, home) ??
    config.worktreesDir;
  const differing: Array<string> = [];
  for (const [position, sibling] of cargo.manifest.siblings.entries()) {
    const { branch, path: there, snapshot, tip, title, within } = sibling;
    const root = cargo.move.roots[there];
    const { neighbours } = yield* logbook.thread(threadId);
    if (neighbours[there] !== undefined || root === undefined) continue;
    const index = position + 1;
    const name = `moved-${move.slice(0, 8)}${index === 1 ? "" : `-${index}`}`;
    const worktree = path.join(parent, path.basename(root), name);
    const unpacked = Effect.gen(function* () {
      if (yield* fileSystem.exists(worktree)) {
        yield* git(root, ["worktree", "remove", "--force", worktree]).pipe(Effect.ignore);
      }
      yield* checkouts.apply({
        repoRoot: root,
        worktreePath: worktree,
        handoffId: `${move}-${index}`,
        bundlePath: "",
        branch,
        tip,
        snapshot,
      });
      return { worktreePath: worktree };
    });
    const landed = yield* berths
      .land({ source: cargo.move.source.environmentId, move, root, checkout: sibling, unpacked })
      .pipe(
        Effect.match({
          onSuccess: ({ folder }) => ({ folder, reason: null }),
          onFailure: ({ message }) => ({ folder: null, reason: message }),
        }),
      );
    const { folder, reason } = landed;
    let copies: ReadonlyArray<string> = [];
    if (folder !== null) {
      copies = yield* berths.copies(cargo.move.source.environmentId, folder, sibling);
      const env = placeFiles(cargo, `env/${index}`, folder, sibling);
      const kept = yield* quietly("env", env, ["the env files"]);
      differing.push(...kept.map((entry) => path.join(folder, entry)));
    }
    const neighbour = {
      path: folder,
      branch: folder === null ? null : yield* branchOf(folder),
      reason,
      title,
      within,
      copies,
    };
    yield* logbook.noteThread(threadId, (entry) => ({
      ...entry,
      neighbours: { ...entry.neighbours, [there]: neighbour },
    }));
  }
  return differing;
});

export const adoptSession = Effect.fn("unload.adoptSession")(function* (
  cargo: Staging.Staged,
  threadId: ThreadId,
  cwd: string,
) {
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const sink = yield* EventSink.EventSinkV2;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { session } = cargo.manifest;
  const { instanceId } = cargo.move;
  const provider = (yield* registry.getProviders).find((one) => one.instanceId === instanceId);
  if (session === null || provider === undefined) return null;
  const arrived = path.join(cargo.folder, "session");
  yield* fileSystem.makeDirectory(arrived, { recursive: true, mode: 0o700 });
  yield* Cargo.unpack(cargo.archive, "session", arrived, { secret: true });
  const key = provider.continuation?.groupKey;
  const placed = yield* Transcript.place(key, session.nativeId, cwd, arrived);
  if (placed === null) return null;
  const { driver } = provider;
  yield* threadCommands.withLock(
    threadId,
    Effect.gen(function* () {
      const { thread, providerThreads, runs } = yield* threads.getThreadRecords(threadId, [
        "providerThreads",
        "runs",
      ]);
      if (providerThreads.length > 0 || runs.length > 0) return;
      const now = yield* DateTime.now;
      const id = ProviderThreadId.make(`provider-thread:moved:${threadId}`);
      const strong = (nativeId: string) => ({ driver, nativeId, strength: "strong" as const });
      yield* sink.write({
        events: [
          {
            id: EventId.make(`peer-cargo:provider-thread:${threadId}`),
            type: "provider-thread.updated",
            threadId,
            driver,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: {
              id,
              driver,
              providerInstanceId: instanceId,
              providerSessionId: null,
              appThreadId: threadId,
              ownerNodeId: null,
              nativeThreadRef: strong(session.nativeId),
              nativeConversationHeadRef: session.headId === null ? null : strong(session.headId),
              nativeMetadata: session.metadata,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            },
          },
          {
            id: EventId.make(`peer-cargo:thread:${threadId}:session`),
            type: "thread.metadata-updated",
            threadId,
            providerInstanceId: thread.providerInstanceId,
            occurredAt: now,
            payload: { ...thread, activeProviderThreadId: id, updatedAt: now },
          },
        ],
      });
    }),
  );
  return placed;
});

export const leaveNote = Effect.fn("unload.leaveNote")(function* (
  { id: threadId, providerInstanceId }: OrchestrationV2ThreadShell,
  text: string,
) {
  const sink = yield* EventSink.EventSinkV2;
  const now = yield* DateTime.now;
  const runId = IdAllocator.derive.run({ threadId, ordinal: 1 });
  yield* sink.write({
    events: [
      {
        id: EventId.make(`peer-cargo:note:${threadId}`),
        type: "context-handoff.updated",
        threadId,
        runId,
        providerInstanceId,
        occurredAt: now,
        payload: {
          id: ContextHandoffId.make(`context-handoff:moved:${threadId}`),
          threadId,
          targetRunId: runId,
          fromProviderThreadIds: [],
          toProviderThreadId: ProviderThreadId.make(`provider-thread:moved:${threadId}`),
          coveredRunOrdinals: { from: 1, to: 1 },
          strategy: "delta_since_target_last_seen",
          status: "ready",
          summaryMessageId: null,
          summaryText: text,
          history: {
            messages: [
              {
                role: "user",
                text: text.slice(0, 40_000),
                threadId,
                runId: null,
                itemId: TurnItemId.make(`peer-cargo:note:${threadId}`),
                providerThreadId: null,
                status: "completed",
                kind: "user_message",
              },
            ],
            coverage: "What T3 Code says about the copy this thread goes on from.",
            omittedItems: 0,
          },
          createdByProviderInstanceId: null,
          createdAt: now,
          updatedAt: now,
        },
      },
    ],
  });
});

export const placeAttachments = Effect.fn("unload.placeAttachments")(function* (
  cargo: Staging.Staged,
  threadId: ThreadId,
) {
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const placed: Record<string, string> = {};
  const { attached = [], waiting } = cargo.manifest;
  const sent = [
    ...waiting.flatMap(({ files }) => files.map(({ stored }) => stored)),
    ...attached.flatMap(({ attachments }) =>
      attachments.flatMap((one) => attachmentRelativePath(one) ?? []),
    ),
  ];
  if (sent.length === 0) return placed;
  const arrived = path.join(cargo.folder, "attachments");
  yield* fileSystem.makeDirectory(arrived, { recursive: true, mode: 0o700 });
  yield* Cargo.unpack(cargo.archive, "attachments", arrived, { secret: true });
  for (const stored of new Set(sent)) {
    const extension = path.extname(stored);
    const id = createAttachmentId(threadId, extension);
    if (id === null) continue;
    const target = path.join(attachmentsDir, `${id}${extension}`);
    const isThere = yield* put(path.join(arrived, stored), target).pipe(
      Effect.as(true),
      Effect.orElseSucceed(() => false),
    );
    if (isThere) placed[stored] = target;
  }
  return placed;
});

export const showAttached = Effect.fn("unload.showAttached")(function* (
  { manifest: { attached = [] } }: Staging.Staged,
  threadId: ThreadId,
  placed: Readonly<Record<string, string>>,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const sink = yield* EventSink.EventSinkV2;
  const path = yield* Path.Path;
  if (attached.length === 0) return [];
  const { messages, turnItems } = yield* threads.getThreadRecords(
    threadId,
    ["messages", "turnItems"],
    { messageRoles: ["user"], turnItemTypes: ["user_message"] },
  );
  const now = yield* DateTime.now;
  const shown: Array<{ readonly name: string; readonly path: string; readonly text: string }> = [];
  const events: Array<OrchestrationV2DomainEvent> = [];
  for (const { attachments, context, createdAt } of attached.toReversed()) {
    const message = messages.find(
      (one) => one.runId === null && DateTime.Equivalence(one.createdAt, createdAt),
    );
    const item = turnItems.find(
      (one) => one.type === "user_message" && one.messageId === message?.id,
    );
    if (message === undefined || item?.type !== "user_message") continue;
    const here = attachments.flatMap((before) => {
      const target = placed[attachmentRelativePath(before) ?? ""];
      if (target === undefined) return [];
      return [{ before, target, after: { ...before, id: path.parse(target).name } }];
    });
    if (here.length === 0) continue;
    const parts = message.text.split("\n\n");
    for (const { before } of here) {
      const at = parts.lastIndexOf(`(Attached on the other machine: ${before.name})`);
      if (at !== -1) parts.splice(at, 1);
    }
    const before = here.map((one) => one.before);
    const after = here.map((one) => one.after);
    const text = parts.join("\n\n");
    const update = {
      text,
      attachments: after,
      context: remapComposerContextAttachments(context, before, after),
    };
    const common = { threadId, occurredAt: now };
    events.push(
      {
        ...common,
        id: EventId.make(`peer-cargo:attached:${message.id}`),
        type: "message.updated",
        payload: { ...message, ...update },
      },
      {
        ...common,
        id: EventId.make(`peer-cargo:attached:${item.id}`),
        type: "turn-item.updated",
        payload: { ...item, ...update },
      },
    );
    shown.push(...here.map((one) => ({ name: one.before.name, path: one.target, text })));
  }
  if (events.length > 0) yield* sink.write({ events });
  return shown;
});

export const linkPullRequests = Effect.fn("unload.linkPullRequests")(function* (
  { manifest }: Staging.Staged,
  { id: threadId }: OrchestrationV2ThreadShell,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  for (const { source, url, watch, ...key } of manifest.pullRequests) {
    const command = {
      ...key,
      commandId: CommandId.make(
        `command:peer-cargo:${threadId}:${key.host}/${key.repository}#${key.number}`,
      ),
      threadId,
    };
    yield* threads.dispatch(
      watch === null
        ? { ...command, type: "thread.pull-request.link", url, source }
        : {
            ...command,
            ...watch,
            type: "thread.pull-request.watch",
            watching: true,
            link: { url, source },
          },
    );
  }
});
