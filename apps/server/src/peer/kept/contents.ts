import type { OrchestrationV2AppThread } from "@t3tools/contracts";
import { ProviderDriverKind } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as Cargo from "../cargo/Cargo.ts";
import * as Departure from "../cargo/Departure.ts";
import { entries, git, gitLine } from "../cargo/git.ts";
import { withoutNested } from "../cargo/nestedRepositories.ts";
import * as Pause from "../cargo/pause.ts";
import * as Transcript from "../cargo/Transcript.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import { withoutEarlier } from "./commands.ts";
import { throwawayOf } from "./throwaway.ts";
import type * as Wire from "./Wire.ts";
import { Copy } from "./Wire.ts";

interface Taking {
  readonly id: string;
  readonly stamp: string;
  readonly isWhole: boolean;
  readonly known: Wire.Kept | undefined;
  readonly stored: ReadonlySet<string>;
  readonly staging: string;
}

const encodeCopy = Schema.encodeEffect(Schema.fromJsonString(Copy));

const sumOf = Effect.fn("contents.sumOf")(function* (
  root: string,
  state: ReadonlyArray<string>,
  files: ReadonlyArray<string>,
) {
  const crypto = yield* Digest.Digest;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const parts = [root, ...state];
  for (const entry of [...new Set(files)].toSorted()) {
    const info = yield* Effect.option(fileSystem.lstat(path.join(root, entry)));
    const { mtime, size } = Option.getOrUndefined(info) ?? {};
    const at = mtime === undefined ? undefined : Option.getOrUndefined(mtime)?.getTime();
    parts.push(`${entry}\0${size}\0${at}`);
  }
  const sum = yield* crypto.digest(Digest.sha256, new TextEncoder().encode(parts.join("\n")));
  return Hex.encode(sum);
});

const stampOf = Effect.fn("contents.stampOf")(function* (topLevel: string) {
  const changed = entries(
    yield* git(topLevel, ["ls-files", "-z", "--others", "--modified", "--exclude-standard"]),
  );
  const env = yield* Departure.envFiles(topLevel);
  const state = [
    yield* git(topLevel, ["rev-parse", "HEAD", "--symbolic-full-name", "HEAD"]),
    yield* git(topLevel, ["diff-index", "--cached", "--raw", "-z", "HEAD"]),
  ];
  return yield* sumOf(topLevel, state, [...changed, ...env]);
});

const baseOf = Effect.fn("contents.baseOf")(function* (topLevel: string) {
  for (const name of ["HEAD", "main", "master"]) {
    const found = yield* gitLine(topLevel, [
      "rev-parse",
      "--verify",
      "--quiet",
      `refs/remotes/origin/${name}^{commit}`,
    ]).pipe(Effect.option);
    if (Option.isSome(found)) return found.value;
  }
  return null;
});

const folderOf = Effect.fn("contents.folderOf")(function* (
  thread: OrchestrationV2AppThread,
  ordered: Effect.Success<ReturnType<typeof Departure.orderFor>>,
  cwd: string,
  archive: string,
  { id, staging, stored }: Taking,
) {
  const checkouts = yield* HandoffGit.HandoffGit;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const takenAt = DateTime.formatIso(yield* DateTime.now);
  const { kind } = ordered.order;
  const topLevel =
    kind === "repository" ? yield* gitLine(cwd, ["rev-parse", "--show-toplevel"]) : null;
  const before = topLevel === null ? null : yield* stampOf(topLevel);
  if (before !== null && stored.has(before)) {
    return { folder: null, storedFolder: { stamp: before, takenAt } };
  }
  const input = {
    cwd,
    handoffId: id,
    outDir: staging,
    trackedFolders: ordered.project.trackedFolders ?? [],
    extras: [],
  };
  const described = yield* Departure.describe(thread, ordered, input, checkouts.canPack);
  const loose = kind === "scratch" ? thread.worktreePath : cwd;
  const files =
    topLevel !== null || loose === null
      ? []
      : (yield* Departure.folderFiles(
          loose,
          path.join(staging, "listing.git"),
          kind,
          checkouts.canPack,
          described.seen,
        )).files;
  const stamp = before ?? (yield* sumOf(cwd, [], files));
  if (stored.has(stamp)) return { folder: null, storedFolder: { stamp, takenAt } };
  const env =
    topLevel === null
      ? undefined
      : yield* throwawayOf(topLevel, path.join(staging, "throwaway.git"));
  const base = topLevel === null ? null : yield* baseOf(topLevel);
  const { main, packed, stayed } = yield* Departure.load(
    checkouts,
    input,
    described,
    null,
    {
      exclude: yield* withoutNested,
      maxBytes: Cargo.MAX_BYTES,
      timeoutMs: 30 * 60 * 1000,
      bundleArgs: ["-c", "core.bigFileThreshold=1m"],
      envOf: (at) => (at === topLevel || at === cwd ? env : undefined),
      ...(base === null ? {} : { known: [base] }),
    },
    staging,
  );
  const isEmpty = !(yield* fileSystem.exists(archive));
  const bytes = isEmpty ? 0 : Number((yield* fileSystem.stat(archive)).size) - 1024;
  const folder = { id, stamp, bytes, takenAt, packed, checkout: main, stayed };
  return { folder, storedFolder: null };
});

const sessionOf = Effect.fn("contents.sessionOf")(function* (
  thread: OrchestrationV2AppThread,
  archive: string,
  { known, staging }: Taking,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { providerThreads } = yield* threads.getThreadRecords(thread.id, ["providerThreads"]);
  const active = providerThreads.find(({ id }) => id === thread.activeProviderThreadId);
  const nativeId = active?.nativeThreadRef?.nativeId ?? null;
  if (active?.providerInstanceId !== thread.modelSelection.instanceId || nativeId === null) {
    return null;
  }
  const provider = yield* Departure.providerOf(active.providerInstanceId);
  const takenAt = DateTime.formatIso(yield* DateTime.now);
  const found = yield* Transcript.collect(provider?.continuation?.groupKey, nativeId);
  if (found === null) return null;
  const tails = path.join(staging, "tails");
  const files: Record<string, { offset: number; size: number; sha256: string }> = {};
  const grown: Array<string> = [];
  for (const entry of found.paths) {
    const file = path.join(found.cwd, entry);
    const info = yield* fileSystem.stat(file);
    if (info.type !== "File") continue;
    const size = Number(info.size);
    const before = known?.session[entry];
    const isGrown =
      before !== undefined &&
      before.size > 0 &&
      before.size <= size &&
      (yield* Cargo.digest(file, before.size)) === before.sha256;
    const offset = isGrown ? before.size : 0;
    const sha256 = isGrown && offset === size ? before.sha256 : yield* Cargo.digest(file, size);
    files[entry] = { offset, size, sha256 };
    if (size === offset) continue;
    const tail = path.join(tails, entry);
    yield* fileSystem.makeDirectory(path.dirname(tail), { recursive: true });
    yield* fileSystem
      .stream(file, { offset, bytesToRead: size - offset })
      .pipe(Stream.run(fileSystem.sink(tail)));
    grown.push(entry);
  }
  yield* Cargo.pack(archive, "session", tails, grown);
  return {
    nativeId,
    headId: active.nativeConversationHeadRef?.nativeId ?? null,
    metadata: active.nativeMetadata ?? null,
    takenAt,
    files,
  };
});

const queuedIn = Effect.fn("contents.queuedIn")(function* (
  threadId: OrchestrationV2AppThread["id"],
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], { runStatuses: ["queued"] });
  const queued = runs.flatMap(({ id, status }) => (status === "queued" ? [id] : []));
  if (queued.length === 0) return [];
  const { messages } = yield* threads.getThreadRecords(threadId, ["messages"], {
    messageRunIds: queued,
    messageRoles: ["user"],
  });
  return messages.map((message) => ({
    message,
    kind: Pause.isNotice(message) ? ("notice" as const) : ("queued" as const),
  }));
});

export const take = Effect.fn("contents.take")(function* (
  threadId: OrchestrationV2AppThread["id"],
  taking: Taking,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const handoffs = yield* ThreadHandoff.ThreadHandoff;
  const checkouts = yield* HandoffGit.HandoffGit;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const archive = path.join(taking.staging, "cargo.tar");
  const takenAt = DateTime.formatIso(yield* DateTime.now);
  const { thread } = yield* threads.getThreadRecords(threadId, []);
  const shell = yield* threads.getThreadShell(threadId);
  const messages = yield* handoffs.transcript(threadId);
  const project = Option.getOrUndefined(yield* projects.getById(thread.projectId));
  const own = thread.worktreePath;
  const cwd =
    own !== null && (yield* fileSystem.exists(own)) ? own : (project?.workspaceRoot ?? own ?? "/");

  const { instanceId } = thread.modelSelection;
  const provider = yield* Departure.providerOf(instanceId);
  const homeless: Copy["order"] = {
    source: { environmentId: yield* environment.getEnvironmentId, threadId },
    driver: provider?.driver ?? ProviderDriverKind.make(instanceId),
    instanceId,
    kind: "scratch",
    title: project?.title ?? "No project",
    name: "thread",
    key: null,
    url: null,
    commits: [],
    subdirectory: null,
    chosen: null,
    repositories: [],
  };
  const ordered = yield* Effect.result(Departure.orderFor(thread, null, cwd, checkouts.canPack));
  const order = Result.isSuccess(ordered) ? ordered.success.order : homeless;
  const absent = { folder: null, storedFolder: null, problem: null };
  const { folder, storedFolder, problem } =
    !taking.isWhole || project === undefined
      ? absent
      : yield* Effect.fromResult(ordered).pipe(
          Effect.flatMap((found) => folderOf(thread, found, cwd, archive, taking)),
          Effect.map((found) => ({ ...found, problem: null })),
          Effect.catchCause((cause) =>
            Effect.logInfo("The folder of a thread was not copied", { threadId, cause }).pipe(
              Effect.as({
                ...absent,
                problem: Option.match(Cause.findErrorOption(cause), {
                  onNone: () => "It could not be packed.",
                  onSome: ({ message }) =>
                    message
                      .replace("a move carries", "a copy carries")
                      .replace(/ Try moving again\.$/, "")
                      .replace(/, then (?:move|hand off) again\.$/, " first."),
                }),
              }),
            ),
          ),
        );
  if (folder === null) yield* fileSystem.remove(archive, { force: true });
  const session = taking.isWhole
    ? yield* sessionOf(thread, archive, taking).pipe(
        Effect.catchCause((cause) =>
          Effect.logInfo("The session of a thread was not copied", { threadId, cause }).pipe(
            Effect.as(null),
          ),
        ),
      )
    : null;
  const { label, platform } = yield* environment.getDescriptor;
  const isOwnWork = ({ origin }: { readonly origin: string }) => origin !== "app_owned";
  const listed = shell?.pendingBackgroundTasks ?? [];
  const nameOf = ({ description, taskId }: (typeof listed)[number]) => description ?? taskId;
  const current = new Set((yield* withoutEarlier(threadId, listed)).map(nameOf));
  const earlier = new Set(listed.map(nameOf).filter((name) => !current.has(name)));
  const copy: Copy = {
    stamp: taking.stamp,
    isWhole: taking.isWhole,
    takenAt,
    order: { ...order, commits: order.key === null ? order.commits.slice(0, 100) : [] },
    title: thread.title.trim().slice(0, 512) || "Thread",
    group: thread.group ?? null,
    modelSelection: thread.modelSelection,
    runtimeMode: thread.runtimeMode,
    interactionMode: thread.interactionMode,
    lastActivityAt: DateTime.formatIso(shell?.updatedAt ?? thread.updatedAt),
    messages,
    from: { label, platform: platform.os, cwd },
    stayed: yield* Departure.leftBehind(threadId),
    stopped: (yield* Pause.atWork(threadId, isOwnWork)).filter((name) => !earlier.has(name)),
    subagents: yield* Departure.subagentsOf(threadId, [], isOwnWork),
    waiting: yield* Departure.packMessages(archive, yield* queuedIn(threadId)),
    pullRequests: Departure.pullRequestsOf(thread),
    folder,
    storedFolder,
    session,
  };
  yield* fileSystem.writeFileString(
    path.join(taking.staging, "manifest.json"),
    yield* encodeCopy(copy),
  );
  yield* Cargo.pack(archive, "bundle", taking.staging, ["manifest.json"]);
  return { archive, messages, problem };
});
