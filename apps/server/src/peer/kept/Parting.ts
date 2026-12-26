// oxlint-disable effecttsgo/node-builtin-import -- hashes strings without copying them.
import * as NodeCrypto from "node:crypto";

import { CommandId, type EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  linkOriginIsFenced,
  type OrchestrationV2AppThread,
  type OrchestrationV2ThreadHandoff,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpImportedMessage } from "@t3tools/contracts/orchestratorMcp";
import { backgroundWorkHoldsCompletion } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ServerEnvironment from "../../environment/ServerEnvironment.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderRuntimeRecovery from "../../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import { restartContinuationRun } from "../../orchestration-v2/RestartContinuation.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { backgroundTasksOf } from "../cargo/pause.ts";
import * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import { withoutEnded } from "./commands.ts";
import { queuedIn } from "./contents.ts";
import { remoteTasks, unfinished } from "./family.ts";
import * as MainServer from "./MainServer.ts";
import { leaveNotice, placeOf, wentOnInBoth } from "./notice.ts";
import * as Wire from "./Wire.ts";

export const markOf = ({ role, text }: OrchestratorMcpImportedMessage) =>
  `${role}:${NodeCrypto.hash("sha256", text, "base64")}`;

const NEWER_BYTES = 512 * 1024;

const encodeGoodbye = Schema.encodeEffect(Schema.fromJsonString(Wire.Goodbye));
const decodeFarewell = Schema.decodeEffect(Schema.fromJsonString(Wire.Farewell));
const encodeMessages = Schema.encodeSync(
  Schema.fromJsonString(Schema.Array(OrchestratorMcpImportedMessage)),
);

const isHeld = (
  handoff: OrchestrationV2ThreadHandoff | undefined,
): handoff is Extract<OrchestrationV2ThreadHandoff, { readonly state: "departing" }> =>
  handoff?.state === "departing" && handoff.held === true && handoff.confirmingImport !== true;

const setHandoff = Effect.fn("Parting.setHandoff")(function* (
  threadId: ThreadId,
  step: string,
  expected: OrchestrationV2ThreadHandoff["state"] | null,
  handoff: OrchestrationV2ThreadHandoff | null,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  yield* threads.dispatch({
    type: "thread.handoff.update",
    commandId: CommandId.make(`command:kept:${threadId}:${step}`),
    threadId,
    expected,
    handoff,
  });
});

const isUnfinished = Effect.fn("Parting.isUnfinished")(function* (threadId: ThreadId) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projection = yield* projections.getRuntimeRecoveryProjection(threadId);
  let isLeftOver = false;
  const providerThreads = yield* Effect.forEach(projection.providerThreads, (thread) =>
    Effect.gen(function* () {
      const listed = thread.pendingBackgroundTasks ?? [];
      const pendingBackgroundTasks = yield* withoutEnded(threadId, listed);
      isLeftOver ||= pendingBackgroundTasks.length < listed.length;
      return { ...thread, pendingBackgroundTasks };
    }),
  );
  if (!isLeftOver) return true;
  const now = yield* DateTime.now;
  return restartContinuationRun({ ...projection, providerThreads }, now) !== undefined;
});

const leaving = Effect.gen(function* () {
  const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const environment = yield* ServerEnvironment.ServerEnvironment;
  const own = yield* environment.getEnvironmentId;
  const found = new Map<ThreadId, string>();
  const children = new Map<ThreadId, Wire.Goodbye["children"][number]>();
  const running = yield* Effect.filter(
    (yield* recovery.continuations).map(({ threadId }) => threadId),
    (threadId) => isUnfinished(threadId).pipe(Effect.orElseSucceed(() => true)),
  );
  const waiting = (yield* remoteTasks).flatMap(({ parent }) =>
    parent.archivedAt === null && parent.deletedAt === null && parent.settledOverride !== "settled"
      ? [parent.id]
      : [],
  );
  const pending = [...running, ...waiting];
  for (const threadId of pending) {
    if (found.has(threadId)) continue;
    const { thread, subagents } = yield* threads.getThreadRecords(
      threadId,
      ["subagents"],
      unfinished,
    );
    const { parentThreadId, relationshipToParent } = thread.lineage;
    const parent = relationshipToParent === "subagent" ? parentThreadId : null;
    if (parent !== null) {
      const { subagents: awaited } = yield* threads.getThreadRecords(parent, ["subagents"], {
        ...unfinished,
        subagentChildThreadIds: [threadId],
      });
      if (awaited.length > 0) pending.push(parent);
    }
    const isMoving = thread.handoff !== undefined && thread.handoff.state !== "failed";
    const isFenced = thread.linkOrigin !== undefined && linkOriginIsFenced(thread.linkOrigin);
    if (isMoving || isFenced) continue;
    found.set(threadId, DateTime.formatIso(thread.updatedAt));
    for (const { childThreadId, origin, prompt, remoteChild, title } of subagents) {
      const there = remoteChild?.threadId ?? childThreadId;
      if (origin !== "app_owned" || there === null) continue;
      children.set(there, {
        parentThreadId: threadId,
        environmentId: remoteChild?.environmentId ?? own,
        threadId: there,
        title: title ?? prompt.trim().slice(0, 120),
      });
    }
  }
  return { found, children: [...children.values()] };
});

const newerThan = (
  marks: ReadonlyArray<string> | null,
  now: ReadonlyArray<OrchestratorMcpImportedMessage>,
) => {
  if (marks === null) return { position: 0, messages: now };
  let position = 0;
  while (
    position < marks.length &&
    position < now.length &&
    marks[position] === markOf(now[position]!)
  ) {
    position++;
  }
  return { position, messages: now.slice(position) };
};

export const held = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { threadIds } = yield* projections.getPendingHandoffSnapshot();
  const found = yield* Effect.forEach(threadIds, (threadId) =>
    Effect.map(threads.getThreadRecords(threadId, []), ({ thread: { handoff } }) =>
      isHeld(handoff) ? [{ ...handoff, threadId }] : [],
    ),
  );
  return found.flat();
});

export const releaseAll = Effect.fn("Parting.releaseAll")(function* (main: EnvironmentId) {
  for (const { environmentId, handoffId, label, threadId } of yield* held) {
    if (environmentId !== main) continue;
    yield* leaveNotice(
      threadId,
      `kept:${handoffId}`,
      `This thread was held to go on on ${label}, but the link to ${label} is gone. It goes on here. Whether it also went on there is not known.`,
    );
    yield* setHandoff(threadId, `${handoffId}:release`, "departing", null);
  }
});

const tellGiver = (
  { id, title }: OrchestrationV2AppThread,
  departed: Extract<OrchestrationV2ThreadHandoff, { readonly state: "departed" }>,
) =>
  leaveNotice(
    id,
    `kept:${departed.handoffId}`,
    `This task went on on ${departed.label}: ${placeOf(departed, title)}. Its result does not come here. Read it there with t3_thread_read.`,
  );

const clearQueue = Effect.fn("Parting.clearQueue")(function* (threadId: ThreadId, label: string) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  for (const { kind, message } of yield* queuedIn(threadId)) {
    if (message.runId === null) continue;
    if (kind === "queued") {
      const files = message.attachments.map(({ name }) => name);
      yield* leaveNotice(
        threadId,
        `kept:${message.runId}`,
        `This was still queued here when the thread went on on ${label}: ${[message.text, ...files].filter(Boolean).join(", ")}`,
      );
    }
    yield* threads.dispatch({
      type: "queued-run.cancel",
      commandId: CommandId.make(`command:kept:${message.runId}:cancel`),
      threadId,
      runId: message.runId,
    });
  }
});

export const clearQueues = Effect.gen(function* () {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { threads: shells } = yield* threads.getShellSnapshot({ activityCandidatesOnly: true });
  for (const { handoff, id } of shells) {
    if (handoff?.state === "departed") yield* clearQueue(id, handoff.label);
  }
});

interface Presence {
  readonly startedAt: number;
  readonly awakeSince: number;
}

const letGo = Effect.fn("Parting.letGo")(
  function* (threadId: ThreadId) {
    const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const { providerThreads } = yield* threads.getThreadRecords(threadId, ["providerThreads"]);
    for (const id of new Set(providerThreads.flatMap((one) => one.providerSessionId ?? []))) {
      const session = Option.getOrUndefined(yield* sessions.get(id));
      const { supportsMultipleProviderThreadsPerSession: isShared } =
        session?.providerSession.capabilities.sessions ?? {};
      if (isShared !== false) continue;
      yield* sessions.release({ providerSessionId: id, reason: "server_shutdown" });
    }
  },
  Effect.ignoreCause({ log: true }),
);

const stop = Effect.fn("Parting.stop")(function* (threadId: ThreadId, copy: string) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  yield* letGo(threadId);
  yield* threads.dispatch({
    type: "thread.stop",
    commandId: CommandId.make(`command:kept:${threadId}:${copy}:stop`),
    threadId,
    stopDelegatedTasks: false,
  });
});

const settleOne = Effect.fn("Parting.settleOne")(function* (
  main: EnvironmentId,
  label: string,
  { awakeSince, startedAt }: Presence,
  {
    copy,
    knownUntil,
    movedTo,
    state,
    threadId,
  }: Extract<Wire.Welcome["threads"][number], { readonly copy: string }>,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { thread, messages, runs } = yield* threads.getThreadRecords(threadId, [
    "messages",
    "runs",
  ]);
  const { handoff } = thread;
  const isMoved = handoff?.state === "departed" && handoff.threadId === movedTo;
  const since = DateTime.makeUnsafe(knownUntil).epochMilliseconds;
  const tasks = yield* withoutEnded(threadId, yield* backgroundTasksOf(threadId));
  const isRunning =
    backgroundWorkHoldsCompletion(tasks) ||
    runs.some(({ completedAt, status }) => completedAt === null && status !== "queued");
  const wentOn =
    messages.some(({ updatedAt }) => updatedAt.epochMilliseconds > since) ||
    (awakeSince < since && isRunning);
  if (state === "deleted") {
    if (isMoved || isHeld(handoff)) {
      yield* leaveNotice(
        threadId,
        `kept:${copy}`,
        `This thread went on on ${label} and was deleted there. Here it is as it was before. Send a message to continue.`,
      );
      yield* stop(threadId, copy);
      yield* setHandoff(threadId, `${copy}:back`, handoff.state, null);
    }
    return { threadId, copy, outcome: "deleted" as const };
  }
  const there = { environmentId: main, threadId: movedTo };
  if (!isMoved && wentOn && !isHeld(handoff)) {
    const isAsked = messages.some(
      ({ createdAt, createdBy, role, scheduledTaskId }) =>
        role === "user" &&
        createdBy === "user" &&
        scheduledTaskId === undefined &&
        createdAt.epochMilliseconds > since,
    );
    const waits = awakeSince >= since && !isAsked;
    if (waits) yield* clearQueue(threadId, label);
    yield* leaveNotice(
      threadId,
      `kept:${copy}`,
      waits
        ? `This thread went on on ${label}: ${formatThreadLink(there, thread.title)}. The last answers here are not known there. Send a message to continue here.`
        : wentOnInBoth(label, there, thread.title),
    );
    if (waits) yield* stop(threadId, copy);
    return { threadId, copy, outcome: "both" as const };
  }
  yield* clearQueue(threadId, label);
  if (!isMoved) {
    const departed = { ...there, state: "departed" as const, handoffId: copy, label };
    const isLive = startedAt < since && isRunning;
    const isTask = thread.lineage.relationshipToParent === "subagent";
    if (thread.delegatedFrom != null || (isLive && isTask)) yield* tellGiver(thread, departed);
    if (isLive) yield* stop(threadId, copy);
    yield* setHandoff(threadId, `${copy}:moved`, handoff?.state ?? null, departed);
  }
  return { threadId, copy, outcome: "moved" as const };
});

const tellParent = Effect.fn("Parting.tellParent")(function* (threadId: ThreadId) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { thread, runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
  const { parentThreadId, relationshipToParent } = thread.lineage;
  const { handoff } = thread;
  const last = runs.at(-1);
  if (relationshipToParent !== "subagent" || parentThreadId === null) return;
  if (handoff?.state !== "departed" || last === undefined) return;
  const parent = yield* threads.getThreadRecords(parentThreadId, []);
  if (parent.thread.handoff?.state === "departed") return;
  yield* tellGiver(thread, handoff);
  yield* threads.recoverDelegatedTask(threadId, { sourceRunId: last.id });
});

export const settle = Effect.fn("Parting.settle")(function* (
  main: EnvironmentId,
  label: string,
  presence: Presence,
  welcome: Wire.Welcome,
) {
  const settled: Array<Wire.Hello["settled"][number]> = [];
  for (const one of welcome.threads) {
    if (one.state === "working") continue;
    yield* Effect.gen(function* () {
      if ("copy" in one) {
        settled.push(yield* settleOne(main, label, presence, one));
        return;
      }
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { thread } = yield* threads.getThreadRecords(one.threadId, []);
      if (!isHeld(thread.handoff)) return;
      yield* setHandoff(one.threadId, `${thread.handoff.handoffId}:release`, "departing", null);
    }).pipe(Effect.ignoreCause({ log: true }));
  }
  yield* Effect.forEach(
    settled,
    ({ threadId }) => tellParent(threadId).pipe(Effect.ignoreCause({ log: true })),
    { discard: true },
  );
  return settled;
});

export const goodbye = Effect.fn("Parting.goodbye")(function* (
  main: EnvironmentId,
  boot: string,
  copyOf: (
    threadId: ThreadId,
  ) => { readonly stamp: string; readonly sent: ReadonlyArray<string> | null } | undefined,
) {
  const handoffs = yield* ThreadHandoff.ThreadHandoff;
  const random = yield* SecureRandom.SecureRandom;
  const readUntil = (yield* Clock.currentTimeMillis) + 1_000;
  const [server, { found, children }] = yield* Effect.all([MainServer.connect(main), leaving], {
    concurrency: 2,
  }).pipe(Effect.timeout("1500 millis"));
  if (found.size === 0) return [];

  const known = { isBehind: false, newer: null };
  const behind = { isBehind: true, newer: null };
  let room = NEWER_BYTES;
  const newest = Effect.fnUntraced(
    function* (threadId: ThreadId, updatedAt: string) {
      const copy = copyOf(threadId);
      if (copy?.stamp === updatedAt) return known;
      const left = readUntil - (yield* Clock.currentTimeMillis);
      if (copy === undefined || left <= 0) return behind;
      const said = yield* handoffs.transcript(threadId).pipe(Effect.timeout(left));
      const newer = newerThan(copy.sent, said);
      if (newer.messages.length === 0) return known;
      const bytes = Buffer.byteLength(encodeMessages(newer.messages));
      if (bytes > room) return behind;
      room -= bytes;
      return { isBehind: false, newer };
    },
    Effect.orElseSucceed(() => behind),
  );
  const named = yield* Effect.forEach(found, ([threadId, updatedAt]) =>
    Effect.map(newest(threadId, updatedAt), (one) => ({ threadId, ...one })),
  );

  const handoffId = (yield* random.uuidV4()).replaceAll("-", "");
  const held = yield* Effect.filter(
    named,
    ({ threadId }) =>
      Effect.gen(function* () {
        const threads = yield* ThreadManagement.ThreadManagementService;
        const { thread } = yield* threads.getThreadRecords(threadId, []);
        yield* setHandoff(threadId, `${handoffId}:hold`, thread.handoff?.state ?? null, {
          state: "departing",
          held: true,
          handoffId,
          environmentId: main,
          label: server.label,
        });
        return true;
      }).pipe(Effect.orElseSucceed(() => false)),
    { concurrency: 4 },
  );
  if (held.length === 0) return [];
  const at = DateTime.formatIso(yield* DateTime.now);
  const body = yield* encodeGoodbye({ at, boot, threads: held, children });
  const { accepted } = yield* server.post("goodbye", body).pipe(
    Effect.flatMap(decodeFarewell),
    Effect.timeout("2 seconds"),
    Effect.catchIf(
      (error) => MainServer.isMainServerError(error) && error.status !== null,
      () => Effect.succeed<typeof Wire.Farewell.Type>({ accepted: [] }),
    ),
  );
  yield* Effect.forEach(
    held.filter(({ threadId }) => !accepted.includes(threadId)),
    ({ threadId }) => setHandoff(threadId, `${handoffId}:release`, "departing", null),
    { discard: true },
  );
  return accepted;
});
