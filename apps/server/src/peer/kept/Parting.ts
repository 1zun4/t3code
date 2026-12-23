// oxlint-disable effecttsgo/node-builtin-import -- hashes strings without copying them.
import * as NodeCrypto from "node:crypto";

import {
  CommandId,
  type EnvironmentId,
  isOrchestrationV2WorkActive,
  linkOriginIsFenced,
  type OrchestrationV2ThreadHandoff,
  OrchestratorMcpImportedMessage,
  type ThreadId,
} from "@t3tools/contracts";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ProviderRuntimeRecovery from "../../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import * as MainServer from "./MainServer.ts";
import { leaveNotice, wentOnInBoth } from "./notice.ts";
import * as Wire from "./Wire.ts";

export interface Sent {
  readonly stamp: string;
  readonly marks: ReadonlyArray<string> | null;
}

export const markOf = ({ role, text }: OrchestratorMcpImportedMessage) =>
  `${role}:${NodeCrypto.hash("sha256", text, "base64")}`;

const NEWER_BYTES = 512 * 1024;

const encodeGoodbye = Schema.encodeEffect(Schema.fromJsonString(Wire.Goodbye));
const decodeFarewell = Schema.decodeEffect(Schema.fromJsonString(Wire.Farewell));
const encodeMessages = Schema.encodeSync(
  Schema.fromJsonString(Schema.Array(OrchestratorMcpImportedMessage)),
);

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

const leaving = Effect.gen(function* () {
  const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const found = new Map<ThreadId, ThreadId | null>();
  const pending = (yield* recovery.continuations).map(({ threadId }) => threadId);
  for (const threadId of pending) {
    if (found.has(threadId)) continue;
    const { thread } = yield* threads.getThreadRecords(threadId, []);
    const { parentThreadId, relationshipToParent } = thread.lineage;
    const parent = relationshipToParent === "subagent" ? parentThreadId : null;
    if (parent !== null) {
      const { subagents } = yield* threads.getThreadRecords(parent, ["subagents"], {
        subagentChildThreadIds: [threadId],
      });
      const isAwaited = subagents.some(
        ({ status }) => status !== "idle" && isOrchestrationV2WorkActive(status),
      );
      if (isAwaited) pending.push(parent);
    }
    const isMoving = thread.handoff !== undefined && thread.handoff.state !== "failed";
    const isFenced = thread.linkOrigin !== undefined && linkOriginIsFenced(thread.linkOrigin);
    if (!isMoving && !isFenced) found.set(threadId, parent);
  }
  return found;
});

const newerThan = ({ marks }: Sent, now: ReadonlyArray<OrchestratorMcpImportedMessage>) => {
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
      handoff?.state === "departing" && handoff.held === true ? [{ ...handoff, threadId }] : [],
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

const settleOne = Effect.fn("Parting.settleOne")(function* (
  main: EnvironmentId,
  label: string,
  startedAt: number,
  {
    copy,
    knownUntil,
    movedTo,
    threadId,
  }: Extract<Wire.Welcome["threads"][number], { readonly state: "moved" }>,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { thread, messages, runs } = yield* threads.getThreadRecords(threadId, [
    "messages",
    "runs",
  ]);
  const { handoff } = thread;
  const isMoved = handoff?.state === "departed" && handoff.threadId === movedTo;
  const since = DateTime.makeUnsafe(knownUntil).epochMilliseconds;
  const wentOn =
    messages.some(({ updatedAt }) => updatedAt.epochMilliseconds > since) ||
    (startedAt < since &&
      runs.some(({ completedAt, status }) => completedAt === null && status !== "queued"));
  const isHeld = handoff?.state === "departing" && handoff.held === true;
  if (!isMoved && wentOn && !isHeld) {
    yield* leaveNotice(
      threadId,
      `kept:${copy}`,
      wentOnInBoth(label, { environmentId: main, threadId: movedTo }, thread.title),
    );
    return { threadId, copy, outcome: "both" as const };
  }
  if (!isMoved) {
    yield* setHandoff(threadId, `${copy}:moved`, handoff?.state ?? null, {
      state: "departed",
      handoffId: copy,
      environmentId: main,
      label,
      threadId: movedTo,
    });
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
  yield* leaveNotice(
    threadId,
    `kept:${handoff.handoffId}`,
    `This task went on on ${handoff.label}: ${formatThreadLink(handoff, thread.title)} (thread ${handoff.threadId} in environment ${handoff.environmentId}). Its result does not come here. Read it there with t3_thread_read.`,
  );
  yield* threads.recoverDelegatedTask(threadId, { sourceRunId: last.id });
});

export const settle = Effect.fn("Parting.settle")(function* (
  main: EnvironmentId,
  label: string,
  startedAt: number,
  welcome: Wire.Welcome,
) {
  const settled: Array<Wire.Hello["settled"][number]> = [];
  for (const one of welcome.threads) {
    if (one.state === "working") continue;
    yield* Effect.gen(function* () {
      if (one.state === "moved") {
        settled.push(yield* settleOne(main, label, startedAt, one));
        return;
      }
      const threads = yield* ThreadManagement.ThreadManagementService;
      const { thread } = yield* threads.getThreadRecords(one.threadId, []);
      if (thread.handoff?.state !== "departing" || thread.handoff.held !== true) return;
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
  sentOf: (threadId: ThreadId) => Sent | undefined,
) {
  const handoffs = yield* ThreadHandoff.ThreadHandoff;
  const random = yield* SecureRandom.SecureRandom;
  const parting = Effect.gen(function* () {
    const found = yield* leaving;
    let room = NEWER_BYTES;
    const named: Array<Wire.Goodbye["threads"][number]> = [];
    for (const [threadId, parentThreadId] of found) {
      const sent = sentOf(threadId);
      if (sent === undefined) {
        named.push({ threadId, parentThreadId, isBehind: true, newer: null });
        continue;
      }
      const now = yield* handoffs.transcript(threadId);
      const newer = newerThan(sent, now);
      const isCurrent = newer.messages.length === 0;
      const bytes = isCurrent ? 0 : Buffer.byteLength(encodeMessages(newer.messages));
      const fits = bytes <= room;
      if (fits) room -= bytes;
      named.push({
        threadId,
        parentThreadId,
        isBehind: !fits,
        newer: fits && !isCurrent ? { stamp: sent.stamp, ...newer } : null,
      });
    }
    return named;
  });
  const [server, named] = yield* Effect.all([MainServer.connect(main), parting], {
    concurrency: 2,
  }).pipe(Effect.timeout("1500 millis"));
  if (named.length === 0) return [];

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
  const body = yield* encodeGoodbye({ at, boot, threads: held });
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
