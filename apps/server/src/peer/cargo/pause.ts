import { CommandId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isOrchestrationV2WorkActive,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Notification,
  type OrchestrationV2PendingBackgroundTask,
  type OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import type { ThreadPullRequestKey } from "@t3tools/contracts/threadPullRequest";
import { unsentManualContinuationSource } from "@t3tools/shared/orchestrationV2ManualContinuation";
import { isPullRequestWatchTask } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import { queuedRunsInDeliveryOrder } from "../../orchestration-v2/QueuedRunOrder.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import { some } from "./leftovers.ts";
import * as Logbook from "./Logbook.ts";

const nameOf = ({ host, number, repository }: ThreadPullRequestKey) =>
  `${host}/${repository}#${number}`;

const union = <A>(left: ReadonlyArray<A>, right: ReadonlyArray<A>) => [
  ...new Set([...left, ...right]),
];

export const backgroundTasksOf = Effect.fn("pause.backgroundTasksOf")(function* (
  threadId: ThreadId,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const shell = yield* threads.getThreadShell(threadId);
  return (shell?.pendingBackgroundTasks ?? []).filter((task) => !isPullRequestWatchTask(task));
});

type Tasks = ReadonlyArray<OrchestrationV2PendingBackgroundTask>;

export const atWork = Effect.fn("pause.atWork")(function* <E = never, R = never>(
  threadId: ThreadId,
  isListed: (subagent: OrchestrationV2Subagent) => boolean = () => true,
  withoutEnded: (tasks: Tasks) => Effect.Effect<Tasks, E, R> = Effect.succeed,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { subagents } = yield* threads.getThreadRecords(threadId, ["subagents"]);
  const unlisted = new Set<string>(subagents.flatMap((one) => (isListed(one) ? [] : [one.id])));
  const tasks = yield* withoutEnded(yield* backgroundTasksOf(threadId));
  return [
    ...tasks.flatMap(({ description, taskId }) =>
      unlisted.has(taskId) ? [] : [description ?? taskId],
    ),
    ...subagents
      .filter(isListed)
      .flatMap(({ title, prompt, status }) =>
        status !== "idle" && isOrchestrationV2WorkActive(status)
          ? [title ?? prompt.trim().slice(0, 120)]
          : [],
      ),
  ];
});

export const isBusy = Effect.fn("pause.isBusy")(function* (threadId: ThreadId) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], {
    runStatuses: ["preparing", "starting", "running", "waiting"],
  });
  return runs.length > 0 || (yield* backgroundTasksOf(threadId)).length > 0;
});

export const stop = Effect.fn("pause.stop")(function* (threadId: ThreadId) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const logbook = yield* Logbook.Logbook;
  const random = yield* SecureRandom.SecureRandom;
  const { thread } = yield* threads.getThreadRecords(threadId, []);
  const watched = (thread.pullRequests ?? []).filter(({ watch }) => watch !== undefined);
  const id = yield* random.uuidV4();
  const commandId = (step: string) => CommandId.make(`command:peer-cargo:${id}:${step}`);
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], {
    runStatuses: ["preparing", "starting", "running", "waiting"],
  });
  const stopped = yield* atWork(threadId);
  yield* logbook.noteThread(threadId, (entry) => ({
    ...entry,
    interrupted: union(
      entry.interrupted,
      runs.map((run) => run.id),
    ),
    stopped: union(entry.stopped, stopped),
    before: {
      id: entry.before?.id ?? id,
      watched: union(entry.before?.watched ?? [], watched.map(nameOf)),
      recovery: entry.before === undefined ? (thread.limitRecovery ?? null) : entry.before.recovery,
    },
  }));
  yield* threads.dispatch({ type: "thread.stop", commandId: commandId("stop"), threadId });

  const waiting = yield* threads.getThreadRecords(threadId, ["runs"], { runStatuses: ["queued"] });
  const queued = waiting.runs.flatMap((run) => (run.status === "queued" ? [run.id] : []));
  if (queued.length === 0) return;
  yield* logbook.noteThread(threadId, (entry) => ({ ...entry, held: union(entry.held, queued) }));
  yield* Effect.forEach(
    queued,
    (runId) =>
      threads.dispatch({
        type: "queued-run.cancel",
        commandId: commandId(runId),
        threadId,
        runId,
      }),
    { discard: true },
  );
});

export const withWatches = Effect.fn("pause.withWatches")(function* (
  thread: OrchestrationV2AppThread,
) {
  const logbook = yield* Logbook.Logbook;
  const { before } = yield* logbook.thread(thread.id);
  return {
    ...thread,
    pullRequests: (thread.pullRequests ?? []).map((link) =>
      link.watch === undefined && before?.watched.includes(nameOf(link)) === true
        ? { ...link, watch: link.endedWatch }
        : link,
    ),
  };
});

export const goQuiet = Effect.fn("pause.goQuiet")(
  function* (threadId: ThreadId) {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
    const isAtWork = Effect.map(backgroundTasksOf(threadId), (tasks) => tasks.length > 0);
    if (yield* isAtWork) {
      yield* stop(threadId);
      yield* isAtWork.pipe(
        Effect.repeat({
          while: (busy) => busy,
          times: 20,
          schedule: Schedule.spaced("500 millis"),
        }),
      );
    }
    const { providerThreads } = yield* threads.getThreadRecords(threadId, ["providerThreads"]);
    const detail = "The thread moves to another machine.";
    yield* Effect.forEach(
      new Set(providerThreads.map(({ providerSessionId }) => providerSessionId)),
      (providerSessionId) =>
        providerSessionId === null
          ? Effect.void
          : sessions.detach({ providerSessionId, threadId, detail }),
      { discard: true },
    );
  },
  Effect.ignoreCause({ log: true }),
);

const messagesOf = Effect.fn("pause.messagesOf")(function* (
  threadId: ThreadId,
  runIds: ReadonlyArray<RunId>,
) {
  if (runIds.length === 0) return { runs: [], messages: [] };
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], { runIds });
  const { messages } = yield* threads.getThreadRecords(threadId, ["messages"], {
    messageRunIds: runIds,
    messageRoles: ["user"],
  });
  return { runs, messages };
});

export const interruptedMessages = Effect.fn("pause.interruptedMessages")(function* (
  threadId: ThreadId,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const logbook = yield* Logbook.Logbook;
  const { interrupted } = yield* logbook.thread(threadId);
  const { messages } = yield* messagesOf(threadId, interrupted);
  const { runtimeRequests } = yield* threads.getThreadRecords(threadId, ["runtimeRequests"]);
  const answers = new Set<string>(
    runtimeRequests.flatMap(({ id, responseCapability }) =>
      responseCapability.type === "live" ? [`async-answer:${id}`, `approval-feedback:${id}`] : [],
    ),
  );
  return messages.filter(({ id, notification }) => notification === undefined && !answers.has(id));
});

export const heldMessages = Effect.fn("pause.heldMessages")(function* (threadId: ThreadId) {
  const logbook = yield* Logbook.Logbook;
  const { held } = yield* logbook.thread(threadId);
  const { runs, messages } = yield* messagesOf(threadId, held);
  const taken = runs.filter(({ status }) => status === "cancelled");
  return queuedRunsInDeliveryOrder({
    runs: taken.map((run) => ({ ...run, status: "queued" })),
    messages,
  }).flatMap((run) => messages.filter(({ id }) => id === run.userMessageId));
});

const noticeOf = ({
  delegatedCompletion,
  notification,
}: OrchestrationV2ConversationMessage): OrchestrationV2Notification | undefined =>
  delegatedCompletion === undefined
    ? notification
    : {
        source: { kind: "background_task" },
        outcome: "completed",
        summary: "A delegated task ended",
      };

export const isNotice = (message: OrchestrationV2ConversationMessage) =>
  noticeOf(message) !== undefined;

const goOn = Effect.fn("pause.goOn")(function* (
  { handoff, id: threadId, limitRecovery, pullRequests = [] }: OrchestrationV2AppThread,
  { before, interrupted, stopped }: Logbook.Voyage,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const isFailed = handoff?.state === "failed";
  const pause = before?.id ?? (isFailed ? handoff.handoffId : threadId);
  const commandId = (step: string) => CommandId.make(`command:peer-cargo:${pause}:${step}`);
  for (const { endedWatch, host, number, repository } of pullRequests) {
    const name = nameOf({ host, number, repository });
    if (before?.watched.includes(name) !== true) continue;
    yield* threads
      .dispatch({
        type: "thread.pull-request.watch",
        commandId: commandId(`watch:${name}`),
        threadId,
        host,
        repository,
        number,
        watching: true,
        until: endedWatch?.until ?? "checks",
      })
      .pipe(Effect.ignoreCause({ log: true }));
  }
  const records = yield* threads.getThreadRecords(threadId, ["runs", "attempts", "providerTurns"]);
  if (before !== undefined && before.recovery?.autoResume !== limitRecovery?.autoResume) {
    yield* threads
      .dispatch({
        type: "thread.metadata.update",
        commandId: commandId("resume"),
        threadId,
        limitRecovery: before.recovery && {
          runId: before.recovery.runId,
          resetAt: before.recovery.resetAt,
          autoResume: before.recovery.autoResume,
        },
      })
      .pipe(Effect.ignoreCause({ log: true }));
  }
  if (limitRecovery != null && latestExecutedRun(records.runs)?.id === limitRecovery.runId) {
    return [];
  }

  const cut = records.runs.filter(
    ({ id, status }) => status === "interrupted" && interrupted.includes(id),
  );
  const unsent = cut.flatMap(
    ({ id }) =>
      unsentManualContinuationSource({ manualContinuationOfRunId: id }, records)?.id ?? [],
  );
  const isCutShort =
    cut.length > unsent.length && latestExecutedRun(records.runs)?.id === cut.at(-1)?.id;
  if (isCutShort || stopped.length > 0) {
    const there = isFailed ? handoff.label : "another machine";
    const text = [
      `This thread was to move to ${there}, but the move failed, so it goes on here.`,
      ...(stopped.length === 0
        ? []
        : [`The move stopped: ${some(stopped)}. Start again what you still need.`]),
      ...(isCutShort
        ? [
            "Continue where you left off. Your last turn was cut short, so a command or other action it started may have finished or may still be running. Before you repeat one that changes state, confirm it did not take effect and is not still running; if you cannot tell, say so instead of repeating it.",
          ]
        : []),
    ].join(" ");
    yield* threads.dispatch({
      type: "message.dispatch",
      createdBy: "agent",
      creationSource: "server",
      notification: {
        source: { kind: "system" },
        outcome: "updated",
        summary: `Resumed after the move to ${there} failed`,
        detail: text,
        sourceRunId: cut.at(-1)?.id,
      },
      commandId: commandId("go-on"),
      threadId,
      messageId: MessageId.make(`message:peer-cargo:${pause}:go-on`),
      text,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
    });
  }
  return (yield* messagesOf(threadId, unsent)).messages;
});

export const giveBack = Effect.fn("pause.giveBack")(
  function* (threadId: ThreadId, isStarting: boolean) {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const logbook = yield* Logbook.Logbook;
    const { thread } = yield* threads.getThreadRecords(threadId, []);
    const state = thread.handoff?.state;
    if (state === "departing" || state === "pending") return;
    const entry = yield* logbook.thread(threadId);
    const isPaused =
      entry.before !== undefined ||
      [...entry.held, ...entry.interrupted, ...entry.stopped].length > 0;
    if (state !== "departed" && (!isPaused || isStarting)) return;
    const again =
      state === "departed"
        ? []
        : [...(yield* goOn(thread, entry)), ...(yield* heldMessages(threadId))];
    for (const message of again) {
      const id = `peer-cargo:${message.id}:again`;
      yield* threads.dispatch({
        type: "message.dispatch",
        createdBy: message.createdBy,
        creationSource: message.creationSource,
        senderThreadId: message.senderThreadId,
        linkedSender: message.linkedSender,
        notification: noticeOf(message),
        commandId: CommandId.make(`command:${id}`),
        threadId,
        messageId: MessageId.make(`message:${id}`),
        text: message.text,
        attachments: message.attachments,
        context: message.context,
        dispatchMode: { type: "queue_after_active" },
      });
    }
    yield* logbook.noteThread(threadId, (now) => {
      if (now.before?.id !== entry.before?.id) return now;
      const { before: _before, sent: _sent, ...rest } = now;
      const neighbours = state === "departed" ? {} : rest.neighbours;
      return { ...rest, neighbours, held: [], interrupted: [], stopped: [] };
    });
  },
  Effect.ignoreCause({ log: true }),
);
