import {
  CommandId,
  isOrchestrationV2WorkActive,
  MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Notification,
  type OrchestrationV2PendingBackgroundTask,
  type OrchestrationV2Subagent,
  type RunId,
  type ThreadId,
} from "@t3tools/contracts";
import { isPullRequestWatchTask } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";

import * as ProviderSessionManager from "../../orchestration-v2/ProviderSessionManager.ts";
import { queuedRunsInDeliveryOrder } from "../../orchestration-v2/QueuedRunOrder.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as Logbook from "./Logbook.ts";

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

export const stop = Effect.fn("pause.stop")(function* (threadId: ThreadId) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const logbook = yield* Logbook.Logbook;
  const random = yield* SecureRandom.SecureRandom;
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
  const logbook = yield* Logbook.Logbook;
  const { interrupted } = yield* logbook.thread(threadId);
  const { messages } = yield* messagesOf(threadId, interrupted);
  return messages.filter(({ notification }) => notification === undefined);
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

export const giveBack = Effect.fn("pause.giveBack")(
  function* (threadId: ThreadId) {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const logbook = yield* Logbook.Logbook;
    const { thread } = yield* threads.getThreadRecords(threadId, []);
    const state = thread.handoff?.state;
    if (state === "departing" || state === "pending") return;
    const entry = yield* logbook.thread(threadId);
    const isPaused = [...entry.held, ...entry.interrupted, ...entry.stopped].length > 0;
    const isRecorded = isPaused || Object.keys(entry.neighbours).length > 0;
    if (!(state === "departed" ? isRecorded : isPaused)) return;
    for (const message of state === "departed" ? [] : yield* heldMessages(threadId)) {
      const again = `peer-cargo:${message.id}:again`;
      yield* threads.dispatch({
        type: "message.dispatch",
        createdBy: message.createdBy,
        creationSource: message.creationSource,
        senderThreadId: message.senderThreadId,
        linkedSender: message.linkedSender,
        notification: noticeOf(message),
        commandId: CommandId.make(`command:${again}`),
        threadId,
        messageId: MessageId.make(`message:${again}`),
        text: message.text,
        attachments: message.attachments,
        context: message.context,
        dispatchMode: { type: "queue_after_active" },
      });
    }
    yield* logbook.noteThread(threadId, ({ neighbours }) =>
      state === "departed" || Object.keys(neighbours).length === 0
        ? null
        : { held: [], interrupted: [], stopped: [], neighbours },
    );
  },
  Effect.ignoreCause({ log: true }),
);
