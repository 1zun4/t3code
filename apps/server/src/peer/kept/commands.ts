import type { OrchestrationV2PendingBackgroundTask, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";

import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";

const isCommand = ({ kind, runId }: OrchestrationV2PendingBackgroundTask) =>
  (kind === "command" || kind === "monitor") && runId !== undefined;

export const withoutEarlier = Effect.fn("commands.withoutEarlier")(function* (
  threadId: ThreadId,
  tasks: ReadonlyArray<OrchestrationV2PendingBackgroundTask>,
) {
  if (!tasks.some(isCommand)) return tasks;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
  const { messages } = yield* threads.getThreadRecords(threadId, ["messages"], {
    messageIds: runs.map(({ userMessageId }) => userMessageId),
  });
  const automatic = new Set(
    messages.flatMap(({ creationSource, id }) =>
      creationSource === "server" || creationSource === "provider" ? [id] : [],
    ),
  );
  const asked = runs.findLast(
    ({ startedAt, userMessageId }) => startedAt !== null && !automatic.has(userMessageId),
  );
  const earlier = new Set(
    runs.flatMap(({ id, ordinal }) => (asked !== undefined && ordinal < asked.ordinal ? [id] : [])),
  );
  return tasks.filter(
    (task) => !isCommand(task) || task.runId === undefined || !earlier.has(task.runId),
  );
});
