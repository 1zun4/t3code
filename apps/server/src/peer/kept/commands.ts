import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2PendingBackgroundTask } from "@t3tools/contracts/orchestrationV2";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";

const isCommand = ({ kind }: OrchestrationV2PendingBackgroundTask) =>
  kind === "command" || kind === "monitor";

export const withoutEnded = Effect.fn("commands.withoutEnded")(function* (
  threadId: ThreadId,
  tasks: ReadonlyArray<OrchestrationV2PendingBackgroundTask>,
) {
  if (!tasks.some(isCommand)) return tasks;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
  const quietSince = runs.findLast(({ startedAt }) => startedAt !== null)?.completedAt;
  const longAgo = DateTime.subtract(yield* DateTime.now, { hours: 2 });
  if (quietSince != null && DateTime.isLessThan(quietSince, longAgo)) {
    return tasks.filter((task) => !isCommand(task));
  }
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
