import { EventId, MessageId, TurnItemId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { formatThreadLink } from "@t3tools/shared/threadLinks";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";

type Place = Parameters<typeof formatThreadLink>[0];

export const placeOf = (there: Place, title: string) =>
  `${formatThreadLink(there, title)} (thread ${there.threadId} in environment ${there.environmentId})`;

export const wentOnInBoth = (label: string, other: Place, title: string) =>
  `This thread went on here and on ${label}: ${formatThreadLink(other, title)}. Both stay, and neither knows what the other did.`;

export const leaveNotice = Effect.fn("notice.leaveNotice")(function* (
  threadId: ThreadId,
  key: string,
  text: string,
) {
  const sink = yield* EventSink.EventSinkV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const messageId = MessageId.make(`message:${key}:notice`);
  const { messages } = yield* threads.getThreadRecords(threadId, ["messages"], {
    messageIds: [messageId],
  });
  if (messages.length > 0) return;
  const { runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
  const runId = runs.findLast(({ status }) => status !== "queued")?.id ?? null;
  const now = yield* DateTime.now;
  const id = TurnItemId.make(`turn-item:${key}:notice`);
  yield* sink.write({
    events: [
      {
        id: EventId.make(`${key}:notice:message`),
        type: "message.updated",
        threadId,
        occurredAt: now,
        payload: {
          createdBy: "system",
          creationSource: "server",
          id: messageId,
          threadId,
          runId,
          nodeId: null,
          role: "assistant",
          text,
          attachments: [],
          streaming: false,
          createdAt: now,
          updatedAt: now,
        },
      },
      {
        id: EventId.make(`${key}:notice:item`),
        type: "turn-item.updated",
        threadId,
        occurredAt: now,
        payload: {
          id,
          threadId,
          runId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "completed",
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type: "assistant_message",
          delivery: "async",
          messageId,
          text,
          streaming: false,
        },
      },
    ],
  });
});
