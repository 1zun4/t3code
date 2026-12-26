import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { WebPushMessage } from "@t3tools/contracts/webPush";
import type { DrainableWorker } from "@t3tools/shared/DrainableWorker";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";

import type { AgentAwarenessThread } from "../orchestration-v2/ProjectionStore.ts";
import {
  type AgentAwarenessSource,
  makeAgentAwarenessPublishWorker,
  makeSubagentRequestTracker,
  resolveAgentAwarenessRelayPublishSnapshot,
} from "../relay/AgentAwarenessRelay.ts";

export interface ThreadAlert {
  readonly kind: Exclude<WebPushMessage["kind"], "test">;
  readonly at: number;
  readonly thread: AgentAwarenessThread;
}

export const makeThreadAlerts = Effect.fn("ThreadAlerts.make")(function* <R>(
  { threads, projects }: AgentAwarenessSource,
  environmentId: EnvironmentId,
  deliver: (alert: ThreadAlert) => Effect.Effect<void, never, R>,
) {
  const scope = yield* Effect.scope;
  const holds = yield* FiberMap.make<ThreadId, void, never>();
  const deliveries = yield* FiberMap.make<ThreadId, void, never>();
  const alertedRequests = new Map<ThreadId, Set<string | null>>();
  const alertedEnds = new Map<ThreadId, number>();
  const heldEnds = new Map<ThreadId, number>();
  let watchedSince = Number.POSITIVE_INFINITY;

  const readThread = (threadId: ThreadId) =>
    threads
      .getAgentAwarenessSnapshot(threadId)
      .pipe(Effect.map((snapshot) => snapshot.threads[0] ?? null));
  const { trackSubagentRequest, currentSubagentRequestFor } = makeSubagentRequestTracker(
    readThread,
    (threadId) => worker.enqueue(threadId),
  );

  const withdraw = (threadId: ThreadId) =>
    Effect.suspend(() => {
      alertedRequests.delete(threadId);
      heldEnds.delete(threadId);
      return Effect.andThen(
        FiberMap.remove(holds, threadId),
        FiberMap.remove(deliveries, threadId),
      );
    });

  const observeThread = Effect.fnUntraced(function* (threadId: ThreadId) {
    const thread = yield* readThread(threadId);
    yield* trackSubagentRequest(threadId, thread);
    if (thread === null || thread.archivedAt !== null) return yield* withdraw(threadId);
    const { state, subagentWait, waitRequestId } = resolveAgentAwarenessRelayPublishSnapshot({
      environmentId,
      thread: Option.some(heldEnds.has(threadId) ? { ...thread, settledOverride: null } : thread),
      project: yield* projects.getById(thread.projectId),
      pendingSubagentRequest: yield* currentSubagentRequestFor(threadId),
    });
    const endedAt =
      thread.latestRunCompletedAt == null
        ? null
        : DateTime.toEpochMillis(thread.latestRunCompletedAt);
    const phase = state?.phase;
    switch (phase) {
      case undefined:
        return yield* withdraw(threadId);
      case "starting":
      case "running":
      case "stale":
        if (endedAt !== null && !alertedEnds.has(threadId)) alertedEnds.set(threadId, endedAt - 1);
        return yield* withdraw(threadId);
      case "completed":
      case "failed": {
        if (endedAt === null || endedAt <= (alertedEnds.get(threadId) ?? watchedSince)) {
          if (alertedRequests.has(threadId)) yield* withdraw(threadId);
          return;
        }
        if (heldEnds.get(threadId) === endedAt) return;
        yield* withdraw(threadId);
        heldEnds.set(threadId, endedAt);
        const kind =
          phase === "failed" && thread.lastErrorClass === "usage_limit" ? "limited" : phase;
        yield* Effect.sleep("5 seconds").pipe(
          Effect.andThen(
            Effect.suspend(() => {
              heldEnds.delete(threadId);
              alertedEnds.set(threadId, endedAt);
              return FiberMap.run(deliveries, threadId, deliver({ kind, at: endedAt, thread }));
            }),
          ),
          Effect.asVoid,
          FiberMap.run(holds, threadId),
        );
        return;
      }
      case "waiting_for_approval":
      case "waiting_for_input": {
        if (heldEnds.has(threadId)) yield* withdraw(threadId);
        const requestId = waitRequestId ?? thread.latestRunId;
        const askedAt = DateTime.toEpochMillis(
          subagentWait?.updatedAt ?? thread.pendingRuntimeRequest?.createdAt ?? thread.updatedAt,
        );
        const alerted = alertedRequests.get(threadId) ?? new Set();
        if (alerted.has(requestId) || askedAt <= watchedSince) return;
        alertedRequests.set(threadId, alerted.add(requestId));
        yield* FiberMap.run(deliveries, threadId, deliver({ kind: phase, at: askedAt, thread }));
        return;
      }
    }
  });

  const worker: DrainableWorker<ThreadId> = yield* makeAgentAwarenessPublishWorker((threadId) =>
    observeThread(threadId).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("thread alert could not be read", { threadId, cause }),
      ),
    ),
  );

  const watch = Effect.fnUntraced(function* (since: number) {
    watchedSince = since;
    alertedRequests.clear();
    alertedEnds.clear();
    return yield* Effect.sleep("1 second").pipe(
      Effect.andThen(
        threads
          .getAgentAwarenessSnapshot(undefined, {
            completedAfter: DateTime.formatIso(DateTime.makeUnsafe(since)),
          })
          .pipe(Effect.retry({ schedule: Schedule.spaced("5 seconds"), times: 720 })),
      ),
      Effect.flatMap((snapshot) =>
        Effect.forEach(snapshot.threads, ({ id }) => worker.enqueue(id), { discard: true }),
      ),
      Effect.catchCause((cause) =>
        Effect.logWarning("thread alerts could not catch up", { cause }),
      ),
      Effect.forkIn(scope),
    );
  });

  return {
    observe: worker.enqueue,
    watch,
    drain: Effect.andThen(worker.drain, FiberMap.awaitEmpty(deliveries)),
  };
});
