import { ProjectId, RunId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import type { AgentAwarenessThread } from "../orchestration-v2/ProjectionStore.ts";
import type { AgentAwarenessSource } from "../relay/AgentAwarenessRelay.ts";

const PROJECT_ID = ProjectId.make("project");
export const THREAD_ID = ThreadId.make("thread");
const CHILD_THREAD_ID = ThreadId.make("child");

export const second = (count: number) => DateTime.makeUnsafe(count * 1_000);

export const workingThread = (
  overrides: Partial<AgentAwarenessThread> = {},
): AgentAwarenessThread => ({
  id: THREAD_ID,
  projectId: PROJECT_ID,
  title: "Port the cart totals",
  creationSource: "web",
  modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "test-model" },
  lineage: { rootThreadId: THREAD_ID, parentThreadId: null, relationshipToParent: null },
  status: "running",
  activityRunStatus: "running",
  activeRunId: RunId.make("run"),
  latestRunId: RunId.make("run"),
  latestRunCompletedAt: null,
  latestRunStopRequested: false,
  latestRunBackgroundWake: false,
  latestRunQuiet: false,
  pendingRuntimeRequest: null,
  pendingBackgroundTasks: [],
  pendingGuestMessageCount: 0,
  hasActionableProposedPlan: false,
  settledOverride: null,
  archivedAt: null,
  snoozedAt: null,
  snoozedUntil: null,
  updatedAt: second(0),
  ...overrides,
});

export const waitingThread = (
  requestId: string,
  askedAt: DateTime.Utc,
  overrides: Partial<AgentAwarenessThread> = {},
) =>
  workingThread({
    pendingRuntimeRequest: {
      id: RuntimeRequestId.make(requestId),
      kind: "command",
      createdAt: askedAt,
    },
    updatedAt: askedAt,
    ...overrides,
  });

export const waitingSubagent = (requestId: string, askedAt: DateTime.Utc) =>
  waitingThread(requestId, askedAt, {
    id: CHILD_THREAD_ID,
    creationSource: "mcp",
    lineage: {
      rootThreadId: THREAD_ID,
      parentThreadId: THREAD_ID,
      relationshipToParent: "subagent",
    },
  });

export const finishedThread = (
  endedAt: DateTime.Utc,
  overrides: Partial<AgentAwarenessThread> = {},
) =>
  workingThread({
    status: "completed",
    activityRunStatus: null,
    activeRunId: null,
    latestRunCompletedAt: endedAt,
    ...overrides,
  });

export const makeThreadSource = Effect.gen(function* () {
  const threads = new Map<ThreadId, AgentAwarenessThread>();
  const events = yield* Queue.unbounded<ThreadId>();
  let observed = yield* Deferred.make<void>();
  const source: AgentAwarenessSource = {
    threads: {
      getAgentAwarenessSnapshot: (threadId) =>
        Effect.sync(() => {
          const thread = threadId === undefined ? undefined : threads.get(threadId);
          if (threadId === undefined) return { threads: Array.from(threads.values()) };
          return { threads: thread === undefined ? [] : [thread] };
        }),
      streamReactorEvents: () =>
        Stream.fromEffectRepeat(
          Effect.suspend(() => Deferred.succeed(observed, undefined)).pipe(
            Effect.andThen(Queue.take(events)),
            Effect.map(
              (threadId) =>
                ({ type: "thread.metadata-updated", threadId }) as OrchestrationV2DomainEvent,
            ),
          ),
        ),
    },
    projects: {
      snapshot: Effect.succeed({ projects: [], updatedAt: DateTime.formatIso(second(0)) }),
      getById: () =>
        Effect.succeedSome({
          id: PROJECT_ID,
          title: "Shop",
          workspaceRoot: "/shop",
          defaultModelSelection: null,
          scripts: [],
          createdAt: DateTime.formatIso(second(0)),
          updatedAt: DateTime.formatIso(second(0)),
          deletedAt: null,
        }),
    },
  };
  return {
    source,
    put: (thread: AgentAwarenessThread) => threads.set(thread.id, thread),
    remove: (threadId: ThreadId) => threads.delete(threadId),
    change: Effect.fnUntraced(function* (thread: AgentAwarenessThread) {
      threads.set(thread.id, thread);
      yield* Deferred.await(observed);
      observed = yield* Deferred.make<void>();
      yield* Queue.offer(events, thread.id);
      yield* Deferred.await(observed);
    }),
  };
});
