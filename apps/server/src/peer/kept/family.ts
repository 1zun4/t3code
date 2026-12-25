import {
  EventId,
  NodeId,
  type OrchestrationV2Run,
  ProviderDriverKind,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { followUpOwnerRun } from "../../orchestration-v2/CommandPolicy.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";

export const unfinished = { subagentStatuses: ["pending", "running", "waiting"] } as const;

export const remoteTasks = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const found = yield* Effect.forEach(
    yield* projections.getOpenRemoteDelegatedTasks,
    ({ parentThreadId, taskId }) =>
      threads
        .getThreadRecords(parentThreadId, ["subagents"], { ...unfinished, subagentIds: [taskId] })
        .pipe(
          Effect.map(({ subagents, thread }) =>
            subagents.map((task) => ({ parent: thread, task })),
          ),
          Effect.orElseSucceed(() => []),
        ),
  );
  return found.flat();
});

const newTask = Effect.fn("family.newTask")(function* (
  id: NodeId,
  { id: runId, providerThreadId, threadId }: OrchestrationV2Run,
  parentNodeId: NodeId,
  childThreadId: ThreadId,
  title: string,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { providerThreads, thread } = yield* threads.getThreadRecords(childThreadId, [
    "providerThreads",
  ]);
  const { modelSelection, providerInstanceId } = thread;
  const now = yield* DateTime.now;
  const driver = providerThreads[0]?.driver ?? ProviderDriverKind.make(providerInstanceId);
  const place = { threadId, runId };
  const work = { status: "running" as const, startedAt: now, completedAt: null };
  const by = { origin: "app_owned" as const, driver, providerInstanceId, prompt: title, title };
  return {
    node: {
      ...place,
      ...work,
      id,
      parentNodeId,
      rootNodeId: parentNodeId,
      kind: "subagent" as const,
      countsForRun: false,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      runtimeRequestId: null,
      checkpointScopeId: null,
    },
    task: {
      ...place,
      ...work,
      ...by,
      id,
      parentNodeId,
      createdBy: "agent" as const,
      providerThreadId: null,
      childThreadId,
      nativeTaskRef: null,
      model: modelSelection.model,
      modelSelection,
      completionWake: "always" as const,
      result: null,
      updatedAt: now,
    },
    item: {
      ...place,
      ...work,
      ...by,
      type: "subagent" as const,
      id: TurnItemId.make(`turn-item:kept:${childThreadId}`),
      nodeId: id,
      subagentId: id,
      providerThreadId,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      childThreadId,
      result: null,
      updatedAt: now,
    },
  };
});

const adoption = Effect.fn("family.adoption")(function* (
  parentThreadId: ThreadId,
  childThreadId: ThreadId,
  title: string,
) {
  const sink = yield* EventSink.EventSinkV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { thread } = yield* threads.getThreadRecords(childThreadId, []);
  const { delegatedFrom: _from, ...child } = thread;
  const parent = yield* threads.getThreadRecords(parentThreadId, ["runs"]);
  const owner = followUpOwnerRun(parent.runs);
  if (child.lineage.parentThreadId !== null || owner === null || owner.rootNodeId === null) return;
  const nodeId = NodeId.make(`node:kept:${childThreadId}`);
  const made = yield* newTask(nodeId, owner, owner.rootNodeId, childThreadId, title);
  const now = yield* DateTime.now;
  const scope = { threadId: parentThreadId, nodeId, occurredAt: now };
  const idOf = (what: string) => EventId.make(`kept:adopted:${childThreadId}:${what}`);
  yield* sink.write({
    events: [
      {
        id: idOf("thread"),
        type: "thread.metadata-updated",
        threadId: childThreadId,
        providerInstanceId: child.providerInstanceId,
        occurredAt: now,
        payload: {
          ...child,
          lineage: {
            parentThreadId,
            relationshipToParent: "subagent",
            rootThreadId: parent.thread.lineage.rootThreadId,
          },
          forkedFrom: { type: "node", nodeId },
          updatedAt: now,
        },
      },
      { ...scope, id: idOf("node"), type: "node.updated", payload: made.node },
      { ...scope, id: idOf("task"), type: "subagent.updated", payload: made.task },
      { ...scope, id: idOf("item"), type: "turn-item.updated", payload: made.item },
    ],
  });
});

export const adopt = Effect.fn("family.adopt")(function* (
  parentThreadId: ThreadId,
  childThreadId: ThreadId,
  title: string,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { withLock } = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const adopting = adoption(parentThreadId, childThreadId, title);
  yield* withLock(parentThreadId, withLock(childThreadId, adopting));
  yield* threads.recoverDelegatedTask(childThreadId);
});
