import { EventId, NodeId, TurnItemId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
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

const nestedIn = Effect.fn("family.nestedIn")(function* (threadId: ThreadId) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const relatives = yield* projections.listLiveNestedThreads(threadId);
  const found = [threadId];
  for (const id of found) {
    found.push(...relatives.flatMap((one) => (one.parentThreadId === id ? [one.threadId] : [])));
  }
  return found.slice(1);
});

type Asked = { readonly title: string } | { readonly taskId: NodeId };

const adoption = Effect.fn("family.adoption")(function* (
  parentThreadId: ThreadId,
  childThreadId: ThreadId,
  asked: Asked,
) {
  const sink = yield* EventSink.EventSinkV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { withLock } = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const { thread } = yield* threads.getThreadRecords(childThreadId, []);
  const { delegatedFrom: _from, ...child } = thread;
  if (child.lineage.parentThreadId !== null) return;
  const nodeId = "taskId" in asked ? asked.taskId : NodeId.make(`node:kept:${childThreadId}`);
  const parent = yield* threads.getThreadRecords(
    parentThreadId,
    ["runs", "subagents", "turnItems"],
    { subagentIds: [nodeId], turnItemNodeIds: [nodeId], turnItemTypes: ["subagent"] },
  );
  const { rootThreadId } = parent.thread.lineage;
  const now = yield* DateTime.now;
  const scope = { threadId: parentThreadId, nodeId, occurredAt: now };
  const idOf = (what: string) => EventId.make(`kept:adopted:${childThreadId}:${what}`);
  const events: Array<OrchestrationV2DomainEvent> = [
    {
      id: idOf("thread"),
      type: "thread.metadata-updated",
      threadId: childThreadId,
      providerInstanceId: child.providerInstanceId,
      occurredAt: now,
      payload: {
        ...child,
        lineage: { parentThreadId, relationshipToParent: "subagent", rootThreadId },
        forkedFrom: { type: "node", nodeId },
        updatedAt: now,
      },
    },
  ];
  if ("title" in asked) {
    const owner = followUpOwnerRun(parent.runs);
    if (owner === null || owner.rootNodeId === null) return;
    const made = yield* newTask(nodeId, owner, owner.rootNodeId, childThreadId, asked.title);
    events.push(
      { ...scope, id: idOf("node"), type: "node.updated", payload: made.node },
      { ...scope, id: idOf("task"), type: "subagent.updated", payload: made.task },
      { ...scope, id: idOf("item"), type: "turn-item.updated", payload: made.item },
    );
  } else {
    const [task] = parent.subagents;
    if (task === undefined || task.result !== null) return;
    const here = { remoteChild: undefined, childThreadId, updatedAt: now };
    events.push({
      ...scope,
      id: idOf("task"),
      type: "subagent.updated",
      payload: { ...task, ...here },
    });
    for (const item of parent.turnItems) {
      if (item.type !== "subagent") continue;
      const payload = { ...item, ...here };
      events.push({ ...scope, id: idOf("item"), type: "turn-item.updated", payload });
    }
  }
  const nested = yield* nestedIn(childThreadId);
  const writing = Effect.gen(function* () {
    for (const threadId of nested) {
      const { thread: own } = yield* threads.getThreadRecords(threadId, []);
      events.push({
        id: idOf(`root:${threadId}`),
        type: "thread.metadata-updated",
        threadId,
        providerInstanceId: own.providerInstanceId,
        occurredAt: now,
        payload: { ...own, lineage: { ...own.lineage, rootThreadId } },
      });
    }
    yield* sink.write({ events });
  });
  yield* nested.reduceRight((locked, threadId) => withLock(threadId, locked), writing);
});

export const adopt = Effect.fn("family.adopt")(function* (
  parentThreadId: ThreadId,
  childThreadId: ThreadId,
  asked: Asked,
) {
  const threads = yield* ThreadManagement.ThreadManagementService;
  const { withLock } = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const adopting = adoption(parentThreadId, childThreadId, asked);
  yield* withLock(parentThreadId, withLock(childThreadId, adopting));
  yield* threads.recoverDelegatedTask(childThreadId);
});
