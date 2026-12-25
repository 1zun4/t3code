import {
  CommandId,
  idleCompactionOf,
  isCompactionCommandMessage,
  MessageId,
  type OrchestrationV2Command,
  type OrchestrationV2ProviderSession,
  type ProjectId,
  type ProviderInstanceId,
  type ServerProvider,
  type ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { chooseAccount } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  accountsOf,
  type DispatchCommand,
  hasQuotaAgain,
  OwnAccountCommand,
} from "./AccountPlacement.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import type * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import {
  awaitingProviderThreadId,
  cancelledRosterTaskWork,
  cancelledTurnItemWork,
  latestStartedRun,
  mergeRestartCancelledBackgroundWork,
} from "./RestartBackgroundNote.ts";

type LimitedThread = Effect.Success<
  ReturnType<ProjectionStore.ProjectionStoreV2["Service"]["getLimitRecoveryCandidates"]>
>[number];

export class AccountPool extends Context.Service<
  AccountPool,
  { readonly moveLimited: (thread: LimitedThread) => Effect.Effect<OrchestrationV2Command | null> }
>()("t3/orchestration-v2/AccountPool") {}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const registry = Option.getOrUndefined(
    yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry),
  );
  if (registry === undefined)
    return Context.make(Orchestrator.OrchestratorV2, orchestrator).pipe(
      Context.add(AccountPool, { moveLimited: () => Effect.succeed(null) }),
    );

  const accountsFor = (instanceId: ProviderInstanceId, projectId: ProjectId | null) =>
    Effect.zipWith(settings.getSettings, registry.getProviders, (current, providers) =>
      accountsOf(current, providers, instanceId, projectId),
    );

  const sessionsWithWork = Effect.fn("AccountPool.sessionsWithWork")(function* (
    threadId: ThreadId,
    instanceId: ProviderInstanceId,
  ) {
    const { providerSessions, providerThreads } = yield* orchestrator.getThreadRecords(threadId, [
      "providerSessions",
      "providerThreads",
    ]);
    return yield* Effect.filter(
      providerSessions.filter(
        (session) =>
          session.providerInstanceId === instanceId &&
          session.status !== "stopped" &&
          session.status !== "error",
      ),
      Effect.fnUntraced(function* ({ capabilities, id }) {
        const runtime = Option.getOrUndefined(yield* sessions.get(id));
        const probes =
          runtime?.hasPendingBackgroundWork &&
          !capabilities.sessions.supportsMultipleProviderThreadsPerSession
            ? [runtime.hasPendingBackgroundWork]
            : providerThreads
                .filter((thread) => thread.providerSessionId === id)
                .map((thread) => runtime?.hasPendingBackgroundWorkForThread?.(thread));
        for (const probe of probes) {
          if (probe && (yield* probe.pipe(Effect.catchCause(() => Effect.succeed(true)))))
            return true;
        }
        return false;
      }),
    );
  });

  const endSession = Effect.fn("AccountPool.endSession")(function* (
    threadId: ThreadId,
    session: OrchestrationV2ProviderSession,
  ) {
    const records = yield* orchestrator.getThreadRecords(
      threadId,
      ["providerThreads", "runs", "turnItems"],
      {
        turnItemTypes: ["command_execution", "dynamic_tool", "subagent"],
        turnItemStatuses: ["pending", "running", "waiting"],
      },
    );
    const { runs, turnItems } = records;
    const providerThreads = records.providerThreads.filter(
      (thread) => thread.providerSessionId === session.id && thread.ownerNodeId === null,
    );
    for (const thread of providerThreads) {
      const run = latestStartedRun(runs, thread.id);
      if (run === undefined) continue;
      const restartCancelledBackgroundWork = mergeRestartCancelledBackgroundWork(
        run.restartCancelledBackgroundWork ?? [],
        (thread.pendingBackgroundTasks ?? []).map(cancelledRosterTaskWork),
        turnItems.flatMap((item) =>
          awaitingProviderThreadId(item, runs) === thread.id &&
          (item.type !== "subagent" || item.origin === "provider_native")
            ? (cancelledTurnItemWork(item) ?? [])
            : [],
        ),
      );
      if (restartCancelledBackgroundWork.length === 0) continue;
      yield* eventSink.write({
        events: [
          {
            id: yield* ids.allocate.event({ threadId }),
            type: "run.background-work-cancelled",
            threadId,
            runId: run.id,
            providerInstanceId: run.providerInstanceId,
            occurredAt: yield* DateTime.now,
            payload: { runId: run.id, restartCancelledBackgroundWork },
          },
        ],
      });
    }
    const moving = providerThreads.find(
      (thread) => thread.id === records.thread.activeProviderThreadId,
    );
    yield* sessions.detach({
      providerSessionId: session.id,
      threadId,
      detail: "Provider account changed.",
      ...(moving === undefined ? {} : { handoffProviderThread: moving }),
    });
  });

  const place = Effect.fn("AccountPool.place")(function* (request: DispatchCommand) {
    if (!("modelSelection" in request) || request.modelSelection === undefined)
      return { command: request };
    const { accountChosen, ...wanted } = request.modelSelection;
    const command = { ...request, modelSelection: wanted };
    if (
      command.type === "delegated_task.remote.request" ||
      (command.type === "thread.create" && command.importedNativeThread !== undefined) ||
      (command.type === "message.dispatch" &&
        (command.restartContinuationOfRunId !== undefined ||
          (command.manualContinuationOfRunId !== undefined && command.creationSource === "server")))
    )
      return { command };
    const records =
      command.type === "thread.create"
        ? undefined
        : yield* orchestrator.getThreadRecords(
            command.type === "delegated_task.request" ? command.parentThreadId : command.threadId,
            ["runs"],
            { runStatuses: ["queued", "preparing", "starting", "running", "waiting"] },
          );
    const accounts = yield* accountsFor(
      wanted.instanceId,
      command.type === "thread.create" ? command.projectId : (records?.thread.projectId ?? null),
    );
    if (accounts.length < 2) return { command };
    const current =
      command.type === "delegated_task.request" ? undefined : records?.thread.modelSelection;
    const stays = accounts.some((account) => account.instanceId === current?.instanceId)
      ? current?.instanceId
      : undefined;
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const choose = (preferred?: ProviderInstanceId) =>
      chooseAccount(accounts, wanted.model, now, preferred);
    const isUsable = (instanceId: ProviderInstanceId) =>
      chooseAccount(
        accounts.filter((account) => account.instanceId === instanceId),
        wanted.model,
        now,
      ) !== undefined;
    const picked = accountChosen === true && choose(wanted.instanceId) === wanted.instanceId;
    let instanceId = picked
      ? wanted.instanceId
      : stays !== undefined && records?.runs.some(isActiveRun)
        ? stays
        : (choose(stays) ?? stays ?? wanted.instanceId);
    if (!picked && stays !== undefined && instanceId !== stays) {
      const threadId = records!.thread.id;
      const working = yield* sessionsWithWork(threadId, stays);
      const isSideRun =
        command.type === "message.dispatch" &&
        command.freshContext === true &&
        command.scheduledTaskId !== undefined;
      if (working.length > 0 && (command.type !== "message.dispatch" || isUsable(stays)))
        instanceId = stays;
      else if (!isSideRun)
        yield* Effect.forEach(working, (session) => endSession(threadId, session));
    }
    const modelSelection = { ...wanted, instanceId };
    const own = { ...wanted, instanceId: stays ?? wanted.instanceId };
    if (
      command.type === "message.dispatch" &&
      current !== undefined &&
      modelSelectionsEqual(modelSelection, current) &&
      records!.runs.every(
        (run) => run.status !== "queued" || modelSelectionsEqual(run.modelSelection, current),
      )
    ) {
      const { modelSelection: _, ...follows } = command;
      return { command: follows };
    }
    return {
      command: { ...command, modelSelection },
      ...(picked || own.instanceId === instanceId
        ? {}
        : { ownAccount: { ...command, modelSelection: own } }),
    };
  });

  const placeRequest = Effect.fn("AccountPool.placeRequest")(function* (request: DispatchCommand) {
    if (
      request.type !== "message.dispatch" ||
      request.modelSelection !== undefined ||
      request.creationSource === "provider" ||
      request.usageLimitContinuationOfRunId !== undefined ||
      request.idleCompaction === "beforeCacheExpires"
    )
      return yield* place(request);
    const { modelSelection } = (yield* orchestrator.getThreadRecords(request.threadId, [])).thread;
    const placed = yield* place({ ...request, modelSelection });
    return "ownAccount" in placed
      ? { command: placed.command, ownAccount: request }
      : { command: request };
  });

  const moveLimited = Effect.fn("AccountPool.moveLimited")(function* (limited: LimitedThread) {
    const { limitRecovery: recovery, latestRunId, snoozedUntil } = limited;
    if (
      latestRunId === null ||
      !recovery?.autoResume ||
      recovery.runId !== latestRunId ||
      recovery.resetAt !== limited.usageLimitResetAt
    )
      return null;
    const { snoozeLimitedThreads } = yield* settings.getSettings;
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const reset = Date.parse(recovery.resetAt);
    if (
      reset <= now ||
      (snoozedUntil != null &&
        DateTime.toEpochMillis(snoozedUntil) > now &&
        !(
          snoozeLimitedThreads &&
          recovery.snooze &&
          DateTime.toEpochMillis(snoozedUntil) === reset
        ))
    )
      return null;
    const model = limited.latestRunModel;
    if (
      chooseAccount(yield* accountsFor(limited.providerInstanceId, null), model, now) === undefined
    )
      return null;
    const { messages, runs, thread, turnItems } = yield* orchestrator.getThreadRecords(
      limited.id,
      ["messages", "runs", "turnItems"],
      { messageRunIds: [latestRunId], turnItemTypes: ["error"], turnItemStatuses: ["failed"] },
    );
    const { parentThreadId, relationshipToParent } = thread.lineage;
    const parent =
      relationshipToParent === "subagent" && parentThreadId !== null
        ? (yield* orchestrator
            .getThreadRecords(parentThreadId, [])
            .pipe(Effect.orElseSucceed(() => null)))?.thread
        : undefined;
    if (
      parent?.settledOverride === "settled" ||
      parent?.archivedAt != null ||
      parent?.deletedAt != null ||
      thread.handoff?.state === "departing" ||
      thread.handoff?.state === "departed" ||
      messages.some((message) => idleCompactionOf(message) === "beforeCacheExpires") ||
      thread.modelSelection.model !== model
    )
      return null;
    const isSpent = (account: ServerProvider) =>
      turnItems.some((item) => {
        const run = runs.find((candidate) => candidate.id === item.runId);
        return (
          item.type === "error" &&
          item.failure.class === "usage_limit" &&
          Date.parse(item.failure.resetAt ?? "") > now &&
          run?.modelSelection.model === model &&
          run.providerInstanceId === account.instanceId &&
          !hasQuotaAgain(account, model, item)
        );
      });
    const pick = Effect.map(
      accountsFor(limited.providerInstanceId, thread.projectId),
      (accounts) => {
        const open = accounts.filter((account) => !isSpent(account));
        const chosen = chooseAccount(open, model, now, limited.providerInstanceId);
        return open.find((account) => account.instanceId === chosen);
      },
    );
    let target = yield* pick;
    if (target && now - (Date.parse(target.usageLimits?.checkedAt ?? "") || 0) > 5 * 60_000) {
      yield* registry.refreshUsageLimits(target.instanceId);
      target = yield* pick;
    }
    if (target === undefined || (yield* orchestrator.hasUnsettledCheckpointCapture(limited.id)))
      return null;
    if (target.instanceId !== limited.providerInstanceId) {
      const working = yield* sessionsWithWork(limited.id, limited.providerInstanceId);
      yield* Effect.forEach(working, (session) => endSession(limited.id, session));
    }
    const id = `account-move:${latestRunId}:${Math.floor(now / 60_000)}`;
    const compaction = messages.find(isCompactionCommandMessage);
    return {
      type: "message.dispatch",
      commandId: CommandId.make(id),
      messageId: MessageId.make(id),
      threadId: limited.id,
      modelSelection: {
        ...thread.modelSelection,
        instanceId: target.instanceId,
        accountChosen: true,
      },
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      ...(compaction === undefined
        ? {
            manualContinuationOfRunId: latestRunId,
            text: "Continue where you left off.",
            createdBy: "agent",
            creationSource: "server",
          }
        : {
            idleCompaction: compaction.idleCompaction,
            text: compaction.text,
            createdBy: compaction.createdBy,
            creationSource: compaction.creationSource,
          }),
    } satisfies OrchestrationV2Command;
  });

  return Context.make(Orchestrator.OrchestratorV2, {
    ...orchestrator,
    dispatch: (request) =>
      placeRequest(request).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Account choice failed; using the requested instance", cause).pipe(
            Effect.as({ command: request }),
          ),
        ),
        Effect.flatMap((placed) =>
          orchestrator
            .dispatch(placed.command)
            .pipe(
              Effect.provideService(
                OwnAccountCommand,
                "ownAccount" in placed ? placed.ownAccount : undefined,
              ),
            ),
        ),
      ),
  }).pipe(
    Context.add(AccountPool, {
      moveLimited: (thread) =>
        moveLimited(thread).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("Could not move a limited thread", cause).pipe(Effect.as(null)),
          ),
        ),
    }),
  );
});

export const layer = Layer.effectContext(make);
