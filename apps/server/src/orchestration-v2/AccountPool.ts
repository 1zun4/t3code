import {
  CommandId,
  MessageId,
  type ProjectId,
  type ProviderSessionId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import {
  idleCompactionOf,
  isCompactionCommandMessage,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderSession,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { chooseAccount, exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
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
  EndedBackgroundWork,
  hasQuotaAgain,
  MOVE_ID,
  OwnAccountCommand,
  sleepsUntilReset,
} from "./AccountPlacement.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import * as EventSink from "./EventSink.ts";
import { isBufferedProviderNotification } from "./NotificationMailbox.ts";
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

interface Placement {
  readonly command: DispatchCommand;
  readonly ownAccount?: DispatchCommand;
  readonly left?: ProviderInstanceId;
  readonly ends?: Effect.Success<typeof EndedBackgroundWork>;
  readonly wakes?: boolean;
}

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
    instanceIds: ReadonlyArray<ProviderInstanceId>,
  ) {
    const { providerSessions, providerThreads } = yield* orchestrator.getThreadRecords(threadId, [
      "providerSessions",
      "providerThreads",
    ]);
    return yield* Effect.filter(
      providerSessions.filter(
        (session) =>
          instanceIds.includes(session.providerInstanceId) &&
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

  const conversationWithWork = Effect.fn("AccountPool.conversationWithWork")(function* (
    threadId: ThreadId,
    instanceIds: ReadonlyArray<ProviderInstanceId>,
  ) {
    const working = yield* sessionsWithWork(threadId, instanceIds);
    if (working.length === 0) return undefined;
    const conversation = Orchestrator.conversationProviderThread(
      yield* orchestrator.getThreadRecords(threadId, ["providerThreads", "runs", "turnItems"], {
        turnItemTypes: ["user_message"],
      }),
    );
    return working.find((session) => session.id === conversation?.providerSessionId);
  });

  const endedWork = Effect.fn("AccountPool.endedWork")(function* (
    threadId: ThreadId,
    sessions: ReadonlyArray<OrchestrationV2ProviderSession>,
  ) {
    const { providerThreads, runs, turnItems } = yield* orchestrator.getThreadRecords(
      threadId,
      ["providerThreads", "runs", "turnItems"],
      {
        turnItemTypes: ["command_execution", "dynamic_tool", "subagent"],
        turnItemStatuses: ["pending", "running", "waiting"],
      },
    );
    const ended = new Map<ProviderSessionId, Array<OrchestrationV2DomainEvent>>(
      sessions.map(({ id }) => [id, []]),
    );
    for (const thread of providerThreads) {
      const events =
        thread.providerSessionId === null ? undefined : ended.get(thread.providerSessionId);
      const run = latestStartedRun(runs, thread.id);
      if (events === undefined || thread.ownerNodeId !== null || run === undefined) continue;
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
      events.push({
        id: yield* ids.allocate.event({ threadId }),
        type: "run.background-work-cancelled",
        threadId,
        runId: run.id,
        providerInstanceId: run.providerInstanceId,
        occurredAt: yield* DateTime.now,
        payload: { runId: run.id, restartCancelledBackgroundWork },
      });
    }
    return ended;
  });

  const moveQueue = Effect.fn("AccountPool.moveQueue")(function* (
    threadId: ThreadId,
    left: ProviderInstanceId,
  ) {
    const { runs, thread } = yield* orchestrator.getThreadRecords(threadId, ["runs"], {
      runStatuses: ["queued"],
    });
    const waiting = runs.filter((run) => run.modelSelection.instanceId === left);
    if (thread.modelSelection.instanceId === left || waiting.length === 0) return;
    const { messages } = yield* orchestrator.getThreadRecords(threadId, ["messages"], {
      messageIds: waiting.map((run) => run.userMessageId),
    });
    const accounts = yield* accountsFor(left, thread.projectId);
    const now = yield* DateTime.now;
    for (const run of waiting) {
      const message = messages.find((candidate) => candidate.id === run.userMessageId);
      if (message !== undefined && isBufferedProviderNotification(message)) {
        yield* orchestrator.dispatch({
          type: "queued-run.cancel",
          commandId: CommandId.make(`${MOVE_ID}${run.id}`),
          threadId,
          runId: run.id,
        });
        continue;
      }
      const instanceId = chooseAccount(
        accounts,
        run.modelSelection.model,
        DateTime.toEpochMillis(now),
        thread.modelSelection.instanceId,
      );
      if (instanceId === undefined || run.activeAttemptId === null) continue;
      yield* eventSink.writeIfRunCurrent({
        threadId,
        runId: run.id,
        activeAttemptId: run.activeAttemptId,
        expectedStatus: "queued",
        events: [
          {
            id: yield* ids.allocate.event({ threadId }),
            type: "run.updated",
            threadId,
            runId: run.id,
            providerInstanceId: instanceId,
            occurredAt: now,
            payload: {
              ...run,
              modelSelection: { ...run.modelSelection, instanceId },
              providerInstanceId: instanceId,
            },
          },
        ],
      });
    }
  });

  const place = Effect.fn("AccountPool.place")(function* (request: DispatchCommand) {
    if (!("modelSelection" in request) || request.modelSelection === undefined)
      return { command: request };
    const { accountChosen, ...wanted } = request.modelSelection;
    const command = { ...request, modelSelection: wanted };
    if (
      command.type === "delegated_task.remote.request" ||
      (command.type === "thread.create" && command.importedNativeThread !== undefined) ||
      (command.type === "message.dispatch" && command.restartContinuationOfRunId !== undefined)
    )
      return { command };
    if (command.type === "message.dispatch" && command.commandId.startsWith(MOVE_ID)) {
      if (command.freshContext === true) return { command, wakes: true };
      const { thread } = yield* orchestrator.getThreadRecords(command.threadId, []);
      const left = thread.modelSelection.instanceId;
      const working =
        left === wanted.instanceId ? [] : yield* sessionsWithWork(command.threadId, [left]);
      return { command, left, ends: yield* endedWork(command.threadId, working) };
    }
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
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const isUsable = (instanceId: ProviderInstanceId) =>
      chooseAccount(
        accounts.filter((account) => account.instanceId === instanceId),
        wanted.model,
        now,
      ) !== undefined;
    if (accounts.length < 2) return { command, isOpen: isUsable(wanted.instanceId) };
    const current =
      command.type === "delegated_task.request" ? undefined : records?.thread.modelSelection;
    const stays = accounts.some((account) => account.instanceId === current?.instanceId)
      ? current?.instanceId
      : undefined;
    const choose = (preferred?: ProviderInstanceId) =>
      chooseAccount(accounts, wanted.model, now, preferred);
    const picked = accountChosen === true && isUsable(wanted.instanceId);
    const isSideRun =
      command.type === "message.dispatch" &&
      command.freshContext === true &&
      command.scheduledTaskId !== undefined;
    const isRunning = stays !== undefined && records?.runs.some(isActiveRun) === true;
    let instanceId = picked
      ? wanted.instanceId
      : isRunning
        ? stays
        : (choose(stays) ?? stays ?? wanted.instanceId);
    const working =
      picked || isRunning || stays === undefined
        ? undefined
        : yield* conversationWithWork(
            records!.thread.id,
            accounts.map((account) => account.instanceId).filter((id) => id !== instanceId),
          );
    const picksModel =
      working !== undefined &&
      current?.model !== wanted.model &&
      !isUsable(working.providerInstanceId);
    let ends: Effect.Success<typeof EndedBackgroundWork> = new Map();
    if (working !== undefined && !picksModel) {
      const account = accounts.find((entry) => entry.instanceId === working.providerInstanceId);
      if (
        command.type !== "message.dispatch" ||
        exhaustedUsageWindow(account, now, wanted.model) === undefined ||
        !isUsable(instanceId)
      )
        instanceId = working.providerInstanceId;
      else if (!isSideRun) ends = yield* endedWork(command.threadId, [working]);
    }
    const modelSelection = { ...wanted, instanceId };
    const own = { ...wanted, instanceId: stays ?? wanted.instanceId };
    const isOpen = isUsable(instanceId);
    if (
      command.type === "message.dispatch" &&
      current !== undefined &&
      modelSelectionsEqual(modelSelection, current) &&
      records!.runs.every(
        (run) => run.status !== "queued" || modelSelectionsEqual(run.modelSelection, current),
      )
    ) {
      const { modelSelection: _, ...follows } = command;
      return { command: follows, ends, isOpen };
    }
    return {
      command: { ...command, modelSelection },
      ends,
      isOpen,
      ...(picked || picksModel || own.instanceId === instanceId
        ? {}
        : { ownAccount: { ...command, modelSelection: own } }),
      ...(stays === undefined || stays === instanceId || isSideRun || (picked && isUsable(stays))
        ? {}
        : { left: stays }),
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
    const { thread } = yield* orchestrator.getThreadRecords(request.threadId, []);
    const placed = yield* place({ ...request, modelSelection: thread.modelSelection });
    const wakes = placed.isOpen === true && sleepsUntilReset(thread, yield* settings.getSettings);
    return "ownAccount" in placed
      ? { ...placed, ownAccount: request, wakes }
      : { ...placed, command: request, wakes };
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
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    if (
      Date.parse(recovery.resetAt) <= now ||
      (snoozedUntil != null &&
        DateTime.toEpochMillis(snoozedUntil) > now &&
        !sleepsUntilReset(limited, yield* settings.getSettings))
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
    const isSpent = (account: ServerProvider) => {
      if (
        limited.refusedContinuationOfRunId !== undefined &&
        account.instanceId === limited.providerInstanceId
      )
        return true;
      const refusals = turnItems.flatMap((item) => {
        const run = runs.find((candidate) => candidate.id === item.runId);
        return item.type === "error" &&
          item.failure.class === "usage_limit" &&
          Date.parse(item.failure.resetAt ?? "") > now &&
          run?.modelSelection.model === model &&
          run.providerInstanceId === account.instanceId
          ? [{ item, isMove: run.userMessageId.startsWith(MOVE_ID) }]
          : [];
      });
      return (
        refusals.filter(({ isMove }) => isMove).length > 1 ||
        refusals.some(({ item }) => !hasQuotaAgain(account, model, item))
      );
    };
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
    const id = `${MOVE_ID}${latestRunId}:${Math.floor(now / 60_000)}`;
    const freshContext = runs.find((run) => run.id === latestRunId)?.freshContext;
    const repeated = messages.find(
      (message) =>
        isCompactionCommandMessage(message) ||
        (freshContext === true && message.scheduledTaskId !== undefined),
    );
    return {
      type: "message.dispatch",
      commandId: CommandId.make(id),
      messageId: MessageId.make(id),
      threadId: limited.id,
      modelSelection: { ...thread.modelSelection, instanceId: target.instanceId },
      attachments: repeated?.attachments ?? [],
      dispatchMode: { type: "start_immediately" },
      ...(repeated === undefined
        ? {
            manualContinuationOfRunId: latestRunId,
            text: "Continue where you left off.",
            createdBy: "agent",
            creationSource: "server",
          }
        : {
            freshContext,
            scheduledTaskId: repeated.scheduledTaskId,
            idleCompaction: repeated.idleCompaction,
            text: repeated.text,
            createdBy: repeated.createdBy,
            creationSource: repeated.creationSource,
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
        Effect.flatMap(({ command, ends = new Map(), left, ownAccount, wakes }: Placement) =>
          orchestrator.dispatch(command).pipe(
            Effect.provideService(EndedBackgroundWork, ends),
            Effect.provideService(OwnAccountCommand, ownAccount),
            Effect.tap(() =>
              command.type === "message.dispatch" && wakes === true
                ? orchestrator
                    .dispatch({
                      type: "thread.unsnooze",
                      commandId: CommandId.make(`${MOVE_ID}wake:${command.commandId}`),
                      threadId: command.threadId,
                      reason: "user",
                    })
                    .pipe(
                      Effect.catchCause((cause) =>
                        Effect.logWarning("Could not wake a thread that goes on", cause),
                      ),
                    )
                : Effect.void,
            ),
            Effect.tap(() =>
              command.type === "message.dispatch" && left !== undefined
                ? moveQueue(command.threadId, left).pipe(
                    Effect.catchCause((cause) =>
                      Effect.logWarning("Could not move a thread's queue", cause),
                    ),
                  )
                : Effect.void,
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
