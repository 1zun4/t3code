import { CommandId, MessageId, type ProjectId } from "@t3tools/contracts/baseSchemas";
import { idleCompactionOf, type OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  resolveProjectProviderInstanceEnabled,
  type ServerSettings as Settings,
} from "@t3tools/contracts/settings";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { chooseAccount } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import { isActiveRun } from "./CommandPolicy.ts";
import * as Orchestrator from "./Orchestrator.ts";
import type * as ProjectionStore from "./ProjectionStore.ts";

type DispatchCommand = Parameters<Orchestrator.OrchestratorV2Shape["dispatch"]>[0];
type LimitedThread = Effect.Success<
  ReturnType<ProjectionStore.ProjectionStoreV2["Service"]["getLimitRecoveryCandidates"]>
>[number];

export class AccountPool extends Context.Service<
  AccountPool,
  { readonly moveLimited: (thread: LimitedThread) => Effect.Effect<OrchestrationV2Command | null> }
>()("t3/orchestration-v2/AccountPool") {}

function accountsOf(
  settings: Settings,
  providers: ReadonlyArray<ServerProvider>,
  instanceId: ProviderInstanceId,
  projectId: ProjectId | null,
): ReadonlyArray<ServerProvider> {
  const driver = providers.find((provider) => provider.instanceId === instanceId)?.driver;
  if (driver === undefined || driver === "acpRegistry") return [];
  const order = Object.keys(settings.providerInstances);
  return providers
    .filter(
      (provider) =>
        provider.driver === driver &&
        resolveProjectProviderInstanceEnabled(settings, projectId, provider.instanceId),
    )
    .toSorted((a, b) => order.indexOf(a.instanceId) - order.indexOf(b.instanceId));
}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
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

  const place = Effect.fn("AccountPool.place")(function* (request: DispatchCommand) {
    if (!("modelSelection" in request) || request.modelSelection === undefined) return request;
    const { accountChosen, ...wanted } = request.modelSelection;
    const command = { ...request, modelSelection: wanted };
    if (
      command.type === "delegated_task.remote.request" ||
      (command.type === "thread.create" && command.importedNativeThread !== undefined) ||
      (command.type === "message.dispatch" &&
        (command.restartContinuationOfRunId !== undefined ||
          (command.manualContinuationOfRunId !== undefined && command.creationSource === "server")))
    )
      return command;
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
    if (accounts.length < 2) return command;
    const current =
      command.type === "delegated_task.request" ? undefined : records?.thread.modelSelection;
    const stays = accounts.some((account) => account.instanceId === current?.instanceId)
      ? current?.instanceId
      : undefined;
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const choose = (preferred?: ProviderInstanceId) =>
      chooseAccount(accounts, wanted.model, now, preferred);
    const instanceId =
      accountChosen && choose(wanted.instanceId) === wanted.instanceId
        ? wanted.instanceId
        : stays !== undefined && records?.runs.some(isActiveRun)
          ? stays
          : (choose(stays) ?? stays ?? wanted.instanceId);
    const modelSelection = { ...wanted, instanceId };
    if (
      command.type === "message.dispatch" &&
      current !== undefined &&
      modelSelectionsEqual(modelSelection, current) &&
      records!.runs.every(
        (run) => run.status !== "queued" || modelSelectionsEqual(run.modelSelection, current),
      )
    ) {
      const { modelSelection: _, ...follows } = command;
      return follows;
    }
    return { ...command, modelSelection };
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
    const others = (yield* accountsFor(limited.providerInstanceId, null)).filter(
      (account) => account.instanceId !== limited.providerInstanceId,
    );
    if (chooseAccount(others, model, now) === undefined) return null;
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
      messages.some((message) => idleCompactionOf(message) !== undefined) ||
      thread.modelSelection.model !== model
    )
      return null;
    const spent = new Set(
      turnItems.flatMap((item) => {
        const run = runs.find((candidate) => candidate.id === item.runId);
        return item.type === "error" &&
          item.failure.class === "usage_limit" &&
          Date.parse(item.failure.resetAt ?? "") > now &&
          run?.modelSelection.model === model
          ? [run.providerInstanceId]
          : [];
      }),
    );
    const pick = Effect.map(accountsFor(limited.providerInstanceId, thread.projectId), (accounts) =>
      accounts.find(
        (account) =>
          account.instanceId ===
          chooseAccount(
            accounts.filter((candidate) => !spent.has(candidate.instanceId)),
            model,
            now,
          ),
      ),
    );
    let target = yield* pick;
    if (target && now - (Date.parse(target.usageLimits?.checkedAt ?? "") || 0) > 5 * 60_000) {
      yield* registry.refreshUsageLimits(target.instanceId);
      target = yield* pick;
    }
    if (target === undefined) return null;
    const id = `account-move:${latestRunId}:${Math.floor(now / 60_000)}`;
    return {
      type: "message.dispatch",
      commandId: CommandId.make(id),
      messageId: MessageId.make(id),
      threadId: limited.id,
      manualContinuationOfRunId: latestRunId,
      modelSelection: { ...thread.modelSelection, instanceId: target.instanceId },
      text: "",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "server",
    } satisfies OrchestrationV2Command;
  });

  return Context.make(Orchestrator.OrchestratorV2, {
    ...orchestrator,
    dispatch: (command) =>
      place(command).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Account choice failed; using the requested instance", cause).pipe(
            Effect.as(command),
          ),
        ),
        Effect.flatMap(orchestrator.dispatch),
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
