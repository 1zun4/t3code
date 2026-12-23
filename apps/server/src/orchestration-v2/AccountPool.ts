import {
  CommandId,
  idleCompactionOf,
  isProviderAvailable,
  MessageId,
  type OrchestrationV2Command,
  type ProjectId,
  type ProviderInstanceId,
  resolveProjectProviderInstanceEnabled,
  type ServerProvider,
  type ServerSettings as Settings,
} from "@t3tools/contracts";
import { usageProbeTime } from "@t3tools/provider-core/server/usageLimits";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import { exhaustedUsageWindow } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ResetCreditCoordinator from "../provider/resetCreditCoordinator.ts";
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
  {
    readonly moveLimited: (
      thread: LimitedThread,
    ) => Effect.Effect<OrchestrationV2Command | "later" | null>;
  }
>()("t3/orchestration-v2/AccountPool") {}

const limitingWindow = (
  provider: ServerProvider,
  model: string,
  now: number,
  full: number,
  windows = provider.usageLimits?.windows ?? [],
) =>
  exhaustedUsageWindow(
    provider.usageLimits === undefined
      ? provider
      : {
          ...provider,
          usageLimits: {
            ...provider.usageLimits,
            windows: windows.map((window) => ({
              ...window,
              usedPercent: window.usedPercent >= full ? 100 : 0,
            })),
          },
        },
    now,
    model,
  );

const renewsAt = (provider: ServerProvider, model: string, now: number) =>
  Date.parse(
    limitingWindow(
      provider,
      model,
      now,
      0,
      provider.usageLimits?.windows.filter((window) => window.kind !== "session"),
    )?.resetsAt ?? "",
  ) || Number.MAX_SAFE_INTEGER;

const canRun = (account: ServerProvider, model: string) =>
  account.enabled &&
  account.installed &&
  account.auth.status !== "unauthenticated" &&
  isProviderAvailable(account) &&
  account.models.some((entry) => entry.slug === model || entry.aliases?.includes(model));

export function chooseAccount(
  accounts: ReadonlyArray<ServerProvider>,
  model: string,
  now: number,
  current?: ProviderInstanceId,
): ProviderInstanceId | undefined {
  const able = accounts.filter((account) => canRun(account, model));
  for (const full of [98, 100]) {
    const open = able.filter((account) => limitingWindow(account, model, now, full) === undefined);
    const chosen =
      open.find((account) => account.instanceId === current) ??
      open.toSorted((a, b) => renewsAt(a, model, now) - renewsAt(b, model, now))[0];
    if (chosen) return chosen.instanceId;
  }
  return undefined;
}

interface AccountReset {
  readonly at: number;
  readonly opened: boolean;
}

export function chooseReset(
  accounts: ReadonlyArray<ServerProvider>,
  model: string,
  now: number,
  resets: ReadonlyMap<ProviderInstanceId, AccountReset>,
  refusals: ReadonlyMap<ProviderInstanceId, number>,
  readSince: number,
) {
  const soon = now + 60 * 60_000;
  const refusedUntil = ({ instanceId }: ServerProvider) => refusals.get(instanceId) ?? 0;
  const unchecked = (account: ServerProvider) =>
    account.enabled && !account.installed && account.status === "warning";
  const able = accounts.filter((account) => canRun(account, model) || unchecked(account));
  if (
    able.some(
      (account) =>
        now - (resets.get(account.instanceId)?.at ?? 0) < 60 * 60_000 ||
        (account.usageLimits?.windows.length
          ? limitingWindow(account, model, soon, 100) === undefined ||
            !(Date.parse(usageProbeTime(account) ?? "") > readSince)
          : refusedUntil(account) <= soon),
    )
  )
    return undefined;
  return able
    .flatMap((account) => {
      const { windows = [], resetCredits } = account.usageLimits ?? {};
      const limiting = (given: typeof windows) => limitingWindow(account, model, now, 100, given);
      const latest = limiting(
        windows.toSorted((a, b) => (b.resetsAt ?? "").localeCompare(a.resetsAt ?? "")),
      );
      const renewal = Date.parse(latest?.resetsAt ?? "");
      const credit = (resetCredits?.options ?? [{ ...resetCredits, creditId: undefined }]).find(
        ({ availableCount = 0, windowIds = [] }) =>
          availableCount > 0 &&
          !limiting(
            windows.map((window) =>
              windowIds.includes(window.id) ? { ...window, usedPercent: 0 } : window,
            ),
          ),
      );
      const failed = resets.get(account.instanceId)?.opened === false;
      return credit && renewal > soon && refusedUntil(account) <= renewal + 5 * 60_000
        ? [{ instanceId: account.instanceId, creditId: credit.creditId, failed, renewal }]
        : [];
    })
    .toSorted((a, b) => Number(a.failed) - Number(b.failed) || b.renewal - a.renewal)[0];
}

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

export function hiddenDuplicates(settings: Settings, providers: ReadonlyArray<ServerProvider>) {
  const hidden = (instanceId: ProviderInstanceId) =>
    settings.providerModelPreferences?.[instanceId]?.hiddenModels ?? [];
  return [...new Set(providers.map((provider) => provider.driver))].flatMap((driver) => {
    const first = providers.find((provider) => provider.driver === driver)!;
    const accounts = accountsOf(settings, providers, first.instanceId, null);
    const lead = accounts[0];
    const listed = new Set<string>();
    return accounts.flatMap((account) => {
      const changes =
        account === lead
          ? []
          : account.models.flatMap(({ slug }) => {
              const hide = listed.has(slug) || hidden(lead!.instanceId).includes(slug);
              return hide === hidden(account.instanceId).includes(slug)
                ? []
                : [{ provider: account.instanceId, model: slug, hidden: hide }];
            });
      if (account.enabled && account.auth.status !== "unauthenticated")
        for (const { slug } of account.models) listed.add(slug);
      return changes;
    });
  });
}

const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const instances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const registry = Option.getOrUndefined(
    yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry),
  );
  const coordinator = Option.getOrUndefined(
    yield* Effect.serviceOption(ResetCreditCoordinator.ResetCreditCoordinator),
  );
  if (registry === undefined)
    return Context.make(Orchestrator.OrchestratorV2, orchestrator).pipe(
      Context.add(AccountPool, { moveLimited: () => Effect.succeed(null) }),
    );

  const accountsFor = (instanceId: ProviderInstanceId, projectId: ProjectId | null) =>
    Effect.zipWith(settings.getSettings, registry.getProviders, (current, providers) =>
      accountsOf(current, providers, instanceId, projectId),
    );

  const place = Effect.fn("AccountPool.place")(function* (command: DispatchCommand) {
    if (!("modelSelection" in command) || command.modelSelection === undefined) return command;
    if (
      command.type === "delegated_task.remote.request" ||
      (command.type === "thread.create" && command.importedNativeThread !== undefined) ||
      (command.type === "message.dispatch" &&
        (command.restartContinuationOfRunId !== undefined ||
          (command.manualContinuationOfRunId !== undefined && command.creationSource === "server")))
    )
      return command;
    const wanted = command.modelSelection;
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
    const instanceId =
      stays !== undefined && records?.runs.some(isActiveRun)
        ? stays
        : (chooseAccount(accounts, wanted.model, now, stays) ?? stays ?? wanted.instanceId);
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

  const reads = new Map<ProviderInstanceId, number>();
  const resets = new Map<ProviderInstanceId, AccountReset>();

  const bankedReset = Effect.fnUntraced(function* (
    accounts: ReadonlyArray<ServerProvider>,
    model: string,
    now: number,
    refusals: ReadonlyMap<ProviderInstanceId, number>,
    readSince: number,
  ) {
    const stale = accounts.filter(({ instanceId }) => (reads.get(instanceId) ?? 0) <= readSince);
    if (stale.length === 0)
      return chooseReset(accounts, model, now, resets, refusals, readSince) ?? null;
    const at = DateTime.toEpochMillis(yield* DateTime.now);
    yield* Effect.forEach(stale, ({ instanceId }) => registry.refreshUsageLimits(instanceId), {
      concurrency: "unbounded",
      discard: true,
    });
    for (const { instanceId } of stale) reads.set(instanceId, at);
    return "later" as const;
  });

  const redeem = Effect.fn("AccountPool.redeem")(function* (
    instanceId: ProviderInstanceId,
    creditId: string | undefined,
    model: string,
  ) {
    const instance = yield* instances.getInstance(instanceId);
    yield* (instance?.consumeResetCredit?.(creditId) ?? Effect.succeed("noCredit" as const)).pipe(
      Effect.tap((outcome) =>
        Effect.logInfo("Asked for a banked limit reset", { instanceId, outcome }),
      ),
      Effect.catchCause((cause) => Effect.logWarning("Could not use a banked limit reset", cause)),
    );
    const at = DateTime.toEpochMillis(yield* DateTime.now);
    resets.set(instanceId, { at, opened: false });
    yield* registry.refreshUsageLimits(instanceId);
    const account = (yield* registry.getProviders).filter(
      (provider) => provider.instanceId === instanceId,
    );
    if (chooseAccount(account, model, at)) resets.set(instanceId, { at, opened: true });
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
    const { autoResumeLimitedThreads, snoozeLimitedThreads } = yield* settings.getSettings;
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
    const refusal = (instanceId: ProviderInstanceId, at: DateTime.Utc, until: number) =>
      until > now && DateTime.toEpochMillis(at) > (resets.get(instanceId)?.at ?? 0)
        ? [[instanceId, until] as const]
        : [];
    const open = (
      accounts: ReadonlyArray<ServerProvider>,
      refusals: ReadonlyMap<ProviderInstanceId, number>,
    ) =>
      chooseAccount(
        accounts.filter(({ instanceId }) => !refusals.has(instanceId)),
        model,
        now,
      );
    const instance = yield* instances.getInstance(limited.providerInstanceId);
    const mayReset = autoResumeLimitedThreads && instance?.consumeResetCredit !== undefined;
    const pool = yield* accountsFor(limited.providerInstanceId, null);
    const lastRefusal = new Map(
      refusal(limited.providerInstanceId, limited.latestRunCompletedAt ?? limited.updatedAt, reset),
    );
    if (open(pool, lastRefusal) === undefined) {
      if (!mayReset) return null;
      const banked = yield* bankedReset(pool, model, now, lastRefusal, now - 15 * 60_000);
      if (banked === null || banked === "later") return banked;
    }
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
      thread.modelSelection.model !== model ||
      DateTime.toEpochMillis(thread.updatedAt) !== DateTime.toEpochMillis(limited.updatedAt)
    )
      return null;
    const refusals = new Map(
      turnItems.flatMap((item) => {
        const run = runs.find((candidate) => candidate.id === item.runId);
        return item.type === "error" &&
          item.failure.class === "usage_limit" &&
          run?.modelSelection.model === model
          ? refusal(run.providerInstanceId, item.updatedAt, Date.parse(item.failure.resetAt ?? ""))
          : [];
      }),
    );
    const accounts = accountsFor(limited.providerInstanceId, thread.projectId);
    const pick = Effect.map(accounts, (accounts) =>
      accounts.find((account) => account.instanceId === open(accounts, refusals)),
    );
    let target = yield* pick;
    if (target && now - (Date.parse(target.usageLimits?.checkedAt ?? "") || 0) > 5 * 60_000) {
      yield* registry.refreshUsageLimits(target.instanceId);
      target = yield* pick;
      if (target === undefined) return "later";
    }
    if (target === undefined) {
      if (!mayReset) return null;
      const likely = yield* bankedReset(yield* accounts, model, now, refusals, now - 15 * 60_000);
      if (likely === null || likely === "later") return likely;
      const banked = yield* bankedReset(
        yield* accounts,
        model,
        now,
        refusals,
        Math.max(now - 60_000, coordinator ? yield* coordinator.lastClaimAt : 0),
      );
      if (banked === null || banked === "later") return banked;
      yield* redeem(banked.instanceId, banked.creditId, model);
      return "later";
    }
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

  yield* Stream.concat(
    Stream.fromEffect(Effect.void),
    Stream.merge(registry.streamChanges, settings.streamChanges),
  ).pipe(
    Stream.runForEach(() =>
      Effect.zipWith(settings.getSettings, registry.getProviders, hiddenDuplicates).pipe(
        Effect.flatMap((changes) =>
          changes.length === 0
            ? Effect.void
            : settings.updateSettings({ setModelsHidden: changes }),
        ),
        Effect.ignoreCause({ log: true }),
      ),
    ),
    Effect.forkScoped,
  );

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
