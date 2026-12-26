import type { ProjectId, ProviderSessionId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  resolveProjectProviderInstanceEnabled,
  type ServerSettings as Settings,
} from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { usageReports } from "@t3tools/provider-core/server/usageLimits";
import {
  latestExecutedRun,
  latestRootProviderFailure,
} from "@t3tools/shared/orchestrationV2ThreadError";
import { chooseAccount, windowLimitsModel } from "@t3tools/shared/usageLimits";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import type { DelegateLaunches } from "./DelegateLaunches.ts";
import type * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

export type DispatchCommand = Parameters<Orchestrator.OrchestratorV2Shape["dispatch"]>[0];

export const MOVE_ID = "account-move:";

export const OwnAccountCommand = Context.Reference<DispatchCommand | undefined>(
  "t3/orchestration-v2/OwnAccountCommand",
  { defaultValue: () => undefined },
);

export const EndedBackgroundWork = Context.Reference<
  ReadonlyMap<ProviderSessionId, ReadonlyArray<OrchestrationV2DomainEvent>>
>("t3/orchestration-v2/EndedBackgroundWork", { defaultValue: () => new Map() });

export const planOrKeepAccount = <A, E, R>(
  command: DispatchCommand,
  plan: (command: DispatchCommand) => Effect.Effect<A, E, R>,
) =>
  plan(command).pipe(
    Effect.catch((cause) =>
      Effect.flatMap(OwnAccountCommand, (own) =>
        own?.commandId === command.commandId
          ? plan(own).pipe(
              Effect.provideService(EndedBackgroundWork, new Map()),
              Effect.tap(() =>
                Effect.logWarning("Kept a thread's account; the chosen one could not take over", {
                  commandId: command.commandId,
                  cause,
                }),
              ),
            )
          : Effect.fail(cause),
      ),
    ),
  );

export function runsAcrossAccounts(
  run: OrchestrationV2Run,
  { providerThreads, runs }: Pick<OrchestrationV2ThreadProjection, "providerThreads" | "runs">,
): ReadonlyArray<OrchestrationV2Run> {
  const previous = latestExecutedRun(runs.filter((candidate) => candidate.id !== run.id));
  const driverOf = ({ providerThreadId }: OrchestrationV2Run) =>
    providerThreads.find((thread) => thread.id === providerThreadId)?.driver;
  if (
    previous === null ||
    previous.providerInstanceId === run.providerInstanceId ||
    driverOf(previous) !== driverOf(run) ||
    run.freshContext
  )
    return runs;
  return runs.map((candidate) =>
    candidate === previous ? { ...previous, providerThreadId: run.providerThreadId } : candidate,
  );
}

export const withRefusedNotices = Effect.fn("AccountPlacement.withRefusedNotices")(function* (
  projections: Pick<ProjectionStore.ProjectionStoreV2Shape, "getThreadRecords">,
  threadId: ThreadId,
  runs: ReadonlyArray<OrchestrationV2Run>,
  items: ReadonlyArray<ProjectionStore.ProviderSwitchHistoryItem>,
) {
  const refused = runs.flatMap(({ id, status }) =>
    status === "failed" || status === "cancelled" ? [id] : [],
  );
  if (refused.length === 0) return items;
  const { messages, turnItems } = yield* projections.getThreadRecords(
    threadId,
    ["messages", "turnItems"],
    {
      messageRunIds: refused,
      messageRoles: ["user"],
      turnItemRunIds: refused,
      turnItemTypes: ["notification"],
    },
  );
  const notices = new Map(turnItems.map((item) => [item.id, item]));
  const prompts = new Map<string, OrchestrationV2TurnItem>();
  for (const { attachments, createdBy, creationSource, id: messageId, text } of messages) {
    const notice = notices.get(IdAllocator.derive.userTurnItem({ messageId }));
    if (notice?.type !== "notification" || text === "") continue;
    prompts.set(notice.id, {
      ...notice,
      type: "user_message",
      inputIntent: "turn_start",
      messageId,
      attachments,
      createdBy,
      creationSource,
      text,
    });
  }
  return items.map((item) => prompts.get(item.id) ?? item);
});

export function accountsOf(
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

export function hasQuotaAgain(
  account: ServerProvider,
  model: string,
  refusal: Extract<OrchestrationV2TurnItem, { readonly type: "error" }>,
): boolean {
  const resetAt = Date.parse(refusal.failure.resetAt ?? "");
  return usageReports(account).some(({ usageLimits }) => {
    if (
      usageLimits === undefined ||
      Date.parse(usageLimits.checkedAt) <= DateTime.toEpochMillis(refusal.updatedAt)
    )
      return false;
    const refused = usageLimits.windows.filter(
      (window) =>
        windowLimitsModel(window, model) &&
        Math.abs(Date.parse(window.resetsAt ?? "") - resetAt) < 60_000,
    );
    return refused.length > 0 && refused.every((window) => window.usedPercent < 98);
  });
}

export const sleepsUntilReset = (
  { limitRecovery, snoozedUntil }: Pick<OrchestrationV2AppThread, "limitRecovery" | "snoozedUntil">,
  { snoozeLimitedThreads }: Settings,
): boolean =>
  snoozeLimitedThreads &&
  limitRecovery?.snooze === true &&
  snoozedUntil != null &&
  DateTime.toEpochMillis(snoozedUntil) === Date.parse(limitRecovery.resetAt);

export const MOVE_GRACE = Duration.seconds(30);

export const makeAwaitsMove = Effect.gen(function* () {
  const settings = yield* ServerSettings.ServerSettingsService;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const registry = Option.getOrUndefined(
    yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry),
  );
  return Effect.fn("AccountPlacement.awaitsMove")(
    function* (run: OrchestrationV2Run) {
      const now = yield* DateTime.now;
      if (
        registry === undefined ||
        run.status !== "failed" ||
        run.completedAt === null ||
        DateTime.isLessThanOrEqualTo(DateTime.addDuration(run.completedAt, MOVE_GRACE), now)
      )
        return false;
      const current = yield* settings.getSettings;
      if (!current.autoResumeLimitedThreads) return false;
      const { thread, turnItems } = yield* projections.getThreadRecords(
        run.threadId,
        ["turnItems"],
        { turnItemRunIds: [run.id], turnItemTypes: ["error"], turnItemStatuses: ["failed"] },
      );
      const failure = latestRootProviderFailure(run, turnItems);
      const nowMs = DateTime.toEpochMillis(now);
      if (
        failure?.class !== "usage_limit" ||
        !(Date.parse(failure.resetAt ?? "") > nowMs) ||
        (thread.limitRecovery?.runId === run.id && !thread.limitRecovery.autoResume)
      )
        return false;
      const others = accountsOf(
        current,
        yield* registry.getProviders,
        run.providerInstanceId,
        thread.projectId,
      ).filter((account) => account.instanceId !== run.providerInstanceId);
      return chooseAccount(others, run.modelSelection.model, nowMs) !== undefined;
    },
    Effect.orElseSucceed(() => false),
  );
});

export const releaseLimitedStarts = Effect.fnUntraced(function* (
  launches: DelegateLaunches["Service"],
) {
  const settings = Option.getOrUndefined(
    yield* Effect.serviceOption(ServerSettings.ServerSettingsService),
  );
  const registry = Option.getOrUndefined(
    yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry),
  );
  if (settings === undefined || registry === undefined) return launches;
  const acquire: typeof launches.acquire = Effect.fn("AccountPlacement.acquire")(
    function* (instanceId, parent, attemptId, slot, model, checkout) {
      const isLimited = Effect.gen(function* () {
        const current = yield* settings.getSettings;
        const blocks = yield* launches.quotaBlocks;
        const isBlocked = (id: ProviderInstanceId) =>
          blocks.some(([blocked, only]) => blocked === id && (only === null || only === model));
        if (model === undefined || !current.autoResumeLimitedThreads || !isBlocked(instanceId))
          return false;
        const others = accountsOf(current, yield* registry.getProviders, instanceId, null).filter(
          (account) => !isBlocked(account.instanceId),
        );
        const now = DateTime.toEpochMillis(yield* DateTime.now);
        return chooseAccount(others, model, now) !== undefined;
      }).pipe(Effect.orElseSucceed(() => false));
      const limited = isLimited.pipe(
        Effect.repeat({ until: (is) => is, schedule: Schedule.spaced("15 seconds") }),
        Effect.asVoid,
      );
      const place = yield* Scope.fork(yield* Effect.scope);
      const released = { valid: Effect.succeed(true), retry: Effect.void };
      let admission = yield* Effect.raceFirst(
        launches
          .acquire(instanceId, parent, attemptId, slot, model, checkout)
          .pipe(Scope.provide(place)),
        Effect.as(limited, released),
      );
      const release = Effect.suspend(() => {
        admission = released;
        return Scope.close(place, Exit.void);
      }).pipe(Effect.andThen(slot.setResendWaiting?.(false) ?? Effect.void), Effect.ignore);
      if (admission === released) yield* release;
      return {
        valid: Effect.gen(function* () {
          if (yield* admission.valid) return true;
          if (!(yield* isLimited)) return false;
          yield* release;
          return true;
        }),
        retry: Effect.suspend(() =>
          Effect.raceFirst(admission.retry, Effect.andThen(limited, release)),
        ),
      };
    },
  );
  return { ...launches, acquire };
});
