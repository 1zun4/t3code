import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  EventId,
  MessageId,
  type OrchestrationV2DomainEvent,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import { AccountPool, chooseAccount, hiddenDuplicates } from "./AccountPool.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";

const driver = ProviderDriverKind.make("claudeAgent");
const first = ProviderInstanceId.make("claudeAgent");
const second = ProviderInstanceId.make("claudeAgent_2");
const model = "claude-test";
const hour = 60 * 60_000;

const account = (
  instanceId: ProviderInstanceId,
  windows: ReadonlyArray<{ usedPercent: number; resetsInHours: number; id?: string }>,
  now: number,
  models: ReadonlyArray<string> = [model],
): ServerProvider => ({
  instanceId,
  driver,
  enabled: true,
  installed: true,
  version: "test",
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
  models: models.map((slug) => ({ slug, name: slug, isCustom: false, capabilities: null })),
  slashCommands: [],
  skills: [],
  usageLimits: {
    checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
    windows: windows.map(({ usedPercent, resetsInHours, id = "seven_day" }) => ({
      id,
      kind: id === "five_hour" ? ("session" as const) : ("weekly" as const),
      label: id,
      usedPercent,
      resetsAt: DateTime.formatIso(DateTime.makeUnsafe(now + resetsInHours * hour)),
    })),
  },
});

describe("chooseAccount", () => {
  const now = Date.parse("2026-12-22T12:00:00.000Z");
  const choose = (accounts: ReadonlyArray<ServerProvider>, current?: ProviderInstanceId) =>
    chooseAccount(accounts, model, now, current);

  it("skips a spent account and prefers the quota that expires first", () => {
    const spent = account(first, [{ usedPercent: 100, resetsInHours: 5 }], now);
    const later = account(second, [{ usedPercent: 60, resetsInHours: 90 }], now);
    const sooner = account(first, [{ usedPercent: 80, resetsInHours: 10 }], now);
    assert.equal(choose([spent, later]), second);
    assert.equal(choose([sooner, later]), first);
    assert.equal(choose([later, sooner]), first);
  });

  it("keeps a thread's account until its own quota is spent", () => {
    const current = account(second, [{ usedPercent: 97, resetsInHours: 90 }], now);
    const other = account(first, [{ usedPercent: 5, resetsInHours: 10 }], now);
    assert.equal(choose([other, current], second), second);
    const nearlySpent = account(second, [{ usedPercent: 99, resetsInHours: 90 }], now);
    assert.equal(choose([other, nearlySpent], second), first);
  });

  it("uses the last percent when no account has more, and nothing when all are spent", () => {
    const nearlySpent = account(first, [{ usedPercent: 99, resetsInHours: 5 }], now);
    const spent = account(second, [{ usedPercent: 100, resetsInHours: 5 }], now);
    assert.equal(choose([nearlySpent, spent]), first);
    assert.isUndefined(choose([spent]));
  });

  it("ignores accounts that cannot run the model", () => {
    const signedOut: ServerProvider = {
      ...account(first, [], now),
      auth: { status: "unauthenticated" },
    };
    const without = account(second, [], now, ["other"]);
    assert.isUndefined(choose([signedOut, without]));
  });
});

describe("hiddenDuplicates", () => {
  const now = Date.parse("2026-12-22T12:00:00.000Z");
  const providerInstances = {
    [first]: { driver, enabled: true },
    [second]: { driver, enabled: true },
  };

  it("lists each model once, on the first account that is signed in", () => {
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      providerInstances,
      providerModelPreferences: { [first]: { hiddenModels: ["old"], modelOrder: [] } },
    };
    const lead = account(first, [], now, [model, "old"]);
    const other = account(second, [], now, [model, "old", "extra"]);
    assert.deepEqual(hiddenDuplicates(settings, [other, lead]), [
      { provider: second, model, hidden: true },
      { provider: second, model: "old", hidden: true },
    ]);
    assert.deepEqual(
      hiddenDuplicates(settings, [{ ...lead, auth: { status: "unauthenticated" } }, other]),
      [{ provider: second, model: "old", hidden: true }],
    );
  });
});

const limitThreads = Effect.fnUntraced(function* (count: number) {
  const now = DateTime.toEpochMillis(yield* DateTime.now);
  const cwd = yield* checkpointWorkspace("account-pool");
  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  const adapters = [first, second].map((instanceId) =>
    McpToolkitSupport.makeScriptedProviderAdapter({
      instanceId,
      driver,
      model,
      cwd,
      capabilities: ClaudeProviderCapabilities,
      turns,
    }),
  );
  const registry = ProviderRegistryMock.layer([
    account(first, [{ usedPercent: 40, resetsInHours: 1 }], now),
    account(second, [{ usedPercent: 10, resetsInHours: 90 }], now),
  ]);
  const sweeps = new Map<string, Effect.Effect<void>>();
  const base = McpToolkitSupport.makeMcpTestBaseLayer({
    prefix: "t3-account-pool-",
    name: "account-pool",
    adapterRegistry: ProviderAdapterRegistry.layerFromAdapters(adapters),
    settings: {
      autoResumeLimitedThreads: true,
      providerInstances: {
        [first]: { driver, enabled: true },
        [second]: { driver, enabled: true },
      },
    },
  }).pipe(Layer.provideMerge(registry));
  const context = yield* UsageLimitRecoveryWorker.layer.pipe(
    Layer.provide(
      Layer.succeed(Scheduler.Scheduler, {
        register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
          Effect.gen(function* () {
            const context = yield* Effect.context<R>();
            sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
          }),
      }),
    ),
    Layer.provideMerge(base),
    Layer.build,
  );

  return yield* Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
      eventSink
        .latestSequence()
        .pipe(
          Effect.flatMap((afterSequence) =>
            orchestrator
              .streamDomainEventsFrom(afterSequence)
              .pipe(Stream.filter(predicate), Stream.take(1), Stream.runDrain, Effect.forkScoped),
          ),
        );
    const threadIds = yield* Effect.forEach(
      Array.from({ length: count }, (_, index) => index),
      Effect.fnUntraced(function* (index) {
        const threadId = ThreadId.make(`thread:account-pool:${index}`);
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`create:${index}`),
          threadId,
          projectId: ProjectId.make("project:account-pool"),
          title: "Pool",
          modelSelection: { instanceId: first, model },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        const running = yield* watch(
          (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
        );
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`start:${index}`),
          threadId,
          messageId: MessageId.make(`message:start:${index}`),
          text: "Refactor the parser",
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
        yield* worker.drain();
        yield* Fiber.join(running);
        const limited = turns[index]!;
        const providerTurn = (yield* orchestrator.getThreadProjection(threadId)).providerTurns[0]!;
        const at = yield* DateTime.now;
        const failed = yield* watch(
          (event) => event.type === "run.updated" && event.payload.status === "failed",
        );
        yield* Effect.forEach(
          [
            {
              type: "provider_turn.updated",
              driver,
              providerTurn: { ...providerTurn, status: "failed", completedAt: at },
            },
            {
              type: "turn.terminal",
              driver,
              providerThreadId: providerTurn.providerThreadId,
              providerTurnId: providerTurn.id,
              runOrdinal: limited.turn.runOrdinal,
              failureItemOrdinal: 1,
              status: "failed",
              failure: {
                class: "usage_limit",
                message: "Claude usage limit reached.",
                code: null,
                retryable: null,
                resetAt: DateTime.formatIso(DateTime.add(at, { hours: 1 })),
              },
              threadDisposition: "reusable",
            },
          ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
          (event) => Queue.offer(limited.events, event),
          { discard: true },
        );
        yield* Fiber.join(failed);
        yield* worker.drain();
        return threadId;
      }),
    );
    return {
      eventSink,
      orchestrator,
      threadIds,
      sweep: Effect.andThen(
        Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
        worker.drain(),
      ).pipe(Effect.provideContext(context)),
      moves: Effect.gen(function* () {
        const pool = yield* AccountPool;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const candidates = yield* projections.getLimitRecoveryCandidates({
          now: yield* DateTime.now,
          autoResume: true,
          snooze: false,
          includePendingResumes: true,
        });
        const moves = yield* Effect.forEach(candidates, pool.moveLimited);
        return moves.filter((move) => move !== null);
      }).pipe(Effect.provideContext(context)),
      accounts: Effect.map(
        orchestrator.getThreadProjection(threadIds.at(-1)!),
        ({ runs, thread }) => {
          const instanceIds = runs.map((run) => run.modelSelection.instanceId);
          assert.equal(thread.modelSelection.instanceId, instanceIds.at(-1));
          return instanceIds;
        },
      ),
    };
  }).pipe(Effect.provideContext(context));
});

it.effect("a run that hits its limit continues on the other account", () =>
  Effect.gen(function* () {
    const { accounts, sweep } = yield* limitThreads(1);
    yield* Effect.repeat(sweep, { times: 1 });
    assert.deepEqual(yield* accounts, [first, second]);
  }),
);

type LimitedThreads = Effect.Success<ReturnType<typeof limitThreads>>;

it.effect.each([
  {
    name: "a person snoozed it until the reset",
    count: 1,
    change: ({ orchestrator, threadIds }: LimitedThreads) =>
      Effect.gen(function* () {
        const { limitRecovery } = (yield* orchestrator.getThreadProjection(threadIds[0]!)).thread;
        yield* orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("snooze-until-reset"),
          threadId: threadIds[0]!,
          limitRecovery: {
            runId: limitRecovery!.runId,
            resetAt: limitRecovery!.resetAt,
            snooze: true,
          },
        });
      }),
  },
  {
    name: "its thread leaves for another machine",
    count: 1,
    change: ({ orchestrator, threadIds }: LimitedThreads) =>
      orchestrator.dispatch({
        type: "thread.handoff.update",
        commandId: CommandId.make("depart"),
        threadId: threadIds[0]!,
        expected: null,
        handoff: {
          state: "departing",
          handoffId: "move",
          environmentId: EnvironmentId.make("env-other"),
          label: "Other",
        },
      }),
  },
  {
    name: "its parent thread is settled",
    count: 2,
    change: ({ eventSink, orchestrator, threadIds }: LimitedThreads) =>
      Effect.gen(function* () {
        const [parentThreadId, threadId] = [threadIds[0]!, threadIds[1]!];
        const { thread } = yield* orchestrator.getThreadProjection(threadId);
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("event:subagent"),
              type: "thread.metadata-updated",
              threadId,
              occurredAt: yield* DateTime.now,
              payload: {
                ...thread,
                lineage: {
                  parentThreadId,
                  relationshipToParent: "subagent",
                  rootThreadId: parentThreadId,
                },
              },
            },
          ],
        });
        yield* orchestrator.dispatch({
          type: "thread.settle",
          commandId: CommandId.make("settle"),
          threadId: parentThreadId,
        });
      }),
  },
  {
    name: "T3 compacted its idle thread by itself",
    count: 1,
    change: ({ eventSink, orchestrator, threadIds }: LimitedThreads) =>
      Effect.gen(function* () {
        const { messages } = yield* orchestrator.getThreadProjection(threadIds[0]!);
        yield* eventSink.write({
          events: [
            {
              id: EventId.make("event:idle-compaction"),
              type: "message.updated",
              threadId: threadIds[0]!,
              occurredAt: yield* DateTime.now,
              payload: {
                ...messages[0]!,
                text: "/compact",
                idleCompaction: "beforeCacheExpires",
              },
            },
          ],
        });
      }),
  },
])("a run that hits its limit stays when $name", ({ change, count }) =>
  Effect.gen(function* () {
    const limited = yield* limitThreads(count);
    yield* limited.sweep;
    yield* change(limited);
    yield* Effect.repeat(limited.sweep, { times: 2 });
    assert.deepEqual(yield* limited.moves, []);
    assert.deepEqual(yield* limited.accounts, [first]);
  }),
);
