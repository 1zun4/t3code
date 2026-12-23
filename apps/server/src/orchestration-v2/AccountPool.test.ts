import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  EventId,
  MessageId,
  type OrchestrationV2DomainEvent,
  ProjectId,
  type ProviderConsumeResetCreditOutcome,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  ThreadId,
} from "@t3tools/contracts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import { ProviderDriverError } from "@t3tools/provider-core/server/errors";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import { codexRateLimitsToLimits } from "../provider/codexUsageLimits.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as ResetCreditCoordinator from "../provider/resetCreditCoordinator.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import { AccountPool, chooseAccount, chooseReset, hiddenDuplicates } from "./AccountPool.ts";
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
const now = Date.parse("2026-12-22T12:00:00.000Z");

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

const banked = (
  provider: ServerProvider,
  windowIds: ReadonlyArray<string> = ["seven_day"],
): ServerProvider => ({
  ...provider,
  usageLimits: {
    ...provider.usageLimits!,
    resetCredits: {
      availableCount: 1,
      options: [
        {
          creditId: windowIds.join(),
          label: "Reset",
          description: "Refills a limit.",
          windowIds,
          availableCount: 1,
        },
      ],
    },
  },
});

describe("chooseAccount", () => {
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

describe("chooseReset", () => {
  const full = (instanceId: ProviderInstanceId, resetsInHours: number) =>
    account(instanceId, [{ usedPercent: 100, resetsInHours }], now);
  const choose = (
    accounts: ReadonlyArray<ServerProvider>,
    resets: Parameters<typeof chooseReset>[3] = new Map(),
    refusals: Parameters<typeof chooseReset>[4] = new Map(),
  ) => chooseReset(accounts, model, now, resets, refusals, now - hour / 4)?.instanceId;

  it("takes the account that renews last, then the first in the pool", () => {
    assert.equal(choose([banked(full(first, 50)), banked(full(second, 90))]), second);
    assert.equal(choose([banked(full(first, 90)), banked(full(second, 90))]), first);
  });

  it("takes only a reset that refills every full window", () => {
    const spent = account(
      first,
      [
        { id: "five_hour", usedPercent: 100, resetsInHours: 3 },
        { usedPercent: 100, resetsInHours: 90 },
      ],
      now,
    );
    assert.isUndefined(choose([banked(spent)]));
    assert.equal(choose([banked(spent, ["five_hour", "seven_day"])]), first);
  });

  it("takes a Codex reset, which refills both plan windows", () => {
    const codex: ServerProvider = {
      ...account(first, [], now),
      driver: ProviderDriverKind.make("codex"),
      usageLimits: codexRateLimitsToLimits({
        checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
        snapshot: {
          primary: { usedPercent: 100, resetsAt: (now + 3 * hour) / 1000 },
          secondary: { usedPercent: 100, resetsAt: (now + 90 * hour) / 1000 },
        },
        resetCredits: { availableCount: 1 },
      }),
    };
    assert.equal(choose([codex]), first);
  });

  it("takes nothing when the provider refused the run for longer than the reset helps", () => {
    const spent = banked(full(first, 4));
    assert.equal(choose([spent], new Map(), new Map([[first, now + 4 * hour + 60_000]])), first);
    assert.isUndefined(choose([spent], new Map(), new Map([[first, now + 90 * hour]])));
  });

  it("takes nothing while an account has room, gets it within the hour or was not checked yet", () => {
    const open = account(second, [{ usedPercent: 40, resetsInHours: 50 }], now);
    assert.isUndefined(choose([banked(full(first, 90)), open]));
    assert.isUndefined(choose([banked(full(first, 90)), full(second, 0.5)]));
    const { usageLimits: _, ...unread } = open;
    const unchecked: ServerProvider = { ...unread, installed: false, status: "warning" };
    assert.isUndefined(choose([banked(full(first, 90)), unchecked]));
  });

  it("waits an hour and for new numbers after a reset, and leaves a failed account for last", () => {
    const spent = [banked(full(first, 90)), banked(full(second, 50))];
    const after = (hours: number, opened: boolean) =>
      new Map([[first, { at: now - hours * hour, opened }]]);
    assert.isUndefined(choose(spent, after(0.5, true)));
    assert.equal(choose(spent, after(2, true)), first);
    assert.equal(choose(spent, after(2, false)), second);
    const unread = account(first, [{ usedPercent: 100, resetsInHours: 90 }], now - 3 * hour);
    assert.isUndefined(choose([banked(unread)], after(2, false)));
  });
});

describe("hiddenDuplicates", () => {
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

const limitThreads = Effect.fnUntraced(function* (input: {
  readonly accounts: ReadonlyArray<ServerProvider>;
  readonly threads: ReadonlyArray<ProviderInstanceId>;
  readonly autoResume?: boolean;
  readonly redeem?: Effect.Effect<ProviderConsumeResetCreditOutcome, ProviderDriverError>;
}) {
  yield* TestClock.setTime(now);
  const cwd = yield* checkpointWorkspace("account-pool");
  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  const adapters = input.accounts.map(({ instanceId }) => {
    const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
      instanceId,
      driver,
      model,
      cwd,
      capabilities: ClaudeProviderCapabilities,
      turns,
    });
    return {
      ...adapter,
      openSession: (session: Parameters<typeof adapter.openSession>[0]) =>
        Effect.map(adapter.openSession(session), (runtime) => ({
          ...runtime,
          resumeTurn: (turn: ProviderAdapter.ProviderAdapterResumeTurnInput) =>
            runtime.startTurn(ProviderAdapter.resumeTurnInput(turn)),
        })),
    };
  });
  const limits = new Map(
    input.accounts.map(({ instanceId, usageLimits }) => [instanceId, usageLimits!]),
  );
  let shown = input.accounts.map((provider): ServerProvider => {
    const { resetCredits: _, ...usageLimits } = provider.usageLimits!;
    return { ...provider, usageLimits };
  });
  const refill = (instanceId: ProviderInstanceId) => {
    const { checkedAt, windows } = limits.get(instanceId)!;
    limits.set(instanceId, {
      checkedAt,
      windows: windows.map((window) => ({ ...window, usedPercent: 0 })),
    });
  };
  const read = (instanceId?: ProviderInstanceId) =>
    Effect.map(DateTime.now, (at) => {
      const usageLimits = instanceId && limits.get(instanceId);
      if (!usageLimits) return;
      shown = shown.map((provider) =>
        provider.instanceId === instanceId
          ? { ...provider, usageLimits: { ...usageLimits, checkedAt: DateTime.formatIso(at) } }
          : provider,
      );
    });
  const redeemed: Array<ProviderInstanceId> = [];
  const registry = Layer.effect(
    ProviderRegistry.ProviderRegistry,
    Effect.map(ProviderRegistry.ProviderRegistry, (mock) => ({
      ...mock,
      getProviders: Effect.sync(() => shown),
      refreshUsageLimits: read,
    })),
  ).pipe(Layer.provide(ProviderRegistryMock.layer()));
  const sweeps = new Map<string, Effect.Effect<void>>();
  const base = McpToolkitSupport.makeMcpTestBaseLayer({
    prefix: "t3-account-pool-",
    name: "account-pool",
    adapterRegistry: ProviderAdapterRegistry.layerFromAdapters(adapters),
    settings: {
      autoResumeLimitedThreads: input.autoResume ?? true,
      providerInstances: Object.fromEntries(
        input.accounts.map(({ instanceId }) => [instanceId, { driver, enabled: true }]),
      ),
    },
    providerInstances: {
      getInstance: (instanceId) =>
        Effect.succeed({
          instanceId,
          driverKind: driver,
          snapshot: {},
          consumeResetCredit: () =>
            Effect.sync(() => redeemed.push(instanceId)).pipe(
              Effect.andThen(
                input.redeem ??
                  Effect.sync(() => {
                    refill(instanceId);
                    return "reset" as const;
                  }),
              ),
            ),
        } as unknown as ProviderInstance),
    },
  }).pipe(Layer.provideMerge(Layer.merge(registry, ResetCreditCoordinator.layerTest)));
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
      input.threads,
      Effect.fnUntraced(function* (instanceId, index) {
        const threadId = ThreadId.make(`thread:account-pool:${index}`);
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`create:${index}`),
          threadId,
          projectId: ProjectId.make("project:account-pool"),
          title: "Pool",
          modelSelection: { instanceId, model },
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
        const failed = yield* watch(
          (event) => event.type === "run.updated" && event.payload.status === "failed",
        );
        yield* Effect.forEach(
          [
            {
              type: "provider_turn.updated",
              driver,
              providerTurn: {
                ...providerTurn,
                status: "failed",
                completedAt: yield* DateTime.now,
              },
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
                resetAt: limits.get(instanceId)!.windows[0]!.resetsAt!,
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
    const tick = Effect.andThen(
      Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
      worker.drain(),
    ).pipe(Effect.provideContext(context));
    return {
      context,
      orchestrator,
      threadIds,
      limits,
      read,
      redeemed,
      refill,
      tick,
      sweep: Effect.repeat(tick, { times: 3 }),
      runs: Effect.forEach(threadIds, (threadId) =>
        Effect.map(orchestrator.getThreadProjection(threadId), ({ runs, thread }) => {
          const instanceIds = runs.map((run) => run.modelSelection.instanceId);
          assert.equal(thread.modelSelection.instanceId, instanceIds.at(-1));
          return instanceIds;
        }),
      ),
    };
  }).pipe(Effect.provideContext(context));
});

it.effect("a run that hits its limit continues on the other account", () =>
  Effect.gen(function* () {
    const { runs, sweep } = yield* limitThreads({
      accounts: [
        account(first, [{ usedPercent: 40, resetsInHours: 1 }], now),
        account(second, [{ usedPercent: 10, resetsInHours: 90 }], now),
      ],
      threads: [first],
    });
    yield* sweep;
    assert.deepEqual(yield* runs, [[first, second]]);
  }),
);

it.effect("one banked reset lets every waiting run go on when no account has room", () =>
  Effect.gen(function* () {
    const { redeemed, runs, sweep } = yield* limitThreads({
      accounts: [
        account(first, [{ usedPercent: 100, resetsInHours: 90 }], now),
        banked(account(second, [{ usedPercent: 100, resetsInHours: 50 }], now)),
      ],
      threads: [first, second],
    });
    yield* sweep;
    assert.deepEqual(yield* runs, [
      [first, second],
      [second, second],
    ]);
    assert.deepEqual(redeemed, [second]);
  }),
);

it.effect("a single account uses its own banked reset", () =>
  Effect.gen(function* () {
    const { redeemed, runs, sweep } = yield* limitThreads({
      accounts: [banked(account(first, [{ usedPercent: 100, resetsInHours: 90 }], now))],
      threads: [first],
    });
    yield* sweep;
    assert.deepEqual(yield* runs, [[first, first]]);
    assert.deepEqual(redeemed, [first]);
  }),
);

it.effect("a banked reset is found although the last numbers showed room everywhere", () =>
  Effect.gen(function* () {
    const { limits, redeemed, runs, sweep } = yield* limitThreads({
      accounts: [
        account(first, [{ usedPercent: 91, resetsInHours: 6 }], now - hour),
        account(second, [{ usedPercent: 40, resetsInHours: 90 }], now - hour),
      ],
      threads: [first],
    });
    const full = (instanceId: ProviderInstanceId, resetsInHours: number) =>
      account(instanceId, [{ usedPercent: 100, resetsInHours }], now);
    limits.set(first, full(first, 5).usageLimits!);
    limits.set(second, banked(full(second, 89)).usageLimits!);
    yield* sweep;
    yield* sweep;
    assert.deepEqual(yield* runs, [[first, second]]);
    assert.deepEqual(redeemed, [second]);
  }),
);

it.effect("no reset is spent when another account turns out to have room", () =>
  Effect.gen(function* () {
    const spent = account(first, [{ usedPercent: 100, resetsInHours: 90 }], now);
    const { limits, read, redeemed, refill, runs, sweep } = yield* limitThreads({
      accounts: [spent, account(second, [{ usedPercent: 100, resetsInHours: 50 }], now)],
      threads: [first],
    });
    yield* sweep;
    limits.set(first, banked(spent).usageLimits!);
    yield* read(first);
    refill(second);
    yield* TestClock.adjust("11 minutes");
    yield* sweep;
    assert.deepEqual(yield* runs, [[first, second]]);
    assert.deepEqual(redeemed, []);
  }),
);

it.effect(
  "a banked reset is used when the other account refused the run and reports no limits",
  () =>
    Effect.gen(function* () {
      const { redeemed, runs, sweep } = yield* limitThreads({
        accounts: [
          banked(account(first, [{ usedPercent: 100, resetsInHours: 90 }], now)),
          account(second, [], now),
        ],
        threads: [first],
      });
      yield* sweep;
      assert.deepEqual(yield* runs, [[second, first]]);
      assert.deepEqual(redeemed, [first]);
    }),
);

it.effect("no reset is spent on numbers the last read could not confirm", () =>
  Effect.gen(function* () {
    const { limits, redeemed, sweep } = yield* limitThreads({
      accounts: [
        banked(
          account(
            first,
            [
              { usedPercent: 100, resetsInHours: 90 },
              { id: "five_hour", usedPercent: 100, resetsInHours: 10 / 60 },
            ],
            now,
          ),
        ),
        account(second, [{ usedPercent: 100, resetsInHours: 50 }], now),
      ],
      threads: [first],
    });
    yield* sweep;
    limits.delete(second);
    yield* TestClock.adjust("11 minutes");
    yield* sweep;
    assert.deepEqual(redeemed, []);
  }),
);

it.effect("no second reset is spent while one is used by hand", () =>
  Effect.gen(function* () {
    const { context, redeemed, refill, runs, sweep, tick } = yield* limitThreads({
      accounts: [
        banked(account(first, [{ usedPercent: 100, resetsInHours: 50 }], now)),
        banked(account(second, [{ usedPercent: 100, resetsInHours: 90 }], now)),
      ],
      threads: [second],
    });
    yield* tick;
    yield* tick;
    const answered = yield* Deferred.make<void>();
    const byHand = yield* Effect.flatMap(
      ResetCreditCoordinator.ResetCreditCoordinator,
      ({ redeem }) => redeem("first", () => Effect.as(Deferred.await(answered), "reset" as const)),
    ).pipe(Effect.provideContext(context), Effect.forkScoped({ startImmediately: true }));
    yield* TestClock.adjust("5 seconds");
    yield* tick;
    refill(first);
    yield* Deferred.succeed(answered, undefined);
    yield* Fiber.join(byHand);
    yield* TestClock.adjust("5 seconds");
    yield* sweep;
    assert.deepEqual(yield* runs, [[second, first]]);
    assert.deepEqual(redeemed, []);
  }),
);

type LimitedThreads = Effect.Success<ReturnType<typeof limitThreads>>;

it.effect.each([
  {
    name: "only this thread was set to resume",
    autoResume: false,
    change: ({ limits, orchestrator, threadIds }: LimitedThreads) =>
      Effect.gen(function* () {
        const { runs } = yield* orchestrator.getThreadProjection(threadIds[0]!);
        yield* orchestrator.dispatch({
          type: "thread.metadata.update",
          commandId: CommandId.make("resume-at-reset"),
          threadId: threadIds[0]!,
          limitRecovery: {
            runId: runs[0]!.id,
            resetAt: limits.get(first)!.windows[0]!.resetsAt!,
            autoResume: true,
          },
        });
      }),
  },
  {
    name: "a person snoozed it until the reset",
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
    name: "the thread leaves for another machine",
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
    name: "the parent thread is settled",
    threads: [first, first],
    change: ({ context, orchestrator, threadIds }: LimitedThreads) =>
      Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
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
      }).pipe(Effect.provideContext(context)),
  },
  {
    name: "T3 compacted the idle thread by itself",
    change: ({ context, orchestrator, threadIds }: LimitedThreads) =>
      Effect.gen(function* () {
        const eventSink = yield* EventSink.EventSinkV2;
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
      }).pipe(Effect.provideContext(context)),
  },
])("no reset is spent when $name", ({ autoResume = true, change, threads = [first] }) =>
  Effect.gen(function* () {
    const limited = yield* limitThreads({
      accounts: [banked(account(first, [{ usedPercent: 100, resetsInHours: 90 }], now))],
      threads,
      autoResume,
    });
    yield* limited.tick;
    yield* change(limited);
    yield* limited.sweep;
    assert.deepEqual(limited.redeemed, []);
  }),
);

it.effect("no reset is spent for a thread that changed since the sweep read it", () =>
  Effect.gen(function* () {
    const { context, orchestrator, redeemed, threadIds, tick } = yield* limitThreads({
      accounts: [banked(account(first, [{ usedPercent: 100, resetsInHours: 90 }], now))],
      threads: [first],
    });
    yield* tick;
    yield* tick;
    yield* Effect.gen(function* () {
      const pool = yield* AccountPool;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const [limited] = yield* projections.getLimitRecoveryCandidates({
        now: yield* DateTime.now,
        autoResume: true,
        snooze: false,
        includePendingResumes: true,
      });
      yield* TestClock.adjust("1 second");
      yield* orchestrator.dispatch({
        type: "thread.snooze",
        commandId: CommandId.make("snooze"),
        threadId: threadIds[0]!,
        snoozedUntil: DateTime.formatIso(DateTime.makeUnsafe(now + 10 * hour)),
      });
      assert.isNull(yield* pool.moveLimited(limited!));
    }).pipe(Effect.provideContext(context));
    assert.deepEqual(redeemed, []);
  }),
);

it.effect("a failed reset is not repeated, and the runs go on once the account shows room", () =>
  Effect.gen(function* () {
    const { redeemed, refill, runs, sweep } = yield* limitThreads({
      accounts: [banked(account(first, [{ usedPercent: 100, resetsInHours: 90 }], now))],
      threads: [first, first],
      redeem: Effect.fail(
        new ProviderDriverError({ driver, instanceId: first, detail: "Could not redeem." }),
      ),
    });
    yield* sweep;
    yield* TestClock.adjust("20 minutes");
    yield* sweep;
    assert.deepEqual(yield* runs, [[first], [first]]);
    refill(first);
    yield* TestClock.adjust("20 minutes");
    yield* sweep;
    assert.deepEqual(yield* runs, [
      [first, first],
      [first, first],
    ]);
    assert.deepEqual(redeemed, [first]);
  }),
);

it.effect.each([
  { name: "it does not refill the full window", windowIds: ["five_hour"] },
  { name: "the window renews in 40 minutes", resetsInHours: 40 / 60 },
  { name: "automatic continuation is off", autoResume: false },
])("a banked reset stays when $name", ({ autoResume = true, resetsInHours = 90, windowIds }) =>
  Effect.gen(function* () {
    const { redeemed, runs, sweep } = yield* limitThreads({
      accounts: [banked(account(first, [{ usedPercent: 100, resetsInHours }], now), windowIds)],
      threads: [first],
      autoResume,
    });
    yield* sweep;
    assert.deepEqual(yield* runs, [[first]]);
    assert.deepEqual(redeemed, []);
  }),
);
