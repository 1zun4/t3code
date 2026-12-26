import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  type ProviderSessionId,
  RunAttemptId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2Command,
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { chooseAccount } from "@t3tools/shared/usageLimits";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import type * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderRegistryMock from "../provider/testUtils/providerRegistryMock.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import { AccountPool } from "./AccountPool.ts";
import * as DelegateLaunches from "./DelegateLaunches.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecoveryService from "./ProviderRuntimeRecoveryService.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";

const driver = ProviderDriverKind.make("claudeAgent");
const first = ProviderInstanceId.make("claudeAgent");
const second = ProviderInstanceId.make("claudeAgent_2");
const model = "claude-test";
const largeModel = "claude-large";
const hour = 60 * 60_000;

const account = (
  instanceId: ProviderInstanceId,
  windows: ReadonlyArray<{ usedPercent: number; resetsInHours: number; id?: string }>,
  now: number,
  models: ReadonlyArray<string> = [model],
  readAt = now,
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
    checkedAt: DateTime.formatIso(DateTime.makeUnsafe(readAt)),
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

type Reported<Item = OrchestrationV2TurnItem> = Item extends OrchestrationV2TurnItem
  ? Omit<
      Item,
      | "id"
      | "threadId"
      | "runId"
      | "nodeId"
      | "providerThreadId"
      | "providerTurnId"
      | "nativeItemRef"
      | "parentItemId"
      | "ordinal"
      | "title"
      | "startedAt"
      | "completedAt"
      | "updatedAt"
    >
  : never;

const startPool = Effect.fnUntraced(function* (options?: {
  readonly sharesSessions?: boolean;
  readonly signedIn?: ReadonlyArray<ProviderInstanceId>;
  readonly adapters?: ReadonlyArray<ProviderInstanceId>;
  readonly snoozeLimitedThreads?: boolean;
  readonly databaseLayer?: Layer.Layer<SqlClient.SqlClient>;
  readonly cwd?: string;
}) {
  const now = DateTime.toEpochMillis(yield* DateTime.now);
  const cwd = options?.cwd ?? (yield* checkpointWorkspace("account-pool"));
  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  const state = {
    usedPercent: [40, 10],
    largeModelPercent: undefined as ReadonlyArray<number> | undefined,
    resetsInHours: [1, 90],
    readAt: now,
    signedOut: undefined as ProviderInstanceId | undefined,
    working: new Set<ProviderSessionId | null>(),
    whilePlacing: Effect.void as Effect.Effect<unknown>,
  };
  const adapters = (options?.adapters ?? [first, second]).map((instanceId) => {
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
      openSession: (input) =>
        Effect.map(adapter.openSession(input), (session) => ({
          ...session,
          backgroundTasksEndWithProcess: true,
          hasPendingBackgroundWork: Effect.suspend(() => {
            const { whilePlacing } = state;
            state.whilePlacing = Effect.void;
            return Effect.map(whilePlacing, () => state.working.has(input.providerSessionId));
          }),
          resumeTurn: (turn) => session.startTurn(ProviderAdapter.resumeTurnInput(turn)),
          compactThread: session.startTurn,
        })),
    } satisfies ProviderAdapter.ProviderAdapter["Service"];
  });
  const registry = Layer.effect(
    ProviderRegistry.ProviderRegistry,
    Effect.map(ProviderRegistry.ProviderRegistry, (mock) => ({
      ...mock,
      getProviders: Effect.sync(() =>
        (options?.signedIn ?? [first, second]).map((instanceId, index): ServerProvider => {
          const resetsInHours = state.resetsInHours[index]!;
          const largeModelPercent = state.largeModelPercent?.[index];
          return {
            ...account(
              instanceId,
              [
                { usedPercent: state.usedPercent[index]!, resetsInHours },
                ...(largeModelPercent === undefined
                  ? []
                  : [{ id: "seven_day_large", usedPercent: largeModelPercent, resetsInHours }]),
              ],
              now,
              [model, largeModel],
              state.readAt,
            ),
            auth: {
              status: state.signedOut === instanceId ? "unauthenticated" : "authenticated",
            },
          };
        }),
      ),
    })),
  ).pipe(Layer.provide(ProviderRegistryMock.layer()));
  const instances = adapters.map((orchestrationAdapter) => ({
    instanceId: orchestrationAdapter.instanceId,
    driverKind: driver,
    continuationIdentity: { driverKind: driver, continuationKey: orchestrationAdapter.instanceId },
    displayName: undefined,
    enabled: true,
    snapshot: {} as ProviderInstance["snapshot"],
    orchestrationAdapter,
    textGeneration: {} as ProviderInstance["textGeneration"],
  }));
  const sweeps = new Map<string, Effect.Effect<void>>();
  const base = McpToolkitSupport.makeMcpTestBaseLayer({
    prefix: "t3-account-pool-",
    name: "account-pool",
    ...(options?.databaseLayer === undefined ? {} : { databaseLayer: options.databaseLayer }),
    adapterRegistry: ProviderAdapterRegistry.layerFromAdapters(
      adapters,
      options?.sharesSessions
        ? { continuationKeys: { [first]: "claude:home", [second]: "claude:home" } }
        : {},
    ),
    providerInstances: {
      getInstance: (id) => Effect.succeed(instances.find(({ instanceId }) => instanceId === id)),
      listInstances: Effect.succeed(instances),
    },
    settings: {
      autoResumeLimitedThreads: true,
      snoozeLimitedThreads: options?.snoozeLimitedThreads ?? false,
      providerInstances: {
        [first]: { driver, enabled: true },
        [second]: { driver, enabled: true },
      },
    },
  }).pipe(Layer.provideMerge(registry));
  const context = yield* Layer.merge(
    OrchestratorMcpService.layer,
    UsageLimitRecoveryWorker.layer,
  ).pipe(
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
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const launches = yield* DelegateLaunches.DelegateLaunches;
    const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
    const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
    const drain = worker
      .runOnce({ launchSlot: { capacity: 8, release: Effect.void } })
      .pipe(Effect.repeat({ while: (worked) => worked }));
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
    const create = (id: string, modelSelection: ModelSelection = { instanceId: first, model }) =>
      Effect.as(
        orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`create:${id}`),
          threadId: ThreadId.make(id),
          projectId: ProjectId.make("project:account-pool"),
          title: "Pool",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        }),
        ThreadId.make(id),
      );
    const send = (
      threadId: ThreadId,
      text: string,
      command?: Partial<Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>>,
    ) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`${threadId}:${text}`),
        threadId,
        messageId: MessageId.make(`message:${threadId}:${text}`),
        text,
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
        ...command,
      });
    const notice = (threadId: ThreadId, text: string) =>
      send(threadId, text, {
        notification: { source: { kind: "monitor" }, outcome: "updated", summary: text },
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      });
    const startedBy = Effect.fnUntraced(function* <E>(effect: Effect.Effect<unknown, E>) {
      const running = yield* watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );
      yield* effect;
      yield* drain;
      yield* Fiber.join(running);
      return turns.at(-1)!;
    });
    const end = Effect.fnUntraced(function* (
      { events, turn }: McpToolkitSupport.ScriptedStartedTurn,
      outcome?: {
        readonly limitedForHours?: number;
        readonly leaves?: string;
        readonly reports?: ReadonlyArray<Reported>;
        readonly beforeCapture?: Effect.Effect<unknown, Orchestrator.OrchestratorV2Error>;
      },
    ) {
      const { providerThreads, providerTurns } = yield* orchestrator.getThreadProjection(
        turn.threadId,
      );
      const providerTurn = providerTurns.find((row) => row.runAttemptId === turn.attemptId)!;
      const at = yield* DateTime.now;
      const status = outcome?.limitedForHours === undefined ? "completed" : "failed";
      const ended = yield* watch(
        (event) =>
          event.type === "run.updated" &&
          event.payload.id === turn.runId &&
          event.payload.completedAt !== null,
      );
      for (const [index, item] of (outcome?.reports ?? []).entries()) {
        yield* Queue.offer(events, {
          type: "turn_item.updated",
          driver,
          turnItem: {
            ...item,
            id: TurnItemId.make(`item:${turn.runId}:${index}`),
            threadId: turn.threadId,
            runId: turn.runId,
            nodeId: turn.rootNodeId,
            providerThreadId: providerTurn.providerThreadId,
            providerTurnId: providerTurn.id,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: turn.providerTurnOrdinal * 100 + 1 + index,
            title: null,
            startedAt: at,
            completedAt: item.status === "completed" ? at : null,
            updatedAt: at,
          },
        });
        if (item.type === "subagent")
          yield* Queue.offer(events, {
            type: "subagent.updated",
            driver,
            subagent: {
              id: item.subagentId,
              threadId: turn.threadId,
              runId: turn.runId,
              parentNodeId: turn.rootNodeId,
              origin: item.origin,
              createdBy: "agent",
              driver,
              providerInstanceId: item.providerInstanceId,
              providerThreadId: null,
              childThreadId: item.childThreadId,
              nativeTaskRef: null,
              prompt: item.prompt,
              title: null,
              model: null,
              status: item.status,
              result: item.result,
              startedAt: at,
              completedAt: null,
              updatedAt: at,
            },
          });
      }
      if (outcome?.leaves !== undefined) {
        const providerThread = providerThreads.find(
          (row) => row.id === providerTurn.providerThreadId,
        )!;
        state.working.add(providerThread.providerSessionId);
        yield* Queue.offer(events, {
          type: "provider_thread.updated",
          driver,
          providerThread: {
            ...providerThread,
            pendingBackgroundTasks: [
              { taskId: "task", kind: "command", description: outcome.leaves },
            ],
          },
        });
      }
      yield* Queue.offer(events, {
        type: "provider_turn.updated",
        driver,
        providerTurn: {
          ...providerTurn,
          status,
          completedAt: at,
          tokenUsage: {
            usedTokens: 200_000,
            promptCacheExpiresAt: DateTime.formatIso(DateTime.add(at, { hours: 1 })),
            updatedAt: DateTime.formatIso(at),
          },
        },
      });
      const terminal = {
        type: "turn.terminal",
        driver,
        providerThreadId: providerTurn.providerThreadId,
        providerTurnId: providerTurn.id,
        runOrdinal: turn.runOrdinal,
        threadDisposition: "reusable",
      } as const;
      yield* Queue.offer(
        events,
        outcome?.limitedForHours === undefined
          ? { ...terminal, status: "completed", failure: null }
          : {
              ...terminal,
              status: "failed",
              failureItemOrdinal: 1 + (outcome.reports?.length ?? 0),
              failure: {
                class: "usage_limit",
                message: "Claude usage limit reached.",
                code: null,
                retryable: null,
                resetAt: DateTime.formatIso(DateTime.add(at, { hours: outcome.limitedForHours })),
              },
            },
      );
      yield* Fiber.join(ended);
      if (outcome?.beforeCapture !== undefined) yield* outcome.beforeCapture;
      yield* drain;
    });
    const accounts = (threadId: ThreadId) =>
      Effect.map(orchestrator.getThreadProjection(threadId), ({ runs, thread }) => {
        const instanceIds = runs.map((run) => run.modelSelection.instanceId);
        assert.equal(thread.modelSelection.instanceId, instanceIds.at(-1));
        return instanceIds;
      });
    const startNext = Effect.fnUntraced(function* (...ended: Parameters<typeof end>) {
      const dequeued = yield* watch(
        (event) => event.type === "run.updated" && event.payload.status === "starting",
      );
      return yield* startedBy(
        end(...ended).pipe(Effect.andThen(Fiber.join(dequeued)), Effect.scoped),
      );
    });
    return {
      accounts,
      create,
      drain,
      end,
      eventSink,
      launches,
      mcp,
      notice,
      orchestrator,
      recover: ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService.use(
        ({ recover }) => recover,
      ).pipe(Effect.provideContext(context)),
      send,
      sessions,
      startedBy,
      startNext,
      state,
      sweep: Effect.andThen(
        Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
        drain,
      ).pipe(Effect.provideContext(context)),
      threads,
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
      turns,
    };
  }).pipe(Effect.provideContext(context));
});

const subagent = (prompt: string): Reported => ({
  type: "subagent",
  status: "running",
  subagentId: NodeId.make(`node:${prompt}`),
  origin: "provider_native",
  driver,
  providerInstanceId: first,
  childThreadId: null,
  prompt,
  result: null,
});

const says = (text: string): Reported => ({
  type: "assistant_message",
  status: "completed",
  messageId: MessageId.make(`reply:${text}`),
  text,
  streaming: false,
});

const limitThreads = Effect.fnUntraced(function* (
  count: number,
  modelSelection: ModelSelection = { instanceId: first, model },
) {
  const pool = yield* startPool();
  const threadIds = yield* Effect.forEach(
    Array.from({ length: count }, (_, index) => index),
    Effect.fnUntraced(function* (index) {
      const threadId = yield* pool.create(`thread:account-pool:${index}`, modelSelection);
      yield* pool.end(yield* pool.startedBy(pool.send(threadId, "Refactor the parser")), {
        limitedForHours: 1,
      });
      return threadId;
    }),
  );
  return { ...pool, threadIds, accounts: pool.accounts(threadIds.at(-1)!) };
});

it.effect("a run that hits its limit continues on the other account with the same options", () =>
  Effect.gen(function* () {
    const options = [
      { id: "effort", value: "max" },
      { id: "ultracode", value: true },
    ];
    const { accounts, orchestrator, sweep, threadIds } = yield* limitThreads(1, {
      instanceId: first,
      model,
      options,
    });
    yield* Effect.repeat(sweep, { times: 1 });
    assert.deepEqual(yield* accounts, [first, second]);
    const { runs, thread } = yield* orchestrator.getThreadProjection(threadIds[0]!);
    assert.deepEqual(
      [thread, runs[1]!].map(({ modelSelection }) => modelSelection),
      Array.from({ length: 2 }, () => ({ instanceId: second, model, options })),
    );
  }),
);

it.effect("a notice that its account refuses reaches the agent of the other account", () =>
  Effect.gen(function* () {
    const { create, end, notice, send, startedBy, sweep } = yield* startPool();
    const threadId = yield* create("thread:notice");
    yield* end(yield* startedBy(send(threadId, "Watch the pull request")));
    const refused = yield* startedBy(notice(threadId, "Checks failed on line 42"));
    yield* end(refused, { limitedForHours: 1 });
    const { turn } = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
    assert.equal(turn.modelSelection.instanceId, second);
    assert.include(turn.message.text, "Checks failed on line 42");
  }),
);

it.effect("a chosen account runs until its quota is spent", () =>
  Effect.gen(function* () {
    const { accounts, orchestrator, sweep, threadIds } = yield* limitThreads(1, {
      instanceId: second,
      model,
      accountChosen: true,
    });
    assert.deepEqual(yield* accounts, [second]);
    const { thread } = yield* orchestrator.getThreadProjection(threadIds[0]!);
    assert.deepEqual(thread.modelSelection, { instanceId: second, model });
    yield* Effect.repeat(sweep, { times: 1 });
    assert.deepEqual(yield* accounts, [second, first]);
  }),
);

it.effect("a chosen account is used to its last percent", () =>
  Effect.gen(function* () {
    const { accounts, create, end, send, startedBy, state } = yield* startPool();
    const modelSelection = { instanceId: second, model, accountChosen: true };
    state.usedPercent = [10, 99];
    const threadId = yield* create("thread:last-percent", modelSelection);
    yield* end(yield* startedBy(send(threadId, "Refactor the parser", { modelSelection })));
    state.usedPercent = [10, 100];
    yield* startedBy(send(threadId, "Now the tests", { modelSelection }));
    assert.deepEqual(yield* accounts(threadId), [second, first]);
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

it.effect.each([
  { name: "T3 sent it before a message", idleCompaction: "onReturn" as const },
  { name: "a person asked for it", idleCompaction: undefined },
])("a compaction that hits the limit is done on the other account: $name", ({ idleCompaction }) =>
  Effect.gen(function* () {
    const { create, end, send, startedBy, startNext, sweep, turns } = yield* startPool({
      sharesSessions: true,
    });
    const modelSelection = { instanceId: first, model };
    const threadId = yield* create("thread:compaction");
    yield* end(yield* startedBy(send(threadId, "Refactor the parser")));
    const compaction = yield* startedBy(
      send(threadId, "/compact", {
        modelSelection,
        ...(idleCompaction === undefined ? {} : { idleCompaction }),
      }),
    );
    yield* send(threadId, "Now the tests", { modelSelection });
    yield* end(compaction, { limitedForHours: 1 });
    yield* startNext(yield* startedBy(Effect.repeat(sweep, { times: 1 })));
    assert.deepEqual(
      turns.map(({ turn }) => `${turn.message.text} on ${turn.modelSelection.instanceId}`),
      [
        `Refactor the parser on ${first}`,
        `/compact on ${first}`,
        `/compact on ${second}`,
        `Now the tests on ${second}`,
      ],
    );
  }),
);

it.effect.each([
  { name: "by itself", picksAccount: false },
  { name: "by hand", picksAccount: true },
])("what waits for its turn goes with a thread that changes accounts $name", ({ picksAccount }) =>
  Effect.gen(function* () {
    const { create, end, eventSink, orchestrator, send, startedBy, startNext, state, sweep } =
      yield* startPool({ sharesSessions: true });
    const threadId = yield* create("thread:queue");
    const refactor = yield* startedBy(send(threadId, "Refactor the parser"));
    const queued = { dispatchMode: { type: "queue_after_active" } } as const;
    yield* send(threadId, "Build finished", {
      ...queued,
      notification: { source: { kind: "command" }, outcome: "completed", summary: "Done" },
      createdBy: "agent",
      creationSource: "provider",
    });
    const options = [{ id: "effort", value: "max" }];
    yield* send(threadId, "Now the tests", {
      ...queued,
      modelSelection: { instanceId: first, model, options },
    });
    state.usedPercent = [100, 10];
    if (picksAccount) {
      const { runs } = yield* orchestrator.getThreadProjection(threadId);
      const occurredAt = yield* DateTime.now;
      yield* eventSink.write({
        events: runs.slice(1).map((run) => ({
          id: EventId.make(`event:held:${run.id}`),
          type: "run.updated",
          threadId,
          runId: run.id,
          occurredAt,
          payload: { ...run, queueHeld: true },
        })),
      });
      yield* end(refactor, { limitedForHours: 1 });
    } else {
      yield* end(yield* startNext(refactor, { limitedForHours: 1 }));
    }
    const modelSelection = { instanceId: second, model, accountChosen: true };
    const moved = yield* picksAccount
      ? startedBy(send(threadId, "Go on", { modelSelection }))
      : startedBy(Effect.repeat(sweep, { times: 1 }));
    const { runs } = yield* orchestrator.getThreadProjection(threadId);
    assert.deepEqual(
      runs.map((run) => [run.status, run.providerInstanceId, run.modelSelection.instanceId]),
      [
        ["failed", first, first],
        ["cancelled", first, first],
        ["queued", second, second],
        ["running", second, second],
      ],
    );
    const { turn } = yield* startNext(moved);
    assert.equal(turn.message.text, "Now the tests");
    assert.deepEqual(turn.modelSelection, { instanceId: second, model, options });
  }),
);

it.effect.each([
  { name: "another account", usedPercent: [100, 10], instanceId: second },
  { name: "its own account again", usedPercent: [5, 100], instanceId: first },
  { name: "its only account again", usedPercent: [5], instanceId: first, signedIn: [first] },
])(
  "a thread asleep until its reset wakes up when a notice takes it to $name",
  ({ instanceId, signedIn, usedPercent }) =>
    Effect.gen(function* () {
      const { accounts, create, end, notice, orchestrator, send, startedBy, state, sweep } =
        yield* startPool({
          sharesSessions: true,
          snoozeLimitedThreads: true,
          ...(signedIn === undefined ? {} : { signedIn }),
        });
      state.usedPercent = [100, 100];
      const threadId = yield* create("thread:asleep");
      const isAsleep = Effect.map(
        orchestrator.getThreadProjection(threadId),
        ({ thread }) => thread.snoozedUntil != null,
      );
      yield* end(yield* startedBy(send(threadId, "Refactor the parser")), { limitedForHours: 80 });
      yield* sweep;
      assert.isTrue(yield* isAsleep);
      const refused = yield* startedBy(notice(threadId, "Checks are running"));
      assert.isTrue(yield* isAsleep);
      yield* end(refused, { limitedForHours: 80 });
      yield* sweep;
      state.usedPercent = usedPercent;
      yield* startedBy(notice(threadId, "Checks are green"));
      assert.deepEqual(yield* accounts(threadId), [first, first, instanceId]);
      assert.isFalse(yield* isAsleep);
    }),
);

describe("an account that refused a run and has quota again", () => {
  const readAgain = Effect.fnUntraced(function* (
    state: LimitedThreads["state"],
    usedPercent: Array<number>,
  ) {
    yield* TestClock.adjust("10 minutes");
    state.usedPercent = usedPercent;
    state.readAt = DateTime.toEpochMillis(yield* DateTime.now);
  });

  it.effect("takes its own thread back", () =>
    Effect.gen(function* () {
      const { accounts, state, sweep } = yield* limitThreads(1);
      state.usedPercent = [100, 100];
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts, [first]);
      yield* readAgain(state, [20, 100]);
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts, [first, first]);
    }),
  );

  it.effect("takes its thread back when it refused notices in between", () =>
    Effect.gen(function* () {
      const { accounts, end, notice, startedBy, state, sweep, threadIds } = yield* limitThreads(1);
      state.usedPercent = [100, 100];
      yield* sweep;
      for (const minutes of [2, 4]) {
        yield* TestClock.adjust("2 minutes");
        yield* end(yield* startedBy(notice(threadIds[0]!, `Checks changed: ${minutes}`)), {
          limitedForHours: 1 - minutes / 60,
        });
        yield* sweep;
      }
      yield* readAgain(state, [5, 100]);
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts, [first, first, first, first]);
    }),
  );

  it.effect("takes a thread back from the account it went on with", () =>
    Effect.gen(function* () {
      const { accounts, end, startedBy, state, sweep } = yield* limitThreads(1);
      const moved = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
      yield* readAgain(state, [20, 100]);
      yield* end(moved, { limitedForHours: 90 });
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts, [first, second, first]);
    }),
  );
});

it.effect("an account whose readings keep proving wrong is left alone until its reset", () =>
  Effect.gen(function* () {
    const { accounts, end, startedBy, state, sweep } = yield* limitThreads(1);
    const returns = Effect.fnUntraced(function* (minutes: number) {
      yield* TestClock.adjust("10 minutes");
      state.usedPercent = [20, 100];
      state.readAt = DateTime.toEpochMillis(yield* DateTime.now);
      const again = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
      yield* end(again, { limitedForHours: 1 - minutes / 60 });
    });
    yield* Effect.forEach([10, 20], returns);
    yield* TestClock.adjust("10 minutes");
    state.readAt = DateTime.toEpochMillis(yield* DateTime.now);
    yield* Effect.repeat(sweep, { times: 2 });
    assert.deepEqual(yield* accounts, [first, first, first]);
  }),
);

it.effect.each([
  { name: "waits for the next try", otherPercent: 100, soon: [], later: [first] },
  { name: "goes on with the open account", otherPercent: 10, soon: [second], later: [second] },
])(
  "a resume that its account refuses right after the reset $name",
  ({ later, otherPercent, soon }) =>
    Effect.gen(function* () {
      const { accounts, create, end, send, startedBy, state, sweep } = yield* startPool();
      const threadId = yield* create("thread:refused");
      state.usedPercent = [100, 100];
      yield* end(yield* startedBy(send(threadId, "Refactor the parser")), { limitedForHours: 1 });
      yield* Effect.repeat(sweep, { times: 1 });
      yield* TestClock.adjust("1 hour");
      state.readAt = DateTime.toEpochMillis(yield* DateTime.now);
      state.usedPercent = [0, 100];
      const resumed = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
      state.usedPercent = [0, otherPercent];
      yield* end(resumed, { limitedForHours: 0 });
      yield* Effect.repeat(sweep, { times: 2 });
      assert.deepEqual(yield* accounts(threadId), [first, first, ...soon]);
      yield* TestClock.adjust("2 minutes");
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts(threadId), [first, first, ...later]);
    }),
);

it.effect.each([
  { name: "was read before the refusal", usedPercent: 40, resetsInHours: 1, readAfter: 0 },
  { name: "is all but used up", usedPercent: 99, resetsInHours: 1, readAfter: 1 },
  { name: "is another limit's", usedPercent: 40, resetsInHours: 5, readAfter: 1 },
])(
  "an account that refused a run stays out while its reading $name",
  ({ readAfter, resetsInHours, usedPercent }) =>
    Effect.gen(function* () {
      const { moves, state, sweep } = yield* limitThreads(1);
      state.usedPercent = [usedPercent, 100];
      state.resetsInHours = [resetsInHours, 90];
      state.readAt += readAfter;
      yield* sweep;
      assert.deepEqual(yield* moves, []);
    }),
);

describe("a session that still works in the background", () => {
  const endedWork =
    /Note: the agent runtime process exited, .* cancelled[^\n]*\n- shell: Build the app \(id task\)\n- subagent: Review the app\n/u;
  const startWorking = Effect.fnUntraced(function* (sharesSessions: boolean) {
    const pool = yield* startPool({ sharesSessions, snoozeLimitedThreads: true });
    const threadId = yield* pool.create("thread:working");
    yield* pool.end(yield* pool.startedBy(pool.send(threadId, "Start the build")), {
      leaves: "Build the app",
      reports: [subagent("Review the app")],
    });
    return { ...pool, threadId };
  });

  it.effect("keeps its account until the quota is used up", () =>
    Effect.gen(function* () {
      const { accounts, orchestrator, send, startedBy, state, threadId } =
        yield* startWorking(true);
      state.usedPercent = [98.4, 10];
      const modelSelection = {
        instanceId: first,
        model,
        options: [{ id: "effort", value: "max" }],
      };
      yield* orchestrator.dispatch({
        type: "thread.model-selection.set",
        commandId: CommandId.make("effort"),
        threadId,
        modelSelection,
      });
      yield* startedBy(send(threadId, "Is it done?", { modelSelection }));
      assert.deepEqual(yield* accounts(threadId), [first, first]);
    }),
  );

  it.effect.each([true, false])(
    "is ended by a message once the quota is used up, and the agent hears it: shared sessions %s",
    (sharesSessions) =>
      Effect.gen(function* () {
        const { accounts, orchestrator, send, startedBy, state, threadId } =
          yield* startWorking(sharesSessions);
        state.usedPercent = [100, 10];
        const { turn } = yield* startedBy(
          send(threadId, "Is it done?", { modelSelection: { instanceId: first, model } }),
        );
        assert.deepEqual(yield* accounts(threadId), [first, second]);
        assert.match(turn.message.text, endedWork);
        assert.include(turn.message.text, "Is it done?");
        const { providerSessions, providerThreads, subagents, turnItems } =
          yield* orchestrator.getThreadProjection(threadId);
        assert.deepEqual(
          [...subagents, ...turnItems.filter((item) => item.type === "subagent")].map(
            ({ status }) => status,
          ),
          ["interrupted", "interrupted"],
        );
        assert.deepEqual(
          providerSessions.map((session) => session.providerInstanceId),
          [second],
        );
        assert.deepEqual(
          providerThreads.flatMap((thread) => thread.pendingBackgroundTasks ?? []),
          [],
        );
      }),
  );

  const refusal = /still running background agents or commands/u;
  const pick = { instanceId: first, model: largeModel };
  it.effect.each<{
    readonly name: string;
    readonly state: Partial<LimitedThreads["state"]>;
    readonly act: (
      pool: Effect.Success<ReturnType<typeof startWorking>>,
    ) => Effect.Effect<unknown, Orchestrator.OrchestratorV2Error>;
    readonly refused?: RegExp;
    readonly accounts: ReadonlyArray<ProviderInstanceId>;
  }>([
    {
      name: "a message its thread cannot take",
      state: { usedPercent: [100, 10] },
      act: ({ send, threadId }) =>
        send(threadId, "Is it done? ".repeat(12_000), { commandId: CommandId.make("too-long") }),
      refused: /Message exceeds/u,
      accounts: [first],
    },
    {
      name: "a message that was sent before",
      state: { usedPercent: [100, 10] },
      act: ({ send, threadId }) => send(threadId, "Start the build"),
      accounts: [first],
    },
    {
      name: "a message with a model that only the other account has left",
      state: { largeModelPercent: [100, 0] },
      act: ({ send, threadId }) => send(threadId, "Is it done?", { modelSelection: pick }),
      refused: refusal,
      accounts: [first],
    },
    {
      name: "the pick of a model that only the other account has left",
      state: { largeModelPercent: [100, 0] },
      act: ({ orchestrator, threadId }) =>
        orchestrator.dispatch({
          type: "thread.model-selection.set",
          commandId: CommandId.make("pick"),
          threadId,
          modelSelection: pick,
        }),
      refused: refusal,
      accounts: [first],
    },
    {
      name: "a message while its account reads as signed out",
      state: { signedOut: first },
      act: ({ send, threadId }) => send(threadId, "Is it done?"),
      accounts: [first, first],
    },
  ])("keeps working after $name", ({ accounts, act, refused, state }) =>
    Effect.gen(function* () {
      const pool = yield* startWorking(true);
      Object.assign(pool.state, state);
      const answer = yield* act(pool).pipe(
        Effect.as("accepted"),
        Effect.catchCause((cause) => Effect.succeed(Cause.pretty(cause))),
      );
      yield* pool.drain;
      if (refused === undefined) assert.equal(answer, "accepted");
      else assert.match(answer, refused);
      const { providerThreads, runs, thread } = yield* pool.orchestrator.getThreadProjection(
        pool.threadId,
      );
      assert.deepEqual(
        runs.map((run) => run.providerInstanceId),
        accounts,
      );
      assert.equal(thread.modelSelection.model, model);
      assert.deepEqual(
        providerThreads.map((row) => row.pendingBackgroundTasks?.length),
        [1],
      );
    }),
  );

  it.effect("is ended although its thread is stopped before the message starts", () =>
    Effect.gen(function* () {
      const { drain, orchestrator, send, sessions, state, threadId } = yield* startWorking(true);
      const [working] = (yield* orchestrator.getThreadProjection(threadId)).providerSessions;
      state.usedPercent = [100, 10];
      yield* send(threadId, "Is it done?");
      yield* orchestrator.dispatch({
        type: "thread.stop",
        commandId: CommandId.make("stop"),
        threadId,
      });
      yield* drain;
      assert.isTrue(Option.isNone(yield* sessions.get(working!.id)));
    }),
  );

  it.effect("does not strand a message that a wake overtakes", () =>
    Effect.gen(function* () {
      const { accounts, end, send, startedBy, startNext, state, sweep, threadId } =
        yield* startWorking(true);
      state.usedPercent = [100, 10];
      state.whilePlacing = Effect.orDie(
        send(threadId, "Lint passed", {
          notification: { source: { kind: "command" }, outcome: "completed", summary: "Done" },
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "provider",
        }),
      );
      const wake = yield* startedBy(send(threadId, "Is it done?"));
      assert.equal(wake.turn.message.text, "Lint passed");
      assert.deepEqual(yield* accounts(threadId), [first, first, first]);
      yield* end(wake, { limitedForHours: 1 });
      const { turn } = yield* startNext(yield* startedBy(Effect.repeat(sweep, { times: 1 })));
      assert.include(turn.message.text, "Is it done?");
      assert.equal(turn.modelSelection.instanceId, second);
    }),
  );

  it.effect("does not strand a message sent before the last turn is captured", () =>
    Effect.gen(function* () {
      const { end, send, startedBy, startNext, state, sweep, threadId } = yield* startWorking(true);
      const log = yield* startedBy(send(threadId, "Read the log"));
      state.usedPercent = [100, 10];
      const refused = yield* startNext(log, { beforeCapture: send(threadId, "Is it done?") });
      assert.include(refused.turn.message.text, "Is it done?");
      yield* end(refused, { limitedForHours: 1 });
      const { turn } = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
      assert.equal(turn.modelSelection.instanceId, second);
      assert.match(turn.message.text, endedWork);
    }),
  );

  it.effect("is ended although a scheduled run in a fresh session came after it", () =>
    Effect.gen(function* () {
      const { end, orchestrator, send, sessions, startedBy, state, threadId } =
        yield* startWorking(true);
      const [working] = (yield* orchestrator.getThreadProjection(threadId)).providerSessions;
      yield* TestClock.adjust("1 minute");
      const report = yield* startedBy(
        send(threadId, "Write the report", {
          freshContext: true,
          scheduledTaskId: ScheduledTaskId.make("report"),
        }),
      );
      yield* end(report);
      state.usedPercent = [100, 10];
      const { turn } = yield* startedBy(send(threadId, "Is it done?"));
      assert.equal(turn.modelSelection.instanceId, second);
      assert.match(turn.message.text, endedWork);
      assert.isTrue(Option.isNone(yield* sessions.get(working!.id)));
    }),
  );

  it.effect("is left alone by a scheduled run in a fresh session", () =>
    Effect.gen(function* () {
      const { orchestrator, send, startedBy, state, threadId } = yield* startWorking(true);
      state.usedPercent = [100, 10];
      const { turn } = yield* startedBy(
        send(threadId, "Write the report", {
          modelSelection: { instanceId: first, model },
          freshContext: true,
          scheduledTaskId: ScheduledTaskId.make("report"),
        }),
      );
      assert.equal(turn.modelSelection.instanceId, second);
      const { providerThreads } = yield* orchestrator.getThreadProjection(threadId);
      assert.deepEqual(
        providerThreads.map((thread) => thread.pendingBackgroundTasks?.length ?? 0),
        [1, 0],
      );
    }),
  );

  it.effect("is left alone when a scheduled run in a fresh session hits the limit", () =>
    Effect.gen(function* () {
      const { end, orchestrator, send, startedBy, sweep, threadId } = yield* startWorking(true);
      const report = yield* startedBy(
        send(threadId, "Write the report", {
          freshContext: true,
          scheduledTaskId: ScheduledTaskId.make("report"),
        }),
      );
      yield* end(report, { limitedForHours: 1 });
      const { turn } = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
      assert.include(turn.message.text, "Write the report");
      assert.equal(turn.modelSelection.instanceId, second);
      const { providerThreads, runs, thread } = yield* orchestrator.getThreadProjection(threadId);
      assert.equal(new Set(runs.map((run) => run.providerThreadId)).size, 3);
      assert.equal(
        providerThreads.find((row) => row.id === runs[0]!.providerThreadId)?.pendingBackgroundTasks
          ?.length,
        1,
      );
      assert.isNull(thread.snoozedUntil);
    }),
  );

  it.effect.each([
    { name: "keeps its account", usedPercent: [20, 10], instanceId: first },
    { name: "is ended", usedPercent: [100, 10], instanceId: second },
    { name: "is not ended for nothing", usedPercent: [100, 100], instanceId: first },
  ])(
    "$name by the message after a scheduled run on the other account",
    ({ instanceId, usedPercent }) =>
      Effect.gen(function* () {
        const { accounts, end, orchestrator, send, startedBy, state, threadId } =
          yield* startWorking(true);
        state.usedPercent = [100, 10];
        const report = yield* startedBy(
          send(threadId, "Write the report", {
            freshContext: true,
            scheduledTaskId: ScheduledTaskId.make("report"),
          }),
        );
        yield* end(report);
        const { modelSelection } = (yield* orchestrator.getThreadProjection(threadId)).thread;
        state.usedPercent = usedPercent;
        const { turn } = yield* startedBy(send(threadId, "Is it done?", { modelSelection }));
        assert.deepEqual(yield* accounts(threadId), [first, second, instanceId]);
        assert.equal(endedWork.test(turn.message.text), instanceId === second);
      }),
  );

  it.effect("does not call its thread back from the account a person picked", () =>
    Effect.gen(function* () {
      const { accounts, end, orchestrator, send, startedBy, threadId } = yield* startWorking(false);
      const picked = { instanceId: second, model, accountChosen: true };
      yield* end(yield* startedBy(send(threadId, "Write the report", { modelSelection: picked })));
      const { modelSelection } = (yield* orchestrator.getThreadProjection(threadId)).thread;
      yield* startedBy(send(threadId, "Shorten it", { modelSelection }));
      assert.deepEqual(yield* accounts(threadId), [first, second, second]);
    }),
  );

  it.effect("moves with its thread when the run hits the limit", () =>
    Effect.gen(function* () {
      const { accounts, create, end, send, startedBy, sweep, turns } = yield* startPool({
        sharesSessions: true,
      });
      const threadId = yield* create("thread:limited");
      yield* end(yield* startedBy(send(threadId, "Start the build")), {
        leaves: "Build the app",
        reports: [subagent("Review the app")],
      });
      yield* end(yield* startedBy(send(threadId, "Is it done?")), { limitedForHours: 1 });
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts(threadId), [first, first, second]);
      assert.match(turns.at(-1)!.turn.message.text, endedWork);
    }),
  );
});

it.effect.each([
  { name: "before the next one ends", ended: 0 },
  { name: "after the others have ended", ended: 3 },
])("a thread whose workflows end at the weekly limit moves once $name", ({ ended }) =>
  Effect.gen(function* () {
    const { create, end, orchestrator, send, startedBy, state, sweep, turns } = yield* startPool({
      sharesSessions: true,
      snoozeLimitedThreads: true,
    });
    const paused = (time: string): Reported => ({
      type: "system_notice",
      status: "completed",
      message: `Claude usage limit reached. This turn is paused until the 7-day limit resets in ${time}.`,
    });
    const later = [
      { title: "Fix the releases", after: "28 seconds", reports: [] },
      { title: "Fix the moves", after: "15 seconds", reports: [paused("132h")] },
      { title: "Join both halves", after: "164 seconds", reports: [paused("131h 57m")] },
    ] as const;
    const workflows = ["Build the app", ...later.map(({ title }) => title)];
    const wake = (title: string) =>
      startedBy(
        send(threadId, `Dynamic workflow "${title}" completed`, {
          notification: {
            source: {
              kind: "subagent",
              childThreadId: ThreadId.make(`thread:subagent:${title}`),
            },
            outcome: "completed",
            summary: `Subagent "${title}" finished`,
          },
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "provider",
        }),
      );
    const threadId = yield* create("thread:workflows");
    yield* end(yield* startedBy(send(threadId, "Start the workflows")), {
      leaves: "Watch the builds",
      reports: workflows.map(subagent),
    });

    state.usedPercent = [100, 4];
    yield* end(yield* wake("Build the app"), {
      limitedForHours: 132,
      reports: [
        paused("132h 1m"),
        says("You've hit your weekly limit · resets Dec 30, 10pm (UTC)"),
      ],
    });
    yield* sweep;
    const limited = yield* orchestrator.getThreadProjection(threadId);
    assert.equal(limited.thread.limitRecovery?.runId, limited.runs[1]!.id);
    assert.isTrue(limited.thread.limitRecovery?.autoResume);
    assert.isTrue(limited.thread.limitRecovery?.snooze);
    for (const { after, reports, title } of later.slice(0, ended)) {
      yield* TestClock.adjust(after);
      yield* end(yield* wake(title), { reports });
    }

    yield* Effect.repeat(sweep, { times: 2 });
    const { runs, thread } = yield* orchestrator.getThreadProjection(threadId);
    assert.deepEqual(
      runs.map((run) => `${run.status} on ${run.providerInstanceId}`),
      [
        `completed on ${first}`,
        `failed on ${first}`,
        ...Array.from({ length: ended }, () => `cancelled on ${first}`),
        `running on ${second}`,
      ],
    );
    assert.isNull(thread.snoozedUntil);
    const { text } = turns.at(-1)!.turn.message;
    assert.include(text, "Continue where you left off.");
    for (const title of workflows) assert.include(text, `- subagent: ${title}`);
  }),
);

describe("a background command that ends after the limit", () => {
  const limitThread = Effect.fnUntraced(function* (sharesSessions: boolean) {
    const pool = yield* startPool({ sharesSessions });
    pool.state.usedPercent = [100, 100];
    const threadId = yield* pool.create("thread:waiting");
    yield* pool.end(yield* pool.startedBy(pool.send(threadId, "Fix the build")), {
      limitedForHours: 1,
    });
    yield* pool.sweep;
    const report = (summary: string) =>
      pool.send(threadId, summary, {
        notification: { source: { kind: "command" }, outcome: "completed", summary },
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "provider",
      });
    return { ...pool, report, threadId };
  });
  const wakeLimited = Effect.fnUntraced(function* (
    reports: ReadonlyArray<Reported> = [],
    sharesSessions = true,
  ) {
    const pool = yield* limitThread(sharesSessions);
    yield* pool.end(yield* pool.startedBy(pool.report("Build finished")), { reports });
    return pool;
  });
  const commandEnd: Reported = {
    type: "command_execution",
    status: "completed",
    input: "cargo test",
    output: "Duration: 3m19s",
    exitCode: 0,
  };

  it.effect.each<{ readonly name: string; readonly reports: ReadonlyArray<Reported> }>([
    { name: "a wake without anything", reports: [] },
    { name: "a wake with the command's end", reports: [commandEnd] },
  ])("leaves the thread to the next open account after $name", ({ reports }) =>
    Effect.gen(function* () {
      const { accounts, state, sweep, threadId } = yield* wakeLimited(reports);
      state.usedPercent = [100, 10];
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts(threadId), [first, first, second]);
    }),
  );

  it.effect.each([
    { name: "by itself", message: undefined },
    { name: "with a message", message: "Are the tests green?" },
  ])(
    "reaches the agent of an account with sessions of its own when the thread goes on $name",
    ({ message }) =>
      Effect.gen(function* () {
        const { accounts, send, startedBy, state, sweep, threadId } = yield* wakeLimited(
          [commandEnd],
          false,
        );
        state.usedPercent = [100, 10];
        const { turn } = yield* message === undefined
          ? startedBy(Effect.repeat(sweep, { times: 1 }))
          : startedBy(send(threadId, message));
        assert.deepEqual(yield* accounts(threadId), [first, first, second]);
        assert.include(turn.message.text, "Build finished");
        assert.include(turn.message.text, "Duration: 3m19s");
      }),
  );

  it.effect("does not keep the next one waiting", () =>
    Effect.gen(function* () {
      const { accounts, end, orchestrator, report, startedBy, startNext, state, sweep, threadId } =
        yield* limitThread(true);
      const wake = yield* startedBy(report("Build finished"));
      yield* report("Tests finished");
      yield* end(yield* startNext(wake));
      const { runs } = yield* orchestrator.getThreadProjection(threadId);
      assert.deepEqual(
        runs.map((run) => run.status),
        ["failed", "cancelled", "cancelled"],
      );
      state.usedPercent = [100, 10];
      yield* Effect.repeat(sweep, { times: 1 });
      assert.deepEqual(yield* accounts(threadId), [first, first, first, second]);
    }),
  );

  it.effect("leaves the thread to its reset", () =>
    Effect.gen(function* () {
      const { accounts, startedBy, sweep, threadId, threads } = yield* wakeLimited();
      assert.equal((yield* threads.getThreadShell(threadId))?.lastErrorClass, "usage_limit");
      yield* TestClock.adjust("1 hour");
      const { turn } = yield* startedBy(sweep);
      assert.equal(turn.message.text, "Continue where you left off.");
      assert.deepEqual(yield* accounts(threadId), [first, first, first]);
    }),
  );

  it.effect("ends the wait when the agent went on by itself", () =>
    Effect.gen(function* () {
      const { accounts, moves, state, sweep, threadId } = yield* wakeLimited([
        says("The build is green."),
      ]);
      state.usedPercent = [100, 10];
      yield* sweep;
      assert.deepEqual(yield* moves, []);
      assert.deepEqual(yield* accounts(threadId), [first, first]);
    }),
  );
});

describe("the parent of a limited subagent", () => {
  const heardBy = (
    { orchestrator }: Pick<Effect.Success<ReturnType<typeof startPool>>, "orchestrator">,
    parentThreadId: ThreadId,
  ) =>
    Effect.map(orchestrator.getThreadProjection(parentThreadId), ({ subagents }) =>
      subagents.map((task) => `${task.prompt}: ${task.status}`).toSorted(),
    );
  const delegateOn = Effect.fnUntraced(function* (options?: Parameters<typeof startPool>[0]) {
    const pool = yield* startPool({ sharesSessions: true, ...options });
    const { orchestrator } = pool;
    const parentThreadId = yield* pool.create("thread:parent");
    const { turn } = yield* pool.startedBy(pool.send(parentThreadId, "Delegate the review"));
    const child = yield* pool.startedBy(
      orchestrator.dispatch({
        type: "delegated_task.request",
        commandId: CommandId.make("delegate"),
        parentThreadId,
        parentRunId: turn.runId,
        parentNodeId: turn.rootNodeId,
        task: "Review the change",
        modelSelection: { instanceId: first, model },
        runtimeMode: "full-access",
        interactionMode: "default",
        completionWake: "always",
        createdBy: "agent",
        creationSource: "mcp",
      }),
    );
    return { ...pool, child, heard: heardBy(pool, parentThreadId), parentThreadId };
  });
  const delegate = delegateOn();

  it.effect("hears only the result when the other account takes over", () =>
    Effect.gen(function* () {
      const { child, end, heard, startedBy, sweep } = yield* delegate;
      yield* end(child, { limitedForHours: 1 });
      assert.deepEqual(yield* heard, ["Review the change: running"]);
      yield* end(yield* startedBy(Effect.repeat(sweep, { times: 1 })));
      assert.deepEqual(yield* heard, ["Review the change: completed"]);
    }),
  );

  it.effect("hears the result of a follow-up the same way", () =>
    Effect.gen(function* () {
      const { child, end, heard, parentThreadId, send, startedBy, sweep } = yield* delegate;
      yield* end(child);
      const followUp = yield* startedBy(
        send(child.turn.threadId, "Check the tests too", {
          senderThreadId: parentThreadId,
          createdBy: "agent",
          creationSource: "mcp",
        }),
      );
      yield* end(followUp, { limitedForHours: 1 });
      yield* end(yield* startedBy(Effect.repeat(sweep, { times: 1 })));
      assert.deepEqual(yield* heard, [
        "Check the tests too: completed",
        "Review the change: completed",
      ]);
    }),
  );

  it.effect("hears the result of a follow-up that finds the account used up", () =>
    Effect.gen(function* () {
      const { accounts, child, end, heard, parentThreadId, send, startedBy, state } =
        yield* delegate;
      yield* end(child);
      state.usedPercent = [100, 10];
      const followUp = yield* startedBy(
        send(child.turn.threadId, "Check the tests too", {
          senderThreadId: parentThreadId,
          createdBy: "agent",
          creationSource: "mcp",
        }),
      );
      yield* end(followUp);
      assert.deepEqual(yield* accounts(child.turn.threadId), [first, second]);
      assert.deepEqual(yield* heard, [
        "Check the tests too: completed",
        "Review the change: completed",
      ]);
    }),
  );

  it.effect("hears the result of a follow-up sent right after the account refused a run", () =>
    Effect.gen(function* () {
      const { accounts, child, end, heard, parentThreadId, send, startedBy, sweep, turns } =
        yield* delegate;
      const [parent] = turns;
      yield* end(child);
      yield* end(parent!, { limitedForHours: 1 });
      const followUp = yield* startedBy(
        send(child.turn.threadId, "Check the tests too", {
          senderThreadId: parentThreadId,
          createdBy: "agent",
          creationSource: "mcp",
        }),
      );
      yield* end(followUp, { limitedForHours: 1 });
      yield* Effect.repeat(sweep, { times: 1 });
      yield* end(turns.findLast(({ turn }) => turn.threadId === child.turn.threadId)!);
      assert.deepEqual(yield* accounts(child.turn.threadId), [first, first, second]);
      assert.deepEqual(yield* heard, [
        "Check the tests too: completed",
        "Review the change: completed",
      ]);
    }),
  );

  it.effect.each([true, false])(
    "reads a result once when its own account refuses it: shared sessions %s",
    (sharesSessions) =>
      Effect.gen(function* () {
        const { child, end, orchestrator, parentThreadId, send, startedBy, sweep, turns } =
          yield* delegateOn({ sharesSessions });
        yield* end(turns[0]!);
        yield* end(child, { reports: [says("The change breaks line 42.")] });
        const { runs } = yield* orchestrator.getThreadProjection(parentThreadId);
        const { generation, messageId, taskIds } = runs[0]!.delegatedCompletion!.delivery!;
        const refused = yield* startedBy(
          send(parentThreadId, "Delegated task finished", {
            messageId,
            delegatedCompletion: { parentRunId: runs[0]!.id, generation, taskIds },
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
          }),
        );
        assert.include(refused.turn.message.text, "The change breaks line 42.");
        yield* end(refused, { limitedForHours: 1 });
        const { turn } = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
        assert.equal(turn.modelSelection.instanceId, second);
        assert.equal(turn.message.text.includes("The change breaks line 42."), !sharesSessions);
      }),
  );

  it.effect("waits for the run on the other account", () =>
    Effect.gen(function* () {
      const { child, end, startedBy, sweep, threads } = yield* delegate;
      const { runId, threadId } = child.turn;
      const waited = yield* threads
        .waitForThread({
          projectId: ProjectId.make("project:account-pool"),
          threadId,
          runId,
          timeoutMs: hour,
        })
        .pipe(Effect.forkScoped);
      yield* end(child, { limitedForHours: 1 });
      const moved = yield* startedBy(Effect.repeat(sweep, { times: 1 }));
      yield* end(moved);
      const { run, timedOut } = yield* Fiber.join(waited);
      assert.deepEqual([run?.id, run?.status, timedOut], [moved.turn.runId, "completed", false]);
    }),
  );

  it.effect("hears of the limit when no account is open, and of the result once one is", () =>
    Effect.gen(function* () {
      const { child, end, heard, startedBy, state, sweep } = yield* delegate;
      state.usedPercent = [100, 100];
      yield* end(child, { limitedForHours: 1 });
      assert.deepEqual(yield* heard, ["Review the change: failed"]);
      state.usedPercent = [100, 10];
      yield* end(yield* startedBy(Effect.repeat(sweep, { times: 1 })));
      assert.deepEqual(yield* heard, [
        "Continue where you left off.: completed",
        "Review the change: failed",
      ]);
    }),
  );

  it.effect("can still cancel the task before its thread moves", () =>
    Effect.gen(function* () {
      const { accounts, child, end, heard, mcp, orchestrator, parentThreadId, sweep } =
        yield* delegate;
      yield* end(child, { limitedForHours: 1 });
      yield* sweep;
      const { subagents } = yield* orchestrator.getThreadProjection(parentThreadId);
      const { status } = yield* mcp.cancelTask(
        {
          environmentId: EnvironmentId.make("environment:account-pool"),
          requestNamespace: "provider-session:parent",
          thread: {
            threadId: parentThreadId,
            providerSessionId: "provider-session:parent",
            providerInstanceId: first,
          },
          client: undefined,
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
        },
        { taskId: subagents[0]!.id, clientRequestId: "cancel" },
      );
      assert.equal(status, "cancel_requested");
      yield* Effect.repeat(sweep, { times: 2 });
      assert.deepEqual(yield* accounts(child.turn.threadId), [first]);
      assert.deepEqual(yield* heard, ["Review the change: failed"]);
    }),
  );

  it.effect.each([
    { name: "when the thread does not move", restarts: false },
    { name: "when the server restarted meanwhile", restarts: true },
  ])("hears of the limit after all $name", ({ restarts }) =>
    Effect.gen(function* () {
      const database = Layer.succeedContext(
        yield* Layer.build(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
      );
      const before = yield* Scope.make();
      const { child, end, parentThreadId, ...delegated } = yield* delegateOn({
        databaseLayer: database,
      }).pipe(Scope.provide(before));
      yield* end(child, { limitedForHours: 1 });
      let pool: Pick<typeof delegated, "eventSink" | "orchestrator" | "state"> = delegated;
      if (restarts) {
        yield* Scope.close(before, Exit.void);
        pool = yield* startPool({ sharesSessions: true, databaseLayer: database });
        yield* pool.orchestrator.recoverDelegatedTasks;
      }
      const { eventSink, state } = pool;
      const heard = heardBy(pool, parentThreadId);
      yield* TestClock.adjust("5 seconds");
      assert.deepEqual(yield* heard, ["Review the change: running"]);
      state.usedPercent = [100, 100];
      const told = yield* eventSink
        .stream({ afterSequence: yield* eventSink.latestSequence(), eventType: "subagent.updated" })
        .pipe(Stream.take(1), Stream.runDrain, Effect.forkScoped);
      yield* TestClock.adjust("25 seconds");
      yield* Fiber.join(told);
      assert.deepEqual(yield* heard, ["Review the change: failed"]);
    }),
  );
});

it.effect("a move that a server restart cut short is made after it", () =>
  Effect.gen(function* () {
    const databaseLayer = Layer.succeedContext(
      yield* Layer.build(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
    );
    const options = {
      sharesSessions: true,
      databaseLayer,
      cwd: yield* checkpointWorkspace("account-pool"),
    };
    const before = yield* Scope.make();
    const threadId = yield* Effect.gen(function* () {
      const { create, end, moves, orchestrator, send, startedBy, sweep } =
        yield* startPool(options);
      const threadId = yield* create("thread:restart");
      yield* end(yield* startedBy(send(threadId, "Refactor the parser")), { limitedForHours: 1 });
      yield* sweep;
      const [move] = yield* moves;
      yield* orchestrator.dispatch(move!);
      return threadId;
    }).pipe(Scope.provide(before));
    yield* Scope.close(before, Exit.void);
    const { accounts, drain, orchestrator, recover, turns } = yield* startPool(options);
    yield* recover;
    yield* drain;
    assert.deepEqual(yield* accounts(threadId), [first, second]);
    const { runs } = yield* orchestrator.getThreadProjection(threadId);
    assert.notEqual(runs[1]!.status, "cancelled");
    assert.equal(turns.length, 1);
  }),
);

it.effect.each([
  { name: "before its thread moves", isMoved: false, runsOn: [first] },
  { name: "after its thread moved", isMoved: true, runsOn: [first, second] },
])("a workflow step cancelled $name stays cancelled", ({ isMoved, runsOn }) =>
  Effect.gen(function* () {
    const { accounts, create, end, moves, send, startedBy, sweep, threads, turns } =
      yield* startPool();
    const threadId = yield* create("thread:step");
    const step = yield* startedBy(send(threadId, "Review the change"));
    yield* end(step, { limitedForHours: 1 });
    yield* sweep;
    if (isMoved) {
      yield* startedBy(sweep);
      yield* TestClock.adjust("1 minute");
    }
    const cancelled = yield* threads.interruptThread({
      projectId: ProjectId.make("project:account-pool"),
      threadId,
      runId: step.turn.runId,
      commandId: CommandId.make("workflow:interrupt"),
      followRestart: true,
    });
    assert.equal(cancelled.type, "interrupt_requested");
    assert.equal("run" in cancelled && cancelled.run.id, turns.at(-1)!.turn.runId);
    assert.deepEqual(yield* moves, []);
    assert.deepEqual(yield* accounts(threadId), runsOn);
  }),
);

it.effect("a subagent that waits for its start leaves once its account refuses runs", () =>
  Effect.gen(function* () {
    const { launches, state } = yield* startPool();
    const at = yield* DateTime.now;
    const parentThreadId = ThreadId.make("thread:parent");
    const resendWaiting = new Map<string, boolean>();
    const acquire = (id: string) =>
      launches.acquire(
        first,
        parentThreadId,
        RunAttemptId.make(id),
        {
          capacity: 8,
          release: Effect.void,
          setResendWaiting: (waiting) => Effect.sync(() => resendWaiting.set(id, waiting)),
        },
        model,
        "/workspace/project",
      );
    const refusal = {
      id: TurnItemId.make("refusal"),
      providerThreadId: null,
      startedAt: at,
      updatedAt: at,
      failure: { class: "transport_error", message: "Too many", code: "429", retryable: true },
    } as const;
    const holdsTurn = yield* acquire("holds-turn");
    yield* launches.observe(first, {
      ...refusal,
      status: "running",
      retry: { attempt: 1, maxAttempts: null, retryDelayMs: hour },
    });
    const waiting = yield* acquire("waits").pipe(
      Effect.flatMap(({ valid }) => valid),
      Effect.forkScoped,
    );
    state.usedPercent = [40, 100];
    yield* launches.observe(first, {
      ...refusal,
      status: "failed",
      failure: {
        ...refusal.failure,
        class: "usage_limit",
        resetAt: DateTime.formatIso(DateTime.add(at, { hours: 5 })),
      },
    });
    yield* TestClock.adjust("15 seconds");
    assert.isFalse(yield* holdsTurn.valid);
    assert.isUndefined(waiting.pollUnsafe());
    state.usedPercent = [40, 10];
    assert.isTrue(yield* holdsTurn.valid);
    yield* TestClock.adjust("15 seconds");
    assert.isTrue(yield* Fiber.join(waiting));
    assert.isFalse(resendWaiting.get("waits"));

    yield* TestClock.adjust("5 hours");
    const next = yield* acquire("next").pipe(
      Effect.flatMap(({ valid }) => valid),
      Effect.forkScoped,
    );
    yield* TestClock.adjust("1 minute");
    assert.isDefined(next.pollUnsafe());
  }),
);

it.effect.each<{
  readonly name: string;
  readonly command: Parameters<Effect.Success<ReturnType<typeof startPool>>["send"]>[2];
  readonly instanceId: ProviderInstanceId;
}>([
  {
    name: "a scheduled message goes to the open account",
    command: { scheduledTaskId: ScheduledTaskId.make("report"), createdBy: "agent" },
    instanceId: second,
  },
  {
    name: "what its own session reports stays with it",
    command: {
      notification: {
        source: { kind: "command" },
        outcome: "completed",
        summary: "Build finished",
      },
      dispatchMode: { type: "queue_after_active" },
      createdBy: "agent",
      creationSource: "provider",
    },
    instanceId: first,
  },
  {
    name: "a compaction for its prompt cache stays with it",
    command: { idleCompaction: "beforeCacheExpires", createdBy: "agent", creationSource: "server" },
    instanceId: first,
  },
])("once a thread's account is used up, $name", ({ command, instanceId }) =>
  Effect.gen(function* () {
    const { create, end, orchestrator, send, startedBy, state } = yield* startPool();
    const threadId = yield* create("thread:spent", {
      instanceId: first,
      model,
      options: [{ id: "effort", value: "max" }],
    });
    yield* end(yield* startedBy(send(threadId, "Refactor the parser")));
    state.usedPercent = [100, 10];
    const text = command?.idleCompaction === undefined ? "Write the report" : "/compact";
    const { turn } = yield* startedBy(send(threadId, text, command));
    const expected = { instanceId, model, options: [{ id: "effort", value: "max" }] };
    assert.deepEqual(turn.modelSelection, expected);
    const { thread } = yield* orchestrator.getThreadProjection(threadId);
    assert.deepEqual(thread.modelSelection, expected);
  }),
);

it.effect.each([
  { name: "all but used up", usedPercent: [98.4, 10], leaves: {} },
  { name: "used up, with work open", usedPercent: [100, 10], leaves: { leaves: "Build the app" } },
])(
  "a message goes out on the thread's own account when the chosen one cannot take it: $name",
  ({ leaves, usedPercent }) =>
    Effect.gen(function* () {
      const { accounts, create, end, send, startedBy, state } = yield* startPool({
        adapters: [first],
      });
      const threadId = yield* create("thread:own-account");
      yield* end(yield* startedBy(send(threadId, "Refactor the parser")), leaves);
      state.usedPercent = usedPercent;
      const { turn } = yield* startedBy(
        send(threadId, "Now the tests", { modelSelection: { instanceId: first, model } }),
      );
      assert.deepEqual(yield* accounts(threadId), [first, first]);
      assert.equal(turn.message.text, "Now the tests");
    }),
);
