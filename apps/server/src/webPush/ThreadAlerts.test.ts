import { expect, it } from "@effect/vitest";
import { EnvironmentId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import { OrchestratorProjectionError } from "../orchestration-v2/Orchestrator.ts";
import type { AgentAwarenessThread } from "../orchestration-v2/ProjectionStore.ts";
import type { AgentAwarenessSource } from "../relay/AgentAwarenessRelay.ts";
import {
  finishedThread,
  makeThreadSource,
  second,
  THREAD_ID,
  waitingSubagent,
  waitingThread,
  workingThread,
} from "./threadSource.testkit.ts";
import { makeThreadAlerts, type ThreadAlert } from "./ThreadAlerts.ts";

const watchThreads = Effect.fnUntraced(function* (options?: {
  readonly before?: ReadonlyArray<AgentAwarenessThread>;
  readonly since?: number;
  readonly source?: (source: AgentAwarenessSource) => AgentAwarenessSource;
}) {
  const { put, remove, source } = yield* makeThreadSource;
  const alerted: Array<string> = [];
  const alerts = yield* makeThreadAlerts(
    options?.source?.(source) ?? source,
    EnvironmentId.make("environment"),
    ({ kind, thread }: ThreadAlert) => Effect.sync(() => void alerted.push(`${thread.id} ${kind}`)),
  );
  for (const thread of options?.before ?? []) put(thread);
  yield* alerts.watch(options?.since ?? 0);
  yield* TestClock.adjust("1 second");
  yield* alerts.drain;
  const observe = (threadId: ThreadId) =>
    alerts.observe(threadId).pipe(Effect.andThen(alerts.drain));
  return {
    alerted,
    show: (thread: AgentAwarenessThread) => {
      put(thread);
      return observe(thread.id);
    },
    remove: (threadId: ThreadId) => {
      remove(threadId);
      return observe(threadId);
    },
    wait: (duration: "4 seconds" | "5 seconds") =>
      TestClock.adjust(duration).pipe(Effect.andThen(alerts.drain)),
  };
});

it.effect("alerts once for each request, in whatever order they are answered", () =>
  Effect.gen(function* () {
    const { alerted, show } = yield* watchThreads();
    yield* show(workingThread());
    yield* show(waitingThread("first", second(1)));
    yield* show(waitingThread("first", second(1), { title: "Renamed" }));
    yield* show(waitingThread("second", second(2)));
    yield* show(waitingThread("third", second(3)));
    yield* show(waitingThread("second", second(2)));
    yield* show(waitingThread("first", second(1)));
    yield* show(workingThread());
    expect(alerted).toEqual(Array(3).fill("thread waiting_for_approval"));
    yield* show(waitingThread("fourth", second(4)));
    expect(alerted).toHaveLength(4);
  }),
);

it.effect("alerts once for a finished run when nothing follows it", () =>
  Effect.gen(function* () {
    const { alerted, show, wait } = yield* watchThreads();
    yield* show(finishedThread(second(1)));
    yield* wait("4 seconds");
    yield* show(workingThread());
    yield* wait("5 seconds");
    expect(alerted).toEqual([]);

    yield* show(finishedThread(second(20)));
    yield* show(finishedThread(second(20), { settledOverride: "settled" }));
    yield* wait("5 seconds");
    yield* show(finishedThread(second(20), { title: "Renamed" }));
    yield* wait("5 seconds");
    expect(alerted).toEqual(["thread completed"]);

    yield* show(finishedThread(second(30), { status: "failed" }));
    yield* wait("5 seconds");
    yield* show(finishedThread(second(40), { status: "failed", lastErrorClass: "usage_limit" }));
    yield* wait("5 seconds");
    expect(alerted.slice(1)).toEqual(["thread failed", "thread limited"]);
  }),
);

it.effect("says nothing about a run that fails because its thread is deleted", () =>
  Effect.gen(function* () {
    const { alerted, remove, show, wait } = yield* watchThreads();
    yield* show(workingThread());
    yield* show(finishedThread(second(1), { status: "failed" }));
    yield* remove(THREAD_ID);
    yield* wait("5 seconds");
    expect(alerted).toEqual([]);
  }),
);

it.effect("keeps quiet about what it already alerted for and about snoozed threads", () =>
  Effect.gen(function* () {
    const { alerted, show, wait } = yield* watchThreads({
      before: [waitingThread("first", second(10))],
      since: 10_000,
    });
    yield* show(waitingThread("first", second(10), { title: "Renamed" }));
    yield* show(finishedThread(second(9)));
    yield* wait("5 seconds");
    yield* show(
      finishedThread(second(20), {
        snoozedAt: second(15),
        snoozedUntil: DateTime.add(second(15), { hours: 1 }),
      }),
    );
    yield* wait("5 seconds");
    expect(alerted).toEqual([]);
    yield* show(waitingThread("second", second(21)));
    expect(alerted).toEqual(["thread waiting_for_approval"]);
  }),
);

it.effect("catches up with what happened before it watched, also when the first read fails", () =>
  Effect.gen(function* () {
    let reads = 0;
    const background = { kind: "subagent", taskId: "tests" } as const;
    const { alerted, show, wait } = yield* watchThreads({
      before: [finishedThread(second(5), { pendingBackgroundTasks: [background] })],
      since: 10_000,
      source: (source) => ({
        ...source,
        threads: {
          ...source.threads,
          getAgentAwarenessSnapshot: (threadId, options) =>
            Effect.suspend(() => {
              reads += 1;
              return reads === 1
                ? Effect.fail(new OrchestratorProjectionError({ threadId: THREAD_ID }))
                : source.threads.getAgentAwarenessSnapshot(threadId, options);
            }),
        },
      }),
    });
    yield* wait("5 seconds");
    yield* show(finishedThread(second(5)));
    yield* wait("5 seconds");
    expect(alerted).toEqual(["thread completed"]);
  }),
);

it.effect("keeps a subagent's request on its thread until it is answered", () =>
  Effect.gen(function* () {
    const { alerted, remove, show, wait } = yield* watchThreads({ before: [workingThread()] });
    const child = waitingSubagent("request", second(1));
    yield* show(child);
    yield* show(finishedThread(second(2)));
    yield* wait("5 seconds");
    expect(alerted).toEqual(["thread waiting_for_approval"]);
    yield* remove(child.id);
    yield* wait("5 seconds");
    expect(alerted).toEqual(["thread waiting_for_approval", "thread completed"]);
  }),
);

it.effect("stops delivering a request that was answered meanwhile", () =>
  Effect.gen(function* () {
    const { put, source } = yield* makeThreadSource;
    const started = yield* Deferred.make<void>();
    const stopped = yield* Deferred.make<void>();
    const alerts = yield* makeThreadAlerts(source, EnvironmentId.make("environment"), () =>
      Deferred.succeed(started, undefined).pipe(
        Effect.andThen(Effect.never),
        Effect.onInterrupt(() => Deferred.succeed(stopped, undefined)),
      ),
    );
    yield* alerts.watch(0);
    put(waitingThread("request", second(1)));
    yield* alerts.observe(THREAD_ID);
    yield* Deferred.await(started);
    put(workingThread());
    yield* alerts.observe(THREAD_ID);
    yield* Deferred.await(stopped);
  }),
);
