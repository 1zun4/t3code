import { expect, it } from "@effect/vitest";
import { CommandId, EnvironmentId, EventId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";

import {
  createThread,
  idle,
  layerTestHost,
  noteOn,
  send,
  threadId,
  threadsOn,
  until,
} from "../cargo/Cargo.testkit.ts";
import { agentLog, layerHomes, makeGone, rowsIn, seen, serve, threadsIn } from "./homes.testkit.ts";
import {
  copiedTo,
  delegate,
  delegateTo,
  isHeld,
  landedOn,
  makeRunning,
  turnEnded,
} from "./kept.testkit.ts";

it.live("a thread that waits for a task on its main server goes on there and gets the result", () =>
  Effect.gen(function* () {
    const task = ThreadId.make("thread:task");
    const finish = yield* Deferred.make<void>();
    let turns = 0;
    const { laptop, box } = yield* makeRunning({
      box: {
        holdTurn: Effect.suspend(() => (turns++ === 0 ? Deferred.await(finish) : Effect.void)),
      },
    });
    yield* createThread(box, "project:shop", null, task);
    yield* send(box, "Read the logs", false, task);
    yield* until(box, task, ({ runs }) => runs[0]?.status === "running");
    yield* delegateTo(laptop, box, task, "Read the logs");
    yield* turnEnded(laptop);
    yield* laptop.stop;
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);

    const there = yield* landedOn(box, laptop);
    yield* until(box, there, ({ runs }) => runs[0]?.status === "completed");
    expect(yield* noteOn(box)).toContain('Your task "Read the logs" goes on here as [');
    yield* Deferred.succeed(finish, undefined);
    const { subagents } = yield* until(
      box,
      there,
      ({ runs }) => runs.length === 2 && runs[1]?.status === "completed",
    );
    expect(subagents).toMatchObject([{ childThreadId: task, status: "completed" }]);
    expect(yield* noteOn(box)).toMatch(
      /"Read the logs" \[completed\] in child thread thread:task \(.+\):\nBox replied\./,
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a task that went on on the machine that gave it reports to the thread that asked", () =>
  Effect.gen(function* () {
    const giver = ThreadId.make("thread:giver");
    const given = yield* Deferred.make<void>();
    let turns = 0;
    const { laptop, box } = yield* makeRunning({
      box: {
        holdTurn: Effect.suspend(() => (turns++ === 0 ? Deferred.await(given) : Effect.void)),
      },
    });
    yield* createThread(box, "project:shop", null, giver);
    yield* send(box, "Have the login test fixed", false, giver);
    yield* until(box, giver, ({ runs }) => runs[0]?.status === "running");
    yield* delegateTo(box, laptop, threadId, "Fix the login test", giver);
    yield* Deferred.succeed(given, undefined);
    yield* until(box, giver, ({ runs }) => runs[0]?.status === "completed");
    yield* laptop.stop;

    const { runs, subagents } = yield* until(
      box,
      giver,
      (found) => found.runs.length === 2 && found.runs[1]?.status === "completed",
    ).pipe(Effect.timeout("20 seconds"));
    const there = yield* landedOn(box, laptop);
    expect(runs).toHaveLength(2);
    expect(subagents).toMatchObject([{ childThreadId: there, status: "completed" }]);
    expect(subagents[0]?.remoteChild).toBeUndefined();
    const note = yield* noteOn(box);
    expect(note).toContain(`"Fix the login test" [completed] in child thread ${there} (`);
    expect(note).toContain("):\nBox replied.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a task given by another machine says where it went on before it counts as moved", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning();
    const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const now = yield* DateTime.now;
    const delegatedFrom = {
      environmentId: EnvironmentId.make("environment-other"),
      threadId: ThreadId.make("thread:giver"),
      title: "Have the login test fixed",
    };
    yield* laptop.sink.write({
      events: [
        {
          id: EventId.make("event:given"),
          type: "thread.metadata-updated",
          threadId,
          occurredAt: now,
          payload: { ...thread, delegatedFrom, updatedAt: now },
        },
      ],
    });
    yield* laptop.stop;
    const there = yield* landedOn(box, laptop);
    yield* idle(box, there);
    yield* laptop.restart;
    const said = yield* laptop.orchestrator.streamStoredEvents.pipe(
      Stream.takeUntil(
        ({ event }) =>
          event.type === "thread.metadata-updated" && event.payload.handoff?.state === "departed",
      ),
      Stream.filterMap(({ event }) =>
        event.type === "message.updated" ? Result.succeed(event.payload) : Result.failVoid,
      ),
      Stream.runCollect,
    );
    expect(said.at(-1)?.text).toMatch(/^This task went on on Box: \[Flaky login test\]/);
    expect(said.at(-1)?.text).toContain(`(thread ${there} in environment ${box.environmentId})`);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("three generations that go on there stay one family", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({ box: { holdTurn: Effect.never } });
    const child = yield* delegate(laptop, "Read the logs");
    yield* until(laptop, child, ({ runs }) => runs[0]?.status === "running");
    const grandchild = yield* delegate(laptop, "Find the first error", child);
    yield* until(laptop, grandchild, ({ runs }) => runs[0]?.status === "running");
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null, child);
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null, grandchild);
    yield* laptop.stop;

    const there = yield* landedOn(box, laptop);
    yield* until(
      box,
      yield* landedOn(box, laptop, grandchild),
      ({ thread }) => thread.lineage.rootThreadId === there,
    ).pipe(Effect.timeout("20 seconds"));
    yield* box.orchestrator.dispatch({
      type: "thread.delete",
      commandId: CommandId.make("command:delete"),
      threadId: there,
    });
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a parent that comes back alone hears where its child went on", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { main, mainPort, first, away, port } = yield* makeGone;
    yield* first.end("SIGTERM");
    const root = `${main.t3Home}/userdata/kept`;
    for (const name of yield* fileSystem.readDirectory(root, { recursive: true })) {
      if (!name.endsWith("/thread.json")) continue;
      const file = `${root}/${name}`;
      const isParent = (yield* fileSystem.readFileString(file)).includes('"title":"DELEGATE');
      if (!isParent) continue;
      const conversation = file.replace("thread.json", "messages.json");
      const said = yield* fileSystem.readFileString(conversation);
      expect(said).toContain("Reports of the subagents of this thread at the time of the copy.");
      yield* fileSystem.remove(conversation);
    }
    yield* serve(main, mainPort, true);
    yield* agentLog(main, ["woke solo", "woke child"]);
    yield* seen(
      root,
      Effect.map(
        rowsIn(main, "SELECT 1 FROM orchestration_v2_projection_runs"),
        ({ length }) => length === 2,
      ),
    );

    yield* serve(away, port);
    const results = rowsIn(
      away,
      "SELECT status, json_extract(payload_json, '$.result') AS result FROM orchestration_v2_projection_subagents",
    );
    yield* seen(
      `${away.t3Home}/userdata`,
      Effect.map(results, ([task]) => task?.result != null),
    ).pipe(Effect.timeout("20 seconds"));
    expect((yield* results)[0]).toMatchObject({
      result: expect.stringMatching(
        /^This task went on on main: .* Read it there with t3_thread_read\.$/,
      ),
    });
    expect(yield* threadsIn(away)).toMatchObject([
      { title: "DELEGATE child", state: null },
      { title: "WORK child", state: "departed" },
      { title: "WORK solo", state: "departed" },
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerHomes)),
);
