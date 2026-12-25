import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import {
  createThread,
  layerTestHost,
  noteOn,
  send,
  threadId,
  until,
} from "../cargo/Cargo.testkit.ts";
import { agentLog, layerHomes, makeGone, rowsIn, seen, serve, threadsIn } from "./homes.testkit.ts";
import { delegateTo, isHeld, landedOn, makeRunning, turnEnded } from "./kept.testkit.ts";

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
    expect(yield* noteOn(box)).toContain(
      "(Read the logs) in child thread thread:task [completed]:\nBox replied.",
    );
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
