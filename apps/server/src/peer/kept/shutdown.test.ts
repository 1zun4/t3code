import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import {
  agentLog,
  keptIn,
  layerHomes,
  makeGone,
  seen,
  serve,
  startThread,
  threadsIn,
} from "./homes.testkit.ts";

it.live("a machine that shuts down goes on on its main server and is told so when it is back", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { main, mainPort, first, away, port, app } = yield* makeGone;
    yield* first.end("SIGTERM");
    const alone = yield* serve(away, port);
    yield* startThread(away, app, "WORK other");
    expect(yield* agentLog(away, ["began other"])).toHaveLength(4);
    expect((yield* threadsIn(away)).filter(({ state }) => state === "departing")).toHaveLength(3);
    yield* alone.end("SIGKILL");

    yield* serve(main, mainPort, true);
    expect(
      yield* agentLog(main, ["woke solo", "woke child", "woke parent"]).pipe(
        Effect.timeout("20 seconds"),
      ),
    ).toHaveLength(3);
    const parent = yield* fileSystem.readFileString(`${main.t3Home}/agent/parent.txt`);
    expect(parent).toContain("This thread moved from laptop (linux) to main (linux).");
    expect(parent).toMatch(/Your task "WORK child" goes on here as \[/);

    yield* serve(away, port);
    yield* seen(
      `${away.t3Home}/userdata`,
      Effect.map(
        threadsIn(away),
        (threads) => threads.filter(({ state }) => state === "departed").length === 3,
      ),
    ).pipe(Effect.timeout("20 seconds"));
    expect(yield* agentLog(away, ["resumed other"])).toHaveLength(5);
    yield* seen(
      `${main.t3Home}/userdata`,
      Effect.map(keptIn(main), (count) => count === 0),
    ).pipe(Effect.timeout("10 seconds"));
  }).pipe(Effect.scoped, Effect.provide(layerHomes)),
);
