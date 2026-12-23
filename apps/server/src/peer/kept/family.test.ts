import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import { agentLog, layerHomes, makeGone, rowsIn, seen, serve, threadsIn } from "./homes.testkit.ts";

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
