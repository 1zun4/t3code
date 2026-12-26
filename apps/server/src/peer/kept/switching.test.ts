import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";

import { asked, layerTestHost } from "../cargo/Cargo.testkit.ts";
import {
  aheadBy,
  copiedTo,
  eventually,
  keptOn,
  makeCopied,
  makePair,
  relayTo,
} from "./kept.testkit.ts";

const isGone = <A>(entry: A | undefined): entry is undefined => entry === undefined;

it.live("switching off and on again copies everything anew, however long the last copy took", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair();
    let minutes = 0;
    const relay = yield* relayTo(
      box,
      (url) =>
        Effect.sync(() => {
          if (url.endsWith("/seal")) minutes = 0.5;
        }),
      () => Effect.succeed(true),
    );
    yield* laptop.linkTo(relay);
    yield* laptop.restart.pipe(aheadBy(() => minutes));
    yield* asked(laptop, "project:shop");
    yield* copiedTo(box, laptop);
    yield* laptop.choose(null);
    yield* eventually(keptOn(box, laptop), isGone);
    yield* laptop.choose(box.environmentId);
    expect((yield* copiedTo(box, laptop)).folder).not.toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a main server that was off when it was dropped deletes its copies later", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeCopied();
    yield* laptop.stop;
    yield* box.stop;
    yield* laptop.restart;
    yield* laptop.choose(null);
    yield* laptop.restart;
    yield* box.restart;
    yield* eventually(keptOn(box, laptop), isGone);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("nothing arrives any more once it is switched off in the middle of copying", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair({ laptop: { settings: { mainServer: null } } });
    const ids = [0, 1, 2, 3, 4].map((number) => ThreadId.make(`thread:${number}`));
    yield* laptop.linkTo(box);
    for (const id of ids) yield* asked(laptop, "project:shop", null, id);
    yield* laptop.choose(box.environmentId);
    const kept = Effect.map(
      Effect.forEach(ids, (id) => keptOn(box, laptop, id)),
      (entries) => entries.filter((entry) => entry !== undefined).length,
    );
    yield* eventually(kept, (count): count is number => count > 0);
    yield* laptop.choose(null);
    yield* eventually(kept, (count): count is number => count === 0);
    yield* laptop.stop;
    expect(yield* kept).toBe(0);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
