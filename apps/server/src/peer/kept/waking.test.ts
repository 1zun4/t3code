import { expect, it } from "@effect/vitest";
import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";

import {
  idle,
  layerTestHost,
  promptTo,
  read,
  said,
  send,
  threadId,
  threadsOn,
  until,
} from "../cargo/Cargo.testkit.ts";
import { copiedTo, eventually, isHeld, keptOn, letGo, makeRunning } from "./kept.testkit.ts";

it.live(
  "a thread that ran at the goodbye goes on there, and is moved when the machine is back",
  () =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const { laptop, box, rollout } = yield* makeRunning();
      yield* laptop.stop;
      const left = yield* laptop.orchestrator.getThreadProjection(threadId);
      expect(left.thread.handoff).toMatchObject({ state: "departing", held: true, label: "Box" });

      const { landed } = yield* copiedTo(box, laptop, (entry) => entry.landed !== null);
      const there = yield* idle(box, landed!.threadId);
      expect(there.runs).toHaveLength(1);
      expect(there.messages.map(({ text }) => text)).toContainEqual(
        expect.stringMatching(
          /^This thread went on here from a copy of the one on Laptop, as it was on .* UTC\. Its files are from .* UTC\. Newer changes are only on Laptop\.$/,
        ),
      );
      const prompt = yield* promptTo(box);
      expect(prompt).toContain("This thread moved from Laptop (linux) to Box (linux).");
      expect(prompt).toContain("Laptop is away, so this thread goes on from a copy.");
      const folder = there.thread.worktreePath ?? "";
      expect(yield* read(path.join(folder, "draft.ts"))).toBe("export {};\n");
      const session = path.join(box.codexHome, path.relative(laptop.codexHome, rollout));
      expect(yield* read(session)).toBe(said("why does the login test flake?", "Laptop replied."));

      yield* laptop.restart;
      const moved = yield* until(
        laptop,
        threadId,
        ({ thread }) => thread.handoff?.state === "departed",
      );
      expect(moved.thread.handoff).toMatchObject({ threadId: landed!.threadId });
      yield* eventually(keptOn(box, laptop), (entry): entry is undefined => entry === undefined);
      expect(yield* threadsOn(box)).toHaveLength(1);
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a machine back before the pause ends keeps its thread", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      box: { pauses: { beforeWaking: "1 minute", untilAway: "0 millis" } },
    });
    yield* laptop.stop;
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
    yield* laptop.restart;
    const back = yield* until(laptop, threadId, ({ thread }) => thread.handoff === undefined);
    expect(back.thread.handoff).toBeUndefined();
    yield* letGo(box, laptop);
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a message in a held thread takes it back, and the main server lets go of it", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      box: { pauses: { beforeWaking: "1 minute", untilAway: "0 millis" } },
    });
    yield* laptop.stop;
    yield* box.stop;
    yield* laptop.restart;
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
    yield* send(laptop, "I go on here", true);
    const taken = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(taken.thread.handoff).toBeUndefined();
    yield* box.restart;
    yield* letGo(box, laptop);
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread taken back after it was woken stays in both places, each naming the other", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning();
    yield* laptop.stop;
    const { landed } = yield* copiedTo(box, laptop, (entry) => entry.landed !== null);
    const there = landed?.threadId ?? ("" as ThreadId);
    yield* idle(box, there);
    yield* box.stop;
    yield* laptop.restart;
    yield* send(laptop, "I go on here", true);
    yield* box.restart;
    const noticed = (messages: ReadonlyArray<{ readonly text: string }>) =>
      messages.some(({ text }) => text.startsWith("This thread went on here and on "));
    const here = yield* until(laptop, threadId, ({ messages }) => noticed(messages));
    expect(here.thread.handoff).toBeUndefined();
    expect(here.messages.some(({ text }) => text.includes(there))).toBe(true);
    expect(here.turnItems.at(-1)).toMatchObject({ type: "assistant_message", delivery: "async" });
    const other = yield* until(box, there, ({ messages }) => noticed(messages));
    expect(other.messages.some(({ text }) => text.includes(threadId))).toBe(true);
    yield* copiedTo(box, laptop, (entry) => entry.landed === null);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a main server that was off gives its machines time to answer before it wakes", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      box: { pauses: { beforeWaking: "1 second", untilAway: "0 millis" } },
    });
    yield* laptop.stop;
    yield* box.stop;
    yield* laptop.restart;
    yield* send(laptop, "I go on here", true);
    yield* box.restart;
    yield* letGo(box, laptop);
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
