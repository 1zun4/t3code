import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import { idle, layerTestHost, model, noteOn, send, threadId } from "../cargo/Cargo.testkit.ts";
import {
  copiedMachine,
  copiedTo,
  landedOn,
  makeRunning,
  recordOf,
  relayTo,
} from "./kept.testkit.ts";

it.live("the request and what was said after the last copy travel with the goodbye", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      laptop: { rhythm: { afterRun: "3 seconds", whileRunning: "1 minute" } },
    });
    yield* send(laptop, "", true, threadId, ["1"]);
    yield* send(laptop, "and mind the clock", true, threadId, ["2"]);
    yield* laptop.stop;
    const { landed } = yield* copiedTo(box, laptop, (entry) => entry.landed !== null);
    const there = yield* idle(box, landed!.threadId);
    const said = there.messages.map(({ text }) => text);
    expect(yield* noteOn(box)).toContain(`The conversation is from ${landed!.knownUntil}.`);
    expect(said).toContain("(Attached on the other machine: 1.png)");
    expect(said).toContain("and mind the clock\n\n(Attached on the other machine: 2.png)");
    expect((yield* noteOn(box)).split("Said since your session was saved")[1]).toMatch(
      /^ \([^)]+\):\n\nUser: LAPTOP_QUESTION[^\n]+\n\nUser: \(Attached[^)]+1.png\)\n\nUser: and mind the clock\n\n\(Attached[^)]+2.png\)/,
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("what was said last arrives although the machine did not hear of its last copy", () =>
  Effect.gen(function* () {
    let isCut = false;
    const { laptop, box } = yield* makeRunning(
      { laptop: { rhythm: { whileRunning: "1 hour" } } },
      (main) =>
        relayTo(
          main,
          () => Effect.void,
          (url) => Effect.sync(() => !(isCut && url.endsWith("/seal"))),
        ),
    );
    isCut = true;
    yield* send(laptop, "then fix the logout", true);
    yield* copiedTo(box, laptop, ({ waiting }) => waiting.length > 0);
    yield* send(laptop, "and tell me when", true);
    yield* laptop.stop;
    const { messages } = yield* idle(box, yield* landedOn(box, laptop));
    expect(messages.map(({ text }) => text).slice(1, 3)).toEqual([
      "then fix the logout",
      "and tell me when",
    ]);
    const note = yield* noteOn(box);
    expect(note).not.toContain("more was said after that");
    expect(note).toMatch(/session was saved \([^)]+\):\n\nUser: LAPTOP_QUESTION/);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a woken thread is given the request it was working on", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      laptop: { rhythm: { whileRunning: "1 hour" } },
    });
    yield* send(laptop, "then fix the logout", true);
    yield* copiedTo(box, laptop, ({ waiting }) => waiting.length > 0);
    yield* laptop.stop;
    yield* idle(box, yield* landedOn(box, laptop));
    const note = yield* noteOn(box);
    expect(note).toMatch(/session was saved \([^)]+\):\n\nUser: LAPTOP_QUESTION/);
    expect(note).toContain("The user had already queued this:\n\nthen fix the logout");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a woken thread is told which model it goes on with", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      box: { agents: (codex) => [{ ...codex, models: [model("gpt-7")] }] },
    });
    yield* laptop.stop;
    const { runs } = yield* idle(box, yield* landedOn(box, laptop));
    expect(runs.map((run) => run.modelSelection.model)).toEqual(["gpt-7"]);
    expect(yield* noteOn(box)).toContain(
      "Box does not offer gpt-5.4, so this thread goes on with gpt-7.",
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live(
  "what does not fit into the goodbye is said to be missing, and a late hello changes nothing",
  () =>
    Effect.gen(function* () {
      const { laptop, box } = yield* makeRunning({
        laptop: { rhythm: { afterRun: "3 seconds", whileRunning: "1 hour" } },
        box: { pauses: { beforeWaking: "2 seconds", untilAway: "0 millis" } },
      });
      for (const word of ["one", "two", "three", "four", "five", "six"]) {
        yield* send(laptop, `${word} `.repeat(20_000), true);
      }
      yield* laptop.stop;
      const { goodbye, sessionId } = yield* copiedMachine(box, laptop);
      expect(goodbye?.threads).toMatchObject([{ isBehind: true, newer: null }]);
      const waking = yield* box.waking;
      const hello = { protocol: 1, boot: goodbye!.boot, label: "Laptop", settled: [] };
      const answer = yield* waking.welcome(laptop.environmentId, sessionId, {
        ...hello,
        held: [threadId],
      });
      expect(answer.threads).toEqual([{ state: "working", threadId }]);
      yield* idle(box, yield* landedOn(box, laptop));
      expect(yield* noteOn(box)).toContain(", and more was said after that.");
      const { root } = yield* recordOf(box, laptop);
      const fileSystem = yield* FileSystem.FileSystem;
      const { mode } = yield* fileSystem.stat(`${root}/messages.json`);
      expect(mode & 0o777).toBe(0o600);
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
