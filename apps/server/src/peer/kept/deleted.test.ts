import { expect, it } from "@effect/vitest";
import { CommandId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import {
  asked,
  idle,
  layerTestHost,
  type Machine,
  send,
  threadId,
  threadsOn,
  until,
} from "../cargo/Cargo.testkit.ts";
import { copiedTo, delegate, landedOn, makeCopied, makeRunning, recordOf } from "./kept.testkit.ts";

const remove = (box: Machine, there: ThreadId) =>
  box.orchestrator.dispatch({
    type: "thread.delete",
    commandId: CommandId.make(`command:delete:${there}`),
    threadId: there,
  });

it.live.each([
  { what: "a thread deleted there does not go on again", isReopened: false },
  { what: "a deleted thread opened again to read does not go on by itself", isReopened: true },
])("$what", ({ isReopened }) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const other = ThreadId.make("thread:other");
    const { laptop, box } = yield* makeCopied();
    yield* asked(laptop, "project:shop", null, other);
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null, other);
    yield* laptop.stop;
    const { messages } = yield* recordOf(box, laptop, other);
    yield* fileSystem.rename(messages, `${messages}.aside`);
    const waking = yield* box.waking;
    yield* waking.part(laptop.environmentId, {
      at: "2026-12-01T00:00:00.000Z",
      boot: "boot",
      threads: [threadId, other].map((one) => ({ threadId: one, isBehind: false, newer: null })),
      children: [],
    });
    const there = yield* landedOn(box, laptop);
    yield* idle(box, there);
    yield* copiedTo(box, laptop, ({ problem }) => problem !== null, other);
    yield* remove(box, there);
    const again = isReopened ? [yield* waking.open(laptop.environmentId, threadId)] : [];
    yield* fileSystem.rename(`${messages}.aside`, messages);
    yield* box.restart;
    const last = yield* landedOn(box, laptop, other);
    yield* idle(box, last);
    const others = (yield* threadsOn(box)).filter(({ id }) => id !== last);
    expect(others).toMatchObject(
      again.map((opened) => ({ id: opened.threadId, latestRunId: null })),
    );
    expect(others).toHaveLength(again.length);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live.each([
  { what: "a thread deleted there comes back to its machine and waits", isReopened: false },
  { what: "so does one that was opened again to read", isReopened: true },
])("$what", ({ isReopened }) =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning();
    yield* send(laptop, "then fix the logout", true);
    yield* laptop.stop;
    const there = yield* landedOn(box, laptop);
    yield* idle(box, there);
    yield* remove(box, there);
    if (isReopened) yield* (yield* box.waking).open(laptop.environmentId, threadId);
    yield* laptop.restart;
    const { messages, runs } = yield* until(
      laptop,
      threadId,
      (found) => found.thread.handoff === undefined && found.runs[0]?.status !== "running",
    );
    expect(runs.map(({ status }) => status)).toEqual(["interrupted", "queued"]);
    expect(
      messages.find(({ text }) =>
        text.startsWith("This thread went on on Box and was deleted there."),
      ),
    ).toMatchObject({ runId: runs[0]?.id });
    yield* copiedTo(box, laptop, ({ landed }) => landed === null);
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live(
  "a parent and its child deleted there both come back, and neither waits for the other",
  () =>
    Effect.gen(function* () {
      const { laptop, box } = yield* makeRunning();
      const child = yield* delegate(laptop, "Read the logs");
      yield* copiedTo(box, laptop, ({ folder }) => folder !== null, child);
      yield* laptop.stop;
      for (const one of [child, threadId]) {
        const there = yield* landedOn(box, laptop, one);
        yield* idle(box, there);
        yield* remove(box, there);
      }
      yield* laptop.restart;
      const parent = yield* until(
        laptop,
        threadId,
        ({ subagents, thread }) =>
          thread.handoff === undefined && subagents[0]?.completedAt !== null,
      );
      expect(parent.runs).toHaveLength(1);
      const own = yield* until(laptop, child, ({ thread }) => thread.handoff === undefined);
      expect(own.runs).toHaveLength(1);
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy that was opened, worked in and deleted does not go on on its machine", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({ box: { signedIn: false } });
    yield* laptop.stop;
    yield* copiedTo(box, laptop, ({ problem }) => problem !== null);
    const waking = yield* box.waking;
    const { threadId: there } = yield* waking.open(laptop.environmentId, threadId);
    yield* send(box, "go on", false, there);
    yield* idle(box, there);
    yield* copiedTo(box, laptop, ({ landed }) => landed?.how === "woken");
    yield* remove(box, there);
    yield* laptop.restart;
    const { messages } = yield* until(
      laptop,
      threadId,
      (found) => found.thread.handoff === undefined && found.runs[0]?.status !== "running",
    );
    expect(messages.at(-1)?.text).toContain("was deleted there");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
