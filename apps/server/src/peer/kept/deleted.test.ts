import { expect, it } from "@effect/vitest";
import { CommandId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Stream from "effect/Stream";

import {
  asked,
  idle,
  layerTestHost,
  type Machine,
  threadId,
  threadsOn,
} from "../cargo/Cargo.testkit.ts";
import { copiedTo, landedOn, makeCopied, makeRunning, recordOf } from "./kept.testkit.ts";

const remove = (box: Machine, there: ThreadId) =>
  box.orchestrator.dispatch({
    type: "thread.delete",
    commandId: CommandId.make("command:delete"),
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

it.live("a thread deleted there comes back to its machine and waits", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning();
    yield* laptop.stop;
    const there = yield* landedOn(box, laptop);
    yield* idle(box, there);
    yield* remove(box, there);
    yield* laptop.restart;
    const states = yield* laptop.orchestrator.streamStoredEvents.pipe(
      Stream.flatMap(({ event }) =>
        event.type === "thread.metadata-updated" && event.threadId === threadId
          ? Stream.make(event.payload.handoff?.state ?? "here")
          : Stream.empty,
      ),
      Stream.changes,
      Stream.dropWhile((state) => state !== "departing"),
      Stream.take(3),
      Stream.runCollect,
    );
    expect(states).toEqual(["departing", "departed", "here"]);
    const { messages } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(messages.at(-1)?.text).toBe(
      "This thread went on on Box and was deleted there. Here it is as it was before. Send a message to continue.",
    );
    yield* copiedTo(box, laptop, ({ landed }) => landed === null);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
