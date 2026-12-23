import { expect, it } from "@effect/vitest";
import { CommandId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";

import {
  createThread,
  idle,
  layerTestHost,
  send,
  threadId,
  write,
} from "../cargo/Cargo.testkit.ts";
import { copiedTo, eventually, keptOn, makeRunning } from "./kept.testkit.ts";

it.live("a message queued while its thread works is copied soon, with what is attached", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { laptop, box } = yield* makeRunning({
      laptop: { rhythm: { whileRunning: "1 hour" } },
    });
    const picture = "thread-login-11111111-1111-4111-8111-000000000001.png";
    yield* write(path.join(laptop.state, "attachments", picture), "pixels");
    yield* send(laptop, "like this", true, threadId, ["1"]);
    const { waiting } = yield* copiedTo(box, laptop, (entry) => entry.waiting.length > 0);
    expect(waiting).toMatchObject([{ text: "like this", files: [{ name: "1.png" }] }]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a running thread counts as copied, and its end is copied without waiting", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      laptop: { rhythm: { whileRunning: "1 hour" } },
    });
    const { runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
    yield* laptop.orchestrator.dispatch({
      type: "run.interrupt",
      commandId: CommandId.make("command:interrupt"),
      threadId,
      runId: runs[0]!.id,
    });
    const { thread } = yield* idle(laptop, threadId);
    const ended = DateTime.formatIso(thread.updatedAt);
    yield* copiedTo(box, laptop, ({ stamp }) => stamp >= ended);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live(
  "a running thread is not copied again before its pause is over, nor counted as missing",
  () =>
    Effect.gen(function* () {
      const { laptop, box } = yield* makeRunning({
        laptop: { rhythm: { whileRunning: "1 hour" } },
      });
      const { title } = yield* copiedTo(box, laptop);
      yield* laptop.orchestrator.dispatch({
        type: "thread.metadata.update",
        commandId: CommandId.make("command:rename"),
        threadId,
        title: "Renamed",
      });
      const other = ThreadId.make("thread:other");
      yield* createThread(laptop, "project:shop", null, other);
      for (const text of ["first", "second"]) {
        yield* send(laptop, text, true, other);
        const { thread } = yield* laptop.orchestrator.getThreadProjection(other);
        const now = DateTime.formatIso(thread.updatedAt);
        yield* copiedTo(box, laptop, ({ stamp }) => stamp >= now, other);
      }
      expect((yield* keptOn(box, laptop))?.title).toBe(title);
      yield* eventually(
        laptop.copying,
        (found): found is NonNullable<typeof found> => found?.remaining === 0,
      );
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
