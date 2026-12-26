import { expect, it } from "@effect/vitest";
import { CommandId, EventId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";

import {
  asked,
  createThread,
  idle,
  layerTestHost,
  send,
  threadId,
  write,
} from "../cargo/Cargo.testkit.ts";
import {
  aheadBy,
  answered,
  copiedTo,
  eventually,
  keptOn,
  listed,
  makeCopied,
  makePair,
  makeRunning,
  settled,
  woken,
} from "./kept.testkit.ts";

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

it.live("a running thread is copied with its first answer, then not before its pause is over", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      laptop: { rhythm: { whileRunning: "1 hour" } },
    });
    yield* answered(laptop, "This runs in the cloud now.");
    const { title } = yield* settled(laptop, box);
    yield* answered(laptop, "Half of it is done.");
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

it.live(
  "a thread whose subagents go on after its turn is copied at the pace of a running one",
  () =>
    Effect.gen(function* () {
      let minutes = 0;
      const { laptop, box } = yield* makeCopied({
        laptop: { rhythm: { whileRunning: "1 hour" } },
      }).pipe(aheadBy(() => minutes));
      yield* listed(laptop, [
        { taskId: "review", description: "Review the change", kind: "background_task" },
      ]);
      const { stamp } = yield* copiedTo(box, laptop);
      yield* woken(laptop, "One of two reviewers is done");
      minutes = 30;
      const other = ThreadId.make("thread:other");
      yield* asked(laptop, "project:shop", null, other);
      yield* settled(laptop, box, other);
      yield* send(laptop, "and again", false, other);
      yield* idle(laptop, other);
      yield* settled(laptop, box, other);
      expect((yield* keptOn(box, laptop))?.stamp).toBe(stamp);
      yield* listed(laptop, []);
      yield* woken(laptop, "Both reviewers are done");
      yield* settled(laptop, box);
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("files and session travel only for a thread that worked in the last 14 days", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair({ laptop: { settings: { mainServer: null } } });
    yield* laptop.linkTo(box);
    const now = yield* DateTime.now;
    const askedAgo = Effect.fnUntraced(function* (days: number) {
      const id = ThreadId.make(`thread:${days}`);
      yield* asked(laptop, "project:shop", null, id);
      const { runs } = yield* laptop.orchestrator.getThreadProjection(id);
      const requestedAt = DateTime.subtract(now, { days });
      yield* laptop.sink.write({
        events: [
          {
            id: EventId.make(`event:${days}`),
            type: "run.updated",
            threadId: id,
            runId: runs[0]!.id,
            providerInstanceId: runs[0]!.providerInstanceId,
            occurredAt: now,
            payload: { ...runs[0]!, requestedAt },
          },
        ],
      });
      return id;
    });
    const lately = yield* askedAgo(13);
    const before = yield* askedAgo(15);
    yield* laptop.choose(box.environmentId);
    expect(yield* copiedTo(box, laptop, undefined, lately)).toMatchObject({ isWhole: true });
    expect((yield* keptOn(box, laptop, lately))?.folder).not.toBeNull();
    expect(yield* copiedTo(box, laptop, undefined, before)).toMatchObject({
      isWhole: false,
      folder: null,
      session: null,
    });
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
