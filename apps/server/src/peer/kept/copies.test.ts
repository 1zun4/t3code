import { expect, it } from "@effect/vitest";
import { CommandId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  asked,
  idle,
  layerTestHost,
  read,
  rolloutOf,
  said,
  send,
  threadId,
  write,
} from "../cargo/Cargo.testkit.ts";
import {
  copiedTo,
  eventually,
  keptOn,
  makeCopied,
  makePair,
  recordOf,
  relayTo,
} from "./kept.testkit.ts";

it.live("a later copy sends the new end of the session, and a rewritten one whole", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { repo, laptop, box, rollout } = yield* makeCopied();
    const first = yield* copiedTo(box, laptop);
    const { session } = yield* Effect.flatMap(box.shelf, (shelf) =>
      shelf.place(laptop.environmentId, threadId),
    );
    const stored = read(path.join(session, rolloutOf().slice("sessions/".length)));
    const before = (yield* read(rollout)) ?? "";
    expect(yield* stored).toBe(before);
    expect(first.folder).not.toBeNull();

    const grown = before + said("and the second question");
    yield* write(rollout, grown);
    yield* send(laptop, "second");
    yield* idle(laptop, threadId);
    const second = yield* copiedTo(box, laptop, ({ stamp }) => stamp !== first.stamp);
    expect(yield* stored).toBe(grown);
    expect(second.folder?.stamp).toBe(first.folder?.stamp);
    expect(second.folder?.takenAt).not.toBe(first.folder?.takenAt);

    const rewritten = said(`compacted ${"again ".repeat(400)}`);
    yield* write(rollout, rewritten);
    yield* write(path.join(repo, "notes.md"), "# findings\n");
    yield* send(laptop, "third");
    yield* idle(laptop, threadId);
    const third = yield* copiedTo(
      box,
      laptop,
      ({ folder }) => folder?.stamp !== first.folder?.stamp,
    );
    expect(yield* stored).toBe(rewritten);
    expect(third.folder?.takenAt).not.toBe(first.folder?.takenAt);
    const status = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found?.remaining === 0,
    );
    expect(status.problem).toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("an archived thread keeps its conversation there without a folder or session", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair({ laptop: { settings: { mainServer: null } } });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* laptop.orchestrator.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("command:archive"),
      threadId,
    });
    yield* laptop.choose(box.environmentId);
    const entry = yield* copiedTo(box, laptop);
    expect(entry).toMatchObject({ title: "Flaky login test", folder: null, session: null });
    yield* laptop.stop;
    const waking = yield* box.waking;
    const { threadId: there } = yield* waking.open(laptop.environmentId, threadId);
    const { messages } = yield* box.orchestrator.getThreadProjection(there);
    expect(messages.at(-1)?.text).toContain("Its files were not copied.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a deleted thread takes its copy along", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeCopied();
    yield* laptop.orchestrator.dispatch({
      type: "thread.delete",
      commandId: CommandId.make("command:delete"),
      threadId,
    });
    yield* eventually(keptOn(box, laptop), (entry): entry is undefined => entry === undefined);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy whose arrival was not heard of is not sent again", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair();
    let parts = 0;
    let seals = 0;
    const relay = yield* relayTo(
      box,
      (url) => Effect.sync(() => void (url.includes("offset=") && parts++)),
      (url) => Effect.sync(() => !url.endsWith("/seal") || ++seals > 1),
    );
    yield* laptop.linkTo(relay);
    yield* asked(laptop, "project:shop");
    yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> =>
        found !== null && found.copiedAt !== null && seals > 1,
    );
    expect(yield* keptOn(box, laptop)).toBeDefined();
    expect([parts, seals]).toEqual([1, 2]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a main server without room says so on the machine and keeps nothing new", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makePair({ box: { freeDiskBytes: 4 * 1024 ** 3 } });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    const status = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> =>
        found?.problem?.includes("disk space") === true,
    );
    expect(status.problem).toBe("The main server has less than 5 GB of free disk space.");
    expect(yield* keptOn(box, laptop)).toBeUndefined();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a stored thread that cannot be read stays, is reported and holds up no other", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { laptop, box } = yield* makePair();
    let isRefused = false;
    const relay = yield* relayTo(
      box,
      () => Effect.void,
      (url, status) =>
        Effect.sync(() => {
          isRefused ||= url.endsWith("/seal") && status === 500;
          return true;
        }),
    );
    yield* laptop.linkTo(relay);
    yield* asked(laptop, "project:shop");
    yield* copiedTo(box, laptop);
    const { folder, root } = yield* recordOf(box, laptop);
    yield* laptop.stop;
    yield* box.stop;
    const file = path.join(root, "thread.json");
    yield* fileSystem.writeFileString(file, "{ half");
    yield* box.restart;
    yield* laptop.restart;
    const other = ThreadId.make("thread:other");
    yield* asked(laptop, "project:shop", null, other);
    yield* copiedTo(box, laptop, undefined, other);
    const status = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found?.problem != null && isRefused,
    );
    expect(status.problem).toContain("cannot read");
    expect(yield* read(file)).toBe("{ half");
    expect(yield* read(folder)).not.toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
