import { expect, it } from "@effect/vitest";
import { AuthSessionId, CommandId, EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import {
  asked,
  createThread,
  idle,
  layerTestHost,
  makeMachine,
  projectAt,
  send,
  threadId,
  threadsOn,
  until,
} from "../cargo/Cargo.testkit.ts";
import * as Cargo from "../cargo/Cargo.ts";
import {
  copiedMachine,
  copiedTo,
  isHeld,
  eventually,
  keptOn,
  landedOn,
  makeCopied,
  makePair,
  makeRunning,
  minutesAhead,
  recordOf,
  relayTo,
} from "./kept.testkit.ts";
import * as Wire from "./Wire.ts";

const encodeCopy = Schema.encodeEffect(Schema.fromJsonString(Wire.Copy));

it.live("a goodbye whose answer is lost keeps the thread held", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({}, (main) =>
      relayTo(
        main,
        () => Effect.void,
        (url) => Effect.succeed(!url.endsWith("/goodbye")),
      ),
    );
    yield* laptop.stop;
    expect(isHeld(yield* laptop.orchestrator.getThreadProjection(threadId))).toBe(true);
    yield* landedOn(box, laptop);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a woken thread runs with the permissions it had", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning();
    yield* laptop.orchestrator.dispatch({
      type: "thread.runtime-mode.set",
      commandId: CommandId.make("command:mode"),
      threadId,
      runtimeMode: "approval-required",
    });
    yield* send(laptop, "and ask before you write", true);
    yield* copiedTo(box, laptop, ({ runtimeMode }) => runtimeMode === "approval-required");
    yield* laptop.stop;
    const { thread } = yield* idle(box, yield* landedOn(box, laptop));
    expect(thread.runtimeMode).toBe("approval-required");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a link revoked after the goodbye wakes nothing", () =>
  Effect.gen(function* () {
    const { root, repo, laptop, box } = yield* makeRunning();
    const other = yield* makeMachine("Other", root, {
      projects: [projectAt("project:shop", repo, { title: "Shop" })],
      settings: { mainServer: box.environmentId },
      rhythm: { afterRun: "50 millis", beat: "200 millis" },
    });
    yield* other.linkTo(box);
    const later = ThreadId.make("thread:later");
    yield* asked(other, "project:shop", null, later);
    yield* copiedTo(box, other, ({ folder }) => folder !== null, later);
    yield* other.stop;
    yield* laptop.stop;
    const { sessionId } = yield* copiedMachine(box, laptop);
    yield* box.auth.revokeSession(AuthSessionId.make(sessionId));
    const waking = yield* box.waking;
    yield* waking.part(other.environmentId, {
      at: "2026-12-01T00:00:00.000Z",
      boot: "boot",
      threads: [{ threadId: later, isBehind: false, newer: null }],
      children: [],
    });
    const there = yield* landedOn(box, other, later);
    yield* idle(box, there);
    expect((yield* threadsOn(box)).map(({ id }) => id)).toEqual([there]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy that names another machine is not stored", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, laptop, box } = yield* makeCopied();
    const entry = yield* copiedTo(box, laptop);
    yield* laptop.stop;
    const bare = { messages: [], folder: null, storedFolder: null, session: null };
    const json = yield* encodeCopy({
      ...entry,
      ...bare,
      isWhole: false,
    });
    yield* fileSystem.writeFileString(path.join(root, "manifest.json"), json);
    const archive = path.join(root, "cargo.tar");
    yield* Cargo.pack(archive, "bundle", root, ["manifest.json"]);
    const bytes = yield* fileSystem.readFile(archive);
    const shelf = yield* box.shelf;
    const sealFor = Effect.fnUntraced(function* (environmentId: EnvironmentId) {
      const copy = "0123456789abcdef0123456789abcdef";
      yield* shelf.receive(environmentId, copy, { offset: 0, total: bytes.length, bytes });
      return yield* shelf.seal(environmentId, copy, yield* Cargo.digest(archive));
    });
    const refused = yield* Effect.flip(sealFor(EnvironmentId.make("environment-other")));
    expect(refused.message).toBe("This copy belongs to another machine.");
    expect((yield* sealFor(laptop.environmentId)).threadId).toBe(threadId);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("nothing is sent over a link that has less than full access", () =>
  Effect.gen(function* () {
    const sent: Array<string> = [];
    const { laptop, box } = yield* makePair({
      laptop: {
        onRequest: ({ url }) =>
          Effect.sync(() => void (url.includes(Wire.ROUTE) && sent.push(url))),
      },
    });
    yield* laptop.linkTo(box, "auto");
    yield* asked(laptop, "project:shop");
    const status = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> =>
        found?.problem?.includes("full access") === true,
    );
    yield* laptop.stop;
    expect(sent).toEqual([]);
    expect(status.problem).toContain("The link to Box needs full access");
    yield* laptop.linkTo(box);
    yield* laptop.restart;
    yield* copiedTo(box, laptop);
    expect(sent.length).toBeGreaterThan(0);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a settings file that cannot be read deletes no copies, also right after a start", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({
      box: { pauses: { beforeWaking: "1 minute", untilAway: "0 millis" } },
    });
    const broken = '{ "mainServer": "environ';
    const heard = Effect.gen(function* () {
      const { lastContactAt } = yield* copiedMachine(box, laptop);
      yield* copiedMachine(box, laptop, (machine) => machine.lastContactAt > lastContactAt);
    });
    const { folder } = yield* copiedTo(box, laptop);
    yield* laptop.stop;
    yield* laptop.choose(null, broken);
    yield* laptop.restart;
    yield* until(laptop, threadId, ({ thread }) => thread.handoff === undefined);
    yield* laptop.choose(box.environmentId);
    yield* heard;
    yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found?.copiedAt != null,
    );
    expect((yield* keptOn(box, laptop))?.folder?.id).toBe(folder?.id);
    yield* laptop.choose(null, broken);
    yield* Effect.andThen(heard, heard);
    yield* laptop.choose(null, `{ "mainServer": "${box.environmentId}" }`);
    yield* Effect.andThen(heard, heard);
    expect(yield* keptOn(box, laptop)).toBeDefined();
    yield* laptop.choose(null);
    yield* eventually(keptOn(box, laptop), (entry): entry is undefined => entry === undefined);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("the copies of a revoked link stay and open until a person deletes them", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { laptop, box } = yield* makeRunning({
      box: { pauses: { beforeWaking: "2 seconds", untilAway: "0 millis" } },
    });
    yield* laptop.stop;
    const { goodbye, sessionId } = yield* copiedMachine(box, laptop);
    expect(goodbye?.threads).toMatchObject([{ threadId }]);
    yield* box.auth.revokeSession(AuthSessionId.make(sessionId));
    yield* box.restart.pipe(minutesAhead(24 * 60));
    const waking = yield* box.waking;
    expect(yield* waking.machines).toMatchObject([
      {
        label: "Laptop",
        threadCount: 1,
        canDelete: true,
        problem: expect.stringContaining("was revoked"),
      },
    ]);
    const opened = yield* waking
      .open(laptop.environmentId, threadId)
      .pipe(minutesAhead(24 * 60 + 1));
    const { root } = yield* recordOf(box, laptop);
    expect(yield* fileSystem.exists(root)).toBe(true);
    yield* waking.remove(laptop.environmentId);
    expect(yield* fileSystem.exists(root)).toBe(false);
    expect(yield* waking.machines).toEqual([]);
    expect((yield* threadsOn(box)).map(({ id }) => id)).toEqual([opened.threadId]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("deleting the copies of a machine keeps the thread that went on, and it copies again", () =>
  Effect.gen(function* () {
    const other = ThreadId.make("thread:other");
    let isCut = false;
    const { laptop, box } = yield* makeRunning({}, (main) =>
      relayTo(
        main,
        () => Effect.void,
        () => Effect.sync(() => !isCut),
      ),
    );
    yield* createThread(laptop, "project:shop", null, other);
    yield* send(laptop, "look at the logout too", true, other);
    yield* copiedTo(box, laptop, undefined, other);
    isCut = true;
    yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found?.problem != null,
    );
    const waking = yield* box.waking;
    yield* waking.remove(laptop.environmentId);
    expect(yield* waking.threads(laptop.environmentId)).toEqual([]);
    isCut = false;
    yield* copiedTo(box, laptop);
    yield* copiedTo(box, laptop, undefined, other);

    yield* laptop.stop;
    const there = yield* landedOn(box, laptop);
    yield* waking.remove(laptop.environmentId);
    expect(yield* waking.threads(laptop.environmentId)).toMatchObject([{ openedAs: there }]);
    expect(yield* waking.machines).toMatchObject([{ threadCount: 1, canDelete: false }]);
    yield* laptop.restart;
    yield* until(laptop, threadId, ({ thread }) => thread.handoff?.state === "departed");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
