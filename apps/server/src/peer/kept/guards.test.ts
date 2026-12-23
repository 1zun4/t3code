import { expect, it } from "@effect/vitest";
import { AuthSessionId, CommandId, EnvironmentId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import {
  asked,
  idle,
  layerTestHost,
  makeMachine,
  projectAt,
  send,
  threadId,
  threadsOn,
} from "../cargo/Cargo.testkit.ts";
import * as Cargo from "../cargo/Cargo.ts";
import {
  copiedMachine,
  copiedTo,
  isHeld,
  landedOn,
  makeCopied,
  makeRunning,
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
      threads: [{ threadId: later, parentThreadId: null, isBehind: false, newer: null }],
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
