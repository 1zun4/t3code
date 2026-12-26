import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import {
  asked,
  git,
  idle,
  layerTestHost,
  promptTo,
  send,
  threadId,
  threadsOn,
  until,
  write,
} from "../cargo/Cargo.testkit.ts";
import {
  copiedTo,
  eventually,
  landedOn,
  makeCopied,
  makePair,
  makeRunning,
  noticesIn,
  recordOf,
} from "./kept.testkit.ts";

it.live("a machine that stops before it could report that both went on does so later", () =>
  Effect.gen(function* () {
    const cut = yield* Deferred.make<void>();
    let hellos = -1;
    const { laptop, box } = yield* makeRunning({
      laptop: {
        onRequest: ({ url }) =>
          hellos >= 0 && url.endsWith("/hello") && ++hellos === 2
            ? Effect.andThen(Deferred.succeed(cut, undefined), Effect.never)
            : Effect.void,
      },
    });
    yield* laptop.stop;
    const there = yield* landedOn(box, laptop);
    yield* idle(box, there);
    yield* box.stop;
    yield* laptop.restart;
    yield* send(laptop, "I go on here", true);
    hellos = 0;
    yield* box.restart;
    yield* Deferred.await(cut);
    yield* laptop.restart;
    yield* until(box, there, (found) => noticesIn(found).length === 1);
    yield* copiedTo(box, laptop, ({ landed }) => landed === null);
    const here = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(noticesIn(here)).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const leaving = { isBehind: false, newer: null };
const goodbye = { at: "2026-12-01T00:00:00.000Z", boot: "boot", children: [] };

it.live("a thread that could not be written down is not woken, and later woken once", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const other = ThreadId.make("thread:other");
    const { laptop, box } = yield* makeCopied();
    yield* asked(laptop, "project:shop", null, other);
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null, other);
    yield* laptop.stop;
    const record = yield* recordOf(box, laptop);
    yield* fileSystem.chmod(record.root, 0o500);
    const waking = yield* box.waking;
    yield* waking.part(laptop.environmentId, {
      ...goodbye,
      threads: [
        { ...leaving, threadId },
        { ...leaving, threadId: other },
      ],
    });
    const there = yield* landedOn(box, laptop, other);
    yield* idle(box, there);
    yield* fileSystem.chmod(record.root, 0o700);
    expect((yield* threadsOn(box)).map(({ id }) => id)).toEqual([there]);
    yield* box.restart;
    yield* idle(box, yield* landedOn(box, laptop));
    expect(yield* threadsOn(box)).toHaveLength(2);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a parent woken on a second try is told where its children went on", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const child = ThreadId.make("thread:child");
    const { laptop, box } = yield* makeCopied();
    yield* asked(laptop, "project:shop", null, child);
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null, child);
    yield* laptop.stop;
    const { messages } = yield* recordOf(box, laptop);
    yield* fileSystem.rename(messages, `${messages}.aside`);
    const waking = yield* box.waking;
    const own = { parentThreadId: threadId, environmentId: laptop.environmentId };
    yield* waking.part(laptop.environmentId, {
      ...goodbye,
      threads: [
        { ...leaving, threadId },
        { ...leaving, threadId: child },
      ],
      children: [
        { ...own, threadId: child, title: "Read the logs" },
        { ...own, threadId: ThreadId.make("thread:behind"), title: "Ask first" },
      ],
    });
    const there = yield* landedOn(box, laptop, child);
    yield* copiedTo(box, laptop, ({ problem }) => problem !== null);
    yield* fileSystem.rename(`${messages}.aside`, messages);
    yield* box.restart;
    yield* idle(box, yield* landedOn(box, laptop));
    const note = yield* promptTo(box);
    expect(note).toContain('Your task "Read the logs" goes on here as [');
    expect(note).toContain(`(thread ${there}). It reports to you when it ends.`);
    expect(note).toContain('Your task "Ask first" did not come along: [');
    expect(note).toContain("(thread thread:behind in environment environment-laptop)");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread whose folder cannot be copied is not woken, and the machine names it", () =>
  Effect.gen(function* () {
    const { repo, laptop, box } = yield* makePair();
    yield* write(`${repo}/.git/MERGE_HEAD`, `${yield* git(repo, "rev-parse", "HEAD")}\n`);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    const status = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> =>
        found?.problem?.startsWith("The folder") === true,
    );
    expect(status.problem).toMatch(
      /^The folder of "Flaky login test" could not be copied: Finish or abort the merge in \S+ first\.$/,
    );
    yield* laptop.stop;
    const waking = yield* box.waking;
    yield* waking.part(laptop.environmentId, {
      ...goodbye,
      threads: [{ ...leaving, threadId }],
    });
    const { problem } = yield* copiedTo(box, laptop, (entry) => entry.problem !== null);
    expect(problem).toBe("Its folder was never copied here, so it goes on when Laptop is back.");
    expect(yield* threadsOn(box)).toEqual([]);
    yield* waking.open(laptop.environmentId, threadId);
    expect(yield* threadsOn(box)).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
