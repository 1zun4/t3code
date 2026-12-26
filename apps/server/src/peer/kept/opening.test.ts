import { expect, it } from "@effect/vitest";
import { AuthSessionId, CommandId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";

import {
  asked,
  git,
  idle,
  layerTestHost,
  read,
  rolloutOf,
  send,
  threadId,
  threadsOn,
  until,
} from "../cargo/Cargo.testkit.ts";
import {
  copiedMachine,
  copiedTo,
  eventually,
  keptOn,
  makeCopied,
  makePair,
  makeRunning,
  minutesAhead,
  recordOf,
} from "./kept.testkit.ts";

const opened = Effect.fnUntraced(function* (options?: Parameters<typeof makeCopied>[0]) {
  const pair = yield* makeCopied(options);
  yield* pair.laptop.stop;
  const waking = yield* pair.box.waking;
  const there = yield* waking.open(pair.laptop.environmentId, threadId);
  return { ...pair, waking, there: there.threadId };
});

it.live("a copy opens as a readable thread, and one that was only read goes away again", () =>
  Effect.gen(function* () {
    const { laptop, box, waking, there } = yield* opened();
    const thread = yield* box.orchestrator.getThreadProjection(there);
    expect(thread.runs).toEqual([]);
    expect(thread.messages.map(({ text }) => text)).toEqual([
      "LAPTOP_QUESTION: why does the login test flake?",
      expect.stringMatching(
        /^This is a copy of a thread from Laptop, as it was on \d+ \w+ \d{4}, \d\d:\d\d:\d\d UTC\. Its files are from \d+ /,
      ),
    ]);
    expect(thread.turnItems.at(-1)).toMatchObject({ type: "assistant_message", delivery: "async" });
    expect(thread.messages[1]?.createdAt).toEqual(thread.messages[0]?.createdAt);
    expect(yield* waking.machines).toMatchObject([{ label: "Laptop", away: true, threadCount: 1 }]);
    expect(yield* waking.threads(laptop.environmentId)).toMatchObject([
      { title: "Flaky login test", projectTitle: "Shop", openedAs: there },
    ]);
    const again = yield* waking.open(laptop.environmentId, threadId);
    expect(again.threadId).toBe(there);
    yield* box.orchestrator.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("command:archive"),
      threadId: there,
    });
    expect(yield* waking.threads(laptop.environmentId)).toMatchObject([{ openedAs: null }]);
    expect(yield* waking.open(laptop.environmentId, threadId)).toEqual(again);
    expect(yield* waking.threads(laptop.environmentId)).toMatchObject([{ openedAs: there }]);

    yield* laptop.restart;
    yield* until(box, there, (found) => found.thread.archivedAt !== null);
    expect((yield* keptOn(box, laptop))?.landed).toBeNull();
    const own = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(own.thread.handoff).toBeUndefined();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("whoever writes in it goes on with its session, its note and what was said since", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { laptop, box, there } = yield* opened();
    yield* send(box, "please go on", false, there);
    yield* idle(box, there);
    const [turn] = yield* Ref.get(box.turns);
    expect(turn?.text).toContain("This thread moved from Laptop (linux) to Box (linux).");
    expect(turn?.text).toContain("Its folder was");
    expect(turn?.text).toContain("please go on");
    expect(yield* read(path.join(box.codexHome, rolloutOf()))).toContain("Laptop replied.");
    const { providerThreads } = yield* box.orchestrator.getThreadProjection(there);
    expect(providerThreads[0]?.nativeThreadRef?.nativeId).toBe(`codex:${threadId}`);

    yield* laptop.restart;
    const moved = yield* until(
      laptop,
      threadId,
      ({ thread }) => thread.handoff?.state === "departed",
    );
    expect(moved.thread.handoff).toMatchObject({ threadId: there });
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("an opened copy watches its pull request only once somebody writes in it", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeCopied();
    const pull = { host: "github.com", repository: "acme/shop", number: 7 };
    yield* laptop.orchestrator.dispatch({
      type: "thread.pull-request.watch",
      commandId: CommandId.make("command:watch"),
      threadId,
      ...pull,
      watching: true,
      until: "merged",
      link: { url: "https://github.com/acme/shop/pull/7", source: "agent" },
    });
    yield* send(laptop, "I opened a pull request");
    yield* idle(laptop, threadId);
    yield* copiedTo(box, laptop, ({ pullRequests }) => pullRequests.length > 0);
    yield* laptop.stop;
    const waking = yield* box.waking;
    const { threadId: there } = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(there);
    expect(thread.pullRequests).toMatchObject([pull]);
    expect(thread.pullRequests?.[0]?.watch).toBeUndefined();
    yield* send(box, "please go on", false, there);
    const isWatching = (found: { readonly thread: typeof thread }) =>
      found.thread.pullRequests?.[0]?.watch?.until === "merged";
    yield* until(box, there, isWatching);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread of a provider that is not signed in there can still be read", () =>
  Effect.gen(function* () {
    const { box, there } = yield* opened({ box: { signedIn: false } });
    expect((yield* threadsOn(box)).map(({ id }) => id)).toEqual([there]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("no copy opens or goes while its machine answers", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeCopied({
      box: { pauses: { beforeWaking: "1 second", untilAway: "1 minute" } },
    });
    const waking = yield* box.waking;
    const refused = yield* Effect.flip(waking.open(laptop.environmentId, threadId));
    expect(refused.message).toMatch(/^Laptop may still be running\./);
    const undeleted = yield* Effect.flip(waking.remove(laptop.environmentId));
    expect(undeleted.message).toMatch(/^Laptop still copies its threads here\./);
    expect(yield* waking.machines).toMatchObject([
      { away: false, canDelete: false, problem: null },
    ]);
    const { sessionId } = yield* copiedMachine(box, laptop);
    yield* box.auth.revokeSession(AuthSessionId.make(sessionId));
    const status = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found !== null && found.problem !== null,
    );
    expect(status.problem).toContain("Link it again");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a main server that was off gives its machines time to answer before they are away", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeCopied({
      box: { pauses: { beforeWaking: "1 minute", untilAway: "2 minutes" } },
    });
    yield* laptop.stop;
    yield* box.restart.pipe(minutesAhead(5));
    const waking = yield* box.waking;
    expect(yield* waking.machines.pipe(minutesAhead(6))).toMatchObject([{ away: false }]);
    const refused = yield* waking
      .open(laptop.environmentId, threadId)
      .pipe(Effect.flip, minutesAhead(6));
    expect(refused.message).toMatch(/^Laptop may still be running\./);
    expect(yield* waking.machines.pipe(minutesAhead(8))).toMatchObject([{ away: true }]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy whose files cannot be put in place opens as a conversation and says so", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { laptop, box } = yield* makeCopied();
    yield* laptop.stop;
    yield* fileSystem.remove((yield* recordOf(box, laptop)).folder);
    const waking = yield* box.waking;
    const there = yield* waking.open(laptop.environmentId, threadId);
    const { messages } = yield* box.orchestrator.getThreadProjection(there.threadId);
    expect(messages[0]?.text).toContain("LAPTOP_QUESTION");
    expect(messages.at(-1)?.text).toContain("Its files could not be put in place here.");
    yield* send(box, "go on", false, there.threadId);
    yield* idle(box, there.threadId);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy whose opening was cut off opens on the next try", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({ box: { signedIn: false } });
    yield* laptop.stop;
    const entry = yield* copiedTo(box, laptop, ({ problem }) => problem !== null);
    const shelf = yield* box.shelf;
    yield* shelf.noteEntry({
      ...entry,
      problem: null,
      landed: {
        copy: "0123456789abcdef0123456789abcdef",
        threadId: ThreadId.make("thread:cut"),
        projectId: ProjectId.make("project:shop"),
        knownUntil: entry.takenAt,
        how: "opened",
      },
    });
    yield* box.restart;
    const waking = yield* box.waking;
    const there = yield* waking.open(laptop.environmentId, threadId);
    expect((yield* threadsOn(box)).map(({ id }) => id)).toEqual([there.threadId]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("trying a copy again reuses the project the first try made", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { repo, laptop, box } = yield* makePair();
    yield* git(repo, "remote", "remove", "origin");
    const taken = `${box.projects}/laptop-shop`;
    yield* git(repo, "init", "--quiet", taken);
    yield* git(taken, "commit", "--quiet", "--allow-empty", "-m", "another one");
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* copiedTo(box, laptop);
    yield* laptop.stop;
    yield* fileSystem.remove((yield* recordOf(box, laptop)).folder);
    const waking = yield* box.waking;
    yield* waking.part(laptop.environmentId, {
      at: "2026-12-01T00:00:00.000Z",
      boot: "boot",
      threads: [{ threadId, isBehind: false, newer: null }],
      children: [],
    });
    const { problem } = yield* copiedTo(box, laptop, (entry) => entry.problem !== null);
    expect(problem).toBe("It could not go on here.");
    yield* waking.open(laptop.environmentId, threadId);
    const folders = yield* box.projectFolders;
    expect(folders.filter((folder) => folder.startsWith(taken))).toEqual([`${taken}-2`]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a machine that answers while its copy is being opened keeps its thread", () =>
  Effect.gen(function* () {
    const checking = yield* Deferred.make<void>();
    const checked = yield* Deferred.make<void>();
    const { laptop, box } = yield* makeCopied({
      box: {
        pauses: { beforeWaking: "1 minute", untilAway: "2 seconds" },
        onProviderCheck: Deferred.succeed(checking, undefined).pipe(
          Effect.andThen(Deferred.await(checked)),
        ),
      },
    });
    yield* laptop.stop;
    const waking = yield* box.waking;
    yield* eventually(waking.machines, (found): found is typeof found => found[0]?.away === true);
    const opening = yield* Effect.forkScoped(
      Effect.flip(waking.open(laptop.environmentId, threadId)),
    );
    yield* Deferred.await(checking);
    yield* laptop.restart;
    yield* eventually(waking.machines, (found): found is typeof found => found[0]?.away === false);
    yield* Deferred.succeed(checked, undefined);
    expect((yield* Fiber.join(opening)).message).toMatch(/^Laptop may still be running\./);
    expect(yield* threadsOn(box)).toEqual([]);
    expect((yield* keptOn(box, laptop))?.landed).toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
