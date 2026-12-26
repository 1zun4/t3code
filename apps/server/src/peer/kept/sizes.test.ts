import { expect, it } from "@effect/vitest";
import { CommandId, EnvironmentId, MessageId } from "@t3tools/contracts/baseSchemas";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  asked,
  idle,
  layerTestHost,
  type Machine,
  makeMachine,
  makeWorld,
  projectAt,
  read,
  said,
  send,
  threadId,
  write,
} from "../cargo/Cargo.testkit.ts";
import * as Cargo from "../cargo/Cargo.ts";
import { copiedTo, eventually, makePair, makeRunning, settled } from "./kept.testkit.ts";

const copyingEnded = (laptop: Machine) =>
  eventually(
    laptop.copying,
    (found): found is NonNullable<typeof found> => found?.copiedAt != null && found.remaining === 0,
  );

const fill = Effect.fnUntraced(function* (file: string, bytes: number) {
  const fileSystem = yield* FileSystem.FileSystem;
  const random = yield* SecureRandom.SecureRandom;
  yield* fileSystem.writeFile(file, yield* random.randomBytes(bytes));
});

it.live("a session over the limit is named, and the conversation and the files arrive", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { laptop, box, rollout } = yield* makePair({
      laptop: { settings: { mainServer: null } },
    });
    yield* fileSystem.truncate(rollout, 3 * 1024 ** 3);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* laptop.choose(box.environmentId);
    const { folder, session, stayed } = yield* copiedTo(box, laptop);
    expect(folder).not.toBeNull();
    expect(session).toBeNull();
    expect(stayed).toEqual(["its session (3.0 GiB)"]);
    expect((yield* copyingEnded(laptop)).problem).toBe(
      'The session of "Flaky login test" could not be copied: It takes 3.0 GiB, over the 2 GiB a copy carries.',
    );
    yield* laptop.stop;
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { messages } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    expect(messages.map(({ text }) => text).join()).toContain("LAPTOP_QUESTION");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a No project folder that fills the limit arrives without the file that is too much", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const scratch = path.join(root, "laptop", "t3", "scratch");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:none", scratch, { title: "No project" })],
      rhythm: { afterRun: "50 millis", beat: "200 millis" },
      settings: { mainServer: EnvironmentId.make("environment-box") },
    });
    const box = yield* makeMachine("Box", root, {
      pauses: { beforeWaking: "1 second", untilAway: "0 millis" },
    });
    const own = path.join(scratch, "2026-12-01-tool");
    yield* write(path.join(own, "plan.md"), "# plan\n");
    yield* write(path.join(own, "disk.img"), "");
    yield* fileSystem.truncate(path.join(own, "disk.img"), Cargo.MAX_BYTES - 512);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:none", own);
    const { folder } = yield* copiedTo(box, laptop);
    expect(folder?.stayed).toEqual(["disk.img"]);
    yield* laptop.stop;
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    expect(yield* read(path.join(thread.worktreePath ?? "", "plan.md"))).toBe("# plan\n");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder over the limit is named, and packed again only after it changed", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { repo, laptop, box } = yield* makePair({ laptop: { room: 100_000 } });
    const video = `${repo}/video.mp4`;
    const at = DateTime.toDate(DateTime.makeUnsafe("2026-12-01T00:00:00.000Z"));
    yield* fill(video, 300_000);
    yield* fileSystem.utimes(video, at, at);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    const { folder, session } = yield* settled(laptop, box);
    expect(folder).toBeNull();
    expect(session).not.toBeNull();
    const refused = expect.stringMatching(
      /^The folder of "Flaky login test" could not be copied: The thread's files take \S+ GiB, over the 2 GiB a copy carries\. Push the branch or delete what is not needed first\.$/,
    );
    expect((yield* copyingEnded(laptop)).problem).toEqual(refused);

    const next = Effect.fnUntraced(function* (text: string) {
      yield* send(laptop, text);
      yield* idle(laptop, threadId);
      return (yield* settled(laptop, box)).folder;
    });
    yield* fileSystem.writeFile(video, new Uint8Array(300_000));
    yield* fileSystem.utimes(video, at, at);
    expect(yield* next("second")).toBeNull();
    expect((yield* copyingEnded(laptop)).problem).toEqual(refused);
    yield* fileSystem.writeFile(video, new Uint8Array(200_000));
    expect(yield* next("third")).not.toBeNull();
    expect((yield* copyingEnded(laptop)).problem).toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder and a session that only fit one after the other both arrive", () =>
  Effect.gen(function* () {
    const { repo, laptop, box, rollout } = yield* makePair({
      laptop: { room: 100_000, settings: { mainServer: null } },
    });
    yield* fill(`${repo}/picture.png`, 70_000);
    yield* write(rollout, said("again ".repeat(12_000)));
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* laptop.choose(box.environmentId);
    const first = yield* copiedTo(box, laptop);
    yield* fill(`${repo}/picture.png`, 70_000);
    expect(first).toMatchObject({ session: null, stayed: ["its session (0.0 GiB)"] });
    const last = yield* copiedTo(box, laptop, ({ session }) => session !== null);
    expect(last).toMatchObject({ folder: { id: first.folder?.id }, stayed: [] });
    expect((yield* copyingEnded(laptop)).problem).toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a queued message arrives without the attached file that is over the limit", () =>
  Effect.gen(function* () {
    const { laptop, box } = yield* makeRunning({ laptop: { room: 100_000 } });
    yield* laptop.orchestrator.dispatch({
      type: "message.dispatch",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make("command:attached"),
      threadId,
      messageId: MessageId.make("message:attached"),
      text: "like this",
      attachments: [
        {
          type: "file",
          id: "thread-login-11111111-1111-4111-8111-000000000001",
          name: "video.mp4",
          mimeType: "video/mp4",
          sizeBytes: 200_000,
        },
      ],
      dispatchMode: { type: "queue_after_active" },
    });
    const { stayed, waiting } = yield* copiedTo(box, laptop, (entry) => entry.waiting.length > 0);
    expect(waiting).toEqual([{ kind: "queued", text: "like this", files: [] }]);
    expect(stayed).toEqual(["its file video.mp4 (0.0 GiB)"]);
    const { problem } = yield* eventually(
      laptop.copying,
      (found): found is NonNullable<typeof found> => found?.problem != null,
    );
    expect(problem).toMatch(
      /^The file video\.mp4 of "Flaky login test" could not be copied: It takes /,
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
