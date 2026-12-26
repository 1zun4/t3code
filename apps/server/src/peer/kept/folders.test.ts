import { expect, it, vi } from "@effect/vitest";
import { CommandId, EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import {
  asked,
  git,
  idle,
  layerTestHost,
  makeMachine,
  makeWorld,
  projectAt,
  read,
  send,
  threadId,
  write,
} from "../cargo/Cargo.testkit.ts";
import * as Cargo from "../cargo/Cargo.ts";
import { copiedTo, eventually, makeCopied, makePair, recordOf, settled } from "./kept.testkit.ts";
import type * as Shelf from "./Shelf.ts";

it.live("a copy leaves nothing in the repository it is taken from", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { repo, laptop, box } = yield* makePair();
    const own = `${repo}/../laptop-shop-feature`;
    yield* git(repo, "worktree", "add", "--quiet", "-b", "feature", own);
    yield* write(`${repo}/.git/info/exclude`, "private.md\n");
    yield* write(`${own}/private.md`, "mine\n");
    yield* write(`${own}/draft.md`, "# findings\n");
    yield* write(`${own}/staged.md`, "staged\n");
    yield* git(own, "add", "staged.md");
    yield* write(`${own}/staged.md`, "and changed\n");
    yield* asked(laptop, "project:shop", own);
    const filesOf = Effect.gen(function* () {
      const files = yield* Cargo.walk(`${repo}/.git`);
      return yield* Effect.forEach(files, (file) =>
        Effect.map(fileSystem.stat(`${repo}/.git/${file}`), ({ mtime }) =>
          file.startsWith("objects/") ? file : `${file} ${Option.getOrThrow(mtime).toISOString()}`,
        ),
      );
    });
    const before = yield* filesOf;
    yield* laptop.linkTo(box);
    const { folder } = yield* copiedTo(box, laptop);
    expect(yield* filesOf).toEqual(before);
    expect(folder?.stayed.join()).toContain("private.md");

    yield* laptop.stop;
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    const there = thread.worktreePath!;
    expect(thread.branch).toBe("feature");
    expect(yield* read(`${there}/draft.md`)).toBe("# findings\n");
    expect(yield* read(`${there}/staged.md`)).toBe("and changed\n");
    expect(yield* git(there, "show", ":staged.md")).toBe("staged");
    expect(yield* read(`${there}/private.md`)).toBeNull();
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy keeps the file modes of a repository that ignores those on the disk", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { repo, laptop, box } = yield* makePair();
    vi.stubEnv("GIT_CONFIG_COUNT", "0");
    yield* git(repo, "config", "core.filemode", "false");
    yield* fileSystem.chmod(`${repo}/app.ts`, 0o755);
    yield* write(`${repo}/run.sh`, "echo hi\n");
    yield* git(repo, "add", "--chmod=+x", "run.sh");
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null);
    yield* laptop.stop;
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    const there = thread.worktreePath!;
    expect(yield* git(there, "status", "--porcelain")).toBe("A  run.sh");
    expect(yield* git(there, "ls-files", "--stage", "run.sh")).toMatch(/^100755 /);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy opens with its commits after its remote branch was deleted", () =>
  Effect.gen(function* () {
    const { root, repo, laptop, box } = yield* makePair();
    yield* git(repo, "checkout", "--quiet", "-b", "feature");
    yield* write(`${repo}/pushed.md`, "pushed\n");
    yield* git(repo, "add", "pushed.md");
    yield* git(repo, "commit", "--quiet", "-m", "pushed");
    yield* git(repo, "push", "--quiet", "-u", "origin", "feature");
    yield* write(`${repo}/draft.md`, "# findings\n");
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null);
    yield* laptop.stop;
    yield* git(repo, "push", "--quiet", "origin", "--delete", "feature");
    yield* git(root, `--git-dir=${root}/forge/shop.git`, "gc", "--quiet", "--prune=now");
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    expect(yield* read(`${thread.worktreePath}/pushed.md`)).toBe("pushed\n");
    expect(yield* read(`${thread.worktreePath}/draft.md`)).toBe("# findings\n");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy with dozens of merges that were never pushed opens with its files", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { laptop, box, repo } = yield* makePair();
    const start = yield* git(repo, "rev-parse", "HEAD");
    const tree = yield* git(repo, "rev-parse", "HEAD^{tree}");
    const names = Array.from({ length: 45 }, (_, index) => `side-${index}`);
    let tip = start;
    for (const name of names) {
      const subject = `feat(server): ${name} that somebody else wrote and merged on another branch`;
      const side = yield* git(repo, "commit-tree", tree, "-p", start, "-m", subject);
      yield* git(repo, "branch", name, side);
      tip = yield* git(repo, "commit-tree", tree, "-p", tip, "-p", side, "-m", `merge ${name}`);
    }
    yield* git(repo, "push", "--quiet", "origin", ...names);
    yield* git(repo, "reset", "--quiet", "--hard", tip);
    yield* write(`${repo}/draft.md`, "# findings\n");
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* copiedTo(box, laptop, ({ folder }) => folder !== null);
    yield* laptop.stop;
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    expect(yield* fileSystem.exists(`${thread.worktreePath}/draft.md`)).toBe(true);
    expect(yield* git(thread.worktreePath!, "rev-parse", "HEAD")).toBe(tip);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread that goes out of use takes its files off the main server", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { laptop, box } = yield* makeCopied();
    const isWhole = ({ folder, session }: Shelf.Entry) => folder !== null && session !== null;
    yield* copiedTo(box, laptop, isWhole);
    const at = yield* recordOf(box, laptop);
    const stored = Effect.all([fileSystem.exists(at.folder), fileSystem.exists(at.session)]);
    expect(yield* stored).toEqual([true, true]);
    yield* laptop.orchestrator.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("command:archive"),
      threadId,
    });
    yield* copiedTo(box, laptop, ({ folder, session }) => folder === null && session === null);
    yield* eventually(stored, (found): found is typeof found => !found.includes(true));
    yield* laptop.orchestrator.dispatch({
      type: "thread.unarchive",
      commandId: CommandId.make("command:unarchive"),
      threadId,
    });
    yield* copiedTo(box, laptop, isWhole);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("threads in one checkout share one packed folder, and each opens with it", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const other = ThreadId.make("thread:other");
    const { repo, laptop, box } = yield* makePair();
    yield* write(`${repo}/draft.md`, "# findings\n");
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    const first = yield* copiedTo(box, laptop);
    yield* asked(laptop, "project:shop", null, other);
    const second = yield* copiedTo(box, laptop, undefined, other);
    expect(second.folder).toMatchObject({ id: first.folder?.id, stamp: first.folder?.stamp });
    const { folder } = yield* recordOf(box, laptop);
    expect(yield* fileSystem.readDirectory(path.dirname(folder))).toHaveLength(1);
    expect(Number((yield* fileSystem.stat(folder)).size)).toBe(first.folder?.bytes);

    yield* laptop.stop;
    const waking = yield* box.waking;
    for (const id of [threadId, other]) {
      const opened = yield* waking.open(laptop.environmentId, id);
      const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
      expect(yield* read(`${thread.worktreePath}/draft.md`)).toBe("# findings\n");
    }
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread whose worktree broke opens with the files that were copied before", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { repo, laptop, box } = yield* makePair();
    const own = `${repo}/../laptop-shop-feature`;
    yield* git(repo, "worktree", "add", "--quiet", "-b", "feature", own);
    yield* write(`${own}/draft.md`, "# findings\n");
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop", own);
    const { folder } = yield* settled(laptop, box);
    yield* fileSystem.remove(`${repo}/.git/worktrees`, { recursive: true });
    yield* send(laptop, "second");
    yield* idle(laptop, threadId);
    expect((yield* settled(laptop, box)).folder).toEqual(folder);
    yield* laptop.stop;
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    expect(thread.branch).toBe("feature");
    expect(yield* read(`${thread.worktreePath}/draft.md`)).toBe("# findings\n");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a No project thread without a folder of its own brings nothing of the others", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const scratch = path.join(root, "laptop", "t3", "scratch");
    yield* write(path.join(scratch, "tool", "main.py"), "print(1)\n");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:none", scratch, { title: "No project" })],
      rhythm: { afterRun: "50 millis", beat: "200 millis" },
      settings: { mainServer: EnvironmentId.make("environment-box") },
    });
    const box = yield* makeMachine("Box", root, {
      pauses: { beforeWaking: "1 second", untilAway: "0 millis" },
    });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:none");
    const { folder } = yield* settled(laptop, box);
    expect(folder).toMatchObject({ bytes: 0, stayed: ["tool"] });
    yield* laptop.stop;
    const waking = yield* box.waking;
    const opened = yield* waking.open(laptop.environmentId, threadId);
    const { thread } = yield* box.orchestrator.getThreadProjection(opened.threadId);
    expect(path.dirname(thread.worktreePath!)).toBe(box.scratch);
    expect(yield* fileSystem.readDirectory(thread.worktreePath!)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder without Git is read again only after something in it changed", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const notes = path.join(root, "notes");
    const plan = path.join(notes, "plan.md");
    yield* write(plan, "# plan\n");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:notes", notes, { title: "Notes" })],
      rhythm: { afterRun: "50 millis", beat: "200 millis" },
      settings: { mainServer: EnvironmentId.make("environment-box") },
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:notes");
    const next = Effect.fnUntraced(function* (text: string) {
      yield* send(laptop, text);
      yield* idle(laptop, threadId);
      return (yield* settled(laptop, box)).folder;
    });
    const { folder: first } = yield* settled(laptop, box);
    expect(first?.stayed).toEqual([]);

    yield* fileSystem.chmod(plan, 0o000);
    expect(yield* next("second")).toMatchObject({ id: first?.id, stayed: [] });
    yield* fileSystem.chmod(plan, 0o600);
    yield* write(plan, "# a longer plan\n");
    const changed = yield* next("third");
    expect(changed?.id).not.toBe(first?.id);
    yield* fileSystem.rename(plan, path.join(notes, "old-plan.md"));
    expect((yield* next("fourth"))?.id).not.toBe(changed?.id);

    const film = path.join(notes, "film.log");
    const photos = path.join(notes, "photos.bin");
    for (const [file, megabytes] of [
      [film, 30],
      [photos, 30],
    ] as const) {
      yield* write(file, "");
      yield* fileSystem.truncate(file, megabytes * 1024 ** 2);
    }
    const large = yield* next("fifth");
    expect(large?.stayed).toEqual(["photos.bin"]);
    yield* fileSystem.truncate(photos, 31 * 1024 ** 2);
    expect((yield* next("sixth"))?.id).toBe(large?.id);
    yield* fileSystem.truncate(film, 5 * 1024 ** 2);
    expect((yield* next("seventh"))?.stayed).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
