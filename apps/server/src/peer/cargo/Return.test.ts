import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  asked,
  git,
  idle,
  layerTestHost,
  type Machine,
  makeMachine,
  makeWorld,
  move,
  noteOn,
  projectAt,
  read,
  rolloutOf,
  said,
  send,
  stagedOn,
  threadId,
  threadsOn,
  treeOf,
  until,
  write,
} from "./Cargo.testkit.ts";

const linkBothWays = Effect.fnUntraced(function* (one: Machine, other: Machine) {
  yield* one.linkTo(other);
  yield* other.linkTo(one);
});

const commit = Effect.fnUntraced(function* (folder: string, subject: string) {
  yield* git(folder, "add", "--all");
  yield* git(folder, "commit", "--quiet", "--allow-empty", "-m", subject);
});

const shopOn = Effect.fnUntraced(function* (branch: string) {
  const path = yield* Path.Path;
  const world = yield* makeWorld;
  yield* world.publish("shop");
  const repo = yield* world.clone("shop", path.join(world.root, "laptop-shop"));
  if (branch !== "main") yield* git(repo, "checkout", "--quiet", "-b", branch);
  const laptop = yield* makeMachine("Laptop", world.root, {
    projects: [projectAt("project:shop", repo, { title: "Shop" })],
  });
  const box = yield* makeMachine("Box", world.root);
  yield* linkBothWays(laptop, box);
  yield* asked(laptop, "project:shop");
  return { ...world, repo, laptop, box };
});

it.live("a thread that comes back lands in the folder it left, on its branch", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { repo, laptop, box } = yield* shopOn("fix/login");
    yield* commit(repo, "laptop 1");
    yield* write(path.join(repo, "draft.ts"), "laptop draft\n");
    yield* write(path.join(repo, "old.ts"), "gone on the box\n");
    yield* write(path.join(repo, ".env"), "TOKEN=1\n");
    yield* write(path.join(repo, "build", "out.js"), "built here\n");

    const away = yield* move(laptop, box);
    const onBox = away.there.thread.worktreePath ?? "";
    expect(away.there.thread.branch).toBe("fix/login");
    yield* fileSystem.remove(path.join(onBox, "old.ts"));
    yield* commit(onBox, "box 1");
    yield* write(path.join(onBox, "draft.ts"), "box draft\n");
    yield* write(path.join(onBox, "staged.ts"), "staged\n");
    yield* git(onBox, "add", "staged.ts");
    yield* write(path.join(onBox, ".env"), "TOKEN=2\n");

    const back = yield* move(box, laptop, away.id);
    expect(back.there.thread).toMatchObject({ worktreePath: null, branch: "fix/login" });
    expect(yield* git(repo, "log", "--format=%s", "fix/login")).toBe("box 1\nlaptop 1\nstart");
    expect(yield* git(repo, "status", "--porcelain", "--branch")).toBe(
      "## fix/login\n M draft.ts\nA  staged.ts",
    );
    expect(yield* read(path.join(repo, "draft.ts"))).toBe("box draft\n");
    expect(yield* read(path.join(repo, "old.ts"))).toBe(null);
    expect(yield* read(path.join(repo, ".env"))).toBe("TOKEN=2\n");
    expect(yield* read(path.join(repo, "build", "out.js"))).toBe("built here\n");
    expect((yield* git(repo, "worktree", "list")).split("\n")).toHaveLength(1);
    expect(yield* fileSystem.readDirectory(path.join(laptop.state, "attachments"))).toEqual([]);
    expect(yield* noteOn(laptop)).not.toContain("without a branch");

    yield* commit(repo, "laptop 2");
    const again = yield* move(laptop, box, back.id);
    expect(again.there.thread).toMatchObject({ worktreePath: onBox, branch: "fix/login" });
    expect(yield* git(onBox, "log", "-1", "--format=%s")).toBe("laptop 2");
    const shop = path.join(box.projects, "shop");
    expect((yield* git(shop, "worktree", "list")).split("\n")).toHaveLength(2);
    expect(yield* stagedOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("work on main comes back to main, and a third machine is told where it belongs", () =>
  Effect.gen(function* () {
    const { root, repo, laptop, box } = yield* shopOn("main");
    const desk = yield* makeMachine("Desk", root);
    yield* box.linkTo(desk);
    yield* desk.linkTo(laptop);
    const away = yield* move(laptop, box);
    expect(away.there.thread.branch).toBe(null);
    expect(yield* noteOn(box)).toContain("Your commits belong on main.");
    yield* commit(away.there.thread.worktreePath ?? "", "box 1");

    const further = yield* move(box, desk, away.id);
    expect(yield* noteOn(desk)).toContain("Your commits belong on main.");
    yield* commit(further.there.thread.worktreePath ?? "", "desk 1");

    const home = yield* move(desk, laptop, further.id);
    expect(home.there.thread).toMatchObject({ worktreePath: null, branch: "main" });
    expect(yield* git(repo, "log", "--format=%s", "main")).toBe("desk 1\nbox 1\nstart");
    expect(yield* git(repo, "status", "--porcelain")).toBe("");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder that changed meanwhile keeps its changes", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { repo, laptop, box } = yield* shopOn("fix/login");
    yield* write(path.join(repo, ".env"), "TOKEN=1\n");
    const away = yield* move(laptop, box);
    yield* commit(away.there.thread.worktreePath ?? "", "box 1");
    yield* write(path.join(repo, "mine.ts"), "work of another thread\n");
    const before = yield* git(repo, "status", "--porcelain", "--branch");

    const back = yield* move(box, laptop, away.id);
    const worktree = back.there.thread.worktreePath ?? "";
    expect(worktree).not.toBe("");
    expect(back.there.thread.branch).toBe(null);
    expect(yield* git(worktree, "log", "-1", "--format=%s")).toBe("box 1");
    expect(yield* read(path.join(worktree, "mine.ts"))).toBe(null);
    expect(yield* git(repo, "status", "--porcelain", "--branch")).toBe(before);
    const note = yield* noteOn(laptop);
    expect(note).toContain("Your commits belong on fix/login.");
    expect(note).toContain(`An older copy of this folder with other changes is in ${repo}`);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live(
  "a thread that changed nothing goes back to its folder, unless its draft is gone there",
  () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const { repo, laptop, box } = yield* shopOn("main");
      const away = yield* move(laptop, box);
      yield* commit(repo, "work of another thread");
      yield* write(path.join(repo, "mine.ts"), "unfinished work of another thread\n");
      const back = yield* move(box, laptop, away.id);
      expect(back.there.thread).toMatchObject({ worktreePath: null, branch: "main" });
      expect(yield* git(repo, "status", "--porcelain")).toBe("?? mine.ts");

      yield* write(path.join(repo, "draft.ts"), "half\n");
      const again = yield* move(laptop, box, back.id);
      yield* fileSystem.remove(path.join(repo, "draft.ts"));
      const home = yield* move(box, laptop, again.id);
      const worktree = home.there.thread.worktreePath ?? "";
      expect(yield* read(path.join(worktree, "draft.ts"))).toBe("half\n");
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("an ignored file in the way is never overwritten", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { repo, laptop, box } = yield* shopOn("fix/login");
    yield* write(path.join(repo, "build", "labels.csv"), "labelled by hand\n");
    const away = yield* move(laptop, box);
    const onBox = away.there.thread.worktreePath ?? "";
    yield* write(path.join(onBox, "build", "labels.csv"), "generated\n");
    yield* git(onBox, "add", "--force", "build/labels.csv");
    yield* git(onBox, "commit", "--quiet", "-m", "labels");

    const back = yield* move(box, laptop, away.id);
    expect(yield* read(path.join(repo, "build", "labels.csv"))).toBe("labelled by hand\n");
    const worktree = back.there.thread.worktreePath ?? "";
    expect(yield* read(path.join(worktree, "build", "labels.csv"))).toBe("generated\n");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a new branch and a rewritten commit come back too", () =>
  Effect.gen(function* () {
    const { repo, laptop, box } = yield* shopOn("fix/login");
    yield* commit(repo, "first try");
    const away = yield* move(laptop, box);
    const onBox = away.there.thread.worktreePath ?? "";
    yield* git(onBox, "commit", "--quiet", "--allow-empty", "--amend", "-m", "second try");

    const back = yield* move(box, laptop, away.id);
    expect(back.there.thread).toMatchObject({ worktreePath: null, branch: "fix/login" });
    expect(yield* git(repo, "log", "--format=%s")).toBe("second try\nstart");

    const again = yield* move(laptop, box, back.id);
    yield* git(onBox, "checkout", "--quiet", "-b", "fix/logout");
    yield* commit(onBox, "logout");
    const home = yield* move(box, laptop, again.id);
    expect(home.there.thread).toMatchObject({ worktreePath: null, branch: "fix/logout" });
    expect(yield* git(repo, "branch", "--show-current")).toBe("fix/logout");
    expect(yield* git(repo, "log", "-1", "--format=%s", "fix/login")).toBe("second try");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a neighbour's work returns to its own folder and goes on to a third machine", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* Effect.forEach(["shop", "api"], publish);
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const api = yield* clone("api", path.join(repo, "api"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo, { title: "Shop" })],
    });
    const box = yield* makeMachine("Box", root);
    const desk = yield* makeMachine("Desk", root);
    yield* linkBothWays(laptop, box);
    yield* box.linkTo(desk);
    yield* asked(laptop, "project:shop");
    yield* git(api, "checkout", "--quiet", "-b", "fix/api");
    yield* commit(api, "api from the laptop");
    yield* write(path.join(api, "draft.ts"), "laptop\n");

    const away = yield* move(laptop, box);
    const apiThere = treeOf(yield* noteOn(box), "api");
    yield* commit(apiThere, "api from the box");
    yield* write(path.join(apiThere, "more.ts"), "box\n");

    yield* Effect.flatMap(box.handoff, (one) => one.start_());
    const back = yield* move(box, laptop, away.id);
    yield* git(apiThere, "branch", "--show-current").pipe(
      Effect.repeat({ while: (branch) => branch !== "" }),
    );
    const note = yield* noteOn(laptop);
    expect(treeOf(note, "api")).toBe(api);
    expect(note).not.toContain("Stayed on Box");
    expect(yield* git(api, "log", "-1", "--format=%s", "fix/api")).toBe("api from the box");
    expect(yield* git(api, "status", "--porcelain")).toBe("?? more.ts");
    expect((yield* git(api, "worktree", "list")).split("\n")).toHaveLength(1);

    const again = yield* move(laptop, box, back.id);
    expect(treeOf(yield* noteOn(box), "api")).toBe(apiThere);
    expect(yield* git(apiThere, "branch", "--show-current")).toBe("fix/api");
    yield* write(path.join(apiThere, "more.ts"), "box, finished\n");
    yield* move(box, desk, again.id);
    const apiOnDesk = treeOf(yield* noteOn(desk), "api");
    expect(yield* read(path.join(apiOnDesk, "more.ts"))).toBe("box, finished\n");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a plain folder stays in step on both machines", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("api");
    const suite = path.join(root, "work", "suite");
    const api = yield* clone("api", path.join(suite, "api"));
    yield* write(path.join(suite, "plan.md"), "# plan v1\n");
    yield* write(path.join(suite, "machine.txt"), "laptop\n");
    yield* fileSystem.symlink("plan.md", path.join(suite, "latest"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:suite", suite, { title: "suite" })],
    });
    const box = yield* makeMachine("Box", root);
    const there = path.join(box.projects, "suite");
    yield* write(path.join(there, "machine.txt"), "box\n");
    yield* linkBothWays(laptop, box);
    yield* asked(laptop, "project:suite");
    yield* write(path.join(api, "draft.ts"), "laptop\n");

    const away = yield* move(laptop, box);
    const apiThere = treeOf(yield* noteOn(box), "api");
    expect(yield* read(path.join(there, "machine.txt"))).toBe("box\n");
    expect(yield* read(path.join(there, ".moved-from-Laptop", "machine.txt"))).toBe("laptop\n");
    yield* write(path.join(apiThere, "draft.ts"), "box, finished\n");
    yield* write(path.join(there, "plan.md"), "# plan v2\n");

    const back = yield* move(box, laptop, away.id);
    expect(yield* read(path.join(suite, "plan.md"))).toBe("# plan v2\n");
    expect(yield* read(path.join(api, "draft.ts"))).toBe("box, finished\n");
    expect(yield* read(path.join(suite, "machine.txt"))).toBe("laptop\n");
    yield* write(path.join(suite, "plan.md"), "# plan v3\n");
    yield* move(laptop, box, back.id);
    expect(yield* read(path.join(there, "plan.md"))).toBe("# plan v3\n");
    expect(treeOf(yield* noteOn(box), "api")).toBe(apiThere);
    const names = (folder: string) =>
      Effect.map(fileSystem.readDirectory(folder), (entries) => entries.toSorted());
    expect(yield* names(suite)).toEqual(
      [".moved-from-Box", "api", "latest", "machine.txt", "plan.md"].toSorted(),
    );
    expect(yield* names(there)).toEqual(
      [".moved-from-Laptop", "api", "latest", "machine.txt", "plan.md"].toSorted(),
    );
    expect(yield* names(path.join(there, ".moved-from-Laptop"))).toEqual(["machine.txt"]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("threads that shared a folder share it there, also when they move at once", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* Effect.forEach(["shop", "api"], publish);
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const api = yield* clone("api", path.join(repo, "api"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo, { title: "Shop" })],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    const ids = [ThreadId.make("thread:one"), ThreadId.make("thread:two")];
    yield* Effect.forEach(ids, (id) => asked(laptop, "project:shop", null, id));
    yield* git(repo, "checkout", "--quiet", "-b", "fix/login");
    yield* git(repo, "commit", "--quiet", "--allow-empty", "-m", "unpushed");
    yield* write(path.join(repo, "draft.ts"), "half\n");
    yield* write(path.join(api, "draft.ts"), "half\n");

    const moved = yield* Effect.forEach(ids, (id) => move(laptop, box, id), { concurrency: 2 });
    const [folder] = new Set(moved.map(({ there }) => there.thread.worktreePath));
    expect(moved.map(({ there }) => there.thread.worktreePath)).toEqual([folder, folder]);
    expect(moved.map(({ there }) => there.thread.branch)).toEqual(["fix/login", "fix/login"]);
    expect(yield* read(path.join(folder ?? "", "draft.ts"))).toBe("half\n");
    const shop = path.join(box.projects, "shop");
    expect((yield* git(shop, "worktree", "list")).split("\n")).toHaveLength(2);
    expect((yield* git(path.join(shop, "api"), "worktree", "list")).split("\n")).toHaveLength(2);
    expect(yield* threadsOn(box)).toHaveLength(2);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder in use by a running thread is not changed under it", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const held = { hold: false };
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      holdTurn: Effect.suspend(() => (held.hold ? Effect.never : Effect.void)),
    });
    const box = yield* makeMachine("Box", root);
    yield* linkBothWays(laptop, box);
    yield* asked(laptop, "project:shop");
    const other = ThreadId.make("thread:other");
    yield* asked(laptop, "project:shop", null, other);
    const away = yield* move(laptop, box);
    yield* commit(away.there.thread.worktreePath ?? "", "box 1");
    held.hold = true;
    yield* send(laptop, "go on", false, other);
    yield* until(laptop, other, ({ runs }) => runs.some(({ status }) => status === "running"));

    const handoff = yield* box.handoff;
    const target = { threadId: away.id, environmentId: laptop.environmentId };
    const back = yield* handoff.start(target);
    if (back.state !== "departed") return yield* Effect.die(`the move is ${back.state}`);
    const { thread } = yield* laptop.orchestrator.getThreadProjection(back.threadId);
    expect(thread.worktreePath).not.toBe(null);
    expect(yield* git(repo, "log", "-1", "--format=%s")).toBe("start");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a session that got one more line here still goes on after the way back", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { laptop, box } = yield* shopOn("fix/login");
    const here = path.join(laptop.codexHome, rolloutOf());
    yield* write(here, said("asked on the laptop"));
    const away = yield* move(laptop, box);
    yield* write(here, said("asked on the laptop", "turn aborted"));
    const longer = said("asked on the laptop", "answered on the box");
    yield* write(path.join(box.codexHome, rolloutOf()), longer);

    const back = yield* move(box, laptop, away.id);
    const { thread, providerThreads } = yield* idle(laptop, back.id);
    const active = providerThreads.find(({ id }) => id === thread.activeProviderThreadId);
    expect(active?.nativeThreadRef?.nativeId).toBe(`codex:${threadId}`);
    expect(yield* read(here)).toBe(longer);
    const kept = /It is now (\S+)\./.exec(yield* noteOn(laptop))?.[1] ?? "";
    expect(yield* fileSystem.readFileString(kept)).toContain("turn aborted");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
