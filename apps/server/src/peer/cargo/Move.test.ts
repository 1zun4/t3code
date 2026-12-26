// oxlint-disable-next-line effecttsgo/node-builtin-import -- incompressible bytes, so a size limit is really reached.
import * as NodeCrypto from "node:crypto";

import { expect, it } from "@effect/vitest";
import { CommandId, EventId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";

import {
  asked,
  createThread,
  git,
  heldTurns,
  idle,
  layerTestHost,
  type Machine,
  makeMachine,
  makeWorld,
  modelSelection,
  move,
  projectAt,
  promptTo,
  read,
  refusal,
  running,
  send,
  stagedOn,
  threadId,
  threadsOn,
  until,
  write,
} from "./Cargo.testkit.ts";

const RUNNING = ["preparing", "starting", "running", "waiting", "queued"];
const MOVED_BRANCH = "t3code/moved/bisect";

const expectOneCopy = Effect.fnUntraced(function* (from: Machine, to: Machine) {
  const left = yield* until(from, threadId, ({ thread }) => thread.handoff?.state === "departed");
  const here = yield* threadsOn(to);
  expect(here).toHaveLength(1);
  const landed = here[0]!.id as ThreadId;
  expect(left.thread.handoff).toMatchObject({ threadId: landed });
  const there = yield* idle(to, landed);
  expect(there.runs).toHaveLength(1);
  expect(yield* stagedOn(to)).toEqual([]);
  expect(yield* stagedOn(from)).toEqual([]);
  return there;
});

it.live("a thread moves to a machine that has neither its project nor its env files", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo, { title: "Shop" })],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    yield* git(repo, "checkout", "--quiet", "-b", "fix/login");
    yield* write(path.join(repo, "app.ts"), "export const fixed = true;\n");
    yield* git(repo, "commit", "--quiet", "-am", "unpushed fix");
    yield* write(path.join(repo, "notes.md"), "# findings\n");
    yield* write(path.join(repo, ".env"), "SECRET=1\n");
    yield* write(path.join(repo, "build", "out.js"), "built\n");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "other", "trees/other thread [2]");

    const { options } = yield* Effect.flatMap(laptop.handoff, (handoff) =>
      handoff.options(threadId),
    );
    expect(options).toEqual([
      { environmentId: box.environmentId, label: "Box", projectId: null, reason: null },
    ]);
    const { there } = yield* move(laptop, box);
    const worktree = there.thread.worktreePath ?? "";
    expect(there.thread.branch).toBe("fix/login");
    expect(yield* git(worktree, "log", "-1", "--format=%s")).toBe("unpushed fix");
    expect(yield* read(path.join(worktree, "notes.md"))).toBe("# findings\n");
    expect(yield* read(path.join(worktree, ".env"))).toBe("SECRET=1\n");
    expect((yield* fileSystem.stat(path.join(worktree, ".env"))).mode & 0o777).toBe(0o600);
    expect(yield* fileSystem.exists(path.join(worktree, "build"))).toBe(false);
    expect(yield* fileSystem.exists(path.join(worktree, "trees"))).toBe(false);
    expect(yield* read(path.join(box.projects, "shop", "app.ts"))).toContain('name = "shop"');
    const prompt = yield* promptTo(box);
    expect(prompt).toContain("LAPTOP_QUESTION");
    expect(prompt).toContain(`Its folder was ${repo} and is now ${worktree}.`);
    expect(prompt).toContain(
      "Stayed on Laptop: worktrees trees/other thread [2]; ignored files: build/.",
    );
    yield* expectOneCopy(laptop, box);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("work in a project's other repositories lands in worktrees of their own", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* Effect.forEach(["shop", "api", "docs", "web"], publish);
    const repo = yield* clone("shop", path.join(root, "work", "shop"));
    const api = yield* clone("api", path.join(repo, "api"));
    yield* clone("docs", path.join(repo, "docs"));
    const web = yield* clone("web", path.join(root, "work", "web"));
    const there = yield* clone("shop", path.join(root, "server", "shop-copy"));
    const apiThere = yield* clone("api", path.join(there, "api"));
    yield* write(path.join(apiThere, "mine.txt"), "work on the box\n");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo, { trackedFolders: [{ path: web, name: "web" }] })],
    });
    const box = yield* makeMachine("Box", root, { projects: [projectAt("project:there", there)] });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* git(api, "checkout", "--quiet", "-b", "fix/api");
    yield* git(api, "commit", "--quiet", "--allow-empty", "-m", "unpushed api fix");
    yield* write(path.join(api, "draft.ts"), "export {};\n");
    yield* write(path.join(api, ".env"), "API_KEY=1\n");
    yield* git(web, "commit", "--quiet", "--allow-empty", "-m", "unpushed web fix");
    const before = yield* git(api, "status", "--porcelain", "--branch");

    const moved = yield* move(laptop, box);
    expect(moved.there.thread.projectId).toBe("project:there");
    const prompt = yield* promptTo(box);
    const apiTree = /The work from api is in (\S+) on fix\/api\./.exec(prompt)?.[1] ?? "";
    const webTree = /The work from web is in (\S+)\./.exec(prompt)?.[1] ?? "";
    expect(prompt).toContain("Stayed on Laptop: docs (nothing unsent, on main).");
    expect(yield* git(apiTree, "log", "-1", "--format=%s")).toBe("unpushed api fix");
    expect(yield* read(path.join(apiTree, "draft.ts"))).toBe("export {};\n");
    expect(yield* read(path.join(apiTree, ".env"))).toBe("API_KEY=1\n");
    expect((yield* fileSystem.stat(path.join(apiTree, ".env"))).mode & 0o777).toBe(0o600);
    expect(yield* git(webTree, "log", "-1", "--format=%s")).toBe("unpushed web fix");
    expect(yield* git(path.join(box.projects, "web"), "log", "-1", "--format=%s")).toBe("start");
    expect(yield* git(apiThere, "status", "--porcelain", "--branch")).toBe(
      "## main...origin/main\n?? mine.txt",
    );
    expect(yield* git(api, "status", "--porcelain", "--branch")).toBe(before);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live.each(["reachable", "gone"] as const)(
  "a plain folder of repositories moves without replacing files that differ, their remote %s",
  (remote) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const { root, publish, clone } = yield* makeWorld;
      yield* Effect.forEach(["api", "web"], publish);
      const suite = path.join(root, "work", "suite");
      const api = yield* clone("api", path.join(suite, "api"));
      yield* clone("web", path.join(suite, "web"));
      yield* write(path.join(suite, ".env"), "MACHINE=laptop\n");
      yield* write(path.join(suite, "docs", "plan.md"), "# plan\n");
      yield* write(path.join(suite, "idea", "idea.md"), "# idea\n");
      yield* git(path.join(suite, "idea"), "init", "--quiet");
      yield* write(path.join(suite, "node_modules", "left", "index.js"), "\n");
      const laptop = yield* makeMachine("Laptop", root, {
        projects: [projectAt("project:suite", suite, { title: "suite" })],
      });
      const box = yield* makeMachine("Box", root);
      const suiteThere = path.join(box.projects, "suite");
      yield* write(path.join(suiteThere, ".env"), "MACHINE=box\n");
      yield* laptop.linkTo(box);
      yield* asked(laptop, "project:suite");
      yield* write(path.join(api, "draft.ts"), "export {};\n");
      if (remote === "gone") {
        yield* fileSystem.remove(path.join(root, "forge"), { recursive: true });
      }

      const { there } = yield* move(laptop, box);
      expect(there.thread.worktreePath).toBe(null);
      const prompt = yield* promptTo(box);
      const aside = /other contents were put in (\S+) instead/.exec(prompt)?.[1] ?? "";
      const apiTree = /The work from api is in (\S+)\./.exec(prompt)?.[1] ?? "";
      expect(path.dirname(aside)).toBe(suiteThere);
      expect(yield* read(path.join(suiteThere, ".env"))).toBe("MACHINE=box\n");
      expect(yield* read(path.join(aside, ".env"))).toBe("MACHINE=laptop\n");
      expect((yield* fileSystem.stat(path.join(aside, ".env"))).mode & 0o777).toBe(0o600);
      expect(yield* read(path.join(suiteThere, "docs", "plan.md"))).toBe("# plan\n");
      expect(yield* read(path.join(suiteThere, "idea", "idea.md"))).toBe("# idea\n");
      expect(yield* fileSystem.exists(path.join(suiteThere, "node_modules"))).toBe(false);
      expect(yield* read(path.join(suiteThere, "web", "app.ts"))).toContain('name = "web"');
      expect(yield* git(path.join(suiteThere, "web"), "status", "--porcelain")).toBe("");
      expect(yield* git(path.join(suiteThere, "api"), "status", "--porcelain")).toBe("");
      expect(yield* read(path.join(apiTree, "draft.ts"))).toBe("export {};\n");
      expect(prompt.includes("The work from web")).toBe(remote === "gone");
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a No project folder moves with its repositories and links", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const scratch = path.join(root, "laptop", "t3", "scratch");
    const folder = path.join(scratch, "2026-12-01-tool");
    yield* write(path.join(folder, "main.py"), "print(1)\n");
    yield* write(path.join(folder, ".gitignore"), ".env\n.venv/\n");
    yield* git(folder, "init", "--quiet");
    yield* git(folder, "add", "--all");
    yield* git(folder, "commit", "--quiet", "-m", "first try");
    yield* write(path.join(folder, "main.py"), "print(2)\n");
    yield* write(path.join(folder, ".env"), "TOKEN=1\n");
    yield* write(path.join(folder, ".venv", "bin", "python"), "binary\n");
    yield* write(path.join(folder, "lib", "lib.py"), "x = 1\n");
    yield* git(path.join(folder, "lib"), "init", "--quiet");
    yield* fileSystem.symlink("main.py", path.join(folder, "latest"));
    yield* fileSystem.symlink(".", path.join(folder, "again"));
    yield* fileSystem.symlink("../../../../elsewhere", path.join(folder, "outside"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:none", scratch, { title: "No project" })],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:none", folder);

    const { there } = yield* move(laptop, box);
    const landed = there.thread.worktreePath ?? "";
    expect(path.dirname(landed)).toBe(box.scratch);
    expect(yield* git(landed, "log", "--format=%s")).toBe("first try");
    expect(yield* git(landed, "diff", "--name-only")).toBe("main.py");
    expect(yield* read(path.join(landed, "latest"))).toBe("print(2)\n");
    expect(yield* fileSystem.readLink(path.join(landed, "again"))).toBe(".");
    expect(yield* git(path.join(landed, "lib"), "status", "--porcelain")).toBe("?? lib.py");
    expect((yield* fileSystem.stat(path.join(landed, ".env"))).mode & 0o777).toBe(0o600);
    expect((yield* fileSystem.readDirectory(landed)).toSorted()).toEqual(
      [".env", ".git", ".gitignore", "again", "latest", "lib", "main.py"].toSorted(),
    );
    expect(yield* promptTo(box)).toContain("Stayed on Laptop: outside.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a No project thread without a folder of its own leaves what others have there", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { holdTurn, started } = yield* heldTurns;
    const { root } = yield* makeWorld;
    const scratch = path.join(root, "laptop", "t3", "scratch");
    const others = path.join(scratch, "2026-12-01-tool");
    yield* write(path.join(others, "main.py"), "print(1)\n");
    yield* write(path.join(scratch, "caches.txt"), "12 GiB\n");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:none", scratch, { title: "No project" })],
      holdTurn,
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    const other = ThreadId.make("thread:tool");
    yield* createThread(laptop, "project:none", others, other);
    yield* running(laptop, "project:none", started);

    const { there } = yield* move(laptop, box);
    const landed = there.thread.worktreePath ?? "";
    expect(path.dirname(landed)).toBe(box.scratch);
    expect(yield* fileSystem.readDirectory(landed)).toEqual([]);
    expect(yield* promptTo(box)).toContain("Stayed on Laptop: caches.txt.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("the user picks when several projects there could be meant", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const first = yield* clone("shop", path.join(root, "first"));
    const second = yield* clone("shop", path.join(root, "second"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo, { title: "Shop" })],
    });
    const box = yield* makeMachine("Box", root, {
      projects: [
        projectAt("project:first", first, { title: "First" }),
        projectAt("project:second", second, { title: "Second" }),
      ],
    });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const handoff = yield* laptop.handoff;
    const { options } = yield* handoff.options(threadId);
    expect(options).toMatchObject([
      { projectSelectionRequired: true, projectChoices: [{ title: "First" }, { title: "Second" }] },
    ]);
    const projectId = ProjectId.make("project:first");
    yield* handoff.start({ threadId, environmentId: box.environmentId, projectId });
    const there = yield* expectOneCopy(laptop, box);
    expect(there.thread.projectId).toBe(projectId);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a branch with other commits there keeps them", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const there = yield* clone("shop", path.join(root, "box", "projects", "shop-main"));
    for (const [checkout, subject] of [
      [repo, "from the laptop"],
      [there, "from the box"],
    ] as const) {
      yield* git(checkout, "checkout", "--quiet", "-b", "fix/login");
      yield* git(checkout, "commit", "--quiet", "--allow-empty", "-m", subject);
    }
    yield* git(there, "checkout", "--quiet", "main");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const moved = yield* move(laptop, box);
    expect(moved.there.thread.branch).toBe(null);
    const worktree = moved.there.thread.worktreePath ?? "";
    expect(yield* git(worktree, "log", "-1", "--format=%s")).toBe("from the laptop");
    expect(yield* git(there, "log", "-1", "--format=%s", "fix/login")).toBe("from the box");
    expect(yield* promptTo(box)).toContain("because fix/login is checked out elsewhere here or");
    expect(yield* fileSystem.readDirectory(box.projects)).toEqual(["shop-main"]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a repository without a remote arrives as a project of its own", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const repo = path.join(root, "work", "tool");
    yield* write(path.join(repo, "main.ts"), "export {};\n");
    yield* git(repo, "init", "--quiet");
    yield* git(repo, "add", "--all");
    yield* git(repo, "commit", "--quiet", "-m", "first");
    yield* write(path.join(repo, "main.ts"), "export const a = 1;\n");
    yield* git(repo, "init", "--quiet", "try [1]");
    yield* write(path.join(repo, "try [1]", "idea.md"), "# idea\n");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:tool", repo, { title: "Tool" })],
    });
    const box = yield* makeMachine("Box", root);
    const unrelated = path.join(box.projects, "tool");
    yield* write(path.join(unrelated, "other.ts"), "export {};\n");
    yield* git(unrelated, "init", "--quiet");
    yield* git(unrelated, "add", "--all");
    yield* git(unrelated, "commit", "--quiet", "-m", "another tool");
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:tool");

    const { there } = yield* move(laptop, box);
    const worktree = there.thread.worktreePath ?? "";
    expect(yield* read(path.join(worktree, "main.ts"))).toBe("export const a = 1;\n");
    expect(yield* fileSystem.exists(path.join(worktree, "try [1]"))).toBe(false);
    expect(yield* promptTo(box)).toContain(
      "Stayed on Laptop: try [1] (a repository without commits).",
    );
    const project = path.join(box.projects, "tool-2");
    expect(yield* git(project, "log", "--format=%s", "main")).toBe("first");
    expect(yield* git(project, "status", "--porcelain")).toBe("");
    expect(yield* git(unrelated, "log", "--all", "--format=%s")).toBe("another tool");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("repositories the other machine cannot clone arrive from here", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, projects, expectWork } = yield* makeUnpushed;
    yield* fileSystem.remove(path.join(root, "forge"), { recursive: true });
    const laptop = yield* makeMachine("Laptop", root, { projects });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const { there } = yield* move(laptop, box);
    yield* expectWork(box, there.thread.worktreePath);
    expect(
      yield* git(path.join(box.projects, "shop"), "config", "--get", "remote.origin.url"),
    ).toBe("https://github.com/acme/shop.git");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a clone that takes long is waited for, not started again", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const questions = yield* Ref.make(0);
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      onRequest: ({ url }) =>
        url.endsWith("/prepare") ? Ref.update(questions, (count) => count + 1) : Effect.void,
    });
    const box = yield* makeMachine("Box", root, { answerWithin: "1 millis" });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    yield* move(laptop, box);
    expect(yield* Ref.get(questions)).toBeGreaterThan(1);
    expect(yield* fileSystem.readDirectory(box.projects)).toEqual(["shop"]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("only commits the other machine lacks are sent, also after a force push", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    yield* fileSystem.writeFile(
      path.join(repo, "large.bin"),
      NodeCrypto.randomBytes(4 * 1024 * 1024),
    );
    yield* git(repo, "add", "--all");
    yield* git(repo, "commit", "--quiet", "-m", "large");
    yield* git(repo, "push", "--quiet");
    const other = yield* clone("shop", path.join(root, "other-shop"));
    yield* git(repo, "commit", "--quiet", "--allow-empty", "-m", "pushed, then replaced");
    yield* git(repo, "push", "--quiet");
    yield* git(repo, "commit", "--quiet", "--allow-empty", "-m", "unpushed");
    yield* git(other, "commit", "--quiet", "--allow-empty", "-m", "replacement");
    yield* git(other, "push", "--quiet", "--force");
    const sent = yield* Ref.make(0);
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      onRequest: ({ method, body }) =>
        method === "PUT"
          ? Ref.update(
              sent,
              (bytes) => bytes + ("contentLength" in body ? (body.contentLength ?? 0) : 0),
            )
          : Effect.void,
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const { there } = yield* move(laptop, box);
    expect(yield* git(there.thread.worktreePath ?? "", "log", "--format=%s")).toBe(
      "unpushed\npushed, then replaced\nlarge\nstart",
    );
    expect(yield* Ref.get(sent)).toBeLessThan(1024 * 1024);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a full disk there is named and the thread stays usable here", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root, { freeDiskBytes: 1024 ** 3 });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const handoff = yield* laptop.handoff;
    const failed = yield* Effect.flip(
      handoff.start({ threadId, environmentId: box.environmentId }),
    );
    expect(failed.message).toContain("There is not enough disk space there");
    const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(thread.handoff).toMatchObject({ state: "failed" });
    yield* send(laptop, "AGAIN: go on here");
    yield* until(laptop, threadId, ({ runs }) => runs.length === 2);
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a running thread stops, moves and goes on with what was queued", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const { holdTurn, started } = yield* heldTurns;
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      holdTurn,
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* running(laptop, "project:shop", started);
    yield* send(laptop, "NEXT: then fix the logout", true);

    yield* move(laptop, box);
    const prompt = yield* promptTo(box);
    expect(prompt).toContain("The user had already queued this:\n\nNEXT: then fix the logout");
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.runs.filter(({ status }) => RUNNING.includes(status))).toEqual([]);
    yield* expectOneCopy(laptop, box);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a subagent at work stops with its thread, and what it did moves too", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const { holdTurn, started } = yield* heldTurns;
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      holdTurn,
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* running(laptop, "project:shop", started);
    const { runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
    yield* laptop.orchestrator.dispatch({
      type: "delegated_task.request",
      commandId: CommandId.make("command:delegate"),
      parentThreadId: threadId,
      parentRunId: runs[0]!.id,
      parentNodeId: runs[0]!.rootNodeId!,
      task: "SUBAGENT_TASK: bisect the flake",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      completionWake: "always",
      createdBy: "agent",
      creationSource: "mcp",
    });
    yield* started;
    const { subagents } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const own = path.join(root, "laptop-subagent");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "sub/bisect", own);
    yield* write(path.join(own, "bisect.md"), "# first bad commit\n");
    const { thread } = yield* laptop.orchestrator.getThreadProjection(subagents[0]!.childThreadId!);
    yield* laptop.sink.write({
      events: [
        {
          id: EventId.make("event:subagent:checkout"),
          type: "thread.metadata-updated",
          threadId: thread.id,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: thread.updatedAt,
          payload: { ...thread, branch: "sub/bisect", worktreePath: own },
        },
      ],
    });

    const { there } = yield* move(laptop, box);
    expect(there.messages.map(({ text }) => text).join()).toContain("SUBAGENT_TASK");
    const [branch] = there.thread.movedSubagentBranches ?? [];
    expect(yield* git(path.join(box.projects, "shop"), "show", `${branch}:bisect.md`)).toBe(
      "# first bad commit",
    );
    yield* expectOneCopy(laptop, box);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move the agent asked for leaves when its turn ends", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const ended = yield* Deferred.make<void>();
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      holdTurn: Deferred.await(ended),
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    const handoff = yield* laptop.handoff;
    yield* handoff.start_();
    yield* running(laptop, "project:shop", Effect.void);
    yield* write(path.join(repo, ".env"), "SECRET=1\n");
    yield* handoff.propose(
      {
        environmentId: laptop.environmentId,
        requestNamespace: "test",
        thread: {
          threadId,
          providerSessionId: "session",
          providerInstanceId: modelSelection.instanceId,
        },
        client: undefined,
        capabilities: new Set(["orchestration"]),
        issuedAt: 0,
      },
      {
        environmentId: box.environmentId,
        continuationPrompt: "AGENT_PLAN: run the e2e suite there.",
      },
    );
    const { turnItems } = yield* laptop.orchestrator.getThreadProjection(threadId);
    const { id } = turnItems.find(({ type }) => type === "handoff_request")!;
    const accepted = yield* handoff.start({
      threadId,
      environmentId: box.environmentId,
      turnItemId: id,
    });
    expect(accepted.state).toBe("pending");
    expect(yield* threadsOn(box)).toEqual([]);

    yield* Deferred.succeed(ended, undefined);
    const there = yield* expectOneCopy(laptop, box);
    expect(yield* read(path.join(there.thread.worktreePath ?? "", ".env"))).toBe("SECRET=1\n");
    expect(yield* promptTo(box)).toContain("AGENT_PLAN: run the e2e suite there.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a provider that is signed out there is named before anything stops or is sent", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const { holdTurn, started } = yield* heldTurns;
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      holdTurn,
    });
    const box = yield* makeMachine("Box", root, { signedIn: false });
    yield* laptop.linkTo(box);
    yield* running(laptop, "project:shop", started);

    const handoff = yield* laptop.handoff;
    const refused = yield* Effect.flip(
      handoff.start({ threadId, environmentId: box.environmentId }),
    );
    expect(refused).toMatchObject({ reason: "refused", message: "Codex is not signed in on Box." });
    const { options } = yield* handoff.options(threadId);
    expect(options).toMatchObject([{ label: "Box", reason: "Codex is not signed in on Box." }]);
    const { runs, thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(runs.map(({ status }) => status)).toEqual(["running"]);
    expect(thread.handoff).toBeUndefined();
    expect(yield* stagedOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread whose checkout is gone stays, and nothing is created there", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const checkout = path.join(root, "laptop", "t3", "worktrees", "shop", "fix");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "fix/login", checkout);
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop", checkout);
    yield* fileSystem.remove(checkout, { recursive: true });

    const handoff = yield* laptop.handoff;
    const reason = `${checkout} is not a git checkout with a commit.`;
    const { options } = yield* handoff.options(threadId);
    expect(options).toMatchObject([{ label: "Box", reason }]);
    const refused = yield* Effect.flip(
      handoff.start({ threadId, environmentId: box.environmentId }),
    );
    expect(refused.message).toBe(reason);
    expect(yield* fileSystem.exists(box.projects)).toBe(false);
    expect(yield* threadsOn(box)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a thread whose worktree was cleaned up gets it back and moves", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const checkout = path.join(root, "laptop", "t3", "worktrees", "shop", "fix");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "fix/login", checkout);
    yield* write(path.join(checkout, "login.ts"), "fixed\n");
    yield* git(checkout, "add", "login.ts");
    yield* git(checkout, "commit", "--quiet", "-m", "fix");
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop", checkout);
    yield* laptop.orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("command:branch"),
      threadId,
      branch: "fix/login",
    });
    yield* git(repo, "worktree", "remove", checkout);

    const { options } = yield* Effect.flatMap(laptop.handoff, (one) => one.options(threadId));
    expect(options).toMatchObject([{ label: "Box", reason: null }]);
    const { there } = yield* move(laptop, box);
    expect(there.thread.branch).toBe("fix/login");
    expect(yield* read(path.join(there.thread.worktreePath ?? "", "login.ts"))).toBe("fixed\n");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("sixty megabytes of work move, and back into the folder they left", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* box.linkTo(laptop);
    yield* asked(laptop, "project:shop");
    const capture = NodeCrypto.randomBytes(60 * 1024 * 1024);
    yield* fileSystem.writeFile(path.join(repo, "capture.bin"), capture);

    const { there, id } = yield* move(laptop, box);
    const arrived = yield* fileSystem.readFile(
      path.join(there.thread.worktreePath ?? "", "capture.bin"),
    );
    expect(Buffer.compare(arrived, capture)).toBe(0);
    const back = yield* move(box, laptop, id);
    expect(back.there.thread).toMatchObject({ worktreePath: null, branch: "main" });
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a Codex session goes along, and comes back with what was added", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* box.linkTo(laptop);
    yield* asked(laptop, "project:shop");
    const rollout = `sessions/2026/12/01/rollout-2026-12-01T00-00-00-codex:${threadId}.jsonl`;
    const line = (text: string) => `${JSON.stringify({ type: "response_item", text })}\n`;
    yield* write(path.join(laptop.codexHome, rollout), line("asked on the laptop"));

    const away = yield* move(laptop, box);
    expect(yield* read(path.join(box.codexHome, rollout))).toBe(line("asked on the laptop"));
    const { mode } = yield* fileSystem.stat(path.join(box.codexHome, rollout));
    expect(mode & 0o777).toBe(0o600);
    const nativeOf = ({ thread, providerThreads }: typeof away.there) =>
      providerThreads.find(({ id }) => id === thread.activeProviderThreadId)?.nativeThreadRef;
    expect(nativeOf(away.there)?.nativeId).toBe(`codex:${threadId}`);
    const prompt = yield* promptTo(box);
    expect(prompt).toContain("This thread moved from Laptop");
    expect(prompt).not.toContain("LAPTOP_QUESTION");

    const longer = line("asked on the laptop") + line("answered on the box");
    yield* write(path.join(box.codexHome, rollout), longer);
    const back = yield* move(box, laptop, away.id);
    expect(yield* read(path.join(laptop.codexHome, rollout))).toBe(longer);
    expect(nativeOf(back.there)?.nativeId).toBe(`codex:${threadId}`);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a machine without this route gets the stock move and its refusals", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* Effect.forEach(["shop", "api"], publish);
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const api = yield* clone("api", path.join(root, "laptop-api"));
    const there = yield* clone("shop", path.join(root, "box-shop"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo, { trackedFolders: [{ path: api, name: "api" }] })],
    });
    const box = yield* makeMachine("Box", root, {
      projects: [projectAt("project:there", there)],
      cargo: false,
    });
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    yield* write(path.join(repo, "notes.md"), "# findings\n");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "other", "trees/other");
    yield* write(path.join(api, "draft.ts"), "export {};\n");

    expect(yield* refusal(laptop, box)).toContain("api");
    yield* git(api, "clean", "--quiet", "--force");
    expect(yield* refusal(laptop, box)).toContain("trees/other is an embedded git repository");
    yield* git(repo, "worktree", "remove", "trees/other");
    const moved = yield* move(laptop, box);
    expect(moved.there.thread.projectId).toBe("project:there");
    const worktree = moved.there.thread.worktreePath ?? "";
    expect(yield* read(path.join(worktree, "notes.md"))).toBe("# findings\n");
    expect(yield* promptTo(box)).not.toContain("This thread moved from Laptop");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a link below full access gets the stock move", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box, "auto");
    yield* asked(laptop, "project:shop");
    yield* write(path.join(repo, ".env"), "SECRET=1\n");

    const handoff = yield* laptop.handoff;
    const refused = yield* Effect.flip(
      handoff.start({ threadId, environmentId: box.environmentId }),
    );
    expect(refused).toMatchObject({ reason: "project_required" });
    expect(yield* read(path.join(box.projects, "shop", "app.ts"))).toBe(null);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const makeUnpushed = Effect.gen(function* () {
  const path = yield* Path.Path;
  const world = yield* makeWorld;
  const { root, publish, clone } = world;
  yield* Effect.forEach(["shop", "api"], publish);
  const repo = yield* clone("shop", path.join(root, "laptop-shop"));
  const api = yield* clone("api", path.join(repo, "api"));
  yield* git(api, "commit", "--quiet", "--allow-empty", "-m", "unpushed api fix");
  yield* write(path.join(api, "draft.ts"), "export {};\n");
  yield* write(path.join(repo, "notes.md"), "# findings\n");
  const expectWork = Effect.fnUntraced(function* (box: Machine, worktree: string | null) {
    expect(yield* read(path.join(worktree ?? "", "notes.md"))).toBe("# findings\n");
    const apiTree = /The work from api is in (\S+)\./.exec(yield* promptTo(box))?.[1] ?? "";
    expect(yield* git(apiTree, "log", "-1", "--format=%s")).toBe("unpushed api fix");
    expect(yield* read(path.join(apiTree, "draft.ts"))).toBe("export {};\n");
    const trees = yield* git(path.join(box.projects, "shop", "api"), "worktree", "list");
    expect(trees.split("\n")).toHaveLength(2);
  });
  return { ...world, repo, api, projects: [projectAt("project:shop", repo)], expectWork };
});

it.live("a lost import reply still ends with one copy, even with the checkout gone", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { root, repo, projects, expectWork } = yield* makeUnpushed;
    const lostImportReplies = yield* Ref.make(2);
    const laptop = yield* makeMachine("Laptop", root, { projects, lostImportReplies });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const handoff = yield* laptop.handoff;
    yield* Effect.flip(handoff.start({ threadId, environmentId: box.environmentId }));
    const waiting = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(waiting.thread.handoff).toMatchObject({ state: "departing", confirmingImport: true });
    yield* fileSystem.remove(repo, { recursive: true });
    yield* laptop.restart;
    yield* Effect.flatMap(laptop.handoff, (restarted) => restarted.start_());
    const there = yield* expectOneCopy(laptop, box);
    yield* expectWork(box, there.thread.worktreePath);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const isHeld = ({ thread }: OrchestrationV2ThreadProjection) =>
  thread.handoff?.state === "departing" && thread.handoff.held === true;

const takenBack = Effect.fnUntraced(function* (
  there: Parameters<typeof makeMachine>[2] = {},
  goAway: (box: Machine) => Effect.Effect<unknown> = (box) => box.stop,
) {
  const { root, projects } = yield* makeUnpushed;
  const { holdTurn, started } = yield* heldTurns;
  const lostImportReplies = yield* Ref.make(2);
  const laptop = yield* makeMachine("Laptop", root, {
    projects,
    holdTurn,
    lostImportReplies,
    confirmEvery: "50 millis",
  });
  const box = yield* makeMachine("Box", root, there);
  yield* laptop.linkTo(box);
  yield* running(laptop, "project:shop", started);
  yield* send(laptop, "NEXT: then fix the logout", true);
  yield* refusal(laptop, box);
  const [copy] = yield* threadsOn(box);
  yield* goAway(box);
  yield* Effect.flatMap(laptop.handoff, (one) => one.start_());
  yield* until(laptop, threadId, isHeld);
  yield* send(laptop, "HERE: go on without it");
  yield* started;
  const left = yield* until(laptop, threadId, ({ runs }) =>
    runs.some(({ status }) => status === "queued"),
  );
  const archived = until(box, copy!.id, ({ thread }) => thread.archivedAt !== null);
  return { root, laptop, box, copy: copy!.id, left, archived };
});

it.live("a machine that goes away while a thread lands leaves the thread usable here", () =>
  Effect.gen(function* () {
    const { laptop, box, left, archived } = yield* takenBack();
    expect(left.thread.handoff).toBeUndefined();
    expect(left.messages.at(-1)?.text).toBe("NEXT: then fix the logout");
    const prompts = yield* promptTo(laptop);
    expect(prompts).toContain("HERE: go on without it");
    expect(prompts).not.toContain("Continue where you left off.");
    yield* box.restart;
    const there = yield* archived;
    expect(there.runs.filter(({ status }) => RUNNING.includes(status))).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a link that ends while a thread lands leaves the thread usable here", () =>
  Effect.gen(function* () {
    const { laptop, left } = yield* takenBack({}, ({ auth }) =>
      auth
        .listSessions()
        .pipe(
          Effect.flatMap(Effect.forEach(({ sessionId }) => auth.revokeSession(sessionId))),
          Effect.orDie,
        ),
    );
    expect(left.thread.handoff).toBeUndefined();
    expect(yield* promptTo(laptop)).toContain("HERE: go on without it");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a copy left on a silent machine ends too after the thread moved on", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, laptop, box, archived } = yield* takenBack();
    const desk = yield* makeMachine("Desk", root);
    yield* laptop.linkTo(desk);
    yield* move(laptop, desk);
    const record = yield* read(path.join(laptop.state, "moves.json")).pipe(
      Effect.repeat({ while: (text) => text?.includes('"before"') === true }),
    );
    expect(record).toContain(box.environmentId);
    yield* box.restart;
    yield* archived;
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live.each(["in plan mode", "deleted"] as const)(
  "a copy with a task at work ends, also when the thread here is %s",
  (state) =>
    Effect.gen(function* () {
      const { holdTurn, started } = yield* heldTurns;
      const { laptop, box, copy } = yield* takenBack({ holdTurn });
      yield* started;
      const { runs } = yield* until(box, copy, (there) =>
        there.runs.some(({ status }) => status === "running"),
      );
      yield* box.orchestrator.dispatch({
        type: "delegated_task.request",
        commandId: CommandId.make("command:delegate"),
        parentThreadId: copy,
        parentRunId: runs[0]!.id,
        parentNodeId: runs[0]!.rootNodeId!,
        task: "SUBAGENT_TASK: bisect the flake",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        completionWake: "always",
        createdBy: "agent",
        creationSource: "mcp",
      });
      yield* started;
      const command = { commandId: CommandId.make("command:meanwhile"), threadId };
      yield* laptop.orchestrator.dispatch(
        state === "deleted"
          ? { ...command, type: "thread.delete" }
          : { ...command, type: "thread.interaction-mode.set", interactionMode: "plan" },
      );
      yield* box.restart;
      yield* until(
        box,
        copy,
        (there) =>
          there.thread.archivedAt !== null &&
          [...there.runs, ...there.subagents].every(({ status }) => status === "interrupted"),
      );
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const takeBack = Effect.fnUntraced(function* (machine: Machine) {
  const { thread } = yield* machine.orchestrator.getThreadProjection(threadId);
  if (thread.handoff?.state !== "departing") return yield* Effect.die("the move did not start");
  yield* machine.orchestrator.dispatch({
    type: "thread.handoff.update",
    commandId: CommandId.make("command:hold"),
    threadId,
    expected: "departing",
    handoff: { ...thread.handoff, held: true },
  });
  yield* send(machine, "HERE: go on without it");
  yield* idle(machine, threadId);
});

it.live("a move that was given up does not end the one after it", () =>
  Effect.gen(function* () {
    const { root, projects } = yield* makeUnpushed;
    const imports = yield* Ref.make(0);
    const sent = yield* Deferred.make<void>();
    const answered = yield* Deferred.make<void>();
    const over = yield* Deferred.make<void>();
    const laptop = yield* makeMachine("Laptop", root, {
      projects,
      onImport: Effect.gen(function* () {
        const isFirst = (yield* Ref.getAndUpdate(imports, (count) => count + 1)) === 0;
        yield* Deferred.succeed(isFirst ? sent : answered, undefined);
        yield* Deferred.await(isFirst ? answered : over);
      }),
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const handoff = yield* laptop.handoff;
    const first = yield* Effect.flip(
      handoff.start({ threadId, environmentId: box.environmentId }),
    ).pipe(Effect.ensuring(Deferred.succeed(over, undefined)), Effect.forkChild);
    yield* Deferred.await(sent);
    yield* takeBack(laptop);

    const { there, id } = yield* move(laptop, box);
    expect((yield* Fiber.join(first)).message).toBe("This move was given up in the meantime.");
    expect(there.messages.map(({ text }) => text)).toContain("HERE: go on without it");
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.thread.handoff).toMatchObject({ state: "departed", threadId: id });
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("pictures of earlier messages come along, the newest first", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");
    for (const name of ["1", "2"]) {
      const id = `thread-login-11111111-1111-4111-8111-${name.padStart(12, "0")}`;
      const picture = path.join(laptop.state, "attachments", `${id}.png`);
      yield* write(picture, name);
      yield* fileSystem.truncate(picture, 60 * 1024 * 1024);
      yield* send(laptop, `LOOK ${name}`, false, threadId, [name]);
      yield* idle(laptop, threadId);
    }

    const { there } = yield* move(laptop, box);
    const [older, newer] = there.messages.filter(({ text }) => text.startsWith("LOOK"));
    expect(older).toMatchObject({
      text: "LOOK 1\n\n(Attached on the other machine: 1.png)",
      attachments: [],
    });
    expect(newer).toMatchObject({ text: "LOOK 2", attachments: [{ name: "2.png" }] });
    const shown = there.turnItems.find(
      (item) => item.type === "user_message" && item.messageId === newer?.id,
    );
    expect(shown).toMatchObject({ text: "LOOK 2", attachments: newer!.attachments });
    const picture = path.join(box.state, "attachments", `${newer!.attachments[0]!.id}.png`);
    expect((yield* fileSystem.readFile(picture))[0]).toBe("2".charCodeAt(0));
    const note = yield* promptTo(box);
    expect(note).toContain(`${picture} (2.png of "LOOK 2")`);
    expect(note).toContain("Stayed on Laptop: 1 file attached to older messages.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move goes on when the app that started it disconnects", () =>
  Effect.gen(function* () {
    const { root, projects, expectWork } = yield* makeUnpushed;
    const reached = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    const laptop = yield* makeMachine("Laptop", root, {
      projects,
      onRequest: ({ method }) =>
        method === "PUT"
          ? Deferred.succeed(reached, undefined).pipe(Effect.andThen(Deferred.await(resume)))
          : Effect.void,
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const handoff = yield* laptop.handoff;
    const client = yield* Effect.forkChild(
      handoff.start({ threadId, environmentId: box.environmentId }),
    );
    yield* Deferred.await(reached);
    yield* Fiber.interrupt(client);
    yield* Deferred.succeed(resume, undefined);
    const there = yield* expectOneCopy(laptop, box);
    yield* expectWork(box, there.thread.worktreePath);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("the target restarting between upload and import loses nothing", () =>
  Effect.gen(function* () {
    const { root, projects, expectWork } = yield* makeUnpushed;
    const reached = yield* Deferred.make<void>();
    const resume = yield* Deferred.make<void>();
    const laptop = yield* makeMachine("Laptop", root, {
      projects,
      onImport: Deferred.succeed(reached, undefined).pipe(Effect.andThen(Deferred.await(resume))),
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const moving = yield* Effect.forkChild(move(laptop, box));
    yield* Deferred.await(reached);
    yield* box.restart;
    yield* Deferred.succeed(resume, undefined);
    yield* Fiber.join(moving);
    const there = yield* expectOneCopy(laptop, box);
    yield* expectWork(box, there.thread.worktreePath);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const restartedBeforeTheImport = Effect.fnUntraced(function* (
  meanwhile: (laptop: Machine, box: Machine) => Effect.Effect<unknown>,
) {
  const world = yield* makeUnpushed;
  const { root, projects, repo } = world;
  const reached = yield* Deferred.make<void>();
  const stuck = yield* Ref.make(true);
  const laptop = yield* makeMachine("Laptop", root, {
    projects,
    onImport: Effect.gen(function* () {
      if (!(yield* Ref.get(stuck))) return;
      yield* Deferred.succeed(reached, undefined);
      return yield* Effect.never;
    }),
  });
  const box = yield* makeMachine("Box", root);
  yield* laptop.linkTo(box);
  yield* asked(laptop, "project:shop");
  yield* git(repo, "checkout", "--quiet", "-b", MOVED_BRANCH);
  yield* git(repo, "commit", "--quiet", "--allow-empty", "-m", "first bad commit");
  yield* git(repo, "checkout", "--quiet", "main");
  const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
  yield* laptop.sink.write({
    events: [
      {
        id: EventId.make("event:subagent:branch"),
        type: "thread.metadata-updated",
        threadId,
        providerInstanceId: thread.providerInstanceId,
        occurredAt: thread.updatedAt,
        payload: { ...thread, movedSubagentBranches: [MOVED_BRANCH] },
      },
    ],
  });
  const handoff = yield* laptop.handoff;
  yield* Effect.forkChild(handoff.start({ threadId, environmentId: box.environmentId }));
  yield* Deferred.await(reached);
  yield* meanwhile(laptop, box);
  yield* Ref.set(stuck, false);
  yield* laptop.restart;
  yield* Effect.flatMap(laptop.handoff, (restarted) => restarted.start_());
  return { ...world, laptop, box };
});

it.live("a restart before the import does not lose the branches of subagents", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { laptop, box, expectWork } = yield* restartedBeforeTheImport(() => Effect.void);
    const there = yield* expectOneCopy(laptop, box);
    yield* expectWork(box, there.thread.worktreePath);
    expect(
      yield* git(path.join(box.projects, "shop"), "log", "-1", "--format=%s", MOVED_BRANCH),
    ).toBe("first bad commit");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live.each([
  ["lost the files", "The files sent with this move are no longer here. Move the thread again."],
  ["was linked anew", "The files of this move were sent over another link. Move the thread again."],
] as const)(
  "a thread that did not land goes on here when the other machine %s",
  ([change, reason]) =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const { laptop, box } = yield* restartedBeforeTheImport((from, to) =>
        change === "was linked anew"
          ? from.linkTo(to).pipe(Effect.orDie)
          : fileSystem.remove(`${to.state}/moves`, { recursive: true }).pipe(Effect.orDie),
      );
      const left = yield* until(
        laptop,
        threadId,
        ({ thread }) => thread.handoff?.state === "failed",
      );
      expect(left.thread.handoff).toMatchObject({ lastError: reason });
      expect(yield* threadsOn(box)).toEqual([]);
      yield* send(laptop, "HERE: go on without it");
      yield* idle(laptop, threadId);
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move that was given up does not send its upload again over the next one", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const imports = yield* Ref.make(0);
    const sent = yield* Deferred.make<void>();
    const confirming = yield* Deferred.make<void>();
    const answered = yield* Deferred.make<void>();
    const over = yield* Deferred.make<void>();
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      onImport: Effect.gen(function* () {
        const count = yield* Ref.getAndUpdate(imports, (before) => before + 1);
        yield* Deferred.succeed([sent, confirming, answered][count] ?? over, undefined);
        yield* count === 0 ? Effect.never : Deferred.await(count === 1 ? answered : over);
      }),
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const handoff = yield* laptop.handoff;
    yield* Effect.forkChild(handoff.start({ threadId, environmentId: box.environmentId }));
    yield* Deferred.await(sent);
    yield* fileSystem.remove(`${box.state}/attachments`, { recursive: true });
    yield* fileSystem.makeDirectory(`${box.state}/attachments`);
    yield* laptop.restart;
    const restarted = yield* laptop.handoff;
    yield* restarted
      .settle(threadId)
      .pipe(Effect.ensuring(Deferred.succeed(over, undefined)), Effect.forkChild);
    yield* Deferred.await(confirming);
    yield* takeBack(laptop);

    const { there, id } = yield* move(laptop, box);
    expect(there.messages.map(({ text }) => text)).toContain("HERE: go on without it");
    const left = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(left.thread.handoff).toMatchObject({ state: "departed", threadId: id });
    expect(yield* threadsOn(box)).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a move can be taken back after its upload was sent again", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* publish("shop");
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const imports = yield* Ref.make(0);
    const uploads = yield* Ref.make(0);
    const sent = yield* Deferred.make<void>();
    const sentAgain = yield* Deferred.make<void>();
    const answered = yield* Deferred.make<void>();
    const landing = yield* Deferred.make<void>();
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [projectAt("project:shop", repo)],
      confirmEvery: "50 millis",
      onImport: Effect.gen(function* () {
        const count = yield* Ref.updateAndGet(imports, (before) => before + 1);
        if (count === 2) return;
        yield* Deferred.succeed(count === 1 ? sent : landing, undefined);
        return yield* Effect.never;
      }),
      onRequest: ({ method, url }) =>
        Effect.gen(function* () {
          if (method !== "POST" || !url.includes("attachment")) return;
          if ((yield* Ref.updateAndGet(uploads, (before) => before + 1)) !== 2) return;
          yield* Deferred.succeed(sentAgain, undefined);
          yield* Deferred.await(answered);
        }),
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    const handoff = yield* laptop.handoff;
    yield* Effect.forkChild(handoff.start({ threadId, environmentId: box.environmentId }));
    yield* Deferred.await(sent);
    yield* fileSystem.remove(`${box.state}/attachments`, { recursive: true });
    yield* fileSystem.makeDirectory(`${box.state}/attachments`);
    yield* laptop.restart;
    yield* Effect.flatMap(laptop.handoff, (restarted) => restarted.start_());

    yield* Deferred.await(sentAgain);
    yield* box.stop;
    yield* until(laptop, threadId, isHeld);
    yield* box.restart;
    yield* Deferred.succeed(answered, undefined);
    yield* Deferred.await(landing);
    yield* box.stop;
    yield* until(laptop, threadId, isHeld);
    yield* send(laptop, "HERE: go on without it");
    const { thread } = yield* idle(laptop, threadId);
    expect(thread.handoff).toBeUndefined();
    expect(yield* promptTo(laptop)).toContain("HERE: go on without it");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live.each(["before", "after"] as const)(
  "the source restarting %s it asked for the import still ends with one copy",
  (moment) =>
    Effect.gen(function* () {
      const { root, projects, expectWork } = yield* makeUnpushed;
      const reached = yield* Deferred.make<void>();
      const stuck = yield* Ref.make(true);
      const hang = Effect.gen(function* () {
        if (!(yield* Ref.get(stuck))) return;
        yield* Deferred.succeed(reached, undefined);
        return yield* Effect.never;
      });
      const laptop = yield* makeMachine("Laptop", root, {
        projects,
        ...(moment === "after"
          ? { onImport: hang }
          : { onRequest: ({ method }) => (method === "PUT" ? hang : Effect.void) }),
      });
      const box = yield* makeMachine("Box", root);
      yield* laptop.linkTo(box);
      yield* asked(laptop, "project:shop");

      const handoff = yield* laptop.handoff;
      yield* Effect.forkChild(handoff.start({ threadId, environmentId: box.environmentId }));
      yield* Deferred.await(reached);
      const { thread } = yield* laptop.orchestrator.getThreadProjection(threadId);
      expect(thread.handoff).toMatchObject({ state: "departing" });
      expect("confirmingImport" in thread.handoff!).toBe(moment === "after");
      yield* Ref.set(stuck, false);
      yield* laptop.restart;
      yield* Effect.flatMap(laptop.handoff, (restarted) => restarted.start_());
      const there = yield* expectOneCopy(laptop, box);
      yield* expectWork(box, there.thread.worktreePath);
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
