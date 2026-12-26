import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  asked,
  createThread,
  git,
  idle,
  layerTestHost,
  makeMachine,
  makeWorld,
  move,
  noteOn,
  projectAt,
  read,
  refusal,
  send,
  threadId,
  treeOf,
  write,
} from "./Cargo.testkit.ts";

const makeShop = Effect.gen(function* () {
  const path = yield* Path.Path;
  const world = yield* makeWorld;
  yield* world.publish("shop");
  const repo = yield* world.clone("shop", path.join(world.root, "laptop-shop"));
  const laptop = yield* makeMachine("Laptop", world.root, {
    projects: [projectAt("project:shop", repo, { title: "Shop" })],
  });
  const box = yield* makeMachine("Box", world.root);
  yield* laptop.linkTo(box);
  return { ...world, path, repo, laptop, box };
});

const makeScratch = Effect.gen(function* () {
  const path = yield* Path.Path;
  const world = yield* makeWorld;
  const scratch = path.join(world.root, "laptop", "t3", "scratch");
  const laptop = yield* makeMachine("Laptop", world.root, {
    projects: [projectAt("project:none", scratch, { title: "No project" })],
  });
  const box = yield* makeMachine("Box", world.root);
  yield* laptop.linkTo(box);
  return { ...world, path, folder: path.join(scratch, "2026-12-01-tool"), laptop, box };
});

it.live("a worktree the thread worked in goes along, others are named", () =>
  Effect.gen(function* () {
    const { path, root, repo, laptop, box } = yield* makeShop;
    const trees = path.join(root, "worktrees", "shop");
    const own = path.join(trees, "fix-login");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "fix/login", own);
    yield* git(own, "commit", "--quiet", "--allow-empty", "-m", "unpushed fix");
    yield* write(path.join(own, "draft.ts"), "half\n");
    yield* write(path.join(own, ".env"), "TOKEN=1\n");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "fix/other", `${own}-of-another`);
    yield* git(repo, "worktree", "add", "--quiet", "-b", "fix/logout", ".trees/logout");
    yield* write(path.join(repo, ".trees", "logout", "draft.ts"), "half\n");
    yield* write(path.join(repo, ".git", "info", "exclude"), ".trees/\n");
    const other = path.join(trees, "thread-of-its-own");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "fix/elsewhere", other);
    yield* write(path.join(other, "draft.ts"), "half\n");
    yield* asked(laptop, "project:shop", other, ThreadId.make("thread:other"));
    yield* createThread(laptop, "project:shop");
    yield* send(laptop, `Go on in ${own}. The logout fix is in .trees/logout, not in ${other}.`);
    yield* idle(laptop, threadId);

    yield* move(laptop, box);
    const note = yield* noteOn(box);
    const landed = treeOf(note, "fix-login");
    expect(note).toContain(`The work from fix-login is in ${landed} on fix/login.`);
    expect(yield* git(landed, "log", "-1", "--format=%s")).toBe("unpushed fix");
    expect(yield* git(landed, "status", "--porcelain")).toBe("?? draft.ts");
    expect(yield* read(path.join(landed, ".env"))).toBe("TOKEN=1\n");
    expect(yield* read(path.join(treeOf(note, "logout"), "draft.ts"))).toBe("half\n");
    expect(note).toContain("Stayed on Laptop: worktrees fix-login-of-another");
    expect(note).not.toContain("thread-of-its-own");
    const shop = path.join(box.projects, "shop");
    expect((yield* git(shop, "worktree", "list")).split("\n")).toHaveLength(4);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("what a repository has besides the thread's branch is named", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, root, repo, laptop, box } = yield* makeShop;
    yield* asked(laptop, "project:shop");
    yield* git(repo, "checkout", "--quiet", "-b", "fix/logout");
    yield* git(repo, "commit", "--quiet", "--allow-empty", "-m", "unpushed logout fix");
    yield* git(repo, "checkout", "--quiet", "main");
    yield* write(path.join(repo, "app.ts"), "stashed\n");
    yield* git(repo, "stash", "push", "--quiet");
    yield* write(path.join(repo, ".gitignore"), ".env\n/data/\nlocal.properties\nnode_modules/\n");
    yield* write(path.join(repo, "data", "labels.csv"), "a,b\n");
    yield* write(path.join(repo, "local.properties"), "sdk=1\n");
    yield* write(path.join(repo, "node_modules", "left", "index.js"), "\n");
    yield* write(path.join(root, "shared.env"), "SECRET=1\n");
    yield* fileSystem.symlink(path.join(root, "shared.env"), path.join(repo, ".env"));

    const { there } = yield* move(laptop, box);
    expect(yield* noteOn(box)).toContain(
      "Stayed on Laptop: unpushed commits on fix/logout; 1 stashed change; ignored files: data/, local.properties.",
    );
    const env = path.join(there.thread.worktreePath ?? "", ".env");
    expect(yield* read(env)).toBe("SECRET=1\n");
    expect((yield* fileSystem.lstat(env)).type).toBe("File");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live(
  "a folder that is not committed yet brings its env file and names what else is ignored",
  () =>
    Effect.gen(function* () {
      const { path, repo, laptop, box } = yield* makeShop;
      yield* write(path.join(repo, ".git", "info", "exclude"), "*.db\nnode_modules/\n");
      yield* write(path.join(repo, "admin", "main.ts"), "export {};\n");
      yield* write(path.join(repo, "admin", ".env"), "TOKEN=1\n");
      yield* write(path.join(repo, "admin", "local.db"), "rows\n");
      yield* write(path.join(repo, "admin", "node_modules", "left", "index.js"), "\n");
      yield* write(path.join(repo, ".venv", ".gitignore"), "*\n");
      yield* write(path.join(repo, ".venv", "bin", "python"), "\n");
      yield* write(path.join(repo, "deploy", ".env"), "KEY=1\n");
      yield* asked(laptop, "project:shop");

      const { there } = yield* move(laptop, box);
      const landed = there.thread.worktreePath ?? "";
      expect(yield* read(path.join(landed, "admin", "main.ts"))).toBe("export {};\n");
      expect(yield* read(path.join(landed, "admin", ".env"))).toBe("TOKEN=1\n");
      expect(yield* read(path.join(landed, "deploy", ".env"))).toBe("KEY=1\n");
      expect(yield* noteOn(box)).toContain("Stayed on Laptop: ignored files: admin/local.db.");
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("every tracked folder either moves or is named with its reason", () =>
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const { root, publish, clone } = yield* makeWorld;
    yield* Effect.forEach(["shop", "web", "api"], publish);
    const repo = yield* clone("shop", path.join(root, "laptop-shop"));
    const second = path.join(root, "shop-next");
    yield* git(repo, "worktree", "add", "--quiet", "-b", "next", second);
    yield* write(path.join(second, "draft.ts"), "half\n");
    const web = yield* clone("web", path.join(root, "web"));
    yield* git(web, "checkout", "--quiet", "-b", "feature/x");
    yield* git(web, "push", "--quiet", "-u", "origin", "feature/x");
    const api = yield* clone("api", path.join(root, "api"));
    const pointer = `version https://git-lfs.github.com/spec/v1\noid sha256:${"4d7a2146".repeat(8)}\nsize 12345\n`;
    yield* write(path.join(api, ".gitattributes"), "*.bin filter=lfs diff=lfs merge=lfs -text\n");
    yield* write(path.join(api, "model.bin"), pointer);
    yield* git(api, "-c", "filter.lfs.clean=cat", "-c", "filter.lfs.required=false", "add", ".");
    yield* git(api, "commit", "--quiet", "-m", "model");
    yield* git(api, "push", "--quiet", "--no-verify");
    yield* write(path.join(api, "draft.ts"), "half\n");
    const fresh = path.join(root, "fresh-lib");
    yield* write(path.join(fresh, "lib.ts"), "export {};\n");
    yield* git(fresh, "init", "--quiet");
    yield* write(path.join(root, "notes", "plan.md"), "# plan\n");
    const tracked = [second, web, api, fresh, path.join(root, "notes")];
    const laptop = yield* makeMachine("Laptop", root, {
      projects: [
        projectAt("project:shop", repo, {
          title: "Shop",
          trackedFolders: tracked.map((folder) => ({ path: folder, name: path.basename(folder) })),
        }),
      ],
    });
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    yield* asked(laptop, "project:shop");

    yield* move(laptop, box);
    const note = yield* noteOn(box);
    expect(yield* read(path.join(treeOf(note, "shop-next"), "draft.ts"))).toBe("half\n");
    expect(note).toContain("Its Git LFS files are still pointers");
    expect(note).toContain("web (nothing unsent, on feature/x)");
    expect(note).toContain("fresh-lib (a repository without commits)");
    expect(note).toContain("notes (not a repository)");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a rebase or merge in progress is finished first, and the thread runs on", () =>
  Effect.gen(function* () {
    const { path, repo, laptop, box } = yield* makeShop;
    yield* asked(laptop, "project:shop");
    yield* git(repo, "checkout", "--quiet", "-b", "side");
    yield* write(path.join(repo, "side.ts"), "side\n");
    yield* git(repo, "add", ".");
    yield* git(repo, "commit", "--quiet", "-m", "side work");
    yield* git(repo, "checkout", "--quiet", "main");
    yield* git(repo, "commit", "--quiet", "--allow-empty", "-m", "main work");
    yield* git(repo, "merge", "--quiet", "--no-commit", "--no-ff", "side");
    expect(yield* refusal(laptop, box)).toBe(
      `Finish or abort the merge in ${repo}, then move again.`,
    );
    yield* git(repo, "commit", "--quiet", "-m", "merged");
    const editing = "sequence.editor=sed -i 's/^pick/edit/'";
    yield* git(repo, "-c", editing, "rebase", "--quiet", "-i", "--force-rebase", "HEAD~1").pipe(
      Effect.catchDefect(() => Effect.succeed("")),
    );
    expect(yield* refusal(laptop, box)).toContain("Finish or abort the rebase");
    const { thread, runs } = yield* laptop.orchestrator.getThreadProjection(threadId);
    expect(thread.handoff).toBeUndefined();
    expect(runs.map(({ status }) => status)).toEqual(["completed"]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("work far over the limit is refused before anything is packed", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, repo, laptop, box } = yield* makeShop;
    yield* asked(laptop, "project:shop");
    yield* fileSystem.writeFileString(path.join(repo, "data.bin"), "");
    yield* fileSystem.truncate(path.join(repo, "data.bin"), 30 * 1024 ** 3);
    expect(yield* refusal(laptop, box)).toContain("The thread's files take 30.0 GiB");
    expect(yield* fileSystem.exists(box.projects)).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a No project folder keeps every file its history tracks", () =>
  Effect.gen(function* () {
    const { path, folder, laptop, box } = yield* makeScratch;
    yield* write(path.join(folder, "main.py"), "print(1)\n");
    yield* write(path.join(folder, ".gitignore"), "dist/\n*.csv\nnode_modules/\n");
    yield* write(path.join(folder, "dist", "keep.js"), "keep\n");
    yield* write(path.join(folder, "node_modules", "patched", "index.js"), "patched\n");
    yield* git(folder, "init", "--quiet");
    yield* git(folder, "add", "--all");
    yield* git(folder, "add", "--force", "dist/keep.js", "node_modules/patched/index.js");
    yield* git(folder, "commit", "--quiet", "-m", "first try");
    yield* write(path.join(folder, "dist", "keep.js"), "keep, edited since\n");
    yield* write(path.join(folder, "results.csv"), "a,b\n");
    yield* asked(laptop, "project:none", folder);

    const { there } = yield* move(laptop, box);
    const landed = there.thread.worktreePath ?? "";
    expect(yield* git(landed, "status", "--porcelain")).toBe("M dist/keep.js");
    expect(yield* read(path.join(landed, "dist", "keep.js"))).toBe("keep, edited since\n");
    expect(yield* noteOn(box)).toContain("Stayed on Laptop: results.csv.");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a No project folder moves past what cannot be read, and submodules stay submodules", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, publish, folder, laptop, box } = yield* makeScratch;
    const url = yield* publish("lib");
    yield* write(path.join(folder, "main.py"), "print(1)\n");
    yield* git(folder, "init", "--quiet");
    const local = ["-c", "protocol.file.allow=always"];
    yield* git(folder, ...local, "submodule", "--quiet", "add", url, "lib");
    yield* git(folder, "add", "--all");
    yield* git(folder, "commit", "--quiet", "-m", "first try");
    yield* write(path.join(folder, "db", "rows"), "rows\n");
    yield* write(path.join(folder, "secret.key"), "key\n");
    yield* write(path.join(folder, ".ssh", "id_ed25519"), "key\n");
    yield* asked(laptop, "project:none", folder);
    yield* fileSystem.chmod(path.join(folder, "db"), 0o000);
    yield* fileSystem.chmod(path.join(folder, "secret.key"), 0o000);
    const churn = Effect.gen(function* () {
      yield* fileSystem.writeFileString(path.join(folder, "cache.tmp"), "x");
      yield* fileSystem.remove(path.join(folder, "cache.tmp"));
    }).pipe(Effect.ignore, Effect.forever);
    yield* Effect.forkScoped(churn);

    const { there } = yield* move(laptop, box);
    yield* fileSystem.chmod(path.join(folder, "db"), 0o755);
    const landed = there.thread.worktreePath ?? "";
    expect(yield* git(path.join(landed, "lib"), "log", "-1", "--format=%s")).toBe("start");
    const stayed = /Stayed on Laptop: (.+)\./.exec(yield* noteOn(box))?.[1]?.split("; ") ?? [];
    expect(stayed.toSorted()).toEqual([".ssh/", "db/", "secret.key"]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
