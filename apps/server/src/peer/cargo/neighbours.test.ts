import { expect, it } from "@effect/vitest";
import { CommandId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  asked,
  git,
  layerTestHost,
  type Machine,
  makeMachine,
  makeWorld,
  move,
  noteOn,
  projectAt,
  read,
  threadId,
  treeOf,
  write,
} from "./Cargo.testkit.ts";

const closed = () => Effect.succeed(false);

const visiting = Effect.gen(function* () {
  const path = yield* Path.Path;
  const { root, publish, clone } = yield* makeWorld;
  yield* Effect.forEach(["shop", "api"], publish);
  const repo = yield* clone("shop", path.join(root, "laptop-shop"));
  const api = yield* clone("api", path.join(repo, "api"));
  yield* git(api, "checkout", "--quiet", "-b", "fix/api");
  yield* git(api, "commit", "--quiet", "--allow-empty", "-m", "unpushed");
  yield* write(path.join(api, "draft.ts"), "half\n");
  yield* write(path.join(api, ".env"), "TOKEN=1\n");
  const laptop = yield* makeMachine("Laptop", root, {
    projects: [projectAt("project:shop", repo, { title: "Shop" })],
  });
  const box = yield* makeMachine("Box", root);
  yield* laptop.linkTo(box);
  yield* box.linkTo(laptop);
  yield* Effect.flatMap(box.handoff, (one) => one.start_());
  yield* asked(laptop, "project:shop");
  const { id } = yield* move(laptop, box);
  const folder = treeOf(yield* noteOn(box), "api");
  return { path, root, laptop, box, id, folder, clone: path.join(box.projects, "shop", "api") };
});

const left = Effect.fnUntraced(function* (box: Machine, id: ThreadId) {
  const path = yield* Path.Path;
  yield* read(path.join(box.state, "moves.json")).pipe(
    Effect.repeat({ while: (text) => text?.includes(id) === true }),
  );
});

it.live("a folder of a moved thread is removed once the thread took its work along", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, laptop, box, id, folder, clone } = yield* visiting;
    yield* Effect.flatMap(laptop.handoff, (one) => one.start_());
    yield* left(laptop, threadId);
    expect(yield* box.neighbours.used).toEqual([folder]);
    expect(yield* box.neighbours.sweep(closed, closed)).toEqual([]);
    yield* write(path.join(folder, "more.ts"), "box\n");
    yield* write(path.join(folder, ".env"), "TOKEN=2\n");

    yield* move(box, laptop, id);
    yield* left(box, id);
    const reason = "Its thread continues on another machine";
    expect(yield* box.neighbours.sweep(closed, closed)).toMatchObject([
      { outcome: "removed", path: folder, reason },
    ]);
    expect(yield* fileSystem.exists(folder)).toBe(false);
    expect(yield* git(clone, "worktree", "list")).not.toContain("moved-");
    expect(yield* git(clone, "log", "-1", "--format=%s", "fix/api")).toBe("unpushed");
    yield* git(clone, "checkout", "--quiet", "fix/api");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder with anything that was not sent on stays", () =>
  Effect.gen(function* () {
    const { path, laptop, box, id, folder } = yield* visiting;
    yield* move(box, laptop, id);
    yield* left(box, id);
    yield* write(path.join(folder, ".env"), "TOKEN=3\n");
    expect(yield* box.neighbours.sweep(closed, closed)).toEqual([]);
    yield* write(path.join(folder, ".env"), "TOKEN=1\n");
    yield* write(path.join(folder, "draft.ts"), "done\n");
    expect(yield* box.neighbours.sweep(closed, closed)).toEqual([]);
    yield* write(path.join(folder, "draft.ts"), "half\n");
    const open = () => Effect.succeed(true);
    expect(yield* box.neighbours.sweep(open, closed)).toEqual([]);
    expect(yield* box.neighbours.sweep(closed, open)).toEqual([]);
    expect(yield* box.neighbours.sweep(closed, closed)).toMatchObject([{ path: folder }]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder whose env file the other machine did not take stays", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, root, laptop, box, id, folder } = yield* visiting;
    yield* write(path.join(folder, ".env"), "TOKEN=2\n");
    yield* write(path.join(root, "laptop-shop", "api", ".env"), "TOKEN=9\n");
    yield* move(box, laptop, id);
    yield* left(box, id);
    expect(yield* noteOn(laptop)).toContain("Kept as they are here, although Box has other");
    expect(yield* box.neighbours.sweep(closed, closed)).toEqual([]);
    expect(yield* read(path.join(folder, ".env"))).toBe("TOKEN=2\n");
    yield* fileSystem.remove(path.join(folder, ".env"));
    expect(yield* box.neighbours.sweep(closed, closed)).toMatchObject([{ path: folder }]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("a folder of a deleted thread waits until its work is on a remote", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const { path, box, id, folder } = yield* visiting;
    yield* box.orchestrator.dispatch({
      type: "thread.delete",
      commandId: CommandId.make("command:delete"),
      threadId: id,
    });
    expect(yield* box.neighbours.used).toEqual([]);
    expect(yield* box.neighbours.sweep(closed, closed)).toEqual([]);
    yield* fileSystem.remove(path.join(folder, "draft.ts"));
    yield* fileSystem.remove(path.join(folder, ".env"));
    expect(yield* box.neighbours.sweep(closed, closed)).toEqual([]);
    yield* git(folder, "push", "--quiet", "origin", "fix/api");
    expect(yield* box.neighbours.sweep(closed, closed)).toMatchObject([
      { path: folder, reason: "Its thread was deleted" },
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
