import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { walk } from "./Cargo.ts";
import { layerTestHost, read, write } from "./Cargo.testkit.ts";
import * as Transcript from "./Transcript.ts";

const session = "0f3a6c1e-6b7f-4c55-9f0e-1d2c3b4a5f60";
const said = (...texts: ReadonlyArray<string>) =>
  texts.map((text) => `${JSON.stringify({ type: "user", text })}\n`).join("");
const cost = (total: number) => `${JSON.stringify({ type: "cost-state", total })}\n`;

const makeHomes = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fileSystem.realPath(
    yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-peer-cargo-" }),
  );
  const cwd = path.join(root, "my.shop");
  yield* fileSystem.makeDirectory(cwd);
  return {
    path,
    fileSystem,
    cwd,
    here: path.join(root, "here"),
    there: path.join(root, "there"),
    folder: cwd.replace(/[^a-zA-Z0-9]/g, "-"),
  };
});

it.effect("a Claude session is found by its id and placed for the folder it continues in", () =>
  Effect.gen(function* () {
    const { path, fileSystem, cwd, here, there, folder } = yield* makeHomes;
    const old = path.join(here, "projects", "-old", `${session}.jsonl`);
    yield* write(old, said("one"));
    yield* fileSystem.utimes(old, 1, 1);
    const current = path.join(here, "projects", "-current");
    yield* write(path.join(current, `${session}.jsonl`), said("one", "two"));
    yield* write(path.join(current, session, "subagents", "agent-a.jsonl"), said("task"));
    yield* write(path.join(current, "another.jsonl"), said("not this one"));

    const found = yield* Transcript.collect(`claude:home:${here}`, session);
    expect(found?.cwd).toBe(current);
    expect(found?.paths.toSorted()).toEqual(
      [`${session}.jsonl`, `${session}/subagents`, `${session}/subagents/agent-a.jsonl`].toSorted(),
    );
    expect(yield* Transcript.place(`claude:home:${there}`, session, cwd, current)).toBe(true);
    const placed = path.join(there, "projects", folder, `${session}.jsonl`);
    expect(yield* read(placed)).toBe(said("one", "two"));
    expect((yield* fileSystem.stat(placed)).mode & 0o777).toBe(0o600);
    expect(yield* Transcript.collect("antigravity:home:/x", session)).toBe(null);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.effect.each([
  ["shorter", said("one") + cost(1), said("one", "two") + cost(2), true, "arrived"],
  ["longer", said("one", "two", "three"), said("one", "two"), true, "present"],
  ["different", said("one", "mine"), said("one", "theirs"), false, "present"],
] as const)(
  "a %s copy that is already there never loses messages",
  ([, present, arrived, usable, kept]) =>
    Effect.gen(function* () {
      const { path, cwd, here, there, folder } = yield* makeHomes;
      const placed = path.join(there, "projects", folder, `${session}.jsonl`);
      yield* write(placed, present);
      yield* write(path.join(here, `${session}.jsonl`), arrived);
      expect(yield* Transcript.place(`claude:home:${there}`, session, cwd, here)).toBe(usable);
      expect(yield* read(placed)).toBe(kept === "present" ? present : arrived);
      expect(yield* walk(path.join(there, "projects", folder))).toEqual([`${session}.jsonl`]);
    }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.effect("a Codex session brings the rollouts its history continues", () =>
  Effect.gen(function* () {
    const { path, cwd, here, there } = yield* makeHomes;
    const parent = "11111111-aaaa-bbbb-cccc-000000000001";
    const rollout = (day: string, id: string) =>
      `sessions/2026/12/${day}/rollout-2026-12-${day}T00-00-00-${id}.jsonl`;
    const meta = (payload: object) => `${JSON.stringify({ type: "session_meta", payload })}\n`;
    yield* write(path.join(here, rollout("01", parent)), meta({ id: parent }));
    yield* write(
      path.join(here, rollout("02", session)),
      meta({ id: session, history_base: { thread_id: parent, end_ordinal: 4 } }),
    );
    yield* write(path.join(here, rollout("03", "unrelated")), meta({ id: "unrelated" }));

    const found = yield* Transcript.collect(`codex:home:${here}`, session);
    expect(found?.paths.map((entry) => `sessions/${entry}`)).toEqual([
      rollout("02", session),
      rollout("01", parent),
    ]);
    const arrived = path.join(there, "arrived");
    yield* write(path.join(arrived, "2026/12/02/rollout-x.jsonl"), meta({ id: session }));
    expect(yield* Transcript.place(`codex:home:${there}`, session, cwd, arrived)).toBe(true);
    expect(yield* read(path.join(there, "sessions/2026/12/02/rollout-x.jsonl"))).toBe(
      meta({ id: session }),
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
