import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Tar from "tar";

import * as Cargo from "./Cargo.ts";
import { layerTestHost, makeMachine, makeWorld, read, write } from "./Cargo.testkit.ts";

const entry = (options: ConstructorParameters<typeof Tar.Header>[0]) => {
  const header = new Tar.Header({
    type: "File",
    mode: 0o644,
    uid: 0,
    gid: 0,
    size: 0,
    ...options,
  });
  header.encode();
  return header.block ?? Buffer.alloc(512);
};
const END = Buffer.alloc(1024);

it.effect.each([
  ["a parent folder", { path: "bundle/../../escaped" }],
  ["an absolute path", { path: "/tmp/t3-peer-cargo-escaped" }],
  ["a link out of the folder", { path: "folder/link", type: "SymbolicLink", linkpath: "../../x" }],
  ["an absolute link", { path: "folder/link", type: "SymbolicLink", linkpath: "/etc/passwd" }],
  ["a link beside the folder", { path: "bundle/link", type: "SymbolicLink", linkpath: "x" }],
  ["a hard link", { path: "folder/hard", type: "Link", linkpath: "bundle/first" }],
  ["a file with special rights", { path: "folder/tool", mode: 0o4755 }],
  ["a folder nobody asked for", { path: "elsewhere/file" }],
] as const)("an archive with %s is refused whole", ([, options]) =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-peer-cargo-" });
    const archive = path.join(root, "cargo.tar");
    const cwd = path.join(root, "staging", "cargo");
    yield* fileSystem.makeDirectory(cwd, { recursive: true });
    yield* fileSystem.writeFile(archive, Buffer.concat([entry(options), END]));
    const refused = yield* Effect.flip(Cargo.open(archive, cwd));
    expect(refused.message).toBe("The files that were sent could not be unpacked safely (unsafe).");
    expect(yield* fileSystem.readDirectory(root)).toEqual(["cargo.tar", "staging"]);
    expect(yield* fileSystem.readDirectory(path.join(root, "staging"))).toEqual(["cargo"]);
    expect(yield* fileSystem.readDirectory(cwd)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.effect("files keep their rights and links, and env files are only for their owner", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-peer-cargo-" });
    const from = path.join(root, "from");
    const to = path.join(root, "to");
    const archive = path.join(root, "cargo.tar");
    yield* write(path.join(from, "run.sh"), "#!/bin/sh\n");
    yield* fileSystem.chmod(path.join(from, "run.sh"), 0o4755);
    yield* write(path.join(from, "api", ".env.local"), "KEY=1\n");
    yield* fileSystem.symlink("run.sh", path.join(from, "start"));
    yield* fileSystem.symlink("/etc/hostname", path.join(from, "host"));
    yield* fileSystem.symlink(".", path.join(from, "again"));
    const stayed = yield* Cargo.pack(archive, "folder", from, yield* Cargo.walk(from));
    expect(stayed).toEqual(["host"]);

    yield* fileSystem.makeDirectory(to);
    yield* Cargo.open(archive, path.join(root, "to"));
    yield* Cargo.unpack(archive, "folder", to);
    const modeOf = (file: string) =>
      Effect.map(fileSystem.stat(path.join(to, file)), ({ mode }) => mode & 0o7777);
    expect(yield* modeOf("run.sh")).toBe(0o755);
    expect(yield* modeOf("api/.env.local")).toBe(0o600);
    expect(yield* fileSystem.readLink(path.join(to, "start"))).toBe("run.sh");
    expect((yield* Cargo.walk(to)).toSorted()).toEqual(
      ["again", "api", "api/.env.local", "run.sh", "start"].toSorted(),
    );
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.effect("an env file that cannot be packed is not named in the error", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-peer-cargo-" });
    const archive = path.join(root, "cargo.tar");
    const failed = yield* Effect.exit(Cargo.pack(archive, "env/0", root, [".env.customer"]));
    const traced = Exit.isFailure(failed) ? Cause.pretty(failed.cause) : "";
    expect(traced).toContain("The files could not be packed (ENOENT). Try moving again.");
    expect(traced).not.toContain("customer");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("the route serves only the full-access link that prepared a move", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const laptop = yield* makeMachine("Laptop", root);
    const box = yield* makeMachine("Box", root);
    const send = Effect.fnUntraced(function* (request: HttpClientRequest.HttpClientRequest) {
      const response = yield* HttpClient.execute(request);
      return [response.status, yield* response.text] as const;
    }, Effect.provide(FetchHttpClient.layer));
    const ask = (request: HttpClientRequest.HttpClientRequest) =>
      laptop.links
        .resolve(box.environmentId)
        .pipe(Effect.flatMap(({ token }) => send(HttpClientRequest.bearerToken(request, token))));

    const route = `${box.url}${Cargo.ROUTE}`;
    const move = "0123456789abcdef0123456789abcdef";
    const order = JSON.stringify({
      source: { environmentId: laptop.environmentId, threadId: ThreadId.make("thread:login") },
      driver: "codex",
      instanceId: "codex",
      kind: "scratch",
      title: "No project",
      name: "tool",
      key: null,
      url: null,
      commits: [],
      subdirectory: null,
      chosen: null,
      repositories: [],
    });
    const probe = HttpClientRequest.get(route, {
      urlParams: { driver: "codex", instance: "codex" },
    });
    const prepare = HttpClientRequest.post(`${route}/${move}/prepare`).pipe(
      HttpClientRequest.bodyText(order, "application/json"),
    );
    const half = yield* Cargo.compress(Buffer.from("half"));
    const part = (offset: number, total: number) =>
      HttpClientRequest.put(`${route}/${move}`, { urlParams: { offset, total } }).pipe(
        HttpClientRequest.bodyUint8Array(half, "application/zstd"),
      );
    const seal = HttpClientRequest.post(`${route}/${move}/seal`).pipe(
      HttpClientRequest.bodyText(JSON.stringify({ sha256: "0" }), "application/json"),
    );
    const staged = path.join(box.state, "moves", move);

    yield* laptop.linkTo(box, "auto");
    for (const request of [probe, prepare, part(0, 8), seal]) {
      expect((yield* send(request))[0]).toBe(401);
      expect(yield* ask(request)).toEqual([403, '{"error":"full_access_link_required"}']);
    }
    yield* laptop.linkTo(box);
    for (const request of [probe, prepare, part(0, 8), seal]) {
      const fromPage = HttpClientRequest.setHeader(request, "origin", "https://example.com");
      expect(yield* ask(fromPage)).toEqual([403, '{"error":"origin_not_allowed"}']);
    }
    expect(yield* ask(probe)).toEqual([204, ""]);
    expect((yield* ask(part(0, 8)))[0]).toBe(404);

    const [status, answer] = yield* ask(prepare);
    expect(status).toBe(200);
    expect(JSON.parse(answer)).toEqual({ state: "ready", commits: {}, missing: {} });
    expect(yield* ask(part(4, 8))).toEqual([409, '{"received":0}']);
    expect(yield* ask(part(0, 8))).toEqual([200, '{"received":4}']);
    expect(yield* ask(part(8, 12))).toEqual([409, '{"received":4}']);
    expect((yield* ask(part(0, 3)))[0]).toBe(413);
    expect((yield* ask(part(0, Cargo.MAX_BYTES + 1)))[0]).toBe(413);
    expect(yield* read(path.join(staged, "cargo.tar"))).toBe("half");
    expect((yield* ask(seal))[0]).toBe(422);
    expect(yield* fileSystem.exists(staged)).toBe(false);

    yield* ask(prepare);
    yield* laptop.linkTo(box);
    for (const request of [prepare, part(0, 8), seal]) {
      expect(yield* ask(request)).toEqual([
        403,
        '{"error":"This move was prepared over another link."}',
      ]);
    }
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
