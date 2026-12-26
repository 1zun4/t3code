import { expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ManagedPolicySummary } from "@t3tools/contracts/managedPolicy";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as Tar from "tar";

import * as Cargo from "./Cargo.ts";
import {
  layerTestHost,
  type Machine,
  makeMachine,
  makeWorld,
  read,
  stagedOn,
  write,
} from "./Cargo.testkit.ts";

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

it.effect("files that are gone are skipped, and one that cannot be read is handed back", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-peer-cargo-" });
    yield* write(path.join(root, ".env"), "TOKEN=1\n");
    yield* write(path.join(root, ".env.customer"), "TOKEN=2\n");
    yield* fileSystem.chmod(path.join(root, ".env.customer"), 0o000);
    const archive = path.join(root, "cargo.tar");
    const files = [".env", ".env.gone", ".env.customer"];
    expect(yield* Cargo.pack(archive, "env/0", root, files)).toEqual([".env.customer"]);
    const landed = path.join(root, "landed");
    yield* fileSystem.makeDirectory(landed);
    expect(yield* Cargo.unpack(archive, "env/0", landed)).toEqual([".env"]);

    const nowhere = path.join(root, "gone", "cargo.tar");
    const failed = yield* Effect.exit(Cargo.pack(nowhere, "env/0", root, [".env"]));
    const traced = Exit.isFailure(failed) ? Cause.pretty(failed.cause) : "";
    expect(traced).toContain("The files could not be packed (ENOENT). Try moving again.");
    expect(traced).not.toContain(".env");
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

const send = Effect.fnUntraced(function* (request: HttpClientRequest.HttpClientRequest) {
  const response = yield* HttpClient.execute(request);
  return [response.status, yield* response.text] as const;
}, Effect.provide(FetchHttpClient.layer));

const askAs = (from: Machine, to: Machine) => (request: HttpClientRequest.HttpClientRequest) =>
  from.links
    .resolve(to.environmentId)
    .pipe(Effect.flatMap(({ token }) => send(HttpClientRequest.bearerToken(request, token))));

const requestsTo = (from: Machine, to: Machine, move: string, order: object = {}) => {
  const route = `${to.url}${Cargo.ROUTE}`;
  const body = JSON.stringify({
    source: { environmentId: from.environmentId, threadId: ThreadId.make("thread:login") },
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
    ...order,
  });
  return {
    probe: HttpClientRequest.get(route, { urlParams: { driver: "codex", instance: "codex" } }),
    prepare: HttpClientRequest.post(`${route}/${move}/prepare`).pipe(
      HttpClientRequest.bodyText(body, "application/json"),
    ),
    part: (offset: number, total: number, bytes: Uint8Array) =>
      HttpClientRequest.put(`${route}/${move}`, { urlParams: { offset, total } }).pipe(
        HttpClientRequest.bodyUint8Array(bytes, "application/zstd"),
      ),
    seal: HttpClientRequest.post(`${route}/${move}/seal`).pipe(
      HttpClientRequest.bodyText(JSON.stringify({ sha256: "0" }), "application/json"),
    ),
  };
};
const MOVE = "0123456789abcdef0123456789abcdef";

it.live("the route serves only the full-access link that prepared a move", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const laptop = yield* makeMachine("Laptop", root);
    const box = yield* makeMachine("Box", root);
    const ask = askAs(laptop, box);
    const { probe, prepare, seal, ...requests } = requestsTo(laptop, box, MOVE);
    const half = yield* Cargo.compress(Buffer.from("half"));
    const part = (offset: number, total: number) => requests.part(offset, total, half);
    const staged = path.join(box.state, "moves", MOVE);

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
    const bomb = yield* Cargo.compress(Buffer.alloc(Cargo.PART_BYTES + 1));
    expect(yield* ask(requests.part(4, Cargo.MAX_BYTES, bomb))).toEqual([
      400,
      '{"error":"invalid_request"}',
    ]);
    expect(yield* read(path.join(staged, "cargo.tar"))).toBe("half");
    expect((yield* fileSystem.stat(staged)).mode & 0o777).toBe(0o700);
    expect(yield* ask(seal)).toEqual([
      422,
      '{"error":"The files arrived damaged. Move the thread again."}',
    ]);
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

it.live("a path cannot leave the project, not even behind a line break", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const laptop = yield* makeMachine("Laptop", root);
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    const within = (inner: string) => ({
      kind: "folder",
      repositories: [
        {
          id: "a",
          name: "a",
          title: "a",
          within: inner,
          worktreeOf: null,
          branch: null,
          key: null,
          url: null,
          commits: [],
        },
      ],
    });
    const orders = [
      within("../../outside/repo"),
      within("x\n/../../../outside/repo"),
      { kind: "folder", subdirectory: "x\n/../../../outside/project" },
    ];
    const answers = yield* Effect.forEach(orders, (order) =>
      askAs(laptop, box)(requestsTo(laptop, box, MOVE, order).prepare),
    );
    expect(answers.map(([status]) => status)).toEqual([400, 400, 400]);
    expect(yield* fileSystem.exists(path.join(root, "outside"))).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("an administrator's switch closes the route", () =>
  Effect.gen(function* () {
    const { root } = yield* makeWorld;
    const laptop = yield* makeMachine("Laptop", root);
    const policy = yield* Ref.make<ManagedPolicySummary | undefined>(undefined);
    const box = yield* makeMachine("Box", root, { policy });
    yield* laptop.linkTo(box);
    yield* Ref.set(policy, {
      organization: "Acme",
      lockedSettings: [],
      limits: { linkedEnvironments: false },
    });
    yield* box.restart;
    expect(yield* askAs(laptop, box)(requestsTo(laptop, box, MOVE).probe)).toEqual([
      403,
      '{"error":"linked_environments_off"}',
    ]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);

it.live("files nobody lands are gone after a day", () =>
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const { root } = yield* makeWorld;
    const laptop = yield* makeMachine("Laptop", root);
    const box = yield* makeMachine("Box", root);
    yield* laptop.linkTo(box);
    const young = MOVE.replaceAll("0", "f");
    yield* askAs(laptop, box)(requestsTo(laptop, box, MOVE).prepare);
    yield* askAs(laptop, box)(requestsTo(laptop, box, young).prepare);
    yield* fileSystem.utimes(path.join(box.state, "moves", MOVE), 1, 1);
    yield* box.restart;
    const left = yield* stagedOn(box).pipe(
      Effect.repeat({ until: (names) => names.length === 1, times: 200 }),
    );
    expect(left).toEqual([young]);
  }).pipe(Effect.scoped, Effect.provide(layerTestHost)),
);
