// oxlint-disable effecttsgo/node-builtin-import -- tar checks links synchronously, and Effect has no zstd or streaming hash.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import * as NodeZlib from "node:zlib";

import {
  EnvironmentId,
  OrchestrationV2ProviderThreadNativeMetadata,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Tar from "tar";

export const ROUTE = "/api/peer/cargo";
export const MAX_BYTES = 2 * 1024 ** 3;
export const PART_BYTES = 16 * 1024 ** 2;

export const ENV_FILE = /^(?:\.env(?:\..+)?|\.envrc|\.dev\.vars)$/;

const THERE = "t3:there";
export const there = (projectId: ProjectId | undefined) =>
  ProjectId.make(projectId === undefined ? THERE : `${THERE}:${projectId}`);
export const isThere = (projectId: ProjectId | undefined) =>
  projectId === THERE || projectId?.startsWith(`${THERE}:`) === true;
export const chosenProject = (projectId: ProjectId | undefined) =>
  projectId?.startsWith(`${THERE}:`) === true
    ? ProjectId.make(projectId.slice(THERE.length + 1))
    : null;

export const MoveId = Schema.String.check(Schema.isPattern(/^[0-9a-f]{32}$/));
const FileName = Schema.String.check(Schema.isPattern(/^(?!\.{1,2}$)[^/\\\0]{1,255}$/));
const InnerPath = Schema.String.check(
  Schema.isPattern(/^(?!\/)(?!(?:.*\/)?\.{1,2}(?:\/|$))[^\\\0]{1,4096}$/),
);
const Commit = Schema.String.check(Schema.isPattern(/^[0-9a-f]{40,64}$/));

const Origin = {
  key: Schema.NullOr(Schema.String),
  url: Schema.NullOr(Schema.String),
  commits: Schema.Array(Commit),
};

export const Repository = Schema.Struct({
  id: Schema.String,
  name: FileName,
  within: Schema.NullOr(InnerPath),
  ...Origin,
});

export const Order = Schema.Struct({
  source: Schema.Struct({ environmentId: EnvironmentId, threadId: ThreadId }),
  driver: ProviderDriverKind,
  instanceId: ProviderInstanceId,
  kind: Schema.Literals(["scratch", "folder", "repository"]),
  title: TrimmedNonEmptyString,
  name: FileName,
  ...Origin,
  subdirectory: Schema.NullOr(InnerPath),
  chosen: Schema.NullOr(ProjectId),
  repositories: Schema.Array(Repository),
});

const Packed = Schema.Struct({
  branch: Schema.NullOr(Schema.String),
  tip: Commit,
  snapshot: Commit,
  lfs: Schema.Boolean,
  extras: Schema.Array(
    Schema.Struct({
      branch: Schema.String,
      cwd: Schema.optionalKey(Schema.String),
      commit: Schema.NullOr(Commit),
      uncommitted: Schema.Boolean,
      pushedCommit: Schema.optionalKey(Commit),
      separateIndex: Schema.optionalKey(Schema.Boolean),
      lfs: Schema.optionalKey(Schema.Boolean),
      left: Schema.optionalKey(Schema.String),
    }),
  ),
});

export const Answer = Schema.Union([
  Schema.Struct({ state: Schema.Literals(["working", "landed"]) }),
  Schema.Struct({ state: Schema.Literal("failed"), message: Schema.String }),
  Schema.Struct({ state: Schema.Literal("sealed"), packed: Packed }),
  Schema.Struct({
    state: Schema.Literal("ready"),
    commits: Schema.Record(Schema.String, Schema.Array(Commit)),
    missing: Schema.Record(Schema.String, Schema.String),
  }),
]);

export const Manifest = Schema.Struct({
  packed: Packed,
  siblings: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      name: FileName,
      branch: Packed.fields.branch,
      tip: Commit,
      snapshot: Commit,
    }),
  ),
  session: Schema.NullOr(
    Schema.Struct({
      nativeId: TrimmedNonEmptyString,
      headId: Schema.NullOr(TrimmedNonEmptyString),
      metadata: Schema.NullOr(OrchestrationV2ProviderThreadNativeMetadata),
    }),
  ),
  title: Schema.String,
  from: Schema.Struct({ label: Schema.String, platform: Schema.String, cwd: Schema.String }),
  stayed: Schema.Array(Schema.String),
  queued: Schema.Array(Schema.String),
});

export class CargoArchiveError extends Schema.TaggedError<CargoArchiveError>()(
  "CargoArchiveError",
  { operation: Schema.Literals(["pack", "open", "unpack"]), code: Schema.String },
) {
  override get message(): string {
    return this.operation === "pack"
      ? `The files could not be packed (${this.code}). Try moving again.`
      : `The files that were sent could not be unpacked safely (${this.code}).`;
  }
}

const attempt = <A>(operation: CargoArchiveError["operation"], run: () => Promise<A>) =>
  Effect.tryPromise({
    try: run,
    catch: (cause) =>
      new CargoArchiveError({
        operation,
        code: (cause as NodeJS.ErrnoException).code ?? "unknown",
      }),
  });
const unsafe = new CargoArchiveError({ operation: "open", code: "unsafe" });

export const innerPath = (root: string, folder: string) => {
  const inner = NodePath.relative(root, folder).replaceAll("\\", "/");
  return inner === "" || inner === ".." || inner.startsWith("../") || NodePath.isAbsolute(inner)
    ? null
    : inner;
};

export const walk = Effect.fn("Cargo.walk")(function* (folder: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const entries: Array<string> = [];
  const pending = [""];
  for (const parent of pending) {
    const listed = yield* fileSystem.readDirectoryEntries(NodePath.join(folder, parent));
    for (const { name, type } of listed) {
      entries.push(`${parent}${name}`);
      if (type === "Directory") pending.push(`${parent}${name}/`);
    }
  }
  return entries;
});

const isInside = (link: string, target: string, root = ".") => {
  const slashed = target.replaceAll("\\", "/");
  const reached = NodePath.posix.normalize(
    NodePath.posix.join(NodePath.posix.dirname(link), slashed),
  );
  return (
    !NodePath.isAbsolute(target) &&
    !slashed.startsWith("/") &&
    reached !== ".." &&
    !reached.startsWith("../") &&
    (root === "." || reached === root || reached.startsWith(`${root}/`))
  );
};

export const pack = Effect.fn("Cargo.pack")(function* (
  file: string,
  prefix: string,
  cwd: string,
  paths: ReadonlyArray<string>,
  room = Number.POSITIVE_INFINITY,
) {
  const stayed: Array<string> = [];
  if (paths.length === 0) return stayed;
  let bytes = 0;
  const filter: Tar.TarOptionsWithAliases["filter"] = (entry, stat) => {
    if (!("isFile" in stat)) return false;
    stat.nlink = 1;
    stat.mode &= ~0o7000;
    if (stat.isDirectory()) return true;
    const fits =
      !entry.includes("\\") &&
      bytes + stat.size <= room &&
      (stat.isFile() ||
        (stat.isSymbolicLink() && isInside(entry, NodeFS.readlinkSync(NodePath.join(cwd, entry)))));
    if (fits) bytes += stat.size;
    else stayed.push(entry.replace(/^\.\//, ""));
    return fits;
  };
  yield* attempt("pack", () =>
    Tar.replace(
      { cwd, file, prefix, noDirRecurse: true, portable: true, strict: true, filter },
      paths.map((entry) => `./${entry}`),
    ),
  );
  return stayed;
});

const extract = (
  operation: "open" | "unpack",
  options: {
    readonly file: string;
    readonly cwd: string;
    readonly strip: number;
    readonly keep?: boolean;
    readonly filter: NonNullable<Tar.TarOptionsWithAliases["filter"]>;
  },
) =>
  attempt(operation, () =>
    Tar.extract({ ...options, strict: true, preserveOwner: false, zstd: false, brotli: false }),
  );

const isGzip = async (file: string) => {
  const handle = await NodeFS.promises.open(file);
  try {
    const { buffer } = await handle.read(Buffer.alloc(1), 0, 1);
    return buffer[0] === 0x1f;
  } finally {
    await handle.close();
  }
};

export const open = Effect.fn("Cargo.open")(function* (file: string, cwd: string) {
  let refused = yield* attempt("open", () => isGzip(file));
  if (refused) return yield* unsafe;
  yield* extract("open", {
    file,
    cwd,
    strip: 1,
    filter: (name, entry) => {
      const [top = "", ...rest] = name.replace(/\/$/, "").split("/");
      const plain =
        "type" in entry &&
        ((entry.mode ?? 0) & 0o7000) === 0 &&
        (entry.type === "File" ||
          entry.type === "Directory" ||
          (entry.type === "SymbolicLink" &&
            top === "folder" &&
            isInside(name, entry.linkpath ?? "/", top)));
      refused ||=
        !plain ||
        !["bundle", "folder", "env", "session"].includes(top) ||
        rest.length === 0 ||
        rest.some((part) => ["", ".", ".."].includes(part) || part.includes("\\"));
      return !refused && top === "bundle";
    },
  });
  if (refused) return yield* unsafe;
});

export const unpack = Effect.fn("Cargo.unpack")(function* (
  file: string,
  prefix: string,
  cwd: string,
  options: { readonly keep?: boolean; readonly secret?: boolean } = {},
) {
  const entries: Array<string> = [];
  yield* extract("unpack", {
    file,
    cwd,
    strip: prefix.split("/").length,
    keep: options.keep === true,
    filter: (name, entry) => {
      if (!name.startsWith(`${prefix}/`)) return false;
      const secret = options.secret === true || ENV_FILE.test(NodePath.posix.basename(name));
      if (secret && "type" in entry && entry.type === "File") entry.mode = 0o600;
      entries.push(name.slice(prefix.length + 1).replace(/\/$/, ""));
      return true;
    },
  });
  return entries;
});

const zstdCompress = NodeUtil.promisify(NodeZlib.zstdCompress);
const zstdDecompress = NodeUtil.promisify(NodeZlib.zstdDecompress);

export const compress = (bytes: Uint8Array) => attempt("pack", () => zstdCompress(bytes));
export const expand = (bytes: Uint8Array) =>
  attempt("open", () => zstdDecompress(bytes, { maxOutputLength: PART_BYTES }));

export const digest = Effect.fn("Cargo.digest")(function* (file: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  const hash = yield* fileSystem.stream(file, { chunkSize: 1024 * 1024 }).pipe(
    Stream.runFold(
      () => NodeCrypto.createHash("sha256"),
      (sum, chunk) => sum.update(chunk),
    ),
  );
  return hash.digest("hex");
});
