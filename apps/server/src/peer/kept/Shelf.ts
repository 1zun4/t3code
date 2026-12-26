import {
  AuthSessionId,
  IsoDateTime,
  ProjectId,
  ThreadId,
  type EnvironmentId,
} from "@t3tools/contracts/baseSchemas";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { FreeDiskBytes } from "../../assets/AttachmentUpload.ts";
import * as ServerConfig from "../../config.ts";
import * as AuthSessions from "../../persistence/AuthSessions.ts";
import * as Cargo from "../cargo/Cargo.ts";
import * as Staging from "../cargo/Staging.ts";
import * as Wire from "./Wire.ts";

const Machine = Schema.Struct({
  environmentId: Wire.Copy.fields.order.fields.source.fields.environmentId,
  sessionId: Schema.String,
  label: Schema.String,
  lastContactAt: IsoDateTime,
  goodbye: Schema.NullOr(Wire.Goodbye),
});
export type Machine = typeof Machine.Type;

const {
  messages: Messages,
  session: _session,
  storedFolder: _stored,
  ...described
} = Wire.Copy.fields;
const Entry = Schema.Struct({
  ...described,
  copy: Cargo.MoveId,
  session: Schema.NullOr(
    Schema.Struct({ ...Wire.Session.fields, files: Wire.Kept.fields.session }),
  ),
  sessionFiles: Schema.optionalKey(Wire.Kept.fields.session),
  problem: Schema.NullOr(Schema.String),
  landed: Schema.NullOr(
    Schema.Struct({
      copy: Cargo.MoveId,
      threadId: ThreadId,
      projectId: ProjectId,
      knownUntil: IsoDateTime,
      how: Schema.Literals(["woken", "opened", "reopened"]),
    }),
  ),
});
export type Entry = typeof Entry.Type;
export type Landed = NonNullable<Entry["landed"]>;

const encodeMachine = Schema.encodeEffect(Schema.fromJsonString(Machine));
const decodeMachine = Schema.decodeEffect(Schema.fromJsonString(Machine));
const encodeEntry = Schema.encodeEffect(Schema.fromJsonString(Entry));
const decodeEntry = Schema.decodeEffect(Schema.fromJsonString(Entry));
const encodeMessages = Schema.encodeEffect(Schema.fromJsonString(Messages));
const decodeMessages = Schema.decodeEffect(Schema.fromJsonString(Messages));
const decodeCopy = Schema.decodeEffect(Schema.fromJsonString(Wire.Copy));
const FREE_BYTES = 5 * 1024 ** 3;

export class ShelfError extends Schema.TaggedError<ShelfError>()("ShelfError", {
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return this.detail;
  }
}

const unreadable = (what: string) => (cause: unknown) =>
  new ShelfError({ detail: `The main server cannot read what it stored of ${what}.`, cause });
const unwritten = (cause: unknown) =>
  new ShelfError({ detail: "The main server could not store the copy.", cause });

type Messages = Wire.Copy["messages"];

export class Shelf extends Context.Service<
  Shelf,
  {
    readonly machines: Effect.Effect<ReadonlyArray<Machine>, ShelfError>;
    readonly machine: (environmentId: EnvironmentId) => Effect.Effect<Machine | null, ShelfError>;
    readonly noteMachine: (machine: Machine) => Effect.Effect<void, ShelfError>;
    readonly entries: (
      environmentId: EnvironmentId,
    ) => Effect.Effect<ReadonlyMap<ThreadId, Entry>, ShelfError>;
    readonly entry: (
      environmentId: EnvironmentId,
      threadId: ThreadId,
    ) => Effect.Effect<Entry | null, ShelfError>;
    readonly noteEntry: (entry: Entry) => Effect.Effect<void, ShelfError>;
    readonly messages: (entry: Entry) => Effect.Effect<Messages, ShelfError>;
    readonly place: (
      environmentId: EnvironmentId,
      threadId: ThreadId,
    ) => Effect.Effect<{
      readonly session: string;
      readonly attachments: string;
    }>;
    readonly folderAt: (environmentId: EnvironmentId, stamp: string) => Effect.Effect<string>;
    readonly receive: (
      environmentId: EnvironmentId,
      copy: string,
      part: Parameters<typeof Staging.receivePart>[2],
    ) => Effect.Effect<
      { readonly received: number; readonly accepted: boolean },
      Staging.StagingRefusedError
    >;
    readonly seal: (
      environmentId: EnvironmentId,
      copy: string,
      sha256: string,
    ) => Effect.Effect<Wire.Kept, Staging.StagingRefusedError | ShelfError>;
    readonly remove: (
      environmentId: EnvironmentId,
      threadIds: ReadonlyArray<ThreadId> | "all",
    ) => Effect.Effect<void, ShelfError>;
    readonly problem: (environmentId: EnvironmentId) => Effect.Effect<string | null, ShelfError>;
    readonly isOwn: (
      environmentId: EnvironmentId,
      sessionId: string,
    ) => Effect.Effect<boolean, ShelfError>;
    readonly isRevoked: (sessionId: string) => Effect.Effect<boolean>;
  }
>()("t3/peer/kept/Shelf") {}

export const keptOf = ({ order, stamp, folder, session, sessionFiles = {} }: Entry): Wire.Kept => ({
  threadId: order.source.threadId,
  stamp,
  folder: folder?.stamp ?? null,
  session: session?.files ?? sessionFiles,
});

const make = Effect.gen(function* () {
  const config = yield* ServerConfig.ServerConfig;
  const crypto = yield* Digest.Digest;
  const sessions = yield* AuthSessions.AuthSessionRepository;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const services = Context.add(
    yield* Effect.context<FileSystem.FileSystem | Path.Path>(),
    FreeDiskBytes,
    yield* FreeDiskBytes,
  );
  const directory = path.join(config.stateDir, "kept");
  const cache = new Map<string, Map<ThreadId, Entry>>();
  const unread = new Set<string>();
  const locks = yield* KeyedLock.make<string>();

  const nameOf = (id: string) =>
    crypto.digest(Digest.sha256, new TextEncoder().encode(id)).pipe(
      Effect.map((sum) => Hex.encode(sum).slice(0, 32)),
      Effect.orDie,
    );
  const rootOf = (environmentId: EnvironmentId) =>
    Effect.map(nameOf(environmentId), (name) => path.join(directory, name));
  const threadOf = Effect.fnUntraced(function* (environmentId: EnvironmentId, threadId: ThreadId) {
    return path.join(yield* rootOf(environmentId), "threads", yield* nameOf(threadId));
  });
  const listed = (folder: string) =>
    fileSystem.readDirectory(folder).pipe(
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed([])),
      Effect.mapError(unreadable("its machines")),
    );
  const write = (filePath: string, contents: string) =>
    writeFileStringAtomically({ filePath, contents }).pipe(Effect.provideContext(services));

  const read = Effect.fnUntraced(
    function* (root: string) {
      const file = path.join(root, "machine.json");
      const isThere = yield* fileSystem.exists(file);
      return isThere
        ? yield* fileSystem.readFileString(file).pipe(Effect.flatMap(decodeMachine))
        : null;
    },
    Effect.mapError(unreadable("this machine")),
  );

  const machine: Shelf["Service"]["machine"] = Effect.fn("Shelf.machine")(function* (id) {
    return yield* read(yield* rootOf(id));
  });

  const machines: Shelf["Service"]["machines"] = Effect.gen(function* () {
    const found = yield* Effect.forEach(yield* listed(directory), (name) =>
      read(path.join(directory, name)).pipe(Effect.orElseSucceed(() => null)),
    );
    return found.filter((one) => one !== null);
  });

  const noteMachine: Shelf["Service"]["noteMachine"] = Effect.fn("Shelf.noteMachine")(function* (
    next,
  ) {
    const root = yield* rootOf(next.environmentId);
    yield* fileSystem.makeDirectory(root, { recursive: true, mode: 0o700 });
    yield* write(path.join(root, "machine.json"), yield* encodeMachine(next));
  }, Effect.mapError(unwritten));

  const entries: Shelf["Service"]["entries"] = Effect.fn("Shelf.entries")(function* (id) {
    const cached = cache.get(id);
    if (cached !== undefined) return cached;
    const root = path.join(yield* rootOf(id), "threads");
    const found = new Map<ThreadId, Entry>();
    for (const name of yield* listed(root)) {
      const file = path.join(root, name, "thread.json");
      const isThere = yield* fileSystem.exists(file).pipe(Effect.mapError(unreadable("a thread")));
      if (!isThere) continue;
      const entry = yield* fileSystem
        .readFileString(file)
        .pipe(Effect.flatMap(decodeEntry), Effect.mapError(unreadable("a thread")), Effect.option);
      if (Option.isSome(entry)) found.set(entry.value.order.source.threadId, entry.value);
      else {
        unread.add(id);
        yield* Effect.logWarning("A kept thread cannot be read and stays as it is", { file });
      }
    }
    cache.set(id, found);
    return found;
  });

  const entry: Shelf["Service"]["entry"] = Effect.fn("Shelf.entry")(
    function* (environmentId, threadId) {
      const known = (yield* entries(environmentId)).get(threadId);
      if (known !== undefined) return known;
      const file = path.join(yield* threadOf(environmentId, threadId), "thread.json");
      const isUnread = yield* fileSystem.exists(file).pipe(Effect.orElseSucceed(() => true));
      return isUnread ? yield* unreadable("this thread")(undefined) : null;
    },
  );

  const noteEntry: Shelf["Service"]["noteEntry"] = Effect.fn("Shelf.noteEntry")(function* (entry) {
    const { environmentId, threadId } = entry.order.source;
    yield* entries(environmentId);
    const file = path.join(yield* threadOf(environmentId, threadId), "thread.json");
    yield* encodeEntry(entry).pipe(
      Effect.flatMap((json) => write(file, json)),
      Effect.mapError(unwritten),
    );
    cache.set(environmentId, new Map(cache.get(environmentId)).set(threadId, entry));
  });

  const messages: Shelf["Service"]["messages"] = Effect.fn("Shelf.messages")(
    function* ({ order }) {
      const root = yield* threadOf(order.source.environmentId, order.source.threadId);
      const json = yield* fileSystem.readFileString(path.join(root, "messages.json"));
      return yield* decodeMessages(json);
    },
    Effect.mapError(unreadable("this conversation")),
  );

  const place: Shelf["Service"]["place"] = Effect.fnUntraced(function* (environmentId, threadId) {
    const root = yield* threadOf(environmentId, threadId);
    return {
      session: path.join(root, "session"),
      attachments: path.join(root, "attachments"),
    };
  });

  const folderAt: Shelf["Service"]["folderAt"] = Effect.fnUntraced(
    function* (environmentId, stamp) {
      const root = yield* rootOf(environmentId);
      return path.join(root, "folders", `${yield* nameOf(stamp)}.tar`);
    },
  );
  const dropUnused = Effect.fnUntraced(function* (environmentId: EnvironmentId) {
    const known = [...(yield* entries(environmentId)).values()];
    if (unread.has(environmentId)) return;
    const used = yield* Effect.forEach(
      known.flatMap(({ folder }) => folder?.stamp ?? []),
      (stamp) => folderAt(environmentId, stamp),
    );
    const root = path.join(yield* rootOf(environmentId), "folders");
    for (const name of yield* listed(root)) {
      const file = path.join(root, name);
      if (!used.includes(file)) yield* fileSystem.remove(file, { force: true });
    }
  });

  const arriving = Effect.fnUntraced(function* (environmentId: EnvironmentId, copy: string) {
    const root = path.join(yield* rootOf(environmentId), "arriving", copy);
    return {
      root,
      archive: path.join(root, "cargo.tar"),
      opened: path.join(root, "cargo"),
    };
  });

  const receive: Shelf["Service"]["receive"] = Effect.fn("Shelf.receive")(function* (
    environmentId,
    copy,
    part,
  ) {
    const at = yield* arriving(environmentId, copy);
    if (part.offset === 0) {
      yield* fileSystem
        .remove(path.dirname(at.root), { recursive: true, force: true })
        .pipe(
          Effect.andThen(fileSystem.makeDirectory(at.root, { recursive: true, mode: 0o700 })),
          Effect.mapError(Staging.notStored),
        );
    }
    return yield* Staging.receivePart(at, FREE_BYTES, part);
  }, Effect.provideContext(services));

  const mergeSession = Effect.fnUntraced(function* (
    target: string,
    arrived: string,
    files: NonNullable<Wire.Copy["session"]>["files"],
  ) {
    for (const [entry, { offset, size }] of Object.entries(files)) {
      const file = path.join(target, entry);
      yield* fileSystem.makeDirectory(path.dirname(file), { recursive: true, mode: 0o700 });
      if (offset === 0) {
        yield* fileSystem.writeFile(file, new Uint8Array(), { mode: 0o600 });
      } else {
        yield* fileSystem.truncate(file, offset);
      }
      if (size === offset) continue;
      yield* fileSystem
        .stream(path.join(arrived, entry))
        .pipe(Stream.run(fileSystem.sink(file, { flag: "a" })));
      if (Number((yield* fileSystem.stat(file)).size) !== size) {
        return yield* new ShelfError({ detail: "A session file did not arrive whole." });
      }
    }
    for (const entry of yield* Cargo.walk(target)) {
      const file = path.join(target, entry);
      if (files[entry] !== undefined || (yield* fileSystem.stat(file)).type !== "File") continue;
      yield* fileSystem.remove(file);
    }
  });

  const seal: Shelf["Service"]["seal"] = Effect.fn("Shelf.seal")(function* (
    environmentId,
    copy,
    sha256,
  ) {
    const sealed = [...(yield* entries(environmentId)).values()].find((one) => one.copy === copy);
    if (sealed !== undefined) return keptOf(sealed);
    const at = yield* arriving(environmentId, copy);
    yield* Staging.openSealed(at, sha256, decodeCopy);
    return yield* Effect.gen(function* () {
      const {
        messages: said,
        session,
        folder,
        storedFolder,
        ...arrived
      } = yield* fileSystem
        .readFileString(path.join(at.opened, "manifest.json"))
        .pipe(Effect.flatMap(decodeCopy));
      const { source } = arrived.order;
      if (source.environmentId !== environmentId) {
        return yield* new ShelfError({ detail: "This copy belongs to another machine." });
      }
      const known = yield* entry(environmentId, source.threadId);
      const root = yield* threadOf(environmentId, source.threadId);
      const to = yield* place(environmentId, source.threadId);
      yield* fileSystem.makeDirectory(root, { recursive: true, mode: 0o700 });
      yield* fileSystem.remove(to.attachments, { recursive: true, force: true });
      yield* fileSystem.makeDirectory(to.attachments, { mode: 0o700 });
      yield* Cargo.unpack(at.archive, "attachments", to.attachments, { secret: true });
      if (session !== null) {
        const tails = path.join(at.root, "session");
        yield* fileSystem.makeDirectory(tails, { recursive: true, mode: 0o700 });
        yield* Cargo.unpack(at.archive, "session", tails, { secret: true });
        yield* fileSystem.makeDirectory(to.session, { recursive: true, mode: 0o700 });
        yield* mergeSession(to.session, tails, session.files);
      }
      if (!arrived.isWhole) {
        yield* fileSystem.remove(to.session, { recursive: true, force: true });
      }
      yield* encodeMessages(said).pipe(
        Effect.flatMap((json) => write(path.join(root, "messages.json"), json)),
      );
      const stored =
        storedFolder === null
          ? (known?.folder ?? null)
          : [...(yield* entries(environmentId)).values()].find(
              (one) => one.folder?.stamp === storedFolder.stamp,
            )?.folder;
      if (stored === undefined) {
        return yield* new ShelfError({ detail: "The main server no longer has this folder." });
      }
      const isEarlier =
        arrived.isWhole && folder === null && storedFolder === null && known?.folder != null;
      const { driver, instanceId } = arrived.order;
      const isAway = arrived.isWhole && session === null && known !== null;
      const next: Entry = {
        ...arrived,
        order: isEarlier ? { ...known.order, driver, instanceId } : arrived.order,
        copy,
        folder: arrived.isWhole
          ? (folder ?? (stored && { ...stored, takenAt: storedFolder?.takenAt ?? stored.takenAt }))
          : null,
        session,
        ...(isAway ? { sessionFiles: keptOf(known).session } : {}),
        problem: null,
        landed: known?.landed ?? null,
      };
      yield* locks.withLock(
        environmentId,
        Effect.gen(function* () {
          if (folder !== null && folder.bytes > 0) {
            const file = yield* folderAt(environmentId, folder.stamp);
            yield* fileSystem.makeDirectory(path.dirname(file), { recursive: true, mode: 0o700 });
            yield* fileSystem.truncate(at.archive, folder.bytes);
            yield* fileSystem.rename(at.archive, file);
          }
          yield* noteEntry(next);
          yield* dropUnused(environmentId);
        }),
      );
      yield* fileSystem.remove(at.root, { recursive: true, force: true });
      return keptOf(next);
    }).pipe(
      Effect.catchIf(
        (error) => error._tag !== "ShelfError",
        (cause) => Effect.fail(unwritten(cause)),
      ),
      Effect.provideContext(services),
    );
  }, Effect.provideContext(services));

  const remove: Shelf["Service"]["remove"] = Effect.fn("Shelf.remove")(function* (
    environmentId,
    threadIds,
  ) {
    if (threadIds === "all") {
      yield* fileSystem.remove(yield* rootOf(environmentId), { recursive: true, force: true });
      cache.delete(environmentId);
      unread.delete(environmentId);
      return;
    }
    yield* entries(environmentId);
    for (const threadId of threadIds) {
      const root = yield* threadOf(environmentId, threadId);
      yield* fileSystem.remove(root, { recursive: true, force: true });
      const left = new Map(cache.get(environmentId));
      left.delete(threadId);
      cache.set(environmentId, left);
    }
    yield* locks.withLock(environmentId, dropUnused(environmentId));
  }, Effect.mapError(unwritten));

  const problem: Shelf["Service"]["problem"] = Effect.fn("Shelf.problem")(function* (id) {
    yield* entries(id);
    if (unread.has(id)) {
      return "The main server cannot read some of the threads it stored of this machine. They stay as they are.";
    }
    const freeDiskBytes = yield* FreeDiskBytes;
    return (yield* freeDiskBytes(yield* rootOf(id))) < FREE_BYTES
      ? "The main server has less than 5 GB of free disk space."
      : null;
  }, Effect.provideContext(services));

  const isRevoked: Shelf["Service"]["isRevoked"] = Effect.fn("Shelf.isRevoked")(
    function* (sessionId) {
      const found = yield* sessions.getById({ sessionId: AuthSessionId.make(sessionId) });
      return Option.isNone(found) || found.value.revokedAt !== null;
    },
    Effect.orElseSucceed(() => false),
  );

  const isOwn: Shelf["Service"]["isOwn"] = Effect.fn("Shelf.isOwn")(
    function* (id, sessionId) {
      const known = yield* machine(id);
      if (known === null || known.sessionId === sessionId) return true;
      const linked = yield* sessions.getById({ sessionId: AuthSessionId.make(known.sessionId) });
      if (Option.isNone(linked) || linked.value.revokedAt !== null) return true;
      return DateTime.isLessThan(linked.value.expiresAt, yield* DateTime.now);
    },
    Effect.mapError(unreadable("this machine")),
  );

  return Shelf.of({
    machines,
    machine,
    noteMachine,
    entries,
    entry,
    noteEntry,
    messages,
    place,
    folderAt,
    receive,
    seal,
    remove,
    problem,
    isOwn,
    isRevoked,
  });
});

export const layer = Layer.effect(Shelf, make);
