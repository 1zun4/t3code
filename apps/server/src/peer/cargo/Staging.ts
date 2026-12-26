import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";

import { FreeDiskBytes } from "../../assets/AttachmentUpload.ts";
import * as ServerConfig from "../../config.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as Cargo from "./Cargo.ts";
import * as Destination from "./Destination.ts";

export const AnswerWithin = Context.Reference<Duration.Input>(
  "t3/peer/cargo/Staging/AnswerWithin",
  { defaultValue: () => "25 seconds" },
);

const DISK_RESERVE_BYTES = 1024 ** 3;
const ABANDONED_AFTER_MS = 24 * 60 * 60 * 1000;

const Move = Schema.Struct({
  sessionId: Schema.String,
  source: Cargo.Order.fields.source,
  kind: Cargo.Order.fields.kind,
  projectId: ProjectId,
  instanceId: ProviderInstanceId,
  roots: Schema.Record(Schema.String, Schema.String),
});
const encodeMove = Schema.encodeEffect(Schema.fromJsonString(Move));
const decodeMove = Schema.decodeUnknownEffect(Schema.fromJsonString(Move));
const decodeManifest = Schema.decodeUnknownEffect(Schema.fromJsonString(Cargo.Manifest));
const isMoveId = Schema.is(Cargo.MoveId);

export interface Staged {
  readonly move: typeof Move.Type;
  readonly manifest: typeof Cargo.Manifest.Type;
  readonly archive: string;
  readonly folder: string;
}

export class StagingRefusedError extends Schema.TaggedError<StagingRefusedError>()(
  "StagingRefusedError",
  { status: Schema.Number, detail: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

const refuse = (status: number, detail: string) =>
  Effect.fail(new StagingRefusedError({ status, detail }));
export const notStored = (cause: unknown) =>
  new StagingRefusedError({ status: 500, detail: "The files could not be stored there.", cause });

interface Place {
  readonly root: string;
  readonly archive: string;
  readonly opened: string;
}

export const receivePart = Effect.fn("Staging.receivePart")(function* (
  { archive, opened, root }: Place,
  reserveBytes: number,
  { offset, total, bytes }: { offset: number; total: number; bytes: Uint8Array },
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const freeDiskBytes = yield* FreeDiskBytes;
  if (yield* fileSystem.exists(opened).pipe(Effect.mapError(notStored))) {
    return yield* refuse(409, "The files of this move have already arrived.");
  }
  const size =
    offset === 0
      ? 0
      : yield* fileSystem.stat(archive).pipe(
          Effect.map((info) => Number(info.size)),
          Effect.orElseSucceed(() => 0),
        );
  if (offset !== size) return { received: size, accepted: false };
  if (total > Cargo.MAX_BYTES || offset + bytes.byteLength > total) {
    return yield* refuse(413, "The files are larger than a move carries.");
  }
  if (offset === 0 && (yield* freeDiskBytes(root)) < reserveBytes + total * 2) {
    return yield* refuse(507, "There is not enough disk space there for the thread's files.");
  }
  yield* fileSystem
    .writeFile(archive, bytes, { flag: offset === 0 ? "w" : "a", mode: 0o600 })
    .pipe(Effect.mapError(notStored));
  return { received: offset + bytes.byteLength, accepted: true };
});

export const openSealed = Effect.fn("Staging.openSealed")(
  function* (
    { archive, opened }: Place,
    sha256: string,
    read: (manifest: string) => Effect.Effect<unknown, Schema.SchemaError>,
  ) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    if (yield* fileSystem.exists(opened)) return;
    const arrived = yield* Cargo.digest(archive);
    if (arrived !== sha256) {
      return yield* refuse(422, "The files arrived damaged. Move the thread again.");
    }
    const opening = `${opened}.part`;
    yield* fileSystem.remove(opening, { recursive: true, force: true });
    yield* fileSystem.makeDirectory(opening, { mode: 0o700 });
    yield* Cargo.open(archive, opening);
    yield* fileSystem
      .readFileString(path.join(opening, "manifest.json"))
      .pipe(Effect.flatMap(read));
    yield* fileSystem.rename(opening, opened);
  },
  Effect.catchTags({
    CargoArchiveError: (error) => refuse(422, error.message),
    SchemaError: () => refuse(422, "The files came from a T3 Code version this one cannot read."),
    PlatformError: (cause) => Effect.fail(notStored(cause)),
  }),
);

type Source = (typeof Cargo.Order.Type)["source"];

export const threadIdOf = Effect.fn("Staging.threadIdOf")(function* (source: Source, move: string) {
  const crypto = yield* Digest.Digest;
  const name = `${source.environmentId}\n${source.threadId}\n${move}`;
  const sum = yield* crypto.digest(Digest.sha256, new TextEncoder().encode(name));
  return ThreadId.make(`thread:import:${Hex.encode(sum).slice(0, 32)}`);
}, Effect.orDie);

export class Staging extends Context.Service<
  Staging,
  {
    readonly landed: (
      source: Source,
      move: string,
    ) => Effect.Effect<OrchestrationV2ThreadShell | null, StagingRefusedError>;
    readonly prepare: (
      move: string,
      sessionId: string,
      order: typeof Cargo.Order.Type,
    ) => Effect.Effect<typeof Cargo.Answer.Type, StagingRefusedError>;
    readonly receive: (
      move: string,
      sessionId: string,
      part: { readonly offset: number; readonly total: number; readonly bytes: Uint8Array },
    ) => Effect.Effect<
      { readonly received: number; readonly accepted: boolean },
      StagingRefusedError
    >;
    readonly seal: (
      move: string,
      sessionId: string,
      sha256: string,
    ) => Effect.Effect<void, StagingRefusedError>;
    readonly record: (
      move: string,
      record: typeof Move.Type,
    ) => Effect.Effect<Place, StagingRefusedError>;
    readonly staged: (move: string) => Effect.Effect<Staged | null>;
    readonly discard: (move: string) => Effect.Effect<void>;
  }
>()("t3/peer/cargo/Staging") {}

export const movesDirectory = (config: ServerConfig.ServerConfig["Service"], path: Path.Path) =>
  path.join(config.stateDir, "moves");

const make = Effect.gen(function* () {
  const scope = yield* Scope.Scope;
  const config = yield* ServerConfig.ServerConfig;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const destination = yield* Destination.Destination;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const crypto = yield* Digest.Digest;
  const services = Context.add(
    yield* Effect.context<FileSystem.FileSystem | Path.Path>(),
    FreeDiskBytes,
    yield* FreeDiskBytes,
  );
  const answerWithin = yield* AnswerWithin;
  const locks = yield* KeyedLock.make<string>();
  const directory = movesDirectory(config, path);
  const preparing = new Map<
    string,
    {
      readonly sessionId: string;
      readonly fiber: Fiber.Fiber<Destination.Prepared, Destination.DestinationError>;
    }
  >();

  const at = (move: string) => {
    const root = path.join(directory, move);
    return {
      root,
      record: path.join(root, "move.json"),
      archive: path.join(root, "cargo.tar"),
      opened: path.join(root, "cargo"),
    };
  };

  const record: Staging["Service"]["record"] = Effect.fn("Staging.record")(function* (move, entry) {
    const place = at(move);
    yield* fileSystem.makeDirectory(place.root, { recursive: true, mode: 0o700 });
    const json = yield* encodeMove(entry);
    yield* fileSystem.writeFileString(place.record, json, { mode: 0o600 });
    return place;
  }, Effect.mapError(notStored));

  const landed: Staging["Service"]["landed"] = Effect.fn("Staging.landed")(
    function* (source, move) {
      return yield* threads.getThreadShell(yield* threadIdOf(source, move));
    },
    Effect.provideService(Digest.Digest, crypto),
    Effect.mapError(
      (cause) =>
        new StagingRefusedError({ status: 500, detail: "The threads could not be read.", cause }),
    ),
  );

  const recordOf = (move: string) =>
    fileSystem.readFileString(at(move).record).pipe(
      Effect.flatMap(decodeMove),
      Effect.orElseSucceed(() => null),
    );

  const requireOwner = Effect.fnUntraced(function* (move: string, sessionId: string) {
    const prepared = yield* recordOf(move);
    if (prepared === null) return yield* refuse(404, "This move was not prepared there.");
    if (prepared.sessionId !== sessionId) {
      return yield* refuse(403, "This move was prepared over another link.");
    }
  });

  const staged: Staging["Service"]["staged"] = Effect.fn("Staging.staged")(
    function* (move) {
      if (!isMoveId(move)) return null;
      const { archive, opened } = at(move);
      const manifest = yield* fileSystem
        .readFileString(path.join(opened, "manifest.json"))
        .pipe(Effect.flatMap(decodeManifest));
      const prepared = yield* recordOf(move);
      return prepared === null ? null : { move: prepared, manifest, archive, folder: opened };
    },
    Effect.orElseSucceed(() => null),
  );

  const discard: Staging["Service"]["discard"] = Effect.fn("Staging.discard")(
    function* (move) {
      yield* fileSystem.remove(at(move).root, { recursive: true, force: true });
    },
    Effect.ignoreCause({ log: true }),
  );

  const begin = Effect.fn("Staging.begin")(function* (
    move: string,
    sessionId: string,
    order: typeof Cargo.Order.Type,
  ) {
    const current = preparing.get(move);
    if ((current ?? (yield* recordOf(move)) ?? { sessionId }).sessionId !== sessionId) {
      return yield* refuse(403, "This move was prepared over another link.");
    }
    if (current !== undefined) return current.fiber;
    const fiber = yield* destination.prepare(order).pipe(
      Effect.tap(({ projectId, instanceId, roots }) =>
        record(move, {
          sessionId,
          source: order.source,
          kind: order.kind,
          projectId,
          instanceId,
          roots,
        }).pipe(
          Effect.mapError(
            ({ detail, cause }) => new Destination.DestinationError({ detail, cause }),
          ),
        ),
      ),
      Effect.forkIn(scope),
    );
    preparing.set(move, { sessionId, fiber });
    return fiber;
  });

  const prepare: Staging["Service"]["prepare"] = Effect.fn("Staging.prepare")(
    function* (move, sessionId, order) {
      if ((yield* landed(order.source, move)) !== null) return { state: "landed" };
      const sealed = yield* staged(move);
      if (sealed !== null) {
        yield* requireOwner(move, sessionId);
        return { state: "sealed", packed: sealed.manifest.packed };
      }
      const fiber = yield* locks.withLock(move, begin(move, sessionId, order));
      const ended = yield* Fiber.await(fiber).pipe(Effect.timeoutOption(answerWithin));
      if (Option.isNone(ended)) return { state: "working" };
      preparing.delete(move);
      if (Exit.isSuccess(ended.value)) {
        const { commits, missing } = ended.value.value;
        return { state: "ready", commits, missing };
      }
      yield* Effect.logWarning("peer-cargo.prepare-failed", { cause: ended.value.cause });
      return {
        state: "failed",
        message: Option.match(Cause.findErrorOption(ended.value.cause), {
          onNone: () => "The other machine could not get ready for the thread.",
          onSome: (error) => error.detail,
        }),
      };
    },
  );

  const receive: Staging["Service"]["receive"] = Effect.fn("Staging.receive")(
    function* (move, sessionId, part) {
      yield* requireOwner(move, sessionId);
      return yield* receivePart(at(move), DISK_RESERVE_BYTES, part);
    },
    (effect, move) => locks.withLock(move, effect),
    Effect.provideContext(services),
  );

  const seal: Staging["Service"]["seal"] = Effect.fn("Staging.seal")(
    function* (move, sessionId, sha256) {
      yield* requireOwner(move, sessionId);
      yield* openSealed(at(move), sha256, decodeManifest).pipe(
        Effect.tapError(({ status }) => (status < 500 ? discard(move) : Effect.void)),
      );
    },
    (effect, move) => locks.withLock(move, effect),
    Effect.provideContext(services),
  );

  const sweep = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const names = yield* fileSystem.readDirectory(directory).pipe(Effect.orElseSucceed(() => []));
    yield* Effect.forEach(
      names,
      (name) =>
        fileSystem.stat(path.join(directory, name)).pipe(
          Effect.flatMap(({ mtime }) =>
            now - (Option.getOrUndefined(mtime)?.getTime() ?? now) > ABANDONED_AFTER_MS
              ? discard(name)
              : Effect.void,
          ),
          Effect.ignore,
        ),
      { discard: true },
    );
  });
  yield* sweep.pipe(Effect.repeat(Schedule.spaced("1 hour")), Effect.forkScoped);

  return Staging.of({ landed, prepare, receive, seal, record, staged, discard });
});

export const layer = Layer.effect(Staging, make);
