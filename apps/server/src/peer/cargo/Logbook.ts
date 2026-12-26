import { EnvironmentId, RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { OrchestrationV2LimitRecovery } from "@t3tools/contracts/orchestrationV2";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import type * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../../config.ts";
import * as Cargo from "./Cargo.ts";

const Neighbour = Schema.Struct({
  path: Schema.NullOr(Schema.String),
  branch: Schema.NullOr(Schema.String),
  reason: Schema.NullOr(Schema.String),
  title: Schema.String,
  within: Schema.NullOr(Schema.String),
  copies: Schema.Array(Schema.String),
});

export type Neighbour = typeof Neighbour.Type;

const Sent = Schema.Struct({ tip: Schema.String, tree: Schema.String });

const Folder = Schema.Struct({
  branch: Schema.NullOr(Schema.String),
  counterparts: Cargo.Counterparts,
  sent: Schema.optionalKey(
    Schema.Struct({ ...Sent.fields, files: Cargo.Counterpart.fields.files }),
  ),
});

export type Folder = typeof Folder.Type;

const Voyage = Schema.Struct({
  held: Schema.Array(RunId),
  interrupted: Schema.Array(RunId),
  stopped: Schema.Array(Schema.String),
  neighbours: Schema.Record(Schema.String, Neighbour),
  before: Schema.optionalKey(
    Schema.Struct({
      id: Schema.String,
      watched: Schema.Array(Schema.String),
      recovery: Schema.NullOr(OrchestrationV2LimitRecovery),
    }),
  ),
  unconfirmed: Schema.optionalKey(Schema.Record(Schema.String, EnvironmentId)),
  sent: Schema.optionalKey(Schema.Record(Schema.String, Sent)),
});

export type Voyage = typeof Voyage.Type;

const Pages = Schema.Struct({
  folders: Schema.Record(Schema.String, Folder),
  threads: Schema.Record(Schema.String, Voyage),
});
const encodePages = Schema.encodeEffect(Schema.fromJsonString(Pages));
const decodePages = Schema.decodeUnknownEffect(Schema.fromJsonString(Pages));

const BLANK: Voyage = { held: [], interrupted: [], stopped: [], neighbours: {} };
const isBlank = (entry: Voyage) =>
  Object.values(entry).every((part) => Object.keys(part).length === 0);

type WriteError = PlatformError.PlatformError | Schema.SchemaError;

export class Logbook extends Context.Service<
  Logbook,
  {
    readonly folders: Effect.Effect<typeof Pages.Type.folders>;
    readonly threads: Effect.Effect<typeof Pages.Type.threads>;
    readonly thread: (threadId: ThreadId) => Effect.Effect<Voyage>;
    readonly noteFolder: (folder: string, entry: Folder) => Effect.Effect<void, WriteError>;
    readonly noteThread: (
      threadId: ThreadId,
      edit: (entry: Voyage) => Voyage,
    ) => Effect.Effect<void, WriteError>;
  }
>()("t3/peer/cargo/Logbook") {}

const make = Effect.gen(function* () {
  const { stateDir } = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const writing = yield* Semaphore.make(1);
  const filePath = path.join(stateDir, "moves.json");

  const read = fileSystem.readFileString(filePath).pipe(
    Effect.flatMap(decodePages),
    Effect.orElseSucceed((): typeof Pages.Type => ({ folders: {}, threads: {} })),
  );
  const change = Effect.fn("Logbook.change")(
    function* (edit: (pages: typeof Pages.Type) => typeof Pages.Type) {
      const { folders, threads } = yield* read;
      const present = yield* Effect.filter(Object.entries(folders), ([folder]) =>
        fileSystem.exists(folder),
      );
      const contents = yield* encodePages(edit({ folders: Object.fromEntries(present), threads }));
      yield* writeFileStringAtomically({ filePath, contents });
    },
    Effect.provideService(FileSystem.FileSystem, fileSystem),
    Effect.provideService(Path.Path, path),
    Effect.uninterruptible,
    writing.withPermit,
  );

  const thread: Logbook["Service"]["thread"] = Effect.fn("Logbook.thread")(function* (threadId) {
    const { threads } = yield* read;
    return threads[threadId] ?? BLANK;
  });
  const noteFolder: Logbook["Service"]["noteFolder"] = Effect.fn("Logbook.noteFolder")(
    function* (folder, entry) {
      yield* change((pages) => ({ ...pages, folders: { ...pages.folders, [folder]: entry } }));
    },
  );
  const noteThread: Logbook["Service"]["noteThread"] = Effect.fn("Logbook.noteThread")(
    function* (threadId, edit) {
      yield* change(({ folders, threads }) => {
        const { [threadId]: entry = BLANK, ...others } = threads;
        const edited = edit(entry);
        return {
          folders,
          threads: isBlank(edited) ? others : { ...others, [threadId]: edited },
        };
      });
    },
  );

  return Logbook.of({
    folders: Effect.map(read, ({ folders }) => folders),
    threads: Effect.map(read, ({ threads }) => threads),
    thread,
    noteFolder,
    noteThread,
  });
});

export const layer = Layer.effect(Logbook, make);
