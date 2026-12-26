import {
  EnvironmentId,
  IsoDateTime,
  NonNegativeInt,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import { ThreadGroup } from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpImportedMessage } from "@t3tools/contracts/orchestratorMcp";
import { ProviderInteractionMode, RuntimeMode } from "@t3tools/contracts/providerPolicy";
import * as Schema from "effect/Schema";

import * as Cargo from "../cargo/Cargo.ts";

export const ROUTE = "/api/peer/kept";
export const PROTOCOL = 1;

export const Hello = Schema.Struct({
  protocol: Schema.Int,
  boot: TrimmedNonEmptyString,
  label: Schema.String,
  held: Schema.Array(ThreadId),
  settled: Schema.Array(
    Schema.Struct({
      threadId: ThreadId,
      copy: Cargo.MoveId,
      outcome: Schema.Literals(["moved", "both", "deleted"]),
    }),
  ),
});
export type Hello = typeof Hello.Type;

export const Welcome = Schema.Struct({
  problem: Schema.NullOr(Schema.String),
  threads: Schema.Array(
    Schema.Union([
      Schema.Struct({ state: Schema.Literals(["released", "working"]), threadId: ThreadId }),
      Schema.Struct({
        state: Schema.Literals(["moved", "deleted"]),
        threadId: ThreadId,
        copy: Cargo.MoveId,
        movedTo: ThreadId,
        knownUntil: IsoDateTime,
      }),
    ]),
  ),
});
export type Welcome = typeof Welcome.Type;

export const Kept = Schema.Struct({
  threadId: ThreadId,
  stamp: Schema.String,
  folder: Schema.NullOr(Schema.String),
  session: Schema.Record(
    Cargo.InnerPath,
    Schema.Struct({ size: NonNegativeInt, sha256: Schema.String }),
  ),
});
export type Kept = typeof Kept.Type;
export const Inventory = Schema.Struct({ threads: Schema.Array(Kept) });

export const Seal = Schema.Struct({ sha256: Schema.String });

const { packed, checkout, session, from, stayed, stopped, subagents, waiting, pullRequests } =
  Cargo.Manifest.fields;

export const Session = Schema.Struct({
  ...session.members[0].fields,
  takenAt: IsoDateTime,
  files: Schema.Record(
    Cargo.InnerPath,
    Schema.Struct({ offset: NonNegativeInt, size: NonNegativeInt, sha256: Schema.String }),
  ),
});

export const Copy = Schema.Struct({
  stamp: Schema.String,
  isWhole: Schema.Boolean,
  takenAt: IsoDateTime,
  order: Cargo.Order,
  title: TrimmedNonEmptyString,
  group: Schema.NullOr(ThreadGroup),
  modelSelection: ModelSelection,
  runtimeMode: RuntimeMode,
  interactionMode: ProviderInteractionMode,
  lastActivityAt: IsoDateTime,
  messages: Schema.Array(OrchestratorMcpImportedMessage),
  from,
  stayed,
  stopped,
  subagents,
  waiting,
  pullRequests,
  folder: Schema.NullOr(
    Schema.Struct({
      id: Cargo.MoveId,
      stamp: Schema.String,
      bytes: NonNegativeInt,
      takenAt: IsoDateTime,
      packed,
      checkout,
      stayed,
    }),
  ),
  storedFolder: Schema.NullOr(Schema.Struct({ stamp: Schema.String, takenAt: IsoDateTime })),
  session: Schema.NullOr(Session),
});
export type Copy = typeof Copy.Type;

export const Goodbye = Schema.Struct({
  at: IsoDateTime,
  boot: TrimmedNonEmptyString,
  threads: Schema.Array(
    Schema.Struct({
      threadId: ThreadId,
      isBehind: Schema.Boolean,
      newer: Schema.NullOr(
        Schema.Struct({
          position: NonNegativeInt,
          messages: Schema.Array(OrchestratorMcpImportedMessage),
        }),
      ),
    }),
  ),
  children: Schema.Array(
    Schema.Struct({
      parentThreadId: ThreadId,
      environmentId: EnvironmentId,
      threadId: ThreadId,
      title: Schema.String,
    }),
  ),
});
export type Goodbye = typeof Goodbye.Type;
export const Farewell = Schema.Struct({ accepted: Schema.Array(ThreadId) });

export const Forget = Schema.Struct({ threads: Schema.Array(ThreadId) });
