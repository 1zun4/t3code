import * as Schema from "effect/Schema";

import { EnvironmentId, NonNegativeInt, ProjectId, ThreadId } from "./baseSchemas.ts";

export const KeptMachine = Schema.Struct({
  environmentId: EnvironmentId,
  label: Schema.String,
  lastContactAt: Schema.DateTimeUtc,
  away: Schema.Boolean,
  threadCount: NonNegativeInt,
  problem: Schema.NullOr(Schema.String),
  canDelete: Schema.optionalKey(Schema.Boolean),
});
export type KeptMachine = typeof KeptMachine.Type;

export const KeptThread = Schema.Struct({
  threadId: ThreadId,
  title: Schema.String,
  projectTitle: Schema.String,
  lastActivityAt: Schema.DateTimeUtc,
  copiedAt: Schema.DateTimeUtc,
  folderCopiedAt: Schema.NullOr(Schema.DateTimeUtc),
  openedAs: Schema.NullOr(ThreadId),
  problem: Schema.NullOr(Schema.String),
});
export type KeptThread = typeof KeptThread.Type;

export const KeptThreadsOverview = Schema.Struct({
  copying: Schema.NullOr(
    Schema.Struct({
      copiedAt: Schema.NullOr(Schema.DateTimeUtc),
      remaining: NonNegativeInt,
      problem: Schema.NullOr(Schema.String),
    }),
  ),
  machines: Schema.Array(KeptMachine),
});
export type KeptThreadsOverview = typeof KeptThreadsOverview.Type;

export const KeptThreadsListInput = Schema.Struct({
  environmentId: EnvironmentId,
  threadId: Schema.optionalKey(ThreadId),
});
export type KeptThreadsListInput = typeof KeptThreadsListInput.Type;

export const KeptThreadsDeleteInput = Schema.Struct({ environmentId: EnvironmentId });
export type KeptThreadsDeleteInput = typeof KeptThreadsDeleteInput.Type;

export const KeptThreadOpenInput = Schema.Struct({
  environmentId: EnvironmentId,
  threadId: ThreadId,
});
export type KeptThreadOpenInput = typeof KeptThreadOpenInput.Type;

export const KeptThreadOpenResult = Schema.Struct({ threadId: ThreadId, projectId: ProjectId });
export type KeptThreadOpenResult = typeof KeptThreadOpenResult.Type;

export class KeptThreadError extends Schema.TaggedError<KeptThreadError>()("KeptThreadError", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}
