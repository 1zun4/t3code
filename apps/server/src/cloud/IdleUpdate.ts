import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import packageJson from "../../package.json" with { type: "json" };
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as KeepAwake from "../background/KeepAwake.ts";
import { resolveNewestVersion } from "../cli/update.ts";
import * as ServerConfig from "../config.ts";
import { forkParked } from "../serverActivation.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import { PinnedRuntimePreflightBlockedError } from "./pinnedRuntime.ts";
import * as ServerSelfUpdate from "./selfUpdate.ts";
import * as ServiceLauncherClient from "./serviceLauncherClient.ts";
import {
  compareExactServiceVersions,
  parseServiceState,
  SERVICE_STATE_FILE,
} from "./serviceProtocol.ts";

const ATTEMPT_FILE = "idle-update";
const isPreflightBlocked = Schema.is(PinnedRuntimePreflightBlockedError);

const runtimePath = Effect.fnUntraced(function* (name: string) {
  const { baseDir } = yield* ServerConfig.ServerConfig;
  return (yield* Path.Path).join(baseDir, "runtime", name);
});

const readText = Effect.fnUntraced(function* (file: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.readFileString(file).pipe(Effect.orElseSucceed(() => ""));
});

const triedBefore = Effect.fn("IdleUpdate.triedBefore")(function* (version: string) {
  const update = parseServiceState(yield* readText(yield* runtimePath(SERVICE_STATE_FILE)))?.update;
  return (
    (update?.targetVersion === version && update.status !== "committed") ||
    (yield* readText(yield* runtimePath(ATTEMPT_FILE))) === version
  );
});

const hasBackgroundWork = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const since = DateTime.formatIso(DateTime.subtract(yield* DateTime.now, { hours: 2 }));
  const [row] = yield* sql<{ readonly active: number }>`
    SELECT (
      EXISTS (
        SELECT 1 FROM orchestration_v2_projection_subagents
        WHERE origin = 'provider_native'
          AND status IN ('pending', 'running', 'waiting')
          AND updated_at > ${since}
      )
      OR EXISTS (
        SELECT 1 FROM orchestration_v2_projection_provider_threads
          INDEXED BY orchestration_v2_projection_provider_threads_pending_tasks_idx
        WHERE CASE WHEN json_valid(payload_json)
          THEN json_array_length(payload_json, '$.pendingBackgroundTasks') > 0
          ELSE 0 END
          AND updated_at > ${since}
      )
    ) AS active
  `.pipe(NodeSqliteClient.readOnly);
  return row?.active === 1;
});

const hasWork = Effect.gen(function* () {
  const { stateDir } = yield* ServerConfig.ServerConfig;
  const path = yield* Path.Path;
  const policy = yield* BackgroundPolicy.BackgroundPolicy;
  const terminals = yield* TerminalManager.TerminalManager;
  const desktopSettings = yield* readText(path.join(stateDir, "desktop-settings.json"));
  const providerWork = (yield* KeepAwake.hasProviderWork) || (yield* hasBackgroundWork);
  const { leases } = yield* policy.snapshot;
  const sessions = yield* terminals.listMetadata;
  return (
    providerWork ||
    sessions.some((session) => session.hasRunningSubprocess) ||
    leases.some((lease) => lease.visible && lease.recentlyInteracted) ||
    /"wslBackendEnabled":\s*true/.test(desktopSettings)
  );
});

export const sweep = Effect.fnUntraced(function* (refused: Set<string>) {
  const found = yield* resolveNewestVersion("stable");
  if (compareExactServiceVersions(found, packageJson.version) <= 0 || refused.has(found)) return;
  if (yield* triedBefore(found)) {
    refused.add(found);
    return yield* Effect.logWarning("Not installing an update that failed here before.", {
      targetVersion: found,
    });
  }
  yield* Effect.logInfo("Found an update; it installs once this server is idle.", {
    targetVersion: found,
  });
  for (let quietMinutes = 0; quietMinutes < 15;) {
    yield* Effect.sleep("1 minute");
    quietMinutes = (yield* hasWork) ? 0 : quietMinutes + 1;
  }

  const targetVersion = yield* resolveNewestVersion("stable");
  const updates = yield* ServerSelfUpdate.ServerSelfUpdate;
  const prepared = yield* updates.update({ targetVersion, stageOnly: true }).pipe(
    Effect.tapError((error) =>
      Effect.sync(() => {
        if (isPreflightBlocked(error.cause)) refused.add(targetVersion);
      }),
    ),
  );
  if (yield* hasWork) return;

  const fs = yield* FileSystem.FileSystem;
  const attempt = yield* runtimePath(ATTEMPT_FILE);
  yield* fs.makeDirectory((yield* Path.Path).dirname(attempt), { recursive: true });
  yield* fs.writeFileString(attempt, targetVersion);
  yield* Effect.logInfo("Installing an update while idle.", { targetVersion });
  yield* (
    prepared.desktopUpdateToken === undefined
      ? updates.update({ targetVersion })
      : updates.commitDesktopUpdate(prepared.desktopUpdateToken)
  ).pipe(Effect.tapError(() => fs.remove(attempt)));
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const { desktopAppUpdate } = yield* ServerConfig.ServerConfig;
    const { managed } = yield* ServiceLauncherClient.ServiceLauncherClient;
    if (!managed && desktopAppUpdate !== true) return;
    const refused = new Set<string>();
    yield* Effect.sleep("5 minutes").pipe(
      Effect.andThen(
        sweep(refused).pipe(
          Effect.catchCause((cause) => Effect.logWarning("Idle update failed", { cause })),
          Effect.andThen(Effect.sleep("10 minutes")),
          Effect.forever,
        ),
      ),
      forkParked,
    );
  }),
);
