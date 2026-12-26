import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { AuthSessionId, EnvironmentId, RpcClientId } from "@t3tools/contracts/baseSchemas";
import { ServerSelfUpdateError, type ServerSelfUpdateInput } from "@t3tools/contracts/server";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as HostPowerMonitor from "../background/HostPowerMonitor.ts";
import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as IdleUpdate from "./IdleUpdate.ts";
import { PinnedRuntimePreflightBlockedError } from "./pinnedRuntime.ts";
import * as ServerSelfUpdate from "./selfUpdate.ts";
import { SERVICE_LAUNCHER_PROTOCOL } from "./serviceProtocol.ts";

const NEXT = "99.0.1";

const layerTest = Layer.mergeAll(
  SqlitePersistence.layerMemory,
  BackgroundPolicy.layer.pipe(
    Layer.provide(Layer.effect(HostPowerMonitor.HostPowerMonitor, HostPowerMonitor.make())),
    Layer.provide(ServerSettings.layerTest()),
  ),
  ServerConfig.layerTest(process.cwd(), { prefix: "t3-idle-update-test-" }),
).pipe(Layer.provideMerge(NodeServices.layer));

const makeHarness = Effect.fn("test.makeIdleUpdateHarness")(function* (
  commit?: Effect.Effect<never, ServerSelfUpdateError>,
  stage: Effect.Effect<void, ServerSelfUpdateError> = Effect.void,
) {
  const steps = yield* Queue.unbounded<string>();
  const calls: Array<string> = [];
  const refused = new Set<string>();
  const terminal = { hasRunningSubprocess: false };
  const sweep = IdleUpdate.sweep(refused).pipe(
    Effect.provideService(TerminalManager.TerminalManager, {
      listMetadata: Queue.offer(steps, "checked").pipe(
        Effect.andThen(Effect.sync(() => [terminal])),
      ),
    } as unknown as TerminalManager.TerminalManager["Service"]),
    Effect.provideService(ServerSelfUpdate.ServerSelfUpdate, {
      update: ({ stageOnly, targetVersion }: ServerSelfUpdateInput) =>
        Effect.sync(() => {
          calls.push(`${stageOnly === true ? "stage" : "install"} ${targetVersion}`);
          return {
            targetVersion,
            method: "boot-service" as const,
            ...(commit === undefined ? {} : { desktopUpdateToken: "token" }),
          };
        }).pipe(Effect.tap(() => stage)),
      commitDesktopUpdate: (token) =>
        Effect.sync(() => calls.push(`commit ${token}`)).pipe(
          Effect.andThen(Queue.offer(steps, "committing")),
          Effect.andThen(commit ?? Effect.die("no desktop app")),
        ),
    }),
    Effect.provideService(
      HttpClient.HttpClient,
      HttpClient.make((request) =>
        Effect.succeed(
          HttpClientResponse.fromWeb(request, Response.json([{ tag_name: `v${NEXT}` }])),
        ),
      ),
    ),
    Effect.provideService(HostProcess.Environment, {}),
    Effect.provide(
      Logger.layer([Logger.make(({ message }) => Queue.offerUnsafe(steps, String(message)))], {
        mergeWithExisting: false,
      }),
    ),
  );
  const start = Effect.gen(function* () {
    const fiber = yield* Effect.forkScoped(sweep);
    expect(yield* Queue.take(steps)).toContain("Found an update");
    return fiber;
  });
  const passMinutes = (count: number) =>
    TestClock.adjust("1 minute").pipe(
      Effect.andThen(Queue.take(steps)),
      Effect.repeat({ times: count - 1 }),
    );
  return { steps, calls, terminal, sweep, start, passMinutes };
});

it.effect("installs a release after 15 minutes without work, and never a second time", () =>
  Effect.gen(function* () {
    const { calls, terminal, sweep, start, passMinutes } = yield* makeHarness();
    const sql = yield* SqlClient.SqlClient;
    const policy = yield* BackgroundPolicy.BackgroundPolicy;
    yield* sql`INSERT INTO orchestration_v2_projection_runs
      (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES ('run-1', 'thread-1', 1, 'codex', 'waiting', '2026-12-01', '{}')`;
    const fiber = yield* start;
    yield* passMinutes(20);
    yield* sql`UPDATE orchestration_v2_projection_runs SET status = 'completed'`;
    yield* passMinutes(14);
    terminal.hasRunningSubprocess = true;
    yield* passMinutes(1);
    terminal.hasRunningSubprocess = false;
    yield* passMinutes(14);
    yield* policy.reportClientActivity(AuthSessionId.make("session"), RpcClientId.make(1), {
      environmentId: EnvironmentId.make("environment"),
      clientId: "client",
      clientKind: "web",
      visible: true,
      focused: true,
      recentlyInteracted: true,
      scopes: [],
      ttlMs: 90_000,
      observedAt: yield* DateTime.now,
    });
    yield* passMinutes(15);
    expect(calls).toEqual([]);
    yield* passMinutes(1);
    yield* Fiber.join(fiber);
    expect(calls).toEqual([`stage ${NEXT}`, `install ${NEXT}`]);
    yield* sweep;
    expect(calls).toHaveLength(2);
  }).pipe(Effect.provide(layerTest)),
);

it.effect.each([
  {
    name: "a subagent",
    begin: `INSERT INTO orchestration_v2_projection_subagents
      (subagent_id, thread_id, parent_node_id, provider, origin, status, updated_at, payload_json)
      VALUES ('work', 'thread-1', 'node-1', 'claudeAgent', 'provider_native', 'running', '1970-01-01T00:30:00.000Z', '{}')`,
    end: "UPDATE orchestration_v2_projection_subagents SET status = 'completed'",
  },
  {
    name: "a background command",
    begin: `INSERT INTO orchestration_v2_projection_provider_threads
      (provider_thread_id, thread_id, provider, status, updated_at, payload_json)
      VALUES ('work', 'thread-1', 'claudeAgent', 'active', '1970-01-01T00:30:00.000Z', '{"pendingBackgroundTasks":[{"taskId":"build","kind":"command"}]}')`,
    end: "DELETE FROM orchestration_v2_projection_provider_threads",
  },
])(
  "waits for $name whose thread has ended its turn, for two silent hours at most",
  ({ begin, end }) =>
    Effect.gen(function* () {
      const { calls, start, passMinutes } = yield* makeHarness();
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe(begin);
      const fiber = yield* start;
      yield* passMinutes(60);
      yield* sql.unsafe(end);
      yield* passMinutes(14);
      yield* sql.unsafe(begin.replace("'work'", "'silent'"));
      yield* passMinutes(89);
      expect(calls).toEqual([]);
      yield* passMinutes(1);
      yield* Fiber.join(fiber);
      expect(calls).toEqual([`stage ${NEXT}`, `install ${NEXT}`]);
    }).pipe(Effect.provide(layerTest)),
);

it.effect("leaves a release alone that was rolled back, and says so once", () =>
  Effect.gen(function* () {
    const { steps, calls, sweep } = yield* makeHarness();
    const { baseDir } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    yield* fs.makeDirectory(`${baseDir}/runtime`);
    yield* fs.writeFileString(
      `${baseDir}/runtime/service-state.json`,
      JSON.stringify({
        protocol: SERVICE_LAUNCHER_PROTOCOL,
        activeVersion: "99.0.0",
        update: {
          id: "update-1",
          fromVersion: "99.0.0",
          targetVersion: NEXT,
          status: "rolled-back",
          reason: "prepared-timeout",
        },
      }),
    );
    yield* sweep;
    yield* sweep;
    expect(yield* Queue.takeAll(steps)).toEqual([expect.stringContaining("failed here before")]);
    expect(calls).toEqual([]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("tries a desktop install again only if the app refused it while still running", () =>
  Effect.gen(function* () {
    let commit: Effect.Effect<never, ServerSelfUpdateError> = new ServerSelfUpdateError({
      reason: "This desktop update is no longer prepared.",
    });
    const { steps, calls, sweep, start, passMinutes } = yield* makeHarness(
      Effect.suspend(() => commit),
    );
    const refused = yield* start;
    yield* passMinutes(15);
    yield* Fiber.join(refused).pipe(Effect.flip);
    yield* Queue.clear(steps);

    commit = Effect.never;
    const stopped = yield* start;
    yield* passMinutes(15);
    expect(yield* Queue.takeN(steps, 3)).toContain("committing");
    yield* Fiber.interrupt(stopped);
    yield* sweep;
    expect(calls).toEqual([`stage ${NEXT}`, "commit token", `stage ${NEXT}`, "commit token"]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("does not download a release again that the preflight refused", () =>
  Effect.gen(function* () {
    const { calls, sweep, start, passMinutes } = yield* makeHarness(
      undefined,
      new ServerSelfUpdateError({
        reason: "blocked",
        cause: new PinnedRuntimePreflightBlockedError({ version: NEXT, reason: "blocked" }),
      }),
    );
    const blocked = yield* start;
    yield* passMinutes(15);
    yield* Fiber.join(blocked).pipe(Effect.flip);
    yield* sweep;
    expect(calls).toEqual([`stage ${NEXT}`]);
  }).pipe(Effect.provide(layerTest)),
);
