import { DeviceOperationError, type HubDeviceHostConfig } from "@t3tools/contracts/device";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";

import { requireSettingsSecret } from "../secrets/settingsSecretValue.ts";
import * as DeviceHost from "./DeviceHost.ts";
import { makeDeviceHubOperations } from "./DeviceHubOperations.ts";

export const make = Effect.fn("HubDeviceHost.make")(function* (config: HubDeviceHostConfig) {
  const http = yield* HttpClient.HttpClient;
  const secrets = yield* SecretResolver.SecretResolver;
  const nodePath = yield* HostProcess.ExecutablePath;
  const { id, label } = config;
  const run: DeviceHost.DeviceHostReady["run"] = () =>
    Effect.succeed({ stdout: "", stderr: "This device hub runs no host commands.", code: 127 });
  let ready: DeviceHost.DeviceHostAgentReady | null = null;

  const ensureReady = Effect.fn("HubDeviceHost.ensureReady")(function* () {
    const hub = {
      origin: config.url.replace(/\/$/, ""),
      token: yield* requireSettingsSecret(secrets, config.token).pipe(
        Effect.mapError(
          (cause) =>
            new DeviceHost.DeviceHostError({ hostId: id, step: "reading its token", cause }),
        ),
      ),
    };
    const operations = makeDeviceHubOperations({
      hostId: id,
      ...hub,
      http,
      run,
      platformAvailable: (platform) => Effect.succeed(platform === "ios"),
      bootTimeout: Duration.minutes(10),
    });
    ready = {
      nodePath,
      hub,
      run,
      helpers: { serveSimAxSettings: null, serveSimCli: null },
      agentDevice: null,
      devices: {
        ...operations,
        list: operations.list.pipe(
          Effect.timeoutOrElse({
            duration: "10 seconds",
            orElse: () =>
              Effect.fail(
                new DeviceOperationError({
                  operation: "list",
                  reason: "request_failed",
                  cause: new Error(`${label} did not answer.`),
                }),
              ),
          }),
        ),
        endsDevices: true,
        fixedIdPlatforms: [],
      },
    };
    return ready;
  });

  return DeviceHost.DeviceHost.of({
    id,
    label,
    summary: Effect.succeed({
      id,
      label,
      kind: "hub",
      platforms: [],
      hubInstalled: true,
      agentDeviceInstalled: true,
    }),
    platformAvailability: Effect.fn("HubDeviceHost.platformAvailability")((platform) =>
      Effect.succeed({ platform, available: platform === "ios" }),
    ),
    ensureReady,
    ensureAgentReady: ensureReady,
    current: Effect.sync(() => ready),
    stopAgent: Effect.void,
    stop: Effect.void,
  });
});
