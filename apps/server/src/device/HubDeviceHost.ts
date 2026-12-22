import { DeviceHostId, DeviceOperationError } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import { HttpClient } from "effect/http";

import * as ForkConfig from "../forkConfig.ts";
import * as DeviceHost from "./DeviceHost.ts";
import { makeDeviceHubOperations } from "./DeviceHubOperations.ts";

export const make = Effect.fn("HubDeviceHost.make")(function* (config: {
  readonly id: DeviceHostId;
  readonly label: string;
  readonly origin: string;
  readonly token: string;
}) {
  const http = yield* HttpClient.HttpClient;
  const hub = { origin: config.origin, token: config.token };
  const run: DeviceHost.DeviceHostReady["run"] = () =>
    Effect.succeed({ stdout: "", stderr: "This device hub runs no host commands.", code: 127 });
  const operations = makeDeviceHubOperations({
    hostId: config.id,
    ...hub,
    http,
    run,
    platformAvailable: (platform) => Effect.succeed(platform === "ios"),
  });
  const ready: DeviceHost.DeviceHostAgentReady = {
    nodePath: yield* HostProcess.ExecutablePath,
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
                cause: new Error(`${config.label} did not answer.`),
              }),
            ),
        }),
      ),
      endsDevices: true,
    },
  };
  return DeviceHost.DeviceHost.of({
    id: config.id,
    label: config.label,
    summary: Effect.succeed({
      id: config.id,
      label: config.label,
      kind: "eas",
      platforms: [],
      hubInstalled: true,
      agentDeviceInstalled: true,
    }),
    platformAvailability: Effect.fn("HubDeviceHost.platformAvailability")((platform) =>
      Effect.succeed({ platform, available: platform === "ios" }),
    ),
    ensureReady: Effect.fn("HubDeviceHost.ensureReady")(() => Effect.succeed(ready)),
    ensureAgentReady: Effect.fn("HubDeviceHost.ensureAgentReady")(() => Effect.succeed(ready)),
    current: Effect.succeed(ready),
    stopAgent: Effect.void,
    stop: Effect.void,
  });
});

export const fromConfig = Effect.fn("HubDeviceHost.fromConfig")(function* () {
  const { deviceHubs } = yield* ForkConfig.read();
  return yield* Effect.forEach(deviceHubs, ({ label, url, token }) => {
    const id = DeviceHostId.make(`hub-${label.toLowerCase().replace(/[^a-z0-9]+/g, "-")}`);
    return make({ id, label, origin: url.origin, token }).pipe(
      Effect.map((host) => [id, host] as const),
    );
  });
});
