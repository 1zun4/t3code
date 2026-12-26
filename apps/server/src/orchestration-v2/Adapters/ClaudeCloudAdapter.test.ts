import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { ProviderSessionId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { ProviderAdapterRuntimePolicy } from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as EffectAcpErrors from "effect-acp/errors";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { claudeCloudFailure, createClaudeCloudAdapter } from "./ClaudeCloudAdapter.ts";

const layerTest = Layer.mergeAll(
  IdAllocator.layer,
  McpProviderSessions.layer,
  TestProviderHost.layer(),
  Layer.succeed(
    ProviderEventLoggers.ProviderEventLoggers,
    ProviderEventLoggers.NoOpProviderEventLoggers,
  ),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const AGENT = `
const { appendFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const { CLAUDE_CONFIG_DIR, LOG, T3CODE_PROVIDER_INSTANCE_ID } = process.env;
const log = (line) => appendFileSync(LOG, line + "\\n");
const configOptions = [
  { configId: "model", name: "Model", category: "model", type: "select", currentValue: "one",
    options: [{ value: "one", name: "One" }] },
  { configId: "ultracode", name: "Ultracode", type: "boolean", currentValue: false },
];
const answers = {
  initialize: () => ({
    protocolVersion: 2,
    info: { name: "cloud", version: "1" },
    capabilities: { session: {} },
  }),
  "session/new": () => ({ sessionId: "cloud-1", configOptions }),
  "session/set_config_option": ({ configId, value }) => {
    log(configId + " " + value);
    return { configOptions };
  },
};
log(T3CODE_PROVIDER_INSTANCE_ID + " " + CLAUDE_CONFIG_DIR);
createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params } = JSON.parse(line);
  if (id === undefined) return;
  const result = answers[method]?.(params) ?? {};
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result }) + "\\n");
});
`;

describe("ClaudeCloudAdapter", () => {
  it("a used-up plan is a limit with its reset, anything else an error of the provider", () => {
    const failure = (data?: unknown) =>
      claudeCloudFailure(
        new EffectAcpErrors.AcpRequestError({
          code: -32603,
          errorMessage: "You've hit your weekly limit",
          ...(data === undefined ? {} : { data }),
        }),
      );
    const spent = failure({ limit: true, resetsAt: "2026-12-30T22:00:00Z" });
    assert.equal(spent?.class, "usage_limit");
    assert.equal(spent?.resetAt, "2026-12-30T22:00:00.000Z");
    assert.equal(spent?.message, "You've hit your weekly limit");
    assert.equal(failure({ limit: true })?.class, "usage_limit");
    assert.equal(failure()?.class, "provider_error");
    assert.isUndefined(claudeCloudFailure(new Error("closed")));
  });

  it.effect("runs its agent as the account of the instance, with the options it knows", () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-cloud-" });
      const [agent, command, log] = ["agent.cjs", "start", "log"].map((name) =>
        path.join(directory, name),
      ) as [string, string, string];
      yield* fileSystem.writeFileString(agent, AGENT);
      yield* fileSystem.writeFileString(
        command,
        `#!/bin/sh\nexec "${process.execPath}" "${agent}"\n`,
      );
      yield* fileSystem.chmod(command, 0o700);
      const instanceId = ProviderInstanceId.make("claudeAgent_2");
      const adapter = yield* createClaudeCloudAdapter({
        instanceId,
        command,
        environment: { ...process.env, CLAUDE_CONFIG_DIR: "/second", LOG: log },
      });
      const session = yield* adapter.openSession({
        threadId: ThreadId.make("thread"),
        providerSessionId: ProviderSessionId.make("session"),
        modelSelection: {
          instanceId,
          model: "claude-next",
          options: [
            { id: "fastMode", value: true },
            { id: "ultracode", value: true },
            { id: "cloud", value: true },
          ],
        },
        runtimePolicy: ProviderAdapterRuntimePolicy.make({
          runtimeMode: "full-access",
          interactionMode: "default",
          cwd: directory,
        } as never),
      });
      assert.equal(session.driver, ProviderDriverKind.make("claudeAgent"));
      const [account, ...options] = (yield* fileSystem.readFileString(log)).trim().split("\n");
      assert.equal(account, "claudeAgent_2 /second");
      assert.deepEqual(options, ["model claude-next", "ultracode true"]);
    }).pipe(Effect.scoped, Effect.provide(layerTest)),
  );
});
