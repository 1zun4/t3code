import { assert, it } from "@effect/vitest";
import { McpServerName } from "@t3tools/contracts/agentTools";
import { SecretProviderId, type SecretReference } from "@t3tools/contracts/secretReference";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";

import { materializeMcpServerSecrets, planMcpServerSecrets } from "../mcpServerSecrets.ts";
import { gatewayStillAllows } from "./mcpGatewayPolicy.ts";

const settingsWith = (url: string, authorization: string, secret?: SecretReference) => ({
  ...DEFAULT_SERVER_SETTINGS,
  mcpServers: {
    [McpServerName.make("notes")]: {
      enabled: true,
      transport: {
        type: "http" as const,
        url,
        headers: [
          {
            name: "Authorization",
            value: authorization,
            sensitive: true,
            ...(secret && { secret }),
          },
        ],
      },
    },
  },
});

const routed = {
  name: McpServerName.make("notes"),
  transport: {
    type: "http" as const,
    url: "https://notes.example/mcp",
    headers: [{ name: "Authorization", value: "Bearer abc123", sensitive: true }],
  },
};

it("allows a route whose config is the configured one with its references expanded", () => {
  const thread = { projectId: null };
  // Sessions route the expanded config; settings keep the references.
  assert.isTrue(
    gatewayStillAllows(settingsWith("${NOTES_URL}", "Bearer ${TOKEN}"), thread, routed),
  );
  assert.isTrue(
    gatewayStillAllows(settingsWith("https://notes.example/mcp", "Bearer abc123"), thread, routed),
  );
  // A changed literal ends the route, as before.
  assert.isFalse(
    gatewayStillAllows(settingsWith("https://notes.example/mcp", "Bearer other"), thread, routed),
  );
  assert.isFalse(
    gatewayStillAllows(settingsWith("${NOTES_URL}", "Token ${TOKEN}"), thread, routed),
  );
});

it("allows a route on both sides of the save that moves a header to the secret store", () => {
  const typed = settingsWith("https://notes.example/mcp", "Bearer ${TOKEN}");
  const { settings: stored, changes } = planMcpServerSecrets(typed, typed);
  const saved = materializeMcpServerSecrets(
    stored,
    new Map(
      changes.flatMap((change) =>
        change.kind === "write" ? [[change.secretName, change.value]] : [],
      ),
    ),
  );
  const [header] = routed.transport.headers;
  const routedAfterSave = {
    ...routed,
    transport: { ...routed.transport, headers: [{ ...header!, valueRedacted: true }] },
  };
  const allows = (settings: typeof saved, route: typeof routed) =>
    gatewayStillAllows(settings, { projectId: null }, route);
  assert.isTrue(allows(saved, routed));
  assert.isTrue(allows(typed, routedAfterSave));
  assert.isTrue(allows(saved, routedAfterSave));
  assert.isFalse(allows(stored, routedAfterSave));
});

it("allows a route whose header was read from the secret its settings name", () => {
  const secret = { provider: SecretProviderId.make("work"), reference: "op://Work/Notes/token" };
  const [header] = routed.transport.headers;
  const filled = { ...routed.transport, headers: [{ ...header!, secret }] };
  const allows = (named: SecretReference | undefined) =>
    gatewayStillAllows(
      settingsWith("https://notes.example/mcp", "", named),
      { projectId: null },
      { ...routed, transport: filled },
    );
  assert.isTrue(allows(secret));
  assert.isFalse(allows({ ...secret, reference: "op://Work/Notes/other" }));
  assert.isFalse(allows(undefined));
});
