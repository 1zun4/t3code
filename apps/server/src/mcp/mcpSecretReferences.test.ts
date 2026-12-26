import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { McpServerName } from "@t3tools/contracts/agentTools";
import { SecretProviderId } from "@t3tools/contracts/secretReference";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { layerVault, vaultReference } from "../../testkit/SecretVault.ts";
import { withSecretReferences } from "./mcpSecretReferences.ts";

const variable = (name: string, reference: string) => ({
  name,
  value: "",
  sensitive: true,
  secret: { provider: SecretProviderId.make("work"), reference },
});

it.effect("fills every server's secrets together and names those two reads could not get", () =>
  Effect.gen(function* () {
    const reads: Array<ReadonlyArray<string>> = [];
    const secrets: Readonly<Record<string, string>> = {
      token: "abc\n",
      basic: "Basic eHk6eg==\n",
    };
    const resolver = SecretResolver.SecretResolver.of({
      label: (provider) => Effect.succeed(provider),
      invalidate: () => Effect.void,
      read: (references) =>
        Effect.sync(() => {
          reads.push(references.map(({ reference }) => reference));
          return references.map(({ reference }) => secrets[reference]);
        }),
    });
    const http = (name: string, headers: ReadonlyArray<ReturnType<typeof variable>>) => ({
      name: McpServerName.make(name),
      transport: { type: "http" as const, url: "https://mcp.example.test", headers },
    });
    const stdio = {
      name: McpServerName.make("local"),
      transport: {
        type: "stdio" as const,
        command: "local-mcp",
        args: [],
        env: [variable("AUTHORIZATION", "token")],
      },
    };

    const filled = yield* withSecretReferences(resolver, [
      http("bearer", [variable("authorization", "token"), variable("X-Key", "token")]),
      http("basic", [variable("Authorization", "basic")]),
      stdio,
      http("gone", [variable("X-Key", "token"), variable("Authorization", "missing")]),
    ]);

    const asked = ["token", "token", "basic", "token", "token", "missing"];
    assert.deepStrictEqual(reads, [asked, asked]);
    assert.deepStrictEqual(
      filled.map(({ server: { transport }, unreadable }) => [
        (transport.type === "http" ? transport.headers : transport.env).map(({ value }) => value),
        unreadable,
      ]),
      [
        [["Bearer abc", "abc"], []],
        [["Basic eHk6eg=="], []],
        [["abc\n"], []],
        [["abc", ""], ["Authorization"]],
      ],
    );
  }),
);

it.effect("asks again for a secret that could not be read before", () => {
  const vault = new Map<string, string>();
  const mail = {
    name: McpServerName.make("mail"),
    transport: {
      type: "http" as const,
      url: "https://mcp.example.test",
      headers: [variable("Authorization", "token")],
    },
  };
  return Effect.gen(function* () {
    const resolver = yield* SecretResolver.SecretResolver;
    const unreadable = withSecretReferences(resolver, [mail]).pipe(
      Effect.map((filled) => filled.flatMap((read) => read.unreadable)),
    );
    assert.deepStrictEqual(yield* unreadable, ["Authorization"]);
    assert.deepStrictEqual(yield* resolver.read([vaultReference("token")]), [undefined]);
    vault.set("token", "abc");
    assert.deepStrictEqual(yield* unreadable, []);
  }).pipe(
    Effect.provide(
      layerVault(vault).pipe(Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
    ),
  );
});
