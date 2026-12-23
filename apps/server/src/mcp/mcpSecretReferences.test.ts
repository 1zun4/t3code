import { assert, it } from "@effect/vitest";
import { McpServerName, SecretProviderId } from "@t3tools/contracts";
import * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Effect from "effect/Effect";

import { withSecretReferences } from "./mcpSecretReferences.ts";

const variable = (name: string, reference: string) => ({
  name,
  value: "",
  sensitive: true,
  secret: { provider: SecretProviderId.make("work"), reference },
});

it.effect("fills every server's secrets from one read and names those it could not read", () =>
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

    assert.deepStrictEqual(reads, [["token", "token", "basic", "token", "token", "missing"]]);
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
