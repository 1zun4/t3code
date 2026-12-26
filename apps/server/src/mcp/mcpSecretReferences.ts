import type { ResolvedMcpServer } from "@t3tools/contracts/agentTools";
import type { SecretReference } from "@t3tools/contracts/secretReference";
import type { ServerSettings } from "@t3tools/contracts/settings";
import type * as SecretResolver from "@t3tools/secret-provider-core/server/SecretResolver";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { mapTransportVariables, variablesOf } from "../mcpServerSecrets.ts";
import { gatewayCandidate, gatewayStillAllows } from "./mcpGatewayPolicy.ts";

const referenceKey = ({ provider, reference }: SecretReference) => `${provider}\u0000${reference}`;

const headerValue = (name: string, secret: string) => {
  const text = secret.trim();
  return name.toLowerCase() === "authorization" && !/\s/.test(text) ? `Bearer ${text}` : text;
};

export const withSecretReferences = Effect.fn("mcpSecretReferences.withSecretReferences")(
  function* (
    resolver: SecretResolver.SecretResolver["Service"],
    servers: ReadonlyArray<ResolvedMcpServer>,
    options?: { readonly holdUnreadable?: boolean },
  ) {
    const references = servers.flatMap((server) =>
      variablesOf(server).flatMap(({ variable }) => variable.secret ?? []),
    );
    let values = references.length === 0 ? [] : yield* resolver.read(references);
    const unread = references.filter((_, index) => !values[index]?.trim());
    if (unread.length > 0 && options?.holdUnreadable !== true) {
      yield* resolver.invalidate(unread);
      values = yield* resolver.read(references);
    }
    const secrets = new Map(
      references.map((reference, index) => [referenceKey(reference), values[index]]),
    );
    return servers.map((server) => {
      const unreadable: string[] = [];
      const transport = mapTransportVariables(server.transport, (kind, variable) => {
        if (variable.secret === undefined) return variable;
        const secret = secrets.get(referenceKey(variable.secret));
        if (secret === undefined || secret.trim() === "") {
          unreadable.push(variable.name);
          return variable;
        }
        return {
          ...variable,
          value: kind === "header" ? headerValue(variable.name, secret) : secret,
        };
      });
      return { server: { ...server, transport }, unreadable };
    });
  },
);

export const routeStillAllowed = Effect.fn("mcpSecretReferences.routeStillAllowed")(function* (
  resolver: Option.Option<SecretResolver.SecretResolver["Service"]>,
  settings: ServerSettings,
  thread: Parameters<typeof gatewayStillAllows>[1],
  upstream: Parameters<typeof gatewayStillAllows>[2],
) {
  if (!gatewayStillAllows(settings, thread, upstream)) return false;
  const configured = gatewayCandidate(settings, thread, upstream.name);
  if (configured === undefined || Option.isNone(resolver)) return true;
  const filled = yield* withSecretReferences(resolver.value, [configured], {
    holdUnreadable: true,
  });
  const routed = variablesOf(upstream);
  return filled.every(({ server }) =>
    variablesOf(server).every(
      ({ variable }, index) =>
        variable.secret === undefined ||
        variable.value === "" ||
        variable.value === routed[index]?.variable.value,
    ),
  );
});
