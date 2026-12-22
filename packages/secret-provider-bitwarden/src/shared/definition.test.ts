import { describe, expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";

import { BitwardenSecretProviderConfig, definition } from "./definition.ts";

describe("Bitwarden definition", () => {
  it("accepts an item and a field, both by exact name", () => {
    for (const reference of [
      "bw://OpenAI/password",
      "bw://99ee88d2-6046-4ea7-92c2-acac464b1412/api key",
      "bw://Zugang (alt)/fields/Schlüssel",
    ]) {
      expect(definition.isReference(reference), reference).toBe(true);
    }
    for (const reference of [
      "",
      "bw://",
      "bw://item",
      "bw://item/",
      "bw:///password",
      "op://a/b/c",
    ]) {
      expect(definition.isReference(reference), reference).toBe(false);
    }
  });

  it("takes only https addresses and personal API keys", () => {
    const decode = Schema.decodeUnknownOption(BitwardenSecretProviderConfig);
    expect(decode({})).toMatchObject({
      value: { serverUrl: "", clientId: "", clientSecret: "", masterPassword: "" },
    });
    expect(decode({ serverUrl: " https://vault.example.com/bitwarden/ " })).toMatchObject({
      value: { serverUrl: "https://vault.example.com/bitwarden" },
    });
    for (const config of [
      { serverUrl: "http://vault.example.com" },
      { serverUrl: "https://user@vault.example.com" },
      { serverUrl: "vault.example.com" },
      { clientId: "organization.99ee88d2-6046-4ea7-92c2-acac464b1412" },
    ]) {
      expect(decode(config)._tag, JSON.stringify(config)).toBe("None");
    }
  });
});
