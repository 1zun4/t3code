import { SecretProviderId } from "@t3tools/contracts/secretReference";
import { SecretProviderKind } from "@t3tools/contracts/settings";
import * as Result from "effect/Result";
import { describe, expect, it } from "vite-plus/test";

import {
  draftFromSecretProvider,
  keptSecrets,
  secretProviderFromDraft,
} from "./SecretProviderDialog.logic";

describe("secretProviderFromDraft", () => {
  it("adds a provider keyed by its name and reports every field that blocks it", () => {
    const kind = SecretProviderKind.make("one_password");
    expect(
      secretProviderFromDraft(
        { kind, name: "  1Password!  ", values: { account: " my.1password.com " } },
        new Set(),
        { mode: "add" },
      ),
    ).toEqual(
      Result.succeed({
        id: "1password",
        config: {
          kind: "one_password",
          label: "1Password!",
          config: { account: "my.1password.com" },
        },
      }),
    );

    const values = { serverUrl: " https://vault.example.com ", masterPassword: " two words " };
    const vault = secretProviderFromDraft(
      { kind: SecretProviderKind.make("bitwarden"), name: "Vault", values },
      new Set(),
      { mode: "add" },
    );
    expect(Result.isSuccess(vault) && vault.success.config.config).toMatchObject({
      serverUrl: "https://vault.example.com",
      masterPassword: " two words ",
    });

    const blocked = secretProviderFromDraft(
      { kind, name: "1Password", values: { account: "--help" } },
      new Set(["1password"]),
      { mode: "add" },
    );
    expect(Result.isFailure(blocked) && Object.keys(blocked.failure).toSorted()).toEqual([
      "account",
      "name",
    ]);
  });

  it("keeps a saved secret until it is replaced, cleared or the account changes", () => {
    const saved = {
      kind: SecretProviderKind.make("bitwarden_secrets_manager"),
      label: "Work",
      config: { accessToken: "••••••", serverUrl: "https://vault.example.com" },
    };
    const target = { mode: "edit", id: SecretProviderId.make("work"), config: saved } as const;
    const draft = draftFromSecretProvider(saved);
    expect(draft.values).toEqual({ serverUrl: "https://vault.example.com" });
    const tokenFor = (values: typeof draft.values) => {
      const edited = { ...draft, values: { ...draft.values, ...values } };
      const result = secretProviderFromDraft(edited, new Set(["work"]), target);
      return [
        Result.isSuccess(result) &&
          (result.success.config.config as typeof saved.config).accessToken,
        keptSecrets(edited, target).has("accessToken"),
      ];
    };

    expect(tokenFor({})).toEqual(["••••••", true]);
    expect(tokenFor({ serverUrl: " https://vault.example.com/ " })).toEqual(["••••••", true]);
    expect(tokenFor({ accessToken: "0.new" })).toEqual(["0.new", false]);
    expect(tokenFor({ accessToken: "" })).toEqual(["", false]);
    expect(tokenFor({ serverUrl: "https://elsewhere.example.com" })).toEqual(["", false]);
  });
});
