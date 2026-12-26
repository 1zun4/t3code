import { describe, expect, it } from "@effect/vitest";

import { definition } from "./definition.ts";

describe("Bitwarden Secrets Manager definition", () => {
  it("accepts a project and a name, or the ID of a secret", () => {
    for (const reference of [
      "bws://Web App/API_KEY",
      "bws://Web App/with/slashes",
      "bws://e325ea69-a3ab-4dff-836f-b02e013fe530/API_KEY",
      "bws://BE8E0AD8-d545-4017-a55a-b02f014d4158",
    ]) {
      expect(definition.isReference(reference), reference).toBe(true);
    }
    for (const reference of [
      "",
      "bws://",
      "bws://API_KEY",
      "bws:///API_KEY",
      "bw://item/password",
    ]) {
      expect(definition.isReference(reference), reference).toBe(false);
    }
  });
});
