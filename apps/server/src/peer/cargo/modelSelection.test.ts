import { expect, it } from "@effect/vitest";
import type { ProviderOptionSelection } from "@t3tools/contracts/model";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";

import { model } from "./Cargo.testkit.ts";
import { selectionOn } from "./modelSelection.ts";

const effort = (...levels: ReadonlyArray<string>) => ({
  id: "effort",
  label: "Effort",
  type: "select" as const,
  options: levels.map((id) => ({ id, label: id })),
  currentValue: "medium",
});
const cloud = { id: "cloud", label: "Cloud", type: "boolean" as const };
const claude = ProviderDriverKind.make("claudeAgent");
const here = {
  instanceId: ProviderInstanceId.make("claude"),
  driver: claude,
  models: [
    model("small", [effort("low", "medium")]),
    model("large", [effort("low", "medium", "max"), cloud]),
  ],
};
const selection = (
  name: string,
  options: ReadonlyArray<ProviderOptionSelection> = [],
  instance = "claude",
) => ({ instanceId: ProviderInstanceId.make(instance), model: name, options });
const max = { id: "effort", value: "max" };
const inCloud = { id: "cloud", value: true };

it("a model that is offered stays, with the options it has here", () => {
  const wanted = selection("large", [max, inCloud, { id: "retired", value: true }], "claude_2");
  expect(selectionOn(here, wanted, null)).toEqual(selection("large", [max, inCloud]));
  const small = selection("small", [max, inCloud]);
  expect(selectionOn(here, small, null)).toEqual(selection("small", [max]));
});

it("a model that is not offered gives way to the default one of the same instance", () => {
  const preferred = selection("large", [{ id: "effort", value: "low" }, inCloud]);
  expect(selectionOn(here, selection("older", [max]), preferred)).toEqual(
    selection("large", [max, inCloud]),
  );
  expect(selectionOn(here, selection("older"), preferred)).toEqual(preferred);
});

it("without such a default, the first model takes over, with levels it knows", () => {
  const elsewhere = selection("large", [], "codex");
  for (const preferred of [null, elsewhere, selection("gone")]) {
    expect(selectionOn(here, selection("older", [max, inCloud]), preferred)).toEqual(
      selection("small", [{ id: "effort", value: "medium" }]),
    );
  }
});

it("another agent's options are only taken over where they fit", () => {
  const other = ProviderDriverKind.make("acpRegistry");
  const wanted = selection("small", [max, { id: "mode", value: "yolo" }], "cloud");
  expect(selectionOn(here, wanted, null, other)).toEqual(
    selection("small", [{ id: "effort", value: "medium" }]),
  );
});

it("an agent that lists no models gets the thread's own", () => {
  const wanted = selection("anything", [max], "claude_2");
  expect(selectionOn({ ...here, models: [] }, wanted, null)).toEqual(selection("anything", [max]));
});
