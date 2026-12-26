import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import type { ServerProvider } from "@t3tools/contracts/server";
import {
  buildExplicitProviderOptionSelectionsFromDescriptors,
  createModelSelection,
  getProviderOptionDescriptors,
} from "@t3tools/shared/model";

const offered = (models: ServerProvider["models"], name: string) =>
  models.find(({ slug }) => slug === name) ??
  models.find(({ aliases }) =>
    aliases?.some((alias) => alias.toLowerCase() === name.toLowerCase()),
  );

export const selectionOn = (
  { driver, instanceId, models }: Pick<ServerProvider, "driver" | "instanceId" | "models">,
  wanted: ModelSelection,
  preferred: ModelSelection | null,
  wantedDriver: ProviderDriverKind = driver,
): ModelSelection => {
  const [first] = models;
  if (first === undefined) return { ...wanted, instanceId };
  const same = offered(models, wanted.model);
  if (same !== undefined && wantedDriver === driver) {
    const known = same.capabilities?.optionDescriptors;
    const options = wanted.options?.filter(({ id }) => known?.some((one) => one.id === id) ?? true);
    return createModelSelection(instanceId, wanted.model, options);
  }
  const usual = preferred?.instanceId === instanceId ? offered(models, preferred.model) : undefined;
  const { capabilities, slug } = same ?? usual ?? first;
  const selections = [
    ...(wanted.options ?? []),
    ...(slug === usual?.slug ? (preferred?.options ?? []) : []),
  ];
  return createModelSelection(
    instanceId,
    slug,
    buildExplicitProviderOptionSelectionsFromDescriptors(
      getProviderOptionDescriptors({ caps: capabilities ?? {}, selections }),
      selections,
    ),
  );
};
