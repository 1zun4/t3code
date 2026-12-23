import { browserClientOs } from "../connection/clientMetadata";

interface Layer {
  readonly close: (() => void) | null;
}

let layers: ReadonlyArray<Layer> = [];
let closeWatcher: CloseWatcher | null = null;

function closeTopLayer(): void {
  closeWatcher = null;
  layers.at(-1)?.close?.();
  watchTopLayer();
}

function watchTopLayer(): void {
  if (!layers.at(-1)?.close) {
    closeWatcher?.destroy();
    closeWatcher = null;
  } else if (closeWatcher === null) {
    closeWatcher = new CloseWatcher();
    closeWatcher.addEventListener("close", closeTopLayer);
  }
}

function addLayer(layer: Layer): () => void {
  if (browserClientOs(navigator) !== "Android" || !("CloseWatcher" in window)) return () => {};
  layers = [...layers, layer];
  watchTopLayer();
  return () => {
    layers = layers.filter((other) => other !== layer);
    watchTopLayer();
  };
}

export function closeOnBack(close: () => void): () => void {
  return addLayer({ close });
}

export function navigateOnBack(): () => void {
  return addLayer({ close: null });
}
