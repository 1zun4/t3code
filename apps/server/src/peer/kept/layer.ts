import * as Layer from "effect/Layer";

import * as ThreadCommandExecutor from "../../orchestration-v2/ThreadCommandExecutor.ts";
import { layerPatientGit, layerStaging } from "../cargo/layer.ts";
import * as Logbook from "../cargo/Logbook.ts";
import * as Copying from "./Copying.ts";
import * as Shelf from "./Shelf.ts";
import * as Waking from "./Waking.ts";

export const layer = Layer.merge(
  Copying.layer.pipe(Layer.provide(Layer.merge(layerPatientGit, Logbook.layer))),
  Waking.layer.pipe(
    Layer.provideMerge(Shelf.layer),
    Layer.provide(Layer.merge(layerStaging, ThreadCommandExecutor.layer)),
  ),
);
