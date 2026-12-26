import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpRouter from "effect/http/HttpRouter";

import * as VcsProcess from "../../vcs/VcsProcess.ts";
import * as HandoffGit from "../handoff/HandoffGit.ts";
import type * as HandoffImport from "../handoff/HandoffImport.ts";
import type * as ThreadHandoff from "../handoff/ThreadHandoff.ts";
import { Allowance } from "./Allowance.ts";
import * as Arrival from "./Arrival.ts";
import * as Berths from "./Berths.ts";
import * as Departure from "./Departure.ts";
import * as Destination from "./Destination.ts";
import * as CargoHttp from "./http.ts";
import * as Logbook from "./Logbook.ts";
import * as Neighbours from "./neighbours.ts";
import * as Staging from "./Staging.ts";

export const layerStaging = Staging.layer.pipe(Layer.provideMerge(Destination.layer));

const layerPatientProcess = Layer.effect(
  VcsProcess.VcsProcess,
  Effect.map(VcsProcess.VcsProcess, (processes) =>
    VcsProcess.VcsProcess.of({
      run: Effect.fnUntraced(function* (input) {
        const { envOf, timeoutMs } = yield* Allowance;
        const env = { ...input.env, ...envOf?.(input.cwd) };
        return yield* processes.run({ ...input, env, ...(timeoutMs && { timeoutMs }) });
      }),
    }),
  ),
);

export const layerPatientGit = Layer.fresh(HandoffGit.layer).pipe(
  Layer.provide(layerPatientProcess),
);

const layerGit = Layer.effect(
  HandoffGit.HandoffGit,
  Effect.gen(function* () {
    return HandoffGit.HandoffGit.of({
      ...(yield* Departure.packing),
      ...(yield* Arrival.applying),
    });
  }),
).pipe(Layer.provide(layerPatientGit), Layer.provide(layerStaging));

const layerFolders = Berths.layer.pipe(
  Layer.provideMerge(layerGit),
  Layer.provideMerge(Logbook.layer),
);

export const wrap = <E, R>(
  stock: Layer.Layer<ThreadHandoff.ThreadHandoff | HandoffImport.HandoffImport, E, R>,
) =>
  Layer.merge(Departure.layer, Arrival.layer).pipe(
    Layer.provide(stock.pipe(Layer.provideMerge(layerFolders))),
    Layer.provide(layerStaging),
  );

export const layerNeighbours = Neighbours.layer.pipe(
  Layer.provide(HandoffGit.layer),
  Layer.provide(Logbook.layer),
);

export const layerHttp = CargoHttp.layer.pipe(
  HttpRouter.provideRequest(Layer.merge(layerStaging, Logbook.layer)),
);
