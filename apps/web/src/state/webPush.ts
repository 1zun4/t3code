import { createEnvironmentRpcCommand } from "@t3tools/client-runtime/state/runtime";
import { WS_METHODS } from "@t3tools/contracts/rpc";

import { connectionAtomRuntime } from "../connection/runtime";

export const webPushEnvironment = {
  publicKey: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-data:web-push:public-key",
    tag: WS_METHODS.webPushPublicKey,
  }),
  setSubscription: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-data:web-push:set-subscription",
    tag: WS_METHODS.webPushSetSubscription,
  }),
  sendTest: createEnvironmentRpcCommand(connectionAtomRuntime, {
    label: "environment-data:web-push:send-test",
    tag: WS_METHODS.webPushSendTest,
  }),
};
