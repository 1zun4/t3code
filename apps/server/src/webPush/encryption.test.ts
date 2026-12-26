import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import * as KeyAgreement from "effect/crypto/KeyAgreement";
import * as KeyFormat from "effect/crypto/KeyFormat";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";

import { encryptMessage } from "./encryption.ts";

it.effect("encrypts the example of RFC 8291 byte for byte", () =>
  Effect.gen(function* () {
    const keyAgreement = yield* KeyAgreement.KeyAgreement;
    const random = yield* SecureRandom.SecureRandom;
    const point = yield* Effect.fromResult(
      Base64Url.decode(
        "BP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A8",
      ),
    );
    const privateKey = yield* KeyFormat.decodePrivate(KeyFormat.jwk, KeyAgreement.ecdhP256, {
      kty: "EC",
      crv: "P-256",
      x: Base64Url.encode(point.slice(1, 33)),
      y: Base64Url.encode(point.slice(33)),
      d: "yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw",
    });
    const keyPair = {
      privateKey,
      publicKey: yield* KeyAgreement.publicKey(KeyAgreement.ecdhP256, point),
    };
    const salt = yield* Effect.fromResult(Base64Url.decode("DGv6ra1nlYgDCS1FRnbzlw"));

    const message = yield* encryptMessage(
      {
        p256dh:
          "BCVxsr7N_eNgVRqvHtD0zTZsEc6-VV-JvLexhqUzORcxaOzi6-AYWXvTBHm4bjyPjs7Vd8pZGH6SRpkNtoIAiw4",
        auth: "BTBZMqHH6r4Tts7J_aSIgg",
      },
      "When I grow up, I want to be a watermelon",
      0,
    ).pipe(
      Effect.provideService(KeyAgreement.KeyAgreement, {
        ...keyAgreement,
        generateKeyPair: () => Effect.succeed(keyPair as never),
      }),
      Effect.provideService(SecureRandom.SecureRandom, {
        ...random,
        randomBytes: () => Effect.succeed(salt),
      }),
    );

    expect(Base64Url.encode(message)).toBe(
      "DGv6ra1nlYgDCS1FRnbzlwAAEABBBP4z9KsN6nGRTbVYI_c7VJSPQTBtkgcy27mlmlMoZIIgDll6e3vCYLocInmYWAmS6TlzAC8wEqKK6PBru3jl7A_yl95bQpu6cVPTpK4Mqgkf1CXztLVBSt2Ks3oZwbuwXPXLWyouBWLVWGNWQexSgSxsj_Qulcy4a-fN",
    );
  }).pipe(Effect.provide(NodeCrypto.layer)),
);
