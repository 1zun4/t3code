import * as Clock from "effect/Clock";
import * as Aead from "effect/crypto/Aead";
import * as Kdf from "effect/crypto/Kdf";
import * as KeyAgreement from "effect/crypto/KeyAgreement";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Signature from "effect/crypto/Signature";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Jwk from "effect/jose/Jwk";
import * as Jwt from "effect/jose/Jwt";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";

const utf8 = (text: string) => new TextEncoder().encode(text);

export const encryptMessage = Effect.fn("webPush.encryptMessage")(function* (
  browser: { readonly p256dh: string; readonly auth: string },
  plaintext: string,
  paddedLength: number,
) {
  const keyAgreement = yield* KeyAgreement.KeyAgreement;
  const kdf = yield* Kdf.Kdf;
  const aead = yield* Aead.Aead;
  const random = yield* SecureRandom.SecureRandom;
  const browserKey = yield* Effect.fromResult(Base64Url.decode(browser.p256dh));
  const authSecret = yield* Effect.fromResult(Base64Url.decode(browser.auth));
  const { privateKey, publicKey } = yield* keyAgreement.generateKeyPair(KeyAgreement.ecdhP256);
  const messageKey = yield* KeyAgreement.toBytes(publicKey);
  const sharedSecret = yield* keyAgreement.deriveSharedSecret(
    privateKey,
    yield* KeyAgreement.publicKey(KeyAgreement.ecdhP256, browserKey),
  );
  const inputKey = yield* kdf.derive(Kdf.hkdfSha256, sharedSecret, {
    salt: authSecret,
    info: Buffer.concat([utf8("WebPush: info\0"), browserKey, messageKey]),
    length: 32,
  });
  const salt = yield* random.randomBytes(16);
  const contentKey = yield* kdf.derive(Kdf.hkdfSha256, inputKey, {
    salt,
    info: utf8("Content-Encoding: aes128gcm\0"),
    length: 16,
  });
  const nonce = yield* kdf.derive(Kdf.hkdfSha256, inputKey, {
    salt,
    info: utf8("Content-Encoding: nonce\0"),
    length: 12,
  });
  const content = utf8(plaintext);
  const lastRecord = Uint8Array.of(2);
  const padding = Buffer.alloc(Math.max(0, paddedLength - content.length));
  const ciphertext = yield* aead.encrypt(
    yield* Aead.key(Aead.aes128Gcm, contentKey),
    Buffer.concat([content, lastRecord, padding]),
    { nonce },
  );
  const recordSize = Buffer.alloc(4);
  recordSize.writeUInt32BE(4_096);
  return Buffer.concat([
    salt,
    recordSize,
    Uint8Array.of(messageKey.length),
    messageKey,
    ciphertext,
  ]);
});

interface VapidKey {
  readonly privateKey: Jwk.PrivateKey;
  readonly publicKey: string;
}

export const vapidKeyOf = Effect.fn("webPush.vapidKeyOf")(function* (privateKey: Jwk.PrivateKey) {
  const signature = yield* Signature.Signature;
  const publicKey = yield* signature
    .publicKeyOf(privateKey.key)
    .pipe(Effect.flatMap(Signature.toBytes));
  return { privateKey, publicKey: Base64Url.encode(publicKey) } satisfies VapidKey;
});

const VapidClaims = Schema.Struct({ aud: Schema.String, exp: Schema.Int, sub: Schema.String });

export const vapidAuthorization = Effect.fn("webPush.vapidAuthorization")(function* (
  endpoint: string,
  { privateKey, publicKey }: VapidKey,
) {
  const now = yield* Clock.currentTimeMillis;
  const token = yield* Jwt.sign(
    VapidClaims,
    {
      aud: new URL(endpoint).origin,
      exp: Math.floor(now / 1_000) + 12 * 60 * 60,
      sub: "https://github.com/pingdotgg/t3code",
    },
    privateKey,
    { typ: "JWT" },
  );
  return `vapid t=${Redacted.value(token)}, k=${publicKey}`;
});
