import { assert, describe, it } from "@effect/vitest"
import { NodeCrypto } from "@effect/platform-node"
import { Effect, Exit } from "effect"
import { Identity, open, pairingCode, seal, signText, verifyText } from "../../src/lan/Crypto.ts"

const makeIdentity = Effect.flatMap(Identity.generate, Identity.fromFile)
const as = (identity: Identity["Service"]) => Effect.provideService(Identity, identity)

describe("LAN crypto", () => {
  it.effect("a sealed envelope opens for its recipient with the sender's pinned key", () =>
    Effect.gen(function*() {
      const pc = yield* makeIdentity
      const mac = yield* makeIdentity
      const envelope = yield* seal(mac, "id: x\nfrom: bob\n\nhello mac", "2026-11-28T00:00:00Z").pipe(as(pc))
      assert.notInclude(envelope.sealed, "hello")
      assert.strictEqual(yield* open(envelope, pc).pipe(as(mac)), "id: x\nfrom: bob\n\nhello mac")
    }).pipe(Effect.provide(NodeCrypto.layer)))

  it.effect("tampering with the ciphertext, the header or the signature is refused", () =>
    Effect.gen(function*() {
      const pc = yield* makeIdentity
      const mac = yield* makeIdentity
      const envelope = yield* seal(mac, "secret", "t").pipe(as(pc))
      const flip = (s: string) => (s[0] === "A" ? "B" : "A") + s.slice(1)
      for (const bad of [{ ...envelope, sealed: flip(envelope.sealed) }, { ...envelope, sentAt: "later" }, { ...envelope, sig: flip(envelope.sig) }, { ...envelope, nonce: flip(envelope.nonce) }]) {
        assert.isTrue(Exit.isFailure(yield* Effect.exit(open(bad, pc).pipe(as(mac)))))
      }
    }).pipe(Effect.provide(NodeCrypto.layer)))

  it.effect("an envelope for another node, or checked against the wrong sender, is refused", () =>
    Effect.gen(function*() {
      const pc = yield* makeIdentity
      const mac = yield* makeIdentity
      const eve = yield* makeIdentity
      const envelope = yield* seal(mac, "x", "t").pipe(as(pc))
      assert.isTrue(Exit.isFailure(yield* Effect.exit(open(envelope, pc).pipe(as(eve)))), "not for eve")
      assert.isTrue(Exit.isFailure(yield* Effect.exit(open(envelope, eve).pipe(as(mac)))), "eve's key doesn't verify pc's signature")
      const forged = yield* seal(mac, "x", "t").pipe(as(eve))
      assert.isTrue(Exit.isFailure(yield* Effect.exit(open({ ...forged, from: pc.fingerprint }, pc).pipe(as(mac)))), "eve can't sign as pc")
    }).pipe(Effect.provide(NodeCrypto.layer)))

  it.effect("both machines compute the same 6-digit pairing code; another key gives another code", () =>
    Effect.gen(function*() {
      const pc = yield* makeIdentity
      const mac = yield* makeIdentity
      const eve = yield* makeIdentity
      const a = yield* pairingCode(pc.fingerprint, mac.fingerprint)
      assert.match(a, /^\d{3} \d{3}$/)
      assert.strictEqual(yield* pairingCode(mac.fingerprint, pc.fingerprint), a)
      assert.notStrictEqual(yield* pairingCode(eve.fingerprint, mac.fingerprint), a)
    }).pipe(Effect.provide(NodeCrypto.layer)))

  it.effect("signed statements verify only with the signer's key", () =>
    Effect.gen(function*() {
      const pc = yield* makeIdentity
      const mac = yield* makeIdentity
      const sig = yield* signText("accepted").pipe(as(pc))
      assert.isTrue(yield* verifyText("accepted", sig, pc.signingKey))
      assert.isFalse(yield* verifyText("accepted", sig, mac.signingKey))
      assert.isFalse(yield* verifyText("rejected", sig, pc.signingKey))
    }).pipe(Effect.provide(NodeCrypto.layer)))
})
