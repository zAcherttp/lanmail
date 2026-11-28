import { Config, Context, Effect, FileSystem, Layer, Option, Path, Result, Schema, String as Str } from "effect"
import { Aead, Digest, Kdf, KeyAgreement, SecureRandom, Signature } from "effect/crypto"
import { Base64 } from "effect/encoding"
import { Host } from "../Host.ts"

export class LanError extends Schema.TaggedError<LanError>()("LanError", {
  message: Schema.String
}) {}

const fail = (what: string) => (e: unknown) => new LanError({ message: `${what}: ${e instanceof Error ? e.message : String(e)}` })
const encoder = new TextEncoder()
const utf8 = (s: string) => encoder.encode(s)
export const b64 = (bytes: Uint8Array) => Base64.encode(bytes)
export const unb64 = (text: string) =>
  Result.match(Base64.decode(text), {
    onFailure: (e) => Effect.fail(new LanError({ message: `Bad base64: ${e.message}` })),
    onSuccess: Effect.succeed
  })
const concat = (...parts: ReadonlyArray<Uint8Array>) => {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0))
  parts.reduce((offset, p) => (out.set(p, offset), offset + p.length), 0)
  return out
}

// ---------------------------------------------------------------------------
// Identity: one per machine user, stored outside every mail root.
// ---------------------------------------------------------------------------

const IdentityFile = Schema.fromJsonString(Schema.Struct({
  v: Schema.Literal(1),
  signing: Schema.Struct({ public: Schema.String, private: Schema.String }),
  encryption: Schema.Struct({ public: Schema.String, private: Schema.String })
}))
type IdentityFile = typeof IdentityFile.Type

export interface PublicIdentity {
  readonly fingerprint: string
  /** Ed25519 public key, base64. */
  readonly signingKey: string
  /** X25519 public key, base64. */
  readonly encryptionKey: string
}

/** SHA-256 of the signing public key, hex: the node's identity on the LAN. */
export const fingerprintOf = Effect.fnUntraced(function*(signingKey: string) {
  const digest = yield* Digest.Digest
  return yield* digest.digestHex(Digest.sha256, yield* unb64(signingKey))
})

/** "3f9a 21c0 77be 05d1": the first 16 hex digits, grouped for people. */
export const showFingerprint = (fp: string) => Str.match(/.{1,4}/g)(fp.slice(0, 16)).pipe(Option.map((g) => g.join(" ")), Option.getOrElse(() => fp))

export class Identity extends Context.Service<Identity, PublicIdentity & {
  readonly sign: (data: Uint8Array) => Effect.Effect<Uint8Array, LanError>
  /** X25519 of this node's encryption key with a peer's (ephemeral) public key. */
  readonly agree: (publicKey: Uint8Array) => Effect.Effect<Uint8Array, LanError>
}>()("lanmail/lan/Identity") {
  /** Builds the service from stored keys. */
  static readonly fromFile = Effect.fnUntraced(function*(file: IdentityFile) {
    const fingerprint = yield* fingerprintOf(file.signing.public)
    const signing = yield* Signature.privateKey(Signature.ed25519, yield* unb64(file.signing.private)).pipe(Effect.mapError(fail("Bad signing key")))
    const encryption = yield* KeyAgreement.privateKey(KeyAgreement.x25519, yield* unb64(file.encryption.private)).pipe(Effect.mapError(fail("Bad encryption key")))
    const signer = yield* Signature.Signature
    const agreement = yield* KeyAgreement.KeyAgreement
    return Identity.of({
      fingerprint,
      signingKey: file.signing.public,
      encryptionKey: file.encryption.public,
      sign: (data) => signer.sign(signing, data).pipe(Effect.mapError(fail("Signing failed"))),
      agree: (bytes) =>
        KeyAgreement.publicKey(KeyAgreement.x25519, bytes).pipe(
          Effect.flatMap((pub) => agreement.deriveSharedSecret(encryption, pub)),
          Effect.mapError(fail("Key agreement failed"))
        )
    })
  })

  static readonly generate = Effect.gen(function*() {
    const signer = yield* Signature.Signature
    const agreement = yield* KeyAgreement.KeyAgreement
    const s = yield* signer.generateKeyPair(Signature.ed25519)
    const e = yield* agreement.generateKeyPair(KeyAgreement.x25519)
    return {
      v: 1 as const,
      signing: { public: b64(yield* Signature.toBytes(s.publicKey)), private: b64(yield* Signature.toBytes(s.privateKey)) },
      encryption: { public: b64(yield* KeyAgreement.toBytes(e.publicKey)), private: b64(yield* KeyAgreement.toBytes(e.privateKey)) }
    } satisfies IdentityFile
  }).pipe(Effect.mapError(fail("Cannot generate keys")))

  /** A fresh in-memory identity (tests, and the first run before it is saved). */
  static readonly layerGenerated = Layer.effect(Identity, Effect.flatMap(Identity.generate, Identity.fromFile))

  /**
   * The machine user's identity: LANMAIL_IDENTITY_DIR, else %APPDATA%/lanmail on Windows, else ~/.config/lanmail.
   * Created on first use (folder 0700, file 0600). Refuses to live inside the mail root, so copying a root never copies
   * an identity.
   */
  static readonly layer = (root: string) =>
    Layer.effect(
      Identity,
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const host = yield* Host
        const override = yield* Config.option(Config.String("LANMAIL_IDENTITY_DIR")).pipe(Effect.orElseSucceed(() => Option.none<string>()))
        const appData = yield* Config.option(Config.String("APPDATA")).pipe(Effect.orElseSucceed(() => Option.none<string>()))
        const dir = Option.getOrElse(
          Option.orElse(override, () => host.platform === "win32" ? Option.map(appData, (a) => path.join(a, "lanmail")) : Option.none()),
          () => path.join(host.home, ".config", "lanmail")
        )
        const relative = path.relative(path.resolve(root), path.resolve(dir))
        if (!relative.startsWith("..") && !path.isAbsolute(relative)) {
          return yield* new LanError({ message: `The identity folder ${dir} is inside the mail root; move it (LANMAIL_IDENTITY_DIR)` })
        }
        const file = path.join(dir, "identity.json")
        const existing = yield* fs.readFileString(file).pipe(Effect.option)
        const keys = yield* Option.match(existing, {
          onSome: (text) => Schema.decodeUnknownEffect(IdentityFile)(text).pipe(Effect.mapError(fail(`Bad ${file}`))),
          onNone: () =>
            Effect.gen(function*() {
              const fresh = yield* Identity.generate
              yield* fs.makeDirectory(dir, { recursive: true, mode: 0o700 }).pipe(Effect.mapError(fail(`Cannot create ${dir}`)))
              const text = yield* Schema.encodeEffect(IdentityFile)(fresh).pipe(Effect.mapError(fail("Cannot encode identity")))
              yield* fs.writeFileString(file, text, { mode: 0o600 }).pipe(Effect.mapError(fail(`Cannot write ${file}`)))
              return fresh
            })
        })
        return yield* Identity.fromFile(keys)
      })
    )
}

// ---------------------------------------------------------------------------
// Pairing code: "Match and click"
// ---------------------------------------------------------------------------

/**
 * The 6 digits both machines show while pairing: SHA-256 over both fingerprints (in a fixed order), first 8 bytes as a
 * number, mod 1,000,000. Swapping either key changes it, so a match proves both sides hold the keys the other sees.
 */
export const pairingCode = Effect.fnUntraced(function*(fpA: string, fpB: string) {
  const digest = yield* Digest.Digest
  const [lo, hi] = fpA < fpB ? [fpA, fpB] : [fpB, fpA]
  const hash = yield* digest.digest(Digest.sha256, utf8(`lanmail-pair-v1|${lo}|${hi}`))
  const n = Array.from(hash.slice(0, 8)).reduce((acc, byte) => acc * 256n + BigInt(byte), 0n) % 1_000_000n
  const digits = Str.padStart(6, "0")(n.toString())
  return `${digits.slice(0, 3)} ${digits.slice(3)}`
})

// ---------------------------------------------------------------------------
// Envelopes: signed and sealed, one per message ("Sealed envelopes")
// ---------------------------------------------------------------------------

export const Envelope = Schema.Struct({
  v: Schema.Literal(1),
  /** Sender fingerprint. */
  from: Schema.String,
  /** Recipient fingerprint. */
  to: Schema.String,
  sentAt: Schema.String,
  nonce: Schema.String,
  /** Ephemeral X25519 public key, base64. */
  ephemeral: Schema.String,
  /** ChaCha20-Poly1305 ciphertext of the message file, base64. */
  sealed: Schema.String,
  /** Ed25519 signature, base64. */
  sig: Schema.String
})
export type Envelope = typeof Envelope.Type

const INFO = utf8("lanmail v1")

const sealKey = Effect.fnUntraced(function*(shared: Uint8Array, nonce: Uint8Array) {
  const kdf = yield* Kdf.Kdf
  const bytes = yield* kdf.derive(Kdf.hkdfSha256, shared, { salt: nonce, length: 32, info: INFO })
  return yield* Aead.key(Aead.chacha20Poly1305, bytes)
})

const aadOf = (e: Pick<Envelope, "from" | "to" | "nonce">) => utf8(`lanmail1|${e.from}|${e.to}|${e.nonce}`)

const signedBytes = Effect.fnUntraced(function*(e: Omit<Envelope, "sig">) {
  const digest = yield* Digest.Digest
  const sealedHash = yield* digest.digest(Digest.sha256, yield* unb64(e.sealed))
  return concat(utf8(`lanmail1|${e.from}|${e.to}|${e.sentAt}|${e.nonce}|${e.ephemeral}|`), sealedHash)
})

/** Seals `plaintext` for `recipient` and signs it with this node's identity. */
export const seal = Effect.fn("lan.seal")(function*(recipient: PublicIdentity, plaintext: string, sentAt: string) {
  const identity = yield* Identity
  const random = yield* SecureRandom.SecureRandom
  const agreement = yield* KeyAgreement.KeyAgreement
  const aead = yield* Aead.Aead
  const ephemeral = yield* agreement.generateKeyPair(KeyAgreement.x25519)
  const recipientKey = yield* KeyAgreement.publicKey(KeyAgreement.x25519, yield* unb64(recipient.encryptionKey))
  const shared = yield* agreement.deriveSharedSecret(ephemeral.privateKey, recipientKey)
  const nonce = yield* random.randomBytes(12)
  const header = { v: 1 as const, from: identity.fingerprint, to: recipient.fingerprint, sentAt, nonce: b64(nonce) }
  const key = yield* sealKey(shared, nonce)
  const sealed = yield* aead.encrypt(key, utf8(plaintext), { nonce, aad: aadOf(header) })
  const unsigned = { ...header, ephemeral: b64(yield* KeyAgreement.toBytes(ephemeral.publicKey)), sealed: b64(sealed) }
  const sig = yield* identity.sign(yield* signedBytes(unsigned))
  return { ...unsigned, sig: b64(sig) } satisfies Envelope
}, Effect.mapError(fail("Cannot seal")))

const decoder = new TextDecoder()

/** Checks the sender's signature against its pinned key, then opens the envelope. Fails on any mismatch. */
export const open = Effect.fn("lan.open")(function*(envelope: Envelope, sender: PublicIdentity) {
  const identity = yield* Identity
  const signer = yield* Signature.Signature
  const aead = yield* Aead.Aead
  if (envelope.to !== identity.fingerprint) return yield* new LanError({ message: "Envelope is for another node" })
  if (envelope.from !== sender.fingerprint) return yield* new LanError({ message: "Envelope is from another node" })
  const { sig, ...unsigned } = envelope
  const senderKey = yield* Signature.publicKey(Signature.ed25519, yield* unb64(sender.signingKey))
  const valid = yield* signer.verify(senderKey, yield* unb64(sig), yield* signedBytes(unsigned))
  if (!valid) return yield* new LanError({ message: "Bad signature" })
  const nonce = yield* unb64(envelope.nonce)
  const shared = yield* identity.agree(yield* unb64(envelope.ephemeral))
  const key = yield* sealKey(shared, nonce)
  const plain = yield* aead.decrypt(key, yield* unb64(envelope.sealed), { nonce, aad: aadOf(envelope) })
  return decoder.decode(plain)
}, Effect.mapError((e) => e instanceof LanError ? e : fail("Cannot open")(e)))

/** Signs a small JSON-able statement (pairing answers) with this node's identity. */
export const signText = Effect.fnUntraced(function*(text: string) {
  return b64(yield* (yield* Identity).sign(utf8(text)))
})

export const verifyText = Effect.fnUntraced(function*(text: string, sig: string, signingKey: string) {
  const signer = yield* Signature.Signature
  const key = yield* Signature.publicKey(Signature.ed25519, yield* unb64(signingKey)).pipe(Effect.mapError(fail("Bad key")))
  return yield* signer.verify(key, yield* unb64(sig), utf8(text)).pipe(Effect.mapError(fail("Cannot verify")))
})

