import { Array as Arr, Clock, Context, Effect, FileSystem, Layer, Option, Path, Schema, String as Str } from "effect"
import { MailConfig } from "../Mailbox.ts"
import { LanError } from "./Crypto.ts"
import { DEFAULT_PORT } from "./Wire.ts"

/** A pinned peer: paired once, trusted by fingerprint after. */
export const Peer = Schema.Struct({
  alias: Schema.String,
  fingerprint: Schema.String,
  signingKey: Schema.String,
  encryptionKey: Schema.String,
  host: Schema.String,
  port: Schema.Number,
  pairedAt: Schema.Number
})
export type Peer = typeof Peer.Type

/** A pairing request waiting for a person to match the code and click Accept. */
export const Pending = Schema.Struct({
  alias: Schema.String,
  fingerprint: Schema.String,
  signingKey: Schema.String,
  encryptionKey: Schema.String,
  host: Schema.String,
  port: Schema.Number,
  at: Schema.Number
})
export type Pending = typeof Pending.Type

export const LanConfigFile = Schema.Struct({
  enabled: Schema.Boolean,
  alias: Schema.String,
  port: Schema.Number
})
export type LanConfigFile = typeof LanConfigFile.Type

const PeersJson = Schema.fromJsonString(Schema.Array(Peer))
const PendingJson = Schema.fromJsonString(Schema.Array(Pending))
const ConfigJson = Schema.fromJsonString(LanConfigFile)

export const MAX_PENDING = 10
export const PENDING_TTL_MS = 24 * 3_600_000

/** The node's files, all under <root>/.lan: config.json, peers.json, pending.json, outbox/. */
export class LanStore extends Context.Service<LanStore, {
  readonly dir: string
  readonly outboxDir: string
  readonly config: Effect.Effect<Option.Option<LanConfigFile>, LanError>
  readonly setConfig: (config: LanConfigFile) => Effect.Effect<void, LanError>
  readonly peers: Effect.Effect<ReadonlyArray<Peer>, LanError>
  readonly setPeers: (peers: ReadonlyArray<Peer>) => Effect.Effect<void, LanError>
  /** Pending requests, dropping any older than 24 h. */
  readonly pending: Effect.Effect<ReadonlyArray<Pending>, LanError>
  readonly setPending: (pending: ReadonlyArray<Pending>) => Effect.Effect<void, LanError>
}>()("lanmail/lan/LanStore") {
  static readonly layer = Layer.effect(
    LanStore,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const config = yield* MailConfig
      const dir = path.join(config.root, ".lan")
      const fail = (what: string) => (e: unknown) => new LanError({ message: `${what}: ${e instanceof Error ? e.message : String(e)}` })

      const read = <A>(name: string, schema: Schema.Codec<A, string>) =>
        fs.readFileString(path.join(dir, name)).pipe(
          Effect.option,
          Effect.flatMap(Option.match({
            onNone: () => Effect.succeed(Option.none<A>()),
            onSome: (text) => Schema.decodeUnknownEffect(schema)(text).pipe(Effect.map(Option.some), Effect.mapError(fail(`Bad ${name}`)))
          }))
        )
      const writeFile = <A>(name: string, schema: Schema.Codec<A, string>, value: A) =>
        Effect.gen(function*() {
          const text = yield* Schema.encodeEffect(schema)(value).pipe(Effect.mapError(fail(`Cannot encode ${name}`)))
          const file = path.join(dir, name)
          yield* fs.makeDirectory(dir, { recursive: true }).pipe(Effect.mapError(fail(`Cannot create ${dir}`)))
          yield* fs.writeFileString(file + ".tmp", text).pipe(
            Effect.andThen(fs.rename(file + ".tmp", file)),
            Effect.mapError(fail(`Cannot write ${file}`))
          )
        })

      return LanStore.of({
        dir,
        outboxDir: path.join(dir, "outbox"),
        config: read("config.json", ConfigJson),
        setConfig: (c) => writeFile("config.json", ConfigJson, c),
        peers: Effect.map(read("peers.json", PeersJson), Option.getOrElse((): ReadonlyArray<Peer> => [])),
        setPeers: (p) => writeFile("peers.json", PeersJson, p),
        pending: Effect.gen(function*() {
          const now = yield* Clock.currentTimeMillis
          const all = Option.getOrElse(yield* read("pending.json", PendingJson), (): ReadonlyArray<Pending> => [])
          return Arr.filter(all, (p) => now - p.at < PENDING_TTL_MS)
        }),
        setPending: (p) => writeFile("pending.json", PendingJson, Arr.takeRight(p, MAX_PENDING))
      })
    })
  )
}

/** Finds a peer by alias, alias#fingerprint-prefix, or fingerprint prefix. Fails when the name matches none or several. */
export const findPeer = (peers: ReadonlyArray<Peer>, name: string): Effect.Effect<Peer, LanError> => {
  const [alias = name, prefix] = Str.split(name, "#")
  const matches = Arr.filter(peers, (p) =>
    prefix !== undefined ? p.alias === alias && p.fingerprint.startsWith(prefix) : p.alias === alias || p.fingerprint.startsWith(alias))
  return matches.length === 1 && matches[0] !== undefined
    ? Effect.succeed(matches[0])
    : Effect.fail(new LanError({
      message: matches.length === 0
        ? `No paired node "${name}" (lanmail lan status lists them)`
        : `"${name}" matches ${matches.length} nodes; add the fingerprint: ${Arr.join(Arr.map(matches, (p) => `${p.alias}#${p.fingerprint.slice(0, 8)}`), ", ")}`
    }))
}

export const defaultLanConfig = (alias: string): LanConfigFile => ({ enabled: true, alias, port: DEFAULT_PORT })
