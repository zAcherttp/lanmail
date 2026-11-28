import { Array as Arr, Clock, Config, Context, Duration, Effect, Layer, Option, PubSub, Ref, Schedule, Schema, type Scope, Stream } from "effect"
import { Aead, Digest, Kdf, KeyAgreement, SecureRandom, Signature } from "effect/crypto"
import { Identity, LanError, signText, verifyText } from "./Crypto.ts"
import { LanNode } from "./Node.ts"
import { LanStore, type Nearby, type StaticPeer } from "./Store.ts"
import { LanTransport } from "./Transport.ts"
import { fingerprintOf } from "./Crypto.ts"

export const MULTICAST_GROUP = "239.255.77.77"
export const DISCOVERY_PORT = 53320
export const ANNOUNCE_EVERY = Duration.seconds(60)
/** A node not heard for 3 announcement intervals counts as gone. */
export const OFFLINE_AFTER = Duration.seconds(180)
/** At most one answer to announcements per 5 s, so a room of nodes starting together doesn't echo. */
export const REPLY_GAP = Duration.seconds(5)

/**
 * What a node says on the multicast group. Box names are never announced. `sig` (Ed25519 over the other fields) lets a
 * node that has pinned this fingerprint trust the new address; to anyone else the announcement is only a hint.
 */
export const Announcement = Schema.Struct({
  lanmail: Schema.Literal(1),
  alias: Schema.String,
  fingerprint: Schema.String,
  port: Schema.Number,
  announce: Schema.Boolean,
  at: Schema.Number,
  sig: Schema.String
})
export type Announcement = typeof Announcement.Type
const AnnouncementJson = Schema.fromJsonString(Announcement)

export const announcementText = (a: Omit<Announcement, "sig">) =>
  `lanmail-announce|${a.alias}|${a.fingerprint}|${a.port}|${a.announce}|${a.at}`

// ---------------------------------------------------------------------------
// The network under discovery: interfaces and one multicast channel
// ---------------------------------------------------------------------------

export interface NetInterface {
  readonly name: string
  readonly address: string
  /** VPN, WSL, Hyper-V, Docker, VM adapters: never announced on. */
  readonly virtual: boolean
}

export interface Datagram {
  readonly text: string
  readonly host: string
}

export interface MulticastChannel {
  readonly send: (text: string) => Effect.Effect<void, LanError>
  readonly incoming: Stream.Stream<Datagram, LanError>
}

/** Adapters that are not the LAN (the list follows t3code's startupAccess and the design's section 9). */
export const isVirtualInterface = (name: string) =>
  /docker|^br-|^veth|vethernet|wsl|hyper-v|virtualbox|vbox|vmware|vmnet|^utun|^tun|^tap|zerotier|tailscale|^ham/i.test(name)

export class LanNet extends Context.Service<LanNet, {
  /** Non-loopback IPv4 interfaces. */
  readonly interfaces: Effect.Effect<ReadonlyArray<NetInterface>>
  /** Joins the multicast group on `port` (on every LAN interface) for the scope. */
  readonly open: (port: number) => Effect.Effect<MulticastChannel, LanError, Scope.Scope>
}>()("lanmail/lan/LanNet") {}

/** One shared in-memory multicast group for tests; `net(host)` is what the node at `host` sees. */
export class MemoryMulticast extends Context.Service<MemoryMulticast, {
  readonly net: (host: string) => LanNet["Service"]
  /** Every datagram sent so far, oldest first. */
  readonly sent: Effect.Effect<ReadonlyArray<Datagram & { readonly port: number }>>
}>()("lanmail/lan/MemoryMulticast") {
  static readonly layer = Layer.effect(
    MemoryMulticast,
    Effect.gen(function*() {
      const bus = yield* PubSub.unbounded<Datagram & { readonly port: number }>()
      const log = yield* Ref.make<ReadonlyArray<Datagram & { readonly port: number }>>([])
      return MemoryMulticast.of({
        sent: Ref.get(log),
        net: (host) =>
          LanNet.of({
            interfaces: Effect.succeed([{ name: "eth0", address: host, virtual: false }]),
            open: (port) =>
              Effect.gen(function*() {
                const subscription = yield* PubSub.subscribe(bus)
                return {
                  send: (text) =>
                    Ref.update(log, (l) => [...l, { text, host, port }]).pipe(
                      Effect.andThen(PubSub.publish(bus, { text, host, port })),
                      Effect.asVoid
                    ),
                  incoming: Stream.fromSubscription(subscription).pipe(
                    Stream.filter((d) => d.port === port),
                    Stream.map(({ text, host: from }) => ({ text, host: from }))
                  )
                } satisfies MulticastChannel
              })
          })
      })
    })
  )
}

// ---------------------------------------------------------------------------
// Discovery: announce, listen, keep the nearby table, follow paired peers that move
// ---------------------------------------------------------------------------

export class Discovery extends Context.Service<Discovery, {
  /** Announces now and every interval, answers announcements, and records what it hears, until the scope ends. */
  readonly run: Effect.Effect<never, LanError, Scope.Scope>
  /** Nodes heard in the last 3 minutes (this process's view). */
  readonly nearby: Effect.Effect<ReadonlyArray<Nearby>>
  /** One round of /info to every static address (run also does this every interval). */
  readonly pollStatics: Effect.Effect<void>
}>()("lanmail/lan/Discovery") {
  static readonly layer = Layer.effect(
    Discovery,
    Effect.gen(function*() {
      const net = yield* LanNet
      const node = yield* LanNode
      const store = yield* LanStore
      const transport = yield* LanTransport
      type CryptoServices = Identity | Digest.Digest | Signature.Signature | KeyAgreement.KeyAgreement | Aead.Aead | Kdf.Kdf | SecureRandom.SecureRandom
      const context = yield* Effect.context<CryptoServices>()
      /** Runs a crypto step with the services captured when discovery was built. */
      const crypto = <A, E>(effect: Effect.Effect<A, E, CryptoServices>) => Effect.provideContext(effect, context)
      const port = yield* Config.withDefault(Config.Int("LANMAIL_LAN_DISCOVERY_PORT"), DISCOVERY_PORT).pipe(Effect.orElseSucceed(() => DISCOVERY_PORT))
      const everyMs = yield* Config.withDefault(Config.Int("LANMAIL_LAN_ANNOUNCE_MS"), Duration.toMillis(ANNOUNCE_EVERY)).pipe(
        Effect.orElseSucceed(() => Duration.toMillis(ANNOUNCE_EVERY))
      )
      const table = yield* Ref.make<ReadonlyMap<string, Nearby>>(new Map())
      /** The newest signed `at` accepted per paired fingerprint: an older or replayed announcement can't move a peer. */
      const lastAt = yield* Ref.make<ReadonlyMap<string, number>>(new Map())
      const lastReply = yield* Ref.make(Number.NEGATIVE_INFINITY)

      const fresh = Effect.gen(function*() {
        const now = yield* Clock.currentTimeMillis
        return Arr.filter([...(yield* Ref.get(table)).values()], (n) => now - n.lastSeen < Duration.toMillis(OFFLINE_AFTER))
      })

      const say = (channel: MulticastChannel, announce: boolean) =>
        Effect.gen(function*() {
          const me = yield* node.info
          const unsigned = { lanmail: 1 as const, alias: me.alias, fingerprint: me.fingerprint, port: me.port, announce, at: yield* Clock.currentTimeMillis }
          const sig = yield* crypto(signText(announcementText(unsigned)))
          const text = yield* Schema.encodeEffect(AnnouncementJson)({ ...unsigned, sig }).pipe(
            Effect.mapError((e) => new LanError({ message: `Cannot encode announcement: ${e.message}` }))
          )
          yield* channel.send(text)
        })

      /** A paired peer's signed, newer announcement from a new address moves it (DHCP), and resets its backoff. */
      const followPeer = (a: Announcement, host: string) =>
        Effect.gen(function*() {
          const peer = Arr.findFirst(yield* store.peers, (p) => p.fingerprint === a.fingerprint)
          if (Option.isNone(peer)) return
          if (a.at <= ((yield* Ref.get(lastAt)).get(a.fingerprint) ?? Number.NEGATIVE_INFINITY)) return
          const valid = yield* crypto(verifyText(announcementText(a), a.sig, peer.value.signingKey)).pipe(Effect.orElseSucceed(() => false))
          if (!valid) return
          yield* Ref.update(lastAt, (m) => new Map([...m, [a.fingerprint, a.at]]))
          yield* node.peerSeen(a.fingerprint, host, a.port)
        })

      const handle = (channel: MulticastChannel, me: string) => (d: Datagram) =>
        Effect.gen(function*() {
          const decoded = yield* Schema.decodeUnknownEffect(AnnouncementJson)(d.text).pipe(Effect.option)
          if (Option.isNone(decoded) || decoded.value.fingerprint === me) return
          const a = decoded.value
          const now = yield* Clock.currentTimeMillis
          yield* followPeer(a, d.host)
          yield* Ref.update(table, (m) => new Map([...m, [a.fingerprint, { alias: a.alias, fingerprint: a.fingerprint, host: d.host, port: a.port, lastSeen: now }]]))
          yield* store.setNearby(yield* fresh)
          if (a.announce && now - (yield* Ref.get(lastReply)) >= Duration.toMillis(REPLY_GAP)) {
            yield* Ref.set(lastReply, now)
            yield* say(channel, false)
          }
        }).pipe(Effect.catch((e) => Effect.logDebug(`lanmail discovery: ${e.message}`)))

      /**
       * One static address (lan add): ask it for /info. What answers is listed as nearby; if it's a paired peer with the
       * pinned key, the peer is followed to this address (the person chose it) and its backoff reset.
       */
      const pollStatic = (me: string) => (entry: StaticPeer) =>
        Effect.gen(function*() {
          const info = yield* transport.info(entry)
          if (info.fingerprint === me || (yield* crypto(fingerprintOf(info.signingKey))) !== info.fingerprint) return
          const now = yield* Clock.currentTimeMillis
          yield* Ref.update(table, (m) => new Map([...m, [info.fingerprint, { alias: info.alias, fingerprint: info.fingerprint, host: entry.host, port: entry.port, lastSeen: now }]]))
          yield* store.setNearby(yield* fresh)
          const peer = Arr.findFirst(yield* store.peers, (p) => p.fingerprint === info.fingerprint && p.signingKey === info.signingKey)
          if (Option.isSome(peer)) yield* node.peerSeen(info.fingerprint, entry.host, entry.port)
        }).pipe(Effect.catch((e) => Effect.logDebug(`lanmail static peer ${entry.host}: ${e.message}`)))

      const pollStatics = Effect.gen(function*() {
        const me = (yield* node.info).fingerprint
        yield* Effect.forEach(yield* store.statics, pollStatic(me), { concurrency: 4, discard: true })
      }).pipe(Effect.catch((e) => Effect.logDebug(`lanmail static peers: ${e.message}`)))

      const multicast = Effect.gen(function*() {
        const channel = yield* net.open(port)
        const me = yield* node.info
        const listen = channel.incoming.pipe(Stream.runForEach(handle(channel, me.fingerprint)))
        const announce = say(channel, true).pipe(
          Effect.catch((e) => Effect.logWarning(`lanmail discovery: ${e.message}`)),
          Effect.repeat(Schedule.spaced(Duration.millis(everyMs)))
        )
        yield* Effect.all([listen, announce], { concurrency: "unbounded", discard: true })
      }).pipe(
        // No multicast here (blocked, no interface): static peers and pairing by address still work.
        Effect.catch((e) => Effect.logWarning(`lanmail: multicast discovery off: ${e.message}`))
      )

      const run = Effect.gen(function*() {
        const statics = pollStatics.pipe(Effect.repeat(Schedule.spaced(Duration.millis(everyMs))))
        yield* Effect.all([multicast, statics], { concurrency: "unbounded", discard: true })
        return yield* Effect.never
      }).pipe(Effect.withSpan("Discovery.run"))

      return Discovery.of({ run, nearby: fresh, pollStatics })
    })
  )
}
