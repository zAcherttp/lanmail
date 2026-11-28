import { Array as Arr, Clock, Context, DateTime, Duration, Effect, FileSystem, Layer, Option, Path, Random, Ref, Schedule, String as Str } from "effect"
import { Aead, Digest, Kdf, KeyAgreement, SecureRandom, Signature } from "effect/crypto"
import { Mailbox } from "../Mailbox.ts"
import { isRemote, Message, parse, parseAddress, render, subjectOf } from "../Message.ts"
import { Identity, LanError, fingerprintOf, open, pairingCode, seal, showFingerprint, signText, verifyText } from "./Crypto.ts"
import { findPeer, LanStore, type LanConfigFile, type Peer, type Pending } from "./Store.ts"
import { type LanHandlers, LanTransport } from "./Transport.ts"
import { acceptanceText, type DeliverResult, type Endpoint, type Info, type PairAnswer, type PairRequest, type UnpairNotice, type UnpairResult, unpairText } from "./Wire.ts"

export const HOP_CAP = 5
export const OUTBOX_EXPIRY = Duration.days(3)
export const BACKOFF_MIN = Duration.seconds(2)
export const BACKOFF_MAX = Duration.minutes(5)

export interface OutboxItem {
  readonly node: string
  readonly id: string
}

export interface FlushReport {
  readonly delivered: ReadonlyArray<OutboxItem>
  readonly bounced: ReadonlyArray<OutboxItem>
  readonly waiting: ReadonlyArray<OutboxItem & { readonly reason: string }>
}

/** Rewrites addresses from the sender's point of view to ours: its local boxes become box@sender, ours become local. */
const localize = (message: Message, sender: string, me: { readonly alias: string; readonly fingerprint: string }) => {
  const one = (a: string) => {
    if (!isRemote(a)) return `${a}@${sender}`
    const p = parseAddress(a)
    const ours = Option.contains(p.node, me.alias) && Option.match(p.fingerprint, { onNone: () => true, onSome: (f) => me.fingerprint.startsWith(f) })
    return ours ? p.box : a
  }
  return {
    from: isRemote(message.from) ? message.from : `${message.from}@${sender}`,
    to: Arr.map(message.to, one),
    ...(message.cc === undefined ? {} : { cc: Arr.map(message.cc, one) }),
    ...(message.reply_to === undefined ? {} : { reply_to: one(message.reply_to) })
  }
}

/** One node: answers other nodes (handlers), pairs ("Match and click"), and delivers the outbox. */
export class LanNode extends Context.Service<LanNode, {
  readonly handlers: LanHandlers
  readonly info: Effect.Effect<Info, LanError>
  /** Fetches a node's info, sends our pairing request, and returns the 6-digit code both machines show. */
  readonly requestPair: (to: Endpoint) => Effect.Effect<{ readonly info: Info; readonly code: string }, LanError>
  /** Waits until the other node's person clicks Accept, then pins it. */
  readonly awaitPaired: (to: Endpoint, info: Info, timeout: Duration.Input) => Effect.Effect<Peer, LanError>
  readonly pending: Effect.Effect<ReadonlyArray<Pending & { readonly code: string }>, LanError>
  readonly accept: (name: string) => Effect.Effect<Peer, LanError>
  readonly reject: (name: string) => Effect.Effect<void, LanError>
  /** Unpairs locally, then tells the peer (signed) so it stops sending at once. `notified` is false when it was unreachable. */
  readonly forget: (name: string) => Effect.Effect<{ readonly peer: Peer; readonly notified: boolean }, LanError>
  readonly peers: Effect.Effect<ReadonlyArray<Peer>, LanError>
  /** A paired peer was heard (verified) at host:port: remember the address and retry its outbox now. */
  readonly peerSeen: (fingerprint: string, host: string, port: number) => Effect.Effect<void, LanError>
  /** One delivery pass over the outbox (respecting each node's backoff). */
  readonly flushOutbox: Effect.Effect<FlushReport, LanError>
  /** Delivers the outbox forever: a pass every 2 s. */
  readonly runOutbox: Effect.Effect<never, never>
  readonly outbox: Effect.Effect<ReadonlyArray<{ readonly node: string; readonly count: number }>, LanError>
}>()("lanmail/lan/LanNode") {
  static readonly layer = Layer.effect(
    LanNode,
    Effect.gen(function*() {
      const identity = yield* Identity
      const store = yield* LanStore
      const transport = yield* LanTransport
      const mailbox = yield* Mailbox
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      type CryptoServices =
        | Identity
        | Digest.Digest
        | Signature.Signature
        | KeyAgreement.KeyAgreement
        | Aead.Aead
        | Kdf.Kdf
        | SecureRandom.SecureRandom
      const context = yield* Effect.context<CryptoServices>()
      /** Runs a crypto step with the services captured when the node was built. */
      const crypto = <A, E>(effect: Effect.Effect<A, E, CryptoServices>) => Effect.provideContext(effect, context)
      const backoff = yield* Ref.make<ReadonlyMap<string, { readonly failures: number; readonly nextAt: number }>>(new Map())

      const config: Effect.Effect<LanConfigFile, LanError> = store.config.pipe(
        Effect.flatMap(Option.match({
          onNone: () => Effect.fail(new LanError({ message: "LAN is off: run lanmail lan enable" })),
          onSome: Effect.succeed
        }))
      )

      const info = Effect.map(config, (c): Info => ({
        lanmail: 1,
        alias: c.alias,
        fingerprint: identity.fingerprint,
        signingKey: identity.signingKey,
        encryptionKey: identity.encryptionKey,
        port: c.port
      }))

      const signedAcceptance = (requester: string) =>
        Effect.gen(function*(): Effect.fn.Return<PairAnswer, LanError> {
          return { state: "accepted", info: yield* info, sig: yield* crypto(signText(acceptanceText(identity.fingerprint, requester))) }
        })

      // --- handlers: what other nodes may ask ---------------------------------------------------------------------

      const handlePair = Effect.fn("LanNode.handlePair")(function*(request: PairRequest, from: string) {
        const fingerprint = yield* crypto(fingerprintOf(request.signingKey))
        if (Arr.some(yield* store.peers, (p) => p.fingerprint === fingerprint)) return yield* signedAcceptance(fingerprint)
        const at = yield* Clock.currentTimeMillis
        const entry: Pending = { alias: request.alias, fingerprint, signingKey: request.signingKey, encryptionKey: request.encryptionKey, host: from, port: request.port, at }
        yield* store.setPending([...Arr.filter(yield* store.pending, (p) => p.fingerprint !== fingerprint), entry])
        return { state: "pending" } satisfies PairAnswer
      })

      const handlePairStatus = Effect.fn("LanNode.handlePairStatus")(function*(fingerprint: string) {
        if (Arr.some(yield* store.peers, (p) => p.fingerprint === fingerprint)) return yield* signedAcceptance(fingerprint)
        const waiting = Arr.some(yield* store.pending, (p) => p.fingerprint === fingerprint)
        return { state: waiting ? "pending" : "unknown" } satisfies PairAnswer
      })

      const refused = (reason: string): DeliverResult => ({ status: "refused", reason })

      const handleDeliver = Effect.fn("LanNode.handleDeliver")(function*(envelope: import("./Crypto.ts").Envelope, from: string) {
        const me = yield* config
        const peer = Arr.findFirst(yield* store.peers, (p) => p.fingerprint === envelope.from)
        // "Refuse it": nothing from an unpaired node is stored.
        if (Option.isNone(peer)) return refused("not paired")
        const text = yield* crypto(open(envelope, peer.value)).pipe(Effect.option)
        if (Option.isNone(text)) return refused("bad envelope")
        const parsed = yield* parse(text.value, { id: "remote", to: "remote" }).pipe(Effect.option)
        if (Option.isNone(parsed)) return refused("bad message")
        const message = parsed.value
        if ((message.received ?? []).length >= HOP_CAP) return refused("too many hops")
        const now = DateTime.formatIso(yield* DateTime.now)
        const received = `from ${peer.value.alias} (${showFingerprint(peer.value.fingerprint)}) by ${me.alias}, ${now}`
        const local = new Message({
          ...message,
          ...localize(message, peer.value.alias, { alias: me.alias, fingerprint: identity.fingerprint }),
          received: [...(message.received ?? []), received],
          lan_verified: peer.value.fingerprint
        })
        const status = yield* mailbox.receive(local).pipe(Effect.mapError((e) => new LanError({ message: e.message })))
        // The peer may have moved (DHCP): remember where it last spoke from.
        if (from !== peer.value.host && Str.isNonEmpty(from)) {
          yield* store.setPeers(Arr.map(yield* store.peers, (p) => p.fingerprint === peer.value.fingerprint ? { ...p, host: from } : p))
        }
        return { status } satisfies DeliverResult
      })

      const handlers: LanHandlers = {
        info,
        pair: handlePair,
        pairStatus: handlePairStatus,
        deliver: (envelope, from) => handleDeliver(envelope, from),
        unpair: (notice) => handleUnpair(notice)
      }

      // --- pairing: "Match and click" ------------------------------------------------------------------------------

      const pin = Effect.fnUntraced(function*(peerInfo: Info, host: string) {
        const at = yield* Clock.currentTimeMillis
        const peer: Peer = {
          alias: peerInfo.alias, fingerprint: peerInfo.fingerprint, signingKey: peerInfo.signingKey,
          encryptionKey: peerInfo.encryptionKey, host, port: peerInfo.port, pairedAt: at
        }
        yield* store.setPeers([...Arr.filter(yield* store.peers, (p) => p.fingerprint !== peer.fingerprint), peer])
        yield* Ref.update(backoff, (m) => new Map([...m].filter(([k]) => !k.startsWith(peer.alias))))
        return peer
      })

      const checkedInfo = (peerInfo: Info) =>
        crypto(fingerprintOf(peerInfo.signingKey)).pipe(
          Effect.flatMap((fp) => fp === peerInfo.fingerprint ? Effect.succeed(peerInfo) : Effect.fail(new LanError({ message: "The node's fingerprint doesn't match its key" })))
        )

      const verifyAcceptance = (answer: PairAnswer, expected: Info) =>
        Effect.gen(function*() {
          if (answer.state !== "accepted" || answer.info === undefined || answer.sig === undefined) return false
          if (answer.info.fingerprint !== expected.fingerprint || answer.info.signingKey !== expected.signingKey) return false
          return yield* crypto(verifyText(acceptanceText(expected.fingerprint, identity.fingerprint), answer.sig, expected.signingKey))
        })

      const requestPair = Effect.fn("LanNode.requestPair")(function*(to: Endpoint) {
        const me = yield* info
        const theirs = yield* checkedInfo(yield* transport.info(to))
        const code = yield* crypto(pairingCode(me.fingerprint, theirs.fingerprint))
        const answer = yield* transport.pair(to, { lanmail: 1, alias: me.alias, signingKey: me.signingKey, encryptionKey: me.encryptionKey, port: me.port })
        if (yield* verifyAcceptance(answer, theirs)) yield* pin(theirs, to.host)
        return { info: theirs, code }
      })

      const awaitPaired = Effect.fn("LanNode.awaitPaired")(function*(to: Endpoint, theirs: Info, timeout: Duration.Input) {
        const poll: Effect.Effect<Peer, LanError> = Effect.suspend(() =>
          transport.pairStatus(to, identity.fingerprint).pipe(
            Effect.flatMap((answer) =>
              Effect.flatMap(verifyAcceptance(answer, theirs), (ok) =>
                ok
                  ? pin(theirs, to.host)
                  : answer.state === "unknown"
                  ? Effect.fail(new LanError({ message: `${theirs.alias} rejected or dropped the request` }))
                  : Effect.sleep(Duration.seconds(1)).pipe(Effect.andThen(poll))
              )
            )
          )
        )
        return yield* poll.pipe(
          Effect.timeoutOption(timeout),
          Effect.flatMap(Option.match({
            onNone: () => Effect.fail(new LanError({ message: `${theirs.alias} didn't accept in time` })),
            onSome: Effect.succeed
          }))
        )
      })

      const pending = Effect.gen(function*() {
        const all = yield* store.pending
        return yield* Effect.forEach(all, (p) => Effect.map(crypto(pairingCode(identity.fingerprint, p.fingerprint)), (code) => ({ ...p, code })))
      })

      const findPending = (name: string) =>
        Effect.flatMap(store.pending, (all) => {
          const matches = Arr.filter(all, (p) => p.alias === name || p.fingerprint.startsWith(name))
          return matches.length === 1 && matches[0] !== undefined
            ? Effect.succeed(matches[0])
            : Effect.fail(new LanError({ message: matches.length === 0 ? `No pending request from "${name}"` : `"${name}" matches several requests; use the fingerprint` }))
        })

      const accept = Effect.fn("LanNode.accept")(function*(name: string) {
        const request = yield* findPending(name)
        yield* store.setPending(Arr.filter(yield* store.pending, (p) => p.fingerprint !== request.fingerprint))
        return yield* pin({ lanmail: 1, alias: request.alias, fingerprint: request.fingerprint, signingKey: request.signingKey, encryptionKey: request.encryptionKey, port: request.port }, request.host)
      })

      const reject = Effect.fn("LanNode.reject")(function*(name: string) {
        const request = yield* findPending(name)
        yield* store.setPending(Arr.filter(yield* store.pending, (p) => p.fingerprint !== request.fingerprint))
      })

      const forget = Effect.fn("LanNode.forget")(function*(name: string) {
        const peer = yield* findPeer(yield* store.peers, name)
        yield* store.setPeers(Arr.filter(yield* store.peers, (p) => p.fingerprint !== peer.fingerprint))
        const unsigned = { lanmail: 1 as const, from: identity.fingerprint, to: peer.fingerprint, at: yield* Clock.currentTimeMillis }
        const sig = yield* crypto(signText(unpairText(unsigned)))
        const answer = yield* transport.unpair({ host: peer.host, port: peer.port }, { ...unsigned, sig }).pipe(Effect.option)
        return { peer, notified: Option.isSome(answer) }
      })

      /** The outbox folders that address `peer`: "mac", or "mac#<prefix of its fingerprint>". */
      const foldersOf = (peer: Peer, folders: ReadonlyArray<string>) =>
        Arr.filter(folders, (f) => {
          const [alias, prefix] = Str.split(f, "#")
          return alias === peer.alias && (prefix === undefined || peer.fingerprint.startsWith(prefix))
        })

      /** Bounces everything queued for `peer` at once (it unpaired us: retrying would only meet 403s). */
      const bounceAllFor = (peer: Peer, reason: string) =>
        Effect.gen(function*() {
          const folders = foldersOf(peer, yield* listDir(store.outboxDir))
          yield* Effect.forEach(folders, (folder) =>
            Effect.gen(function*() {
              const dir = path.join(store.outboxDir, folder)
              yield* Effect.forEach(Arr.filter(yield* listDir(dir), Str.endsWith(".md")), (file) =>
                Effect.gen(function*() {
                  const full = path.join(dir, file)
                  const text = yield* fs.readFileString(full).pipe(Effect.option)
                  const message = Option.isSome(text) ? yield* parse(text.value, { id: file.slice(0, -3), to: folder }).pipe(Effect.option) : Option.none()
                  if (Option.isSome(message)) yield* bounce(message.value, reason)
                  yield* fs.remove(full).pipe(Effect.ignore)
                }), { discard: true })
            }), { discard: true })
        })

      /**
       * A peer unpaired us. Accepted only with its pinned key's signature, addressed to us, and newer than the pairing
       * (an old notice replayed after re-pairing changes nothing).
       */
      const handleUnpair = Effect.fn("LanNode.handleUnpair")(function*(notice: UnpairNotice) {
        const ignored: UnpairResult = { status: "ignored" }
        if (notice.to !== identity.fingerprint) return ignored
        const peer = Arr.findFirst(yield* store.peers, (p) => p.fingerprint === notice.from)
        if (Option.isNone(peer) || notice.at <= peer.value.pairedAt) return ignored
        const { sig, ...unsigned } = notice
        const valid = yield* crypto(verifyText(unpairText(unsigned), sig, peer.value.signingKey)).pipe(Effect.orElseSucceed(() => false))
        if (!valid) return ignored
        yield* store.setPeers(Arr.filter(yield* store.peers, (p) => p.fingerprint !== notice.from))
        yield* bounceAllFor(peer.value, `${peer.value.alias} unpaired this machine`)
        yield* Effect.logWarning(`lanmail: ${peer.value.alias} (${showFingerprint(peer.value.fingerprint)}) unpaired this machine`)
        return { status: "removed" } satisfies UnpairResult
      })

      // --- outbox --------------------------------------------------------------------------------------------------

      const listDir = (dir: string) => fs.readDirectory(dir).pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []))

      const bounce = (message: Message, reason: string) =>
        isRemote(message.from)
          ? Effect.void
          : mailbox.send({
            from: "lanmail",
            to: message.from,
            kind: "ack",
            in_reply_to: message.id,
            subject: `Undeliverable: ${subjectOf(message)}`,
            text: `lanmail could not deliver ${message.id} to ${Arr.join(Arr.filter(message.to, isRemote), ", ")}: ${reason}`
          }).pipe(Effect.ignore)

      const failed = (node: string) =>
        Effect.gen(function*() {
          const now = yield* Clock.currentTimeMillis
          const jitter = yield* Random.nextBetween(0.8, 1.2)
          yield* Ref.update(backoff, (m) => {
            const failures = (m.get(node)?.failures ?? 0) + 1
            const delay = Math.min(Duration.toMillis(BACKOFF_MIN) * 2 ** (failures - 1), Duration.toMillis(BACKOFF_MAX)) * jitter
            return new Map([...m, [node, { failures, nextAt: now + delay }]])
          })
        })

      const flushNode = Effect.fnUntraced(function*(node: string, peers: ReadonlyArray<Peer>) {
        const dir = path.join(store.outboxDir, node)
        const files = Arr.sort(Arr.filter(yield* listDir(dir), Str.endsWith(".md")), Str.Order)
        const now = yield* Clock.currentTimeMillis
        const peer = yield* Effect.option(findPeer(peers, node))
        const wait = (yield* Ref.get(backoff)).get(node)
        const due = wait === undefined || now >= wait.nextAt
        return yield* Effect.forEach(files, (file) =>
          Effect.gen(function*() {
            const item = { node, id: file.slice(0, -3) }
            const full = path.join(dir, file)
            const text = yield* fs.readFileString(full).pipe(Effect.mapError((e) => new LanError({ message: e.message })))
            const message = yield* parse(text, { id: item.id, to: node }).pipe(Effect.mapError((e) => new LanError({ message: e.message })))
            const queuedAt = yield* fs.stat(full).pipe(
              Effect.map((s) => Option.getOrElse(Option.map(s.mtime, (d) => d.getTime()), () => now)),
              Effect.orElseSucceed(() => now)
            )
            const expiresAt = Option.getOrElse(
              Option.map(Option.flatMap(Option.fromNullishOr(message.expires), (e) => DateTime.make(e)), DateTime.toEpochMillis),
              () => queuedAt + Duration.toMillis(OUTBOX_EXPIRY)
            )
            if (now >= expiresAt) {
              yield* bounce(message, Option.isNone(peer) ? `no paired node "${node}"` : `${node} stayed unreachable`)
              yield* fs.remove(full).pipe(Effect.ignore)
              return { kind: "bounced" as const, item }
            }
            if (Option.isNone(peer)) return { kind: "waiting" as const, item: { ...item, reason: `not paired with "${node}"` } }
            if (!due) return { kind: "waiting" as const, item: { ...item, reason: "backing off" } }
            const sent = yield* crypto(seal(peer.value, render(message), DateTime.formatIso(yield* DateTime.now))).pipe(
              Effect.flatMap((envelope) => transport.deliver({ host: peer.value.host, port: peer.value.port }, envelope)),
              Effect.option
            )
            if (Option.isSome(sent) && sent.value.status !== "refused") {
              yield* fs.remove(full).pipe(Effect.ignore)
              yield* Ref.update(backoff, (m) => new Map([...m].filter(([k]) => k !== node)))
              return { kind: "delivered" as const, item }
            }
            yield* failed(node)
            const reason = Option.match(sent, { onNone: () => `${node} unreachable`, onSome: (r) => `refused: ${r.reason ?? "?"}` })
            return { kind: "waiting" as const, item: { ...item, reason } }
          }), { concurrency: 1 })
      })

      const flushOutbox = Effect.gen(function*() {
        const peers = yield* store.peers
        const nodes = yield* listDir(store.outboxDir)
        const results = Arr.flatten(yield* Effect.forEach(nodes, (n) => flushNode(n, peers)))
        return {
          delivered: Arr.flatMap(results, (r) => r.kind === "delivered" ? [r.item] : []),
          bounced: Arr.flatMap(results, (r) => r.kind === "bounced" ? [r.item] : []),
          waiting: Arr.flatMap(results, (r) => r.kind === "waiting" ? [r.item] : [])
        } satisfies FlushReport
      }).pipe(Effect.withSpan("LanNode.flushOutbox"))

      const runOutbox = flushOutbox.pipe(
        Effect.catch((e) => Effect.logWarning(`lanmail outbox: ${e.message}`)),
        Effect.repeat(Schedule.spaced(Duration.seconds(2))),
        Effect.andThen(Effect.never)
      )

      const outbox = Effect.gen(function*() {
        const nodes = yield* listDir(store.outboxDir)
        return yield* Effect.forEach(nodes, (node) =>
          Effect.map(listDir(path.join(store.outboxDir, node)), (files) => ({ node, count: Arr.filter(files, Str.endsWith(".md")).length })))
      })

      const peerSeen = Effect.fn("LanNode.peerSeen")(function*(fingerprint: string, host: string, port: number) {
        const peers = yield* store.peers
        const peer = Arr.findFirst(peers, (p) => p.fingerprint === fingerprint)
        if (Option.isNone(peer)) return
        if (peer.value.host !== host || peer.value.port !== port) {
          yield* store.setPeers(Arr.map(peers, (p) => p.fingerprint === fingerprint ? { ...p, host, port } : p))
        }
        // The backoff resets when the peer announces (t3code's lesson: don't wait out a stale timer).
        yield* Ref.update(backoff, (m) => new Map([...m].filter(([k]) => k !== peer.value.alias && !k.startsWith(`${peer.value.alias}#`))))
      })

      return LanNode.of({
        handlers, info, requestPair, awaitPaired, pending, accept, reject, forget,
        peers: store.peers, peerSeen, flushOutbox, runOutbox, outbox
      })
    })
  )
}
