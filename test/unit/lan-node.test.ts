import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, Exit, Fiber, Option } from "effect"
import { TestClock } from "effect/testing"
import { seal } from "../../src/lan/Crypto.ts"
import { Identity } from "../../src/lan/Crypto.ts"
import { MemoryLan } from "../../src/lan/Transport.ts"
import { isPrivateAddress } from "../../src/lan/Http.ts"
import { lanWorld, makeNode, pairNodes } from "../support/lan.ts"

const inWorld = <A, E, R>(effect: Effect.Effect<A, E, R>) => effect.pipe(Effect.scoped, Effect.provide(lanWorld))

const paired = Effect.gen(function*() {
  const pc = yield* makeNode("pc")
  const mac = yield* makeNode("mac")
  const { waiting } = yield* pairNodes(pc, mac)
  yield* TestClock.adjust("1 second")
  yield* Fiber.join(waiting)
  return { pc, mac }
})

describe("pairing: Match and click", () => {
  it.effect("both machines show the same 6 digits; accepting on the receiver pins both sides", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      const { code, pendingCode, waiting } = yield* pairNodes(pc, mac)
      assert.match(code, /^\d{3} \d{3}$/)
      assert.strictEqual(pendingCode, code, "the receiver shows the same code")
      yield* TestClock.adjust("1 second")
      const peer = yield* Fiber.join(waiting)
      assert.strictEqual(peer.alias, "mac")
      assert.deepStrictEqual(Arr.map(yield* pc.node.peers, (p) => p.fingerprint), [mac.identity.fingerprint])
      assert.deepStrictEqual(Arr.map(yield* mac.node.peers, (p) => p.fingerprint), [pc.identity.fingerprint])
      assert.deepStrictEqual(yield* mac.node.pending, [])
    })))

  it.effect("rejecting ends the requester's wait with an error", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      const { info } = yield* pc.node.requestPair(mac.endpoint)
      const waiting = yield* Effect.forkChild(pc.node.awaitPaired(mac.endpoint, info, "5 minutes"))
      yield* mac.node.reject("pc")
      yield* TestClock.adjust("1 second")
      assert.isTrue(Exit.isFailure(yield* Fiber.await(waiting)))
      assert.deepStrictEqual(yield* pc.node.peers, [])
    })))

  it.effect("nobody accepts: the requester gives up after 5 minutes", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      const { info } = yield* pc.node.requestPair(mac.endpoint)
      const waiting = yield* Effect.forkChild(pc.node.awaitPaired(mac.endpoint, info, "5 minutes"))
      yield* TestClock.adjust("5 minutes")
      assert.isTrue(Exit.isFailure(yield* Fiber.await(waiting)))
    })))

  it.effect("at most 10 pending requests, each dropped after 24 h", () =>
    inWorld(Effect.gen(function*() {
      const mac = yield* makeNode("mac")
      const others = yield* Effect.forEach(Arr.range(1, 12), (i) => makeNode(`n${i}`))
      yield* Effect.forEach(others, (n) => n.node.requestPair(mac.endpoint))
      assert.strictEqual((yield* mac.node.pending).length, 10)
      yield* TestClock.adjust("25 hours")
      assert.strictEqual((yield* mac.node.pending).length, 0)
    })))
})

describe("delivery: sealed envelopes", () => {
  it.effect("mail to box@node arrives with addresses seen from the receiver, a received line and the verified key", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      yield* pc.mailbox.send({ from: "bob", to: ["lane@mac"], cc: ["carol"], text: "build is up", subject: "build" })
      const report = yield* pc.node.flushOutbox
      assert.strictEqual(report.delivered.length, 1)
      const [got] = yield* mac.mailbox.read("lane")
      assert.strictEqual(got?.text, "build is up")
      assert.strictEqual(got?.from, "bob@pc")
      assert.deepStrictEqual(got?.to, ["lane"])
      assert.deepStrictEqual(got?.cc, ["carol@pc"])
      assert.strictEqual(got?.lan_verified, pc.identity.fingerprint)
      assert.match(got?.received?.[0] ?? "", /^from pc \([0-9a-f ]+\) by mac, /)
      assert.strictEqual((yield* pc.mailbox.read("carol")).length, 1, "the local cc got its copy at once")
    })))

  it.effect("a reply goes back the same way", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      const first = yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "question" })
      yield* pc.node.flushOutbox
      const [got] = yield* mac.mailbox.read("lane")
      assert.strictEqual(got?.id, first.id)
      yield* mac.mailbox.send({ from: "lane", to: got?.from ?? "", text: "answer", in_reply_to: first.id })
      yield* mac.node.flushOutbox
      const [reply] = yield* pc.mailbox.read("bob")
      assert.strictEqual(reply?.from, "lane@mac")
      assert.strictEqual(reply?.in_reply_to, first.id)
    })))

  it.effect("Refuse it: an unpaired node's envelope is refused and nothing is stored", () =>
    inWorld(Effect.gen(function*() {
      const mac = yield* makeNode("mac")
      const eve = yield* makeNode("eve")
      const macInfo = yield* mac.node.info
      const envelope = yield* seal(macInfo, "from: eve\nto: lane@mac\nat: now\n\nhi", "now").pipe(Effect.provideService(Identity, eve.identity))
      const result = yield* mac.node.handlers.deliver(envelope, "eve")
      assert.deepStrictEqual(result, { status: "refused", reason: "not paired" })
      assert.deepStrictEqual(yield* mac.mailbox.listBoxes, [])
    })))

  it.effect("the sender's outbox waits while unpaired, and delivers once paired", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "early" })
      const before = yield* pc.node.flushOutbox
      assert.strictEqual(before.waiting[0]?.reason, 'not paired with "mac"')
      const { waiting } = yield* pairNodes(pc, mac)
      yield* TestClock.adjust("1 second")
      yield* Fiber.join(waiting)
      assert.strictEqual((yield* pc.node.flushOutbox).delivered.length, 1)
      assert.strictEqual((yield* mac.mailbox.read("lane"))[0]?.text, "early")
    })))

  it.effect("a retried delivery is not stored twice; a tampered one is refused", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      const macInfo = yield* mac.node.info
      const text = "id: 20261128T000000000Z-01aaaaaa-bob\nfrom: bob\nto: lane@mac\nat: now\n\nonce"
      const envelope = yield* seal(macInfo, text, "now").pipe(Effect.provideService(Identity, pc.identity))
      assert.strictEqual((yield* mac.node.handlers.deliver(envelope, "pc")).status, "stored")
      assert.strictEqual((yield* mac.node.handlers.deliver(envelope, "pc")).status, "duplicate")
      const tampered = { ...envelope, sealed: (envelope.sealed[0] === "A" ? "B" : "A") + envelope.sealed.slice(1) }
      assert.deepStrictEqual(yield* mac.node.handlers.deliver(tampered, "pc"), { status: "refused", reason: "bad envelope" })
      assert.strictEqual((yield* mac.mailbox.read("lane")).length, 1)
    })))

  it.effect("a message relayed 5 times is refused (loop guard)", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      const macInfo = yield* mac.node.info
      const hops = Arr.join(Arr.map(Arr.range(1, 5), (i) => `received: hop ${i}`), "\n")
      const envelope = yield* seal(macInfo, `from: bob\nto: lane@mac\nat: now\n${hops}\n\nloop`, "now").pipe(Effect.provideService(Identity, pc.identity))
      assert.deepStrictEqual(yield* mac.node.handlers.deliver(envelope, "pc"), { status: "refused", reason: "too many hops" })
    })))

  it.effect("forgetting a peer makes its later mail refused", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      yield* mac.node.forget("pc")
      yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "after forget" })
      const report = yield* pc.node.flushOutbox
      assert.strictEqual(report.waiting[0]?.reason, "refused: not paired")
      assert.deepStrictEqual(yield* mac.mailbox.read("lane"), [])
    })))
})

describe("source filter", () => {
  it("only private, loopback, link-local and tailnet addresses may talk to a node", () => {
    for (const ok of ["127.0.0.1", "::1", "::ffff:192.168.1.20", "10.1.2.3", "172.16.0.1", "172.31.255.255", "169.254.1.1", "100.64.0.1", "100.127.0.1", "fe80::1", "fd12::1"]) {
      assert.isTrue(isPrivateAddress(ok), ok)
    }
    for (const bad of ["8.8.8.8", "172.32.0.1", "100.128.0.1", "192.169.0.1", "2001:db8::1", ""]) assert.isFalse(isPrivateAddress(bad), bad)
  })
})

describe("outbox", () => {
  it.effect("backs off while the peer is offline (2 s doubling, jittered) and delivers when it's back", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      const lan = yield* MemoryLan
      yield* lan.unregister(mac.endpoint)
      yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "while offline" })
      assert.strictEqual((yield* pc.node.flushOutbox).waiting[0]?.reason, "mac unreachable")
      assert.strictEqual((yield* pc.node.flushOutbox).waiting[0]?.reason, "backing off")
      yield* TestClock.adjust("3 seconds")
      assert.strictEqual((yield* pc.node.flushOutbox).waiting[0]?.reason, "mac unreachable", "second try after ~2 s")
      yield* TestClock.adjust("3 seconds")
      assert.strictEqual((yield* pc.node.flushOutbox).waiting[0]?.reason, "backing off", "next wait is ~4 s")
      yield* lan.register(mac.endpoint, mac.node.handlers)
      yield* TestClock.adjust("2 seconds")
      assert.strictEqual((yield* pc.node.flushOutbox).delivered.length, 1)
    })))

  it.effect("mail undeliverable for 3 days bounces back to the sender", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      const lan = yield* MemoryLan
      yield* lan.unregister(mac.endpoint)
      const sent = yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "lost", subject: "lost one" })
      yield* pc.node.flushOutbox
      yield* TestClock.adjust("3 days")
      const report = yield* pc.node.flushOutbox
      assert.strictEqual(report.bounced.length, 1)
      const [bounce] = yield* pc.mailbox.read("bob")
      assert.strictEqual(bounce?.kind, "ack")
      assert.strictEqual(bounce?.subject, "Undeliverable: lost one")
      assert.strictEqual(bounce?.in_reply_to, sent.id)
      assert.deepStrictEqual(yield* pc.node.outbox, [{ node: "mac", count: 0 }])
    })))

  it.effect("a message's own expires is honoured over the 3-day default", () =>
    inWorld(Effect.gen(function*() {
      const { pc, mac } = yield* paired
      const lan = yield* MemoryLan
      yield* lan.unregister(mac.endpoint)
      yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "slot1 is yours", expires: "10m" })
      yield* TestClock.adjust("11 minutes")
      assert.strictEqual((yield* pc.node.flushOutbox).bounced.length, 1)
      assert.isTrue(Option.isSome(Arr.head(yield* pc.mailbox.read("bob"))))
    })))
})
