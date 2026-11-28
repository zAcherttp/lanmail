import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, Fiber, Schema, String as Str } from "effect"
import { TestClock } from "effect/testing"
import { Identity } from "../../src/lan/Crypto.ts"
import { Announcement, announcementText, isVirtualInterface, MemoryMulticast } from "../../src/lan/Discovery.ts"
import { signText } from "../../src/lan/Crypto.ts"
import { resolveTarget } from "../../src/lan/Store.ts"
import { lanWorld, makeNode, pairNodes, type TestNode, until } from "../support/lan.ts"

const inWorld = <A, E, R>(effect: Effect.Effect<A, E, R>) => effect.pipe(Effect.scoped, Effect.provide(lanWorld))
const start = (n: TestNode) => Effect.forkScoped(n.discovery.run)
const aliases = (n: TestNode) => Effect.map(n.store.nearby, (all) => Arr.sort(Arr.map(all, (x) => x.alias), Str.Order))
const hears = (n: TestNode, count: number) => Effect.map(n.store.nearby, (all) => all.length >= count)
const sent = Effect.flatMap(Effect.service(MemoryMulticast), (m) => m.sent)

describe("discovery: multicast announce", () => {
  it.effect("nodes hear each other: a newcomer's announcement is answered, so both list each other at once", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* start(pc)
      yield* until("pc announced", Effect.map(sent, Arr.isReadonlyArrayNonEmpty))
      yield* start(mac)
      yield* until("both heard", Effect.map(Effect.all([hears(pc, 1), hears(mac, 1)]), Arr.every((x) => x)))
      assert.deepStrictEqual(yield* aliases(pc), ["mac"])
      assert.deepStrictEqual(yield* aliases(mac), ["pc"], "pc answered mac's announcement")
      const [heard] = yield* mac.store.nearby
      assert.strictEqual(heard?.fingerprint, pc.identity.fingerprint)
      assert.strictEqual(heard?.host, "pc")
    })))

  it.effect("announcements carry alias, fingerprint, port and a signature, never box names", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      yield* pc.mailbox.send({ from: "secret-lane", to: "bob", text: "x" })
      yield* start(pc)
      yield* until("pc announced", Effect.map(sent, Arr.isReadonlyArrayNonEmpty))
      const [first] = yield* sent
      assert.notInclude(first?.text ?? "", "secret-lane")
      assert.notInclude(first?.text ?? "", "bob")
      const a = yield* Schema.decodeUnknownEffect(Schema.fromJsonString(Announcement))(first?.text ?? "")
      assert.deepInclude(a, { alias: "pc", fingerprint: pc.identity.fingerprint, port: 53320, announce: true })
    })))

  it.effect("announces every 60 s; a node silent for 3 minutes drops off the list", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* start(pc)
      const macRun = yield* start(mac)
      yield* until("both heard", Effect.map(Effect.all([hears(pc, 1), hears(mac, 1)]), Arr.every((x) => x)))
      const count = Effect.map(sent, (s) => Arr.filter(s, (d) => d.host === "pc" && d.text.includes('"announce":true')).length)
      assert.strictEqual(yield* count, 1)
      yield* TestClock.adjust("60 seconds")
      yield* until("pc's second announcement", Effect.map(count, (n) => n >= 2))
      assert.strictEqual(yield* count, 2)
      yield* Fiber.interrupt(macRun)
      yield* TestClock.adjust("1 minute")
      assert.deepStrictEqual(yield* aliases(pc), ["mac"], "still listed 2 min after it was last heard")
      yield* TestClock.adjust("2 minutes")
      assert.deepStrictEqual(yield* pc.discovery.nearby, [])
    })))

  it.effect("answers at most once per 5 s, so a room starting together doesn't echo", () =>
    inWorld(Effect.gen(function*() {
      const mac = yield* makeNode("mac")
      yield* start(mac)
      const others = yield* Effect.forEach(Arr.range(1, 6), (i) => makeNode(`n${i}`))
      yield* Effect.forEach(others, start)
      yield* until("mac heard all six", hears(mac, 6))
      const answers = Arr.filter(yield* sent, (d) => d.host === "mac" && d.text.includes('"announce":false'))
      assert.strictEqual(answers.length, 1)
      assert.strictEqual((yield* mac.store.nearby).length, 6, "it still heard everyone")
    })))
})

describe("discovery and pairing", () => {
  it.effect("pair by the name heard on the LAN; two nodes with one name need the fingerprint", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* start(pc)
      yield* start(mac)
      yield* until("pc heard mac", hears(pc, 1))
      const target = yield* resolveTarget(yield* pc.store.peers, yield* pc.store.nearby, "mac", 53320)
      assert.deepStrictEqual(target, { host: "mac", port: 53320, via: "nearby" })
      const fallback = yield* resolveTarget([], [], "192.168.1.20:4000", 53320)
      assert.deepStrictEqual(fallback, { host: "192.168.1.20", port: 4000, via: "address" })
      const twins = [
        { alias: "mac", fingerprint: "aaaa1111", host: "10.0.0.2", port: 53320, lastSeen: 0 },
        { alias: "mac", fingerprint: "bbbb2222", host: "10.0.0.3", port: 53320, lastSeen: 0 }
      ]
      const ambiguous = yield* Effect.flip(resolveTarget([], twins, "mac", 53320))
      assert.include(ambiguous.message, "mac#aaaa1111")
      assert.strictEqual((yield* resolveTarget([], twins, "mac#bbbb", 53320)).host, "10.0.0.3")
    })))

  it.effect("a paired peer that moved (DHCP) is followed by its signed announcement, and its outbox retried at once", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      const { waiting } = yield* pairNodes(pc, mac)
      yield* TestClock.adjust("1 second")
      yield* Fiber.join(waiting)
      yield* pc.store.setPeers(Arr.map(yield* pc.store.peers, (p) => ({ ...p, host: "old-address" })))
      yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "after the move" })
      assert.strictEqual((yield* pc.node.flushOutbox).waiting[0]?.reason, "mac unreachable")
      assert.strictEqual((yield* pc.node.flushOutbox).waiting[0]?.reason, "backing off")
      yield* start(pc)
      yield* start(mac)
      yield* until("pc heard mac", hears(pc, 1))
      assert.strictEqual((yield* pc.store.peers)[0]?.host, "mac", "address followed")
      assert.strictEqual((yield* pc.node.flushOutbox).delivered.length, 1, "backoff reset")
    })))

  it.effect("an unsigned, forged or replayed announcement can't move a paired peer", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      const eve = yield* makeNode("eve")
      const { waiting } = yield* pairNodes(pc, mac)
      yield* TestClock.adjust("1 second")
      yield* Fiber.join(waiting)
      yield* start(pc)
      const net = (yield* MemoryMulticast).net("eve")
      const channel = yield* net.open(53320)
      const shout = (a: Omit<Announcement, "sig">, signer: TestNode) =>
        Effect.gen(function*() {
          const sig = yield* signText(announcementText(a)).pipe(Effect.provideService(Identity, signer.identity))
          const text = yield* Schema.encodeEffect(Schema.fromJsonString(Announcement))({ ...a, sig })
          yield* channel.send(text)
          // pc records the datagram after deciding whether it moves the peer, so this marks it handled.
          yield* until("pc handled it", Effect.map(pc.store.nearby, Arr.some((n) => n.fingerprint === a.fingerprint && n.lastSeen >= 0 && n.host === "eve" && n.port === a.port + 0)))
          yield* pc.store.setNearby([])
        })
      const claim = { lanmail: 1 as const, alias: "mac", fingerprint: mac.identity.fingerprint, port: 53320, announce: false, at: 5_000 }
      yield* shout(claim, eve)
      assert.strictEqual((yield* pc.store.peers)[0]?.host, "mac", "eve can't sign as mac")
      // A genuine announcement from mac's key, replayed by eve from her address: accepted once, then stale.
      yield* shout(claim, mac)
      assert.strictEqual((yield* pc.store.peers)[0]?.host, "eve", "first sight of a newer signed announcement moves it")
      yield* shout({ ...claim, at: 6_000 }, mac)
      yield* shout(claim, mac)
      assert.strictEqual((yield* pc.store.peers)[0]?.host, "eve", "the replayed older one changed nothing after the newer one")
    })))
})

describe("interfaces", () => {
  it("virtual adapters are never announced on", () => {
    for (const v of ["vEthernet (WSL)", "docker0", "br-3f2a", "veth12ab", "VirtualBox Host-Only Network", "VMware Network Adapter VMnet8", "utun3", "tailscale0", "ZeroTier One"]) {
      assert.isTrue(isVirtualInterface(v), v)
    }
    for (const l of ["Ethernet", "Wi-Fi", "en0", "eth0", "wlan0", "enp3s0"]) assert.isFalse(isVirtualInterface(l), l)
  })
})
