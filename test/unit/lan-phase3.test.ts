import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, Fiber } from "effect"
import { TestClock } from "effect/testing"
import { Identity, signText } from "../../src/lan/Crypto.ts"
import { MemoryLan } from "../../src/lan/Transport.ts"
import { unpairText } from "../../src/lan/Wire.ts"
import { lanWorld, makeNode, pairNodes, type TestNode } from "../support/lan.ts"

const inWorld = <A, E, R>(effect: Effect.Effect<A, E, R>) => effect.pipe(Effect.scoped, Effect.provide(lanWorld))

const pair = (a: TestNode, b: TestNode) =>
  Effect.gen(function*() {
    const { waiting } = yield* pairNodes(a, b)
    yield* TestClock.adjust("1 second")
    yield* Fiber.join(waiting)
  })

describe("revocation notice", () => {
  it.effect("forget tells the peer (signed): it unpairs too and bounces what it had queued, at once", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* pair(pc, mac)
      yield* TestClock.adjust("1 second")
      const lan = yield* MemoryLan
      yield* lan.unregister(mac.endpoint)
      yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "queued", subject: "q" })
      yield* pc.node.flushOutbox
      yield* lan.register(mac.endpoint, mac.node.handlers)
      const result = yield* mac.node.forget("pc")
      assert.isTrue(result.notified)
      assert.deepStrictEqual(yield* pc.node.peers, [], "pc dropped mac")
      assert.deepStrictEqual(yield* mac.node.peers, [])
      const [bounce] = yield* pc.mailbox.read("bob")
      assert.strictEqual(bounce?.subject, "Undeliverable: q")
      assert.include(bounce?.text ?? "", "mac unpaired this machine")
      assert.deepStrictEqual(yield* pc.node.outbox, [{ node: "mac", count: 0 }])
    })))

  it.effect("an unreachable peer isn't told; forget still unpairs locally", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* pair(pc, mac)
      yield* (yield* MemoryLan).unregister(pc.endpoint)
      const result = yield* mac.node.forget("pc")
      assert.isFalse(result.notified)
      assert.deepStrictEqual(yield* mac.node.peers, [])
      assert.strictEqual((yield* pc.node.peers).length, 1, "pc never heard")
    })))

  it.effect("a notice signed by another key, for another node, or older than the pairing is ignored", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      const eve = yield* makeNode("eve")
      yield* TestClock.adjust("10 seconds")
      yield* pair(pc, mac)
      const notice = (signer: TestNode, to: string, at: number) =>
        Effect.gen(function*() {
          const unsigned = { lanmail: 1 as const, from: mac.identity.fingerprint, to, at }
          return { ...unsigned, sig: yield* signText(unpairText(unsigned)).pipe(Effect.provideService(Identity, signer.identity)) }
        })
      const now = (yield* pc.node.peers)[0]?.pairedAt ?? 0
      assert.deepStrictEqual(yield* pc.node.handlers.unpair(yield* notice(eve, pc.identity.fingerprint, now + 1)), { status: "ignored" }, "eve can't sign as mac")
      assert.deepStrictEqual(yield* pc.node.handlers.unpair(yield* notice(mac, eve.identity.fingerprint, now + 1)), { status: "ignored" }, "not for pc")
      assert.deepStrictEqual(yield* pc.node.handlers.unpair(yield* notice(mac, pc.identity.fingerprint, now - 5000)), { status: "ignored" }, "from before this pairing")
      assert.strictEqual((yield* pc.node.peers).length, 1)
      assert.deepStrictEqual(yield* pc.node.handlers.unpair(yield* notice(mac, pc.identity.fingerprint, now + 1)), { status: "removed" })
    })))
})

describe("static peers (lan add)", () => {
  it.effect("a static address is polled with /info: what answers is listed as nearby", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* pc.store.setStatics([{ host: "mac", port: 53320 }, { host: "asleep", port: 53320 }])
      yield* pc.discovery.pollStatics
      const nearby = yield* pc.store.nearby
      assert.deepStrictEqual(Arr.map(nearby, (n) => [n.alias, n.host, n.fingerprint]), [["mac", "mac", mac.identity.fingerprint]])
    })))

  it.effect("a paired peer found at its static address (a Tailscale name, say) is followed there and retried at once", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* pair(pc, mac)
      yield* pc.store.setPeers(Arr.map(yield* pc.store.peers, (p) => ({ ...p, host: "old-lan-ip" })))
      yield* pc.mailbox.send({ from: "bob", to: "lane@mac", text: "via the tailnet" })
      assert.strictEqual((yield* pc.node.flushOutbox).waiting[0]?.reason, "mac unreachable")
      yield* pc.store.setStatics([{ host: "mac", port: 53320 }])
      yield* pc.discovery.pollStatics
      assert.strictEqual((yield* pc.store.peers)[0]?.host, "mac")
      assert.strictEqual((yield* pc.node.flushOutbox).delivered.length, 1, "backoff reset")
      assert.strictEqual((yield* mac.mailbox.read("lane"))[0]?.text, "via the tailnet")
    })))

  it.effect("another node answering at a static address doesn't move a paired peer", () =>
    inWorld(Effect.gen(function*() {
      const pc = yield* makeNode("pc")
      const mac = yield* makeNode("mac")
      yield* makeNode("eve")
      yield* pair(pc, mac)
      yield* pc.store.setStatics([{ host: "eve", port: 53320 }])
      yield* pc.discovery.pollStatics
      assert.strictEqual((yield* pc.store.peers)[0]?.host, "mac")
      assert.deepStrictEqual(Arr.map(yield* pc.store.nearby, (n) => n.alias), ["eve"])
    })))
})
