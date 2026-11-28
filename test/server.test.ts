import { assert, describe, it } from "@effect/vitest"
import { NodeServices } from "@effect/platform-node"
import { Effect, Exit, FileSystem, Layer, Scope, Stream } from "effect"
import { MailConfig, Mailbox } from "../src/Mailbox.ts"
import { platform } from "./support.ts"
import { type WakeEvent, type WakeSettings, Presence, WakeConfig, WakeHub } from "../src/Wake.ts"

const fast: Partial<WakeSettings> = { quietMs: 300, burstCapMs: 2000, minGapMs: 600, heartbeatMs: 200, lockExpiryMs: 1000 }

const services = (root: string, settings: Partial<WakeSettings> = fast) => {
  const mailbox = Mailbox.layer.pipe(Layer.provide(MailConfig.make({ root, pollInterval: 100 })), Layer.provide(platform))
  const wake = WakeConfig.make(settings)
  const presence = Presence.layer.pipe(Layer.provide([mailbox, wake, platform]))
  const base = Layer.mergeAll(mailbox, wake, presence, platform)
  return Layer.mergeAll(base, WakeHub.layer.pipe(Layer.provide(base)))
}

const withRoot = <A, E, R>(f: (root: string) => Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "agent-mail-hub-" })
    return yield* f(root)
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer))

const subscribeInto = (box: string, events: Array<WakeEvent>) =>
  Effect.gen(function*() {
    const hub = yield* WakeHub
    const wakes = yield* hub.subscribe(box)
    yield* wakes.pipe(Stream.runForEach((e) => Effect.sync(() => events.push(e))), Effect.forkScoped)
  })

const send = (from: string, to: string | Array<string>, text: string, extra: { priority?: "urgent" } = {}) =>
  Effect.gen(function*() {
    return yield* (yield* Mailbox).send({ from, to, text, ...extra })
  })

describe("WakeHub (the shared server's engine)", () => {
  it.live("many subscribers share one filesystem watch, and each gets its own wakes", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const boxes = Array.from({ length: 8 }, (_, i) => `lane-${i}`)
        const events = new Map(boxes.map((b) => [b, [] as Array<WakeEvent>]))
        for (const b of boxes) yield* subscribeInto(b, events.get(b)!)
        yield* send("bob", boxes, "to everyone")
        yield* Effect.sleep(1000)
        for (const b of boxes) {
          assert.strictEqual(events.get(b)!.length, 1, b)
          assert.strictEqual(events.get(b)![0]!.messages[0]!.text, "to everyone")
        }
        const stats = yield* (yield* WakeHub).stats
        assert.strictEqual(stats.fsWatches, 1)
        assert.deepStrictEqual([...stats.subscribers].sort(), boxes)
      }).pipe(Effect.provide(services(root)), Effect.scoped)
    ))

  it.live("one subscriber per box; the box frees up when the subscriber leaves", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const hub = yield* WakeHub
        const scope = yield* Scope.make()
        const held = yield* hub.subscribe("bob").pipe(Scope.provide(scope))
        assert.isDefined(held)
        const second = yield* Effect.exit(Effect.scoped(hub.subscribe("bob")))
        assert.isTrue(Exit.isFailure(second))
        yield* Scope.close(scope, Exit.void)
        const third = yield* Effect.exit(Effect.scoped(hub.subscribe("bob")))
        assert.isTrue(Exit.isSuccess(third))
      }).pipe(Effect.provide(services(root)), Effect.scoped)
    ))

  it.live("the pair limit is global across boxes the server watches", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const a: Array<WakeEvent> = []
        const b: Array<WakeEvent> = []
        yield* subscribeInto("alice", a)
        yield* subscribeInto("bob", b)
        // alice <-> bob ping-pong, urgent so only the pair limit (2) can stop it.
        for (let i = 0; i < 3; i++) {
          yield* send("alice", "bob", `ping ${i}`, { priority: "urgent" })
          yield* Effect.sleep(250)
          yield* send("bob", "alice", `pong ${i}`, { priority: "urgent" })
          yield* Effect.sleep(250)
        }
        assert.strictEqual(a.length + b.length, 2)
      }).pipe(Effect.provide(services(root, { ...fast, pairMax: 2 })), Effect.scoped)
    ))
})
