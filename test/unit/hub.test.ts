import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, Exit, Fiber, Ref, Scope, Stream, String as Str } from "effect"
import { TestClock } from "effect/testing"
import { type WakeEvent, WakeHub } from "../../src/Wake.ts"
import { send, unitServices } from "../support/layers.ts"

/** Subscribes in the background (the watcher lock settles on the TestClock) and collects the box's wakes. */
const subscribe = (box: string) =>
  Effect.gen(function*() {
    const events = yield* Ref.make<ReadonlyArray<WakeEvent>>([])
    yield* Effect.service(WakeHub).pipe(
      Effect.flatMap((hub) => hub.subscribe(box)),
      Effect.flatMap((wakes) => Stream.runForEach(wakes, (e) => Ref.update(events, (a) => [...a, e]))),
      Effect.forkScoped
    )
    return events
  })

describe("WakeHub (the shared server's engine)", () => {
  it.effect("many subscribers share one filesystem watch, and each gets its own wakes", () =>
    Effect.gen(function*() {
      const boxes = Arr.map(Arr.range(0, 7), (i) => `lane-${i}`)
      const events = yield* Effect.forEach(boxes, subscribe)
      yield* TestClock.adjust("50 millis")
      yield* send("bob", boxes, "to everyone")
      yield* TestClock.adjust("3100 millis")
      for (const e of events) {
        const got = yield* Ref.get(e)
        assert.strictEqual(got.length, 1)
        assert.strictEqual(got[0]?.messages[0]?.text, "to everyone")
      }
      const stats = yield* Effect.flatMap(Effect.service(WakeHub), (hub) => hub.stats)
      assert.strictEqual(stats.fsWatches, 1)
      assert.deepStrictEqual(Arr.sort(stats.subscribers, Str.Order), boxes)
    }).pipe(Effect.scoped, Effect.provide(unitServices())))

  it.effect("one subscriber per box; the box frees up when the subscriber leaves", () =>
    Effect.gen(function*() {
      const hub = yield* WakeHub
      const scope = yield* Scope.make()
      const held = yield* hub.subscribe("bob").pipe(Scope.provide(scope), Effect.forkChild)
      yield* TestClock.adjust("50 millis")
      assert.isDefined(held)
      const second = yield* Effect.exit(Effect.scoped(hub.subscribe("bob")))
      assert.isTrue(Exit.isFailure(second))
      yield* Scope.close(scope, Exit.void)
      const third = yield* Effect.scoped(hub.subscribe("bob")).pipe(Effect.exit, Effect.forkChild)
      yield* TestClock.adjust("50 millis")
      assert.isTrue(Exit.isSuccess(yield* Fiber.join(third)))
    }).pipe(Effect.provide(unitServices())))

  it.effect("the pair limit is global across the boxes the server watches", () =>
    Effect.gen(function*() {
      const a = yield* subscribe("alice")
      const b = yield* subscribe("bob")
      yield* TestClock.adjust("50 millis")
      // alice <-> bob ping-pong, urgent so only the pair limit can stop it.
      for (let i = 0; i < 4; i++) {
        yield* send("alice", "bob", `ping ${i}`, { priority: "urgent" })
        yield* TestClock.adjust("500 millis")
        yield* send("bob", "alice", `pong ${i}`, { priority: "urgent" })
        yield* TestClock.adjust("500 millis")
      }
      assert.strictEqual((yield* Ref.get(a)).length + (yield* Ref.get(b)).length, 4)
    }).pipe(Effect.scoped, Effect.provide(unitServices())))
})
