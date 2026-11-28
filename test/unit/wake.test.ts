import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, Exit, FileSystem, Option, Path, Ref, Schema, Stream } from "effect"
import { TestClock } from "effect/testing"
import { Mailbox } from "../../src/Mailbox.ts"
import { Presence, type WakeEvent, watch } from "../../src/Wake.ts"
import { ROOT, collect, send, unitServices, type UnitOptions } from "../support/layers.ts"

const json = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown))
const texts = (e: WakeEvent | undefined) => Arr.map(e?.messages ?? [], (m) => m.text)

/** Runs a test with a watcher on "bob" (default settings unless overridden), past the lock's settle time. */
const withWatcher = <A, E, R>(f: (events: Ref.Ref<ReadonlyArray<WakeEvent>>) => Effect.Effect<A, E, R>, options: UnitOptions = {}) =>
  Effect.gen(function*() {
    const events = yield* collect(watch("bob"))
    yield* TestClock.adjust("50 millis")
    return yield* f(events)
  }).pipe(Effect.scoped, Effect.provide(unitServices(options)))

const count = (events: Ref.Ref<ReadonlyArray<WakeEvent>>) => Effect.map(Ref.get(events), (a) => a.length)

describe("wake rules (defaults: 3 s quiet, 30 s cap, 15 s gap, 4 wakes per pair per 60 s)", () => {
  it.effect("rule 1: a burst becomes one wake, 3 s after the last message", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        for (let i = 1; i <= 5; i++) {
          yield* send("alice", "bob", `part ${i}`)
          yield* TestClock.adjust("1 second")
        }
        yield* TestClock.adjust("1500 millis")
        assert.strictEqual(yield* count(events), 0, "still inside the quiet time")
        yield* TestClock.adjust("1 second")
        const got = yield* Ref.get(events)
        assert.strictEqual(got.length, 1)
        assert.deepStrictEqual(texts(got[0]), ["part 1", "part 2", "part 3", "part 4", "part 5"])
        assert.strictEqual((yield* Effect.flatMap(Effect.service(Mailbox), (m) => m.peek("bob"))).length, 0, "delivered means filed")
      })))

  it.effect("rule 1: never holds a burst past the 30 s cap", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        for (let i = 0; i < 15; i++) {
          yield* send("alice", "bob", `tick ${i}`)
          yield* TestClock.adjust("2 seconds")
        }
        yield* TestClock.adjust("200 millis")
        const got = yield* Ref.get(events)
        assert.strictEqual(got.length, 1, "one wake at the cap, though mail never paused for 3 s")
        assert.strictEqual(got[0]?.messages.length, 10, "rule 3 caps it at 10 in full")
        assert.strictEqual(got[0]?.more, 5)
      })))

  it.effect("rule 1 + clock skew: timing uses arrival, not the sender's at", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        yield* fs.writeFileString(path.join(ROOT, "bob", "29990101T000000000Z-01aaaaaa-future.md"), "from: future\nat: 2999-01-01T00:00:00Z\n\nfrom the future\n")
        yield* fs.writeFileString(path.join(ROOT, "bob", "19700101T000000000Z-01bbbbbb-past.md"), "from: past\nat: 1970-01-01T00:00:00Z\n\nfrom the past\n")
        yield* TestClock.adjust("2 seconds")
        assert.strictEqual(yield* count(events), 0, "an old at must not skip the quiet time")
        yield* TestClock.adjust("1100 millis")
        assert.strictEqual((yield* Ref.get(events))[0]?.messages.length, 2)
      })))

  it.effect("rule 2: holds while busy, wakes when idle; a busy mark expires after 10 min", () =>
    Effect.gen(function*() {
      const presence = yield* Presence
      yield* presence.setState("bob", "busy")
      const events = yield* collect(watch("bob"))
      yield* TestClock.adjust("50 millis")
      yield* send("alice", "bob", "while busy")
      yield* TestClock.adjust("5 minutes")
      assert.strictEqual(yield* count(events), 0)
      yield* presence.setState("bob", "idle")
      yield* TestClock.adjust("1 second")
      assert.strictEqual(yield* count(events), 1)
      // A session that crashed mid-turn: busy, never marked idle.
      yield* presence.setState("bob", "busy")
      yield* TestClock.adjust("20 seconds")
      yield* send("alice", "bob", "after a crash")
      yield* TestClock.adjust("9 minutes")
      assert.strictEqual(yield* count(events), 1)
      yield* TestClock.adjust("1 minute")
      assert.strictEqual(yield* count(events), 2)
    }).pipe(Effect.scoped, Effect.provide(unitServices({ pollMs: 1000 }))))

  it.effect("rule 3: caps the wake; the rest stays unread", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        for (let i = 1; i <= 4; i++) yield* send("alice", "bob", `m${i}`)
        yield* send("alice", "bob", "x".repeat(200))
        yield* TestClock.adjust("3100 millis")
        const got = yield* Ref.get(events)
        assert.strictEqual(got.length, 1)
        assert.strictEqual(got[0]?.messages.length, 3)
        assert.strictEqual(got[0]?.more, 2)
        assert.strictEqual((yield* Effect.flatMap(Effect.service(Mailbox), (m) => m.peek("bob"))).length, 2)
      }), { settings: { maxMessages: 3 } }))

  it.effect("rule 3: a message over the size cap shows its head and stays unread", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        yield* send("alice", "bob", "y".repeat(500))
        yield* TestClock.adjust("3100 millis")
        assert.strictEqual((yield* Ref.get(events))[0]?.truncated?.head.length, 100)
        assert.strictEqual((yield* Effect.flatMap(Effect.service(Mailbox), (m) => m.peek("bob"))).length, 1)
      }), { settings: { maxChars: 100 } }))

  it.effect("rule 4: urgent wakes on the next poll, inside the quiet time and the gap", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        yield* send("alice", "bob", "normal")
        yield* TestClock.adjust("3100 millis")
        assert.strictEqual(yield* count(events), 1)
        yield* send("lead", "bob", "halt", { priority: "urgent" })
        yield* TestClock.adjust("100 millis")
        const got = yield* Ref.get(events)
        assert.strictEqual(got.length, 2, "no 3 s quiet time, no 15 s gap")
        assert.isTrue(got[1]?.urgent)
      })))

  it.effect("rule 5: acks never wake and stay unread", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        yield* send("alice", "bob", "ok", { kind: "ack" })
        yield* TestClock.adjust("1 minute")
        assert.strictEqual(yield* count(events), 0)
        assert.strictEqual((yield* Effect.flatMap(Effect.service(Mailbox), (m) => m.peek("bob"))).length, 1)
      })))

  it.effect("rule 5: the pair limit holds a ping-pong after 4 wakes in 60 s, frees after, other pairs unaffected", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        // Urgent, so only the pair limit can hold these.
        for (let i = 1; i <= 6; i++) {
          yield* send("alice", "bob", `ping ${i}`, { priority: "urgent" })
          yield* TestClock.adjust("1 second")
        }
        assert.strictEqual(yield* count(events), 4)
        yield* send("carol", "bob", "other pair", { priority: "urgent" })
        yield* TestClock.adjust("200 millis")
        assert.deepStrictEqual(Arr.map((yield* Ref.get(events))[4]?.messages ?? [], (m) => m.from), ["carol"])
        yield* TestClock.adjust("60 seconds")
        const all = yield* Ref.get(events)
        assert.isTrue(Arr.some(Arr.drop(all, 5), (e) => Arr.some(e.messages, (m) => m.text === "ping 5")), "held pings go out once the window frees")
      })))

  it.effect("rule 6: a message read elsewhere before the wake is not delivered twice", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        yield* send("alice", "bob", "first")
        yield* TestClock.adjust("1 second")
        assert.strictEqual((yield* Effect.flatMap(Effect.service(Mailbox), (m) => m.read("bob"))).length, 1)
        yield* TestClock.adjust("5 seconds")
        assert.strictEqual(yield* count(events), 0)
        yield* send("alice", "bob", "second")
        yield* TestClock.adjust("3100 millis")
        assert.deepStrictEqual(texts((yield* Ref.get(events))[0]), ["second"])
      })))

  it.effect("rule 7: at most one wake per 15 s per box; held mail joins the next wake", () =>
    withWatcher((events) =>
      Effect.gen(function*() {
        yield* send("alice", "bob", "one")
        yield* TestClock.adjust("3100 millis")
        assert.strictEqual(yield* count(events), 1)
        yield* send("carol", "bob", "two")
        yield* send("dave", "bob", "three")
        yield* TestClock.adjust("10 seconds")
        assert.strictEqual(yield* count(events), 1, "inside the 15 s gap")
        yield* TestClock.adjust("5 seconds")
        const got = yield* Ref.get(events)
        assert.strictEqual(got.length, 2)
        assert.deepStrictEqual(texts(got[1]), ["two", "three"])
      })))
})

describe("one watcher per box", () => {
  it.effect("a second watcher is refused while the first runs; its heartbeat keeps the lock past 90 s", () =>
    withWatcher(() =>
      Effect.gen(function*() {
        yield* TestClock.adjust("5 minutes")
        const second = yield* Effect.exit(watch("bob").pipe(Stream.runDrain, Effect.scoped))
        assert.isTrue(Exit.isFailure(second))
        assert.include(String(Exit.isFailure(second) ? second.cause : ""), "already has a watcher")
      })))

  it.effect("a lock left by a dead process on this machine is taken over at once", () =>
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      yield* fs.makeDirectory(path.join(ROOT, "bob", "read"), { recursive: true })
      yield* fs.writeFileString(path.join(ROOT, "bob", ".watch.lock"), json({ nonce: "dead", pid: 1, host: "test-host", at: 0 }))
      const events = yield* collect(watch("bob"))
      yield* TestClock.adjust("50 millis")
      yield* send("alice", "bob", "after takeover")
      yield* TestClock.adjust("3100 millis")
      assert.strictEqual(yield* count(events), 1)
    }).pipe(Effect.scoped, Effect.provide(unitServices())))

  it.effect("another machine's lock is honoured until its heartbeat is 90 s old", () =>
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      yield* fs.makeDirectory(path.join(ROOT, "bob", "read"), { recursive: true })
      yield* TestClock.adjust("10 minutes")
      yield* fs.writeFileString(path.join(ROOT, "bob", ".watch.lock"), json({ nonce: "far", pid: 7, host: "other-pc", at: 600_000 }))
      const busy = yield* Effect.exit(watch("bob").pipe(Stream.runDrain, Effect.scoped))
      assert.isTrue(Exit.isFailure(busy))
      yield* TestClock.adjust("91 seconds")
      const events = yield* collect(watch("bob"))
      yield* TestClock.adjust("50 millis")
      yield* send("alice", "bob", "taken over")
      yield* TestClock.adjust("3100 millis")
      assert.strictEqual(yield* count(events), 1)
    }).pipe(Effect.scoped, Effect.provide(unitServices())))
})

describe("presence", () => {
  it.effect("send warns about a box with no watcher or session for 10 min", () =>
    Effect.gen(function*() {
      const presence = yield* Presence
      assert.isTrue(Option.isSome(yield* presence.unwatchedWarning("typo-box")))
      yield* presence.setState("lane", "idle")
      assert.isTrue(Option.isNone(yield* presence.unwatchedWarning("lane")))
      yield* TestClock.adjust("9 minutes")
      assert.isTrue(Option.isNone(yield* presence.unwatchedWarning("lane")))
      yield* TestClock.adjust("2 minutes")
      assert.isTrue(Option.isSome(yield* presence.unwatchedWarning("lane")))
    }).pipe(Effect.provide(unitServices())))

  it.effect("a running watcher counts as a sign of life", () =>
    withWatcher(() =>
      Effect.gen(function*() {
        yield* TestClock.adjust("30 minutes")
        assert.isTrue(Option.isNone(yield* (yield* Presence).unwatchedWarning("bob")))
      }), { pollMs: 10_000 }))
})
