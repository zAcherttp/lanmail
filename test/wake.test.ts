import { assert, describe, it } from "@effect/vitest"
import { NodeServices } from "@effect/platform-node"
import { Effect, Exit, FileSystem, Layer, Option, Path, Scope, Stream } from "effect"
import { MailConfig, Mailbox } from "../src/Mailbox.ts"
import { type WakeEvent, type WakeSettings, Presence, WakeConfig, watch } from "../src/Wake.ts"

const fast: Partial<WakeSettings> = { quietMs: 300, burstCapMs: 2000, minGapMs: 600, heartbeatMs: 200, lockExpiryMs: 1000 }

const services = (root: string, settings: Partial<WakeSettings> = fast) => {
  const mailbox = Mailbox.layer.pipe(Layer.provide(MailConfig.make({ root, pollInterval: 100 })), Layer.provide(NodeServices.layer))
  const wake = WakeConfig.make(settings)
  const presence = Presence.layer.pipe(Layer.provide([mailbox, wake, NodeServices.layer]))
  return Layer.mergeAll(mailbox, wake, presence, NodeServices.layer)
}

const withRoot = <A, E, R>(f: (root: string) => Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "agent-mail-wake-" })
    return yield* f(root)
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer))

/** Collects wakes for a box in the background; read them with `events()`. */
const startWatcher = (box: string) =>
  Effect.gen(function*() {
    const events: Array<WakeEvent & { at: number }> = []
    const fiber = yield* watch(box).pipe(
      Stream.runForEach((e) => Effect.sync(() => events.push({ ...e, at: Date.now() }))),
      Effect.forkScoped
    )
    yield* Effect.sleep(150)
    return { events, fiber }
  })

const send = (from: string, to: string, text: string, extra: { priority?: "urgent"; kind?: "ack" } = {}) =>
  Effect.gen(function*() {
    return yield* (yield* Mailbox).send({ from, to, text, ...extra })
  })

describe("wake watcher", () => {
  it.live("rule 1: a burst becomes one wake", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const { events } = yield* startWatcher("bob")
        for (let i = 1; i <= 5; i++) {
          yield* send("alice", "bob", `part ${i}`)
          yield* Effect.sleep(50)
        }
        yield* Effect.sleep(1000)
        assert.strictEqual(events.length, 1)
        assert.deepStrictEqual(events[0]!.messages.map((m) => m.text), ["part 1", "part 2", "part 3", "part 4", "part 5"])
        // Delivered in full means filed.
        assert.strictEqual((yield* (yield* Mailbox).peek("bob")).length, 0)
      }).pipe(Effect.provide(services(root)), Effect.scoped)
    ))

  it.live("rule 1 + clock skew: timing uses arrival, not the sender's at", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const dir = yield* (yield* Mailbox).boxPath("bob")
        const { events } = yield* startWatcher("bob")
        // A sender whose clock is far ahead, and one far behind.
        yield* fs.writeFileString(path.join(dir, "29990101T000000000Z-01aaaaaa-future.md"), "from: future\nat: 2999-01-01T00:00:00Z\n\nfrom the future\n")
        yield* fs.writeFileString(path.join(dir, "19700101T000000000Z-01bbbbbb-past.md"), "from: past\nat: 1970-01-01T00:00:00Z\n\nfrom the past\n")
        yield* Effect.sleep(150)
        assert.strictEqual(events.length, 0, "an old at must not skip the quiet window")
        yield* Effect.sleep(800)
        assert.strictEqual(events.length, 1)
        assert.strictEqual(events[0]!.messages.length, 2)
      }).pipe(Effect.provide(services(root)), Effect.scoped)
    ))

  it.live("rule 2: holds while busy, wakes when idle; a stale busy counts as idle", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const presence = yield* Presence
        yield* presence.setState("bob", "busy")
        const { events } = yield* startWatcher("bob")
        yield* send("alice", "bob", "while busy")
        yield* Effect.sleep(800)
        assert.strictEqual(events.length, 0)
        yield* presence.setState("bob", "idle")
        yield* Effect.sleep(500)
        assert.strictEqual(events.length, 1)
        // Stale busy: written long ago by a session that crashed mid-turn.
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const dir = yield* (yield* Mailbox).boxPath("carol")
        yield* fs.writeFileString(path.join(dir, ".state"), JSON.stringify({ state: "busy", at: Date.now() - 600_001 }))
        assert.isFalse(yield* presence.isBusy("carol"))
        yield* fs.writeFileString(path.join(dir, ".state"), JSON.stringify({ state: "busy", at: Date.now() }))
        assert.isTrue(yield* presence.isBusy("carol"))
      }).pipe(Effect.provide(services(root)), Effect.scoped)
    ))

  it.live("rule 3: caps the wake; the rest stays unread", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        for (let i = 1; i <= 4; i++) yield* send("alice", "bob", `m${i}`)
        yield* send("alice", "bob", "x".repeat(200))
        const { events } = yield* startWatcher("bob")
        yield* Effect.sleep(800)
        assert.strictEqual(events.length, 1)
        assert.strictEqual(events[0]!.messages.length, 3)
        assert.strictEqual(events[0]!.more, 2)
        assert.strictEqual((yield* (yield* Mailbox).peek("bob")).length, 2)
      }).pipe(Effect.provide(services(root, { ...fast, maxMessages: 3 })), Effect.scoped)
    ))

  it.live("rule 3: a message over the size cap shows its head and stays unread", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        yield* send("alice", "bob", "y".repeat(500))
        const { events } = yield* startWatcher("bob")
        yield* Effect.sleep(800)
        assert.isAtLeast(events.length, 1)
        assert.strictEqual(events[0]!.truncated?.head.length, 100)
        assert.strictEqual((yield* (yield* Mailbox).peek("bob")).length, 1)
      }).pipe(Effect.provide(services(root, { ...fast, maxChars: 100 })), Effect.scoped)
    ))

  it.live("rule 4: urgent wakes at once", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const { events } = yield* startWatcher("bob")
        const sentAt = Date.now()
        yield* send("bob-lead", "bob", "halt", { priority: "urgent" })
        yield* Effect.sleep(600)
        assert.strictEqual(events.length, 1)
        assert.isTrue(events[0]!.urgent)
        assert.isBelow(events[0]!.at - sentAt, 500, "urgent must not wait for the 5 s quiet window")
      }).pipe(Effect.provide(services(root, { ...fast, quietMs: 5000 })), Effect.scoped)
    ))

  it.live("rule 5: acks never wake and stay unread; the pair limit holds a ping-pong", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const { events } = yield* startWatcher("bob")
        yield* send("alice", "bob", "ok", { kind: "ack" })
        yield* Effect.sleep(700)
        assert.strictEqual(events.length, 0)
        assert.strictEqual((yield* (yield* Mailbox).peek("bob")).length, 1)
        // Urgent so neither the burst wait nor the gap gets in the way: only the pair limit can stop these.
        for (let i = 1; i <= 4; i++) {
          yield* send("alice", "bob", `ping ${i}`, { priority: "urgent" })
          yield* Effect.sleep(250)
        }
        assert.strictEqual(events.length, 2)
        yield* send("carol", "bob", "other pair", { priority: "urgent" })
        yield* Effect.sleep(300)
        assert.strictEqual(events.length, 3)
        assert.deepStrictEqual(events[2]!.messages.map((m) => m.from), ["carol"])
      }).pipe(Effect.provide(services(root, { ...fast, pairMax: 2, pairWindowMs: 60_000 })), Effect.scoped)
    ))

  it.live("rule 6: a message read elsewhere before the wake is not delivered twice", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const mailbox = yield* Mailbox
        const { events } = yield* startWatcher("bob")
        yield* send("alice", "bob", "first")
        yield* Effect.sleep(100)
        const elsewhere = yield* mailbox.read("bob") // e.g. the Stop hook got there first
        assert.strictEqual(elsewhere.length, 1)
        yield* Effect.sleep(800)
        assert.strictEqual(events.length, 0)
        yield* send("alice", "bob", "second")
        yield* Effect.sleep(800)
        assert.strictEqual(events.length, 1)
        assert.deepStrictEqual(events[0]!.messages.map((m) => m.text), ["second"])
      }).pipe(Effect.provide(services(root)), Effect.scoped)
    ))

  it.live("rule 7: at most one wake per gap per box; held mail joins the next wake", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const { events } = yield* startWatcher("bob")
        yield* send("alice", "bob", "one")
        yield* Effect.sleep(500) // first wake at ~300 ms
        assert.strictEqual(events.length, 1)
        yield* send("carol", "bob", "two")
        yield* send("dave", "bob", "three")
        yield* Effect.sleep(1700) // second wake only after the 1.5 s gap
        assert.strictEqual(events.length, 2)
        assert.isAtLeast(events[1]!.at - events[0]!.at, 1400)
        assert.deepStrictEqual(events[1]!.messages.map((m) => m.text), ["two", "three"])
      }).pipe(Effect.provide(services(root, { ...fast, minGapMs: 1500 })), Effect.scoped)
    ))

  it.live("one watcher per box: a second is refused, a stale lock is taken over, the lock goes on exit", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const lockFile = path.join(yield* (yield* Mailbox).boxPath("bob"), ".watch.lock")
        const scope = yield* Scope.make()
        const first = yield* startWatcher("bob").pipe(Scope.provide(scope))
        const second = yield* Effect.exit(watch("bob").pipe(Stream.take(1), Stream.runDrain, Effect.timeout(2000)))
        assert.isTrue(Exit.isFailure(second))
        assert.include(String(Exit.isFailure(second) ? second.cause : ""), "already has a watcher")
        // The heartbeat keeps the lock fresh past its expiry.
        yield* Effect.sleep(1300)
        assert.isUndefined(first.fiber.pollUnsafe(), "first watcher should still run")
        yield* Scope.close(scope, Exit.void)
        assert.isFalse(yield* fs.exists(lockFile))
        // A lock left by a crashed watcher (old heartbeat) is taken over.
        yield* fs.writeFileString(lockFile, JSON.stringify({ nonce: "dead", pid: 1, host: "gone", at: Date.now() - 5000 }))
        const { events } = yield* startWatcher("bob")
        yield* send("alice", "bob", "after takeover")
        yield* Effect.sleep(700)
        assert.strictEqual(events.length, 1)
      }).pipe(Effect.provide(services(root)), Effect.scoped)
    ))

  it.live("an unwatched box: send warns until a watcher or session shows up", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const presence = yield* Presence
        assert.isTrue(Option.isSome(yield* presence.unwatchedWarning("typo-box")))
        yield* presence.setState("lane", "idle")
        assert.isTrue(Option.isNone(yield* presence.unwatchedWarning("lane")))
        yield* startWatcher("watched")
        assert.isTrue(Option.isNone(yield* presence.unwatchedWarning("watched")))
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const dir = yield* (yield* Mailbox).boxPath("old")
        yield* fs.writeFileString(path.join(dir, ".state"), JSON.stringify({ state: "idle", at: Date.now() - 600_001 }))
        assert.isTrue(Option.isSome(yield* presence.unwatchedWarning("old")))
      }).pipe(Effect.provide(services(root, { ...fast, unwatchedMs: 600_000 })), Effect.scoped)
    ))

  it.live("history shows filed mail after a lost wake; boxes shows the oldest unread", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const mailbox = yield* Mailbox
        yield* send("alice", "bob", "a")
        yield* send("alice", "bob", "b")
        yield* mailbox.read("bob")
        yield* send("alice", "bob", "c")
        assert.deepStrictEqual((yield* mailbox.history("bob", 1)).map((m) => m.text), ["b"])
        assert.deepStrictEqual((yield* mailbox.history("bob", 10)).map((m) => m.text), ["a", "b"])
        const info = (yield* mailbox.listBoxes).find((b) => b.box === "bob")!
        assert.strictEqual(info.unread, 1)
        assert.isTrue(info.oldestUnreadAt !== undefined && Date.now() - info.oldestUnreadAt < 60_000)
      }).pipe(Effect.provide(services(root)))
    ))
})
