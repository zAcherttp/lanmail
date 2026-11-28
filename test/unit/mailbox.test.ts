import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, Exit, Fiber, FileSystem, Layer, Option, Path, Stream } from "effect"
import { TestClock } from "effect/testing"
import { MailConfig, Mailbox } from "../../src/Mailbox.ts"
import { ROOT, memoryPlatform, send, unitServices } from "../support/layers.ts"

const mailbox = Effect.service(Mailbox)

describe("Mailbox", () => {
  it.effect("sends, peeks, reads and files", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      const sent = yield* m.send({ from: "alice", to: "bob", text: "hello", thread: "t" })
      assert.deepStrictEqual(yield* m.peek("bob"), [sent])
      const read = yield* m.read("bob")
      assert.deepStrictEqual(Arr.map(read, (x) => [x.id, x.text, x.thread]), [[sent.id, "hello", "t"]])
      assert.isString(read[0]?.read_at)
      assert.deepStrictEqual(yield* m.read("bob"), [])
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      assert.isTrue(yield* fs.exists(path.join(ROOT, "bob", "read", sent.id + ".md")))
      assert.deepStrictEqual(yield* m.listBoxes, [{ box: "bob", unread: 0 }])
    }).pipe(Effect.provide(unitServices())))

  it.effect("keeps every message from concurrent senders, in send order per sender", () =>
    Effect.gen(function*() {
      const senders = ["s1", "s2", "s3", "s4", "s5"]
      yield* Effect.forEach(senders, (from) =>
        Effect.forEach(Arr.range(1, 20), (n) => send(from, "inbox", `${from} #${n}`)), { concurrency: "unbounded" })
      const messages = yield* Effect.flatMap(mailbox, (m) => m.read("inbox"))
      assert.strictEqual(messages.length, 100)
      assert.strictEqual(new Set(Arr.map(messages, (m) => m.id)).size, 100)
      for (const from of senders) {
        const mine = Arr.map(Arr.filter(messages, (m) => m.from === from), (m) => m.text)
        assert.deepStrictEqual(mine, Arr.map(Arr.range(1, 20), (n) => `${from} #${n}`))
      }
    }).pipe(Effect.provide(unitServices())))

  it.effect("gives each message to exactly one of several concurrent readers", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      yield* Effect.forEach(Arr.range(1, 100), (n) => send("sender", "shared", `#${n}`), { concurrency: 8 })
      const results = yield* Effect.all(Arr.map(Arr.range(1, 6), () => m.read("shared")), { concurrency: "unbounded" })
      const texts = Arr.map(Arr.flatten(results), (x) => x.text)
      assert.strictEqual(texts.length, 100)
      assert.strictEqual(new Set(texts).size, 100)
    }).pipe(Effect.provide(unitServices())))

  it.effect("wait returns nothing after its timeout, without real waiting", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      const fiber = yield* Effect.forkChild(m.wait("idle", "10 seconds"))
      yield* TestClock.adjust("9 seconds")
      assert.isUndefined(fiber.pollUnsafe())
      yield* TestClock.adjust("1 second")
      assert.deepStrictEqual(yield* Fiber.join(fiber), [])
    }).pipe(Effect.provide(unitServices())))

  it.effect("wait wakes on the next poll after mail arrives", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      const fiber = yield* Effect.forkChild(m.wait("sleeper", "1 minute"))
      yield* TestClock.adjust("5 seconds")
      const sent = yield* send("waker", "sleeper", "wake up")
      yield* TestClock.adjust("100 millis")
      assert.deepStrictEqual(Arr.map(yield* Fiber.join(fiber), (x) => x.id), [sent.id])
    }).pipe(Effect.provide(unitServices())))

  it.effect("wait returns mail already waiting at once", () =>
    Effect.gen(function*() {
      yield* send("a", "b", "early")
      const got = yield* Effect.flatMap(mailbox, (m) => m.wait("b", "1 minute"))
      assert.deepStrictEqual(Arr.map(got, (x) => x.text), ["early"])
    }).pipe(Effect.provide(unitServices())))

  it.effect("a box survives a restart (a new instance over the same files)", () =>
    Effect.gen(function*() {
      yield* send("a", "b", "before restart")
      const fs = yield* FileSystem.FileSystem
      const fresh = Mailbox.layer.pipe(
        Layer.provide(MailConfig.make({ root: ROOT })),
        Layer.provide(Layer.succeed(FileSystem.FileSystem, fs)),
        Layer.provide(memoryPlatform())
      )
      const got = yield* Effect.flatMap(mailbox, (m) => m.read("b")).pipe(Effect.provide(fresh))
      assert.deepStrictEqual(Arr.map(got, (x) => x.text), ["before restart"])
    }).pipe(Effect.provide(unitServices())))

  it.effect("tail streams new mail; with keep it leaves mail unread and emits each once", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      yield* send("a", "t", "one")
      const fiber = yield* Effect.forkChild(m.tail("t", { keep: true }).pipe(Stream.take(3), Stream.runCollect))
      yield* TestClock.adjust("300 millis")
      yield* send("a", "t", "two")
      yield* TestClock.adjust("300 millis")
      yield* send("a", "t", "three")
      yield* TestClock.adjust("300 millis")
      assert.deepStrictEqual(Arr.map(Arr.fromIterable(yield* Fiber.join(fiber)), (x) => x.text), ["one", "two", "three"])
      assert.strictEqual((yield* m.peek("t")).length, 3)
      const filed = yield* m.tail("t").pipe(Stream.take(3), Stream.runCollect)
      assert.strictEqual(Arr.fromIterable(filed).length, 3)
      assert.strictEqual((yield* m.peek("t")).length, 0)
    }).pipe(Effect.provide(unitServices())))

  it.effect("a crashed reader's empty placeholder is taken over after 30 s", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const sent = yield* send("a", "b", "stuck")
      yield* fs.writeFileString(path.join(ROOT, "b", "read", sent.id + ".md"), "", { flag: "wx" })
      assert.deepStrictEqual(yield* m.read("b"), [], "a fresh placeholder belongs to a live reader")
      yield* TestClock.adjust("29 seconds")
      assert.deepStrictEqual(yield* m.read("b"), [])
      yield* TestClock.adjust("2 seconds")
      assert.deepStrictEqual(Arr.map(yield* m.read("b"), (x) => x.text), ["stuck"])
    }).pipe(Effect.provide(unitServices())))

  it.effect("rejects box names that escape the root", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      for (const bad of ["../x", "a/b", "a\\b", "", ".hidden", "C:"]) {
        assert.isTrue(Exit.isFailure(yield* Effect.exit(m.send({ from: "a", to: bad, text: "no" }))), `accepted "${bad}"`)
      }
    }).pipe(Effect.provide(unitServices())))

  it.effect("self needs a box", () =>
    Effect.gen(function*() {
      assert.isTrue(Exit.isFailure(yield* Effect.exit(Effect.flatMap(mailbox, (m) => m.self).pipe(Effect.provide(unitServices())))))
      assert.strictEqual(yield* Effect.flatMap(mailbox, (m) => m.self).pipe(Effect.provide(unitServices({ box: "me" }))), "me")
    }))

  it.effect("history shows filed mail; boxes shows the oldest unread's time", () =>
    Effect.gen(function*() {
      const m = yield* mailbox
      yield* send("alice", "bob", "a")
      yield* send("alice", "bob", "b")
      yield* m.read("bob")
      yield* TestClock.adjust("1 minute")
      yield* send("alice", "bob", "c")
      assert.deepStrictEqual(Arr.map(yield* m.history("bob", 1), (x) => x.text), ["b"])
      assert.deepStrictEqual(Arr.map(yield* m.history("bob", 10), (x) => x.text), ["a", "b"])
      const info = Option.getOrThrow(Arr.findFirst(yield* m.listBoxes, (b) => b.box === "bob"))
      assert.strictEqual(info.unread, 1)
      assert.strictEqual(info.oldestUnreadAt, 60_000)
    }).pipe(Effect.provide(unitServices())))
})
