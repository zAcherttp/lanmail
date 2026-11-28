import { assert, describe, it } from "@effect/vitest"
import { NodeServices } from "@effect/platform-node"
import { Array as Arr, Effect, Exit, Fiber, FileSystem, Layer, Path, Stream } from "effect"
import { MailConfig, Mailbox } from "../src/Mailbox.ts"
import { platform } from "./support.ts"

/** A fresh Mailbox over a root. Each call builds a separate instance, like a separate process. */
const mailboxLayer = (root: string, box?: string) =>
  Mailbox.layer.pipe(
    Layer.provide(MailConfig.make({ root, pollInterval: 100, ...(box === undefined ? {} : { box }) })),
    Layer.provide(platform)
  )

const withRoot = <A, E, R>(f: (root: string) => Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "agent-mail-test-" })
    return yield* f(root)
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer))

const inBox = (root: string, box?: string) => <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.provide(effect, mailboxLayer(root, box))

const use = <A, E, R>(f: (mailbox: Mailbox["Service"]) => Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    return yield* f(yield* Mailbox)
  })

describe("Mailbox", () => {
  it.live("sends, peeks, reads and files", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const mailbox = yield* Mailbox
        const sent = yield* mailbox.send({ from: "alice", to: "bob", text: "hello", thread: "t" })
        assert.deepStrictEqual(yield* mailbox.peek("bob"), [sent])
        const read = yield* mailbox.read("bob")
        assert.deepStrictEqual(read.map((m) => [m.id, m.text, m.thread]), [[sent.id, "hello", "t"]])
        assert.isString(read[0]!.read_at)
        assert.deepStrictEqual(yield* mailbox.read("bob"), [])
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        assert.isTrue(yield* fs.exists(path.join(root, "bob", "read", sent.id + ".md")))
        assert.deepStrictEqual(yield* mailbox.listBoxes, [{ box: "bob", unread: 0 }])
      }).pipe(inBox(root))
    ))

  it.live("keeps every message from concurrent senders, in send order per sender", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const senders = ["s1", "s2", "s3", "s4", "s5"]
        // Each sender is its own Mailbox instance, like a separate process.
        yield* Effect.forEach(senders, (from) =>
          Effect.forEach(Arr.range(1, 20), (n) => use((m) => m.send({ from, to: "inbox", text: `${from} #${n}` }))).pipe(
            inBox(root)
          ), { concurrency: "unbounded" })
        const messages = yield* use((m) => m.read("inbox")).pipe(inBox(root))
        assert.strictEqual(messages.length, 100)
        assert.strictEqual(new Set(messages.map((m) => m.id)).size, 100)
        for (const from of senders) {
          const mine = messages.filter((m) => m.from === from).map((m) => m.text)
          assert.deepStrictEqual(mine, Arr.range(1, 20).map((n) => `${from} #${n}`))
        }
      })
    ))

  it.live("gives each message to exactly one of several concurrent readers", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        yield* Effect.forEach(Arr.range(1, 100), (n) => use((m) => m.send({ from: "sender", to: "shared", text: `#${n}` })), {
          concurrency: 8
        }).pipe(inBox(root))
        const readers = Arr.range(1, 6).map(() => use((m) => m.read("shared")).pipe(inBox(root)))
        const results = yield* Effect.all(readers, { concurrency: "unbounded" })
        const texts = results.flat().map((m) => m.text)
        assert.strictEqual(texts.length, 100)
        assert.strictEqual(new Set(texts).size, 100)
      })
    ))

  it.live("never shows a half-written message", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const big = "x".repeat(512 * 1024)
        const writer = Effect.forEach(Arr.range(1, 20), () => use((m) => m.send({ from: "w", to: "big", text: big }))).pipe(
          inBox(root)
        )
        const reader = use((m) => m.read("big")).pipe(Effect.repeat({ times: 40 }), inBox(root))
        yield* Effect.all([writer, reader], { concurrency: 2 })
        const rest = yield* use((m) => m.peek("big")).pipe(inBox(root))
        for (const m of rest) assert.strictEqual(m.text.length, big.length)
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const filed = yield* fs.readDirectory(path.join(root, "big", "read"))
        for (const f of filed) {
          const content = yield* fs.readFileString(path.join(root, "big", "read", f))
          assert.isTrue(content.endsWith(big + "\n"), `truncated file ${f}`)
        }
        assert.strictEqual(filed.length + rest.length, 20)
      })
    ))

  it.live("wait returns nothing after its timeout", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const mailbox = yield* Mailbox
        const started = Date.now()
        const messages = yield* mailbox.wait("idle", 400)
        const elapsed = Date.now() - started
        assert.deepStrictEqual(messages, [])
        assert.isTrue(elapsed >= 350 && elapsed < 3000, `elapsed ${elapsed} ms`)
      }).pipe(inBox(root))
    ))

  it.live("wait wakes when mail arrives from another instance", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const fiber = yield* Effect.forkChild(use((m) => m.wait("sleeper", 10_000)).pipe(inBox(root)))
        yield* Effect.sleep(300)
        const started = Date.now()
        const sent = yield* use((m) => m.send({ from: "waker", to: "sleeper", text: "wake up" })).pipe(inBox(root))
        const got = yield* Fiber.join(fiber)
        const latency = Date.now() - started
        assert.deepStrictEqual(got.map((m) => m.id), [sent.id])
        assert.isTrue(latency < 2000, `latency ${latency} ms`)
      })
    ))

  it.live("wait returns mail already waiting at once", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const mailbox = yield* Mailbox
        yield* mailbox.send({ from: "a", to: "b", text: "early" })
        const got = yield* mailbox.wait("b", 10_000)
        assert.deepStrictEqual(got.map((m) => m.text), ["early"])
      }).pipe(inBox(root))
    ))

  it.live("a box survives a restart", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        yield* use((m) => m.send({ from: "a", to: "b", text: "before restart" })).pipe(inBox(root))
        // A brand-new instance (new process) sees the same mail.
        const got = yield* use((m) => m.read("b")).pipe(inBox(root))
        assert.deepStrictEqual(got.map((m) => m.text), ["before restart"])
      })
    ))

  it.live("tail streams new mail; with keep it leaves mail unread and emits each once", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const mailbox = yield* Mailbox
        yield* mailbox.send({ from: "a", to: "t", text: "one" })
        const fiber = yield* Effect.forkChild(mailbox.tail("t", { keep: true }).pipe(Stream.take(3), Stream.runCollect))
        yield* Effect.sleep(300)
        yield* mailbox.send({ from: "a", to: "t", text: "two" })
        yield* Effect.sleep(300)
        yield* mailbox.send({ from: "a", to: "t", text: "three" })
        const got = yield* Fiber.join(fiber)
        assert.deepStrictEqual(Array.from(got).map((m) => m.text), ["one", "two", "three"])
        assert.strictEqual((yield* mailbox.peek("t")).length, 3)
        const filed = yield* mailbox.tail("t").pipe(Stream.take(3), Stream.runCollect)
        assert.strictEqual(Array.from(filed).length, 3)
        assert.strictEqual((yield* mailbox.peek("t")).length, 0)
      }).pipe(inBox(root))
    ))

  it.live("works with Windows-style, mixed-separator and spaced paths", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const path = yield* Path.Path
        const nested = path.join(root, "with space", "mail root")
        const forward = nested.replace(/\\/g, "/")
        yield* use((m) => m.send({ from: "a", to: "b", text: "path ok" })).pipe(inBox(forward))
        const backward = process.platform === "win32" ? nested.replace(/\//g, "\\") : nested
        const got = yield* use((m) => m.read("b")).pipe(inBox(backward))
        assert.deepStrictEqual(got.map((m) => m.text), ["path ok"])
      })
    ))

  it.live("rejects box names that escape the root", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const mailbox = yield* Mailbox
        for (const bad of ["../x", "a/b", "a\\b", "", ".hidden", "C:"]) {
          const exit = yield* Effect.exit(mailbox.send({ from: "a", to: bad, text: "no" }))
          assert.isTrue(Exit.isFailure(exit), `accepted "${bad}"`)
        }
      }).pipe(inBox(root))
    ))

  it.live("self needs a box", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const none = yield* Effect.exit(use((m) => m.self).pipe(inBox(root)))
        assert.isTrue(Exit.isFailure(none))
        assert.strictEqual(yield* use((m) => m.self).pipe(inBox(root, "me")), "me")
      })
    ))
})
