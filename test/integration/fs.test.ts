import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, ConfigProvider, Effect, Fiber, FileSystem, Layer, Path } from "effect"
import { MailConfig, Mailbox } from "../../src/Mailbox.ts"
import { Origin } from "../../src/Origin.ts"
import { tempDir } from "../support/cli.ts"
import { platform } from "../support/platform.ts"

/** A Mailbox over a real folder. Each call is a separate instance, like a separate process. */
const instance = (root: string) =>
  Mailbox.layer.pipe(Layer.provide(MailConfig.make({ root, pollInterval: 20 })), Layer.provide(platform))
const on = (root: string) => <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.provide(effect, instance(root))
const use = <A, E, R>(f: (m: Mailbox["Service"]) => Effect.Effect<A, E, R>) => Effect.flatMap(Effect.service(Mailbox), f)

const withRoot = <A, E, R>(f: (root: string) => Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    return yield* f(yield* tempDir("lanmail-fs-"))
  }).pipe(Effect.scoped, Effect.provide(platform))

describe.concurrent("real file system", () => {
  it.live("concurrent senders in separate instances lose nothing", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        yield* Effect.forEach(["s1", "s2", "s3", "s4", "s5"], (from) =>
          Effect.forEach(Arr.range(1, 20), (n) => use((m) => m.send({ from, to: "inbox", text: `${from} #${n}` }))).pipe(on(root)),
          { concurrency: "unbounded" })
        const messages = yield* use((m) => m.read("inbox")).pipe(on(root))
        assert.strictEqual(messages.length, 100)
        assert.strictEqual(new Set(Arr.map(messages, (m) => m.id)).size, 100)
      })))

  it.live("each message goes to exactly one of several readers in separate instances (Windows double-rename)", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        yield* Effect.forEach(Arr.range(1, 100), (n) => use((m) => m.send({ from: "sender", to: "shared", text: `#${n}` })), { concurrency: 8 }).pipe(on(root))
        const results = yield* Effect.all(Arr.map(Arr.range(1, 6), () => use((m) => m.read("shared")).pipe(on(root))), { concurrency: "unbounded" })
        const texts = Arr.map(Arr.flatten(results), (m) => m.text)
        assert.strictEqual(texts.length, 100)
        assert.strictEqual(new Set(texts).size, 100)
      })))

  it.live("never shows a half-written message", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const big = "x".repeat(512 * 1024)
        const writer = Effect.forEach(Arr.range(1, 20), () => use((m) => m.send({ from: "w", to: "big", text: big }))).pipe(on(root))
        const reader = use((m) => m.read("big")).pipe(Effect.repeat({ times: 40 }), on(root))
        yield* Effect.all([writer, reader], { concurrency: 2 })
        const rest = yield* use((m) => m.peek("big")).pipe(on(root))
        for (const m of rest) assert.strictEqual(m.text.length, big.length)
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const filed = yield* fs.readDirectory(path.join(root, "big", "read"))
        for (const f of filed) {
          const content = yield* fs.readFileString(path.join(root, "big", "read", f))
          assert.isTrue(content.endsWith(big + "\n"), `truncated file ${f}`)
        }
        assert.strictEqual(filed.length + rest.length, 20)
      })))

  it.live("wait wakes on mail from another instance (file events or the 20 ms poll)", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const fiber = yield* Effect.forkChild(use((m) => m.wait("sleeper", "10 seconds")).pipe(on(root)))
        const sent = yield* use((m) => m.send({ from: "waker", to: "sleeper", text: "wake up" })).pipe(on(root))
        assert.deepStrictEqual(Arr.map(yield* Fiber.join(fiber), (m) => m.id), [sent.id])
      })))

  it.live("works with Windows-style, mixed-separator and spaced paths", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const path = yield* Path.Path
        const nested = path.join(root, "with space", "mail root")
        yield* use((m) => m.send({ from: "a", to: "b", text: "path ok" })).pipe(on(nested.replace(/\\/g, "/")))
        const back = nested.replace(/\//g, path.sep)
        assert.deepStrictEqual(Arr.map(yield* use((m) => m.read("b")).pipe(on(back)), (m) => m.text), ["path ok"])
      })))

  it.live("origin records real git facts of a checkout", () =>
    Effect.gen(function*() {
      const o = yield* Effect.flatMap(Effect.service(Origin), (origin) => origin.trace({ via: "test/1" })).pipe(
        Effect.provide(Origin.layer.pipe(Layer.provide(platform), Layer.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({ LANMAIL_GIT_TIMEOUT_MS: "20000" })))))
      )
      assert.match(o.commit ?? "", /^[0-9a-f]{40}$/)
      assert.isString(o.branch)
    }))
})
