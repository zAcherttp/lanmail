import { assert, describe, it } from "@effect/vitest"
import { Effect, Exit } from "effect"
import { Message, parse, render } from "../../src/Message.ts"

describe("Message", () => {
  it.effect("round-trips through the file format", () =>
    Effect.gen(function*() {
      const message = new Message({
        id: "20261128T004905123Z-01abcdef-bob",
        from: "bob",
        to: ["agent-mail"],
        at: "2026-11-28T00:49:05.123Z",
        thread: "release",
        text: "line one\n\nline three: with a colon\n"
      })
      const parsed = yield* parse(render(message), { id: "ignored", to: "ignored" })
      assert.deepStrictEqual(parsed, message)
    }))

  it.effect("round-trips without a thread", () =>
    Effect.gen(function*() {
      const message = new Message({ id: "x", from: "a", to: ["b"], at: "now", text: "hi" })
      const parsed = yield* parse(render(message), { id: "x", to: "b" })
      assert.deepStrictEqual(parsed, message)
      assert.isUndefined(parsed.thread)
    }))

  it.effect("parses the legacy mail.sh format, CRLF and a BOM", () =>
    Effect.gen(function*() {
      const legacy = String.fromCharCode(0xfeff) + "from: bob\r\nat: 2026-11-28 00:46:54\r\n\r\ngo slot1\r\n"
      const parsed = yield* parse(legacy, { id: "20261128-004654-123-bob", to: "agent-mail" })
      assert.strictEqual(parsed.id, "20261128-004654-123-bob")
      assert.deepStrictEqual(parsed.to, ["agent-mail"])
      assert.strictEqual(parsed.from, "bob")
      assert.strictEqual(parsed.at, "2026-11-28 00:46:54")
      assert.strictEqual(parsed.text, "go slot1")
    }))

  it.effect("round-trips priority and kind, and ignores unknown header keys", () =>
    Effect.gen(function*() {
      const message = new Message({ id: "x", from: "a", to: ["b"], at: "now", priority: "urgent", kind: "ack", text: "ok" })
      assert.deepStrictEqual(yield* parse(render(message), { id: "x", to: "b" }), message)
      const future = yield* parse("from: a\nat: now\nx-new-field: whatever\n\nhi", { id: "x", to: "b" })
      assert.strictEqual(future.text, "hi")
    }))

  it.effect("rejects bad headers and bad box names", () =>
    Effect.gen(function*() {
      const noColon = yield* Effect.exit(parse("garbage\n\ntext", { id: "x", to: "b" }))
      assert.isTrue(Exit.isFailure(noColon))
      const badFrom = yield* Effect.exit(parse("from: ../etc\nat: now\n\ntext", { id: "x", to: "b" }))
      assert.isTrue(Exit.isFailure(badFrom))
      const missingFrom = yield* Effect.exit(parse("at: now\n\ntext", { id: "x", to: "b" }))
      assert.isTrue(Exit.isFailure(missingFrom))
    }))
})
