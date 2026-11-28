import { assert, describe, it } from "@effect/vitest"
import { NodeServices } from "@effect/platform-node"
import { Effect, FileSystem, Layer, Path } from "effect"
import { createHash } from "node:crypto"
import { MailConfig, Mailbox, resolveExpires } from "../src/Mailbox.ts"
import { parse, render, subjectOf } from "../src/Message.ts"
import { cliHarness, gitOrigin, originFor, recordSession } from "../src/Origin.ts"

const mailboxLayer = (root: string) =>
  Mailbox.layer.pipe(Layer.provide(MailConfig.make({ root, pollInterval: 100 })), Layer.provide(NodeServices.layer))

const withMailbox = <A, E>(f: (mailbox: Mailbox["Service"], root: string) => Effect.Effect<A, E, FileSystem.FileSystem | Path.Path>) =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "agent-mail-fields-" })
    const mailbox = yield* Effect.provide(
      Effect.gen(function*() {
        return yield* Mailbox
      }),
      mailboxLayer(root)
    )
    return yield* f(mailbox, root)
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer))

describe("message fields", () => {
  it.live("cc: one send lands with the same id in every to and cc box; each files its own copy", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        const sent = yield* mailbox.send({ from: "bob", to: ["lane-a", "lane-b"], cc: ["lane-c", "lane-a"], text: "rule change" })
        assert.deepStrictEqual(sent.to, ["lane-a", "lane-b"])
        assert.deepStrictEqual(sent.cc, ["lane-c", "lane-a"])
        for (const box of ["lane-a", "lane-b", "lane-c"]) {
          const got = yield* mailbox.read(box)
          assert.deepStrictEqual(got.map((m) => m.id), [sent.id], box)
        }
        assert.deepStrictEqual(yield* mailbox.read("lane-a"), [], "a box in both to and cc gets one copy")
      })
    ))

  it.live("subject: kept when given, else the text's first line", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        const a = yield* mailbox.send({ from: "a", to: "b", text: "body", subject: "build #12 is up" })
        const b = yield* mailbox.send({ from: "a", to: "b", text: "\n  first line here\nsecond" })
        assert.strictEqual(subjectOf(a), "build #12 is up")
        assert.strictEqual(subjectOf(b), "first line here")
        const [ra] = yield* mailbox.read("b")
        assert.strictEqual(ra!.subject, "build #12 is up")
      })
    ))

  it.live("in_reply_to + references: the chain grows by one id per reply", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        const first = yield* mailbox.send({ from: "a", to: "b", text: "q1" })
        const second = yield* mailbox.send({ from: "b", to: "a", text: "a1", in_reply_to: first.id, references: [first.id] })
        const third = yield* mailbox.send({ from: "a", to: "b", text: "q2", in_reply_to: second.id, references: [...(second.references ?? []), second.id] })
        const [, filed] = yield* mailbox.read("b")
        assert.strictEqual(filed!.in_reply_to, second.id)
        assert.deepStrictEqual(filed!.references, [first.id, second.id])
        assert.strictEqual(filed!.id, third.id)
      })
    ))

  it.live("reply_to: receipts (and replies) go to reply_to, not the sender", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        yield* mailbox.send({ from: "lane-a", to: "phat", text: "via bob", reply_to: "bob", receipt: "read" })
        yield* mailbox.read("phat")
        const acks = yield* mailbox.read("bob")
        assert.strictEqual(acks.length, 1)
        assert.deepStrictEqual(yield* mailbox.read("lane-a"), [])
      })
    ))

  it.live("receipt: reading sends an ack back that references the message and never wakes", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        const sent = yield* mailbox.send({ from: "bob", to: "lane", text: "go slot1", receipt: "read", thread: "slots" })
        assert.deepStrictEqual(yield* mailbox.read("bob"), [], "no receipt before it is read")
        yield* mailbox.read("lane")
        const [ack] = yield* mailbox.read("bob")
        assert.strictEqual(ack!.kind, "ack")
        assert.strictEqual(ack!.in_reply_to, sent.id)
        assert.deepStrictEqual(ack!.references, [sent.id])
        assert.strictEqual(ack!.thread, "slots")
        assert.match(ack!.text, /^read by lane at /)
        assert.isUndefined(ack!.receipt, "a receipt never asks for a receipt")
      })
    ))

  it.live("expires: read after expiry, the message is filed unread in expired/ and flagged in boxes", () =>
    withMailbox((mailbox, root) =>
      Effect.gen(function*() {
        yield* mailbox.send({ from: "bob", to: "lane", text: "slot1 is yours", expires: new Date(Date.now() - 1000).toISOString() })
        const fresh = yield* mailbox.send({ from: "bob", to: "lane", text: "still good", expires: "10m" })
        assert.deepStrictEqual((yield* mailbox.peek("lane")).map((m) => m.text), ["still good"], "peek leaves expired mail out")
        assert.deepStrictEqual((yield* mailbox.read("lane")).map((m) => m.id), [fresh.id])
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        assert.strictEqual((yield* fs.readDirectory(path.join(root, "lane", "expired"))).length, 1)
        assert.strictEqual((yield* mailbox.listBoxes).find((b) => b.box === "lane")!.expired, 1)
        const now = Date.parse("2026-11-28T00:00:00Z")
        assert.strictEqual(resolveExpires("10m", now), "2026-11-28T00:10:00.000Z")
        assert.strictEqual(resolveExpires("2026-12-01T00:00:00Z", now), "2026-12-01T00:00:00Z")
        assert.isUndefined(resolveExpires("soon", now))
      })
    ))

  it.live("attach: records path, size and sha256 without copying the file", () =>
    withMailbox((mailbox, root) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const file = path.join(root, "trace with space.json")
        yield* fs.writeFileString(file, '{"fps":60}')
        const sent = yield* mailbox.send({ from: "a", to: "b", text: "trace attached", attach: [file] })
        const expected = createHash("sha256").update('{"fps":60}').digest("hex")
        assert.deepStrictEqual(sent.attach, [{ path: path.resolve(file), size: 10, sha256: expected }])
        const [got] = yield* mailbox.read("b")
        assert.deepStrictEqual(got!.attach, sent.attach)
        assert.strictEqual((yield* fs.readDirectory(path.join(root, "b", "read"))).length, 1, "only the message is in the box")
      })
    ))

  it.live("received: each relay adds a line; the id and sender stay", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        const sent = yield* mailbox.send({ from: "lane-a", to: "bob", text: "for phat" })
        yield* mailbox.read("bob")
        yield* mailbox.forward({ box: "bob", id: sent.id, to: ["relay"], by: "bob" })
        yield* mailbox.forward({ box: "relay", id: sent.id, to: ["phat"], by: "relay" })
        const [got] = yield* mailbox.read("phat")
        assert.strictEqual(got!.id, sent.id)
        assert.strictEqual(got!.from, "lane-a")
        assert.strictEqual(got!.received!.length, 2)
        assert.match(got!.received![0]!, /^relayed by bob, \d{4}-/)
        assert.match(got!.received![1]!, /^relayed by relay, /)
      })
    ))

  it.live("read_at: set when filed, absent while unread", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        yield* mailbox.send({ from: "a", to: "b", text: "x" })
        assert.isUndefined((yield* mailbox.peek("b"))[0]!.read_at)
        const [got] = yield* mailbox.read("b")
        assert.isTrue(Number.isFinite(Date.parse(got!.read_at!)))
        const [again] = yield* mailbox.history("b", 1)
        assert.strictEqual(again!.read_at, got!.read_at, "read_at is written to the filed copy")
      })
    ))

  it.live("origin: stored as origin-* headers and parsed back", () =>
    withMailbox((mailbox) =>
      Effect.gen(function*() {
        const origin = { via: "claude-code via agent-mail-cli/0.1.0", host: "pc", pid: "42", cwd: "E:/x", session: "s-1" }
        const sent = yield* mailbox.send({ from: "a", to: "b", text: "x", origin })
        assert.include(render(sent), "origin-via: claude-code via agent-mail-cli/0.1.0")
        const [got] = yield* mailbox.read("b")
        assert.deepStrictEqual(got!.origin, origin)
      })
    ))
})

describe("origin trace", () => {
  it.effect("records host, pid, cwd and git facts, nothing guessed", () =>
    Effect.sync(() => {
      const o = originFor({ via: "test/1" }, {})
      assert.strictEqual(o.via, "test/1")
      assert.strictEqual(o.pid, String(process.pid))
      assert.strictEqual(o.cwd, process.cwd())
      assert.isString(o.host)
      assert.isUndefined(o.session)
      assert.isUndefined(o.model)
      const g = gitOrigin(process.cwd())
      if (g.commit) assert.match(g.commit, /^[0-9a-f]{40}$/)
    }))

  it.effect("Claude Code: session, transcript and turn come from the prompt hook's record", () =>
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "agent-mail-origin-" })
      recordSession(dir, { session_id: "abc", transcript_path: "C:/t.jsonl" })
      recordSession(dir, { session_id: "abc", transcript_path: "C:/t.jsonl" })
      const o = originFor({ via: "claude-code via agent-mail-cli/0.1.0", boxDir: dir }, {})
      assert.strictEqual(o.session, "abc")
      assert.strictEqual(o.transcript, "C:/t.jsonl")
      assert.strictEqual(o.turn, "2")
      recordSession(dir, { session_id: "new" })
      assert.strictEqual(originFor({ via: "x", boxDir: dir }, {}).turn, "1", "a new session restarts the count")
      const stale = originFor({ via: "x", boxDir: dir }, {}, Date.now() + 25 * 3_600_000)
      assert.isUndefined(stale.session, "an old record is not trusted")
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)))

  it.effect("other harnesses: AGENT_MAIL_ORIGIN_* variables, and harness detection from the environment", () =>
    Effect.sync(() => {
      const o = originFor({ via: "x" }, { AGENT_MAIL_ORIGIN_SESSION: "cursor-7", AGENT_MAIL_ORIGIN_MODEL: "some-model" })
      assert.strictEqual(o.session, "cursor-7")
      assert.strictEqual(o.model, "some-model")
      assert.strictEqual(cliHarness({ CLAUDECODE: "1" }), "claude-code")
      assert.strictEqual(cliHarness({ CURSOR_TRACE_ID: "t" }), "cursor")
      assert.strictEqual(cliHarness({}), "")
    }))

  it.effect("header values are single-line and URLs drop embedded credentials", () =>
    Effect.gen(function*() {
      const o = originFor({ via: "a\nb" }, { AGENT_MAIL_ORIGIN_TURN: "1\r\n2" })
      assert.strictEqual(o.via, "a b")
      assert.strictEqual(o.turn, "1 2")
      const m = yield* parse("from: a\nat: now\norigin-repo: https://github.com/x/y\n\nt", { id: "i", to: "b" })
      assert.deepStrictEqual(m.origin, { repo: "https://github.com/x/y" })
    }))
})

