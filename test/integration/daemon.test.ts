import { assert, describe, it } from "@effect/vitest"
import { NodeCrypto, NodePath } from "@effect/platform-node"
import { Array as Arr, Effect, FileSystem, Layer, Option, Path, Ref, Schema, String as Str } from "effect"
import { Host } from "../../src/Host.ts"
import { serverAddress } from "../../src/Server.ts"
import { decodeLine, eventually, runCli, startCli, tempDir } from "../support/cli.ts"
import { platform } from "../support/platform.ts"

const Status = Schema.Struct({ pid: Schema.Number, subscribers: Schema.Array(Schema.String), fsWatches: Schema.Number })
const ServerFile = Schema.Struct({ pid: Schema.Number })
const Wake = Schema.Struct({ messages: Schema.Array(Schema.Struct({ text: Schema.String })) })

const status = (root: string) =>
  runCli(["server", "status"], { AGENT_MAIL_ROOT: root }).pipe(
    Effect.flatMap((r) => decodeLine(Status)(Str.trim(r.stdout)).pipe(Effect.option))
  )
const subscribers = (root: string) => Effect.map(status(root), (s) => Option.match(s, { onNone: () => -1, onSome: (x) => x.subscribers.length }))

/** Kills the root's server (a crash) and, as a finalizer, makes sure none outlives the test. */
const serverPid = (root: string) =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem
    const path = yield* Path.Path
    const text = yield* fs.readFileString(path.join(root, ".server")).pipe(Effect.option)
    return Option.flatMap(text, (t) => Option.map(Schema.decodeUnknownOption(Schema.fromJsonString(ServerFile))(t), (s) => s.pid))
  })
const kill = (pid: number) => Effect.try(() => process.kill(pid)).pipe(Effect.ignore) // effect-ok: tests crash the server on purpose
const killServerAfter = (root: string) =>
  Effect.addFinalizer(() => Effect.flatMap(serverPid(root), Option.match({ onNone: () => Effect.void, onSome: kill })).pipe(Effect.ignore))

const withRoot = <A, E, R>(f: (root: string) => Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const root = yield* tempDir("agent-mail-daemon-")
    yield* killServerAfter(root)
    return yield* f(root)
  }).pipe(Effect.scoped, Effect.provide(platform))

const wakes = (lines: Ref.Ref<ReadonlyArray<string>>) =>
  Effect.flatMap(Ref.get(lines), (all) => Effect.forEach(all, (l) => decodeLine(Wake)(l)))

describe.concurrent("shared wake server (agent-mail serve)", () => {
  it.live("the first watch starts one server; every watcher on the root shares it; a second watcher on a box is refused", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const ws = yield* Effect.forEach(["w1", "w2", "w3"], (box) => startCli(["watch", "--json"], { AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: box }))
        yield* eventually("3 subscribers", Effect.map(subscribers(root), (n) => n === 3), "30 seconds")
        const s = Option.getOrThrow(yield* status(root))
        assert.strictEqual(s.fsWatches, 1)
        assert.deepStrictEqual(yield* serverPid(root), Option.some(s.pid))
        yield* runCli(["send", "w1,w2", "to all", "--cc", "w3"], { AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "bob" })
        yield* eventually("a wake in each watcher", Effect.map(Effect.forEach(ws, (w) => Ref.get(w.lines)), Arr.every((l) => l.length === 1)))
        for (const w of ws) assert.strictEqual((yield* wakes(w.lines))[0]?.messages[0]?.text, "to all")
        const second = yield* runCli(["watch"], { AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "w1" })
        assert.notStrictEqual(second.exitCode, 0)
        assert.match(second.stdout + second.stderr, /already has a watcher/)
      })), 60_000)

  it.live("a crashed server is restarted by its watchers, which keep getting wakes", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const w = yield* startCli(["watch", "--json"], { AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "lane" })
        yield* eventually("a subscriber", Effect.map(subscribers(root), (n) => n === 1), "30 seconds")
        const first = Option.getOrThrow(yield* serverPid(root))
        yield* kill(first)
        yield* eventually("a new server with the watcher back", Effect.map(status(root), Option.exists((s) => s.pid !== first && s.subscribers.length === 1)), "30 seconds")
        assert.match(yield* Ref.get(w.stderr), /went away; restarting it/)
        yield* runCli(["send", "lane", "after the crash"], { AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "bob" })
        yield* eventually("a wake from the new server", Effect.map(Ref.get(w.lines), (l) => l.length === 1))
        assert.strictEqual((yield* wakes(w.lines))[0]?.messages[0]?.text, "after the crash")
      })), 60_000)

  it.live("with no server possible, watch falls back to watching its own box directly", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const w = yield* startCli(["watch", "--json"], { AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "solo", AGENT_MAIL_NO_SERVER: "1", AGENT_MAIL_SERVER_START_MS: "100" })
        yield* eventually("the fallback", Effect.map(Ref.get(w.stderr), Str.includes("watching solo directly")))
        yield* runCli(["send", "solo", "direct"], { AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "bob" })
        yield* eventually("a direct wake", Effect.map(Ref.get(w.lines), (l) => l.length === 1))
        assert.isFalse(yield* fs.exists(path.join(root, ".server")))
      })), 60_000)

  it.live("no named root means nothing runs in the background", () =>
    withRoot((home) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const cwd = yield* tempDir("agent-mail-cwd-")
        const env = { HOME: home, USERPROFILE: home, AGENT_MAIL_BOX: "me" }
        const w = yield* startCli(["watch", "--json"], env, { cwd })
        const lock = path.join(home, ".agent-mail", "me", ".watch.lock")
        yield* eventually("the in-process watcher's lock", fs.exists(lock))
        yield* runCli(["send", "me", "default root"], { ...env, AGENT_MAIL_BOX: "you" }, { cwd })
        yield* eventually("a wake", Effect.map(Ref.get(w.lines), (l) => l.length === 1))
        assert.isFalse(yield* fs.exists(path.join(home, ".agent-mail", ".server")))
      })), 60_000)

  it.live("a project opts in with .agent-mail.json (root relative to the file, and a box)", () =>
    withRoot((project) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const sub = path.join(project, "src", "deep")
        yield* fs.makeDirectory(sub, { recursive: true })
        yield* fs.writeFileString(path.join(project, ".agent-mail.json"), '{"root":"./mail","box":"proj"}')
        assert.match((yield* runCli(["send", "proj", "hi from a subfolder"], {}, { cwd: sub })).stdout, /sent to proj/)
        assert.isTrue(yield* fs.exists(path.join(project, "mail", "proj")))
        assert.include((yield* runCli(["read"], {}, { cwd: sub })).stdout, "from proj")
      })), 60_000)

  it.live("the server exits by itself after its idle time with no subscribers", () =>
    withRoot((root) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const server = yield* startCli(["--root", root, "serve", "--idle-seconds", "1"])
        yield* eventually("the server to start", fs.exists(path.join(root, ".server")))
        assert.strictEqual(yield* server.exitCode, 0)
        assert.isFalse(yield* fs.exists(path.join(root, ".server")))
      })), 60_000)
})

describe("server address", () => {
  it.effect("one per root: a named pipe on Windows (any spelling of the path), a socket elsewhere", () =>
    Effect.gen(function*() {
      const address = (root: string, os: string) =>
        serverAddress(root).pipe(Effect.provide(Layer.mergeAll(Host.layerTest({ platform: os, tmpdir: "/tmp" }), NodePath.layer, NodeCrypto.layerDigest)))
      const a = yield* address("C:/Mail/Root", "win32")
      assert.match(a, /^\\\\\.\\pipe\\agent-mail-[0-9a-f]{16}$/)
      assert.notStrictEqual(yield* address("C:/Other", "win32"), a)
      assert.match(yield* address("/srv/mail", "linux"), /agent-mail-[0-9a-f]{16}\.sock$/)
    }))
})
