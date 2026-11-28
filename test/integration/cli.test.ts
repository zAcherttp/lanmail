import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, FileSystem, Option, Path, Ref, Schema } from "effect"
import { decodeLine, eventually, runCli, startCli, tempDir } from "../support/cli.ts"
import { platform } from "../support/platform.ts"

const Messages = Schema.Array(Schema.Struct({
  text: Schema.String,
  from: Schema.String,
  priority: Schema.optional(Schema.String),
  kind: Schema.optional(Schema.String)
}))
const Decision = Schema.Struct({ decision: Schema.String, reason: Schema.String })
const Wake = Schema.Struct({ messages: Messages })
const Rpc = Schema.Struct({ id: Schema.optional(Schema.Number), result: Schema.optional(Schema.Unknown) })
const ToolList = Schema.Struct({ result: Schema.Struct({ tools: Schema.Array(Schema.Struct({ name: Schema.String })) }) })
const ToolText = Schema.Struct({ result: Schema.Struct({ content: Schema.Array(Schema.Struct({ text: Schema.String })) }) })

/** Runs a test with a fresh real mail root, as box `box` by default. */
const inRoot = <A, E, R>(f: (cli: (box: string, args: ReadonlyArray<string>, input?: string) => ReturnType<typeof runCli>, root: string) => Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const root = yield* tempDir("lanmail-cli-")
    const cli = (box: string, args: ReadonlyArray<string>, input?: string) =>
      runCli(args, { LANMAIL_ROOT: root, LANMAIL_BOX: box }, input === undefined ? {} : { input })
    return yield* f(cli, root)
  }).pipe(Effect.scoped, Effect.provide(platform))

const stateOf = (root: string, box: string) =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem
    const path = yield* Path.Path
    const text = yield* fs.readFileString(path.join(root, box, ".state"))
    return (yield* decodeLine(Schema.Struct({ state: Schema.String }))(text)).state
  })

describe.concurrent("CLI", () => {
  it.live("sends, peeks, reads", () =>
    inRoot((cli) =>
      Effect.gen(function*() {
        assert.match((yield* cli("alice", ["send", "bob", "hello", "bob"])).stdout, /^mail: sent to bob/)
        assert.include((yield* cli("bob", ["peek"])).stdout, "hello bob")
        const read = yield* decodeLine(Messages)((yield* cli("bob", ["read", "--json"])).stdout)
        assert.deepStrictEqual(Arr.map(read, (m) => m.text), ["hello bob"])
        assert.strictEqual(Str.trim((yield* cli("bob", ["read"])).stdout), "")
      })))

  it.live("wait exits 2 on timeout", () =>
    inRoot((cli) => Effect.map(cli("idle", ["wait", "--timeout", "0"]), (r) => assert.strictEqual(r.exitCode, 2))))

  it.live("hook stop blocks with the mail as the reason, then lets the next stop through", () =>
    inRoot((cli) =>
      Effect.gen(function*() {
        yield* cli("bob", ["send", "lane", "go slot1"])
        const decision = yield* decodeLine(Decision)((yield* cli("lane", ["hook", "stop"])).stdout)
        assert.strictEqual(decision.decision, "block")
        assert.include(decision.reason, "go slot1")
        const second = yield* cli("lane", ["hook", "stop"])
        assert.strictEqual(second.exitCode, 0)
        assert.strictEqual(Str.trim(second.stdout), "")
      })))

  it.live("hook prompt marks busy; hook stop with no mail marks idle", () =>
    inRoot((cli, root) =>
      Effect.gen(function*() {
        yield* cli("quiet", ["hook", "prompt"], '{"session_id":"s1","transcript_path":"t.jsonl"}')
        assert.strictEqual(yield* stateOf(root, "quiet"), "busy")
        assert.strictEqual(Str.trim((yield* cli("quiet", ["hook", "stop"])).stdout), "")
        assert.strictEqual(yield* stateOf(root, "quiet"), "idle")
      })))

  it.live("hook stop blocks at most 3 times in a row while stop_hook_active, then lets the session stop", () =>
    inRoot((cli) =>
      Effect.gen(function*() {
        const active = '{"hook_event_name":"Stop","stop_hook_active":true}'
        const fresh = '{"hook_event_name":"Stop","stop_hook_active":false}'
        const decisions = yield* Effect.forEach(Arr.range(0, 4), (i) =>
          Effect.gen(function*() {
            yield* cli("bob", ["send", "busy-lane", `flood ${i}`])
            const out = Str.trim((yield* cli("busy-lane", ["hook", "stop"], i === 0 ? fresh : active)).stdout)
            return out === "" ? "stop" : (yield* decodeLine(Decision)(out)).decision
          }))
        assert.deepStrictEqual(decisions, ["block", "block", "block", "stop", "block"])
        yield* cli("bob", ["send", "busy-lane", "new turn"])
        assert.strictEqual((yield* decodeLine(Decision)((yield* cli("busy-lane", ["hook", "stop"], fresh)).stdout)).decision, "block")
      })))

  it.live("send --urgent and --ack set the headers; send warns about an unwatched box", () =>
    inRoot((cli) =>
      Effect.gen(function*() {
        assert.match((yield* cli("bob", ["send", "nobody-home", "halt", "--urgent"])).stderr, /warning: no watcher or session/)
        yield* cli("bob", ["send", "nobody-home", "ok", "--ack"])
        const mail = yield* decodeLine(Messages)((yield* cli("nobody-home", ["peek", "--json"])).stdout)
        assert.deepStrictEqual(Arr.map(mail, (m) => [m.priority, m.kind]), [["urgent", undefined], [undefined, "ack"]])
        yield* cli("someone", ["hook", "prompt"])
        assert.notMatch((yield* cli("bob", ["send", "someone", "hi"])).stderr, /warning/)
      })))

  it.live("watch --json prints one line per wake; a second watcher on the box is refused", () =>
    inRoot((cli, root) =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const watcher = yield* startCli(["watch", "--json"], { LANMAIL_ROOT: root, LANMAIL_BOX: "watcher-box", LANMAIL_WAKE_QUIET_MS: "1500" })
        yield* eventually("the watcher's lock", fs.exists(path.join(root, "watcher-box", ".watch.lock")))
        yield* Effect.all([cli("alice", ["send", "watcher-box", "one"]), cli("carol", ["send", "watcher-box", "two"])], { concurrency: 2 })
        yield* eventually("a wake", Effect.map(Ref.get(watcher.lines), Arr.isReadonlyArrayNonEmpty))
        const lines = yield* Ref.get(watcher.lines)
        assert.strictEqual(lines.length, 1)
        const wake = yield* decodeLine(Wake)(lines[0] ?? "")
        assert.deepStrictEqual(Arr.sort(Arr.map(wake.messages, (m) => m.text), Str.Order), ["one", "two"])
        const second = yield* cli("watcher-box", ["watch"])
        assert.notStrictEqual(second.exitCode, 0)
        assert.match(second.stdout + second.stderr, /already has a watcher/)
      })))

  it.live("serves MCP over stdio", () =>
    inRoot((_cli, root) =>
      Effect.gen(function*() {
        const mcp = yield* startCli(["mcp"], { LANMAIL_ROOT: root, LANMAIL_BOX: "mcp-user" })
        const response = (id: number) =>
          Effect.gen(function*() {
            const find = Effect.flatMap(Ref.get(mcp.lines), (lines) =>
              Effect.map(Effect.forEach(lines, (l) => decodeLine(Rpc)(l).pipe(Effect.option)), (all) =>
                Arr.findFirstIndex(all, (o) => Option.isSome(o) && o.value.id === id)))
            yield* eventually(`response ${id}`, Effect.map(find, Option.isSome))
            const index = Option.getOrElse(yield* find, () => -1)
            return (yield* Ref.get(mcp.lines))[index] ?? ""
          })
        const rpc = (id: number, method: string, params: string) => mcp.send(`{"jsonrpc":"2.0","id":${id},"method":"${method}","params":${params}}`)
        yield* rpc(1, "initialize", '{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"t","version":"0"}}')
        assert.include(yield* response(1), '"lanmail"')
        yield* mcp.send('{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}')
        yield* rpc(2, "tools/list", "{}")
        const tools = yield* decodeLine(ToolList)(yield* response(2))
        assert.deepStrictEqual(Arr.sort(Arr.map(tools.result.tools, (t) => t.name), Str.Order), ["forward", "history", "lan_peers", "list_boxes", "peek", "read", "reply", "send", "show", "wait"])
        yield* rpc(3, "tools/call", '{"name":"send","arguments":{"to":"mcp-user","text":"note to self"}}')
        yield* response(3)
        yield* rpc(4, "tools/call", '{"name":"wait","arguments":{"timeout_seconds":5}}')
        assert.include((yield* decodeLine(ToolText)(yield* response(4))).result.content[0]?.text ?? "", "note to self")
        // lan_peers is read-only and works with LAN off (no identity is created by asking).
        yield* rpc(5, "tools/call", '{"name":"lan_peers","arguments":{}}')
        const peers = yield* response(5)
        assert.include(peers, '\\"enabled\\":false')
        assert.include(peers, '\\"peers\\":[]')
      })))
})

import { String as Str } from "effect"
