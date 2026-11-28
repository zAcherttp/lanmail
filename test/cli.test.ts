import { spawn, spawnSync } from "node:child_process"
import { mkdtempSync, readFileSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
import { afterAll, describe, expect, it } from "vitest"

// Runs the CLI from source (Node strips the types), so the tests need no build.
const bin = fileURLToPath(new URL("../src/bin.ts", import.meta.url))
const root = mkdtempSync(join(tmpdir(), "agent-mail-cli-"))
afterAll(() => rmSync(root, { recursive: true, force: true }))

const cli = (box: string, ...args: Array<string>) => cliWith(box, "", ...args)
const cliWith = (box: string, input: string, ...args: Array<string>) =>
  spawnSync(process.execPath, [bin, ...args], {
    env: { ...process.env, AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: box },
    encoding: "utf8",
    input
  })
const stateOf = (box: string) => JSON.parse(readFileSync(join(root, box, ".state"), "utf8")).state

describe("CLI", () => {
  it("sends, peeks, reads", () => {
    expect(cli("alice", "send", "bob", "hello", "bob").stdout).toMatch(/^mail: sent to bob/)
    expect(cli("bob", "peek").stdout).toContain("hello bob")
    const read = cli("bob", "read", "--json")
    expect(JSON.parse(read.stdout).map((m: { text: string }) => m.text)).toEqual(["hello bob"])
    expect(cli("bob", "read").stdout.trim()).toBe("")
  })

  it("wait exits 2 on timeout", () => {
    expect(cli("idle", "wait", "--timeout", "1").status).toBe(2)
  })

  it("hook stop blocks with the mail as the reason, then lets the next stop through", () => {
    cli("bob", "send", "lane", "go slot1")
    const first = cli("lane", "hook", "stop")
    const decision = JSON.parse(first.stdout)
    expect(decision.decision).toBe("block")
    expect(decision.reason).toContain("go slot1")
    const second = cli("lane", "hook", "stop")
    expect(second.status).toBe(0)
    expect(second.stdout.trim()).toBe("")
  })

  it("hook prompt marks busy; hook stop with no mail marks idle", () => {
    cli("quiet", "hook", "prompt")
    expect(stateOf("quiet")).toBe("busy")
    const stop = cli("quiet", "hook", "stop")
    expect(stop.stdout.trim()).toBe("")
    expect(stateOf("quiet")).toBe("idle")
  })

  it("hook stop blocks at most 3 times in a row while stop_hook_active, then lets the session stop", () => {
    const active = JSON.stringify({ hook_event_name: "Stop", stop_hook_active: true })
    const fresh = JSON.stringify({ hook_event_name: "Stop", stop_hook_active: false })
    const decisions: Array<string> = []
    for (let i = 0; i < 5; i++) {
      cli("bob", "send", "busy-lane", `flood ${i}`)
      const out = cliWith("busy-lane", i === 0 ? fresh : active, "hook", "stop").stdout.trim()
      decisions.push(out ? JSON.parse(out).decision : "stop")
    }
    expect(decisions).toEqual(["block", "block", "block", "stop", "block"])
    // The stop it let through left that mail for the watcher and marked the session idle in between.
    cli("bob", "send", "busy-lane", "new turn")
    expect(JSON.parse(cliWith("busy-lane", fresh, "hook", "stop").stdout).decision).toBe("block")
  })

  it("send --urgent and --ack set the headers; send warns about an unwatched box", () => {
    const urgent = cli("bob", "send", "nobody-home", "halt", "--urgent")
    expect(urgent.stderr).toMatch(/warning: no watcher or session/)
    cli("bob", "send", "nobody-home", "ok", "--ack")
    const mail = JSON.parse(cli("nobody-home", "peek", "--json").stdout)
    expect(mail.map((m: any) => [m.priority, m.kind])).toEqual([["urgent", undefined], [undefined, "ack"]])
    cli("someone", "hook", "prompt")
    expect(cli("bob", "send", "someone", "hi").stderr).not.toMatch(/warning/)
  })

  it("watch --json prints one line per wake", async () => {
    const child = spawn(process.execPath, [bin, "watch", "--json"], {
      env: { ...process.env, AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "watcher-box", AGENT_MAIL_WAKE_QUIET_MS: "2500", AGENT_MAIL_POLL_MS: "100" },
      stdio: ["ignore", "pipe", "pipe"]
    })
    let out = ""
    child.stdout.setEncoding("utf8").on("data", (d: string) => { out += d })
    try {
      await new Promise((r) => setTimeout(r, 1500))
      cli("alice", "send", "watcher-box", "one")
      cli("alice", "send", "watcher-box", "two")
      const started = Date.now()
      while (!out.includes("\n") && Date.now() - started < 8000) await new Promise((r) => setTimeout(r, 50))
      const lines = out.trim().split("\n")
      expect(lines.length).toBe(1)
      const wake = JSON.parse(lines[0]!)
      expect(wake.messages.map((m: any) => m.text)).toEqual(["one", "two"])
      // A second watcher on the same box is refused.
      const second = cli("watcher-box", "watch")
      expect(second.status).not.toBe(0)
      expect(second.stdout + second.stderr).toMatch(/already has a watcher/)
    } finally {
      child.kill()
    }
  })

  it("serves MCP over stdio", async () => {
    const child = spawn(process.execPath, [bin, "mcp"], {
      env: { ...process.env, AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: "mcp-user" },
      stdio: ["pipe", "pipe", "pipe"]
    })
    const lines: Array<unknown> = []
    let buffer = ""
    child.stdout.setEncoding("utf8")
    child.stdout.on("data", (chunk: string) => {
      buffer += chunk
      let i
      while ((i = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, i).trim()
        buffer = buffer.slice(i + 1)
        if (line) lines.push(JSON.parse(line))
      }
    })
    const response = (id: number) =>
      new Promise<any>((resolve, reject) => {
        const started = Date.now()
        const tick = setInterval(() => {
          const found = lines.find((l: any) => l.id === id)
          if (found) { clearInterval(tick); resolve(found) }
          else if (Date.now() - started > 10_000) { clearInterval(tick); reject(new Error(`no response ${id}`)) }
        }, 20)
      })
    const send = (msg: object) => child.stdin.write(JSON.stringify({ jsonrpc: "2.0", ...msg }) + "\n")
    try {
      send({ id: 1, method: "initialize", params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "t", version: "0" } } })
      expect((await response(1)).result.serverInfo.name).toBe("agent-mail")
      send({ method: "notifications/initialized", params: {} })
      send({ id: 2, method: "tools/list", params: {} })
      expect((await response(2)).result.tools.map((t: any) => t.name).sort()).toEqual(["forward", "history", "list_boxes", "peek", "read", "reply", "send", "show", "wait"])
      send({ id: 3, method: "tools/call", params: { name: "send", arguments: { to: "mcp-user", text: "note to self" } } })
      expect((await response(3)).result.isError).toBeFalsy()
      send({ id: 4, method: "tools/call", params: { name: "wait", arguments: { timeout_seconds: 5 } } })
      expect((await response(4)).result.content[0].text).toContain("note to self")
    } finally {
      child.kill()
    }
  })
})
