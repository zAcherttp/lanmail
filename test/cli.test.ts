import { spawn, spawnSync } from "node:child_process"
import { mkdtempSync, rmSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
import { afterAll, describe, expect, it } from "vitest"

// Runs the CLI from source (Node strips the types), so the tests need no build.
const bin = fileURLToPath(new URL("../src/bin.ts", import.meta.url))
const root = mkdtempSync(join(tmpdir(), "agent-mail-cli-"))
afterAll(() => rmSync(root, { recursive: true, force: true }))

const cli = (box: string, ...args: Array<string>) =>
  spawnSync(process.execPath, [bin, ...args], {
    env: { ...process.env, AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: box },
    encoding: "utf8"
  })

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
      expect((await response(2)).result.tools.map((t: any) => t.name).sort()).toEqual(["list_boxes", "peek", "read", "send", "wait"])
      send({ id: 3, method: "tools/call", params: { name: "send", arguments: { to: "mcp-user", text: "note to self" } } })
      expect((await response(3)).result.isError).toBeFalsy()
      send({ id: 4, method: "tools/call", params: { name: "wait", arguments: { timeout_seconds: 5 } } })
      expect((await response(4)).result.content[0].text).toContain("note to self")
    } finally {
      child.kill()
    }
  })
})
