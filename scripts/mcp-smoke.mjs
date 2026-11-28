// Minimal stdio MCP client: two boxes exchange mail with wait. Usage: node scripts/mcp-smoke.mjs <root> [path/to/bin.js]
import { spawn } from "node:child_process"
import { fileURLToPath } from "node:url"
const root = process.argv[2]
const bin = process.argv[3] ?? fileURLToPath(new URL("../dist/bin.js", import.meta.url))
const spawnServer = (box) => spawn(process.execPath, [bin, "mcp"], { env: { ...process.env, AGENT_MAIL_ROOT: root, AGENT_MAIL_BOX: box, AGENT_MAIL_POLL_MS: "300" }, stdio: ["pipe", "pipe", "inherit"] })
const client = (box) => {
  const child = spawnServer(box)
  let buf = "", id = 0
  const waiting = new Map()
  child.stdout.on("data", (d) => {
    buf += d
    let i
    while ((i = buf.indexOf("\n")) >= 0) {
      const line = buf.slice(0, i); buf = buf.slice(i + 1)
      if (!line.trim()) continue
      const msg = JSON.parse(line)
      if (msg.id !== undefined && waiting.has(msg.id)) { waiting.get(msg.id)(msg); waiting.delete(msg.id) }
    }
  })
  const request = (method, params) => new Promise((resolve) => { const n = ++id; waiting.set(n, resolve); child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id: n, method, params }) + "\n") })
  const notify = (method, params) => child.stdin.write(JSON.stringify({ jsonrpc: "2.0", method, params }) + "\n")
  const call = async (name, args = {}) => { const r = await request("tools/call", { name, arguments: args }); return r.result ?? { error: r.error } }
  return { child, request, notify, call }
}
const init = async (c) => {
  const r = await c.request("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "smoke", version: "0" } })
  c.notify("notifications/initialized", {})
  return r
}
const alice = client("alice"), bob = client("bob")
const ia = await init(alice); await init(bob)
console.log("server:", JSON.stringify(ia.result.serverInfo), ia.result.protocolVersion)
const tools = await alice.request("tools/list", {})
console.log("tools:", tools.result.tools.map((t) => t.name).join(", "))
const t0 = Date.now()
const waiting = bob.call("wait", { timeout_seconds: 20 })
await new Promise((r) => setTimeout(r, 1000))
console.log("alice send:", JSON.stringify((await alice.call("send", { to: "bob", text: "ping from alice", thread: "demo" })).structuredContent))
const got = await waiting
console.log(`bob wait woke after ${Date.now() - t0} ms:\n` + got.content[0].text)
const reply = bob.call("send", { to: "alice", text: "pong from bob", thread: "demo" })
console.log("bob send:", JSON.stringify((await reply).structuredContent))
console.log("alice wait:\n" + (await alice.call("wait", { timeout_seconds: 5 })).content[0].text)
console.log("alice wait (empty, 1s):", (await alice.call("wait", { timeout_seconds: 1 })).content[0].text)
console.log("boxes:", JSON.stringify(await alice.call("list_boxes")))
console.log("bad box:", JSON.stringify(await alice.call("send", { to: "../x", text: "no" })).slice(0, 400))
alice.child.kill(); bob.child.kill()
