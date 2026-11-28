import { type ChildProcess, spawn, spawnSync } from "node:child_process"
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
import { afterAll, describe, expect, it } from "vitest"
import { NodeCrypto, NodePath } from "@effect/platform-node"
import { Effect, Layer } from "effect"
import { Host } from "../src/Host.ts"
import { serverAddress } from "../src/Server.ts"

const bin = fileURLToPath(new URL("../src/bin.ts", import.meta.url))
const roots: Array<string> = []
const children: Array<ChildProcess> = []
const newRoot = () => {
  const root = mkdtempSync(join(tmpdir(), "agent-mail-daemon-"))
  roots.push(root)
  return root
}
const serverPid = (root: string): number | undefined => {
  try {
    return JSON.parse(readFileSync(join(root, ".server"), "utf8")).pid
  } catch {
    return undefined
  }
}
const kill = (pid: number | undefined) => {
  if (pid === undefined) return
  try { process.kill(pid) } catch { /* gone */ }
}
afterAll(async () => {
  for (const c of children) c.kill()
  for (const r of roots) kill(serverPid(r))
  await new Promise((r) => setTimeout(r, 300))
  for (const r of roots) rmSync(r, { recursive: true, force: true })
})

const baseEnv = (root: string | undefined, extra: Record<string, string> = {}) => {
  const env: Record<string, string> = {}
  for (const [k, v] of Object.entries(process.env)) if (v !== undefined && !k.startsWith("AGENT_MAIL_")) env[k] = v
  return { ...env, ...(root ? { AGENT_MAIL_ROOT: root } : {}), AGENT_MAIL_WAKE_QUIET_MS: "300", AGENT_MAIL_POLL_MS: "100", ...extra }
}

const run = (root: string | undefined, box: string, args: Array<string>, extra: Record<string, string> = {}, cwd?: string) =>
  spawnSync(process.execPath, [bin, ...args], { env: { ...baseEnv(root, extra), AGENT_MAIL_BOX: box }, encoding: "utf8", ...(cwd ? { cwd } : {}) })

/** A long-running `watch --json`, collecting wakes from stdout and lines from stderr. */
const watcher = (root: string | undefined, box: string, extra: Record<string, string> = {}, cwd?: string) => {
  const child = spawn(process.execPath, [bin, "watch", "--json"], {
    env: { ...baseEnv(root, extra), AGENT_MAIL_BOX: box },
    stdio: ["ignore", "pipe", "pipe"],
    ...(cwd ? { cwd } : {})
  })
  children.push(child)
  const wakes: Array<any> = []
  let stderr = ""
  let buffer = ""
  child.stdout!.setEncoding("utf8").on("data", (d: string) => {
    buffer += d
    let i
    while ((i = buffer.indexOf("\n")) >= 0) {
      const line = buffer.slice(0, i).trim()
      buffer = buffer.slice(i + 1)
      if (line) wakes.push(JSON.parse(line))
    }
  })
  child.stderr!.setEncoding("utf8").on("data", (d: string) => { stderr += d })
  let exited: number | null | undefined
  child.on("exit", (code) => { exited = code })
  return { child, wakes, stderr: () => stderr, exited: () => exited }
}

const until = async (check: () => boolean, ms = 15000, what = "condition") => {
  const started = Date.now()
  while (!check()) {
    if (Date.now() - started > ms) throw new Error(`timed out waiting for ${what}`)
    await new Promise((r) => setTimeout(r, 100))
  }
}
const status = (root: string) => {
  const out = run(root, "x", ["server", "status"]).stdout
  try { return JSON.parse(out) } catch { return undefined }
}

describe("shared wake server (agent-mail serve)", () => {
  it("the first watch starts one server; every watcher on the root shares it", async () => {
    const root = newRoot()
    const ws = ["w1", "w2", "w3"].map((box) => watcher(root, box))
    await until(() => (status(root)?.subscribers?.length ?? 0) === 3, 20000, "3 subscribers")
    const s = status(root)
    expect(s.fsWatches).toBe(1)
    expect(s.pid).toBe(serverPid(root))
    run(root, "bob", ["send", "w1,w2", "to all", "--cc", "w3"])
    await until(() => ws.every((w) => w.wakes.length === 1), 15000, "a wake in each watcher")
    for (const w of ws) expect(w.wakes[0].messages[0].text).toBe("to all")
    // Two watchers on one box: the second is refused.
    const second = run(root, "w1", ["watch"])
    expect(second.status).not.toBe(0)
    expect(second.stdout + second.stderr).toMatch(/already has a watcher/)
  }, 60000)

  it("a crashed server is restarted by its watchers, which keep getting wakes", async () => {
    const root = newRoot()
    const w = watcher(root, "lane")
    await until(() => (status(root)?.subscribers?.length ?? 0) === 1, 20000, "subscriber")
    const first = serverPid(root)
    kill(first)
    await until(() => {
      const s = status(root)
      return s !== undefined && s.pid !== first && s.subscribers.length === 1
    }, 30000, "a new server with the watcher back")
    expect(w.stderr()).toMatch(/went away; restarting it/)
    run(root, "bob", ["send", "lane", "after the crash"])
    await until(() => w.wakes.length === 1, 15000, "a wake from the new server")
    expect(w.wakes[0].messages[0].text).toBe("after the crash")
  }, 60000)

  it("with no server possible, watch falls back to watching its own box directly", async () => {
    const root = newRoot()
    const w = watcher(root, "solo", { AGENT_MAIL_NO_SERVER: "1", AGENT_MAIL_SERVER_START_MS: "200" })
    await until(() => w.stderr().includes("watching solo directly"), 20000, "the fallback")
    run(root, "bob", ["send", "solo", "direct"])
    await until(() => w.wakes.length === 1, 15000, "a direct wake")
    expect(existsSync(join(root, ".server"))).toBe(false)
  }, 60000)

  it("no named root means nothing runs in the background", async () => {
    const home = newRoot()
    const cwd = newRoot()
    const env = { HOME: home, USERPROFILE: home }
    const w = watcher(undefined, "me", env, cwd)
    await new Promise((r) => setTimeout(r, 2500))
    run(undefined, "you", ["send", "me", "default root"], env, cwd)
    await until(() => w.wakes.length === 1, 15000, "a wake")
    expect(existsSync(join(home, ".agent-mail", ".server"))).toBe(false)
    expect(existsSync(join(home, ".agent-mail", "me", ".watch.lock"))).toBe(true)
  }, 60000)

  it("a project opts in with .agent-mail.json (root relative to the file, and a box)", () => {
    const project = newRoot()
    const sub = join(project, "src", "deep")
    mkdirSync(sub, { recursive: true })
    writeFileSync(join(project, ".agent-mail.json"), JSON.stringify({ root: "./mail", box: "proj" }))
    const env = baseEnv(undefined)
    const sent = spawnSync(process.execPath, [bin, "send", "proj", "hi from a subfolder"], { env, cwd: sub, encoding: "utf8" })
    expect(sent.stdout).toMatch(/sent to proj/)
    expect(existsSync(join(project, "mail", "proj"))).toBe(true)
    const read = spawnSync(process.execPath, [bin, "read", "--json"], { env, cwd: sub, encoding: "utf8" })
    expect(JSON.parse(read.stdout)[0].from).toBe("proj")
  }, 30000)

  it("the server exits by itself after its idle time with no subscribers", async () => {
    const root = newRoot()
    const child = spawn(process.execPath, [bin, "--root", root, "serve", "--idle-seconds", "1"], { env: baseEnv(root), stdio: "ignore" })
    children.push(child)
    let code: number | null | undefined
    child.on("exit", (c) => { code = c })
    await until(() => serverPid(root) !== undefined, 10000, "the server to start")
    await until(() => code !== undefined, 10000, "the idle exit")
    expect(code).toBe(0)
    expect(existsSync(join(root, ".server"))).toBe(false)
  }, 30000)

  it("one address per root: a named pipe on Windows, the same for any spelling of the path", async () => {
    const address = (root: string, platform: string) =>
      Effect.runPromise(serverAddress(root).pipe(
        Effect.provide(Layer.mergeAll(Host.layerTest({ platform, tmpdir: "/tmp" }), NodePath.layer, NodeCrypto.layerDigest))
      ))
    const a = await address("C:/Mail/Root", "win32")
    expect(a).toMatch(/^\\\\\.\\pipe\\agent-mail-[0-9a-f]{16}$/)
    if (process.platform === "win32") expect(await address("c:\\mail\\root", "win32")).toBe(a)
    expect(await address("C:/Other", "win32")).not.toBe(a)
    expect(await address("/srv/mail", "linux")).toMatch(/agent-mail-[0-9a-f]{16}\.sock$/)
  })
})
