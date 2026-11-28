import { spawn } from "node:child_process"
import { createHash } from "node:crypto"
import { unlinkSync } from "node:fs"
import net from "node:net"
import { tmpdir } from "node:os"
import { join, resolve } from "node:path"
import { Clock, Effect, Fiber, FiberSet, FileSystem, Path, Schedule, Stream } from "effect"
import { MailError, Mailbox } from "./Mailbox.ts"
import { type WakeEvent, WakeHub, WatcherBusy } from "./Wake.ts"

/**
 * One server per mail root. Its address is derived from the root, so every project naming the same root finds the
 * same server with no port to configure: a named pipe on Windows, a Unix socket elsewhere.
 */
export const serverAddress = (root: string): string => {
  const normalized = process.platform === "win32" ? resolve(root).toLowerCase() : resolve(root)
  const hash = createHash("sha256").update(normalized).digest("hex").slice(0, 16)
  return process.platform === "win32" ? `\\\\.\\pipe\\agent-mail-${hash}` : join(tmpdir(), `agent-mail-${hash}.sock`)
}

/**
 * Wire protocol (newline-delimited JSON):
 *   client -> server  {"op":"subscribe","box":"bob"}  |  {"op":"status"}
 *   server -> client  {"type":"subscribed","box":"bob"}  |  {"type":"wake","event":{...}}
 *                     {"type":"error","code":"busy"|"error","message":"..."}  |  {"type":"status",...}
 */
type ClientMessage = { readonly op: "subscribe"; readonly box: string } | { readonly op: "status" }

const lines = (socket: net.Socket, onLine: (line: string) => void) => {
  let buffer = ""
  socket.setEncoding("utf8")
  socket.on("data", (chunk: string) => {
    buffer += chunk
    let i
    while ((i = buffer.indexOf("\n")) >= 0) {
      const line = buffer.slice(0, i).trim()
      buffer = buffer.slice(i + 1)
      if (line) onLine(line)
    }
  })
}

const listen = (server: net.Server, address: string) =>
  Effect.callback<"listening" | "already-running", MailError>((resume) => {
    const attempt = (retried: boolean) => {
      server.once("error", (e: NodeJS.ErrnoException) => {
        if (e.code !== "EADDRINUSE") return resume(Effect.fail(new MailError({ message: `Cannot listen on ${address}: ${e.message}` })))
        // Someone holds the address: a live server (we lost a start race), or a stale Unix socket file.
        const probe = net.connect(address)
        probe.once("connect", () => { probe.destroy(); resume(Effect.succeed("already-running")) })
        probe.once("error", () => {
          if (retried || process.platform === "win32") return resume(Effect.succeed("already-running"))
          try { unlinkSync(address) } catch { /* gone already */ }
          attempt(true)
        })
      })
      server.listen(address, () => resume(Effect.succeed("listening")))
    }
    attempt(false)
  })

/**
 * `agent-mail serve`: one wake server for the whole root. Exits after `idleMs` with no subscribers, or at once if
 * another server already runs for this root.
 */
export const serve = Effect.fnUntraced(function*(options: { readonly idleMs: number; readonly heartbeatMs?: number }) {
  const hub = yield* WakeHub
  const mailbox = yield* Mailbox
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path
  const root = mailbox.config.root
  const address = serverAddress(root)
  const run = yield* FiberSet.makeRuntime<never>()

  let connections = 0
  let lastActive = yield* Clock.currentTimeMillis

  const server = net.createServer((socket) => {
    connections++
    let fiber: Fiber.Fiber<unknown, unknown> | undefined
    const send = (message: object) => { if (!socket.destroyed) socket.write(JSON.stringify(message) + "\n") }
    socket.on("error", () => {})
    socket.on("close", () => {
      connections--
      lastActive = Date.now()
      if (fiber) Effect.runFork(Fiber.interrupt(fiber))
    })
    lines(socket, (line) => {
      let message: ClientMessage
      try { message = JSON.parse(line) } catch { return send({ type: "error", code: "error", message: "bad JSON" }) }
      if (message.op === "status") {
        return run(hub.stats.pipe(Effect.map((s) => send({ type: "status", pid: process.pid, root, ...s }))))
      }
      if (message.op === "subscribe" && fiber === undefined) {
        const box = message.box
        fiber = run(Effect.scoped(Effect.gen(function*() {
          const wakes = yield* hub.subscribe(box)
          send({ type: "subscribed", box })
          yield* Stream.runForEach(wakes, (event: WakeEvent) => Effect.sync(() => send({ type: "wake", event })))
        })).pipe(
          Effect.catch((e: MailError | WatcherBusy) =>
            Effect.sync(() => {
              send({ type: "error", code: e._tag === "WatcherBusy" ? "busy" : "error", message: e.message })
              socket.end()
            })
          )
        ))
      }
    })
  })

  const outcome = yield* listen(server, address)
  if (outcome === "already-running") return "already-running" as const
  yield* Effect.addFinalizer(() => Effect.sync(() => server.close()))

  // <root>/.server: who is serving, for humans and `agent-mail server status`.
  const infoFile = path.join(root, ".server")
  const writeInfo = Effect.gen(function*() {
    const at = yield* Clock.currentTimeMillis
    yield* fs.writeFileString(infoFile, JSON.stringify({ pid: process.pid, address, at })).pipe(Effect.ignore)
  })
  yield* writeInfo
  yield* writeInfo.pipe(Effect.repeat(Schedule.spaced(options.heartbeatMs ?? 30_000)), Effect.forkScoped)
  yield* Effect.addFinalizer(() => fs.remove(infoFile).pipe(Effect.ignore))

  // Run until idle.
  yield* Effect.gen(function*() {
    const now = yield* Clock.currentTimeMillis
    return connections === 0 && now - lastActive >= options.idleMs
  }).pipe(Effect.repeat({ until: (idle) => idle, schedule: Schedule.spaced(Math.min(1000, Math.max(options.idleMs / 4, 50))) }))
  return "idle" as const
})

export type RemoteOutcome = "unavailable" | "gone"

/**
 * Subscribes to the server for one box and calls `onWake` for each wake. Resolves "unavailable" if no server
 * answered, "gone" if the server went away after subscribing; fails with WatcherBusy if the box is taken.
 */
export const watchRemote = (root: string, box: string, onWake: (event: WakeEvent) => void) =>
  Effect.callback<RemoteOutcome, WatcherBusy | MailError>((resume, signal) => {
    const socket = net.connect(serverAddress(root))
    let subscribed = false
    let settled = false
    const finish = (effect: Effect.Effect<RemoteOutcome, WatcherBusy | MailError>) => {
      if (settled) return
      settled = true
      socket.destroy()
      resume(effect)
    }
    signal.addEventListener("abort", () => { settled = true; socket.destroy() })
    socket.on("connect", () => socket.write(JSON.stringify({ op: "subscribe", box }) + "\n"))
    socket.on("error", () => finish(Effect.succeed(subscribed ? "gone" : "unavailable")))
    socket.on("close", () => finish(Effect.succeed(subscribed ? "gone" : "unavailable")))
    lines(socket, (line) => {
      const message = JSON.parse(line) as { type: string; event?: WakeEvent; code?: string; message?: string }
      if (message.type === "subscribed") subscribed = true
      else if (message.type === "wake" && message.event) onWake(message.event)
      else if (message.type === "error") {
        finish(Effect.fail(message.code === "busy"
          ? new WatcherBusy({ message: message.message ?? "box busy" })
          : new MailError({ message: message.message ?? "server error" })))
      }
    })
  })

/** Asks the server for its status, or none if no server runs for this root. */
export const serverStatus = (root: string) =>
  Effect.callback<unknown>((resume) => {
    const socket = net.connect(serverAddress(root))
    socket.on("connect", () => socket.write(JSON.stringify({ op: "status" }) + "\n"))
    socket.on("error", () => resume(Effect.succeed(undefined)))
    lines(socket, (line) => { socket.destroy(); resume(Effect.succeed(JSON.parse(line))) })
  })

/** Starts `agent-mail serve` for the root as a detached background process (the same entry point as this one). */
export const startServer = (root: string) =>
  Effect.sync(() => {
    const entry = process.argv[1]
    // AGENT_MAIL_NO_SERVER=1 keeps everything in-process (watch then falls back to watching directly).
    if (!entry || process.env.AGENT_MAIL_NO_SERVER === "1") return
    const child = spawn(process.execPath, [...process.execArgv, entry, "--root", root, "serve"], {
      detached: true,
      stdio: "ignore",
      windowsHide: true,
      env: process.env
    })
    child.unref()
  })

/** Waits until a server answers for the root, up to `timeoutMs`. */
export const awaitServer = (root: string, timeoutMs: number) =>
  serverStatus(root).pipe(
    Effect.repeat({ until: (s) => s !== undefined, schedule: Schedule.spaced(100) }),
    Effect.timeoutOption(timeoutMs),
    Effect.map((o) => o._tag === "Some" && o.value !== undefined)
  )
