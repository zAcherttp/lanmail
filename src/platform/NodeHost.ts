// The one place in src/ that talks to the Node process and OS directly (allow-listed in scripts/effect-gate.ts).
import { spawn } from "node:child_process"
import { homedir, hostname, tmpdir } from "node:os"
import { Effect, Layer, Option } from "effect"
import { Host, HostError } from "../Host.ts"

const entry = Option.fromNullishOr(process.argv[1])

export const layer = Layer.succeed(Host, Host.of({
  hostname: hostname(),
  home: homedir(),
  tmpdir: tmpdir(),
  pid: process.pid,
  cwd: process.cwd(),
  platform: process.platform,
  selfCommand: Option.map(entry, (script) => [process.execPath, ...process.execArgv, script]),
  isAlive: (pid) =>
    Effect.try({
      try: () => process.kill(pid, 0),
      // EPERM: alive but not ours to signal; ESRCH: gone.
      catch: (e) => ({ alive: (e as { code?: string }).code === "EPERM" })
    }).pipe(
      Effect.as(true),
      Effect.catch((e) => Effect.succeed(e.alive))
    ),
  spawnSelfDetached: (args) =>
    Option.match(entry, {
      onNone: () => Effect.fail(new HostError({ message: "cannot find this CLI's entry script" })),
      onSome: (script) =>
        Effect.try({
          try: () =>
            spawn(process.execPath, [...process.execArgv, script, ...args], {
              detached: true,
              stdio: "ignore",
              windowsHide: true
            }).unref(),
          catch: (e) => new HostError({ message: `cannot start ${script}: ${String(e)}` })
        })
    }),
  setExitCode: (code) => Effect.sync(() => { process.exitCode = code })
}))
