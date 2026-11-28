import { Context, Effect, Layer, Option, Schema } from "effect"

export class HostError extends Schema.TaggedError<HostError>()("HostError", {
  message: Schema.String
}) {}

/**
 * The machine and process this tool runs in: everything agent-mail needs from the OS that FileSystem, Path and
 * ChildProcessSpawner don't cover. `layer` (in platform/NodeHost.ts) is the real process; `layerTest` is a fixed fake.
 */
export interface HostShape {
  readonly hostname: string
  readonly home: string
  readonly tmpdir: string
  readonly pid: number
  readonly cwd: string
  readonly platform: string
  /** The command line that runs this same CLI again (node, its flags, the entry script), if known. */
  readonly selfCommand: Option.Option<ReadonlyArray<string>>
  /** Whether a process on this machine is still running. */
  readonly isAlive: (pid: number) => Effect.Effect<boolean>
  /** Starts this CLI again with `args`, detached, so it outlives this process (the wake server). */
  readonly spawnSelfDetached: (args: ReadonlyArray<string>) => Effect.Effect<void, HostError>
  readonly setExitCode: (code: number) => Effect.Effect<void>
}

export class Host extends Context.Service<Host, HostShape>()("agent-mail/Host") {
  /** A fixed host for tests: no processes alive but this one, spawning is a no-op. */
  static readonly layerTest = (overrides: Partial<HostShape> = {}) =>
    Layer.succeed(Host, Host.of({
      hostname: "test-host",
      home: "/home/test",
      tmpdir: "/tmp",
      pid: 4242,
      cwd: "/work",
      platform: "linux",
      selfCommand: Option.none(),
      isAlive: (pid) => Effect.succeed(pid === 4242),
      spawnSelfDetached: () => Effect.void,
      setExitCode: () => Effect.void,
      ...overrides
    }))
}
