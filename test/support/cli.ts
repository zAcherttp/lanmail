import { Array as Arr, Duration, Effect, FileSystem, Option, Path, Queue, Ref, Schema, type Scope, Stream, String as Str } from "effect"
import { ChildProcess, ChildProcessSpawner } from "effect/process"
import { Host } from "../../src/Host.ts"

/**
 * Runs the CLI from source (Node strips the types) as real child processes, through ChildProcessSpawner. Timings are
 * shrunk through the environment, and tests wait by polling a condition, never by a fixed sleep.
 */
export const FAST_ENV: Readonly<Record<string, string>> = {
  AGENT_MAIL_WAKE_QUIET_MS: "50",
  AGENT_MAIL_POLL_MS: "20",
  AGENT_MAIL_SERVER_START_MS: "5000",
  AGENT_MAIL_SERVER_IDLE_MS: "2000"
}

/** Variables a test may set; anything else in AGENT_MAIL_* is cleared so the parent shell can't leak in. */
const CLEARED: Readonly<Record<string, undefined>> = {
  AGENT_MAIL_ROOT: undefined,
  AGENT_MAIL_BOX: undefined,
  AGENT_MAIL_NO_SERVER: undefined
}

const node = Effect.gen(function*() {
  const host = yield* Host
  return Option.getOrElse(Option.flatMap(host.selfCommand, Arr.head), () => "node")
})

const binPath = Effect.flatMap(Effect.service(Path.Path), (path) => path.fromFileUrl(new URL("../../src/bin.ts", import.meta.url)))

const command = (args: ReadonlyArray<string>, env: Readonly<Record<string, string | undefined>>, cwd: Option.Option<string>) =>
  Effect.gen(function*() {
    return ChildProcess.make(yield* node, [yield* binPath, ...args], {
      env: { ...CLEARED, ...FAST_ENV, ...env },
      extendEnv: true,
      ...Option.match(cwd, { onNone: () => ({}), onSome: (c) => ({ cwd: c }) })
    })
  })

const text = (stream: Stream.Stream<Uint8Array, unknown>) => stream.pipe(Stream.decodeText(), Stream.mkString, Effect.orElseSucceed(() => ""))
const encoder = new TextEncoder()

export interface Run {
  readonly stdout: string
  readonly stderr: string
  readonly exitCode: number
}

/** Runs the CLI to completion, with `input` on stdin (stdin is always closed, as a hook's would be). */
export const runCli = (args: ReadonlyArray<string>, env: Readonly<Record<string, string | undefined>> = {}, options: { readonly input?: string; readonly cwd?: string } = {}) =>
  Effect.scoped(Effect.gen(function*() {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
    const handle = yield* spawner.spawn(yield* command(args, env, Option.fromNullishOr(options.cwd)))
    yield* Stream.make(encoder.encode(options.input ?? "")).pipe(Stream.run(handle.stdin), Effect.ignore, Effect.forkScoped)
    const [stdout, stderr, exitCode] = yield* Effect.all([text(handle.stdout), text(handle.stderr), handle.exitCode], { concurrency: "unbounded" })
    return { stdout, stderr, exitCode: Number(exitCode) } satisfies Run
  }))

export interface Running {
  readonly lines: Ref.Ref<ReadonlyArray<string>>
  readonly stderr: Ref.Ref<string>
  /** Writes a line to the process's stdin. */
  readonly send: (line: string) => Effect.Effect<void>
  readonly exitCode: Effect.Effect<number>
  readonly pid: number
}

/** Starts a long-running CLI command for the scope, collecting stdout lines and stderr. */
export const startCli = (args: ReadonlyArray<string>, env: Readonly<Record<string, string | undefined>> = {}, options: { readonly cwd?: string } = {}) =>
  Effect.gen(function*() {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
    const handle = yield* spawner.spawn(yield* command(args, env, Option.fromNullishOr(options.cwd)))
    const lines = yield* Ref.make<ReadonlyArray<string>>([])
    const stderr = yield* Ref.make("")
    const input = yield* Queue.unbounded<Uint8Array>()
    yield* Stream.fromQueue(input).pipe(Stream.run(handle.stdin), Effect.ignore, Effect.forkScoped)
    yield* handle.stdout.pipe(
      Stream.decodeText(),
      Stream.splitLines,
      Stream.filter(Str.isNonEmpty),
      Stream.runForEach((line) => Ref.update(lines, (a) => [...a, line])),
      Effect.ignore,
      Effect.forkScoped
    )
    yield* handle.stderr.pipe(Stream.decodeText(), Stream.runForEach((t) => Ref.update(stderr, (s) => s + t)), Effect.ignore, Effect.forkScoped)
    const exitCode = yield* handle.exitCode.pipe(Effect.map(Number), Effect.orElseSucceed(() => -1), Effect.cached)
    return {
      lines,
      stderr,
      send: (line: string) => Effect.asVoid(Queue.offer(input, encoder.encode(line + "\n"))),
      exitCode,
      pid: Number(handle.pid)
    } satisfies Running
  })

/** Polls `check` every 25 ms until it holds; fails after `timeout` with what it was waiting for. */
export const eventually = <E, R>(what: string, check: Effect.Effect<boolean, E, R>, timeout: Duration.Input = "15 seconds") => {
  const loop: Effect.Effect<void, E, R> = Effect.suspend(() =>
    check.pipe(Effect.flatMap((ok) => ok ? Effect.void : Effect.sleep(25).pipe(Effect.andThen(loop))))
  )
  return loop.pipe(
    Effect.timeoutOption(timeout),
    Effect.flatMap(Option.match({ onNone: () => Effect.die(`timed out waiting for ${what}`), onSome: () => Effect.void }))
  )
}

/** A fresh real temp folder for the scope. */
export const tempDir = (prefix: string): Effect.Effect<string, never, FileSystem.FileSystem | Scope.Scope> =>
  Effect.flatMap(Effect.service(FileSystem.FileSystem), (fs) => fs.makeTempDirectoryScoped({ prefix })).pipe(Effect.orDie)

/** Decodes one JSON line with a schema (tests never JSON.parse). */
export const decodeLine = <S extends Schema.Top>(schema: S) => Schema.decodeUnknownEffect(Schema.fromJsonString(schema))
