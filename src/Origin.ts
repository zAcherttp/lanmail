import { Array as Arr, Clock, Config, Context, Duration, Effect, FileSystem, Layer, Option, Path, Record, Schema, String as Str } from "effect"
import { ChildProcess, ChildProcessSpawner } from "effect/process"
import { Host } from "./Host.ts"

/**
 * The origin trace a sender's tool stamps on each message ("origin-<key>" headers). Only facts the tool can see are
 * recorded; nothing is guessed. Session, transcript and turn come from the Claude Code hooks (`hook prompt` records
 * them per box) or from LANMAIL_ORIGIN_* variables another harness sets.
 */
export interface OriginInput {
  /** "<harness>/<version> via lanmail-<cli|mcp>/<version>". */
  readonly via: string
  /** The sender's box folder, for the session record the hooks keep there. */
  readonly boxDir?: string | undefined
}

const SESSION_FILE = ".session"
const SESSION_FRESH = Duration.hours(24)

const SessionRecord = Schema.Struct({
  session: Schema.optional(Schema.String),
  transcript: Schema.optional(Schema.String),
  turn: Schema.optional(Schema.Number),
  at: Schema.Number
})
type SessionRecord = typeof SessionRecord.Type
const SessionJson = Schema.fromJsonString(SessionRecord)
const decodeSession = Schema.decodeUnknownOption(SessionJson)
const encodeSession = Schema.encodeSync(SessionJson)

/** The part of a Claude Code hook's stdin JSON that origin cares about. */
export const HookInput = Schema.Struct({
  session_id: Schema.optional(Schema.String),
  transcript_path: Schema.optional(Schema.String),
  stop_hook_active: Schema.optional(Schema.Boolean)
})
export type HookInput = typeof HookInput.Type

const clean = (value: string) => Str.trim(Str.replace(/[\r\n]+/g, " ")(value))
/** Never record credentials embedded in a remote URL. */
const stripCredentials = Str.replace(/\/\/[^/@]+@/, "//")

export class Origin extends Context.Service<Origin, {
  /** The origin-* fields for a message sent now. */
  readonly trace: (input: OriginInput) => Effect.Effect<Readonly<Record<string, string>>>
  /** Called by `hook prompt`: remembers the Claude Code session for this box and counts its turns. */
  readonly recordSession: (boxDir: string, input: HookInput) => Effect.Effect<void>
  /** The harness running the CLI, from what it exposes in the environment. */
  readonly cliHarness: Effect.Effect<Option.Option<string>>
}>()("lanmail/Origin") {
  static readonly layer = Layer.effect(
    Origin,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const host = yield* Host
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner
      // A slow git (a loaded machine, a huge repo) must not hold up a send: give up after this long, default 2 s.
      const gitTimeoutMs = yield* Config.withDefault(Config.Int("LANMAIL_GIT_TIMEOUT_MS"), 2000).pipe(Effect.orElseSucceed(() => 2000))

      const git = (args: ReadonlyArray<string>) =>
        spawner.string(ChildProcess.make("git", [...args], { cwd: host.cwd })).pipe(
          Effect.map(Str.trim),
          Effect.timeoutOption(Duration.millis(gitTimeoutMs)),
          Effect.map(Option.filter(Str.isNonEmpty)),
          Effect.orElseSucceed(() => Option.none<string>())
        )

      /** repo (origin remote URL), branch and commit of the working folder, when it is a git checkout; looked up once. */
      const gitFacts = yield* Effect.cached(Effect.gen(function*() {
        const commit = yield* git(["rev-parse", "HEAD"])
        if (Option.isNone(commit)) return {}
        const [branch, repo] = yield* Effect.all([git(["rev-parse", "--abbrev-ref", "HEAD"]), git(["remote", "get-url", "origin"])])
        return Record.getSomes({ commit, branch, repo: Option.map(repo, stripCredentials) })
      }))

      const readSession = (boxDir: string) =>
        fs.readFileString(path.join(boxDir, SESSION_FILE)).pipe(
          Effect.map(decodeSession),
          Effect.orElseSucceed(() => Option.none<SessionRecord>())
        )

      const recordSession = Effect.fn("Origin.recordSession")(function*(boxDir: string, input: HookInput) {
        if (input.session_id === undefined && input.transcript_path === undefined) return
        const previous = yield* readSession(boxDir)
        const turn = Option.match(previous, {
          onNone: () => 1,
          onSome: (p) => p.session === input.session_id && p.turn !== undefined ? p.turn + 1 : 1
        })
        const record: SessionRecord = {
          ...(input.session_id === undefined ? {} : { session: input.session_id }),
          ...(input.transcript_path === undefined ? {} : { transcript: input.transcript_path }),
          turn,
          at: yield* Clock.currentTimeMillis
        }
        const file = path.join(boxDir, SESSION_FILE)
        yield* fs.writeFileString(file + ".tmp", encodeSession(record)).pipe(
          Effect.andThen(fs.rename(file + ".tmp", file)),
          Effect.ignore
        )
      })

      const envOverride = (key: string) =>
        Config.option(Config.String(`LANMAIL_ORIGIN_${Str.toUpperCase(key)}`)).pipe(
          Effect.map((o) => Option.map(Option.filter(o, Str.isNonEmpty), (v) => [key, v] as const)),
          Effect.orElseSucceed(() => Option.none<readonly [string, string]>())
        )

      // The environment is fixed for the life of the process: read it once.
      const overrides = Record.fromEntries(Arr.getSomes(yield* Effect.forEach(["session", "transcript", "turn", "model"], envOverride)))

      const trace = Effect.fn("Origin.trace")(function*(input: OriginInput) {
        const now = yield* Clock.currentTimeMillis
        const session = input.boxDir === undefined
          ? Option.none<SessionRecord>()
          : Option.filter(yield* readSession(input.boxDir), (s) => now - s.at < Duration.toMillis(SESSION_FRESH))
        const fromSession = Option.match(session, {
          onNone: () => ({}),
          onSome: (s) => Record.getSomes({
            session: Option.fromNullishOr(s.session),
            transcript: Option.fromNullishOr(s.transcript),
            turn: Option.map(Option.fromNullishOr(s.turn), String)
          })
        })
        const origin = {
          via: input.via,
          host: host.hostname,
          pid: String(host.pid),
          cwd: host.cwd,
          ...(yield* gitFacts),
          ...fromSession,
          ...overrides
        }
        return Record.map(origin, clean)
      })

      const flag = (name: string) =>
        Config.option(Config.String(name)).pipe(
          Effect.map(Option.filter(Str.isNonEmpty)),
          Effect.orElseSucceed(() => Option.none<string>())
        )
      const checks: ReadonlyArray<readonly [Option.Option<string>, string]> = [
        [Option.filter(yield* flag("CLAUDECODE"), (v) => v === "1"), "claude-code"],
        [yield* flag("CURSOR_TRACE_ID"), "cursor"],
        [yield* flag("CODEX_SANDBOX"), "codex"]
      ]
      const cliHarness = Effect.succeed(Option.map(Arr.findFirst(checks, ([set]) => Option.isSome(set)), ([, name]) => name))

      return Origin.of({ trace, recordSession, cliHarness })
    })
  )
}
