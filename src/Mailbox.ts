import { randomBytes } from "node:crypto"
import { homedir } from "node:os"
import { Array as Arr, Config, PlatformError, Context, DateTime, Duration, Effect, FileSystem, Layer, Option, Path, Ref, Schedule, Schema, Stream } from "effect"
import { BoxName, Message, parse, render } from "./Message.ts"

export class MailError extends Schema.TaggedError<MailError>()("MailError", {
  message: Schema.String
}) {}

/** Where the mail lives and, for a running agent, which box is its own. */
export class MailConfig extends Context.Service<MailConfig, {
  /** Folder holding one sub-folder per box. */
  readonly root: string
  /** This agent's own box, from AGENT_MAIL_BOX. */
  readonly box: Option.Option<string>
  /** Poll interval for wait/tail, as a fallback for file events that Windows can miss. */
  readonly pollInterval: Duration.Duration
}>()("agent-mail/MailConfig") {
  /** Reads AGENT_MAIL_ROOT (default ~/.agent-mail), AGENT_MAIL_BOX and AGENT_MAIL_POLL_MS. */
  static readonly fromEnv = (overrides: { readonly root?: Option.Option<string>; readonly box?: Option.Option<string> } = {}) =>
    Layer.effect(
      MailConfig,
      Effect.gen(function*() {
        const envRoot = yield* Config.option(Config.String("AGENT_MAIL_ROOT"))
        const envBox = yield* Config.option(Config.String("AGENT_MAIL_BOX"))
        const pollMs = yield* Config.withDefault(Config.Int("AGENT_MAIL_POLL_MS"), 500)
        const path = yield* Path.Path
        const root = Option.orElse(overrides.root ?? Option.none(), () => envRoot).pipe(
          Option.filter((r) => r.length > 0),
          Option.getOrElse(() => path.join(homedir(), ".agent-mail"))
        )
        return MailConfig.of({
          root: path.resolve(root),
          box: Option.orElse(overrides.box ?? Option.none(), () => envBox).pipe(Option.filter((b) => b.length > 0)),
          pollInterval: Duration.millis(pollMs)
        })
      }).pipe(Effect.mapError((error) => new MailError({ message: String(error) })))
    )

  static readonly make = (options: { readonly root: string; readonly box?: string; readonly pollInterval?: Duration.Input }) =>
    Layer.succeed(MailConfig, MailConfig.of({
      root: options.root,
      box: Option.fromNullishOr(options.box),
      pollInterval: Duration.fromInputUnsafe(options.pollInterval ?? 500)
    }))
}

export interface SendOptions {
  readonly from: string
  readonly to: string
  readonly text: string
  readonly thread?: string | undefined
}

export interface BoxInfo {
  readonly box: string
  readonly unread: number
}

const decodeBox = Schema.decodeUnknownEffect(BoxName)

const READ_DIR = "read"
const STALE_CLAIM_MS = 30_000

const isAlreadyExists = (error: PlatformError.PlatformError) =>
  error.reason._tag === "AlreadyExists"

const isTransient = (error: PlatformError.PlatformError) =>
  error.reason._tag === "PermissionDenied" || error.reason._tag === "Busy"
const MESSAGE_EXT = ".md"

let counter = 0
const pad = (n: number, width = 2) => String(n).padStart(width, "0")
/** Sortable, unique file stem: UTC time to the millisecond, a per-process counter, random bytes, sender. */
const makeId = (now: DateTime.Utc, from: string) => {
  const d = DateTime.toDateUtc(now)
  const stamp = `${d.getUTCFullYear()}${pad(d.getUTCMonth() + 1)}${pad(d.getUTCDate())}T` +
    `${pad(d.getUTCHours())}${pad(d.getUTCMinutes())}${pad(d.getUTCSeconds())}${pad(d.getUTCMilliseconds(), 3)}Z`
  counter = (counter + 1) % 1296
  return `${stamp}-${counter.toString(36).padStart(2, "0")}${randomBytes(3).toString("hex")}-${from}`
}

/**
 * The file mailbox. One folder per box under the root, one file per message.
 * send writes "<id>.md.tmp" then renames it to "<id>.md" (atomic on one volume); read renames each message
 * into "<box>/read/", so of several concurrent readers exactly one gets each message.
 */
export class Mailbox extends Context.Service<Mailbox, {
  readonly config: MailConfig["Service"]
  /** This agent's own box, or a MailError when AGENT_MAIL_BOX is not set. */
  readonly self: Effect.Effect<string, MailError>
  readonly send: (options: SendOptions) => Effect.Effect<Message, MailError>
  /** Returns new mail, oldest first, and files it under read/. */
  readonly read: (box: string) => Effect.Effect<ReadonlyArray<Message>, MailError>
  /** Returns new mail without filing it. */
  readonly peek: (box: string) => Effect.Effect<ReadonlyArray<Message>, MailError>
  readonly listBoxes: Effect.Effect<ReadonlyArray<BoxInfo>, MailError>
  /** Waits until the box has new mail, then reads it. Returns an empty array on timeout. */
  readonly wait: (box: string, timeout: Duration.Input) => Effect.Effect<ReadonlyArray<Message>, MailError>
  /** New mail as it arrives, filed as it is emitted (or left in place with keep). Never ends. */
  readonly tail: (box: string, options?: { readonly keep?: boolean }) => Stream.Stream<Message, MailError>
}>()("agent-mail/Mailbox") {
  static readonly layer = Layer.effect(
    Mailbox,
    Effect.gen(function*() {
      const config = yield* MailConfig
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path

      const fail = (message: string) => (error: unknown) =>
        new MailError({ message: `${message}: ${error instanceof Error ? error.message : String(error)}` })

      /**
       * rename, retried briefly on Windows sharing errors: a virus scanner or indexer that opens a new file
       * makes rename fail with EPERM/EBUSY for a few milliseconds.
       */
      const rename = (from: string, to: string) =>
        fs.rename(from, to).pipe(
          Effect.retry({ while: isTransient, times: 12, schedule: Schedule.exponential("5 millis", 1.6) })
        )

      const boxDir = Effect.fnUntraced(function*(box: string) {
        const name = yield* decodeBox(box).pipe(Effect.mapError((e) => new MailError({ message: `Bad box name "${box}": ${e.message}` })))
        const dir = path.join(config.root, name)
        yield* fs.makeDirectory(path.join(dir, READ_DIR), { recursive: true }).pipe(Effect.mapError(fail(`Cannot create box ${dir}`)))
        return { name, dir }
      })

      const pending = Effect.fnUntraced(function*(dir: string) {
        const entries = yield* fs.readDirectory(dir).pipe(Effect.mapError(fail(`Cannot list ${dir}`)))
        return entries.filter((f) => f.endsWith(MESSAGE_EXT)).sort()
      })

      const load = Effect.fnUntraced(function*(file: string, box: string) {
        const content = yield* fs.readFileString(file).pipe(Effect.mapError(fail(`Cannot read ${file}`)))
        return yield* parse(content, { id: path.basename(file, MESSAGE_EXT), to: box }).pipe(
          Effect.mapError((e) => new MailError({ message: `Cannot parse ${file}: ${e.message}` }))
        )
      })

      const self = Option.match(config.box, {
        onNone: () => Effect.fail(new MailError({ message: "No box set: set AGENT_MAIL_BOX (or pass --box)" })),
        onSome: (box) => decodeBox(box).pipe(Effect.mapError((e) => new MailError({ message: `Bad AGENT_MAIL_BOX "${box}": ${e.message}` })))
      })

      const send = Effect.fn("Mailbox.send")(function*(options: SendOptions) {
        const from = yield* decodeBox(options.from).pipe(Effect.mapError((e) => new MailError({ message: `Bad sender "${options.from}": ${e.message}` })))
        const { dir, name: to } = yield* boxDir(options.to)
        const now = yield* DateTime.now
        const message = yield* Schema.decodeUnknownEffect(Message)({
          id: makeId(now, from),
          from,
          to,
          at: DateTime.formatIso(now),
          thread: options.thread,
          text: options.text
        }).pipe(Effect.mapError((e) => new MailError({ message: e.message })))
        const final = path.join(dir, message.id + MESSAGE_EXT)
        const temp = final + ".tmp"
        yield* fs.writeFileString(temp, render(message)).pipe(Effect.mapError(fail(`Cannot write ${temp}`)))
        yield* rename(temp, final).pipe(Effect.mapError(fail(`Cannot deliver ${final}`)))
        return message
      })

      const peek = Effect.fn("Mailbox.peek")(function*(box: string) {
        const { dir, name } = yield* boxDir(box)
        const files = yield* pending(dir)
        const loaded = yield* Effect.forEach(files, (f) =>
          load(path.join(dir, f), name).pipe(
            Effect.map(Option.some),
            // Another reader filed it between the listing and the read.
            Effect.catchIf(() => true, (e) => fs.exists(path.join(dir, f)).pipe(
              Effect.orElseSucceed(() => true),
              Effect.flatMap((exists) => exists ? Effect.fail(e) : Effect.succeed(Option.none<Message>()))
            ))
          ))
        return Arr.getSomes(loaded)
      })

      /**
       * Claims one message for this reader. A plain rename is not enough: on Windows two concurrent renames of the
       * same file can both succeed. So the reader first creates "read/<file>" exclusively (O_EXCL), which exactly
       * one reader wins, then renames the message over that placeholder.
       */
      const placeholder = (to: string) =>
        fs.writeFileString(to, "", { flag: "wx" }).pipe(
          Effect.as(true),
          Effect.catchIf(isAlreadyExists, () => Effect.succeed(false)),
          Effect.mapError(fail(`Cannot claim ${to}`))
        )

      /** A placeholder left by a reader that died between its two steps: empty, old, and the message still there. */
      const isStale = (to: string) =>
        fs.stat(to).pipe(
          Effect.map((info) =>
            Number(info.size) === 0 &&
            Option.match(info.mtime, { onNone: () => false, onSome: (t) => Date.now() - t.getTime() > STALE_CLAIM_MS })
          ),
          Effect.orElseSucceed(() => false)
        )

      const claim = Effect.fnUntraced(function*(dir: string, file: string, box: string) {
        const from = path.join(dir, file)
        const to = path.join(dir, READ_DIR, file)
        let won = yield* placeholder(to)
        if (!won && (yield* isStale(to)) && (yield* fs.exists(from).pipe(Effect.orElseSucceed(() => false)))) {
          yield* fs.remove(to).pipe(Effect.ignore)
          won = yield* placeholder(to)
        }
        if (!won) return Option.none<Message>()
        const moved = yield* rename(from, to).pipe(
          Effect.as(true),
          Effect.catch((error) =>
            // The source is gone (taken by a reader that does not use placeholders): drop ours and skip.
            fs.exists(from).pipe(
              Effect.orElseSucceed(() => true),
              Effect.flatMap((exists) =>
                exists
                  ? Effect.fail(fail(`Cannot file ${from}`)(error))
                  : fs.remove(to).pipe(Effect.ignore, Effect.as(false))
              )
            )
          )
        )
        return moved ? Option.some(yield* load(to, box)) : Option.none<Message>()
      })

      const read = Effect.fn("Mailbox.read")(function*(box: string) {
        const { dir, name } = yield* boxDir(box)
        const files = yield* pending(dir)
        const claimed = yield* Effect.forEach(files, (f) => claim(dir, f, name))
        return Arr.getSomes(claimed)
      })

      const listBoxes = Effect.gen(function*() {
        yield* fs.makeDirectory(config.root, { recursive: true }).pipe(Effect.mapError(fail(`Cannot create ${config.root}`)))
        const names = yield* fs.readDirectory(config.root).pipe(Effect.mapError(fail(`Cannot list ${config.root}`)))
        const boxes = yield* Effect.forEach(names.sort(), (name) =>
          Effect.gen(function*() {
            if (Option.isNone(Schema.decodeUnknownOption(BoxName)(name))) return Option.none<BoxInfo>()
            const dir = path.join(config.root, name)
            const info = yield* fs.stat(dir).pipe(Effect.option)
            if (Option.isNone(info) || info.value.type !== "Directory") return Option.none<BoxInfo>()
            const files = yield* pending(dir)
            return Option.some({ box: name, unread: files.length })
          }))
        return Arr.getSomes(boxes)
      }).pipe(Effect.withSpan("Mailbox.listBoxes"))

      /** Ticks when the box may have changed: on every file event, and on every poll interval regardless. */
      const signals = (dir: string): Stream.Stream<void> =>
        Stream.merge(
          fs.watch(dir).pipe(Stream.as(undefined), Stream.catch(() => Stream.empty)),
          Stream.fromSchedule(Schedule.spaced(config.pollInterval)).pipe(Stream.as(undefined))
        )

      const wait = Effect.fn("Mailbox.wait")(function*(box: string, timeout: Duration.Input) {
        const { dir } = yield* boxDir(box)
        const first = yield* read(box)
        if (first.length > 0) return first
        const next = yield* signals(dir).pipe(
          Stream.mapEffect(() => read(box)),
          Stream.filter((messages) => messages.length > 0),
          Stream.runHead,
          Effect.timeoutOption(timeout)
        )
        return Option.getOrElse(Option.flatten(next), () => [] as ReadonlyArray<Message>)
      })

      const tail = (box: string, options?: { readonly keep?: boolean }) =>
        Stream.unwrap(Effect.gen(function*() {
          const { dir } = yield* boxDir(box)
          const seen = yield* Ref.make(new Set<string>())
          const fetch = options?.keep
            ? peek(box).pipe(Effect.flatMap((messages) =>
              Ref.modify(seen, (s) => {
                const fresh = messages.filter((m) => !s.has(m.id))
                const next = new Set(s)
                for (const m of fresh) next.add(m.id)
                return [fresh, next] as const
              })
            ))
            : read(box)
          return Stream.concat(Stream.make(undefined), signals(dir)).pipe(
            Stream.mapEffect(() => fetch, { concurrency: 1 }),
            Stream.flatMap((messages) => Stream.fromIterable(messages))
          )
        }))

      return Mailbox.of({ config, self, send, read, peek, listBoxes, wait, tail })
    })
  )
}
