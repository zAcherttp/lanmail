import { Array as Arr, ByteSize, Clock, Config, Context, DateTime, Duration, Effect, FileSystem, Layer, Option, Path, PlatformError, Random, Record, Ref, Schedule, Schema, Stream, String as Str } from "effect"
import { Digest } from "effect/crypto"
import { Host } from "./Host.ts"
import { type Attachment, BoxName, Message, isExpired, isRemote, nodeKey, parse, recipients, render, subjectOf } from "./Message.ts"

export class MailError extends Schema.TaggedError<MailError>()("MailError", {
  message: Schema.String
}) {}

const ProjectFile = Schema.fromJsonString(Schema.Struct({
  root: Schema.optional(Schema.String),
  box: Schema.optional(Schema.String)
}))
const decodeProjectFile = Schema.decodeUnknownOption(ProjectFile)

export interface ProjectSettings {
  readonly root: Option.Option<string>
  readonly box: Option.Option<string>
}

/**
 * A project opts in by naming its mail root in .lanmail.json, found in the working folder or any parent:
 * {"root": "../lanes/mail", "box": "lane-a"}. A relative root is resolved against the file's folder.
 */
export const findProjectFile = Effect.fnUntraced(function*(start: string) {
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path
  const nonEmpty = (s: string | undefined) => Option.filter(Option.fromNullishOr(s), Str.isNonEmpty)
  const look = (dir: string): Effect.Effect<Option.Option<ProjectSettings>> =>
    fs.readFileString(path.join(dir, ".lanmail.json")).pipe(
      Effect.option,
      Effect.flatMap(Option.match({
        onSome: (text) =>
          Effect.succeed(Option.map(decodeProjectFile(text), (p) => ({
            root: Option.map(nonEmpty(p.root), (r) => path.resolve(dir, r)),
            box: nonEmpty(p.box)
          }))),
        onNone: () => path.dirname(dir) === dir ? Effect.succeed(Option.none()) : look(path.dirname(dir))
      }))
    )
  return yield* look(path.resolve(start))
})

/** Where the mail lives and, for a running agent, which box is its own. */
export class MailConfig extends Context.Service<MailConfig, {
  /** Folder holding one sub-folder per box. */
  readonly root: string
  /** This agent's own box, from LANMAIL_BOX. */
  readonly box: Option.Option<string>
  /** Poll interval for wait/tail, as a fallback for file events that Windows can miss. */
  readonly pollInterval: Duration.Duration
  /** Where the root came from. Only a named root (not "default") opts a project in to the shared wake server. */
  readonly rootSource: "flag" | "env" | "file" | "default"
}>()("lanmail/MailConfig") {
  /** Root: --root, else LANMAIL_ROOT, else .lanmail.json, else ~/.lanmail. Box: --box, LANMAIL_BOX, .lanmail.json. */
  static readonly fromEnv = (overrides: { readonly root?: Option.Option<string>; readonly box?: Option.Option<string> } = {}) =>
    Layer.effect(
      MailConfig,
      Effect.gen(function*() {
        const host = yield* Host
        const path = yield* Path.Path
        const nonEmpty = Option.filter(Str.isNonEmpty)
        const envRoot = nonEmpty(yield* Config.option(Config.String("LANMAIL_ROOT")))
        const envBox = nonEmpty(yield* Config.option(Config.String("LANMAIL_BOX")))
        const pollMs = yield* Config.withDefault(Config.Int("LANMAIL_POLL_MS"), 500)
        const project = Option.getOrElse(yield* findProjectFile(host.cwd), () => ({ root: Option.none(), box: Option.none() }))
        const named: ReadonlyArray<readonly [Option.Option<string>, "flag" | "env" | "file"]> = [
          [nonEmpty(overrides.root ?? Option.none()), "flag"],
          [envRoot, "env"],
          [project.root, "file"]
        ]
        const [root, rootSource] = Arr.findFirst(named, ([r]) => Option.isSome(r)).pipe(
          Option.flatMap(([r, source]) => Option.map(r, (value) => [value, source] as const)),
          Option.getOrElse(() => [path.join(host.home, ".lanmail"), "default"] as const)
        )
        return MailConfig.of({
          root: path.resolve(root),
          box: nonEmpty(overrides.box ?? Option.none()).pipe(
            Option.orElse(() => envBox),
            Option.orElse(() => project.box)
          ),
          pollInterval: Duration.millis(pollMs),
          rootSource
        })
      }).pipe(Effect.mapError((error) => new MailError({ message: String(error) })))
    )

  static readonly make = (options: { readonly root: string; readonly box?: string; readonly pollInterval?: Duration.Input }) =>
    Layer.succeed(MailConfig, MailConfig.of({
      root: options.root,
      box: Option.fromNullishOr(options.box),
      pollInterval: Duration.fromInputUnsafe(options.pollInterval ?? 500),
      rootSource: "flag"
    }))
}

export interface SendOptions {
  readonly from: string
  /** One box or several; every box in to and cc gets a copy with the same id. */
  readonly to: string | ReadonlyArray<string>
  readonly cc?: ReadonlyArray<string> | undefined
  readonly text: string
  readonly subject?: string | undefined
  readonly thread?: string | undefined
  readonly in_reply_to?: string | undefined
  readonly references?: ReadonlyArray<string> | undefined
  readonly reply_to?: string | undefined
  readonly priority?: "urgent" | "normal" | undefined
  readonly kind?: "ack" | "message" | undefined
  readonly receipt?: "read" | undefined
  /** ISO 8601, or a duration from now such as "10m", "2h", "30s". */
  readonly expires?: string | undefined
  /** Paths of files to reference (size and sha256 are recorded; the file is not copied). */
  readonly attach?: ReadonlyArray<string> | undefined
  /** Tool-filled origin trace (see Origin.ts). */
  readonly origin?: Readonly<Record<string, string>> | undefined
}

export interface BoxInfo {
  readonly box: string
  readonly unread: number
  /** When the oldest unread message landed (file time on this machine, epoch ms). */
  readonly oldestUnreadAt?: number | undefined
  /** Messages that expired before anyone read them (in <box>/expired/). */
  readonly expired?: number | undefined
}

const decodeBox = Schema.decodeUnknownEffect(BoxName)

const READ_DIR = "read"
const EXPIRED_DIR = "expired"
const MESSAGE_EXT = ".md"
const STALE_CLAIM = Duration.seconds(30)

const isAlreadyExists = (error: PlatformError.PlatformError) =>
  error.reason._tag === "AlreadyExists"

const isTransient = (error: PlatformError.PlatformError) =>
  error.reason._tag === "PermissionDenied" || error.reason._tag === "Busy"

const pad = (n: number, width = 2) => Str.padStart(width, "0")(String(n))

/** "10m" / "2h" / "30s" / "1d" from now, or an ISO 8601 date as given. */
export const resolveExpires = (value: string, now: DateTime.Utc): Option.Option<string> => {
  const units = { s: "seconds", m: "minutes", h: "hours", d: "days" } as const
  return Option.fromNullishOr(/^(\d+)\s*([smhd])$/.exec(Str.trim(value))).pipe(
    Option.flatMap((m) => Option.all([Option.fromNullishOr(m[1]), Option.fromNullishOr(m[2])])),
    Option.map(([n, unit]) =>
      DateTime.formatIso(DateTime.add(now, { [units[unit as keyof typeof units]]: Number(n) }))
    ),
    Option.orElse(() => Option.as(DateTime.make(value), value))
  )
}

/**
 * The file mailbox. One folder per box under the root, one file per message.
 * send writes "<id>.md.tmp" then renames it to "<id>.md" (atomic on one volume) in every recipient's box; read claims
 * each message into "<box>/read/", so of several concurrent readers exactly one gets each message.
 */
export class Mailbox extends Context.Service<Mailbox, {
  readonly config: MailConfig["Service"]
  /** This agent's own box, or a MailError when LANMAIL_BOX is not set. */
  readonly self: Effect.Effect<string, MailError>
  readonly send: (options: SendOptions) => Effect.Effect<Message, MailError>
  /** Returns new mail, oldest first, and files it under read/ (expired mail goes to expired/ instead). */
  readonly read: (box: string) => Effect.Effect<ReadonlyArray<Message>, MailError>
  /** Returns new mail without filing it (expired mail is left out). */
  readonly peek: (box: string) => Effect.Effect<ReadonlyArray<Message>, MailError>
  readonly listBoxes: Effect.Effect<ReadonlyArray<BoxInfo>, MailError>
  /** Waits until the box has new mail, then reads it. Returns an empty array on timeout. */
  readonly wait: (box: string, timeout: Duration.Input) => Effect.Effect<ReadonlyArray<Message>, MailError>
  /** New mail as it arrives, filed as it is emitted (or left in place with keep). Never ends. */
  readonly tail: (box: string, options?: { readonly keep?: boolean }) => Stream.Stream<Message, MailError>
  /** Files the given unread messages; returns the ones this caller won (others may have been read meanwhile). */
  readonly claim: (box: string, ids: ReadonlyArray<string>) => Effect.Effect<ReadonlyArray<Message>, MailError>
  /** The last n filed messages, newest last. */
  readonly history: (box: string, n: number) => Effect.Effect<ReadonlyArray<Message>, MailError>
  /** A message in the box by id: unread, filed or expired. */
  readonly find: (box: string, id: string) => Effect.Effect<Option.Option<Message>, MailError>
  /** Relays a message from `box` to other boxes, adding a "received" line. Same id, same sender. */
  readonly forward: (options: { readonly box: string; readonly id: string; readonly to: ReadonlyArray<string>; readonly by: string }) => Effect.Effect<Message, MailError>
  /** The box folder (created if missing). */
  readonly boxPath: (box: string) => Effect.Effect<string, MailError>
  /**
   * Stores a message that arrived from another node into its local recipients' boxes (the addresses without "@").
   * "duplicate" when every local recipient already has this id (a retried delivery).
   */
  readonly receive: (message: Message) => Effect.Effect<"stored" | "duplicate", MailError>
}>()("lanmail/Mailbox") {
  static readonly layer = Layer.effect(
    Mailbox,
    Effect.gen(function*() {
      const config = yield* MailConfig
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const digest = yield* Digest.Digest
      const counter = yield* Ref.make(0)

      const fail = (message: string) => (error: unknown) =>
        new MailError({ message: `${message}: ${error instanceof Error ? error.message : String(error)}` })

      /** Sortable, unique file stem: UTC time to the millisecond, a per-instance counter, random hex, sender. */
      const makeId = Effect.fnUntraced(function*(now: DateTime.Utc, from: string) {
        const d = DateTime.toDateUtc(now)
        const stamp = `${d.getUTCFullYear()}${pad(d.getUTCMonth() + 1)}${pad(d.getUTCDate())}T` +
          `${pad(d.getUTCHours())}${pad(d.getUTCMinutes())}${pad(d.getUTCSeconds())}${pad(d.getUTCMilliseconds(), 3)}Z`
        const n = yield* Ref.modify(counter, (c) => [c, (c + 1) % 1296] as const)
        const random = yield* Random.nextIntBetween(0, 0xffffff)
        return `${stamp}-${Str.padStart(2, "0")(n.toString(36))}${Str.padStart(6, "0")(random.toString(16))}-${from}`
      })

      /**
       * rename, retried briefly on Windows sharing errors: a virus scanner or indexer that opens a new file
       * makes rename fail with EPERM/EBUSY for a few milliseconds.
       */
      const rename = (from: string, to: string) =>
        fs.rename(from, to).pipe(
          Effect.retry({ while: isTransient, times: 12, schedule: Schedule.exponential("5 millis", 1.6) })
        )

      const writeAtomic = (file: string, content: string) =>
        fs.writeFileString(file + ".tmp", content).pipe(
          Effect.andThen(rename(file + ".tmp", file)),
          Effect.mapError(fail(`Cannot write ${file}`))
        )

      const boxDir = Effect.fnUntraced(function*(box: string) {
        const name = yield* decodeBox(box).pipe(Effect.mapError((e) => new MailError({ message: `Bad box name "${box}": ${e.message}` })))
        const dir = path.join(config.root, name)
        yield* fs.makeDirectory(path.join(dir, READ_DIR), { recursive: true }).pipe(Effect.mapError(fail(`Cannot create box ${dir}`)))
        return { name, dir }
      })

      const pending = (dir: string) =>
        fs.readDirectory(dir).pipe(
          Effect.map((entries) => Arr.sort(Arr.filter(entries, Str.endsWith(MESSAGE_EXT)), Str.Order)),
          Effect.mapError(fail(`Cannot list ${dir}`))
        )

      const load = Effect.fnUntraced(function*(file: string, box: string) {
        const content = yield* fs.readFileString(file).pipe(Effect.mapError(fail(`Cannot read ${file}`)))
        return yield* parse(content, { id: path.basename(file, MESSAGE_EXT), to: box }).pipe(
          Effect.mapError((e) => new MailError({ message: `Cannot parse ${file}: ${e.message}` }))
        )
      })

      const exists = (file: string) => fs.exists(file).pipe(Effect.orElseSucceed(() => true))

      /** Loads an unread message, or none if another reader filed it between the listing and the read. */
      const loadUnread = (dir: string, file: string, box: string) =>
        load(path.join(dir, file), box).pipe(
          Effect.map(Option.some),
          Effect.catch((e) =>
            exists(path.join(dir, file)).pipe(
              Effect.flatMap((still) => still ? Effect.fail(e) : Effect.succeed(Option.none<Message>()))
            )
          )
        )

      const self = Option.match(config.box, {
        onNone: () => Effect.fail(new MailError({ message: "No box set: set LANMAIL_BOX (or pass --box)" })),
        onSome: (box) => decodeBox(box).pipe(Effect.mapError((e) => new MailError({ message: `Bad LANMAIL_BOX "${box}": ${e.message}` })))
      })

      const attachment = Effect.fnUntraced(function*(file: string) {
        const absolute = path.resolve(file)
        const bytes = yield* fs.readFile(absolute).pipe(Effect.mapError(fail(`Cannot attach ${absolute}`)))
        const sha256 = yield* digest.digestHex(Digest.sha256, bytes)
        return { path: absolute, size: bytes.length, sha256 } satisfies Attachment
      })

      /**
       * Queues a message for a remote node: <root>/.lan/outbox/<node>/<id>.md. The LAN node delivers it (one copy per
       * node, however many of its boxes are addressed).
       */
      const queueRemote = Effect.fnUntraced(function*(message: Message, node: string) {
        const dir = path.join(config.root, ".lan", "outbox", node)
        yield* fs.makeDirectory(dir, { recursive: true }).pipe(Effect.mapError(fail(`Cannot create ${dir}`)))
        const final = path.join(dir, message.id + MESSAGE_EXT)
        if (yield* fs.exists(final).pipe(Effect.orElseSucceed(() => false))) return
        yield* writeAtomic(final, render(message))
      })

      /** Writes a message file into one box (temp + rename). Skips a box that already holds this id. */
      const deliver = Effect.fnUntraced(function*(message: Message, box: string) {
        const { dir } = yield* boxDir(box)
        const final = path.join(dir, message.id + MESSAGE_EXT)
        if (yield* fs.exists(final).pipe(Effect.orElseSucceed(() => false))) return
        yield* writeAtomic(final, render(message))
      })

      const send = Effect.fn("Mailbox.send")(function*(options: SendOptions) {
        const from = yield* decodeBox(options.from).pipe(Effect.mapError((e) => new MailError({ message: `Bad sender "${options.from}": ${e.message}` })))
        const to = typeof options.to === "string" ? [options.to] : options.to
        if (!Arr.isReadonlyArrayNonEmpty(to)) return yield* new MailError({ message: "send needs at least one recipient" })
        const now = yield* DateTime.now
        const expires = options.expires === undefined
          ? Option.none<string>()
          : Option.some(yield* Effect.fromOption(resolveExpires(options.expires, now)).pipe(
            Effect.mapError(() => new MailError({ message: `Bad expires "${options.expires}": use ISO 8601 or 30s/10m/2h/1d` }))
          ))
        const attach = options.attach !== undefined && Arr.isReadonlyArrayNonEmpty(options.attach)
          ? Option.some(yield* Effect.forEach(options.attach, attachment))
          : Option.none<ReadonlyArray<Attachment>>()
        const optionalFields: Readonly<Record<string, Option.Option<unknown>>> = {
          cc: Option.filter(Option.fromNullishOr(options.cc), Arr.isReadonlyArrayNonEmpty),
          subject: Option.fromNullishOr(options.subject),
          thread: Option.fromNullishOr(options.thread),
          in_reply_to: Option.fromNullishOr(options.in_reply_to),
          references: Option.fromNullishOr(options.references),
          reply_to: Option.fromNullishOr(options.reply_to),
          priority: Option.fromNullishOr(options.priority),
          kind: Option.fromNullishOr(options.kind),
          receipt: Option.fromNullishOr(options.receipt),
          expires,
          attach,
          origin: Option.fromNullishOr(options.origin)
        }
        const optional = Record.getSomes(optionalFields)
        const message = yield* Schema.decodeUnknownEffect(Message)({
          id: yield* makeId(now, from),
          from,
          to,
          at: DateTime.formatIso(now),
          text: options.text,
          ...optional
        }).pipe(Effect.mapError((e) => new MailError({ message: e.message })))
        const all = recipients(message)
        // Local boxes get their copy now; each remote node gets one outbox copy, however many of its boxes are addressed.
        yield* Effect.forEach(Arr.filter(all, (a) => !isRemote(a)), (box) => deliver(message, box), { discard: true })
        yield* Effect.forEach(Arr.dedupe(Arr.getSomes(Arr.map(all, nodeKey))), (node) => queueRemote(message, node), { discard: true })
        return message
      })

      const peek = Effect.fn("Mailbox.peek")(function*(box: string) {
        const { dir, name } = yield* boxDir(box)
        const files = yield* pending(dir)
        const loaded = Arr.getSomes(yield* Effect.forEach(files, (f) => loadUnread(dir, f, name)))
        const now = yield* DateTime.now
        return Arr.filter(loaded, (m) => !isExpired(m, now))
      })

      /**
       * Claims one message for this reader. A plain rename is not enough: on Windows two concurrent renames of the
       * same file can both succeed. So the reader first creates "<target>/<file>" exclusively (O_EXCL), which exactly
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
        Effect.all([fs.stat(to), Clock.currentTimeMillis]).pipe(
          Effect.map(([info, now]) =>
            ByteSize.isZero(info.size) &&
            Option.match(info.mtime, { onNone: () => false, onSome: (t) => now - t.getTime() > Duration.toMillis(STALE_CLAIM) })
          ),
          Effect.orElseSucceed(() => false)
        )

      /** Wins the placeholder, taking over a stale one whose message is still waiting. */
      const winPlaceholder = (from: string, to: string) =>
        placeholder(to).pipe(
          Effect.flatMap((won) =>
            won
              ? Effect.succeed(true)
              : Effect.all([isStale(to), fs.exists(from).pipe(Effect.orElseSucceed(() => false))]).pipe(
                Effect.flatMap(([stale, waiting]) =>
                  stale && waiting ? fs.remove(to).pipe(Effect.ignore, Effect.andThen(placeholder(to))) : Effect.succeed(false)
                )
              )
          )
        )

      /** Moves an unread message into a sub-folder of the box; true if this caller won it. */
      const claimInto = Effect.fnUntraced(function*(dir: string, file: string, folder: string) {
        const from = path.join(dir, file)
        yield* fs.makeDirectory(path.join(dir, folder), { recursive: true }).pipe(Effect.mapError(fail(`Cannot create ${folder}`)))
        const to = path.join(dir, folder, file)
        if (!(yield* winPlaceholder(from, to))) return false
        return yield* rename(from, to).pipe(
          Effect.as(true),
          Effect.catch((error) =>
            // The source is gone (taken by a reader that does not use placeholders): drop ours and skip.
            exists(from).pipe(
              Effect.flatMap((still) =>
                still ? Effect.fail(fail(`Cannot file ${from}`)(error)) : fs.remove(to).pipe(Effect.ignore, Effect.as(false))
              )
            )
          )
        )
      })

      /** Sends the read receipt a message asked for. */
      const sendReceipt = (message: Message, reader: string, readAt: string) =>
        send({
          from: reader,
          to: message.reply_to ?? message.from,
          kind: "ack",
          in_reply_to: message.id,
          references: [...(message.references ?? []), message.id],
          thread: message.thread,
          subject: `Read: ${subjectOf(message)}`,
          text: `read by ${reader} at ${readAt}`
        }).pipe(Effect.ignore)

      const claim = Effect.fnUntraced(function*(dir: string, file: string, box: string) {
        const unread = yield* loadUnread(dir, file, box)
        if (Option.isNone(unread)) return Option.none<Message>()
        const now = yield* DateTime.now
        if (isExpired(unread.value, now)) {
          // Stale grants are filed unread, flagged by the folder they land in.
          yield* claimInto(dir, file, EXPIRED_DIR)
          return Option.none<Message>()
        }
        if (!(yield* claimInto(dir, file, READ_DIR))) return Option.none<Message>()
        const filed = path.join(dir, READ_DIR, file)
        const original = yield* load(filed, box)
        const readAt = DateTime.formatIso(now)
        const message = new Message({ ...original, read_at: readAt })
        yield* writeAtomic(filed, render(message))
        if (message.receipt === "read" && message.from !== box) yield* sendReceipt(message, box, readAt)
        return Option.some(message)
      })

      const read = Effect.fn("Mailbox.read")(function*(box: string) {
        const { dir, name } = yield* boxDir(box)
        const files = yield* pending(dir)
        return Arr.getSomes(yield* Effect.forEach(files, (f) => claim(dir, f, name)))
      })

      const boxInfo = Effect.fnUntraced(function*(name: string) {
        if (Option.isNone(Schema.decodeUnknownOption(BoxName)(name))) return Option.none<BoxInfo>()
        const dir = path.join(config.root, name)
        const info = yield* fs.stat(dir).pipe(Effect.option)
        if (Option.isNone(info) || info.value.type !== "Directory") return Option.none<BoxInfo>()
        const files = yield* pending(dir)
        const expired = yield* pending(path.join(dir, EXPIRED_DIR)).pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<string>))
        const oldest = yield* Option.match(Arr.head(files), {
          onNone: () => Effect.succeed(Option.none<Date>()),
          onSome: (first) => fs.stat(path.join(dir, first)).pipe(Effect.map((i) => i.mtime), Effect.orElseSucceed(() => Option.none<Date>()))
        })
        return Option.some<BoxInfo>({
          box: name,
          unread: files.length,
          ...(Option.isSome(oldest) ? { oldestUnreadAt: oldest.value.getTime() } : {}),
          ...(Arr.isReadonlyArrayNonEmpty(expired) ? { expired: expired.length } : {})
        })
      })

      const listBoxes = Effect.gen(function*() {
        yield* fs.makeDirectory(config.root, { recursive: true }).pipe(Effect.mapError(fail(`Cannot create ${config.root}`)))
        const names = yield* fs.readDirectory(config.root).pipe(Effect.mapError(fail(`Cannot list ${config.root}`)))
        return Arr.getSomes(yield* Effect.forEach(Arr.sort(names, Str.Order), boxInfo))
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
        if (Arr.isReadonlyArrayNonEmpty(first)) return first
        const next = yield* signals(dir).pipe(
          Stream.mapEffect(() => read(box)),
          Stream.filter(Arr.isReadonlyArrayNonEmpty),
          Stream.runHead,
          Effect.timeoutOption(timeout)
        )
        return Option.getOrElse(Option.flatten(next), (): ReadonlyArray<Message> => [])
      })

      const tail = (box: string, options?: { readonly keep?: boolean }) =>
        Stream.unwrap(Effect.gen(function*() {
          const { dir } = yield* boxDir(box)
          const seen = yield* Ref.make<ReadonlySet<string>>(new Set())
          const fetch = options?.keep
            ? peek(box).pipe(Effect.flatMap((messages) =>
              Ref.modify(seen, (s) => {
                const fresh = Arr.filter(messages, (m) => !s.has(m.id))
                return [fresh, new Set([...s, ...Arr.map(fresh, (m) => m.id)])] as const
              })
            ))
            : read(box)
          return Stream.concat(Stream.make(undefined), signals(dir)).pipe(
            Stream.mapEffect(() => fetch, { concurrency: 1 }),
            Stream.flatMap((messages) => Stream.fromIterable(messages))
          )
        }))

      const claimIds = Effect.fn("Mailbox.claim")(function*(box: string, ids: ReadonlyArray<string>) {
        const { dir, name } = yield* boxDir(box)
        return Arr.getSomes(yield* Effect.forEach(Arr.sort(ids, Str.Order), (id) => claim(dir, id + MESSAGE_EXT, name)))
      })

      const history = Effect.fn("Mailbox.history")(function*(box: string, n: number) {
        const { dir, name } = yield* boxDir(box)
        const readDir = path.join(dir, READ_DIR)
        const files = Arr.takeRight(yield* pending(readDir), Math.max(n, 0))
        // Empty placeholders (a claim in progress) don't parse and are skipped.
        return Arr.getSomes(yield* Effect.forEach(files, (f) => load(path.join(readDir, f), name).pipe(Effect.option)))
      })

      const find = Effect.fn("Mailbox.find")(function*(box: string, id: string) {
        const { dir, name } = yield* boxDir(box)
        const found = yield* Effect.forEach(["", READ_DIR, EXPIRED_DIR], (folder) =>
          load(path.join(dir, folder, id + MESSAGE_EXT), name).pipe(Effect.option))
        return Option.firstSomeOf(found)
      })

      const forward = Effect.fn("Mailbox.forward")(function*(options: { readonly box: string; readonly id: string; readonly to: ReadonlyArray<string>; readonly by: string }) {
        const found = yield* find(options.box, options.id)
        if (Option.isNone(found)) return yield* new MailError({ message: `No message ${options.id} in box ${options.box}` })
        const by = yield* decodeBox(options.by).pipe(Effect.mapError((e) => new MailError({ message: `Bad box "${options.by}": ${e.message}` })))
        const at = DateTime.formatIso(yield* DateTime.now)
        const { read_at: _readAt, ...rest } = found.value
        const relayed = new Message({ ...rest, received: [...(found.value.received ?? []), `relayed by ${by}, ${at}`] })
        yield* Effect.forEach(options.to, (box) => deliver(relayed, box), { discard: true })
        return relayed
      })

      const boxPath = (box: string) => Effect.map(boxDir(box), (b) => b.dir)

      const receive = Effect.fn("Mailbox.receive")(function*(message: Message) {
        const locals = Arr.filter(recipients(message), (a) => !isRemote(a))
        const seen = yield* Effect.forEach(locals, (box) => Effect.map(find(box, message.id), Option.isSome))
        if (Arr.isReadonlyArrayNonEmpty(seen) && Arr.every(seen, (s) => s)) return "duplicate" as const
        yield* Effect.forEach(locals, (box) => deliver(message, box), { discard: true })
        return "stored" as const
      })

      return Mailbox.of({ config, self, send, read, peek, listBoxes, wait, tail, claim: claimIds, history, find, forward, boxPath, receive })
    })
  )
}
