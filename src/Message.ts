import { Array as Arr, DateTime, Effect, Match, Option, Record, Schema, String as Str } from "effect"

/** A box name: a stable mailbox identity such as "bob" or "lanmail". Safe as a folder name on every OS. */
export const BoxName = Schema.String.pipe(
  Schema.check(Schema.isPattern(/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/, {
    message: "Box names are 1-64 characters: letters, digits, '.', '_' or '-', starting with a letter or digit"
  }))
)

/**
 * An address: a local box (`bob`), or a box on a paired LAN node (`bob@mac`, or `bob@mac#3f9a21c0` to pick one of two
 * nodes with the same alias).
 */
export const Address = Schema.String.pipe(
  Schema.check(Schema.isPattern(/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}(@[A-Za-z0-9][A-Za-z0-9._-]{0,63}(#[0-9a-f]{4,64})?)?$/, {
    message: "Addresses are a box name, or box@node (box@node#fingerprint when two nodes share a name)"
  }))
)

export interface ParsedAddress {
  readonly box: string
  /** The node alias, for a remote address. */
  readonly node: Option.Option<string>
  /** A fingerprint prefix that picks the node, if given. */
  readonly fingerprint: Option.Option<string>
}

export const parseAddress = (address: string): ParsedAddress => {
  const [box = address, rest] = Str.split(address, "@")
  const [node, fingerprint] = rest === undefined ? [undefined, undefined] : Str.split(rest, "#")
  return { box, node: Option.fromNullishOr(node), fingerprint: Option.fromNullishOr(fingerprint) }
}
export const isRemote = (address: string) => Str.includes("@")(address)
/** The node part of a remote address ("mac" or "mac#3f9a"), used as the outbox folder name. */
export const nodeKey = (address: string): Option.Option<string> =>
  Str.indexOf("@")(address).pipe(Option.map((i) => address.slice(i + 1)))

const HeaderValue = Schema.String.pipe(
  Schema.check(Schema.isPattern(/^[^\r\n]*$/, { message: "Header values cannot contain line breaks" }))
)

/** A file referenced (not copied) by a message. */
export const Attachment = Schema.Struct({
  path: HeaderValue,
  size: Schema.Number,
  sha256: Schema.String
})
export type Attachment = typeof Attachment.Type

export class Message extends Schema.Class<Message>("lanmail/Message")({
  id: Schema.String,
  /** A local box, or box@node for mail that came over the LAN. */
  from: Address,
  /** Every address in `to` and `cc` gets its own copy with the same id; remote ones go out through the LAN outbox. */
  to: Schema.Array(Address),
  cc: Schema.optional(Schema.Array(Address)),
  at: HeaderValue,
  /** The wake/list line; falls back to the text's first line. */
  subject: Schema.optional(HeaderValue),
  thread: Schema.optional(HeaderValue),
  in_reply_to: Schema.optional(HeaderValue),
  /** The conversation chain, oldest first. */
  references: Schema.optional(Schema.Array(Schema.String)),
  /** The box replies go to, when not the sender (e.g. a lane mailing through Bob). */
  reply_to: Schema.optional(Address),
  /** "urgent" skips the burst wait and the per-box gap (wake rule 4). */
  priority: Schema.optional(Schema.Literals(["urgent", "normal"])),
  /** "ack" never wakes anyone; it is still delivered on the next read (wake rule 5). */
  kind: Schema.optional(Schema.Literals(["ack", "message"])),
  /** "read": an ack goes back to the sender (or reply_to) when this message is read. */
  receipt: Schema.optional(Schema.Literal("read")),
  /** ISO 8601. Read after this, the message is filed unread in expired/ instead of delivered. */
  expires: Schema.optional(HeaderValue),
  attach: Schema.optional(Schema.Array(Attachment)),
  /** Tool-filled, one line per relay: "relayed by bob, 2026-11-28T08:12:00Z". */
  received: Schema.optional(Schema.Array(HeaderValue)),
  /** Tool-filled when the message is filed as read. */
  read_at: Schema.optional(HeaderValue),
  /** Tool-filled by the receiving LAN node: the fingerprint whose signature it checked. Marks mail that came over the network. */
  lan_verified: Schema.optional(HeaderValue),
  /** Tool-filled trace of where the message was sent from: "origin-<key>" headers (via, host, pid, cwd, repo, ...). */
  origin: Schema.optional(Schema.Record(Schema.String, HeaderValue)),
  text: Schema.String
}) {}

export const isUrgent = (message: Message) => message.priority === "urgent"
export const isAck = (message: Message) => message.kind === "ack"
/** Every box that gets a copy. */
export const recipients = (message: Message): ReadonlyArray<string> =>
  Arr.dedupe([...message.to, ...(message.cc ?? [])])
/** The subject, or the text's first non-empty line. */
export const subjectOf = (message: Message): string =>
  Option.fromNullishOr(message.subject).pipe(
    Option.orElse(() => Arr.findFirst(Str.split(message.text, "\n"), (l) => Str.isNonEmpty(Str.trim(l)))),
    Option.map((s) => Str.trim(s).slice(0, 120)),
    Option.getOrElse(() => "")
  )
/** Whether `expires` has passed at `now`. An unparseable date never expires. */
export const isExpired = (message: Message, now: DateTime.Utc): boolean =>
  Option.fromNullishOr(message.expires).pipe(
    Option.flatMap((iso) => DateTime.make(iso)),
    Option.match({ onNone: () => false, onSome: (t) => DateTime.isLessThanOrEqualTo(t, now) })
  )

export class MessageParseError extends Schema.TaggedError<MessageParseError>()("MessageParseError", {
  file: Schema.String,
  message: Schema.String
}) {}

const decodeMessage = Schema.decodeUnknownEffect(Message)

const list = (boxes: ReadonlyArray<string>) => Arr.join(boxes, ", ")
const header = (key: string, value: string | undefined): ReadonlyArray<string> =>
  value === undefined ? [] : [`${key}: ${value}`]
const nonEmptyJoin = (values: ReadonlyArray<string> | undefined, separator: string) =>
  values !== undefined && Arr.isReadonlyArrayNonEmpty(values) ? Arr.join(values, separator) : undefined

/**
 * Renders a message as its on-disk form: "key: value" header lines, one blank line, then the text.
 * List fields: `to`/`cc` comma-separated, `references` space-separated; `attach` and `received` repeat the key.
 *
 *   id: 20261128T004905123Z-3f9a1c-bob
 *   from: bob
 *   to: lanmail
 *   at: 2026-11-28T00:49:05.123Z
 *   subject: release
 *
 *   Hello.
 */
export const render = (message: Message): string => {
  const lines = [
    ...header("id", message.id),
    ...header("from", message.from),
    ...header("to", list(message.to)),
    ...header("cc", nonEmptyJoin(message.cc, ", ")),
    ...header("at", message.at),
    ...header("subject", message.subject),
    ...header("thread", message.thread),
    ...header("in_reply_to", message.in_reply_to),
    ...header("references", nonEmptyJoin(message.references, " ")),
    ...header("reply_to", message.reply_to),
    ...header("priority", message.priority),
    ...header("kind", message.kind),
    ...header("receipt", message.receipt),
    ...header("expires", message.expires),
    ...Arr.map(message.attach ?? [], (a) => `attach: ${a.sha256} ${a.size} ${a.path}`),
    ...Arr.map(message.received ?? [], (r) => `received: ${r}`),
    ...header("read_at", message.read_at),
    ...header("lan_verified", message.lan_verified),
    ...Arr.map(Record.toEntries(message.origin ?? {}), ([k, v]) => `origin-${k}: ${v}`)
  ]
  return `${Arr.join(lines, "\n")}\n\n${message.text}\n`
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

const SINGLE: ReadonlySet<string> = new Set([
  "id", "from", "at", "subject", "thread", "in_reply_to", "reply_to", "priority", "kind", "receipt", "expires", "read_at",
  "lan_verified"
])
const splitList = (value: string) => Arr.filter(Arr.map(Str.split(value, ","), Str.trim), Str.isNonEmpty)

/** "attach: <sha256> <size> <path>"; the path may contain spaces. */
const attachPattern = /^(\S+)\s+(\d+)\s+(.+)$/
const AttachFields = Schema.Struct({ sha256: Schema.String, size: Schema.NumberFromString, path: Schema.String })
const decodeAttach = (value: string) =>
  Option.fromNullishOr(attachPattern.exec(value)).pipe(
    Effect.fromOption,
    Effect.flatMap((m) => Schema.decodeUnknownEffect(AttachFields)({ sha256: m[1], size: m[2], path: m[3] }))
  )

interface Header {
  readonly fields: Readonly<Record<string, unknown>>
  readonly attach: ReadonlyArray<Attachment>
  readonly received: ReadonlyArray<string>
  readonly origin: Readonly<Record<string, string>>
}

interface Defaults {
  readonly id: string
  readonly to: string
}

const badLine = (file: string, line: string) =>
  new MessageParseError({ file, message: `Bad header line: ${JSON.stringify(line)}` })

const splitHeader = (file: string) => (line: string) =>
  Str.indexOf(":")(line).pipe(
    Option.filter((i) => i > 0),
    Option.map((i) => [Str.trim(line.slice(0, i)), Str.trim(line.slice(i + 1))] as const),
    Effect.fromOption,
    Effect.mapError(() => badLine(file, line))
  )

const setField = (acc: Header, key: string, value: unknown): Header => ({ ...acc, fields: { ...acc.fields, [key]: value } })

const addLine = (file: string) => (acc: Header, [key, value]: readonly [string, string]): Effect.Effect<Header, MessageParseError> =>
  Match.value(key).pipe(
    Match.when((k) => SINGLE.has(k), (k) => Effect.succeed(setField(acc, k, value))),
    Match.whenOr("to", "cc", (k) => Effect.succeed(setField(acc, k, splitList(value)))),
    Match.when("references", () => Effect.succeed(setField(acc, "references", Arr.filter(Str.split(value, /\s+/), Str.isNonEmpty)))),
    Match.when("received", () => Effect.succeed({ ...acc, received: [...acc.received, value] })),
    Match.when("attach", () =>
      decodeAttach(value).pipe(
        Effect.map((a) => ({ ...acc, attach: [...acc.attach, a] })),
        Effect.mapError(() => badLine(file, `attach: ${value}`))
      )),
    Match.when((k) => Str.startsWith("origin-")(k) && k.length > 7, (k) =>
      Effect.succeed({ ...acc, origin: { ...acc.origin, [k.slice(7)]: value } })),
    // Unknown header keys are ignored, so newer writers can add fields without breaking older readers.
    Match.orElse(() => Effect.succeed(acc))
  )

const parseHeader = Effect.fnUntraced(function*(block: string, defaults: Defaults) {
  const lines = yield* Effect.forEach(Str.split(block, "\n"), splitHeader(defaults.id))
  const empty: Header = { fields: { id: defaults.id, to: [defaults.to] }, attach: [], received: [], origin: {} }
  const h = yield* Effect.reduce(lines, () => empty, addLine(defaults.id))
  return {
    ...h.fields,
    ...(Arr.isReadonlyArrayNonEmpty(h.attach) ? { attach: h.attach } : {}),
    ...(Arr.isReadonlyArrayNonEmpty(h.received) ? { received: h.received } : {}),
    ...(Record.isEmptyRecord(h.origin) ? {} : { origin: h.origin })
  }
})

/** The UTF-8 byte order mark some Windows editors write at the start of a file. */
const BOM = String.fromCharCode(0xfeff)

/**
 * Parses a message file. "id" defaults to the file name without ".md" and "to" to the box the file is in,
 * so files written by older tools (only "from" and "at") still parse. Unknown header keys are ignored.
 */
export const parse = Effect.fnUntraced(function*(content: string, defaults: Defaults) {
  const normalized = Str.replaceAll("\r\n", "\n")(Str.startsWith(BOM)(content) ? content.slice(1) : content)
  const [block, body] = Option.match(Str.indexOf("\n\n")(normalized), {
    onNone: () => [Str.replace(/\n$/, "")(normalized), ""] as const,
    onSome: (split) => [normalized.slice(0, split), normalized.slice(split + 2)] as const
  })
  const fields = yield* parseHeader(block, defaults)
  return yield* decodeMessage({ ...fields, text: Str.replace(/\n$/, "")(body) }).pipe(
    Effect.mapError((error) => new MessageParseError({ file: defaults.id, message: error.message }))
  )
})
