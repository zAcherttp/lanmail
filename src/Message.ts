import { Effect, Schema } from "effect"

/** A box name: a stable mailbox identity such as "bob" or "agent-mail". Safe as a folder name on every OS. */
export const BoxName = Schema.String.pipe(
  Schema.check(Schema.isPattern(/^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/, {
    message: "Box names are 1-64 characters: letters, digits, '.', '_' or '-', starting with a letter or digit"
  }))
)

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

export class Message extends Schema.Class<Message>("agent-mail/Message")({
  id: Schema.String,
  from: BoxName,
  /** Every box in `to` and `cc` gets its own copy with the same id. */
  to: Schema.Array(BoxName),
  cc: Schema.optional(Schema.Array(BoxName)),
  at: HeaderValue,
  /** The wake/list line; falls back to the text's first line. */
  subject: Schema.optional(HeaderValue),
  thread: Schema.optional(HeaderValue),
  in_reply_to: Schema.optional(HeaderValue),
  /** The conversation chain, oldest first. */
  references: Schema.optional(Schema.Array(Schema.String)),
  /** The box replies go to, when not the sender (e.g. a lane mailing through Bob). */
  reply_to: Schema.optional(BoxName),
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
  /** Tool-filled trace of where the message was sent from: "origin-<key>" headers (via, host, pid, cwd, repo, ...). */
  origin: Schema.optional(Schema.Record(Schema.String, HeaderValue)),
  text: Schema.String
}) {}

export const isUrgent = (message: Message) => message.priority === "urgent"
export const isAck = (message: Message) => message.kind === "ack"
/** Every box that gets a copy. */
export const recipients = (message: Message): ReadonlyArray<string> => [...new Set([...message.to, ...(message.cc ?? [])])]
/** The subject, or the text's first non-empty line. */
export const subjectOf = (message: Message): string =>
  message.subject ?? (message.text.split("\n").find((l) => l.trim().length > 0) ?? "").trim().slice(0, 120)
export const isExpired = (message: Message, nowMs: number): boolean => {
  if (message.expires === undefined) return false
  const t = Date.parse(message.expires)
  return Number.isFinite(t) && t <= nowMs
}

export class MessageParseError extends Schema.TaggedError<MessageParseError>()("MessageParseError", {
  file: Schema.String,
  message: Schema.String
}) {}

const decodeMessage = Schema.decodeUnknownEffect(Message)

const list = (boxes: ReadonlyArray<string>) => boxes.join(", ")

/**
 * Renders a message as its on-disk form: "key: value" header lines, one blank line, then the text.
 * List fields: `to`/`cc` comma-separated, `references` space-separated; `attach` and `received` repeat the key.
 *
 *   id: 20261128T004905123Z-3f9a1c-bob
 *   from: bob
 *   to: agent-mail
 *   at: 2026-11-28T00:49:05.123Z
 *   subject: release
 *
 *   Hello.
 */
export const render = (message: Message): string => {
  const opt = (key: string, value: string | undefined) => (value === undefined ? [] : [`${key}: ${value}`])
  const header = [
    `id: ${message.id}`,
    `from: ${message.from}`,
    `to: ${list(message.to)}`,
    ...opt("cc", message.cc && message.cc.length > 0 ? list(message.cc) : undefined),
    `at: ${message.at}`,
    ...opt("subject", message.subject),
    ...opt("thread", message.thread),
    ...opt("in_reply_to", message.in_reply_to),
    ...opt("references", message.references && message.references.length > 0 ? message.references.join(" ") : undefined),
    ...opt("reply_to", message.reply_to),
    ...opt("priority", message.priority),
    ...opt("kind", message.kind),
    ...opt("receipt", message.receipt),
    ...opt("expires", message.expires),
    ...(message.attach ?? []).map((a) => `attach: ${a.sha256} ${a.size} ${a.path}`),
    ...(message.received ?? []).map((r) => `received: ${r}`),
    ...opt("read_at", message.read_at),
    ...Object.entries(message.origin ?? {}).map(([k, v]) => `origin-${k}: ${v}`)
  ]
  return `${header.join("\n")}\n\n${message.text}\n`
}

const BOM = 0xfeff
const SINGLE = new Set(["id", "from", "at", "subject", "thread", "in_reply_to", "reply_to", "priority", "kind", "receipt", "expires", "read_at"])
const splitList = (value: string) => value.split(",").map((s) => s.trim()).filter((s) => s.length > 0)

/**
 * Parses a message file. "id" defaults to the file name without ".md" and "to" to the box the file is in,
 * so files written by older tools (only "from" and "at") still parse. Unknown header keys are ignored.
 */
export const parse = Effect.fnUntraced(function*(content: string, defaults: { readonly id: string; readonly to: string }) {
  const unBom = content.charCodeAt(0) === BOM ? content.slice(1) : content
  const normalized = unBom.replace(/\r\n/g, "\n")
  const split = normalized.indexOf("\n\n")
  const headerBlock = split === -1 ? normalized.replace(/\n$/, "") : normalized.slice(0, split)
  const body = split === -1 ? "" : normalized.slice(split + 2)
  const fields: Record<string, unknown> = { id: defaults.id, to: [defaults.to] }
  const attach: Array<unknown> = []
  const received: Array<string> = []
  const origin: Record<string, string> = {}
  for (const line of headerBlock.split("\n")) {
    const colon = line.indexOf(":")
    if (colon <= 0) {
      return yield* new MessageParseError({ file: defaults.id, message: `Bad header line: ${JSON.stringify(line)}` })
    }
    const key = line.slice(0, colon).trim()
    const value = line.slice(colon + 1).trim()
    if (SINGLE.has(key)) fields[key] = value
    else if (key === "to" || key === "cc") fields[key] = splitList(value)
    else if (key === "references") fields.references = value.split(/\s+/).filter((s) => s.length > 0)
    else if (key === "received") received.push(value)
    else if (key === "attach") {
      const m = /^(\S+)\s+(\d+)\s+(.+)$/.exec(value)
      if (m) attach.push({ sha256: m[1], size: Number(m[2]), path: m[3] })
    } else if (key.startsWith("origin-") && key.length > 7) origin[key.slice(7)] = value
  }
  if (attach.length > 0) fields.attach = attach
  if (received.length > 0) fields.received = received
  if (Object.keys(origin).length > 0) fields.origin = origin
  return yield* decodeMessage({ ...fields, text: body.replace(/\n$/, "") }).pipe(
    Effect.mapError((error) => new MessageParseError({ file: defaults.id, message: error.message }))
  )
})
