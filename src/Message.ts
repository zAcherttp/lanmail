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

export class Message extends Schema.Class<Message>("agent-mail/Message")({
  id: Schema.String,
  from: BoxName,
  to: BoxName,
  at: HeaderValue,
  thread: Schema.optional(HeaderValue),
  text: Schema.String
}) {}

export class MessageParseError extends Schema.TaggedError<MessageParseError>()("MessageParseError", {
  file: Schema.String,
  message: Schema.String
}) {}

const decodeMessage = Schema.decodeUnknownEffect(Message)

/**
 * Renders a message as its on-disk form: "key: value" header lines, one blank line, then the text.
 *
 *   id: 20261128T004905123Z-3f9a1c-bob
 *   from: bob
 *   to: agent-mail
 *   at: 2026-11-28T00:49:05.123Z
 *   thread: release
 *
 *   Hello.
 */
export const render = (message: Message): string => {
  const header = [
    `id: ${message.id}`,
    `from: ${message.from}`,
    `to: ${message.to}`,
    `at: ${message.at}`,
    ...(message.thread === undefined ? [] : [`thread: ${message.thread}`])
  ]
  return `${header.join("\n")}\n\n${message.text}\n`
}

const BOM = 0xfeff

/**
 * Parses a message file. "id" defaults to the file name without ".md" and "to" to the box the file is in,
 * so files written by older tools (only "from" and "at") still parse.
 */
export const parse = Effect.fnUntraced(function*(content: string, defaults: { readonly id: string; readonly to: string }) {
  const unBom = content.charCodeAt(0) === BOM ? content.slice(1) : content
  const normalized = unBom.replace(/\r\n/g, "\n")
  const split = normalized.indexOf("\n\n")
  const headerBlock = split === -1 ? normalized.replace(/\n$/, "") : normalized.slice(0, split)
  const body = split === -1 ? "" : normalized.slice(split + 2)
  const fields: Record<string, string> = { id: defaults.id, to: defaults.to }
  for (const line of headerBlock.split("\n")) {
    const colon = line.indexOf(":")
    if (colon <= 0) {
      return yield* new MessageParseError({ file: defaults.id, message: `Bad header line: ${JSON.stringify(line)}` })
    }
    fields[line.slice(0, colon).trim()] = line.slice(colon + 1).trim()
  }
  return yield* decodeMessage({ ...fields, text: body.replace(/\n$/, "") }).pipe(
    Effect.mapError((error) => new MessageParseError({ file: defaults.id, message: error.message }))
  )
})
