import { Array as Arr } from "effect"
import { type Message, recipients, render, subjectOf } from "./Message.ts"

/**
 * The clean view agents see by default: one summary line (id, sender, subject, and only the flags that matter), then
 * the text. Full headers (origin, references, read_at...) only with `full` (read --full, show, the MCP show tool).
 */
export const summaryLine = (m: Message): string =>
  Arr.join([
    `=== ${m.id}`,
    `from ${m.from}`,
    ...(m.lan_verified === undefined ? [] : ["[remote]"]),
    ...(Arr.isReadonlyArrayNonEmpty(m.cc ?? []) || m.to.length > 1 ? [`to ${Arr.join(recipients(m), ", ")}`] : []),
    subjectOf(m),
    ...(m.priority === "urgent" ? ["[urgent]"] : []),
    ...(m.kind === "ack" ? ["[ack]"] : []),
    ...(m.thread === undefined ? [] : [`[thread ${m.thread}]`]),
    ...(m.in_reply_to === undefined ? [] : [`[reply to ${m.in_reply_to}]`]),
    ...(m.reply_to === undefined ? [] : [`[replies to ${m.reply_to}]`]),
    ...(m.receipt === "read" ? ["[receipt]"] : []),
    ...(m.expires === undefined ? [] : [`[expires ${m.expires}]`]),
    ...Arr.map(m.attach ?? [], (a) => `[attach ${a.path}]`)
  ], " · ")

export const formatMessage = (m: Message, full = false): string =>
  full ? `=== ${m.id}\n${render(m)}` : `${summaryLine(m)}\n${m.text}\n`

/** Text for a batch of messages, oldest first. */
export const formatMessages = (messages: ReadonlyArray<Message>, empty = "No new mail.", full = false): string =>
  Arr.isReadonlyArrayNonEmpty(messages) ? Arr.join(Arr.map(messages, (m) => formatMessage(m, full)), "\n") : empty
