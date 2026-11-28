import type { Message } from "./Message.ts"
import { render } from "./Message.ts"

/** Human/LLM-readable text for a batch of messages: each message file, separated by "=== <id>" lines. */
export const formatMessages = (messages: ReadonlyArray<Message>, empty = "No new mail."): string =>
  messages.length === 0 ? empty : messages.map((m) => `=== ${m.id}\n${render(m)}`).join("\n")
