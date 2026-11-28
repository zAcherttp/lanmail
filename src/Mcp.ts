import { Effect, Layer, Logger, Schema } from "effect"
import { McpProtocol, McpServer, Tool, Toolkit } from "effect/ai"
import { NodeServices, NodeStdio } from "@effect/platform-node"
import { formatMessages } from "./format.ts"
import { MailError, Mailbox } from "./Mailbox.ts"
import { BoxName, Message } from "./Message.ts"

const Messages = Schema.Array(Message)

const Send = Tool.make("send", {
  description: "Send a message to another agent's box. Your own box is the sender.",
  parameters: Schema.Struct({
    to: BoxName.annotate({ description: "The recipient box, e.g. 'bob'" }),
    text: Schema.String.annotate({ description: "The message text (markdown is fine)" }),
    thread: Schema.optional(Schema.String).annotate({ description: "Optional thread name to group related messages" })
  }),
  success: Schema.Struct({ id: Schema.String, to: Schema.String }),
  failure: MailError,
  failureMode: "return"
})

const Read = Tool.make("read", {
  description: "Return your new mail, oldest first, and file it as read. Call at the start of every turn.",
  success: Messages,
  failure: MailError,
  failureMode: "return"
})

const Peek = Tool.make("peek", {
  description: "Return your new mail without filing it.",
  success: Messages,
  failure: MailError,
  failureMode: "return"
})

const ListBoxes = Tool.make("list_boxes", {
  description: "List every box with its count of unread messages.",
  success: Schema.Array(Schema.Struct({ box: Schema.String, unread: Schema.Number })),
  failure: MailError,
  failureMode: "return"
})

const Wait = Tool.make("wait", {
  description: "Block until new mail arrives (or the timeout passes), then return it and file it as read. Returns no messages on timeout.",
  parameters: Schema.Struct({
    timeout_seconds: Schema.optional(Schema.Number).annotate({
      description: "How long to wait, in seconds (default 60, max 3600)"
    })
  }),
  success: Messages,
  failure: MailError,
  failureMode: "return"
})

export const MailToolkit = Toolkit.make(Send, Read, Peek, ListBoxes, Wait)

export const MailToolkitLayer = MailToolkit.toLayer(Effect.gen(function*() {
  const mailbox = yield* Mailbox
  return MailToolkit.of({
    send: Effect.fn("tool.send")(function*({ to, text, thread }) {
      const from = yield* mailbox.self
      const message = yield* mailbox.send({ from, to, text, thread })
      return { id: message.id, to: message.to }
    }),
    read: Effect.fn("tool.read")(function*() {
      return yield* mailbox.read(yield* mailbox.self)
    }),
    peek: Effect.fn("tool.peek")(function*() {
      return yield* mailbox.peek(yield* mailbox.self)
    }),
    list_boxes: () => mailbox.listBoxes,
    wait: Effect.fn("tool.wait")(function*({ timeout_seconds }) {
      const seconds = Math.min(Math.max(timeout_seconds ?? 60, 0), 3600)
      return yield* mailbox.wait(yield* mailbox.self, seconds * 1000)
    })
  })
}))

const asText = (messages: ReadonlyArray<Message>) => [{ type: "text" as const, text: formatMessages(messages) }]

/** The MCP server over stdio. Needs Mailbox; logs go to stderr so stdout stays pure JSON-RPC. */
export const McpLayer = (version: string) =>
  McpServer.layerStdio({
    name: "agent-mail",
    version,
    instructions: "File mailbox shared by agents. Your box comes from AGENT_MAIL_BOX. " +
      "Call read at the start of each turn; use wait to block until a reply arrives.",
    protocols: [McpProtocol.v2025_11_25, McpProtocol.v2025_06_18, McpProtocol.v2025_03_26, McpProtocol.v2024_11_05],
    registrations: McpServer.toolkit(MailToolkit, {
      content: { read: asText, peek: asText, wait: asText }
    }).pipe(Layer.provide(MailToolkitLayer))
  }).pipe(
    Layer.provide([NodeStdio.layer, NodeServices.layer]),
    Layer.provide(Layer.succeed(Logger.LogToStderr, true))
  )
