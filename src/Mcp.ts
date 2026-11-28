import { Array as Arr, Effect, Layer, Logger, Option, Schema } from "effect"
import { McpProtocol, McpSchema, McpServer, Tool, Toolkit } from "effect/ai"
import { NodeServices, NodeStdio } from "@effect/platform-node"
import { formatMessages } from "./format.ts"
import { MailError, Mailbox } from "./Mailbox.ts"
import { BoxName, Message, recipients, subjectOf } from "./Message.ts"
import { originFor } from "./Origin.ts"
import { VERSION } from "./version.ts"
import { Presence } from "./Wake.ts"

const Messages = Schema.Array(Message)
const Boxes = Schema.Union([BoxName, Schema.Array(BoxName)])
const Sent = Schema.Struct({ id: Schema.String, to: Schema.Array(Schema.String), warnings: Schema.optional(Schema.Array(Schema.String)) })

const sendFields = {
  text: Schema.String.annotate({ description: "The message text (markdown is fine)" }),
  subject: Schema.optional(Schema.String).annotate({ description: "One-line subject for wakes and listings (default: the text's first line)" }),
  thread: Schema.optional(Schema.String).annotate({ description: "Thread name to group related messages" }),
  urgent: Schema.optional(Schema.Boolean).annotate({ description: "Wake the recipient at once (halt, slot grant, stop). Use sparingly." }),
  ack: Schema.optional(Schema.Boolean).annotate({ description: "An acknowledgement or auto-reply: never wakes the recipient" }),
  receipt: Schema.optional(Schema.Boolean).annotate({ description: "Ask for a read receipt (an ack comes back when it is read)" }),
  expires: Schema.optional(Schema.String).annotate({ description: "When the message goes stale: ISO 8601 or 30s/10m/2h/1d. Read later, it is filed unread in expired/" }),
  attach: Schema.optional(Schema.Array(Schema.String)).annotate({ description: "Paths of files to reference (size and sha256 are recorded, the file is not copied)" }),
  reply_to: Schema.optional(BoxName).annotate({ description: "Box that replies should go to, if not yours" })
}

const Send = Tool.make("send", {
  description: "Send a message. Your own box is the sender. Every box in to and cc gets a copy with the same id.",
  parameters: Schema.Struct({
    to: Boxes.annotate({ description: "Recipient box, or several, e.g. 'bob' or ['lane-a','lane-b']" }),
    cc: Schema.optional(Schema.Array(BoxName)).annotate({ description: "More boxes that get the same message" }),
    ...sendFields
  }),
  success: Sent,
  failure: MailError,
  failureMode: "return",
  dependencies: [McpSchema.McpRequestContext]
})

const Reply = Tool.make("reply", {
  description: "Reply to a message in your box: goes to its reply_to (or sender), same thread, with the reference chain.",
  parameters: Schema.Struct({
    id: Schema.String.annotate({ description: "The id of the message you reply to" }),
    all: Schema.optional(Schema.Boolean).annotate({ description: "Also copy everyone the message went to" }),
    ...sendFields
  }),
  success: Sent,
  failure: MailError,
  failureMode: "return",
  dependencies: [McpSchema.McpRequestContext]
})

const Forward = Tool.make("forward", {
  description: "Relay a message from your box to other boxes, unchanged except for a 'received' line naming you.",
  parameters: Schema.Struct({ id: Schema.String, to: Boxes }),
  success: Sent,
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

const History = Tool.make("history", {
  description: "Return the last N messages you already read (default 10).",
  parameters: Schema.Struct({ last: Schema.optional(Schema.Number) }),
  success: Messages,
  failure: MailError,
  failureMode: "return"
})

const ListBoxes = Tool.make("list_boxes", {
  description: "List every box with its count of unread messages.",
  success: Schema.Array(Schema.Struct({
    box: Schema.String,
    unread: Schema.Number,
    oldestUnreadAt: Schema.optional(Schema.Number),
    expired: Schema.optional(Schema.Number)
  })),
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

export const MailToolkit = Toolkit.make(Send, Reply, Forward, Read, Peek, History, ListBoxes, Wait)

type SendArgs = {
  readonly text: string
  readonly subject?: string | undefined
  readonly thread?: string | undefined
  readonly urgent?: boolean | undefined
  readonly ack?: boolean | undefined
  readonly receipt?: boolean | undefined
  readonly expires?: string | undefined
  readonly attach?: ReadonlyArray<string> | undefined
  readonly reply_to?: string | undefined
}

export const MailToolkitLayer = MailToolkit.toLayer(Effect.gen(function*() {
  const mailbox = yield* Mailbox
  const presence = yield* Presence

  const via = Effect.gen(function*() {
    const context = yield* McpSchema.McpRequestContext
    const client = context.clientInfo ? `${context.clientInfo.name}/${context.clientInfo.version}` : "unknown-client"
    return `${client} via agent-mail-mcp/${VERSION}`
  })

  const deliver = Effect.fnUntraced(function*(from: string, to: ReadonlyArray<string>, cc: ReadonlyArray<string> | undefined, args: SendArgs, extra: { readonly in_reply_to?: string; readonly references?: ReadonlyArray<string>; readonly thread?: string } = {}) {
    const message = yield* mailbox.send({
      from, to, cc, text: args.text, subject: args.subject, thread: args.thread ?? extra.thread,
      in_reply_to: extra.in_reply_to, references: extra.references, reply_to: args.reply_to,
      priority: args.urgent ? "urgent" : undefined, kind: args.ack ? "ack" : undefined,
      receipt: args.receipt ? "read" : undefined, expires: args.expires, attach: args.attach,
      origin: originFor({ via: yield* via, boxDir: yield* mailbox.boxPath(from) })
    })
    const warnings = Arr.getSomes(yield* Effect.forEach(recipients(message), presence.unwatchedWarning))
    return { id: message.id, to: recipients(message), ...(warnings.length > 0 ? { warnings } : {}) }
  })

  return MailToolkit.of({
    send: Effect.fn("tool.send")(function*(args) {
      const to = typeof args.to === "string" ? [args.to] : args.to
      return yield* deliver(yield* mailbox.self, to, args.cc, args)
    }),
    reply: Effect.fn("tool.reply")(function*(args) {
      const me = yield* mailbox.self
      const original = yield* mailbox.find(me, args.id)
      if (Option.isNone(original)) return yield* new MailError({ message: `No message ${args.id} in box ${me}` })
      const m = original.value
      const to = [m.reply_to ?? m.from]
      const cc = args.all ? recipients(m).filter((b) => b !== me && !to.includes(b)) : undefined
      return yield* deliver(me, to, cc, { ...args, subject: args.subject ?? `Re: ${subjectOf(m)}` }, {
        in_reply_to: m.id,
        references: [...(m.references ?? []), m.id],
        ...(m.thread === undefined ? {} : { thread: m.thread })
      })
    }),
    forward: Effect.fn("tool.forward")(function*({ id, to }) {
      const me = yield* mailbox.self
      const boxes = typeof to === "string" ? [to] : to
      const relayed = yield* mailbox.forward({ box: me, id, to: boxes, by: me })
      return { id: relayed.id, to: [...boxes] }
    }),
    read: Effect.fn("tool.read")(function*() {
      return yield* mailbox.read(yield* mailbox.self)
    }),
    peek: Effect.fn("tool.peek")(function*() {
      return yield* mailbox.peek(yield* mailbox.self)
    }),
    history: Effect.fn("tool.history")(function*({ last }) {
      return yield* mailbox.history(yield* mailbox.self, last ?? 10)
    }),
    list_boxes: () => mailbox.listBoxes,
    wait: Effect.fn("tool.wait")(function*({ timeout_seconds }) {
      const seconds = Math.min(Math.max(timeout_seconds ?? 60, 0), 3600)
      return yield* mailbox.wait(yield* mailbox.self, seconds * 1000)
    })
  })
}))

const asText = (messages: ReadonlyArray<Message>) => [{ type: "text" as const, text: formatMessages(messages) }]

/** The MCP server over stdio. Needs Mailbox and Presence; logs go to stderr so stdout stays pure JSON-RPC. */
export const McpLayer = (version: string) =>
  McpServer.layerStdio({
    name: "agent-mail",
    version,
    instructions: "File mailbox shared by agents. Your box comes from AGENT_MAIL_BOX. " +
      "Call read at the start of each turn; use wait to block until a reply arrives; reply keeps threads together.",
    protocols: [McpProtocol.v2025_11_25, McpProtocol.v2025_06_18, McpProtocol.v2025_03_26, McpProtocol.v2024_11_05],
    registrations: McpServer.toolkit(MailToolkit, {
      content: { read: asText, peek: asText, wait: asText, history: asText }
    }).pipe(Layer.provide(MailToolkitLayer))
  }).pipe(
    Layer.provide([NodeStdio.layer, NodeServices.layer]),
    Layer.provide(Layer.succeed(Logger.LogToStderr, true))
  )
