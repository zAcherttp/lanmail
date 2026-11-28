import { readFileSync } from "node:fs"
import { Console, Effect, Layer, Option, Stream } from "effect"
import { Argument, Command, Flag } from "effect/cli"
import { formatMessages } from "./format.ts"
import { MailConfig, MailError, Mailbox } from "./Mailbox.ts"
import { McpLayer } from "./Mcp.ts"
import { render } from "./Message.ts"
import { VERSION } from "./version.ts"

const rootFlag = Flag.String("root").pipe(
  Flag.withDescription("Mail root folder (default: AGENT_MAIL_ROOT, else ~/.agent-mail)"),
  Flag.optional
)
const boxFlag = Flag.String("box").pipe(
  Flag.withAlias("b"),
  Flag.withDescription("Your own box (default: AGENT_MAIL_BOX)"),
  Flag.optional
)
const jsonFlag = Flag.Boolean("json").pipe(Flag.withDescription("Print JSON instead of text"), Flag.withDefault(false))

const agentMail = Command.make("agent-mail").pipe(
  Command.withSharedFlags({ root: rootFlag, box: boxFlag }),
  Command.withDescription("Agent-agnostic file mailbox: CLI and MCP server")
)

/** Runs an effect with the Mailbox built from the shared flags and the environment. */
const withMailbox = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const flags = yield* agentMail
    const layer = Mailbox.layer.pipe(Layer.provide(MailConfig.fromEnv({ root: flags.root, box: flags.box })))
    return yield* Effect.provide(effect, layer)
  })

const printMessages = (json: boolean, empty?: string) => (messages: ReadonlyArray<import("./Message.ts").Message>) =>
  Console.log(json ? JSON.stringify(messages, null, 2) : formatMessages(messages, empty))

const send = Command.make("send", {
  to: Argument.String("to").pipe(Argument.withDescription("Recipient box")),
  text: Argument.String("text").pipe(
    Argument.withDescription("Message text; several words are joined with spaces; '-' reads stdin"),
    Argument.variadic({ min: 1 })
  ),
  thread: Flag.String("thread").pipe(Flag.withAlias("t"), Flag.withDescription("Thread name"), Flag.optional),
  from: Flag.String("from").pipe(Flag.withDescription("Sender box (default: your own box)"), Flag.optional)
}, ({ to, text, thread, from }) =>
  withMailbox(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const sender = Option.isSome(from) ? from.value : yield* mailbox.self
    const body = text.length === 1 && text[0] === "-"
      ? yield* Effect.try({ try: () => readFileSync(0, "utf8").replace(/\r?\n$/, ""), catch: (e) => new MailError({ message: `Cannot read stdin: ${String(e)}` }) })
      : text.join(" ")
    const message = yield* mailbox.send({ from: sender, to, text: body, thread: Option.getOrUndefined(thread) })
    yield* Console.log(`mail: sent to ${message.to} (${message.id})`)
  }))).pipe(
  Command.withDescription("Send a message"),
  Command.withExamples([{ command: "agent-mail --box lane-a send bob 'build #12 is up'", description: "Mail bob" }])
)

const read = Command.make("read", { json: jsonFlag }, ({ json }) =>
  withMailbox(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    yield* mailbox.read(yield* mailbox.self).pipe(Effect.flatMap(printMessages(json, "")))
  }))).pipe(Command.withDescription("Print new mail and file it under read/"))

const peek = Command.make("peek", { json: jsonFlag }, ({ json }) =>
  withMailbox(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    yield* mailbox.peek(yield* mailbox.self).pipe(Effect.flatMap(printMessages(json, "")))
  }))).pipe(Command.withDescription("Print new mail without filing it"))

const boxes = Command.make("boxes", { json: jsonFlag }, ({ json }) =>
  withMailbox(Effect.gen(function*() {
    const list = yield* (yield* Mailbox).listBoxes
    yield* Console.log(json ? JSON.stringify(list, null, 2) : list.map((b) => `${b.box}\t${b.unread}`).join("\n"))
  }))).pipe(Command.withDescription("List boxes with unread counts"), Command.withAlias("list-boxes"))

const wait = Command.make("wait", {
  timeout: Flag.Int("timeout").pipe(Flag.withDescription("Seconds to wait (default 60)"), Flag.withDefault(60)),
  json: jsonFlag
}, ({ timeout, json }) =>
  withMailbox(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const messages = yield* mailbox.wait(yield* mailbox.self, Math.max(timeout, 0) * 1000)
    yield* printMessages(json, "")(messages)
    if (messages.length === 0) yield* Effect.sync(() => { process.exitCode = 2 })
  }))).pipe(Command.withDescription("Block until mail arrives, print it and file it; exit 2 on timeout"))

const tail = Command.make("tail", {
  keep: Flag.Boolean("keep").pipe(Flag.withDescription("Leave mail unread (print each message once)"), Flag.withDefault(false)),
  json: Flag.Boolean("json").pipe(Flag.withDescription("One JSON object per line"), Flag.withDefault(false))
}, ({ keep, json }) =>
  withMailbox(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    yield* mailbox.tail(yield* mailbox.self, { keep }).pipe(
      Stream.runForEach((m) => Console.log(json ? JSON.stringify(m) : `=== ${m.id}\n${render(m)}`))
    )
  }))).pipe(Command.withDescription("Stream new mail as it arrives (for a watcher); files it unless --keep"))

const mcp = Command.make("mcp", {}, () =>
  Effect.gen(function*() {
    const flags = yield* agentMail
    const config = MailConfig.fromEnv({ root: flags.root, box: flags.box })
    yield* Layer.launch(McpLayer(VERSION).pipe(Layer.provide(Mailbox.layer), Layer.provide(config)))
  })).pipe(Command.withDescription("Run the MCP server on stdio"))

const hookStop = Command.make("stop", {}, () =>
  withMailbox(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const box = yield* mailbox.self
    const messages = yield* mailbox.read(box)
    if (messages.length === 0) return
    const reason = `New agent-mail for ${box} (now filed as read). Handle it before you stop:\n\n${formatMessages(messages)}`
    yield* Console.log(JSON.stringify({ decision: "block", reason }))
  }))).pipe(Command.withDescription("Claude Code Stop hook: block the stop and hand over new mail, if any"))

const hook = Command.make("hook").pipe(
  Command.withDescription("Agent hook adapters"),
  Command.withSubcommands([hookStop])
)

export const cli = agentMail.pipe(
  Command.withSubcommands([send, read, peek, boxes, wait, tail, mcp, hook]),
  Command.run({ version: VERSION })
)
