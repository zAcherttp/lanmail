import { Array as Arr, Clock, Config, Console, Duration, Effect, Layer, Option, type Path, Schema, Stdio, Stream, String as Str } from "effect"
import type { Digest } from "effect/crypto"
import { Argument, Command, Flag } from "effect/cli"
import { formatMessage, formatMessages } from "./format.ts"
import { Host } from "./Host.ts"
import { MailConfig, MailError, Mailbox, type SendOptions } from "./Mailbox.ts"
import { McpLayer } from "./Mcp.ts"
import { type Message, recipients, subjectOf } from "./Message.ts"
import { HookInput, Origin } from "./Origin.ts"
import { awaitServer, serve, serverStatus, startServer, watchRemote } from "./Server.ts"
import { VERSION } from "./version.ts"
import { Presence, type WakeEvent, WakeConfig, WakeHub, type WatcherBusy, formatWake, watch as watchBox } from "./Wake.ts"

const rootFlag = Flag.String("root").pipe(
  Flag.withDescription("Mail root folder (default: AGENT_MAIL_ROOT, else .agent-mail.json, else ~/.agent-mail)"),
  Flag.optional
)
const boxFlag = Flag.String("box").pipe(
  Flag.withAlias("b"),
  Flag.withDescription("Your own box (default: AGENT_MAIL_BOX, else .agent-mail.json)"),
  Flag.optional
)
const jsonFlag = Flag.Boolean("json").pipe(Flag.withDescription("Print JSON instead of text"), Flag.withDefault(false))
const fullFlag = Flag.Boolean("full").pipe(Flag.withDescription("Show every header, not just the summary line"), Flag.withDefault(false))

const agentMail = Command.make("agent-mail").pipe(
  Command.withSharedFlags({ root: rootFlag, box: boxFlag }),
  Command.withDescription("Agent-agnostic file mailbox: CLI and MCP server")
)

/** Mailbox, WakeConfig, Presence and Origin, built from the shared flags and the environment. */
export const servicesLayer = (overrides: { readonly root: Option.Option<string>; readonly box: Option.Option<string> }) => {
  const mailbox = Mailbox.layer.pipe(Layer.provide(MailConfig.fromEnv(overrides)))
  const presence = Presence.layer.pipe(Layer.provide([mailbox, WakeConfig.fromEnv]))
  return Layer.mergeAll(mailbox, WakeConfig.fromEnv, presence, Origin.layer)
}

const withServices = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const flags = yield* agentMail
    return yield* Effect.provide(effect, servicesLayer(flags))
  })

const MessagesJson = Schema.fromJsonString(Schema.Array(Schema.Unknown))
const encodeJson = (value: unknown) => Schema.encodeSync(MessagesJson)([value]).slice(1, -1)

const printMessages = (json: boolean, full: boolean, empty = "") => (messages: ReadonlyArray<Message>) =>
  Console.log(json ? encodeJson(messages) : formatMessages(messages, empty, full))

const boxList = (value: string) => Arr.filter(Arr.map(Str.split(value, ","), Str.trim), Str.isNonEmpty)
const optionalList = (o: Option.Option<string>) => Option.getOrUndefined(Option.map(o, boxList))

const textArg = Argument.String("text").pipe(
  Argument.withDescription("Message text; several words are joined with spaces; '-' reads stdin"),
  Argument.variadic({ min: 1 })
)

/** Flags shared by send and reply. */
const messageFlags = {
  subject: Flag.String("subject").pipe(Flag.withAlias("s"), Flag.withDescription("One-line subject (default: the text's first line)"), Flag.optional),
  thread: Flag.String("thread").pipe(Flag.withAlias("t"), Flag.withDescription("Thread name"), Flag.optional),
  urgent: Flag.Boolean("urgent").pipe(Flag.withDescription("Wake the recipient at once (skips the burst wait and gap)"), Flag.withDefault(false)),
  ack: Flag.Boolean("ack").pipe(Flag.withDescription("An acknowledgement: never wakes anyone"), Flag.withDefault(false)),
  receipt: Flag.Boolean("receipt").pipe(Flag.withDescription("Ask for a read receipt (an ack comes back when read)"), Flag.withDefault(false)),
  expires: Flag.String("expires").pipe(Flag.withDescription("Goes stale at this time: ISO 8601 or 30s/10m/2h/1d"), Flag.optional),
  attach: Flag.String("attach").pipe(Flag.withDescription("Comma-separated paths to reference (size + sha256, not copied)"), Flag.optional),
  replyTo: Flag.String("reply-to").pipe(Flag.withDescription("Box replies should go to, if not yours"), Flag.optional)
}

interface MessageFlags {
  readonly subject: Option.Option<string>
  readonly thread: Option.Option<string>
  readonly urgent: boolean
  readonly ack: boolean
  readonly receipt: boolean
  readonly expires: Option.Option<string>
  readonly attach: Option.Option<string>
  readonly replyTo: Option.Option<string>
}

/** All of stdin as text (for `send ... -`). */
const readStdin = Effect.gen(function*() {
  const stdio = yield* Stdio.Stdio
  return yield* stdio.stdin.pipe(Stream.decodeText(), Stream.mkString)
}).pipe(Effect.mapError((e) => new MailError({ message: `Cannot read stdin: ${String(e)}` })))

const readText = (text: ReadonlyArray<string>) =>
  text.length === 1 && text[0] === "-" ? Effect.map(readStdin, Str.replace(/\r?\n$/, "")) : Effect.succeed(Arr.join(text, " "))

/** Sends, prints the receipt line, and warns on stderr about recipients nobody watches. */
const sendAndReport = (base: Pick<SendOptions, "from" | "to" | "cc" | "in_reply_to" | "references">, flags: MessageFlags, text: ReadonlyArray<string>, defaults: { readonly subject?: string; readonly thread?: string } = {}) =>
  Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const presence = yield* Presence
    const origin = yield* Origin
    const harness = yield* origin.cliHarness
    const via = `${Option.match(harness, { onNone: () => "", onSome: (h) => `${h} ` })}via agent-mail-cli/${VERSION}`
    const message = yield* mailbox.send({
      ...base,
      text: yield* readText(text),
      subject: Option.getOrUndefined(flags.subject) ?? defaults.subject,
      thread: Option.getOrUndefined(flags.thread) ?? defaults.thread,
      reply_to: Option.getOrUndefined(flags.replyTo),
      priority: flags.urgent ? "urgent" : undefined,
      kind: flags.ack ? "ack" : undefined,
      receipt: flags.receipt ? "read" : undefined,
      expires: Option.getOrUndefined(flags.expires),
      attach: optionalList(flags.attach),
      origin: yield* origin.trace({ via, boxDir: yield* mailbox.boxPath(base.from) })
    })
    yield* Console.log(`mail: sent to ${Arr.join(recipients(message), ", ")} (${message.id})`)
    yield* Effect.forEach(recipients(message), (box) =>
      presence.unwatchedWarning(box).pipe(
        Effect.flatMap(Option.match({ onNone: () => Effect.void, onSome: (w) => Console.error(`warning: ${w}`) }))
      ), { discard: true })
  })

const send = Command.make("send", {
  to: Argument.String("to").pipe(Argument.withDescription("Recipient box, or several separated by commas")),
  text: textArg,
  cc: Flag.String("cc").pipe(Flag.withDescription("More boxes that get the same message, separated by commas"), Flag.optional),
  from: Flag.String("from").pipe(Flag.withDescription("Sender box (default: your own box)"), Flag.optional),
  ...messageFlags
}, (args) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const from = Option.isSome(args.from) ? args.from.value : yield* mailbox.self
    yield* sendAndReport({ from, to: boxList(args.to), cc: optionalList(args.cc) }, args, args.text)
  }))).pipe(
  Command.withDescription("Send a message"),
  Command.withExamples([
    { command: "agent-mail --box lane-a send bob 'build #12 is up'", description: "Mail bob" },
    { command: "agent-mail send lane-a,lane-b 'rules changed' --cc bob --subject 'new rule'", description: "Mail several boxes at once" }
  ])
)

/** A message in your own box, or a MailError. */
const findOwn = (id: string) =>
  Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const me = yield* mailbox.self
    const found = yield* mailbox.find(me, id)
    if (Option.isNone(found)) return yield* new MailError({ message: `No message ${id} in box ${me}` })
    return { me, message: found.value }
  })

const reply = Command.make("reply", {
  id: Argument.String("id").pipe(Argument.withDescription("The id of the message you reply to")),
  text: textArg,
  all: Flag.Boolean("all").pipe(Flag.withDescription("Also copy everyone the message went to"), Flag.withDefault(false)),
  ...messageFlags
}, (args) =>
  withServices(Effect.gen(function*() {
    const { me, message: m } = yield* findOwn(args.id)
    const to = [m.reply_to ?? m.from]
    const cc = args.all ? Arr.filter(recipients(m), (b) => b !== me && !Arr.contains(to, b)) : undefined
    yield* sendAndReport(
      { from: me, to, cc, in_reply_to: m.id, references: [...(m.references ?? []), m.id] },
      args,
      args.text,
      { subject: `Re: ${subjectOf(m)}`, ...(m.thread === undefined ? {} : { thread: m.thread }) }
    )
  }))).pipe(Command.withDescription("Reply to a message: to its reply_to (or sender), same thread, with the reference chain"))

const forward = Command.make("forward", {
  id: Argument.String("id").pipe(Argument.withDescription("The id of the message to relay")),
  to: Argument.String("to").pipe(Argument.withDescription("Box, or several separated by commas"))
}, ({ id, to }) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const me = yield* mailbox.self
    const boxes = boxList(to)
    const relayed = yield* mailbox.forward({ box: me, id, to: boxes, by: me })
    yield* Console.log(`mail: forwarded ${relayed.id} to ${Arr.join(boxes, ", ")}`)
  }))).pipe(Command.withDescription("Relay a message to other boxes, adding a 'received' line"))

const show = Command.make("show", {
  id: Argument.String("id").pipe(Argument.withDescription("The id of a message in your box (unread, read or expired)")),
  json: jsonFlag
}, ({ id, json }) =>
  withServices(Effect.gen(function*() {
    const { message } = yield* findOwn(id)
    yield* Console.log(json ? encodeJson(message) : formatMessage(message, true))
  }))).pipe(Command.withDescription("Show one message with every header"))

const read = Command.make("read", { json: jsonFlag, full: fullFlag }, ({ json, full }) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    yield* mailbox.read(yield* mailbox.self).pipe(Effect.flatMap(printMessages(json, full)))
  }))).pipe(Command.withDescription("Print new mail and file it under read/"))

const peek = Command.make("peek", { json: jsonFlag, full: fullFlag }, ({ json, full }) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    yield* mailbox.peek(yield* mailbox.self).pipe(Effect.flatMap(printMessages(json, full)))
  }))).pipe(Command.withDescription("Print new mail without filing it"))

const ls = Command.make("ls", {}, () =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const messages = yield* mailbox.peek(yield* mailbox.self)
    yield* Console.log(Arr.join(Arr.map(messages, (m) =>
      `${m.id}\t${m.from}\t${m.priority === "urgent" ? "[urgent] " : ""}${subjectOf(m)}`), "\n"))
  }))).pipe(Command.withDescription("One line per unread message: id, sender, subject"))

const history = Command.make("history", {
  last: Flag.Int("last").pipe(Flag.withAlias("n"), Flag.withDescription("How many filed messages (default 10)"), Flag.withDefault(10)),
  json: jsonFlag,
  full: fullFlag
}, ({ last, json, full }) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    yield* mailbox.history(yield* mailbox.self, last).pipe(Effect.flatMap(printMessages(json, full)))
  }))).pipe(Command.withDescription("Print the last N filed (already read) messages, e.g. after a lost wake"))

const age = (ms: number) =>
  ms < 60_000 ? `${Math.round(ms / 1000)}s` : ms < 3_600_000 ? `${Math.round(ms / 60_000)}m` : `${Math.round(ms / 3_600_000)}h`

const boxes = Command.make("boxes", { json: jsonFlag }, ({ json }) =>
  withServices(Effect.gen(function*() {
    const list = yield* (yield* Mailbox).listBoxes
    const now = yield* Clock.currentTimeMillis
    yield* Console.log(json ? encodeJson(list) : Arr.join(Arr.map(list, (b) =>
      Arr.join([
        b.box,
        String(b.unread),
        ...(b.oldestUnreadAt === undefined ? [] : [`oldest ${age(now - b.oldestUnreadAt)}`]),
        ...(b.expired === undefined ? [] : [`${b.expired} expired`])
      ], "\t")
    ), "\n"))
  }))).pipe(Command.withDescription("List boxes with unread counts, the oldest unread's age and expired counts"), Command.withAlias("list-boxes"))

const wait = Command.make("wait", {
  timeout: Flag.Int("timeout").pipe(Flag.withDescription("Seconds to wait (default 60)"), Flag.withDefault(60)),
  json: jsonFlag,
  full: fullFlag
}, ({ timeout, json, full }) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const messages = yield* mailbox.wait(yield* mailbox.self, Duration.seconds(Math.max(timeout, 0)))
    yield* printMessages(json, full)(messages)
    if (!Arr.isReadonlyArrayNonEmpty(messages)) yield* (yield* Host).setExitCode(2)
  }))).pipe(Command.withDescription("Block until mail arrives, print it and file it; exit 2 on timeout"))

const tail = Command.make("tail", {
  keep: Flag.Boolean("keep").pipe(Flag.withDescription("Leave mail unread (print each message once)"), Flag.withDefault(false)),
  json: Flag.Boolean("json").pipe(Flag.withDescription("One JSON object per line"), Flag.withDefault(false)),
  full: fullFlag
}, ({ keep, json, full }) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    yield* mailbox.tail(yield* mailbox.self, { keep }).pipe(
      Stream.runForEach((m) => Console.log(json ? encodeJson(m) : formatMessage(m, full)))
    )
  }))).pipe(Command.withDescription("Stream every new message as it arrives, no wake rules; files it unless --keep"))

const watch = Command.make("watch", {
  json: Flag.Boolean("json").pipe(Flag.withDescription("One JSON object per wake, on one line"), Flag.withDefault(false)),
  full: fullFlag,
  direct: Flag.Boolean("direct").pipe(Flag.withDescription("Watch this box in this process, without the shared server"), Flag.withDefault(false))
}, ({ json, full, direct }) =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const box = yield* mailbox.self
    const root = mailbox.config.root
    const print = (event: WakeEvent) => Console.log(json ? encodeJson(event) : formatWake(event, (m) => formatMessage(m, full)))
    const directWatch = watchBox(box).pipe(Stream.runForEach(print))
    // No named root: the project hasn't opted in, so nothing runs in the background.
    if (direct || mailbox.config.rootSource === "default") return yield* directWatch
    const startMs = yield* Config.withDefault(Config.Int("AGENT_MAIL_SERVER_START_MS"), 5000).pipe(Effect.orElseSucceed(() => 5000))
    /** Subscribe; start the server when there is none; restart it when it dies; give up after 4 failures. */
    const viaServer = (failures: number): Effect.Effect<void, MailError | WatcherBusy, Host | Path.Path | Digest.Digest> =>
      failures > 3
        ? Effect.void
        : watchRemote(root, box, print).pipe(
          Effect.flatMap((outcome) =>
            outcome === "unavailable"
              ? startServer(root).pipe(
                Effect.andThen(awaitServer(root, Duration.millis(startMs))),
                Effect.flatMap((up) => viaServer(up ? failures : failures + 1))
              )
              : Console.error(`agent-mail: the server for ${root} went away; restarting it`).pipe(
                Effect.andThen(viaServer(failures + 1))
              )
          )
        )
    yield* viaServer(0)
    yield* Console.error(`agent-mail: no server for ${root}; watching ${box} directly`)
    yield* directWatch
  }))).pipe(Command.withDescription(
    "Wake watcher: one wake per burst of mail, by the wake rules. Subscribes to the shared server for the root (starting it if needed) and falls back to watching directly"
  ))

const serveCommand = Command.make("serve", {
  idle: Flag.Int("idle-seconds").pipe(
    Flag.withDescription("Exit after this long with no subscribers (default: AGENT_MAIL_SERVER_IDLE_MS or 300 s)"),
    Flag.optional
  )
}, ({ idle }) =>
  withServices(Effect.gen(function*() {
    const envIdle = yield* Config.withDefault(Config.Int("AGENT_MAIL_SERVER_IDLE_MS"), 300_000).pipe(Effect.orElseSucceed(() => 300_000))
    const idleMs = Option.match(idle, { onNone: () => envIdle, onSome: (s) => s * 1000 })
    const outcome = yield* Effect.scoped(serve({ idleMs })).pipe(Effect.provide(WakeHub.layer))
    if (outcome === "already-running") yield* Console.error("agent-mail: a server already runs for this root")
  }))).pipe(Command.withDescription("Run the shared wake server for the root (watch starts it on its own)"))

const serverStatusCommand = Command.make("status", {}, () =>
  withServices(Effect.gen(function*() {
    const status = yield* serverStatus((yield* Mailbox).config.root)
    yield* Console.log(Option.match(status, { onNone: () => "no server running", onSome: encodeJson }))
  }))).pipe(Command.withDescription("Show the wake server for the root, if one runs"))

const serverCommand = Command.make("server").pipe(
  Command.withDescription("The shared wake server"),
  Command.withSubcommands([serverStatusCommand])
)

const mcp = Command.make("mcp", {}, () =>
  Effect.gen(function*() {
    const flags = yield* agentMail
    return yield* Layer.launch(McpLayer(VERSION).pipe(Layer.provide(servicesLayer(flags))))
  })).pipe(Command.withDescription("Run the MCP server on stdio"))

const HookJson = Schema.fromJsonString(HookInput)
const decodeHook = Schema.decodeUnknownOption(HookJson)

/** The JSON Claude Code passes a hook on stdin, if any. Never blocks when run by hand from a terminal. */
const hookInput = Effect.gen(function*() {
  const stdio = yield* Stdio.Stdio
  if (yield* stdio.stdinIsTerminal) return {}
  const text = yield* readStdin.pipe(Effect.orElseSucceed(() => ""))
  return Option.getOrElse(decodeHook(Str.trim(text)), (): HookInput => ({}))
})

const hookPrompt = Command.make("prompt", {}, () =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const box = yield* mailbox.self
    const input = yield* hookInput
    yield* (yield* Presence).setState(box, "busy")
    yield* (yield* Origin).recordSession(yield* mailbox.boxPath(box), input)
  }))).pipe(Command.withDescription(
    "Claude Code UserPromptSubmit hook: mark the session busy (the watcher holds its wakes) and record its session for origin headers"
  ))

const StopDecision = Schema.fromJsonString(Schema.Struct({ decision: Schema.Literal("block"), reason: Schema.String }))
const encodeDecision = Schema.encodeSync(StopDecision)

const hookStop = Command.make("stop", {}, () =>
  withServices(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const presence = yield* Presence
    const settings = yield* WakeConfig
    const box = yield* mailbox.self
    const input = yield* hookInput
    const blocks = input.stop_hook_active === true ? yield* presence.stopBlocks(box) : 0
    const block = (messages: ReadonlyArray<Message>) =>
      Effect.gen(function*() {
        yield* presence.setStopBlocks(box, blocks + 1)
        yield* presence.setState(box, "busy")
        const reason = `New agent-mail for ${box} (now filed as read). Handle it before you stop:\n\n${formatMessages(messages)}`
        yield* Console.log(encodeDecision({ decision: "block", reason }))
      })
    if (blocks >= settings.stopBlocks) {
      // Mail keeps arriving: let the session stop and leave the rest to the watcher.
      yield* presence.setStopBlocks(box, 0)
      yield* presence.setState(box, "idle")
      return
    }
    const messages = yield* mailbox.read(box)
    if (Arr.isReadonlyArrayNonEmpty(messages)) return yield* block(messages)
    yield* presence.setStopBlocks(box, 0)
    yield* presence.setState(box, "idle")
    // Mail that landed while we were marking idle would otherwise wait for the next wake.
    const late = yield* mailbox.read(box)
    if (Arr.isReadonlyArrayNonEmpty(late)) yield* block(late)
  }))).pipe(Command.withDescription(
    "Claude Code Stop hook: hand over new mail by blocking the stop (at most AGENT_MAIL_STOP_BLOCKS times in a row), else mark the session idle"
  ))

const hook = Command.make("hook").pipe(
  Command.withDescription("Agent hook adapters"),
  Command.withSubcommands([hookPrompt, hookStop])
)

export const cli = agentMail.pipe(
  Command.withSubcommands([send, reply, forward, show, read, peek, ls, history, boxes, wait, tail, watch, serveCommand, serverCommand, mcp, hook]),
  Command.run({ version: VERSION })
)
