import { Array as Arr, Clock, Config, Console, Duration, Effect, Layer, Option, type Path, Schema, Stdio, Stream, String as Str, Terminal } from "effect"
import type { Digest } from "effect/crypto"
import { Argument, Command, Flag } from "effect/cli"
import { formatMessage, formatMessages } from "./format.ts"
import { Host } from "./Host.ts"
import { MailConfig, MailError, Mailbox, type SendOptions } from "./Mailbox.ts"
import { McpLayer } from "./Mcp.ts"
import { isRemote, type Message, nodeKey, recipients, subjectOf } from "./Message.ts"
import { Identity, showFingerprint } from "./lan/Crypto.ts"
import { layerHttpTransport } from "./lan/Http.ts"
import { LanNode } from "./lan/Node.ts"
import { findPeer, type LanConfigFile, LanStore, type Peer, resolveTarget, type StaticPeer } from "./lan/Store.ts"
import { Discovery, LanNet } from "./lan/Discovery.ts"
import { LanTransport } from "./lan/Transport.ts"
import { DEFAULT_PORT } from "./lan/Wire.ts"
import { layerLanNet, serverLayer } from "./platform/NodeLan.ts"
import { HookInput, Origin } from "./Origin.ts"
import { awaitServer, serve, serverStatus, startServer, watchRemote } from "./Server.ts"
import { VERSION } from "./version.ts"
import { Presence, type WakeEvent, WakeConfig, WakeHub, type WatcherBusy, formatWake, watch as watchBox } from "./Wake.ts"

const rootFlag = Flag.String("root").pipe(
  Flag.withDescription("Mail root folder (default: LANMAIL_ROOT, else .lanmail.json, else ~/.lanmail)"),
  Flag.optional
)
const boxFlag = Flag.String("box").pipe(
  Flag.withAlias("b"),
  Flag.withDescription("Your own box (default: LANMAIL_BOX, else .lanmail.json)"),
  Flag.optional
)
const jsonFlag = Flag.Boolean("json").pipe(Flag.withDescription("Print JSON instead of text"), Flag.withDefault(false))
const fullFlag = Flag.Boolean("full").pipe(Flag.withDescription("Show every header, not just the summary line"), Flag.withDefault(false))

const agentMail = Command.make("lanmail").pipe(
  Command.withSharedFlags({ root: rootFlag, box: boxFlag }),
  Command.withDescription("Agent-agnostic file mailbox: CLI and MCP server")
)

/** Mailbox, WakeConfig, Presence and Origin, built from the shared flags and the environment. */
export const servicesLayer = (overrides: { readonly root: Option.Option<string>; readonly box: Option.Option<string> }) => {
  const mailbox = Mailbox.layer.pipe(Layer.provideMerge(MailConfig.fromEnv(overrides)))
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

/** For box@node recipients: make sure the node runs (it drains the outbox), and warn about unknown nodes. */
const remoteNotice = (addresses: ReadonlyArray<string>) =>
  Effect.gen(function*() {
    const nodes = Arr.dedupe(Arr.getSomes(Arr.map(addresses, nodeKey)))
    if (!Arr.isReadonlyArrayNonEmpty(nodes)) return
    const mailbox = yield* Mailbox
    const store = yield* Effect.provide(Effect.service(LanStore), LanStore.layer)
    const config = yield* store.config.pipe(Effect.orElseSucceed(() => Option.none<LanConfigFile>()))
    if (!Option.exists(config, (c) => c.enabled)) {
      return yield* Console.error("warning: LAN is off (lanmail lan enable); the mail waits in the outbox")
    }
    const peers = yield* store.peers.pipe(Effect.orElseSucceed((): ReadonlyArray<Peer> => []))
    yield* Effect.forEach(nodes, (node) =>
      Effect.flatMap(Effect.option(findPeer(peers, node)), Option.match({
        onSome: () => Effect.void,
        onNone: () => Console.error(`warning: not paired with "${node}" (lanmail lan pair <its address>); the mail waits in the outbox`)
      })), { discard: true })
    yield* startServer(mailbox.config.root)
  }).pipe(Effect.ignore)

/** Sends, prints the receipt line, and warns on stderr about recipients nobody watches. */
const sendAndReport = (base: Pick<SendOptions, "from" | "to" | "cc" | "in_reply_to" | "references">, flags: MessageFlags, text: ReadonlyArray<string>, defaults: { readonly subject?: string; readonly thread?: string } = {}) =>
  Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const presence = yield* Presence
    const origin = yield* Origin
    const harness = yield* origin.cliHarness
    const via = `${Option.match(harness, { onNone: () => "", onSome: (h) => `${h} ` })}via lanmail-cli/${VERSION}`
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
    yield* Effect.forEach(Arr.filter(recipients(message), (a) => !isRemote(a)), (box) =>
      presence.unwatchedWarning(box).pipe(
        Effect.flatMap(Option.match({ onNone: () => Effect.void, onSome: (w) => Console.error(`warning: ${w}`) }))
      ), { discard: true })
    yield* remoteNotice(recipients(message))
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
    { command: "lanmail --box lane-a send bob 'build #12 is up'", description: "Mail bob" },
    { command: "lanmail send lane-a,lane-b 'rules changed' --cc bob --subject 'new rule'", description: "Mail several boxes at once" }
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
    const startMs = yield* Config.withDefault(Config.Int("LANMAIL_SERVER_START_MS"), 5000).pipe(Effect.orElseSucceed(() => 5000))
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
              : Console.error(`lanmail: the server for ${root} went away; restarting it`).pipe(
                Effect.andThen(viaServer(failures + 1))
              )
          )
        )
    yield* viaServer(0)
    yield* Console.error(`lanmail: no server for ${root}; watching ${box} directly`)
    yield* directWatch
  }))).pipe(Command.withDescription(
    "Wake watcher: one wake per burst of mail, by the wake rules. Subscribes to the shared server for the root (starting it if needed) and falls back to watching directly"
  ))

const serveCommand = Command.make("serve", {
  idle: Flag.Int("idle-seconds").pipe(
    Flag.withDescription("Exit after this long with no subscribers (default: LANMAIL_SERVER_IDLE_MS or 300 s)"),
    Flag.optional
  )
}, ({ idle }) =>
  withServices(Effect.gen(function*() {
    const envIdle = yield* Config.withDefault(Config.Int("LANMAIL_SERVER_IDLE_MS"), 300_000).pipe(Effect.orElseSucceed(() => 300_000))
    const idleMs = Option.match(idle, { onNone: () => envIdle, onSome: (s) => s * 1000 })
    const root = (yield* Mailbox).config.root
    const lanConfig = yield* Effect.flatMap(Effect.service(LanStore), (s) => s.config).pipe(
      Effect.provide(LanStore.layer),
      Effect.orElseSucceed(() => Option.none<LanConfigFile>())
    )
    const lanOn = Option.filter(lanConfig, (c) => c.enabled)
    // With LAN on, this server is also the node: it stays up (no idle exit) to receive mail and drain the outbox.
    const wake = Effect.scoped(serve({ idleMs: Option.isSome(lanOn) ? Number.POSITIVE_INFINITY : idleMs })).pipe(Effect.provide(WakeHub.layer))
    const node = Option.match(lanOn, {
      onNone: () => Effect.never,
      onSome: (c) =>
        Effect.flatMap(Effect.service(LanNode), (n) =>
          Effect.flatMap(Effect.service(Discovery), (d) =>
            Effect.all([
              Layer.launch(serverLayer(c.port)),
              n.runOutbox,
              // Discovery failing (no multicast here) leaves pairing by address and delivery working.
              Effect.scoped(d.run).pipe(Effect.catch((e) => Effect.logWarning(`lanmail: discovery off: ${e.message}`)), Effect.andThen(Effect.never))
            ], { concurrency: "unbounded", discard: true }))
        ).pipe(Effect.provide(Discovery.layer.pipe(Layer.provideMerge(lanLayer(root)))))
    })
    const outcome = yield* Effect.raceFirst(wake, node)
    if (outcome === "already-running") yield* Console.error("lanmail: a server already runs for this root")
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


// ---------------------------------------------------------------------------
// lan: networking between machines (off by default)
// ---------------------------------------------------------------------------

/** The LAN node for a root, as the CLI uses it (pairing, status). The node's server runs inside `serve`. */
export const lanLayer = (root: string) => lanLayerWith(root).pipe(Layer.provideMerge(layerLanNet))
const lanLayerWith = (root: string) =>
  LanNode.layer.pipe(Layer.provideMerge(Layer.mergeAll(LanStore.layer, Identity.layer(root), layerHttpTransport)))

const withLan = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  withServices(Effect.gen(function*() {
    const root = (yield* Mailbox).config.root
    return yield* Effect.provide(effect, lanLayer(root))
  }))

/** "mac", "mac:53320", "192.168.1.20", "[fe80::1]:53320", or a paired node's alias. */
const endpointOf = (target: string) =>
  Effect.gen(function*() {
    const store = yield* LanStore
    return yield* resolveTarget(yield* store.peers, yield* store.nearby, target, DEFAULT_PORT)
  })

const sanitizeAlias = (name: string) =>
  Str.toLowerCase(name).replace(/[^a-z0-9._-]+/g, "-").replace(/^[^a-z0-9]+/, "").slice(0, 64) || "node"

const lanEnable = Command.make("enable", {
  alias: Flag.String("alias").pipe(Flag.withDescription("This machine's name on the LAN (default: its hostname)"), Flag.optional),
  port: Flag.Int("port").pipe(Flag.withDescription("UDP + TCP port (default 53320)"), Flag.withDefault(DEFAULT_PORT))
}, ({ alias, port }) =>
  withLan(Effect.gen(function*() {
    const host = yield* Host
    const store = yield* LanStore
    const identity = yield* Identity
    const name = Option.getOrElse(alias, () => sanitizeAlias(host.hostname))
    yield* store.setConfig({ enabled: true, alias: name, port })
    const root = (yield* Mailbox).config.root
    yield* startServer(root)
    yield* Console.log(`LAN on: this machine is "${name}", fingerprint ${showFingerprint(identity.fingerprint)}, port ${port}.`)
    yield* Console.log(`Pair with another machine: lanmail lan pair <its address>. Mail it as box@<its name>.`)
    if (host.platform === "win32") {
      yield* Console.log(`Windows: allow node on Private networks when asked, or as administrator:\n  netsh advfirewall firewall add rule name="lanmail" dir=in action=allow protocol=TCP localport=${port} profile=private\n  netsh advfirewall firewall add rule name="lanmail-discovery" dir=in action=allow protocol=UDP localport=53320 profile=private`)
    }
  }))).pipe(Command.withDescription("Turn LAN mail on for this root (one root per machine); starts the node"))

const lanDisable = Command.make("disable", {}, () =>
  withLan(Effect.gen(function*() {
    const store = yield* LanStore
    const current = yield* store.config
    if (Option.isSome(current)) yield* store.setConfig({ ...current.value, enabled: false })
    yield* Console.log("LAN off. Peers stay pinned; mail to box@node waits in the outbox until it's on again.")
  }))).pipe(Command.withDescription("Turn LAN mail off (lanmail is then exactly the local tool)"))

const lanStatus = Command.make("status", {}, () =>
  withLan(Effect.gen(function*() {
    const store = yield* LanStore
    const identity = yield* Identity
    const node = yield* LanNode
    const config = yield* store.config
    const peers = yield* store.peers
    const pending = yield* store.pending
    const outbox = yield* node.outbox
    yield* Console.log(Option.match(config, {
      onNone: () => "LAN: off (lanmail lan enable)",
      onSome: (c) => `LAN: ${c.enabled ? "on" : "off"} as "${c.alias}" on port ${c.port}, fingerprint ${showFingerprint(identity.fingerprint)}`
    }))
    yield* Console.log(Arr.isReadonlyArrayNonEmpty(peers)
      ? Arr.join(Arr.map(peers, (p) => {
        const waiting = Option.getOrElse(Option.map(Arr.findFirst(outbox, (o) => o.node === p.alias), (o) => o.count), () => 0)
        return `  ${p.alias}\t${showFingerprint(p.fingerprint)}\t${p.host}:${p.port}${waiting > 0 ? `\t${waiting} waiting` : ""}`
      }), "\n")
      : "  no paired machines")
    if (Arr.isReadonlyArrayNonEmpty(pending)) yield* Console.log(`  ${pending.length} pairing request(s): lanmail lan pending`)
    const statics = yield* store.statics
    if (Arr.isReadonlyArrayNonEmpty(statics)) yield* Console.log(`  static addresses: ${Arr.join(Arr.map(statics, (s) => `${s.host}:${s.port}`), ", ")}`)
  }))).pipe(Command.withDescription("This node, its paired machines and their outboxes"))

const lanPair = Command.make("pair", {
  target: Argument.String("target").pipe(Argument.withDescription("The other machine: its name as lan nearby shows it, or host/IP[:port]"))
}, ({ target }) =>
  withLan(Effect.gen(function*() {
    const node = yield* LanNode
    const me = yield* node.info
    const to = yield* endpointOf(target)
    const { info, code } = yield* node.requestPair(to)
    yield* Console.log(`Pairing with "${info.alias}" (${showFingerprint(info.fingerprint)}) at ${to.host}:${to.port}${to.via === "nearby" ? " (found on the LAN)" : ""}`)
    yield* Console.log(`Code: ${code}`)
    yield* Console.log(`On ${info.alias}, check that it shows the same code, then accept there: lanmail lan accept ${me.alias}`)
    yield* Console.log("Waiting up to 5 minutes...")
    const peer = yield* node.awaitPaired(to, info, Duration.minutes(5))
    yield* Console.log(`Paired with "${peer.alias}". Mail it as box@${peer.alias}.`)
  }))).pipe(Command.withDescription("Pair with another machine: both show a 6-digit code; accept on the other machine (Match and click)"))

const lanPending = Command.make("pending", {}, () =>
  withLan(Effect.gen(function*() {
    const pending = yield* (yield* LanNode).pending
    yield* Console.log(Arr.isReadonlyArrayNonEmpty(pending)
      ? Arr.join(Arr.map(pending, (p) => `  ${p.alias}\t${showFingerprint(p.fingerprint)}\t${p.host}:${p.port}\tcode ${p.code}`), "\n")
      : "No pairing requests.")
  }))).pipe(Command.withDescription("Pairing requests waiting for you, with their codes"))

const lanAccept = Command.make("accept", {
  name: Argument.String("name").pipe(Argument.withDescription("The requesting machine's name or fingerprint")),
  yes: Flag.Boolean("yes").pipe(Flag.withDescription("Accept without asking (needs --i-am-human)"), Flag.withDefault(false)),
  human: Flag.Boolean("i-am-human").pipe(Flag.withDescription("Confirms a person, not an agent, is accepting"), Flag.withDefault(false))
}, ({ name, yes, human }) =>
  withLan(Effect.gen(function*() {
    const node = yield* LanNode
    const stdio = yield* Stdio.Stdio
    const request = yield* Effect.flatMap(node.pending, (all) =>
      Effect.fromOption(Arr.findFirst(all, (p) => p.alias === name || p.fingerprint.startsWith(name))).pipe(
        Effect.mapError(() => new MailError({ message: `No pairing request from "${name}" (lanmail lan pending)` }))
      ))
    const agentBox = yield* Config.option(Config.String("LANMAIL_BOX")).pipe(Effect.orElseSucceed(() => Option.none<string>()))
    if (Option.isSome(agentBox)) yield* Console.error("warning: LANMAIL_BOX is set; only a person should accept pairings, never an agent.")
    yield* Console.log(`Request from "${request.alias}" (${showFingerprint(request.fingerprint)}) at ${request.host}:${request.port}`)
    const confirmed = yield* Effect.gen(function*() {
      if (yes) {
        if (!human) return yield* new MailError({ message: "--yes needs --i-am-human: pairing is for people, not agents" })
        return true
      }
      if (!(yield* stdio.stdinIsTerminal)) {
        return yield* new MailError({ message: "accept asks you to match the code; run it in a terminal (or --yes --i-am-human)" })
      }
      yield* Console.log(`Code ${request.code}: same as on ${request.alias}? [y/N]`)
      const answer = yield* (yield* Terminal.Terminal).readLine.pipe(Effect.orElseSucceed(() => ""))
      return Str.startsWith("y")(Str.toLowerCase(Str.trim(answer)))
    })
    if (!confirmed) return yield* Console.log("Not accepted. (lanmail lan reject to drop the request.)")
    const peer = yield* node.accept(request.fingerprint)
    yield* Console.log(`Paired with "${peer.alias}". Mail it as box@${peer.alias}.`)
  }))).pipe(Command.withDescription("Accept a pairing request after checking its code matches (the click in Match and click)"))

const lanReject = Command.make("reject", {
  name: Argument.String("name").pipe(Argument.withDescription("The requesting machine's name or fingerprint"))
}, ({ name }) =>
  withLan(Effect.gen(function*() {
    yield* (yield* LanNode).reject(name)
    yield* Console.log(`Dropped the request from "${name}".`)
  }))).pipe(Command.withDescription("Drop a pairing request"))

const lanForget = Command.make("forget", {
  name: Argument.String("name").pipe(Argument.withDescription("A paired machine's name or fingerprint"))
}, ({ name }) =>
  withLan(Effect.gen(function*() {
    const { peer, notified } = yield* (yield* LanNode).forget(name)
    yield* Console.log(`Unpaired "${peer.alias}". Its mail is refused from now on.`)
    yield* Console.log(notified
      ? `${peer.alias} was told (signed notice) and stops sending at once.`
      : `${peer.alias} was unreachable, so it wasn't told; its mail gets refused until its outbox gives up.`)
  }))).pipe(Command.withDescription("Unpair a machine"))


const lanNearby = Command.make("nearby", {}, () =>
  withLan(Effect.gen(function*() {
    const store = yield* LanStore
    const nearby = yield* store.nearby
    const peers = yield* store.peers
    yield* Console.log(Arr.isReadonlyArrayNonEmpty(nearby)
      ? Arr.join(Arr.map(nearby, (n) => {
        const paired = Arr.some(peers, (p) => p.fingerprint === n.fingerprint)
        return `  ${n.alias}\t${showFingerprint(n.fingerprint)}\t${n.host}:${n.port}${paired ? "\tpaired" : "\tlanmail lan pair " + n.alias}`
      }), "\n")
      : "No lanmail nodes heard in the last 3 minutes. (Is the LAN on here and there? lanmail lan doctor)")
  }))).pipe(Command.withDescription("lanmail nodes announcing on this network (needs this machine's node running)"))

/** "host", "host:port", "10.0.0.2", "[fe80::1]:53320" to a static entry. */
const staticOf = (target: string): StaticPeer => {
  const m = /^\[?([^\]]+?)\]?(?::(\d+))?$/.exec(target)
  return { host: m?.[1] ?? target, port: m?.[2] === undefined ? DEFAULT_PORT : Number(m[2]) }
}

const lanAdd = Command.make("add", {
  target: Argument.String("address").pipe(Argument.withDescription("host, IP or Tailscale name, optionally :port"))
}, ({ target }) =>
  withLan(Effect.gen(function*() {
    const store = yield* LanStore
    const transport = yield* LanTransport
    const entry = staticOf(target)
    const peers = yield* store.peers
    const others = Arr.filter(yield* store.statics, (s) => !(s.host === entry.host && s.port === entry.port))
    yield* store.setStatics([...others, entry])
    yield* Console.log(`Added ${entry.host}:${entry.port}; the node asks it for /info every minute (for networks multicast can't reach).`)
    const info = yield* Effect.option(transport.info(entry))
    yield* Option.match(info, {
      onNone: () => Console.log("Nothing answers there yet (asleep, LAN off there, or a firewall). It stays on the list."),
      onSome: (i) => {
        const paired = Arr.some(peers, (p) => p.fingerprint === i.fingerprint)
        return Console.log(`Found "${i.alias}" (${showFingerprint(i.fingerprint)}).${paired ? "" : ` Pair with it: lanmail lan pair ${entry.host}${entry.port === DEFAULT_PORT ? "" : `:${entry.port}`}`}`)
      }
    })
  }))).pipe(Command.withDescription("Add a static peer address (another subnet, a VPN, a Tailscale name)"))

const lanRemove = Command.make("remove", {
  target: Argument.String("address").pipe(Argument.withDescription("An address added with lan add"))
}, ({ target }) =>
  withLan(Effect.gen(function*() {
    const store = yield* LanStore
    const entry = staticOf(target)
    const all = yield* store.statics
    const rest = Arr.filter(all, (s) => !(s.host === entry.host && s.port === entry.port))
    if (rest.length === all.length) return yield* new MailError({ message: `${entry.host}:${entry.port} isn't a static peer (lanmail lan status lists them)` })
    yield* store.setStatics(rest)
    yield* Console.log(`Removed ${entry.host}:${entry.port}. Pairings are kept (lanmail lan forget unpairs).`)
  }))).pipe(Command.withDescription("Remove a static peer address"))

const lanDoctor = Command.make("doctor", {}, () =>
  withLan(Effect.gen(function*() {
    const host = yield* Host
    const store = yield* LanStore
    const identity = yield* Identity
    const net = yield* LanNet
    const transport = yield* LanTransport
    const mailbox = yield* Mailbox
    const ok = (s: string) => Console.log(`  ok    ${s}`)
    const bad = (s: string) => Console.log(`  FIX   ${s}`)
    const note = (s: string) => Console.log(`        ${s}`)
    const config = yield* store.config
    if (Option.isNone(config) || !config.value.enabled) {
      return yield* bad("LAN is off: lanmail lan enable")
    }
    const c = config.value
    yield* ok(`LAN on as "${c.alias}", port ${c.port}, fingerprint ${showFingerprint(identity.fingerprint)}`)
    const status = yield* Effect.option(serverStatus(mailbox.config.root))
    if (Option.isSome(status)) yield* ok("node running")
    else yield* bad("node not running: lanmail lan enable (or lanmail serve) starts it")
    const self = yield* Effect.option(transport.info({ host: "127.0.0.1", port: c.port }))
    if (Option.exists(self, (i) => i.fingerprint === identity.fingerprint)) yield* ok(`HTTP answers on port ${c.port}`)
    else yield* bad(`nothing answers on 127.0.0.1:${c.port} (another program on the port? a node from another root?)`)
    const interfaces = yield* net.interfaces
    const lan = Arr.filter(interfaces, (i) => !i.virtual)
    if (Arr.isReadonlyArrayNonEmpty(lan)) yield* ok(`LAN interfaces: ${Arr.join(Arr.map(lan, (i) => `${i.name} ${i.address}`), ", ")}`)
    else yield* bad("no LAN interface (only loopback or virtual adapters): join a network")
    const skipped = Arr.filter(interfaces, (i) => i.virtual)
    if (Arr.isReadonlyArrayNonEmpty(skipped)) yield* note(`not announced on: ${Arr.join(Arr.map(skipped, (i) => i.name), ", ")}`)
    const nearby = yield* store.nearby
    if (Arr.isReadonlyArrayNonEmpty(nearby)) yield* ok(`${nearby.length} node(s) heard nearby: ${Arr.join(Arr.map(nearby, (n) => n.alias), ", ")}`)
    else {
      yield* bad("no other node heard on the multicast group (239.255.77.77, UDP 53320)")
      yield* note("multicast can be blocked by guest Wi-Fi / client isolation or a VPN: pair by address instead (lanmail lan pair 192.168.1.20)")
      if (host.platform === "darwin") yield* note("macOS 15+: allow Local Network for your terminal app (System Settings > Privacy & Security > Local Network)")
    }
    const peers = yield* store.peers
    yield* Effect.forEach(peers, (p) =>
      Effect.option(transport.info({ host: p.host, port: p.port })).pipe(
        Effect.flatMap(Option.match({
          onNone: () => bad(`${p.alias} at ${p.host}:${p.port} unreachable (asleep, moved, or its firewall)`),
          onSome: (i) => i.fingerprint === p.fingerprint
            ? ok(`${p.alias} reachable at ${p.host}:${p.port}`)
            : bad(`${p.host}:${p.port} answers with another key than ${p.alias}'s: not delivering there`)
        }))
      ), { discard: true })
    if (host.platform === "win32") {
      yield* note("Windows firewall: the network must be Private, and node allowed on it. As administrator:")
      yield* note(`  netsh advfirewall firewall add rule name="lanmail" dir=in action=allow protocol=TCP localport=${c.port} profile=private`)
      yield* note(`  netsh advfirewall firewall add rule name="lanmail-discovery" dir=in action=allow protocol=UDP localport=53320 profile=private`)
    }
  }))).pipe(Command.withDescription("Check the LAN setup: node, port, interfaces, discovery, peers, firewall"))

const lan = Command.make("lan").pipe(
  Command.withDescription("Mail between machines on the LAN (off by default)"),
  Command.withSubcommands([lanEnable, lanDisable, lanStatus, lanNearby, lanAdd, lanRemove, lanPair, lanPending, lanAccept, lanReject, lanForget, lanDoctor])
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
        const reason = `New lanmail for ${box} (now filed as read). Handle it before you stop:\n\n${formatMessages(messages)}`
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
    "Claude Code Stop hook: hand over new mail by blocking the stop (at most LANMAIL_STOP_BLOCKS times in a row), else mark the session idle"
  ))

const hook = Command.make("hook").pipe(
  Command.withDescription("Agent hook adapters"),
  Command.withSubcommands([hookPrompt, hookStop])
)

export const cli = agentMail.pipe(
  Command.withSubcommands([send, reply, forward, show, read, peek, ls, history, boxes, wait, tail, watch, serveCommand, serverCommand, lan, mcp, hook]),
  Command.run({ version: VERSION })
)
