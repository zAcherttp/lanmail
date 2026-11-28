import { NodeSocket, NodeSocketServer } from "@effect/platform-node"
import { Clock, Config, Deferred, Duration, Effect, Fiber, FileSystem, Match, Option, Path, Ref, Schedule, Schema, type Scope, Stream, String as Str } from "effect"
import { Digest } from "effect/crypto"
import { Socket, SocketServer } from "effect/socket"
import { Host } from "./Host.ts"
import { MailError, Mailbox } from "./Mailbox.ts"
import { Message } from "./Message.ts"
import { type WakeEvent, WakeHub, WatcherBusy } from "./Wake.ts"

/**
 * One server per mail root. Its address is derived from the root, so every project naming the same root finds the
 * same server with no port to configure: a named pipe on Windows, a Unix socket elsewhere.
 */
export const serverAddress = Effect.fnUntraced(function*(root: string) {
  const host = yield* Host
  const path = yield* Path.Path
  const digest = yield* Digest.Digest
  const windows = host.platform === "win32"
  const normalized = windows ? Str.toLowerCase(path.resolve(root)) : path.resolve(root)
  const hash = (yield* digest.digestHex(Digest.sha256, new TextEncoder().encode(normalized))).slice(0, 16)
  return windows ? `\\\\.\\pipe\\agent-mail-${hash}` : path.join(host.tmpdir, `agent-mail-${hash}.sock`)
})

// ---------------------------------------------------------------------------
// Wire protocol: newline-delimited JSON, every message decoded by a Schema.
// ---------------------------------------------------------------------------

const WakeEventSchema = Schema.Struct({
  box: Schema.String,
  messages: Schema.Array(Message),
  more: Schema.Number,
  truncated: Schema.optional(Schema.Struct({ id: Schema.String, from: Schema.String, head: Schema.String })),
  urgent: Schema.Boolean
})

const ClientMessage = Schema.Union([
  Schema.Struct({ op: Schema.Literal("subscribe"), box: Schema.String }),
  Schema.Struct({ op: Schema.Literal("status") })
])

const Status = Schema.Struct({
  type: Schema.Literal("status"),
  pid: Schema.Number,
  root: Schema.String,
  subscribers: Schema.Array(Schema.String),
  fsWatches: Schema.Number,
  passes: Schema.Number,
  lastError: Schema.optional(Schema.String)
})
export type Status = typeof Status.Type

const ServerMessage = Schema.Union([
  Schema.Struct({ type: Schema.Literal("subscribed"), box: Schema.String }),
  Schema.Struct({ type: Schema.Literal("wake"), event: WakeEventSchema }),
  Schema.Struct({ type: Schema.Literal("error"), code: Schema.Literals(["busy", "error"]), message: Schema.String }),
  Status
])
type ServerMessage = typeof ServerMessage.Type

const ClientJson = Schema.fromJsonString(ClientMessage)
const ServerJson = Schema.fromJsonString(ServerMessage)
const encodeClient = Schema.encodeEffect(ClientJson)
const decodeClient = Schema.decodeUnknownEffect(ClientJson)
const encodeServer = Schema.encodeEffect(ServerJson)
const decodeServer = Schema.decodeUnknownEffect(ServerJson)

/** The socket's incoming text, one line at a time. */
const incomingLines = (socket: Socket.Socket) =>
  Socket.toStream(socket).pipe(Stream.decodeText(), Stream.splitLines, Stream.filter(Str.isNonEmpty))

const lineWriter = Effect.fnUntraced(function*(socket: Socket.Socket) {
  const writer = yield* socket.writer
  return (json: string) => writer.write(json + "\n").pipe(Effect.ignore)
})

// ---------------------------------------------------------------------------
// The server
// ---------------------------------------------------------------------------

/** Serves one connection: a status request, or one subscription that lasts until either side hangs up. */
const handleConnection = (hub: WakeHub["Service"], root: string, pid: number) => (socket: Socket.Socket) =>
  Effect.gen(function*() {
    const write = yield* lineWriter(socket)
    const send = (message: ServerMessage) => encodeServer(message).pipe(Effect.flatMap(write), Effect.ignore)
    const done = yield* Deferred.make<void>()
    const subscribed = yield* Ref.make(false)

    const subscription = (box: string) =>
      Effect.scoped(Effect.gen(function*() {
        const wakes = yield* hub.subscribe(box)
        yield* send({ type: "subscribed", box })
        yield* Stream.runForEach(wakes, (event) => send({ type: "wake", event }))
      })).pipe(
        Effect.catch((e) => send({ type: "error", code: e._tag === "WatcherBusy" ? "busy" : "error", message: e.message })),
        Effect.ensuring(Deferred.succeed(done, undefined))
      )

    const handle = (message: typeof ClientMessage.Type): Effect.Effect<void, never, Scope.Scope> =>
      Match.value(message).pipe(
        Match.when({ op: "status" }, () =>
          hub.stats.pipe(Effect.flatMap((s) => send({ type: "status", pid, root, ...s })))),
        Match.when({ op: "subscribe" }, ({ box }) =>
          Ref.getAndSet(subscribed, true).pipe(
            Effect.flatMap((already) => already ? Effect.void : Effect.asVoid(Effect.forkScoped(subscription(box))))
          )),
        Match.exhaustive
      )

    const requests = incomingLines(socket).pipe(
      Stream.mapEffect((line) => decodeClient(line).pipe(Effect.option)),
      Stream.runForEach(Option.match({ onNone: () => send({ type: "error", code: "error", message: "bad request" }), onSome: handle }))
    )
    // The connection ends when the client hangs up, or when its subscription ends (e.g. refused as busy).
    yield* Effect.raceFirst(requests.pipe(Effect.ignore), Deferred.await(done))
  }).pipe(Effect.scoped)

const isAddressInUse = (e: unknown) => String(e).includes("EADDRINUSE")

/** Listens on the root's address. "already-running" if a live server holds it; a stale Unix socket file is replaced. */
const listen = (address: string, windows: boolean) =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem
    const open = NodeSocketServer.make({ path: address })
    const probe = Effect.scoped(Effect.gen(function*() {
      const socket = yield* NodeSocket.makeNet({ path: address, openTimeout: Duration.seconds(1) })
      const write = yield* lineWriter(socket)
      yield* write("")
    })).pipe(Effect.as(true), Effect.orElseSucceed(() => false))
    const retry = probe.pipe(Effect.flatMap((alive) =>
      alive || windows
        ? Effect.succeed(Option.none<SocketServer.SocketServer["Service"]>())
        : fs.remove(address).pipe(Effect.ignore, Effect.andThen(open), Effect.map(Option.some))
    ))
    return yield* open.pipe(
      Effect.map(Option.some),
      Effect.catch((e) => isAddressInUse(e) ? retry : Effect.fail(e))
    )
  })

/**
 * `agent-mail serve`: one wake server for the whole root. Exits after `idleMs` with no subscribers, or at once if
 * another server already runs for this root.
 */
export const serve = Effect.fnUntraced(function*(options: { readonly idleMs: number; readonly heartbeatMs?: number }): Effect.fn.Return<
  "idle" | "already-running",
  MailError,
  WakeHub | Mailbox | Host | Digest.Digest | Path.Path | FileSystem.FileSystem | Scope.Scope
> {
  const hub = yield* WakeHub
  const mailbox = yield* Mailbox
  const host = yield* Host
  const fs = yield* FileSystem.FileSystem
  const path = yield* Path.Path
  const root = mailbox.config.root
  const address = yield* serverAddress(root)

  const listening = yield* listen(address, host.platform === "win32").pipe(
    Effect.mapError((e) => new MailError({ message: `Cannot listen on ${address}: ${String(e)}` }))
  )
  if (Option.isNone(listening)) return "already-running"

  const connections = yield* Ref.make(0)
  const lastActive = yield* Ref.make(yield* Clock.currentTimeMillis)
  const track = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Ref.update(connections, (n) => n + 1).pipe(
      Effect.andThen(effect),
      Effect.ensuring(Ref.update(connections, (n) => n - 1).pipe(
        Effect.andThen(Clock.currentTimeMillis),
        Effect.flatMap((now) => Ref.set(lastActive, now))
      ))
    )
  yield* listening.value.run((socket) => track(handleConnection(hub, root, host.pid)(socket))).pipe(Effect.forkScoped)

  // <root>/.server: who is serving, for humans and `agent-mail server status`.
  const infoFile = path.join(root, ".server")
  const writeInfo = Clock.currentTimeMillis.pipe(
    Effect.flatMap((at) => fs.writeFileString(infoFile, `{"pid":${host.pid},"at":${at}}`)),
    Effect.ignore
  )
  yield* writeInfo
  yield* writeInfo.pipe(Effect.repeat(Schedule.spaced(options.heartbeatMs ?? 30_000)), Effect.forkScoped)
  yield* Effect.addFinalizer(() => fs.remove(infoFile).pipe(Effect.ignore))

  // Run until idle.
  const idle = Effect.gen(function*() {
    const now = yield* Clock.currentTimeMillis
    return (yield* Ref.get(connections)) === 0 && now - (yield* Ref.get(lastActive)) >= options.idleMs
  })
  const interval = Duration.millis(Math.min(1000, Math.max(options.idleMs / 4, 50)))
  const untilIdle: Effect.Effect<void> = Effect.suspend(() =>
    idle.pipe(Effect.flatMap((done) => done ? Effect.void : Effect.sleep(interval).pipe(Effect.andThen(untilIdle))))
  )
  yield* untilIdle
  return "idle"
})

// ---------------------------------------------------------------------------
// The client
// ---------------------------------------------------------------------------

export type RemoteOutcome = "unavailable" | "gone"

/**
 * Subscribes to the server for one box and runs `onWake` for each wake. Resolves "unavailable" if no server
 * answered, "gone" if the server went away after subscribing; fails with WatcherBusy if the box is taken.
 */
export const watchRemote = Effect.fnUntraced(function*(root: string, box: string, onWake: (event: WakeEvent) => Effect.Effect<void>) {
  const address = yield* serverAddress(root)
  const subscribed = yield* Ref.make(false)
  const session = Effect.scoped(Effect.gen(function*() {
    const socket = yield* NodeSocket.makeNet({ path: address, openTimeout: Duration.seconds(1) })
    const write = yield* lineWriter(socket)
    yield* encodeClient({ op: "subscribe", box }).pipe(Effect.flatMap(write), Effect.delay(Duration.millis(0)), Effect.forkScoped)
    yield* incomingLines(socket).pipe(
      Stream.mapEffect((line) => decodeServer(line).pipe(Effect.option)),
      Stream.runForEach(Option.match({
        onNone: () => Effect.void,
        onSome: (message) =>
          Match.value(message).pipe(
            Match.when({ type: "subscribed" }, () => Ref.set(subscribed, true)),
            Match.when({ type: "wake" }, ({ event }) => onWake(event)),
            Match.when({ type: "error" }, (e) =>
              Effect.fail(e.code === "busy" ? new WatcherBusy({ message: e.message }) : new MailError({ message: e.message }))),
            Match.when({ type: "status" }, () => Effect.void),
            Match.exhaustive
          )
      }))
    )
  }))
  const outcome = Ref.get(subscribed).pipe(Effect.map((s): RemoteOutcome => s ? "gone" : "unavailable"))
  return yield* session.pipe(
    Effect.catchIf(Socket.isSocketError, () => Effect.void),
    Effect.andThen(outcome)
  )
})

/** Asks the server for its status, or none if no server runs for this root. */
export const serverStatus = Effect.fnUntraced(function*(root: string) {
  const address = yield* serverAddress(root)
  return yield* Effect.scoped(Effect.gen(function*() {
    const socket = yield* NodeSocket.makeNet({ path: address, openTimeout: Duration.seconds(1) })
    // Start reading first: the connection opens with the reader.
    const reading = yield* incomingLines(socket).pipe(Stream.runHead, Effect.forkScoped)
    const write = yield* lineWriter(socket)
    yield* encodeClient({ op: "status" }).pipe(Effect.flatMap(write))
    const first = yield* Fiber.join(reading)
    const decoded = yield* Effect.fromOption(first).pipe(Effect.flatMap((line) => decodeServer(line)))
    return Option.some(decoded).pipe(Option.filter((m): m is Status => m.type === "status"))
  })).pipe(
    Effect.timeoutOption(Duration.seconds(3)),
    Effect.map(Option.flatten),
    Effect.orElseSucceed(() => Option.none<Status>())
  )
})

/** Starts `agent-mail serve` for the root as a detached background process. AGENT_MAIL_NO_SERVER=1 turns this off. */
export const startServer = Effect.fnUntraced(function*(root: string) {
  const disabled = yield* Config.withDefault(Config.String("AGENT_MAIL_NO_SERVER"), "").pipe(Effect.orElseSucceed(() => ""))
  if (disabled === "1") return
  yield* (yield* Host).spawnSelfDetached(["--root", root, "serve"]).pipe(Effect.ignore)
})

/** Waits until a server answers for the root, up to `timeout`. */
export const awaitServer = (root: string, timeout: Duration.Input) => {
  const poll: Effect.Effect<boolean, never, Host | Path.Path | Digest.Digest> = Effect.suspend(() =>
    serverStatus(root).pipe(
      Effect.flatMap((status) => Option.isSome(status) ? Effect.succeed(true) : Effect.sleep(100).pipe(Effect.andThen(poll)))
    )
  )
  return poll.pipe(Effect.timeoutOption(timeout), Effect.map(Option.getOrElse(() => false)))
}
