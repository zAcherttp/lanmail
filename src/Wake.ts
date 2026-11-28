import { hostname } from "node:os"
import { randomBytes } from "node:crypto"
import { type Cause, Clock, Config, Context, type Duration, Effect, FileSystem, Layer, Option, Path, Queue, Ref, Schedule, Schema, Stream } from "effect"
import { MailError, Mailbox } from "./Mailbox.ts"
import { type Message, isAck, isUrgent, subjectOf } from "./Message.ts"

/**
 * Wake rules (agent-mail-wake-debate.md, approved 2026-11-28). Every number is configurable; these are the defaults.
 */
export interface WakeSettings {
  /** Rule 1: wake once no new mail has arrived for this long. */
  readonly quietMs: number
  /** Rule 1: never hold a burst longer than this from its first message. */
  readonly burstCapMs: number
  /** Rule 7: at least this long between wakes for one box (urgent skips it). */
  readonly minGapMs: number
  /** Rule 5: at most this many wakes per pair of boxes... */
  readonly pairMax: number
  /** ...within this window. */
  readonly pairWindowMs: number
  /** Rule 3: at most this many messages in full per wake... */
  readonly maxMessages: number
  /** ...and this many characters of text. */
  readonly maxChars: number
  /** Rule 2: a "busy" state older than this counts as idle (a crashed session). */
  readonly busyExpiryMs: number
  /** One watcher per box: heartbeat interval... */
  readonly heartbeatMs: number
  /** ...and the age after which a lock counts as abandoned. */
  readonly lockExpiryMs: number
  /** send warns when the recipient has shown no sign of life for this long. */
  readonly unwatchedMs: number
  /** Stop hook: at most this many blocks in a row while stop_hook_active. */
  readonly stopBlocks: number
}

export const defaultWakeSettings: WakeSettings = {
  quietMs: 3_000,
  burstCapMs: 30_000,
  minGapMs: 15_000,
  pairMax: 4,
  pairWindowMs: 60_000,
  maxMessages: 10,
  maxChars: 8_000,
  busyExpiryMs: 600_000,
  heartbeatMs: 30_000,
  lockExpiryMs: 90_000,
  unwatchedMs: 600_000,
  stopBlocks: 3
}

const envNames: Record<keyof WakeSettings, string> = {
  quietMs: "AGENT_MAIL_WAKE_QUIET_MS",
  burstCapMs: "AGENT_MAIL_WAKE_BURST_CAP_MS",
  minGapMs: "AGENT_MAIL_WAKE_MIN_GAP_MS",
  pairMax: "AGENT_MAIL_WAKE_PAIR_MAX",
  pairWindowMs: "AGENT_MAIL_WAKE_PAIR_WINDOW_MS",
  maxMessages: "AGENT_MAIL_WAKE_MAX_MESSAGES",
  maxChars: "AGENT_MAIL_WAKE_MAX_CHARS",
  busyExpiryMs: "AGENT_MAIL_BUSY_EXPIRY_MS",
  heartbeatMs: "AGENT_MAIL_HEARTBEAT_MS",
  lockExpiryMs: "AGENT_MAIL_LOCK_EXPIRY_MS",
  unwatchedMs: "AGENT_MAIL_UNWATCHED_MS",
  stopBlocks: "AGENT_MAIL_STOP_BLOCKS"
}

export class WakeConfig extends Context.Service<WakeConfig, WakeSettings>()("agent-mail/WakeConfig") {
  /** Defaults, each overridable by its AGENT_MAIL_* variable (see README). */
  static readonly fromEnv = Layer.effect(
    WakeConfig,
    Effect.gen(function*() {
      const settings: Record<string, number> = { ...defaultWakeSettings }
      for (const key of Object.keys(envNames) as Array<keyof WakeSettings>) {
        settings[key] = yield* Config.withDefault(Config.Int(envNames[key]), defaultWakeSettings[key])
      }
      return WakeConfig.of(settings as unknown as WakeSettings)
    }).pipe(Effect.mapError((e) => new MailError({ message: String(e) })))
  )

  static readonly make = (overrides: Partial<WakeSettings> = {}) =>
    Layer.succeed(WakeConfig, WakeConfig.of({ ...defaultWakeSettings, ...overrides }))
}

// ---------------------------------------------------------------------------
// The planner: pure, so every rule is tested with plain numbers.
// ---------------------------------------------------------------------------

export interface PendingMail {
  readonly id: string
  readonly from: string
  readonly urgent: boolean
  readonly ack: boolean
  readonly chars: number
  /** When this watcher first saw the file (its own monotonic clock, never the sender's `at`). */
  readonly observedAt: number
}

export interface PlanInput {
  readonly now: number
  readonly box: string
  readonly pending: ReadonlyArray<PendingMail>
  readonly lastWakeAt: number | undefined
  /** Wake times per pair key (see pairKey). */
  readonly pairWakes: ReadonlyMap<string, ReadonlyArray<number>>
  readonly busy: boolean
  readonly settings: WakeSettings
}

export type Plan =
  | { readonly _tag: "Hold"; readonly reason: "empty" | "busy" | "burst" | "gap" | "pair-limit" }
  | {
    readonly _tag: "Wake"
    /** Messages to deliver in full (and file). */
    readonly ids: ReadonlyArray<string>
    /** Wakeable messages left unread for the next wake or a read. */
    readonly more: number
    /** Set when even the first message is over the size cap: show its head, leave it unread. */
    readonly truncated: string | undefined
    readonly urgent: boolean
  }

/** A pair of boxes, in either direction. */
export const pairKey = (a: string, b: string) => (a < b ? `${a}|${b}` : `${b}|${a}`)

const recent = (times: ReadonlyArray<number> | undefined, now: number, windowMs: number) =>
  (times ?? []).filter((t) => now - t < windowMs).length

export const plan = (input: PlanInput): Plan => {
  const { now, settings: s } = input
  // Rule 5: acks never wake.
  const wakeable = input.pending.filter((m) => !m.ack)
  if (wakeable.length === 0) return { _tag: "Hold", reason: "empty" }
  // Rule 2: a busy session gets its mail from the Stop hook.
  if (input.busy) return { _tag: "Hold", reason: "busy" }
  // Rule 5: pairs over their limit are held until the window frees up.
  const allowed = wakeable.filter((m) =>
    recent(input.pairWakes.get(pairKey(input.box, m.from)), now, s.pairWindowMs) < s.pairMax
  )
  if (allowed.length === 0) return { _tag: "Hold", reason: "pair-limit" }
  // Rule 4: urgent skips rules 1 and 7.
  const urgent = allowed.some((m) => m.urgent)
  if (!urgent) {
    // Rule 7: minimum gap between wakes for one box.
    if (input.lastWakeAt !== undefined && now - input.lastWakeAt < s.minGapMs) return { _tag: "Hold", reason: "gap" }
    // Rule 1: wait for the burst to finish, but not past the cap.
    const first = Math.min(...allowed.map((m) => m.observedAt))
    const last = Math.max(...allowed.map((m) => m.observedAt))
    if (now - last < s.quietMs && now - first < s.burstCapMs) return { _tag: "Hold", reason: "burst" }
  }
  // Rule 3: deliver in full up to the caps, oldest first.
  const ordered = [...allowed].sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))
  const ids: Array<string> = []
  let chars = 0
  for (const m of ordered) {
    if (ids.length >= s.maxMessages || chars + m.chars > s.maxChars) break
    ids.push(m.id)
    chars += m.chars
  }
  const truncated = ids.length === 0 ? ordered[0]!.id : undefined
  return { _tag: "Wake", ids, more: ordered.length - ids.length - (truncated ? 1 : 0), truncated, urgent }
}

// ---------------------------------------------------------------------------
// Presence: session state, watcher lock, Stop-hook counter. Small JSON files with a dot name, so they never look like mail.
// ---------------------------------------------------------------------------

const SessionState = Schema.Struct({ state: Schema.Literals(["busy", "idle"]), at: Schema.Number })
const LockFile = Schema.Struct({ nonce: Schema.String, pid: Schema.Number, host: Schema.String, at: Schema.Number })
const decodeState = Schema.decodeUnknownOption(Schema.fromJsonString(SessionState))
const decodeLock = Schema.decodeUnknownOption(Schema.fromJsonString(LockFile))

/** Whether a process on this machine is still running (a crashed watcher's lock is stale at once). */
const isAlive = (pid: number) => {
  try {
    process.kill(pid, 0)
    return true
  } catch (e) {
    return (e as { code?: string }).code === "EPERM"
  }
}

export class WatcherBusy extends Schema.TaggedError<WatcherBusy>()("WatcherBusy", {
  message: Schema.String
}) {}

export class Presence extends Context.Service<Presence, {
  readonly setState: (box: string, state: "busy" | "idle") => Effect.Effect<void, MailError>
  readonly isBusy: (box: string) => Effect.Effect<boolean, MailError>
  /** Last sign of life from a box: its session hooks or its watcher's heartbeat (epoch ms). */
  readonly lastSeen: (box: string) => Effect.Effect<Option.Option<number>, MailError>
  /** A warning for send when the recipient shows no sign of life recently, if any. */
  readonly unwatchedWarning: (box: string) => Effect.Effect<Option.Option<string>, MailError>
  /** Holds the box's watcher lock for the scope, with a heartbeat. Fails with WatcherBusy if another watcher holds it. */
  readonly lock: (box: string) => Effect.Effect<void, MailError | WatcherBusy, import("effect").Scope.Scope>
  readonly stopBlocks: (box: string) => Effect.Effect<number, MailError>
  readonly setStopBlocks: (box: string, n: number) => Effect.Effect<void, MailError>
}>()("agent-mail/Presence") {
  static readonly layer = Layer.effect(
    Presence,
    Effect.gen(function*() {
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      const mailbox = yield* Mailbox
      const settings = yield* WakeConfig

      const fail = (what: string) => (e: unknown) => new MailError({ message: `${what}: ${e instanceof Error ? e.message : String(e)}` })
      const fileIn = (box: string, name: string) => Effect.map(mailbox.boxPath(box), (dir) => path.join(dir, name))
      const readText = (file: string) => fs.readFileString(file).pipe(Effect.option)
      const writeAtomic = (file: string, content: string) => {
        const temp = `${file}.${randomBytes(4).toString("hex")}.tmp`
        return fs.writeFileString(temp, content).pipe(
          Effect.andThen(fs.rename(temp, file).pipe(
            Effect.retry({ while: (e) => e.reason._tag === "PermissionDenied" || e.reason._tag === "Busy", times: 12, schedule: Schedule.exponential("5 millis", 1.6) })
          )),
          Effect.mapError(fail(`Cannot write ${file}`))
        )
      }

      const readState = (box: string) =>
        Effect.flatMap(fileIn(box, ".state"), (f) => Effect.map(readText(f), Option.flatMap(decodeState)))

      const readLock = (file: string) => Effect.map(readText(file), Option.flatMap(decodeLock))

      const setState = Effect.fn("Presence.setState")(function*(box: string, state: "busy" | "idle") {
        const at = yield* Clock.currentTimeMillis
        yield* writeAtomic(yield* fileIn(box, ".state"), JSON.stringify({ state, at }))
      })

      const isBusy = Effect.fn("Presence.isBusy")(function*(box: string) {
        const state = yield* readState(box)
        const now = yield* Clock.currentTimeMillis
        return Option.match(state, {
          onNone: () => false, // No hooks (any non-Claude client): unknown counts as idle.
          onSome: (s) => s.state === "busy" && now - s.at < settings.busyExpiryMs
        })
      })

      const lastSeen = Effect.fn("Presence.lastSeen")(function*(box: string) {
        const state = yield* readState(box)
        const lock = yield* readLock(yield* fileIn(box, ".watch.lock"))
        const times = [...Option.toArray(Option.map(state, (s) => s.at)), ...Option.toArray(Option.map(lock, (l) => l.at))]
        return times.length === 0 ? Option.none<number>() : Option.some(Math.max(...times))
      })

      const unwatchedWarning = Effect.fn("Presence.unwatchedWarning")(function*(box: string) {
        const seen = yield* lastSeen(box)
        const now = yield* Clock.currentTimeMillis
        const minutes = Math.round(settings.unwatchedMs / 60_000)
        return Option.match(seen, {
          onNone: () => Option.some(`no watcher or session has been seen on box "${box}"; the mail waits until someone reads it`),
          onSome: (t) => now - t > settings.unwatchedMs
            ? Option.some(`no watcher or session seen on box "${box}" in ${minutes} min; the mail waits until someone reads it`)
            : Option.none()
        })
      })

      const lock = Effect.fn("Presence.lock")(function*(box: string) {
        const file = yield* fileIn(box, ".watch.lock")
        const nonce = randomBytes(8).toString("hex")
        const body = (at: number) => JSON.stringify({ nonce, pid: process.pid, host: hostname(), at })
        const tryCreate = Effect.gen(function*() {
          const at = yield* Clock.currentTimeMillis
          return yield* fs.writeFileString(file, body(at), { flag: "wx" }).pipe(
            Effect.as(true),
            Effect.catchIf((e) => e.reason._tag === "AlreadyExists", () => Effect.succeed(false)),
            Effect.mapError(fail(`Cannot lock ${file}`))
          )
        })
        let won = yield* tryCreate
        if (!won) {
          const holder = yield* readLock(file)
          const now = yield* Clock.currentTimeMillis
          const stale = Option.match(holder, {
            onNone: () => true,
            onSome: (h) => now - h.at > settings.lockExpiryMs || (h.host === hostname() && !isAlive(h.pid))
          })
          if (!stale) {
            const h = Option.getOrThrow(holder)
            return yield* new WatcherBusy({ message: `Box "${box}" already has a watcher (pid ${h.pid} on ${h.host}); use "tail --keep" for a read-only view` })
          }
          yield* fs.remove(file).pipe(Effect.ignore)
          won = yield* tryCreate
          if (!won) return yield* new WatcherBusy({ message: `Box "${box}": another watcher took the lock first` })
        }
        // Two watchers taking over the same stale lock at once: the loser sees a different nonce and gives up.
        const owned = Effect.map(readLock(file), (l) => Option.isSome(l) && l.value.nonce === nonce)
        yield* Effect.sleep(30)
        if (!(yield* owned)) return yield* new WatcherBusy({ message: `Box "${box}": another watcher took the lock first` })
        const beat = Effect.gen(function*() {
          if (!(yield* owned)) return yield* new WatcherBusy({ message: `Box "${box}": lost the watcher lock` })
          yield* writeAtomic(file, body(yield* Clock.currentTimeMillis))
        })
        yield* Effect.addFinalizer(() => Effect.gen(function*() {
          if (yield* owned) yield* fs.remove(file).pipe(Effect.ignore)
        }).pipe(Effect.ignore))
        yield* beat.pipe(Effect.repeat(Schedule.spaced(settings.heartbeatMs)), Effect.forkScoped)
      })

      const stopBlocks = Effect.fn("Presence.stopBlocks")(function*(box: string) {
        const text = yield* readText(yield* fileIn(box, ".stop-blocks"))
        const n = Number(Option.getOrElse(text, () => "0"))
        return Number.isFinite(n) ? n : 0
      })

      const setStopBlocks = Effect.fn("Presence.setStopBlocks")(function*(box: string, n: number) {
        yield* writeAtomic(yield* fileIn(box, ".stop-blocks"), String(n))
      })

      return Presence.of({ setState, isBusy, lastSeen, unwatchedWarning, lock, stopBlocks, setStopBlocks })
    })
  )
}

// ---------------------------------------------------------------------------
/// The watcher
// ---------------------------------------------------------------------------

export interface WakeEvent {
  readonly box: string
  /** Delivered in full and filed. */
  readonly messages: ReadonlyArray<Message>
  /** Left unread. */
  readonly more: number
  /** Head of a message too big for the cap, left unread. */
  readonly truncated: { readonly id: string; readonly from: string; readonly head: string } | undefined
  readonly urgent: boolean
}

const monotonicMs = Effect.map(Clock.monotonicTimeNanos, (n) => Number(n / 1_000_000n))

type PairWakes = Ref.Ref<Map<string, Array<number>>>

/**
 * One box's wake logic. Tracks when this process first saw each message and the box's last wake; the pair-wake
 * history is passed in, so the server shares one across every box (rule 5 needs the global view).
 */
const makeStepper = Effect.fnUntraced(function*(box: string, pairs: PairWakes) {
  const mailbox = yield* Mailbox
  const presence = yield* Presence
  const settings = yield* WakeConfig
  const observed = yield* Ref.make(new Map<string, number>())
  const lastWake = yield* Ref.make<number | undefined>(undefined)

  return Effect.gen(function*() {
    const now = yield* monotonicMs
    const unread = yield* mailbox.peek(box)
    const seen = yield* Ref.updateAndGet(observed, (prev) => {
      const next = new Map<string, number>()
      for (const m of unread) next.set(m.id, prev.get(m.id) ?? now)
      return next
    })
    const byId = new Map(unread.map((m) => [m.id, m]))
    const pending: Array<PendingMail> = unread.map((m) => ({
      id: m.id, from: m.from, urgent: isUrgent(m), ack: isAck(m), chars: m.text.length, observedAt: seen.get(m.id)!
    }))
    const decision = plan({
      now, box, pending, lastWakeAt: yield* Ref.get(lastWake), pairWakes: yield* Ref.get(pairs),
      busy: yield* presence.isBusy(box), settings
    })
    if (decision._tag === "Hold") return Option.none<WakeEvent>()
    // Rule 6: claim files each message once; anything another reader took meanwhile simply isn't shown.
    const messages = yield* mailbox.claim(box, decision.ids)
    const big = decision.truncated === undefined ? undefined : byId.get(decision.truncated)
    if (messages.length === 0 && big === undefined) return Option.none<WakeEvent>()
    const woken = new Set([...messages, ...(big ? [big] : [])].map((m) => pairKey(box, m.from)))
    yield* Ref.set(lastWake, now)
    yield* Ref.update(pairs, (prev) => {
      const next = new Map(prev)
      for (const p of woken) next.set(p, [...(next.get(p) ?? []).filter((t) => now - t < settings.pairWindowMs), now])
      return next
    })
    return Option.some<WakeEvent>({
      box,
      messages,
      more: decision.more,
      truncated: big === undefined ? undefined : { id: big.id, from: big.from, head: big.text.slice(0, settings.maxChars) },
      urgent: decision.urgent
    })
  })
})

/** Ticks on every file event under `dir` and on every poll interval (Windows can miss file events). */
const ticks = (fs: FileSystem.FileSystem, dir: string, poll: Duration.Duration, recursive = false) =>
  Stream.merge(
    fs.watch(dir, { recursive }).pipe(Stream.as(undefined), Stream.catch(() => Stream.empty)),
    Stream.fromSchedule(Schedule.spaced(poll)).pipe(Stream.as(undefined))
  )

/**
 * Watches one box directly, in this process, and emits a WakeEvent whenever the rules say the owner should be woken.
 * Holds the box's watcher lock for the stream's lifetime. The server (WakeHub) does the same for many boxes at once.
 */
export const watch = (box: string): Stream.Stream<WakeEvent, MailError | WatcherBusy, Mailbox | Presence | WakeConfig | FileSystem.FileSystem> =>
  Stream.unwrap(Effect.gen(function*() {
    const mailbox = yield* Mailbox
    const presence = yield* Presence
    const fs = yield* FileSystem.FileSystem
    const dir = yield* mailbox.boxPath(box)
    yield* presence.lock(box)
    const step = yield* makeStepper(box, yield* Ref.make(new Map<string, Array<number>>()))
    return Stream.concat(Stream.make(undefined), ticks(fs, dir, mailbox.config.pollInterval)).pipe(
      Stream.mapEffect(() => step, { concurrency: 1 }),
      Stream.filter(Option.isSome),
      Stream.map((o) => o.value)
    )
  }))

/**
 * The shared wake engine behind `agent-mail serve`: one filesystem watch over the whole root, every wake rule applied
 * centrally, and a registry of subscribed boxes (one subscriber per box).
 */
export class WakeHub extends Context.Service<WakeHub, {
  /**
   * Registers a box for the scope and returns its wakes. Fails with WatcherBusy if the box already has a watcher
   * (on this server, or a direct watcher in another process).
   */
  readonly subscribe: (box: string) => Effect.Effect<Stream.Stream<WakeEvent, MailError>, MailError | WatcherBusy, import("effect").Scope.Scope>
  readonly stats: Effect.Effect<{ readonly subscribers: ReadonlyArray<string>; readonly fsWatches: number; readonly passes: number; readonly lastError?: string }>
}>()("agent-mail/WakeHub") {
  static readonly layer = Layer.effect(
    WakeHub,
    Effect.gen(function*() {
      const mailbox = yield* Mailbox
      const presence = yield* Presence
      const settings = yield* WakeConfig
      const fs = yield* FileSystem.FileSystem
      const withEngine = <A, E>(effect: Effect.Effect<A, E, Mailbox | Presence | WakeConfig>) =>
        effect.pipe(
          Effect.provideService(Mailbox, mailbox),
          Effect.provideService(Presence, presence),
          Effect.provideService(WakeConfig, settings)
        )
      const root = mailbox.config.root
      yield* fs.makeDirectory(root, { recursive: true }).pipe(Effect.mapError((e) => new MailError({ message: e.message })))

      const pairs: PairWakes = yield* Ref.make(new Map<string, Array<number>>())
      interface Sub {
        readonly step: Effect.Effect<Option.Option<WakeEvent>, MailError>
        readonly queue: Queue.Queue<WakeEvent, MailError | Cause.Done>
      }
      const subs = new Map<string, Sub | "starting">()
      let fsWatches = 0
      let passes = 0
      let lastError: string | undefined

      const pass = Effect.suspend(() => Effect.forEach([...subs.entries()], ([box, sub]) =>
        sub === "starting"
          ? Effect.void
          : sub.step.pipe(
            Effect.flatMap((o) => Option.isSome(o) ? Queue.offer(sub.queue, o.value) : Effect.void),
            Effect.catchCause((cause) => Effect.sync(() => { lastError = `box ${box}: ${String(cause)}` }))
          ), { discard: true })).pipe(Effect.tap(() => Effect.sync(() => { passes++ })))

      yield* Effect.sync(() => { fsWatches++ })
      yield* ticks(fs, root, mailbox.config.pollInterval, true).pipe(
        Stream.runForEach(() => pass),
        Effect.forkScoped
      )

      const subscribe = (box: string) =>
        Effect.gen(function*() {
          if (subs.has(box)) {
            return yield* new WatcherBusy({ message: `Box "${box}" already has a watcher (on this server)` })
          }
          subs.set(box, "starting")
          yield* Effect.addFinalizer(() => Effect.sync(() => subs.delete(box)))
          // The same lock file as a direct watcher, so the server and a fallback watcher never both run for a box.
          yield* presence.lock(box)
          const queue = yield* Queue.unbounded<WakeEvent, MailError | Cause.Done>()
          const step = yield* withEngine(makeStepper(box, pairs))
          subs.set(box, { step: withEngine(step), queue })
          return Stream.fromQueue(queue)
        })

      return WakeHub.of({
        subscribe,
        stats: Effect.sync(() => ({ subscribers: [...subs.keys()], fsWatches, passes, ...(lastError ? { lastError } : {}) }))
      })
    })
  )
}

/** Text form of a wake, for a Monitor or a terminal. */
export const formatWake = (event: WakeEvent, render: (m: Message) => string): string => {
  const parts = [
    `=== agent-mail wake: ${event.box}, ${event.messages.length} message(s)${event.urgent ? " (urgent)" : ""}`,
    ...event.messages.map((m) => `--- ${m.from}: ${subjectOf(m)}${m.priority === "urgent" ? " [urgent]" : ""}\n${render(m)}`)
  ]
  if (event.truncated) {
    parts.push(`--- ${event.truncated.id} (from ${event.truncated.from}, too long: first ${event.truncated.head.length} chars, still unread)\n${event.truncated.head}`)
  }
  if (event.more > 0) parts.push(`${event.more} more, read your box`)
  return parts.join("\n")
}
