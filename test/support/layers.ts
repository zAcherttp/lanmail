import { NodeCrypto, NodePath } from "@effect/platform-node"
import { Effect, Layer, PlatformError, Ref, Stream } from "effect"
import { ChildProcessSpawner } from "effect/process"
import { Host, type HostShape } from "../../src/Host.ts"
import { MailConfig, Mailbox } from "../../src/Mailbox.ts"
import { Origin } from "../../src/Origin.ts"
import { Presence, type WakeEvent, WakeConfig, WakeHub, type WakeSettings } from "../../src/Wake.ts"
import * as MemoryFileSystem from "./MemoryFileSystem.ts"

export const ROOT = "/mail"

/** A spawner that never finds a program: unit tests don't run git. */
export const noSpawner = Layer.succeed(
  ChildProcessSpawner.ChildProcessSpawner,
  ChildProcessSpawner.make(() =>
    Effect.fail(PlatformError.systemError({ _tag: "NotFound", module: "test", method: "spawn", description: "no processes in unit tests" }))
  )
)

/** Platform for unit tests: in-memory files, a fixed host, no processes. Time is the TestClock of it.effect. */
export const memoryPlatform = (host: Partial<HostShape> = {}) =>
  Layer.mergeAll(MemoryFileSystem.layer, NodePath.layer, NodeCrypto.layerDigest, Host.layerTest(host), noSpawner)

export interface UnitOptions {
  readonly settings?: Partial<WakeSettings>
  readonly box?: string
  readonly host?: Partial<HostShape>
  /** Poll interval of watchers (default 100 ms); tests that span virtual minutes use a coarser one. */
  readonly pollMs?: number
}

/** Every service, over one in-memory file system. */
export const unitServices = (options: UnitOptions = {}) =>
  WakeHub.layer.pipe(
    Layer.provideMerge(Layer.mergeAll(Presence.layer, Origin.layer)),
    Layer.provideMerge(Mailbox.layer),
    Layer.provideMerge(Layer.mergeAll(
      MailConfig.make({ root: ROOT, pollInterval: options.pollMs ?? 100, ...(options.box === undefined ? {} : { box: options.box }) }),
      WakeConfig.make(options.settings ?? {})
    )),
    Layer.provideMerge(memoryPlatform(options.host))
  )

/** Collects a stream's wakes into a Ref in the background (for the scope). */
export const collect = <E, R>(stream: Stream.Stream<WakeEvent, E, R>) =>
  Effect.gen(function*() {
    const events = yield* Ref.make<ReadonlyArray<WakeEvent>>([])
    yield* stream.pipe(Stream.runForEach((e) => Ref.update(events, (a) => [...a, e])), Effect.forkScoped)
    return events
  })

export const send = (from: string, to: string | ReadonlyArray<string>, text: string, extra: { readonly priority?: "urgent"; readonly kind?: "ack" } = {}) =>
  Effect.flatMap(Effect.service(Mailbox), (m) => m.send({ from, to, text, ...extra }))
