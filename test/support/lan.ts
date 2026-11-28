import { NodeCrypto, NodePath } from "@effect/platform-node"
import { Context, Effect, Layer, Schema } from "effect"
import { TestClock } from "effect/testing"
import { Host } from "../../src/Host.ts"
import { MailConfig, Mailbox } from "../../src/Mailbox.ts"
import { Identity } from "../../src/lan/Crypto.ts"
import { LanNode } from "../../src/lan/Node.ts"
import { LanStore } from "../../src/lan/Store.ts"
import { LanTransport, MemoryLan } from "../../src/lan/Transport.ts"
import { Discovery, LanNet, MemoryMulticast } from "../../src/lan/Discovery.ts"
import type { Endpoint } from "../../src/lan/Wire.ts"
import * as MemoryFileSystem from "./MemoryFileSystem.ts"
import { noSpawner } from "./layers.ts"

/** Shared by every node in a test: one in-memory disk (each node has its own root), one in-memory LAN, real crypto. */
export const lanWorld = Layer.mergeAll(MemoryLan.layer, MemoryMulticast.layer, MemoryFileSystem.layer, NodePath.layer, NodeCrypto.layer, Host.layerTest(), noSpawner)

export interface TestNode {
  readonly alias: string
  readonly endpoint: Endpoint
  readonly node: LanNode["Service"]
  readonly mailbox: Mailbox["Service"]
  readonly store: LanStore["Service"]
  readonly identity: Identity["Service"]
  readonly discovery: Discovery["Service"]
}

/** Builds a node (own root, own identity, LAN enabled) for the scope and puts it on the in-memory LAN. */
export const makeNode = (alias: string, port = 53320) =>
  Effect.gen(function*() {
    const endpoint: Endpoint = { host: alias, port }
    const lan = yield* MemoryLan
    const multicast = yield* MemoryMulticast
    const services = Discovery.layer.pipe(
      Layer.provideMerge(LanNode.layer),
      Layer.provideMerge(Layer.mergeAll(Mailbox.layer, LanStore.layer, Identity.layerGenerated)),
      Layer.provideMerge(Layer.mergeAll(
        MailConfig.make({ root: `/${alias}`, pollInterval: 100 }),
        Layer.succeed(LanTransport, lan.transport(endpoint)),
        Layer.succeed(LanNet, multicast.net(alias))
      ))
    )
    const context = yield* Layer.build(services)
    const node = Context.get(context, LanNode)
    const store = Context.get(context, LanStore)
    yield* store.setConfig({ enabled: true, alias, port })
    yield* lan.register(endpoint, node.handlers)
    return {
      alias,
      endpoint,
      node,
      mailbox: Context.get(context, Mailbox),
      store,
      identity: Context.get(context, Identity),
      discovery: Context.get(context, Discovery)
    } satisfies TestNode
  })

/**
 * Polls `condition` while forked work finishes: signing and key agreement run on WebCrypto, which completes on the real
 * event loop, not on the TestClock. Each round steps the clock 1 ms and yields a few real ms. Fails after 200 rounds.
 */
export class NeverHappened extends Schema.TaggedError<NeverHappened>()("NeverHappened", { label: Schema.String }) {}

export const until = <E, R>(label: string, condition: Effect.Effect<boolean, E, R>): Effect.Effect<void, E | NeverHappened, R> =>
  Effect.gen(function*() {
    const go = (round: number): Effect.Effect<void, E | NeverHappened, R> =>
      Effect.flatMap(condition, (ok) =>
        ok ? Effect.void
        : round >= 200 ? Effect.fail(new NeverHappened({ label }))
        : TestClock.adjust("1 millis").pipe(Effect.andThen(TestClock.withLive(Effect.sleep("2 millis"))), Effect.andThen(go(round + 1))))
    return yield* go(0)
  })

/** Pairs two nodes the way people do it: request on one, match the code, click Accept on the other. */
export const pairNodes = (requester: TestNode, receiver: TestNode) =>
  Effect.gen(function*() {
    const { info, code } = yield* requester.node.requestPair(receiver.endpoint)
    const waiting = yield* Effect.forkChild(requester.node.awaitPaired(receiver.endpoint, info, "5 minutes"))
    const pending = yield* receiver.node.pending
    yield* receiver.node.accept(requester.alias)
    return { code, pendingCode: pending.find((p) => p.alias === requester.alias)?.code, waiting }
  })
