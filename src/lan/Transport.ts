import { Context, Effect, Layer, Ref } from "effect"
import { type Envelope, LanError } from "./Crypto.ts"
import type { DeliverResult, Endpoint, Info, PairAnswer, PairRequest, UnpairNotice, UnpairResult } from "./Wire.ts"

/** What one node can ask another. The live layer is HTTP (Http.ts); the test layer connects nodes in memory. */
export interface LanHandlers {
  readonly info: Effect.Effect<Info, LanError>
  readonly pair: (request: PairRequest, from: string) => Effect.Effect<PairAnswer, LanError>
  readonly pairStatus: (fingerprint: string) => Effect.Effect<PairAnswer, LanError>
  readonly deliver: (envelope: Envelope, from: string) => Effect.Effect<DeliverResult, LanError>
  readonly unpair: (notice: UnpairNotice) => Effect.Effect<UnpairResult, LanError>
}

export class LanTransport extends Context.Service<LanTransport, {
  readonly info: (to: Endpoint) => Effect.Effect<Info, LanError>
  readonly pair: (to: Endpoint, request: PairRequest) => Effect.Effect<PairAnswer, LanError>
  readonly pairStatus: (to: Endpoint, fingerprint: string) => Effect.Effect<PairAnswer, LanError>
  readonly deliver: (to: Endpoint, envelope: Envelope) => Effect.Effect<DeliverResult, LanError>
  readonly unpair: (to: Endpoint, notice: UnpairNotice) => Effect.Effect<UnpairResult, LanError>
}>()("lanmail/lan/LanTransport") {}

/** An in-memory LAN for tests: nodes register their handlers under "host:port"; unregistered endpoints are offline. */
export class MemoryLan extends Context.Service<MemoryLan, {
  readonly register: (endpoint: Endpoint, handlers: LanHandlers) => Effect.Effect<void>
  readonly unregister: (endpoint: Endpoint) => Effect.Effect<void>
  /** A transport whose requests appear to come from `self`. */
  readonly transport: (self: Endpoint) => LanTransport["Service"]
}>()("lanmail/lan/MemoryLan") {
  static readonly layer = Layer.effect(
    MemoryLan,
    Effect.gen(function*() {
      const nodes = yield* Ref.make<ReadonlyMap<string, LanHandlers>>(new Map())
      const key = (e: Endpoint) => `${e.host}:${e.port}`
      const reach = (to: Endpoint) =>
        Effect.flatMap(Ref.get(nodes), (m) => {
          const handlers = m.get(key(to))
          return handlers === undefined ? Effect.fail(new LanError({ message: `${key(to)} is offline` })) : Effect.succeed(handlers)
        })
      return MemoryLan.of({
        register: (endpoint, handlers) => Ref.update(nodes, (m) => new Map([...m, [key(endpoint), handlers]])),
        unregister: (endpoint) => Ref.update(nodes, (m) => new Map([...m].filter(([k]) => k !== key(endpoint)))),
        transport: (self) =>
          LanTransport.of({
            info: (to) => Effect.flatMap(reach(to), (h) => h.info),
            pair: (to, request) => Effect.flatMap(reach(to), (h) => h.pair(request, self.host)),
            pairStatus: (to, fp) => Effect.flatMap(reach(to), (h) => h.pairStatus(fp)),
            deliver: (to, envelope) => Effect.flatMap(reach(to), (h) => h.deliver(envelope, self.host)),
            unpair: (to, notice) => Effect.flatMap(reach(to), (h) => h.unpair(notice))
          })
      })
    })
  )
}
