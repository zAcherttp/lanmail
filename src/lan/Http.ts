import { Duration, Effect, Layer, Option, Schema, String as Str } from "effect"
import { HttpClient, HttpClientRequest, HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http"
import { Envelope, LanError } from "./Crypto.ts"
import { LanNode } from "./Node.ts"
import { LanTransport } from "./Transport.ts"
import { DeliverResult, type Endpoint, Info, PairAnswer, PairRequest, UnpairNotice, UnpairResult } from "./Wire.ts"

const BASE = "/lanmail/v1"
const TIMEOUT = Duration.seconds(5)

const json = <S extends Schema.Top>(schema: S) => Schema.fromJsonString(schema)
const fail = (what: string) => (e: unknown) => new LanError({ message: `${what}: ${e instanceof Error ? e.message : String(e)}` })

/** IPv6-mapped IPv4 ("::ffff:10.0.0.2") to plain IPv4. */
export const plainAddress = (address: string) => Str.replace(/^::ffff:/, "")(address)

/**
 * Only loopback, private (RFC 1918), link-local and tailnet/CGNAT (100.64.0.0/10) sources may talk to a node, like
 * t3code's privateNetworkOnly. Everything else is refused before any handler runs.
 */
export const isPrivateAddress = (address: string) => {
  const a = plainAddress(address)
  const v4 = /^(\d+)\.(\d+)\.(\d+)\.(\d+)$/.exec(a)
  if (v4) {
    const [first, second] = [Number(v4[1]), Number(v4[2])]
    return first === 127 || first === 10 || (first === 172 && second >= 16 && second <= 31) || (first === 192 && second === 168) ||
      (first === 169 && second === 254) || (first === 100 && second >= 64 && second <= 127)
  }
  const lower = Str.toLowerCase(a)
  return lower === "::1" || Str.startsWith("fe80:")(lower) || Str.startsWith("fc")(lower) || Str.startsWith("fd")(lower)
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

/** The live transport: JSON over HTTP to the other node's port, every body decoded by its Schema. */
export const layerHttpTransport = Layer.effect(
  LanTransport,
  Effect.gen(function*() {
    const client = yield* HttpClient.HttpClient
    const url = (to: Endpoint, path: string) => `http://${Str.includes(":")(to.host) ? `[${to.host}]` : to.host}:${to.port}${BASE}${path}`
    const call = <A>(request: HttpClientRequest.HttpClientRequest, schema: Schema.Codec<A, string>) =>
      client.execute(request).pipe(
        Effect.flatMap((response) => response.text),
        Effect.flatMap((text) => Schema.decodeUnknownEffect(schema)(text)),
        Effect.timeout(TIMEOUT),
        Effect.mapError(fail(`${request.method} ${request.url}`))
      )
    const post = <I, A>(to: Endpoint, path: string, body: I, input: Schema.Codec<I, string>, output: Schema.Codec<A, string>) =>
      Schema.encodeEffect(input)(body).pipe(
        Effect.mapError(fail("Cannot encode request")),
        Effect.flatMap((text) => call(HttpClientRequest.post(url(to, path)).pipe(HttpClientRequest.bodyText(text, "application/json")), output))
      )
    return LanTransport.of({
      info: (to) => call(HttpClientRequest.get(url(to, "/info")), json(Info)),
      pair: (to, request) => post(to, "/pair", request, json(PairRequest), json(PairAnswer)),
      pairStatus: (to, fp) => call(HttpClientRequest.get(url(to, `/pair/${fp}`)), json(PairAnswer)),
      deliver: (to, envelope) => post(to, "/deliver", envelope, json(Envelope), json(DeliverResult)),
      unpair: (to, notice) => post(to, "/unpair", notice, json(UnpairNotice), json(UnpairResult))
    })
  })
)

// ---------------------------------------------------------------------------
// Server routes
// ---------------------------------------------------------------------------

const respond = <A>(schema: Schema.Codec<A, string>, status = 200) => (body: A) =>
  Schema.encodeEffect(schema)(body).pipe(
    Effect.map((text) => HttpServerResponse.text(text, { status, contentType: "application/json" })),
    Effect.orElseSucceed(() => HttpServerResponse.text("encoding failed", { status: 500 }))
  )
const problem = (status: number, message: string) => Effect.succeed(HttpServerResponse.text(message, { status }))

/** The request's source address, refusing anything outside private networks. */
const source = Effect.gen(function*() {
  const request = yield* HttpServerRequest.HttpServerRequest
  const address = Option.getOrElse(request.remoteAddress ?? Option.none(), () => "")
  return isPrivateAddress(address) ? Option.some(plainAddress(address)) : Option.none()
})

const body = <A>(schema: Schema.Codec<A, string>) =>
  Effect.flatMap(Effect.service(HttpServerRequest.HttpServerRequest), (r) => r.text).pipe(
    Effect.flatMap((text) => Schema.decodeUnknownEffect(schema)(text)),
    Effect.option
  )

const guarded = <E, R>(handler: (from: string) => Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>) =>
  source.pipe(
    Effect.flatMap(Option.match({ onNone: () => problem(403, "lanmail: private networks only"), onSome: handler })),
    Effect.catch((e) => problem(500, `lanmail: ${String(e)}`))
  )

/** The node's HTTP routes, under /lanmail/v1. */
export const routes = Layer.unwrap(Effect.gen(function*() {
  const node = yield* LanNode
  const h = node.handlers
  return Layer.mergeAll(
    HttpRouter.add("GET", `${BASE}/info`, guarded(() => Effect.flatMap(h.info, respond(json(Info))))),
    HttpRouter.add("POST", `${BASE}/pair`, guarded((from) =>
      Effect.flatMap(body(json(PairRequest)), Option.match({
        onNone: () => problem(400, "bad pair request"),
        onSome: (request) => Effect.flatMap(h.pair(request, from), respond(json(PairAnswer)))
      })))),
    HttpRouter.add("GET", `${BASE}/pair/:fingerprint`, guarded(() =>
      Effect.flatMap(HttpRouter.params, (params) =>
        Effect.flatMap(h.pairStatus(params.fingerprint ?? ""), respond(json(PairAnswer)))))),
    HttpRouter.add("POST", `${BASE}/deliver`, guarded((from) =>
      Effect.flatMap(body(json(Envelope)), Option.match({
        onNone: () => problem(400, "bad envelope"),
        onSome: (envelope) =>
          Effect.flatMap(h.deliver(envelope, from), (result) =>
            respond(json(DeliverResult), result.status === "stored" ? 202 : result.status === "duplicate" ? 208 : 403)(result))
      })))),
    HttpRouter.add("POST", `${BASE}/unpair`, guarded(() =>
      Effect.flatMap(body(json(UnpairNotice)), Option.match({
        onNone: () => problem(400, "bad unpair notice"),
        onSome: (notice) => Effect.flatMap(h.unpair(notice), respond(json(UnpairResult)))
      }))))
  )
}))
