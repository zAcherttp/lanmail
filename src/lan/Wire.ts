import { Schema } from "effect"
import { Envelope } from "./Crypto.ts"

/** Everything a node says about itself. */
export const Info = Schema.Struct({
  lanmail: Schema.Literal(1),
  alias: Schema.String,
  fingerprint: Schema.String,
  signingKey: Schema.String,
  encryptionKey: Schema.String,
  port: Schema.Number
})
export type Info = typeof Info.Type

/** A pairing request: the requester's public identity and where to reach it. */
export const PairRequest = Schema.Struct({
  lanmail: Schema.Literal(1),
  alias: Schema.String,
  signingKey: Schema.String,
  encryptionKey: Schema.String,
  port: Schema.Number
})
export type PairRequest = typeof PairRequest.Type

/** The state of a pairing request, as the receiving node sees it. "accepted" carries the node's info, signed. */
export const PairAnswer = Schema.Struct({
  state: Schema.Literals(["pending", "accepted", "unknown"]),
  info: Schema.optional(Info),
  sig: Schema.optional(Schema.String)
})
export type PairAnswer = typeof PairAnswer.Type

export const DeliverResult = Schema.Struct({
  status: Schema.Literals(["stored", "duplicate", "refused"]),
  reason: Schema.optional(Schema.String)
})
export type DeliverResult = typeof DeliverResult.Type

/** "Stop sending to me": signed by the node that unpaired, so only it can send it. */
export const UnpairNotice = Schema.Struct({
  lanmail: Schema.Literal(1),
  from: Schema.String,
  to: Schema.String,
  at: Schema.Number,
  sig: Schema.String
})
export type UnpairNotice = typeof UnpairNotice.Type
export const unpairText = (n: Omit<UnpairNotice, "sig">) => `lanmail-unpair|${n.from}|${n.to}|${n.at}`

export const UnpairResult = Schema.Struct({ status: Schema.Literals(["removed", "ignored"]) })
export type UnpairResult = typeof UnpairResult.Type

export { Envelope }

/** What an "accepted" answer signs: both fingerprints, so it can't be replayed for another pair. */
export const acceptanceText = (acceptor: string, requester: string) => `lanmail-pair-accepted|${acceptor}|${requester}`

export interface Endpoint {
  readonly host: string
  readonly port: number
}

export const DEFAULT_PORT = 53320
