import { NodeCrypto, NodeServices } from "@effect/platform-node"
import { Layer, Schema } from "effect"
import * as NodeHost from "../../src/platform/NodeHost.ts"

/** The same platform layers the entry point provides. */
export const platform = Layer.mergeAll(NodeServices.layer, NodeHost.layer, NodeCrypto.layerDigest)

/** JSON text for fixture files (tests write lock/state files by hand). */
export const toJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown))
