// The node's HTTP server on Node (an edge: the only place that imports node:http).
import { createServer } from "node:http"
import { NodeHttpServer } from "@effect/platform-node"
import { Layer } from "effect"
import { HttpRouter } from "effect/http"
import { routes } from "../lan/Http.ts"

/** Serves the node's routes on every interface at `port` (the source filter in routes keeps it to private networks). */
export const serverLayer = (port: number) =>
  HttpRouter.serve(routes, { disableLogger: true, disableListenLog: true }).pipe(
    Layer.provide(NodeHttpServer.layer(createServer, { port, host: "0.0.0.0" }))
  )
