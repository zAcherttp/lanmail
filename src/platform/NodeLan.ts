// The node's HTTP server and multicast socket on Node (an edge: the only place that imports node:http and node:os
// interfaces).
import { createServer } from "node:http"
import { networkInterfaces } from "node:os"
import { NodeDatagramSocket, NodeHttpServer } from "@effect/platform-node"
import { Array as Arr, Effect, Layer, Result, Stream } from "effect"
import { HttpRouter } from "effect/http"
import * as NetAddress from "effect/net/NetAddress"
import { LanError } from "../lan/Crypto.ts"
import { isVirtualInterface, LanNet, MULTICAST_GROUP, type NetInterface } from "../lan/Discovery.ts"
import { routes } from "../lan/Http.ts"

/** Serves the node's routes on every interface at `port` (the source filter in routes keeps it to private networks). */
export const serverLayer = (port: number) =>
  HttpRouter.serve(routes, { disableLogger: true, disableListenLog: true }).pipe(
    Layer.provide(NodeHttpServer.layer(createServer, { port, host: "0.0.0.0" }))
  )

const decoder = new TextDecoder()

const listInterfaces = Effect.sync((): ReadonlyArray<NetInterface> =>
  Arr.flatMap(Object.entries(networkInterfaces()), ([name, addresses]) =>
    Arr.flatMap(addresses ?? [], (a) =>
      a.family === "IPv4" && !a.internal ? [{ name, address: a.address, virtual: isVirtualInterface(name) }] : [])))

/**
 * The live multicast channel: one UDP socket bound to `port` (shared with other nodes on this machine), TTL 1, joined to
 * the group on every LAN interface (or the default one when none can be joined).
 */
export const layerLanNet = Layer.succeed(LanNet, LanNet.of({
  interfaces: listInterfaces,
  open: (port) =>
    Effect.gen(function*() {
      const toLan = (what: string) => (e: unknown) => new LanError({ message: `${what}: ${e instanceof Error ? e.message : String(e)}` })
      const group = yield* Result.match(NetAddress.ipv4FromString(MULTICAST_GROUP), {
        onFailure: (e) => Effect.fail(toLan("Bad multicast group")(e)),
        onSuccess: (ip) => NetAddress.isMulticast(ip) ? Effect.succeed(ip) : Effect.fail(new LanError({ message: "Not a multicast group" }))
      })
      const target = yield* Result.match(NetAddress.inetAddressV4(group, port), {
        onFailure: (e) => Effect.fail(toLan("Bad multicast address")(e)),
        onSuccess: Effect.succeed
      })
      const socket = yield* NodeDatagramSocket.make({
        bind: { address: "0.0.0.0", port },
        family: "ipv4",
        reuseAddress: true,
        multicast: { ttl: 1, loopback: true }
      })
      const reader = yield* socket.reader.pipe(Effect.mapError(toLan(`Cannot listen on UDP ${port}`)))
      const writer = yield* socket.writer
      const lan = Arr.filter(yield* listInterfaces, (i) => !i.virtual)
      const joined = yield* Effect.forEach(lan, (i) =>
        Result.match(NetAddress.ipv4FromString(i.address), {
          onFailure: () => Effect.succeed(false),
          onSuccess: (ip) => reader.joinMulticast({ group, interface: ip }).pipe(Effect.as(true), Effect.orElseSucceed(() => false))
        }))
      if (!Arr.some(joined, (j) => j)) {
        yield* reader.joinMulticast({ group }).pipe(Effect.mapError(toLan("Cannot join the multicast group")))
      }
      return {
        send: (text: string) => writer.write({ payload: text, address: target }).pipe(Effect.mapError(toLan("Cannot announce"))),
        incoming: Stream.fromIterableEffectRepeat(reader.pull.pipe(Effect.mapError(toLan("Multicast read failed")))).pipe(
          Stream.map((d) => ({ text: decoder.decode(d.payload), host: NetAddress.formatIp(d.address.address) }))
        )
      }
    })
}))

