#!/usr/bin/env node
// The entry point: the only place the Node platform layers are provided.
import { NodeCrypto, NodeRuntime, NodeServices } from "@effect/platform-node"
import { Effect, Layer, Logger } from "effect"
import { FetchHttpClient } from "effect/http"
import { cli } from "./Cli.ts"
import * as NodeHost from "./platform/NodeHost.ts"

const platform = Layer.mergeAll(NodeServices.layer, NodeHost.layer, NodeCrypto.layer, FetchHttpClient.layer)

cli.pipe(
  Effect.provide(platform),
  // stdout carries MCP JSON-RPC and wake lines; logs go to stderr.
  Effect.provideService(Logger.LogToStderr, true),
  NodeRuntime.runMain
)
