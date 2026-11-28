import { assert, describe, it } from "@effect/vitest"
import { Array as Arr, Effect, FileSystem, Option, Path, Random, Ref, Schema, String as Str } from "effect"
import { eventually, runCli, startCli, tempDir } from "../support/cli.ts"
import { platform } from "../support/platform.ts"

const ServerFile = Schema.Struct({ pid: Schema.Number })

/** A machine: its own root, its own identity folder, its own port. Its server (the node) is killed after the test. */
const machine = (alias: string, port: number, discoveryPort = port + 1000) =>
  Effect.gen(function*() {
    const root = yield* tempDir(`lanmail-${alias}-`)
    const identity = yield* tempDir(`lanmail-id-${alias}-`)
    const env = { LANMAIL_ROOT: root, LANMAIL_IDENTITY_DIR: identity, LANMAIL_LAN_DISCOVERY_PORT: String(discoveryPort) }
    const cli = (args: ReadonlyArray<string>, box?: string) => runCli(args, box === undefined ? env : { ...env, LANMAIL_BOX: box })
    yield* Effect.addFinalizer(() =>
      Effect.gen(function*() {
        const fs = yield* FileSystem.FileSystem
        const path = yield* Path.Path
        const text = yield* fs.readFileString(path.join(root, ".server"))
        const { pid } = yield* Schema.decodeUnknownEffect(Schema.fromJsonString(ServerFile))(text)
        yield* Effect.try(() => process.kill(pid)) // effect-ok: stop the node this test started
      }).pipe(Effect.ignore))
    return { alias, port, root, env, cli }
  })

type Machine = Effect.Success<ReturnType<typeof machine>>
const nodeUp = (m: Machine) =>
  Effect.map(m.cli(["server", "status"]), (r) => Str.includes('"type":"status"')(r.stdout))

describe("LAN between two real nodes on 127.0.0.1", () => {
  it.live("enable, pair by Match and click, mail box@node both ways; an unpaired node's mail is refused", () =>
    Effect.gen(function*() {
      const base = yield* Random.nextIntBetween(41000, 59000)
      const pc = yield* machine("pc", base)
      const mac = yield* machine("mac", base + 1)
      const eve = yield* machine("eve", base + 2)
      for (const m of [pc, mac, eve]) {
        const out = yield* m.cli(["lan", "enable", "--alias", m.alias, "--port", String(m.port)])
        assert.include(out.stdout, `LAN on: this machine is "${m.alias}"`)
      }
      yield* eventually("three nodes up", Effect.map(Effect.all([nodeUp(pc), nodeUp(mac), nodeUp(eve)]), Arr.every((x) => x)), "30 seconds")

      // Match and click: pc asks, both show the same code, a person accepts on mac.
      const pairing = yield* startCli(["lan", "pair", `127.0.0.1:${mac.port}`], pc.env)
      yield* eventually("pc's code", Effect.map(Ref.get(pairing.lines), Arr.some(Str.startsWith("Code: "))), "20 seconds")
      const pcCode = Option.getOrThrow(Arr.findFirst(yield* Ref.get(pairing.lines), Str.startsWith("Code: "))).slice(6)
      const pending = (yield* mac.cli(["lan", "pending"])).stdout
      assert.include(pending, "pc")
      assert.include(pending, `code ${pcCode}`, "mac shows the same 6 digits")
      const refusedForAgents = yield* mac.cli(["lan", "accept", "pc", "--yes"])
      assert.notStrictEqual(refusedForAgents.exitCode, 0, "--yes alone is not enough")
      assert.include((yield* mac.cli(["lan", "accept", "pc", "--yes", "--i-am-human"])).stdout, 'Paired with "pc"')
      assert.strictEqual(yield* pairing.exitCode, 0)
      assert.isTrue(Arr.some(yield* Ref.get(pairing.lines), Str.includes('Paired with "mac"')))

      // pc -> lane@mac, delivered by pc's node, read on mac with the sender seen as bob@pc.
      yield* pc.cli(["send", "lane@mac", "hello over the LAN", "--subject", "hi"], "bob")
      yield* eventually("mail on mac", Effect.map(mac.cli(["peek"], "lane"), (r) => Str.includes("hello over the LAN")(r.stdout)), "20 seconds")
      const got = (yield* mac.cli(["read"], "lane")).stdout
      assert.include(got, "from bob@pc")
      assert.include(got, "[remote]")

      // And back: lane replies to bob@pc.
      yield* mac.cli(["send", "bob@pc", "hello back"], "lane")
      yield* eventually("the reply on pc", Effect.map(pc.cli(["peek"], "bob"), (r) => Str.includes("hello back")(r.stdout)), "20 seconds")
      assert.include((yield* pc.cli(["read"], "bob")).stdout, "from lane@mac")

      // lan add: a static address (these nodes use different discovery ports, so multicast can't join them).
      const added = (yield* pc.cli(["lan", "add", `127.0.0.1:${mac.port}`])).stdout
      assert.include(added, 'Found "mac"')
      assert.include((yield* pc.cli(["lan", "status"])).stdout, `static addresses: 127.0.0.1:${mac.port}`)

      // eve never paired with mac: her mail waits in her outbox, and mac stores nothing (refusal itself: unit tests).
      const evePairs = yield* eve.cli(["send", "lane@mac", "let me in"], "eve")
      assert.include(evePairs.stderr, 'not paired with "mac"')
      assert.notInclude((yield* mac.cli(["peek"], "lane")).stdout, "let me in")
      const fs = yield* FileSystem.FileSystem
      const path = yield* Path.Path
      assert.strictEqual((yield* fs.readDirectory(path.join(eve.root, ".lan", "outbox", "mac"))).length, 1)

      // Revocation: mac unpairs pc and tells it; pc drops mac at once.
      assert.include((yield* mac.cli(["lan", "forget", "pc"])).stdout, "was told (signed notice)")
      assert.include((yield* pc.cli(["lan", "status"])).stdout, "no paired machines")
    }).pipe(Effect.scoped, Effect.provide(platform)), 120_000)

  it.live("multicast discovery: nodes find each other, pair by name, and lan doctor reports them", () =>
    Effect.gen(function*() {
      const base = yield* Random.nextIntBetween(41000, 59000)
      const group = base + 3 // one shared UDP port, like 53320 on a real LAN, but private to this test run
      const pc = yield* machine("pc", base, group)
      const mac = yield* machine("mac", base + 1, group)
      for (const m of [pc, mac]) yield* m.cli(["lan", "enable", "--alias", m.alias, "--port", String(m.port)])
      yield* eventually("pc hears mac", Effect.map(pc.cli(["lan", "nearby"]), (r) => Str.includes("mac")(r.stdout)), "30 seconds")
      yield* eventually("mac hears pc", Effect.map(mac.cli(["lan", "nearby"]), (r) => Str.includes("pc")(r.stdout)), "30 seconds")

      const pairing = yield* startCli(["lan", "pair", "mac"], pc.env)
      yield* eventually("pc's code", Effect.map(Ref.get(pairing.lines), Arr.some(Str.startsWith("Code: "))), "20 seconds")
      assert.isTrue(Arr.some(yield* Ref.get(pairing.lines), Str.includes("(found on the LAN)")))
      yield* mac.cli(["lan", "accept", "pc", "--yes", "--i-am-human"])
      assert.strictEqual(yield* pairing.exitCode, 0)

      const doctor = (yield* pc.cli(["lan", "doctor"])).stdout
      assert.include(doctor, "ok    node running")
      assert.include(doctor, `ok    HTTP answers on port ${pc.port}`)
      assert.include(doctor, "node(s) heard nearby: mac")
      assert.include(doctor, "ok    mac reachable")
      assert.include((yield* pc.cli(["lan", "nearby"])).stdout, "paired")
    }).pipe(Effect.scoped, Effect.provide(platform)), 120_000)
})
