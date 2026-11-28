# agent-mail: agent instructions

TypeScript on Effect 4 (`effect` 4.x, `@effect/platform-node`). Before writing Effect code, read
`node_modules/effect/CLAUDE.md` and the `ai-docs` it links; check names against `node_modules/effect/dist/*.d.ts`
(Effect 4 names differ from v3: `Schema.decodeUnknownEffect`, `Effect.catch`, `Context.Service`, `Option.fromNullishOr`).

Checks, all green before every commit: `pnpm check` (= `tsc --noEmit` with the Effect language-service diagnostics as
errors, `node scripts/effect-gate.ts`, unit tests); `pnpm check:all` adds the integration tests and runs before publish
and in CI. Never commit with a failing gate; never quiet the checker with `as`.

Tests: rules and timings are unit tests (`test/unit`, `it.effect`) over the in-memory FileSystem
(`test/support/MemoryFileSystem.ts`) with `TestClock.adjust`, never real waiting. Only what needs real files or
processes goes in `test/integration`, with timings shrunk through the environment and conditions polled
(`eventually`), never fixed sleeps. The gate holds tests to the time, env, logging, JSON, exception and promise rules.

## Effect rules (src/)

Search Effect before writing TypeScript: if an Effect module does it (Schema, Option, Array, Record, String, Match,
Predicate, Clock, DateTime, Random, Config, Schedule, Stream, Scope), use it. Write your own only when none fits, and
say why in one comment line.

- **Services.** `class X extends Context.Service<X, XShape>()("agent-mail/X")`. One `layer` (Live), and a `Test`
  layer backed by a `Ref` state where a test needs one. No module-level singletons, no exported free functions that do I/O.
- **Platform.** All file, path, OS and process access goes through Effect services: `FileSystem.FileSystem`,
  `Path.Path`, `ChildProcessSpawner` (effect/process), sockets via `@effect/platform-node` `NodeSocket` /
  `NodeSocketServer`, and the `Host` service (hostname, home, tmp, pid, cwd, platform, argv, stdin, exit code) with
  `layer` and `layerTest`. Never import `node:fs`, `node:path`, `node:os`, `node:child_process`, `node:net`,
  `node:crypto` in src/. Node layers are provided once, at the entry (`src/bin.ts`).
- **Run boundary.** Every method returns `Effect`. Only entry points (`src/bin.ts`, tests) call `Effect.run*` /
  `NodeRuntime.runMain`. No `async`/`await`/`Promise` in src/; wrap foreign promises once with `Effect.tryPromise`.
- **Errors.** Typed tagged errors (`Schema.TaggedError`) in the error channel. No `throw`, no `try/catch`, no
  `Error` subclasses, no catch-all that turns errors into `undefined`.
- **Data in.** Every value from outside (files, env, JSON, CLI args, stdin, sockets) is decoded by a `Schema`.
  No `JSON.parse`, no `as`, no `as any`, no hand-written type guards that a Schema can express.
- **Absence.** `Option`, not `null`/`undefined`/`-1` sentinels. `Option.fromNullishOr` at the edge.
- **Immutable.** `readonly` everywhere. No `let`, no `push`, no mutating a `Record` built in a loop: fold with
  `Array.reduce` / `Array.map` / `Record.fromEntries`. No `for` loops in src/. Mutable state lives in a `Ref`.
- **Branching.** `Match` (exhaustive) for tagged unions and string keys; no `switch` with `default`.
- **Time, randomness, env, logs.** `Clock`/`DateTime`, `Random`, `Config`, `Effect.log*` (and `Console` for a
  CLI's own output). Never `Date.now`, `new Date`, `Math.random`, `process.env`, `console.*`, `setTimeout`.
- **Resources.** `Effect.acquireRelease` / `Scope` for anything opened; fibers via `Effect.fork*` inside a scope.
- **Generators.** `Effect.fn("X.method")(function* …)` for service methods (named span for free).
  `return yield*` when failing; never a bare `yield` of an Effect.
- **Escape hatch.** A line that must break a rule ends with `// effect-ok: <reason>`. The gate counts them; keep
  the count going down.
