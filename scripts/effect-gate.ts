// Bare-TS gate: flags what the type checker can't see. Run: node scripts/effect-gate.ts (pnpm effect-gate).
// A line that must break a rule ends with "// effect-ok: <reason>"; the gate counts those escapes.
import { readdirSync, readFileSync, statSync } from "node:fs"
import { join } from "node:path"

const banned: ReadonlyArray<readonly [RegExp, string]> = [
  [/\bDate\.now\(|new Date\(/, "use Clock / DateTime"],
  [/\bMath\.random\(/, "use Random"],
  [/\bprocess\.env\b/, "use Config"],
  [/\bconsole\.\w+\(/, "use Effect.log* / Console"],
  [/\bsetTimeout\(|setInterval\(/, "use Effect.sleep / Schedule"],
  [/\bJSON\.parse\(/, "use Schema.fromJsonString"],
  [/\bthrow\b/, "fail with a tagged error"],
  [/\btry\s*\{/, "use Effect.try / Effect.tryPromise at the edge"],
  [/\basync\b|(?<!\.)\bawait\b|\bnew Promise\b/, "return Effect"],
  [/\bas any\b|: any\b/, "decode with Schema"],
  [/^\s*let\s/, "use const + fold"],
  [/^\s*for\s*\(/, "use Array.map / reduce / Effect.forEach"],
  [/\.push\(/, "build immutably"],
  [/from "node:(fs|path|os|child_process|net|crypto)"/, "use FileSystem / Path / Host / ChildProcessSpawner / Socket"],
  [/\bprocess\.(cwd|pid|argv|execPath|execArgv|stdin|stdout|exitCode|kill|platform)\b/, "use the Host service"]
]

/** Entry points may touch the process directly. */
const allowed = new Set([join("src", "bin.ts"), join("src", "platform", "NodeHost.ts")])

const walk = (dir: string): ReadonlyArray<string> =>
  readdirSync(dir).flatMap((name) => {
    const p = join(dir, name)
    return statSync(p).isDirectory() ? walk(p) : p.endsWith(".ts") && !p.endsWith(".test.ts") ? [p] : []
  })

const files = walk("src").filter((f) => !allowed.has(f))
const hits = files.flatMap((file) =>
  readFileSync(file, "utf8").split("\n").flatMap((line, i) =>
    line.includes("effect-ok:")
      ? []
      : banned.filter(([re]) => re.test(line)).map(([, fix]) => `${file}:${i + 1}: ${fix}: ${line.trim()}`)
  )
)
const escapes = files.reduce((n, f) => n + (readFileSync(f, "utf8").match(/effect-ok:/g)?.length ?? 0), 0)

hits.forEach((h) => console.error(h))
console.error(`effect-gate: ${hits.length} hits, ${escapes} escapes`)
process.exit(hits.length > 0 ? 1 : 0)
