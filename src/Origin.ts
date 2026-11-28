import { execFileSync } from "node:child_process"
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs"
import { hostname } from "node:os"
import { join } from "node:path"

/**
 * The origin trace a sender's tool stamps on each message ("origin-<key>" headers). Only facts the tool can see are
 * recorded; nothing is guessed. Session, transcript and turn come from the Claude Code hooks (`hook prompt` records
 * them per box) or from AGENT_MAIL_ORIGIN_* variables another harness sets.
 */
export interface OriginInput {
  /** "<harness>/<version> via agent-mail-<cli|mcp>/<version>". */
  readonly via: string
  /** The sender's box folder, for the session record the hooks keep there. */
  readonly boxDir?: string | undefined
  readonly cwd?: string | undefined
}

const SESSION_FILE = ".session"
const SESSION_FRESH_MS = 24 * 3_600_000

const gitCache = new Map<string, Record<string, string>>()
const git = (cwd: string, args: Array<string>) => {
  try {
    return execFileSync("git", args, { cwd, timeout: 2000, stdio: ["ignore", "pipe", "ignore"], encoding: "utf8", windowsHide: true }).trim()
  } catch {
    return ""
  }
}

/** repo (origin remote URL), branch and commit of the working folder, when it is a git checkout. */
export const gitOrigin = (cwd: string): Record<string, string> => {
  const cached = gitCache.get(cwd)
  if (cached) return cached
  const info: Record<string, string> = {}
  const commit = git(cwd, ["rev-parse", "HEAD"])
  if (commit) {
    info.commit = commit
    const branch = git(cwd, ["rev-parse", "--abbrev-ref", "HEAD"])
    if (branch) info.branch = branch
    const repo = git(cwd, ["remote", "get-url", "origin"])
    if (repo) info.repo = repo.replace(/\/\/[^/@]+@/, "//") // never record credentials embedded in a URL
  }
  gitCache.set(cwd, info)
  return info
}

export interface SessionRecord {
  readonly session?: string
  readonly transcript?: string
  readonly turn?: number
  readonly at: number
}

/** Called by `hook prompt`: remembers the Claude Code session for this box and counts its turns. */
export const recordSession = (boxDir: string, input: Record<string, unknown>, now = Date.now()) => {
  const session = typeof input.session_id === "string" ? input.session_id : undefined
  const transcript = typeof input.transcript_path === "string" ? input.transcript_path : undefined
  if (session === undefined && transcript === undefined) return
  const previous = readSession(boxDir)
  const turn = previous?.session === session && previous?.turn !== undefined ? previous.turn + 1 : 1
  const record: SessionRecord = { ...(session ? { session } : {}), ...(transcript ? { transcript } : {}), turn, at: now }
  const file = join(boxDir, SESSION_FILE)
  writeFileSync(file + ".tmp", JSON.stringify(record))
  renameSync(file + ".tmp", file)
}

export const readSession = (boxDir: string): SessionRecord | undefined => {
  const file = join(boxDir, SESSION_FILE)
  if (!existsSync(file)) return undefined
  try {
    return JSON.parse(readFileSync(file, "utf8")) as SessionRecord
  } catch {
    return undefined
  }
}

const clean = (value: string) => value.replace(/[\r\n]+/g, " ").trim()

export const originFor = (input: OriginInput, env: Record<string, string | undefined> = process.env, now = Date.now()) => {
  const cwd = input.cwd ?? process.cwd()
  const origin: Record<string, string> = {
    via: input.via,
    host: hostname(),
    pid: String(process.pid),
    cwd,
    ...gitOrigin(cwd)
  }
  const session = input.boxDir ? readSession(input.boxDir) : undefined
  if (session && now - session.at < SESSION_FRESH_MS) {
    if (session.session) origin.session = session.session
    if (session.transcript) origin.transcript = session.transcript
    if (session.turn !== undefined) origin.turn = String(session.turn)
  }
  for (const key of ["session", "transcript", "turn", "model"]) {
    const value = env[`AGENT_MAIL_ORIGIN_${key.toUpperCase()}`]
    if (value) origin[key] = value
  }
  for (const key of Object.keys(origin)) origin[key] = clean(origin[key]!)
  return origin
}

/** The harness running the CLI, from what it exposes in the environment; "" when unknown. */
export const cliHarness = (env: Record<string, string | undefined> = process.env) =>
  env.CLAUDECODE === "1" ? "claude-code" : env.CURSOR_TRACE_ID ? "cursor" : env.CODEX_SANDBOX ? "codex" : ""
