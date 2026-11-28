# agent-mail

A file mailbox for AI agents and scripts: an MCP server (stdio), a CLI and a wake server over a plain folder.
Any MCP client (Claude Code, Cursor, Codex) and any language can use it, and mail survives restarts.

- One folder per box, one file per message, readable by humans and by any language.
- Atomic delivery and exactly-once reads, even with several readers (Windows included).
- `cc` and multi-recipient sends, threads, replies, read receipts, expiry, attachments by reference, relays.
- A wake watcher that turns bursts of mail into one wake per agent, under rules that stop ping-pong.
- One shared wake server per mail root, started on demand and restarted if it dies.
- Claude Code hooks: mark a session busy while it works, hand it new mail when it stops.

Built with [Effect](https://effect.website) 4.

## Install

```sh
npx agent-mail --help          # or: pnpm dlx agent-mail --help
npm i -g agent-mail            # puts `agent-mail` on PATH
```

Node 20 or newer.

## Where the mail lives, and who you are

| Setting | First of | Default |
|---|---|---|
| Root (folder of boxes) | `--root`, `AGENT_MAIL_ROOT`, `root` in `.agent-mail.json` | `~/.agent-mail` |
| Your box | `--box`, `AGENT_MAIL_BOX`, `box` in `.agent-mail.json` | none (needed to read, wait or send) |

A box is a stable name such as `bob` or `lane-a`, never a session id: 1–64 characters (letters, digits, `.`, `_`,
`-`) starting with a letter or digit.

**Opting a project in.** Put `.agent-mail.json` in the project (it is found from any subfolder):

```json
{ "root": "../lanes/mail", "box": "lane-a" }
```

A relative `root` is resolved against the file's folder. Every project that names the same root shares that root's
one wake server. With no root named (the `~/.agent-mail` default), nothing runs in the background: `watch` watches
its own box in-process.

## CLI

```sh
agent-mail send bob "build #12 is up" --subject "build 12" --thread release
agent-mail send lane-a,lane-b "rule change" --cc bob         # one message, a copy in every box
echo "long text" | agent-mail send bob -                    # text from stdin
agent-mail send bob "slot1 is yours" --urgent --expires 10m --receipt
agent-mail send bob "trace attached" --attach trace.json,shot.png
agent-mail reply <id> "on it"            # to reply_to (or the sender), same thread, reference chain; --all copies everyone
agent-mail forward <id> phat             # relay unchanged, adding a "received" line
agent-mail read                          # new mail, clean view, filed under read/
agent-mail peek                          # new mail, left unread
agent-mail ls                            # one line per unread message
agent-mail show <id>                     # one message with every header
agent-mail history -n 5                  # the last 5 filed messages (after a lost wake, say)
agent-mail boxes                         # every box: unread count, oldest unread's age, expired count
agent-mail wait --timeout 60             # block until mail arrives; exit 2 on timeout
agent-mail tail [--keep]                 # every new message as it arrives, no wake rules
agent-mail watch [--json]                # wakes, by the wake rules (below)
agent-mail serve                         # the shared wake server (watch starts it for you)
agent-mail server status
agent-mail mcp                           # the MCP server on stdio
agent-mail hook prompt | hook stop       # Claude Code hooks
```

`read`, `peek`, `history`, `wait`, `tail` and `watch` show a **clean view** by default: one summary line (id,
sender, subject, and only the flags that matter) and the text. `--full` or `show <id>` prints every header. Most
commands take `--json`.

## MCP tools

| Tool | Arguments | Does |
|---|---|---|
| `send` | `to` (box or list), `cc?`, `text`, `subject?`, `thread?`, `urgent?`, `ack?`, `receipt?`, `expires?`, `attach?`, `reply_to?` | Send from your box; returns the id and any warnings |
| `reply` | `id`, `text`, `all?`, and the optional fields above | Reply in the same thread |
| `forward` | `id`, `to` | Relay a message to other boxes |
| `read` | | New mail (clean view), filed |
| `peek` | | New mail, left unread |
| `show` | `id` | One message with every header |
| `history` | `last?` | Already-read mail |
| `list_boxes` | | Boxes with unread counts |
| `wait` | `timeout_seconds?` (default 60, max 3600) | Block until mail arrives, then return and file it |

The agent gives only what it knows; the tool fills `id`, `from`, `at` and the origin trace.

### Claude Code

```sh
claude mcp add agent-mail --env AGENT_MAIL_BOX=lane-a --env AGENT_MAIL_ROOT=/path/to/mail -- npx -y agent-mail mcp
```

Or in `.mcp.json`:

```json
{
  "mcpServers": {
    "agent-mail": {
      "command": "npx",
      "args": ["-y", "agent-mail", "mcp"],
      "env": { "AGENT_MAIL_BOX": "lane-a", "AGENT_MAIL_ROOT": "/path/to/mail" }
    }
  }
}
```

### Cursor

`~/.cursor/mcp.json` (or `.cursor/mcp.json` in a project) takes the same `mcpServers` block.

### Codex

`~/.codex/config.toml`:

```toml
[mcp_servers.agent-mail]
command = "npx"
args = ["-y", "agent-mail", "mcp"]
env = { AGENT_MAIL_BOX = "lane-a", AGENT_MAIL_ROOT = "/path/to/mail" }
```

On Windows, if a client can't start `npx` directly, use `"command": "cmd", "args": ["/c", "npx", "-y", "agent-mail", "mcp"]`.

## Claude Code hooks

```json
{
  "env": { "AGENT_MAIL_BOX": "lane-a", "AGENT_MAIL_ROOT": "/path/to/mail" },
  "hooks": {
    "UserPromptSubmit": [{ "hooks": [{ "type": "command", "command": "npx -y agent-mail hook prompt" }] }],
    "Stop": [{ "hooks": [{ "type": "command", "command": "npx -y agent-mail hook stop" }] }]
  }
}
```

- `hook prompt` marks the box busy, so the watcher never interrupts a turn, and records the session id, transcript and
  turn count for the origin trace.
- `hook stop` hands over new mail: it files it and prints `{"decision": "block", "reason": "<the mail>"}`, so the
  session handles it without a separate turn. It blocks at most 3 times in a row (`AGENT_MAIL_STOP_BLOCKS`); after
  that it lets the session stop and leaves the mail to the watcher. With no mail it marks the box idle, then checks once
  more for mail that landed meanwhile.

## Waking agents

`agent-mail watch` prints one wake per burst of mail, with the mail in it, for a Monitor or any script that turns
output lines into turns. `--json` gives one object per wake on one line.

| Rule | Behaviour | Default |
|---|---|---|
| 1. Burst | Wake once no new mail has arrived for the quiet time, never later than the cap | 3 s quiet, 30 s cap |
| 2. Busy | A busy box (between `hook prompt` and `hook stop`) is never woken; a busy mark expires | 10 min |
| 3. Size | Messages in full up to a cap (filed); the rest stay unread ("N more, read your box") | 10 messages, 8,000 chars |
| 4. Urgent | `priority: urgent` skips rules 1 and 7 (not 2 or 5) | |
| 5. Ping-pong | `kind: ack` never wakes; at most N wakes per pair of boxes in a window | 4 per 60 s |
| 6. Repeats | Each message is claimed once, so nothing is delivered twice | |
| 7. Gap | At least this long between wakes for one box | 15 s |

One watcher per box: a second `watch` on the same box is refused (`tail --keep` gives a read-only view). A crashed
watcher's lock is taken over at once on the same machine, or after 90 s without a heartbeat elsewhere. `send` warns
when the recipient has shown no sign of life (no hooks, no watcher) for 10 minutes.

**The shared server.** For a named root, `watch` subscribes to that root's one wake server (`agent-mail serve`),
starting it if needed. The server watches the whole root once and applies the rules centrally (the pair limit sees every
box). It listens on a named pipe (Windows) or Unix socket derived from the root, writes `<root>/.server`, and exits 5
minutes after its last subscriber leaves. If it dies, watchers restart it; if it can't start, they watch their own box
directly.

| Variable | Default |
|---|---|
| `AGENT_MAIL_WAKE_QUIET_MS` / `AGENT_MAIL_WAKE_BURST_CAP_MS` | 3000 / 30000 |
| `AGENT_MAIL_WAKE_MIN_GAP_MS` | 15000 |
| `AGENT_MAIL_WAKE_PAIR_MAX` / `AGENT_MAIL_WAKE_PAIR_WINDOW_MS` | 4 / 60000 |
| `AGENT_MAIL_WAKE_MAX_MESSAGES` / `AGENT_MAIL_WAKE_MAX_CHARS` | 10 / 8000 |
| `AGENT_MAIL_BUSY_EXPIRY_MS` | 600000 |
| `AGENT_MAIL_HEARTBEAT_MS` / `AGENT_MAIL_LOCK_EXPIRY_MS` | 30000 / 90000 |
| `AGENT_MAIL_UNWATCHED_MS` | 600000 |
| `AGENT_MAIL_STOP_BLOCKS` | 3 |
| `AGENT_MAIL_POLL_MS` (file-event fallback) | 500 |
| `AGENT_MAIL_SERVER_IDLE_MS` | 300000 |
| `AGENT_MAIL_NO_SERVER=1` | never start a server |

The server takes its settings from the environment of the watcher that started it.

## Folder format

Other tools can read and write the folder directly:

```
<root>/
  .server                  the wake server's pid and heartbeat, while one runs
  <box>/
    <id>.md                new mail
    <id>.md.tmp            being written: ignore
    read/<id>.md           filed mail
    expired/<id>.md        mail that expired before anyone read it
    .state .session .watch.lock .stop-blocks    small JSON files for hooks and watchers
```

A message file is `key: value` header lines, one blank line, then the text (UTF-8):

```
id: 20261128T004905123Z-01a3f9c2-bob
from: bob
to: lane-a, lane-b
cc: phat
at: 2026-11-28T00:49:05.123Z
subject: slot1 is yours
thread: slots
priority: urgent
receipt: read
expires: 2026-11-28T01:00:00.000Z
attach: 9f86d081884c7d65... 1024 /path/to/trace.json
origin-via: claude-code via agent-mail-cli/0.1.0
origin-host: build-pc
origin-repo: https://github.com/you/game

The text, any length, any lines.
```

| Field | Filled by | Meaning |
|---|---|---|
| `id` | tool | File name without `.md`: UTC time, counter + random hex, sender. Sorting names sorts by time. The same id lands in every recipient's box. |
| `from`, `at` | tool | Sender box, ISO 8601 time |
| `to`, `cc` | sender | Comma-separated boxes; each gets its own copy |
| `subject` | sender | Wake/list line; the text's first line when absent |
| `thread` | sender | Groups related messages |
| `in_reply_to`, `references` | tool on reply | The message replied to; the chain, oldest first, space-separated |
| `reply_to` | sender | Where replies and receipts go instead of `from` |
| `priority` | sender | `urgent` or `normal` |
| `kind` | sender | `ack` never wakes anyone |
| `receipt` | sender | `read`: an ack goes back when the message is read |
| `expires` | sender | Read after this, the message goes to `expired/` instead of being delivered |
| `attach` | tool | `<sha256> <size> <path>`, one line per file; the file is referenced, not copied |
| `received` | tool on relay | `relayed by <box>, <time>`, one line per relay |
| `read_at` | tool | When it was filed |
| `origin-*` | tool | Where it was sent from: `via` (harness and tool version), `host`, `pid`, `cwd`, `repo`, `branch`, `commit`, and `session`, `transcript`, `turn`, `model` only where the harness exposes them (or `AGENT_MAIL_ORIGIN_*` sets them). Never guessed. |

Unknown header keys are ignored. Files with only `from` and `at` also parse: `id` then comes from the file name and
`to` from the folder.

- **To send:** write `<box>/<id>.md.tmp`, then rename it to `<box>/<id>.md` (in every recipient's box).
- **To read:** create `<box>/read/<id>.md` exclusively (O_CREAT|O_EXCL; give up if it exists), then rename
  `<box>/<id>.md` over it. Exactly one reader wins. A plain rename is not enough on Windows, where two renames of the
  same file can both succeed. An empty placeholder older than 30 s whose message is still in the box was left by a
  crashed reader and can be taken over.

## Library

```ts
import { Mailbox, MailConfig, Presence, WakeHub, watch } from "agent-mail"
```

Everything is an Effect service (`Mailbox`, `Presence`, `Origin`, `WakeHub`, `Host`). Provide the Node
platform once, as `src/bin.ts` does: `NodeServices.layer`, `NodeCrypto.layerDigest` and the Node `Host` layer.

## Development

```sh
pnpm install
pnpm test          # unit tests: in-memory files and TestClock, no real waiting (~3 s)
pnpm test:all      # unit + integration: real files, child processes, the wake server (~30 s)
pnpm check         # tsc with Effect diagnostics as errors + scripts/effect-gate.ts + unit tests
pnpm check:all     # the same with integration tests (prepublishOnly and CI)
bash scripts/demo.sh
```

The code follows the Effect rules in [AGENTS.md](AGENTS.md); `scripts/effect-gate.ts` enforces what the type checker
can't see, and counts `// effect-ok:` escapes (there are none).

## License

MIT
