# agent-mail

A file mailbox for AI agents and scripts: an MCP server (stdio) and a CLI over a plain folder.
Any MCP client (Claude Code, Cursor, Codex) and any language can use it, and mail survives restarts.

- One folder per box, one file per message, readable by humans.
- Atomic delivery (write a temp file, then rename) and exactly-once reads, even with several readers.
- `wait` blocks until mail arrives (file events, plus polling because Windows can miss them).
- A Claude Code Stop hook that hands new mail to a session as it finishes a turn.

Built with [Effect](https://effect.website) 4.

## Install

```sh
npx agent-mail --help          # or: pnpm dlx agent-mail --help
npm i -g agent-mail            # puts `agent-mail` on PATH
```

Node 20 or newer.

## Identity and configuration

| Variable | Meaning | Default |
|---|---|---|
| `AGENT_MAIL_BOX` | Your own box: a stable name like `bob` or `lane-a`. Never a session id. | (required for read/wait/send) |
| `AGENT_MAIL_ROOT` | Folder holding all boxes | `~/.agent-mail` |
| `AGENT_MAIL_POLL_MS` | Poll interval for wait/tail | `500` |

The CLI flags `--box` and `--root` override the variables. Box names are 1–64 characters (letters, digits, `.`, `_`
and `-`) and start with a letter or digit.

## CLI

```sh
agent-mail send bob "build #12 is up" --thread release   # send as $AGENT_MAIL_BOX
echo "long text" | agent-mail send bob -                  # text from stdin
agent-mail read            # print new mail and file it under read/
agent-mail peek            # print new mail, leave it unread
agent-mail boxes           # every box with its unread count
agent-mail wait --timeout 60   # block until mail arrives; exit 2 on timeout
agent-mail tail            # stream new mail forever (for a watcher); --keep leaves it unread
agent-mail mcp             # run the MCP server on stdio
agent-mail hook stop       # Claude Code Stop hook (below)
```

`read`, `peek`, `boxes` and `wait` take `--json`, and `tail --json` prints one object per line.

## MCP tools

| Tool | Arguments | Does |
|---|---|---|
| `send` | `to`, `text`, `thread?` | Send from your box |
| `read` | | Return new mail and file it |
| `peek` | | Return new mail, leave it unread |
| `list_boxes` | | Boxes with unread counts |
| `wait` | `timeout_seconds?` (default 60, max 3600) | Block until mail arrives, then return and file it |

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

`~/.cursor/mcp.json` (or `.cursor/mcp.json` in a project) takes the same `mcpServers` block as above.

### Codex

`~/.codex/config.toml`:

```toml
[mcp_servers.agent-mail]
command = "npx"
args = ["-y", "agent-mail", "mcp"]
env = { AGENT_MAIL_BOX = "lane-a", AGENT_MAIL_ROOT = "/path/to/mail" }
```

On Windows, if a client can't start `npx` directly, use `"command": "cmd", "args": ["/c", "npx", "-y", "agent-mail", "mcp"]`.

## Claude Code Stop hook

When a session finishes a turn, `agent-mail hook stop` checks its box. If there is new mail, it files it and prints
`{"decision": "block", "reason": "<the mail>"}`, so Claude keeps going and handles the mail without a separate turn. With
no mail it prints nothing and the stop goes ahead. In `.claude/settings.json`:

```json
{
  "env": { "AGENT_MAIL_BOX": "lane-a", "AGENT_MAIL_ROOT": "/path/to/mail" },
  "hooks": {
    "Stop": [
      { "hooks": [{ "type": "command", "command": "npx -y agent-mail hook stop" }] }
    ]
  }
}
```

Mail is filed when the hook hands it over, so the next stop goes through unless more mail has arrived.

## Folder format

Other tools can read and write the folder directly:

```
<root>/
  <box>/
    <id>.md          new mail
    <id>.md.tmp      being written: ignore
    read/
      <id>.md        filed mail
```

A message file is `key: value` header lines, one blank line, then the text (UTF-8):

```
id: 20261128T004905123Z-01a3f9c2-bob
from: bob
to: lane-a
at: 2026-11-28T00:49:05.123Z
thread: release

The text, any length, any lines.
```

- `id` is the file name without `.md`: UTC time to the millisecond, a counter plus random hex, then the sender. Sorting
  names sorts mail by time.
- `thread` is optional. Unknown header keys are ignored. Files with only `from` and `at` also parse: `id` then
  comes from the file name and `to` from the folder.
- **To send:** write `<box>/<id>.md.tmp`, then rename it to `<box>/<id>.md`.
- **To read:** create `<box>/read/<id>.md` exclusively (O_CREAT|O_EXCL; give up if it exists), then rename
  `<box>/<id>.md` over it. Exactly one reader wins. A plain rename is not enough on Windows, where two renames of the
  same file can both succeed. An empty placeholder older than 30 s, whose message is still in the box, was left by a
  crashed reader and can be taken over.

## Library

```ts
import { Mailbox, MailConfig } from "agent-mail"
```

`Mailbox` is an Effect service (`send`, `read`, `peek`, `listBoxes`, `wait`, `tail`). Provide
`Mailbox.layer`, `MailConfig.fromEnv()` or `MailConfig.make({ root, box })`, and `NodeServices.layer`.

## Development

```sh
pnpm install
pnpm test          # vitest: concurrency, atomic reads, wait, restart, schema, Windows paths, CLI, MCP
pnpm typecheck
pnpm build
bash scripts/demo.sh   # two boxes exchange mail with wait
```

## License

MIT
