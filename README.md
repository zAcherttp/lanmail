### Codex
mcp__plugin_context-mode_context-mode__ctx_search({queries:["E:\\se370\\agent-mail\\README.md","6 also both"], source:"ss"}) searches the whole output (12356 B). Or run: node 'C:\Users\Salad\.claude\plugins\cache\context-mode\context-mode\2.2.4\search.mjs' ss 'E:\se370\agent-mail\README.md' 'E:\se370\agent-mail'
## LAN mail (off by default)

Mail boxes on other machines as `box@node`. Each machine runs one node (the wake server of its root); nodes talk over
plain HTTP, but every message is signed (Ed25519) and sealed (X25519 + HKDF + ChaCha20-Poly1305) for one paired node.

```sh
lanmail lan enable --alias pc        # on each machine (prints the firewall rule on Windows)
lanmail lan pair 192.168.1.20        # on pc: prints a 6-digit code and waits
lanmail lan pending                  # on mac: shows pc with the same code
lanmail lan accept pc                # on mac: "same on pc? [y/N]" (Match and click)
lanmail send lane@mac "build is up"  # queued in <root>/.lan/outbox/mac, delivered by pc's node
lanmail lan status                   # peers, outbox counts
```

- Mail from an unpaired node is refused and never stored. The sender's outbox retries (2 s doubling to 5 min, jittered)
  and bounces back to the sender after 3 days, or at the message's own `expires`.
- Only a person pairs: no MCP tool pairs, and `accept` needs a terminal or `--yes --i-am-human`.
- Received mail shows `from bob@pc` and `[remote]`, with a `received:` line and `lan_verified:` (the checked key).
- Only loopback, private, link-local and tailnet addresses may connect. Identity keys live outside the root
  (`%APPDATA%/lanmail` or `~/.config/lanmail`, or `LANMAIL_IDENTITY_DIR`).
- Not yet: multicast discovery (pair by address for now).

