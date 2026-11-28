#!/usr/bin/env bash
# Two boxes exchange mail with wait(). Usage: bash scripts/demo.sh [agent-mail command]
set -euo pipefail
AM=${1:-"node $(dirname "$0")/../dist/bin.js"}
AGENT_MAIL_ROOT=$(mktemp -d)
command -v cygpath >/dev/null && AGENT_MAIL_ROOT=$(cygpath -m "$AGENT_MAIL_ROOT")  # Git Bash: give node a Windows path
export AGENT_MAIL_ROOT
echo "root: $AGENT_MAIL_ROOT"

# bob blocks until mail arrives, then replies
( AGENT_MAIL_BOX=bob $AM wait --timeout 20 | sed 's/^/[bob got] /'
  AGENT_MAIL_BOX=bob $AM send alice "pong" --thread demo ) &

sleep 1
AGENT_MAIL_BOX=alice $AM send bob "ping" --thread demo
AGENT_MAIL_BOX=alice $AM wait --timeout 20 | sed 's/^/[alice got] /'
wait
AGENT_MAIL_BOX=alice $AM boxes
