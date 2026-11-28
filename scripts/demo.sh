#!/usr/bin/env bash
# Two boxes exchange mail with wait(). Usage: bash scripts/demo.sh [lanmail command]
set -euo pipefail
AM=${1:-"node $(dirname "$0")/../dist/bin.js"}
LANMAIL_ROOT=$(mktemp -d)
command -v cygpath >/dev/null && LANMAIL_ROOT=$(cygpath -m "$LANMAIL_ROOT")  # Git Bash: give node a Windows path
export LANMAIL_ROOT
echo "root: $LANMAIL_ROOT"

# bob blocks until mail arrives, then replies
( LANMAIL_BOX=bob $AM wait --timeout 20 | sed 's/^/[bob got] /'
  LANMAIL_BOX=bob $AM send alice "pong" --thread demo ) &

sleep 1
LANMAIL_BOX=alice $AM send bob "ping" --thread demo
LANMAIL_BOX=alice $AM wait --timeout 20 | sed 's/^/[alice got] /'
wait
LANMAIL_BOX=alice $AM boxes
