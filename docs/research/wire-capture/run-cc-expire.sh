#!/usr/bin/env bash
# Which lost-session response makes Claude Code re-initialise? One run per response shape.
set -u
cd "$(dirname "$0")"
TWO="Call the stub echo tool with text 'one'. Then call it again with text 'two'. Reply with both outputs."
for mode in 404-empty 400-32001 200-32001; do
  node stub.mjs --port 8799 --log "logs/cc-expire-$mode.jsonl" --label "cc-expire-$mode" --expire-after-call --expire-response "$mode" &
  pid=$!
  sleep 0.5
  timeout 180 claude -p "$TWO" --mcp-config stub-mcp.json --strict-mcp-config \
    --allowedTools mcp__stub__echo --permission-mode default --model haiku >"logs/cc-expire-$mode.out" 2>&1
  echo "== $mode: $(tr '\n' ' ' <"logs/cc-expire-$mode.out" | tail -c 300)"
  sleep 1
  kill $pid 2>/dev/null; wait $pid 2>/dev/null
done
exit 0
