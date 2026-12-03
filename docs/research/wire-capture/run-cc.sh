#!/usr/bin/env bash
# Run Claude Code headless against the stub once per scenario; one JSONL log per scenario.
set -u
cd "$(dirname "$0")"
mkdir -p logs

run() { # name, stub flags, prompt, [env assignments...]
  local name=$1 flags=$2 prompt=$3; shift 3
  rm -f "logs/cc-$name.jsonl"
  node stub.mjs --port 8799 --log "logs/cc-$name.jsonl" --label "cc-$name" $flags &
  local pid=$!
  sleep 0.5
  env "$@" timeout 180 claude -p "$prompt" --mcp-config stub-mcp.json --strict-mcp-config \
    --allowedTools mcp__stub__echo --permission-mode default --model haiku >"logs/cc-$name.out" 2>&1
  echo "== $name: exit $? / $(tail -c 300 "logs/cc-$name.out" | tr '\n' ' ')"
  sleep 1
  kill $pid; wait $pid 2>/dev/null
}

ONE="Call the echo tool from the stub MCP server with text 'hello'. Reply with only its output."
TWO="Call the stub echo tool with text 'one'. Then call it again with text 'two'. Reply with both outputs."

run reject-400-jsonrpc "--reject 400-jsonrpc" "$ONE"
run reject-400-empty   "--reject 400-empty"   "$ONE"
run reject-404         "--reject 404"         "$ONE"
run reject-405         "--reject 405"         "$ONE"
run negotiation-legacy "--reject 400-jsonrpc" "$ONE" MCP_PROTOCOL_NEGOTIATION=legacy
run negotiation-auto   "--reject 400-jsonrpc" "$ONE" MCP_PROTOCOL_NEGOTIATION=auto
run expire-after-call  "--reject 400-jsonrpc --expire-after-call" "$TWO"
