#!/usr/bin/env bash
# Stops the development server started by scripts/dev-server.sh: SIGTERM (sessions get
# `server_shutdown` and the room state is written), then waits up to 15 s, then SIGKILL.
#
#   scripts/stop-server.sh
#
# Only the process recorded in .dev/server.pid is touched, and only when it is a stream-server.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PID_FILE="$ROOT/.dev/server.pid"
say() { printf 'stop-server: %s\n' "$*"; }

if [ ! -f "$PID_FILE" ]; then
  say "not running (no $PID_FILE)"
  exit 0
fi
pid="$(tr -dc '0-9' <"$PID_FILE")"
if [ -z "$pid" ] || ! kill -0 "$pid" 2>/dev/null; then
  say "not running (stale pid file removed)"
  rm -f "$PID_FILE"
  exit 0
fi
if ! ps -p "$pid" -o comm= 2>/dev/null | grep -q 'stream-server'; then
  say "pid $pid is not a stream-server; leaving it alone and removing the pid file"
  rm -f "$PID_FILE"
  exit 1
fi

kill -TERM "$pid"
for _ in $(seq 1 75); do
  kill -0 "$pid" 2>/dev/null || { rm -f "$PID_FILE"; say "stopped (pid $pid)"; exit 0; }
  sleep 0.2
done
say "pid $pid did not stop within 15 s; sending SIGKILL"
kill -KILL "$pid" 2>/dev/null || true
rm -f "$PID_FILE"
