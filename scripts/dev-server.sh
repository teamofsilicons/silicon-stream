#!/usr/bin/env bash
# Starts a local Silicon Stream server for development, in the background, and waits until it
# answers. It runs in development mode (STREAM_DEV=1: a self-signed certificate for localhost)
# against the Silicon Accounts instance named in ENV_FILE.
#
#   scripts/dev-server.sh ENV_FILE [--no-build] [--foreground]
#
# ENV_FILE holds KEY=VALUE lines (no shell is run; `export ` prefixes, quotes, # comment lines and
# trailing ` # comments` on unquoted values are fine). Read keys: SILICON_ACCOUNTS_BACKEND_URL
# (required), DATABASE_URL and STREAM_COPY_SECRET (both or neither), STREAM_QUIC, ACCOUNTS_APP_ID, ACCOUNTS_APP_SECRET, SILICON_TING_BACKEND_URL,
# SILICON_CONTACTS_BACKEND_URL, SILICON_ORGANIZATIONS_BACKEND_URL, SILICON_STREAM_URL,
# STREAM_MAX_FRAME_BYTES, STREAM_MAX_MEMBERS, STREAM_MAX_ROOMS_PER_OWNER,
# STREAM_MAX_TRACKS_PER_SESSION, STREAM_LOSSY_QUEUE_FRAMES, STREAM_LOSSY_QUEUE_BYTES,
# STREAM_RELIABLE_QUEUE_BYTES, STREAM_WORKER_THREADS, RUST_LOG. Keep it 0600: it holds the app secret, which reaches
# the server only through its environment (never a command line, never printed).
#
# Fixed by this script (everything lives in .dev/ at the repository root):
#   HTTP API + WebSocket   http://127.0.0.1:8780
#   QUIC (UDP)             127.0.0.1:8781, advertised as localhost:8781
#   dev certificate        .dev/stream-dev-cert.pem   (trust it: STREAM_CA_CERT / --ca-cert)
#   rooms                  in memory, or in Postgres with DATABASE_URL in the env file
#   log                    .dev/server.log            (appended)
#   pid                    .dev/server.pid            (scripts/stop-server.sh stops it)
#
# --no-build    use target/debug/stream-server as it is (default: cargo build it and the CLI first)
# --foreground  run in this terminal instead (Ctrl-C stops it; the log still goes to the file)
set -euo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DEV="$ROOT/.dev"
BIN="$ROOT/target/debug/stream-server"
CLI="$ROOT/target/debug/silicon-stream"
PID_FILE="$DEV/server.pid"
LOG="$DEV/server.log"
CERT="$DEV/stream-dev-cert.pem"
HTTP_ADDR=127.0.0.1:8780
QUIC_ADDR=127.0.0.1:8781
API_URL="http://$HTTP_ADDR"

die() { printf 'dev-server: error: %s\n' "$1" >&2; [ $# -gt 1 ] && printf 'hint: %s\n' "$2" >&2; exit 1; }
say() { printf 'dev-server: %s\n' "$*"; }
usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; }

ENV_FILE=""
BUILD=1
FOREGROUND=0
for a in "$@"; do
  case "$a" in
    --no-build) BUILD=0 ;;
    --foreground) FOREGROUND=1 ;;
    -h|--help) usage; exit 0 ;;
    -*) die "unknown option '$a'" "scripts/dev-server.sh ENV_FILE [--no-build] [--foreground]" ;;
    *) [ -z "$ENV_FILE" ] || die "only one ENV_FILE may be given"; ENV_FILE="$a" ;;
  esac
done
[ -n "$ENV_FILE" ] || { usage >&2; exit 2; }
[ -f "$ENV_FILE" ] || die "$ENV_FILE does not exist"
[ -r "$ENV_FILE" ] || die "$ENV_FILE is not readable"
perms="$(stat -f '%Lp' "$ENV_FILE" 2>/dev/null || stat -c '%a' "$ENV_FILE" 2>/dev/null || echo 600)"
case "$perms" in
  *00) ;;
  *) say "warning: $ENV_FILE is mode $perms; it holds the app secret, so chmod 600 it" >&2 ;;
esac

pid_alive() { [ -f "$PID_FILE" ] && local p && p="$(tr -dc '0-9' <"$PID_FILE")" && [ -n "$p" ] \
  && kill -0 "$p" 2>/dev/null && ps -p "$p" -o comm= 2>/dev/null | grep -q 'stream-server'; }
if pid_alive; then
  say "already running (pid $(tr -dc '0-9' <"$PID_FILE"), $API_URL); stop it with scripts/stop-server.sh"
  exit 0
fi
rm -f "$PID_FILE"
if lsof -nP -iTCP:8780 -sTCP:LISTEN >/dev/null 2>&1; then
  die "TCP port 8780 is already in use: $(lsof -nP -iTCP:8780 -sTCP:LISTEN | awk 'NR==2 {print $1" pid "$2}')"
fi
if lsof -nP -iUDP:8781 >/dev/null 2>&1; then
  die "UDP port 8781 is already in use: $(lsof -nP -iUDP:8781 | awk 'NR==2 {print $1" pid "$2}')"
fi

if [ "$BUILD" = 1 ]; then
  say "building stream-server and the silicon-stream CLI (cargo build)"
  (cd "$ROOT" && cargo build -q -p silicon-stream-server -p silicon-stream-cli) || die "cargo build failed"
fi
[ -x "$BIN" ] || die "$BIN is missing" "run without --no-build, or: cargo build -p silicon-stream-server"

# A clean set of server variables: drop every STREAM_*/ACCOUNTS_*/SILICON_*_URL the caller's shell had, then
# take the allow-listed keys from the env file. Values are taken literally (no expansion).
for v in $(compgen -e); do
  case "$v" in DATABASE_URL|STREAM_*|ACCOUNTS_*|SILICON_*_URL) unset "$v" ;; esac
done
allowed=" DATABASE_URL STREAM_COPY_SECRET STREAM_QUIC SILICON_ACCOUNTS_BACKEND_URL ACCOUNTS_APP_ID ACCOUNTS_APP_SECRET SILICON_TING_BACKEND_URL SILICON_CONTACTS_BACKEND_URL SILICON_ORGANIZATIONS_BACKEND_URL SILICON_STREAM_URL STREAM_MAX_FRAME_BYTES STREAM_MAX_MEMBERS STREAM_MAX_ROOMS_PER_OWNER STREAM_MAX_TRACKS_PER_SESSION STREAM_LOSSY_QUEUE_FRAMES STREAM_LOSSY_QUEUE_BYTES STREAM_RELIABLE_QUEUE_BYTES STREAM_WORKER_THREADS RUST_LOG "
lineno=0
while IFS= read -r line || [ -n "$line" ]; do
  lineno=$((lineno + 1))
  line="${line#"${line%%[![:space:]]*}"}"          # trim leading space
  case "$line" in ''|'#'*) continue ;; esac
  line="${line#export }"
  key="${line%%=*}"
  [ "$key" != "$line" ] || die "$ENV_FILE line $lineno is not KEY=VALUE"
  key="${key%"${key##*[![:space:]]}"}"             # trim trailing space
  value="${line#*=}"
  value="${value#"${value%%[![:space:]]*}"}"
  case "$value" in
    \"*|\'*) ;;
    *) value="${value%%[[:space:]]#*}" ;;      # an unquoted value ends at " #comment"
  esac
  value="${value%"${value##*[![:space:]]}"}"
  case "$value" in
    \"*\") value="${value#\"}"; value="${value%\"}" ;;
    \'*\') value="${value#\'}"; value="${value%\'}" ;;
  esac
  case "$allowed" in
    *" $key "*) export "$key=$value" ;;
    *) say "warning: ignoring $key from $ENV_FILE (line $lineno)" >&2 ;;
  esac
done <"$ENV_FILE"
[ -n "${SILICON_ACCOUNTS_BACKEND_URL:-}" ] || die "$ENV_FILE does not set SILICON_ACCOUNTS_BACKEND_URL"
[ -n "${ACCOUNTS_APP_SECRET:-}" ] || say "warning: set ACCOUNTS_APP_SECRET to enable authenticated requests via Accounts introspection" >&2

mkdir -p "$DEV"
chmod 700 "$DEV"
export STREAM_DEV=1
export STREAM_HTTP_ADDR="$HTTP_ADDR"
export STREAM_QUIC_ADDR="$QUIC_ADDR"
export STREAM_PUBLIC_QUIC_HOST=localhost
export STREAM_DEV_CERT_OUT="$CERT"
export RUST_LOG="${RUST_LOG:-info,tower_http=warn,quinn=warn}"

# Rooms in Postgres: the tables first.
if [ -n "${DATABASE_URL:-}" ]; then
  "$BIN" migrate >>"$LOG" 2>&1 || die "the database could not be prepared (see $LOG)"
fi

printf '\n==== %s stream-server starting (accounts %s) ====\n' "$(date -u +%FT%TZ)" "$SILICON_ACCOUNTS_BACKEND_URL" >>"$LOG"

if [ "$FOREGROUND" = 1 ]; then
  say "running in the foreground (Ctrl-C stops it; log $LOG)"
  "$BIN" 2>&1 | tee -a "$LOG"
  exit "${PIPESTATUS[0]}"
fi

nohup "$BIN" >>"$LOG" 2>&1 </dev/null &
pid=$!
echo "$pid" >"$PID_FILE"

deadline=$((SECONDS + 30))
until curl -fsS -o /dev/null --max-time 1 "$API_URL/healthz" 2>/dev/null; do
  if ! kill -0 "$pid" 2>/dev/null; then
    rm -f "$PID_FILE"
    tail -n 20 "$LOG" >&2
    die "stream-server exited during start (log: $LOG)"
  fi
  [ "$SECONDS" -lt "$deadline" ] || die "stream-server did not answer $API_URL/healthz within 30 s (log: $LOG)"
  sleep 0.2
done

say "running: pid $pid"
cat <<EOF

  HTTP API + WebSocket  $API_URL      (GET /healthz, GET /v1/meta)
  QUIC                  localhost:8781 (UDP, ALPN silicon-stream/1)
  Silicon Accounts      $SILICON_ACCOUNTS_BACKEND_URL
  dev certificate       $CERT
  log                   $LOG
  stop                  $ROOT/scripts/stop-server.sh

Use the CLI against it (each account in its own SILICON_HOME):

  export SILICON_STREAM_BACKEND_URL=$API_URL
  export STREAM_CA_CERT=$CERT
  export SILICON_ACCOUNTS_BACKEND_URL=$SILICON_ACCOUNTS_BACKEND_URL
  $CLI login status --json
EOF
