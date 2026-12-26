#!/usr/bin/env bash
# Runs the codex-live demo bridge: ./run.sh ENV_FILE [--release] [--slt-stdin]
#
# Sign-in, one of:
#   --slt-stdin        pipe a short-lived token for the app silicon-stream in, e.g.
#                        silicon-accounts login --app silicon-stream -q | ./run.sh ENV_FILE --slt-stdin
#                      (no STK anywhere; the bridge then lives on refreshes)
#   ACCOUNTS_SILICON + ACCOUNTS_STK in ENV_FILE (keep it 0600 then)
#
# ENV_FILE is read as KEY=VALUE lines, never executed. Keys:
#   ACCOUNTS_SILICON   the bridge's si:id
#   ACCOUNTS_STK       that Silicon's STK (reaches the bridge only through its environment)
#   STREAM_VIEWERS     who besides the bridge may join its room, comma separated (c:id, si:id).
#                      They can watch Codex AND message it, so name only accounts you trust.
#   SILICON_ACCOUNTS_BACKEND_URL  the Silicon Accounts service (default: production)
#   SILICON_STREAM_BACKEND_URL    the Silicon Stream service (default http://127.0.0.1:8780, the
#                      local dev server)
#   STREAM_CA_CERT     CA certificate to trust, e.g. a dev server's .dev/stream-dev-cert.pem
#   CODEX_KEY          omni model key: fast (default), code, general, …
#   CODEX_CWD          where Codex works (default ~/.omni/cwd/codex-live). Codex runs there with
#                      full permissions, so point it at a folder you don't mind it changing.
#   DEMO_ADDR          where the page is served (default 127.0.0.1:8790; loopback only)
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
env_file=${1:?usage: run.sh ENV_FILE [--release] [--slt-stdin]}
shift
profile=debug
pass=()
for arg in "$@"; do
  case "$arg" in
    --release) profile=release ;;
    --slt-stdin) pass+=(--slt-stdin) ;;
    *) echo "run.sh: unknown argument $arg" >&2; exit 2 ;;
  esac
done

allowed=" ACCOUNTS_APP_ID ACCOUNTS_SILICON ACCOUNTS_STK SILICON_ACCOUNTS_BACKEND_URL SILICON_STREAM_BACKEND_URL STREAM_CA_CERT STREAM_VIEWERS CODEX_KEY CODEX_CWD DEMO_ADDR RUST_LOG "
for v in $(compgen -e); do
  case "$v" in ACCOUNTS_*|STREAM_*|CODEX_*|DEMO_*|SILICON_*_URL) unset "$v" ;; esac
done
while IFS= read -r line || [ -n "$line" ]; do
  line=${line%$'\r'}
  case "$line" in ''|'#'*) continue ;; esac
  key=${line%%=*}; value=${line#*=}
  case "$allowed" in *" $key "*) export "$key=$value" ;; *) echo "run.sh: ignoring unknown key $key" >&2 ;; esac
done < "$env_file"

cd "$here"
if [ "$profile" = release ]; then cargo build --release -q; else cargo build -q; fi
exec "$here/target/$profile/codex-live" ${pass[@]+"${pass[@]}"}
