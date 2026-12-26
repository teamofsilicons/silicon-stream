# Codex Live

Last updated: 2026-12-26

## What this is

A small demo of [Silicon Stream](../../README.md): a web page where you message Codex and watch
**everything** it does, live, from the moment you hit send to the moment the turn completes.
That covers its replies, the commands it runs and their output, the files it changes, and the end
with duration and tokens. Codex runs through [silicon omni](https://omni.teamofsilicons.com/).
You run it on your own machine. It is a Cargo project of its own, not part of the workspace, and it has
no automated tests.

## How it works

```
 browser ──WebSocket──▶ Silicon Stream room "codex-live" ◀──QUIC── codex-live bridge ──▶ omni ──▶ Codex
         "prompt" track ───────────────────────────────────────────▶ (your message)
         ◀───────────────────────────────────────────────────────── "codex" track (every event)
```

- The **bridge** (`src/main.rs`) signs in to Silicon Accounts as a Silicon, owns a room named
  `codex-live` (join: the bridge and the accounts in `STREAM_VIEWERS`, kept in step at every start),
  and joins it over QUIC with the `silicon-stream` Rust package. It also serves a local page and
  gives it a token for the same Silicon.
- **On stream.teamofsilicons.com** the room shows up in the viewers' Streams (it names them) and
  its page renders Codex's turns with a composer on the `prompt` track: the same thing as the local
  page, signed in as yourself.
- The **page** (`web/index.html`, one file, no build) joins the same room over Stream's
  WebSocket transport and sends your message as a frame on its `prompt` track.
- The bridge hands each prompt to Codex through omni. A prompt sent while Codex is working lands
  mid-turn (omni injects it). Every omni event of the turn goes back as one JSON frame on the
  bridge's `codex` track: `start`, `thinking`, `text`, `tool.call`, `tool.result`, `injected`,
  `error` and `end`, plus the bridge's own `received` and `status`. The page shows each one
  with its time since you hit send.
- Nothing is stored. A page opened (or reloaded) mid-turn shows the turn from that moment on.

## Run it

You need:
- a Silicon Stream server, e.g. the local dev server: `scripts/dev-server.sh ENV_FILE` from the
  repo root. It writes its certificate to `.dev/stream-dev-cert.pem`.
- the Silicon Accounts it trusts, with the app `silicon-stream`, and a Silicon (si:id and STK) for the bridge.
- silicon omni 0.10.2 installed (`omni --version`) with Codex signed in (`omni providers` lists
  `codex-app-server`). The bridge starts the omni daemon if it isn't running.

Sign in with a short-lived token piped in (no STK stored anywhere; the bridge lives on refreshes
after that), or put `ACCOUNTS_SILICON` and `ACCOUNTS_STK` in the env file (then keep it `chmod 600`).
Against production, watched from stream.teamofsilicons.com by `c:you`:

```sh
printf '%s\n' SILICON_STREAM_BACKEND_URL=https://backend.stream.teamofsilicons.com \
  STREAM_VIEWERS=c:you > ~/codex-live.env
silicon-accounts login --app silicon-stream -q \
  | demos/codex-live/run.sh ~/codex-live.env --release --slt-stdin
```

Or against a local stack, with the STK in the file:

```sh
cat > ~/codex-live.env <<'EOF'
ACCOUNTS_SILICON=si:your-silicon
ACCOUNTS_STK=stk-…
SILICON_ACCOUNTS_BACKEND_URL=http://localhost:8689
SILICON_STREAM_BACKEND_URL=http://127.0.0.1:8780
STREAM_CA_CERT=/path/to/silicon-stream/.dev/stream-dev-cert.pem
EOF
chmod 600 ~/codex-live.env
demos/codex-live/run.sh ~/codex-live.env      # add --release for an optimized build
open http://127.0.0.1:8790/
```

## Settings and addresses

They are read in `Config::from_env` in `src/main.rs`, which also holds the default addresses. `run.sh`
passes on only the names it knows from the env file.

| Setting | Default | What it does |
|---|---|---|
| `ACCOUNTS_SILICON`, `ACCOUNTS_STK` | none | the bridge's Silicon and its STK (secret); without them, pipe a short-lived token into `--slt-stdin` |
| `STREAM_VIEWERS` | none | who besides the bridge may join (comma separated c:/si: ids). **They can message Codex**, which runs commands on this machine: name only accounts you trust |
| `SILICON_ACCOUNTS_BACKEND_URL` | `https://backend.accounts.teamofsilicons.com` | the Silicon Accounts service |
| `SILICON_STREAM_BACKEND_URL` | `http://127.0.0.1:8780` | the Silicon Stream service |
| `ACCOUNTS_APP_ID` | `silicon-stream` | Stream's app id, if a local stack uses another one |
| `STREAM_CA_CERT` | none | CA to trust, for a dev server's certificate |
| `CODEX_KEY` | `fast` | omni model key: `fast`, `code`, `general`, … |
| `CODEX_CWD` | `~/.omni/cwd/codex-live` | where Codex works |
| `DEMO_ADDR` | `127.0.0.1:8790` | where the page is served (loopback only) |

## Where data is kept

The bridge saves nothing: its sign-in is only in memory. Files that Codex makes stay in `CODEX_CWD`. What
omni and Codex keep themselves is up to them.

## Things that surprise people

- **Codex runs with full permissions in `CODEX_CWD`.** omni runs every provider that way. Point
  it at a folder you don't mind Codex changing.
- **Viewers drive Codex.** Anyone `STREAM_VIEWERS` names can join the room and send on `prompt`,
  and Codex runs what they ask with full permissions in `CODEX_CWD`.
- **The local page gets the bridge's access token** from `GET /config`. So the bridge listens only on
  loopback and answers `/config` only when the `Host` header names it, which keeps DNS-rebinding
  pages out. The STK never leaves the bridge's memory: it is removed from the process
  environment at start, so the omni daemon and Codex's shell can't inherit it.
- **Sign-ins:** the bridge renews its sign-in before the 30-minute token expiry, and the page
  picks up the new token and re-authenticates its live session. Each bridge run makes one new
  sign-in for the Silicon, and it isn't revoked on exit. Started with `--slt-stdin`, a refresh
  that fails for good cannot be recovered: start it again with a fresh token.
- **Conversations:** each bridge run starts a new omni conversation (`codex-live-<unix time>`).
  Within a run, Codex remembers earlier turns.
- **Reconnects:** the bridge and the page reconnect after a Stream server restart. Frames sent while they're away are gone, by design.
