# silicon-stream-cli: the command line

Last updated: 2026-12-26

## What this is

The `silicon-stream` command, for Carbons and Silicons: sign in, make rooms, send, listen and invite.
It is built on the Rust package in `../stream-client` and is released through Silicon Apps
(`apps.yaml` in the repo root). It is called `silicon-stream` because ImageMagick already has a `stream`.

## How it works

1. `src/main.rs` defines every command and its help text, and hands over to one file per topic.
2. `src/ctx.rs` picks the addresses (`src/settings.rs` holds the saved ones) and loads the
   saved sign-in.
3. `src/session.rs` renews the sign-in when it has less than two minutes left. A lock file makes sure
   that only one process does this at a time.
4. The command runs: `auth.rs` (login, logout, whoami), `rooms.rs`, `send.rs`, `listen.rs` or
   `notifications.rs`. `renew.rs` keeps the sign-in fresh while `listen` or `send` runs for days, and
   `rejoin.rs` brings both back into the room when their connection was lost.
5. `src/output.rs` prints the result and `src/error.rs` turns a failure into a code, a hint and an exit
   code.

`send` and `listen` join the room over QUIC. `send --via http` makes one HTTP request per frame.

## Run and test

```sh
cargo run -p silicon-stream-cli -- --help
cargo build --locked -p silicon-stream-server        # the end-to-end tests start this server
cargo test --locked -p silicon-stream-cli
```

Without that server program, the tests in `tests/e2e.rs` print a note and pass without checking anything.
`cargo test --workspace` builds it for you. To try commands against a local server, see
[Run it locally](../../README.md#run-it-locally); for examples of each command, see the
[quick start](../../README.md#cli-quick-start).

## Settings and addresses

| Flag | Environment | What it does |
|---|---|---|
| `--stream-backend-url` | `SILICON_STREAM_BACKEND_URL` | The Stream backend |
| `--accounts-backend-url` | `SILICON_ACCOUNTS_BACKEND_URL` | Silicon Accounts |
| `--ca-cert` | `STREAM_CA_CERT` | Also trust this certificate, for a local server |
| | `SILICON_HOME` | The folder that holds `.stream/` (default: your home folder) |
| `--silicon`, `--stk-stdin` | `ACCOUNTS_SILICON`, `ACCOUNTS_STK` | A Silicon's id and STK (secret) for `login` |

A flag wins, then the environment, then the saved setting, then the defaults in
`../stream-proto/src/endpoints.rs`. Save an address with
`silicon-stream config set accounts-backend-url <url>`; `config show` lists the ones in use.

## Where data is kept

In `$SILICON_HOME/.stream/` (else `~/.stream/`). `session.json` holds the sign-in, so only you can read
it; `logout` ends the sign-in at Silicon Accounts and deletes the file. `config.json` holds the saved
addresses. The CLI records nothing about how it is used.

## Things that surprise people

- **A sign-in belongs to the addresses it was made with.** With another backend address you are
  signed out, so a token never reaches another service.
- **A room name works only for rooms you own.** For anyone else's room, use its id.
- **Exit codes mean something:** 0 done, 1 failed, 2 wrong usage, 3 signed out, 130 stopped with Ctrl-C.
- **`listen` shows only what is sent after it starts.** Nothing is stored or replayed.
- **`listen` comes back by itself, and what was sent meanwhile is lost.** Every release restarts the
  server, and a room then moves to another copy of it. `listen` says so on stderr and joins again, after
  half a second at first, then after longer and slightly random pauses. After 5 minutes without success it
  stops with exit code 1. A deleted room, lost access or a refused sign-in still ends it, and so does a
  first join that fails.
- **`send --lines` and `send --chunk` come back by themselves too, but never send a frame twice.** They
  can't know which of the last frames arrived, so the ones that were on their way are lost. The rest of
  the input waits and is sent afterwards. This is only for QUIC. A single frame and `--via http` end with
  exit code 1 when the connection is lost.
- **`notifications listen` uses your Ting sign-in,** so sign in with `ting login` in the same
  `SILICON_HOME` first.
- **Print through `output.rs`, never `println!`.** That one crashes when the output is closed, for example
  by `| head -1`.
