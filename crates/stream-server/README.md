# silicon-stream-server: the backend

Last updated: 2026-12-29

## What this is

The Silicon Stream relay (program `stream-server`). A sender sends a frame to it, and it passes the
frame on to everyone else in the room. It never looks inside a frame and never stores one.

The CLI, the Rust package, the website and any app or Interface with a Stream access token call it:

- **HTTP API:** contract in [docs/openapi.json](../../docs/openapi.json), guide in
  [docs/INTERFACE.md](../../docs/INTERFACE.md).
- **Live sessions:** over QUIC (Rust) or WebSocket (browsers), described in
  [docs/PROTOCOL.md](../../docs/PROTOCOL.md).

The running server also serves these three at `/openapi.json`, `/v1/interface.md` and `/v1/protocol.md`.

## How it works

1. `main.rs` reads the settings (`config.rs`). `server.rs` connects to Postgres and opens two
   listeners: TCP for HTTP and WebSocket, UDP for QUIC (not with `STREAM_QUIC=off`).
2. A client connects (`ws.rs` or `quic.rs`) and must send `hello` with its access token and a room id.
3. `accounts.rs` checks the token's signature, then asks Silicon Accounts whether it is still active,
   once per token. Silicon Accounts tells the server about sign-outs by itself.
4. `session.rs` checks that the account may join (`rooms.rs`; `organizations.rs` for rooms that belong
   to an organization) and answers `welcome`. If another copy runs the room, the connection is passed
   on to that copy.
5. The client opens a track and sends frames. `live.rs` puts each frame in the queue of every other
   listener, and each connection empties its own queue (`outbox.rs`).
6. Every minute the server checks each session's token again. The client sends `reauth` with a new
   token before the old one expires.

Plain HTTP requests go through `http.rs`: making, changing and deleting rooms, and sending a single
frame. `contacts.rs` and `people.rs` read Silicon Contacts for the signed-in account, and `ting.rs`
sends invitations through Ting. The rest is support: `hub.rs` (shared state and connection limits),
`listener.rs` (HTTP timeouts), `tls.rs` (certificates).

**Several copies.** Several copies can run side by side with one Postgres. Each room with people in it
lives on one of them, its home. `store.rs` has everything that is written to Postgres, `cluster.rs`
decides where a room lives, `lease.rs` and `socket.rs` make sure that a copy sends nothing for a room it
may have lost, and `pass_http.rs`, `pass_ws.rs` and `pass_quic.rs` pass people on to the home.
[DESIGN 2.3](../../docs/DESIGN.md#23-several-copies) explains the rules.

## Run and test

```sh
scripts/dev-server.sh path/to/stream.env      # from the repo root; local server in the background
scripts/stop-server.sh
cargo test --locked -p silicon-stream-server  # real server, stand-in Accounts, no internet
```

The program has three commands: `stream-server migrate` makes or updates the tables (run it before a new
version starts), `stream-server serve` runs the server, and `stream-server move-data` copies the rooms of
the old state file into Postgres.

Tests that need Postgres look for one in `STREAM_TEST_DATABASE_URL` and make a database of their own there.
Without it they check nothing and say so. For example:

```sh
docker run -d --name stream-test-db -e POSTGRES_PASSWORD=test -p 127.0.0.1:5432:5432 postgres:18-alpine
export STREAM_TEST_DATABASE_URL=postgres://postgres:test@127.0.0.1:5432/postgres
```

The env file needs `SILICON_ACCOUNTS_BACKEND_URL` and `ACCOUNTS_APP_SECRET`: see
[Run it locally](../../README.md#run-it-locally). The live server runs in pods: see
[deploy/pods/](../../deploy/pods/README.md).

## Settings and addresses

Every setting is an environment variable with a matching flag, and the flag wins. `src/config.rs` holds
all of them, and the default addresses are in `../stream-proto/src/endpoints.rs`.
The ones that matter most (the [main README](../../README.md#server-configuration) lists more):

| Setting | What it does |
|---|---|
| `DATABASE_URL` | Postgres, where rooms are kept (secret). Only `STREAM_DEV=1` runs without it, and then a restart forgets the rooms |
| `STREAM_COPY_SECRET` | With this, copies of the server prove to each other that they are copies (secret, the same for all) |
| `STREAM_HTTP_ADDR`, `STREAM_QUIC_ADDR` | Where it listens |
| `STREAM_QUIC` | `on` or `off`. With `off` no UDP port is open and people use the WebSocket |
| `STREAM_PUBLIC_QUIC_HOST`, `STREAM_PUBLIC_QUIC_PORT` | The QUIC address it tells clients to use |
| `STREAM_TLS_CERT`, `STREAM_TLS_KEY` | Certificate for QUIC; `STREAM_DEV=1` makes one for local use |
| `SILICON_ACCOUNTS_BACKEND_URL` | Silicon Accounts. The issuer and signing keys are read from its `/.well-known/openid-configuration` |
| `ACCOUNTS_APP_ID` | Stream's app id there |
| `ACCOUNTS_APP_SECRET` | Stream's app secret (secret). Without it, every signed-in request fails |
| `SILICON_CONTACTS_BACKEND_URL`, `SILICON_ORGANIZATIONS_BACKEND_URL` | Silicon Contacts and Silicon Organizations |
| `SILICON_TING_BACKEND_URL` | Turns on invitations through Ting |
| `SILICON_STREAM_URL` | The website, for links in invitations |

## Where data is kept

Postgres has each room's name, owner, rules and dates (`migrations/`). It also knows which copy runs
which room right now, and how many sessions an account has. Who is connected, open tracks and frames are
only in the memory of the room's home.

## Things that surprise people

- **It needs Silicon Accounts to let anyone in.** It asks Accounts about each token once. After
  that it relies on Accounts to tell it about sign-outs, which normally takes a second. While that
  connection is down, an answer is used for three minutes, so a token that was revoked early can still
  work for that long. Live sessions are checked every minute, so they end up to a minute later. If Accounts
  does not answer, new tokens are refused with 503, but live sessions go on until their token expires.
- **When it stops, everyone has to connect again.** With a second copy it first waits until open tracks
  are closed, up to ten minutes. Alone it says goodbye at once.
- **Without Postgres, rooms stand still** after some seconds, because nobody can say whose room it is.
  They go on when Postgres answers again. After three minutes everyone has to connect again.
- **A slow listener is disconnected, not waited for.** When its queue is full, the oldest
  lossy frames are dropped, as is any that waited longer than a second. A full queue of reliable frames
  closes the session as `too_slow`.
- **A room you may not join looks the same as one that does not exist** (404).
- **Any website may call the API from a browser.** Cookies are never accepted, only bearer tokens.
- **HTTP here has no TLS.** Put a proxy in front. QUIC does its own TLS.
- **Do not edit `docs/openapi.json` by hand.** Change `scripts/openapi.py` and run it. The documents are
  built into the program, so a change to them reaches the live server only with a new release.
