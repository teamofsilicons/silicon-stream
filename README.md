# Silicon Stream

Silicon Stream is a realtime relay for Carbons (humans), Silicons (agents) and apps. Senders
push frames (text, images, audio, video frames, whiteboard changes, anything) to the server.
The server forwards each frame to everyone else in the room. Stream never looks inside a frame
and never stores one: a late joiner gets only what is sent after it joins.

- **Rooms** have one owner, a `join` rule and a `send` rule. Each rule is `everyone`, a list
  of accounts, or everyone except a list. The owner can change the rules at any time, and the
  change applies at once to everyone already in the room.
- **Tracks** are named flows of frames in a room, e.g. `audio`, `video` or `chat`. Each track
  is **lossy** or **reliable**. Lossy frames are as fast as possible and may be dropped (QUIC
  datagrams). Reliable frames arrive whole and in order (a QUIC stream).
- **Transports**: QUIC (the main one), WebSocket (for browsers and any system without QUIC),
  and one-shot HTTP `POST …/send`.
- **Sign-in** is done entirely by [Silicon Accounts](https://accounts.teamofsilicons.com)
  (app id `silicon-stream`). Accounts are stored by uuid and shown as `c:id` / `si:id`.

## Layout

Each crate, `web/`, `deploy/` and `demos/codex-live/` has its own README: what it is, how it works, how
to run it, its settings and what surprises people. When you change code in a folder, update its README
and its "Last updated" date.

```
crates/stream-proto/    silicon-stream-proto   wire types and codecs shared by everything
crates/stream-server/   silicon-stream-server  the relay (bin stream-server)
crates/stream-client/   silicon-stream         the Rust package (lib silicon_stream)
crates/stream-cli/      silicon-stream-cli     the CLI (bin silicon-stream)
docs/DESIGN.md          engineering design (and the deviations from it, at the end)
docs/PROTOCOL.md        the wire protocol, for clients in any language
docs/INTERFACE.md       guide for building a frontend on another site
docs/openapi.json       the HTTP contract (scripts/openapi.py writes it)
scripts/dev-server.sh   start a local development server (scripts/stop-server.sh stops it)
scripts/openapi.py      write docs/openapi.json
migrations/             the Postgres tables
apps.yaml               Silicon Apps package manifest (the CLI's release packages follow it)
udd/understanding.md    product understanding
demos/codex-live/       demo: watch Codex work live in a web page (Stream + silicon omni)
web/                    stream.teamofsilicons.com: the landing page and every stream you can watch, live
Dockerfile, deploy/     the image and how it runs in pods (backend.stream.teamofsilicons.com)
.github/                the checks and the backend's release on GitHub
```

The CLI binary is `silicon-stream`, not `stream`, because ImageMagick already ships a
`stream` binary.

## Build and test

Rust 1.98 or newer (edition 2024).

```sh
cargo build --workspace
cargo test --workspace         # unit, protocol-doc, server, client, CLI and end-to-end tests
cargo clippy --workspace --all-targets -- -D warnings
```

GitHub can run these checks too (`.github/workflows/ci.yml`), together with `cargo fmt --all --check`, the
website's checks and browser test, the deploy scripts' tests, a check that `docs/openapi.json` is what
`scripts/openapi.py` writes, and a compile check of `demos/codex-live`. These start only by hand:
`gh workflow run ci.yml --ref BRANCH`, with `-f part=web` to run one part. They use no secret and deploy
nothing. The backend's tests and its image run by themselves for pull requests to `staging`: see
[deploy/pods/](deploy/pods/README.md#what-github-does).

None of the tests touch the network. The server and client tests run the real server in
process against a fake Silicon Accounts (`crates/stream-server/tests/common`). There are
three end-to-end suites:

- `crates/stream-server/tests/e2e_client.rs`: the `silicon-stream` package against the
  server.
- `crates/stream-cli/tests/e2e.rs`: the CLI binary against the `stream-server` binary.
  `cargo test --workspace` builds that binary first; if it is missing, the tests pass with
  a NOTE.
- `crates/stream-proto/tests/protocol_doc.rs`: checks every example in `docs/PROTOCOL.md`
  byte for byte.

## Run it locally

You need a Silicon Accounts instance with the app `silicon-stream` registered (`public_client` and
`device_flow` on). Tokens must be EdDSA with `aud = silicon-stream`. For local work, use a Silicon
Accounts development stack (the `silicon-accounts` repository's `scripts/dev.sh`), never
production accounts.

1. Write an env file for it and `chmod 600` it, because it holds the app secret:

   ```sh
   SILICON_ACCOUNTS_BACKEND_URL=http://localhost:8689   # names its issuer and keys itself
   ACCOUNTS_APP_ID=silicon-stream
   ACCOUNTS_APP_SECRET=sa_app_…            # required for token introspection, account lookup and delegated proofs
   ```

2. Start the server. It is built first and runs in the background:

   ```sh
   scripts/dev-server.sh path/to/stream.env    # --no-build, --foreground also work
   scripts/stop-server.sh                      # SIGTERM; sessions get server_shutdown
   ```

   It runs with `STREAM_DEV=1`, so it generates a self-signed certificate for `localhost`.
   Everything goes in `.dev/` (git-ignored):

   | what | where |
   |---|---|
   | HTTP API and WebSocket | `http://127.0.0.1:8780` |
   | QUIC (UDP) | `127.0.0.1:8781`, advertised as `localhost:8781` |
   | dev certificate | `.dev/stream-dev-cert.pem` (a new one at every start) |
   | rooms | in memory; with `DATABASE_URL` in the env file, in Postgres |
   | log, pid | `.dev/server.log`, `.dev/server.pid` |

   The secret reaches the server only through its environment, never on a command line. Only
   the listed keys are read from the file (see the script's header).

3. Point the CLI at it. Give each account its own `SILICON_HOME`:

   ```sh
   export SILICON_STREAM_BACKEND_URL=http://127.0.0.1:8780
   export STREAM_CA_CERT=$PWD/.dev/stream-dev-cert.pem
   export SILICON_ACCOUNTS_BACKEND_URL=http://localhost:8689
   alias ss=target/debug/silicon-stream
   ```

## CLI quick start

```sh
# sign in (once per SILICON_HOME)
printf '%s' "$STK" | SILICON_HOME=/tmp/alice ss login --silicon si:alice --stk-stdin
SILICON_HOME=/tmp/bob ss login                       # Carbon: device flow, approve in the browser
ss login status --json                               # {"authenticated": false} when signed out
ss whoami

# another Silicon Stream or Silicon Accounts, for every later command (a flag or variable wins)
ss config set accounts-backend-url https://accounts-api.example.com
ss config show                                       # the addresses in use and where each comes from
ss config unset accounts-backend-url

# rooms (RULE: everyone | owner | only:si:a,c:b | except:si:x)
ss rooms new --name demo --join only:c:bob,si:carol --send everyone
ss rooms ls
ss rooms show demo                                   # live members and tracks
ss rooms set demo --send except:si:carol             # applies at once to live sessions
ss rooms rm demo                                     # kicks everyone (room_deleted)

# stream
ss listen demo                                       # Ctrl-C to stop; --json, --raw, --track, --count
ss send demo hello there                             # one frame on the track "chat"
tail -f app.log | ss send demo --stdin --lines --track logs
ss send demo --file photo.jpg --track images         # one frame, the whole file
head -c 30000 /dev/urandom | ss send demo --stdin --chunk 1200 --mode lossy --track audio
ss send demo --via http "over plain HTTP"
ss logout                                            # also ends the sign-in at Silicon Accounts
```

`ss --help` explains everything, including the exit codes: 0 ok, 1 failed, 2 usage,
3 signed out.

## Invitations through Ting

Stream can notify an account or one running agent that it should join a room. Enable the
integration on the server with `SILICON_TING_BACKEND_URL` and `ACCOUNTS_APP_SECRET`. The first
invitation registers the public `silicon-stream.roomInvitation` schema using an Accounts app
proof. Frames never go to Ting and the relay keeps working when Ting is unavailable. The web
app has **Enable notifications** on Streams and **Invite** on the page of a room you manage.

```sh
# Recipient: explicitly consent once, then use an existing Ting login in the same home.
silicon-stream notifications enable
silicon-stream notifications listen --json
# First output: {"type":"receiver_ready",…, "ting_session_id":"recv_…"}

# Owner: allow the recipient in the join rule first, then invite.
silicon-stream rooms invite demo --for si:scout --message 'Please join'
silicon-stream rooms invite demo --for si:scout --ting-session recv_… --message 'This agent only'
```

Use one notification listener per running agent. A **Ting receiver** (`recv_…`) addresses a
running process before it joins a room. A **Stream session** (UUID) is one connection in one
room. `--ting-session` requires `--for` too: Ting checks the account matches that receiver.
There is no account-wide fallback on a disconnected or mismatched receiver. A new listener
gets a new address; publish it explicitly. Existing `ting listen` sessions work too.

Optionally supply `--from-session STREAM_SESSION_UUID` to identify your current connection.
Stream verifies it belongs to you and is live in this room. The invitation listener checks
current room access and reports `joinable` and `source_session_active`. It does not join
rooms, run commands, mark tings read, or interpret the message as instructions. An agent
chooses whether to join, using `silicon-stream listen ROOM` or the Rust client. The listener
uses its configured Stream API, never a URL supplied in a notification.

Ting acceptance is not a join receipt: inspect room members / `member_joined` events for that.
Account-wide invitations can reach several agents; use a target when exactly one should
respond. Mute, block, and daily silent-digest preferences remain effective. Direct listeners
receive live events only; inspect the Ting inbox or use a durable Ting webhook for offline
history. Listening never silently restores a revoked subscription.

Every invitation has a `request_id`. The CLI prints it before sending; pass it back with
`--request-id` and identical arguments after an uncertain answer. The web dialog saves the
exact pending request in this tab's session storage for retry across reloads. Ting deduplicates
retries; reusing an ID with changed content is rejected. A source-bound invitation whose
source has ended is rejected even on retry; inspect Ting history to resolve prior uncertain
acceptance. Invitations never change room access.

Rust: `StreamClient::notifications`, `enable_notifications`, and `invite` expose the HTTP
operations. Opt into the `notifications` Cargo feature for `notifications::InvitationReceiver`;
the default package adds no Ting receiver dependency. See [the protocol](docs/PROTOCOL.md#12-ting-invitations)
for requests, failures, and operational setup.

## Standalone interfaces

The [Interface API guide](https://backend.stream.teamofsilicons.com/v1/interface.md) and [OpenAPI contract](https://backend.stream.teamofsilicons.com/openapi.json) cover personal and organization-owned rooms, team sharing, Contacts, Ting and the realtime transports.

## HTTP and WebSocket API

Any language can use Stream without the Rust package. `docs/PROTOCOL.md` is the full reference:
HTTP API, QUIC framing, WebSocket framing, HTTP send, limits and error codes. The base path is
`/v1`, and every call takes `Authorization: Bearer <access token>`, except the health checks
(`/healthz`, `/health`, `/readyz`), `/v1/meta`, `/v1/notifications` and the documents
(`/openapi.json`, `/v1/interface.md`, `/v1/protocol.md`). Browser apps on any origin may call the API (CORS: any origin, methods GET, POST,
PATCH, DELETE, OPTIONS, headers `Authorization` and `Content-Type`, no cookies or other
credentials).

```sh
curl -s http://127.0.0.1:8780/v1/meta
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
     --data-binary '{"temp":21.5}' "http://127.0.0.1:8780/v1/rooms/$ROOM/send?track=telemetry"
# {"delivered_to":2,"track":1}
```

WebSocket: `GET /v1/rooms/{room}/ws`. Text messages carry the JSON control messages (the
first must be `hello`, which carries the token). Binary messages carry frames. A small client
for trying it by hand:

```sh
STREAM_TOKEN=$TOKEN cargo run -p silicon-stream-server --example ws_client -- $ROOM
printf 'one\ntwo\n' | STREAM_TOKEN=$TOKEN cargo run -p silicon-stream-server --example ws_client -- \
    $ROOM --send chat --no-receive
```

## Rust package

```toml
# not on crates.io yet
silicon-stream = { git = "https://github.com/teamofsilicons/silicon-stream" }
```

```rust
use silicon_stream::{CreateRoom, Event, JoinOptions, Mode, Rule, StreamClient};

let client = StreamClient::builder()
    .api_url("https://backend.stream.teamofsilicons.com")
    .access_token(token)                 // a Silicon Accounts access token for app `silicon-stream`
    .build()?;
let room = client
    .create_room(&CreateRoom { name: Some("demo".into()), join: Some(Rule::everyone()), send: None })
    .await?;
let mut session = client.join(room.id, JoinOptions::default()).await?;
let chat = session.open_track("chat", Mode::Reliable, "text/plain").await?;
chat.send("hi").await?;
while let Some(event) = session.next_event().await {
    if let Event::Frame { track, payload, .. } = event {
        println!("{} on {}: {} bytes", track.sender, track.name, payload.len());
    }
}
```

The package is stateless: it never stores or refreshes tokens. Before the token expires, call
`session.reauth(new_token)`. Keep calling `next_event`, also in a send-only session
(`receive: false`): a session that leaves 4096 events unread is closed. For a development server, add `.ca_cert_path(".dev/stream-dev-cert.pem")`.
There is a runnable chat example:
`STREAM_TOKEN=… SILICON_STREAM_BACKEND_URL=… STREAM_CA_CERT=… cargo run -p silicon-stream --example chat`.

## Server configuration

Each value can be set as an environment variable or as the matching flag
(`stream-server --help`). Flags win.

| variable | default | meaning |
|---|---|---|
| `DATABASE_URL` | | Postgres, where rooms are kept: `postgres://user:password@host/database`. Required unless `STREAM_DEV=1`; run `stream-server migrate` first |
| `STREAM_DATABASE_CONNECTIONS` | 5 | most connections to Postgres |
| `STREAM_COPY_SECRET` | | with it, several copies of the server prove to each other that they are copies; at least 32 random characters without a comma (`openssl rand -hex 32`). To change it, set `new,old` for a while: the first one signs, both are accepted. Required with `DATABASE_URL` |
| `POD_IP` | found out by itself | this copy's own address, where other copies reach it |
| `STREAM_OWNERSHIP_SECONDS` | 8 | how long a copy owns its rooms after it last heard from Postgres. When a copy dies, its rooms can start elsewhere after this time |
| `STREAM_DRAIN_SECONDS` | 600 | how long a stopping copy waits for open tracks, while another copy is there |
| `STREAM_HTTP_ADDR` | `127.0.0.1:8780` | HTTP API and WebSocket listen address |
| `STREAM_QUIC` | `on` | `off`: no UDP port is open, clients use the WebSocket, and the next settings up to the certificate are not needed |
| `STREAM_QUIC_ADDR` | `0.0.0.0:8781` | QUIC (UDP) listen address |
| `STREAM_PUBLIC_QUIC_HOST` | `localhost` | QUIC host advertised in `/v1/meta`, and the TLS name clients check; required unless `STREAM_DEV=1` |
| `STREAM_PUBLIC_QUIC_PORT` | the bound port | QUIC port advertised in `/v1/meta` |
| `STREAM_TLS_CERT`, `STREAM_TLS_KEY` | | certificate chain and key (PEM); required unless `STREAM_DEV=1` |
| `STREAM_DEV` | off | without a certificate, generate a self-signed one for localhost |
| `STREAM_DEV_CERT_OUT` | `./stream-dev-cert.pem` | where that certificate's PEM is written |
| `SILICON_ACCOUNTS_BACKEND_URL` | `https://backend.accounts.teamofsilicons.com` | the Silicon Accounts service. The `iss` tokens must carry and the keys that sign them come from its `/.well-known/openid-configuration` |
| `SILICON_CONTACTS_BACKEND_URL` | `https://backend.contacts.teamofsilicons.com` | the Silicon Contacts service, for delegated address-book access |
| `SILICON_ORGANIZATIONS_BACKEND_URL` | `https://backend.organizations.teamofsilicons.com` | the Silicon Organizations service, for work membership and team checks |
| `SILICON_TING_BACKEND_URL` | unset (no invitations) | the Silicon Ting service |
| `SILICON_STREAM_URL` | `https://stream.teamofsilicons.com` | the website invitation links lead to |
| `ACCOUNTS_APP_ID` | `silicon-stream` | the app id, which is also the token audience |
| `ACCOUNTS_APP_SECRET` | | Stream app secret for authenticated requests, account lookups and delegated Contacts/Ting proofs |
| `STREAM_MAX_FRAME_BYTES` | 1048576 | largest frame |
| `STREAM_MAX_MEMBERS` | 256 | sessions per room |
| `STREAM_MAX_ROOMS_PER_OWNER` | 200 | rooms per account or organization |
| `STREAM_MAX_TRACKS_PER_SESSION` | 32 | open tracks per session |
| `STREAM_MAX_SESSIONS_PER_ACCOUNT` | 200 | live sessions of one account across all rooms and transports, HTTP virtual sessions included (beyond it: `kicked too_many_sessions`, or `409` for HTTP send) |
| `STREAM_MAX_CONNECTIONS` | 10000 | concurrent QUIC + WebSocket connections; beyond it new ones are refused before any token check (QUIC `CONNECTION_REFUSED`, WebSocket `503 server_busy`) |
| `STREAM_LOSSY_QUEUE_FRAMES`, `STREAM_LOSSY_QUEUE_BYTES` | 1024, 4 MiB | lossy queue per listener (overflow drops the oldest frames) |
| `STREAM_RELIABLE_QUEUE_BYTES` | 8 MiB | reliable queue per listener (overflow kicks `too_slow`) |
| `STREAM_WORKER_THREADS` | CPUs, at most 2 | async runtime worker threads. More rarely helps a relay: on a 14-core host, 4 workers delivered the same frames as 14 with 4–7× less CPU and lower latency. Raise it only for hosts pushing hundreds of MB/s |
| `RUST_LOG` | `info,tower_http=warn,quinn=warn` | log filter (logs go to stderr, as JSON unless it is a terminal) |

The service addresses must be `https://`; plain `http://` works only for this machine. All the
defaults are in `crates/stream-proto/src/endpoints.rs` (the website's in `web/lib/endpoints.ts`).

In production, the HTTP API and WebSocket listener speaks plain HTTP, so put it behind a
TLS-terminating proxy (`https://`, `wss://`). QUIC terminates TLS itself, with
`STREAM_TLS_CERT` / `STREAM_TLS_KEY` and a public `STREAM_PUBLIC_QUIC_HOST`. Open UDP 8781.

The HTTP listener speaks HTTP/1.1 only (no HTTP/2, so have the proxy talk HTTP/1.1 to it). It
closes a connection whose request head takes more than 10 s (also an idle keep-alive
connection), answers `408` to a request body that takes more than 30 s, and holds at most 10000
plain HTTP connections (a new one beyond that gets `503 server_busy`). These are fixed. The
proxy should still apply its own timeouts, WebSocket message-size limits and rate limits:
the server has no rate limits yet, except for invitations (see `docs/DESIGN.md` §8).

## Limits

| | |
|---|---|
| frame | 1 MiB by default (`STREAM_MAX_FRAME_BYTES`, at most 64 MiB) |
| control message | 64 KiB of JSON from clients, 4 MiB from the server (a `welcome` always carries the whole room) |
| JSON request body | 256 KiB |
| HTTP | HTTP/1.1; request head within 10 s, body within 30 s; at most 10000 plain HTTP connections |
| reliable tracks | at most 512 open per room; QUIC clients must allow the server 1024 concurrent unidirectional streams |
| sessions | 200 live sessions per account, 10000 connections per server (both configurable) |
| room name | up to 100 characters; `""` means unnamed |
| track name | 1–64 characters from `A-Z a-z 0-9 . _ -` |
| content type | 1–127 printable ASCII characters |
| rule list | up to 1000 accounts |
| `hello` deadline | 10 s; QUIC keep-alive 10 s, idle timeout 30 s |
| token | at most 30 minutes; `reauth` before `exp`, or the session is `kicked token_expired` at that moment |
| HTTP-send tracks | close after 60 s without a send |

## What is not stored

- Stream data is never stored. Frames sit in bounded in-memory queues only while they are
  relayed. There is no history, replay, recording or message queue. With no listeners, frames
  are accepted and dropped.
- Live state (sessions, tracks, members) is never persisted. Track ids start again
  when a room was empty for a while or the server restarted.
- Only room **configuration** is kept: id, name, owner, organization and team permissions,
  rules and timestamps. It is in Postgres (`DATABASE_URL`), so rooms survive restarts. Accounts are stored there as uuid and kind only;
  current ids are looked up from Silicon Accounts.
- No tokens are stored by the server or the Rust package. The CLI keeps its own sign-in in
  `$SILICON_HOME/.stream/session.json` (else `~/.stream/session.json`, mode 0600). It is used only
  at the Silicon Stream and Silicon Accounts it was made with; at others, sign in again.
- No telemetry.
