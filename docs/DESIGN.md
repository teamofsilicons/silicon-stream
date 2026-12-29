# Silicon Stream: design

This is the engineering design for Silicon Stream. The product understanding lives in
`udd/understanding.md` (carbon-owned; agents never edit it). If this file disagrees with the
understanding, the understanding wins.

Summary: a Rust relay. Senders push frames to the server over QUIC (or WebSocket / HTTP for
systems without QUIC); the server fans them out to everyone else in the room. Nothing that is
streamed is ever stored. A late joiner only gets what is sent after it joins.

---

## 1. Workspace

```
Cargo.toml                       workspace (resolver 3, edition 2024, MIT)
crates/stream-proto/             package `silicon-stream-proto`  (lib `silicon_stream_proto`)
crates/stream-server/            package `silicon-stream-server` (bin `stream-server`)
crates/stream-client/            package `silicon-stream`        (lib `silicon_stream`), the Rust package
crates/stream-cli/               package `silicon-stream-cli`    (bin `silicon-stream`)
docs/DESIGN.md                   this file
docs/PROTOCOL.md                 wire protocol reference for non-Rust implementers
docs/INTERFACE.md                guide for frontends on other sites (served at /v1/interface.md)
docs/openapi.json                the HTTP contract, written by scripts/openapi.py
web/                             the website, stream.teamofsilicons.com
migrations/                      the Postgres tables
Dockerfile, deploy/              the image and how it runs in pods (deploy/pods/README.md)
apps.yaml                        Silicon Apps package manifest (the CLI is published there)
udd/understanding.md             product understanding (do not edit)
```

The CLI binary is `silicon-stream`, not `stream`: ImageMagick ships a `stream` binary
(`/opt/homebrew/bin/stream` on this machine) and we must not shadow it.

Shared rules for all crates:
- `unsafe_code = "forbid"`. No `unwrap()`/`expect()` on runtime data (tests may).
- `tracing` for logs. Errors carry a stable `code`, a human `message`, optional `hint`.
- Don't abstract until something is used three times. Keep dependencies few: this is a
  low-requirements system that many apps will lean on.
- Workspace-level `[workspace.dependencies]` hold every shared dependency version.

Key dependencies: `quinn` 0.11 (rustls 0.23, aws-lc-rs provider, post-quantum X25519MLKEM768 first), `rcgen` (dev self-signed certs),
`axum` 0.8 (with `ws`) served by `hyper` 1 (HTTP/1.1, for its timeouts), `tower-http` (CORS,
body limits), `tokio`, `bytes`, `serde`/`serde_json`, `silicon-accounts-client` 0.11, `uuid` (v4/v7), `clap` 4, `reqwest` 0.13 (rustls),
`tokio-tungstenite` (tests / CLI not required), `time`.

---

## 2. Concepts

Ting invitations are an optional control plane alongside the relay. The owner explicitly
invites an already-authorized recipient, optionally targeting one live Ting receiver and
referencing the owner's live Stream session. Notification acceptance does not grant room
access or prove joining. Frames and routine membership events stay on Stream. The exact
contract, session lifecycle, retry rules, and consent flow are in
[PROTOCOL §12](PROTOCOL.md#12-ting-invitations).

| Term | Meaning |
|---|---|
| Account | A Carbon (human) or Silicon (agent) on Silicon Accounts. Always keyed by `uuid`; shown by `c:id`/`si:id`. |
| Room | Where streaming happens. Has exactly one owner: an account or an organization. Has a `join` rule and a `send` rule. |
| Session | One live connection of one account in one room (QUIC or WebSocket or the HTTP virtual sender). One account may hold several sessions. |
| Track | A named flow of frames opened by one session in a room, e.g. `audio`, `video`, `chat`. Has a `mode` (`lossy` or `reliable`) and an optional `content_type` (`audio/opus`, `text/plain`, `application/json`, anything). Track ids are server-assigned `u32`; a room does not use one again while anybody is in it. |
| Frame | One opaque payload (bytes) on a track. Stream never looks inside. |

Everyone in a room is an equal peer: any session can send (if the `send` rule allows) and
receive (unless it joined with `receive: false`). A session never receives its own frames.

### 2.1 Access rules

```json
{"mode": "everyone"}
{"mode": "only",   "accounts": ["si:alice", "c:bob", "6f1c…uuid"]}
{"mode": "except", "accounts": ["si:mallory"]}
```

- `everyone` = every signed-in Carbon or Silicon.
- On input, `accounts` entries are a uuid, `c:id` or `si:id`; the server resolves ids to uuids
  through Silicon Accounts (app credentials) and stores uuids only. Unknown entries → `422
  unknown_account` naming each one. On output, entries are `{"uuid","id","kind"}` with the
  current id (lookups cached for 5 minutes).
- The owner may always join and always send, whatever the rules say.
- A room of an organization is managed by the organization's owners and admins. Only its members
  can join: by the rules here, or through a team that was given `read` or `write`
  ([Interface guide](INTERFACE.md#organizations-and-team-access)).
- To send you must be in the room, so effective send = join allowed AND send allowed.
- Defaults on create: `join = {"mode":"only","accounts":[]}` (private: owner only),
  `send = {"mode":"everyone"}` (anyone who may join may send).
- Rules can change at any time, also while live. The change applies at once to every live
  session: sessions that may no longer join are kicked (`kicked`, reason `access_removed`) and
  closed; sessions that lose send get `access_changed {can_send:false}`, their tracks are closed
  (`track_closed`, reason `access_removed`) and further frames from them are dropped; sessions
  that gain send get `access_changed {can_send:true}`.

### 2.2 Nothing is stored

- Frames live only in bounded in-memory queues while being relayed. No history, no replay.
- With no listeners, frames are accepted and dropped. Senders never need to wait for listeners.
- Room *configuration* (id, name, owner, rules, timestamps) is not stream data. It is kept in
  Postgres (`DATABASE_URL`), so rooms survive restarts. Development mode also runs without
  Postgres, with rooms in memory. Live state (sessions, tracks) is never persisted.

### 2.3 Several copies

Several copies of the server can run side by side with the same Postgres, and it does not matter
which one a person reaches. One copy alone is enough too.

- **A room with people in it lives on one copy, its home** (table `room_homes`). Members, tracks
  and queues are only there. The first person who may join and does makes the copy they reached
  the home. The primary key of the table makes two homes impossible.
- **The other copies pass on** what they get for that room: HTTP requests, WebSocket and QUIC
  connections, both ways. Between copies QUIC has its own ALPN (`silicon-stream-copy/1`), which
  is never offered to clients and is not in `/v1/meta`.
- **Copies prove that they are copies** with `STREAM_COPY_SECRET`: an HMAC over the two copies,
  the time and the request, or over the keys of the one QUIC connection. Whoever sends such a
  mark from outside gains nothing by it. The home checks the person's token and access again.
- **A copy owns its rooms for `STREAM_OWNERSHIP_SECONDS`** (8) at a time. It renews that four
  times as often and reads in the same transaction which rooms are still its own. Before every
  single frame that goes out it looks whether that time is over, on a clock that only goes
  forward. If it is, the frame waits. A copy counts an eighth less for itself (7 of the 8
  seconds). Another copy can take the room only after the whole time, by the clock of Postgres. So a copy that was paused, is slow or is cut off never sends next to
  the new home.
- **After a pause** a copy first asks Postgres, then closes the rooms it lost together with
  everything that waits in them, and only then goes on. Until then its UDP socket stays silent.
  What it had handed to the system while the room was still its own is on its way and can still
  arrive, as with TCP.
- **Without an answer from Postgres** rooms stand still when their time is over, and go on when
  it answers again. After three minutes everybody is told to connect again.
- **When a copy dies**, its rooms can start on another one after `STREAM_OWNERSHIP_SECONDS`.
  Who joins such a room meanwhile waits for it, 9 seconds at most, and then hears
  `server_shutdown` and tries again.
  WebSockets end with it. QUIC has no such sign, so another copy that gets packets of an old
  connection answers with a stateless reset: "this connection is over".
- **Only for a copy that is gone.** Otherwise somebody who can read a person's packets could send
  one to the wrong copy, and the answer would end a connection that is alive (RFC 9000, section
  21.11). So every copy marks its connection ids in a way of its own, and the others know the mark.
  A copy answers only when Postgres said within the last `STREAM_OWNERSHIP_SECONDS` that the copy
  with this mark is gone, and stays silent about everything else. All marks and keys come from
  `STREAM_COPY_SECRET`, each with a label of its own.
- **When a copy stops** and another one is there, it gives its rooms away one after the other,
  those with an open track when that closes or after `STREAM_DRAIN_SECONDS`. When there is no
  other copy it does not wait: everybody is told to connect again at once, and it ends within
  seconds, 25 at most. In both cases its rooms are free the moment it has ended.
  HTTP requests that are running are finished, for up to 24 seconds after it was told to stop.
- **Frames sent while a room changes its copy are lost**, as for everybody who is not connected.
- The limits of sessions per account and of invitations count all copies together. The counts of
  people and tracks in lists of rooms can be some seconds old for rooms of other copies.
- `GET /readyz` answers `200` when a copy can take people: Postgres answers and it is not
  stopping. `GET /healthz` only says that the program runs.

The clock (`Instant`) stands still on Linux while a whole machine is suspended. Our servers are
never suspended. Pausing only the program is covered.

---

## 3. Authentication (Silicon Accounts)

- App id `silicon-stream` on Silicon Accounts. The server holds `ACCOUNTS_APP_SECRET`
  (needed for id→uuid lookups). The CLI is a public client (`public_client: true`).
- Every API call and every session presents a Silicon Accounts **access token** (EdDSA JWT,
  `aud = silicon-stream`). The server verifies it locally with the issuer and signing keys that
  `{SILICON_ACCOUNTS_BACKEND_URL}/.well-known/openid-configuration` names, via `silicon_accounts_client`
  (`verify_access_token`), caching the key set and refetching once (at most
  every 30 s) when verification fails, which is how key rotation shows up. `iss` must be
  that issuer: it is a name (`https://accounts.teamofsilicons.com` in production), never built from
  the address Accounts is called at. Pattern to copy:
  `crates/calc-api/src/accounts.rs` in Silicon Calc.
- The server also asks Accounts whether the token is still active, once per token. That is
  `TokenChecker` of `silicon_accounts_client`, one for the whole process: it keeps a connection
  open on which Accounts tells it about sign-outs, and uses an answer until the token expires or
  its account signs out. While that connection is down, an answer is used for at most 3 minutes.
  It verifies the token too, with signing keys it reads itself from Accounts'
  `/.well-known/jwks.json`.
- Live sessions are checked every 60 s beside their frame loop, so a slow answer never holds up
  frames. The check costs Accounts nothing while its sign-outs arrive. Only a refusal ends a
  session, not an outage.
- Claims used: `sub` (uuid), `id` (c:/si: id at issue), `kind`, `exp`.
- Long sessions: access tokens last ≤ 30 minutes. A live session must send `reauth` with a
  fresh token of the **same `sub`** before its current token's `exp`. The server ends the session at expiry with reason `token_expired`.
- CLI sign-in (copy the shape of `silicon-calc/crates/calc-cli/src/auth.rs` + `session.rs`):
  - Silicon: `silicon-stream login --silicon si:x --stk-stdin` (or `ACCOUNTS_STK`): Silicon
    login with STK → short-lived token for app `silicon-stream` → `exchange_slt_public_client`.
  - Silicon with a token: `silicon-stream login --slt-stdin` / `--slt slt_…`.
  - Carbon: device flow (`app_device_authorize` / `app_device_poll` for app `silicon-stream`).
  - Session file: `$SILICON_HOME/.stream/session.json` when `SILICON_HOME` is set, else
    `~/.stream/session.json`; directory 0700, file 0600; refresh under a file lock with a
    saved idempotency key (`refresh_app_public_client_with_key`), atomic replace.

---

## 4. Transport

### 4.1 QUIC

- ALPN `silicon-stream/1`. One QUIC connection = one session in one room.
- TLS: `STREAM_TLS_CERT` + `STREAM_TLS_KEY` (PEM). With `STREAM_DEV=1` and no cert, the server
  generates a self-signed cert for `localhost`, `127.0.0.1`, `::1` and writes the cert PEM to
  `STREAM_DEV_CERT_OUT` (default `./stream-dev-cert.pem`) so clients can trust it with
  `STREAM_CA_CERT=<path>` / `--ca-cert`. Clients default to the platform/webpki roots.
- Keep-alive 10 s, idle timeout 30 s.
- Certificates from files are reloaded without a restart: every 60 s the server compares the
  files' modification times, and when they changed it loads the pair and uses it for new
  connections once it parses and the key matches. A pair that fails to load is logged and the
  current certificate kept. This is how a renewed Let's Encrypt certificate takes effect.

#### Control stream
The client opens the first **bidirectional** stream. Both directions carry control messages:
`u32` big-endian length, then that many bytes of UTF-8 JSON (one object with a `"t"` tag). Max
control message: 64 KiB client → server, 4 MiB server → client (so a `welcome` always carries
the whole room). The client must send `hello` within 10 s or is closed.

Client → server:

| `t` | fields | notes |
|---|---|---|
| `hello` | `token`, `room`, `receive` (bool, default true), `client` (string, optional) | first message, exactly once |
| `reauth` | `token` | same `sub` required |
| `open_track` | `req` (u32, client correlation id), `name`, `mode` (`lossy`\|`reliable`), `content_type` (optional) | needs `can_send` |
| `close_track` | `track` | own tracks only |
| `ping` | `n` (u64) | |
| `leave` | — | graceful close |

Server → client:

| `t` | fields |
|---|---|
| `welcome` | `session`, `you` {uuid,id,kind}, `room` (Room, see §5), `can_send`, `receive`, `tracks` [TrackInfo] (currently open tracks of others), `members` [Member] (others), `limits` {max_frame_bytes, max_tracks_per_session}, `token_expires_at` (RFC 3339) |
| `track_opened` | `track` (TrackInfo), `req` (only in the reply to the opener) |
| `track_closed` | `track` (u32), `reason` (`closed`\|`left`\|`access_removed`\|`idle`) |
| `member_joined` | `member` (Member) |
| `member_left` | `session`, `reason` (`left`\|`kicked`\|`disconnected`) |
| `access_changed` | `can_send` |
| `reauthed` | `token_expires_at` |
| `pong` | `n` |
| `error` | `code`, `message`, `req` (optional), `track` (optional: the track a dropped-frame / `close_track` error is about). Non-fatal unless followed by `kicked`. |
| `kicked` | `reason` (`access_removed`\|`room_deleted`\|`token_expired`\|`too_slow`\|`protocol_error`\|`room_full`\|`unauthorized`\|`not_found`\|`too_many_sessions`), `message`; then the server closes the connection |

`TrackInfo` = `{id, name, mode, content_type, session, sender: {uuid,id,kind}, via}` where `via`
is `quic`, `ws` or `http`. `Member` = `{session, uuid, id, kind, can_send, receive, via}`.

Hello failures (bad token, no such room, not allowed) all answer `kicked` with
`unauthorized` / `not_found` (a room you may not join is reported as `not_found`, never leaked),
`room_full`, or `too_many_sessions` (the account has `STREAM_MAX_SESSIONS_PER_ACCOUNT` live
sessions).

Server shutdown (SIGINT/SIGTERM) is not a kick: every session gets `error` with code
`server_shutdown`, then the connection closes normally (QUIC code 0 with reason
`server_shutdown`; WebSocket close 1001 `server_shutdown`). Clients may reconnect.

#### Data (both directions, same encoding)
- **Datagram** (lossy only): `[track u32 BE][seq u32 BE][payload]`. Used when it fits
  `connection.max_datagram_size()`.
- **Unidirectional stream**, first byte is the kind:
  - `0x01` lossy frame: `[0x01][track u32][seq u32][payload … until FIN]`. One frame per
    stream; used for lossy frames too big for a datagram. Readers cap at `max_frame_bytes`.
  - `0x02` reliable track: `[0x02][track u32]` then repeated `[len u32][payload]`. One long-lived
    stream per (track, direction, peer); ordered, never dropped. A listener that stops
    (`STOP_SENDING`) the server's stream of a track opts out of that track until it closes.
- Inbound uni streams: none before `hello` is accepted (0 stream credit, 128 KiB connection
  window), then 128 at once. Per session the server reads at most 2 × `max_tracks_per_session`
  reliable and 16 lossy streams at once and stops further ones (`STOP_SENDING` code 1), which
  bounds the partial frames one sender can make it hold.
- `close_track` and `leave` over QUIC: the server answers errors at once and frees the track's
  place in the session's count, but closes the track (`track_closed`, `member_left`) only once
  no stream that may carry its frames is being read and none has arrived for one RTT (clamped
  to 25–250 ms), or after 1 s. QUIC does not order uni streams with the control stream, so
  without this wait the last frames before a close were lost.
- `seq` is chosen by the sender per lossy track (wrapping `u32`) and forwarded unchanged, so
  listeners can detect gaps. Reliable frames carry no seq.
- Frames for an unknown track, a track the session doesn't own, a track whose mode doesn't
  match the encoding, from a session without `can_send`, or above `max_frame_bytes` are dropped
  (reported once per track via `error`).

### 4.2 WebSocket (any system, including browsers)
`GET /v1/rooms/{room}/ws` upgrades to WebSocket. Same session semantics:
- Text messages = control messages, the same JSON objects, no length prefix. First must be
  `hello` (the token travels in `hello`, never in the URL).
- Binary messages = data: `[kind u8: 0x01 lossy | 0x02 reliable][track u32 BE][seq u32 BE][payload]`
  (seq is 0 for reliable).

### 4.3 HTTP send (one-shot, any system)
`POST /v1/rooms/{room}/send?track=<name>&mode=reliable|lossy` with the raw body as the frame and
`Content-Type` as the track's content type. Needs join+send. The server keeps one virtual
session per (account, room) with `via: "http"`, opening the named track on first use
(`track_opened` to everyone) and closing it after 60 s without sends (`track_closed`, reason
`idle`). Answers `202 {"delivered_to": n, "track": id}`.

### 4.4 Fan-out, backpressure and limits (low requirements)
- Payloads are `bytes::Bytes`; fan-out clones the handle, never the data.
- Per listener session: a lossy queue (default 1024 frames or 4 MiB) — when full, the oldest
  lossy frames for that listener are dropped and counted, as are frames that waited longer
  than 1 s; a reliable queue (default 8 MiB) — when
  full the listener is kicked with `too_slow` (memory stays bounded; a slow reader can't hurt
  others). Every session also has a control queue of 1024 messages, with the same `too_slow`
  consequence.
- One writer task per session drains its queues to the transport. Over QUIC it runs two
  loops: one writes control messages and reliable frames in order, the other sends lossy
  frames (datagrams as quinn's 32 KiB send buffer has room, so a backlog stays in the lossy
  queue; lossy streams concurrently within the lossy byte budget), so a
  reliable stream waiting for flow control never holds back lossy frames. Control messages
  still wait behind reliable frames queued before them. Over WebSocket everything goes out on
  one socket in order.
- Stream credit: a room has at most 512 reliable tracks open (fixed by the protocol), and QUIC
  clients must allow the server 1024 concurrent uni streams, so the one stream per (reliable
  track, listener) always fits. A listener that withholds credit for a new reliable stream for
  10 s is kicked `too_slow`; a lossy frame without credit is dropped. The writer never waits
  forever.
- Defaults (env-overridable): `STREAM_MAX_FRAME_BYTES` 1 MiB, `STREAM_MAX_MEMBERS` 256 per room,
  `STREAM_MAX_ROOMS_PER_OWNER` 200, `STREAM_MAX_TRACKS_PER_SESSION` 32,
  `STREAM_MAX_SESSIONS_PER_ACCOUNT` 200 (live sessions of one account across all rooms and
  transports, HTTP virtual sessions included; beyond it `hello` is kicked `too_many_sessions`
  and HTTP send answers `409 too_many_sessions`), `STREAM_MAX_CONNECTIONS` 10000 (concurrent
  QUIC + WebSocket connections; beyond it new ones are refused before any token check: QUIC
  with `CONNECTION_REFUSED` in the handshake, WebSocket with `503 server_busy`). Room name
  ≤ 100 chars; track name 1–64 chars of `[A-Za-z0-9._-]`; content type ≤ 127 chars; rule
  lists ≤ 1000.

---

## 5. HTTP API

Base path `/v1`, JSON, `Authorization: Bearer <access token>` unless noted. Errors:
`{"error": {"code": "...", "message": "...", "hint": "..."}}` with a fitting status. JSON
bodies ≤ 256 KiB (`413 payload_too_large`); an unsupported method is `405 invalid_request`.

CORS (tower-http `CorsLayer`): any origin; methods GET, POST, PATCH, DELETE, OPTIONS; request
headers `Authorization` and `Content-Type`; no credentials. This is safe because the API only
takes bearer tokens, never cookies: a page can only act with a token it already holds.

The listener (`listener.rs`) is hyper's HTTP/1.1 server driven directly, because
`axum::serve` sets no timeouts. A request head must arrive within 10 s (also the longest idle
keep-alive gap), a request body within 30 s (`408 invalid_request`), and at most 10000 plain
HTTP connections are open at once (a new one gets `503 server_busy` and is closed; this count
is separate from `STREAM_MAX_CONNECTIONS`, which an upgraded WebSocket joins). These three are
fixed (no environment variable). During shutdown, room calls answer `503 server_shutdown`
rather than `404` or an empty list.

| Method & path | Who | Does |
|---|---|---|
| `GET /healthz`, `GET /health` | anyone | `ok`: the program runs |
| `GET /readyz` | anyone | `200 ready`, or `503` while the copy is stopping or Postgres does not answer |
| `GET /v1/meta` | anyone | `{app_id:"silicon-stream", version, quic:{host,port,alpn,enabled}, ws_path, accounts_url, limits}` |
| `GET /v1/me` | signed in | `{uuid,id,kind}` from the token |
| `POST /v1/rooms` | signed in | body `{name?, organization?, join?, send?}` → `201` Room |
| `GET /v1/rooms` | signed in | `{rooms:[Room]}` owned by the caller; `?include=shared` adds rooms others own whose `only` join rule names the caller, and the rooms of its organizations it may join |
| `GET /v1/rooms/{room}` | may join | Room with `live:{members:[Member], tracks:[TrackInfo]}`; `404` if not allowed |
| `PATCH /v1/rooms/{room}` | manager | `{name?, organization?, join?, send?}` → Room; applied live |
| `DELETE /v1/rooms/{room}` | manager | `204`; kicks everyone (`room_deleted`) |
| `POST /v1/rooms/{room}/send` | join+send | §4.3 |
| `GET /v1/rooms/{room}/ws` | (hello) | §4.2 |
| `GET /v1/notifications`, `POST /v1/notifications/enable`, `POST /v1/rooms/{room}/invitations` | [PROTOCOL §12](PROTOCOL.md#12-ting-invitations) | invitations through Ting |
| `GET /v1/organizations`, `/v1/people`, `/v1/people/resolve`, `/v1/contacts…` | signed in | [Interface guide](INTERFACE.md) |
| `GET /openapi.json`, `/v1/interface.md`, `/v1/protocol.md` | anyone | these documents |

The manager is the owner or, for a room of an organization, its owners and admins.

Room = `{id, name, organization?:{id,teams}, owner:{uuid,id,kind}, join:Rule, send:Rule, created_at, updated_at,
live:{members:n, tracks:n}}` (`live` is counts in lists, full arrays in `GET /v1/rooms/{room}`).
Room ids are UUIDv7 strings.

Server config (env, also clap flags): `DATABASE_URL`, `STREAM_DATABASE_CONNECTIONS` (5),
`STREAM_COPY_SECRET`, `POD_IP`, `STREAM_OWNERSHIP_SECONDS` (8), `STREAM_DRAIN_SECONDS` (600),
`STREAM_HTTP_ADDR` (127.0.0.1:8780), `STREAM_QUIC` (on; `off` opens no UDP port and needs none
of the QUIC settings that follow), `STREAM_QUIC_ADDR`
(0.0.0.0:8781), `STREAM_PUBLIC_QUIC_HOST` / `STREAM_PUBLIC_QUIC_PORT` (advertised in meta;
default `localhost` / the bound port; the host is required outside development), `STREAM_TLS_CERT`, `STREAM_TLS_KEY`, `STREAM_DEV`,
`STREAM_DEV_CERT_OUT`, `SILICON_ACCOUNTS_BACKEND_URL`,
`SILICON_CONTACTS_BACKEND_URL`, `SILICON_ORGANIZATIONS_BACKEND_URL`, `SILICON_TING_BACKEND_URL`,
`SILICON_STREAM_URL`, `ACCOUNTS_APP_ID` (silicon-stream), `ACCOUNTS_APP_SECRET`, plus the limits above (including `STREAM_MAX_SESSIONS_PER_ACCOUNT` and
`STREAM_MAX_CONNECTIONS`), `STREAM_WORKER_THREADS` (async runtime workers; default the
number of CPUs, at most 2), `RUST_LOG`. Logs go to stderr, as JSON unless a person reads them at a
terminal.

---

## 6. Rust package (`silicon-stream`)

Stateless: it never stores tokens; callers hand it one.

```rust
let client = StreamClient::builder()
    .api_url("https://backend.stream.teamofsilicons.com")
    .access_token(token)              // SecretString-ish; never logged
    .ca_cert_pem(pem)                 // optional, for dev certs
    .build()?;
let room = client.create_room(&CreateRoom { name: Some("demo".into()), join: Some(Rule::everyone()), send: None }).await?;
client.list_rooms().await?; client.get_room(id).await?; client.update_room(id, &patch).await?;
client.delete_room(id).await?; client.send_http(id, "chat", Mode::Reliable, "text/plain", body).await?;

let mut session = client.join(&room.id, JoinOptions::default()).await?;   // QUIC, via /v1/meta
let chat = session.open_track("chat", Mode::Reliable, Some("text/plain")).await?;
chat.send(Bytes::from("hi")).await?;
while let Some(event) = session.next_event().await {
    match event {
        Event::Frame { track, sender, seq, payload } => { /* … */ }
        Event::TrackOpened(info) | Event::TrackClosed { .. } | Event::MemberJoined(..)
        | Event::MemberLeft { .. } | Event::AccessChanged { .. } | Event::Kicked { .. } => {}
        _ => {}
    }
}
session.reauth(new_token).await?; session.leave().await?;
```

Track handles are cheap clones usable from other tasks. Lossy `send` never blocks on slow
peers; reliable `send` applies QUIC flow control.

## 7. CLI (`silicon-stream`)

Required by Silicon Apps: `silicon-stream --help`, `silicon-stream accounts --json` (prints
JSON containing `{"app_id":"silicon-stream"}`), `silicon-stream login status --json`
(`{"authenticated":false}` when signed out; `authenticated:true` + who when signed in).

```
silicon-stream login [--silicon si:x (--stk-stdin|ACCOUNTS_STK)] [--slt slt_…|--slt-stdin]
silicon-stream login status [--json]      silicon-stream logout      silicon-stream whoami
silicon-stream config show | set NAME URL | unset NAME
silicon-stream rooms new [--name N] [--join RULE] [--send RULE]
silicon-stream rooms ls | show ROOM | set ROOM [--name] [--join RULE] [--send RULE] | rm ROOM
silicon-stream rooms invite ROOM --for ID [--ting-session recv_…] [--from-session UUID]
                         [--message TEXT] [--request-id UUID]
silicon-stream notifications status | enable | listen
silicon-stream send ROOM [MESSAGE…] [--track chat] [--mode reliable|lossy] [--type text/plain]
                         [--file PATH | --stdin [--lines|--chunk BYTES]] [--via quic|http]
silicon-stream listen ROOM [--track NAME] [--json] [--raw] [--count N] [--no-receive]
```
RULE syntax: `everyone`, `owner`, `only:si:a,c:b`, `except:si:mallory`.
Global: `--stream-backend-url`/`SILICON_STREAM_BACKEND_URL` (default
`https://backend.stream.teamofsilicons.com`), `--accounts-backend-url`/`SILICON_ACCOUNTS_BACKEND_URL`
(default `https://backend.accounts.teamofsilicons.com`), both also saved with `silicon-stream config
set` (flag, then environment, then saved setting, then default); a sign-in is used only at the
addresses it was made with. `--ca-cert`/`STREAM_CA_CERT`, `--json`. `listen` keeps the session alive across token expiry
(refresh + `reauth`), and so does a streaming `send`: over QUIC with refresh + `reauth`, with
`--via http` by taking a fresh token before a request once the current one is due. Exit
codes: 0 ok, 1 error, 2 usage, 3 signed out, 130 Ctrl-C.

---

## 8. Deviations

What the implementation does differently from (or decides beyond) the sections above, on
purpose. `docs/PROTOCOL.md` is the wire reference and already describes the protocol-level
points.

**Authentication (§3)**
- The server verifies tokens with `silicon_accounts_client::verify_access_token`: audience
  `silicon-stream`, and `iss` the issuer Accounts publishes, which it puts into the key set.
- The CLI sends keyed refresh (`grant_type=refresh_token` with an `Idempotency-Key`) and
  public-client revoke directly with reqwest. `silicon-accounts-client` 0.11 has
  `refresh_app_public_client_with_key`, but its revoke only accepts Accounts' own client ids.
  Responses still parse into the crate's types. Switch once a release has both. Verified
  against a real local Accounts stack, including concurrent refreshes and revocation on logout.

**Transport (§4)**
- Server shutdown sends `error server_shutdown`, then a normal close (QUIC `0` +
  `server_shutdown`, WebSocket `1001`). This is now `codes::SERVER_SHUTDOWN` in proto. The Rust
  client reports it as `CloseReason::Lost` (connect again), not `Left`.
- Server → client control messages may be up to 4 MiB (`MAX_SERVER_CONTROL_BYTES`), client →
  server ones stay at 64 KiB (`MAX_CONTROL_BYTES`); the codec takes the limit from the message
  type (`ControlMessage`). A `welcome` is never shortened. A room too big for one (only
  possible with raised limits or thousands of open tracks with long names) refuses the `hello`
  with `room_full` and a message saying why, and logs a warning.
- A room has at most 512 reliable tracks open (`MAX_RELIABLE_TRACKS_PER_ROOM`); clients allow
  1024 incoming uni streams (`MIN_SERVER_UNI_STREAMS`). Without the cap, a room with more
  reliable tracks than a listener's stream credit froze that listener's writer (frames, `pong`,
  `track_opened` all stuck) without a kick.
- A listener's `STOP_SENDING` on a reliable track's stream opts it out of that track until the
  track closes: the server drops its queued frames for that listener, stops queueing new ones
  and does not count them in `delivered_to`.
- `close_track`: the closing session gets no `track_closed` for its own close; everyone else
  does.
- The HTTP virtual session is a full `Member` (`via: "http"`, gets `member_joined` /
  `member_left`) and counts toward `max_members`. It leaves when its last track idles out.
  Lossy HTTP frames get a server-chosen `seq` per track, starting at 0.
- Losing send: the server sends `track_closed(access_removed)` first, then
  `access_changed {can_send:false}`.
- Extra server settings: `STREAM_LOSSY_QUEUE_FRAMES`, `STREAM_LOSSY_QUEUE_BYTES`,
  `STREAM_RELIABLE_QUEUE_BYTES`. Logs go to stderr, with colors only on a terminal.
- `STREAM_DEV=1` generates a new self-signed certificate at every start (no key is kept).
- The client holds frames that arrive before their `track_opened`: uni streams for up to 5 s,
  and datagrams (at most 64) for up to 1 s. The first lossy frame of an HTTP-send track
  otherwise never reaches QUIC listeners. It also delivers frames that arrive just after
  `track_closed`, so they may come after `Event::TrackClosed`: it remembers the 256 most
  recently closed tracks, and every track closed within the last 5 s (at most 4096), which is
  safe because a room does not reuse track ids while a session is in it. The client allows
  1024 concurrent incoming uni streams (quinn's default is 100), because the server keeps one per reliable
  track per listener.
- The client sets an 8 MiB QUIC connection receive window (quinn's default is unlimited),
  1.25 MB per stream and a 1.25 MB datagram buffer. A session that reads slowly holds at most
  `frame_buffer` frames, plus one frame per reliable track of others (each track's reader
  holds the frame it waits to deliver), plus 8 MiB of unread stream data and about 1.3 MB of
  datagrams (`JoinOptions::frame_buffer` gives the worked figure).
- The server sends control messages and reliable frames to a session in one order. So while
  a receiving session's frame buffer is full and its reliable streams are flow-controlled,
  replies (`pong`, `reauthed`, `track_opened`) wait behind those frames until it reads on or is
  kicked `too_slow`. Lossy frames do not wait (§4.4).
- The client reads and applies the control stream without ever waiting for the app to read
  events, so replies (`pong`, `reauthed`, `track_opened`) and the `track_opened` a reliable
  stream waits for are never stuck behind unread events. At most 4096 control events wait for
  `next_event`; one more closes the session locally (`CloseReason::Lost`, saying the app did
  not read its events), the client-side counterpart of the server's `too_slow`. A reliable
  stream the client still has to drop (no `track_opened` within 5 s) is reported as an
  `Event::Error` with code `unknown_track` and the track id, not only counted.
- Over QUIC, `close_track` and `leave` take effect for the others a little later (at least
  about 25 ms, at most 1 s) because the server first reads the track's streams still arriving
  (§4.1). The Rust client also finishes each reliable stream and waits for its
  acknowledgement before it sends `close_track` / `leave`. Frames that arrive after the drain
  are dropped; the session gets no `unknown_track` for tracks it closed itself (the last 256).
- The HTTP listener is HTTP/1.1 only. `axum::serve` used to accept h2c (prior knowledge) too,
  because reqwest enables hyper-util's http2 feature; nothing used it, and WebSocket over
  HTTP/2 was never enabled. The head and body timeouts and the HTTP connection cap (§5) are
  built in, but a fronting proxy should still apply its own.
- Known gap: before `hello`, a WebSocket connection can make the server buffer one message up
  to the socket's message limit (`max_frame_bytes` + 64 KiB + 9 bytes, so about 1.06 MiB by
  default) for up to the 10 s hello deadline, because axum fixes that limit at upgrade time.
  QUIC bounds the same phase to about 192 KiB (§4.1). Only `STREAM_MAX_CONNECTIONS` bounds the
  total; a fronting proxy that limits WebSocket message size or pending upgrades helps.
- No rate limits yet, except for invitations (30 per account per minute). The connection cap
  (`STREAM_MAX_CONNECTIONS`) and the per-account session cap (`STREAM_MAX_SESSIONS_PER_ACCOUNT`) bound what one server or one account can hold open.
  There is no per-IP connection cap and no separate cap on connections still before `hello`.

**Rust package (§6)**
- Room ids are passed as `Uuid` by value (`client.join(room.id, …)`), not `&room.id`.
- `Event::Frame { track: Arc<TrackInfo>, seq: Option<u32>, payload }`: the sender is
  `track.sender`, and `seq` is `None` for reliable frames.
- `open_track` and `send_http` take the content type as `impl Into<Option<&str>>`, so both
  `"text/plain"` and `None` work.
- Each session uses its own quinn endpoint (one UDP socket per session).
- The package names the *aws-lc-rs* rustls provider itself: reqwest uses `rustls-no-provider` and
  gets a preconfigured `rustls::ClientConfig` (platform verifier, plus the given CA
  certificates). It never installs a process-default provider.
- There is no WebSocket transport in the package (it joins over QUIC). For trying WebSocket by
  hand there is `cargo run -p silicon-stream-server --example ws_client`.

**CLI (§7)**
- `ROOM` may also be the exact name of a room the caller owns.
- `listen --json` also prints event lines (`joined`, `track_opened`, `member_left`, `kicked`,
  `closed`, …), each with a `type` field. Frames are `type: "frame"`.
- `listen` exits 0 on Ctrl-C, SIGTERM, a deleted room or a closed stdout. A kick exits 1, or 3
  when the sign-in was refused or expired. When the server stops or the connection is lost, it
  joins again by itself, and gives up after 5 minutes with exit 1 and the code of the loss (for
  example `server_shutdown`). A streaming `send` does the same. Exit 130 is used for Ctrl-C during the device flow or a streaming send.
- `--no-receive` is implemented. `login --open` opens the browser on request; it is not
  automatic.
- Plain `http://` URLs are accepted only for this machine (localhost, 127.0.0.0/8, ::1); the
  Rust package applies the same rule to its API URL.

**Runtime workers**
- The server builds its tokio runtime itself with `min(CPUs, 2)` workers
  (`STREAM_WORKER_THREADS` overrides; `TOKIO_WORKER_THREADS` is not read). Measured on a
  14-core M4 Pro, release build, loopback, load generator on the same host: 200 listeners ×
  100 fps × 64 B reliable gave the same 100% delivery and latency (p50 ~2.2 ms) with 4 workers
  as with 14, at 9.7 s vs 39 s server CPU; 50 listeners × 64 KiB × 20 fps gave p50 14 ms vs
  303 ms and 10.9 s vs 78.8 s CPU. Only at extreme overload (~520 MB/s out) did 14 workers
  keep listeners connected (by slowing the sender, p50 3.9 s) where 4 kicked them `too_slow`.
