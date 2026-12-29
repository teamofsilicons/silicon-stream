# silicon-stream: the Rust package

Last updated: 2026-12-26

## What this is

The Rust package for Silicon Stream: stream anything (text, audio, video frames, whiteboard changes)
live between Carbons, Silicons and apps, through the Stream relay. The CLI and `demos/codex-live` use
it, and so can any Rust app. It is not on crates.io yet, so add it from Git:

```toml
silicon-stream = { git = "https://github.com/teamofsilicons/silicon-stream" }
```

```rust
use silicon_stream::{Bytes, CreateRoom, Event, JoinOptions, Mode, Rule, StreamClient};

let client = StreamClient::builder()
    .api_url("https://backend.stream.teamofsilicons.com")
    .access_token(token)              // a Silicon Accounts access token for the app `silicon-stream`
    .build()?;
let room = client
    .create_room(&CreateRoom { name: Some("demo".into()), join: Some(Rule::everyone()), send: None })
    .await?;

let mut session = client.join(room.id, JoinOptions::default()).await?;   // QUIC
let chat = session.open_track("chat", Mode::Reliable, "text/plain").await?;
chat.send(Bytes::from("hi")).await?;
while let Some(event) = session.next_event().await {
    if let Event::Frame { track, payload, .. } = event {
        println!("{} on {}: {payload:?}", track.sender, track.name);
    }
}
```

## How it works

1. `StreamClient` (`src/client.rs`) makes the HTTP calls: rooms, `me`, invitations, `send_http`.
2. `join` asks the server for its QUIC address (`GET /v1/meta`), connects, sends `hello` with the token
   and waits for `welcome` (`src/session.rs`).
3. Background tasks (`src/tasks.rs`) read from the connection and put events in a queue
   (`src/event.rs`). Your app takes them out with `next_event`.
4. `open_track` returns a `Track` (`src/track.rs`). Lossy frames go out as QUIC datagrams, or as one
   stream for a big frame, and never wait. Reliable frames use one ordered stream per track.

`src/tls.rs` decides which certificates are trusted. `src/error.rs` holds the errors: each has a stable
`code()`, a `message()` and sometimes a `hint()`. `src/notifications.rs` receives Ting invitations and
is only built with the Cargo feature `notifications`.

## Run and test

```sh
cargo test --locked -p silicon-stream --all-features
STREAM_TOKEN=… cargo run -p silicon-stream --example chat    # a chat in the terminal
```

The tests against the real server are in `../stream-server/tests/e2e_client.rs`.

## Settings and addresses

The package reads no environment variables; the app passes everything to `StreamClient::builder()`:
`api_url`, `access_token`, `ca_cert_path` or `ca_cert_pem` (for a development server's own certificate),
and timeouts. The default address is `STREAM_BACKEND_URL` in `../stream-proto/src/endpoints.rs`.

## Where data is kept

Nowhere. The package never saves or renews tokens; the app does that.

## Things that surprise people

- **Keep calling `next_event`, even if you only send.** A session with 4096 unread events is closed with
  `CloseReason::Lost`. `JoinOptions::frame_buffer` sets how much frame data may wait.
- **Give it a new token in time.** Tokens last at most 30 minutes. Call `session.reauth(new_token)` before
  that, or the server closes the session.
- **It does not reconnect.** After a dropped connection, call `join` again. Frames sent in between are gone.
- **A track's last frames can arrive just after its `TrackClosed` event.**
- **A Ting receiver gets a new address each time it connects,** so share the new one.
