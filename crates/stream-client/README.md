# silicon-stream

The Rust package for Silicon Stream: stream anything (text, audio and video frames,
whiteboard changes, telemetry…) in realtime between Carbons, Silicons and apps through the
Stream relay. Nothing is stored; a late joiner only gets what is sent after it joins.

```rust
use silicon_stream::{Bytes, CreateRoom, Event, JoinOptions, Mode, Rule, StreamClient};

let client = StreamClient::builder()
    .api_url("https://api.stream.teamofsilicons.com")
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

- `StreamClient`: the HTTP API (`meta`, `me`, rooms, `send_http`) and `join`.
- `Session` / `SessionHandle`: events, `open_track`, `reauth`, `ping`, `leave`, live members
  and tracks. Handles and `Track`s are `Clone + Send + Sync`.
- Lossy tracks use QUIC datagrams (or one stream per big frame) and never wait; reliable
  tracks use one ordered stream per track with QUIC flow control.
- Keep calling `next_event`, also in a send-only session (`receive: false`): received frames
  wait in a bounded buffer (`JoinOptions::frame_buffer`, which also documents the memory a
  slow reader holds), and at most 4096 other events wait unread; one more closes the session
  with `CloseReason::Lost`. Replies (`ping`, `reauth`, `open_track`) never wait behind unread
  events; they can wait behind reliable frames while the frame buffer is full, because the
  server sends them in one order. A track's last frames can arrive just after its
  `TrackClosed` event.
- Errors carry a stable `code()`, a `message()` and a `hint()`; `is_signed_out()`,
  `is_not_found()` and `is_transport()` cover the common cases.

The package never stores or refreshes tokens. Development servers (`STREAM_DEV=1`) use a
self-signed certificate: trust it with `.ca_cert_path(…)` / `.ca_cert_pem(…)`.

`examples/chat.rs` is a terminal chat (`cargo run -p silicon-stream --example chat`). The
wire protocol is in `docs/PROTOCOL.md`; the design in `docs/DESIGN.md` §6.
