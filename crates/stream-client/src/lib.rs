//! # silicon-stream
//!
//! The Rust package for [Silicon Stream]: stream anything (text, audio and video frames,
//! whiteboard changes, telemetry…) in realtime between Carbons, Silicons and apps. Stream
//! is a relay: a sender sends to the server, the server forwards to everyone else in the
//! room. Nothing is stored; a late joiner only gets what is sent after it joins.
//!
//! - [`StreamClient`]: the HTTP API (rooms, [`send_http`](StreamClient::send_http)) and
//!   [`join`](StreamClient::join), which opens a live QUIC [`Session`].
//! - [`Session`]: read [`Event`]s with [`next_event`](Session::next_event).
//! - [`SessionHandle`] (what `Session` dereferences to; `Clone + Send + Sync`): open
//!   [`Track`]s, [`reauth`](SessionHandle::reauth), [`ping`](SessionHandle::ping),
//!   [`leave`](SessionHandle::leave), and the session's live state (members, tracks).
//! - [`Track`] (`Clone + Send + Sync`): [`send`](Track::send) frames, [`close`](Track::close).
//!
//! The package is stateless: it never stores or refreshes tokens. Get a Silicon Accounts
//! access token for the app `silicon-stream` (the `silicon-stream` CLI or the
//! `silicon-accounts-client` crate can) and hand it over; before it expires, give live
//! sessions a fresh one with [`reauth`](SessionHandle::reauth) and get a client with
//! [`with_access_token`](StreamClient::with_access_token).
//!
//! ## Example
//!
//! ```no_run
//! use silicon_stream::{Bytes, CreateRoom, Event, JoinOptions, Mode, Rule, StreamClient};
//!
//! # async fn demo(token: String, new_token: String, pem: Vec<u8>) -> Result<(), silicon_stream::Error> {
//! let client = StreamClient::builder()
//!     .api_url("https://backend.stream.teamofsilicons.com")
//!     .access_token(token)    // kept secret: never in Debug output or logs
//!     .ca_cert_pem(pem)       // optional, for development certificates
//!     .build()?;
//!
//! let room = client
//!     .create_room(&CreateRoom { name: Some("demo".into()), join: Some(Rule::everyone()), send: None })
//!     .await?;
//! client.list_rooms().await?;
//! client.get_room(room.id).await?;
//! client.send_http(room.id, "chat", Mode::Reliable, "text/plain", "hi over HTTP").await?;
//!
//! let mut session = client.join(room.id, JoinOptions::default()).await?;
//! let chat = session.open_track("chat", Mode::Reliable, "text/plain").await?;
//! chat.send(Bytes::from("hi")).await?;
//!
//! // Tracks and handles are cheap clones usable from other tasks.
//! let video = session.open_track("video", Mode::Lossy, None).await?;
//! tokio::spawn(async move {
//!     // Lossy sends never wait for the network.
//!     let _ = video.send(vec![0u8; 1200]).await;
//! });
//!
//! while let Some(event) = session.next_event().await {
//!     match event {
//!         Event::Frame { track, seq, payload } => {
//!             println!("{} on {} (seq {seq:?}): {} bytes", track.sender, track.name, payload.len());
//!         }
//!         Event::TrackOpened(info) => println!("{} opened {}", info.sender, info.name),
//!         Event::MemberJoined(member) => println!("{} joined", member.id),
//!         Event::Kicked { reason, message } => println!("kicked ({reason}): {message}"),
//!         Event::Closed(reason) => println!("closed: {reason}"),
//!         _ => {}
//!     }
//! #   break;
//! }
//! session.reauth(new_token).await?;
//! session.leave().await?;
//! # Ok(()) }
//! ```
//!
//! ## Transport
//!
//! Sessions use QUIC (ALPN `silicon-stream/1`): a control stream for JSON messages, QUIC
//! datagrams for lossy frames that fit, one unidirectional stream per bigger lossy frame,
//! and one long-lived unidirectional stream per reliable track. Lossy sends never wait;
//! reliable sends follow QUIC flow control. Received frames wait in a bounded buffer
//! ([`JoinOptions::frame_buffer`]) and at most 4096 other events wait unread (one more closes
//! the session): keep calling `next_event`, also in a send-only session. A track's last
//! frames can come just after its [`Event::TrackClosed`]. The wire format is in
//! `docs/PROTOCOL.md` and the [`proto`] crate.
//!
//! TLS trusts the platform's roots; for a development server (`STREAM_DEV=1`), trust the
//! certificate it writes with [`ca_cert_path`](StreamClientBuilder::ca_cert_path) /
//! [`ca_cert_pem`](StreamClientBuilder::ca_cert_pem).
//!
//! [Silicon Stream]: https://stream.teamofsilicons.com

mod client;
mod error;
mod event;
mod session;
mod tasks;
mod tls;
mod track;

/// Optional Ting receiver for invitations; does not join rooms or acknowledge notifications.
#[cfg(feature = "notifications")]
pub mod notifications;

pub use client::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_REPLY_TIMEOUT, DEFAULT_TIMEOUT, StreamClient,
    StreamClientBuilder, USER_AGENT,
};
pub use error::{BoxError, Error, NO_TOKEN, Result};
pub use event::{CloseReason, Event};
pub use session::{DEFAULT_FRAME_BUFFER, JoinOptions, Session, SessionHandle, SessionStats};
pub use track::Track;

/// The shared wire contract: types, control messages, codecs, limits and error codes.
pub use silicon_stream_proto as proto;

pub use bytes::Bytes;
pub use silicon_stream_proto::{
    AccountKind, AccountRef, AccountSelector, AccountUuid, ApiError, CreateRoom, KickReason,
    Limits, Member, MemberLeftReason, Meta, Mode, OrganizationRoom, QuicInfo, Room, RoomLive, Rule,
    RuleSpec, SendReceipt, ServerLimits, TeamAccess, TrackClosedReason, TrackInfo, UpdateRoom, Via,
    parse_rule,
};
pub use silicon_stream_proto::{InviteReceipt, InviteRequest, NotificationInfo};
pub use time::OffsetDateTime;
pub use uuid::Uuid;
