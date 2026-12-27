//! Silicon Stream server: relays frames between the sessions of a room over QUIC, WebSocket
//! and HTTP. Nothing streamed is stored. See `docs/DESIGN.md` and `docs/PROTOCOL.md`.
//!
//! ```no_run
//! # async fn demo() -> anyhow::Result<()> {
//! let config = silicon_stream_server::Config { dev: true, ..Default::default() };
//! let server = silicon_stream_server::start(config).await?;
//! println!("HTTP on {}, QUIC on {:?}", server.http_addr(), server.quic_addr());
//! server.shutdown().await;
//! # Ok(()) }
//! ```
//!
//! Layout: [`config`] (env + flags), `tls`, `accounts` (token verification and lookups),
//! `rooms` (stored configuration, registry), `live` (a room's sessions, tracks and
//! fan-out), `outbox` (per-session bounded queues), `session` (transport-agnostic session
//! logic), `quic` / `ws` / `http` (transports and the API), `listener` (the HTTP
//! connections: timeouts and cap), `server` (start and shutdown).
//!
//! Several copies: `db` (Postgres, migrations), `store` (the shared tables), `cluster` (which
//! copy runs which room), `lease` and `socket` (until when a room is this copy's own),
//! `conn_ids` (whose QUIC connection a packet belongs to), `place` (rooms as the API works
//! with them), `proof` (copies know each other), `pass_http` / `pass_ws` /
//! `pass_quic` (what another copy has to do), `move_data` (the old state file).

mod accounts;
pub mod cli;
mod cluster;
pub mod config;
mod conn_ids;
mod contacts;
pub mod db;
mod http;
mod hub;
mod lease;
mod listener;
mod live;
pub mod move_data;
mod organizations;
mod outbox;
mod pass_http;
mod pass_quic;
mod pass_ws;
mod people;
mod place;
mod proof;
mod quic;
mod quiet;
mod rooms;
mod server;
mod session;
mod socket;
mod store;
mod sync;
mod ting;
mod tls;
mod ws;

pub use config::{AppSecret, Config};
pub use server::{RunningServer, start};

/// The server version, as reported by `GET /v1/meta`.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The `error` code (and QUIC / WebSocket close reason) sessions get when the server shuts
/// down. Not a kick: clients may reconnect.
pub const SERVER_SHUTDOWN: &str = silicon_stream_proto::codes::SERVER_SHUTDOWN;
