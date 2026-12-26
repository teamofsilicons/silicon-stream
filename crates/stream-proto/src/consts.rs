//! Protocol constants and the default limits from `docs/DESIGN.md` §4.4.
//!
//! Limits marked "default" are server configuration (env-overridable); clients learn the live
//! values from `welcome.limits` and `GET /v1/meta`. The others are fixed by the protocol.

use std::time::Duration;

/// QUIC ALPN of protocol version 1.
pub const ALPN: &[u8] = b"silicon-stream/1";
/// [`ALPN`] as a string (as advertised in `GET /v1/meta`).
pub const ALPN_STR: &str = "silicon-stream/1";
/// Wire protocol version (the number in [`ALPN`]).
pub const PROTOCOL_VERSION: u32 = 1;

/// The Silicon Accounts (and Silicon Apps) app id; access tokens must have
/// `aud = "silicon-stream"`.
pub const APP_ID: &str = "silicon-stream";

/// Default HTTP (and WebSocket) port.
pub const DEFAULT_HTTP_PORT: u16 = 8780;
/// Default QUIC (UDP) port.
pub const DEFAULT_QUIC_PORT: u16 = 8781;
/// Default `STREAM_HTTP_ADDR`.
pub const DEFAULT_HTTP_ADDR: &str = "127.0.0.1:8780";
/// Default `STREAM_QUIC_ADDR`.
pub const DEFAULT_QUIC_ADDR: &str = "0.0.0.0:8781";
/// Default `STREAM_PUBLIC_QUIC_HOST`.
pub const DEFAULT_PUBLIC_QUIC_HOST: &str = "localhost";
/// The QUIC host in `GET /v1/meta` of a server that takes no QUIC. Names under `.invalid` never
/// resolve, so a client that does not know about that fails at once.
pub const QUIC_OFF_HOST: &str = "quic-is-off.invalid";

/// HTTP API base path.
pub const API_BASE: &str = "/v1";
/// WebSocket path template (`{room}` is the room id), as advertised in `GET /v1/meta`.
pub const WS_PATH: &str = "/v1/rooms/{room}/ws";

/// Largest client → server control message (the JSON bytes, without the 4-byte length
/// prefix).
pub const MAX_CONTROL_BYTES: usize = 64 * 1024;
/// Largest server → client control message (the JSON bytes, without the 4-byte length
/// prefix). Bigger than [`MAX_CONTROL_BYTES`] so a `welcome` always carries the whole room:
/// rules with 1000 accounts, every member and every open track.
pub const MAX_SERVER_CONTROL_BYTES: usize = 4 * 1024 * 1024;

/// Default `STREAM_MAX_FRAME_BYTES`: largest frame payload.
pub const DEFAULT_MAX_FRAME_BYTES: u32 = 1024 * 1024;
/// Largest `STREAM_MAX_FRAME_BYTES` a server may be configured with (frames are held in memory
/// whole), and so the largest `max_frame_bytes` a client takes from a `welcome`.
pub const MAX_FRAME_BYTES_CEILING: u32 = 64 * 1024 * 1024;
/// Default `STREAM_MAX_MEMBERS`: sessions per room.
pub const DEFAULT_MAX_MEMBERS: u32 = 256;
/// Default `STREAM_MAX_ROOMS_PER_OWNER`.
pub const DEFAULT_MAX_ROOMS_PER_OWNER: u32 = 200;
/// Default `STREAM_MAX_TRACKS_PER_SESSION`.
pub const DEFAULT_MAX_TRACKS_PER_SESSION: u32 = 32;
/// Default `STREAM_MAX_SESSIONS_PER_ACCOUNT`: live sessions of one account across all rooms
/// and transports (HTTP virtual sessions included). One for each room an account may own
/// ([`DEFAULT_MAX_ROOMS_PER_OWNER`]), and below [`DEFAULT_MAX_MEMBERS`], so that one account
/// cannot fill a room.
pub const DEFAULT_MAX_SESSIONS_PER_ACCOUNT: u32 = 200;
/// Default `STREAM_MAX_CONNECTIONS`: concurrent QUIC + WebSocket connections per server.
pub const DEFAULT_MAX_CONNECTIONS: u32 = 10_000;

/// Most reliable tracks open in one room at a time (fixed by the protocol). The server keeps
/// one unidirectional stream open to each listener per reliable track of another session,
/// so this bounds the streams a listener must allow (see [`MIN_SERVER_UNI_STREAMS`]).
pub const MAX_RELIABLE_TRACKS_PER_ROOM: u32 = 512;
/// Concurrent unidirectional streams a QUIC client must let the server open (its
/// `initial_max_streams_uni`): one per reliable track of the room
/// ([`MAX_RELIABLE_TRACKS_PER_ROOM`]) plus room for lossy frames too big for a datagram.
pub const MIN_SERVER_UNI_STREAMS: u32 = 1024;

/// Default lossy queue per listener, in frames; when full, the oldest ones are dropped.
pub const DEFAULT_LOSSY_QUEUE_FRAMES: usize = 1024;
/// Default lossy queue per listener, in payload bytes.
pub const DEFAULT_LOSSY_QUEUE_BYTES: usize = 4 * 1024 * 1024;
/// Default reliable queue per listener, in payload bytes; when full the listener is kicked
/// with `too_slow`.
pub const DEFAULT_RELIABLE_QUEUE_BYTES: usize = 8 * 1024 * 1024;

/// Longest room name, in characters (Unicode scalar values).
pub const MAX_ROOM_NAME_CHARS: usize = 100;
/// Longest track name, in bytes (track names are ASCII).
pub const MAX_TRACK_NAME_LEN: usize = 64;
/// Longest content type, in bytes (content types are printable ASCII).
pub const MAX_CONTENT_TYPE_LEN: usize = 127;
/// Most accounts in one rule's `accounts` list.
pub const MAX_RULE_ACCOUNTS: usize = 1000;
/// Longest account handle accepted by the syntax check (after `c:` / `si:`).
pub const MAX_ACCOUNT_HANDLE_LEN: usize = 64;

/// The client must send `hello` within this time after opening the control stream.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
/// QUIC keep-alive interval.
pub const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// QUIC idle timeout.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Grace after a session token's `exp` before the server kicks with `token_expired`.
pub const TOKEN_GRACE: Duration = Duration::ZERO;
/// An HTTP-send track closes (`track_closed`, reason `idle`) after this long without sends.
pub const HTTP_TRACK_IDLE: Duration = Duration::from_secs(60);
/// How long the server caches an account id/uuid lookup.
pub const ACCOUNT_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
/// Minimum time between JWKS refetches triggered by a failed verification.
pub const JWKS_REFETCH_MIN_INTERVAL: Duration = Duration::from_secs(30);

/// Uni-stream / WebSocket kind byte of a lossy frame.
pub const KIND_LOSSY: u8 = 0x01;
/// Uni-stream / WebSocket kind byte of a reliable track (stream) or frame (WebSocket).
pub const KIND_RELIABLE: u8 = 0x02;

/// Control frame header: `u32` BE length.
pub const CONTROL_HEADER_LEN: usize = 4;
/// Datagram header: `[track u32][seq u32]`.
pub const DATAGRAM_HEADER_LEN: usize = 8;
/// Lossy uni-stream header: `[0x01][track u32][seq u32]`.
pub const LOSSY_STREAM_HEADER_LEN: usize = 9;
/// Reliable uni-stream header: `[0x02][track u32]`.
pub const RELIABLE_STREAM_HEADER_LEN: usize = 5;
/// Reliable record header: `[len u32]`.
pub const RECORD_HEADER_LEN: usize = 4;
/// WebSocket binary header: `[kind u8][track u32][seq u32]`.
pub const WS_HEADER_LEN: usize = 9;

/// QUIC application close code for a normal close (after `leave`, or the client going away).
pub const QUIC_CLOSE_NORMAL: u32 = 0;
/// QUIC application close code after `kicked`; the close reason bytes are the kick reason
/// (e.g. `too_slow`), so the reason survives even if the `kicked` message is lost.
pub const QUIC_CLOSE_KICKED: u32 = 1;
/// WebSocket close code after `kicked` (private-use range); the close reason text is the
/// kick reason. Normal closes use 1000.
pub const WS_CLOSE_KICKED: u16 = 4000;
