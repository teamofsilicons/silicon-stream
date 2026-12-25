//! [`ProtoError`] and the stable error codes used on the wire.

use std::io;

/// Stable error codes. HTTP errors (`{"error":{"code":…}}`), control `error` messages and
/// [`ProtoError::code`] all draw from this list; `docs/PROTOCOL.md` documents when each is used.
pub mod codes {
    // --- HTTP API --------------------------------------------------------------------------
    /// 401: missing, malformed, expired or otherwise invalid access token.
    pub const UNAUTHORIZED: &str = "unauthorized";
    /// 403: signed in and allowed to see the room, but not allowed to do this (e.g. not the
    /// owner).
    pub const FORBIDDEN: &str = "forbidden";
    /// 404: no such room, or a room the caller may not join (never leaked).
    pub const NOT_FOUND: &str = "not_found";
    /// 400: the request body or query is not valid. 405: the method is not supported on
    /// that path. 408: the request body did not arrive within the server's body deadline.
    pub const INVALID_REQUEST: &str = "invalid_request";
    /// 400: room name too long or contains control characters.
    pub const INVALID_ROOM_NAME: &str = "invalid_room_name";
    /// 400: a rule is malformed (unknown `mode`, CLI syntax error).
    pub const INVALID_RULE: &str = "invalid_rule";
    /// 400: a rule entry is not a uuid, `c:id` or `si:id`.
    pub const INVALID_ACCOUNT: &str = "invalid_account";
    /// 400: a rule lists more than [`crate::MAX_RULE_ACCOUNTS`] accounts.
    pub const TOO_MANY_ACCOUNTS: &str = "too_many_accounts";
    /// 422: a rule entry is well formed but Silicon Accounts does not know it.
    pub const UNKNOWN_ACCOUNT: &str = "unknown_account";
    /// 409: the owner already has `STREAM_MAX_ROOMS_PER_OWNER` rooms.
    pub const TOO_MANY_ROOMS: &str = "too_many_rooms";
    /// 413: an HTTP-send body is larger than `max_frame_bytes`, or a JSON request body is
    /// larger than 256 KiB.
    pub const PAYLOAD_TOO_LARGE: &str = "payload_too_large";
    /// 409 (HTTP send; also a kick reason): the room has `STREAM_MAX_MEMBERS` sessions.
    pub const ROOM_FULL: &str = "room_full";
    /// 409 (HTTP send; also a kick reason): the account already has
    /// `STREAM_MAX_SESSIONS_PER_ACCOUNT` live sessions on this server.
    pub const TOO_MANY_SESSIONS: &str = "too_many_sessions";
    /// 503 (WebSocket upgrade): the server has `STREAM_MAX_CONNECTIONS` connections. QUIC
    /// connections over the limit are refused during the handshake (`CONNECTION_REFUSED`).
    /// Also 503 to a new plain HTTP connection while the server holds its most (10000),
    /// after which that connection closes.
    pub const SERVER_BUSY: &str = "server_busy";
    /// 503: Silicon Accounts could not be reached for a lookup.
    pub const ACCOUNTS_UNAVAILABLE: &str = "accounts_unavailable";
    /// 500: a bug or an unexpected failure on the server.
    pub const INTERNAL: &str = "internal";

    // --- control `error` messages (non-fatal); the first five are also HTTP-send errors ----
    /// `open_track` (or a frame) from a session without `can_send`. HTTP send: 403.
    pub const SEND_NOT_ALLOWED: &str = "send_not_allowed";
    /// `open_track` beyond `max_tracks_per_session`. HTTP send: 409.
    pub const TOO_MANY_TRACKS: &str = "too_many_tracks";
    /// `open_track` with a name that fails [`crate::validate_track_name`]. HTTP send: 400.
    pub const INVALID_TRACK_NAME: &str = "invalid_track_name";
    /// `open_track` with a content type that fails [`crate::validate_content_type`]. HTTP
    /// send: 400.
    pub const INVALID_CONTENT_TYPE: &str = "invalid_content_type";
    /// `close_track` or frames for a track id the room does not have.
    pub const UNKNOWN_TRACK: &str = "unknown_track";
    /// `close_track` or frames for a track another session owns.
    pub const NOT_TRACK_OWNER: &str = "not_track_owner";
    /// A frame whose encoding does not match the track mode (datagram on a reliable track…).
    /// HTTP send: 409 (`mode` differs from the open track's).
    pub const MODE_MISMATCH: &str = "mode_mismatch";
    /// A frame payload above `max_frame_bytes` (also [`super::ProtoError::FrameTooLarge`]).
    pub const FRAME_TOO_LARGE: &str = "frame_too_large";
    /// `reauth` with a token that does not verify.
    pub const INVALID_TOKEN: &str = "invalid_token";
    /// `reauth` with a valid token of a different account (`sub`).
    pub const REAUTH_WRONG_ACCOUNT: &str = "reauth_wrong_account";
    /// A control message with a `t` the receiver does not know (it is ignored).
    pub const UNKNOWN_MESSAGE: &str = "unknown_message";
    /// A control message that is not valid JSON or misses fields
    /// (also [`super::ProtoError::Json`]).
    pub const INVALID_MESSAGE: &str = "invalid_message";
    /// Control `error` (and the QUIC / WebSocket close reason) every session gets when the
    /// server shuts down. Not a kick: connect again in a moment. Over HTTP, 503: a room call
    /// during shutdown, which changed nothing.
    pub const SERVER_SHUTDOWN: &str = "server_shutdown";

    // --- codec only (local errors, never sent as such) ---------------------------------------
    /// [`super::ProtoError::ControlTooLarge`] (above [`crate::MAX_CONTROL_BYTES`] client →
    /// server, [`crate::MAX_SERVER_CONTROL_BYTES`] server → client).
    pub const CONTROL_TOO_LARGE: &str = "control_too_large";
    /// [`super::ProtoError::Truncated`].
    pub const TRUNCATED: &str = "truncated";
    /// [`super::ProtoError::UnknownKind`].
    pub const UNKNOWN_KIND: &str = "unknown_kind";
    /// [`super::ProtoError::Io`].
    pub const IO: &str = "io";
}

/// An error from encoding, decoding or validating protocol data.
///
/// Every variant has a stable [`code`](ProtoError::code) from [`codes`]; the `Display` text is
/// a human message meant for logs and CLI output.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ProtoError {
    /// A control message is larger than its direction allows ([`crate::MAX_CONTROL_BYTES`]
    /// client → server, [`crate::MAX_SERVER_CONTROL_BYTES`] server → client).
    #[error("control message of {len} bytes exceeds the {max}-byte limit")]
    ControlTooLarge {
        /// Announced or encoded length.
        len: usize,
        /// The limit.
        max: usize,
    },
    /// A frame payload is larger than the reader's `max_frame_bytes`. For streams that end at
    /// FIN, `len` is "at least": reading stopped at `max + 1`.
    #[error("frame of {len} bytes exceeds the {max}-byte limit")]
    FrameTooLarge {
        /// Payload length (or the length read so far).
        len: usize,
        /// The limit.
        max: usize,
    },
    /// Input ended before a complete header or payload.
    #[error("{what} is truncated: it needs {needed} bytes")]
    Truncated {
        /// What was being read (`"datagram"`, `"control message"`…).
        what: &'static str,
        /// Bytes required to complete it.
        needed: usize,
    },
    /// An unknown kind byte at the start of a uni stream or WebSocket binary message.
    #[error("unknown {what} kind byte 0x{kind:02x}")]
    UnknownKind {
        /// `"uni stream"` or `"websocket frame"`.
        what: &'static str,
        /// The byte.
        kind: u8,
    },
    /// A control message is not valid JSON for the expected type.
    #[error("invalid control message: {0}")]
    Json(#[from] serde_json::Error),
    /// The underlying reader or writer failed.
    #[error("i/o error: {0}")]
    Io(#[from] io::Error),
    /// A value failed validation (track name, content type, room name, rule, account).
    #[error("{message}")]
    Invalid {
        /// A code from [`codes`], e.g. `invalid_track_name`.
        code: &'static str,
        /// What is wrong and how to fix it.
        message: String,
    },
}

impl ProtoError {
    /// The stable error code (see [`codes`]).
    pub fn code(&self) -> &'static str {
        match self {
            Self::ControlTooLarge { .. } => codes::CONTROL_TOO_LARGE,
            Self::FrameTooLarge { .. } => codes::FRAME_TOO_LARGE,
            Self::Truncated { .. } => codes::TRUNCATED,
            Self::UnknownKind { .. } => codes::UNKNOWN_KIND,
            Self::Json(_) => codes::INVALID_MESSAGE,
            Self::Io(_) => codes::IO,
            Self::Invalid { code, .. } => code,
        }
    }

    pub(crate) fn invalid(code: &'static str, message: impl Into<String>) -> Self {
        Self::Invalid {
            code,
            message: message.into(),
        }
    }
}
