//! Control messages (`docs/DESIGN.md` §4.1): JSON objects tagged by `"t"`.
//!
//! Over QUIC they travel on the first bidirectional stream with a `u32` length prefix
//! ([`crate::codec::read_control`] / [`crate::codec::write_control`]); over WebSocket as text
//! messages ([`crate::codec::encode_control_text`] / [`crate::codec::decode_control_text`]).
//! A message with an unknown `t` decodes as `Unknown` so either side can ignore it.

use std::fmt;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::account::AccountRef;
use crate::types::{Limits, Member, Mode, Room, TrackInfo};

/// An access token inside `hello` / `reauth`. Serializes as a plain string; `Debug` never
/// shows it, so logging a [`ClientMsg`] cannot leak it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Token(String);

impl Token {
    /// Wraps a token.
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    /// The token text. Do not log it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Token(<redacted>)")
    }
}

impl From<String> for Token {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for Token {
    fn from(s: &str) -> Self {
        Self(s.to_owned())
    }
}

fn default_true() -> bool {
    true
}

/// Client → server control message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ClientMsg {
    /// First message, exactly once, within 10 s.
    Hello {
        /// Silicon Accounts access token (`aud = silicon-stream`).
        token: Token,
        /// Room id.
        room: Uuid,
        /// Whether to receive frames (default `true`); `false` for send-only sessions.
        #[serde(default = "default_true")]
        receive: bool,
        /// Free-form client name/version, e.g. `silicon-stream-cli/0.1.0`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        client: Option<String>,
    },
    /// A fresh token of the same account (`sub`) before the current one expires.
    Reauth {
        /// The new access token.
        token: Token,
    },
    /// Opens a track; answered by `track_opened` (with `req`) or `error` (with `req`).
    OpenTrack {
        /// Client correlation id, echoed in the reply.
        req: u32,
        /// Track name, `[A-Za-z0-9._-]{1,64}`.
        name: String,
        /// Lossy or reliable.
        mode: Mode,
        /// Optional content type (printable ASCII, ≤ 127).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content_type: Option<String>,
    },
    /// Closes one of this session's tracks.
    CloseTrack {
        /// Track id.
        track: u32,
    },
    /// Liveness / RTT probe; answered by `pong` with the same `n`.
    Ping {
        /// Any number (keep it below 2^53 for JavaScript peers).
        n: u64,
    },
    /// Graceful close.
    Leave,
    /// A message type this version does not know (received only; never send it).
    #[serde(other)]
    Unknown,
}

impl ClientMsg {
    /// The `t` tag.
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Hello { .. } => "hello",
            Self::Reauth { .. } => "reauth",
            Self::OpenTrack { .. } => "open_track",
            Self::CloseTrack { .. } => "close_track",
            Self::Ping { .. } => "ping",
            Self::Leave => "leave",
            Self::Unknown => "unknown",
        }
    }
}

/// The body of `welcome` (boxed in [`ServerMsg::Welcome`] to keep the enum small).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Welcome {
    /// This session's id.
    pub session: Uuid,
    /// The signed-in account.
    pub you: AccountRef,
    /// The room (with `live` counts).
    pub room: Room,
    /// Whether this session may send.
    pub can_send: bool,
    /// Whether this session receives frames (echo of `hello.receive`).
    pub receive: bool,
    /// Currently open tracks of other sessions.
    pub tracks: Vec<TrackInfo>,
    /// Other sessions in the room.
    pub members: Vec<Member>,
    /// Limits for this session.
    pub limits: Limits,
    /// When the current token expires (RFC 3339); `reauth` before this.
    #[serde(with = "time::serde::rfc3339")]
    pub token_expires_at: OffsetDateTime,
}

/// Server → client control message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum ServerMsg {
    /// Reply to a successful `hello`.
    Welcome(Box<Welcome>),
    /// A track opened (by anyone; `req` only in the reply to the opener).
    TrackOpened {
        /// The track.
        track: TrackInfo,
        /// The opener's `open_track.req`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        req: Option<u32>,
    },
    /// A track closed.
    TrackClosed {
        /// Track id.
        track: u32,
        /// Why.
        reason: TrackClosedReason,
    },
    /// Another session joined.
    MemberJoined {
        /// The new member.
        member: Member,
    },
    /// Another session left.
    MemberLeft {
        /// Its session id.
        session: Uuid,
        /// Why.
        reason: MemberLeftReason,
    },
    /// This session's send permission changed (rules changed while live).
    AccessChanged {
        /// The new value.
        can_send: bool,
    },
    /// `reauth` accepted.
    Reauthed {
        /// When the new token expires (RFC 3339).
        #[serde(with = "time::serde::rfc3339")]
        token_expires_at: OffsetDateTime,
    },
    /// Reply to `ping`.
    Pong {
        /// The ping's `n`.
        n: u64,
    },
    /// A non-fatal error (unless a `kicked` follows).
    Error {
        /// Stable code from [`crate::codes`].
        code: String,
        /// Human message.
        message: String,
        /// The `open_track.req` this answers, if any.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        req: Option<u32>,
        /// The track this is about (dropped frames, `close_track`), if any.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        track: Option<u32>,
    },
    /// The server is closing this session; the connection closes right after.
    Kicked {
        /// Why.
        reason: KickReason,
        /// Human message.
        message: String,
    },
    /// A message type this version does not know (ignore it).
    #[serde(other)]
    Unknown,
}

impl ServerMsg {
    /// The `t` tag.
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Welcome(_) => "welcome",
            Self::TrackOpened { .. } => "track_opened",
            Self::TrackClosed { .. } => "track_closed",
            Self::MemberJoined { .. } => "member_joined",
            Self::MemberLeft { .. } => "member_left",
            Self::AccessChanged { .. } => "access_changed",
            Self::Reauthed { .. } => "reauthed",
            Self::Pong { .. } => "pong",
            Self::Error { .. } => "error",
            Self::Kicked { .. } => "kicked",
            Self::Unknown => "unknown",
        }
    }

    /// An `error` message.
    pub fn error(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Error {
            code: code.into(),
            message: message.into(),
            req: None,
            track: None,
        }
    }

    /// A `kicked` message.
    pub fn kicked(reason: KickReason, message: impl Into<String>) -> Self {
        Self::Kicked {
            reason,
            message: message.into(),
        }
    }
}

macro_rules! reason_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident => $s:literal,)+ }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $($(#[$vmeta])* $variant,)+
            /// A reason this version does not know (received only).
            #[serde(other)]
            Unknown,
        }

        impl $name {
            /// The wire string.
            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $s,)+
                    Self::Unknown => "unknown",
                }
            }

            /// Parses a wire string (e.g. a QUIC / WebSocket close reason); anything
            /// unrecognized is `Unknown`.
            pub fn from_wire(s: &str) -> Self {
                match s {
                    $($s => Self::$variant,)+
                    _ => Self::Unknown,
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }
    };
}

reason_enum! {
    /// Why the server closed a session (`kicked.reason`).
    KickReason {
        /// The join rule changed and no longer lets this account in.
        AccessRemoved => "access_removed",
        /// The owner deleted the room.
        RoomDeleted => "room_deleted",
        /// No valid `reauth` within 30 s after the token's `exp`.
        TokenExpired => "token_expired",
        /// The session did not keep up: its reliable queue (8 MiB by default) or its control
        /// queue (1024 messages) overflowed, or it gave the server no stream credit for 10 s.
        TooSlow => "too_slow",
        /// The peer broke the protocol (no `hello` in time, bad framing, second `hello`…).
        ProtocolError => "protocol_error",
        /// The room has the maximum number of sessions.
        RoomFull => "room_full",
        /// The `hello` token is missing, invalid or expired.
        Unauthorized => "unauthorized",
        /// No such room, or one this account may not join.
        NotFound => "not_found",
        /// `hello` from an account that already has `STREAM_MAX_SESSIONS_PER_ACCOUNT` live
        /// sessions on this server.
        TooManySessions => "too_many_sessions",
    }
}

reason_enum! {
    /// Why a track closed (`track_closed.reason`).
    TrackClosedReason {
        /// Its sender sent `close_track`.
        Closed => "closed",
        /// Its sender's session left.
        Left => "left",
        /// Its sender lost send permission.
        AccessRemoved => "access_removed",
        /// HTTP-send track without sends for 60 s.
        Idle => "idle",
    }
}

reason_enum! {
    /// Why a member left (`member_left.reason`).
    MemberLeftReason {
        /// It sent `leave`.
        Left => "left",
        /// The server kicked it.
        Kicked => "kicked",
        /// The connection dropped.
        Disconnected => "disconnected",
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use time::macros::datetime;

    use super::*;
    use crate::account::AccountKind;
    use crate::rule::Rule;
    use crate::types::{RoomLive, Via};

    const U: &str = "550e8400-e29b-41d4-a716-446655440000";
    const S: &str = "0192f3a0-0000-7000-8000-000000000001";
    const R: &str = "0192f3a0-0000-7000-8000-00000000000a";

    fn uuid(s: &str) -> Uuid {
        Uuid::parse_str(s).unwrap()
    }

    fn alice() -> AccountRef {
        AccountRef {
            uuid: uuid(U).into(),
            id: "si:alice".into(),
            kind: AccountKind::Silicon,
        }
    }

    fn alice_json() -> Value {
        json!({"uuid": U, "id": "si:alice", "kind": "silicon"})
    }

    fn track() -> TrackInfo {
        TrackInfo {
            id: 3,
            name: "audio".into(),
            mode: Mode::Lossy,
            content_type: Some("audio/opus".into()),
            session: uuid(S),
            sender: alice(),
            via: Via::Quic,
        }
    }

    fn track_json() -> Value {
        json!({"id": 3, "name": "audio", "mode": "lossy", "content_type": "audio/opus",
               "session": S, "sender": alice_json(), "via": "quic"})
    }

    fn member() -> Member {
        Member {
            session: uuid(S),
            uuid: uuid(U).into(),
            id: "si:alice".into(),
            kind: AccountKind::Silicon,
            can_send: false,
            receive: true,
            via: Via::Http,
        }
    }

    fn member_json() -> Value {
        json!({"session": S, "uuid": U, "id": "si:alice", "kind": "silicon",
               "can_send": false, "receive": true, "via": "http"})
    }

    fn check<T>(msg: T, expected: Value)
    where
        T: Serialize
            + serde::de::DeserializeOwned
            + crate::codec::ControlMessage
            + PartialEq
            + fmt::Debug,
    {
        let json = serde_json::to_value(&msg).unwrap();
        assert_eq!(json, expected);
        let back: T = serde_json::from_value(json).unwrap();
        assert_eq!(back, msg);
        // and through the byte codecs
        let frame = crate::codec::encode_control(&msg).unwrap();
        let mut buf = bytes::BytesMut::from(&frame[..]);
        assert_eq!(
            crate::codec::decode_control::<T>(&mut buf).unwrap(),
            Some(msg)
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn client_messages_round_trip() {
        check(
            ClientMsg::Hello {
                token: "eyJ.a.b".into(),
                room: uuid(R),
                receive: false,
                client: Some("silicon-stream-cli/0.1.0".into()),
            },
            json!({"t": "hello", "token": "eyJ.a.b", "room": R, "receive": false,
                   "client": "silicon-stream-cli/0.1.0"}),
        );
        check(
            ClientMsg::Hello {
                token: "tok".into(),
                room: uuid(R),
                receive: true,
                client: None,
            },
            json!({"t": "hello", "token": "tok", "room": R, "receive": true}),
        );
        check(
            ClientMsg::Reauth {
                token: "tok2".into(),
            },
            json!({"t": "reauth", "token": "tok2"}),
        );
        check(
            ClientMsg::OpenTrack {
                req: 1,
                name: "chat".into(),
                mode: Mode::Reliable,
                content_type: Some("text/plain".into()),
            },
            json!({"t": "open_track", "req": 1, "name": "chat", "mode": "reliable",
                   "content_type": "text/plain"}),
        );
        check(
            ClientMsg::OpenTrack {
                req: 2,
                name: "video".into(),
                mode: Mode::Lossy,
                content_type: None,
            },
            json!({"t": "open_track", "req": 2, "name": "video", "mode": "lossy"}),
        );
        check(
            ClientMsg::CloseTrack { track: 9 },
            json!({"t": "close_track", "track": 9}),
        );
        check(
            ClientMsg::Ping { n: u64::MAX },
            json!({"t": "ping", "n": u64::MAX}),
        );
        check(ClientMsg::Leave, json!({"t": "leave"}));
    }

    #[test]
    fn client_defaults_and_unknown() {
        let hello: ClientMsg =
            serde_json::from_value(json!({"t": "hello", "token": "x", "room": R})).unwrap();
        assert_eq!(
            hello,
            ClientMsg::Hello {
                token: "x".into(),
                room: uuid(R),
                receive: true,
                client: None
            }
        );
        let unknown: ClientMsg =
            serde_json::from_value(json!({"t": "subscribe", "track": 1, "x": [1, 2]})).unwrap();
        assert_eq!(unknown, ClientMsg::Unknown);
        assert_eq!(unknown.tag(), "unknown");
        let unit_unknown: ClientMsg = serde_json::from_value(json!({"t": "later"})).unwrap();
        assert_eq!(unit_unknown, ClientMsg::Unknown);
        // extra fields on known messages are ignored
        let ping: ClientMsg =
            serde_json::from_value(json!({"t": "ping", "n": 5, "extra": true})).unwrap();
        assert_eq!(ping, ClientMsg::Ping { n: 5 });
    }

    #[test]
    fn client_malformed() {
        for bad in [
            json!({"token": "x"}),                               // no tag
            json!({"t": 5}),                                     // tag not a string
            json!({"t": "hello", "room": R}),                    // no token
            json!({"t": "hello", "token": "x", "room": "nope"}), // bad uuid
            json!({"t": "open_track", "req": 1, "name": "a", "mode": "fast"}),
            json!({"t": "open_track", "req": -1, "name": "a", "mode": "lossy"}),
            json!({"t": "open_track", "req": 4294967296u64, "name": "a", "mode": "lossy"}),
            json!({"t": "ping"}),
            json!({"t": "close_track", "track": "3"}),
            json!(["hello"]),
            json!("leave"),
        ] {
            assert!(
                serde_json::from_value::<ClientMsg>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn token_is_redacted_in_debug() {
        let msg = ClientMsg::Reauth {
            token: Token::new("secret-token-value"),
        };
        let dbg = format!("{msg:?}");
        assert!(!dbg.contains("secret-token-value"), "{dbg}");
        assert!(dbg.contains("redacted"));
        assert_eq!(Token::from("a".to_string()).expose(), "a");
    }

    fn welcome() -> Welcome {
        Welcome {
            session: uuid(S),
            you: alice(),
            room: Room {
                organization: None,
                id: uuid(R),
                name: "demo".into(),
                owner: alice(),
                join: Rule::Everyone,
                send: Rule::Everyone,
                created_at: datetime!(2026-10-31 12:00 UTC),
                updated_at: datetime!(2026-10-31 12:00 UTC),
                live: RoomLive::Counts {
                    members: 2,
                    tracks: 1,
                },
            },
            can_send: true,
            receive: true,
            tracks: vec![track()],
            members: vec![member()],
            limits: Limits::default(),
            token_expires_at: datetime!(2026-10-31 12:30 UTC),
        }
    }

    #[test]
    fn server_messages_round_trip() {
        check(
            ServerMsg::Welcome(Box::new(welcome())),
            json!({
                "t": "welcome", "session": S, "you": alice_json(),
                "room": {"id": R, "name": "demo", "owner": alice_json(),
                         "join": {"mode": "everyone"}, "send": {"mode": "everyone"},
                         "created_at": "2026-10-31T12:00:00Z", "updated_at": "2026-10-31T12:00:00Z",
                         "live": {"members": 2, "tracks": 1}},
                "can_send": true, "receive": true,
                "tracks": [track_json()], "members": [member_json()],
                "limits": {"max_frame_bytes": 1048576, "max_tracks_per_session": 32},
                "token_expires_at": "2026-10-31T12:30:00Z"
            }),
        );
        check(
            ServerMsg::TrackOpened {
                track: track(),
                req: Some(1),
            },
            json!({"t": "track_opened", "track": track_json(), "req": 1}),
        );
        check(
            ServerMsg::TrackOpened {
                track: track(),
                req: None,
            },
            json!({"t": "track_opened", "track": track_json()}),
        );
        for (reason, s) in [
            (TrackClosedReason::Closed, "closed"),
            (TrackClosedReason::Left, "left"),
            (TrackClosedReason::AccessRemoved, "access_removed"),
            (TrackClosedReason::Idle, "idle"),
        ] {
            assert_eq!(reason.as_str(), s);
            check(
                ServerMsg::TrackClosed { track: 3, reason },
                json!({"t": "track_closed", "track": 3, "reason": s}),
            );
        }
        check(
            ServerMsg::MemberJoined { member: member() },
            json!({"t": "member_joined", "member": member_json()}),
        );
        for (reason, s) in [
            (MemberLeftReason::Left, "left"),
            (MemberLeftReason::Kicked, "kicked"),
            (MemberLeftReason::Disconnected, "disconnected"),
        ] {
            assert_eq!(reason.to_string(), s);
            check(
                ServerMsg::MemberLeft {
                    session: uuid(S),
                    reason,
                },
                json!({"t": "member_left", "session": S, "reason": s}),
            );
        }
        check(
            ServerMsg::AccessChanged { can_send: false },
            json!({"t": "access_changed", "can_send": false}),
        );
        check(
            ServerMsg::Reauthed {
                token_expires_at: datetime!(2026-10-31 13:00:00.25 UTC),
            },
            json!({"t": "reauthed", "token_expires_at": "2026-10-31T13:00:00.25Z"}),
        );
        check(ServerMsg::Pong { n: 42 }, json!({"t": "pong", "n": 42}));
        check(
            ServerMsg::error("too_many_tracks", "At most 32 tracks."),
            json!({"t": "error", "code": "too_many_tracks", "message": "At most 32 tracks."}),
        );
        check(
            ServerMsg::Error {
                code: "frame_too_large".into(),
                message: "Dropped.".into(),
                req: Some(4),
                track: Some(3),
            },
            json!({"t": "error", "code": "frame_too_large", "message": "Dropped.", "req": 4, "track": 3}),
        );
        for (reason, s) in [
            (KickReason::AccessRemoved, "access_removed"),
            (KickReason::RoomDeleted, "room_deleted"),
            (KickReason::TokenExpired, "token_expired"),
            (KickReason::TooSlow, "too_slow"),
            (KickReason::ProtocolError, "protocol_error"),
            (KickReason::RoomFull, "room_full"),
            (KickReason::Unauthorized, "unauthorized"),
            (KickReason::NotFound, "not_found"),
            (KickReason::TooManySessions, "too_many_sessions"),
        ] {
            assert_eq!(reason.as_str(), s);
            assert_eq!(KickReason::from_wire(s), reason);
            check(
                ServerMsg::kicked(reason, "Bye."),
                json!({"t": "kicked", "reason": s, "message": "Bye."}),
            );
        }
    }

    #[test]
    fn server_forward_compat() {
        let unknown: ServerMsg =
            serde_json::from_value(json!({"t": "room_renamed", "name": "x"})).unwrap();
        assert_eq!(unknown, ServerMsg::Unknown);
        let kicked: ServerMsg =
            serde_json::from_value(json!({"t": "kicked", "reason": "maintenance", "message": "m"}))
                .unwrap();
        assert_eq!(
            kicked,
            ServerMsg::Kicked {
                reason: KickReason::Unknown,
                message: "m".into()
            }
        );
        let closed: ServerMsg =
            serde_json::from_value(json!({"t": "track_closed", "track": 1, "reason": "moved"}))
                .unwrap();
        assert_eq!(
            closed,
            ServerMsg::TrackClosed {
                track: 1,
                reason: TrackClosedReason::Unknown
            }
        );
        let left: ServerMsg =
            serde_json::from_value(json!({"t": "member_left", "session": S, "reason": "moved"}))
                .unwrap();
        assert!(matches!(
            left,
            ServerMsg::MemberLeft {
                reason: MemberLeftReason::Unknown,
                ..
            }
        ));
    }

    #[test]
    fn from_wire_falls_back_to_unknown() {
        assert_eq!(KickReason::from_wire("maintenance"), KickReason::Unknown);
        assert_eq!(KickReason::from_wire(""), KickReason::Unknown);
        assert_eq!(
            TrackClosedReason::from_wire("idle"),
            TrackClosedReason::Idle
        );
        assert_eq!(
            MemberLeftReason::from_wire("kicked"),
            MemberLeftReason::Kicked
        );
        assert_eq!(
            MemberLeftReason::from_wire("unknown"),
            MemberLeftReason::Unknown
        );
    }

    #[test]
    fn server_malformed() {
        for bad in [
            json!({"t": "welcome", "session": S}),
            json!({"t": "pong"}),
            json!({"t": "reauthed", "token_expires_at": "soon"}),
            json!({"t": "access_changed", "can_send": "yes"}),
            json!({"t": "kicked", "reason": "too_slow"}),
            json!({"t": "track_opened", "track": 3}),
        ] {
            assert!(
                serde_json::from_value::<ServerMsg>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn tags_match_serialization() {
        let msgs = [
            ServerMsg::Welcome(Box::new(welcome())),
            ServerMsg::Pong { n: 1 },
            ServerMsg::error("x", "y"),
            ServerMsg::kicked(KickReason::TooSlow, "z"),
            ServerMsg::AccessChanged { can_send: true },
        ];
        for m in msgs {
            assert_eq!(serde_json::to_value(&m).unwrap()["t"], m.tag());
        }
        let msgs = [
            ClientMsg::Leave,
            ClientMsg::Ping { n: 1 },
            ClientMsg::CloseTrack { track: 1 },
        ];
        for m in msgs {
            assert_eq!(serde_json::to_value(&m).unwrap()["t"], m.tag());
        }
    }

    #[test]
    fn server_msg_stays_small() {
        // Welcome is boxed so every other message stays cheap to move around.
        assert!(
            std::mem::size_of::<ServerMsg>() <= 256,
            "{}",
            std::mem::size_of::<ServerMsg>()
        );
    }
}
