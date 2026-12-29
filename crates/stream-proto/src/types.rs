//! The JSON types of the HTTP API and of control messages (`docs/DESIGN.md` §2, §4, §5).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::account::{AccountKind, AccountRef};
use crate::consts::{KIND_LOSSY, KIND_RELIABLE};
use crate::error::{ProtoError, codes};
use crate::rule::{Rule, RuleSpec};

/// How a track's frames travel. JSON: `"lossy"` / `"reliable"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// As fast as possible; frames may be dropped (datagrams, one uni stream per big frame).
    Lossy,
    /// Whole and in order (one long-lived uni stream per track and direction).
    Reliable,
}

impl Mode {
    /// `"lossy"` or `"reliable"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Lossy => "lossy",
            Self::Reliable => "reliable",
        }
    }

    /// The kind byte used by uni streams and WebSocket binary messages (`0x01` / `0x02`).
    pub fn kind_byte(self) -> u8 {
        match self {
            Self::Lossy => KIND_LOSSY,
            Self::Reliable => KIND_RELIABLE,
        }
    }

    /// The mode of a kind byte.
    pub fn from_kind_byte(kind: u8) -> Option<Self> {
        match kind {
            KIND_LOSSY => Some(Self::Lossy),
            KIND_RELIABLE => Some(Self::Reliable),
            _ => None,
        }
    }
}

impl fmt::Display for Mode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Mode {
    type Err = ProtoError;

    /// `lossy` or `reliable` (case-insensitive).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "lossy" => Ok(Self::Lossy),
            "reliable" => Ok(Self::Reliable),
            _ => Err(ProtoError::invalid(
                codes::INVALID_REQUEST,
                format!("unknown mode {s:?}: use `lossy` or `reliable`"),
            )),
        }
    }
}

/// How a session is connected. JSON: `"quic"`, `"ws"`, `"http"`; any other value a newer
/// server may send reads as [`Via::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Via {
    /// A QUIC connection.
    Quic,
    /// A WebSocket.
    Ws,
    /// The virtual session behind `POST /v1/rooms/{room}/send`.
    Http,
    /// A transport this version does not know (never sent by this version).
    #[serde(other)]
    Unknown,
}

impl Via {
    /// `"quic"`, `"ws"`, `"http"` or `"unknown"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Quic => "quic",
            Self::Ws => "ws",
            Self::Http => "http",
            Self::Unknown => "unknown",
        }
    }
}

impl fmt::Display for Via {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An open track:
/// `{"id","name","mode","content_type","session","sender":{uuid,id,kind},"via"}`.
/// `content_type` is always present (`null` when none).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrackInfo {
    /// Server-assigned id. The room does not use it again while anybody is in it.
    pub id: u32,
    /// Track name (`[A-Za-z0-9._-]{1,64}`), e.g. `audio`, `chat`.
    pub name: String,
    /// Lossy or reliable.
    pub mode: Mode,
    /// Optional content type, e.g. `audio/opus`.
    #[serde(default)]
    pub content_type: Option<String>,
    /// The sending session.
    pub session: Uuid,
    /// The sending account.
    pub sender: AccountRef,
    /// How the sending session is connected.
    pub via: Via,
}

/// A live session in a room: `{"session","uuid","id","kind","can_send","receive","via"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    /// Session id.
    pub session: Uuid,
    /// Account uuid.
    pub uuid: crate::AccountUuid,
    /// Account id (`c:` / `si:`).
    pub id: String,
    /// Account kind.
    pub kind: AccountKind,
    /// Whether this session may send.
    pub can_send: bool,
    /// Whether this session receives frames.
    pub receive: bool,
    /// How it is connected.
    pub via: Via,
}

impl Member {
    /// The member's account.
    pub fn account(&self) -> AccountRef {
        AccountRef {
            uuid: self.uuid,
            id: self.id.clone(),
            kind: self.kind,
        }
    }
}

/// Per-session limits in `welcome`: `{"max_frame_bytes","max_tracks_per_session"}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    /// Largest frame payload the server accepts and forwards.
    pub max_frame_bytes: u32,
    /// Most tracks one session may have open.
    pub max_tracks_per_session: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame_bytes: crate::DEFAULT_MAX_FRAME_BYTES,
            max_tracks_per_session: crate::DEFAULT_MAX_TRACKS_PER_SESSION,
        }
    }
}

/// Server-wide limits in `GET /v1/meta`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerLimits {
    /// Largest frame payload.
    pub max_frame_bytes: u32,
    /// Most tracks per session.
    pub max_tracks_per_session: u32,
    /// Most sessions per room.
    pub max_members: u32,
    /// Most rooms one account or organization may own.
    pub max_rooms_per_owner: u32,
}

impl ServerLimits {
    /// The per-session part, as sent in `welcome`.
    pub fn session(&self) -> Limits {
        Limits {
            max_frame_bytes: self.max_frame_bytes,
            max_tracks_per_session: self.max_tracks_per_session,
        }
    }
}

impl Default for ServerLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: crate::DEFAULT_MAX_FRAME_BYTES,
            max_tracks_per_session: crate::DEFAULT_MAX_TRACKS_PER_SESSION,
            max_members: crate::DEFAULT_MAX_MEMBERS,
            max_rooms_per_owner: crate::DEFAULT_MAX_ROOMS_PER_OWNER,
        }
    }
}

/// Where to reach the QUIC endpoint: `{"host","port","alpn","enabled"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuicInfo {
    /// Host name to connect to (also the TLS server name).
    pub host: String,
    /// UDP port.
    pub port: u16,
    /// ALPN, `silicon-stream/1`.
    pub alpn: String,
    /// Whether the server takes QUIC at all. If not, the host is a name that never resolves:
    /// use the WebSocket. An answer without this field comes from an older server, which does.
    #[serde(default = "enabled")]
    pub enabled: bool,
}

fn enabled() -> bool {
    true
}

/// `GET /v1/meta`:
/// `{"app_id":"silicon-stream","version","quic":{host,port,alpn,enabled},"ws_path","accounts_url","limits"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Meta {
    /// Stream's app id at Silicon Accounts, `silicon-stream`.
    pub app_id: String,
    /// Server version.
    pub version: String,
    /// QUIC endpoint.
    pub quic: QuicInfo,
    /// WebSocket path template, `/v1/rooms/{room}/ws`.
    pub ws_path: String,
    /// The Silicon Accounts tokens must come from: its service address, where to sign in with
    /// the API and refresh.
    pub accounts_url: String,
    /// Server-wide limits.
    pub limits: ServerLimits,
}

/// Team permission in a room. Write includes read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TeamAccess {
    Read,
    Write,
}

/// Organization owner and grants keyed by stable team ID within that organization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrganizationRoom {
    pub id: String,
    #[serde(default)]
    pub teams: std::collections::BTreeMap<String, TeamAccess>,
}

/// A room: `{"id","name","organization"?,"owner","join","send","created_at","updated_at","live"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Room {
    /// UUIDv7.
    pub id: Uuid,
    /// Display name, up to 100 characters; `""` when unnamed.
    pub name: String,
    /// Present for organization-owned rooms; owner is then the creating work account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<OrganizationRoom>,
    /// The personal owner or the creating work account (attribution).
    pub owner: AccountRef,
    /// Who may join.
    pub join: Rule,
    /// Who may send (effective send = join allowed AND send allowed).
    pub send: Rule,
    /// Creation time (RFC 3339).
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    /// Last configuration change (RFC 3339).
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
    /// Live state: counts in lists, full arrays in `GET /v1/rooms/{room}`.
    pub live: RoomLive,
}

/// A room's live state. JSON is untagged: `{"members":2,"tracks":1}` (counts, in lists,
/// create/update replies and `welcome`) or `{"members":[Member],"tracks":[TrackInfo]}`
/// (full, in `GET /v1/rooms/{room}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RoomLive {
    /// Counts only.
    Counts {
        /// Live sessions.
        members: u32,
        /// Open tracks.
        tracks: u32,
    },
    /// Everything live.
    Full {
        /// Live sessions.
        members: Vec<Member>,
        /// Open tracks.
        tracks: Vec<TrackInfo>,
    },
}

impl RoomLive {
    /// Live sessions.
    pub fn member_count(&self) -> usize {
        match self {
            Self::Counts { members, .. } => *members as usize,
            Self::Full { members, .. } => members.len(),
        }
    }

    /// Open tracks.
    pub fn track_count(&self) -> usize {
        match self {
            Self::Counts { tracks, .. } => *tracks as usize,
            Self::Full { tracks, .. } => tracks.len(),
        }
    }
}

/// `GET /v1/rooms`: `{"rooms":[Room]}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomList {
    /// Rooms owned by the caller, then (with `?include=shared`) the rooms shared with it.
    pub rooms: Vec<Room>,
}

/// `POST /v1/rooms` body: `{"name"?, "join"?, "send"?}`; absent fields take the defaults
/// (`name` `""`, `join` owner only, `send` everyone).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateRoom {
    /// Display name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Join rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join: Option<RuleSpec>,
    /// Send rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send: Option<RuleSpec>,
}

/// `PATCH /v1/rooms/{room}` body: `{"name"?, "join"?, "send"?}`; absent fields stay as they
/// are. Applied live.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateRoom {
    /// New display name (`""` clears it).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// New join rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join: Option<RuleSpec>,
    /// New send rule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub send: Option<RuleSpec>,
}

/// `202` reply of `POST /v1/rooms/{room}/send`: `{"delivered_to","track"}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendReceipt {
    /// Listener sessions the frame was queued for.
    pub delivered_to: u32,
    /// The track id the frame went out on.
    pub track: u32,
}

/// The error object inside [`ApiErrorBody`]: `{"code","message","hint"?}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[error("{message} ({code})")]
pub struct ApiError {
    /// Stable code from [`crate::codes`].
    pub code: String,
    /// What happened.
    pub message: String,
    /// How to fix it, when there is something to say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl ApiError {
    /// An error without a hint.
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            hint: None,
        }
    }

    /// Adds a hint.
    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }
}

/// Every HTTP error body: `{"error":{"code","message","hint"?}}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorBody {
    /// The error.
    pub error: ApiError,
}

impl From<ApiError> for ApiErrorBody {
    fn from(error: ApiError) -> Self {
        Self { error }
    }
}

impl From<&ProtoError> for ApiError {
    /// A validation or decode error as an API error (code and message kept).
    fn from(e: &ProtoError) -> Self {
        Self::new(e.code(), e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use time::macros::datetime;

    use super::*;

    const U: &str = "550e8400-e29b-41d4-a716-446655440000";
    const S: &str = "0192f3a0-0000-7000-8000-000000000001";
    const R: &str = "0192f3a0-0000-7000-8000-00000000000a";

    fn alice() -> AccountRef {
        AccountRef {
            uuid: Uuid::parse_str(U).unwrap().into(),
            id: "si:alice".into(),
            kind: AccountKind::Silicon,
        }
    }

    fn track() -> TrackInfo {
        TrackInfo {
            id: 7,
            name: "chat".into(),
            mode: Mode::Reliable,
            content_type: Some("text/plain".into()),
            session: Uuid::parse_str(S).unwrap(),
            sender: alice(),
            via: Via::Quic,
        }
    }

    fn member() -> Member {
        Member {
            session: Uuid::parse_str(S).unwrap(),
            uuid: Uuid::parse_str(U).unwrap().into(),
            id: "si:alice".into(),
            kind: AccountKind::Silicon,
            can_send: true,
            receive: true,
            via: Via::Ws,
        }
    }

    fn room(live: RoomLive) -> Room {
        Room {
            organization: None,
            id: Uuid::parse_str(R).unwrap(),
            name: "demo".into(),
            owner: alice(),
            join: Rule::Everyone,
            send: Rule::only([alice()]),
            created_at: datetime!(2026-10-31 12:00 UTC),
            updated_at: datetime!(2026-10-31 12:30:15.5 UTC),
            live,
        }
    }

    fn round_trip<T>(value: &T, expected: serde_json::Value)
    where
        T: Serialize + serde::de::DeserializeOwned + PartialEq + fmt::Debug,
    {
        let json = serde_json::to_value(value).unwrap();
        assert_eq!(json, expected);
        assert_eq!(&serde_json::from_value::<T>(json).unwrap(), value);
    }

    #[test]
    fn mode_and_via() {
        round_trip(&Mode::Lossy, json!("lossy"));
        round_trip(&Mode::Reliable, json!("reliable"));
        assert!(serde_json::from_value::<Mode>(json!("fast")).is_err());
        assert_eq!("Reliable".parse::<Mode>().unwrap(), Mode::Reliable);
        assert_eq!(
            "fast".parse::<Mode>().unwrap_err().code(),
            codes::INVALID_REQUEST
        );
        assert_eq!(Mode::from_kind_byte(1), Some(Mode::Lossy));
        assert_eq!(Mode::from_kind_byte(2), Some(Mode::Reliable));
        assert_eq!(Mode::from_kind_byte(3), None);
        assert_eq!(Mode::Reliable.kind_byte(), 2);
        for (via, s) in [(Via::Quic, "quic"), (Via::Ws, "ws"), (Via::Http, "http")] {
            round_trip(&via, json!(s));
            assert_eq!(via.to_string(), s);
        }
        assert_eq!(
            serde_json::from_value::<Via>(json!("webtransport")).unwrap(),
            Via::Unknown
        );
    }

    #[test]
    fn track_info_json() {
        round_trip(
            &track(),
            json!({
                "id": 7, "name": "chat", "mode": "reliable", "content_type": "text/plain",
                "session": S, "sender": {"uuid": U, "id": "si:alice", "kind": "silicon"},
                "via": "quic"
            }),
        );
        let none = TrackInfo {
            content_type: None,
            ..track()
        };
        let json = serde_json::to_value(&none).unwrap();
        assert_eq!(json["content_type"], serde_json::Value::Null);
        let mut missing = json.clone();
        missing.as_object_mut().unwrap().remove("content_type");
        assert_eq!(serde_json::from_value::<TrackInfo>(missing).unwrap(), none);
    }

    #[test]
    fn member_json() {
        round_trip(
            &member(),
            json!({
                "session": S, "uuid": U, "id": "si:alice", "kind": "silicon",
                "can_send": true, "receive": true, "via": "ws"
            }),
        );
        assert_eq!(member().account(), alice());
    }

    #[test]
    fn room_json_counts_and_full() {
        let expected_head = json!({
            "id": R, "name": "demo",
            "owner": {"uuid": U, "id": "si:alice", "kind": "silicon"},
            "join": {"mode": "everyone"},
            "send": {"mode": "only", "accounts": [{"uuid": U, "id": "si:alice", "kind": "silicon"}]},
            "created_at": "2026-10-31T12:00:00Z",
            "updated_at": "2026-10-31T12:30:15.5Z",
        });
        let mut counts = expected_head.clone();
        counts["live"] = json!({"members": 2, "tracks": 1});
        let r = room(RoomLive::Counts {
            members: 2,
            tracks: 1,
        });
        round_trip(&r, counts);
        assert_eq!(r.live.member_count(), 2);
        assert_eq!(r.live.track_count(), 1);

        let mut full = expected_head;
        full["live"] = json!({
            "members": [serde_json::to_value(member()).unwrap()],
            "tracks": [serde_json::to_value(track()).unwrap()],
        });
        let r = room(RoomLive::Full {
            members: vec![member()],
            tracks: vec![track()],
        });
        round_trip(&r, full);
        assert_eq!(r.live.member_count(), 1);

        let empty_full: RoomLive =
            serde_json::from_value(json!({"members": [], "tracks": []})).unwrap();
        assert_eq!(
            empty_full,
            RoomLive::Full {
                members: vec![],
                tracks: vec![]
            }
        );
        assert!(serde_json::from_value::<RoomLive>(json!({"members": 1})).is_err());
        assert!(serde_json::from_value::<Room>(json!({"id": R})).is_err());
    }

    #[test]
    fn room_rejects_bad_timestamps() {
        let mut v = serde_json::to_value(room(RoomLive::Counts {
            members: 0,
            tracks: 0,
        }))
        .unwrap();
        v["created_at"] = json!("yesterday");
        assert!(serde_json::from_value::<Room>(v.clone()).is_err());
        v["created_at"] = json!(1_700_000_000);
        assert!(serde_json::from_value::<Room>(v).is_err());
    }

    #[test]
    fn requests_and_small_bodies() {
        round_trip(&CreateRoom::default(), json!({}));
        round_trip(
            &CreateRoom {
                name: Some("demo".into()),
                join: Some(Rule::everyone()),
                send: Some(Rule::only(["si:a".to_string()])),
            },
            json!({"name": "demo", "join": {"mode": "everyone"}, "send": {"mode": "only", "accounts": ["si:a"]}}),
        );
        round_trip(
            &UpdateRoom {
                name: Some(String::new()),
                ..Default::default()
            },
            json!({"name": ""}),
        );
        // explicit nulls read as absent
        assert_eq!(
            serde_json::from_value::<UpdateRoom>(json!({"name": null, "join": null})).unwrap(),
            UpdateRoom::default()
        );
        round_trip(
            &SendReceipt {
                delivered_to: 3,
                track: 9,
            },
            json!({"delivered_to": 3, "track": 9}),
        );
        round_trip(&RoomList { rooms: vec![] }, json!({"rooms": []}));
    }

    #[test]
    fn meta_and_limits() {
        let meta = Meta {
            app_id: "silicon-stream".into(),
            version: "0.1.0".into(),
            quic: QuicInfo {
                host: "localhost".into(),
                port: 8781,
                alpn: crate::ALPN_STR.into(),
                enabled: true,
            },
            ws_path: crate::WS_PATH.into(),
            accounts_url: crate::endpoints::ACCOUNTS_BACKEND_URL.into(),
            limits: ServerLimits::default(),
        };
        round_trip(
            &meta,
            json!({
                "app_id": "silicon-stream", "version": "0.1.0",
                "quic": {"host": "localhost", "port": 8781, "alpn": "silicon-stream/1", "enabled": true},
                "ws_path": "/v1/rooms/{room}/ws",
                "accounts_url": "https://backend.accounts.teamofsilicons.com",
                "limits": {"max_frame_bytes": 1048576, "max_tracks_per_session": 32, "max_members": 256, "max_rooms_per_owner": 200}
            }),
        );
        let old = json!({"host": "localhost", "port": 8781, "alpn": "silicon-stream/1"});
        assert_eq!(
            serde_json::from_value::<QuicInfo>(old).unwrap(),
            meta.quic,
            "a server from before the field takes QUIC"
        );
        assert_eq!(ServerLimits::default().session(), Limits::default());
        round_trip(
            &Limits::default(),
            json!({"max_frame_bytes": 1048576, "max_tracks_per_session": 32}),
        );
    }

    #[test]
    fn api_error_body() {
        let body: ApiErrorBody = ApiError::new("not_found", "No such room.")
            .with_hint("Check the room id.")
            .into();
        round_trip(
            &body,
            json!({"error": {"code": "not_found", "message": "No such room.", "hint": "Check the room id."}}),
        );
        let no_hint = ApiErrorBody::from(ApiError::new("internal", "Oops."));
        round_trip(
            &no_hint,
            json!({"error": {"code": "internal", "message": "Oops."}}),
        );
        assert_eq!(no_hint.error.to_string(), "Oops. (internal)");
        let from_proto = ApiError::from(&crate::validate_track_name("").unwrap_err());
        assert_eq!(from_proto.code, codes::INVALID_TRACK_NAME);
    }
}
