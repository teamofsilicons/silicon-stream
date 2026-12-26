//! A room's live state: sessions, tracks and fan-out. Transport-agnostic: QUIC, WebSocket
//! and the HTTP virtual sender all go through these methods.
//!
//! Everything happens under one per-room `std::sync::Mutex`, never held across an
//! `.await`. Fan-out pushes into listeners' [`Outbox`]es under that lock (each push is O(1)
//! and never waits), which gives every listener one consistent order of control messages and
//! reliable frames: `track_opened`, the track's frames, `track_closed`.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use silicon_stream_proto::AccountUuid;
use silicon_stream_proto::{
    AccountRef, KickReason, Limits, MAX_RELIABLE_TRACKS_PER_ROOM, MAX_SERVER_CONTROL_BYTES, Member,
    MemberLeftReason, Mode, RoomLive, ServerMsg, TrackClosedReason, TrackInfo, Via, Welcome, codes,
    encode_datagram, encode_ws_frame,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::hub::{AccountSessions, SessionPermit, TooManySessions};
use crate::lease::{Gate, Lease};
use crate::outbox::{Close, Outbox, Push, Wire};
use crate::rooms::RoomConfig;
use crate::sync::lock;

/// The message for a room that does not exist or that the caller may not join.
pub const NO_SUCH_ROOM: &str = "No such room (or you may not join it).";

/// The code of a refusal that no client sees: this copy no longer runs the room, so the request
/// has to go to the copy that does.
pub const NOT_HOME: &str = "not_home";

/// A frame arriving from a session.
#[derive(Debug, Clone)]
pub struct Inbound {
    /// The encoding it arrived in.
    pub mode: Mode,
    /// Track id.
    pub track: u32,
    /// Lossy sequence number (0 for reliable).
    pub seq: u32,
    /// The payload.
    pub payload: Bytes,
    /// The received bytes, when they can be forwarded unchanged to some listeners.
    pub src: Src,
}

/// Where an [`Inbound`] frame's bytes came from.
#[derive(Debug, Clone)]
pub enum Src {
    /// Only the payload is at hand (QUIC streams, HTTP).
    Plain,
    /// A whole QUIC datagram `[track][seq][payload]`.
    Datagram(Bytes),
    /// A whole WebSocket binary message `[kind][track][seq][payload]`.
    Ws(Bytes),
}

/// Why a frame was dropped (reported once per track as `error` with `track`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dropped {
    /// No such track is open.
    UnknownTrack,
    /// Another session's track.
    NotOwner,
    /// A frame encoding that does not match the track's mode.
    ModeMismatch {
        /// The track's mode.
        track_mode: Mode,
    },
    /// The session may not send.
    NotAllowed,
    /// Above `max_frame_bytes`.
    TooLarge {
        /// The payload length (or at least this much, for streams).
        len: usize,
        /// The limit.
        max: u32,
    },
    /// The room stands still: this copy cannot say right now whether it still runs it. Never
    /// reported; a reliable frame waits, a lossy one is gone.
    StandingStill,
}

impl Dropped {
    /// The error code.
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnknownTrack => codes::UNKNOWN_TRACK,
            Self::NotOwner => codes::NOT_TRACK_OWNER,
            Self::ModeMismatch { .. } => codes::MODE_MISMATCH,
            Self::NotAllowed => codes::SEND_NOT_ALLOWED,
            Self::TooLarge { .. } => codes::FRAME_TOO_LARGE,
            Self::StandingStill => NOT_HOME,
        }
    }

    /// The human message for a frame of `mode` on `track`.
    pub fn message(&self, track: u32, mode: Mode) -> String {
        match self {
            Self::UnknownTrack => {
                format!("Dropped frames for track {track}: no such track is open in this room.")
            }
            Self::NotOwner => {
                format!("Dropped frames for track {track}: it belongs to another session.")
            }
            Self::ModeMismatch { track_mode } => format!(
                "Dropped a {mode} frame on {track_mode} track {track}; send frames in the encoding of the track's mode."
            ),
            Self::NotAllowed => {
                format!("Dropped frames on track {track}: this session may not send.")
            }
            Self::TooLarge { len, max } => {
                format!("Dropped a {len}-byte frame on track {track}; the limit is {max} bytes.")
            }
            Self::StandingStill => {
                format!("Dropped frames on track {track}: the room stands still.")
            }
        }
    }
}

/// A refused request (`code` from [`codes`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// Stable code.
    pub code: &'static str,
    /// Human message.
    pub message: String,
}

impl Refusal {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// What a session needs to join.
pub struct JoinRequest {
    pub membership: Option<crate::organizations::Membership>,
    /// Who.
    pub account: AccountRef,
    /// How it is connected.
    pub via: Via,
    /// Whether it receives frames.
    pub receive: bool,
    /// Its queues; the `welcome` is the first thing queued.
    pub out: Arc<Outbox>,
    /// The room as rendered for the `welcome` (live counts are filled in here).
    pub room: silicon_stream_proto::Room,
    /// The configuration version `room` was rendered from; `None` accepts any.
    pub version: Option<u64>,
    /// Session limits for the `welcome`.
    pub limits: Limits,
    /// `STREAM_MAX_MEMBERS`.
    pub max_members: u32,
    /// The hello token's `exp`.
    pub token_expires_at: OffsetDateTime,
}

/// Why a join did not happen.
#[derive(Debug)]
pub enum JoinError {
    /// The configuration changed since the room was rendered: render again.
    Stale,
    /// The room is on its way to another copy: look for it again.
    Moved,
    /// Refused; the session is kicked with this reason.
    Refused(KickReason, String),
}

/// An HTTP-send request (`POST /v1/rooms/{room}/send`).
pub struct HttpSend {
    pub membership: Option<crate::organizations::Membership>,
    /// The caller.
    pub account: AccountRef,
    /// Track name.
    pub name: String,
    /// Track mode.
    pub mode: Mode,
    /// Content type, used when the track is opened.
    pub content_type: Option<String>,
    /// The frame.
    pub payload: Bytes,
    /// `STREAM_MAX_MEMBERS`.
    pub max_members: u32,
    /// `STREAM_MAX_TRACKS_PER_SESSION`.
    pub max_tracks: u32,
    /// Counts the virtual session against `STREAM_MAX_SESSIONS_PER_ACCOUNT` when it is
    /// created.
    pub sessions: Arc<AccountSessions>,
    /// Its place, already counted over all copies ([`AccountSessions::acquire`]); `None` counts
    /// it here, for rooms in memory.
    pub permit: Option<Result<SessionPermit, TooManySessions>>,
}

/// The result of an HTTP send.
#[derive(Debug, Clone, Copy)]
pub struct HttpSent {
    /// The track id.
    pub track: u32,
    /// Listener sessions the frame was queued for.
    pub delivered: u32,
}

struct Entry {
    membership: Option<crate::organizations::Membership>,
    account: AccountRef,
    via: Via,
    receive: bool,
    can_send: bool,
    /// `None` for the HTTP virtual session (no connection).
    out: Option<Arc<Outbox>>,
    tracks: u32,
    /// The HTTP virtual session's place in its account's session count (a connected
    /// session's `Session` holds its own).
    _permit: Option<SessionPermit>,
}

impl Entry {
    fn member(&self, session: Uuid) -> Member {
        Member {
            session,
            uuid: self.account.uuid,
            id: self.account.id.clone(),
            kind: self.account.kind,
            can_send: self.can_send,
            receive: self.receive,
            via: self.via,
        }
    }
}

struct Track {
    info: TrackInfo,
    /// HTTP-send tracks: the last send (they close after `STREAM_HTTP_TRACK_IDLE`).
    last_send: Option<Instant>,
    /// HTTP-send lossy tracks: the next seq.
    next_seq: u32,
    /// Its sender asked to close it ([`LiveRoom::begin_close`]): it no longer counts toward
    /// the sender's track limit, but frames still arriving on its streams are relayed until
    /// [`LiveRoom::finish_close`].
    closing: bool,
}

struct Listener {
    session: Uuid,
    out: Arc<Outbox>,
}

struct Inner {
    config: RoomConfig,
    version: u64,
    closed: bool,
    /// Closed because another copy runs the room (or will): not gone.
    moved: bool,
    /// Since when nobody is in it.
    empty_since: Instant,
    sessions: HashMap<Uuid, Entry>,
    tracks: BTreeMap<u32, Track>,
    /// Open reliable tracks (at most [`MAX_RELIABLE_TRACKS_PER_ROOM`]).
    reliable: u32,
    next_track: u32,
    /// Receiving sessions with a connection, for fan-out.
    listeners: Vec<Listener>,
    /// Account uuid → its HTTP virtual session.
    http: HashMap<AccountUuid, Uuid>,
}

/// One room: its configuration and live state.
pub struct LiveRoom {
    id: Uuid,
    gate: Arc<Gate>,
    inner: Mutex<Inner>,
}

impl LiveRoom {
    /// A room with nobody in it, which only this program runs.
    pub fn new(config: RoomConfig) -> Self {
        Self::owned(config, Arc::new(Lease::forever()))
    }

    /// A room with nobody in it, which this copy runs as long as `lease` is valid.
    pub fn owned(config: RoomConfig, lease: Arc<Lease>) -> Self {
        Self {
            id: config.id,
            gate: Arc::new(Gate::new(lease)),
            inner: Mutex::new(Inner {
                config,
                version: 0,
                closed: false,
                moved: false,
                empty_since: Instant::now(),
                sessions: HashMap::new(),
                tracks: BTreeMap::new(),
                reliable: 0,
                next_track: 1,
                listeners: Vec::new(),
                http: HashMap::new(),
            }),
        }
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        lock(&self.inner)
    }

    /// The room id.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Whether this copy may take in and send the room's frames right now.
    pub fn gate(&self) -> &Arc<Gate> {
        &self.gate
    }

    /// Whether the room takes sessions, sends and changes here.
    pub fn is_open(&self) -> bool {
        !self.inner().closed
    }

    /// Whether it is closed here because another copy runs it (or will).
    pub fn has_moved(&self) -> bool {
        self.inner().moved
    }

    /// How many are in it, and how many tracks are open.
    pub fn counts(&self) -> (u32, u32) {
        let inner = self.inner();
        (count(inner.sessions.len()), count(inner.tracks.len()))
    }

    /// Whether anybody has a track open.
    pub fn has_tracks(&self) -> bool {
        !self.inner().tracks.is_empty()
    }

    /// Whether `account` already has an HTTP virtual session here.
    pub fn has_http_session(&self, account: &AccountUuid) -> bool {
        self.inner().http.contains_key(account)
    }

    /// Stops the room here because it moves to another copy: nobody joins, nothing is taken in.
    /// Not if somebody is in it (`empty_for`: or was, that short ago) or has a track open, as
    /// asked. The people in it are still there: see [`LiveRoom::settled`],
    /// [`LiveRoom::shutdown`] and [`LiveRoom::is_deserted`].
    pub fn stop(&self, unless: Unless) -> bool {
        let mut inner = self.inner();
        let busy = match unless {
            Unless::Anything => false,
            Unless::Tracks => !inner.tracks.is_empty(),
            Unless::UsedWithin(idle) => {
                !inner.sessions.is_empty() || inner.empty_since.elapsed() < idle
            }
        };
        if inner.closed || busy {
            return false;
        }
        inner.closed = true;
        inner.moved = true;
        true
    }

    /// Whether everything that was taken in has been given to the network.
    pub fn settled(&self) -> bool {
        self.inner()
            .sessions
            .values()
            .all(|e| e.out.as_ref().is_none_or(|out| out.is_empty()))
    }

    /// Whether every connection that was in it is done, its last word included: each of them
    /// holds the gate.
    pub fn is_deserted(&self) -> bool {
        Arc::strong_count(&self.gate) == 1
    }

    /// Another copy runs the room: every session ends, and nothing that waits here is sent.
    pub fn lost(&self) {
        self.gate.end();
        self.inner().moved = true;
        self.close_all(Close::Lost);
    }

    /// The current configuration.
    pub fn config(&self) -> RoomConfig {
        self.with_config(RoomConfig::clone)
    }

    /// Looks at the current configuration in place (a rule may list 1000 accounts: scans
    /// over every room must not clone them). `look` runs under the room's lock: keep it short.
    pub fn with_config<R>(&self, look: impl FnOnce(&RoomConfig) -> R) -> R {
        look(&self.inner().config)
    }

    /// The configuration and its version, unless the room is gone.
    pub fn config_versioned(&self) -> Option<(RoomConfig, u64)> {
        let inner = self.inner();
        (!inner.closed).then(|| (inner.config.clone(), inner.version))
    }

    /// Member and track counts.
    pub fn live_counts(&self) -> RoomLive {
        let inner = self.inner();
        inner.counts()
    }

    /// Every member and open track.
    pub fn live_full(&self) -> RoomLive {
        let inner = self.inner();
        let mut members: Vec<Member> = inner.sessions.iter().map(|(id, e)| e.member(*id)).collect();
        members.sort_by_key(|m| m.session);
        RoomLive::Full {
            members,
            tracks: inner.tracks.values().map(|t| t.info.clone()).collect(),
        }
    }

    /// Adds a session: queues its `welcome`, tells the others (`member_joined`).
    pub fn join(&self, req: JoinRequest) -> Result<Uuid, JoinError> {
        let mut inner = self.inner();
        let who = req.account.uuid;
        if inner.moved {
            return Err(JoinError::Moved);
        }
        if inner.closed || !inner.config.access(who, req.membership.as_ref()).read {
            return Err(JoinError::Refused(
                KickReason::NotFound,
                NO_SUCH_ROOM.to_owned(),
            ));
        }
        if req.version.is_some_and(|v| v != inner.version) {
            return Err(JoinError::Stale);
        }
        if inner.sessions.len() >= req.max_members as usize {
            return Err(JoinError::Refused(
                KickReason::RoomFull,
                format!("The room has the maximum of {} sessions.", req.max_members),
            ));
        }
        let session = Uuid::now_v7();
        let entry = Entry {
            account: req.account.clone(),
            via: req.via,
            receive: req.receive,
            can_send: inner.config.access(who, req.membership.as_ref()).write,
            membership: req.membership,
            out: Some(req.out.clone()),
            tracks: 0,
            _permit: None,
        };
        let mut room = req.room;
        room.live = RoomLive::Counts {
            members: count(inner.sessions.len() + 1),
            tracks: count(inner.tracks.len()),
        };
        let welcome = ServerMsg::Welcome(Box::new(Welcome {
            session,
            you: req.account,
            room,
            can_send: entry.can_send,
            receive: req.receive,
            tracks: inner.tracks.values().map(|t| t.info.clone()).collect(),
            members: inner.sessions.iter().map(|(id, e)| e.member(*id)).collect(),
            limits: req.limits,
            token_expires_at: req.token_expires_at,
        }));
        let len = encoded_len(&welcome);
        if len > MAX_SERVER_CONTROL_BYTES {
            tracing::warn!(
                room = %self.id,
                members = inner.sessions.len(),
                tracks = inner.tracks.len(),
                len,
                "a welcome would exceed the control message limit; join refused"
            );
            return Err(JoinError::Refused(
                KickReason::RoomFull,
                format!(
                    "The room holds too much to describe in one welcome ({len} bytes of JSON, the limit is {MAX_SERVER_CONTROL_BYTES}); try again when fewer tracks are open."
                ),
            ));
        }
        req.out.hold_to(self.gate.clone());
        req.out.push_control(welcome);
        let joined = ServerMsg::MemberJoined {
            member: entry.member(session),
        };
        inner.broadcast(&joined, None);
        if entry.receive {
            inner.listeners.push(Listener {
                session,
                out: req.out,
            });
        }
        inner.sessions.insert(session, entry);
        Ok(session)
    }

    /// Removes a session (no-op when it is already gone): its tracks close (`left`) and the
    /// others get `member_left`.
    pub fn leave(&self, session: Uuid, reason: MemberLeftReason) {
        self.inner().remove(session, reason);
    }

    /// Opens a track for `session`; the opener gets `track_opened` with `req`, everyone else
    /// without.
    pub fn open_track(
        &self,
        session: Uuid,
        req: u32,
        name: String,
        mode: Mode,
        content_type: Option<String>,
        max_tracks: u32,
    ) -> Result<(), Refusal> {
        let mut inner = self.inner();
        let entry = inner
            .sessions
            .get(&session)
            .ok_or_else(|| Refusal::new(codes::SEND_NOT_ALLOWED, "This session has ended."))?;
        if !entry.can_send {
            return Err(Refusal::new(
                codes::SEND_NOT_ALLOWED,
                "This session may not send in this room.",
            ));
        }
        if entry.tracks >= max_tracks {
            return Err(Refusal::new(
                codes::TOO_MANY_TRACKS,
                format!("A session may have at most {max_tracks} tracks open."),
            ));
        }
        let info = inner.open(session, name, mode, content_type)?;
        let out = inner.sessions.get(&session).and_then(|e| e.out.clone());
        if let Some(out) = out {
            out.push_control(ServerMsg::TrackOpened {
                track: info,
                req: Some(req),
            });
        }
        Ok(())
    }

    /// Closes one of `session`'s tracks; the others get `track_closed` (`closed`).
    pub fn close_track(&self, session: Uuid, track: u32) -> Result<(), Refusal> {
        let mut inner = self.inner();
        owned_track(&mut inner, session, track)?;
        inner.close(track, TrackClosedReason::Closed, Some(session));
        Ok(())
    }

    /// The first half of a QUIC `close_track`: checks that `session` owns `track` and gives
    /// its place in the session's track count back right away (so the sender can open
    /// another), but keeps the track open: QUIC does not order the control stream with the
    /// track's streams, so frames sent before the close may still be arriving.
    /// [`LiveRoom::finish_close`] closes it. `Ok(false)` when it is already closing.
    pub fn begin_close(&self, session: Uuid, track: u32) -> Result<bool, Refusal> {
        let mut inner = self.inner();
        let t = owned_track(&mut inner, session, track)?;
        if t.closing {
            return Ok(false);
        }
        t.closing = true;
        if let Some(entry) = inner.sessions.get_mut(&session) {
            entry.tracks = entry.tracks.saturating_sub(1);
        }
        Ok(true)
    }

    /// Closes a track [`LiveRoom::begin_close`] started closing; the others get
    /// `track_closed` (`closed`). A no-op when the track is gone already (its session left,
    /// lost send permission, or the room closed).
    pub fn finish_close(&self, session: Uuid, track: u32) {
        let mut inner = self.inner();
        if inner
            .tracks
            .get(&track)
            .is_some_and(|t| t.closing && t.info.session == session)
        {
            inner.close(track, TrackClosedReason::Closed, Some(session));
        }
    }

    /// Validates a frame from `from` and queues it for every other receiving session.
    /// Returns how many listeners it was queued for.
    pub fn relay(&self, from: Uuid, frame: &Inbound) -> Result<u32, Dropped> {
        let inner = self.inner();
        if inner.moved || !self.gate.open() {
            return Err(Dropped::StandingStill);
        }
        inner.may_send_on(from, frame.track, frame.mode)?;
        Ok(fan_out(&inner.listeners, from, frame))
    }

    /// Whether `from` may send `mode` frames on `track` right now.
    pub fn check(&self, from: Uuid, track: u32, mode: Mode) -> Result<(), Dropped> {
        self.inner().may_send_on(from, track, mode)
    }

    /// `POST /v1/rooms/{room}/send`: the caller's virtual session sends one frame on the
    /// named track, opening the session and the track on first use.
    pub fn http_send(&self, req: HttpSend) -> Result<HttpSent, Refusal> {
        let mut inner = self.inner();
        let who = req.account.uuid;
        if inner.moved || !self.gate.open() {
            return Err(Refusal::new(NOT_HOME, NO_SUCH_ROOM));
        }
        if inner.closed || !inner.config.access(who, req.membership.as_ref()).read {
            return Err(Refusal::new(codes::NOT_FOUND, NO_SUCH_ROOM));
        }
        if !inner.config.access(who, req.membership.as_ref()).write {
            return Err(Refusal::new(
                codes::SEND_NOT_ALLOWED,
                "You may join this room but not send in it.",
            ));
        }
        let session = match inner.http.get(&who) {
            Some(session) => {
                let id = *session;
                if let Some(entry) = inner.sessions.get_mut(&id) {
                    entry.membership = req.membership.clone();
                    entry.can_send = true;
                }
                id
            }
            None => {
                if inner.sessions.len() >= req.max_members as usize {
                    return Err(Refusal::new(
                        codes::ROOM_FULL,
                        format!("The room has the maximum of {} sessions.", req.max_members),
                    ));
                }
                let permit = match req.permit {
                    Some(counted) => counted.ok(),
                    None => req.sessions.try_acquire(who),
                }
                .ok_or_else(|| Refusal::new(codes::TOO_MANY_SESSIONS, req.sessions.refusal()))?;
                let session = Uuid::now_v7();
                let entry = Entry {
                    membership: req.membership.clone(),
                    account: req.account,
                    via: Via::Http,
                    receive: false,
                    can_send: true,
                    out: None,
                    tracks: 0,
                    _permit: Some(permit),
                };
                let joined = ServerMsg::MemberJoined {
                    member: entry.member(session),
                };
                inner.broadcast(&joined, None);
                inner.sessions.insert(session, entry);
                inner.http.insert(who, session);
                session
            }
        };
        let existing = inner
            .tracks
            .values()
            .find(|t| t.info.session == session && t.info.name == req.name)
            .map(|t| (t.info.id, t.info.mode));
        let track = match existing {
            Some((_, mode)) if mode != req.mode => {
                return Err(Refusal::new(
                    codes::MODE_MISMATCH,
                    format!(
                        "Your HTTP track {:?} is open as {mode}; send with mode={mode} or use another track name.",
                        req.name
                    ),
                ));
            }
            Some((id, _)) => id,
            None => {
                let open = inner.sessions.get(&session).map_or(0, |e| e.tracks);
                if open >= req.max_tracks {
                    return Err(Refusal::new(
                        codes::TOO_MANY_TRACKS,
                        format!(
                            "Your HTTP session has the maximum of {} tracks open; they close after a minute without sends.",
                            req.max_tracks
                        ),
                    ));
                }
                inner
                    .open(session, req.name, req.mode, req.content_type)?
                    .id
            }
        };
        let seq = match inner.tracks.get_mut(&track) {
            Some(t) => {
                t.last_send = Some(Instant::now());
                let seq = t.next_seq;
                t.next_seq = seq.wrapping_add(1);
                if req.mode == Mode::Lossy { seq } else { 0 }
            }
            None => 0,
        };
        let frame = Inbound {
            mode: req.mode,
            track,
            seq,
            payload: req.payload,
            src: Src::Plain,
        };
        let delivered = fan_out(&inner.listeners, session, &frame);
        Ok(HttpSent { track, delivered })
    }

    /// Applies a configuration change live: sessions that may no longer join are kicked
    /// (`access_removed`); sessions whose send permission changed get `access_changed`, and
    /// on loss their tracks close (`access_removed`). `None` when the room is gone.
    pub fn reconfigure(&self, change: impl FnOnce(&mut RoomConfig)) -> Option<RoomConfig> {
        let mut inner = self.inner();
        if inner.closed {
            return None;
        }
        change(&mut inner.config);
        inner.config.updated_at = OffsetDateTime::now_utc();
        inner.applied();
        Some(inner.config.clone())
    }

    /// Applies settings that are saved already, like [`LiveRoom::reconfigure`].
    pub fn replace(&self, config: RoomConfig) {
        let mut inner = self.inner();
        if !inner.closed && inner.config != config {
            inner.config = config;
            inner.applied();
        }
    }

    /// Replaces the session's current organization membership and applies it at once.
    pub fn refresh_membership(
        &self,
        session: Uuid,
        membership: Option<crate::organizations::Membership>,
    ) {
        let mut inner = self.inner();
        if let Some(entry) = inner.sessions.get_mut(&session) {
            entry.membership = membership;
        }
        inner.apply_access(session);
    }

    /// The room was deleted: every session is kicked (`room_deleted`).
    pub fn delete(&self) {
        self.close_all(Close::Kick(
            KickReason::RoomDeleted,
            "The owner deleted the room.".to_owned(),
        ));
    }

    /// The server is stopping: every session is closed.
    pub fn shutdown(&self) {
        self.close_all(Close::Shutdown);
    }

    fn close_all(&self, close: Close) {
        let mut inner = self.inner();
        inner.closed = true;
        for (_, entry) in inner.sessions.drain() {
            if let Some(out) = entry.out {
                out.close(close.clone());
            }
        }
        inner.tracks.clear();
        inner.reliable = 0;
        inner.listeners.clear();
        inner.http.clear();
    }

    /// Closes HTTP-send tracks idle for `idle` (`track_closed`, `idle`) and virtual sessions
    /// left without tracks. Returns whether any virtual session remains.
    pub fn sweep_http(&self, now: Instant, idle: Duration) -> bool {
        let mut inner = self.inner();
        let expired: Vec<u32> = inner
            .tracks
            .values()
            .filter(|t| t.last_send.is_some_and(|at| now.duration_since(at) >= idle))
            .map(|t| t.info.id)
            .collect();
        for track in expired {
            inner.close(track, TrackClosedReason::Idle, None);
        }
        let empty: Vec<Uuid> = inner
            .http
            .values()
            .filter(|s| inner.sessions.get(s).is_none_or(|e| e.tracks == 0))
            .copied()
            .collect();
        for session in empty {
            inner.remove(session, MemberLeftReason::Left);
        }
        !inner.http.is_empty()
    }
}

/// What keeps a room from stopping ([`LiveRoom::stop`]).
#[derive(Debug, Clone, Copy)]
pub enum Unless {
    /// Nothing.
    Anything,
    /// An open track.
    Tracks,
    /// Anybody in it, now or within this time.
    UsedWithin(Duration),
}

impl Inner {
    /// The settings changed: everybody's access follows.
    fn applied(&mut self) {
        self.version += 1;
        let sessions: Vec<_> = self.sessions.keys().copied().collect();
        for session in sessions {
            self.apply_access(session);
        }
    }

    fn apply_access(&mut self, session: Uuid) {
        let Some(entry) = self.sessions.get(&session) else {
            return;
        };
        let access = self
            .config
            .access(entry.account.uuid, entry.membership.as_ref());
        let could_send = entry.can_send;
        if !access.read {
            if let Some(out) = self.remove(session, MemberLeftReason::Kicked) {
                out.close(Close::Kick(
                    KickReason::AccessRemoved,
                    "The room's join rule no longer includes you.".to_owned(),
                ));
            }
            return;
        }
        let can_send = access.write;
        if can_send == could_send {
            return;
        }
        let mut out = None;
        let mut http = false;
        if let Some(e) = self.sessions.get_mut(&session) {
            e.can_send = can_send;
            out = e.out.clone();
            http = e.via == Via::Http;
        }
        if !can_send {
            let own: Vec<u32> = self
                .tracks
                .values()
                .filter(|t| t.info.session == session)
                .map(|t| t.info.id)
                .collect();
            for track in own {
                self.close(track, TrackClosedReason::AccessRemoved, None);
            }
            if http {
                self.remove(session, MemberLeftReason::Left);
                return;
            }
        }
        if let Some(out) = out {
            out.push_control(ServerMsg::AccessChanged { can_send });
        }
    }

    fn may_send_on(&self, from: Uuid, track: u32, mode: Mode) -> Result<(), Dropped> {
        let track = self.tracks.get(&track).ok_or(Dropped::UnknownTrack)?;
        if track.info.session != from {
            return Err(Dropped::NotOwner);
        }
        if track.info.mode != mode {
            return Err(Dropped::ModeMismatch {
                track_mode: track.info.mode,
            });
        }
        if !self.sessions.get(&from).is_some_and(|e| e.can_send) {
            return Err(Dropped::NotAllowed);
        }
        Ok(())
    }

    fn counts(&self) -> RoomLive {
        RoomLive::Counts {
            members: count(self.sessions.len()),
            tracks: count(self.tracks.len()),
        }
    }

    /// Queues a control message for every connected session except `except`.
    fn broadcast(&self, msg: &ServerMsg, except: Option<Uuid>) {
        for (id, entry) in &self.sessions {
            if Some(*id) == except {
                continue;
            }
            if let Some(out) = &entry.out {
                out.push_control(msg.clone());
            }
        }
    }

    /// Opens a track and tells everyone but its sender.
    fn open(
        &mut self,
        session: Uuid,
        name: String,
        mode: Mode,
        content_type: Option<String>,
    ) -> Result<TrackInfo, Refusal> {
        if mode == Mode::Reliable && self.reliable >= MAX_RELIABLE_TRACKS_PER_ROOM {
            return Err(Refusal::new(
                codes::TOO_MANY_TRACKS,
                format!(
                    "This room has the maximum of {MAX_RELIABLE_TRACKS_PER_ROOM} reliable tracks open; close one, or send several flows on one track."
                ),
            ));
        }
        let id = self.next_track;
        self.next_track = id.checked_add(1).ok_or_else(|| {
            Refusal::new(
                codes::TOO_MANY_TRACKS,
                "This room has used up its track ids; create a new room.",
            )
        })?;
        let entry = self
            .sessions
            .get_mut(&session)
            .ok_or_else(|| Refusal::new(codes::SEND_NOT_ALLOWED, "This session has ended."))?;
        entry.tracks += 1;
        if mode == Mode::Reliable {
            self.reliable += 1;
        }
        let info = TrackInfo {
            id,
            name,
            mode,
            content_type,
            session,
            sender: entry.account.clone(),
            via: entry.via,
        };
        self.broadcast(
            &ServerMsg::TrackOpened {
                track: info.clone(),
                req: None,
            },
            Some(session),
        );
        self.tracks.insert(
            id,
            Track {
                info: info.clone(),
                last_send: None,
                next_seq: 0,
                closing: false,
            },
        );
        Ok(info)
    }

    /// Closes a track and tells everyone except `except`.
    fn close(&mut self, track: u32, reason: TrackClosedReason, except: Option<Uuid>) {
        let Some(t) = self.tracks.remove(&track) else {
            return;
        };
        if t.info.mode == Mode::Reliable {
            self.reliable = self.reliable.saturating_sub(1);
        }
        // A closing track gave back its place in the sender's count already.
        if !t.closing
            && let Some(entry) = self.sessions.get_mut(&t.info.session)
        {
            entry.tracks = entry.tracks.saturating_sub(1);
        }
        self.broadcast(&ServerMsg::TrackClosed { track, reason }, except);
    }

    /// Removes a session; returns its outbox so the caller can close it.
    fn remove(&mut self, session: Uuid, reason: MemberLeftReason) -> Option<Arc<Outbox>> {
        let entry = self.sessions.remove(&session)?;
        let own: Vec<u32> = self
            .tracks
            .values()
            .filter(|t| t.info.session == session)
            .map(|t| t.info.id)
            .collect();
        for track in own {
            self.close(track, TrackClosedReason::Left, None);
        }
        self.broadcast(&ServerMsg::MemberLeft { session, reason }, None);
        if entry.out.is_some() && entry.receive {
            self.listeners.retain(|l| l.session != session);
        }
        if entry.via == Via::Http {
            self.http.remove(&entry.account.uuid);
        }
        if self.sessions.is_empty() {
            self.empty_since = Instant::now();
        }
        entry.out
    }
}

/// `session`'s open track `track`, or why `close_track` cannot close it.
fn owned_track(inner: &mut Inner, session: Uuid, track: u32) -> Result<&mut Track, Refusal> {
    match inner.tracks.get_mut(&track) {
        None => Err(Refusal::new(
            codes::UNKNOWN_TRACK,
            format!("Track {track} is not open in this room."),
        )),
        Some(t) if t.info.session != session => Err(Refusal::new(
            codes::NOT_TRACK_OWNER,
            format!("Track {track} belongs to another session."),
        )),
        Some(t) => Ok(t),
    }
}

/// Queues `frame` for every listener but its sender, encoding it at most once per wire
/// format (zero copies when the received bytes can be forwarded as they are).
fn fan_out(listeners: &[Listener], from: Uuid, frame: &Inbound) -> u32 {
    let mut quic: Option<Bytes> = None;
    let mut ws: Option<Bytes> = None;
    let mut delivered = 0;
    for listener in listeners {
        if listener.session == from {
            continue;
        }
        let data = match listener.out.wire() {
            Wire::Quic => quic.get_or_insert_with(|| quic_bytes(frame)).clone(),
            Wire::Ws => ws.get_or_insert_with(|| ws_bytes(frame)).clone(),
        };
        let pushed = match frame.mode {
            Mode::Lossy => listener.out.push_lossy(data),
            Mode::Reliable => listener.out.push_reliable(frame.track, data),
        };
        if pushed == Push::Queued {
            delivered += 1;
        }
    }
    delivered
}

fn quic_bytes(frame: &Inbound) -> Bytes {
    match (frame.mode, &frame.src) {
        (Mode::Reliable, _) => frame.payload.clone(),
        (Mode::Lossy, Src::Datagram(raw)) => raw.clone(),
        (Mode::Lossy, _) => encode_datagram(frame.track, frame.seq, &frame.payload),
    }
}

fn ws_bytes(frame: &Inbound) -> Bytes {
    match &frame.src {
        // A reliable frame's seq bytes must read 0 on the way out.
        Src::Ws(raw) if frame.mode == Mode::Lossy || raw.get(5..9) == Some(&[0, 0, 0, 0]) => {
            raw.clone()
        }
        _ => encode_ws_frame(frame.mode, frame.track, frame.seq, &frame.payload),
    }
}

fn count(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// The length of a message's JSON, without building it.
fn encoded_len(msg: &ServerMsg) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    match serde_json::to_writer(&mut count, msg) {
        Ok(()) => count.0,
        Err(_) => usize::MAX,
    }
}

#[cfg(test)]
mod tests {
    use silicon_stream_proto::{AccountKind, Rule};

    use super::*;
    use crate::outbox::{Item, Next, QueueLimits};
    use crate::rooms::Acct;

    fn account(n: u128) -> AccountRef {
        AccountRef {
            uuid: Uuid::from_u128(n).into(),
            id: format!("c:user{n}"),
            kind: AccountKind::Carbon,
        }
    }

    fn room(join: Rule<Acct>, send: Rule<Acct>) -> LiveRoom {
        let now = OffsetDateTime::now_utc();
        LiveRoom::new(RoomConfig {
            organization: None,
            id: Uuid::now_v7(),
            name: String::new(),
            owner: Acct::from(&account(1)),
            join,
            send,
            created_at: now,
            updated_at: now,
        })
    }

    fn outbox() -> Arc<Outbox> {
        Arc::new(Outbox::new(
            Wire::Quic,
            QueueLimits {
                lossy_frames: 16,
                lossy_bytes: 1 << 20,
                reliable_bytes: 1 << 20,
            },
        ))
    }

    fn join(r: &LiveRoom, n: u128, receive: bool) -> (Uuid, Arc<Outbox>) {
        let out = outbox();
        let config = r.config();
        let id = r
            .join(JoinRequest {
                membership: None,
                account: account(n),
                via: Via::Quic,
                receive,
                out: out.clone(),
                room: config.render(
                    &HashMap::new(),
                    RoomLive::Counts {
                        members: 0,
                        tracks: 0,
                    },
                ),
                version: None,
                limits: Limits::default(),
                max_members: 3,
                token_expires_at: OffsetDateTime::now_utc(),
            })
            .unwrap();
        (id, out)
    }

    impl LiveRoom {
        fn live_full_members(&self) -> Vec<Member> {
            match self.live_full() {
                RoomLive::Full { members, .. } => members,
                RoomLive::Counts { .. } => Vec::new(),
            }
        }

        fn live_full_tracks(&self) -> Vec<TrackInfo> {
            match self.live_full() {
                RoomLive::Full { tracks, .. } => tracks,
                RoomLive::Counts { .. } => Vec::new(),
            }
        }
    }

    fn drain(out: &Outbox) -> Vec<String> {
        let mut tags = Vec::new();
        while !out.is_empty() {
            match futures::executor::block_on(out.next()) {
                Next::Item(Item::Control(m)) => tags.push(m.tag().to_owned()),
                Next::Item(Item::Reliable { .. }) => tags.push("reliable".to_owned()),
                Next::Lossy(_) => tags.push("lossy".to_owned()),
                Next::Closed(_) => break,
            }
        }
        tags
    }

    #[test]
    fn join_open_relay_leave() {
        let r = room(Rule::everyone(), Rule::everyone());
        let (a, a_out) = join(&r, 1, true);
        let (b, b_out) = join(&r, 2, true);
        assert_eq!(drain(&a_out), ["welcome", "member_joined"]);
        assert_eq!(drain(&b_out), ["welcome"]);
        r.open_track(a, 7, "chat".into(), Mode::Reliable, None, 2)
            .unwrap();
        assert_eq!(drain(&a_out), ["track_opened"]);
        assert_eq!(drain(&b_out), ["track_opened"]);
        let frame = Inbound {
            mode: Mode::Reliable,
            track: 1,
            seq: 0,
            payload: Bytes::from_static(b"hi"),
            src: Src::Plain,
        };
        assert_eq!(r.relay(a, &frame), Ok(1));
        assert_eq!(r.relay(b, &frame), Err(Dropped::NotOwner));
        let lossy = Inbound {
            mode: Mode::Lossy,
            ..frame.clone()
        };
        assert_eq!(
            r.relay(a, &lossy),
            Err(Dropped::ModeMismatch {
                track_mode: Mode::Reliable
            })
        );
        assert_eq!(drain(&a_out), Vec::<String>::new(), "no echo to the sender");
        assert_eq!(drain(&b_out), ["reliable"]);
        r.leave(a, MemberLeftReason::Left);
        assert_eq!(drain(&b_out), ["track_closed", "member_left"]);
        assert_eq!(r.relay(a, &frame), Err(Dropped::UnknownTrack));
    }

    #[test]
    fn a_track_closes_in_two_steps() {
        let r = room(Rule::everyone(), Rule::everyone());
        let (a, a_out) = join(&r, 1, true);
        let (b, b_out) = join(&r, 2, true);
        r.open_track(a, 1, "chat".into(), Mode::Reliable, None, 1)
            .unwrap();
        drain(&a_out);
        drain(&b_out);
        assert_eq!(
            r.begin_close(b, 1).unwrap_err().code,
            codes::NOT_TRACK_OWNER
        );
        assert_eq!(r.begin_close(a, 9).unwrap_err().code, codes::UNKNOWN_TRACK);
        assert_eq!(r.begin_close(a, 1), Ok(true));
        assert_eq!(r.begin_close(a, 1), Ok(false));
        // Its place in the sender's count is free at once (the limit here is one track)...
        r.open_track(a, 2, "next".into(), Mode::Reliable, None, 1)
            .unwrap();
        // ...while frames still arriving for it are relayed, ahead of its track_closed.
        let late = Inbound {
            mode: Mode::Reliable,
            track: 1,
            seq: 0,
            payload: Bytes::from_static(b"late"),
            src: Src::Plain,
        };
        assert_eq!(r.relay(a, &late), Ok(1));
        assert_eq!(drain(&b_out), ["track_opened", "reliable"]);
        r.finish_close(b, 1);
        assert_eq!(
            drain(&b_out),
            Vec::<String>::new(),
            "only its sender closes it"
        );
        r.finish_close(a, 1);
        r.finish_close(a, 1);
        assert_eq!(drain(&b_out), ["track_closed"]);
        assert_eq!(
            drain(&a_out),
            ["track_opened"],
            "the closer gets no track_closed"
        );
        assert_eq!(r.relay(a, &late), Err(Dropped::UnknownTrack));
        // The count stays right: track 2 holds the one place, and closing it frees it.
        assert_eq!(
            r.open_track(a, 3, "x".into(), Mode::Lossy, None, 1)
                .unwrap_err()
                .code,
            codes::TOO_MANY_TRACKS
        );
        r.close_track(a, 2).unwrap();
        r.open_track(a, 4, "y".into(), Mode::Lossy, None, 1)
            .unwrap();
        // A closing track that a leave closes is not counted twice.
        r.begin_close(a, 3).unwrap();
        drain(&b_out);
        r.leave(a, MemberLeftReason::Left);
        assert_eq!(drain(&b_out), ["track_closed", "member_left"]);
        assert!(r.live_full_tracks().is_empty());
    }

    #[test]
    fn limits_and_room_full() {
        let r = room(Rule::everyone(), Rule::everyone());
        let (a, _) = join(&r, 1, true);
        r.open_track(a, 1, "x".into(), Mode::Lossy, None, 1)
            .unwrap();
        let err = r
            .open_track(a, 2, "y".into(), Mode::Lossy, None, 1)
            .unwrap_err();
        assert_eq!(err.code, codes::TOO_MANY_TRACKS);
        join(&r, 2, false);
        join(&r, 3, false);
        let out = outbox();
        let err = r
            .join(JoinRequest {
                membership: None,
                account: account(4),
                via: Via::Ws,
                receive: true,
                out,
                room: r.config().render(&HashMap::new(), r.live_counts()),
                version: None,
                limits: Limits::default(),
                max_members: 3,
                token_expires_at: OffsetDateTime::now_utc(),
            })
            .unwrap_err();
        assert!(matches!(err, JoinError::Refused(KickReason::RoomFull, _)));
    }

    #[test]
    fn reconfigure_kicks_and_revokes() {
        let bob = Acct::from(&account(2));
        let carol = Acct::from(&account(3));
        let r = room(Rule::only([bob, carol]), Rule::everyone());
        let (_owner, owner_out) = join(&r, 1, true);
        let (b, b_out) = join(&r, 2, true);
        let (c, c_out) = join(&r, 3, true);
        r.open_track(c, 1, "chat".into(), Mode::Reliable, None, 4)
            .unwrap();
        drain(&owner_out);
        drain(&b_out);
        drain(&c_out);
        r.reconfigure(|cfg| {
            cfg.join = Rule::only([carol]);
            cfg.send = Rule::only(Vec::new());
        })
        .unwrap();
        assert!(matches!(
            b_out.close_reason(),
            Some(Close::Kick(KickReason::AccessRemoved, _))
        ));
        let c_tags = drain(&c_out);
        assert!(c_tags.contains(&"member_left".to_owned()), "{c_tags:?}");
        assert!(c_tags.contains(&"track_closed".to_owned()), "{c_tags:?}");
        let at = |tag: &str| c_tags.iter().position(|t| t == tag);
        assert!(at("track_closed") < at("access_changed"), "{c_tags:?}");
        let frame = Inbound {
            mode: Mode::Reliable,
            track: 1,
            seq: 0,
            payload: Bytes::new(),
            src: Src::Plain,
        };
        assert_eq!(r.relay(c, &frame), Err(Dropped::UnknownTrack));
        assert_eq!(r.relay(b, &frame), Err(Dropped::UnknownTrack));
        r.delete();
        assert!(matches!(
            c_out.close_reason(),
            Some(Close::Kick(KickReason::RoomDeleted, _))
        ));
        assert!(r.config_versioned().is_none());
    }

    #[test]
    fn http_virtual_session_and_idle_sweep() {
        let r = room(Rule::everyone(), Rule::everyone());
        let (_l, l_out) = join(&r, 1, true);
        drain(&l_out);
        let sessions = Arc::new(AccountSessions::new(8));
        let send = |mode| HttpSend {
            membership: None,
            account: account(2),
            name: "telemetry".into(),
            mode,
            content_type: Some("application/json".into()),
            payload: Bytes::from_static(b"{}"),
            max_members: 8,
            max_tracks: 4,
            sessions: sessions.clone(),
            permit: None,
        };
        let sent = r.http_send(send(Mode::Reliable)).unwrap();
        assert_eq!(sent.delivered, 1);
        let again = r.http_send(send(Mode::Reliable)).unwrap();
        assert_eq!(again.track, sent.track);
        assert_eq!(
            r.http_send(send(Mode::Lossy)).unwrap_err().code,
            codes::MODE_MISMATCH
        );
        assert_eq!(
            drain(&l_out),
            ["member_joined", "track_opened", "reliable", "reliable"]
        );
        assert!(r.sweep_http(Instant::now(), Duration::from_secs(60)));
        assert!(!r.sweep_http(
            Instant::now() + Duration::from_secs(61),
            Duration::from_secs(60)
        ));
        assert_eq!(drain(&l_out), ["track_closed", "member_left"]);
        assert_eq!(sessions.count(&account(2).uuid), 0);
    }

    #[test]
    fn http_virtual_sessions_count_toward_the_account_cap() {
        let sessions = Arc::new(AccountSessions::new(1));
        let send = |name: &str| HttpSend {
            membership: None,
            account: account(2),
            name: name.into(),
            mode: Mode::Reliable,
            content_type: None,
            payload: Bytes::from_static(b"x"),
            max_members: 8,
            max_tracks: 4,
            sessions: sessions.clone(),
            permit: None,
        };
        let a = room(Rule::everyone(), Rule::everyone());
        let b = room(Rule::everyone(), Rule::everyone());
        a.http_send(send("one")).unwrap();
        // The same virtual session again: no new session.
        a.http_send(send("two")).unwrap();
        assert_eq!(sessions.count(&account(2).uuid), 1);
        let refused = b.http_send(send("one")).unwrap_err();
        assert_eq!(refused.code, codes::TOO_MANY_SESSIONS);
        assert!(b.live_full_members().is_empty());
        // Removing the virtual session (here: the room is deleted) frees its place.
        a.delete();
        assert_eq!(sessions.count(&account(2).uuid), 0);
        b.http_send(send("one")).unwrap();
    }

    #[test]
    fn reliable_tracks_per_room_are_capped() {
        let r = room(Rule::everyone(), Rule::everyone());
        let (a, _) = join(&r, 1, true);
        let (b, _) = join(&r, 2, true);
        let max = MAX_RELIABLE_TRACKS_PER_ROOM;
        for n in 0..max {
            let s = if n % 2 == 0 { a } else { b };
            r.open_track(s, n, format!("r{n}"), Mode::Reliable, None, 10_000)
                .unwrap();
        }
        let err = r
            .open_track(a, 0, "one-more".into(), Mode::Reliable, None, 10_000)
            .unwrap_err();
        assert_eq!(err.code, codes::TOO_MANY_TRACKS);
        assert!(err.message.contains("512 reliable tracks"), "{err:?}");
        // Lossy tracks need no stream per listener and are not capped this way.
        r.open_track(a, 0, "video".into(), Mode::Lossy, None, 10_000)
            .unwrap();
        let sessions = Arc::new(AccountSessions::new(8));
        let http = r
            .http_send(HttpSend {
                membership: None,
                account: account(3),
                name: "telemetry".into(),
                mode: Mode::Reliable,
                content_type: None,
                payload: Bytes::new(),
                max_members: 8,
                max_tracks: 4,
                sessions,
                permit: None,
            })
            .unwrap_err();
        assert_eq!(http.code, codes::TOO_MANY_TRACKS);
        // Closing one (or its session leaving) makes room again.
        r.close_track(a, 1).unwrap();
        r.open_track(a, 0, "again".into(), Mode::Reliable, None, 10_000)
            .unwrap();
        r.leave(b, MemberLeftReason::Left);
        for n in 0..(max / 2) {
            r.open_track(a, n, format!("s{n}"), Mode::Reliable, None, 10_000)
                .unwrap();
        }
    }

    #[test]
    fn a_big_welcome_is_sent_whole() {
        // Two rules of 1000 accounts each: about 150 KB of JSON, far above the 64 KiB
        // client -> server limit, well within the 4 MiB server -> client one.
        let many: Vec<Acct> = (10..1010).map(|n| Acct::from(&account(n))).collect();
        let r = room(Rule::only(many.clone()), Rule::except(many));
        let ids: HashMap<AccountUuid, AccountRef> = (1..1010)
            .map(|n| (Uuid::from_u128(n).into(), account(n)))
            .collect();
        let out = outbox();
        r.join(JoinRequest {
            membership: None,
            account: account(10),
            via: Via::Quic,
            receive: true,
            out: out.clone(),
            room: r.config().render(&ids, r.live_counts()),
            version: None,
            limits: Limits::default(),
            max_members: 3,
            token_expires_at: OffsetDateTime::now_utc(),
        })
        .unwrap();
        let Next::Item(Item::Control(msg)) = futures::executor::block_on(out.next()) else {
            panic!("expected the welcome");
        };
        let ServerMsg::Welcome(welcome) = &msg else {
            panic!("expected the welcome, got {msg:?}");
        };
        assert_eq!(welcome.room.join.accounts().len(), 1000);
        assert_eq!(welcome.room.send.accounts().len(), 1000);
        let frame = silicon_stream_proto::encode_control(&msg).unwrap();
        assert!(frame.len() > silicon_stream_proto::MAX_CONTROL_BYTES);
    }

    #[test]
    fn a_welcome_above_the_limit_refuses_the_join() {
        let r = room(Rule::everyone(), Rule::everyone());
        let (a, _) = join(&r, 1, false);
        let name = "n".repeat(64);
        let content_type = "\"".repeat(127);
        let mut n = 0;
        while encoded_len(&ServerMsg::Welcome(Box::new(Welcome {
            session: Uuid::nil(),
            you: account(2),
            room: r.config().render(&HashMap::new(), r.live_counts()),
            can_send: true,
            receive: true,
            tracks: r.live_full_tracks(),
            members: Vec::new(),
            limits: Limits::default(),
            token_expires_at: OffsetDateTime::now_utc(),
        }))) <= MAX_SERVER_CONTROL_BYTES
        {
            for _ in 0..1000 {
                r.open_track(
                    a,
                    n,
                    name.clone(),
                    Mode::Lossy,
                    Some(content_type.clone()),
                    u32::MAX,
                )
                .unwrap();
                n += 1;
            }
        }
        let err = r
            .join(JoinRequest {
                membership: None,
                account: account(2),
                via: Via::Quic,
                receive: true,
                out: outbox(),
                room: r.config().render(&HashMap::new(), r.live_counts()),
                version: None,
                limits: Limits::default(),
                max_members: 3,
                token_expires_at: OffsetDateTime::now_utc(),
            })
            .unwrap_err();
        let JoinError::Refused(KickReason::RoomFull, message) = err else {
            panic!("expected room_full, got {err:?}");
        };
        assert!(message.contains("welcome"), "{message}");
        assert_eq!(r.live_full_members().len(), 1, "nobody joined");
    }
}
