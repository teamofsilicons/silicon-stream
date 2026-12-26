//! A live session, independent of its transport: `hello` → `welcome`, control messages,
//! frame validation with once-per-track error reports, token expiry, leaving.
//!
//! QUIC and WebSocket drive a [`Session`] from their connection tasks; extra reader tasks
//! (QUIC uni streams) share its [`SessionCtx`] for the frame path, and count themselves
//! there ([`StreamGuard`]) so a `close_track` or `leave` can wait for the frames they still
//! carry.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use silicon_stream_proto::{
    AccountRef, ClientMsg, KickReason, MemberLeftReason, Mode, RoomLive, ServerMsg, Token, Via,
    codes, validate_content_type, validate_track_name,
};
use time::OffsetDateTime;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::accounts::{AuthError, Identity};
use crate::cluster::{Place, Route, Unavailable};
use crate::http::Failure;
use crate::hub::{Hub, SessionPermit};
use crate::live::{Dropped, Inbound, JoinError, JoinRequest, LiveRoom, NO_SUCH_ROOM};
use crate::outbox::{Close, Outbox};
use crate::rooms::RoomConfig;
use crate::sync::lock;

/// At most this many tracks get a dropped-frame report per session; after that, drops are
/// silent (a peer spraying random track ids must not turn into an error flood).
const MAX_REPORTED_TRACKS: usize = 64;
/// Join attempts that insist on an unchanged room configuration before accepting any.
const JOIN_ATTEMPTS: u32 = 3;
/// Longest `hello.client` kept for logs.
const MAX_CLIENT_NAME: usize = 64;
/// Tracks a session closed itself that are remembered, so late frames for them are dropped
/// without an `unknown_track` report.
const REMEMBERED_CLOSES: usize = 256;
/// Lossy frames read from uni streams at once per session (each is held whole until its
/// FIN); further lossy streams are stopped and their frames dropped.
pub const MAX_LOSSY_STREAM_READERS: usize = 16;

/// The fields of a `hello`.
#[derive(Clone)]
pub struct Hello {
    /// Access token.
    pub token: Token,
    /// Room id.
    pub room: Uuid,
    /// Whether the session receives frames.
    pub receive: bool,
    /// Free-form client name.
    pub client: Option<String>,
}

impl Hello {
    /// The hello inside a client message, if it is one.
    pub fn from_msg(msg: ClientMsg) -> Result<Self, ClientMsg> {
        match msg {
            ClientMsg::Hello {
                token,
                room,
                receive,
                client,
            } => Ok(Self {
                token,
                room,
                receive,
                client,
            }),
            other => Err(other),
        }
    }
}

/// What the transport should do after a control message.
#[derive(Debug)]
pub enum Flow {
    /// Keep going.
    Continue,
    /// Keep going; the token deadline moved (`reauth`).
    Rearmed,
    /// The client left.
    Leave,
    /// Kick the session.
    Kick(KickReason, String),
    /// QUIC: the session closed this track; its frames may still be arriving on uni streams
    /// (QUIC does not order them with the control stream). Read them, then call
    /// [`Session::finish_close`].
    CloseTrack(u32),
}

/// The part of a session the frame path needs; shared by the transport's reader tasks.
pub struct SessionCtx {
    room: Arc<LiveRoom>,
    id: Uuid,
    out: Arc<Outbox>,
    max_frame_bytes: u32,
    reported: Mutex<Vec<u32>>,
    /// Tracks this session closed itself (most recent last).
    closed: Mutex<VecDeque<u32>>,
    readers: Mutex<Readers>,
    /// Notified whenever a uni stream is accepted, learns its track, or ends.
    readers_changed: Notify,
    /// Most reliable streams read at once (each may hold one partial frame).
    max_reliable_readers: usize,
}

/// The uni streams of a QUIC session being read.
#[derive(Default)]
struct Readers {
    /// Accepted streams whose header (and so track) is not known yet.
    unknown: usize,
    /// Streams being read, per track.
    tracks: HashMap<u32, usize>,
    /// Reliable streams being read.
    reliable: usize,
    /// Lossy streams being read.
    lossy: usize,
}

/// One accepted uni stream, counted until dropped (also when its task is aborted).
pub struct StreamGuard {
    ctx: Arc<SessionCtx>,
    track: Option<u32>,
    mode: Option<Mode>,
}

impl StreamGuard {
    /// The stream's header named `track` with `mode`. `false` when the session already has
    /// as many streams of that mode being read as it may: stop this one. The cap bounds the
    /// partial frames a session can make the server hold (each up to `max_frame_bytes`),
    /// which the transport's flow control does not, since read data leaves its window.
    pub fn header(&mut self, track: u32, mode: Mode) -> bool {
        let ctx = &self.ctx;
        let mut readers = lock(&ctx.readers);
        let full = match mode {
            Mode::Reliable => readers.reliable >= ctx.max_reliable_readers,
            Mode::Lossy => readers.lossy >= MAX_LOSSY_STREAM_READERS,
        };
        if self.track.is_none() {
            readers.unknown -= 1;
            *readers.tracks.entry(track).or_default() += 1;
            self.track = Some(track);
        }
        if !full {
            match mode {
                Mode::Reliable => readers.reliable += 1,
                Mode::Lossy => readers.lossy += 1,
            }
            self.mode = Some(mode);
        }
        drop(readers);
        ctx.readers_changed.notify_waiters();
        !full
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        let mut readers = lock(&self.ctx.readers);
        match self.track {
            None => readers.unknown -= 1,
            Some(track) => {
                if let Some(n) = readers.tracks.get_mut(&track) {
                    *n -= 1;
                    if *n == 0 {
                        readers.tracks.remove(&track);
                    }
                }
            }
        }
        match self.mode {
            Some(Mode::Reliable) => readers.reliable -= 1,
            Some(Mode::Lossy) => readers.lossy -= 1,
            None => {}
        }
        drop(readers);
        self.ctx.readers_changed.notify_waiters();
    }
}

impl SessionCtx {
    /// `max_frame_bytes`.
    pub fn max_frame_bytes(&self) -> u32 {
        self.max_frame_bytes
    }

    /// Relays a frame from this session, like [`SessionCtx::frame`], but a reliable one waits
    /// while the room stands still (its copy cannot say whether it still runs it).
    pub async fn deliver(&self, frame: Inbound) -> Result<u32, Dropped> {
        loop {
            match self.frame(frame.clone()) {
                Err(Dropped::StandingStill) if frame.mode == Mode::Reliable => {
                    let moving = self.room.has_moved();
                    tokio::select! {
                        () = self.room.gate().wait(), if !moving => {}
                        // The session ends: nobody takes the frame any more.
                        () = self.out.closed() => return Err(Dropped::StandingStill),
                    }
                }
                done => return done,
            }
        }
    }

    /// Relays a frame from this session; a dropped frame is reported once per track.
    pub fn frame(&self, frame: Inbound) -> Result<u32, Dropped> {
        let result = if frame.payload.len() > self.max_frame_bytes as usize {
            Err(Dropped::TooLarge {
                len: frame.payload.len(),
                max: self.max_frame_bytes,
            })
        } else {
            self.room.relay(self.id, &frame)
        };
        if let Err(dropped) = result
            && dropped != Dropped::StandingStill
        {
            self.report(frame.track, frame.mode, dropped);
        }
        result
    }

    /// Checks that this session may send `mode` frames on `track` (for stream headers).
    pub fn check(&self, track: u32, mode: Mode) -> Result<(), Dropped> {
        let result = self.room.check(self.id, track, mode);
        if let Err(dropped) = result {
            self.report(track, mode, dropped);
        }
        result
    }

    /// Reports a dropped frame with an `error` carrying `track`, once per track. Frames
    /// for a track this session closed itself are dropped silently: they were sent before
    /// the close and arrived after it (QUIC streams are not ordered with each other).
    pub fn report(&self, track: u32, mode: Mode, dropped: Dropped) {
        if dropped == Dropped::UnknownTrack && lock(&self.closed).contains(&track) {
            return;
        }
        {
            let mut reported = lock(&self.reported);
            if reported.contains(&track) || reported.len() >= MAX_REPORTED_TRACKS {
                return;
            }
            reported.push(track);
        }
        tracing::debug!(session = %self.id, track, code = dropped.code(), "dropping frames");
        self.out.push_control(ServerMsg::Error {
            code: dropped.code().to_owned(),
            message: dropped.message(track, mode),
            req: None,
            track: Some(track),
        });
    }
}

impl SessionCtx {
    /// Counts an accepted uni stream (QUIC) until the returned guard is dropped.
    pub fn stream(self: &Arc<Self>) -> StreamGuard {
        lock(&self.readers).unknown += 1;
        self.readers_changed.notify_waiters();
        StreamGuard {
            ctx: self.clone(),
            track: None,
            mode: None,
        }
    }

    /// Waits until no uni stream that may carry frames of `track` (of any track: `None`) is
    /// being read, and none has shown up for `settle`; or until `deadline`. Streams whose
    /// header is not read yet count for every track.
    pub async fn drained(
        &self,
        track: Option<u32>,
        settle: Duration,
        deadline: tokio::time::Instant,
    ) {
        loop {
            let changed = self.readers_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let busy = {
                let readers = lock(&self.readers);
                readers.unknown > 0
                    || match track {
                        Some(track) => readers.tracks.contains_key(&track),
                        None => !readers.tracks.is_empty(),
                    }
            };
            let until = if busy {
                deadline
            } else {
                (tokio::time::Instant::now() + settle).min(deadline)
            };
            if tokio::time::timeout_at(until, changed).await.is_err() {
                return;
            }
        }
    }

    fn closed_by_me(&self, track: u32) {
        let mut closed = lock(&self.closed);
        if closed.len() >= REMEMBERED_CLOSES {
            closed.pop_front();
        }
        closed.push_back(track);
    }
}

/// A joined session.
pub struct Session {
    hub: Arc<Hub>,
    ctx: Arc<SessionCtx>,
    account: AccountRef,
    via: Via,
    expires_at: OffsetDateTime,
    token: Token,
    ended: bool,
    /// This session's place in its account's session count.
    _permit: SessionPermit,
}

/// Why a hello led nowhere.
enum NoEntry {
    /// The kick to send.
    Kick(KickReason, String),
    /// The room is on its way to another copy: look for it again.
    Moving,
}

impl From<(KickReason, String)> for NoEntry {
    fn from((reason, message): (KickReason, String)) -> Self {
        Self::Kick(reason, message)
    }
}

fn no_such_room() -> NoEntry {
    NoEntry::Kick(KickReason::NotFound, NO_SUCH_ROOM.to_owned())
}

/// Where a hello led.
pub enum Entered<T> {
    /// Into the room, on this copy.
    Joined(Box<Session>),
    /// To the copy that runs the room.
    PassedOn(T),
    /// Nowhere: how the connection ends.
    Refused(Close),
}

/// Pause before a room is looked for again.
const AGAIN: Duration = Duration::from_millis(200);

/// Verifies the hello and brings the session into its room: on this copy (then the `welcome` is
/// the first thing queued in `out`), or with `pass_on` to the copy that runs it (`None`: that
/// copy is not there, or does not run it any more). A room that is moving, or whose copy just
/// died, is looked for again for some seconds.
///
/// A connection that another copy passed on (`passed`) is never passed on again.
pub async fn enter<T, F>(
    hub: &Arc<Hub>,
    hello: &Hello,
    via: Via,
    out: &Arc<Outbox>,
    passed: bool,
    pass_on: impl Fn(Route) -> F,
) -> Entered<T>
where
    F: Future<Output = Option<T>>,
{
    let kick = |reason, message| Entered::Refused(Close::Kick(reason, message));
    let identity = match hub.accounts.verify(hello.token.expose()).await {
        Ok(identity) => identity,
        Err(e) => return kick(KickReason::Unauthorized, e.to_string()),
    };
    let patience = hub
        .cluster
        .as_ref()
        .map_or(Duration::ZERO, |cluster| cluster.patience());
    let end = tokio::time::Instant::now() + patience;
    loop {
        match hub.find(hello.room).await {
            Ok(Place::NoRoom) => return kick(KickReason::NotFound, NO_SUCH_ROOM.to_owned()),
            Ok(Place::Elsewhere(route)) => {
                // Passed on already; or a QUIC connection to a copy that has no QUIC, while
                // that is being switched. The client should connect again.
                if passed || (via == Via::Quic && route.peer.quic.is_none()) {
                    return Entered::Refused(Close::Shutdown);
                }
                if let Some(there) = pass_on(route).await {
                    return Entered::PassedOn(there);
                }
            }
            Ok(place @ (Place::Here(_) | Place::Nowhere(_))) => {
                match Session::join(hub, hello, &identity, via, out, place).await {
                    Ok(session) => return Entered::Joined(Box::new(session)),
                    Err(NoEntry::Kick(reason, message)) => return kick(reason, message),
                    Err(NoEntry::Moving) => {}
                }
            }
            // Nobody can say where the room is: the client should try again.
            Err(Unavailable) => return Entered::Refused(Close::Shutdown),
        }
        let stops = tokio::time::timeout(AGAIN, hub.shutdown.cancelled()).await;
        if stops.is_ok() || tokio::time::Instant::now() >= end {
            return Entered::Refused(Close::Shutdown);
        }
    }
}

impl Session {
    /// Joins the room at `place` ([`Place::Here`] or [`Place::Nowhere`]: then this copy becomes
    /// its home, once it is clear that the account may join).
    async fn join(
        hub: &Arc<Hub>,
        hello: &Hello,
        identity: &Identity,
        via: Via,
        out: &Arc<Outbox>,
        place: Place,
    ) -> Result<Self, NoEntry> {
        let policy = match &place {
            Place::Here(room) => room.with_config(|c| c.organization.clone()),
            Place::Nowhere(config) => config.organization.clone(),
            Place::Elsewhere(_) | Place::NoRoom => return Err(NoEntry::Moving),
        };
        let membership = hub
            .organizations
            .membership(identity, policy.as_ref())
            .await
            .map_err(|e| (KickReason::Unauthorized, e.to_string()))?;
        let who = identity.account.uuid;
        let may_join = |c: &RoomConfig| c.access(who, membership.as_ref()).read;
        let room = match place {
            Place::Here(room) => room,
            Place::Nowhere(config) if may_join(&config) => {
                match hub.take(config.id).await.map_err(|_| NoEntry::Moving)? {
                    Place::Here(room) => room,
                    Place::NoRoom => return Err(no_such_room()),
                    Place::Elsewhere(_) | Place::Nowhere(_) => return Err(NoEntry::Moving),
                }
            }
            _ => return Err(no_such_room()),
        };
        if room.has_moved() || !room.gate().open() {
            return Err(NoEntry::Moving);
        }
        if !room.with_config(may_join) {
            return Err(no_such_room());
        }
        let permit = hub
            .sessions
            .acquire(who)
            .await
            .map_err(|_| (KickReason::TooManySessions, hub.sessions.refusal()))?;
        let mut attempt = 0;
        let id = loop {
            attempt += 1;
            let Some((config, version)) = room.config_versioned() else {
                return Err(if room.has_moved() {
                    NoEntry::Moving
                } else {
                    no_such_room()
                });
            };
            if !may_join(&config) {
                return Err(no_such_room());
            }
            let rendered = hub
                .render(
                    &config,
                    RoomLive::Counts {
                        members: 0,
                        tracks: 0,
                    },
                )
                .await;
            let request = JoinRequest {
                membership: membership.clone(),
                account: identity.account.clone(),
                via,
                receive: hello.receive,
                out: out.clone(),
                room: rendered,
                version: (attempt < JOIN_ATTEMPTS).then_some(version),
                limits: hub.config.limits().session(),
                max_members: hub.config.max_members,
                token_expires_at: identity.expires_at,
            };
            match room.join(request) {
                Ok(id) => break id,
                Err(JoinError::Stale) => continue,
                Err(JoinError::Moved) => return Err(NoEntry::Moving),
                Err(JoinError::Refused(reason, message)) => return Err((reason, message).into()),
            }
        };
        let client: Option<String> = hello.client.as_ref().map(|c| {
            c.chars()
                .filter(|c| !c.is_control())
                .take(MAX_CLIENT_NAME)
                .collect()
        });
        tracing::info!(
            session = %id,
            room = %room.id(),
            account = %identity.account,
            %via,
            receive = hello.receive,
            client = client.as_deref().unwrap_or(""),
            "session joined"
        );
        Ok(Self {
            hub: hub.clone(),
            ctx: Arc::new(SessionCtx {
                room,
                id,
                out: out.clone(),
                max_frame_bytes: hub.config.max_frame_bytes,
                reported: Mutex::new(Vec::new()),
                closed: Mutex::new(VecDeque::new()),
                readers: Mutex::new(Readers::default()),
                readers_changed: Notify::new(),
                // Room for every track's stream, plus a new stream per track opened before
                // the old one's tail was read.
                max_reliable_readers: (hub.config.max_tracks_per_session as usize)
                    .saturating_mul(2),
            }),
            account: identity.account.clone(),
            via,
            expires_at: identity.expires_at,
            token: hello.token.clone(),
            ended: false,
            _permit: permit,
        })
    }

    /// The shared frame path.
    pub fn ctx(&self) -> &Arc<SessionCtx> {
        &self.ctx
    }

    /// When the session is kicked `token_expired` unless a `reauth` comes first.
    pub fn deadline(&self) -> tokio::time::Instant {
        deadline(self.expires_at, self.hub.config.token_grace)
    }

    pub fn authority_timer(&self) -> tokio::time::Interval {
        let period = self.hub.config.authority_interval;
        let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        timer
    }

    /// Asks Accounts and Organizations whether the session may go on, and says which token was
    /// checked. It borrows nothing, so it runs beside the frame loop. Only a refusal is
    /// `false`: when they cannot be asked, the token's own expiry still ends the session.
    pub fn check_authority(&self) -> impl Future<Output = (Token, bool)> + Send + 'static {
        let (hub, ctx) = (self.hub.clone(), self.ctx.clone());
        let (uuid, token) = (self.account.uuid, self.token.clone());
        async move {
            let allowed = match hub.accounts.verify(token.expose()).await {
                Ok(identity) => {
                    identity.account.uuid == uuid
                        && refresh_membership(&hub, &ctx, &identity)
                            .await
                            .map_or_else(|e| e.code() == "organizations_unavailable", |()| true)
                }
                Err(e) => matches!(e, AuthError::Unavailable),
            };
            (token, allowed)
        }
    }

    /// Whether `token` is still the session's (a `reauth` may have replaced it).
    pub fn uses(&self, token: &Token) -> bool {
        self.token == *token
    }

    fn push(&self, msg: ServerMsg) {
        self.ctx.out.push_control(msg);
    }

    fn push_error(&self, code: &str, message: String, req: Option<u32>, track: Option<u32>) {
        self.push(ServerMsg::Error {
            code: code.to_owned(),
            message,
            req,
            track,
        });
    }

    /// Handles one control message after `welcome`.
    pub async fn handle(&mut self, msg: ClientMsg) -> Flow {
        match msg {
            ClientMsg::Hello { .. } => Flow::Kick(
                KickReason::ProtocolError,
                "hello may only be sent once, as the first message.".to_owned(),
            ),
            ClientMsg::Reauth { token } => self.reauth(&token).await,
            ClientMsg::OpenTrack {
                req,
                name,
                mode,
                content_type,
            } => {
                self.open_track(req, name, mode, content_type);
                Flow::Continue
            }
            ClientMsg::CloseTrack { track } => self.close_track(track),
            ClientMsg::Ping { n } => {
                self.push(ServerMsg::Pong { n });
                Flow::Continue
            }
            ClientMsg::Leave => Flow::Leave,
            ClientMsg::Unknown => {
                self.push_error(
                    codes::UNKNOWN_MESSAGE,
                    "Ignored a control message of a type this server does not know.".to_owned(),
                    None,
                    None,
                );
                Flow::Continue
            }
        }
    }

    async fn reauth(&mut self, token: &Token) -> Flow {
        match self.hub.accounts.verify(token.expose()).await {
            Ok(identity) if identity.account.uuid == self.account.uuid => {
                if refresh_membership(&self.hub, &self.ctx, &identity)
                    .await
                    .is_err()
                {
                    return Flow::Kick(
                        KickReason::Unauthorized,
                        "Organization access could not be verified.".into(),
                    );
                }
                self.expires_at = identity.expires_at;
                self.token = token.clone();
                self.push(ServerMsg::Reauthed {
                    token_expires_at: identity.expires_at,
                });
                tracing::debug!(session = %self.ctx.id, "reauthed");
                Flow::Rearmed
            }
            Ok(identity) => {
                self.push_error(
                    codes::REAUTH_WRONG_ACCOUNT,
                    format!(
                        "The new token is for {}, but this session belongs to {}; the old token stays in force.",
                        identity.account, self.account
                    ),
                    None,
                    None,
                );
                Flow::Continue
            }
            Err(e) => {
                self.push_error(
                    codes::INVALID_TOKEN,
                    format!("{e} The old token stays in force."),
                    None,
                    None,
                );
                Flow::Continue
            }
        }
    }

    /// `close_track`. Over QUIC the track's frames may still be on their way on its uni
    /// streams, so the track is only marked closing here (its place in the session's track
    /// count is free at once) and the transport closes it once they are read
    /// ([`Flow::CloseTrack`], [`Session::finish_close`]). A WebSocket keeps everything in
    /// order, so the track closes right away.
    fn close_track(&mut self, track: u32) -> Flow {
        let (id, room) = (self.ctx.id, &self.ctx.room);
        let flow = if self.via == Via::Quic {
            room.begin_close(id, track)
                .map(|fresh| fresh.then_some(Flow::CloseTrack(track)))
        } else {
            room.close_track(id, track).map(|()| None)
        };
        match flow {
            Ok(flow) => {
                self.ctx.closed_by_me(track);
                flow.unwrap_or(Flow::Continue)
            }
            Err(refusal) => {
                self.push_error(refusal.code, refusal.message, None, Some(track));
                Flow::Continue
            }
        }
    }

    /// Closes a track [`Flow::CloseTrack`] asked for, now that its streams are read (or the
    /// wait for them ran out). A no-op when the track is gone already.
    pub fn finish_close(&self, track: u32) {
        self.ctx.room.finish_close(self.ctx.id, track);
    }

    fn open_track(&self, req: u32, name: String, mode: Mode, content_type: Option<String>) {
        let valid = validate_track_name(&name).and_then(|()| {
            content_type
                .as_deref()
                .map_or(Ok(()), validate_content_type)
        });
        if let Err(e) = valid {
            self.push_error(e.code(), e.to_string(), Some(req), None);
            return;
        }
        let max = self.hub.config.max_tracks_per_session;
        if let Err(refusal) =
            self.ctx
                .room
                .open_track(self.ctx.id, req, name, mode, content_type, max)
        {
            self.push_error(refusal.code, refusal.message, Some(req), None);
        }
    }

    /// Leaves the room (idempotent): the others get `member_left` with `reason`.
    pub fn end(&mut self, reason: MemberLeftReason) {
        if self.ended {
            return;
        }
        self.ended = true;
        self.ctx.room.leave(self.ctx.id, reason);
        tracing::info!(
            session = %self.ctx.id,
            room = %self.ctx.room.id(),
            account = %self.account,
            via = %self.via,
            %reason,
            dropped_lossy = self.ctx.out.dropped(),
            "session ended"
        );
    }

    /// The member-left reason matching how the outbox was closed.
    pub fn left_reason(out: &Outbox) -> MemberLeftReason {
        match out.close_reason() {
            Some(Close::Kick(..) | Close::Shutdown | Close::Lost) => MemberLeftReason::Kicked,
            Some(Close::Leave) => MemberLeftReason::Left,
            Some(Close::Disconnected) | None => MemberLeftReason::Disconnected,
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.end(MemberLeftReason::Disconnected);
    }
}

/// Looks up the account's current membership in the room's organization, if it has one.
async fn refresh_membership(
    hub: &Hub,
    ctx: &SessionCtx,
    identity: &Identity,
) -> Result<(), Failure> {
    let Some(policy) = ctx.room.with_config(|c| c.organization.clone()) else {
        return Ok(());
    };
    let membership = hub
        .organizations
        .membership(identity, Some(&policy))
        .await?;
    ctx.room.refresh_membership(ctx.id, membership);
    Ok(())
}

/// `exp` + grace as a tokio deadline (capped at a year, so no overflow).
fn deadline(expires_at: OffsetDateTime, grace: Duration) -> tokio::time::Instant {
    let left = Duration::try_from(expires_at - OffsetDateTime::now_utc()).unwrap_or_default();
    let left = left.min(Duration::from_secs(365 * 24 * 3600));
    tokio::time::Instant::now() + left + grace
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadline_handles_past_and_far_future() {
        let now = tokio::time::Instant::now();
        let past = deadline(
            OffsetDateTime::now_utc() - time::Duration::hours(1),
            Duration::from_secs(30),
        );
        assert!(past <= now + Duration::from_secs(31));
        let far = deadline(
            OffsetDateTime::now_utc() + time::Duration::days(10_000),
            Duration::ZERO,
        );
        assert!(far > now + Duration::from_secs(364 * 24 * 3600));
    }
}
