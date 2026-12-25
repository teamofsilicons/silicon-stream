//! Live sessions over QUIC: [`Session`] (events) and [`SessionHandle`] (control from any
//! task).

use std::collections::{HashMap, VecDeque};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::ops::Deref;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use bytes::Bytes;
use silicon_stream_proto::{
    AccountRef, ApiError, ClientMsg, KickReason, Limits, MAX_FRAME_BYTES_CEILING, Member, Mode,
    QUIC_CLOSE_KICKED, QUIC_CLOSE_NORMAL, Room, ServerMsg, Token, TrackInfo, Welcome, codes,
    encode_control, read_control, validate_content_type, validate_track_name, write_control,
};
use time::OffsetDateTime;
use tokio::sync::{Notify, Semaphore, mpsc, oneshot, watch};
use tracing::debug;
use uuid::Uuid;

use crate::error::{Error, Result};
use crate::event::{CloseReason, Event, EventRx};
use crate::tasks;
use crate::track::{OwnTrack, Track};

/// Default [`JoinOptions::frame_buffer`].
pub const DEFAULT_FRAME_BUFFER: usize = 256;

/// How long frames that arrive before their `track_opened` are held, and how long a closed
/// track of another session is remembered for the frames that arrive after its
/// `track_closed`.
pub(crate) const TRACK_WAIT: Duration = Duration::from_secs(5);
/// Closed tracks of others always remembered (the most recent ones, whatever their age).
const RECENTLY_CLOSED: usize = 256;
/// Most closed tracks remembered: those closed within [`TRACK_WAIT`], when a burst closes
/// more than [`RECENTLY_CLOSED`] at once.
const RECENTLY_CLOSED_MAX: usize = 4096;
/// How long `leave` / `Track::close` wait for reliable data to be acknowledged.
pub(crate) const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
/// How long `leave` waits for the server to close the connection.
const LEAVE_TIMEOUT: Duration = Duration::from_secs(3);
/// How long the client waits for the close that follows the end of the control stream.
pub(crate) const CLOSE_WAIT: Duration = Duration::from_secs(2);
/// Big lossy frames (one uni stream each) in flight per session; more are dropped.
pub(crate) const MAX_LOSSY_STREAMS: usize = 8;
/// Queued control messages per session (writes are cheap; this only bounds bursts).
const CONTROL_QUEUE: usize = 64;
/// Most tracks, and most members, of others that a session keeps. Far above any real room:
/// a server that announces more is broken, and what it announces must not grow without end.
const MAX_ANNOUNCED: usize = 1 << 20;

/// Options for [`StreamClient::join`](crate::StreamClient::join).
///
/// ```
/// let opts = silicon_stream::JoinOptions { receive: false, ..Default::default() };
/// assert_eq!(opts.frame_buffer, silicon_stream::DEFAULT_FRAME_BUFFER);
/// ```
#[derive(Debug, Clone)]
pub struct JoinOptions {
    /// Receive frames (default `true`). A send-only session (`false`) gets no frames, only
    /// control events, and costs the server less. Its events still have to be read: an app
    /// that leaves 4096 of them unread is closed ([`Session`] shows how to discard them).
    pub receive: bool,
    /// Free-form name/version sent in `hello` for the server's logs (default: the client's
    /// user agent, `silicon-stream/<version>`).
    pub client_name: Option<String>,
    /// How many received frames may wait for [`Session::next_event`] (default
    /// [`DEFAULT_FRAME_BUFFER`]). When it is full, lossy frames are dropped (counted in
    /// [`SessionStats::dropped_incoming`]) and reliable frames wait, which slows the server's
    /// sends to this session, replies included (a session that falls far behind is kicked
    /// `too_slow`). `0` counts as `1`.
    ///
    /// What a session that reads slowly holds, at most: this many frames in the buffer, plus
    /// one frame per reliable track of another session (each such track has its own reader,
    /// which holds the frame it is waiting to put in the buffer; a room has at most 512
    /// reliable tracks), each up to `max_frame_bytes`; plus 8 MiB of received stream data not
    /// read yet (the connection's QUIC receive window, shared by all its streams) and about
    /// 1.3 MB of datagrams (quinn's buffer and up to 64 that arrived before their
    /// `track_opened`). With the defaults and 1 MiB frames, that is 256 MiB plus 1 MiB per
    /// busy reliable track of others plus 9 MiB: lower `frame_buffer` when frames are big.
    pub frame_buffer: usize,
}

impl Default for JoinOptions {
    fn default() -> Self {
        Self {
            receive: true,
            client_name: None,
            frame_buffer: DEFAULT_FRAME_BUFFER,
        }
    }
}

/// Counters of a session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SessionStats {
    /// Received frames dropped by this client: lossy frames that found the frame buffer
    /// full, frames for unknown tracks, frames above `max_frame_bytes`, broken frames.
    pub dropped_incoming: u64,
    /// Lossy frames this client dropped instead of sending, because too many big lossy
    /// frames were still in flight (the uplink is congested).
    pub dropped_outgoing: u64,
}

/// A live session in a room. Get one from [`StreamClient::join`](crate::StreamClient::join).
///
/// Read what happens with [`next_event`](Self::next_event) and keep reading, also in a
/// send-only session: received frames wait in a bounded buffer, and at most 4096 other
/// events wait unread (one more closes the session with [`CloseReason::Lost`]). Replies
/// (`ping`, `reauth`, `open_track`) never wait for events to be read. They can only wait
/// behind reliable frames: the server sends both in one order, so while this session's frame
/// buffer is full and the server is held back by flow control, a reply waits too (see
/// [`JoinOptions::frame_buffer`]). Everything else is on
/// [`SessionHandle`], which `Session` dereferences to; [`handle`](Self::handle) gives a
/// clonable one for other tasks.
///
/// Dropping the `Session` closes the connection (handles and tracks then fail with the
/// close reason). Call [`leave`](SessionHandle::leave) for a graceful close that first
/// delivers what was sent on reliable tracks.
///
/// An app that does not care about events (a send-only telemetry pusher, say) can hand the
/// `Session` to a task that discards them and work with a handle. The session then lasts
/// until [`leave`](SessionHandle::leave) or the server ends it, and the task ends with it:
///
/// ```no_run
/// # async fn demo(client: silicon_stream::StreamClient, room: silicon_stream::Uuid) -> silicon_stream::Result<()> {
/// use silicon_stream::{JoinOptions, Mode};
///
/// let mut session = client.join(room, JoinOptions { receive: false, ..Default::default() }).await?;
/// let handle = session.handle();
/// let drain = tokio::spawn(async move { while session.next_event().await.is_some() {} });
///
/// let metrics = handle.open_track("metrics", Mode::Lossy, "application/json").await?;
/// metrics.send(r#"{"cpu":0.4}"#).await?;
/// handle.leave().await?;
/// let _ = drain.await;
/// # Ok(()) }
/// ```
pub struct Session {
    handle: SessionHandle,
    events: EventRx,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("id", &self.handle.id())
            .field("room", &self.handle.room().id)
            .field("you", &self.handle.you().id)
            .finish_non_exhaustive()
    }
}

impl Session {
    /// The next event: frames from others, tracks opening and closing, members joining and
    /// leaving, access changes, server errors, and finally [`Event::Closed`]. Returns `None`
    /// after `Closed`. Events come out in the order they arrived; a track's last frames can
    /// arrive after its [`Event::TrackClosed`] (see there).
    ///
    /// Cancel-safe: it can be used in `tokio::select!` without losing events.
    pub async fn next_event(&mut self) -> Option<Event> {
        self.events.recv().await
    }

    /// A handle for controlling this session from other tasks (cheap to clone).
    pub fn handle(&self) -> SessionHandle {
        self.handle.clone()
    }
}

impl Deref for Session {
    type Target = SessionHandle;

    fn deref(&self) -> &SessionHandle {
        &self.handle
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let shared = &self.handle.shared;
        if !shared.is_ended() {
            shared.close_locally(CloseReason::Left);
        }
    }
}

/// Controls a [`Session`] from any task: open tracks, reauth, ping, leave, and read the
/// session's state. `Clone + Send + Sync`; clones share one session.
#[derive(Clone)]
pub struct SessionHandle {
    pub(crate) shared: Arc<Shared>,
}

impl std::fmt::Debug for SessionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionHandle")
            .field("id", &self.id())
            .field("room", &self.room().id)
            .finish_non_exhaustive()
    }
}

impl SessionHandle {
    /// This session's id (as others see it in [`Member::session`] and
    /// [`TrackInfo::session`]).
    pub fn id(&self) -> Uuid {
        self.shared.id
    }

    /// The signed-in account.
    pub fn you(&self) -> &AccountRef {
        &self.shared.you
    }

    /// The room as it was at `welcome` (live counts then; rules may have changed since).
    pub fn room(&self) -> &Room {
        &self.shared.room
    }

    /// Whether this session receives frames (`JoinOptions::receive`).
    pub fn receive(&self) -> bool {
        self.shared.receive
    }

    /// This session's limits from `welcome`: `max_frame_bytes` (enforced on send and
    /// receive) and `max_tracks_per_session`.
    pub fn limits(&self) -> Limits {
        self.shared.limits
    }

    /// Whether this session may send now (follows [`Event::AccessChanged`]).
    pub fn can_send(&self) -> bool {
        self.shared.state().can_send
    }

    /// When the session's token expires: `reauth` with a fresh token before then (the
    /// server allows 30 s of grace, then kicks `token_expired`).
    pub fn token_expires_at(&self) -> OffsetDateTime {
        self.shared.state().token_expires_at
    }

    /// The open tracks of other sessions, sorted by id.
    ///
    /// This and [`members`](Self::members) are the latest state the server has sent: they
    /// start from `welcome` and may be ahead of the events read so far.
    pub fn tracks(&self) -> Vec<Arc<TrackInfo>> {
        let mut tracks: Vec<_> = self.shared.state().tracks.values().cloned().collect();
        tracks.sort_by_key(|t| t.id);
        tracks
    }

    /// Another session's open track by id.
    pub fn track(&self, id: u32) -> Option<Arc<TrackInfo>> {
        self.shared.track(id)
    }

    /// The other sessions in the room.
    pub fn members(&self) -> Vec<Member> {
        self.shared.state().members.values().cloned().collect()
    }

    /// Counters of dropped frames.
    pub fn stats(&self) -> SessionStats {
        SessionStats {
            dropped_incoming: self.shared.dropped_in.load(Ordering::Relaxed),
            dropped_outgoing: self.shared.dropped_out.load(Ordering::Relaxed),
        }
    }

    /// The current QUIC round-trip estimate.
    pub fn rtt(&self) -> Duration {
        self.shared.conn.rtt()
    }

    /// Opens a track for sending and waits for the server's `track_opened`.
    ///
    /// `name` is 1–64 characters of `A-Z a-z 0-9 . _ -`; `content_type` (optional, e.g.
    /// `"audio/opus"` or `None`) is 1–127 printable ASCII characters. Both are checked
    /// before sending. The server may refuse with [`Error::Api`]: `send_not_allowed`,
    /// `too_many_tracks`.
    pub async fn open_track<'a>(
        &self,
        name: &str,
        mode: Mode,
        content_type: impl Into<Option<&'a str>>,
    ) -> Result<Track> {
        validate_track_name(name)?;
        let content_type = content_type.into();
        if let Some(ct) = content_type {
            validate_content_type(ct)?;
        }
        let shared = &self.shared;
        let req = shared.next_req.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        shared.register(|st| {
            st.pending_open.insert(req, tx);
        })?;
        let msg = ClientMsg::OpenTrack {
            req,
            name: name.to_owned(),
            mode,
            content_type: content_type.map(str::to_owned),
        };
        if let Err(e) = shared.send_control(&msg).await {
            shared.state().pending_open.remove(&req);
            return Err(e);
        }
        let own = shared
            .wait_reply(rx, "open_track", |st| {
                st.pending_open.remove(&req);
            })
            .await?;
        Ok(Track::new(shared.clone(), own))
    }

    /// Sends `reauth` with a fresh access token of the same account and waits for
    /// `reauthed`; returns the new expiry. On [`Error::Api`] (`invalid_token`,
    /// `reauth_wrong_account`) the old token stays in force. Calls are serialized.
    pub async fn reauth(&self, token: impl Into<String>) -> Result<OffsetDateTime> {
        let shared = &self.shared;
        let _one_at_a_time = shared.reauth_lock.lock().await;
        let (tx, rx) = oneshot::channel();
        shared.register(|st| st.pending_reauth = Some(tx))?;
        let msg = ClientMsg::Reauth {
            token: Token::new(token),
        };
        if let Err(e) = shared.send_control(&msg).await {
            shared.state().pending_reauth = None;
            return Err(e);
        }
        shared
            .wait_reply(rx, "reauth", |st| st.pending_reauth = None)
            .await
    }

    /// Sends `ping` and waits for `pong`; returns the round-trip time.
    pub async fn ping(&self) -> Result<Duration> {
        let shared = &self.shared;
        let n = shared.next_ping.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        shared.register(|st| {
            st.pending_ping.insert(n, tx);
        })?;
        let start = Instant::now();
        if let Err(e) = shared.send_control(&ClientMsg::Ping { n }).await {
            shared.state().pending_ping.remove(&n);
            return Err(e);
        }
        shared
            .wait_reply(rx, "ping", |st| {
                st.pending_ping.remove(&n);
            })
            .await?;
        Ok(start.elapsed())
    }

    /// Leaves gracefully: waits (up to a few seconds) until what was sent on reliable tracks
    /// is acknowledged, sends `leave`, and waits for the server to close the connection.
    /// Others see `member_left` (`left`). Does nothing if the session has already ended.
    /// A timeout error means the session has left but its last reliable frames were not
    /// acknowledged in time.
    pub async fn leave(&self) -> Result<()> {
        let shared = &self.shared;
        if shared.is_ended() {
            return Ok(());
        }
        let own: Vec<Arc<OwnTrack>> = shared.state().own.values().cloned().collect();
        let flush = async {
            for track in own {
                track.finish_reliable().await;
            }
        };
        let flushed = tokio::time::timeout(FLUSH_TIMEOUT, flush).await;
        shared.state().local_close.get_or_insert(CloseReason::Left);
        if shared.send_control(&ClientMsg::Leave).await.is_err()
            || tokio::time::timeout(LEAVE_TIMEOUT, self.closed())
                .await
                .is_err()
        {
            shared.close_locally(CloseReason::Left);
            self.closed().await;
        }
        flushed.map_err(|_| unacknowledged())
    }

    /// Whether the session has ended.
    pub fn is_closed(&self) -> bool {
        self.shared.is_ended()
    }

    /// Why the session ended, once it has.
    pub fn close_reason(&self) -> Option<CloseReason> {
        self.shared.closed_tx.borrow().clone()
    }

    /// Waits until the session ends and returns why.
    pub async fn closed(&self) -> CloseReason {
        let mut rx = self.shared.closed_tx.subscribe();
        match rx.wait_for(Option::is_some).await {
            Ok(reason) => reason.clone().unwrap_or(CloseReason::Left),
            Err(_) => CloseReason::Left,
        }
    }
}

/// Mutable session state, behind a std mutex (never held across an await).
pub(crate) struct State {
    pub(crate) can_send: bool,
    pub(crate) token_expires_at: OffsetDateTime,
    /// Other sessions' open tracks.
    pub(crate) tracks: HashMap<u32, Arc<TrackInfo>>,
    /// Other sessions' recently closed tracks.
    recently_closed: ClosedTracks,
    /// Other sessions.
    pub(crate) members: HashMap<Uuid, Member>,
    /// This session's open tracks.
    pub(crate) own: HashMap<u32, Arc<OwnTrack>>,
    pending_open: HashMap<u32, oneshot::Sender<Result<Arc<OwnTrack>>>>,
    pending_reauth: Option<oneshot::Sender<Result<OffsetDateTime>>>,
    pending_ping: HashMap<u64, oneshot::Sender<Result<()>>>,
    /// The `kicked` message, if one arrived.
    kicked: Option<(KickReason, String)>,
    /// Why this side closed, if it did.
    pub(crate) local_close: Option<CloseReason>,
    /// Set once the connection has closed.
    closed: Option<CloseReason>,
}

/// Closed tracks of other sessions, so that frames sent while a track was open still find
/// it when they arrive after its `track_closed`. The control stream and a track's stream
/// are not ordered with each other: a listener that was behind gets `track_opened`, the
/// records and `track_closed` in one burst, and the control reader can apply all of it
/// before the stream's reader looks its track up. Track ids are never reused in a room.
///
/// Keeps the [`RECENTLY_CLOSED`] newest whatever their age, and older ones while they are
/// younger than [`TRACK_WAIT`], at most [`RECENTLY_CLOSED_MAX`] in all.
#[derive(Default)]
struct ClosedTracks {
    by_id: HashMap<u32, Arc<TrackInfo>>,
    /// Close times, oldest first.
    order: VecDeque<(Instant, u32)>,
}

impl ClosedTracks {
    fn get(&self, id: u32) -> Option<&Arc<TrackInfo>> {
        self.by_id.get(&id)
    }

    fn remember(&mut self, info: Arc<TrackInfo>, now: Instant) {
        let id = info.id;
        if self.by_id.insert(id, info).is_none() {
            self.order.push_back((now, id));
        }
        while let Some(&(at, oldest)) = self.order.front() {
            let full = self.order.len() > RECENTLY_CLOSED_MAX;
            let stale = self.order.len() > RECENTLY_CLOSED && now.duration_since(at) >= TRACK_WAIT;
            if !(full || stale) {
                break;
            }
            self.order.pop_front();
            self.by_id.remove(&oldest);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_id.len()
    }
}

/// Everything a session's handles, tracks and background tasks share.
pub(crate) struct Shared {
    pub(crate) conn: quinn::Connection,
    _endpoint: quinn::Endpoint,
    control: mpsc::Sender<Bytes>,
    reauth_lock: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    pub(crate) track_opened: Notify,
    closed_tx: watch::Sender<Option<CloseReason>>,
    next_req: AtomicU32,
    next_ping: AtomicU64,
    pub(crate) dropped_in: AtomicU64,
    pub(crate) dropped_out: AtomicU64,
    pub(crate) lossy_streams: Arc<Semaphore>,
    pub(crate) id: Uuid,
    you: AccountRef,
    room: Room,
    receive: bool,
    pub(crate) limits: Limits,
    reply_timeout: Duration,
}

impl Shared {
    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn track(&self, id: u32) -> Option<Arc<TrackInfo>> {
        self.state().tracks.get(&id).cloned()
    }

    /// The track frames on `id` belong to: an open track of another session, or one that
    /// closed moments ago (its last frames may still be on the way).
    pub(crate) fn frame_track(&self, id: u32) -> Option<Arc<TrackInfo>> {
        let st = self.state();
        st.tracks
            .get(&id)
            .or_else(|| st.recently_closed.get(id))
            .cloned()
    }

    pub(crate) fn drop_in(&self) {
        self.dropped_in.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn is_ended(&self) -> bool {
        self.conn.close_reason().is_some() || self.state().closed.is_some()
    }

    /// Why the session ended, given how the connection closed: a `kicked` message wins,
    /// then this side's own reason, then the close code.
    fn reason_for(st: &State, err: &quinn::ConnectionError) -> CloseReason {
        if let Some((reason, message)) = &st.kicked {
            return CloseReason::Kicked {
                reason: *reason,
                message: message.clone(),
            };
        }
        if let Some(local) = &st.local_close {
            return local.clone();
        }
        close_reason_of(err)
    }

    /// The error for a call on an ended session, if it has ended.
    pub(crate) fn ended_error(&self) -> Option<Error> {
        let st = self.state();
        if let Some(closed) = &st.closed {
            return Some(closed.to_error());
        }
        let err = self.conn.close_reason()?;
        Some(Self::reason_for(&st, &err).to_error())
    }

    fn closed_error(&self) -> Error {
        self.ended_error()
            .unwrap_or_else(|| Error::closed("the session has ended"))
    }

    /// Closes the connection from this side (code 0), remembering why.
    pub(crate) fn close_locally(&self, reason: CloseReason) {
        self.close_with(&mut self.state(), reason);
    }

    /// [`close_locally`](Self::close_locally) for a caller that holds the state.
    fn close_with(&self, st: &mut State, reason: CloseReason) {
        let text = match &reason {
            CloseReason::Left => String::new(),
            other => other.to_string(),
        };
        st.local_close.get_or_insert(reason);
        let text: String = text.chars().take(100).collect();
        self.conn.close(QUIC_CLOSE_NORMAL.into(), text.as_bytes());
    }

    /// Ends a session whose server announced more than [`MAX_ANNOUNCED`] of something.
    fn overrun(&self, st: &mut State, what: &str) -> Option<Event> {
        let message = format!("the server announced more than {MAX_ANNOUNCED} {what}");
        self.close_with(st, CloseReason::Lost { message });
        None
    }

    /// Records the end of the session as soon as the connection has closed: fails every
    /// pending call, closes every own track, wakes waiters.
    pub(crate) fn mark_closed(&self, err: &quinn::ConnectionError) {
        let reason = {
            let mut st = self.state();
            let reason = Self::reason_for(&st, err);
            st.closed = Some(reason.clone());
            st.pending_open.clear();
            st.pending_reauth = None;
            st.pending_ping.clear();
            for own in st.own.values() {
                own.mark_closed(None);
            }
            st.own.clear();
            reason
        };
        self.closed_tx.send_replace(Some(reason));
        self.track_opened.notify_waiters();
    }

    /// The final close reason, once the readers are done. quinn still delivers stream data
    /// that arrived before the close, so a `kicked` message may have been read after
    /// [`mark_closed`](Self::mark_closed); its message then completes the reason.
    pub(crate) fn settle_close(&self, err: &quinn::ConnectionError) -> CloseReason {
        let reason = {
            let mut st = self.state();
            let reason = Self::reason_for(&st, err);
            st.closed = Some(reason.clone());
            reason
        };
        debug!(session = %self.id, %reason, "session ended");
        self.closed_tx.send_replace(Some(reason.clone()));
        reason
    }

    /// Runs `f` on the state unless the session has ended.
    fn register(&self, f: impl FnOnce(&mut State)) -> Result<()> {
        if let Some(e) = self.ended_error() {
            return Err(e);
        }
        f(&mut self.state());
        Ok(())
    }

    /// Waits for a reply, removing the pending entry (with `cancel`) on timeout.
    async fn wait_reply<T>(
        &self,
        rx: oneshot::Receiver<Result<T>>,
        what: &'static str,
        cancel: impl FnOnce(&mut State),
    ) -> Result<T> {
        match tokio::time::timeout(self.reply_timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(self.closed_error()),
            Err(_) => {
                cancel(&mut self.state());
                Err(Error::Timeout {
                    what,
                    after: self.reply_timeout,
                })
            }
        }
    }

    /// Queues a control message for the writer task. Cancel-safe: a message is queued
    /// whole or not at all.
    pub(crate) async fn send_control(&self, msg: &ClientMsg) -> Result<()> {
        if let Some(e) = self.ended_error() {
            return Err(e);
        }
        let frame = encode_control(msg)?;
        // The queue only stays full when the server stopped reading the control stream.
        tokio::time::timeout(self.reply_timeout, self.control.send(frame))
            .await
            .map_err(|_| Error::Timeout {
                what: "the control stream",
                after: self.reply_timeout,
            })?
            .map_err(|_| self.closed_error())
    }

    /// Waits (up to `max`) for another session's track to be known; frames may arrive
    /// shortly before their `track_opened` (the control stream is always read without
    /// waiting for the app, so only the network can hold it up) or just after its
    /// `track_closed`.
    pub(crate) async fn wait_for_track(&self, id: u32, max: Duration) -> Option<Arc<TrackInfo>> {
        let deadline = tokio::time::Instant::now() + max;
        loop {
            let notified = self.track_opened.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(track) = self.frame_track(id) {
                return Some(track);
            }
            if self.is_ended() {
                return None;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.frame_track(id);
            }
        }
    }

    /// Applies a server message to the state and resolves waiting calls. An event to deliver
    /// goes to `deliver` while the state is still locked: frame readers look tracks up under
    /// that lock, so a frame of a track announced just now always gets a later arrival
    /// number than its `TrackOpened`.
    pub(crate) fn handle(self: &Arc<Self>, msg: ServerMsg, deliver: impl FnOnce(Event)) {
        let mut st = self.state();
        if let Some(event) = self.apply(&mut st, msg) {
            deliver(event);
        }
    }

    fn apply(self: &Arc<Self>, st: &mut State, msg: ServerMsg) -> Option<Event> {
        match msg {
            ServerMsg::TrackOpened {
                track,
                req: Some(req),
            } => {
                // The reply to this session's open_track.
                let id = track.id;
                let own = Arc::new(OwnTrack::new(Arc::new(track)));
                st.own.insert(id, own.clone());
                let claimed = st
                    .pending_open
                    .remove(&req)
                    .is_some_and(|waiter| waiter.send(Ok(own)).is_ok());
                if !claimed {
                    // Nobody waits for it any more (open_track timed out or was
                    // cancelled): close it so it does not hold a track slot.
                    st.own.remove(&id);
                    let shared = self.clone();
                    tokio::spawn(async move {
                        let _ = shared
                            .send_control(&ClientMsg::CloseTrack { track: id })
                            .await;
                    });
                }
                None
            }
            ServerMsg::TrackOpened { track, req: None } => {
                if track.session == self.id {
                    // This session's own track, announced to everyone; nothing to do.
                    return None;
                }
                if st.tracks.len() >= MAX_ANNOUNCED {
                    return self.overrun(st, "tracks");
                }
                let info = Arc::new(track);
                st.tracks.insert(info.id, info.clone());
                self.track_opened.notify_waiters();
                Some(Event::TrackOpened(info))
            }
            ServerMsg::TrackClosed { track, reason } => {
                if let Some(own) = st.own.remove(&track) {
                    own.mark_closed(Some(reason));
                    return Some(Event::TrackClosed {
                        track,
                        info: Some(own.info.clone()),
                        reason,
                        own: true,
                    });
                }
                let info = st.tracks.remove(&track);
                if let Some(info) = &info {
                    st.recently_closed.remember(info.clone(), Instant::now());
                }
                Some(Event::TrackClosed {
                    track,
                    info,
                    reason,
                    own: false,
                })
            }
            ServerMsg::MemberJoined { member } => {
                if st.members.len() >= MAX_ANNOUNCED {
                    return self.overrun(st, "members");
                }
                st.members.insert(member.session, member.clone());
                Some(Event::MemberJoined(member))
            }
            ServerMsg::MemberLeft { session, reason } => Some(Event::MemberLeft {
                session,
                member: st.members.remove(&session),
                reason,
            }),
            ServerMsg::AccessChanged { can_send } => {
                st.can_send = can_send;
                Some(Event::AccessChanged { can_send })
            }
            ServerMsg::Reauthed { token_expires_at } => {
                st.token_expires_at = token_expires_at;
                if let Some(waiter) = st.pending_reauth.take() {
                    let _ = waiter.send(Ok(token_expires_at));
                }
                None
            }
            ServerMsg::Pong { n } => {
                if let Some(waiter) = st.pending_ping.remove(&n) {
                    let _ = waiter.send(Ok(()));
                }
                None
            }
            ServerMsg::Error {
                code,
                message,
                req,
                track,
            } => {
                if let Some(waiter) = req.and_then(|req| st.pending_open.remove(&req)) {
                    let _ = waiter.send(Err(api_error(code, message)));
                    return None;
                }
                let reauth_failure = req.is_none()
                    && track.is_none()
                    && matches!(
                        code.as_str(),
                        codes::INVALID_TOKEN | codes::REAUTH_WRONG_ACCOUNT
                    );
                if reauth_failure && let Some(waiter) = st.pending_reauth.take() {
                    let _ = waiter.send(Err(api_error(code, message)));
                    return None;
                }
                Some(Event::Error {
                    code,
                    message,
                    track,
                })
            }
            ServerMsg::Kicked { reason, message } => {
                st.kicked = Some((reason, message.clone()));
                Some(Event::Kicked { reason, message })
            }
            ServerMsg::Welcome(_) | ServerMsg::Unknown => None,
        }
    }
}

fn api_error(code: String, message: String) -> Error {
    Error::Api {
        status: None,
        error: ApiError::new(code, message),
    }
}

/// Why a connection closed, from quinn's error alone (close codes: `0` normal, `1` kicked
/// with the reason as the close reason bytes).
pub(crate) fn close_reason_of(err: &quinn::ConnectionError) -> CloseReason {
    use quinn::ConnectionError as C;
    match err {
        C::ApplicationClosed(close) => {
            let code = close.error_code.into_inner();
            let text = String::from_utf8_lossy(&close.reason).into_owned();
            if code == u64::from(QUIC_CLOSE_KICKED) {
                CloseReason::Kicked {
                    reason: KickReason::from_wire(&text),
                    message: String::new(),
                }
            } else if code == u64::from(QUIC_CLOSE_NORMAL) && text == codes::SERVER_SHUTDOWN {
                // Not this side's doing: the caller should connect again.
                CloseReason::Lost {
                    message:
                        "the server is shutting down (server_shutdown); connect again in a moment"
                            .into(),
                }
            } else if code == u64::from(QUIC_CLOSE_NORMAL) {
                CloseReason::Left
            } else if text.is_empty() {
                CloseReason::Lost {
                    message: format!("the server closed the connection with code {code}"),
                }
            } else {
                CloseReason::Lost {
                    message: format!("the server closed the connection with code {code}: {text}"),
                }
            }
        }
        C::LocallyClosed => CloseReason::Left,
        C::TimedOut => CloseReason::Lost {
            message: "the connection timed out (nothing from the server for 30 s)".into(),
        },
        other => CloseReason::Lost {
            message: other.to_string(),
        },
    }
}

/// What [`connect`] needs from the client.
pub(crate) struct ConnectParams {
    pub(crate) config: quinn::ClientConfig,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) addr: Option<SocketAddr>,
    pub(crate) token: String,
    pub(crate) room: Uuid,
    pub(crate) client_name: String,
    pub(crate) options: JoinOptions,
    pub(crate) connect_timeout: Duration,
    pub(crate) reply_timeout: Duration,
}

/// Connects, says `hello`, waits for `welcome` and starts the session's tasks.
pub(crate) async fn connect(p: ConnectParams) -> Result<Session> {
    let (endpoint, conn) = dial(&p).await?;
    match handshake(&conn, &p).await {
        Ok((send, recv, welcome)) => Ok(start(endpoint, conn, send, recv, *welcome, &p)),
        Err(e) => {
            conn.close(QUIC_CLOSE_NORMAL.into(), b"");
            Err(e)
        }
    }
}

async fn dial(p: &ConnectParams) -> Result<(quinn::Endpoint, quinn::Connection)> {
    let addrs = match p.addr {
        Some(addr) => vec![addr],
        None => resolve(&p.host, p.port).await?,
    };
    let mut first = None;
    for addr in addrs {
        match dial_one(p, addr).await {
            Ok(connected) => return Ok(connected),
            // The server answered and refused (TLS, ALPN…): other addresses won't differ.
            Err(Dial::Refused(e)) => return Err(e),
            // Nothing answered there: try the next address, report the first failure.
            Err(Dial::NoAnswer(e)) => {
                debug!(%addr, error = %e, "no QUIC answer, trying the next address");
                first.get_or_insert(e);
            }
        }
    }
    Err(first.unwrap_or_else(|| Error::protocol("no QUIC address to connect to")))
}

/// A failed connection attempt.
enum Dial {
    /// The peer answered and refused; final.
    Refused(Error),
    /// Nothing answered (timeout, unreachable); another address may work.
    NoAnswer(Error),
}

/// Resolves the QUIC host, IPv4 first (the server binds `0.0.0.0` by default).
async fn resolve(host: &str, port: u16) -> Result<Vec<SocketAddr>> {
    let mut addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|e| Error::transport(&format!("cannot resolve the QUIC host {host}"), e))?
        .collect();
    addrs.sort_by_key(SocketAddr::is_ipv6);
    addrs.dedup();
    if addrs.is_empty() {
        return Err(Error::Transport {
            message: format!("the QUIC host {host} has no addresses"),
            source: None,
        });
    }
    Ok(addrs)
}

async fn dial_one(
    p: &ConnectParams,
    addr: SocketAddr,
) -> std::result::Result<(quinn::Endpoint, quinn::Connection), Dial> {
    let bind: SocketAddr = if addr.is_ipv6() {
        (Ipv6Addr::UNSPECIFIED, 0).into()
    } else {
        (Ipv4Addr::UNSPECIFIED, 0).into()
    };
    let endpoint = quinn::Endpoint::client(bind)
        .map_err(|e| Dial::NoAnswer(Error::transport("cannot open a UDP socket for QUIC", e)))?;
    let connecting = endpoint
        .connect_with(p.config.clone(), addr, &p.host)
        .map_err(|e| match e {
            quinn::ConnectError::InvalidServerName(name) => Dial::Refused(Error::invalid(
                "invalid_server_name",
                format!("{name:?} cannot be used as a TLS server name"),
            )),
            other => Dial::NoAnswer(Error::transport(
                &format!("cannot connect to {} ({addr})", p.host),
                other,
            )),
        })?;
    match tokio::time::timeout(p.connect_timeout, connecting).await {
        Ok(Ok(conn)) => Ok((endpoint, conn)),
        Ok(Err(quinn::ConnectionError::ConnectionClosed(close)))
            if close.error_code == quinn::TransportErrorCode::CONNECTION_REFUSED =>
        {
            Err(Dial::Refused(Error::Transport {
                message: format!(
                    "{}:{} refused the QUIC connection: the server has the most connections it allows (server_busy); try again in a moment",
                    p.host, p.port
                ),
                source: None,
            }))
        }
        Ok(Err(e)) => {
            let no_answer = matches!(
                e,
                quinn::ConnectionError::TimedOut | quinn::ConnectionError::Reset
            );
            let e = Error::transport(
                &format!("cannot connect to {}:{} ({addr}) over QUIC", p.host, p.port),
                e,
            );
            Err(if no_answer {
                Dial::NoAnswer(e)
            } else {
                Dial::Refused(e)
            })
        }
        Err(_) => Err(Dial::NoAnswer(Error::Timeout {
            what: "QUIC handshake",
            after: p.connect_timeout,
        })),
    }
}

/// Opens the control stream, sends `hello` and waits for `welcome`, all within
/// `reply_timeout`: a server that grants no stream or no credit must not hang `join`.
async fn handshake(
    conn: &quinn::Connection,
    p: &ConnectParams,
) -> Result<(quinn::SendStream, quinn::RecvStream, Box<Welcome>)> {
    match tokio::time::timeout(p.reply_timeout, greet(conn, p)).await {
        Ok(result) => result,
        Err(_) => Err(Error::Timeout {
            what: "welcome",
            after: p.reply_timeout,
        }),
    }
}

async fn greet(
    conn: &quinn::Connection,
    p: &ConnectParams,
) -> Result<(quinn::SendStream, quinn::RecvStream, Box<Welcome>)> {
    let (mut send, mut recv) = conn
        .open_bi()
        .await
        .map_err(|e| Error::transport("cannot open the control stream", e))?;
    let hello = ClientMsg::Hello {
        token: Token::new(p.token.clone()),
        room: p.room,
        receive: p.options.receive,
        client: Some(p.client_name.clone()),
    };
    if let Err(e) = write_control(&mut send, &hello).await {
        return Err(ended_early(conn, Error::from(e)).await);
    }
    loop {
        match read_control::<ServerMsg, _>(&mut recv).await {
            Ok(Some(ServerMsg::Welcome(welcome))) => return Ok((send, recv, welcome)),
            Ok(Some(ServerMsg::Kicked { reason, message })) => {
                return Err(Error::Kicked { reason, message });
            }
            Ok(Some(ServerMsg::Error { code, message, .. })) => {
                return Err(api_error(code, message));
            }
            Ok(Some(other)) => debug!(t = other.tag(), "ignoring a message before welcome"),
            Ok(None) => {
                let e = Error::protocol("the server ended the control stream before welcome");
                return Err(ended_early(conn, e).await);
            }
            Err(e) => return Err(ended_early(conn, Error::from(e)).await),
        }
    }
}

/// The error of a `close` or `leave` whose flush ran out of time: the frames may still
/// arrive, but nothing says they did.
pub(crate) fn unacknowledged() -> Error {
    Error::Timeout {
        what: "the last reliable frames",
        after: FLUSH_TIMEOUT,
    }
}

/// The error for a control stream that broke before `welcome`: the close code (kicked with
/// a reason, say) when the connection closes promptly, else `fallback`.
async fn ended_early(conn: &quinn::Connection, fallback: Error) -> Error {
    let err = match conn.close_reason() {
        Some(err) => err,
        None => match tokio::time::timeout(CLOSE_WAIT, conn.closed()).await {
            Ok(err) => err,
            Err(_) => return fallback,
        },
    };
    match close_reason_of(&err) {
        CloseReason::Left => Error::protocol(format!(
            "the server closed the connection before welcome ({fallback})"
        )),
        other => other.to_error(),
    }
}

fn start(
    endpoint: quinn::Endpoint,
    conn: quinn::Connection,
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    welcome: Welcome,
    p: &ConnectParams,
) -> Session {
    let (events_tx, events_rx) = crate::event::lanes(p.options.frame_buffer);
    let (control_tx, control_rx) = mpsc::channel(CONTROL_QUEUE);
    let Welcome {
        session,
        you,
        room,
        can_send,
        receive,
        tracks,
        members,
        limits,
        token_expires_at,
    } = welcome;
    debug!(%session, room = %room.id, you = %you, "joined");
    // The server's word bounds every buffer a frame is read into: never beyond the ceiling.
    let limits = Limits {
        max_frame_bytes: limits.max_frame_bytes.min(MAX_FRAME_BYTES_CEILING),
        ..limits
    };
    let state = State {
        can_send,
        token_expires_at,
        tracks: tracks.into_iter().map(|t| (t.id, Arc::new(t))).collect(),
        recently_closed: ClosedTracks::default(),
        members: members.into_iter().map(|m| (m.session, m)).collect(),
        own: HashMap::new(),
        pending_open: HashMap::new(),
        pending_reauth: None,
        pending_ping: HashMap::new(),
        kicked: None,
        local_close: None,
        closed: None,
    };
    let shared = Arc::new(Shared {
        conn: conn.clone(),
        _endpoint: endpoint,
        control: control_tx,
        reauth_lock: tokio::sync::Mutex::new(()),
        state: Mutex::new(state),
        track_opened: Notify::new(),
        closed_tx: watch::Sender::new(None),
        next_req: AtomicU32::new(1),
        next_ping: AtomicU64::new(1),
        dropped_in: AtomicU64::new(0),
        dropped_out: AtomicU64::new(0),
        lossy_streams: Arc::new(Semaphore::new(MAX_LOSSY_STREAMS)),
        id: session,
        you,
        room,
        receive,
        limits,
        reply_timeout: p.reply_timeout,
    });
    tokio::spawn(tasks::control_writer(conn, send, control_rx));
    let readers = [
        tokio::spawn(tasks::control_reader(
            shared.clone(),
            recv,
            events_tx.clone(),
        )),
        tokio::spawn(tasks::datagram_reader(shared.clone(), events_tx.clone())),
        tokio::spawn(tasks::uni_acceptor(shared.clone(), events_tx.clone())),
    ];
    tokio::spawn(tasks::closer(shared.clone(), readers, events_tx));
    Session {
        handle: SessionHandle { shared },
        events: events_rx,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_codes_map_to_reasons() {
        let close = |code: u32, reason: &'static [u8]| {
            quinn::ConnectionError::ApplicationClosed(quinn::ApplicationClose {
                error_code: code.into(),
                reason: Bytes::from_static(reason),
            })
        };
        assert_eq!(close_reason_of(&close(0, b"")), CloseReason::Left);
        assert_eq!(
            close_reason_of(&close(1, b"too_slow")),
            CloseReason::Kicked {
                reason: KickReason::TooSlow,
                message: String::new()
            }
        );
        assert_eq!(
            close_reason_of(&close(1, b"something_new")),
            CloseReason::Kicked {
                reason: KickReason::Unknown,
                message: String::new()
            }
        );
        assert!(matches!(
            close_reason_of(&close(7, b"x")),
            CloseReason::Lost { .. }
        ));
        assert_eq!(
            close_reason_of(&quinn::ConnectionError::LocallyClosed),
            CloseReason::Left
        );
        assert!(matches!(
            close_reason_of(&quinn::ConnectionError::TimedOut),
            CloseReason::Lost { .. }
        ));
    }

    fn closed(id: u32) -> Arc<TrackInfo> {
        Arc::new(TrackInfo {
            id,
            name: format!("t{id}"),
            mode: Mode::Reliable,
            content_type: None,
            session: Uuid::nil(),
            sender: AccountRef {
                uuid: Uuid::nil().into(),
                id: "si:test".into(),
                kind: silicon_stream_proto::AccountKind::Silicon,
            },
            via: silicon_stream_proto::Via::Quic,
        })
    }

    #[test]
    fn a_burst_of_closed_tracks_is_remembered_for_track_wait() {
        let start = Instant::now();
        let mut c = ClosedTracks::default();
        // Far more than RECENTLY_CLOSED close at once: a listener that was behind gets them
        // in one burst, before the streams of the first ones are looked up.
        let burst = u32::try_from(RECENTLY_CLOSED * 4).unwrap();
        for id in 1..=burst {
            c.remember(closed(id), start);
        }
        assert_eq!(c.len(), RECENTLY_CLOSED * 4);
        assert_eq!(c.get(1).map(|t| t.id), Some(1));
        // Remembering the same id again changes nothing.
        c.remember(closed(1), start);
        assert_eq!(c.len(), RECENTLY_CLOSED * 4);

        // Once TRACK_WAIT has passed, only the RECENTLY_CLOSED newest stay.
        let later = start + TRACK_WAIT;
        c.remember(closed(burst + 1), later);
        assert_eq!(c.len(), RECENTLY_CLOSED);
        assert!(c.get(1).is_none());
        assert!(c.get(burst + 1).is_some());
        let oldest_kept = burst + 1 - u32::try_from(RECENTLY_CLOSED).unwrap() + 1;
        assert!(c.get(oldest_kept).is_some());
        assert!(c.get(oldest_kept - 1).is_none());

        // However fast tracks close, at most RECENTLY_CLOSED_MAX are kept.
        let mut c = ClosedTracks::default();
        let flood = u32::try_from(RECENTLY_CLOSED_MAX + 100).unwrap();
        for id in 1..=flood {
            c.remember(closed(id), start);
        }
        assert_eq!(c.len(), RECENTLY_CLOSED_MAX);
        assert!(c.get(100).is_none());
        assert!(c.get(101).is_some());
        assert_eq!(c.order.len(), c.by_id.len());
    }

    #[test]
    fn join_options_default() {
        let o = JoinOptions::default();
        assert!(o.receive);
        assert!(o.client_name.is_none());
        assert_eq!(o.frame_buffer, DEFAULT_FRAME_BUFFER);
    }
}
