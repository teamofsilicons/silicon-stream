//! A session's outgoing queues (`docs/DESIGN.md` §4.4) and its close signal.
//!
//! Producers (the room, under its lock) push without waiting; the session's writer drains.
//! A WebSocket writer takes everything through [`Outbox::next`]; a QUIC writer drains the
//! ordered queue ([`Outbox::next_ordered`]) and the lossy queue ([`Outbox::next_lossy`])
//! concurrently, so a reliable write waiting on a slow listener's flow control never holds
//! back its lossy frames. Every queue is bounded:
//! - **ordered**: control messages and reliable frames, in the order they happened (so a
//!   listener sees `track_opened`, then the track's frames, then `track_closed`). Reliable
//!   bytes are capped; going over kicks the listener `too_slow`. Control messages are capped
//!   by count with the same consequence.
//! - **lossy**: capped by frames, bytes and age ([`LOSSY_MAX_AGE`]); when full, the oldest
//!   lossy frames make room for the new one. Drops are counted.
//!
//! A QUIC listener can stop (`STOP_SENDING`) a reliable track's stream to stop receiving that
//! track: the writer then calls [`Outbox::refuse`], queued frames of the track are dropped
//! and later ones are not queued (nor counted as delivered) until the track closes.
//!
//! While the room's [`Gate`] is closed (its copy may not own it any more) nothing is given to
//! the writer except answers to pings and the end of the session.
//!
//! Payloads are `Bytes` handles already in the listener's wire encoding, so fan-out clones a
//! refcount, never the data.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use silicon_stream_proto::{KickReason, ServerMsg};
use tokio::sync::Notify;
use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};

use crate::lease::Gate;
use crate::sync::lock;

/// Most control messages waiting for one session before it counts as too slow.
pub const MAX_QUEUED_CONTROL: usize = 1024;
/// A lossy frame that waited longer than this is dropped rather than sent.
pub const LOSSY_MAX_AGE: Duration = Duration::from_secs(1);

/// The encoding a session's writer sends frames in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wire {
    /// QUIC: lossy items hold the datagram encoding `[track][seq][payload]` (a lossy stream
    /// is `0x01` + the same bytes); reliable items hold the bare payload.
    Quic,
    /// WebSocket: every frame item holds the binary message `[kind][track][seq][payload]`.
    Ws,
}

/// Queue bounds for one session.
#[derive(Debug, Clone, Copy)]
pub struct QueueLimits {
    /// Lossy frames waiting.
    pub lossy_frames: usize,
    /// Lossy bytes waiting.
    pub lossy_bytes: usize,
    /// Reliable bytes waiting.
    pub reliable_bytes: usize,
}

/// How a session ends; the writer turns it into the last thing the peer sees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Close {
    /// Send `kicked`, then close (QUIC code 1 / WebSocket 4000, reason = the kick reason).
    Kick(KickReason, String),
    /// The client sent `leave`: close normally.
    Leave,
    /// The connection is gone (or going): close quietly.
    Disconnected,
    /// The server is shutting down (or gives this room to another copy).
    Shutdown,
    /// Another copy runs this room now: like [`Close::Shutdown`] for the client, but nothing
    /// that is still waiting anywhere may reach it any more.
    Lost,
}

/// An item of the ordered queue.
#[derive(Debug)]
pub enum Item {
    /// A control message.
    Control(ServerMsg),
    /// A reliable frame (encoded for the session's [`Wire`]).
    Reliable {
        /// Track id.
        track: u32,
        /// QUIC: the payload; WebSocket: the whole binary message.
        data: Bytes,
    },
}

/// A lossy frame (encoded for the session's [`Wire`]).
#[derive(Debug)]
pub struct Lossy {
    /// QUIC: `[track][seq][payload]`; WebSocket: the whole binary message.
    pub data: Bytes,
    queued: Instant,
}

/// What the writer should do next.
#[derive(Debug)]
pub enum Next {
    /// Send an ordered item.
    Item(Item),
    /// Send a lossy frame.
    Lossy(Lossy),
    /// Finish the session this way.
    Closed(Close),
}

/// The outcome of a push.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Push {
    /// Queued for the writer.
    Queued,
    /// The listener refused this reliable track (it stopped the track's stream).
    Refused,
    /// The session is closing (or was just kicked `too_slow` by this push).
    Closed,
}

#[derive(Default)]
struct State {
    ordered: VecDeque<Item>,
    control: usize,
    reliable_bytes: usize,
    lossy: VecDeque<Lossy>,
    lossy_bytes: usize,
    lossy_turn: bool,
    dropped: u64,
    /// Reliable tracks the listener stopped; cleared at their `track_closed`.
    refused: HashSet<u32>,
    close: Option<Close>,
}

/// One session's outgoing queues.
pub struct Outbox {
    wire: Wire,
    limits: QueueLimits,
    state: std::sync::Mutex<State>,
    /// Something was queued on the ordered queue (or the outbox closed).
    ready: Notify,
    /// Something was queued on the lossy queue (or the outbox closed).
    lossy_ready: Notify,
    closed: CancellationToken,
    /// Set when the session joins its room.
    gate: OnceLock<Arc<Gate>>,
    /// Ends the connection at once (see [`Outbox::on_lost`]).
    cut: OnceLock<Box<dyn Fn() + Send + Sync>>,
}

impl Outbox {
    /// An empty outbox.
    pub fn new(wire: Wire, limits: QueueLimits) -> Self {
        Self {
            wire,
            limits,
            state: std::sync::Mutex::new(State::default()),
            ready: Notify::new(),
            lossy_ready: Notify::new(),
            closed: CancellationToken::new(),
            gate: OnceLock::new(),
            cut: OnceLock::new(),
        }
    }

    /// From now on, gives the writer only what may pass `gate`.
    pub fn hold_to(&self, gate: Arc<Gate>) {
        let _ = self.gate.set(gate);
    }

    /// `cut` ends the connection and drops everything that waits in it. It runs inside
    /// [`Outbox::close`] with [`Close::Lost`], not in some task a moment later: right after it
    /// this copy's packets may go out again.
    pub fn on_lost(&self, cut: impl Fn() + Send + Sync + 'static) {
        let _ = self.cut.set(Box::new(cut));
    }

    /// Runs a write, every step of it only while the room's gate is open.
    pub async fn write<F: Future>(&self, work: F) -> F::Output {
        match self.gate.get() {
            Some(gate) => gate.during(work).await,
            None => work.await,
        }
    }

    /// Whether the room's gate is open (or there is no room yet).
    pub fn open(&self) -> bool {
        self.gate.get().is_none_or(|gate| gate.open())
    }

    /// Waits for `queued`, or, while the gate is closed, for it to open.
    async fn wait(&self, queued: impl Future<Output = ()>) {
        match self.gate.get() {
            Some(gate) if !gate.open() => tokio::select! {
                () = gate.wait() => {}
                () = queued => {}
            },
            _ => queued.await,
        }
    }

    /// The encoding this session's frames must be in.
    pub fn wire(&self) -> Wire {
        self.wire
    }

    /// Queues a control message. Too many waiting kicks the session `too_slow`.
    pub fn push_control(&self, msg: ServerMsg) -> Push {
        let mut s = lock(&self.state);
        if s.close.is_some() {
            return Push::Closed;
        }
        if s.control >= MAX_QUEUED_CONTROL {
            drop(s);
            self.close(too_slow("control messages"));
            return Push::Closed;
        }
        s.control += 1;
        s.ordered.push_back(Item::Control(msg));
        drop(s);
        self.ready.notify_one();
        Push::Queued
    }

    /// Queues a reliable frame. Going over the reliable byte limit kicks the session
    /// `too_slow` (a single frame into an empty queue is always accepted).
    pub fn push_reliable(&self, track: u32, data: Bytes) -> Push {
        let mut s = lock(&self.state);
        if s.close.is_some() {
            return Push::Closed;
        }
        if s.refused.contains(&track) {
            return Push::Refused;
        }
        let len = data.len();
        if s.reliable_bytes > 0 && s.reliable_bytes + len > self.limits.reliable_bytes {
            drop(s);
            self.close(too_slow("reliable frames"));
            return Push::Closed;
        }
        s.reliable_bytes += len;
        s.ordered.push_back(Item::Reliable { track, data });
        drop(s);
        self.ready.notify_one();
        Push::Queued
    }

    /// Queues a lossy frame, dropping the oldest ones when the lossy queue is full.
    pub fn push_lossy(&self, data: Bytes) -> Push {
        let mut s = lock(&self.state);
        if s.close.is_some() {
            return Push::Closed;
        }
        let len = data.len();
        while !s.lossy.is_empty()
            && (s.lossy.len() >= self.limits.lossy_frames
                || s.lossy_bytes + len > self.limits.lossy_bytes)
        {
            s.take_lossy();
            s.dropped += 1;
        }
        s.lossy_bytes += len;
        s.lossy.push_back(Lossy {
            data,
            queued: Instant::now(),
        });
        drop(s);
        self.lossy_ready.notify_one();
        Push::Queued
    }

    /// The listener stopped the stream of reliable `track`: drops its queued frames and
    /// refuses later ones until its `track_closed` has been taken by the writer.
    pub fn refuse(&self, track: u32) {
        let mut s = lock(&self.state);
        if !s.refused.insert(track) {
            return;
        }
        let mut freed = 0;
        s.ordered.retain(|item| match item {
            Item::Reliable { track: t, data } if *t == track => {
                freed += data.len();
                false
            }
            _ => true,
        });
        s.reliable_bytes -= freed;
    }

    /// Counts a lossy frame the writer had to drop (no stream credit for it).
    pub fn count_dropped(&self) {
        lock(&self.state).dropped += 1;
    }

    /// Starts closing the session (the first close wins). Queued items are discarded by the
    /// writer, which then sends what `close` calls for.
    pub fn close(&self, close: Close) {
        if matches!(close, Close::Lost)
            && let Some(cut) = self.cut.get()
        {
            cut();
        }
        let mut s = lock(&self.state);
        if s.close.is_none() {
            s.close = Some(close);
        }
        drop(s);
        self.closed.cancel();
        self.ready.notify_one();
        self.lossy_ready.notify_one();
    }

    /// How the session is closing, once it is.
    pub fn close_reason(&self) -> Option<Close> {
        lock(&self.state).close.clone()
    }

    /// Resolves once [`Outbox::close`] was called.
    pub fn closed(&self) -> WaitForCancellationFuture<'_> {
        self.closed.cancelled()
    }

    /// Lossy frames dropped so far because the listener was too slow for them.
    pub fn dropped(&self) -> u64 {
        lock(&self.state).dropped
    }

    /// True when nothing is waiting.
    pub fn is_empty(&self) -> bool {
        let s = lock(&self.state);
        s.ordered.is_empty() && s.lossy.is_empty()
    }

    /// The next thing to send (one writer for both queues: WebSocket). Control messages at
    /// the front of the ordered queue go first; otherwise lossy and reliable frames take
    /// turns, so neither starves the other. Cancel-safe: nothing is taken until it is
    /// returned.
    pub async fn next(&self) -> Next {
        loop {
            if let Some(next) = self.try_next() {
                return next;
            }
            self.wait(async {
                tokio::select! {
                    () = self.ready.notified() => {}
                    () = self.lossy_ready.notified() => {}
                }
            })
            .await;
        }
    }

    /// The next control message or reliable frame, in order (QUIC); never a lossy frame.
    /// Cancel-safe.
    pub async fn next_ordered(&self) -> Next {
        loop {
            if let Some(next) = self.try_next_ordered() {
                return next;
            }
            self.wait(self.ready.notified()).await;
        }
    }

    /// The next lossy frame (QUIC), taken independently of the ordered queue. Cancel-safe.
    pub async fn next_lossy(&self) -> Next {
        loop {
            if let Some(next) = self.try_next_lossy() {
                return next;
            }
            self.wait(self.lossy_ready.notified()).await;
        }
    }

    fn try_next(&self) -> Option<Next> {
        let mut s = lock(&self.state);
        if let Some(close) = &s.close {
            return Some(Next::Closed(close.clone()));
        }
        if !self.open() {
            return s.pop_sign_of_life();
        }
        let front_is_control = matches!(s.ordered.front(), Some(Item::Control(_)));
        let take_lossy =
            !front_is_control && !s.lossy.is_empty() && (s.lossy_turn || s.ordered.is_empty());
        if take_lossy {
            s.lossy_turn = false;
            if let Some(next) = s.pop_lossy() {
                return Some(next);
            }
        }
        s.pop_ordered()
    }

    fn try_next_ordered(&self) -> Option<Next> {
        let mut s = lock(&self.state);
        if let Some(close) = &s.close {
            return Some(Next::Closed(close.clone()));
        }
        if !self.open() {
            return s.pop_sign_of_life();
        }
        s.pop_ordered()
    }

    fn try_next_lossy(&self) -> Option<Next> {
        let mut s = lock(&self.state);
        if let Some(close) = &s.close {
            return Some(Next::Closed(close.clone()));
        }
        if !self.open() {
            return None;
        }
        s.pop_lossy()
    }
}

impl State {
    fn take_lossy(&mut self) -> Option<Lossy> {
        let item = self.lossy.pop_front()?;
        self.lossy_bytes -= item.data.len();
        Some(item)
    }

    /// The oldest lossy frame still worth sending; the ones before it are dropped.
    fn pop_lossy(&mut self) -> Option<Next> {
        while let Some(item) = self.take_lossy() {
            if item.queued.elapsed() <= LOSSY_MAX_AGE {
                return Some(Next::Lossy(item));
            }
            self.dropped += 1;
        }
        None
    }

    /// An answer to the client's ping: it says something about the connection, not the room.
    fn pop_sign_of_life(&mut self) -> Option<Next> {
        let at = self
            .ordered
            .iter()
            .position(|item| matches!(item, Item::Control(ServerMsg::Pong { .. })))?;
        self.control -= 1;
        self.ordered.remove(at).map(Next::Item)
    }

    fn pop_ordered(&mut self) -> Option<Next> {
        let item = self.ordered.pop_front()?;
        match &item {
            Item::Control(ServerMsg::TrackClosed { track, .. }) => {
                self.control -= 1;
                // Nothing of this track can follow its track_closed.
                self.refused.remove(track);
            }
            Item::Control(_) => self.control -= 1,
            Item::Reliable { data, .. } => {
                self.reliable_bytes -= data.len();
                self.lossy_turn = true;
            }
        }
        Some(Next::Item(item))
    }
}

fn too_slow(what: &str) -> Close {
    Close::Kick(
        KickReason::TooSlow,
        format!("The session did not read its {what} fast enough; its queue overflowed."),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::Lease;

    #[tokio::test]
    async fn a_closed_gate_holds_everything_but_signs_of_life() {
        let out = Outbox::new(Wire::Ws, limits());
        let lease = Arc::new(Lease::over());
        out.hold_to(Arc::new(Gate::new(lease.clone())));
        out.push_control(ServerMsg::AccessChanged { can_send: true });
        out.push_reliable(1, Bytes::from_static(b"r"));
        out.push_lossy(Bytes::from_static(b"l"));
        out.push_control(ServerMsg::Pong { n: 7 });
        assert!(matches!(
            out.next().await,
            Next::Item(Item::Control(ServerMsg::Pong { n: 7 }))
        ));
        let held = tokio::time::timeout(Duration::from_millis(30), out.next()).await;
        assert!(held.is_err(), "{held:?}");
        lease.extend(Instant::now() + Duration::from_secs(5));
        assert!(matches!(
            out.next().await,
            Next::Item(Item::Control(ServerMsg::AccessChanged { .. }))
        ));
        assert!(matches!(
            out.next().await,
            Next::Lossy(_) | Next::Item(Item::Reliable { .. })
        ));
        // The end of the session passes a closed gate too.
        let lost = Outbox::new(Wire::Ws, limits());
        let gate = Arc::new(Gate::new(Arc::new(Lease::forever())));
        lost.hold_to(gate.clone());
        lost.push_reliable(1, Bytes::from_static(b"r"));
        gate.end();
        lost.close(Close::Lost);
        assert!(matches!(lost.next().await, Next::Closed(Close::Lost)));
    }

    fn limits() -> QueueLimits {
        QueueLimits {
            lossy_frames: 2,
            lossy_bytes: 10,
            reliable_bytes: 8,
        }
    }

    fn next_now(o: &Outbox) -> Option<Next> {
        o.try_next()
    }

    #[test]
    fn full_lossy_queue_drops_the_oldest() {
        let o = Outbox::new(Wire::Quic, limits());
        // Over the byte limit, then over the frame limit.
        for frame in ["12345678", "123", "12", ""] {
            assert_eq!(o.push_lossy(frame.into()), Push::Queued);
        }
        assert_eq!(o.dropped(), 2);
        assert!(matches!(next_now(&o), Some(Next::Lossy(l)) if &l.data[..] == b"12"));
        assert!(matches!(next_now(&o), Some(Next::Lossy(l)) if l.data.is_empty()));
        // A frame larger than the limit still fits an empty queue.
        assert_eq!(o.push_lossy("0123456789ab".into()), Push::Queued);
        assert!(matches!(next_now(&o), Some(Next::Lossy(_))));
        assert_eq!(lock(&o.state).lossy_bytes, 0);
        assert!(o.close_reason().is_none());
    }

    #[test]
    fn old_lossy_frames_are_skipped_and_hold_nothing_back() {
        let o = Outbox::new(Wire::Ws, limits());
        let age = |o: &Outbox| {
            for item in &mut lock(&o.state).lossy {
                item.queued -= LOSSY_MAX_AGE * 2;
            }
        };
        o.push_lossy("old".into());
        age(&o);
        o.push_lossy("new".into());
        assert!(matches!(next_now(&o), Some(Next::Lossy(l)) if &l.data[..] == b"new"));
        // Lossy has the turn, but only old frames: the reliable frame goes at once.
        o.push_reliable(1, "r1".into());
        o.push_reliable(1, "r2".into());
        o.push_lossy("old".into());
        age(&o);
        for _ in 0..2 {
            assert!(matches!(
                next_now(&o),
                Some(Next::Item(Item::Reliable { .. }))
            ));
        }
        assert_eq!(o.dropped(), 2);
        assert!(o.is_empty());
    }

    #[test]
    fn reliable_overflow_kicks_too_slow() {
        let o = Outbox::new(Wire::Quic, limits());
        // A single frame larger than the limit fits an empty queue.
        assert_eq!(
            o.push_reliable(1, Bytes::from_static(b"0123456789")),
            Push::Queued
        );
        assert_eq!(o.push_reliable(1, Bytes::from_static(b"x")), Push::Closed);
        assert!(o.close_reason().is_some());
        assert!(matches!(
            o.close_reason(),
            Some(Close::Kick(KickReason::TooSlow, _))
        ));
        assert!(matches!(next_now(&o), Some(Next::Closed(_))));
        assert_eq!(o.push_control(ServerMsg::Pong { n: 1 }), Push::Closed);
    }

    #[test]
    fn control_first_then_fair_turns() {
        let o = Outbox::new(Wire::Quic, limits());
        o.push_reliable(1, Bytes::from_static(b"r1"));
        o.push_reliable(1, Bytes::from_static(b"r2"));
        o.push_lossy(Bytes::from_static(b"l1"));
        o.push_lossy(Bytes::from_static(b"l2"));
        o.push_control(ServerMsg::Pong { n: 1 });
        let order: Vec<String> = std::iter::from_fn(|| next_now(&o))
            .map(|n| match n {
                Next::Item(Item::Control(_)) => "c".to_owned(),
                Next::Item(Item::Reliable { data, .. }) => {
                    String::from_utf8(data.to_vec()).unwrap()
                }
                Next::Lossy(l) => String::from_utf8(l.data.to_vec()).unwrap(),
                Next::Closed(_) => "closed".to_owned(),
            })
            .collect();
        // The control message keeps its place after r1/r2 (ordered queue); lossy and
        // reliable alternate.
        assert_eq!(order, ["r1", "l1", "r2", "c", "l2"]);
        assert!(o.is_empty());
    }

    #[test]
    fn refused_tracks_are_not_queued_until_they_close() {
        let o = Outbox::new(
            Wire::Quic,
            QueueLimits {
                lossy_frames: 2,
                lossy_bytes: 10,
                reliable_bytes: 100,
            },
        );
        o.push_reliable(1, Bytes::from_static(b"a1"));
        o.push_reliable(2, Bytes::from_static(b"b1"));
        o.push_reliable(1, Bytes::from_static(b"a2"));
        o.refuse(1);
        o.refuse(1);
        assert_eq!(o.push_reliable(1, Bytes::from_static(b"a3")), Push::Refused);
        assert_eq!(o.push_reliable(2, Bytes::from_static(b"b2")), Push::Queued);
        o.push_control(ServerMsg::TrackClosed {
            track: 1,
            reason: silicon_stream_proto::TrackClosedReason::Closed,
        });
        let take = |o: &Outbox| match next_now(o) {
            Some(Next::Item(Item::Reliable { data, .. })) => {
                String::from_utf8(data.to_vec()).unwrap()
            }
            Some(Next::Item(Item::Control(m))) => m.tag().to_owned(),
            other => format!("{other:?}"),
        };
        assert_eq!(take(&o), "b1");
        assert_eq!(take(&o), "b2");
        // Still refused until the writer has taken the track_closed.
        assert_eq!(o.push_reliable(1, Bytes::from_static(b"a4")), Push::Refused);
        assert_eq!(take(&o), "track_closed");
        assert!(o.is_empty());
        assert_eq!(lock(&o.state).reliable_bytes, 0);
        assert!(lock(&o.state).refused.is_empty());
        o.count_dropped();
        assert_eq!(o.dropped(), 1);
    }

    #[tokio::test]
    async fn the_two_queues_drain_independently() {
        let o = std::sync::Arc::new(Outbox::new(Wire::Quic, limits()));
        o.push_reliable(1, Bytes::from_static(b"r1"));
        o.push_lossy(Bytes::from_static(b"l1"));
        o.push_control(ServerMsg::Pong { n: 1 });
        // The lossy consumer never sees ordered items, and the other way round.
        assert!(matches!(o.next_lossy().await, Next::Lossy(l) if &l.data[..] == b"l1"));
        assert!(matches!(
            o.next_ordered().await,
            Next::Item(Item::Reliable { .. })
        ));
        assert!(matches!(
            o.next_ordered().await,
            Next::Item(Item::Control(_))
        ));
        assert!(o.is_empty());
        // A waiting lossy consumer wakes for a lossy push, and both wake for a close.
        let waiting = tokio::spawn({
            let o = o.clone();
            async move { o.next_lossy().await }
        });
        tokio::task::yield_now().await;
        o.push_lossy(Bytes::from_static(b"l2"));
        assert!(matches!(waiting.await.unwrap(), Next::Lossy(_)));
        let ordered = tokio::spawn({
            let o = o.clone();
            async move { o.next_ordered().await }
        });
        let lossy = tokio::spawn({
            let o = o.clone();
            async move { o.next_lossy().await }
        });
        tokio::task::yield_now().await;
        o.close(Close::Leave);
        assert!(matches!(ordered.await.unwrap(), Next::Closed(Close::Leave)));
        assert!(matches!(lossy.await.unwrap(), Next::Closed(Close::Leave)));
    }

    #[test]
    fn first_close_wins() {
        let o = Outbox::new(Wire::Ws, limits());
        o.close(Close::Leave);
        o.close(Close::Disconnected);
        assert_eq!(o.close_reason(), Some(Close::Leave));
        assert_eq!(o.wire(), Wire::Ws);
    }
}
