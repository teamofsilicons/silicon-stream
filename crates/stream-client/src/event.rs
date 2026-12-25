//! [`Event`]s a session delivers, and the bounded queues that carry them.
//!
//! Two lanes feed [`Session::next_event`](crate::Session::next_event): control events (small)
//! and frames (bounded by [`JoinOptions::frame_buffer`](crate::JoinOptions)). Each event gets
//! an arrival number, and the reader merges the lanes in arrival order, so a full frame lane
//! never holds up control replies, while events still come out in the order they arrived.
//!
//! Queueing a control event never waits, so the control stream is always read and applied
//! (replies such as `pong`, and the `track_opened` that reliable streams wait for, are never
//! stuck behind events the app has not read; only the server's flow-controlled reliable
//! frames, sent in one order with them, can hold them up). At most [`MAX_PENDING_CONTROL`]
//! control events wait; beyond that the session closes, much like the server kicks a session
//! `too_slow`.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use bytes::Bytes;
use silicon_stream_proto::{
    KickReason, Member, MemberLeftReason, Mode, TrackClosedReason, TrackInfo,
};
use tokio::sync::mpsc::{self, error::TryRecvError, error::TrySendError};
use uuid::Uuid;

/// Most control events waiting for `next_event`; one more closes the session.
pub(crate) const MAX_PENDING_CONTROL: usize = 4096;

/// Something that happened in a session, from [`Session::next_event`](crate::Session::next_event).
///
/// Events describe changes after `welcome`; the state at join time is in
/// [`SessionHandle::tracks`](crate::SessionHandle::tracks) and
/// [`members`](crate::SessionHandle::members). New variants may be added, so keep a `_` arm.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Event {
    /// A frame from another session. It can come shortly after its track's
    /// [`TrackClosed`](Self::TrackClosed): see there.
    Frame {
        /// The track it came on: its name, mode, content type, sender account and session.
        /// It stays set when the track has closed since.
        track: Arc<TrackInfo>,
        /// The sender's sequence number for lossy frames (gaps mean drops); `None` for
        /// reliable frames.
        seq: Option<u32>,
        /// The payload, exactly as sent.
        payload: Bytes,
    },
    /// Another session opened a track.
    TrackOpened(Arc<TrackInfo>),
    /// A track closed: another session's, or one of this session's own (`own`), e.g. when
    /// its send permission was removed. A track this session closes itself with
    /// [`Track::close`](crate::Track::close) gets no event.
    ///
    /// Frames of another session's track that were sent before it closed are still
    /// delivered, and some can come *after* this event: they travel on their own QUIC
    /// stream (or as datagrams), which is not ordered with the control stream, and reliable
    /// ones may still be waiting for room in the frame buffer. Do not treat a frame of a
    /// closed track as an error; [`Event::Frame`] carries the track's info all the same.
    TrackClosed {
        /// The track id.
        track: u32,
        /// What the track was, when it was known.
        info: Option<Arc<TrackInfo>>,
        /// Why it closed.
        reason: TrackClosedReason,
        /// Whether it was one of this session's tracks.
        own: bool,
    },
    /// Another session joined the room.
    MemberJoined(Member),
    /// Another session left the room.
    MemberLeft {
        /// Its session id.
        session: Uuid,
        /// The member, when it was known.
        member: Option<Member>,
        /// Why it left.
        reason: MemberLeftReason,
    },
    /// This session's send permission changed (the room's rules changed). On `false` the
    /// server also closes this session's tracks (`TrackClosed`, `access_removed`).
    AccessChanged {
        /// Whether this session may send now.
        can_send: bool,
    },
    /// A non-fatal error from the server, e.g. a dropped frame (`frame_too_large`,
    /// `send_not_allowed`) or a failed `close_track`; `track` names the track it is about.
    Error {
        /// Stable code (see [`proto::codes`](crate::proto::codes)).
        code: String,
        /// The server's message.
        message: String,
        /// The track it is about, if any.
        track: Option<u32>,
    },
    /// The server is closing this session; [`Event::Closed`] follows.
    Kicked {
        /// Why.
        reason: KickReason,
        /// The server's message.
        message: String,
    },
    /// The session has ended. Always the last event; `next_event` returns `None` after it.
    Closed(CloseReason),
}

impl Event {
    /// The mode of a [`Event::Frame`].
    pub fn frame_mode(&self) -> Option<Mode> {
        match self {
            Self::Frame { track, .. } => Some(track.mode),
            _ => None,
        }
    }
}

/// Why a session ended.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseReason {
    /// A normal close: [`leave`](crate::SessionHandle::leave), dropping the
    /// [`Session`](crate::Session), or the server closing normally.
    Left,
    /// The server kicked the session.
    Kicked {
        /// Why.
        reason: KickReason,
        /// The server's message (empty when only the close code arrived).
        message: String,
    },
    /// The connection broke: network loss, idle timeout, the server going away, or a
    /// protocol violation by the server.
    Lost {
        /// What happened.
        message: String,
    },
}

impl fmt::Display for CloseReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Left => f.write_str("the session left"),
            Self::Kicked { reason, message } if message.is_empty() => {
                write!(f, "kicked ({reason})")
            }
            Self::Kicked { reason, message } => write!(f, "kicked ({reason}): {message}"),
            Self::Lost { message } => write!(f, "connection lost: {message}"),
        }
    }
}

impl CloseReason {
    /// The error a call on the ended session returns.
    pub(crate) fn to_error(&self) -> crate::Error {
        match self {
            Self::Left => crate::Error::closed("the session has ended (it left)"),
            Self::Kicked { reason, message } => crate::Error::Kicked {
                reason: *reason,
                message: message.clone(),
            },
            Self::Lost { message } => crate::Error::Transport {
                message: format!("the session's connection was lost: {message}"),
                source: None,
            },
        }
    }
}

/// An event with its arrival number.
pub(crate) struct Queued {
    n: u64,
    event: Event,
}

/// The sending side of both lanes. Held only by the background tasks, so the lanes close
/// (and `next_event` returns `None`) once every task has finished.
#[derive(Clone)]
pub(crate) struct EventTx {
    control: mpsc::UnboundedSender<Queued>,
    /// Control events sent and not yet taken by the receiver.
    pending: Arc<AtomicUsize>,
    frames: mpsc::Sender<Queued>,
    counter: Arc<AtomicU64>,
}

/// The receiver went away (the [`Session`](crate::Session) was dropped).
#[derive(Debug)]
pub(crate) struct Gone;

/// Why a control event was not queued.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NotQueued {
    /// [`MAX_PENDING_CONTROL`] events are already waiting: the app does not read events.
    Full,
    /// The receiver went away.
    Gone,
}

/// What happened to a lossy frame.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Offer {
    Queued,
    Full,
    Gone,
}

impl EventTx {
    fn wrap(&self, event: Event) -> Queued {
        Queued {
            n: self.counter.fetch_add(1, Ordering::Relaxed),
            event,
        }
    }

    /// A control event; never waits. [`NotQueued::Full`] when [`MAX_PENDING_CONTROL`] are
    /// already waiting.
    pub(crate) fn control(&self, event: Event) -> Result<(), NotQueued> {
        if self.pending.load(Ordering::Acquire) >= MAX_PENDING_CONTROL {
            return Err(NotQueued::Full);
        }
        self.last(event).map_err(|Gone| NotQueued::Gone)
    }

    /// The last event ([`Event::Closed`]), queued whatever is waiting.
    pub(crate) fn last(&self, event: Event) -> Result<(), Gone> {
        self.pending.fetch_add(1, Ordering::AcqRel);
        self.control.send(self.wrap(event)).map_err(|_| {
            self.pending.fetch_sub(1, Ordering::AcqRel);
            Gone
        })
    }

    /// A reliable frame; waits for room (this is the backpressure that reaches the server).
    pub(crate) async fn frame(&self, event: Event) -> Result<(), Gone> {
        self.frames.send(self.wrap(event)).await.map_err(|_| Gone)
    }

    /// A lossy frame; dropped when the lane is full.
    pub(crate) fn offer(&self, event: Event) -> Offer {
        match self.frames.try_send(self.wrap(event)) {
            Ok(()) => Offer::Queued,
            Err(TrySendError::Full(_)) => Offer::Full,
            Err(TrySendError::Closed(_)) => Offer::Gone,
        }
    }
}

/// The receiving side: merges both lanes in arrival order.
pub(crate) struct EventRx {
    control: mpsc::UnboundedReceiver<Queued>,
    pending: Arc<AtomicUsize>,
    frames: mpsc::Receiver<Queued>,
    peek_control: Option<Queued>,
    peek_frame: Option<Queued>,
    control_done: bool,
    frames_done: bool,
}

/// Both lanes: `frame_capacity` frames, [`MAX_PENDING_CONTROL`] control events.
pub(crate) fn lanes(frame_capacity: usize) -> (EventTx, EventRx) {
    let (control_tx, control_rx) = mpsc::unbounded_channel();
    let (frames_tx, frames_rx) =
        mpsc::channel(frame_capacity.clamp(1, tokio::sync::Semaphore::MAX_PERMITS));
    let pending = Arc::new(AtomicUsize::new(0));
    (
        EventTx {
            control: control_tx,
            pending: pending.clone(),
            frames: frames_tx,
            counter: Arc::new(AtomicU64::new(0)),
        },
        EventRx {
            control: control_rx,
            pending,
            frames: frames_rx,
            peek_control: None,
            peek_frame: None,
            control_done: false,
            frames_done: false,
        },
    )
}

/// Peeks a lane: takes its next event into `slot`, if the slot is free and one is waiting.
fn fill(
    slot: &mut Option<Queued>,
    done: &mut bool,
    try_recv: impl FnOnce() -> Result<Queued, TryRecvError>,
) {
    if slot.is_some() || *done {
        return;
    }
    match try_recv() {
        Ok(q) => *slot = Some(q),
        Err(TryRecvError::Empty) => {}
        Err(TryRecvError::Disconnected) => *done = true,
    }
}

impl EventRx {
    /// The next event in arrival order; `None` once both lanes are closed and empty.
    /// Cancel-safe: nothing is lost if the future is dropped.
    pub(crate) async fn recv(&mut self) -> Option<Event> {
        loop {
            fill(&mut self.peek_control, &mut self.control_done, || {
                self.control.try_recv()
            });
            fill(&mut self.peek_frame, &mut self.frames_done, || {
                self.frames.try_recv()
            });
            let take_control = match (&self.peek_control, &self.peek_frame) {
                (Some(c), Some(f)) => c.n < f.n,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) if self.control_done && self.frames_done => return None,
                (None, None) => {
                    tokio::select! {
                        q = self.control.recv(), if !self.control_done => match q {
                            Some(q) => self.peek_control = Some(q),
                            None => self.control_done = true,
                        },
                        q = self.frames.recv(), if !self.frames_done => match q {
                            Some(q) => self.peek_frame = Some(q),
                            None => self.frames_done = true,
                        },
                    }
                    continue;
                }
            };
            let slot = if take_control {
                &mut self.peek_control
            } else {
                &mut self.peek_frame
            };
            if let Some(q) = slot.take() {
                if take_control {
                    self.pending.fetch_sub(1, Ordering::AcqRel);
                }
                return Some(q.event);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(code: &str) -> Event {
        Event::Error {
            code: code.into(),
            message: String::new(),
            track: None,
        }
    }

    fn code(e: Option<Event>) -> String {
        match e {
            Some(Event::Error { code, .. }) => code,
            Some(Event::AccessChanged { can_send }) => format!("access:{can_send}"),
            other => format!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn lanes_merge_in_arrival_order_and_end() {
        let (tx, mut rx) = lanes(2);
        tx.control(err("c0")).unwrap();
        assert_eq!(tx.offer(err("f1")), Offer::Queued);
        tx.frame(err("f2")).await.unwrap();
        // frame lane is full (capacity 2): lossy frames drop, control still flows
        assert_eq!(tx.offer(err("f3")), Offer::Full);
        tx.control(err("c3")).unwrap();
        drop(tx);
        let got: Vec<String> = [
            rx.recv().await,
            rx.recv().await,
            rx.recv().await,
            rx.recv().await,
        ]
        .into_iter()
        .map(code)
        .collect();
        assert_eq!(got, ["c0", "f1", "f2", "c3"]);
        assert!(rx.recv().await.is_none());
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn waits_for_either_lane() {
        let (tx, mut rx) = lanes(4);
        let tx2 = tx.clone();
        let task = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            tx2.frame(err("late")).await.unwrap();
        });
        assert_eq!(code(rx.recv().await), "late");
        task.await.unwrap();
        tx.control(Event::AccessChanged { can_send: true }).unwrap();
        assert_eq!(code(rx.recv().await), "access:true");
        drop(tx);
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn offer_reports_gone_receiver() {
        let (tx, rx) = lanes(4);
        drop(rx);
        assert_eq!(tx.offer(err("x")), Offer::Gone);
        assert_eq!(tx.control(err("y")), Err(NotQueued::Gone));
        assert!(tx.last(err("z")).is_err());
    }

    #[tokio::test]
    async fn control_never_waits_but_is_capped() {
        let (tx, mut rx) = lanes(1);
        for n in 0..MAX_PENDING_CONTROL {
            tx.control(err(&format!("c{n}"))).unwrap();
        }
        assert_eq!(tx.control(err("over")), Err(NotQueued::Full));
        // The last event always fits (even above the cap).
        tx.last(err("closed")).unwrap();
        assert_eq!(code(rx.recv().await), "c0");
        assert_eq!(tx.control(err("still full")), Err(NotQueued::Full));
        assert_eq!(code(rx.recv().await), "c1");
        // Reading makes room again.
        tx.control(err("again")).unwrap();
        drop(tx);
        let mut rest = Vec::new();
        while let Some(event) = rx.recv().await {
            rest.push(code(Some(event)));
        }
        assert_eq!(rest.len(), MAX_PENDING_CONTROL);
        assert_eq!(rest[rest.len() - 2..], ["closed", "again"]);
        assert_eq!(rx.pending.load(Ordering::Acquire), 0);
    }

    #[test]
    fn close_reasons_map_to_errors() {
        assert_eq!(CloseReason::Left.to_error().code(), "closed");
        let kicked = CloseReason::Kicked {
            reason: KickReason::TokenExpired,
            message: String::new(),
        };
        assert!(kicked.to_error().is_signed_out());
        assert_eq!(kicked.to_string(), "kicked (token_expired)");
        let lost = CloseReason::Lost {
            message: "timed out".into(),
        };
        assert!(lost.to_error().is_transport());
        assert_eq!(lost.to_string(), "connection lost: timed out");
    }
}
