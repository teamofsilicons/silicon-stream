//! A session's background tasks: one control writer, three readers (control stream,
//! datagrams, unidirectional streams) and a closer that delivers [`Event::Closed`] last.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use silicon_stream_proto::{
    Frame, Mode, ServerMsg, TrackInfo, UniHeader, decode_datagram, read_control,
    read_lossy_payload, read_record, read_uni_header,
};
use tokio::sync::mpsc;
use tokio::task::{JoinHandle, JoinSet};
use tracing::debug;

use crate::event::{CloseReason, Event, EventTx, MAX_PENDING_CONTROL, NotQueued, Offer};
use crate::session::{Shared, TRACK_WAIT};

/// Stop code for streams this client no longer reads.
const STOP: u32 = 0;

/// Writes queued control messages, in order, until the queue closes (every handle is gone)
/// or the connection does.
pub(crate) async fn control_writer(
    conn: quinn::Connection,
    mut send: quinn::SendStream,
    mut queue: mpsc::Receiver<Bytes>,
) {
    loop {
        let frame = tokio::select! {
            biased;
            frame = queue.recv() => frame,
            _ = conn.closed() => None,
        };
        let Some(frame) = frame else { break };
        if let Err(e) = send.write_chunk(frame).await {
            debug!(error = %e, "control stream write failed");
            break;
        }
    }
    let _ = send.finish();
}

/// Reads server control messages, applies them and delivers their events. It never waits
/// for the app to read events, so replies and `track_opened` always get through; when the
/// app leaves [`MAX_PENDING_CONTROL`] events unread, the session closes.
pub(crate) async fn control_reader(shared: Arc<Shared>, mut recv: quinn::RecvStream, tx: EventTx) {
    let mut deliver = true;
    loop {
        let msg = match read_control::<ServerMsg, _>(&mut recv).await {
            Ok(Some(msg)) => msg,
            Ok(None) => {
                end_control(&shared, "the server ended the control stream".into()).await;
                break;
            }
            Err(e) => {
                end_control(&shared, format!("bad control stream from the server: {e}")).await;
                break;
            }
        };
        // Keep applying messages even when nobody reads events any more.
        let mut full = false;
        shared.handle(msg, |event| {
            if deliver {
                let queued = tx.control(event);
                deliver = queued.is_ok();
                full = queued == Err(NotQueued::Full);
            }
        });
        if full {
            debug!("too many unread events; closing the session");
            shared.close_locally(CloseReason::Lost {
                message: format!(
                    "the app did not read this session's events (Session::next_event): {MAX_PENDING_CONTROL} were waiting"
                ),
            });
        }
    }
}

/// The control stream is over: the connection normally closes right behind it (with the
/// reason); otherwise close it here.
async fn end_control(shared: &Shared, why: String) {
    if shared.conn.close_reason().is_some() {
        return;
    }
    if tokio::time::timeout(crate::session::CLOSE_WAIT, shared.conn.closed())
        .await
        .is_err()
    {
        debug!(%why, "closing the session");
        shared.close_locally(CloseReason::Lost { message: why });
    }
}

/// Datagrams for a track not announced yet are held this long: a datagram often overtakes
/// the `track_opened` sent on the control stream just before it (always so for the first
/// frame of an HTTP-send lossy track).
pub(crate) const DATAGRAM_HOLD: Duration = Duration::from_secs(1);
/// At most this many datagrams are held; the oldest is dropped to make room.
pub(crate) const DATAGRAM_HOLD_MAX: usize = 64;

/// Reads lossy datagrams. Never waits: frames that find the buffer full are dropped, and
/// frames for unknown tracks are held briefly (see [`DATAGRAM_HOLD`]).
pub(crate) async fn datagram_reader(shared: Arc<Shared>, tx: EventTx) {
    let max = shared.limits.max_frame_bytes as usize;
    let mut held: VecDeque<(Instant, Frame)> = VecDeque::new();
    loop {
        let opened = shared.track_opened.notified();
        tokio::pin!(opened);
        opened.as_mut().enable();
        if !held.is_empty() && !release_held(&shared, &tx, &mut held) {
            return;
        }
        let expiry = held.front().map(|(at, _)| *at + DATAGRAM_HOLD);
        tokio::select! {
            data = shared.conn.read_datagram() => {
                let Ok(data) = data else { return };
                let Ok(frame) = decode_datagram(data) else {
                    shared.drop_in();
                    continue;
                };
                if frame.payload.len() > max {
                    shared.drop_in();
                    continue;
                }
                match shared.frame_track(frame.track) {
                    Some(track) => {
                        // Held frames go first, so a track's frames keep their order. This
                        // runs after the lookup: the track may have become known just now,
                        // and then its held frames must leave before this one.
                        if !held.is_empty() && !release_held(&shared, &tx, &mut held) {
                            return;
                        }
                        if !offer_datagram(&shared, &tx, track, frame) {
                            return;
                        }
                    }
                    None => {
                        if held.len() >= DATAGRAM_HOLD_MAX {
                            held.pop_front();
                            shared.drop_in();
                        }
                        held.push_back((Instant::now(), frame));
                    }
                }
            }
            _ = &mut opened => {}
            _ = tokio::time::sleep_until(expiry.unwrap_or_else(Instant::now).into()), if expiry.is_some() => {}
        }
    }
}

/// Delivers the held datagrams whose track is known now and drops the expired ones. False
/// when nobody reads events any more.
fn release_held(shared: &Shared, tx: &EventTx, held: &mut VecDeque<(Instant, Frame)>) -> bool {
    let now = Instant::now();
    let mut keep = VecDeque::with_capacity(held.len());
    for (at, frame) in held.drain(..) {
        match shared.frame_track(frame.track) {
            Some(track) => {
                if !offer_datagram(shared, tx, track, frame) {
                    return false;
                }
            }
            None if now.duration_since(at) >= DATAGRAM_HOLD => shared.drop_in(),
            None => keep.push_back((at, frame)),
        }
    }
    *held = keep;
    true
}

/// Offers one datagram frame of a known track. False when nobody reads events any more.
fn offer_datagram(shared: &Shared, tx: &EventTx, track: Arc<TrackInfo>, frame: Frame) -> bool {
    if track.mode != Mode::Lossy {
        shared.drop_in();
        return true;
    }
    let event = Event::Frame {
        track,
        seq: Some(frame.seq),
        payload: frame.payload,
    };
    match tx.offer(event) {
        Offer::Queued => true,
        Offer::Full => {
            shared.drop_in();
            true
        }
        Offer::Gone => false,
    }
}

/// Accepts the server's unidirectional streams, one reader task each.
pub(crate) async fn uni_acceptor(shared: Arc<Shared>, tx: EventTx) {
    let mut readers = JoinSet::new();
    while let Ok(recv) = shared.conn.accept_uni().await {
        while readers.try_join_next().is_some() {}
        readers.spawn(read_uni(shared.clone(), recv, tx.clone()));
    }
    while readers.join_next().await.is_some() {}
}

/// One unidirectional stream: a lossy frame (`0x01`) or a reliable track (`0x02`).
async fn read_uni(shared: Arc<Shared>, mut recv: quinn::RecvStream, tx: EventTx) {
    let max = shared.limits.max_frame_bytes;
    let header = match read_uni_header(&mut recv).await {
        Ok(header) => header,
        Err(e) => {
            debug!(error = %e, "bad uni stream header");
            shared.drop_in();
            let _ = recv.stop(STOP.into());
            return;
        }
    };
    let id = header.track();
    let found = shared.wait_for_track(id, TRACK_WAIT).await;
    let track = match found {
        Some(track) if track.mode == header.mode() => track,
        found => {
            debug!(track = id, "uni stream for an unknown track");
            shared.drop_in();
            let _ = recv.stop(STOP.into());
            // A reliable stream is a track's whole flow: tell the app it lost it.
            if matches!(header, UniHeader::Reliable { .. }) && !shared.is_ended() {
                let message = match found {
                    Some(_) => format!(
                        "Dropped the reliable stream of track {id}: it is not a reliable track."
                    ),
                    None => format!(
                        "Dropped the reliable stream of track {id}: no track_opened for it arrived within {} s, so this session gets none of its frames.",
                        TRACK_WAIT.as_secs()
                    ),
                };
                let _ = tx.control(Event::Error {
                    code: silicon_stream_proto::codes::UNKNOWN_TRACK.to_owned(),
                    message,
                    track: Some(id),
                });
            }
            return;
        }
    };
    match header {
        UniHeader::Lossy { seq, .. } => match read_lossy_payload(&mut recv, max).await {
            Ok(payload) => {
                let event = Event::Frame {
                    track,
                    seq: Some(seq),
                    payload,
                };
                if tx.offer(event) == Offer::Full {
                    shared.drop_in();
                }
            }
            Err(e) => {
                debug!(error = %e, "lossy frame dropped");
                shared.drop_in();
                let _ = recv.stop(STOP.into());
            }
        },
        UniHeader::Reliable { .. } => loop {
            match read_record(&mut recv, max).await {
                Ok(Some(payload)) => {
                    let event = Event::Frame {
                        track: track.clone(),
                        seq: None,
                        payload,
                    };
                    if tx.frame(event).await.is_err() {
                        let _ = recv.stop(STOP.into());
                        return;
                    }
                }
                Ok(None) => return,
                Err(e) => {
                    // Above max_frame_bytes or cut off; not counted when the session ended.
                    debug!(track = track.id, error = %e, "reliable stream ended");
                    if !shared.is_ended() {
                        shared.drop_in();
                    }
                    let _ = recv.stop(STOP.into());
                    return;
                }
            }
        },
    }
}

/// Waits for the connection to close, records why, lets the readers deliver what they
/// have, then delivers [`Event::Closed`] as the last event.
pub(crate) async fn closer(shared: Arc<Shared>, readers: [JoinHandle<()>; 3], tx: EventTx) {
    let err = shared.conn.closed().await;
    shared.mark_closed(&err);
    for reader in readers {
        let _ = reader.await;
    }
    let reason = shared.settle_close(&err);
    let _ = tx.last(Event::Closed(reason));
}
