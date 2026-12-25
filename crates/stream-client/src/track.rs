//! [`Track`]: sending on one of this session's tracks.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use silicon_stream_proto::{
    ClientMsg, DATAGRAM_HEADER_LEN, Mode, TrackClosedReason, TrackInfo, UniHeader, codes,
    encode_datagram, encode_record_header,
};
use tracing::debug;

use crate::error::{Error, Result};
use crate::session::{FLUSH_TIMEOUT, Shared, unacknowledged};

/// How long one big lossy frame may take on its stream before it is abandoned.
const LOSSY_STREAM_TIMEOUT: Duration = Duration::from_secs(5);

/// This session's side of one of its tracks (no reference back to the session, so the
/// session's state can hold it without a cycle).
pub(crate) struct OwnTrack {
    pub(crate) info: Arc<TrackInfo>,
    closed: Mutex<Option<Option<TrackClosedReason>>>,
    seq: AtomicU32,
    /// The long-lived `0x02` stream of a reliable track, opened on first send.
    reliable: tokio::sync::Mutex<Option<quinn::SendStream>>,
}

impl OwnTrack {
    pub(crate) fn new(info: Arc<TrackInfo>) -> Self {
        Self {
            info,
            closed: Mutex::new(None),
            seq: AtomicU32::new(0),
            reliable: tokio::sync::Mutex::new(None),
        }
    }

    /// Marks the track closed (with the server's reason, or `None` when the session ended).
    /// True when it was open until now.
    pub(crate) fn mark_closed(&self, reason: Option<TrackClosedReason>) -> bool {
        let mut closed = self.closed.lock().unwrap_or_else(|p| p.into_inner());
        if closed.is_some() {
            return false;
        }
        *closed = Some(reason);
        true
    }

    fn closed(&self) -> Option<Option<TrackClosedReason>> {
        *self.closed.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Finishes the reliable stream, if any, and waits until the server has acknowledged
    /// everything on it.
    pub(crate) async fn finish_reliable(&self) {
        let stream = self.reliable.lock().await.take();
        if let Some(mut stream) = stream {
            let _ = stream.finish();
            let _ = stream.stopped().await;
        }
    }
}

/// One of this session's tracks, from [`SessionHandle::open_track`](crate::SessionHandle::open_track).
///
/// Cheap to clone and `Send + Sync`: clones share the track, so several tasks can send on
/// it (reliable frames from different tasks go out in the order their `send` calls get
/// the stream).
#[derive(Clone)]
pub struct Track {
    shared: Arc<Shared>,
    own: Arc<OwnTrack>,
}

impl std::fmt::Debug for Track {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Track")
            .field("id", &self.own.info.id)
            .field("name", &self.own.info.name)
            .field("mode", &self.own.info.mode)
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl Track {
    pub(crate) fn new(shared: Arc<Shared>, own: Arc<OwnTrack>) -> Self {
        Self { shared, own }
    }

    /// The track as the server announced it (`track_opened`).
    pub fn info(&self) -> &TrackInfo {
        &self.own.info
    }

    /// The server-assigned id.
    pub fn id(&self) -> u32 {
        self.own.info.id
    }

    /// The name it was opened with.
    pub fn name(&self) -> &str {
        &self.own.info.name
    }

    /// Lossy or reliable.
    pub fn mode(&self) -> Mode {
        self.own.info.mode
    }

    /// Whether the track is closed (by [`close`](Self::close), by the server, or because
    /// the session ended).
    pub fn is_closed(&self) -> bool {
        self.own.closed().is_some() || self.shared.is_ended()
    }

    fn check_open(&self) -> Result<()> {
        if let Some(reason) = self.own.closed() {
            if reason.is_none()
                && let Some(e) = self.shared.ended_error()
            {
                return Err(e);
            }
            let why = reason.map(|r| format!(" ({r})")).unwrap_or_default();
            return Err(Error::closed(format!(
                "track {} ({}) is closed{why}",
                self.id(),
                self.name()
            )));
        }
        if let Some(e) = self.shared.ended_error() {
            return Err(e);
        }
        Ok(())
    }

    /// Sends one frame to everyone else in the room.
    ///
    /// - **Lossy**: a QUIC datagram when it fits, else its own `0x01` stream. Never waits
    ///   for the network: under congestion old datagrams are dropped, and big frames beyond
    ///   a few in flight are dropped (counted in
    ///   [`SessionStats::dropped_outgoing`](crate::SessionStats)). Sequence numbers count
    ///   up per track.
    /// - **Reliable**: a record on the track's long-lived `0x02` stream; waits when QUIC
    ///   flow control says so, and never drops.
    ///
    /// Fails with [`Error::Invalid`] (`frame_too_large`) when the payload is above the
    /// session's `max_frame_bytes`, and with the close reason when the track or session is
    /// closed. If a reliable `send` future is dropped part-way, that frame is cut off (the
    /// server discards it) and the next `send` starts a new stream.
    pub async fn send(&self, payload: impl Into<Bytes>) -> Result<()> {
        let payload = payload.into();
        self.check_open()?;
        let max = self.shared.limits.max_frame_bytes;
        if payload.len() > max as usize {
            return Err(Error::invalid(
                codes::FRAME_TOO_LARGE,
                format!(
                    "the frame is {} bytes; this session's limit (max_frame_bytes) is {max} bytes",
                    payload.len()
                ),
            ));
        }
        match self.own.info.mode {
            Mode::Lossy => self.send_lossy(payload),
            Mode::Reliable => self.send_reliable(payload).await,
        }
    }

    fn send_lossy(&self, payload: Bytes) -> Result<()> {
        let track = self.id();
        let seq = self.own.seq.fetch_add(1, Ordering::Relaxed);
        let conn = &self.shared.conn;
        let fits = conn
            .max_datagram_size()
            .is_some_and(|max| DATAGRAM_HEADER_LEN + payload.len() <= max);
        if fits {
            match conn.send_datagram(encode_datagram(track, seq, &payload)) {
                Ok(()) => return Ok(()),
                Err(quinn::SendDatagramError::ConnectionLost(_)) => {
                    return Err(self
                        .shared
                        .ended_error()
                        .unwrap_or_else(|| Error::closed("the session's connection is closed")));
                }
                // The path got smaller since the check: use a stream.
                Err(e) => debug!(track, error = %e, "datagram not sent, using a stream"),
            }
        }
        let Ok(permit) = self.shared.lossy_streams.clone().try_acquire_owned() else {
            self.shared.dropped_out.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        };
        let conn = conn.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let mut stream = match tokio::time::timeout(LOSSY_STREAM_TIMEOUT, conn.open_uni()).await
            {
                Ok(Ok(stream)) => stream,
                Ok(Err(e)) => return debug!(track, error = %e, "cannot open a lossy stream"),
                Err(_) => return debug!(track, "timed out opening a lossy stream"),
            };
            let mut chunks = [UniHeader::Lossy { track, seq }.encode(), payload];
            match tokio::time::timeout(LOSSY_STREAM_TIMEOUT, stream.write_all_chunks(&mut chunks))
                .await
            {
                Ok(Ok(())) => {
                    let _ = stream.finish();
                }
                outcome => {
                    debug!(track, seq, ?outcome, "lossy frame abandoned");
                    // Reset, so the server never mistakes a cut-off frame for a whole one.
                    let _ = stream.reset(0u32.into());
                }
            }
        });
        Ok(())
    }

    async fn send_reliable(&self, payload: Bytes) -> Result<()> {
        let mut slot = self.own.reliable.lock().await;
        self.check_open()?;
        let record = Bytes::copy_from_slice(&encode_record_header(payload.len())?);
        // While writing, the stream is out of the slot: if this future is dropped part-way,
        // dropping the stream finishes it (the server sees a cut-off last frame) and the
        // next send opens a new one.
        let result = match slot.take() {
            Some(mut stream) => stream
                .write_all_chunks(&mut [record, payload])
                .await
                .map(|()| stream),
            None => {
                let mut stream = self.shared.conn.open_uni().await.map_err(|e| {
                    self.shared
                        .ended_error()
                        .unwrap_or_else(|| Error::transport("cannot open a reliable stream", e))
                })?;
                let header = UniHeader::Reliable { track: self.id() }.encode();
                stream
                    .write_all_chunks(&mut [header, record, payload])
                    .await
                    .map(|()| stream)
            }
        };
        match result {
            Ok(stream) => {
                *slot = Some(stream);
                Ok(())
            }
            Err(e) => Err(self.write_error(e)),
        }
    }

    fn write_error(&self, e: quinn::WriteError) -> Error {
        if let Some(ended) = self.shared.ended_error() {
            return ended;
        }
        match e {
            quinn::WriteError::Stopped(code) => Error::closed(format!(
                "the server stopped the stream of track {} (code {code}); the frame was not delivered",
                self.id()
            )),
            other => Error::transport(&format!("cannot send on track {}", self.id()), other),
        }
    }

    /// Closes the track: waits (up to a few seconds) until what was sent on it is
    /// acknowledged, then sends `close_track`. Others get `track_closed` (`closed`). Does
    /// nothing if the track is already closed. A timeout error means the track is closed but
    /// its last frames were not acknowledged in time. Dropping the returned future does not
    /// stop the close: it finishes in the background.
    pub async fn close(&self) -> Result<()> {
        if !self.own.mark_closed(Some(TrackClosedReason::Closed)) || self.shared.is_ended() {
            return Ok(());
        }
        // In a task: a caller that gives up waiting must not leave the track open on the
        // server, holding one of the session's track slots.
        let (shared, own, id) = (self.shared.clone(), self.own.clone(), self.id());
        let closing = tokio::spawn(async move {
            let flushed = tokio::time::timeout(FLUSH_TIMEOUT, own.finish_reliable()).await;
            shared.state().own.remove(&id);
            match shared
                .send_control(&ClientMsg::CloseTrack { track: id })
                .await
            {
                Err(_) if shared.is_ended() => Ok(()),
                Ok(()) => flushed.map_err(|_| unacknowledged()),
                other => other,
            }
        });
        // The task only fails to finish when the runtime is shutting down.
        closing
            .await
            .unwrap_or_else(|_| Err(Error::closed("the track's close was interrupted")))
    }
}
