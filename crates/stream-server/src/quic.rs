//! The QUIC transport (`docs/PROTOCOL.md` §5): one connection = one session.
//!
//! Per connection: the connection task reads datagrams and accepts uni streams, a control
//! reader task decodes control messages (length-prefixed reads are not cancel-safe, so they
//! get their own task feeding a small bounded channel), one task per incoming uni stream,
//! and one writer task that drains the session's [`Outbox`] (ordered and lossy queues
//! concurrently, so lossy frames never wait behind a reliable write).
//!
//! Stream credit: the writer keeps one uni stream open per reliable track it forwards to
//! the listener (a room has at most `MAX_RELIABLE_TRACKS_PER_ROOM`, and clients allow
//! `MIN_SERVER_UNI_STREAMS`). A listener that still gives no credit for a new reliable
//! stream within `uni_stream_timeout` is kicked `too_slow`; a lossy frame that finds no
//! credit is dropped instead of waiting.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use quinn::{Connection, RecvStream, SendDatagramError, SendStream, VarInt, WriteError};
use silicon_stream_proto::{
    ClientMsg, KIND_LOSSY, KickReason, MIN_SERVER_UNI_STREAMS, Mode, ProtoError, QUIC_CLOSE_KICKED,
    QUIC_CLOSE_NORMAL, ServerMsg, UniHeader, Via, decode_datagram, encode_record_header,
    read_control, read_lossy_payload, read_record, read_uni_header, write_control,
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::SERVER_SHUTDOWN;
use crate::config::Config;
use crate::hub::Hub;
use crate::live::{Dropped, Inbound, Src};
use crate::outbox::{Close, Item, Lossy, Next, Outbox, Wire};
use crate::pass_quic;
use crate::proof::CopySecret;
use crate::session::{Entered, Flow, Hello, Session, SessionCtx, StreamGuard, enter};
use crate::socket::Wakefulness;
use crate::tls;

/// How long the writer tries to deliver its last message (`kicked`) before closing.
pub(crate) const LAST_WORD: Duration = Duration::from_secs(1);
/// Concurrent uni streams a joined client may open (one per reliable track it sends on, plus
/// a few for lossy frames too big for a datagram). Comfortably above
/// `max_tracks_per_session`; granted only after `hello` is accepted (see
/// [`grant_authenticated_window`]). Before that the limit is 0.
const MAX_CLIENT_UNI_STREAMS: u32 = 128;
/// Uni-stream credit a connection has before `hello` is accepted: none. quinn buffers a
/// peer's uni-stream data up to the advertised credit before the application accepts the
/// stream, so an unauthenticated peer must not be able to open any (otherwise it could pin
/// hundreds of MiB per connection for the whole hello window).
const PRE_HELLO_UNI_STREAMS: u32 = 0;
/// Connection receive window before `hello`: only the hello itself has to fit (one control
/// message is at most 64 KiB plus its 4-byte length prefix).
const PRE_HELLO_RECEIVE_WINDOW: u64 = 128 * 1024;
/// Smallest per-stream / connection receive window a joined connection gets, whatever
/// `max_frame_bytes` is.
const MIN_RECEIVE_WINDOW: u64 = 1024 * 1024;
/// Application code used to stop a stream the server will not read.
pub(crate) const STOP_REJECTED: VarInt = VarInt::from_u32(1);
/// Control messages decoded ahead of the connection task.
const CONTROL_BACKLOG: usize = 8;
/// Longest a `close_track` or `leave` waits for the uni streams carrying frames sent before
/// it.
const CLOSE_GRACE: Duration = Duration::from_secs(1);
/// Shortest and longest quiet time a close waits for streams that may still be arriving.
const SETTLE_MIN: Duration = Duration::from_millis(25);
const SETTLE_MAX: Duration = Duration::from_millis(250);
/// Datagrams quinn holds per connection. Small, because it only drops by size: a slow
/// listener's backlog belongs in the outbox, which drops by age too.
pub(crate) const DATAGRAM_SEND_BUFFER: usize = 32 * 1024;

/// Binds the QUIC endpoint.
pub fn endpoint(
    config: &Config,
    certs: Arc<tls::CertStore>,
    awake: Arc<Wakefulness>,
) -> anyhow::Result<quinn::Endpoint> {
    let mut transport = quinn::TransportConfig::default();
    // The control stream is the only bidirectional stream; further ones are never accepted.
    transport.max_concurrent_bidi_streams(VarInt::from_u32(1));
    // No uni-stream credit, and a small *connection* receive window (enough for the hello),
    // until the hello is accepted; a joined session's real limits are set on the connection
    // by `grant_authenticated_window`. quinn buffers a peer's stream data up to the advertised
    // flow-control credit before the application ever accepts the stream, so without this an
    // unauthenticated peer could pin hundreds of MiB per connection for the whole hello
    // window. The connection window is the aggregate cap across all of a connection's streams,
    // so the per-stream window can be generous without weakening the pre-hello bound.
    let (_, stream_window) = authenticated_windows(config);
    transport.max_concurrent_uni_streams(VarInt::from_u32(PRE_HELLO_UNI_STREAMS));
    transport.receive_window(VarInt::from_u64(PRE_HELLO_RECEIVE_WINDOW).expect("fits VarInt"));
    transport.stream_receive_window(stream_window);
    transport.keep_alive_interval(Some(config.keep_alive));
    transport.max_idle_timeout(Some(quinn::IdleTimeout::try_from(config.idle_timeout)?));
    transport.datagram_send_buffer_size(DATAGRAM_SEND_BUFFER);
    let copies = config.database_url.is_some();
    let server = tls::quic_server_config(certs, transport, copies)?;
    let keys = config.copy_secret.as_ref().and_then(CopySecret::quic_keys);
    let endpoint = crate::socket::endpoint(server, config.quic_addr, awake, keys).map_err(|e| {
        anyhow::anyhow!(
            "binding QUIC to {} (STREAM_QUIC_ADDR): {e}",
            config.quic_addr
        )
    })?;
    Ok(endpoint)
}

/// The whole-connection and per-stream receive windows a joined connection gets. The
/// connection window bounds the total inbound data quinn buffers for the connection,
/// whatever the stream count, so a joined sender cannot pin more than this however many
/// streams it opens. The per-stream window paces one stream; it is set once at the endpoint
/// (there is no public post-handshake setter) and is safe to make generous because the
/// connection window — tiny until `hello` is accepted — is the binding cap.
pub(crate) fn authenticated_windows(config: &Config) -> (VarInt, VarInt) {
    let frame = u64::from(config.max_frame_bytes);
    // One frame, plus its record header and some slack, fits one stream without stalling.
    let stream = frame.saturating_add(64 * 1024).max(MIN_RECEIVE_WINDOW);
    // Room for a handful of streams in flight at once, capped so a single connection's
    // inbound buffer stays bounded whatever the stream count.
    let connection = stream.saturating_mul(4);
    let clamp = |v: u64| VarInt::from_u64(v).unwrap_or(VarInt::MAX);
    (clamp(connection), clamp(stream))
}

/// After `hello` is accepted, gives the connection its real uni-stream credit and a bounded
/// connection receive window (both were kept tiny until now; see [`endpoint`]).
pub(crate) fn grant_authenticated_window(conn: &Connection, config: &Config) {
    let (connection, _stream) = authenticated_windows(config);
    conn.set_receive_window(connection);
    conn.set_max_concurrent_uni_streams(VarInt::from_u32(MAX_CLIENT_UNI_STREAMS));
}

/// Accepts connections until shutdown.
pub async fn serve(hub: Arc<Hub>, endpoint: quinn::Endpoint) {
    loop {
        let incoming = tokio::select! {
            () = hub.shutdown.cancelled() => return,
            incoming = endpoint.accept() => match incoming {
                Some(incoming) => incoming,
                None => return,
            },
        };
        // Refused before the handshake: no TLS and no token work for it.
        let Some(slot) = hub.connection_slot() else {
            tracing::debug!(remote = %incoming.remote_address(), "connection limit reached: QUIC connection refused");
            incoming.refuse();
            continue;
        };
        let hub2 = hub.clone();
        hub.tracker.spawn(async move {
            connection(hub2, incoming).await;
            drop(slot);
        });
    }
}

enum Start {
    Hello(Hello),
    Kick(KickReason, String),
    Gone,
    Shutdown,
}

async fn connection(hub: Arc<Hub>, incoming: quinn::Incoming) {
    let remote = incoming.remote_address();
    let conn = match incoming.await {
        Ok(conn) => conn,
        Err(e) => {
            tracing::debug!(%remote, error = %e, "QUIC handshake failed");
            return;
        }
    };
    let deadline = tokio::time::Instant::now() + hub.config.hello_timeout;
    let passed = pass_quic::is_from_copy(&conn);
    let accepted = tokio::select! {
        r = tokio::time::timeout_at(deadline, conn.accept_bi()) => r,
        () = hub.shutdown.cancelled() => {
            conn.close(VarInt::from_u32(QUIC_CLOSE_NORMAL), SERVER_SHUTDOWN.as_bytes());
            return;
        }
    };
    let (mut send, mut recv) = match accepted {
        Ok(Ok(streams)) => streams,
        Ok(Err(_)) => return,
        Err(_) => {
            conn.close(
                VarInt::from_u32(QUIC_CLOSE_KICKED),
                KickReason::ProtocolError.as_str().as_bytes(),
            );
            return;
        }
    };
    if passed && !pass_quic::is_proven(&hub, &conn, &mut recv, deadline).await {
        tracing::warn!(%remote, "a connection with a wrong proof of coming from another copy was closed");
        conn.close(
            VarInt::from_u32(QUIC_CLOSE_KICKED),
            KickReason::Unauthorized.as_str().as_bytes(),
        );
        return;
    }
    let start = tokio::select! {
        start = read_hello(&mut recv, deadline) => start,
        () = hub.shutdown.cancelled() => Start::Shutdown,
    };
    let refused = match start {
        Start::Hello(hello) => {
            let out = hub.outbox(Wire::Quic);
            let pass_on = |route| pass_quic::open(hub.clone(), route, hello.clone());
            match enter(&hub, &hello, Via::Quic, &out, passed, pass_on).await {
                Entered::Joined(session) => {
                    // The hello is accepted: now (and only now) give the connection uni-stream
                    // credit and a bounded receive window for its frames.
                    grant_authenticated_window(&conn, &hub.config);
                    return joined(&hub, conn, (send, recv), *session, out, passed).await;
                }
                Entered::PassedOn(there) => {
                    return pass_quic::run(&hub, conn, (send, recv), there).await;
                }
                // Shutdown closed the rooms while the hello was being verified: that is not a
                // refusal, the client should reconnect (not `not_found`).
                Entered::Refused(_) if hub.shutdown.is_cancelled() => Close::Shutdown,
                Entered::Refused(close) => close,
            }
        }
        Start::Kick(reason, message) => Close::Kick(reason, message),
        Start::Gone => Close::Disconnected,
        Start::Shutdown => Close::Shutdown,
    };
    if let Close::Kick(reason, _) = &refused {
        tracing::debug!(%remote, %reason, "hello refused");
    }
    last_word(&conn, &mut send, refused).await;
}

/// Runs a session that joined its room on this copy (`passed`: its client is connected to
/// another copy, which passes everything on).
async fn joined(
    hub: &Hub,
    conn: Connection,
    (send, recv): (SendStream, RecvStream),
    mut session: Session,
    out: Arc<Outbox>,
    passed: bool,
) {
    out.on_lost({
        let conn = conn.clone();
        move || {
            conn.close(
                VarInt::from_u32(QUIC_CLOSE_NORMAL),
                SERVER_SHUTDOWN.as_bytes(),
            )
        }
    });
    let writer = tokio::spawn(write_loop(
        conn.clone(),
        send,
        out.clone(),
        hub.config.uni_stream_timeout,
        hub.config.lossy_queue_bytes,
    ));
    drive(&conn, recv, &mut session, &out, passed).await;
    session.end(Session::left_reason(&out));
    finish(writer).await;
}

async fn read_hello(recv: &mut RecvStream, deadline: tokio::time::Instant) -> Start {
    match tokio::time::timeout_at(deadline, read_control::<ClientMsg, _>(recv)).await {
        Err(_) => Start::Kick(
            KickReason::ProtocolError,
            "No hello arrived within the hello timeout.".to_owned(),
        ),
        Ok(Ok(Some(msg))) => match Hello::from_msg(msg) {
            Ok(hello) => Start::Hello(hello),
            Err(other) => Start::Kick(
                KickReason::ProtocolError,
                format!("The first message must be hello, not {}.", other.tag()),
            ),
        },
        Ok(Ok(None)) | Ok(Err(ProtoError::Io(_))) => Start::Gone,
        Ok(Err(e)) => Start::Kick(KickReason::ProtocolError, e.to_string()),
    }
}

async fn finish(writer: tokio::task::JoinHandle<()>) {
    let _ = tokio::time::timeout(LAST_WORD * 2, writer).await;
}

/// Runs a joined session until it ends; the outbox's close reason says how.
///
/// QUIC does not order the control stream with the uni streams, so a `close_track` or
/// `leave` can be read before frames the client sent ahead of it. A closed track therefore
/// stays open for frames until its streams are read ([`SessionCtx::drained`], bounded by
/// [`CLOSE_GRACE`]); `leave` likewise reads the streams still coming in before the session
/// ends.
async fn drive(
    conn: &Connection,
    recv: RecvStream,
    session: &mut Session,
    out: &Arc<Outbox>,
    passed: bool,
) {
    // Another copy between the client and this one makes streams overtake each other more.
    let settle = |conn| if passed { SETTLE_MAX } else { settle(conn) };
    let ctx = session.ctx().clone();
    let (tx, mut control) = mpsc::channel(CONTROL_BACKLOG);
    let reader = tokio::spawn(read_controls(recv, tx));
    let mut streams = JoinSet::new();
    let mut closing = FuturesUnordered::new();
    let mut pending: HashSet<u32> = HashSet::new();
    let mut leaving = false;
    let mut authority = session.authority_timer();
    let mut checking = FuturesUnordered::new();
    let expiry = tokio::time::sleep_until(session.deadline());
    tokio::pin!(expiry);
    loop {
        tokio::select! {
            biased;
            () = out.closed() => break,
            _ = authority.tick(), if checking.is_empty() => checking.push(session.check_authority()),
            Some((token, allowed)) = checking.next(), if !checking.is_empty() => {
                if !allowed && session.uses(&token) {
                    out.close(Close::Kick(KickReason::Unauthorized, "Stream access could not be confirmed.".to_owned()));
                    break;
                }
            }
            () = &mut expiry => {
                out.close(Close::Kick(
                    KickReason::TokenExpired,
                    "The access token expired and no reauth with a fresh one came in time.".to_owned(),
                ));
                break;
            }
            Some(track) = closing.next(), if !closing.is_empty() => {
                pending.remove(&track);
                session.finish_close(track);
            }
            msg = control.recv() => match msg {
                Some(Ok(Some(msg))) => match session.handle(msg).await {
                    Flow::Continue => {}
                    Flow::Rearmed => expiry.as_mut().reset(session.deadline()),
                    Flow::CloseTrack(track) => {
                        pending.insert(track);
                        let (ctx, settle) = (ctx.clone(), settle(conn));
                        let deadline = tokio::time::Instant::now() + CLOSE_GRACE;
                        closing.push(async move {
                            ctx.drained(Some(track), settle, deadline).await;
                            track
                        });
                    }
                    Flow::Leave => {
                        leaving = true;
                        break;
                    }
                    Flow::Kick(reason, message) => {
                        out.close(Close::Kick(reason, message));
                        break;
                    }
                },
                Some(Err(ProtoError::Io(_)) | Ok(None)) | None => {
                    out.close(ended(conn, passed));
                    break;
                }
                Some(Err(e)) => {
                    out.close(Close::Kick(KickReason::ProtocolError, e.to_string()));
                    break;
                }
            },
            datagram = conn.read_datagram() => match datagram {
                Ok(data) => datagram_frame(&ctx, data),
                Err(_) => {
                    out.close(ended(conn, passed));
                    break;
                }
            },
            stream = conn.accept_uni() => match stream {
                Ok(stream) => {
                    streams.spawn(read_uni(ctx.clone(), stream, ctx.stream()));
                }
                Err(_) => {
                    out.close(ended(conn, passed));
                    break;
                }
            },
            Some(_) = streams.join_next(), if !streams.is_empty() => {}
        }
    }
    reader.abort();
    if leaving {
        // Frames sent before `leave` may still be arriving on uni streams: read them (the
        // connection stays open until the outbox closes below), briefly.
        let drained = ctx.drained(
            None,
            settle(conn),
            tokio::time::Instant::now() + CLOSE_GRACE,
        );
        tokio::pin!(drained);
        loop {
            tokio::select! {
                biased;
                // Kicked meanwhile (e.g. the room was deleted): that is how it ends.
                () = out.closed() => break,
                () = &mut drained => break,
                datagram = conn.read_datagram() => match datagram {
                    Ok(data) => datagram_frame(&ctx, data),
                    Err(_) => break,
                },
                stream = conn.accept_uni() => match stream {
                    Ok(stream) => {
                        streams.spawn(read_uni(ctx.clone(), stream, ctx.stream()));
                    }
                    Err(_) => break,
                },
                Some(_) = streams.join_next(), if !streams.is_empty() => {}
            }
        }
    }
    // Tracks the client closed whose wait did not end: close them now, as it asked
    // (`track_closed` `closed` rather than `left`).
    for track in pending {
        session.finish_close(track);
    }
    if leaving {
        out.close(Close::Leave);
    }
}

/// How a connection that broke off ended. The copy that passes a slow client on closes its
/// connection to this one with the reason the client gets.
fn ended(conn: &Connection, passed: bool) -> Close {
    match conn.close_reason() {
        Some(quinn::ConnectionError::ApplicationClosed(close))
            if passed
                && close.error_code == VarInt::from_u32(QUIC_CLOSE_KICKED)
                && close.reason[..] == *KickReason::TooSlow.as_str().as_bytes() =>
        {
            let message = "The session gave the server no stream credit in time.";
            Close::Kick(KickReason::TooSlow, message.to_owned())
        }
        _ => Close::Disconnected,
    }
}

/// How long a close waits after the last stream activity, for streams still on their way:
/// about one round trip, within bounds.
fn settle(conn: &Connection) -> Duration {
    conn.rtt().clamp(SETTLE_MIN, SETTLE_MAX)
}

async fn read_controls(
    mut recv: RecvStream,
    tx: mpsc::Sender<Result<Option<ClientMsg>, ProtoError>>,
) {
    loop {
        let msg = read_control::<ClientMsg, _>(&mut recv).await;
        let last = !matches!(msg, Ok(Some(_)));
        if tx.send(msg).await.is_err() || last {
            return;
        }
    }
}

fn datagram_frame(ctx: &SessionCtx, data: Bytes) {
    // Shorter than the 8-byte header: not a frame at all.
    let Ok(frame) = decode_datagram(data.clone()) else {
        return;
    };
    let _ = ctx.frame(Inbound {
        mode: Mode::Lossy,
        track: frame.track,
        seq: frame.seq,
        payload: frame.payload,
        src: Src::Datagram(data),
    });
}

/// Reads one incoming uni stream: a lossy frame (`0x01`) or a reliable track (`0x02`).
/// `guard` counts it in the session until it ends.
async fn read_uni(ctx: Arc<SessionCtx>, mut recv: RecvStream, mut guard: StreamGuard) {
    let Ok(header) = read_uni_header(&mut recv).await else {
        let _ = recv.stop(STOP_REJECTED);
        return;
    };
    let (track, mode, max) = (header.track(), header.mode(), ctx.max_frame_bytes());
    if !guard.header(track, mode) {
        tracing::debug!(track, %mode, "too many uni streams of this session being read: stream stopped");
        let _ = recv.stop(STOP_REJECTED);
        return;
    }
    if ctx.check(track, mode).is_err() {
        let _ = recv.stop(STOP_REJECTED);
        return;
    }
    match header {
        UniHeader::Lossy { seq, .. } => match read_lossy_payload(&mut recv, max).await {
            Ok(payload) => {
                let _ = ctx.frame(Inbound {
                    mode,
                    track,
                    seq,
                    payload,
                    src: Src::Plain,
                });
            }
            Err(ProtoError::FrameTooLarge { len, .. }) => {
                let _ = recv.stop(STOP_REJECTED);
                ctx.report(track, mode, Dropped::TooLarge { len, max });
            }
            Err(_) => {}
        },
        UniHeader::Reliable { .. } => loop {
            match read_record(&mut recv, max).await {
                Ok(Some(payload)) => {
                    let frame = Inbound {
                        mode,
                        track,
                        seq: 0,
                        payload,
                        src: Src::Plain,
                    };
                    // The track closed or send was revoked: stop reading the stream.
                    if ctx.deliver(frame).await.is_err() {
                        let _ = recv.stop(STOP_REJECTED);
                        return;
                    }
                }
                Ok(None) => return,
                Err(ProtoError::FrameTooLarge { len, .. }) => {
                    let _ = recv.stop(STOP_REJECTED);
                    ctx.report(track, mode, Dropped::TooLarge { len, max });
                    return;
                }
                Err(_) => return,
            }
        },
    }
}

/// Why a write did not happen.
enum Fail {
    /// The connection is gone (or the peer misbehaved beyond repair).
    Gone,
    /// The listener gave no stream credit in time: kick it `too_slow` with this message.
    NoCredit(String),
}

/// What the ordered writer keeps per connection.
struct Writer {
    conn: Connection,
    control: SendStream,
    /// The open stream of each reliable track forwarded to this listener.
    reliable: HashMap<u32, SendStream>,
    out: Arc<Outbox>,
    credit_timeout: Duration,
}

/// Drains the outbox to the connection; on close, sends the last word and closes.
///
/// Two loops share the task: one writes control messages and reliable frames in order (a
/// reliable write may wait for the listener's flow control), the other sends lossy frames
/// as they come, so a slow listener's big reliable frame never holds back its datagrams.
async fn write_loop(
    conn: Connection,
    control: SendStream,
    out: Arc<Outbox>,
    credit_timeout: Duration,
    lossy_budget: usize,
) {
    let w = Writer {
        conn: conn.clone(),
        control,
        reliable: HashMap::new(),
        out: out.clone(),
        credit_timeout,
    };
    tokio::join!(w.run(), lossy_loop(conn, out, lossy_budget));
}

impl Writer {
    async fn run(mut self) {
        loop {
            let next = self.out.next_ordered().await;
            if let Next::Closed(close) = next {
                if self.out.open() && !matches!(close, Close::Lost) {
                    last_word(&self.conn, &mut self.control, close).await;
                } else {
                    // Another copy may run the room already: what still waits in this
                    // connection must not go out, and a closed connection drops it.
                    let (code, reason) = close_code(&close);
                    self.conn.close(VarInt::from_u32(code), reason.as_bytes());
                }
                return;
            }
            let out = self.out.clone();
            let sent = tokio::select! {
                sent = out.write(self.send(next)) => sent,
                // A kick while a write waits on flow control: abandon it and close.
                () = out.closed() => continue,
            };
            match sent {
                Ok(()) => {}
                Err(Fail::NoCredit(message)) => {
                    self.out.close(Close::Kick(KickReason::TooSlow, message));
                }
                Err(Fail::Gone) => {
                    self.out.close(Close::Disconnected);
                    self.conn.close(VarInt::from_u32(QUIC_CLOSE_NORMAL), b"");
                    return;
                }
            }
        }
    }

    async fn send(&mut self, next: Next) -> Result<(), Fail> {
        match next {
            Next::Closed(_) | Next::Lossy(_) => Ok(()),
            Next::Item(Item::Control(msg)) => {
                write_control(&mut self.control, &msg)
                    .await
                    .map_err(|_| Fail::Gone)?;
                if let ServerMsg::TrackClosed { track, .. } = msg
                    && let Some(mut stream) = self.reliable.remove(&track)
                {
                    let _ = stream.finish();
                }
                Ok(())
            }
            Next::Item(Item::Reliable { track, data }) => self.reliable(track, data).await,
        }
    }

    async fn reliable(&mut self, track: u32, data: Bytes) -> Result<(), Fail> {
        let stream = match self.reliable.entry(track) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(v) => {
                let opened = tokio::time::timeout(self.credit_timeout, self.conn.open_uni())
                    .await
                    .map_err(|_| {
                        Fail::NoCredit(format!(
                            "The session gave the server no unidirectional stream credit for {} s (allow at least {MIN_SERVER_UNI_STREAMS} concurrent streams and keep reading them).",
                            self.credit_timeout.as_secs()
                        ))
                    })?;
                let mut stream = opened.map_err(|_| Fail::Gone)?;
                match stream
                    .write_all(&UniHeader::Reliable { track }.encode())
                    .await
                {
                    Ok(()) => v.insert(stream),
                    Err(e) => return refuse(&self.out, e, track),
                }
            }
        };
        let header = encode_record_header(data.len()).map_err(|_| Fail::Gone)?;
        let written = match stream.write_all(&header).await {
            Ok(()) => stream.write_chunk(data).await,
            Err(e) => Err(e),
        };
        match written {
            Ok(()) => Ok(()),
            Err(e) => {
                self.reliable.remove(&track);
                refuse(&self.out, e, track)
            }
        }
    }
}

/// Sends lossy frames as they are queued: as datagrams when they fit, else each on its own
/// uni stream. Stream writes run concurrently (a lossy frame never waits behind another),
/// holding at most `budget` bytes; a frame over the budget, or without stream credit right
/// now, is dropped and counted. A datagram waits here for room in quinn's buffer, so newer
/// frames wait in the outbox.
pub(crate) async fn lossy_loop(conn: Connection, out: Arc<Outbox>, budget: usize) {
    let mut writing = FuturesUnordered::new();
    let mut held = 0usize;
    let mut datagram: Option<Bytes> = None;
    loop {
        let data = tokio::select! {
            biased;
            () = out.closed() => return,
            Some(done) = writing.next(), if !writing.is_empty() => {
                let (len, written): (usize, Result<(), Fail>) = done;
                held -= len;
                if written.is_err() {
                    gone(&conn, &out);
                    return;
                }
                continue;
            }
            sent = out.write(conn.send_datagram_wait(datagram.clone().unwrap_or_default())), if datagram.is_some() => {
                let data = datagram.take().unwrap_or_default();
                match sent {
                    Ok(()) => continue,
                    Err(SendDatagramError::ConnectionLost(_)) => {
                        gone(&conn, &out);
                        return;
                    }
                    // Too large after all (the path MTU shrank) or unsupported: use a stream.
                    Err(_) => data,
                }
            }
            next = out.next_lossy(), if datagram.is_none() => match next {
                Next::Lossy(Lossy { data, .. }) => {
                    if conn.max_datagram_size().is_some_and(|max| data.len() <= max) {
                        datagram = Some(data);
                        continue;
                    }
                    data
                }
                Next::Closed(_) => return,
                Next::Item(_) => continue,
            },
        };
        let len = data.len();
        if held > 0 && held + len > budget {
            out.count_dropped();
            continue;
        }
        // A lossy frame never waits for stream credit: without it, the frame is dropped.
        let stream = match conn.open_uni().now_or_never() {
            Some(Ok(stream)) => stream,
            Some(Err(_)) => {
                gone(&conn, &out);
                return;
            }
            None => {
                out.count_dropped();
                continue;
            }
        };
        held += len;
        let out = &out;
        writing.push(async move { (len, out.write(lossy_stream(stream, data)).await) });
    }
}

/// Writes one lossy frame on its own stream: `0x01` followed by the datagram encoding.
async fn lossy_stream(mut stream: SendStream, data: Bytes) -> Result<(), Fail> {
    let written = match stream.write_all(&[KIND_LOSSY]).await {
        Ok(()) => stream.write_chunk(data).await,
        Err(e) => Err(e),
    };
    match written {
        Ok(()) => {
            let _ = stream.finish();
            Ok(())
        }
        Err(WriteError::Stopped(_)) => Ok(()),
        Err(_) => Err(Fail::Gone),
    }
}

/// The connection is gone: end the session quietly.
fn gone(conn: &Connection, out: &Outbox) {
    out.close(Close::Disconnected);
    conn.close(VarInt::from_u32(QUIC_CLOSE_NORMAL), b"");
}

/// The listener stopped a reliable stream: it does not want that track. Stop sending it
/// (and stop queueing it) until the track closes.
fn refuse(out: &Outbox, e: WriteError, track: u32) -> Result<(), Fail> {
    match e {
        WriteError::Stopped(_) => {
            tracing::debug!(track, "the listener stopped a reliable track's stream");
            out.refuse(track);
            Ok(())
        }
        _ => Err(Fail::Gone),
    }
}

/// The code and reason a connection is closed with.
fn close_code(close: &Close) -> (u32, &'static str) {
    match close {
        Close::Kick(reason, _) => (QUIC_CLOSE_KICKED, reason.as_str()),
        Close::Shutdown | Close::Lost => (QUIC_CLOSE_NORMAL, SERVER_SHUTDOWN),
        Close::Leave | Close::Disconnected => (QUIC_CLOSE_NORMAL, ""),
    }
}

pub(crate) async fn last_word(conn: &Connection, control: &mut SendStream, close: Close) {
    let (code, reason) = close_code(&close);
    let msg = match close {
        Close::Kick(reason, message) => Some(ServerMsg::kicked(reason, message)),
        Close::Shutdown | Close::Lost => Some(ServerMsg::error(
            SERVER_SHUTDOWN,
            "The server is shutting down; connect again in a moment.",
        )),
        Close::Leave | Close::Disconnected => None,
    };
    if let Some(msg) = msg {
        let _ = tokio::time::timeout(LAST_WORD, async {
            write_control(control, &msg).await.ok()?;
            control.finish().ok()?;
            // Resolves once the peer has acknowledged everything on the control stream.
            control.stopped().await.ok()
        })
        .await;
    }
    conn.close(VarInt::from_u32(code), reason.as_bytes());
}
