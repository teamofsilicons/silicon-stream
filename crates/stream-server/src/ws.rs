//! The WebSocket transport (`docs/PROTOCOL.md` §8): `GET /v1/rooms/{room}/ws`, text
//! messages are control messages, binary messages are frames. Same session semantics as
//! QUIC, through the same [`Session`].

use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade, close_code};
use axum::response::Response;
use bytes::Bytes;
use futures::stream::{FuturesUnordered, SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use silicon_stream_proto::{
    ClientMsg, KickReason, MAX_CONTROL_BYTES, ServerMsg, Via, WS_CLOSE_KICKED, WS_HEADER_LEN,
    decode_control_text, decode_ws_frame, encode_control_text,
};
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Instant;
use uuid::Uuid;

use crate::SERVER_SHUTDOWN;
use crate::config::Config;
use crate::hub::Hub;
use crate::live::{Inbound, Src};
use crate::outbox::{Close, Item, Lossy, Next, Outbox, Wire};
use crate::pass_ws;
use crate::session::{Entered, Flow, Hello, Session, enter};

/// How long the writer tries to deliver its last message before closing.
pub(crate) const LAST_WORD: Duration = Duration::from_secs(1);
/// Room above `max_frame_bytes` in a binary message, so a slightly oversized frame is
/// dropped and reported instead of breaking the connection.
const OVERSIZE_SLACK: usize = 64 * 1024;

pub(crate) type Sink = SplitSink<WebSocket, Message>;
pub(crate) type Source = SplitStream<WebSocket>;

/// The largest message a client may send: a frame, or a control message (64 KiB at most).
pub(crate) fn message_limit(config: &Config) -> usize {
    (config.max_frame_bytes as usize + WS_HEADER_LEN + OVERSIZE_SLACK)
        .max(MAX_CONTROL_BYTES + OVERSIZE_SLACK)
}

/// Upgrades the request and runs the session (tracked for shutdown). `slot` is the
/// connection's place under `STREAM_MAX_CONNECTIONS`, held until the socket closes. `passed`:
/// another copy passes the connection of a client on.
pub fn upgrade(
    hub: Arc<Hub>,
    upgrade: WebSocketUpgrade,
    room: Uuid,
    slot: OwnedSemaphorePermit,
    passed: bool,
) -> Response {
    let max = message_limit(&hub.config);
    upgrade
        .max_message_size(max)
        .max_frame_size(max)
        // The default 128 KiB is held per connection, and most sessions only listen.
        .read_buffer_size(8 * 1024)
        .on_upgrade(move |socket| {
            let tracker = hub.tracker.clone();
            tracker.track_future(async move {
                run(hub, socket, room, passed).await;
                drop(slot);
            })
        })
}

enum Start {
    Hello(Hello),
    Kick(KickReason, String),
    Gone,
    Shutdown,
}

async fn run(hub: Arc<Hub>, socket: WebSocket, room: Uuid, passed: bool) {
    let (mut sink, mut source) = socket.split();
    let start = tokio::select! {
        start = tokio::time::timeout(hub.config.hello_timeout, read_hello(&mut source)) => match start {
            Ok(start) => start,
            Err(_) => Start::Kick(
                KickReason::ProtocolError,
                "No hello arrived within the hello timeout.".to_owned(),
            ),
        },
        () = hub.shutdown.cancelled() => Start::Shutdown,
    };
    let refused = match start {
        Start::Hello(hello) if hello.room != room => Close::Kick(
            KickReason::ProtocolError,
            "hello.room must be the room in the WebSocket path.".to_owned(),
        ),
        Start::Hello(hello) => {
            let out = hub.outbox(Wire::Ws);
            let pass_on = |route| pass_ws::open(hub.clone(), route, hello.clone());
            match enter(&hub, &hello, Via::Ws, &out, passed, pass_on).await {
                Entered::Joined(session) => return joined(&hub, sink, source, *session, out).await,
                Entered::PassedOn(there) => return pass_ws::run(&hub, sink, source, there).await,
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
        tracing::debug!(%room, %reason, "websocket hello refused");
    }
    last_word(&mut sink, refused).await;
}

async fn joined(
    hub: &Arc<Hub>,
    sink: Sink,
    source: Source,
    mut session: Session,
    out: Arc<Outbox>,
) {
    let writer = tokio::spawn(write_loop(sink, out.clone(), hub.config.keep_alive));
    drive(hub, source, &mut session, &out).await;
    session.end(Session::left_reason(&out));
    finish(writer).await;
}

async fn read_hello(source: &mut Source) -> Start {
    loop {
        match source.next().await {
            Some(Ok(Message::Text(text))) => {
                return match decode_control_text::<ClientMsg>(text.as_str()) {
                    Ok(msg) => match Hello::from_msg(msg) {
                        Ok(hello) => Start::Hello(hello),
                        Err(other) => Start::Kick(
                            KickReason::ProtocolError,
                            format!("The first message must be hello, not {}.", other.tag()),
                        ),
                    },
                    Err(e) => Start::Kick(KickReason::ProtocolError, e.to_string()),
                };
            }
            Some(Ok(Message::Binary(_))) => {
                return Start::Kick(
                    KickReason::ProtocolError,
                    "The first message must be a hello text message.".to_owned(),
                );
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
            Some(Ok(Message::Close(_)) | Err(_)) | None => return Start::Gone,
        }
    }
}

async fn finish(writer: tokio::task::JoinHandle<()>) {
    let _ = tokio::time::timeout(LAST_WORD * 2, writer).await;
}

async fn drive(hub: &Hub, mut source: Source, session: &mut Session, out: &Arc<Outbox>) {
    let ctx = session.ctx().clone();
    let idle_timeout = hub.config.idle_timeout;
    let mut last_seen = Instant::now();
    let mut idle_check = tokio::time::interval(hub.config.keep_alive.min(idle_timeout));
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
            _ = idle_check.tick() => {
                if last_seen.elapsed() >= idle_timeout {
                    out.close(Close::Disconnected);
                    break;
                }
            }
            msg = source.next() => {
                last_seen = Instant::now();
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        let flow = match decode_control_text::<ClientMsg>(text.as_str()) {
                            Ok(msg) => session.handle(msg).await,
                            Err(e) => Flow::Kick(KickReason::ProtocolError, e.to_string()),
                        };
                        match flow {
                            Flow::Continue => {}
                            Flow::Rearmed => expiry.as_mut().reset(session.deadline()),
                            // Not used over WebSocket (one ordered stream): close now.
                            Flow::CloseTrack(track) => session.finish_close(track),
                            Flow::Leave => {
                                out.close(Close::Leave);
                                break;
                            }
                            Flow::Kick(reason, message) => {
                                out.close(Close::Kick(reason, message));
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Binary(data))) => match decode_ws_frame(data.clone()) {
                        Ok(frame) => {
                            let _ = ctx
                                .deliver(Inbound {
                                    mode: frame.mode,
                                    track: frame.track,
                                    seq: frame.seq,
                                    payload: frame.payload,
                                    src: Src::Ws(data),
                                })
                                .await;
                            // Waiting for a room that stood still is not the client's silence.
                            last_seen = Instant::now();
                        }
                        Err(e) => {
                            out.close(Close::Kick(KickReason::ProtocolError, e.to_string()));
                            break;
                        }
                    },
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(Message::Close(_)) | Err(_)) | None => {
                        out.close(Close::Disconnected);
                        break;
                    }
                }
            }
        }
    }
}

/// Drains the outbox to the socket (flushing when the queue runs dry), pings every
/// `keep_alive`, and on close sends the last word.
///
/// While this copy may not own the room any more, the outbox gives out nothing but signs of
/// life, and frames that already wait in this program's socket buffer stay there.
async fn write_loop(mut sink: Sink, out: Arc<Outbox>, keep_alive: Duration) {
    enum Step {
        Send(Next),
        Ping,
    }
    let mut ping = tokio::time::interval_at(Instant::now() + keep_alive, keep_alive);
    // Whether everything given to the socket has been handed to the system.
    let mut clean = true;
    loop {
        let step = tokio::select! {
            next = out.next() => Step::Send(next),
            _ = ping.tick() => Step::Ping,
        };
        let sign_of_life = matches!(
            step,
            Step::Ping | Step::Send(Next::Item(Item::Control(ServerMsg::Pong { .. })))
        );
        let msg = match step {
            Step::Ping => Message::Ping(Bytes::new()),
            Step::Send(Next::Closed(close)) => {
                if clean || (out.open() && !matches!(close, Close::Lost)) {
                    last_word(&mut sink, close).await;
                }
                return;
            }
            Step::Send(Next::Item(Item::Control(msg))) => match encode_control_text(&msg) {
                Ok(text) => Message::Text(text.into()),
                Err(e) => {
                    tracing::warn!(error = %e, t = msg.tag(), "a control message could not be encoded");
                    continue;
                }
            },
            Step::Send(
                Next::Item(Item::Reliable { data, .. }) | Next::Lossy(Lossy { data, .. }),
            ) => Message::Binary(data),
        };
        let sent = if sign_of_life && !out.open() {
            // The room stands still, but the client should see that somebody is there. Not
            // behind frames that wait in the socket buffer: this would send them.
            if !clean {
                continue;
            }
            tokio::select! {
                sent = sink.send(msg) => sent.map(|()| true),
                () = out.closed() => {
                    clean = false;
                    continue;
                }
            }
        } else {
            clean = false;
            tokio::select! {
                sent = out.write(async {
                    sink.feed(msg).await?;
                    if out.is_empty() { sink.flush().await.map(|()| true) } else { Ok(false) }
                }) => sent,
                () = out.closed() => continue,
            }
        };
        match sent {
            Ok(flushed) => clean = flushed,
            Err(_) => {
                out.close(Close::Disconnected);
                return;
            }
        }
    }
}

pub(crate) async fn last_word(sink: &mut Sink, close: Close) {
    let (msg, code, reason) = match close {
        Close::Kick(reason, message) => (
            Some(ServerMsg::kicked(reason, message)),
            WS_CLOSE_KICKED,
            reason.as_str(),
        ),
        Close::Shutdown | Close::Lost => (
            Some(ServerMsg::error(
                SERVER_SHUTDOWN,
                "The server is shutting down; connect again in a moment.",
            )),
            close_code::AWAY,
            SERVER_SHUTDOWN,
        ),
        Close::Leave => (None, close_code::NORMAL, ""),
        Close::Disconnected => {
            let _ = tokio::time::timeout(LAST_WORD, sink.close()).await;
            return;
        }
    };
    let _ = tokio::time::timeout(LAST_WORD, async {
        if let Some(text) = msg.and_then(|m| encode_control_text(&m).ok()) {
            sink.send(Message::Text(text.into())).await?;
        }
        sink.send(Message::Close(Some(CloseFrame {
            code,
            reason: reason.into(),
        })))
        .await?;
        sink.close().await
    })
    .await;
}
