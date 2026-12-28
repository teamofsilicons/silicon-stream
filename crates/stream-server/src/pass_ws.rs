//! A WebSocket for a room that another copy runs: this copy opens one to that copy and passes
//! every message on, both ways, one at a time. It keeps nothing: when one side is slow, the
//! other side waits (or its queue at the room's home drops frames), as without a copy between.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::extract::ws::{CloseFrame, Message};
use bytes::Bytes;
use futures::{FutureExt, SinkExt, StreamExt};
use silicon_stream_proto::{ClientMsg, ServerMsg, decode_control_text, encode_control_text};
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{self as ts};

use crate::SERVER_SHUTDOWN;
use crate::cluster::{Route, Watch};
use crate::hub::Hub;
use crate::outbox::Close;
use crate::session::Hello;
use crate::ws::{LAST_WORD, Sink, Source, last_word, message_limit};

/// How long the other copy may take to accept the connection, and to answer the hello (it asks
/// Accounts and Organizations meanwhile).
pub const CONNECT: Duration = Duration::from_secs(2);
pub const FIRST_ANSWER: Duration = Duration::from_secs(30);
/// Largest message of the other copy: a frame, or a `welcome` with everybody in the room.
const LARGEST: usize = 16 * 1024 * 1024;

/// The session at the copy that runs the room.
pub struct There {
    socket: WebSocketStream<TcpStream>,
    /// What it answered to the hello.
    first: ts::Message,
    watch: Watch,
}

/// Opens a connection to the room's home and says hello there. `None`: it is not there, or no
/// longer the home.
pub async fn open(hub: Arc<Hub>, route: Route, hello: Hello) -> Option<There> {
    let cluster = hub.cluster.clone()?;
    let path = format!("/v1/rooms/{}/ws", hello.room);
    let mut request = format!("ws://{}{path}", route.peer.http)
        .into_client_request()
        .ok()?;
    let (name, proof) = crate::pass_http::upgrade_proof(&cluster, route.peer.id, &path)?;
    request.headers_mut().insert(name, proof);
    let largest = Some(LARGEST.max(message_limit(&hub.config)));
    let config = WebSocketConfig::default()
        .max_message_size(largest)
        .max_frame_size(largest)
        .read_buffer_size(8 * 1024);
    let connect = async {
        let tcp = TcpStream::connect(route.peer.http).await.ok()?;
        let _ = tcp.set_nodelay(true);
        let opened = tokio_tungstenite::client_async_with_config(request, tcp, Some(config)).await;
        opened.map(|(socket, _)| socket).ok()
    };
    let mut socket = tokio::time::timeout(CONNECT, connect).await.ok()??;
    let watch = cluster.watch(route, hello.room);
    let hello = encode_control_text(&ClientMsg::Hello {
        token: hello.token,
        room: hello.room,
        receive: hello.receive,
        client: hello.client,
    });
    let answer = async {
        socket
            .send(ts::Message::Text(hello.ok()?.into()))
            .await
            .ok()?;
        loop {
            match socket.next().await?.ok()? {
                ts::Message::Ping(_) | ts::Message::Pong(_) => {}
                other => return Some(other),
            }
        }
    };
    let first = tokio::time::timeout(FIRST_ANSWER, answer).await.ok()??;
    match &first {
        ts::Message::Text(text) if is_shutdown(text) => None,
        ts::Message::Text(_) => Some(There {
            socket,
            first,
            watch,
        }),
        _ => None,
    }
}

fn is_shutdown(text: &str) -> bool {
    matches!(
        decode_control_text::<ServerMsg>(text),
        Ok(ServerMsg::Error { code, .. }) if code == SERVER_SHUTDOWN
    )
}

enum End {
    /// The client is gone.
    Client,
    /// The other copy closed the connection, with this.
    Closed(Option<ts::protocol::CloseFrame>),
    /// The other copy is gone, or no longer the room's home.
    Home,
    /// This copy is stopping.
    Stopping,
}

/// Passes messages on until one side ends.
pub async fn run(hub: &Arc<Hub>, mut sink: Sink, mut source: Source, there: There) {
    let There {
        socket,
        first,
        watch,
    } = there;
    // The gate is enough here: this program holds back what it has not given to the system.
    let gate = watch.gate.clone();
    let passing = watch.passes_on({
        let gate = gate.clone();
        move || gate.end()
    });
    let (mut to_home, mut from_home) = socket.split();
    // Whether everything given to the client's socket has also been sent.
    let clean = AtomicBool::new(true);
    let end = {
        let up = async {
            loop {
                // Pings are answered by every client, so silence means it is gone.
                let next = tokio::time::timeout(hub.config.idle_timeout, source.next()).await;
                let msg = match next {
                    Ok(Some(Ok(Message::Text(text)))) => {
                        ts::Message::Text(text.as_str().to_owned().into())
                    }
                    Ok(Some(Ok(Message::Binary(data)))) => ts::Message::Binary(data),
                    Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
                    Err(_) | Ok(None | Some(Err(_) | Ok(Message::Close(_)))) => return End::Client,
                };
                if to_home.send(msg).await.is_err() {
                    // Why is read by the other direction.
                    std::future::pending::<()>().await;
                }
            }
        };
        let down = async {
            let keep_alive = hub.config.keep_alive;
            let mut ping = tokio::time::interval_at(Instant::now() + keep_alive, keep_alive);
            let mut next = Some(Some(Ok(first)));
            loop {
                let msg = match next.take() {
                    Some(msg) => msg,
                    None => tokio::select! {
                        msg = from_home.next() => msg,
                        _ = ping.tick() => {
                            if clean.load(Ordering::Relaxed)
                                && sink.send(Message::Ping(Bytes::new())).await.is_err()
                            {
                                return End::Client;
                            }
                            continue;
                        }
                    },
                };
                let msg = match msg {
                    Some(Ok(ts::Message::Text(text))) => {
                        Message::Text(text.as_str().to_owned().into())
                    }
                    Some(Ok(ts::Message::Binary(data))) => Message::Binary(data),
                    Some(Ok(ts::Message::Close(frame))) => return End::Closed(frame),
                    Some(Ok(_)) => continue,
                    Some(Err(_)) | None => return End::Home,
                };
                clean.store(false, Ordering::Relaxed);
                if gate.during(sink.feed(msg)).await.is_err() {
                    return End::Client;
                }
                next = from_home.next().now_or_never();
                if next.is_none() {
                    if gate.during(sink.flush()).await.is_err() {
                        return End::Client;
                    }
                    clean.store(true, Ordering::Relaxed);
                }
            }
        };
        tokio::select! {
            end = down => end,
            end = up => end,
            () = watch.gone() => End::Home,
            () = passing.stop.cancelled() => End::Stopping,
            () = hub.shutdown.cancelled() => End::Stopping,
        }
    };
    let clean = clean.load(Ordering::Relaxed);
    match end {
        End::Client => {}
        End::Closed(frame) => {
            let close = Message::Close(frame.map(|frame| CloseFrame {
                code: frame.code.into(),
                reason: frame.reason.as_str().to_owned().into(),
            }));
            let last = gate.during(async {
                sink.send(close).await?;
                sink.close().await
            });
            let _ = tokio::time::timeout(LAST_WORD, last).await;
        }
        End::Home | End::Stopping => {
            // Frames that still wait in this program may not go out any more: another copy may
            // have started the room. Then the connection just ends.
            if clean || gate.open() {
                last_word(&mut sink, Close::Shutdown).await;
            }
        }
    }
    let _ = tokio::time::timeout(LAST_WORD, to_home.close()).await;
}

#[cfg(test)]
mod tests {
    use axum::extract::ws::close_code;

    use super::*;

    #[test]
    fn close_codes_pass_unchanged() {
        for code in [close_code::AWAY, close_code::NORMAL, 4000, 4001] {
            let there = ts::protocol::frame::coding::CloseCode::from(code);
            assert_eq!(u16::from(there), code);
        }
    }

    #[test]
    fn a_leaving_copy_is_recognized() {
        let error = |code| encode_control_text(&ServerMsg::error(code, "x")).unwrap();
        assert!(is_shutdown(&error(SERVER_SHUTDOWN)));
        assert!(!is_shutdown(&error("too_many_tracks")));
        assert!(!is_shutdown("nonsense"));
    }
}
