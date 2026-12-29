//! Somebody in a room, over a WebSocket or QUIC, and everything she sees with the time she saw it.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::SplitSink;
use futures::{SinkExt, StreamExt};
use silicon_stream::proto::{
    ClientMsg, Mode, ServerMsg, Token, decode_control_text, decode_ws_frame, encode_control_text,
    encode_ws_frame,
};
use silicon_stream::{CloseReason, Event, JoinOptions, SessionHandle};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uuid::Uuid;

use super::neighbours::User;
use super::world::{Door, World};

pub const WAIT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Way {
    Ws,
    Quic,
}

/// Something a person sees. Messages show all of it, also what no part looks at.
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum What {
    Frame {
        track: u32,
        payload: Bytes,
    },
    Opened {
        track: u32,
        name: String,
    },
    Closed {
        track: u32,
    },
    MaySend(bool),
    Kicked(String),
    /// An error message, for a WebSocket also the answer to `open_track`.
    Error(String),
    /// The connection is over. `server_shutdown` when the server said so.
    Ended(String),
    Other,
}

#[derive(Debug, Clone)]
pub struct Seen {
    pub at: Instant,
    pub what: What,
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Sink = Arc<Mutex<SplitSink<Socket, Message>>>;

enum Line {
    Ws(Sink),
    Quic(SessionHandle),
}

pub struct Person {
    pub way: Way,
    pub joined: Instant,
    line: Line,
    reader: tokio::task::JoinHandle<()>,
    seen: mpsc::UnboundedReceiver<Seen>,
    /// Seen while looking for something else.
    later: VecDeque<Seen>,
}

/// An own open track.
pub struct Track {
    pub id: u32,
    kind: Kind,
}

enum Kind {
    Ws {
        sink: Sink,
        mode: Mode,
        seq: AtomicU32,
    },
    Quic(silicon_stream::Track),
}

/// `server_shutdown`, however the transport says it.
fn plain(reason: &str) -> String {
    if reason.contains("server_shutdown") {
        "server_shutdown".into()
    } else {
        reason.into()
    }
}

impl Person {
    /// Joins a room. An error says what the server answered.
    pub async fn try_join(
        world: &World,
        user: &User,
        room: Uuid,
        way: Way,
        door: Door,
    ) -> Result<Self, String> {
        let (tx, seen) = mpsc::unbounded_channel();
        let (line, reader) = match way {
            Way::Ws => join_ws(world, user, room, door, tx).await?,
            Way::Quic => join_quic(world, user, room, door, tx).await?,
        };
        Ok(Self {
            way,
            joined: Instant::now(),
            line,
            reader,
            seen,
            later: VecDeque::new(),
        })
    }

    pub async fn join(world: &World, user: &User, room: Uuid, way: Way, door: Door) -> Self {
        Self::try_join(world, user, room, way, door)
            .await
            .unwrap_or_else(|e| panic!("{} could not join over {way:?} at {door:?}: {e}", user.id))
    }

    /// Tries again until it works, like a client that lost its connection. "No such room" is no
    /// answer to somebody whose room only changes its copy, so that one ends the test.
    pub async fn join_again(
        world: &World,
        user: &User,
        room: Uuid,
        way: Way,
        door: Door,
        limit: Duration,
    ) -> Self {
        let started = Instant::now();
        loop {
            match Self::try_join(world, user, room, way, door).await {
                Ok(person) => return person,
                Err(e) if e.contains("not_found") => {
                    panic!("a room that moves is not gone ({way:?}): {e}")
                }
                Err(e) if started.elapsed() > limit => {
                    panic!("not back over {way:?} after {limit:?}: {e}")
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    pub async fn open(&mut self, name: &str, mode: Mode) -> Track {
        match &self.line {
            Line::Quic(session) => {
                let track = session
                    .open_track(name, mode, None)
                    .await
                    .unwrap_or_else(|e| panic!("opening {name}: {e}"));
                Track {
                    id: track.id(),
                    kind: Kind::Quic(track),
                }
            }
            Line::Ws(sink) => {
                let sink = sink.clone();
                static REQ: AtomicU32 = AtomicU32::new(1);
                let req = REQ.fetch_add(1, Ordering::Relaxed);
                let open = ClientMsg::OpenTrack {
                    req,
                    name: name.to_owned(),
                    mode,
                    content_type: None,
                };
                say(&sink, &open)
                    .await
                    .unwrap_or_else(|e| panic!("opening {name}: {e}"));
                // Track names in these tests are only used once.
                let own = self
                    .until(&format!("own track {name}"), WAIT, |what| match what {
                        What::Opened { track, name: n } if n == name => Some(*track),
                        What::Error(e) => panic!("opening {name}: {e}"),
                        _ => None,
                    })
                    .await;
                Track {
                    id: own.1,
                    kind: Kind::Ws {
                        sink,
                        mode,
                        seq: AtomicU32::new(0),
                    },
                }
            }
        }
    }

    /// The next thing she sees, or `None` after `wait`.
    pub async fn next(&mut self, wait: Duration) -> Option<Seen> {
        if let Some(seen) = self.later.pop_front() {
            return Some(seen);
        }
        tokio::time::timeout(wait, self.seen.recv())
            .await
            .ok()
            .flatten()
    }

    /// Waits for something and keeps everything else for later.
    pub async fn until<T>(
        &mut self,
        what: &str,
        wait: Duration,
        mut is: impl FnMut(&What) -> Option<T>,
    ) -> (Instant, T) {
        if let Some(i) = self.later.iter().position(|s| is(&s.what).is_some())
            && let Some(seen) = self.later.remove(i)
            && let Some(found) = is(&seen.what)
        {
            return (seen.at, found);
        }
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let Ok(next) = tokio::time::timeout_at(deadline, self.seen.recv()).await else {
                panic!(
                    "no {what} after {wait:?} over {:?}; seen: {}",
                    self.way,
                    self.short()
                );
            };
            let Some(seen) = next else {
                panic!(
                    "the session ended without {what} over {:?}; seen: {}",
                    self.way,
                    self.short()
                );
            };
            if let Some(found) = is(&seen.what) {
                return (seen.at, found);
            }
            self.later.push_back(seen);
        }
    }

    /// The last things seen, for messages.
    fn short(&self) -> String {
        let last = self.later.iter().rev().take(6).map(|s| match &s.what {
            What::Frame { track, payload } => {
                format!("frame of {} bytes on {track}", payload.len())
            }
            other => format!("{other:?}"),
        });
        last.collect::<Vec<_>>().join(", ")
    }

    /// The next frame on this track.
    pub async fn frame(&mut self, on: u32, wait: Duration) -> (Instant, Bytes) {
        self.until(&format!("frame on track {on}"), wait, |what| match what {
            What::Frame { track, payload } if *track == on => Some(payload.clone()),
            _ => None,
        })
        .await
    }

    /// The end of the session: when, and why.
    pub async fn end(&mut self, wait: Duration) -> (Instant, String) {
        self.until("end", wait, |what| match what {
            What::Ended(why) => Some(why.clone()),
            _ => None,
        })
        .await
    }

    pub async fn kicked(&mut self, wait: Duration) -> (Instant, String) {
        self.until("kick", wait, |what| match what {
            What::Kicked(why) => Some(why.clone()),
            _ => None,
        })
        .await
    }

    /// Everything seen until now.
    pub fn all_so_far(&mut self) -> Vec<Seen> {
        let mut all: Vec<Seen> = self.later.drain(..).collect();
        while let Ok(seen) = self.seen.try_recv() {
            all.push(seen);
        }
        all
    }

    /// Takes the frames seen until now. The rest stays for later, above all the end of the
    /// session.
    pub fn frames_so_far(&mut self) -> Vec<Seen> {
        let is_frame = |seen: &Seen| matches!(seen.what, What::Frame { .. });
        let (frames, rest) = self.all_so_far().into_iter().partition(is_frame);
        self.later = VecDeque::from(rest);
        frames
    }

    /// Whether the session is still there.
    pub fn is_here(&mut self) -> bool {
        while let Ok(seen) = self.seen.try_recv() {
            self.later.push_back(seen);
        }
        !self.later.iter().any(|s| matches!(s.what, What::Ended(_)))
    }
}

/// Whoever is dropped is gone: her connection closes.
impl Drop for Person {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

impl Track {
    pub async fn send(&self, payload: impl Into<Bytes>) -> Result<(), String> {
        let payload = payload.into();
        match &self.kind {
            Kind::Quic(track) => track.send(payload).await.map_err(|e| e.to_string()),
            Kind::Ws { sink, mode, seq } => {
                let frame = encode_ws_frame(
                    *mode,
                    self.id,
                    seq.fetch_add(1, Ordering::Relaxed),
                    &payload,
                );
                sink.lock()
                    .await
                    .send(Message::binary(frame))
                    .await
                    .map_err(|e| e.to_string())
            }
        }
    }

    pub async fn close(self) {
        match self.kind {
            Kind::Quic(track) => track.close().await.expect("closing a track"),
            Kind::Ws { sink, .. } => {
                say(&sink, &ClientMsg::CloseTrack { track: self.id })
                    .await
                    .expect("closing a track");
            }
        }
    }
}

async fn say(sink: &Sink, message: &ClientMsg) -> Result<(), String> {
    let text = encode_control_text(message).map_err(|e| e.to_string())?;
    sink.lock()
        .await
        .send(Message::text(text))
        .await
        .map_err(|e| e.to_string())
}

/// A WebSocket that has said hello.
pub async fn hello_ws(
    world: &World,
    user: &User,
    room: Uuid,
    door: Door,
) -> Result<Socket, String> {
    let url = format!("{}/v1/rooms/{room}/ws", door.ws());
    let (mut socket, _) = tokio_tungstenite::connect_async(url)
        .await
        .map_err(|e| e.to_string())?;
    let hello = ClientMsg::Hello {
        token: Token::new(world.neighbours.token(user)),
        room,
        receive: true,
        client: None,
    };
    let text = encode_control_text(&hello).map_err(|e| e.to_string())?;
    socket
        .send(Message::text(text))
        .await
        .map_err(|e| e.to_string())?;
    loop {
        match tokio::time::timeout(Duration::from_secs(20), socket.next()).await {
            Err(_) => return Err("no answer to hello after 20 s".into()),
            Ok(Some(Ok(Message::Text(text)))) => match decode_control_text(text.as_str()) {
                Ok(ServerMsg::Welcome(_)) => return Ok(socket),
                Ok(ServerMsg::Kicked { reason, .. }) => {
                    return Err(format!("kicked {}", reason.as_str()));
                }
                Ok(ServerMsg::Error { code, .. }) => return Err(code),
                other => return Err(format!("{other:?} instead of welcome")),
            },
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => {}
            Ok(other) => return Err(format!("{other:?} instead of welcome")),
        }
    }
}

type Joined = Result<(Line, tokio::task::JoinHandle<()>), String>;

async fn join_ws(
    world: &World,
    user: &User,
    room: Uuid,
    door: Door,
    tx: mpsc::UnboundedSender<Seen>,
) -> Joined {
    let (sink, mut stream) = hello_ws(world, user, room, door).await?.split();
    let sink = Arc::new(Mutex::new(sink));
    let reader = tokio::spawn(async move {
        let mut told = String::new();
        loop {
            let what = match stream.next().await {
                Some(Ok(Message::Binary(data))) => match decode_ws_frame(data) {
                    Ok(frame) => What::Frame {
                        track: frame.track,
                        payload: frame.payload,
                    },
                    Err(e) => What::Ended(format!("a broken frame: {e}")),
                },
                Some(Ok(Message::Text(text))) => match decode_control_text(text.as_str()) {
                    Ok(message) => read(message, &mut told),
                    Err(e) => What::Ended(format!("a broken message: {e}")),
                },
                Some(Ok(Message::Close(frame))) => What::Ended(plain(
                    &frame.map_or(told.clone(), |f| f.reason.as_str().to_owned()),
                )),
                Some(Ok(_)) => continue,
                Some(Err(_)) | None if !told.is_empty() => What::Ended(told.clone()),
                Some(Err(e)) => What::Ended(e.to_string()),
                None => What::Ended("the connection broke".into()),
            };
            let over = matches!(what, What::Ended(_));
            if tx
                .send(Seen {
                    at: Instant::now(),
                    what,
                })
                .is_err()
                || over
            {
                return;
            }
        }
    });
    Ok((Line::Ws(sink), reader))
}

fn read(message: ServerMsg, told: &mut String) -> What {
    match message {
        ServerMsg::TrackOpened { track, .. } => What::Opened {
            track: track.id,
            name: track.name,
        },
        ServerMsg::TrackClosed { track, .. } => What::Closed { track },
        ServerMsg::AccessChanged { can_send } => What::MaySend(can_send),
        ServerMsg::Kicked { reason, .. } => What::Kicked(reason.as_str().to_owned()),
        ServerMsg::Error { code, .. } => {
            if code == "server_shutdown" {
                told.clone_from(&code);
            }
            What::Error(code)
        }
        _ => What::Other,
    }
}

async fn join_quic(
    world: &World,
    user: &User,
    room: Uuid,
    door: Door,
    tx: mpsc::UnboundedSender<Seen>,
) -> Joined {
    let options = JoinOptions {
        frame_buffer: 4096,
        ..JoinOptions::default()
    };
    let mut session = world
        .client(user, door)
        .join(room, options)
        .await
        .map_err(|e| format!("{}: {e}", e.code()))?;
    let handle = session.handle();
    let reader = tokio::spawn(async move {
        while let Some(event) = session.next_event().await {
            let what = match event {
                Event::Frame { track, payload, .. } => What::Frame {
                    track: track.id,
                    payload,
                },
                Event::TrackOpened(track) => What::Opened {
                    track: track.id,
                    name: track.name.clone(),
                },
                Event::TrackClosed { track, .. } => What::Closed { track },
                Event::AccessChanged { can_send } => What::MaySend(can_send),
                Event::Kicked { reason, .. } => What::Kicked(reason.as_str().to_owned()),
                Event::Error { code, .. } => What::Error(code),
                Event::Closed(CloseReason::Lost { message }) => What::Ended(plain(&message)),
                Event::Closed(CloseReason::Kicked { reason, .. }) => {
                    What::Ended(reason.as_str().to_owned())
                }
                Event::Closed(_) => What::Ended("left".into()),
                _ => What::Other,
            };
            if tx
                .send(Seen {
                    at: Instant::now(),
                    what,
                })
                .is_err()
            {
                return;
            }
        }
    });
    Ok((Line::Quic(handle), reader))
}
