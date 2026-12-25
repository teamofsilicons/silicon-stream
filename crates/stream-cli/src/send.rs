//! `send ROOM`: one frame from the message words, a file or stdin, or a stream of frames
//! (`--lines`, `--chunk N`), over QUIC (a send-only session) or HTTP (`POST …/send`).

use std::path::PathBuf;

use bytes::Bytes;
use serde_json::json;
use silicon_stream::{
    CloseReason, Event, JoinOptions, Mode, Session, SessionHandle, StreamClient, Track,
    TrackClosedReason, Uuid,
};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::sync::mpsc;

use crate::ctx::{Ctx, stop_signal};
use crate::error::{CliError, CliResult};
use crate::output::plural;
use crate::renew::{FreshClient, Renewer};

pub struct SendArgs {
    pub room: String,
    pub message: Vec<String>,
    pub track: String,
    pub mode: Mode,
    pub content_type: Option<String>,
    pub file: Option<PathBuf>,
    pub stdin: bool,
    pub lines: bool,
    pub chunk: Option<usize>,
    pub http: bool,
}

/// Where the frames come from.
enum Input {
    Words(String),
    File(PathBuf),
    Stdin,
}

/// How the input is cut into frames.
#[derive(Clone, Copy)]
enum Split {
    Whole,
    Lines,
    Chunk(usize),
}

type Reader = Box<dyn AsyncRead + Unpin + Send>;

/// The frames to send: one, or a stream read by a background task.
enum Frames {
    One(Option<Bytes>),
    Stream(mpsc::Receiver<CliResult<Bytes>>),
}

impl Frames {
    /// The next frame; `None` at the end. Cancel-safe.
    async fn next(&mut self) -> Option<CliResult<Bytes>> {
        match self {
            Self::One(frame) => frame.take().map(Ok),
            Self::Stream(rx) => rx.recv().await,
        }
    }
}

#[derive(Default)]
struct Sent {
    frames: u64,
    bytes: u64,
    delivered_to: Option<u32>,
    track_id: Option<u32>,
}

fn too_large(what: &str, len: usize, max: usize) -> CliError {
    CliError::usage_code(
        "frame_too_large",
        format!(
            "{what} is {len} bytes or more; one frame can be at most {max} bytes (this server's max_frame_bytes)."
        ),
        "Cut it into frames: --chunk BYTES for fixed-size pieces, or --lines for one frame per line.",
    )
}

async fn open(input: &Input) -> CliResult<Reader> {
    match input {
        Input::File(path) => {
            let file = tokio::fs::File::open(path)
                .await
                .map_err(|e| CliError::file(format!("Can't open {}: {e}.", path.display())))?;
            Ok(Box::new(file))
        }
        Input::Stdin => Ok(Box::new(tokio::io::stdin())),
        Input::Words(_) => Ok(Box::new(tokio::io::empty())),
    }
}

/// Reads the whole input as one frame of at most `max` bytes.
async fn read_whole(mut reader: Reader, what: &str, max: usize) -> CliResult<Bytes> {
    let mut buf = Vec::new();
    (&mut reader)
        .take(max as u64 + 1)
        .read_to_end(&mut buf)
        .await
        .map_err(|e| CliError::file(format!("Can't read {what}: {e}.")))?;
    if buf.len() > max {
        return Err(too_large(what, buf.len(), max));
    }
    Ok(Bytes::from(buf))
}

/// Reads frames in a background task (so the session keeps being served meanwhile).
fn stream(mut reader: Reader, split: Split, what: String, max: usize) -> Frames {
    let (tx, rx) = mpsc::channel(16);
    tokio::spawn(async move {
        let read_error = |e: std::io::Error| CliError::file(format!("Can't read {what}: {e}."));
        match split {
            Split::Lines => {
                let mut reader = BufReader::new(reader);
                let mut n = 0u64;
                loop {
                    let mut line = Vec::new();
                    // Room for the line ending, so a line of exactly `max` bytes fits.
                    let read = (&mut reader)
                        .take(max as u64 + 2)
                        .read_until(b'\n', &mut line)
                        .await;
                    match read {
                        Ok(0) => break,
                        Ok(_) => {}
                        Err(e) => {
                            let _ = tx.send(Err(read_error(e))).await;
                            break;
                        }
                    }
                    n += 1;
                    let ended = line.last() == Some(&b'\n');
                    if ended {
                        line.pop();
                        if line.last() == Some(&b'\r') {
                            line.pop();
                        }
                    }
                    if line.len() > max {
                        let _ = tx
                            .send(Err(too_large(
                                &format!("Line {n} of {what}"),
                                line.len(),
                                max,
                            )))
                            .await;
                        break;
                    }
                    if tx.send(Ok(Bytes::from(line))).await.is_err() {
                        break;
                    }
                }
            }
            Split::Chunk(size) => loop {
                let mut chunk = Vec::with_capacity(size);
                match (&mut reader)
                    .take(size as u64)
                    .read_to_end(&mut chunk)
                    .await
                {
                    Ok(0) => break,
                    Ok(_) => {
                        if tx.send(Ok(Bytes::from(chunk))).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(read_error(e))).await;
                        break;
                    }
                }
            },
            Split::Whole => {
                let frame = read_whole(reader, &what, max).await;
                let _ = tx.send(frame).await;
            }
        }
    });
    Frames::Stream(rx)
}

pub async fn send(ctx: &Ctx, args: SendArgs) -> CliResult<()> {
    silicon_stream::proto::validate_track_name(&args.track).map_err(silicon_stream::Error::from)?;
    if let Some(ct) = &args.content_type {
        silicon_stream::proto::validate_content_type(ct).map_err(silicon_stream::Error::from)?;
    }
    let input = match (&args.file, args.stdin, args.message.is_empty()) {
        (Some(path), _, _) => Input::File(path.clone()),
        (None, true, _) => Input::Stdin,
        (None, false, false) => Input::Words(args.message.join(" ")),
        (None, false, true) => {
            return Err(CliError::usage(
                "Nothing to send: give a MESSAGE, --file PATH or --stdin.",
                "For example: silicon-stream send ROOM hello there, or: tail -f app.log | silicon-stream send ROOM --stdin --lines",
            ));
        }
    };
    let split = match (args.lines, args.chunk) {
        (true, _) => Split::Lines,
        (false, Some(0)) => {
            return Err(CliError::usage("--chunk must be at least 1 byte.", ""));
        }
        (false, Some(n)) => Split::Chunk(n),
        (false, None) => Split::Whole,
    };
    let what = match &input {
        Input::File(path) => path.display().to_string(),
        Input::Stdin => "stdin".to_owned(),
        Input::Words(_) => "The message".to_owned(),
    };
    // Open the file before anything goes over the network.
    let reader = open(&input).await?;
    if matches!(input, Input::Stdin) && std::io::IsTerminal::is_terminal(&std::io::stdin()) {
        ctx.note("Reading stdin: type, then press Ctrl-D (Ctrl-Z and Enter on Windows) to finish.");
    }

    let client = ctx.client().await?;
    let room = crate::rooms::resolve(&client, &args.room).await?;
    let max = client.meta().await?.limits.max_frame_bytes as usize;
    if let Split::Chunk(n) = split
        && n > max
    {
        return Err(CliError::usage_code(
            "frame_too_large",
            format!("--chunk {n} is larger than this server's max_frame_bytes ({max})."),
            format!("Use --chunk {max} or less."),
        ));
    }
    // One frame is read before joining, so its size and content type are known.
    let (frames, sniffed) = match (&input, split) {
        (Input::Words(text), _) => {
            if text.len() > max {
                return Err(too_large(&what, text.len(), max));
            }
            (Frames::One(Some(Bytes::from(text.clone()))), true)
        }
        (_, Split::Whole) => {
            let frame = read_whole(reader, &what, max).await?;
            let text = std::str::from_utf8(&frame).is_ok();
            (Frames::One(Some(frame)), text)
        }
        (_, Split::Lines) => (stream(reader, split, what, max), true),
        (_, Split::Chunk(_)) => (stream(reader, split, what, max), false),
    };
    let content_type = args.content_type.clone().unwrap_or_else(|| {
        let text = match (&input, split) {
            (Input::Words(_), _) | (_, Split::Lines) => true,
            (Input::File(_), _) => false,
            (Input::Stdin, _) => sniffed,
        };
        if text {
            "text/plain"
        } else {
            "application/octet-stream"
        }
        .to_owned()
    });

    // Reading a whole input can take longer than a token lasts (`make 2>&1 | silicon-stream
    // send ROOM --stdin`): start sending with a token that is fresh now. From here on it is
    // kept fresh: a stream of frames can go on for days.
    let (token, exp) = ctx.provider.valid_token_and_expiry().await?;
    let client = client.with_access_token(token)?;
    let (sent, listeners) = if args.http {
        let client = FreshClient::new(ctx.provider.clone(), client, exp, ctx.json);
        (
            send_http(client, room, &args, &content_type, frames).await?,
            None,
        )
    } else {
        send_quic(ctx, &client, room, &args, &content_type, frames).await?
    };
    let via = if args.http { "http" } else { "quic" };
    let mut value = json!({
        "room": room,
        "via": via,
        "track": {"id": sent.track_id, "name": args.track, "mode": args.mode, "content_type": content_type},
        "frames": sent.frames,
        "bytes": sent.bytes,
    });
    if let Some(n) = sent.delivered_to {
        value["delivered_to"] = json!(n);
    }
    if let Some(n) = listeners {
        value["listeners"] = json!(n);
    }
    ctx.emit(&value, || {
        let mut text = format!(
            "Sent {} ({}) on {} to room {room} over {}",
            plural(sent.frames, "frame", "frames"),
            plural(sent.bytes, "byte", "bytes"),
            args.track,
            via.to_uppercase(),
        );
        if let Some(n) = sent.delivered_to {
            text.push_str(&format!(
                "; delivered to {}",
                plural(n.into(), "listener", "listeners")
            ));
        }
        if let Some(n) = listeners {
            text.push_str(&format!(
                "; {} in the room",
                plural(n, "listener was", "listeners were")
            ));
        }
        text.push('.');
        text
    });
    Ok(())
}

async fn send_http(
    mut client: FreshClient,
    room: Uuid,
    args: &SendArgs,
    content_type: &str,
    mut frames: Frames,
) -> CliResult<Sent> {
    let mut sent = Sent::default();
    let stop = stop_signal();
    tokio::pin!(stop);
    loop {
        let frame = tokio::select! {
            frame = frames.next() => frame,
            _ = &mut stop => return Err(stopped(&sent)),
        };
        let Some(frame) = frame else { break };
        let frame = frame?;
        let len = frame.len() as u64;
        let receipt = client
            .get()
            .await?
            .send_http(room, &args.track, args.mode, content_type, frame)
            .await?;
        sent.frames += 1;
        sent.bytes += len;
        sent.delivered_to = Some(receipt.delivered_to);
        sent.track_id = Some(receipt.track);
    }
    Ok(sent)
}

fn send_revoked() -> CliError {
    CliError::new(
        "send_not_allowed",
        "The room's send rule changed and no longer lets you send.",
        "Ask the room's owner to let you send (silicon-stream rooms set ROOM --send …).",
    )
}

fn stopped(sent: &Sent) -> CliError {
    CliError::interrupted(format!(
        "Stopped after {} ({}).",
        plural(sent.frames, "frame", "frames"),
        plural(sent.bytes, "byte", "bytes")
    ))
}

/// An error of a call on the session: when the server ended the session (a kick, e.g.
/// `token_expired`, or a lost connection), why it ended, as `listen` reports it.
fn session_error(session: &SessionHandle, e: silicon_stream::Error) -> CliError {
    match session.close_reason() {
        None | Some(CloseReason::Left) => e.into(),
        Some(reason) => CliError::from_close(reason),
    }
}

/// Joins without receiving, opens the track, sends, then closes the track and leaves (both
/// wait until reliable frames are acknowledged). The session's sign-in is renewed meanwhile.
async fn send_quic(
    ctx: &Ctx,
    client: &StreamClient,
    room: Uuid,
    args: &SendArgs,
    content_type: &str,
    mut frames: Frames,
) -> CliResult<(Sent, Option<u64>)> {
    let mut session = client
        .join(
            room,
            JoinOptions {
                receive: false,
                ..Default::default()
            },
        )
        .await?;
    let mut renewer = Renewer::start(ctx.provider.clone(), session.handle(), ctx.json);
    let listeners = session.members().iter().filter(|m| m.receive).count() as u64;
    let track = session
        .open_track(&args.track, args.mode, content_type)
        .await
        .map_err(|e| session_error(&session, e))?;
    let mut sent = Sent {
        track_id: Some(track.id()),
        ..Sent::default()
    };
    let result = pump(
        ctx,
        &mut session,
        &mut renewer,
        &track,
        &mut frames,
        &mut sent,
    )
    .await;
    if result.is_ok() || !session.is_closed() {
        if track.mode() == Mode::Lossy && sent.frames > 0 {
            // Lossy frames don't wait for the network: a round trip gives them time to go out.
            let _ = session.ping().await;
        }
        let closed = track.close().await.map_err(|e| session_error(&session, e));
        let left = session
            .leave()
            .await
            .map_err(|e| session_error(&session, e));
        if result.is_ok() {
            closed?;
            left?;
        }
    }
    drop(renewer);
    result.map(|()| (sent, Some(listeners)))
}

async fn pump(
    ctx: &Ctx,
    session: &mut Session,
    renewer: &mut Renewer,
    track: &Track,
    frames: &mut Frames,
    sent: &mut Sent,
) -> CliResult<()> {
    let stop = stop_signal();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            frame = frames.next() => {
                let Some(frame) = frame else { return Ok(()) };
                let frame = frame?;
                let len = frame.len() as u64;
                track.send(frame).await.map_err(|e| session_error(session, e))?;
                sent.frames += 1;
                sent.bytes += len;
            }
            e = renewer.failed() => return Err(e),
            event = session.next_event() => match event {
                Some(Event::Closed(reason)) => return Err(CliError::from_close(reason)),
                None => return Err(CliError::new("closed", "Silicon Stream ended the session.", "Run the command again.")),
                Some(Event::AccessChanged { can_send: false }) => return Err(send_revoked()),
                // The server closes the tracks (access_removed) before it says access_changed.
                Some(Event::TrackClosed { track: id, own: true, reason: TrackClosedReason::AccessRemoved, .. })
                    if id == track.id() => return Err(send_revoked()),
                Some(Event::TrackClosed { track: id, own: true, reason, .. }) if id == track.id() => {
                    return Err(CliError::new(
                        "track_closed",
                        format!("Silicon Stream closed the track {} ({reason}).", track.name()),
                        "Run the command again.",
                    ));
                }
                Some(Event::Error { code, message, .. }) => {
                    ctx.warn(format!("Silicon Stream reported {code}: {message}"));
                }
                Some(_) => {}
            },
            _ = &mut stop => return Err(stopped(sent)),
        }
    }
}
