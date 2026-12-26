//! A tiny WebSocket client for Silicon Stream (`docs/PROTOCOL.md` §8), for trying the
//! WebSocket transport by hand and checking it against QUIC sessions.
//!
//! ```text
//! STREAM_TOKEN=<access token> cargo run -p silicon-stream-server --example ws_client -- \
//!     [--stream-backend-url http://127.0.0.1:8780] ROOM [--send TRACK [--mode reliable|lossy] [--type CT]]
//!     [--count N] [--no-receive] [--stay]
//! ```
//!
//! It joins ROOM over `ws://…/v1/rooms/{room}/ws` and prints one JSON line per event on
//! stdout: every server control message as received, and `{"t":"frame",…}` for frames. With
//! `--send TRACK` it opens that track and sends each stdin line as one frame; at the end of
//! stdin it closes the track and leaves (`--stay` keeps listening). `--count N` leaves after
//! N frames. The token is read from `STREAM_TOKEN` only, never from the command line.
//! Plain `ws://` only (no TLS), so it is for local servers.

use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use futures::{SinkExt, StreamExt};
use silicon_stream_proto::{
    ClientMsg, Mode, ServerMsg, Token, decode_control_text, decode_ws_frame, encode_control_text,
    encode_ws_frame,
};
use tokio::io::AsyncBufReadExt;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

#[derive(Parser)]
#[command(about = "Join a Silicon Stream room over WebSocket (STREAM_TOKEN holds the token)")]
struct Args {
    /// The Silicon Stream API URL (http:// only).
    #[arg(
        long,
        env = "SILICON_STREAM_BACKEND_URL",
        default_value = "http://127.0.0.1:8780"
    )]
    stream_backend_url: String,
    /// The room id.
    room: Uuid,
    /// Open this track and send each stdin line as one frame.
    #[arg(long)]
    send: Option<String>,
    /// The track mode.
    #[arg(long, default_value = "reliable")]
    mode: Mode,
    /// The track's content type.
    #[arg(long = "type", default_value = "text/plain")]
    content_type: String,
    /// Leave after this many frames.
    #[arg(long)]
    count: Option<u64>,
    /// Join send-only (get no frames).
    #[arg(long)]
    no_receive: bool,
    /// Keep listening after stdin ends.
    #[arg(long)]
    stay: bool,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = Args::parse();
    match run(args).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("ws_client: {e}");
            ExitCode::FAILURE
        }
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

async fn run(args: Args) -> Result<ExitCode, BoxError> {
    let token = std::env::var("STREAM_TOKEN").map_err(|_| "set STREAM_TOKEN to an access token")?;
    let base = args.stream_backend_url.trim_end_matches('/');
    let ws_base = base
        .strip_prefix("http://")
        .ok_or("only http:// API URLs are supported (plain ws://)")?;
    let url = format!("ws://{ws_base}/v1/rooms/{}/ws", args.room);
    let (ws, _) = tokio_tungstenite::connect_async(url.as_str()).await?;
    let (mut sink, mut source) = ws.split();
    let hello = ClientMsg::Hello {
        token: Token::new(token),
        room: args.room,
        receive: !args.no_receive,
        client: Some("ws_client-example/0.1".into()),
    };
    sink.send(Message::text(encode_control_text(&hello)?))
        .await?;

    let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
    let mut stdin_open = false;
    let mut track: Option<u32> = None;
    let mut seq: u32 = 0;
    let mut frames: u64 = 0;
    let mut welcomed = false;
    loop {
        tokio::select! {
            msg = source.next() => {
                let Some(msg) = msg else { return Ok(ExitCode::FAILURE) };
                match msg? {
                    Message::Text(text) => {
                        println!("{text}");
                        match decode_control_text::<ServerMsg>(text.as_str())? {
                            ServerMsg::Welcome(_) => {
                                welcomed = true;
                                if let Some(name) = &args.send {
                                    let open = ClientMsg::OpenTrack {
                                        req: 1,
                                        name: name.clone(),
                                        mode: args.mode,
                                        content_type: Some(args.content_type.clone()),
                                    };
                                    sink.send(Message::text(encode_control_text(&open)?)).await?;
                                }
                            }
                            ServerMsg::TrackOpened { track: info, req: Some(1) } => {
                                track = Some(info.id);
                                stdin_open = true;
                            }
                            ServerMsg::Error { req: Some(1), .. } => return Ok(ExitCode::FAILURE),
                            ServerMsg::Kicked { .. } => return Ok(ExitCode::FAILURE),
                            _ => {}
                        }
                    }
                    Message::Binary(data) => {
                        let frame = decode_ws_frame(data)?;
                        let text = std::str::from_utf8(&frame.payload).ok();
                        let line = serde_json::json!({
                            "t": "frame",
                            "track": frame.track,
                            "mode": frame.mode.as_str(),
                            "seq": (frame.mode == Mode::Lossy).then_some(frame.seq),
                            "size": frame.payload.len(),
                            "text": text,
                        });
                        println!("{line}");
                        frames += 1;
                        if args.count.is_some_and(|n| frames >= n) {
                            leave(&mut sink).await?;
                            return Ok(ExitCode::SUCCESS);
                        }
                    }
                    Message::Close(frame) => {
                        let (code, reason) = frame
                            .map(|f| (u16::from(f.code), f.reason.to_string()))
                            .unwrap_or((1005, String::new()));
                        println!("{}", serde_json::json!({"t": "ws_closed", "code": code, "reason": reason}));
                        return Ok(if code == 1000 && welcomed { ExitCode::SUCCESS } else { ExitCode::FAILURE });
                    }
                    _ => {}
                }
            }
            line = lines.next_line(), if stdin_open => {
                let Some(id) = track else { continue };
                match line? {
                    Some(line) => {
                        let frame = encode_ws_frame(args.mode, id, seq, line.as_bytes());
                        seq = seq.wrapping_add(1);
                        sink.send(Message::binary(frame)).await?;
                    }
                    None => {
                        stdin_open = false;
                        // Let the frames reach the server before the track closes.
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        let close = ClientMsg::CloseTrack { track: id };
                        sink.send(Message::text(encode_control_text(&close)?)).await?;
                        if !args.stay {
                            leave(&mut sink).await?;
                        }
                    }
                }
            }
        }
    }
}

async fn leave<S>(sink: &mut S) -> Result<(), BoxError>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::error::Error + Send + Sync + 'static,
{
    sink.send(Message::text(encode_control_text(&ClientMsg::Leave)?))
        .await?;
    Ok(())
}
