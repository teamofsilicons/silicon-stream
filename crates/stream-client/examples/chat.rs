//! A terminal chat over Silicon Stream: prints what others send in the room and sends every
//! line you type on a reliable `chat` track.
//!
//! ```sh
//! export STREAM_TOKEN=…            # a Silicon Accounts access token for the app `silicon-stream`
//! export SILICON_STREAM_BACKEND_URL=http://127.0.0.1:8780   # optional (default: production)
//! export STREAM_CA_CERT=./stream-dev-cert.pem   # optional, for a development server
//! cargo run -p silicon-stream --example chat -- ROOM_ID
//! cargo run -p silicon-stream --example chat    # creates a room anyone may join
//! ```
//!
//! Access tokens last at most 30 minutes; a long-running app gets a fresh one and calls
//! `session.reauth(token)` before `session.token_expires_at()`. This example does not.

use silicon_stream::{CreateRoom, Event, JoinOptions, Mode, Rule, StreamClient, Uuid};
use tokio::io::{AsyncBufReadExt, BufReader};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let token = std::env::var("STREAM_TOKEN").map_err(
        |_| "set STREAM_TOKEN to a Silicon Accounts access token for the app `silicon-stream`",
    )?;
    let mut builder = StreamClient::builder().access_token(token);
    if let Ok(url) = std::env::var("SILICON_STREAM_BACKEND_URL") {
        builder = builder.api_url(url);
    }
    if let Ok(path) = std::env::var("STREAM_CA_CERT") {
        builder = builder.ca_cert_path(path);
    }
    let client = builder.build()?;

    let room: Uuid = match std::env::args().nth(1) {
        Some(id) => id.parse()?,
        None => {
            let created = client
                .create_room(&CreateRoom {
                    name: Some("chat example".into()),
                    join: Some(Rule::everyone()),
                    send: None,
                })
                .await?;
            eprintln!("* created room {} (anyone signed in may join)", created.id);
            created.id
        }
    };

    let mut session = client.join(room, JoinOptions::default()).await?;
    eprintln!(
        "* joined {} as {}; {} others here. Type to send, Ctrl-D to leave.",
        room,
        session.you(),
        session.members().len()
    );
    let chat = session
        .open_track("chat", Mode::Reliable, "text/plain")
        .await?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        tokio::select! {
            line = lines.next_line() => match line? {
                Some(line) if line.is_empty() => {}
                Some(line) => chat.send(line).await?,
                None => break,
            },
            event = session.next_event() => match event {
                Some(Event::Frame { track, payload, .. }) => {
                    println!("{} [{}]: {}", track.sender, track.name, String::from_utf8_lossy(&payload));
                }
                Some(Event::MemberJoined(member)) => eprintln!("* {} joined", member.id),
                Some(Event::MemberLeft { member, .. }) => {
                    let who = member.map(|m| m.id).unwrap_or_else(|| "someone".into());
                    eprintln!("* {who} left");
                }
                Some(Event::Closed(reason)) => {
                    eprintln!("* {reason}");
                    return Ok(());
                }
                Some(_) => {}
                None => return Ok(()),
            },
        }
    }
    session.leave().await?;
    eprintln!("* left");
    Ok(())
}
