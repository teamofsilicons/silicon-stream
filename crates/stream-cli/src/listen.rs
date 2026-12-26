//! `listen ROOM`: join, print frames as they arrive, keep the session's sign-in fresh, join again
//! when the connection is lost (`rejoin.rs`), and stop cleanly on Ctrl-C, `--count`, a closed
//! stdout, or when the room is deleted.

use std::io::Write as _;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use silicon_stream::{
    CloseReason, Event, JoinOptions, KickReason, OffsetDateTime, Session, TrackInfo, Uuid,
};

use crate::ctx::{Ctx, stop_signal};
use crate::error::{CliError, CliResult};
use crate::output::{self, clock, plural, safe_text};
use crate::rejoin::Rejoiner;
use crate::renew::Renewer;
use crate::session::{now, rfc3339};

pub struct ListenArgs {
    pub room: String,
    pub tracks: Vec<String>,
    pub raw: bool,
    pub count: Option<u64>,
    pub receive: bool,
}

/// How frames and events are printed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Style {
    Human,
    Json,
    Raw,
}

struct Printer {
    style: Style,
    quiet: bool,
    room: Uuid,
}

impl Printer {
    /// A frame on stdout. An error ends listening (see [`output::stdout_failed`]).
    fn frame(&self, track: &TrackInfo, seq: Option<u32>, payload: &[u8]) -> std::io::Result<()> {
        let mut out = std::io::stdout().lock();
        match self.style {
            Style::Raw => out.write_all(payload)?,
            Style::Json => {
                let text = std::str::from_utf8(payload).ok();
                let mut v = json!({
                    "type": "frame",
                    "room": self.room,
                    "track": track.id,
                    "track_name": track.name,
                    "mode": track.mode,
                    "content_type": track.content_type,
                    "sender": track.sender,
                    "session": track.session,
                    "via": track.via,
                    "seq": seq,
                    "size": payload.len(),
                    "received_at": rfc3339(now()),
                    "payload_base64": STANDARD.encode(payload),
                });
                if let Some(text) = text {
                    v["payload_text"] = json!(text);
                }
                writeln!(out, "{v}")?;
            }
            Style::Human => {
                let body = match std::str::from_utf8(payload) {
                    Ok(text) => safe_text(text.trim_end_matches('\n')).replace('\n', "\n  "),
                    Err(_) => match &track.content_type {
                        Some(ct) => format!(
                            "<{} {}>",
                            plural(payload.len() as u64, "byte", "bytes"),
                            safe_text(ct)
                        ),
                        None => format!("<{}>", plural(payload.len() as u64, "byte", "bytes")),
                    },
                };
                writeln!(
                    out,
                    "[{}] {} {}: {body}",
                    clock(OffsetDateTime::now_utc()),
                    track.sender,
                    track.name
                )?;
            }
        }
        out.flush()
    }

    /// Something else that happened: a JSON line on stdout with `--json`, else a line on
    /// stderr (not with `-q`).
    fn event(&self, value: Value, human: impl FnOnce() -> String) -> std::io::Result<()> {
        if self.style == Style::Json {
            let mut out = std::io::stdout().lock();
            writeln!(out, "{value}")?;
            return out.flush();
        }
        if !self.quiet {
            output::err_line(format_args!("* {}", human()));
        }
        Ok(())
    }

    fn on_event(&self, event: Event) -> std::io::Result<()> {
        match event {
            Event::TrackOpened(t) => self.event(json!({"type": "track_opened", "track": t.as_ref()}), || {
                let ct = t.content_type.as_deref().map(|c| format!(", {}", safe_text(c))).unwrap_or_default();
                format!("{} opened track {} ({}{ct})", t.sender, t.name, t.mode)
            }),
            Event::TrackClosed { track, info, reason, own } => self.event(
                json!({"type": "track_closed", "track": track, "info": info.as_deref(), "reason": reason, "own": own}),
                || match &info {
                    Some(t) => format!("track {} of {} closed ({reason})", t.name, t.sender),
                    None => format!("track {track} closed ({reason})"),
                },
            ),
            Event::MemberJoined(m) => self.event(json!({"type": "member_joined", "member": m}), || {
                let receives = if m.receive { "" } else { ", send-only" };
                format!("{} joined ({}{receives})", m.id, m.via)
            }),
            Event::MemberLeft { session, member, reason } => self.event(
                json!({"type": "member_left", "session": session, "member": member, "reason": reason}),
                || match &member {
                    Some(m) => format!("{} left ({reason})", m.id),
                    None => format!("session {session} left ({reason})"),
                },
            ),
            Event::AccessChanged { can_send } => self.event(
                json!({"type": "access_changed", "can_send": can_send}),
                || if can_send { "you may send in this room now".into() } else { "you may no longer send in this room".into() },
            ),
            Event::Error { code, message, track } => self.event(
                json!({"type": "error", "code": code, "message": message, "track": track}),
                || format!("Silicon Stream reported {code}: {}", safe_text(&message)),
            ),
            Event::Kicked { reason, message } => {
                // The reason is reported when the session closes, just after.
                if self.style == Style::Json {
                    self.event(json!({"type": "kicked", "reason": reason, "message": message}), String::new)
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        }
    }
}

pub async fn listen(ctx: &Ctx, args: ListenArgs) -> CliResult<()> {
    for name in &args.tracks {
        silicon_stream::proto::validate_track_name(name).map_err(silicon_stream::Error::from)?;
    }
    if args.raw && ctx.json {
        return Err(CliError::usage(
            "--raw and --json can't be used together.",
            "Pick one: --raw writes only the payload bytes; --json writes one JSON object per line.",
        ));
    }
    let client = ctx.client().await?;
    let room = crate::rooms::resolve(&client, &args.room).await?;
    let options = JoinOptions {
        receive: args.receive,
        ..Default::default()
    };
    let mut session = client.join(room, options.clone()).await?;
    let printer = Printer {
        style: if ctx.json {
            Style::Json
        } else if args.raw {
            Style::Raw
        } else {
            Style::Human
        },
        quiet: ctx.quiet,
        room,
    };
    let stop = stop_signal();
    tokio::pin!(stop);
    let mut frames = 0u64;
    let mut rejoiner = Rejoiner::listening();
    loop {
        announce(&printer, &session);
        let end = tokio::select! {
            end = follow(ctx, &args, &printer, &mut session, &mut frames) => end,
            _ = &mut stop => End::Stop(Ok(())),
        };
        let lost = match end {
            End::Lost(lost) => lost,
            End::Stop(result) => {
                if !session.is_closed() {
                    let _ = session.leave().await;
                }
                return result;
            }
        };
        // The access token may have expired meanwhile, so every try asks for a usable one.
        let join = async || {
            let token = ctx.provider.valid_token().await?;
            let client = client.with_access_token(token)?;
            Ok::<_, CliError>(client.join(room, options.clone()).await)
        };
        session = tokio::select! {
            joined = rejoiner.rejoin(ctx, lost, join) => joined?,
            _ = &mut stop => return Ok(()),
        };
    }
}

/// How following a session ended.
enum End {
    /// Listening is over.
    Stop(CliResult<()>),
    /// The connection was lost, for this reason: join again.
    Lost(CliError),
}

/// Prints what arrives in one session until it ends or `--count` frames were printed.
async fn follow(
    ctx: &Ctx,
    args: &ListenArgs,
    printer: &Printer,
    session: &mut Session,
    frames: &mut u64,
) -> End {
    let mut renewer = Renewer::start(ctx.provider.clone(), session.handle(), ctx.json);
    loop {
        let event = tokio::select! {
            event = session.next_event() => event,
            e = renewer.failed() => return End::Stop(Err(e)),
        };
        let printed = match event {
            Some(Event::Frame {
                track,
                seq,
                payload,
            }) => {
                if !args.tracks.is_empty() && !args.tracks.contains(&track.name) {
                    continue;
                }
                let printed = printer.frame(&track, seq, &payload);
                if printed.is_ok() {
                    *frames += 1;
                    if args.count.is_some_and(|n| *frames >= n) {
                        return End::Stop(Ok(()));
                    }
                }
                printed
            }
            Some(Event::Closed(reason @ CloseReason::Lost { .. })) => {
                return End::Lost(CliError::from_close(reason));
            }
            Some(Event::Closed(reason)) => return End::Stop(closed(printer, reason)),
            None => return End::Stop(Ok(())),
            Some(other) => printer.on_event(other),
        };
        if let Err(e) = printed {
            return End::Stop(output::stdout_failed(&e));
        }
    }
}

fn announce(printer: &Printer, session: &Session) {
    let members = session.members();
    let tracks = session.tracks();
    let room = session.room();
    let _ = printer.event(
        json!({
            "type": "joined",
            "room": room,
            "session": session.id(),
            "you": session.you(),
            "can_send": session.can_send(),
            "receive": session.receive(),
            "members": members,
            "tracks": tracks.iter().map(|t| t.as_ref()).collect::<Vec<_>>(),
        }),
        || {
            let name = if room.name.is_empty() {
                room.id.to_string()
            } else {
                format!("{:?} ({})", safe_text(&room.name), room.id)
            };
            let mut text = format!(
                "Listening to room {name} as {} (Ctrl-C to stop). {} here",
                session.you(),
                plural(members.len() as u64, "other is", "others are")
            );
            if !members.is_empty() {
                let ids: Vec<&str> = members.iter().map(|m| m.id.as_str()).collect();
                text.push_str(&format!(": {}", ids.join(", ")));
            }
            text.push('.');
            if !tracks.is_empty() {
                let open: Vec<String> = tracks
                    .iter()
                    .map(|t| format!("{} ({})", t.name, t.sender))
                    .collect();
                text.push_str(&format!(" Open tracks: {}.", open.join(", ")));
            }
            text
        },
    );
}

/// How the session ended: a deleted room or a normal close is a clean end (exit 0); any other
/// kick fails with its reason (exit 3 when the sign-in was refused or expired).
fn closed(printer: &Printer, reason: CloseReason) -> CliResult<()> {
    match reason {
        CloseReason::Kicked {
            reason: KickReason::RoomDeleted,
            ..
        } => {
            let _ = printer.event(json!({"type": "closed", "reason": "room_deleted"}), || {
                "The room was deleted; stopped listening.".into()
            });
            Ok(())
        }
        CloseReason::Left => {
            let _ = printer.event(json!({"type": "closed", "reason": "left"}), || {
                "Silicon Stream ended the session.".into()
            });
            Ok(())
        }
        other => Err(CliError::from_close(other)),
    }
}
