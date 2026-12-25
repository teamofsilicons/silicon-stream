//! `rooms new | ls | show | set | rm`, and finding a room by id or name.

use serde_json::json;
use silicon_stream::{
    CreateRoom, Member, Room, RoomLive, RuleSpec, StreamClient, TrackInfo, UpdateRoom, Uuid,
};

use crate::ctx::Ctx;
use crate::error::{CliError, CliResult};
use crate::output::{date_time, plural, safe_text, table};

/// The settable fields of a room (from `--name`, `--join`, `--send`).
pub struct Fields {
    pub name: Option<String>,
    pub join: Option<RuleSpec>,
    pub send: Option<RuleSpec>,
}

/// A room by its id, or by the name of exactly one room the caller owns.
pub async fn resolve(client: &StreamClient, room: &str) -> CliResult<Uuid> {
    let room = room.trim();
    if let Ok(id) = Uuid::try_parse(room) {
        return Ok(id);
    }
    let rooms = client.list_rooms().await?;
    let found: Vec<&Room> = rooms.iter().filter(|r| r.name == room).collect();
    match found.as_slice() {
        [one] => Ok(one.id),
        [] => Err(CliError::new(
            "not_found",
            format!("{room:?} is not a room id, and you own no room with that name."),
            "Pass the room's id (silicon-stream rooms ls lists the rooms you own; a name works only for those).",
        )),
        many => Err(CliError::usage_code(
            "ambiguous",
            format!(
                "You own {} rooms named {room:?}: {}.",
                many.len(),
                many.iter()
                    .map(|r| r.id.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            "Pass the id of the one you mean.",
        )),
    }
}

fn title(room: &Room) -> String {
    if room.name.is_empty() {
        format!("{} (unnamed)", room.id)
    } else {
        format!("{} {:?}", room.id, safe_text(&room.name))
    }
}

fn live_text(live: &RoomLive) -> String {
    format!(
        "{}, {}",
        plural(live.member_count() as u64, "member", "members"),
        plural(live.track_count() as u64, "track", "tracks")
    )
}

/// The room's settings, one per line.
fn describe(room: &Room) -> String {
    let mut out = String::new();
    let mut row = |k: &str, v: String| out.push_str(&format!("{k:<9}{v}\n"));
    row("owner", room.owner.to_string());
    row("join", room.join.to_string());
    row("send", room.send.to_string());
    row("created", date_time(room.created_at));
    if room.updated_at != room.created_at {
        row("updated", date_time(room.updated_at));
    }
    row("live", live_text(&room.live));
    out
}

pub fn members_table(members: &[Member]) -> String {
    let rows: Vec<Vec<String>> = members
        .iter()
        .map(|m| {
            vec![
                m.id.clone(),
                m.kind.to_string(),
                m.via.to_string(),
                if m.can_send { "yes" } else { "no" }.into(),
                if m.receive { "yes" } else { "no" }.into(),
                m.session.to_string(),
            ]
        })
        .collect();
    table(
        &["ACCOUNT", "KIND", "VIA", "SENDS", "RECEIVES", "SESSION"],
        &rows,
    )
}

pub fn tracks_table(tracks: &[&TrackInfo]) -> String {
    let rows: Vec<Vec<String>> = tracks
        .iter()
        .map(|t| {
            vec![
                t.id.to_string(),
                t.name.clone(),
                t.mode.to_string(),
                t.content_type
                    .as_deref()
                    .map(safe_text)
                    .unwrap_or_else(|| "-".into()),
                t.sender.to_string(),
                t.via.to_string(),
            ]
        })
        .collect();
    table(&["ID", "NAME", "MODE", "TYPE", "SENDER", "VIA"], &rows)
}

pub async fn new(ctx: &Ctx, fields: Fields) -> CliResult<()> {
    let client = ctx.client().await?;
    let room = client
        .create_room(&CreateRoom {
            name: fields.name,
            join: fields.join,
            send: fields.send,
        })
        .await?;
    ctx.emit(&room, || {
        format!("Created room {}.\n{}", title(&room), describe(&room))
    });
    ctx.note(format!(
        "Next: silicon-stream listen {id} in one terminal, silicon-stream send {id} hello in another.",
        id = room.id
    ));
    Ok(())
}

pub async fn ls(ctx: &Ctx, shared: bool) -> CliResult<()> {
    let client = ctx.client().await?;
    let rooms = if shared {
        client.list_rooms_with_shared().await?
    } else {
        client.list_rooms().await?
    };
    ctx.emit(&json!({ "rooms": rooms }), || {
        if rooms.is_empty() {
            return if shared {
                "You own no rooms and none are shared with you. Make one with: silicon-stream rooms new --name demo".into()
            } else {
                "You own no rooms. Make one with: silicon-stream rooms new --name demo".into()
            };
        }
        let mut headers = vec!["ID", "NAME"];
        if shared {
            headers.push("OWNER");
        }
        headers.extend(["JOIN", "SEND", "MEMBERS", "TRACKS", "CREATED"]);
        let rows: Vec<Vec<String>> = rooms
            .iter()
            .map(|r| {
                let mut row = vec![r.id.to_string(), safe_text(&r.name)];
                if shared {
                    row.push(r.owner.id.clone());
                }
                row.extend([

                    r.join.to_string(),
                    r.send.to_string(),
                    r.live.member_count().to_string(),
                    r.live.track_count().to_string(),
                    date_time(r.created_at),
                ]);
                row
            })
            .collect();
        table(&headers, &rows)
    });
    Ok(())
}

pub async fn show(ctx: &Ctx, room: &str) -> CliResult<()> {
    let client = ctx.client().await?;
    let id = resolve(&client, room).await?;
    let room = client.get_room(id).await?;
    ctx.emit(&room, || {
        let mut out = format!("Room {}\n{}", title(&room), describe(&room));
        if let RoomLive::Full { members, tracks } = &room.live {
            if !members.is_empty() {
                out.push_str("\nMembers\n");
                out.push_str(&members_table(members));
            }
            if !tracks.is_empty() {
                out.push_str("\nTracks\n");
                out.push_str(&tracks_table(&tracks.iter().collect::<Vec<_>>()));
            }
        }
        out
    });
    Ok(())
}

pub async fn set(ctx: &Ctx, room: &str, fields: Fields) -> CliResult<()> {
    if fields.name.is_none() && fields.join.is_none() && fields.send.is_none() {
        return Err(CliError::usage(
            "Nothing to change: give --name, --join and/or --send.",
            "For example: silicon-stream rooms set ROOM --join everyone --send only:si:alice",
        ));
    }
    let client = ctx.client().await?;
    let id = resolve(&client, room).await?;
    let room = client
        .update_room(
            id,
            &UpdateRoom {
                name: fields.name,
                join: fields.join,
                send: fields.send,
            },
        )
        .await?;
    ctx.emit(&room, || {
        format!("Updated room {}.\n{}", title(&room), describe(&room))
    });
    Ok(())
}

pub async fn rm(ctx: &Ctx, room: &str) -> CliResult<()> {
    let client = ctx.client().await?;
    let id = resolve(&client, room).await?;
    client.delete_room(id).await?;
    ctx.emit(&json!({ "deleted": true, "id": id }), || {
        format!("Deleted room {id}; everyone in it was disconnected.")
    });
    Ok(())
}
