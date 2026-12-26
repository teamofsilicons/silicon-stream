//! `stream-server move-data --from PATH`: copies the rooms of the old state file into Postgres.
//!
//! Nothing may get lost or double here, so every doubt stops it: then nothing in Postgres has
//! changed. The file is only read. Everything runs in one transaction, and before that ends the
//! rooms are read back and compared with the file.
//!
//! It is made to run more than once: first as a rehearsal, then again with the last state of the
//! old server. `moved_rooms` remembers the SHA-256 of every room as it came from a file. With it
//! a second run knows what happened to a room here since then:
//!
//! | In Postgres | In the file | What happens |
//! |---|---|---|
//! | never seen | there | copied |
//! | as it was moved | the same | nothing |
//! | as it was moved | newer | the newer state is taken over |
//! | as it was moved | older | stop: this is an older file |
//! | changed here, or made here | something else | stop |
//! | moved, then deleted here | there | stop, or it would come back to life |
//! | as it was moved | missing | stop, or removed with `--remove-missing` |
//!
//! Messages hold counts, checksums and room ids, never the names or accounts of a room.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::fs::File;
use std::io::Read;
use std::path::Path;

use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::rooms::RoomConfig;

/// The only version of the state file there has ever been.
const FORMAT_VERSION: u32 = 1;

/// The old server's state file.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StateFile {
    version: u32,
    rooms: Vec<RoomConfig>,
}

type Rooms = BTreeMap<Uuid, RoomConfig>;
type Sha = [u8; 32];

/// Copies every room of the state file at `from` into Postgres, or nothing at all. Rooms that
/// came from an earlier file and are missing in this one stop it, or are removed from Postgres
/// with `remove_missing`.
pub async fn run(pool: &PgPool, from: &Path, remove_missing: bool) -> anyhow::Result<()> {
    let rooms = read(from).with_context(|| format!("reading {}", from.display()))?;
    let moved = copy(pool, &rooms, remove_missing)
        .await
        .context("nothing was changed in Postgres")?;
    println!("{moved}");
    Ok(())
}

// ---- the file ----------------------------------------------------------------------------

fn read(from: &Path) -> anyhow::Result<Rooms> {
    // Unlike the old server: a missing file is an error here, not "no rooms".
    let mut file = File::open(from).context("the state file cannot be opened")?;
    let mut data = Vec::new();
    file.read_to_end(&mut data)
        .context("the state file cannot be read")?;
    parse(&data)
}

/// The rooms of a state file by id. Refuses everything that would not arrive in Postgres
/// exactly as it is in the file.
fn parse(data: &[u8]) -> anyhow::Result<Rooms> {
    let raw: Value = serde_json::from_slice(data).map_err(broken)?;
    // Before the rest: another version may look different.
    let version = raw.get("version").and_then(Value::as_u64);
    ensure!(
        version == Some(u64::from(FORMAT_VERSION)),
        "the state file has format version {}, only {FORMAT_VERSION} can be moved",
        version.map_or("unknown".to_owned(), |v| v.to_string())
    );
    // The same types the old server reads it with. Refuses a field that appears twice.
    let file: StateFile = serde_json::from_slice(data).map_err(broken)?;

    let kept = serde_json::to_value(&file).context("writing the rooms as JSON")?;
    let list = |v: &Value| v["rooms"].as_array().cloned().unwrap_or_default();
    for (config, (raw, kept)) in file.rooms.iter().zip(list(&raw).iter().zip(&list(&kept))) {
        if let Some(field) = lost(raw, kept) {
            bail!(
                "room {}: `{field}` would not arrive as it is in the file. This version doesn't know it or reads it differently",
                config.id
            );
        }
    }

    let mut rooms = Rooms::new();
    let mut double = BTreeSet::new();
    for config in file.rooms {
        let id = config.id;
        if rooms.insert(id, config).is_some() {
            double.insert(id);
        }
    }
    ensure!(
        double.is_empty(),
        "{} more than once in the file: {}",
        count(double.len()),
        list_ids(&double)
    );
    Ok(rooms)
}

/// Where the file is broken, without quoting it: serde's own message can repeat a name.
fn broken(e: serde_json::Error) -> anyhow::Error {
    let what = match e.classify() {
        serde_json::error::Category::Eof => "it ends too early",
        serde_json::error::Category::Data => "a field is unknown, missing, double or wrong",
        _ => "it is not JSON",
    };
    anyhow::anyhow!(
        "it is not valid at line {}, column {}: {what}",
        e.line(),
        e.column()
    )
}

/// The first field of `raw` that is not in `kept` with the same value. `kept` may have more:
/// fields an old file leaves out get their default.
fn lost(raw: &Value, kept: &Value) -> Option<String> {
    let inside = |name: String, raw: &Value, kept: Option<&Value>| match kept {
        None => Some(name),
        Some(kept) => lost(raw, kept).map(|deeper| match deeper.as_str() {
            "" => name,
            _ => format!("{name}.{deeper}"),
        }),
    };
    match (raw, kept) {
        (Value::Object(raw), Value::Object(kept)) => raw
            .iter()
            // "No organization" may be written as null.
            .filter(|(name, value)| !(value.is_null() && *name == "organization"))
            .find_map(|(name, value)| inside(name.clone(), value, kept.get(name))),
        (Value::Array(raw), Value::Array(kept)) if raw.len() == kept.len() => raw
            .iter()
            .zip(kept)
            .enumerate()
            .find_map(|(i, (raw, kept))| inside(i.to_string(), raw, Some(kept))),
        _ => (raw != kept).then(String::new),
    }
}

// ---- checksums ---------------------------------------------------------------------------

/// The settings as the server writes them: always the same bytes for the same settings.
fn canonical(config: &RoomConfig) -> anyhow::Result<Vec<u8>> {
    serde_json::to_vec(config).context("writing a room as JSON")
}

fn sha(config: &RoomConfig) -> anyhow::Result<Sha> {
    Ok(Sha256::digest(canonical(config)?).into())
}

/// One checksum over all rooms, sorted by id.
fn sha_of_all(rooms: &Rooms) -> anyhow::Result<Sha> {
    let mut all = Sha256::new();
    for config in rooms.values() {
        all.update(canonical(config)?);
        all.update(b"\n");
    }
    Ok(all.finalize().into())
}

// ---- Postgres ----------------------------------------------------------------------------

/// What a run did.
#[derive(Debug, Default, PartialEq, Eq)]
struct Moved {
    new: usize,
    updated: usize,
    unchanged: usize,
    removed: BTreeSet<Uuid>,
    sha256: Sha,
    in_postgres: i64,
}

impl fmt::Display for Moved {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "{} in the file: {} new, {} updated, {} already here",
            count(self.new + self.updated + self.unchanged),
            self.new,
            self.updated,
            self.unchanged
        )?;
        if !self.removed.is_empty() {
            writeln!(
                f,
                "{} removed from Postgres, because the file no longer has them: {}",
                count(self.removed.len()),
                list_ids(&self.removed)
            )?;
        }
        let sha: String = self.sha256.iter().map(|b| format!("{b:02x}")).collect();
        writeln!(f, "sha256 {sha}, the same in the file and in Postgres")?;
        write!(f, "{} in Postgres in all", count(self.in_postgres))
    }
}

fn count(n: impl fmt::Display) -> String {
    let n = n.to_string();
    format!("{n} room{}", if n == "1" { "" } else { "s" })
}

fn list_ids(ids: &BTreeSet<Uuid>) -> String {
    ids.iter()
        .map(Uuid::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Why rooms cannot be moved.
#[derive(Default)]
struct Doubts {
    changed_here: BTreeSet<Uuid>,
    deleted_here: BTreeSet<Uuid>,
    older_file: BTreeSet<Uuid>,
    missing: BTreeSet<Uuid>,
    in_use: BTreeSet<Uuid>,
}

impl Doubts {
    fn check(&self) -> anyhow::Result<()> {
        let reasons: Vec<String> = [
            (&self.changed_here, "changed or made here since then"),
            (&self.deleted_here, "deleted here since then"),
            (&self.older_file, "newer here than in the file"),
            (
                &self.missing,
                "moved from an earlier file and missing in this one (--remove-missing removes them here)",
            ),
            (
                &self.in_use,
                "in use right now (stop the servers of this database first)",
            ),
        ]
        .into_iter()
        .filter(|(ids, _)| !ids.is_empty())
        .map(|(ids, why)| format!("{} {why}: {}", count(ids.len()), list_ids(ids)))
        .collect();
        ensure!(reasons.is_empty(), "stopped. {}", reasons.join(". "));
        Ok(())
    }
}

async fn copy(pool: &PgPool, rooms: &Rooms, remove_missing: bool) -> anyhow::Result<Moved> {
    ensure!(
        !(remove_missing && rooms.is_empty()),
        "stopped. The file has no rooms at all, and an empty file never removes anything"
    );
    let mut tx = pool.begin().await.context("starting a transaction")?;
    sqlx::query("SET LOCAL lock_timeout = '30s'")
        .execute(&mut *tx)
        .await?;
    // Until the end nobody else changes a room or becomes the home of one, and no second
    // move-data runs. Reading goes on.
    sqlx::query("LOCK TABLE rooms, moved_rooms IN EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await
        .context("waiting until nobody else changes rooms")?;

    let before: HashMap<Uuid, Sha> = sqlx::query_as("SELECT room, sha256 FROM moved_rooms")
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|(room, sha): (Uuid, Vec<u8>)| Ok((room, sha.try_into().ok().context("bad sha256")?)))
        .collect::<anyhow::Result<_>>()
        .context("reading which rooms were moved before")?;
    let wanted: Vec<Uuid> = rooms.keys().chain(before.keys()).copied().collect();
    let here = load(&mut tx, &wanted).await?;

    let mut moved = Moved::default();
    let mut doubts = Doubts::default();
    let (mut insert, mut update) = (Vec::new(), Vec::new());
    for (id, config) in rooms {
        let new = sha(config)?;
        match (here.get(id), before.get(id)) {
            (None, None) => insert.push((config, new)),
            (None, Some(_)) => {
                doubts.deleted_here.insert(*id);
            }
            (Some(now), old) => {
                let current = sha(now)?;
                if current == new {
                    moved.unchanged += 1;
                    remember(&mut tx, id, &new).await?;
                } else if old != Some(&current) {
                    doubts.changed_here.insert(*id);
                } else if config.updated_at < now.updated_at {
                    doubts.older_file.insert(*id);
                } else {
                    update.push((config, new));
                }
            }
        }
    }
    for (id, old) in &before {
        if rooms.contains_key(id) {
            continue;
        }
        match here.get(id) {
            // Gone on both sides.
            None => {}
            Some(now) if sha(now)? == *old => {
                moved.removed.insert(*id);
            }
            Some(_) => {
                doubts.changed_here.insert(*id);
            }
        }
    }
    if !moved.removed.is_empty() {
        ensure!(
            !rooms.is_empty(),
            "stopped. The file has no rooms at all, but {} came from an earlier one",
            count(moved.removed.len())
        );
        if !remove_missing {
            doubts.missing = moved.removed.clone();
        }
    }
    // A copy of the server that has one of these rooms open would go on with its old settings.
    // The same rule as between copies: while its time runs, the room is its own. After that it
    // may be taken away, and a copy that wakes up again sees that. A copy renews its time under
    // the same row lock.
    let touched: Vec<Uuid> = update
        .iter()
        .map(|(config, _)| config.id)
        .chain(moved.removed.iter().copied())
        .collect();
    doubts.in_use = sqlx::query_as(
        "SELECT h.room, c.valid_until > clock_timestamp() FROM room_homes h JOIN copies c ON c.id = h.copy WHERE h.room = ANY($1) FOR UPDATE OF c",
    )
    .bind(&touched)
    .fetch_all(&mut *tx)
    .await
    .context("asking which rooms are in use")?
    .into_iter()
    .filter_map(|(room, in_use): (Uuid, bool)| in_use.then_some(room))
    .collect();
    doubts.check()?;
    sqlx::query("DELETE FROM room_homes WHERE room = ANY($1)")
        .bind(&touched)
        .execute(&mut *tx)
        .await
        .context("taking rooms away from a copy that is gone")?;

    for (config, sha) in &insert {
        sqlx::query("INSERT INTO rooms (id, owner_key, config) VALUES ($1, $2, $3::jsonb)")
            .bind(config.id)
            .bind(config.owner_key_text())
            .bind(String::from_utf8(canonical(config)?)?)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("writing room {}", config.id))?;
        remember(&mut tx, &config.id, sha).await?;
    }
    for (config, sha) in &update {
        sqlx::query(
            "UPDATE rooms SET owner_key = $2, config = $3::jsonb, version = version + 1 WHERE id = $1",
        )
        .bind(config.id)
        .bind(config.owner_key_text())
        .bind(String::from_utf8(canonical(config)?)?)
        .execute(&mut *tx)
        .await
        .with_context(|| format!("updating room {}", config.id))?;
        remember(&mut tx, &config.id, sha).await?;
    }
    let removed: Vec<Uuid> = moved.removed.iter().copied().collect();
    for table in [
        "DELETE FROM rooms WHERE id = ANY($1)",
        "DELETE FROM moved_rooms WHERE room = ANY($1)",
    ] {
        sqlx::query(table)
            .bind(&removed)
            .execute(&mut *tx)
            .await
            .context("removing the rooms that are missing in the file")?;
    }
    (moved.new, moved.updated) = (insert.len(), update.len());

    moved.sha256 = compare(&mut tx, rooms, &removed).await?;
    moved.in_postgres = sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(&mut *tx)
        .await
        .context("counting the rooms")?;
    tx.commit().await.context("saving the rooms")?;
    Ok(moved)
}

/// The settings of these rooms, as Postgres has them. Also checks whose rooms they count as.
async fn load(tx: &mut Transaction<'_, Postgres>, ids: &[Uuid]) -> anyhow::Result<Rooms> {
    let rows: Vec<(Uuid, String, String)> =
        sqlx::query_as("SELECT id, owner_key, config::text FROM rooms WHERE id = ANY($1)")
            .bind(ids)
            .fetch_all(&mut **tx)
            .await
            .context("reading the rooms from Postgres")?;
    let mut rooms = Rooms::new();
    for (id, owner_key, text) in rows {
        let config: RoomConfig = serde_json::from_str(&text)
            .map_err(broken)
            .with_context(|| format!("reading room {id} from Postgres"))?;
        ensure!(
            config.id == id && config.owner_key_text() == owner_key,
            "room {id} in Postgres does not fit its own row"
        );
        rooms.insert(id, config);
    }
    Ok(rooms)
}

async fn remember(tx: &mut Transaction<'_, Postgres>, id: &Uuid, sha: &Sha) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO moved_rooms (room, sha256) VALUES ($1, $2) ON CONFLICT (room) DO UPDATE SET sha256 = excluded.sha256",
    )
    .bind(id)
    .bind(&sha[..])
    .execute(&mut **tx)
    .await
    .with_context(|| format!("remembering that room {id} was moved"))?;
    Ok(())
}

/// Reads everything back and compares it with the file: the count, every room and the checksum
/// over all of them. Returns that checksum.
async fn compare(
    tx: &mut Transaction<'_, Postgres>,
    rooms: &Rooms,
    removed: &[Uuid],
) -> anyhow::Result<Sha> {
    let ids: Vec<Uuid> = rooms.keys().copied().collect();
    let back = load(tx, &ids).await?;
    ensure!(
        back.len() == rooms.len(),
        "{} in the file, but {} in Postgres",
        count(rooms.len()),
        back.len()
    );
    for (id, config) in rooms {
        ensure!(
            back.get(id).map(canonical).transpose()? == Some(canonical(config)?),
            "room {id} is not the same in Postgres as in the file"
        );
    }
    ensure!(
        load(tx, removed).await?.is_empty(),
        "a room that should be removed is still in Postgres"
    );
    let (file, postgres) = (sha_of_all(rooms)?, sha_of_all(&back)?);
    ensure!(
        file == postgres,
        "the checksum over all rooms is not the same in Postgres as in the file"
    );
    Ok(postgres)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn room(id: u128) -> Value {
        json!({
            "id": Uuid::from_u128(id), "name": "Secret name",
            "owner": {"uuid": Uuid::from_u128(1), "kind": "silicon"},
            "join": {"mode": "only", "accounts": [{"uuid": "Ab12xyz", "kind": "carbon"}]},
            "send": {"mode": "everyone"},
            "created_at": "2026-10-31T12:00:00Z", "updated_at": "2026-10-31T12:00:00.123456789Z",
        })
    }

    fn file(rooms: &[Value]) -> anyhow::Result<Rooms> {
        parse(&serde_json::to_vec(&json!({"version": 1, "rooms": rooms})).unwrap())
    }

    /// A refusal names no names.
    fn refused(result: anyhow::Result<Rooms>, says: &str) {
        let message = format!("{:#}", result.unwrap_err());
        assert!(message.contains(says), "{message}");
        assert!(
            !message.contains("Secret") && !message.contains("Ab12xyz"),
            "{message}"
        );
    }

    #[test]
    fn reads_what_the_old_server_wrote() {
        let mut old = room(2);
        old.as_object_mut().unwrap().remove("name");
        old["organization"] = Value::Null;
        let rooms = file(&[room(3), old]).unwrap();
        assert_eq!(rooms.len(), 2);
        assert_eq!(rooms.values().next().unwrap().name, "");
        assert!(file(&[]).unwrap().is_empty());
        assert_ne!(sha(&rooms[&Uuid::from_u128(3)]).unwrap(), [0; 32]);
    }

    #[test]
    fn refuses_what_would_get_lost() {
        for (field, value) in [
            ("color", json!("red")),
            ("created_at", json!("2026-10-31T12:00:00.5000Z")),
            ("send", json!({"mode": "everyone", "accounts": []})),
            (
                "owner",
                json!({"uuid": Uuid::from_u128(1), "kind": "silicon", "nick": "x"}),
            ),
        ] {
            let mut changed = room(2);
            changed[field] = value;
            refused(file(&[changed]), field);
        }
        let mut deep = room(2);
        deep["join"]["accounts"][0]["nick"] = json!("x");
        refused(file(&[deep]), "`join.accounts.0.nick`");
    }

    #[test]
    fn refuses_broken_files() {
        let mut wrong = room(2);
        wrong["name"] = json!({"Secret": 1});
        refused(file(&[wrong]), "line 1, column");
        refused(file(&[room(2), room(3), room(2)]), "1 room more than once");
        refused(parse(b"{\"version\":1,\"rooms\":["), "ends too early");
        refused(parse(b"hello"), "not JSON");
        refused(parse(b""), "ends too early");
        refused(parse(b"[]"), "version unknown");
        refused(parse(br#"{"version":2,"rooms":[]}"#), "version 2");
        refused(parse(br#"{"version":1}"#), "line 1");
        refused(parse(br#"{"version":1,"rooms":[],"more":1}"#), "unknown");
        let twice =
            serde_json::to_string(&room(2))
                .unwrap()
                .replacen('{', "{\"name\":\"Secret two\",", 1);
        refused(
            parse(format!("{{\"version\":1,\"rooms\":[{twice}]}}").as_bytes()),
            "double",
        );
    }
}
