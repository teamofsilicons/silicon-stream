//! `stream-server move-data` as a person runs it: the real program, a made-up state file and a
//! real Postgres. All rooms and accounts here are invented.
//!
//! `STREAM_TEST_DATABASE_URL` names a Postgres where these tests may create databases, for
//! example `postgres://postgres:test@127.0.0.1:5432/postgres`. Without it they print a note and
//! pass without checking anything.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool};
use uuid::Uuid;

/// A name and an account that no message may repeat.
const NAME: &str = "Secret plans";
const ACCOUNT: &str = "Ab12xyz";

/// A database of its own for one test, with the tables, and a folder for the file.
struct World {
    admin: PgPool,
    name: String,
    url: String,
    db: PgPool,
    dir: tempfile::TempDir,
}

struct Ran {
    ok: bool,
    out: String,
    err: String,
}

impl From<Output> for Ran {
    fn from(o: Output) -> Self {
        let text = |b: Vec<u8>| String::from_utf8(b).unwrap();
        let ran = Self {
            ok: o.status.success(),
            out: text(o.stdout),
            err: text(o.stderr),
        };
        for secret in [NAME, ACCOUNT, "person:", "postgres://"] {
            assert!(
                !ran.out.contains(secret) && !ran.err.contains(secret),
                "a message repeats {secret:?}:\n{}\n{}",
                ran.out,
                ran.err
            );
        }
        ran
    }
}

fn program(url: &str, args: &[&str]) -> Ran {
    Command::new(env!("CARGO_BIN_EXE_stream-server"))
        .args(args)
        .env_clear()
        .env("DATABASE_URL", url)
        .output()
        .unwrap()
        .into()
}

impl World {
    /// `None` when there is no Postgres to test with.
    async fn empty() -> Option<Self> {
        let Ok(server) = std::env::var("STREAM_TEST_DATABASE_URL") else {
            eprintln!("NOTE: nothing was checked: STREAM_TEST_DATABASE_URL is not set");
            return None;
        };
        let admin = PgPool::connect(&server).await.unwrap();
        let name = format!("stream_move_{}", Uuid::new_v4().simple());
        sqlx::query(AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut url = url::Url::parse(&server).unwrap();
        url.set_path(&name);
        let url = url.to_string();
        Some(Self {
            db: PgPool::connect(&url).await.unwrap(),
            admin,
            name,
            url,
            dir: tempfile::tempdir().unwrap(),
        })
    }

    async fn new() -> Option<Self> {
        let world = Self::empty().await?;
        let ran = program(&world.url, &["migrate"]);
        assert!(ran.ok, "{}", ran.err);
        Some(world)
    }

    async fn end(self) {
        self.db.close().await;
        sqlx::query(AssertSqlSafe(format!(
            "DROP DATABASE {} WITH (FORCE)",
            self.name
        )))
        .execute(&self.admin)
        .await
        .unwrap();
    }

    fn write(&self, data: impl AsRef<[u8]>) -> PathBuf {
        let path = self.dir.path().join(format!("{}.json", Uuid::new_v4()));
        std::fs::write(&path, data).unwrap();
        path
    }

    fn run(&self, file: &Path, flags: &[&str]) -> Ran {
        let mut args = vec!["move-data", "--from", file.to_str().unwrap()];
        args.extend_from_slice(flags);
        program(&self.url, &args)
    }

    /// Moves a file with these rooms.
    fn move_rooms(&self, rooms: &[Value], flags: &[&str]) -> Ran {
        self.run(&self.write(state(rooms)), flags)
    }

    async fn sql(&self, sql: &'static str, id: Uuid) {
        let done = sqlx::query(sql).bind(id).execute(&self.db).await.unwrap();
        assert_eq!(done.rows_affected(), 1, "{sql}");
    }

    /// Everything `move-data` may change, row by row.
    async fn rows(&self) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT 'room ' || id || ' ' || owner_key || ' ' || version || ' ' || config::text FROM rooms
             UNION ALL SELECT 'moved ' || room || ' ' || encode(sha256, 'hex') FROM moved_rooms
             UNION ALL SELECT 'home ' || room || ' ' || copy FROM room_homes ORDER BY 1",
        )
        .fetch_all(&self.db)
        .await
        .unwrap()
    }

    async fn configs(&self) -> BTreeMap<Uuid, (String, i64, Value)> {
        let rows: Vec<(Uuid, String, i64, String)> =
            sqlx::query_as("SELECT id, owner_key, version, config::text FROM rooms")
                .fetch_all(&self.db)
                .await
                .unwrap();
        rows.into_iter()
            .map(|(id, owner, version, text)| {
                (id, (owner, version, serde_json::from_str(&text).unwrap()))
            })
            .collect()
    }

    /// Runs it, and checks that it stopped for this reason and changed nothing.
    async fn refuses(&self, file: &Path, flags: &[&str], says: &[&str]) {
        let before = self.rows().await;
        let ran = self.run(file, flags);
        assert!(!ran.ok, "it should have stopped ({says:?}):\n{}", ran.out);
        assert_eq!(ran.out, "", "nothing on stdout when it stopped");
        for part in says {
            assert!(ran.err.contains(part), "no {part:?} in:\n{}", ran.err);
        }
        assert_eq!(self.rows().await, before, "nothing changed");
    }
}

fn state(rooms: &[Value]) -> String {
    // Written like the old server does it.
    serde_json::to_string_pretty(&json!({"version": 1, "rooms": rooms})).unwrap()
}

fn id(n: u128) -> Uuid {
    Uuid::from_u128(0x0192f3a0_0000_7000_8000_000000000000 + n)
}

fn person(n: u128) -> Value {
    json!({"uuid": Uuid::from_u128(0x550e8400_e29b_41d4_a716_000000000000 + n), "kind": "carbon"})
}

/// A room as the old server wrote it.
fn room(n: u128) -> Value {
    json!({
        "id": id(n),
        "name": NAME,
        "owner": person(1),
        "join": {"mode": "only", "accounts": [{"uuid": ACCOUNT, "kind": "silicon"}, person(2)]},
        "send": {"mode": "everyone"},
        "created_at": "2026-10-31T12:00:00Z",
        "updated_at": "2026-10-31T12:00:00.123456789Z",
    })
}

fn with(mut room: Value, changes: Value) -> Value {
    for (field, value) in changes.as_object().unwrap() {
        room[field] = value.clone();
    }
    room
}

/// One room of every odd kind.
fn odd_rooms() -> Vec<Value> {
    let many: Vec<Value> = (0..1000).map(person).collect();
    vec![
        room(1),
        with(room(2), json!({"name": ""})),
        with(room(3), json!({"name": "🦀".repeat(100)})),
        with(room(4), json!({"name": "غرفة الاجتماعات \u{202e}שלום"})),
        with(
            room(5),
            json!({"name": "\"quotes\" \\ {json} 'and' $1 %s <b>"}),
        ),
        with(
            room(6),
            json!({"join": {"mode": "only", "accounts": many.clone()}}),
        ),
        with(
            room(7),
            json!({"join": {"mode": "except", "accounts": many}}),
        ),
        with(
            room(8),
            json!({"organization": {"id": "org-1", "teams": {"team-b": "write", "team-a": "read"}}}),
        ),
        with(
            room(9),
            json!({"organization": {"id": "org-1", "teams": {}}}),
        ),
        with(
            room(10),
            json!({"owner": {"uuid": ACCOUNT, "kind": "silicon"}}),
        ),
        with(
            room(11),
            json!({"created_at": "2026-01-01T00:00:00.5Z", "updated_at": "2026-01-01T00:00:00.000000001Z"}),
        ),
        with(
            room(12),
            json!({"join": {"mode": "only", "accounts": []}, "send": {"mode": "only", "accounts": [person(3)]}}),
        ),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn every_odd_room_arrives_exactly_as_it_was() {
    let Some(w) = World::new().await else { return };
    let rooms = odd_rooms();
    let file = w.write(state(&rooms));
    // Read-only, as it should be used.
    let mut permissions = std::fs::metadata(&file).unwrap().permissions();
    permissions.set_readonly(true);
    std::fs::set_permissions(&file, permissions).unwrap();
    let before = (
        std::fs::read(&file).unwrap(),
        std::fs::metadata(&file).unwrap().modified().unwrap(),
    );

    let first = w.run(&file, &[]);
    assert!(first.ok, "{}", first.err);
    assert!(
        first
            .out
            .contains("12 rooms in the file: 12 new, 0 updated, 0 already here"),
        "{}",
        first.out
    );
    assert!(
        first.out.contains("12 rooms in Postgres in all"),
        "{}",
        first.out
    );

    let here = w.configs().await;
    assert_eq!(here.len(), rooms.len());
    for room in &rooms {
        let id: Uuid = room["id"].as_str().unwrap().parse().unwrap();
        let (owner, version, config) = &here[&id];
        assert_eq!(config, room);
        assert_eq!(*version, 1);
        let expected = match room["organization"]["id"].as_str() {
            Some(org) => format!("organization:{org}"),
            None => format!("person:{}", room["owner"]["uuid"].as_str().unwrap()),
        };
        assert_eq!(*owner, expected);
    }

    // The file is as it was: same bytes, same time.
    let after = (
        std::fs::read(&file).unwrap(),
        std::fs::metadata(&file).unwrap().modified().unwrap(),
    );
    assert_eq!(before, after);

    // A second run finds everything there: nothing doubles, the checksum is the same.
    let rows = w.rows().await;
    let second = w.run(&file, &[]);
    assert!(second.ok, "{}", second.err);
    assert!(
        second
            .out
            .contains("12 rooms in the file: 0 new, 0 updated, 12 already here"),
        "{}",
        second.out
    );
    let sha = |out: &str| {
        let line = out.lines().find(|l| l.starts_with("sha256 ")).unwrap();
        line.split([' ', ',']).nth(1).unwrap().to_owned()
    };
    assert_eq!(sha(&first.out), sha(&second.out));
    assert_eq!(sha(&first.out).len(), 64);
    assert_eq!(w.rows().await, rows);
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_room_without_the_newer_fields_gets_their_defaults() {
    let Some(w) = World::new().await else { return };
    let mut old = room(1);
    old.as_object_mut().unwrap().remove("name");
    let ran = w.move_rooms(&[old], &[]);
    assert!(ran.ok, "{}", ran.err);
    let (_, _, config) = &w.configs().await[&id(1)];
    assert_eq!(config, &with(room(1), json!({"name": ""})));
    assert!(config.get("organization").is_none());
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_run_takes_over_what_the_old_server_changed() {
    let Some(w) = World::new().await else { return };
    assert!(w.move_rooms(&[room(1), room(2)], &[]).ok);
    // Meanwhile on the old server: room 1 went to an organization, room 3 is new.
    let changed = with(
        room(1),
        json!({"name": "later", "updated_at": "2026-11-01T00:00:00Z",
               "organization": {"id": "org-2", "teams": {}}}),
    );
    let ran = w.move_rooms(&[changed.clone(), room(2), room(3)], &[]);
    assert!(ran.ok, "{}", ran.err);
    assert!(
        ran.out.contains("1 new, 1 updated, 1 already here"),
        "{}",
        ran.out
    );
    let here = w.configs().await;
    assert_eq!(here[&id(1)], ("organization:org-2".into(), 2, changed));
    assert_eq!((here[&id(2)].1, here[&id(3)].1), (1, 1));

    // The first file again: it is older now. Going back would lose the change.
    let first = w.write(state(&[room(1), room(2), room(3)]));
    w.refuses(&first, &[], &["newer here", "1 room", &id(1).to_string()])
        .await;
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_changed_here_stops_everything() {
    let Some(w) = World::new().await else { return };
    assert!(w.move_rooms(&[room(1), room(2), room(3)], &[]).ok);
    // The new server changed room 2, as it does: the settings and the version.
    w.sql(
        "UPDATE rooms SET version = version + 1, config = config || '{\"name\": \"new\", \"updated_at\": \"2026-12-01T00:00:00Z\"}' WHERE id = $1",
        id(2),
    )
    .await;
    // Room 1 has a newer state and room 4 is new: they don't arrive either.
    let later = json!({"updated_at": "2026-12-24T00:00:00Z"});
    let rooms = [
        with(room(1), later.clone()),
        with(room(2), later),
        room(3),
        room(4),
    ];
    let file = w.write(state(&rooms));
    let two = id(2).to_string();
    w.refuses(&file, &[], &["1 room changed or made here", &two])
        .await;
    // Also when the file has not changed at all, and with the flag.
    let same = w.write(state(&[room(1), room(2), room(3)]));
    w.refuses(&same, &[], &["1 room changed or made here", &two])
        .await;
    // And when the old server deleted the room that was changed here.
    let without = w.write(state(&[room(1), room(3)]));
    w.refuses(
        &without,
        &["--remove-missing"],
        &["changed or made here", &two],
    )
    .await;
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_deleted_here_does_not_come_back() {
    let Some(w) = World::new().await else { return };
    let rooms = [room(1), room(2)];
    assert!(w.move_rooms(&rooms, &[]).ok);
    w.sql("DELETE FROM rooms WHERE id = $1", id(1)).await;
    let file = w.write(state(&rooms));
    w.refuses(&file, &[], &["1 room deleted here", &id(1).to_string()])
        .await;
    // Deleted on both sides: that is fine.
    let ran = w.move_rooms(&[room(2)], &[]);
    assert!(ran.ok, "{}", ran.err);
    assert_eq!(w.configs().await.len(), 1);
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rooms_missing_in_the_file_go_only_with_the_flag() {
    let Some(w) = World::new().await else { return };
    assert!(w.move_rooms(&[room(1), room(2), room(3)], &[]).ok);
    // A room that was made here never came from a file.
    let made_here = with(room(9), json!({"name": "made here"}));
    sqlx::query("INSERT INTO rooms (id, owner_key, config) VALUES ($1, 'person:x', $2::jsonb)")
        .bind(id(9))
        .bind(made_here.to_string())
        .execute(&w.db)
        .await
        .unwrap();

    let file = w.write(state(&[room(2)]));
    let (one, three) = (id(1).to_string(), id(3).to_string());
    w.refuses(
        &file,
        &[],
        &[
            "2 rooms moved from an earlier file",
            "--remove-missing",
            &one,
            &three,
        ],
    )
    .await;

    let ran = w.run(&file, &["--remove-missing"]);
    assert!(ran.ok, "{}", ran.err);
    assert!(ran.out.contains("2 rooms removed"), "{}", ran.out);
    assert!(
        ran.out.contains(&one) && ran.out.contains(&three),
        "{}",
        ran.out
    );
    assert_eq!(
        w.configs().await.into_keys().collect::<Vec<_>>(),
        [id(2), id(9)]
    );
    assert!(file.exists(), "only Postgres changes");
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_list_moves_nothing_and_removes_nothing() {
    let Some(w) = World::new().await else { return };
    let empty = w.write(state(&[]));
    let ran = w.run(&empty, &[]);
    assert!(ran.ok, "{}", ran.err);
    assert!(ran.out.contains("0 rooms in the file"), "{}", ran.out);
    w.refuses(&empty, &["--remove-missing"], &["no rooms at all"])
        .await;

    assert!(w.move_rooms(&[room(1), room(2)], &[]).ok);
    for flags in [&[][..], &["--remove-missing"]] {
        w.refuses(&empty, flags, &["no rooms at all"]).await;
    }
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn files_with_anything_unclear_are_refused() {
    let Some(w) = World::new().await else { return };
    let good = state(&[room(1), room(2)]);
    let cases: Vec<(String, &str)> = vec![
        (good[..good.len() / 2].to_owned(), "ends too early"),
        (String::new(), "ends too early"),
        ("not json".into(), "not JSON"),
        (state(&[room(1), room(2), room(1)]), "1 room more than once"),
        (state(&[with(room(1), json!({"color": NAME}))]), "color"),
        (
            good.replace("\"version\": 1", "\"version\": 2"),
            "version 2",
        ),
        (good.replace("\"rooms\"", "\"halls\""), "is not valid"),
        (good.replace("\"everyone\"", "\"nobody\""), "is not valid"),
        (
            good.replace("2026-10-31T12:00:00Z", "yesterday"),
            "is not valid",
        ),
    ];
    for (data, says) in cases {
        let file = w.write(data);
        w.refuses(&file, &[], &[says]).await;
    }
    let missing = w.dir.path().join("nothing-here.json");
    w.refuses(&missing, &[], &["cannot be opened"]).await;
    assert!(!missing.exists());
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_somebody_has_open_is_left_alone() {
    let Some(w) = World::new().await else { return };
    assert!(w.move_rooms(&[room(1), room(2)], &[]).ok);
    let copy = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO copies (id, http_addr, quic_addr, certificate_sha256, valid_until)
         VALUES ($1, '10.0.0.1:8080', '10.0.0.1:8781', sha256('x'), clock_timestamp() + interval '1 hour')",
    )
    .bind(copy)
    .execute(&w.db)
    .await
    .unwrap();
    sqlx::query("INSERT INTO room_homes (room, copy) VALUES ($1, $3), ($2, $3)")
        .bind(id(1))
        .bind(id(2))
        .bind(copy)
        .execute(&w.db)
        .await
        .unwrap();
    // A copy of the server has both rooms open, and would go on with the old settings of room 1.
    let newer = with(room(1), json!({"updated_at": "2026-12-01T00:00:00Z"}));
    let file = w.write(state(&[newer, room(2)]));
    w.refuses(&file, &[], &["1 room in use", &id(1).to_string()])
        .await;

    // Its time has run out: the room is taken from it, so that it notices when it wakes up.
    w.sql(
        "UPDATE copies SET valid_until = clock_timestamp() - interval '1 second' WHERE id = $1",
        copy,
    )
    .await;
    let ran = w.run(&file, &[]);
    assert!(ran.ok, "{}", ran.err);
    let homes: Vec<Uuid> = sqlx::query_scalar("SELECT room FROM room_homes")
        .fetch_all(&w.db)
        .await
        .unwrap();
    assert_eq!(homes, [id(2)], "a room that did not change keeps its home");
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_difference_at_the_end_keeps_nothing() {
    let Some(w) = World::new().await else { return };
    // Something in Postgres changes what is written: only reading back can notice that.
    sqlx::raw_sql(
        "CREATE FUNCTION spoil() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF NEW.config ->> 'id' LIKE '%2' THEN NEW.config := NEW.config || '{\"name\": \"other\"}'; END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER spoil BEFORE INSERT ON rooms FOR EACH ROW EXECUTE FUNCTION spoil();",
    )
    .execute(&w.db)
    .await
    .unwrap();
    let file = w.write(state(&[room(1), room(2), room(3)]));
    w.refuses(
        &file,
        &[],
        &["not the same in Postgres", &id(2).to_string()],
    )
    .await;
    assert!(
        w.rows().await.is_empty(),
        "also not the rooms that were right"
    );
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_runs_at_the_same_moment_do_not_double_anything() {
    let Some(w) = World::new().await else { return };
    let file = w.write(state(&odd_rooms()));
    let runs = std::thread::scope(|s| {
        let runs: Vec<_> = (0..4).map(|_| s.spawn(|| w.run(&file, &[]))).collect();
        runs.into_iter()
            .map(|r| r.join().unwrap())
            .collect::<Vec<_>>()
    });
    for ran in &runs {
        assert!(ran.ok, "{}", ran.err);
    }
    let new = runs.iter().filter(|r| r.out.contains(" 12 new")).count();
    assert_eq!(new, 1, "one run copies, the others find everything there");
    assert_eq!(w.configs().await.len(), 12);
    w.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_tables_it_says_what_to_do() {
    let Some(w) = World::empty().await else {
        return;
    };
    let ran = w.move_rooms(&[room(1)], &[]);
    assert!(!ran.ok);
    assert!(ran.err.contains("migrate"), "{}", ran.err);
    w.end().await;
}
