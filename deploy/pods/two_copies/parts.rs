//! The parts of the two copies test. Each one runs in its own small world.

use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use reqwest::Method;
use serde_json::{Value, json};
use silicon_stream::proto::Mode;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use uuid::Uuid;

use super::neighbours::{ALICE, BOB, CAROL, MALLORY, NEVER_IN_LOGS, ORG, User};
use super::person::{Person, Track, WAIT, Way, What};
use super::slow::{Slow, quic_endpoint, tls};
use super::world::{CERTIFICATE, Door, SHARED, World, id_of};

const COPIES: [Door; 2] = [Door::Copy(1), Door::Copy(2)];
/// A copy with nothing to do ends within this.
const SOON: Duration = Duration::from_secs(25);
/// A frame that nobody may ever find in a log.
const SECRET_FRAME: &str = "a made-up secret in a frame";

/// The world lives as long as the program: many tasks use it.
async fn new_world(settings: &[(&str, &str)]) -> &'static World {
    Box::leak(Box::new(World::start(settings).await))
}

fn measured(what: &str, time: Duration) {
    println!("measured: {what}: {:.2} s", time.as_secs_f64());
}

async fn logs_are_clean(world: &World, copies: &[u8]) {
    for n in copies {
        let logs = world.logs(*n).await;
        for secret in NEVER_IN_LOGS.into_iter().chain([SECRET_FRAME, "made up"]) {
            assert!(
                !logs.contains(secret),
                "copy {n} writes {secret:?} into its log"
            );
        }
        // JSON lines, as the standard wants them.
        for line in logs.lines().filter(|l| !l.is_empty()) {
            assert!(
                serde_json::from_str::<Value>(line).is_ok(),
                "copy {n} logs something that is not JSON: {line}"
            );
        }
    }
}

// ---- points 1 and 5 ----------------------------------------------------------------------

/// A room without what changes by itself.
fn settings(mut room: Value) -> Value {
    room.as_object_mut().expect("a room").remove("live");
    room
}

pub async fn saved() {
    let world = new_world(&[("STREAM_MAX_ROOMS_PER_OWNER", "40")]).await;
    let copies = world.pair();
    tokio::time::sleep(Duration::from_secs(5)).await;
    println!(
        "measured: memory of an idle copy: {}",
        world.memory(1).await
    );

    // The same token at both copies, one after the other.
    let token = world.neighbours.token(&ALICE);
    for door in world.doors() {
        let me = world
            .call(door, Method::GET, "/v1/me", Some(&token), None)
            .await;
        assert_eq!((me.status, me.json()["id"].as_str()), (200, Some(ALICE.id)));
    }

    let mut kept = Vec::new();
    for i in 0..30 {
        let (one, two) = if i % 2 == 0 {
            (copies[0], copies[1])
        } else {
            (copies[1], copies[0])
        };
        let body =
            json!({"name": format!("room {i}"), "join": {"mode": "only", "accounts": [BOB.id]}});
        let made = world
            .ask_as(&ALICE, one, Method::POST, "/v1/rooms", Some(body), 201)
            .await;
        let path = format!("/v1/rooms/{}", id_of(&made));
        assert_eq!(
            settings(world.ask_as(&BOB, two, Method::GET, &path, None, 200).await),
            settings(made)
        );
        world
            .ask_as(&CAROL, two, Method::GET, &path, None, 404)
            .await;

        // A change at the second copy counts at the first one at once.
        let change = json!({"name": format!("changed {i} 🦀"), "join": {"mode": "only", "accounts": [CAROL.id]}});
        let changed = world
            .ask_as(&ALICE, two, Method::PATCH, &path, Some(change), 200)
            .await;
        assert_eq!(
            settings(
                world
                    .ask_as(&CAROL, one, Method::GET, &path, None, 200)
                    .await
            ),
            settings(changed.clone())
        );
        world.ask_as(&BOB, one, Method::GET, &path, None, 404).await;
        if i % 3 == 0 {
            world
                .ask_as(&ALICE, one, Method::DELETE, &path, None, 204)
                .await;
            world
                .ask_as(&ALICE, two, Method::GET, &path, None, 404)
                .await;
        } else {
            kept.push((path, settings(changed)));
        }
    }
    for door in world.doors() {
        let list = world
            .ask_as(&ALICE, door, Method::GET, "/v1/rooms", None, 200)
            .await;
        assert_eq!(
            list["rooms"].as_array().map(Vec::len),
            Some(kept.len()),
            "rooms in the list at {door:?}"
        );
    }

    // The limit of rooms holds for both copies together, also at the same moment.
    let tries = (0..60).map(|i| world.try_room(&BOB, copies[i % 2]));
    let answers = futures::future::join_all(tries).await;
    let made = answers.iter().filter(|s| **s == 201).count();
    let refused = answers.iter().filter(|s| **s == 409).count();
    assert_eq!(
        (made, refused),
        (40, 20),
        "rooms made and refused: {answers:?}"
    );

    // Both stop, and two new ones start. Nothing was kept but Postgres.
    for n in world.all() {
        world.terminate(n).await;
    }
    for n in world.all() {
        let (time, code) = world.ended(n, SOON).await;
        assert_eq!(
            code,
            0,
            "copy {n} ended with an error:\n{}",
            world.logs(n).await
        );
        measured(&format!("copy {n} with nothing to do stops in"), time);
    }
    logs_are_clean(world, &world.all()).await;
    for n in world.all() {
        world.remove(n).await;
    }
    world.start_all(&[]).await;
    for (i, (path, before)) in kept.iter().enumerate() {
        let after = world
            .ask_as(&ALICE, copies[i % 2], Method::GET, path, None, 200)
            .await;
        assert_eq!(&settings(after), before, "a room after the restart");
    }
}

impl World {
    async fn try_room(&self, user: &User, door: Door) -> u16 {
        let token = self.neighbours.token(user);
        self.call(
            door,
            Method::POST,
            "/v1/rooms",
            Some(&token),
            Some(&json!({})),
        )
        .await
        .status
    }
}

pub async fn move_data() {
    let world = World::empty().await;
    let copies = world.pair();
    let many: Vec<Value> = (0..1000_u128)
        .map(|n| json!({"uuid": Uuid::from_u128(0x4000_8000_0000_0000_0000 + n), "kind": "carbon"}))
        .collect();
    let account = |u: &User| json!({"uuid": u.uuid, "kind": u.kind});
    let id = |n: u128| Uuid::from_u128(0x0192_f3a0_0000_7000_8000_0000_0000_0000 + n);
    let room = |n: u128, name: &str| {
        json!({
            "id": id(n), "name": name, "owner": account(&ALICE),
            "join": {"mode": "only", "accounts": [account(&BOB)]}, "send": {"mode": "everyone"},
            "created_at": "2026-10-31T12:00:00Z", "updated_at": "2026-10-31T12:00:00.123456789Z",
        })
    };
    let mut rooms: Vec<Value> = (0..30).map(|n| room(n, &format!("room {n}"))).collect();
    rooms[1]["name"] = json!("");
    rooms[2]["name"] = json!("🦀".repeat(100));
    rooms[3]["name"] = json!("غرفة الاجتماعات");
    rooms[4]["join"]["accounts"]
        .as_array_mut()
        .expect("a list")
        .extend(many);
    rooms[5]["organization"] = json!({"id": ORG, "teams": {"readers": "read", "writers": "write"}});
    let write = |rooms: &[Value]| {
        let text =
            serde_json::to_string_pretty(&json!({"version": 1, "rooms": rooms})).expect("JSON");
        std::fs::write(format!("{SHARED}/rooms.json"), text).expect("writing the file");
    };
    write(&rooms);
    let move_data = format!("move-data --from {SHARED}/rooms.json");

    let (code, out) = world.run(&move_data).await;
    assert!(
        code != 0 && out.contains("migrate"),
        "without the tables it has to say what to do:\n{out}"
    );
    assert_eq!(world.run("migrate").await.0, 0);
    // Migrating twice is fine: every update does it.
    assert_eq!(world.run("migrate").await.0, 0);
    let (code, out) = world.run(&move_data).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("30 rooms in the file: 30 new"), "{out}");
    assert!(
        !out.contains("room 7") && !out.contains(&ALICE.uuid.to_string()),
        "it prints names or accounts:\n{out}"
    );

    world.start_all(&[]).await;
    for door in world.doors() {
        for old in &rooms {
            let path = format!("/v1/rooms/{}", id_of(old));
            let now = world
                .ask_as(&ALICE, door, Method::GET, &path, None, 200)
                .await;
            assert_eq!(
                (&now["name"], &now["created_at"]),
                (&old["name"], &old["created_at"])
            );
            if old.get("organization").is_none() {
                world
                    .ask_as(&BOB, door, Method::GET, &path, None, 200)
                    .await;
                world
                    .ask_as(&CAROL, door, Method::GET, &path, None, 404)
                    .await;
            } else {
                world
                    .ask_as(&CAROL, door, Method::GET, &path, None, 200)
                    .await;
                world
                    .ask_as(&MALLORY, door, Method::GET, &path, None, 404)
                    .await;
            }
        }
    }

    // The old server went on for a while: one room changed there and one is new.
    rooms[6]["name"] = json!("changed there");
    rooms[6]["updated_at"] = json!("2026-11-01T00:00:00Z");
    rooms.push(room(100, "new there"));
    write(&rooms);
    let (code, out) = world.run(&move_data).await;
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("1 new, 1 updated, 29 already here"), "{out}");
    let path = format!("/v1/rooms/{}", id(6));
    let now = world
        .ask_as(&BOB, copies[1], Method::GET, &path, None, 200)
        .await;
    assert_eq!(now["name"], "changed there");

    // Changed here through a copy: from now on the file must not win.
    let path = format!("/v1/rooms/{}", id(7));
    world
        .ask_as(
            &ALICE,
            copies[0],
            Method::PATCH,
            &path,
            Some(json!({"name": "changed here"})),
            200,
        )
        .await;
    let path = format!("/v1/rooms/{}", id(8));
    world
        .ask_as(&ALICE, copies[0], Method::DELETE, &path, None, 204)
        .await;
    let (code, out) = world.run(&move_data).await;
    assert_ne!(code, 0, "{out}");
    assert!(
        out.contains(&id(7).to_string()) && out.contains(&id(8).to_string()),
        "it has to name both rooms:\n{out}"
    );
    let path = format!("/v1/rooms/{}", id(7));
    let now = world
        .ask_as(&BOB, copies[1], Method::GET, &path, None, 200)
        .await;
    assert_eq!(now["name"], "changed here");
}

// ---- point 2 -----------------------------------------------------------------------------

fn payload(tag: &str, i: usize, size: usize) -> Bytes {
    let mut payload = format!("{tag} {i} ").into_bytes();
    payload.resize(size.max(payload.len()), b'x');
    payload.into()
}

pub async fn everybody_gets_everything(ways: &[Way]) {
    let world = new_world(&[]).await;
    let mut frames = 0;
    for home in world.doors() {
        let room = world.open_room(&ALICE, home).await;
        // The first one decides where the room's home is.
        let mut viewers = vec![Person::join(world, &ALICE, room, ways[0], home).await];
        for door in world.doors() {
            for way in ways {
                viewers.push(Person::join(world, &BOB, room, *way, door).await);
            }
        }
        for door in world.doors() {
            for way in ways {
                for mode in [Mode::Reliable, Mode::Lossy] {
                    // One datagram, almost too much for one, a little too much, and many.
                    for size in [0, 1100, 1300, 40_000] {
                        let mut sender = Person::join(world, &CAROL, room, *way, door).await;
                        let tag = format!("{way:?}-{door:?}-{}-{size}-{home:?}", mode.as_str());
                        let name = tag.replace(['(', ')'], "");
                        let track = sender.open(&name, mode).await;
                        for i in 0..5 {
                            track.send(payload(&tag, i, size)).await.expect("sending");
                            tokio::time::sleep(Duration::from_millis(3)).await;
                        }
                        for viewer in &mut viewers {
                            let mut got = Vec::new();
                            for _ in 0..5 {
                                got.push(viewer.frame(track.id, WAIT).await.1);
                            }
                            if mode == Mode::Lossy {
                                // Lossy frames may overtake each other, each travels alone.
                                got.sort();
                            }
                            let sent: Vec<Bytes> = (0..5).map(|i| payload(&tag, i, size)).collect();
                            assert!(
                                got == sent,
                                "{tag}: other frames than the ones that were sent"
                            );
                            frames += 5;
                        }
                        track.close().await;
                    }
                }
            }
            listeners(world, room, viewers.len()).await;
            for mode in ["reliable", "lossy"] {
                let sent = payload(SECRET_FRAME, 0, 40_000);
                let track = format!("http-{door:?}-{mode}").replace(['(', ')'], "");
                let to = world
                    .send_http(&CAROL, door, room, &track, mode, sent.to_vec())
                    .await;
                assert_eq!(
                    to,
                    viewers.len() as u64,
                    "people an HTTP send at {door:?} was for"
                );
                for viewer in &mut viewers {
                    let (_, got) = viewer
                        .until("frame sent over HTTP", WAIT, |what| match what {
                            What::Frame { payload, .. } => Some(payload.clone()),
                            _ => None,
                        })
                        .await;
                    assert!(
                        got == sent,
                        "the frame sent over HTTP at {door:?} is another one"
                    );
                    frames += 1;
                }
            }
        }
        for viewer in &mut viewers {
            let more = viewer
                .all_so_far()
                .iter()
                .filter(|s| matches!(s.what, What::Frame { .. }))
                .count();
            assert_eq!(more, 0, "somebody got frames twice");
        }
        thrown_out(world, room, home, viewers).await;
    }
    println!("{frames} frames arrived where they should, none twice");
    logs_are_clean(world, &world.all()).await;
}

/// Waits until exactly so many people listen in the room: the senders have gone.
async fn listeners(world: &World, room: Uuid, expected: usize) {
    let started = Instant::now();
    loop {
        let now = world
            .ask_as(
                &ALICE,
                world.pair()[1],
                Method::GET,
                &format!("/v1/rooms/{room}"),
                None,
                200,
            )
            .await;
        let members = now["live"]["members"].as_array().expect("members");
        let listening = members.iter().filter(|m| m["receive"] == true).count();
        if listening == expected {
            return;
        }
        assert!(
            started.elapsed() < WAIT,
            "{listening} people listen instead of {expected}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Somebody who loses access through one copy is out at both, and so is everybody when the room goes.
async fn thrown_out(world: &World, room: Uuid, home: Door, mut viewers: Vec<Person>) {
    let [first, last] = world.pair();
    let other = if home == first { last } else { first };
    let path = format!("/v1/rooms/{room}");
    let rule = json!({"join": {"mode": "only", "accounts": [CAROL.id]}});
    world
        .ask_as(&ALICE, other, Method::PATCH, &path, Some(rule), 200)
        .await;
    let answered = Instant::now();
    let mut alice = viewers.remove(0);
    for viewer in &mut viewers {
        let (at, why) = viewer.kicked(WAIT).await;
        assert_eq!(why, "access_removed");
        let late = at.saturating_duration_since(answered);
        assert!(
            late < Duration::from_secs(1),
            "out only {late:?} after the answer"
        );
    }
    for door in world.doors() {
        let again = Person::try_join(world, &BOB, room, Way::Ws, door).await;
        assert!(
            again.is_err_and(|e| e.contains("not_found")),
            "somebody without access is in again at {door:?}"
        );
    }
    world
        .ask_as(&ALICE, other, Method::DELETE, &path, None, 204)
        .await;
    assert_eq!(alice.kicked(WAIT).await.1, "room_deleted");
}

pub async fn race(ways: &'static [Way]) {
    let world = new_world(&[]).await;
    for round in 0..5 {
        let tries = (0..10).map(|i| async move {
            let n = round * 10 + i;
            let room = world.open_room(&ALICE, COPIES[n % 2]).await;
            let (way_a, way_b) = (ways[n % ways.len()], ways[(n / 2) % ways.len()]);
            let (mut a, mut b) = tokio::join!(
                Person::join(world, &ALICE, room, way_a, COPIES[0]),
                Person::join(world, &BOB, room, way_b, COPIES[1]),
            );
            // Both are in the same room, not each in an own one.
            let track = a.open("from-a", Mode::Reliable).await;
            track.send("hello b").await.expect("sending");
            assert_eq!(b.frame(track.id, WAIT).await.1, "hello b");
            let track = b.open("from-b", Mode::Reliable).await;
            track.send("hello a").await.expect("sending");
            assert_eq!(a.frame(track.id, WAIT).await.1, "hello a");
        });
        futures::future::join_all(tries).await;
    }
    println!("50 rooms, each with two people who came at the same moment through both copies");
}

// ---- point 4 -----------------------------------------------------------------------------

/// Sends numbered frames until told to stop.
struct Sending {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<(usize, Track)>,
}

impl Sending {
    fn start(track: Track, tag: &'static str) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            let mut n = 0;
            while !stopped.load(Ordering::SeqCst) && track.send(payload(tag, n, 200)).await.is_ok()
            {
                n += 1;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            (n, track)
        });
        Self { stop, task }
    }

    /// How many frames it sent, and the track, still open.
    async fn end(self) -> (usize, Track) {
        self.stop.store(true, Ordering::SeqCst);
        self.task.await.expect("the sender")
    }
}

/// The numbers of the frames with this tag, and when they came.
fn numbers(seen: &[super::person::Seen], tag: &str) -> Vec<(Instant, usize)> {
    let number = |payload: &Bytes| -> Option<usize> {
        let text = String::from_utf8_lossy(payload);
        text.strip_prefix(tag)?
            .strip_prefix(' ')?
            .split(' ')
            .next()?
            .parse()
            .ok()
    };
    seen.iter()
        .filter_map(|s| match &s.what {
            What::Frame { payload, .. } => Some((s.at, number(payload)?)),
            _ => None,
        })
        .collect()
}

fn longest_pause(frames: &[(Instant, usize)]) -> Duration {
    frames
        .windows(2)
        .map(|w| w[1].0 - w[0].0)
        .max()
        .unwrap_or_default()
}

/// Requests all the time, and what went wrong with them.
#[derive(Default)]
struct Requests {
    stop: AtomicBool,
    done: AtomicUsize,
    wrong: std::sync::Mutex<Vec<String>>,
}

impl Requests {
    fn wrong(&self, what: String) {
        self.wrong.lock().expect("requests").push(what);
    }

    /// The life of a room, again and again, each request over a new connection.
    async fn through_the_front(&self, world: &World) {
        let token = world.neighbours.token(&CAROL);
        let ask = |method: Method, path: String, body: Option<Value>, status: u16| {
            let token = &token;
            async move {
                match world
                    .try_call(
                        Door::Front,
                        method.clone(),
                        &path,
                        Some(token),
                        body.as_ref(),
                    )
                    .await
                {
                    Ok(answer) if answer.status == status => {
                        self.done.fetch_add(1, Ordering::SeqCst);
                        return Some(answer.json());
                    }
                    Ok(answer) => self.wrong(format!(
                        "{method} {path}: {} {}",
                        answer.status,
                        answer.code()
                    )),
                    Err(e) => self.wrong(format!("{method} {path}: {e:?}")),
                }
                None
            }
        };
        while !self.stop.load(Ordering::SeqCst) {
            ask(Method::GET, "/v1/me".into(), None, 200).await;
            let Some(room) = ask(
                Method::POST,
                "/v1/rooms".into(),
                Some(json!({"name": "short"})),
                201,
            )
            .await
            else {
                continue;
            };
            let path = format!("/v1/rooms/{}", id_of(&room));
            ask(Method::GET, path.clone(), None, 200).await;
            ask(
                Method::PATCH,
                path.clone(),
                Some(json!({"name": "shorter"})),
                200,
            )
            .await;
            ask(Method::GET, "/v1/rooms".into(), None, 200).await;
            ask(Method::DELETE, path, None, 204).await;
        }
    }

    /// People who still arrive at the stopping copy, until it is gone.
    async fn straight_at(&self, world: &World, door: Door, room: Uuid) {
        let token = world.neighbours.token(&BOB);
        for path in ["/v1/me".to_owned(), format!("/v1/rooms/{room}")]
            .iter()
            .cycle()
        {
            match world
                .try_call(door, Method::GET, path, Some(&token), None)
                .await
            {
                Ok(answer) if answer.status == 200 => {
                    self.done.fetch_add(1, Ordering::SeqCst);
                }
                Ok(answer) => self.wrong(format!(
                    "GET {path} at the stopping copy: {} {}",
                    answer.status,
                    answer.code()
                )),
                // It has ended, and nobody is sent there any more.
                Err(e) if e.is_connect() => return,
                Err(e) => self.wrong(format!("GET {path} at the stopping copy: {e:?}")),
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

pub async fn stop(way: Way) {
    let world = new_world(&[]).await;
    let (first, second) = (COPIES[0], COPIES[1]);

    // A quiet room and one with a running stream. Both have their home on copy 1.
    let quiet = world.open_room(&ALICE, second).await;
    let mut quiet_near = Person::join(world, &ALICE, quiet, way, first).await;
    let mut quiet_far = Person::join(world, &BOB, quiet, way, second).await;
    let running = world.open_room(&ALICE, second).await;
    let mut sender = Person::join(world, &ALICE, running, way, first).await;
    let mut near = Person::join(world, &BOB, running, way, first).await;
    let mut far = Person::join(world, &CAROL, running, way, second).await;
    let track = sender.open("running", Mode::Reliable).await;
    let sending = Sending::start(track, "running");

    let requests: &'static Requests = Box::leak(Box::default());
    let mut busy: Vec<_> = (0..6)
        .map(|_| tokio::spawn(requests.through_the_front(world)))
        .collect();
    busy.push(tokio::spawn(requests.straight_at(world, first, running)));
    tokio::time::sleep(Duration::from_secs(2)).await;

    // The infrastructure takes the copy out of the load balancer first.
    world.front.only(&[2]);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let stopped = Instant::now();
    world.terminate(1).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        world.ready(1).await,
        Some(503),
        "a stopping copy is not ready"
    );
    assert_eq!(world.ready(2).await, Some(200));
    let health = world.call(first, Method::GET, "/healthz", None, None).await;
    assert_eq!(health.status, 200, "a stopping copy is still healthy");

    // The quiet room moves at once, and everybody in it comes back.
    let limit = Duration::from_secs(20);
    for (who, person, user) in [
        ("the same copy", &mut quiet_near, &ALICE),
        ("the other copy", &mut quiet_far, &BOB),
    ] {
        let (told, why) = person.end(limit).await;
        assert_eq!(why, "server_shutdown", "how a quiet room ends on {who}");
        let back = Person::join_again(world, user, quiet, way, Door::Front, limit).await;
        measured(&format!("quiet room, {who}: told after"), told - stopped);
        measured(
            &format!("quiet room, {who}: back after"),
            back.joined - told,
        );
        assert!(
            back.joined - told < Duration::from_secs(5),
            "a quiet room takes too long to come back"
        );
        *person = back;
    }
    world
        .send_http(
            &CAROL,
            second,
            quiet,
            "hello",
            "reliable",
            b"after the move".to_vec(),
        )
        .await;
    for person in [&mut quiet_near, &mut quiet_far] {
        let is = |w: &What| {
            matches!(w, What::Frame { payload, .. } if payload == "after the move").then_some(())
        };
        person.until("frame after the move", WAIT, is).await;
    }

    // The running stream goes on, and somebody new can still join it, at either copy.
    let mut late = Vec::new();
    for door in [first, Door::Front] {
        late.push(Person::join(world, &BOB, running, way, door).await);
    }
    tokio::time::sleep(Duration::from_secs(6)).await;
    for person in &mut late {
        assert!(
            !numbers(&person.all_so_far(), "running").is_empty(),
            "somebody who joined while the copy stops sees nothing"
        );
    }
    assert!(
        near.is_here() && far.is_here(),
        "the running stream was cut"
    );
    assert_eq!(
        world.state(1).await,
        Ok(()),
        "the copy stopped although a stream was running"
    );
    let (sent, track) = sending.end().await;
    let closed = Instant::now();
    track.close().await;

    // Now the last room moves too, with every frame delivered, and the copy ends by itself.
    for (who, person, user) in [
        ("the same copy", &mut near, &BOB),
        ("the other copy", &mut far, &CAROL),
    ] {
        let (told, why) = person.end(limit).await;
        assert_eq!(why, "server_shutdown", "how the running room ends on {who}");
        let got = numbers(&person.all_so_far(), "running");
        let expected: Vec<usize> = (0..sent).collect();
        assert!(
            got.iter().map(|(_, n)| *n).eq(expected),
            "{who}: {} of {sent} frames, or not in order",
            got.len()
        );
        measured(
            &format!("running stream, {who}: longest pause between frames"),
            longest_pause(&got),
        );
        let back = Person::join_again(world, user, running, way, Door::Front, limit).await;
        measured(
            &format!("running room, {who}: told after the track closed"),
            told.saturating_duration_since(closed),
        );
        measured(
            &format!("running room, {who}: back after"),
            back.joined - told,
        );
        *person = back;
    }
    let (time, code) = world.ended(1, SOON).await;
    assert_eq!(
        code,
        0,
        "the copy ended with an error:\n{}",
        world.logs(1).await
    );
    measured(
        "the copy ended by itself, after its last room could go",
        time,
    );

    requests.stop.store(true, Ordering::SeqCst);
    futures::future::join_all(busy).await;
    let wrong = requests.wrong.lock().expect("requests").clone();
    let done = requests.done.load(Ordering::SeqCst);
    assert!(
        wrong.is_empty(),
        "{} of {done} requests failed, for example: {:#?}",
        wrong.len(),
        &wrong[..wrong.len().min(5)]
    );
    println!("{done} requests while the copy stopped, none failed");
    logs_are_clean(world, &[1]).await;
    slow_request(world, 2).await;
}

/// A copy that stops in the middle of a slow request still answers it.
async fn slow_request(world: &World, copy: u8) {
    let address = Door::Copy(copy).http().replace("http://", "");
    let mut line = tokio::net::TcpStream::connect(&address)
        .await
        .expect("a connection");
    let body = r#"{"name": "sent slowly"}"#;
    let token = world.neighbours.token(&MALLORY);
    let head = format!(
        "POST /v1/rooms HTTP/1.1\r\nhost: {address}\r\nauthorization: Bearer {token}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        body.len()
    );
    line.write_all(head.as_bytes()).await.expect("writing");
    let (start, rest) = body.split_at(5);
    line.write_all(start.as_bytes()).await.expect("writing");
    tokio::time::sleep(Duration::from_millis(300)).await;
    world.terminate(copy).await;
    // About ten seconds: much longer than a copy with nothing to do needs to stop.
    for byte in rest.as_bytes().chunks(3) {
        tokio::time::sleep(Duration::from_millis(1700)).await;
        line.write_all(byte)
            .await
            .expect("a stopping copy broke off a request");
    }
    let mut answer = String::new();
    line.read_to_string(&mut answer).await.expect("an answer");
    assert!(
        answer.starts_with("HTTP/1.1 201"),
        "a request that was running when the copy stopped: {answer:?}"
    );
    // A frame sent over HTTP keeps its track open for a minute.
    assert_eq!(world.ended(copy, Duration::from_secs(90)).await.1, 0);
}

pub async fn limit() {
    const LIMIT: u64 = 5;
    let world = new_world(&[("STREAM_DRAIN_SECONDS", &LIMIT.to_string())]).await;
    let room = world.open_room(&ALICE, COPIES[0]).await;
    let mut sender = Person::join(world, &ALICE, room, Way::Ws, COPIES[0]).await;
    let mut far = Person::join(world, &BOB, room, Way::Ws, COPIES[1]).await;
    let track = sender.open("endless", Mode::Reliable).await;
    let sending = Sending::start(track, "endless");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stopped = Instant::now();
    world.front.only(&[2]);
    world.terminate(1).await;
    let (told, why) = far.end(Duration::from_secs(LIMIT + 20)).await;
    assert_eq!(why, "server_shutdown");
    let after = told - stopped;
    measured(
        &format!("a stream that never ends was cut (limit {LIMIT} s) after"),
        after,
    );
    assert!(after >= Duration::from_secs(LIMIT), "it was cut too early");
    let (_, code) = world.ended(1, SOON).await;
    assert_eq!(
        code,
        0,
        "the copy ended with an error:\n{}",
        world.logs(1).await
    );
    let got = numbers(&far.all_so_far(), "endless");
    assert!(
        got.iter().enumerate().all(|(i, (_, n))| i == *n),
        "frames are missing before the end"
    );
    let _ = sending.end().await;
    Person::join_again(
        world,
        &BOB,
        room,
        Way::Ws,
        Door::Front,
        Duration::from_secs(10),
    )
    .await;
}

pub async fn kill(way: Way) {
    let world = new_world(&[]).await;
    let room = world.open_room(&ALICE, COPIES[0]).await;
    let mut near = Person::join(world, &ALICE, room, way, COPIES[0]).await;
    let mut far = Person::join(world, &BOB, room, way, COPIES[1]).await;
    let mut sender = Person::join(world, &CAROL, room, way, COPIES[1]).await;
    let track = sender.open("before", Mode::Reliable).await;
    let sending = Sending::start(track, "before");
    tokio::time::sleep(Duration::from_secs(2)).await;

    world.kill(1).await;
    let broken = Instant::now();
    world.front.only(&[2]);
    // Whoever arrives now waits, but gets in without an error.
    let new = Person::join_again(
        world,
        &BOB,
        room,
        Way::Ws,
        Door::Front,
        Duration::from_secs(20),
    )
    .await;
    measured(
        "after a crash the room was open again after",
        new.joined - broken,
    );
    assert!(
        new.joined - broken < Duration::from_secs(15),
        "another copy took the room too late"
    );

    // QUIC has no sign for "the other side is gone": people notice when it stays silent.
    for (who, person, user, limit) in [
        (
            "the broken copy",
            &mut near,
            &ALICE,
            if way == Way::Quic { 40 } else { 5 },
        ),
        ("the other copy", &mut far, &BOB, 40),
    ] {
        let (noticed, why) = person.end(Duration::from_secs(limit)).await;
        measured(
            &format!("{who}: noticed the crash ({why}) after"),
            noticed.saturating_duration_since(broken),
        );
        *person =
            Person::join_again(world, user, room, way, Door::Front, Duration::from_secs(20)).await;
    }
    let _ = sending.end().await;
    let mut sender = Person::join_again(
        world,
        &CAROL,
        room,
        way,
        Door::Front,
        Duration::from_secs(20),
    )
    .await;
    let track = sender.open("after", Mode::Reliable).await;
    track.send("it goes on").await.expect("sending");
    for person in [&mut near, &mut far] {
        assert_eq!(person.frame(track.id, WAIT).await.1, "it goes on");
    }
}

pub async fn pause(way: Way) {
    let world = new_world(&[]).await;
    let (first, second) = (COPIES[0], COPIES[1]);
    let room = world.open_room(&ALICE, first).await;
    let mut old_sender = Person::join(world, &ALICE, room, way, first).await;
    let mut near = Person::join(world, &BOB, room, way, first).await;
    let mut far = Person::join(world, &BOB, room, way, second).await;
    // Another room on the same copy, which nobody else will take.
    let own = world.open_room(&ALICE, first).await;
    let mut own_sender = Person::join(world, &ALICE, own, way, first).await;
    let mut own_near = Person::join(world, &BOB, own, way, first).await;

    let track = old_sender.open("old", Mode::Reliable).await;
    let old = Sending::start(track, "old");
    let track = own_sender.open("own", Mode::Reliable).await;
    let own_sending = Sending::start(track, "own");

    // More than the kernel and the network take waits in the copy for somebody who doesn't read.
    let slow = Slow::join(world, &CAROL, room, way, first).await;
    let (mode, count) = if way == Way::Ws {
        (Mode::Lossy, 750)
    } else {
        (Mode::Reliable, 150)
    };
    let big = old_sender.open("big", mode).await;
    for i in 0..count {
        big.send(payload("big", i, 40_000)).await.expect("sending");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        near.is_here() && far.is_here(),
        "the room did not survive the big frames"
    );

    world.pause(1).await;
    let paused = Instant::now();
    world.front.only(&[2]);
    let mut new =
        Person::join_again(world, &CAROL, room, way, second, Duration::from_secs(25)).await;
    measured("a paused copy lost its room after", new.joined - paused);
    let mut new_sender = Person::join(world, &ALICE, room, way, second).await;
    let track = new_sender.open("new", Mode::Reliable).await;
    let sending = Sending::start(track, "new");
    let is_new = |w: &What| {
        matches!(w, What::Frame { payload, .. } if payload.starts_with(b"new ")).then_some(())
    };
    new.until("frame from the new home", WAIT, is_new).await;

    // Copy 2 has started. What copy 1 wrote before its pause is on its way or here: read it all.
    let mut slow = slow.read();
    slow.until_quiet().await;
    let before = slow.bytes;
    let _ = own_near.all_so_far();
    // These two read all the time, so theirs came long ago. Whoever is at copy 2 may also know
    // by now that copy 1 is gone: that is looked at below.
    for (who, person) in [("the paused copy", &mut near), ("the other copy", &mut far)] {
        let frames = person.frames_so_far();
        let late = frames.iter().filter(|s| s.at > new.joined).count();
        assert_eq!(
            late, 0,
            "old frames through {who} after the new home started"
        );
    }
    tokio::time::sleep(Duration::from_secs(10).saturating_sub(paused.elapsed())).await;
    assert!(new.is_here(), "the new home did not last");

    world.unpause(1).await;
    let awake = Instant::now();
    slow.until_quiet().await;
    // Copy 2 does not wait for copy 1 to wake up: it tells its people when copy 1's time is over.
    for (who, person, since, then) in [
        ("at the copy that woke up", &mut near, "it woke up", awake),
        ("at the other copy", &mut far, "the pause began", paused),
    ] {
        let (at, why) = person.end(Duration::from_secs(15)).await;
        measured(
            &format!("somebody {who} was told ({why}), after {since}"),
            at.saturating_duration_since(then),
        );
        let frames = person
            .all_so_far()
            .iter()
            .filter(|s| matches!(s.what, What::Frame { .. }))
            .count();
        assert_eq!(
            frames, 0,
            "frames from the old copy arrived {who}, after the new one had started"
        );
    }
    slow.until_quiet().await;
    assert_eq!(
        slow.bytes - before,
        0,
        "bytes of frames that waited in the old copy arrived after the new one had started ({before} came before)"
    );
    println!("a slow viewer had {before} bytes before the copy woke up and none after");
    let _ = old.end().await;

    // The new room never noticed anything.
    let (sent, _track) = sending.end().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let seen = new.all_so_far();
    let got = numbers(&seen, "new");
    assert!(
        got.windows(2).all(|w| w[0].1 + 1 == w[1].1),
        "frames of the new home are missing"
    );
    assert_eq!(got.last().map(|(_, n)| n + 1), Some(sent));
    assert!(
        numbers(&seen, "old").is_empty(),
        "the new room got frames from the old copy"
    );

    // The room that nobody took goes on by itself, with the same connections.
    let (at, _) = own_near
        .frame_after(awake, "own", Duration::from_secs(15))
        .await;
    measured("the room nobody took went on after", at - awake);
    assert!(own_near.is_here(), "the room nobody took was closed");
    let _ = own_sending.end().await;
    Person::join_again(world, &BOB, room, way, first, Duration::from_secs(10)).await;
}

impl Person {
    /// The first frame with this tag that came after `then`.
    async fn frame_after(&mut self, then: Instant, tag: &str, wait: Duration) -> (Instant, usize) {
        let deadline = Instant::now() + wait;
        while let Some(seen) = self
            .next(deadline.saturating_duration_since(Instant::now()))
            .await
        {
            if let Some(found) = numbers(&[seen], tag).into_iter().find(|(at, _)| *at > then) {
                return found;
            }
        }
        panic!("no frame of {tag} after {wait:?}");
    }
}

// ---- one copy ----------------------------------------------------------------------------

/// A room as its owner sees it, without what changes by itself.
async fn seen_by_alice(world: &World, room: Uuid) -> Value {
    let path = format!("/v1/rooms/{room}");
    let door = world.pair()[0];
    settings(
        world
            .ask_as(&ALICE, door, Method::GET, &path, None, 200)
            .await,
    )
}

/// The only copy stops in the middle of work, and then another one breaks. Each time a new one
/// starts with nothing but Postgres.
pub async fn restart(way: Way) {
    const LIMIT: Duration = Duration::from_secs(30);
    let world = new_world(&[]).await;
    let door = world.pair()[0];
    let room = world.open_room(&ALICE, door).await;
    let mut rooms = vec![room];
    for i in 0..20 {
        let body = json!({"name": format!("made up {i} 🦀"), "join": {"mode": "only", "accounts": [BOB.id]}});
        let made = world
            .ask_as(&ALICE, door, Method::POST, "/v1/rooms", Some(body), 201)
            .await;
        rooms.push(id_of(&made));
    }
    let mut viewer = Person::join(world, &BOB, room, way, door).await;
    let mut sender = Person::join(world, &ALICE, room, way, door).await;

    for how in ["SIGTERM", "kill -9"] {
        let track = sender.open("before", Mode::Reliable).await;
        let sending = Sending::start(track, "before");
        tokio::time::sleep(Duration::from_secs(2)).await;
        // Made in the last moment. Whatever got an answer is saved.
        rooms.push(world.open_room(&ALICE, door).await);
        let mut before = Vec::new();
        for room in &rooms {
            before.push(seen_by_alice(world, *room).await);
        }

        let stopped = Instant::now();
        if how == "SIGTERM" {
            world.terminate(1).await;
            let (told, why) = viewer.end(SOON).await;
            assert_eq!(why, "server_shutdown", "how a session ends");
            measured(&format!("{how}: people were told after"), told - stopped);
            // Nobody else could take the room, so it must not wait for the open track.
            let (time, code) = world.ended(1, SOON).await;
            let logs = world.logs(1).await;
            assert_eq!(code, 0, "the copy ended with an error:\n{logs}");
            measured(&format!("{how}: the copy ended after"), time);
        } else {
            world.kill(1).await;
            world.ended(1, SOON).await;
        }
        let (sent, _) = sending.end().await;
        logs_are_clean(world, &[1]).await;

        world.remove(1).await;
        let starting = Instant::now();
        world.start_copy(1, &[]).await;
        measured(
            &format!("{how}: the new copy was ready after"),
            starting.elapsed(),
        );
        let mut back = Person::join_again(world, &BOB, room, way, Door::Front, LIMIT).await;
        sender = Person::join_again(world, &ALICE, room, way, Door::Front, LIMIT).await;
        let track = sender.open("after", Mode::Reliable).await;
        track.send("it goes on").await.expect("sending");
        assert_eq!(back.frame(track.id, WAIT).await.1, "it goes on");
        let away = stopped.elapsed();
        track.close().await;
        measured(&format!("{how}: away, until frames arrive again"), away);
        assert!(away < LIMIT, "away for more than {LIMIT:?}");

        for (room, before) in rooms.iter().zip(&before) {
            let after = seen_by_alice(world, *room).await;
            assert_eq!(&after, before, "a room after {how}");
        }
        let list = world
            .ask_as(&ALICE, door, Method::GET, "/v1/rooms", None, 200)
            .await;
        assert_eq!(list["rooms"].as_array().map(Vec::len), Some(rooms.len()));

        if how != "SIGTERM" {
            // With QUIC nobody tells them. They notice that the other side stays silent.
            let (noticed, why) = viewer.end(Duration::from_secs(45)).await;
            measured(
                &format!("{how}: an open connection noticed it ({why}) after"),
                noticed.saturating_duration_since(stopped),
            );
        }
        let seen = viewer.all_so_far();
        let got = numbers(&seen, "before");
        println!(
            "{how}: {} of {sent} frames of the open track came",
            got.len()
        );
        assert!(
            got.windows(2).all(|w| w[0].1 + 1 == w[1].1),
            "frames are missing in the middle"
        );
        viewer = back;
    }
    println!("{} rooms, all there after both restarts", rooms.len());
    slow_request(world, 1).await;
}

// ---- the command line client -------------------------------------------------------------

pub async fn listen() {
    // Somebody sends over HTTP all the time, so the room always counts as a running stream. With
    // one copy the server is away for a moment, and so are some of these frames.
    const DRAIN: [(&str, &str); 1] = [("STREAM_DRAIN_SECONDS", "3")];
    let world = new_world(&DRAIN).await;
    let room = world.open_room(&ALICE, Door::Front).await;
    let client = |args: &[&str]| {
        // The whole path: without PATH the system doesn't look in this folder.
        let mut command = tokio::process::Command::new("/usr/local/bin/silicon-stream");
        command
            .args(args)
            .env_clear()
            .env("SILICON_HOME", "/tmp/bob")
            .env("SILICON_STREAM_BACKEND_URL", Door::Front.http())
            .env("SILICON_ACCOUNTS_BACKEND_URL", &world.neighbours.accounts)
            .env("STREAM_CA_CERT", CERTIFICATE)
            .kill_on_drop(true);
        command
    };
    let mut login = client(&["login", "--slt-stdin"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .expect("the client");
    let mut stdin = login.stdin.take().expect("stdin");
    stdin
        .write_all(world.neighbours.one_time(&BOB).as_bytes())
        .await
        .expect("writing");
    drop(stdin);
    assert!(
        login.wait().await.expect("the client").success(),
        "signing in"
    );

    let mut listening = client(&["listen", &room.to_string(), "--json"])
        .stdout(Stdio::piped())
        .spawn()
        .expect("the client");
    let mut lines = BufReader::new(listening.stdout.take().expect("stdout")).lines();
    let (joined, frames) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(std::sync::Mutex::new(Vec::new())),
    );
    let (joins, got) = (joined.clone(), frames.clone());
    tokio::spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            let event: Value = serde_json::from_str(&line).expect("a JSON line");
            match event["type"].as_str() {
                Some("joined") => {
                    joins.fetch_add(1, Ordering::SeqCst);
                }
                Some("frame") => {
                    let number = event["payload_text"]
                        .as_str()
                        .and_then(|t| t.parse::<usize>().ok());
                    got.lock()
                        .expect("frames")
                        .push((Instant::now(), number.expect("a number")));
                }
                _ => {}
            }
        }
    });
    wait_until("the client has joined", || {
        joined.load(Ordering::SeqCst) == 1
    })
    .await;

    let stop: &'static AtomicBool = Box::leak(Box::default());
    let sending = tokio::spawn(async move {
        let mut n = 0;
        while !stop.load(Ordering::SeqCst) {
            let frame = n.to_string().into_bytes();
            let sent = world
                .try_send_http(&ALICE, Door::Front, room, "count", "reliable", frame)
                .await;
            if let Err(e) = sent {
                assert_eq!(world.all().len(), 1, "sending over HTTP: {e}");
            }
            n += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        n
    });
    if world.all().len() == 1 {
        // An update: the old copy goes, then the new one starts. And the same after a crash.
        for crash in [false, true] {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let joins = joined.load(Ordering::SeqCst);
            let stopped = Instant::now();
            if crash {
                world.kill(1).await;
            } else {
                world.terminate(1).await;
            }
            world.ended(1, SOON).await;
            world.remove(1).await;
            world.start_copy(1, &DRAIN).await;
            wait_until("the client has joined again", || {
                joined.load(Ordering::SeqCst) > joins
            })
            .await;
            let what = if crash { "a crash" } else { "an update" };
            measured(&format!("back by itself after {what}"), stopped.elapsed());
        }
    }
    // An update with two copies: each old one goes when a new one is ready.
    let new_ones: &[(u8, u8)] = if world.all().len() == 1 {
        &[]
    } else {
        &[(1, 3), (2, 4)]
    };
    for &(old, new) in new_ones {
        tokio::time::sleep(Duration::from_secs(1)).await;
        world.start_copy(new, &DRAIN).await;
        world.front.only(&[new, if old == 1 { 2 } else { 3 }]);
        tokio::time::sleep(Duration::from_millis(500)).await;
        world.terminate(old).await;
        let (time, code) = world.ended(old, Duration::from_secs(40)).await;
        assert_eq!(
            code,
            0,
            "copy {old} ended with an error:\n{}",
            world.logs(old).await
        );
        measured(&format!("copy {old} was replaced in"), time);
    }
    let last = frames.lock().expect("frames").len();
    wait_until("frames come through the new copies", || {
        frames.lock().expect("frames").len() > last + 10
    })
    .await;
    stop.store(true, Ordering::SeqCst);
    let sent = sending.await.expect("the sender");
    assert!(
        listening.try_wait().expect("the client").is_none(),
        "the client gave up"
    );
    let got = frames.lock().expect("frames").clone();
    println!(
        "joined {} times, {} of {sent} frames came",
        joined.load(Ordering::SeqCst),
        got.len()
    );
    measured("longest pause between two frames", longest_pause(&got));
    assert!(
        joined.load(Ordering::SeqCst) >= 2,
        "it never had to come back"
    );
    assert!(
        got.windows(2).all(|w| w[0].1 < w[1].1),
        "frames came twice or in another order"
    );
}

async fn wait_until(what: &str, is: impl Fn() -> bool) {
    let started = Instant::now();
    while !is() {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "not after 60 s: {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---- protection between copies -----------------------------------------------------------

/// The protocol name (ALPN) copies use between them.
const COPY_ALPN: &[u8] = b"silicon-stream-copy/1";
const COPY_HEADER: &str = "silicon-stream-copy";

pub async fn inner() {
    let world = new_world(&[]).await;
    let copies = world.pair();
    let room = world.open_room(&ALICE, copies[0]).await;
    let _home = Person::join(world, &ALICE, room, Way::Ws, copies[0]).await;
    let mut ids: Vec<String> = world
        .sql("SELECT id FROM copies ORDER BY http_addr")
        .await
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(ids.len(), world.all().len(), "copies in Postgres");
    if ids.len() == 1 {
        // Another copy that does not exist.
        ids.push(Uuid::new_v4().to_string());
    }
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let guessed = "0".repeat(64);
    let headers = [
        "1".to_owned(),
        String::new(),
        // Everything right except the proof, which needs the secret.
        format!("{} {} {now} {guessed}", ids[0], ids[1]),
        format!("{} {} {now} {guessed}", ids[1], ids[0]),
        format!("{} {} {now}", ids[1], ids[0]),
    ];
    let token = world.neighbours.token(&ALICE);
    let path = format!("/v1/rooms/{room}");
    for door in world.doors() {
        for header in &headers {
            for token in [Some(&token), None] {
                for (method, path) in [
                    (Method::GET, &path),
                    (Method::DELETE, &path),
                    (Method::GET, &"/v1/me".to_owned()),
                ] {
                    let mut request = world
                        .http
                        .request(method.clone(), format!("{}{path}", door.http()));
                    request = request.header(COPY_HEADER, header);
                    if let Some(token) = token {
                        request = request.bearer_auth(token);
                    }
                    let status = request.send().await.expect("an answer").status().as_u16();
                    assert!(
                        (400..500).contains(&status),
                        "{method} {path} with the false proof {header:?}: {status}"
                    );
                }
            }
        }
        for header in &headers {
            let refused = upgrade(room, door, header).await;
            assert_eq!(
                refused,
                Err(403),
                "a WebSocket with the false proof {header:?}"
            );
        }
        // And without that header everything is as always.
        world
            .ask_as(&ALICE, door, Method::GET, &path, None, 200)
            .await;
    }

    if world.quic() {
        inner_quic(world, &ids).await;
    }
    assert_eq!(world.ready(1).await, Some(200));
    logs_are_clean(world, &world.all()).await;
}

/// The same with the QUIC protocol that copies speak to each other.
async fn inner_quic(world: &World, ids: &[String]) {
    let mut transport = quinn::TransportConfig::default();
    transport.max_idle_timeout(Some(quinn::VarInt::from_u32(20_000).into()));
    let endpoint = quic_endpoint(anybody(), COPY_ALPN, transport);
    // From, to, and an HMAC that nobody can make without the secret.
    let right_form = |from: &str, to: &str| {
        let ids = [from, to].map(|id| id.parse::<Uuid>().expect("an id").into_bytes());
        [ids.concat(), vec![0; 32]].concat()
    };
    let to_first = right_form(&ids[1], &ids[0]);
    let to_second = right_form(&ids[0], &ids[1]);
    let proofs: [(&str, &[u8]); 5] = [
        ("nothing", b""),
        ("noise", &[7; 64]),
        ("the right form for copy 1", &to_first),
        ("the right form for copy 2", &to_second),
        ("a person's hello", br#"{"t":"hello"}"#),
    ];
    let mut handshakes = 0;
    for door in world.doors() {
        for (what, proof) in proofs {
            let Ok(connection) = endpoint
                .connect(door.quic(), "silicon-stream")
                .expect("an address")
                .await
            else {
                continue;
            };
            handshakes += 1;
            if let Ok((mut send, mut answers)) = connection.open_bi().await {
                let _ = send.write_all(proof).await;
                let _ = send.finish();
                let answer =
                    tokio::time::timeout(Duration::from_secs(15), answers.read_to_end(1024)).await;
                let answer =
                    answer.unwrap_or_else(|_| panic!("the connection stays open after {what}"));
                assert!(
                    answer.is_ok_and(|a| a.is_empty()) || connection.close_reason().is_some(),
                    "an answer to {what}"
                );
            }
            let closed = tokio::time::timeout(Duration::from_secs(15), connection.closed()).await;
            assert!(closed.is_ok(), "the connection stays open after {what}");
        }
    }
    // Otherwise this test would only prove that it knows the wrong name.
    assert!(
        handshakes > 0,
        "no copy speaks {:?}",
        String::from_utf8_lossy(COPY_ALPN)
    );
}

/// Asks for a WebSocket as another copy would. An error is the status of the answer.
async fn upgrade(room: Uuid, door: Door, header: &str) -> Result<(), u16> {
    use tokio_tungstenite::tungstenite::{Error, client::IntoClientRequest};

    let mut request = format!("{}/v1/rooms/{room}/ws", door.ws())
        .into_client_request()
        .expect("a request");
    let value = header.parse().expect("a header");
    request.headers_mut().insert(COPY_HEADER, value);
    match tokio_tungstenite::connect_async(request).await {
        Ok(_) => Ok(()),
        Err(Error::Http(answer)) => Err(answer.status().as_u16()),
        Err(e) => panic!("no answer to a WebSocket upgrade: {e}"),
    }
}

/// Accepts every certificate, like somebody who only wants to try.
fn anybody() -> rustls::ClientConfig {
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::{DigitallySignedStruct, Error, SignatureScheme};

    #[derive(Debug)]
    struct Anybody;

    impl ServerCertVerifier for Anybody {
        fn verify_server_cert(
            &self,
            _: &CertificateDer<'_>,
            _: &[CertificateDer<'_>],
            _: &ServerName<'_>,
            _: &[u8],
            _: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _: &[u8],
            _: &CertificateDer<'_>,
            _: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            Ok(HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            let provider = rustls::crypto::aws_lc_rs::default_provider();
            provider
                .signature_verification_algorithms
                .supported_schemes()
        }
    }

    tls()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(Anybody))
        .with_no_client_auth()
}
