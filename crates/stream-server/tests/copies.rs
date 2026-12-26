//! Two copies of the server with one real Postgres: whatever people do, it is the same through
//! either copy, and a room never runs on both.

#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use common::*;
use reqwest::Method;
use serde_json::json;
use silicon_stream_proto::{
    KickReason, Mode, Room, RoomList, RoomLive, ServerMsg, UniHeader, codes, read_record,
    write_record,
};
use silicon_stream_server::Config;
use tokio::net::UdpSocket;
use uuid::Uuid;

const MAX: u32 = 1024 * 1024;

/// Two copies in this process.
struct Two {
    database: Database,
    accounts: Arc<FakeAccounts>,
    a: TestServer,
    b: TestServer,
}

impl Two {
    async fn new() -> Option<Self> {
        Self::with(|_| {}).await
    }

    async fn with(tweak: impl Fn(&mut Config)) -> Option<Self> {
        let database = Database::new().await?;
        let accounts = Arc::new(FakeAccounts::start().await);
        let a = database.copy(&accounts, &tweak).await;
        let b = database.copy(&accounts, &tweak).await;
        Some(Self {
            database,
            accounts,
            a,
            b,
        })
    }

    async fn end(self) {
        tokio::join!(self.a.stop(), self.b.stop());
        self.database.end().await;
    }
}

impl Database {
    /// The copy that runs the room.
    async fn home(&self, room: Uuid) -> Option<Uuid> {
        sqlx::query_scalar("SELECT copy FROM room_homes WHERE room = $1")
            .bind(room)
            .fetch_optional(&self.db)
            .await
            .unwrap()
    }
}

async fn open_room(t: &TestServer) -> Uuid {
    let everyone =
        json!({"name": "open", "join": {"mode": "everyone"}, "send": {"mode": "everyone"}});
    t.create_room(&ALICE, everyone).await.id
}

fn is_goodbye(msg: &ServerMsg) -> bool {
    matches!(msg, ServerMsg::Error { code, .. } if code == codes::SERVER_SHUTDOWN)
}

fn has_joined(who: &'static str) -> impl Fn(&ServerMsg) -> bool {
    move |m| matches!(m, ServerMsg::MemberJoined { member } if member.id == who)
}

/// Joins again and again until it works, as a client does. Returns how long it took.
async fn join_again(
    t: &TestServer,
    user: &User,
    room: Uuid,
    within: Duration,
) -> (WsPeer, Duration) {
    let start = Instant::now();
    loop {
        let left = within
            .checked_sub(start.elapsed())
            .expect("not back in time");
        let token = t.token(user);
        let hello = t.ws_hello(&token, room, room);
        if let Ok(peer) = tokio::time::timeout(left, hello).await
            && matches!(peer.first, ServerMsg::Welcome(_))
        {
            return (peer, start.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_on_one_copy_is_seen_on_the_other() {
    let Some(two) = Two::new().await else { return };
    let (a, b) = (&two.a, &two.b);
    let room = open_room(a).await;
    let path = format!("/v1/rooms/{room}");
    // Without anybody in it.
    let (status, _) = b.patch(&path, &ALICE, json!({"name": "from b"})).await;
    assert_eq!(status, StatusCode::OK);
    let (_, seen) = a.get(&path, &BOB).await;
    assert_eq!(seen["name"], "from b");

    // Alive on copy A: copy B shows who is there, and its changes reach the people at once.
    let mut alice = a.ws(&ALICE, room).await;
    let mut bob = b.quic(&BOB, room).await;
    assert_eq!(bob.welcome().members.len(), 1, "alice");
    alice.wait_for("bob", has_joined("c:bob")).await;
    for t in [a, b] {
        let (_, seen) = t.get(&path, &ALICE).await;
        let seen: Room = serde_json::from_value(seen).unwrap();
        let RoomLive::Full { members, .. } = seen.live else {
            panic!("{seen:?}")
        };
        assert_eq!(members.len(), 2);
    }
    let only_alice = json!({"send": {"mode": "only", "accounts": ["si:alice"]}});
    let (status, body) = b.patch(&path, &ALICE, only_alice).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    bob.wait_for("no sending", |m| {
        matches!(m, ServerMsg::AccessChanged { can_send: false })
    })
    .await;

    // Taking the access away through the other copy.
    let without_bob = json!({"join": {"mode": "except", "accounts": ["c:bob"]}});
    let (status, body) = a.patch(&path, &ALICE, without_bob).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    bob.wait_for("kick", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    let carol = b.ws(&CAROL, room).await;
    let without_carol = json!({"join": {"mode": "only", "accounts": ["si:alice"]}});
    let mut carol = carol;
    let (status, _) = b.patch(&path, &ALICE, without_carol).await;
    assert_eq!(status, StatusCode::OK);
    carol
        .wait_for("kick", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    for t in [a, b] {
        let (status, _) = t.get(&path, &BOB).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    // The lists count what the home wrote with its last sign of life.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (_, list) = b.get("/v1/rooms", &ALICE).await;
    let list: RoomList = serde_json::from_value(list).unwrap();
    assert!(
        matches!(list.rooms[0].live, RoomLive::Counts { members: 1, .. }),
        "{list:?}"
    );

    // Deleting it from the other side.
    let token = b.token(&ALICE);
    let (status, _) = b.api(Method::DELETE, &path, Some(&token), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    alice
        .wait_for("deleted", |m| is_kicked(m, KickReason::RoomDeleted))
        .await;
    let (status, _) = a.get(&path, &ALICE).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    two.end().await;
}

/// The home is copy A. One person is connected to each copy, and everything goes both ways.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quic_goes_both_ways_between_copies() {
    let Some(two) = Two::new().await else { return };
    let room = open_room(&two.a).await;
    let mut alice = two.a.quic(&ALICE, room).await;
    let mut bob = two.b.quic(&BOB, room).await;
    alice.wait_for("bob", has_joined("c:bob")).await;
    for from_a in [true, false] {
        let (from, to) = match from_a {
            true => (&mut alice, &mut bob),
            false => (&mut bob, &mut alice),
        };
        // Reliable: a thousand frames in their order, and the end of the track.
        let chat = from.open_track("chat", Mode::Reliable, None).await.id;
        let mut stream = from.reliable_stream(chat).await;
        let sender = tokio::spawn(async move {
            for i in 0..1000u32 {
                let frame = format!("frame-{i}");
                write_record(&mut stream, frame.as_bytes()).await.unwrap();
            }
            stream
        });
        let (header, mut stream) = to.accept_uni(WAIT).await.expect("no reliable stream");
        assert_eq!(header, UniHeader::Reliable { track: chat });
        for i in 0..1000u32 {
            let record = tokio::time::timeout(WAIT, read_record(&mut stream, MAX));
            let record = record.await.unwrap().unwrap().unwrap();
            assert_eq!(record, format!("frame-{i}").as_bytes());
        }
        drop(sender.await.unwrap());

        // Lossy: datagrams, and a frame too large for one.
        let video = from.open_track("video", Mode::Lossy, None).await.id;
        for seq in 1..=5u32 {
            from.datagram(video, seq, format!("small-{seq}").as_bytes());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let frame = to.datagram_frame(WAIT).await.expect("no datagram");
        assert_eq!(frame.track, video);
        assert_eq!(frame.payload, format!("small-{}", frame.seq).as_bytes());
        let big: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        from.lossy_stream(video, 99, &big).await;
        let (header, mut stream) = to.accept_uni(WAIT).await.expect("no lossy stream");
        let expected = UniHeader::Lossy {
            track: video,
            seq: 99,
        };
        assert_eq!(header, expected);
        assert_eq!(stream.read_to_end(1 << 20).await.unwrap(), big);
        while to
            .datagram_frame(Duration::from_millis(100))
            .await
            .is_some()
        {}
    }
    // Leaving through the other copy.
    bob.send_msg(&silicon_stream_proto::ClientMsg::Leave).await;
    alice
        .wait_for("bob gone", |m| matches!(m, ServerMsg::MemberLeft { .. }))
        .await;
    assert_eq!(bob.closed().await.map(|(code, _)| code), Some(0));
    two.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn websocket_and_http_go_both_ways_between_copies() {
    let Some(two) = Two::new().await else { return };
    let room = open_room(&two.a).await;
    let mut alice = two.a.ws(&ALICE, room).await;
    let mut bob = two.b.ws(&BOB, room).await;
    alice.wait_for("bob", has_joined("c:bob")).await;
    for from_a in [true, false] {
        let (from, to) = match from_a {
            true => (&mut alice, &mut bob),
            false => (&mut bob, &mut alice),
        };
        for mode in [Mode::Reliable, Mode::Lossy] {
            let track = from.open_track("text", mode).await.id;
            for seq in 1..=20u32 {
                let text = format!("{mode:?}-{seq}");
                from.send_frame(mode, track, seq, text.as_bytes()).await;
                let frame = to.frame().await;
                assert_eq!((frame.track, frame.mode), (track, mode));
                assert_eq!(frame.payload, text.as_bytes());
            }
        }
    }
    // HTTP through either copy reaches both of them.
    for t in [&two.a, &two.b] {
        let (status, body) = t
            .http_send(&CAROL, room, "track=note", None, b"by http".to_vec())
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["delivered_to"], 2);
        for peer in [&mut alice, &mut bob] {
            assert_eq!(&peer.frame().await.payload[..], b"by http");
        }
    }
    two.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_session_limit_counts_both_copies() {
    let Some(two) = Two::with(|c| c.max_sessions_per_account = 3).await else {
        return;
    };
    let room = open_room(&two.a).await;
    let on_b = open_room(&two.b).await;
    let _first = two.a.ws(&ALICE, room).await;
    let _second = two.b.quic(&ALICE, room).await;
    let _other_room = two.b.ws(&ALICE, on_b).await;
    for t in [&two.a, &two.b] {
        for room in [room, on_b] {
            let more = t.ws_hello(&t.token(&ALICE), room, room).await;
            assert!(
                is_kicked(&more.first, KickReason::TooManySessions),
                "{:?}",
                more.first
            );
        }
    }
    let _bob = two.b.ws(&BOB, on_b).await;
    drop(_second);
    join_again(&two.a, &ALICE, on_b, Duration::from_secs(10)).await;
    two.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_people_who_open_a_room_at_once_meet() {
    let Some(two) = Two::new().await else { return };
    for round in 0..50 {
        let room = open_room(&two.a).await;
        let (alice, bob) = tokio::join!(two.a.ws(&ALICE, room), two.b.ws(&BOB, room));
        let (mut alice, mut bob) = (alice, bob);
        // They are in one room if a frame of one reaches the other.
        let track = alice.open_track("hello", Mode::Reliable).await.id;
        alice.send_frame(Mode::Reliable, track, 1, b"hi").await;
        assert_eq!(&bob.frame().await.payload[..], b"hi", "round {round}");
    }
    let twice: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT room FROM room_homes GROUP BY room HAVING count(*) > 1) x",
    )
    .fetch_one(&two.database.db)
    .await
    .unwrap();
    assert_eq!(twice, 0);
    two.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_copy_gives_its_rooms_to_the_other() {
    let Some(two) = Two::new().await else { return };
    let Two {
        database,
        accounts: _accounts,
        a,
        b,
    } = two;
    let (quiet, busy) = (open_room(&a).await, open_room(&a).await);
    let mut in_quiet = a.ws(&ALICE, quiet).await;
    let mut sender = a.ws(&ALICE, busy).await;
    let mut viewer = b.ws(&BOB, busy).await;
    let track = sender.open_track("stream", Mode::Reliable).await.id;
    let old_home = database.home(busy).await.unwrap();

    let a_base = a.base.clone();
    let stopping = tokio::spawn(a.stop());
    in_quiet.wait_for("goodbye", is_goodbye).await;
    let (_in_quiet, took) = join_again(&b, &ALICE, quiet, Duration::from_secs(3)).await;
    assert!(took < Duration::from_secs(3), "{took:?}");
    assert_ne!(database.home(quiet).await, Some(old_home));
    // The room with a running stream stays until that ends, and goes on working.
    for seq in 1..=10u32 {
        sender
            .send_frame(Mode::Reliable, track, seq, b"go on")
            .await;
        assert_eq!(&viewer.frame().await.payload[..], b"go on");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(database.home(busy).await, Some(old_home));
    assert!(!stopping.is_finished());
    let ready = reqwest::get(format!("{a_base}/readyz")).await.unwrap();
    assert_eq!(ready.status().as_u16(), 503);
    assert_eq!(ready.headers()["connection"], "close");
    // A WebSocket can still begin there: its answer says `Connection: upgrade`, not `close`.
    let ws = format!("{}/v1/rooms/{busy}/ws", a_base.replace("http://", "ws://"));
    tokio_tungstenite::connect_async(ws).await.unwrap();
    sender
        .send_msg(&silicon_stream_proto::ClientMsg::CloseTrack { track })
        .await;
    sender.wait_for("goodbye", is_goodbye).await;
    viewer.wait_for("goodbye", is_goodbye).await;
    join_again(&b, &BOB, busy, Duration::from_secs(3)).await;
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .expect("it does not stop")
        .unwrap();
    let copies: i64 = sqlx::query_scalar("SELECT count(*) FROM copies")
        .fetch_one(&database.db)
        .await
        .unwrap();
    assert_eq!(copies, 1);
    b.stop().await;
    database.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stranger_never_starts_a_room() {
    let Some(two) = Two::new().await else { return };
    let everyone = open_room(&two.a).await;
    let private = two.a.create_room(&ALICE, json!({})).await.id;
    for t in [&two.a, &two.b] {
        let expired = t.accounts.mint(&BOB, "silicon-stream", -60, ISSUER, "k1");
        for token in ["", "nonsense", &t.accounts.foreign_token(&BOB), &expired] {
            for room in [everyone, private] {
                let ws = t.ws_hello(token, room, room).await;
                assert!(
                    is_kicked(&ws.first, KickReason::Unauthorized),
                    "{:?}",
                    ws.first
                );
                let quic = t.quic_hello(token, room, true).await;
                assert!(is_kicked(&quic.first, KickReason::Unauthorized));
                let send = format!("/v1/rooms/{room}/send?track=x");
                let (status, _) = t
                    .api(Method::POST, &send, Some(token), Some(json!(1)))
                    .await;
                assert_eq!(status, StatusCode::UNAUTHORIZED);
            }
        }
        // Signed in, but without access: the room is not there for them.
        let hidden = t.ws_hello(&t.token(&MALLORY), private, private).await;
        assert!(is_kicked(&hidden.first, KickReason::NotFound));
        let (status, _) = t
            .http_send(&MALLORY, private, "track=x", None, b"x".to_vec())
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
    assert_eq!(two.database.home(everyone).await, None);
    assert_eq!(two.database.home(private).await, None);
    two.end().await;
}

/// Somebody outside who knows how copies talk to each other gets nothing for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_marks_between_copies_mean_nothing_from_outside() {
    let Some(two) = Two::new().await else { return };
    let room = open_room(&two.a).await;
    let mut alice = two.a.ws(&ALICE, room).await;
    let home = two.database.home(room).await.unwrap();
    let http = reqwest::Client::new();
    let path = format!("/v1/rooms/{room}");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let marks = [
        "1".to_owned(),
        home.to_string(),
        format!("{home} {home} {now} {}", "0".repeat(64)),
        format!("{home};{home};{now};{}", "0".repeat(64)),
    ];
    for t in [&two.a, &two.b] {
        for mark in &marks {
            // Whoever claims to be a copy without a valid proof is refused, also with a token.
            for token in ["", &t.token(&BOB), &t.token(&ALICE)] {
                for path in [&path, "/v1/me"] {
                    let asked = http.get(format!("{}{path}", t.base)).bearer_auth(token);
                    let answer = asked.header("silicon-stream-copy", mark).send().await;
                    let answer = answer.unwrap();
                    assert_eq!(answer.status().as_u16(), 403, "{mark:?} {path}");
                    let body = answer.text().await.unwrap();
                    assert!(!body.contains("open") && !body.contains("c:bob"), "{body}");
                }
            }
        }
        // Nothing about it is offered to clients.
        let (_, meta) = t.api(Method::GET, "/v1/meta", None, None).await;
        assert!(!meta.to_string().contains("copy"), "{meta}");

        for proof in [Vec::new(), vec![0; 64], vec![7; 64]] {
            let mut config = t.quic_client_config_for(b"silicon-stream-copy/1");
            config.transport_config(Arc::new(default_transport()));
            let endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
            let connecting = endpoint.connect_with(config, t.quic, "localhost").unwrap();
            // The certificate is another one than clients get, or the proof is refused.
            let Ok(conn) = connecting.await else { continue };
            let (mut send, mut recv) = conn.open_bi().await.unwrap();
            let _ = send.write_all(&proof).await;
            let hello = silicon_stream_proto::ClientMsg::Hello {
                token: silicon_stream_proto::Token::new(t.token(&BOB)),
                room,
                receive: true,
                client: None,
            };
            let _ = silicon_stream_proto::write_control(&mut send, &hello).await;
            let answer = silicon_stream_proto::read_control::<ServerMsg, _>(&mut recv);
            let answer = tokio::time::timeout(WAIT, answer).await.unwrap();
            assert!(!matches!(answer, Ok(Some(_))), "{answer:?}");
        }
    }
    let nobody = alice.try_next(Duration::from_millis(300)).await;
    assert!(matches!(nobody, WsEvent::Timeout), "{nobody:?}");
    two.end().await;
}

/// The settings of the real program as one of two copies.
fn program_settings<'a>(
    url: &'a str,
    accounts: &'a FakeAccounts,
    cert: &'a str,
) -> [(&'a str, &'a str); 7] {
    [
        ("STREAM_DEV", "1"),
        ("STREAM_DEV_CERT_OUT", cert),
        ("DATABASE_URL", url),
        ("STREAM_COPY_SECRET", COPY_SECRET),
        ("SILICON_ACCOUNTS_BACKEND_URL", &accounts.url),
        ("ACCOUNTS_APP_SECRET", SECRET),
        ("STREAM_OWNERSHIP_SECONDS", "2"),
    ]
}

/// The real program as one copy (it can be paused and killed) and another one in this process.
struct Mixed {
    database: Database,
    program: Program,
    /// The clients of the program.
    p: TestServer,
    b: TestServer,
}

impl Mixed {
    async fn new() -> Option<Self> {
        let database = Database::new().await?;
        let accounts = Arc::new(FakeAccounts::start().await);
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("cert.pem");
        let settings = program_settings(&database.url, &accounts, cert.to_str().unwrap());
        let program = Program::start(&settings).await;
        let p = program.clients(&accounts, &std::fs::read_to_string(&cert).unwrap());
        let b = database.copy(&accounts, |_| {}).await;
        Some(Self {
            database,
            program,
            p,
            b,
        })
    }

    async fn end(self) {
        drop(self.program);
        self.b.stop().await;
        self.database.end().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_that_dies_without_a_word_loses_its_rooms_to_the_other() {
    let Some(mut m) = Mixed::new().await else {
        return;
    };
    let room = open_room(&m.p).await;
    let _alice = m.p.ws(&ALICE, room).await;
    let mut bob_ws = m.b.ws(&BOB, room).await;
    let mut carol_quic = m.b.quic(&CAROL, room).await;
    m.program.signal("KILL");
    let killed = Instant::now();
    m.program.ended(Duration::from_secs(5)).await;
    // Whoever is connected to the other copy hears that they have to connect again.
    bob_ws.wait_for("goodbye", is_goodbye).await;
    while let Some(msg) = carol_quic.try_msg(WAIT).await {
        if is_goodbye(&msg) {
            break;
        }
    }
    assert!(carol_quic.closed().await.is_some());
    let (mut bob, _) = join_again(&m.b, &BOB, room, Duration::from_secs(8)).await;
    assert!(killed.elapsed() < Duration::from_secs(8));
    let (status, _) =
        m.b.http_send(&ALICE, room, "track=x", None, b"on".to_vec())
            .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(&bob.frame().await.payload[..], b"on");
    m.end().await;
}

/// Passes a person's packets on to a copy, as a load balancer does, and keeps the last one.
struct Relay {
    addr: SocketAddr,
    copy: Arc<Mutex<SocketAddr>>,
    last: Arc<Mutex<Vec<u8>>>,
}

impl Relay {
    async fn to(copy: SocketAddr) -> Self {
        let outside = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let inside = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let relay = Self {
            addr: outside.local_addr().unwrap(),
            copy: Arc::new(Mutex::new(copy)),
            last: Arc::default(),
        };
        let (copy, last) = (relay.copy.clone(), relay.last.clone());
        tokio::spawn(async move {
            let (mut up, mut down) = (vec![0; 65536], vec![0; 65536]);
            let mut person = None;
            loop {
                tokio::select! {
                    got = outside.recv_from(&mut up) => {
                        let (len, from) = got.unwrap();
                        person = Some(from);
                        *last.lock().unwrap() = up[..len].to_vec();
                        let copy = *copy.lock().unwrap();
                        inside.send_to(&up[..len], copy).await.unwrap();
                    }
                    got = inside.recv_from(&mut down) => {
                        let (len, _) = got.unwrap();
                        if let Some(person) = person {
                            outside.send_to(&down[..len], person).await.unwrap();
                        }
                    }
                }
            }
        });
        relay
    }
}

/// Whether anything comes back when a stranger sends this packet to a copy.
async fn is_answered(packet: &[u8], copy: SocketAddr) -> bool {
    let stranger = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    stranger.send_to(packet, copy).await.unwrap();
    let mut answer = [0; 2048];
    let answer = stranger.recv_from(&mut answer);
    tokio::time::timeout(Duration::from_millis(300), answer)
        .await
        .is_ok()
}

/// Only for a copy that is gone may another one say "this connection is over". Otherwise
/// somebody who can read a person's packets could end the connection with the wrong copy's
/// answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_copy_ends_a_connection_only_when_its_copy_is_gone() {
    let Some(mut m) = Mixed::new().await else {
        return;
    };
    let room = open_room(&m.p).await;
    let relay = Relay::to(m.p.quic).await;
    m.p.quic = relay.addr;
    let mut alice = m.p.quic(&ALICE, room).await;
    alice.open_track("chat", Mode::Reliable, None).await;
    let read = relay.last.lock().unwrap().clone();
    assert_eq!(read[0] & 0x80, 0, "not a packet of an open connection");

    // For longer than it takes the other copy to ask Postgres.
    for _ in 0..6 {
        assert!(!is_answered(&read, m.b.quic).await, "the connection lives");
    }
    alice.open_track("still-here", Mode::Reliable, None).await;

    // Now the copy dies, and the load balancer sends its people to the other one.
    m.program.signal("KILL");
    m.program.ended(Duration::from_secs(5)).await;
    *relay.copy.lock().unwrap() = m.b.quic;
    let ended = tokio::time::timeout(Duration::from_secs(15), alice.conn.closed()).await;
    let ended = ended.expect("nobody told her");
    assert!(matches!(ended, quinn::ConnectionError::Reset), "{ended}");
    m.end().await;
}

/// The hardest case: the home is paused longer than its time while frames wait in its queues.
/// Another copy starts the room. Then the old home wakes up. Not one of its frames may arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_that_was_paused_too_long_sends_nothing_more() {
    let Some(m) = Mixed::new().await else { return };
    let room = open_room(&m.p).await;
    let mut alice = m.p.quic(&ALICE, room).await;
    let mut ws_there = m.p.ws(&BOB, room).await;
    let quic_there = m.p.quic(&BOB, room).await;
    let mut ws_passed = m.b.ws(&CAROL, room).await;
    let quic_passed = m.b.quic(&CAROL, room).await;
    alice.wait_for("carol", has_joined("c:carol")).await;
    let track = alice.open_track("chat", Mode::Reliable, None).await.id;
    let lossy = alice.open_track("video", Mode::Lossy, None).await.id;
    let mut stream = alice.reliable_stream(track).await;
    write_record(&mut stream, b"before").await.unwrap();
    assert_eq!(&ws_there.frame().await.payload[..], b"before");
    assert_eq!(&ws_passed.frame().await.payload[..], b"before");

    m.program.signal("STOP");
    // These wait in the paused program's sockets, and are read when it wakes up.
    for seq in 1..=50u32 {
        write_record(&mut stream, format!("late-{seq}").as_bytes())
            .await
            .unwrap();
        alice.datagram(lossy, seq, b"late");
    }
    let old_home = m.database.home(room).await;
    let (mut new_viewer, _) = join_again(&m.b, &BOB, room, Duration::from_secs(10)).await;
    assert_ne!(m.database.home(room).await, old_home);
    let (status, _) =
        m.b.http_send(&ALICE, room, "track=x", None, b"the new home".to_vec())
            .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(&new_viewer.frame().await.payload[..], b"the new home");

    m.program.signal("CONT");
    let late = |payload: &[u8]| payload.starts_with(b"late");
    // Everybody at the old home is sent away, without a single late frame.
    for ws in [&mut ws_there, &mut ws_passed] {
        loop {
            match ws.try_next(Duration::from_secs(5)).await {
                WsEvent::Frame(frame) => assert!(!late(&frame.payload), "{frame:?}"),
                WsEvent::Closed(_) => break,
                WsEvent::Control(_) => {}
                WsEvent::Timeout => panic!("still connected"),
            }
        }
    }
    for quic in [&quic_there, &quic_passed] {
        let frames = async {
            while let Some((header, mut stream)) = quic.accept_uni(Duration::from_secs(5)).await {
                if matches!(header, UniHeader::Reliable { .. }) {
                    while let Ok(Some(record)) = read_record(&mut stream, MAX).await {
                        assert!(!late(&record), "{record:?}");
                    }
                }
            }
        };
        let datagrams = async {
            while let Some(frame) = quic.datagram_frame(Duration::from_secs(5)).await {
                assert!(!late(&frame.payload), "{frame:?}");
            }
        };
        tokio::join!(frames, datagrams);
        assert!(quic.conn.close_reason().is_some(), "still connected");
    }
    // The new home goes on.
    let (_, body) =
        m.b.http_send(&ALICE, room, "track=x", None, b"still here".to_vec())
            .await;
    assert_eq!(body["delivered_to"], 1, "{body}");
    assert_eq!(&new_viewer.frame().await.payload[..], b"still here");
    m.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_home_that_was_paused_goes_on_if_nobody_took_the_room() {
    let Some(m) = Mixed::new().await else { return };
    let room = open_room(&m.p).await;
    let mut alice = m.p.ws(&ALICE, room).await;
    let mut there = m.p.ws(&BOB, room).await;
    let track = alice.open_track("chat", Mode::Reliable).await.id;
    m.program.signal("STOP");
    tokio::time::sleep(Duration::from_millis(3500)).await;
    alice.send_frame(Mode::Reliable, track, 1, b"waited").await;
    m.program.signal("CONT");
    assert_eq!(&there.frame().await.payload[..], b"waited");
    // Through the other copy too.
    let mut passed = m.b.ws(&CAROL, room).await;
    alice.send_frame(Mode::Reliable, track, 2, b"on").await;
    assert_eq!(&passed.frame().await.payload[..], b"on");
    assert_eq!(&there.frame().await.payload[..], b"on");
    m.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooms_stand_still_without_postgres_and_go_on_with_it() {
    let Some(database) = Database::new().await else {
        return;
    };
    let accounts = Arc::new(FakeAccounts::start().await);
    let line = Line::to(&database.url).await;
    let t = database
        .copy(&accounts, |c| {
            c.database_url = Some(line.url.parse().unwrap())
        })
        .await;
    let room = open_room(&t).await;
    let mut alice = t.ws(&ALICE, room).await;
    let mut bob = t.quic(&BOB, room).await;
    let track = alice.open_track("chat", Mode::Reliable).await.id;
    alice.send_frame(Mode::Reliable, track, 1, b"one").await;
    let (_, mut stream) = bob.accept_uni(WAIT).await.unwrap();
    let mut read = async || {
        let record = tokio::time::timeout(Duration::from_secs(1), read_record(&mut stream, MAX));
        record.await.ok().map(|r| r.unwrap().unwrap())
    };
    assert_eq!(read().await.as_deref(), Some(&b"one"[..]));

    for silent in [true, false] {
        // Postgres is gone: without a word, or with every connection cut.
        line.stop(silent);
        tokio::time::sleep(Duration::from_secs(4)).await;
        let (status, _) = t.api(Method::GET, "/readyz", None, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _) = t.api(Method::GET, "/healthz", None, None).await;
        assert_eq!(status, StatusCode::OK);
        alice.send_frame(Mode::Reliable, track, 2, b"two").await;
        assert_eq!(read().await, None, "nobody knows whose room it is");
        // The connections stay, and the frame arrives as soon as Postgres is back.
        line.go_on();
        let back = Instant::now();
        let mut got = None;
        while got.is_none() && back.elapsed() < Duration::from_secs(20) {
            got = read().await;
        }
        assert_eq!(got.as_deref(), Some(&b"two"[..]), "silent: {silent}");
        let (status, _) = t.api(Method::GET, "/readyz", None, None).await;
        assert_eq!(status, StatusCode::OK);
    }
    while let Some(msg) = bob.try_msg(Duration::from_millis(100)).await {
        assert!(!is_goodbye(&msg), "nobody had to go");
    }
    t.stop().await;
    database.end().await;
}

/// Nobody answers and nobody reads, and still it stops in time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn it_stops_in_time_without_postgres_and_with_a_viewer_who_does_not_read() {
    let Some(database) = Database::new().await else {
        return;
    };
    let accounts = Arc::new(FakeAccounts::start().await);
    let line = Line::to(&database.url).await;
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem");
    let settings = program_settings(&line.url, &accounts, cert.to_str().unwrap());
    let mut program = Program::start(&settings).await;
    let p = program.clients(&accounts, &std::fs::read_to_string(&cert).unwrap());
    let room = open_room(&p).await;
    let mut alice = p.ws(&ALICE, room).await;
    let _never_reads = p.ws(&BOB, room).await;
    let _never_reads_either = p.quic(&CAROL, room).await;
    let track = alice.open_track("chat", Mode::Reliable).await.id;
    let piece = vec![7; 500_000];
    for seq in 1..=8 {
        alice.send_frame(Mode::Reliable, track, seq, &piece).await;
    }
    line.stop(true);
    program.signal("TERM");
    let told = Instant::now();
    let status = program.ended(Duration::from_secs(25)).await;
    assert!(status.success(), "{status:?}");
    eprintln!("stopped after {:?}", told.elapsed());
    line.go_on();
    database.end().await;
}
