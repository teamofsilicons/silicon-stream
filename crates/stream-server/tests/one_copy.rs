//! One copy of the server as it runs for people: the real program with a real Postgres. It
//! stops, dies, and starts again, with and without QUIC.

#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use common::*;
use reqwest::Method;
use serde_json::json;
use silicon_stream_proto::{Meta, Mode, Room, ServerMsg, codes};
use uuid::Uuid;

/// A Postgres, a Silicon Accounts, and the settings of the program.
struct World {
    database: Database,
    accounts: Arc<FakeAccounts>,
    dir: tempfile::TempDir,
}

impl World {
    async fn new() -> Option<Self> {
        Some(Self {
            database: Database::new().await?,
            accounts: Arc::new(FakeAccounts::start().await),
            dir: tempfile::tempdir().unwrap(),
        })
    }

    /// Starts a copy of the program, in development mode for its certificate.
    async fn start(&self) -> (Program, TestServer) {
        self.start_at("127.0.0.1:0").await
    }

    /// The same with this address for QUIC.
    async fn start_at(&self, quic: &str) -> (Program, TestServer) {
        let cert = self.dir.path().join(format!("{}.pem", Uuid::new_v4()));
        let more = [
            ("STREAM_DEV", "1"),
            ("STREAM_DEV_CERT_OUT", cert.to_str().unwrap()),
            ("STREAM_QUIC_ADDR", quic),
        ];
        let program = Program::start(&[&self.settings()[..], &more[..]].concat()).await;
        let clients = program.clients(&self.accounts, &std::fs::read_to_string(&cert).unwrap());
        (program, clients)
    }

    /// What every copy needs, also without development mode.
    fn settings(&self) -> [(&str, &str); 4] {
        [
            ("DATABASE_URL", &self.database.url),
            ("STREAM_COPY_SECRET", COPY_SECRET),
            ("SILICON_ACCOUNTS_BACKEND_URL", &self.accounts.url),
            ("ACCOUNTS_APP_SECRET", SECRET),
        ]
    }
}

async fn open_room(t: &TestServer, name: &str) -> Room {
    t.create_room(&ALICE, json!({"name": name, "join": {"mode": "everyone"}}))
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_copy_says_goodbye_at_once_and_the_next_one_goes_on() {
    let Some(world) = World::new().await else {
        return;
    };
    let (mut old, t) = world.start().await;
    let room = open_room(&t, "kept").await;
    let mut silicon = t.quic(&ALICE, room.id).await;
    let mut viewer = t.ws(&BOB, room.id).await;
    // Silicons keep a track open all the time: with one copy nobody may wait for its end.
    let track = silicon
        .open_track("activity", Mode::Reliable, None)
        .await
        .id;
    let mut stream = silicon.reliable_stream(track).await;
    silicon_stream_proto::write_record(&mut stream, b"working")
        .await
        .unwrap();
    assert_eq!(&viewer.frame().await.payload[..], b"working");

    let told = Instant::now();
    old.signal("TERM");
    let is_goodbye = |m: &ServerMsg| matches!(m, ServerMsg::Error { code, .. } if code == codes::SERVER_SHUTDOWN);
    viewer.wait_for("goodbye", is_goodbye).await;
    silicon.wait_for("goodbye", is_goodbye).await;
    let status = old.ended(Duration::from_secs(5)).await;
    assert!(status.success(), "{status:?}");
    assert!(
        told.elapsed() < Duration::from_secs(5),
        "{:?}",
        told.elapsed()
    );

    let left: (i64, i64) =
        sqlx::query_as("SELECT (SELECT count(*) FROM copies), (SELECT count(*) FROM room_homes)")
            .fetch_one(&world.database.db)
            .await
            .unwrap();
    assert_eq!(left, (0, 0), "its rooms are free at once");

    let (mut new, t) = world.start().await;
    let started = Instant::now();
    let viewer = t.ws(&BOB, room.id).await;
    assert_eq!(viewer.welcome().room.name, "kept");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    new.signal("TERM");
    assert!(new.ended(Duration::from_secs(5)).await.success());
    world.database.end().await;
}

/// A request that is running when the copy is told to stop is finished, also a slow one. Nobody
/// else waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_request_is_finished_before_it_stops() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    let Some(world) = World::new().await else {
        return;
    };
    let (mut copy, t) = world.start().await;
    let room = open_room(&t, "open").await;
    let mut viewer = t.ws(&BOB, room.id).await;
    let address = t.base.trim_start_matches("http://").to_owned();
    let body = br#"{"name":"finished in time"}"#;
    let head = format!(
        "POST /v1/rooms HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        t.token(&ALICE),
        body.len()
    );
    let mut tcp = TcpStream::connect(&address).await.unwrap();
    tcp.write_all(head.as_bytes()).await.unwrap();
    tcp.write_all(&body[..5]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    copy.signal("TERM");
    let told = Instant::now();
    viewer
        .wait_for(
            "goodbye",
            |m| matches!(m, ServerMsg::Error { code, .. } if code == codes::SERVER_SHUTDOWN),
        )
        .await;
    assert!(told.elapsed() < Duration::from_secs(2));
    // The rest comes over five and a half seconds.
    for piece in body[5..].chunks(2) {
        tokio::time::sleep(Duration::from_millis(500)).await;
        tcp.write_all(piece).await.unwrap();
        let new = TcpStream::connect(&address).await;
        assert!(new.is_err(), "it still takes new connections");
    }
    let mut answer = String::new();
    tokio::time::timeout(WAIT, tcp.read_to_string(&mut answer))
        .await
        .expect("no answer")
        .unwrap();
    assert!(answer.starts_with("HTTP/1.1 201 "), "{answer}");
    let status = copy.ended(Duration::from_secs(3)).await;
    assert!(status.success(), "{status:?}");
    assert!(told.elapsed() > Duration::from_secs(5));
    let saved: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM rooms WHERE config ->> 'name' = 'finished in time'",
    )
    .fetch_one(&world.database.db)
    .await
    .unwrap();
    assert_eq!(saved, 1);
    world.database.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_room_can_be_joined_again_within_ten_seconds_after_a_kill() {
    let Some(world) = World::new().await else {
        return;
    };
    let (mut old, t) = world.start().await;
    let room = open_room(&t, "kept").await;
    let _silicon = t.quic(&ALICE, room.id).await;
    old.signal("KILL");
    let killed = Instant::now();
    old.ended(Duration::from_secs(5)).await;

    let (new, t) = world.start().await;
    // The dead copy still has the room for some seconds. A person who tries again and again
    // gets in as soon as that is over.
    let token = t.token(&BOB);
    let mut viewer = loop {
        let hello = t.ws_hello(&token, room.id, room.id);
        if let Ok(peer) = tokio::time::timeout(Duration::from_secs(10), hello).await
            && matches!(peer.first, ServerMsg::Welcome(_))
        {
            break peer;
        }
        assert!(killed.elapsed() < Duration::from_secs(10));
    };
    let waited = killed.elapsed();
    assert!(waited < Duration::from_secs(10), "{waited:?}");
    assert_eq!(viewer.welcome().room.name, "kept");
    // And it works.
    let (status, body) = t
        .http_send(
            &ALICE,
            room.id,
            "track=x&mode=reliable",
            None,
            b"hello".to_vec(),
        )
        .await;
    assert_eq!(
        (status, &body["delivered_to"]),
        (StatusCode::ACCEPTED, &json!(1))
    );
    assert_eq!(&viewer.frame().await.payload[..], b"hello");
    drop(new);
    world.database.end().await;
}

/// What programs that are installed today read from `/v1/meta`: they know no `enabled`.
#[derive(serde::Deserialize)]
struct MetaToday {
    app_id: String,
    version: String,
    quic: QuicToday,
    ws_path: String,
    accounts_url: String,
    limits: silicon_stream_proto::ServerLimits,
}

#[derive(serde::Deserialize)]
struct QuicToday {
    host: String,
    port: u16,
    alpn: String,
}

async fn meta(t: &TestServer) -> (MetaToday, Meta) {
    let (status, body) = t.api(Method::GET, "/v1/meta", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let today: MetaToday = serde_json::from_value(body.clone()).unwrap();
    assert_eq!(today.app_id, "silicon-stream");
    assert_eq!(today.version, silicon_stream_server::VERSION);
    assert_eq!(today.ws_path, "/v1/rooms/{room}/ws");
    assert_eq!(today.accounts_url, t.accounts.url);
    assert_eq!(today.limits.max_frame_bytes, 1024 * 1024);
    assert_eq!(today.quic.alpn, "silicon-stream/1");
    (today, serde_json::from_value(body).unwrap())
}

/// A copy that was killed could tell nobody. The next one at its address does: QUIC clients do
/// not have to find out by themselves, which takes them 30 seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_copy_ends_the_quic_connections_of_a_killed_one() {
    let Some(world) = World::new().await else {
        return;
    };
    let (mut old, t) = world.start().await;
    let room = open_room(&t, "kept").await;
    let viewer = t.quic(&BOB, room.id).await;
    old.signal("KILL");
    old.ended(Duration::from_secs(5)).await;
    let (new, t) = world.start_at(&t.quic.to_string()).await;
    let ended = tokio::time::timeout(Duration::from_secs(12), viewer.conn.closed()).await;
    let ended = ended.expect("the client still waits");
    assert!(matches!(ended, quinn::ConnectionError::Reset), "{ended:?}");
    // Its own connections stay.
    let mut alice = t.quic(&ALICE, room.id).await;
    assert!(alice.try_msg(Duration::from_secs(6)).await.is_none());
    assert!(alice.conn.close_reason().is_none());
    drop(new);
    world.database.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quic_can_be_switched_off() {
    let Some(world) = World::new().await else {
        return;
    };
    // The port QUIC would take is in use: only a program that does not want it starts. And
    // none of the settings for QUIC's name and certificate are there, without development mode.
    let taken = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = taken.local_addr().unwrap().to_string();
    let more = [("STREAM_QUIC", "off"), ("STREAM_QUIC_ADDR", addr.as_str())];
    let mut program = Program::start(&[&world.settings()[..], &more[..]].concat()).await;
    assert_eq!(program.quic, None);
    let t = program.clients(&world.accounts, "");
    let (today, now) = meta(&t).await;
    assert_eq!(today.quic.host, "quic-is-off.invalid");
    assert_eq!(today.quic.port, 443);
    assert!(!now.quic.enabled);
    let (status, _) = t.api(Method::GET, "/readyz", None, None).await;
    assert_eq!(status, StatusCode::OK);

    // People come by WebSocket.
    let room = open_room(&t, "without QUIC").await;
    let mut alice = t.ws(&ALICE, room.id).await;
    let mut bob = t.ws(&BOB, room.id).await;
    let track = alice.open_track("text", Mode::Reliable).await.id;
    alice.send_frame(Mode::Reliable, track, 1, b"hello").await;
    assert_eq!(&bob.frame().await.payload[..], b"hello");
    assert_eq!(udp_sockets(program.pid()), 0, "no UDP port is open");
    let row: (Option<String>, Option<Vec<u8>>) =
        sqlx::query_as("SELECT quic_addr, certificate_sha256 FROM copies")
            .fetch_one(&world.database.db)
            .await
            .unwrap();
    assert_eq!(row, (None, None));

    program.signal("TERM");
    assert!(program.ended(Duration::from_secs(5)).await.success());
    world.database.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn with_quic_the_old_fields_are_the_same_as_before() {
    let t = TestServer::start().await;
    let (today, now) = meta(&t).await;
    assert_eq!(today.quic.host, "localhost");
    assert_eq!(today.quic.port, t.quic.port());
    assert!(now.quic.enabled);
    t.stop().await;
}

/// How many UDP sockets the process has.
#[cfg(target_os = "linux")]
fn udp_sockets(pid: u32) -> usize {
    let known: Vec<String> = ["udp", "udp6"]
        .iter()
        .filter_map(|table| std::fs::read_to_string(format!("/proc/{pid}/net/{table}")).ok())
        .flat_map(|table| {
            let inode = |line: &str| line.split_whitespace().nth(9).map(str::to_owned);
            table.lines().skip(1).filter_map(inode).collect::<Vec<_>>()
        })
        .collect();
    assert!(!known.is_empty(), "the test's own socket is one");
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
        .filter(|to| {
            let to = to.to_string_lossy();
            known.iter().any(|inode| to == format!("socket:[{inode}]"))
        })
        .count()
}

/// How many UDP sockets the process has.
#[cfg(not(target_os = "linux"))]
fn udp_sockets(pid: u32) -> usize {
    let listed = std::process::Command::new("lsof")
        .args(["-nP", "-a", "-iUDP", "-p", &pid.to_string()])
        .output()
        .unwrap();
    String::from_utf8_lossy(&listed.stdout)
        .lines()
        .skip(1)
        .count()
}
