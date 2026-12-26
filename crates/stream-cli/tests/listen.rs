//! `listen` when its connection is lost: a stand-in for the server ends sessions the way a
//! restarting copy does, and `listen` joins again by itself.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use common::{BOB, FakeAccounts, json_of};
use quinn::rustls;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use silicon_stream::proto::{
    ALPN, ClientMsg, ServerMsg, UniHeader, WS_PATH, Welcome, codes, read_control, write_control,
    write_record,
};
use silicon_stream::{KickReason, Uuid};

const ROOM: &str = "0192f3a0-0000-7000-8000-000000000001";

/// What the stand-in does with the next connection.
#[derive(Clone, Copy)]
enum Act {
    /// Lets it in, sends one frame, then stops as a restarting copy does.
    FrameThenShutdown(&'static str),
    /// Lets it in, sends one frame and stays.
    FrameThenStay(&'static str),
    /// Is already stopping: no welcome.
    Shutdown,
    /// Refuses the hello.
    Refuse(KickReason),
    /// Lets it in, then kicks it out.
    Kick(KickReason),
}

struct Relay {
    api: String,
    cert: PathBuf,
    hellos: Arc<AtomicUsize>,
    _dir: tempfile::TempDir,
}

/// Starts the stand-in on its own thread. After the last act it repeats that one.
fn relay(acts: &[Act]) -> Relay {
    let dir = tempfile::tempdir().unwrap();
    let cert_file = dir.path().join("cert.pem");
    let acts = Arc::new(Mutex::new(VecDeque::from(acts.to_vec())));
    let hellos = Arc::new(AtomicUsize::new(0));
    let count = hellos.clone();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    std::fs::write(&cert_file, cert.cert.pem()).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let key =
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let mut tls = rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert.cert.der().clone()], key)
                .unwrap();
            tls.alpn_protocols = vec![ALPN.to_vec()];
            let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap();
            let config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
            let endpoint = quinn::Endpoint::server(config, "127.0.0.1:0".parse().unwrap()).unwrap();
            let meta = json!({
                "app_id": "silicon-stream", "version": "test", "ws_path": WS_PATH,
                "quic": {"host": "localhost", "port": endpoint.local_addr().unwrap().port(),
                         "alpn": "silicon-stream/1"},
                "accounts_url": "http://127.0.0.1:9",
                "limits": {"max_frame_bytes": 65536, "max_tracks_per_session": 32,
                           "max_members": 256, "max_rooms_per_owner": 200},
            });
            let app = Router::new().route("/v1/meta", get(move || async move { axum::Json(meta) }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            tx.send(format!("http://{}", listener.local_addr().unwrap()))
                .unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            while let Some(incoming) = endpoint.accept().await {
                let conn = incoming.await.unwrap();
                let act = {
                    let mut acts = acts.lock().unwrap();
                    if acts.len() > 1 {
                        acts.pop_front().unwrap()
                    } else {
                        acts[0]
                    }
                };
                count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(play(conn, act));
            }
        });
    });
    Relay {
        api: rx.recv().unwrap(),
        cert: cert_file,
        hellos,
        _dir: dir,
    }
}

async fn play(conn: quinn::Connection, act: Act) {
    let (mut out, mut recv) = conn.accept_bi().await.unwrap();
    let hello = read_control::<ClientMsg, _>(&mut recv).await.unwrap();
    assert!(matches!(hello, Some(ClientMsg::Hello { .. })));
    if !matches!(act, Act::Shutdown | Act::Refuse(_)) {
        write_control(&mut out, &ServerMsg::Welcome(Box::new(welcome())))
            .await
            .unwrap();
    }
    if let Act::FrameThenShutdown(text) | Act::FrameThenStay(text) = act {
        let mut frames = conn.open_uni().await.unwrap();
        frames
            .write_all(&UniHeader::Reliable { track: 1 }.encode())
            .await
            .unwrap();
        write_record(&mut frames, text.as_bytes()).await.unwrap();
        // Arrived before the connection closes.
        frames.finish().unwrap();
        let _ = frames.stopped().await;
    }
    let (last, code, reason) = match act {
        Act::FrameThenStay(_) => {
            conn.closed().await;
            return;
        }
        Act::FrameThenShutdown(_) | Act::Shutdown => (
            ServerMsg::error(codes::SERVER_SHUTDOWN, "Restarting."),
            0u32,
            codes::SERVER_SHUTDOWN,
        ),
        Act::Refuse(reason) | Act::Kick(reason) => {
            (ServerMsg::kicked(reason, "No."), 1, reason.as_str())
        }
    };
    write_control(&mut out, &last).await.unwrap();
    out.finish().unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(1), out.stopped()).await;
    conn.close(code.into(), reason.as_bytes());
}

fn welcome() -> Welcome {
    let bob = json!({"uuid": BOB.uuid, "id": BOB.id, "kind": BOB.kind});
    let session = "0192f3a1-0000-7000-8000-000000000b0b";
    let other = "0192f3a1-0000-7000-8000-00000000a11c";
    serde_json::from_value(json!({
        "session": session,
        "you": bob,
        "room": {"id": ROOM, "name": "demo", "owner": bob, "join": {"mode": "everyone"},
                 "send": {"mode": "everyone"}, "created_at": "2026-10-31T12:00:00Z",
                 "updated_at": "2026-10-31T12:00:00Z", "live": {"members": 1, "tracks": 1}},
        "can_send": true,
        "receive": true,
        "tracks": [{"id": 1, "name": "chat", "mode": "reliable", "content_type": "text/plain",
                    "session": other, "sender": bob, "via": "quic"}],
        "members": [],
        "limits": {"max_frame_bytes": 65536, "max_tracks_per_session": 32},
        "token_expires_at": "2099-01-01T00:00:00Z",
    }))
    .unwrap()
}

struct Run {
    code: i32,
    out: String,
    err: String,
    hellos: usize,
}

/// Signs Bob in, listens to the stand-in and returns what happened.
fn listen(acts: &[Act], args: &[&str]) -> Run {
    let relay = relay(acts);
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    common::cli(home.path(), &relay.api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&BOB))
        .assert()
        .success();
    let output = common::cli(home.path(), &relay.api, &accounts.url)
        .env("STREAM_CA_CERT", &relay.cert)
        .args(["listen", ROOM])
        .args(args)
        .output()
        .unwrap();
    Run {
        code: output.status.code().unwrap_or(-1),
        out: String::from_utf8(output.stdout).unwrap(),
        err: String::from_utf8(output.stderr).unwrap(),
        hellos: relay.hellos.load(Ordering::SeqCst),
    }
}

#[test]
fn listen_joins_again_after_a_restart() {
    // The copy stops, the next one is stopping too, then the room is full for a moment.
    let run = listen(
        &[
            Act::FrameThenShutdown("before"),
            Act::Shutdown,
            Act::Refuse(KickReason::RoomFull),
            Act::FrameThenStay("after"),
        ],
        &["--count", "2"],
    );
    let Run { code, out, err, .. } = &run;
    assert_eq!(*code, 0, "{err}");
    let frames: Vec<&str> = out
        .lines()
        .map(|l| l.rsplit_once(": ").unwrap().1)
        .collect();
    assert_eq!(frames, ["before", "after"], "{out}");
    assert_eq!(run.hellos, 4, "{err}");
    assert_eq!(err.matches("warning: ").count(), 3, "{err}");
    assert!(err.contains("shutting down or restarting"), "{err}");
    assert_eq!(err.matches("Joining the room again in").count(), 3, "{err}");
    assert_eq!(err.matches("Listening to room").count(), 2, "{err}");
    assert!(!err.contains("error: "), "{err}");
}

#[test]
fn listen_json_says_it_joined_again() {
    let run = listen(
        &[Act::FrameThenShutdown("one"), Act::FrameThenStay("two")],
        &["--json", "--count", "2"],
    );
    assert_eq!(run.code, 0, "{}", run.err);
    let lines: Vec<Value> = run.out.lines().map(|l| json_of(l.as_bytes())).collect();
    let of = |kind: &str| lines.iter().filter(|v| v["type"] == kind).count();
    assert_eq!((of("joined"), of("frame")), (2, 2), "{}", run.out);
    // stdout stays one JSON object per line; so does stderr.
    let warning = json_of(run.err.lines().next().unwrap().as_bytes());
    assert!(
        warning["warning"].as_str().unwrap().contains("Joining"),
        "{warning}"
    );
}

#[test]
fn listen_stops_when_the_room_is_gone_after_a_restart() {
    let run = listen(
        &[
            Act::FrameThenShutdown("x"),
            Act::Refuse(KickReason::NotFound),
        ],
        &[],
    );
    assert_eq!((run.code, run.hellos), (1, 2), "{}", run.err);
}

#[test]
fn listen_believes_a_refused_sign_in_after_three_answers() {
    let refused = Act::Refuse(KickReason::Unauthorized);
    // Twice may only be a new copy that can't reach Silicon Accounts yet.
    let run = listen(
        &[
            Act::FrameThenShutdown("x"),
            refused,
            refused,
            Act::FrameThenStay("y"),
        ],
        &["--count", "2"],
    );
    assert_eq!((run.code, run.hellos), (0, 4), "{}", run.err);
    let run = listen(&[Act::FrameThenShutdown("x"), refused], &[]);
    assert_eq!((run.code, run.hellos), (3, 4), "{}", run.err);
}

#[test]
fn listen_does_not_come_back_after_a_kick() {
    let run = listen(&[Act::Kick(KickReason::AccessRemoved)], &[]);
    assert_eq!((run.code, run.hellos), (1, 1), "{}", run.err);
    assert!(run.err.contains("access_removed"), "{}", run.err);
}

#[test]
fn a_first_join_that_fails_is_not_repeated() {
    let run = listen(&[Act::Shutdown], &[]);
    assert_eq!((run.code, run.hellos), (1, 1), "{}", run.err);
    assert!(Uuid::try_parse(ROOM).is_ok());
}
