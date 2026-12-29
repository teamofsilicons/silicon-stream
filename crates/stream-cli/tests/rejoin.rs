//! `listen` and `send` when their connection is lost: a stand-in for the server ends sessions the
//! way a restarting copy does, and both join again by themselves.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::VecDeque;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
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
    ALPN, ClientMsg, ServerMsg, UniHeader, WS_PATH, Welcome, codes, read_control, read_record,
    read_uni_header, write_control, write_record,
};
use silicon_stream::{KickReason, Uuid};

const ROOM: &str = "0192f3a0-0000-7000-8000-000000000001";
const SESSION: &str = "0192f3a1-0000-7000-8000-000000000b0b";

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
    /// Lets it in, takes so many frames, then stops as a restarting copy does.
    TakeThenShutdown(usize),
    /// Lets it in and takes frames until the client leaves.
    TakeAll,
}

struct Relay {
    api: String,
    cert: PathBuf,
    hellos: Arc<AtomicUsize>,
    /// The frames that were sent to it.
    got: Arc<Mutex<Vec<String>>>,
    _dir: tempfile::TempDir,
}

/// Starts the stand-in on its own thread. After the last act it repeats that one.
fn relay(acts: &[Act]) -> Relay {
    let dir = tempfile::tempdir().unwrap();
    let cert_file = dir.path().join("cert.pem");
    let acts = Arc::new(Mutex::new(VecDeque::from(acts.to_vec())));
    let hellos = Arc::new(AtomicUsize::new(0));
    let count = hellos.clone();
    let got = Arc::new(Mutex::new(Vec::new()));
    let taken = got.clone();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    std::fs::write(&cert_file, cert.cert.pem()).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async move {
            let key =
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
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
                tokio::spawn(play(conn, act, taken.clone()));
            }
        });
    });
    Relay {
        api: rx.recv().unwrap(),
        cert: cert_file,
        hellos,
        got,
        _dir: dir,
    }
}

async fn play(conn: quinn::Connection, act: Act, got: Arc<Mutex<Vec<String>>>) {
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
    match act {
        Act::TakeThenShutdown(n) => take(&conn, &mut out, &mut recv, n, got).await,
        Act::TakeAll => {
            take(&conn, &mut out, &mut recv, usize::MAX, got).await;
            conn.close(0u32.into(), b"left");
            return;
        }
        _ => {}
    }
    let (last, code, reason) = match act {
        Act::TakeAll => return,
        Act::FrameThenStay(_) => {
            conn.closed().await;
            return;
        }
        Act::FrameThenShutdown(_) | Act::Shutdown | Act::TakeThenShutdown(_) => (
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

/// Opens tracks and writes down the frames, until `n` came or the client leaves.
async fn take(
    conn: &quinn::Connection,
    out: &mut quinn::SendStream,
    control: &mut quinn::RecvStream,
    n: usize,
    got: Arc<Mutex<Vec<String>>>,
) {
    let (frame, mut frames) = tokio::sync::mpsc::unbounded_channel();
    let (ended, mut ends) = tokio::sync::mpsc::unbounded_channel();
    let conn = conn.clone();
    tokio::spawn(async move {
        while let Ok(mut stream) = conn.accept_uni().await {
            read_uni_header(&mut stream).await.unwrap();
            while let Ok(Some(payload)) = read_record(&mut stream, 65536).await {
                let text = String::from_utf8(payload.to_vec()).unwrap();
                got.lock().unwrap().push(text);
                let _ = frame.send(());
            }
            let _ = ended.send(());
        }
    });
    let enough = async {
        for _ in 0..n {
            frames.recv().await;
        }
    };
    let answers = async {
        while let Ok(Some(message)) = read_control::<ClientMsg, _>(control).await {
            match message {
                ClientMsg::OpenTrack {
                    req, name, mode, ..
                } => {
                    let track = json!({"t": "track_opened", "req": req, "track": {
                        "id": 7, "name": name, "mode": mode, "session": SESSION, "via": "quic",
                        "sender": {"uuid": BOB.uuid, "id": BOB.id, "kind": BOB.kind}}});
                    let opened: ServerMsg = serde_json::from_value(track).unwrap();
                    write_control(out, &opened).await.unwrap();
                }
                ClientMsg::Leave => {
                    // Everything on the frames' stream has arrived, but it may not be read yet.
                    let _ = tokio::time::timeout(Duration::from_secs(2), ends.recv()).await;
                    return;
                }
                _ => {}
            }
        }
    };
    tokio::select! {
        () = enough => {}
        () = answers => {}
    }
}

fn welcome() -> Welcome {
    let bob = json!({"uuid": BOB.uuid, "id": BOB.id, "kind": BOB.kind});
    let other = "0192f3a1-0000-7000-8000-00000000a11c";
    serde_json::from_value(json!({
        "session": SESSION,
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

/// A running `send` with an open stdin.
struct Sending {
    child: Child,
    /// What it says on stderr, line by line.
    says: BufReader<std::process::ChildStderr>,
    relay: Relay,
    _accounts: FakeAccounts,
    _home: tempfile::TempDir,
}

impl Sending {
    fn start(acts: &[Act], args: &[&str]) -> Self {
        let relay = relay(acts);
        let accounts = FakeAccounts::start();
        let home = tempfile::tempdir().unwrap();
        common::cli(home.path(), &relay.api, &accounts.url)
            .args(["login", "--slt-stdin"])
            .write_stdin(accounts.slt(&BOB))
            .assert()
            .success();
        let mut child = Command::new(assert_cmd::cargo::cargo_bin("silicon-stream"))
            .env_clear()
            .env("SILICON_HOME", home.path())
            .env("SILICON_STREAM_BACKEND_URL", &relay.api)
            .env("SILICON_ACCOUNTS_BACKEND_URL", &accounts.url)
            .env("STREAM_CA_CERT", &relay.cert)
            .args(["--json", "send", ROOM])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self {
            says: BufReader::new(child.stderr.take().unwrap()),
            child,
            relay,
            _accounts: accounts,
            _home: home,
        }
    }

    fn write(&mut self, text: &str) {
        let stdin = self.child.stdin.as_mut().unwrap();
        stdin.write_all(text.as_bytes()).unwrap();
        stdin.flush().unwrap();
    }

    /// Waits until its session is over and it says that it joins again. Returns that line.
    fn joins_again(&mut self) -> String {
        let mut said = String::new();
        loop {
            let mut line = String::new();
            let read = self.says.read_line(&mut line).unwrap();
            assert!(read > 0, "it ended without joining again: {said}");
            if line.contains("Joining the room again") {
                return line;
            }
            said.push_str(&line);
        }
    }

    /// Ends stdin. Returns the exit code, stdout, the rest of stderr, and the frames that came.
    fn finish(mut self) -> (i32, String, String, Vec<String>) {
        drop(self.child.stdin.take());
        let (mut out, mut err) = (String::new(), String::new());
        self.says.read_to_string(&mut err).unwrap();
        let mut stdout = self.child.stdout.take().unwrap();
        stdout.read_to_string(&mut out).unwrap();
        let code = self.child.wait().unwrap().code().unwrap_or(-1);
        (code, out, err, self.relay.got.lock().unwrap().clone())
    }
}

#[test]
fn send_goes_on_after_a_restart_and_sends_nothing_twice() {
    // The copy stops after one frame, and the next one is stopping too.
    let mut send = Sending::start(
        &[Act::TakeThenShutdown(1), Act::Shutdown, Act::TakeAll],
        &["--stdin", "--lines"],
    );
    send.write("one\n");
    let first = send.joins_again();
    assert!(first.contains("nothing is sent twice"), "{first}");
    // Written while nobody is there: it waits.
    send.write("two\nthree\n");
    let hellos = send.relay.hellos.clone();
    let (code, out, err, got) = send.finish();
    assert_eq!(code, 0, "{out}{err}");
    assert_eq!(got, ["one", "two", "three"], "{err}");
    assert_eq!(hellos.load(Ordering::SeqCst), 3, "{err}");
    let result = json_of(out.as_bytes());
    assert_eq!(
        (&result["frames"], &result["rejoined"]),
        (&json!(3), &json!(1))
    );
    // The second try says that it tries, but not again what is lost.
    assert!(err.contains("Joining the room again"), "{err}");
    assert!(!err.contains("nothing is sent twice"), "{err}");
}

#[test]
fn send_in_chunks_goes_on_too() {
    let mut send = Sending::start(
        &[Act::TakeThenShutdown(0), Act::TakeAll],
        &["--stdin", "--chunk", "2"],
    );
    // Earlier, a frame could still go to the session that is ending, and be lost with it.
    send.joins_again();
    send.write("aabbc");
    let (code, out, err, got) = send.finish();
    assert_eq!(code, 0, "{out}{err}");
    assert_eq!(got, ["aa", "bb", "c"], "{err}");
}

#[test]
fn send_ends_when_the_room_is_gone_after_a_restart() {
    let mut send = Sending::start(
        &[Act::TakeThenShutdown(1), Act::Refuse(KickReason::NotFound)],
        &["--stdin", "--lines"],
    );
    send.write("one\n");
    // If stdin ended before the restart, everything would be sent and `send` would be done.
    send.joins_again();
    let hellos = send.relay.hellos.clone();
    let (code, out, err, got) = send.finish();
    assert_eq!(code, 1, "{out}{err}");
    assert_eq!(got, ["one"]);
    assert_eq!(hellos.load(Ordering::SeqCst), 2, "{err}");
}

#[test]
fn a_single_frame_is_not_tried_again() {
    for args in [&["hello"][..], &["--stdin"]] {
        let mut send = Sending::start(&[Act::TakeThenShutdown(0), Act::TakeAll], args);
        if args == ["--stdin"] {
            send.write("hello");
        }
        let hellos = send.relay.hellos.clone();
        let (code, out, err, got) = send.finish();
        assert_eq!(code, 1, "{out}{err}");
        assert!(got.is_empty(), "{got:?}");
        assert_eq!(hellos.load(Ordering::SeqCst), 1, "{err}");
    }
}
