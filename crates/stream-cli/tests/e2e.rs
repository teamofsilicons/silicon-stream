//! The CLI end to end: the real `stream-server` binary (dev mode, self-signed cert) with the
//! fake Silicon Accounts from tests/common, driven only through `silicon-stream` commands.
//!
//! The server binary is `$STREAM_SERVER_BIN`, else `stream-server` next to the CLI binary in
//! the target directory (`cargo build -p silicon-stream-server`). Without it, these tests
//! print a notice and pass, so this package never needs the server to build.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{ALICE, BOB, FakeAccounts, SECRET, json_of, read_session};
use predicates::prelude::*;
use serde_json::Value;

const MAX_FRAME: usize = 65536;

struct Server {
    child: Child,
    api: String,
    cert: PathBuf,
    _dir: tempfile::TempDir,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn server_bin() -> Option<PathBuf> {
    if let Some(bin) = std::env::var_os("STREAM_SERVER_BIN") {
        return Some(PathBuf::from(bin));
    }
    let cli = PathBuf::from(env!("CARGO_BIN_EXE_silicon-stream"));
    let bin = cli.with_file_name(format!("stream-server{}", std::env::consts::EXE_SUFFIX));
    bin.exists().then_some(bin)
}

fn free_port() -> u16 {
    let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = tcp.local_addr().unwrap().port();
    // The same port must be free for UDP too (QUIC).
    match std::net::UdpSocket::bind(("127.0.0.1", port)) {
        Ok(_) => port,
        Err(_) => free_port(),
    }
}

fn healthy(api: &str) -> bool {
    let addr = api.trim_start_matches("http://");
    let Ok(mut s) = std::net::TcpStream::connect(addr) else {
        return false;
    };
    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
    if s.write_all(format!("GET /healthz HTTP/1.0\r\nHost: {addr}\r\n\r\n").as_bytes())
        .is_err()
    {
        return false;
    }
    let mut answer = String::new();
    let _ = s.read_to_string(&mut answer);
    answer.starts_with("HTTP/1.0 200") || answer.starts_with("HTTP/1.1 200")
}

fn start_server(accounts: &FakeAccounts) -> Option<Server> {
    let Some(bin) = server_bin() else {
        eprintln!(
            "NOTE: skipping the end-to-end test: no stream-server binary (cargo build -p silicon-stream-server, or set STREAM_SERVER_BIN)"
        );
        return None;
    };
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("dev-cert.pem");
    let http = free_port();
    let quic = free_port();
    let log = std::fs::File::create(dir.path().join("server.log")).unwrap();
    let child = Command::new(&bin)
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("STREAM_HTTP_ADDR", format!("127.0.0.1:{http}"))
        .env("STREAM_QUIC_ADDR", format!("127.0.0.1:{quic}"))
        .env("STREAM_DEV", "1")
        .env("STREAM_DEV_CERT_OUT", &cert)
        .env("STREAM_MAX_FRAME_BYTES", MAX_FRAME.to_string())
        .env("SILICON_ACCOUNTS_BACKEND_URL", &accounts.url)
        .env("ACCOUNTS_APP_SECRET", SECRET)
        .env("RUST_LOG", "warn")
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    let api = format!("http://127.0.0.1:{http}");
    let server = Server {
        child,
        api,
        cert,
        _dir: dir,
    };
    let started = Instant::now();
    while !(healthy(&server.api) && server.cert.exists()) {
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "stream-server ({}) did not start",
            bin.display()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    Some(server)
}

struct World {
    accounts: FakeAccounts,
    server: Server,
    alice: tempfile::TempDir,
    bob: tempfile::TempDir,
}

impl World {
    fn start() -> Option<Self> {
        let accounts = FakeAccounts::start();
        let server = start_server(&accounts)?;
        let world = Self {
            server,
            alice: tempfile::tempdir().unwrap(),
            bob: tempfile::tempdir().unwrap(),
            accounts,
        };
        for (home, user) in [(world.alice.path(), &ALICE), (world.bob.path(), &BOB)] {
            world
                .run(home)
                .args(["login", "--slt-stdin"])
                .write_stdin(world.accounts.slt(user))
                .assert()
                .success();
        }
        Some(world)
    }

    fn run(&self, home: &Path) -> assert_cmd::Command {
        let mut cmd = common::cli(home, &self.server.api, &self.accounts.url);
        cmd.env("STREAM_CA_CERT", &self.server.cert);
        cmd
    }

    fn json(&self, home: &Path, args: &[&str]) -> Value {
        let out = self
            .run(home)
            .arg("--json")
            .args(args)
            .assert()
            .success()
            .get_output()
            .stdout
            .clone();
        json_of(&out)
    }

    fn new_room(&self, args: &[&str]) -> String {
        let mut all = vec!["rooms", "new"];
        all.extend_from_slice(args);
        self.json(self.alice.path(), &all)["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn listen(&self, home: &Path, args: &[&str]) -> Listener {
        let mut child = Command::new(assert_cmd::cargo::cargo_bin("silicon-stream"))
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("SILICON_HOME", home)
            .env("SILICON_STREAM_BACKEND_URL", &self.server.api)
            .env("SILICON_ACCOUNTS_BACKEND_URL", &self.accounts.url)
            .env("STREAM_CA_CERT", &self.server.cert)
            .arg("listen")
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let stderr = child.stderr.take().unwrap();
        let (tx, lines) = mpsc::channel();
        let raw = Arc::new(Mutex::new(Vec::new()));
        let raw_out = raw.clone();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                let mut line = Vec::new();
                match reader.read_until(b'\n', &mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        raw_out.lock().unwrap().extend_from_slice(&line);
                        let _ = tx.send(String::from_utf8_lossy(&line).trim_end().to_owned());
                    }
                }
            }
        });
        let (etx, err_lines) = mpsc::channel();
        let err = Arc::new(Mutex::new(String::new()));
        let err_out = err.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                err_out.lock().unwrap().push_str(&format!("{line}\n"));
                let _ = etx.send(line);
            }
        });
        Listener {
            child,
            lines,
            err_lines,
            raw,
            err,
        }
    }
}

struct Listener {
    child: Child,
    lines: mpsc::Receiver<String>,
    err_lines: mpsc::Receiver<String>,
    raw: Arc<Mutex<Vec<u8>>>,
    err: Arc<Mutex<String>>,
}

impl Listener {
    /// The next stdout line that `matches`.
    fn line(&self, matches: impl Fn(&str) -> bool) -> String {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.lines.recv_timeout(left) {
                Ok(line) if matches(&line) => return line,
                Ok(_) => {}
                Err(_) => panic!(
                    "no matching stdout line; stderr:\n{}",
                    self.err.lock().unwrap()
                ),
            }
        }
    }

    /// The next stdout line that parses as JSON with this `type`.
    fn event(&self, kind: &str) -> Value {
        let line = self.line(|l| serde_json::from_str::<Value>(l).is_ok_and(|v| v["type"] == kind));
        serde_json::from_str(&line).unwrap()
    }

    /// Waits for a stderr line containing `text`.
    fn stderr_line(&self, text: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match self.err_lines.recv_timeout(left) {
                Ok(line) if line.contains(text) => return line,
                Ok(_) => {}
                Err(_) => panic!(
                    "no stderr line with {text:?}; stderr:\n{}",
                    self.err.lock().unwrap()
                ),
            }
        }
    }

    /// Waits for the process to exit; returns its code and stderr.
    fn exit(self) -> (i32, String) {
        let (code, stderr, _) = self.exit_with_stdout();
        (code, stderr)
    }

    /// Waits for the process to exit; returns its code, stderr and all of stdout.
    fn exit_with_stdout(mut self) -> (i32, String, Vec<u8>) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                // Let the reader threads take the last bytes.
                std::thread::sleep(Duration::from_millis(200));
                return (
                    status.code().unwrap_or(-1),
                    self.err.lock().unwrap().clone(),
                    self.raw.lock().unwrap().clone(),
                );
            }
            assert!(
                Instant::now() < deadline,
                "listen did not exit; stderr:\n{}",
                self.err.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    fn interrupt(&self) {
        #[cfg(unix)]
        {
            let _ = Command::new("kill")
                .args(["-INT", &self.child.id().to_string()])
                .status();
        }
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

#[test]
fn rooms_send_and_listen_end_to_end() {
    let Some(w) = World::start() else { return };
    let (alice, bob) = (w.alice.path(), w.bob.path());

    // Who am I, checked by the server.
    let me = w.json(alice, &["whoami"]);
    assert_eq!(
        (me["id"].as_str(), me["kind"].as_str()),
        (Some("si:alice"), Some("silicon"))
    );
    let status = w.json(bob, &["login", "status"]);
    assert_eq!(
        (status["authenticated"].clone(), status["verified"].clone()),
        (true.into(), true.into())
    );
    assert_eq!(status["id"], "c:bob");

    // Rooms: create, list, show (by name), with rules from the CLI syntax.
    let room = w.new_room(&[
        "--name",
        "demo",
        "--join",
        "everyone",
        "--send",
        "only:c:bob",
    ]);
    let listed = w.json(alice, &["rooms", "ls"]);
    let rooms = listed["rooms"].as_array().unwrap();
    assert!(
        rooms
            .iter()
            .any(|r| r["id"] == room.as_str() && r["name"] == "demo")
    );
    w.run(alice)
        .args(["rooms", "ls"])
        .assert()
        .success()
        .stdout(predicate::str::contains("demo"))
        .stdout(predicate::str::contains("only:c:bob"));
    let shown = w.json(alice, &["rooms", "show", "demo"]);
    assert_eq!(shown["id"], room.as_str());
    assert_eq!(shown["join"]["mode"], "everyone");
    assert_eq!(shown["send"]["accounts"][0]["id"], "c:bob");
    assert_eq!(shown["owner"]["id"], "si:alice");
    // Bob is not the owner: no room of that name for him; by id he may look.
    w.run(bob).args(["rooms", "show", "demo"]).assert().code(1);
    w.json(bob, &["rooms", "show", &room]);
    // Unknown accounts are refused by the server, each named.
    w.run(alice)
        .args(["rooms", "new", "--join", "only:si:nobody"])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("si:nobody"));

    // Bob listens (JSON lines); Alice (the owner, always allowed) sends over QUIC and HTTP.
    let listener = w.listen(bob, &[&room, "--json", "--count", "2"]);
    let joined = listener.event("joined");
    assert_eq!(joined["you"]["id"], "c:bob");
    assert_eq!(joined["room"]["id"], room.as_str());
    let sent = w.json(alice, &["send", &room, "hello", "there"]);
    assert_eq!(
        (sent["frames"].clone(), sent["bytes"].clone()),
        (1.into(), 11.into())
    );
    assert_eq!(sent["via"], "quic");
    assert_eq!(sent["listeners"], 1);
    assert_eq!(sent["track"]["content_type"], "text/plain");
    let frame = listener.event("frame");
    assert_eq!(frame["payload_text"], "hello there");
    assert_eq!(frame["payload_base64"], "aGVsbG8gdGhlcmU=");
    assert_eq!(frame["sender"]["id"], "si:alice");
    assert_eq!(frame["track_name"], "chat");
    assert_eq!(frame["mode"], "reliable");
    assert_eq!(frame["content_type"], "text/plain");
    assert_eq!(frame["seq"], Value::Null);
    let sent = w.json(
        alice,
        &[
            "send",
            &room,
            "--via",
            "http",
            "--track",
            "news",
            "over http",
        ],
    );
    assert_eq!(sent["delivered_to"], 1);
    let frame = listener.event("frame");
    assert_eq!(
        (frame["payload_text"].as_str(), frame["track_name"].as_str()),
        (Some("over http"), Some("news"))
    );
    assert_eq!(frame["via"], "http");
    let (code, stderr) = listener.exit();
    assert_eq!(code, 0, "{stderr}");

    // Live state in show, while Bob listens.
    let listener = w.listen(bob, &[&room, "--json"]);
    listener.event("joined");
    let shown = w.json(alice, &["rooms", "show", &room]);
    let members = shown["live"]["members"].as_array().unwrap();
    assert!(
        members
            .iter()
            .any(|m| m["id"] == "c:bob" && m["receive"] == true)
    );
    w.run(alice)
        .args(["rooms", "show", &room])
        .assert()
        .success()
        .stdout(predicate::str::contains("Members"))
        .stdout(predicate::str::contains("c:bob"));

    // Rules change live: Bob loses send, Alice still sends (owner).
    w.json(
        alice,
        &["rooms", "set", &room, "--send", "owner", "--name", "demo2"],
    );
    let out = w
        .run(bob)
        .args(["--json", "send", &room, "hi"])
        .assert()
        .code(1)
        .get_output()
        .stdout
        .clone();
    let e = json_of(&out);
    assert_eq!(e["error"]["code"], "send_not_allowed");
    assert!(e["error"]["hint"].as_str().unwrap().contains("rooms set"));
    w.run(bob)
        .args(["send", &room, "--via", "http", "hi"])
        .assert()
        .code(1);
    w.run(alice).args(["rooms", "set", &room]).assert().code(2);

    // Deleting the room ends Bob's listen cleanly (exit 0).
    w.run(alice)
        .args(["rooms", "rm", &room])
        .assert()
        .success()
        .stdout(predicate::str::contains("Deleted room"));
    let closed = listener.event("closed");
    assert_eq!(closed["reason"], "room_deleted");
    let (code, stderr) = listener.exit();
    assert_eq!(code, 0, "{stderr}");
    w.run(alice).args(["rooms", "show", &room]).assert().code(1);
}

#[test]
fn listen_prints_text_lines_raw_bytes_and_filters_tracks() {
    let Some(w) = World::start() else { return };
    let (alice, bob) = (w.alice.path(), w.bob.path());
    let room = w.new_room(&["--name", "lines", "--join", "everyone"]);

    // Human mode: a line per frame; events on stderr.
    let listener = w.listen(
        bob,
        &[&room, "--count", "4", "--track", "logs", "--track", "bin"],
    );
    listener.stderr_line("Listening to room");
    w.run(alice)
        .args(["send", &room, "--track", "skipped", "not shown"])
        .assert()
        .success();
    w.run(alice)
        .args(["send", &room, "--stdin", "--lines", "--track", "logs"])
        .write_stdin("one\ntwo\r\nthree \x1b[31mred\n")
        .assert()
        .success()
        .stdout(predicate::str::contains("Sent 3 frames"));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("blob.bin");
    std::fs::write(&file, [0xff, 0xfe, 0x00, 0x01]).unwrap();
    w.run(alice)
        .args(["send", &room, "--track", "bin", "--file"])
        .arg(&file)
        .assert()
        .success();
    let one = listener.line(|l| l.contains("logs:"));
    assert!(
        one.starts_with('[') && one.ends_with("si:alice logs: one"),
        "{one}"
    );
    listener.line(|l| l.ends_with("si:alice logs: two"));
    let red = listener.line(|l| l.contains("three"));
    assert!(
        red.ends_with("three \\u{1b}[31mred"),
        "escape sequences are shown escaped: {red}"
    );
    let bin = listener.line(|l| l.contains("bin:"));
    assert!(
        bin.ends_with("si:alice bin: <4 bytes application/octet-stream>"),
        "{bin}"
    );
    let (code, stderr) = listener.exit();
    assert_eq!(code, 0);
    assert!(stderr.contains("si:alice opened track logs"), "{stderr}");
    assert!(!stderr.contains("not shown"));

    // Raw: the payload bytes only; stdin cut into chunks; lossy mode.
    let listener = w.listen(
        bob,
        &[&room, "--raw", "--count", "3", "--track", "audio", "-q"],
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    // Joined once the room shows the listener.
    while !w.json(alice, &["rooms", "show", &room])["live"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["id"] == "c:bob")
    {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(50));
    }
    let data: Vec<u8> = (0..2500u32).map(|i| (i % 251) as u8).collect();
    let out = w
        .run(alice)
        .args([
            "--json", "send", &room, "--stdin", "--chunk", "1000", "--track", "audio", "--mode",
            "lossy",
        ])
        .write_stdin(data.clone())
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let sent = json_of(&out);
    assert_eq!(
        (sent["frames"].clone(), sent["bytes"].clone()),
        (3.into(), 2500.into())
    );
    assert_eq!(sent["track"]["content_type"], "application/octet-stream");
    let (code, stderr, raw) = listener.exit_with_stdout();
    assert_eq!(code, 0, "{stderr}");
    // Lossy frames may in principle be dropped, but on loopback they all arrive, in order.
    assert_eq!(raw, data, "--raw writes exactly the payload bytes");

    // Too big for one frame: refused before joining, with a hint.
    let big = vec![b'x'; MAX_FRAME + 1];
    w.run(alice)
        .args(["send", &room, "--stdin"])
        .write_stdin(big.clone())
        .assert()
        .code(2)
        .stderr(predicate::str::contains("--chunk"));
    w.run(alice)
        .args([
            "send",
            &room,
            "--stdin",
            "--chunk",
            &(MAX_FRAME + 1).to_string(),
        ])
        .write_stdin(big)
        .assert()
        .code(2);
}

#[test]
fn listen_keeps_its_sign_in_fresh_and_stops_on_kick_or_ctrl_c() {
    let Some(w) = World::start() else { return };
    let (alice, bob) = (w.alice.path(), w.bob.path());
    let room = w.new_room(&["--name", "long", "--join", "everyone"]);

    // Bob's tokens last 8 s: the listen renews (refresh + reauth) about every 4 s.
    w.accounts.set_lifetime(8);
    w.run(bob)
        .args(["login", "--force", "--slt-stdin"])
        .write_stdin(w.accounts.slt(&BOB))
        .assert()
        .success();
    let before = read_session(bob)["refresh_token"].clone();
    let refreshes = w.accounts.log().refreshes.len();
    let listener = w.listen(bob, &[&room, "--json"]);
    listener.event("joined");
    // One refresh before joining (the token was due), then the renewals while listening.
    let deadline = Instant::now() + Duration::from_secs(20);
    while w.accounts.log().refreshes.len() < refreshes + 3 {
        assert!(
            Instant::now() < deadline,
            "the listen did not keep refreshing its sign-in; stderr:\n{}",
            listener.err.lock().unwrap()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    w.accounts.set_lifetime(1800);
    let log = w.accounts.log();
    assert!(
        log.refreshes.last().unwrap().1.is_some(),
        "refreshed with an Idempotency-Key"
    );
    // The rotated tokens were saved, and the session goes on (the server took the reauth).
    std::thread::sleep(Duration::from_millis(500));
    assert_ne!(read_session(bob)["refresh_token"], before);
    w.run(alice)
        .args(["send", &room, "after renewal"])
        .assert()
        .success();
    let frame = listener.event("frame");
    assert_eq!(frame["payload_text"], "after renewal");
    assert!(
        !listener.err.lock().unwrap().contains("Couldn't renew"),
        "{}",
        listener.err.lock().unwrap()
    );

    // Ctrl-C: leaves cleanly, exit 0.
    listener.interrupt();
    let (code, stderr) = listener.exit();
    assert_eq!(code, 0, "{stderr}");

    // Losing access kicks the listener: exit 1 with the reason.
    let listener = w.listen(bob, &[&room]);
    listener.stderr_line("Listening to room");
    w.json(alice, &["rooms", "set", &room, "--join", "owner"]);
    let (code, stderr) = listener.exit();
    assert_eq!(code, 1, "{stderr}");
    assert!(stderr.contains("access_removed"), "{stderr}");
    // And he can't come back in: the room is reported as not found.
    w.run(bob)
        .args(["listen", &room])
        .assert()
        .code(1)
        .stderr(predicate::str::contains("not_found").or(predicate::str::contains("not found")));
}

/// A `send` reading lines from a pipe, as in `tail -f app.log | silicon-stream send …`.
struct StreamingSend {
    child: Child,
}

impl StreamingSend {
    fn start(w: &World, home: &Path, args: &[&str]) -> Self {
        let child = Command::new(assert_cmd::cargo::cargo_bin("silicon-stream"))
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("SILICON_HOME", home)
            .env("SILICON_STREAM_BACKEND_URL", &w.server.api)
            .env("SILICON_ACCOUNTS_BACKEND_URL", &w.accounts.url)
            .env("STREAM_CA_CERT", &w.server.cert)
            .args(["--json", "send"])
            .args(args)
            .args(["--stdin", "--lines"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        Self { child }
    }

    fn line(&mut self, text: &str) {
        let stdin = self.child.stdin.as_mut().unwrap();
        stdin.write_all(format!("{text}\n").as_bytes()).unwrap();
        stdin.flush().unwrap();
    }

    /// Ends stdin; returns the exit code, stdout and stderr.
    fn finish(mut self) -> (i32, String, String) {
        drop(self.child.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(20);
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "send did not exit");
            std::thread::sleep(Duration::from_millis(50));
        };
        let (mut out, mut err) = (String::new(), String::new());
        self.child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .unwrap();
        self.child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut err)
            .unwrap();
        (status.code().unwrap_or(-1), out, err)
    }
}

impl Drop for StreamingSend {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

#[test]
fn a_streaming_send_keeps_its_sign_in_fresh() {
    let Some(w) = World::start() else { return };
    let (alice, bob) = (w.alice.path(), w.bob.path());
    let room = w.new_room(&["--name", "logs", "--join", "everyone"]);
    let listener = w.listen(bob, &[&room, "--json"]);
    listener.event("joined");
    // Alice's tokens last 8 s (Bob keeps his 30-minute one).
    w.accounts.set_lifetime(8);
    w.run(alice)
        .args(["login", "--force", "--slt-stdin"])
        .write_stdin(w.accounts.slt(&ALICE))
        .assert()
        .success();

    // Over QUIC: the session renews its sign-in (refresh + reauth) about every 4 s, so it
    // outlives every token it had.
    let started = Instant::now();
    let mut send = StreamingSend::start(&w, alice, &[&room, "--track", "logs"]);
    send.line("line 0");
    assert_eq!(listener.event("frame")["payload_text"], "line 0");
    // Sending: the refreshes from here on are renewals.
    let refreshes = w.accounts.log().refreshes.len();
    while w.accounts.log().refreshes.len() < refreshes + 2
        || started.elapsed() < Duration::from_secs(9)
    {
        assert!(
            started.elapsed() < Duration::from_secs(25),
            "the send did not keep renewing its sign-in"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    send.line("line 1");
    let frame = listener.event("frame");
    assert_eq!(
        (frame["payload_text"].as_str(), frame["via"].as_str()),
        (Some("line 1"), Some("quic"))
    );
    let (code, out, err) = send.finish();
    assert_eq!(code, 0, "{out}{err}");
    assert_eq!(json_of(out.as_bytes())["frames"], 2);
    assert!(!err.contains("Couldn't renew"), "{err}");

    // Over HTTP: a request after the token expired goes with a fresh one. (The server takes
    // a token for 30 s past its expiry, so checking for a 401 would take that much longer.)
    let mut send = StreamingSend::start(&w, alice, &[&room, "--track", "news", "--via", "http"]);
    send.line("first");
    assert_eq!(listener.event("frame")["payload_text"], "first");
    let refreshes = w.accounts.log().refreshes.len();
    std::thread::sleep(Duration::from_secs(9));
    send.line("second");
    let frame = listener.event("frame");
    assert_eq!(
        (frame["payload_text"].as_str(), frame["via"].as_str()),
        (Some("second"), Some("http"))
    );
    assert!(
        w.accounts.log().refreshes.len() > refreshes,
        "the request after the token expired went with a fresh token"
    );
    let (code, out, err) = send.finish();
    assert_eq!(code, 0, "{out}{err}");
    assert_eq!(json_of(out.as_bytes())["frames"], 2);
    w.accounts.set_lifetime(1800);
}
