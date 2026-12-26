//! The CLI binary against a fake Silicon Accounts: discovery commands, usage errors, sign-in,
//! the session file, keyed refresh with recovery, sign-out. No Stream server is needed
//! (the API URL points at a closed port), see tests/e2e.rs for that.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::io::Write as _;

use common::{ALICE, BOB, FakeAccounts, STK, cli, json_of, read_session, session_file};
use predicates::prelude::*;

/// Nothing listens here (a port that was free a moment ago).
fn closed_api() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

#[test]
fn help_explains_usage_and_exits_0() {
    let home = tempfile::tempdir().unwrap();
    cli(home.path(), &closed_api(), "http://127.0.0.1:9")
        .arg("--help")
        .assert()
        .success()
        .stdout(predicate::str::contains("Usage: silicon-stream"))
        .stdout(predicate::str::contains("login status"))
        .stdout(predicate::str::contains("only:si:alice,c:bob"))
        .stdout(predicate::str::contains("EXIT CODES"));
    // No arguments: the help too.
    cli(home.path(), &closed_api(), "http://127.0.0.1:9")
        .assert()
        .success()
        .stdout(predicate::str::contains("Usage: silicon-stream"));
    for sub in ["login", "rooms", "send", "listen"] {
        cli(home.path(), &closed_api(), "http://127.0.0.1:9")
            .args([sub, "--help"])
            .assert()
            .success()
            .stdout(
                predicate::str::contains("Examples:").or(predicate::str::contains("Commands:")),
            );
    }
}

#[test]
fn accounts_json_names_the_app_offline() {
    let home = tempfile::tempdir().unwrap();
    let out = cli(home.path(), "http://127.0.0.1:8780/", "http://127.0.0.1:9")
        .args(["accounts", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(v["app_id"], "silicon-stream");
    assert_eq!(v["api_url"], "http://127.0.0.1:8780");
    assert_eq!(v["accounts_url"], "http://127.0.0.1:9");
    assert_eq!(v["signed_in"], serde_json::Value::Null);
    assert_eq!(v["public_client"], true);
    // Nothing was written.
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);

    // Without any home at all (a clean sandbox), with the production defaults.
    let mut bare = assert_cmd::Command::cargo_bin("silicon-stream").unwrap();
    let out = bare
        .env_clear()
        .args(["accounts", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(v["app_id"], "silicon-stream");
    assert_eq!(v["api_url"], "https://backend.stream.teamofsilicons.com");
    assert_eq!(
        v["accounts_url"],
        "https://backend.accounts.teamofsilicons.com"
    );
}

#[test]
fn login_status_signed_out() {
    let home = tempfile::tempdir().unwrap();
    let out = cli(home.path(), &closed_api(), "http://127.0.0.1:9")
        .args(["login", "status", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(json_of(&out)["authenticated"], false);
    // Readable: exit 3 with a hint.
    cli(home.path(), &closed_api(), "http://127.0.0.1:9")
        .args(["login", "status"])
        .assert()
        .code(3)
        .stderr(predicate::str::contains("not signed in"))
        .stderr(predicate::str::contains(
            "hint: Carbons: silicon-stream login",
        ));
    // No home at all.
    let mut bare = assert_cmd::Command::cargo_bin("silicon-stream").unwrap();
    let out = bare
        .env_clear()
        .args(["login", "status", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(json_of(&out)["authenticated"], false);
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn signed_out_commands_exit_3_with_a_hint() {
    let home = tempfile::tempdir().unwrap();
    for args in [
        vec!["whoami"],
        vec!["rooms", "ls"],
        vec!["rooms", "new", "--name", "x"],
        vec!["send", "0192f2c4-0000-7000-8000-000000000001", "hi"],
        vec!["listen", "0192f2c4-0000-7000-8000-000000000001"],
    ] {
        cli(home.path(), &closed_api(), "http://127.0.0.1:9")
            .args(&args)
            .assert()
            .code(3)
            .stderr(predicate::str::contains("hint:"));
    }
    let out = cli(home.path(), &closed_api(), "http://127.0.0.1:9")
        .args(["--json", "rooms", "ls"])
        .assert()
        .code(3)
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(v["error"]["code"], "signed_out");
    assert_eq!(v["error"]["exit_code"], 3);
}

#[test]
fn usage_errors_exit_2() {
    let home = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        cli(home.path(), &closed_api(), "http://127.0.0.1:9")
            .args(args)
            .assert()
            .code(2)
    };
    run(&["frobnicate"]);
    run(&["rooms"]);
    run(&["send"]);
    run(&["send", "room", "hi", "--stdin"]);
    run(&["send", "room", "--file", "a", "--stdin"]);
    run(&["send", "room", "hi", "--lines"]);
    run(&["send", "room", "--mode", "fast", "hi"]);
    run(&["send", "room", "--via", "carrier-pigeon", "hi"]);
    run(&["listen", "room", "--count", "0"]);
    run(&["login", "--slt", "slt_x", "--silicon", "si:x"]);
    run(&["login", "--stk-stdin"]).stderr(predicate::str::contains("without the Silicon"));
    run(&["login", "--silicon", "c:bob", "--stk", STK])
        .stderr(predicate::str::contains("not a Silicon's id"));
    run(&["login", "--slt", "sar_refresh"]).stderr(predicate::str::contains("refresh token"));
    run(&["login", "--silicon", "si:alice", "--stk", "nope"])
        .stderr(predicate::str::contains("not an STK"));
    // JSON errors on stdout.
    let out = run(&["--json", "send"]).get_output().stdout.clone();
    let v = json_of(&out);
    assert_eq!(v["error"]["code"], "usage");
    assert_eq!(v["error"]["exit_code"], 2);
}

#[test]
fn rules_are_checked_before_anything_is_sent() {
    let home = tempfile::tempdir().unwrap();
    for (rule, says) in [
        ("only:", "lists no accounts"),
        ("nobody", "unknown rule"),
        ("only:@bob", "bob"),
        ("everyone:si:x", "takes no accounts"),
        ("si:alice", "did you mean `only:si:alice`"),
        ("only:si:a,,c:b", "empty"),
    ] {
        cli(home.path(), &closed_api(), "http://127.0.0.1:9")
            .args(["rooms", "new", "--join", rule])
            .assert()
            .code(2)
            .stderr(predicate::str::contains(says));
        cli(home.path(), &closed_api(), "http://127.0.0.1:9")
            .args(["rooms", "set", "demo", "--send", rule])
            .assert()
            .code(2);
    }
}

#[test]
fn plain_http_is_only_for_this_machine() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    // Refused before the short-lived token is spent (it works only once).
    let slt = accounts.slt(&ALICE);
    cli(home.path(), "http://stream.example.com", &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(slt.clone())
        .assert()
        .code(2)
        .stderr(predicate::str::contains("plain http"));
    assert!(!session_file(home.path()).exists());
    cli(home.path(), &closed_api(), &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(slt)
        .assert()
        .success();
    // A sign-in file that names such a service is not used either.
    let mut saved = read_session(home.path());
    saved["api_url"] = "http://stream.example.com".into();
    std::fs::write(session_file(home.path()), saved.to_string()).unwrap();
    cli(home.path(), "http://stream.example.com", &accounts.url)
        .args(["whoami"])
        .assert()
        .code(2)
        .stderr(predicate::str::contains("plain http"));
    let home = tempfile::tempdir().unwrap();
    cli(home.path(), &closed_api(), "http://accounts.example.com")
        .args(["login", "--slt", "slt_abcdefgh"])
        .assert()
        .code(2)
        .stderr(predicate::str::contains("plain http"));
}

/// Tokens that can't be kept are ended, not left open at Silicon Accounts.
#[test]
fn a_sign_in_that_cannot_be_saved_is_ended() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    // A directory where the session file goes: reading it and replacing it both fail.
    std::fs::create_dir_all(session_file(home.path())).unwrap();
    cli(home.path(), &closed_api(), &accounts.url)
        .args(["login", "--force", "--slt-stdin"])
        .write_stdin(accounts.slt(&ALICE))
        .assert()
        .code(2)
        .stderr(predicate::str::contains("Can't save the sign-in"));
    let revoked = accounts.log().revoked;
    assert_eq!(revoked.len(), 1, "{revoked:?}");
    assert!(revoked[0].starts_with("sar_"), "{revoked:?}");
}

#[test]
fn silicon_signs_in_with_a_short_lived_token_and_the_file_is_private() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    let slt = accounts.slt(&ALICE);
    let out = cli(home.path(), &api, &accounts.url)
        .args(["--json", "login", "--slt-stdin"])
        .write_stdin(format!("{slt}\n"))
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(v["authenticated"], true);
    assert_eq!(v["id"], "si:alice");
    assert_eq!(v["uuid"], ALICE.uuid);
    assert_eq!(v["kind"], "silicon");
    assert_eq!(v["method"], "slt");
    assert!(v.get("access_token").is_none(), "tokens never printed: {v}");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let file = session_file(home.path());
        let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "session.json must be 0600");
        let dir_mode = std::fs::metadata(file.parent().unwrap())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700, "the .stream directory must be 0700");
    }
    let saved = read_session(home.path());
    assert_eq!(saved["account"]["id"], "si:alice");
    assert_eq!(saved["accounts_url"], accounts.url);
    assert_eq!(saved["api_url"], api);
    assert!(saved["refresh_token"].as_str().unwrap().starts_with("sar_"));

    // Status, offline: from the file only.
    let out = cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json", "--offline"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(v["authenticated"], true);
    assert_eq!(v["id"], "si:alice");
    assert_eq!(v["display_name"], "si:alice (test)");
    assert!(v["expires_at"].as_str().unwrap().ends_with('Z'));
    // Online, with the service down: still the stored sign-in, with a warning, exit 0.
    let out = cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(
        (v["authenticated"].clone(), v["verified"].clone()),
        (true.into(), false.into())
    );
    assert!(v["warning"].as_str().is_some());
    // accounts --json shows who is signed in.
    let out = cli(home.path(), &api, &accounts.url)
        .args(["accounts", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(v["signed_in"]["id"], "si:alice");
    assert_eq!(v["api_url"], api);

    // A used token can't be spent twice.
    let home2 = tempfile::tempdir().unwrap();
    cli(home2.path(), &api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(slt)
        .assert()
        .code(3)
        .stderr(predicate::str::contains("Short-lived tokens work once"));
}

#[test]
fn silicon_signs_in_with_its_stk_and_the_helper_sign_in_is_ended() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    // Through stdin.
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--silicon", "si:alice", "--stk-stdin"])
        .write_stdin(STK)
        .assert()
        .success()
        .stdout(predicate::str::contains(
            "Signed in to Silicon Stream as si:alice",
        ));
    assert_eq!(read_session(home.path())["method"], "silicon");
    let log = accounts.log();
    assert_eq!(log.silicon_logins, 1);
    assert!(
        log.revoked.contains(&"sar_first_party_alice".to_owned()),
        "{log:?}"
    );
    // Already signed in as this Silicon: fine, nothing happens.
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--silicon", "si:alice", "--stk-stdin"])
        .write_stdin(STK)
        .assert()
        .success()
        .stdout(predicate::str::contains("Already signed in"));
    assert_eq!(accounts.log().silicon_logins, 1);
    // Another way while signed in: refused without --force.
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&BOB))
        .assert()
        .code(1)
        .stderr(predicate::str::contains("already signed in"));
    // From the environment, with --force: the old sign-in is ended.
    let old_refresh = read_session(home.path())["refresh_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut cmd = cli(home.path(), &api, &accounts.url);
    let out = cmd
        .env("ACCOUNTS_SILICON", "si:alice")
        .env("ACCOUNTS_STK", STK)
        .args(["--json", "login", "--force"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(v["replaced"]["revoked"], true);
    assert!(accounts.log().revoked.contains(&old_refresh));
    // --stk on the command line works, with a warning.
    let home = tempfile::tempdir().unwrap();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--silicon", "si:alice", "--stk", STK])
        .assert()
        .success()
        .stderr(predicate::str::contains("prefer --stk-stdin"));
    // A wrong STK.
    let home = tempfile::tempdir().unwrap();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--silicon", "si:alice", "--stk-stdin"])
        .write_stdin("stk-ffffffffffff")
        .assert()
        .code(1)
        .stderr(predicate::str::contains("Wrong si:id or STK"));
    assert!(!session_file(home.path()).exists());
}

#[test]
fn carbon_signs_in_with_the_device_flow() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let out = cli(home.path(), &closed_api(), &accounts.url)
        .args(["--json", "login"])
        .assert()
        .success()
        .get_output()
        .clone();
    // The code and link come as a JSON event line on stderr; the result on stdout.
    let stderr = String::from_utf8_lossy(&out.stderr);
    let event: serde_json::Value = serde_json::from_str(stderr.lines().next().unwrap()).unwrap();
    assert_eq!(event["event"], "device_code");
    assert_eq!(event["user_code"], "WDJB-MJHT");
    assert!(
        event["verification_uri_complete"]
            .as_str()
            .unwrap()
            .contains("WDJB-MJHT")
    );
    let v = json_of(&out.stdout);
    assert_eq!(
        (v["id"].as_str(), v["method"].as_str()),
        (Some("c:bob"), Some("device"))
    );
    assert!(accounts.log().device_polls >= 2);
    // Readable: the code and link on stderr.
    let home = tempfile::tempdir().unwrap();
    cli(home.path(), &closed_api(), &accounts.url)
        .arg("login")
        .assert()
        .success()
        .stderr(predicate::str::contains("confirm the code WDJB-MJHT"))
        .stdout(predicate::str::contains(
            "Signed in to Silicon Stream as c:bob",
        ));
}

/// Makes the stored access token due for a refresh.
fn expire_soon(home: &std::path::Path) {
    let mut s = read_session(home);
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    s["expires_at"] = (now + 30).into();
    std::fs::write(session_file(home), serde_json::to_vec(&s).unwrap()).unwrap();
}

#[test]
fn refresh_saves_a_key_first_and_recovers_a_lost_reply() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&ALICE))
        .assert()
        .success();
    let first = read_session(home.path());

    // Due: any command refreshes first (status here; the service itself is down).
    expire_soon(home.path());
    cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success();
    let log = accounts.log();
    assert_eq!(log.refreshes.len(), 1);
    let (presented, key) = &log.refreshes[0];
    assert_eq!(presented, first["refresh_token"].as_str().unwrap());
    let key = key.clone().expect("the refresh carries an Idempotency-Key");
    assert!(uuid::Uuid::try_parse(&key).is_ok());
    let second = read_session(home.path());
    assert_ne!(second["refresh_token"], first["refresh_token"]);
    assert_ne!(second["access_token"], first["access_token"]);
    assert!(
        second.get("refresh_key").is_none(),
        "the key is cleared with the new tokens"
    );

    // Not due: no refresh.
    cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success();
    assert_eq!(accounts.log().refreshes.len(), 1);

    // The reply is lost after Accounts committed the rotation: the same key is retried and
    // the committed reply recovered, so the sign-in survives.
    expire_soon(home.path());
    accounts.lose_next_refresh_reply();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success();
    let log = accounts.log();
    assert_eq!(log.refreshes.len(), 3, "{log:?}");
    assert_eq!(
        log.refreshes[1], log.refreshes[2],
        "retried with the same token and key"
    );
    assert_ne!(
        log.refreshes[1].1, log.refreshes[0].1,
        "a new rotation gets a new key"
    );
    let third = read_session(home.path());
    assert_ne!(third["refresh_token"], second["refresh_token"]);
    assert!(third.get("refresh_key").is_none());
    // And the recovered refresh token works.
    expire_soon(home.path());
    cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success();
    assert_eq!(accounts.log().refreshes.len(), 4);
    assert_ne!(
        read_session(home.path())["refresh_token"],
        third["refresh_token"]
    );
}

#[test]
fn concurrent_commands_refresh_once() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&ALICE))
        .assert()
        .success();
    expire_soon(home.path());
    let children: Vec<_> = (0..4)
        .map(|_| {
            std::process::Command::new(assert_cmd::cargo::cargo_bin("silicon-stream"))
                .env_clear()
                .env("SILICON_HOME", home.path())
                .env("SILICON_STREAM_BACKEND_URL", &api)
                .env("SILICON_ACCOUNTS_BACKEND_URL", &accounts.url)
                .args(["login", "status", "--json"])
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success());
        assert_eq!(json_of(&out.stdout)["authenticated"], true);
    }
    // One rotation; the others adopted it (a second one would have been reuse).
    assert_eq!(accounts.log().refreshes.len(), 1, "{:?}", accounts.log());
    assert!(session_file(home.path()).exists());
}

#[test]
fn an_ended_sign_in_is_removed_and_exits_3() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&ALICE))
        .assert()
        .success();
    accounts.revoke_all();
    expire_soon(home.path());
    cli(home.path(), &api, &accounts.url)
        .args(["rooms", "ls"])
        .assert()
        .code(3)
        .stderr(predicate::str::contains("ended"))
        .stderr(predicate::str::contains("hint:"));
    assert!(!session_file(home.path()).exists());
    let out = cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    assert_eq!(json_of(&out)["authenticated"], false);
}

#[test]
fn sign_ins_never_travel_to_another_service() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&ALICE))
        .assert()
        .success();
    let other = closed_api();
    cli(home.path(), &other, &accounts.url)
        .args(["rooms", "ls"])
        .assert()
        .code(3)
        .stderr(predicate::str::contains("never sent to another service"));
    let out = cli(home.path(), &other, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(
        (v["authenticated"].clone(), v["reason"].clone()),
        (false.into(), "other_service".into())
    );
}

#[test]
fn logout_ends_the_sign_in_and_deletes_the_file() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&ALICE))
        .assert()
        .success();
    let refresh = read_session(home.path())["refresh_token"]
        .as_str()
        .unwrap()
        .to_owned();
    let out = cli(home.path(), &api, &accounts.url)
        .args(["--json", "logout"])
        .assert()
        .success()
        .get_output()
        .stdout
        .clone();
    let v = json_of(&out);
    assert_eq!(
        (v["signed_out"].clone(), v["revoked"].clone()),
        (true.into(), true.into())
    );
    assert!(accounts.log().revoked.contains(&refresh));
    assert!(!session_file(home.path()).exists());
    cli(home.path(), &api, &accounts.url)
        .arg("logout")
        .assert()
        .success()
        .stdout(predicate::str::contains("weren't signed in"));
    // An unreadable file is deleted too.
    std::fs::create_dir_all(home.path().join(".stream")).unwrap();
    let mut f = std::fs::File::create(session_file(home.path())).unwrap();
    f.write_all(b"{oops").unwrap();
    cli(home.path(), &api, &accounts.url)
        .args(["login", "status", "--json"])
        .assert()
        .success()
        .stdout(predicate::str::contains("session_unreadable"));
    cli(home.path(), &api, &accounts.url)
        .arg("logout")
        .assert()
        .success();
    assert!(!session_file(home.path()).exists());
}

/// Runs the CLI with stdout or stderr a pipe nobody reads (`… | head -1` after `head` exited),
/// the other one discarded; returns the exit code.
fn exit_code_with_closed(stream: &str, home: &std::path::Path, args: &[&str]) -> i32 {
    use std::process::{Command, Stdio};
    let (reader, writer) = std::io::pipe().unwrap();
    drop(reader);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_silicon-stream"));
    cmd.env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("SILICON_STREAM_BACKEND_URL", closed_api())
        .env("SILICON_ACCOUNTS_BACKEND_URL", "http://127.0.0.1:9")
        .env("SILICON_HOME", home)
        .args(args)
        .stdin(Stdio::null());
    match stream {
        "stdout" => cmd.stdout(writer).stderr(Stdio::null()),
        _ => cmd.stderr(writer).stdout(Stdio::null()),
    };
    let status = cmd.status().unwrap();
    status
        .code()
        .unwrap_or_else(|| panic!("{args:?} with a closed {stream} died: {status}"))
}

#[test]
fn a_closed_stdout_or_stderr_changes_nothing() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    // Errors, notices and warnings go to stderr: a closed one is not a panic (exit 101), and
    // the exit code stays the command's own.
    assert_eq!(exit_code_with_closed("stderr", home, &["whoami"]), 3);
    assert_eq!(exit_code_with_closed("stderr", home, &["rooms", "nope"]), 2);
    assert_eq!(
        exit_code_with_closed("stderr", home, &["send", "demo", "hi", "--track", "a b"]),
        2
    );
    // A warning (--stk), a notice (signing in…), then the error (nothing at Accounts).
    assert_eq!(
        exit_code_with_closed(
            "stderr",
            home,
            &["login", "--silicon", "si:x", "--stk", "stk-00000000"]
        ),
        1
    );
    // Help, written by clap.
    assert_eq!(exit_code_with_closed("stdout", home, &["--help"]), 0);
    assert_eq!(
        exit_code_with_closed("stdout", home, &["rooms", "set", "--help"]),
        0
    );
    // Results (and --json errors) go to stdout.
    assert_eq!(
        exit_code_with_closed("stdout", home, &["--json", "whoami"]),
        3
    );
    assert_eq!(exit_code_with_closed("stdout", home, &["accounts"]), 0);
    assert_eq!(
        exit_code_with_closed("stdout", home, &["--json", "login", "status"]),
        0
    );
}

/// The CLI with no address in its environment.
fn bare(home: &std::path::Path) -> assert_cmd::Command {
    let mut cmd = cli(home, "", "");
    cmd.env_remove("SILICON_STREAM_BACKEND_URL")
        .env_remove("SILICON_ACCOUNTS_BACKEND_URL");
    cmd
}

fn success_json(cmd: &mut assert_cmd::Command, args: &[&str]) -> serde_json::Value {
    json_of(&cmd.args(args).assert().success().get_output().stdout)
}

#[test]
fn saved_addresses_come_after_flags_and_the_environment() {
    let accounts = FakeAccounts::start();
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    for (name, url) in [
        ("stream-backend-url", &api),
        ("accounts-backend-url", &accounts.url),
    ] {
        bare(home.path())
            .args(["config", "set", name, &format!("{url}/")])
            .assert()
            .success();
    }
    // Later commands use them, also to sign in.
    bare(home.path())
        .args(["login", "--slt-stdin"])
        .write_stdin(accounts.slt(&ALICE))
        .assert()
        .success();
    let v = success_json(&mut bare(home.path()), &["accounts", "--json"]);
    assert_eq!(v["signed_in"]["id"], "si:alice");
    assert_eq!(
        (&v["api_url"], &v["accounts_url"]),
        (&api.clone().into(), &accounts.url.clone().into())
    );
    // The environment wins over the saved setting, and a flag over both.
    let show = |cmd: &mut assert_cmd::Command, args: &[&str]| {
        success_json(cmd, args)["accounts-backend-url"].clone()
    };
    let v = show(&mut bare(home.path()), &["config", "show", "--json"]);
    assert_eq!(
        (v["value"].as_str(), v["source"].as_str()),
        (Some(accounts.url.as_str()), Some("saved setting"))
    );
    let mut from_env = cli(home.path(), "", "https://env.example");
    let v = show(&mut from_env, &["config", "show", "--json"]);
    assert_eq!(v["value"], "https://env.example");
    let mut from_flag = cli(home.path(), "", "https://env.example");
    let v = show(
        &mut from_flag,
        &[
            "config",
            "show",
            "--json",
            "--accounts-backend-url",
            "https://flag.example",
        ],
    );
    assert_eq!(v["value"], "https://flag.example");
    // Forgotten: the default again, and the sign-in made elsewhere is not used there.
    bare(home.path())
        .args(["config", "unset", "accounts-backend-url"])
        .assert()
        .success()
        .stderr(predicate::str::contains("login --force"));
    let v = show(&mut bare(home.path()), &["config", "show", "--json"]);
    assert_eq!(
        (v["value"].as_str(), v["source"].as_str()),
        (
            Some("https://backend.accounts.teamofsilicons.com"),
            Some("default")
        )
    );
    // Only https, or this machine; and a broken file is an error, never the default.
    bare(home.path())
        .args([
            "config",
            "set",
            "accounts-backend-url",
            "http://accounts.example",
        ])
        .assert()
        .code(2);
    std::fs::write(home.path().join(".stream/config.json"), "{").unwrap();
    bare(home.path())
        .arg("whoami")
        .assert()
        .code(1)
        .stderr(predicate::str::contains("config.json"));
}

#[test]
fn a_sign_in_from_another_accounts_is_asked_for_again_and_never_sent() {
    let old = FakeAccounts::start();
    let new = FakeAccounts::start();
    // Both fakes count their tokens from 1: skip one, or the two sign-ins get the same names.
    new.slt(&ALICE);
    let home = tempfile::tempdir().unwrap();
    let api = closed_api();
    cli(home.path(), &api, &old.url)
        .args(["login", "--slt-stdin"])
        .write_stdin(old.slt(&ALICE))
        .assert()
        .success();
    // Due for a refresh, which must not go to the other Accounts.
    expire_soon(home.path());
    cli(home.path(), &api, &new.url)
        .arg("whoami")
        .assert()
        .code(3)
        .stderr(predicate::str::contains("login --force"));
    cli(home.path(), &api, &new.url)
        .args(["login", "--force", "--slt-stdin"])
        .write_stdin(new.slt(&BOB))
        .assert()
        .success();
    let saved = read_session(home.path());
    assert_eq!(saved["accounts_url"], new.url);
    // The old sign-in ended where it was made.
    assert!(new.log().refreshes.is_empty() && new.log().revoked.is_empty());
    assert_eq!(old.log().revoked.len(), 1);
}
