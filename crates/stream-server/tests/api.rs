//! The HTTP API against the real server and a fake Silicon Accounts.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use common::*;
use reqwest::Method;
use serde_json::{Value, json};
use silicon_stream_proto::{ClientMsg, Meta, Room, RoomList, RoomLive, ServerMsg, Token};
use uuid::Uuid;

fn code(v: &Value) -> &str {
    v["error"]["code"].as_str().unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthz_meta_and_me() {
    let t = TestServer::start().await;
    let (status, body) = t.api(Method::GET, "/healthz", None, None).await;
    assert_eq!((status, body), (StatusCode::OK, Value::String("ok".into())));

    let (status, body) = t.api(Method::GET, "/v1/meta", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let meta: Meta = serde_json::from_value(body).unwrap();
    assert_eq!(meta.app_id, "silicon-stream");
    assert_eq!(meta.quic.port, t.quic.port());
    assert_eq!(meta.quic.host, "localhost");
    assert_eq!(meta.quic.alpn, "silicon-stream/1");
    assert_eq!(meta.ws_path, "/v1/rooms/{room}/ws");
    assert_eq!(meta.accounts_url, t.accounts.url);
    assert_eq!(meta.limits.max_frame_bytes, 1024 * 1024);

    let (status, body) = t.get("/v1/me", &ALICE).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({"uuid": ALICE.uuid, "id": "si:alice", "kind": "silicon"})
    );

    let (status, body) = t.get("/v2/nothing", &ALICE).await;
    assert_eq!((status, code(&body)), (StatusCode::NOT_FOUND, "not_found"));
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_tokens_are_401() {
    let t = TestServer::start().await;
    let address = t.accounts.url.clone();
    let cases = [
        ("no token", None),
        ("garbage", Some("not-a-jwt".to_owned())),
        (
            "expired",
            Some(t.accounts.mint(&BOB, "silicon-stream", -120, ISSUER, "k1")),
        ),
        (
            "wrong audience",
            Some(t.accounts.mint(&BOB, "calc", 600, ISSUER, "k1")),
        ),
        (
            "wrong issuer",
            Some(
                t.accounts
                    .mint(&BOB, "silicon-stream", 600, "https://evil.example", "k1"),
            ),
        ),
        (
            // The issuer is a name Accounts publishes, never the address it is called at.
            "the service address as issuer",
            Some(t.accounts.mint(&BOB, "silicon-stream", 600, &address, "k1")),
        ),
        ("unknown key", Some(t.accounts.foreign_token(&BOB))),
    ];
    for (what, token) in cases {
        let (status, body) = t.api(Method::GET, "/v1/me", token.as_deref(), None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{what}: {body}");
        assert_eq!(code(&body), "unauthorized", "{what}");
        assert!(
            body["error"]["message"]
                .as_str()
                .is_some_and(|m| !m.is_empty())
        );
    }
    // Basic auth is not a bearer token.
    let resp = reqwest::Client::new()
        .get(format!("{}/v1/rooms", t.base))
        .header("authorization", "Basic YTpi")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 401);
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rooms_crud_rules_and_privacy() {
    let t = TestServer::start().await;

    // Defaults: unnamed, owner only, everyone may send.
    let private = t.create_room(&ALICE, json!({})).await;
    assert_eq!(private.name, "");
    assert_eq!(private.owner.id, "si:alice");
    assert_eq!(
        serde_json::to_value(&private.join).unwrap(),
        json!({"mode": "only", "accounts": []})
    );
    assert_eq!(
        serde_json::to_value(&private.send).unwrap(),
        json!({"mode": "everyone"})
    );
    assert_eq!(
        private.live,
        RoomLive::Counts {
            members: 0,
            tracks: 0
        }
    );
    assert_eq!(private.id.get_version_num(), 7);

    // Ids resolve to uuids (deduplicated); output shows the current ids.
    let demo = t
        .create_room(
            &ALICE,
            json!({"name": "demo", "join": {"mode": "only", "accounts": ["C:Bob", BOB.uuid.to_string()]},
                   "send": {"mode": "except", "accounts": ["si:mallory"]}}),
        )
        .await;
    assert_eq!(
        serde_json::to_value(&demo.join).unwrap(),
        json!({"mode": "only", "accounts": [{"uuid": BOB.uuid, "id": "c:bob", "kind": "carbon"}]})
    );
    assert_eq!(demo.send.accounts()[0].id, "si:mallory");

    let (status, body) = t.get("/v1/rooms", &ALICE).await;
    assert_eq!(status, StatusCode::OK);
    let list: RoomList = serde_json::from_value(body).unwrap();
    assert_eq!(
        list.rooms.iter().map(|r| r.id).collect::<Vec<_>>(),
        [private.id, demo.id]
    );
    let (_, body) = t.get("/v1/rooms", &BOB).await;
    assert_eq!(body, json!({"rooms": []}));

    // A room you may not join is exactly like one that does not exist.
    let (status, hidden) = t.get(&format!("/v1/rooms/{}", private.id), &BOB).await;
    let (status2, missing) = t.get(&format!("/v1/rooms/{}", Uuid::now_v7()), &BOB).await;
    let (status3, _) = t.get("/v1/rooms/not-a-uuid", &BOB).await;
    assert_eq!(
        (status, status2, status3),
        (
            StatusCode::NOT_FOUND,
            StatusCode::NOT_FOUND,
            StatusCode::NOT_FOUND
        )
    );
    assert_eq!(hidden, missing);
    assert_eq!(code(&hidden), "not_found");

    let (status, body) = t.get(&format!("/v1/rooms/{}", demo.id), &BOB).await;
    assert_eq!(status, StatusCode::OK);
    let full: Room = serde_json::from_value(body).unwrap();
    assert_eq!(
        full.live,
        RoomLive::Full {
            members: vec![],
            tracks: vec![]
        }
    );

    // Only the owner changes a room; others who may join get 403, the rest 404.
    let path = format!("/v1/rooms/{}", demo.id);
    let (status, body) = t.patch(&path, &BOB, json!({"name": "mine"})).await;
    assert_eq!((status, code(&body)), (StatusCode::FORBIDDEN, "forbidden"));
    let (status, _) = t.patch(&path, &CAROL, json!({"name": "mine"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    tokio::time::sleep(Duration::from_millis(5)).await;
    let (status, body) = t.patch(&path, &ALICE, json!({"name": ""})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let renamed: Room = serde_json::from_value(body).unwrap();
    assert_eq!(renamed.name, "");
    assert!(renamed.updated_at > demo.updated_at);
    assert_eq!(renamed.created_at, demo.created_at);
    assert_eq!(renamed.join, demo.join, "absent fields stay");

    // Validation and resolution errors.
    let bad = [
        (
            json!({"join": {"mode": "only", "accounts": ["si:nobody", "c:ghost"]}}),
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown_account",
        ),
        (
            json!({"join": {"mode": "only", "accounts": [Uuid::from_u128(42).to_string()]}}),
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown_account",
        ),
        (
            json!({"join": {"mode": "nobody"}}),
            StatusCode::BAD_REQUEST,
            "invalid_rule",
        ),
        (
            json!({"send": {"mode": "only", "accounts": ["@alice"]}}),
            StatusCode::BAD_REQUEST,
            "invalid_account",
        ),
        (
            json!({"name": "x".repeat(101)}),
            StatusCode::BAD_REQUEST,
            "invalid_room_name",
        ),
        (
            json!({"name": "two\nlines"}),
            StatusCode::BAD_REQUEST,
            "invalid_room_name",
        ),
        (
            json!({"name": 5}),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
    ];
    for (body, status, expected) in bad {
        let (got, answer) = t.patch(&path, &ALICE, body.clone()).await;
        assert_eq!(
            (got, code(&answer)),
            (status, expected),
            "{body} -> {answer}"
        );
    }
    let (_, answer) = t
        .patch(
            &path,
            &ALICE,
            json!({"join": {"mode": "only", "accounts": ["si:nobody", "c:ghost"]}}),
        )
        .await;
    let message = answer["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("si:nobody") && message.contains("c:ghost"),
        "{message}"
    );
    let many: Vec<String> = (0..1001).map(|i| format!("si:a{i}")).collect();
    let (status, answer) = t
        .patch(
            &path,
            &ALICE,
            json!({"join": {"mode": "only", "accounts": many}}),
        )
        .await;
    assert_eq!(
        (status, code(&answer)),
        (StatusCode::BAD_REQUEST, "too_many_accounts")
    );
    let resp = reqwest::Client::new()
        .post(format!("{}/v1/rooms", t.base))
        .bearer_auth(t.token(&ALICE))
        .body("{not json")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 400);
    let answer: Value = resp.json().await.unwrap();
    assert_eq!(code(&answer), "invalid_request");

    // Delete: owner only, then gone.
    let (status, _) = t
        .api(Method::DELETE, &path, Some(&t.token(&BOB)), None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = t
        .api(Method::DELETE, &path, Some(&t.token(&ALICE)), None)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = t.get(&path, &ALICE).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rooms_per_owner_limit() {
    let t = TestServer::start_with(|c| c.max_rooms_per_owner = 2).await;
    t.create_room(&ALICE, json!({})).await;
    t.create_room(&ALICE, json!({})).await;
    let (status, body) = t
        .api(
            Method::POST,
            "/v1/rooms",
            Some(&t.token(&ALICE)),
            Some(json!({})),
        )
        .await;
    assert_eq!(
        (status, code(&body)),
        (StatusCode::CONFLICT, "too_many_rooms")
    );
    t.create_room(&BOB, json!({})).await;
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rooms_survive_a_restart() {
    let Some(database) = Database::new().await else {
        return;
    };
    let accounts = Arc::new(FakeAccounts::start().await);
    let t = database.copy(&accounts, |_| {}).await;
    let a = t
        .create_room(
            &ALICE,
            json!({"name": "kept", "join": {"mode": "only", "accounts": ["c:bob"]}}),
        )
        .await;
    let b = t
        .create_room(&BOB, json!({"join": {"mode": "everyone"}}))
        .await;
    let doomed = t.create_room(&BOB, json!({})).await;
    let (status, _) = t
        .api(
            Method::DELETE,
            &format!("/v1/rooms/{}", doomed.id),
            Some(&t.token(&BOB)),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    t.stop().await;

    let saved: Vec<String> = sqlx::query_scalar("SELECT config::text FROM rooms ORDER BY id")
        .fetch_all(&database.db)
        .await
        .unwrap();
    let saved = saved.join("\n");
    assert!(saved.contains(&a.id.to_string()) && saved.contains(&b.id.to_string()));
    assert!(!saved.contains(&doomed.id.to_string()));
    assert!(
        !saved.contains("c:bob") && !saved.contains("si:alice"),
        "uuids only: {saved}"
    );

    let t = database.copy(&accounts, |_| {}).await;
    let (_, body) = t.get(&format!("/v1/rooms/{}", a.id), &BOB).await;
    let again: Room = serde_json::from_value(body).unwrap();
    assert_eq!(again.name, "kept");
    assert_eq!(again.join, a.join);
    assert_eq!(again.created_at, a.created_at);
    assert_eq!(again.owner, a.owner);
    let (_, body) = t.get("/v1/rooms", &BOB).await;
    let list: RoomList = serde_json::from_value(body).unwrap();
    assert_eq!(list.rooms.iter().map(|r| r.id).collect::<Vec<_>>(), [b.id]);
    t.stop().await;
    database.end().await;
}

/// The real binary in dev mode, with Silicon Accounts unreachable: it starts, serves
/// /healthz and /v1/meta, and stops cleanly on SIGTERM.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_starts_in_dev_mode_and_stops_on_sigterm() {
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem");
    let mut program = Program::start(&[
        ("STREAM_DEV", "1"),
        ("STREAM_DEV_CERT_OUT", cert.to_str().unwrap()),
        ("SILICON_ACCOUNTS_BACKEND_URL", "http://127.0.0.1:9"),
    ])
    .await;
    let http = reqwest::Client::new();
    let base = program.base.clone();
    for (path, answer) in [("healthz", "ok"), ("readyz", "ready")] {
        let resp = http.get(format!("{base}/{path}")).send().await.unwrap();
        assert_eq!(resp.status().as_u16(), 200, "{path}");
        assert_eq!(resp.text().await.unwrap(), answer, "{path}");
    }
    let meta: Meta = http
        .get(format!("{base}/v1/meta"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(meta.quic.port, program.quic.unwrap().port());
    assert_eq!(meta.accounts_url, "http://127.0.0.1:9");
    assert!(
        std::fs::read_to_string(&cert)
            .unwrap()
            .contains("BEGIN CERTIFICATE")
    );
    // Accounts is unreachable: signed-in calls say so with 503.
    let resp = http
        .get(format!("{base}/v1/me"))
        .bearer_auth("eyJhbGciOiJFZERTQSIsImtpZCI6ImsxIn0.e30.c2ln")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 503);

    program.signal("TERM");
    let status = program.ended(Duration::from_secs(10)).await;
    assert!(status.success(), "{status:?}");
}

/// The real binary with Postgres: it is ready, and when it is told to stop it saves what it has
/// and takes its name off the list of copies.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_with_postgres_stops_on_sigterm() {
    let Some(database) = Database::new().await else {
        return;
    };
    let accounts = FakeAccounts::start().await;
    let dir = tempfile::tempdir().unwrap();
    let cert = dir.path().join("cert.pem");
    let mut program = Program::start(&[
        ("STREAM_DEV", "1"),
        ("STREAM_DEV_CERT_OUT", cert.to_str().unwrap()),
        ("SILICON_ACCOUNTS_BACKEND_URL", &accounts.url),
        ("ACCOUNTS_APP_SECRET", SECRET),
        ("DATABASE_URL", &database.url),
        ("STREAM_COPY_SECRET", COPY_SECRET),
    ])
    .await;
    let http = reqwest::Client::new();
    let ready = http
        .get(format!("{}/readyz", program.base))
        .send()
        .await
        .unwrap();
    assert_eq!(ready.status().as_u16(), 200);
    let created = http
        .post(format!("{}/v1/rooms", program.base))
        .bearer_auth(accounts.token(&ALICE))
        .json(&json!({"name": "kept"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status().as_u16(), 201);
    let count = "SELECT (SELECT count(*) FROM copies), (SELECT count(*) FROM rooms)";
    let counts: (i64, i64) = sqlx::query_as(count).fetch_one(&database.db).await.unwrap();
    assert_eq!(counts, (1, 1));
    program.signal("TERM");
    let status = program.ended(Duration::from_secs(10)).await;
    assert!(status.success(), "{status:?}");
    let counts: (i64, i64) = sqlx::query_as(count).fetch_one(&database.db).await.unwrap();
    assert_eq!(counts, (0, 1));
    database.end().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn signing_keys_are_never_read_over_plain_http_from_another_machine() {
    let t = TestServer::start().await;
    t.accounts
        .set_jwks_uri("http://accounts.example/.well-known/jwks.json");
    let (status, body) = t.get("/v1/me", &ALICE).await;
    assert_eq!(
        (status, code(&body)),
        (StatusCode::SERVICE_UNAVAILABLE, "accounts_unavailable")
    );
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jwks_rotation_refetches_at_most_once_per_interval() {
    // Default interval (30 s): right after a fetch, a new key is not picked up yet.
    let t = TestServer::start().await;
    assert_eq!(t.get("/v1/me", &ALICE).await.0, StatusCode::OK);
    assert_eq!(t.accounts.jwks_fetches(), 1);
    assert_eq!(t.get("/v1/me", &BOB).await.0, StatusCode::OK);
    assert_eq!(t.accounts.jwks_fetches(), 1, "the key set is cached");
    t.accounts.add_key("k3", 3);
    let rotated = t.accounts.mint_key(&ALICE, 3, "k3");
    let (status, _) = t.api(Method::GET, "/v1/me", Some(&rotated), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        t.accounts.jwks_fetches(),
        1,
        "no refetch within the interval"
    );
    t.stop().await;

    // Once the interval has passed, an unknown key triggers exactly one refetch.
    let t = TestServer::start_with(|c| c.jwks_refetch_interval = Duration::from_millis(100)).await;
    assert_eq!(t.get("/v1/me", &ALICE).await.0, StatusCode::OK);
    t.accounts.add_key("k3", 3);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let rotated = t.accounts.mint_key(&ALICE, 3, "k3");
    let (status, body) = t.api(Method::GET, "/v1/me", Some(&rotated), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(t.accounts.jwks_fetches(), 2);
    let (status, _) = t.api(Method::GET, "/v1/me", Some(&rotated), None).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = t
        .api(
            Method::GET,
            "/v1/me",
            Some(&t.accounts.foreign_token(&BOB)),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(t.accounts.jwks_fetches(), 2, "still within the interval");
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cors_lets_any_origin_call_with_a_bearer_token() {
    let t = TestServer::start().await;
    let http = reqwest::Client::new();
    let preflight = http
        .request(Method::OPTIONS, format!("{}/v1/rooms/x", t.base))
        .header("origin", "https://app.example")
        .header("access-control-request-method", "PATCH")
        .header(
            "access-control-request-headers",
            "authorization,content-type",
        )
        .send()
        .await
        .unwrap();
    assert!(preflight.status().is_success(), "{}", preflight.status());
    let h = preflight.headers();
    assert_eq!(h["access-control-allow-origin"], "*");
    let methods = h["access-control-allow-methods"]
        .to_str()
        .unwrap()
        .to_ascii_uppercase();
    for m in ["GET", "POST", "PATCH", "DELETE", "OPTIONS"] {
        assert!(methods.contains(m), "{methods}");
    }
    let headers = h["access-control-allow-headers"]
        .to_str()
        .unwrap()
        .to_ascii_lowercase();
    assert!(headers.contains("authorization"), "{headers}");
    assert!(headers.contains("content-type"), "{headers}");
    assert!(h.get("access-control-allow-credentials").is_none());
    // Real requests (errors too) carry the origin header.
    let resp = http
        .get(format!("{}/v1/me", t.base))
        .header("origin", "https://app.example")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status().as_u16(), 401);
    assert_eq!(resp.headers()["access-control-allow-origin"], "*");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_account_hints_fit_ids_and_uuids() {
    let t = TestServer::start().await;
    let rule = |accounts: Value| json!({"join": {"mode": "only", "accounts": accounts}});
    let hint = |body: &Value| {
        body["error"]["hint"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    let (status, body) = t
        .api(
            Method::POST,
            "/v1/rooms",
            Some(&t.token(&ALICE)),
            Some(rule(json!(["si:nobody"]))),
        )
        .await;
    assert_eq!(
        (status, code(&body)),
        (StatusCode::UNPROCESSABLE_ENTITY, "unknown_account")
    );
    assert!(hint(&body).contains("ids"), "{body}");
    assert!(!hint(&body).contains("Check the uuids"), "{body}");
    let (_, body) = t
        .api(
            Method::POST,
            "/v1/rooms",
            Some(&t.token(&ALICE)),
            Some(rule(json!([Uuid::from_u128(42).to_string()]))),
        )
        .await;
    assert_eq!(code(&body), "unknown_account");
    assert!(hint(&body).starts_with("Check the uuids"), "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn documented_method_and_body_size_errors() {
    let t = TestServer::start().await;
    // PROTOCOL.md §11: an unsupported method is 405 invalid_request.
    let (status, body) = t
        .api(Method::PUT, "/v1/rooms", Some(&t.token(&ALICE)), None)
        .await;
    assert_eq!(
        (status, code(&body)),
        (StatusCode::METHOD_NOT_ALLOWED, "invalid_request")
    );
    // §10: JSON bodies are at most 256 KiB (413 payload_too_large).
    let (status, body) = t
        .api(
            Method::POST,
            "/v1/rooms",
            Some(&t.token(&ALICE)),
            Some(json!({"name": "x".repeat(300 * 1024)})),
        )
        .await;
    assert_eq!(
        (status, code(&body)),
        (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large")
    );
}

/// The server closes a connection when it answers before it has read the whole body. Clients
/// have to know, or their next request on that connection is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_answer_before_the_body_was_read_says_that_the_connection_ends() {
    let t = TestServer::start().await;
    let room = t.create_room(&ALICE, json!({})).await.id;
    let (create, send) = (
        format!("{}/v1/rooms", t.base),
        format!("{}/v1/rooms/{room}/send?track=x", t.base),
    );
    let ask = async |url: &str, token: &str, body: String| {
        let request = t.http.post(url).bearer_auth(token);
        let request = request.header("content-type", "application/json");
        let answer = request.body(body).send().await.unwrap();
        let said = answer.headers().get("connection").cloned();
        (answer.status().as_u16(), said.is_some_and(|v| v == "close"))
    };
    let (alice, mallory) = (t.token(&ALICE), t.token(&MALLORY));
    let large = "x".repeat(300 * 1024);
    for _ in 0..5 {
        // Not read: too large, nobody's token, somebody else's room.
        assert_eq!(ask(&create, &alice, large.clone()).await, (413, true));
        assert_eq!(ask(&create, "nonsense", large.clone()).await, (401, true));
        assert_eq!(ask(&send, &mallory, large.clone()).await, (404, true));
        // Read: the connection goes on, whatever the answer is.
        assert_eq!(ask(&create, &alice, "{".to_owned()).await, (400, false));
        assert_eq!(ask(&send, &alice, large.clone()).await, (202, false));
    }
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_app_credentials_fail_closed() {
    let t = TestServer::start_with(|c| c.accounts_app_secret = None).await;
    let (status, body) = t
        .api(Method::GET, "/v1/me", Some(&t.token(&ALICE)), None)
        .await;
    assert_eq!(
        (status, code(&body)),
        (StatusCode::SERVICE_UNAVAILABLE, "accounts_unavailable")
    );
    t.stop().await;
}

/// A room created while the server is shutting down is either refused (503
/// `server_shutdown`) or in Postgres: a 201 for a room that is gone after the restart must not
/// happen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_create_in_flight_at_shutdown_is_saved_or_refused() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Some(database) = Database::new().await else {
        return;
    };
    let accounts = Arc::new(FakeAccounts::start().await);
    let t = database.copy(&accounts, |_| {}).await;
    // Verify one token first, so the late request does not wait for the JWKS.
    t.create_room(&ALICE, json!({})).await;
    let body = br#"{"name":"late"}"#;
    let head = format!(
        "POST /v1/rooms HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        t.token(&ALICE),
        body.len()
    );
    let mut tcp = tokio::net::TcpStream::connect(t.base.trim_start_matches("http://"))
        .await
        .unwrap();
    tcp.write_all(head.as_bytes()).await.unwrap();
    tcp.write_all(&body[..3]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stop = tokio::spawn(t.stop());
    tokio::time::sleep(Duration::from_millis(300)).await;
    tcp.write_all(&body[3..]).await.unwrap();
    let mut response = Vec::new();
    let _ = tokio::time::timeout(WAIT, tcp.read_to_end(&mut response)).await;
    let response = String::from_utf8_lossy(&response).into_owned();
    stop.await.unwrap();
    let saved: Vec<String> = sqlx::query_scalar("SELECT config::text FROM rooms")
        .fetch_all(&database.db)
        .await
        .unwrap();
    let saved = saved.join("\n");
    let status = response.lines().next().unwrap_or_default();
    if status.contains(" 201 ") {
        let room: Value =
            serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap_or_default()).unwrap();
        let id = room["id"].as_str().unwrap();
        assert!(saved.contains(id), "answered 201 but not saved: {saved}");
    } else {
        assert!(status.contains(" 503 "), "{response}");
        assert!(response.contains("server_shutdown"), "{response}");
        assert!(!saved.contains("late"), "{saved}");
    }
    database.end().await;
}

/// A raw TCP connection to the HTTP listener.
async fn raw_http(t: &TestServer) -> tokio::net::TcpStream {
    tokio::net::TcpStream::connect(t.base.trim_start_matches("http://"))
        .await
        .unwrap()
}

/// Everything the server sends until it closes the connection; `None` if it is still open
/// after `wait`.
async fn read_until_closed(tcp: &mut tokio::net::TcpStream, wait: Duration) -> Option<String> {
    use tokio::io::AsyncReadExt;
    let mut got = Vec::new();
    tokio::time::timeout(wait, tcp.read_to_end(&mut got))
        .await
        .ok()
        .map(|_| String::from_utf8_lossy(&got).into_owned())
}

/// One whole answer from a connection that stays open afterwards.
async fn read_answer(tcp: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut got = Vec::new();
    let mut buffer = [0; 1024];
    loop {
        let text = String::from_utf8_lossy(&got).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .expect("an answer with a length");
            if body.len() == length.parse::<usize>().unwrap() {
                return text;
            }
        }
        let n = tokio::time::timeout(WAIT, tcp.read(&mut buffer))
            .await
            .unwrap_or_else(|_| panic!("no whole answer: {text}"))
            .unwrap();
        assert!(n > 0, "closed after: {text}");
        got.extend_from_slice(&buffer[..n]);
    }
}

const HEALTH: &[u8] = b"GET /healthz HTTP/1.1\r\nHost: test\r\n\r\n";

/// Connections that never send a request head or send it too slowly are closed after
/// `http_header_timeout`, before any token is checked (SECU-2). That holds for the first request
/// of a connection and for a later one, where the time counts from the first byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_http_connections_are_closed() {
    use tokio::io::AsyncWriteExt;
    let limit = Duration::from_millis(500);
    // `http_quiet_timeout` is the real one, 910 s: nothing here may wait for it.
    let t = TestServer::start_with(|c| c.http_header_timeout = limit).await;
    let start = b"GET /healthz HTTP/1.1\r\nHost: test\r\n";
    let wait = Duration::from_secs(5);

    let mut silent = raw_http(&t).await;
    let mut slow = raw_http(&t).await;
    slow.write_all(start).await.unwrap();
    assert!(
        read_until_closed(&mut silent, wait).await.is_some(),
        "a connection that never sent a request stayed open"
    );
    assert!(
        read_until_closed(&mut slow, wait).await.is_some(),
        "a connection with an unfinished request head stayed open"
    );

    // The same on a connection that already had an answer and was quiet for longer than the limit.
    for trickles in [false, true] {
        let mut tcp = raw_http(&t).await;
        tcp.write_all(HEALTH).await.unwrap();
        read_answer(&mut tcp).await;
        tokio::time::sleep(limit * 2).await;
        let began = tokio::time::Instant::now();
        tcp.write_all(start).await.unwrap();
        let (mut read, mut write) = tcp.into_split();
        // One byte now and then does not give it more time.
        let trickle = tokio::spawn(async move {
            while trickles && write.write_all(b"x").await.is_ok() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            write
        });
        let mut rest = Vec::new();
        let closed = tokio::time::timeout(
            wait,
            tokio::io::AsyncReadExt::read_to_end(&mut read, &mut rest),
        )
        .await;
        assert!(closed.is_ok(), "an unfinished head stayed open: {trickles}");
        assert!(rest.is_empty(), "{}", String::from_utf8_lossy(&rest));
        let took = began.elapsed();
        assert!(
            took >= limit - Duration::from_millis(50),
            "too early: {took:?}"
        );
        trickle.abort();
    }
    t.stop().await;
}

/// Between two requests a connection may be quiet for longer than `http_header_timeout`, and still
/// answers: the load balancer uses it again, and a request that meets a closing connection is
/// answered with 502. After `http_quiet_timeout` it is closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_quiet_http_connection_stays_open_and_answers() {
    use tokio::io::AsyncWriteExt;
    let limit = Duration::from_millis(200);
    let quiet = Duration::from_secs(2);
    let t = TestServer::start_with(|c| {
        c.http_header_timeout = limit;
        c.http_quiet_timeout = quiet;
    })
    .await;
    let mut tcp = raw_http(&t).await;
    for pause in [0, 1, 4, 5] {
        tokio::time::sleep(limit * pause).await;
        // The head comes in two parts, within its time.
        tcp.write_all(&HEALTH[..10]).await.unwrap();
        tokio::time::sleep(limit / 4).await;
        tcp.write_all(&HEALTH[10..]).await.unwrap();
        let answer = read_answer(&mut tcp).await;
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        assert!(!answer.contains("connection: close"), "{answer}");
    }
    let began = tokio::time::Instant::now();
    let rest = read_until_closed(&mut tcp, quiet * 3)
        .await
        .expect("a quiet connection stayed open for ever");
    assert!(rest.is_empty(), "{rest}");
    let took = began.elapsed();
    assert!(took >= quiet - limit, "closed too early: {took:?}");
    t.stop().await;
}

/// `http_header_timeout` is only for the head: a body may take longer, also on a connection that
/// was used before, and so may everything on a WebSocket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_time_for_a_head_does_not_count_for_bodies_and_websockets() {
    use tokio::io::AsyncWriteExt;
    let limit = Duration::from_millis(200);
    let t = TestServer::start_with(|c| c.http_header_timeout = limit).await;
    let room = t
        .create_room(&ALICE, json!({"join": {"mode": "everyone"}}))
        .await;

    let mut tcp = raw_http(&t).await;
    let body = br#"{"name":"slow"}"#;
    let head = format!(
        "POST /v1/rooms HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        t.token(&ALICE),
        body.len()
    );
    for _ in 0..2 {
        tcp.write_all(head.as_bytes()).await.unwrap();
        for part in body.chunks(3) {
            tokio::time::sleep(limit / 2).await;
            tcp.write_all(part).await.unwrap();
        }
        let answer = read_answer(&mut tcp).await;
        assert!(answer.starts_with("HTTP/1.1 201 "), "{answer}");
    }

    // A WebSocket on a connection that was used and quiet before, as from the load balancer.
    let mut tcp = raw_http(&t).await;
    tcp.write_all(HEALTH).await.unwrap();
    read_answer(&mut tcp).await;
    tokio::time::sleep(limit * 2).await;
    let url = format!(
        "ws://{}/v1/rooms/{}/ws",
        t.base.trim_start_matches("http://"),
        room.id
    );
    let tcp = tokio_tungstenite::MaybeTlsStream::Plain(tcp);
    let (ws, _) = tokio_tungstenite::client_async(url, tcp).await.unwrap();
    let mut peer = WsPeer::from_stream(ws);
    peer.send_msg(&ClientMsg::Hello {
        token: Token::new(t.token(&BOB)),
        room: room.id,
        receive: true,
        client: None,
    })
    .await;
    peer.wait_for("welcome", |m| matches!(m, ServerMsg::Welcome(_)))
        .await;
    for n in 0..3 {
        // Quiet for longer than the limit, then a little.
        tokio::time::sleep(limit * 2).await;
        peer.send_msg(&ClientMsg::Ping { n }).await;
        peer.wait_for("pong", |m| matches!(m, ServerMsg::Pong { n: k } if *k == n))
            .await;
    }
    t.stop().await;
}

/// Quiet connections never fill the places for connections: while more than half of them are taken,
/// a connection is closed after its answer, and the answer says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiet_http_connections_leave_places_for_others() {
    use tokio::io::AsyncWriteExt;
    let t = TestServer::start_with(|c| c.max_http_connections = 4).await;
    let mut kept = Vec::new();
    for _ in 0..2 {
        let mut tcp = raw_http(&t).await;
        tcp.write_all(HEALTH).await.unwrap();
        let answer = read_answer(&mut tcp).await;
        assert!(!answer.contains("connection: close"), "{answer}");
        kept.push(tcp);
    }
    // Two of four places are taken by quiet connections. The others are used again and again.
    for _ in 0..20 {
        let mut tcp = raw_http(&t).await;
        tcp.write_all(HEALTH).await.unwrap();
        let answer = read_until_closed(&mut tcp, WAIT)
            .await
            .expect("it stayed open while more than half of the places were taken");
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        assert!(answer.contains("connection: close"), "{answer}");
    }
    // The first two still answer, and are kept.
    for tcp in &mut kept {
        tcp.write_all(HEALTH).await.unwrap();
        let answer = read_answer(tcp).await;
        assert!(!answer.contains("connection: close"), "{answer}");
    }
    t.stop().await;
}

/// A request body that does not arrive in full within `http_body_timeout` is answered 408,
/// both for JSON bodies and for HTTP send (SECU-2). Without a valid token the body is not
/// waited for at all: 401 at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_request_bodies_are_answered_408() {
    use tokio::io::AsyncWriteExt;
    let t = TestServer::start_with(|c| c.http_body_timeout = Duration::from_millis(300)).await;
    let room = t
        .create_room(&ALICE, json!({"join": {"mode": "everyone"}}))
        .await;
    let token = t.token(&ALICE);
    let requests = [
        // No token: answered before the body is read.
        ("POST /v1/rooms HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n".to_owned(), "401", "unauthorized", false),
        (format!("POST /v1/rooms HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n"), "408", "invalid_request", true),
        (format!("POST /v1/rooms/{}/send?track=feed HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {token}\r\nContent-Length: 1000\r\n\r\n", room.id), "408", "invalid_request", true),
    ];
    for (head, status, code, waits) in requests {
        let mut tcp = raw_http(&t).await;
        tcp.write_all(head.as_bytes()).await.unwrap();
        tcp.write_all(b"{\"name\":").await.unwrap();
        let started = tokio::time::Instant::now();
        let answer = read_until_closed(&mut tcp, Duration::from_secs(3))
            .await
            .unwrap_or_else(|| panic!("no answer to a stalled body: {head}"));
        assert!(
            answer.starts_with(&format!("HTTP/1.1 {status} ")),
            "{answer}"
        );
        assert!(answer.contains(code), "{answer}");
        assert_eq!(
            started.elapsed() >= Duration::from_millis(250),
            waits,
            "{status} came at the wrong time (the body deadline is 300 ms)"
        );
    }
    // A body that arrives in time is fine.
    let (status, body) = t
        .http_send(&ALICE, room.id, "track=feed", None, b"on time".to_vec())
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    t.stop().await;
}

/// An answer that comes while the client is still writing reaches it, every time: the server
/// reads the rest before it closes the connection. Otherwise the system resets it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_is_still_writing_gets_its_answer() {
    let t = TestServer::start().await;
    let room = t.create_room(&ALICE, json!({})).await;
    let too_big = vec![0; silicon_stream_proto::DEFAULT_MAX_FRAME_BYTES as usize + 1];
    for n in 0..50 {
        // The owner is told that the frame is too large, and a stranger that there is no room.
        for (user, status, code) in [
            (&ALICE, StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
            (&MALLORY, StatusCode::NOT_FOUND, "not_found"),
        ] {
            let sent = t
                .http_send(user, room.id, "track=big", None, too_big.clone())
                .await;
            assert_eq!(sent.0, status, "{n}: {}", sent.1);
            assert_eq!(sent.1["error"]["code"], code, "{n}");
        }
    }
    t.stop().await;
}

/// Plain HTTP connections are capped (`max_http_connections`, counted apart from QUIC and
/// WebSocket): over the cap, a connection gets 503 `server_busy` and is closed (SECU-2).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_connections_over_the_cap_are_refused() {
    let t = TestServer::start_with(|c| c.max_http_connections = 2).await;
    let first = raw_http(&t).await;
    let _second = raw_http(&t).await;
    let mut third = raw_http(&t).await;
    let answer = read_until_closed(&mut third, Duration::from_secs(3))
        .await
        .expect("the connection over the cap stayed open");
    assert!(answer.starts_with("HTTP/1.1 503 "), "{answer}");
    assert!(answer.contains("server_busy"), "{answer}");
    // A closed connection frees its place.
    drop(first);
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let ok = reqwest::Client::new()
            .get(format!("{}/healthz", t.base))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success());
        if ok {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "no place came free");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    t.stop().await;
}

/// While the server shuts down every room is closed; a room call still in flight then gets
/// 503 `server_shutdown`, not a 404 that would read as "the room is gone".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn room_calls_during_shutdown_answer_503_not_404() {
    use tokio::io::AsyncWriteExt;
    let t = TestServer::start().await;
    let room = t.create_room(&ALICE, json!({})).await;
    let body = br#"{"name":"renamed"}"#;
    let head = format!(
        "PATCH /v1/rooms/{} HTTP/1.1\r\nHost: test\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        room.id,
        t.token(&ALICE),
        body.len()
    );
    let mut tcp = raw_http(&t).await;
    tcp.write_all(head.as_bytes()).await.unwrap();
    tcp.write_all(&body[..3]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stop = tokio::spawn(t.stop());
    tokio::time::sleep(Duration::from_millis(300)).await;
    tcp.write_all(&body[3..]).await.unwrap();
    let answer = read_until_closed(&mut tcp, WAIT)
        .await
        .expect("no answer to the PATCH");
    assert!(answer.starts_with("HTTP/1.1 503 "), "{answer}");
    assert!(answer.contains("server_shutdown"), "{answer}");
    stop.await.unwrap();
}
