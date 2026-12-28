//! A standalone client exercising the relay against account-bound upstream fixtures.
mod common;

use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    routing::get,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use common::{ALICE, BOB, CAROL, ISSUER, MALLORY, TestServer};
use reqwest::Method;
use serde_json::{Value, json};
use silicon_stream_proto::{ClientMsg, KickReason, ServerMsg};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use uuid::Uuid;

#[expect(clippy::unwrap_used, reason = "a test helper: a panic fails the test")]
async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (url, handle)
}
#[expect(clippy::unwrap_used, reason = "a test helper: a panic fails the test")]
fn subject(headers: &HeaderMap) -> Uuid {
    let token = headers["authorization"]
        .to_str()
        .unwrap()
        .strip_prefix("Bearer ")
        .unwrap();
    let claims: Value = serde_json::from_slice(
        &URL_SAFE_NO_PAD
            .decode(token.split('.').nth(1).unwrap())
            .unwrap(),
    )
    .unwrap();
    Uuid::parse_str(claims["sub"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn organization_grants_and_current_membership_reach_http_ws_and_quic() {
    let active = Arc::new(AtomicBool::new(true));
    let transferred = Arc::new(AtomicBool::new(false));
    let app = Router::new().route("/v1/integrations/silicon-stream/me", get(|State((active,transferred)):State<(Arc<AtomicBool>,Arc<AtomicBool>)>, h:HeaderMap| async move {
        let who=subject(&h);
        let changed = transferred.load(Ordering::SeqCst);
        let member = who != MALLORY.uuid && (who != BOB.uuid || active.load(Ordering::SeqCst)) && !(who == ALICE.uuid && changed);
        let admin = if changed { who == CAROL.uuid } else { who == ALICE.uuid };
        let mut groups=vec!["organization:studio"];
        groups.push(if who==BOB.uuid {"team:studio/readers"} else {"team:studio/writers"});
        let org=json!({"org_id":"studio","name":"Studio","capabilities":{"admin":admin,"owner":admin}});
        let teams=["readers","writers"].map(|id|json!({"type":"team","name":id,"id":format!("studio/{id}"),"org_id":"studio"}));
        Json(if member {json!({"account_uuid":who,"groups":groups,"organizations":[org],"share_targets":teams})} else {json!({"account_uuid":who,"groups":[],"organizations":[],"share_targets":[]})})
    })).with_state((active.clone(),transferred.clone()));
    let (url, fixture) = serve(app).await;
    let server = TestServer::start_with(|config| {
        config.organizations_backend_url = url;
        config.max_rooms_per_owner = 1;
        config.authority_interval = Duration::from_millis(120);
    })
    .await;
    let policy = json!({"id":"studio","teams":{"readers":"read","writers":"write"}});
    let room = server
        .create_room(&ALICE, json!({"name":"Standup","organization":policy}))
        .await;
    let personal = server.create_room(&ALICE, json!({"name":"Personal"})).await;
    assert!(personal.organization.is_none());
    let (status, limit) = server
        .api(
            Method::POST,
            "/v1/rooms",
            Some(&server.token(&ALICE)),
            Some(json!({"organization":policy})),
        )
        .await;
    assert_eq!(status, 409);
    assert_eq!(limit["error"]["code"], "too_many_rooms");
    let path = format!("/v1/rooms/{}", room.id);
    assert_eq!(server.get(&path, &MALLORY).await.0, 404);
    let (_, rows) = server.get("/v1/rooms?include=shared", &BOB).await;
    assert_eq!(rows["rooms"][0]["organization"], policy);
    assert_eq!(
        server.patch(&path, &BOB, json!({"name":"Change"})).await.0,
        403
    );
    assert_eq!(
        server
            .patch(
                &path,
                &ALICE,
                json!({"organization":{"id":"studio","teams":{"unknown":"write"}}})
            )
            .await
            .0,
        422
    );
    assert_eq!(
        server
            .http_send(&BOB, room.id, "track=chat", None, vec![1])
            .await
            .0,
        403
    );
    assert_eq!(
        server
            .http_send(&CAROL, room.id, "track=chat", None, vec![1])
            .await
            .0,
        202
    );
    let mut reader = server.ws(&BOB, room.id).await;
    let mut writer = server.quic(&CAROL, room.id).await;
    assert!(!reader.welcome().can_send && writer.welcome().can_send);
    assert_eq!(
        server
            .patch(
                &path,
                &ALICE,
                json!({"organization":{"id":"studio","teams":{"readers":"read","writers":"read"}}})
            )
            .await
            .0,
        200
    );
    writer
        .wait_for("lost write grant", |msg| {
            matches!(msg, ServerMsg::AccessChanged { can_send: false })
        })
        .await;
    active.store(false, Ordering::SeqCst);
    reader
        .wait_for("membership removed", |msg| {
            matches!(
                msg,
                ServerMsg::Kicked {
                    reason: KickReason::AccessRemoved,
                    ..
                }
            )
        })
        .await;
    assert_eq!(server.get(&path, &BOB).await.0, 404);
    assert_eq!(
        server.get("/v1/rooms?include=shared", &BOB).await.1["rooms"],
        json!([])
    );
    transferred.store(true, Ordering::SeqCst);
    assert_eq!(server.get(&path, &ALICE).await.0, 404);
    assert_eq!(
        server
            .get(&format!("/v1/rooms/{}", personal.id), &ALICE)
            .await
            .0,
        200
    );
    let (status, room_after_transfer) = server
        .patch(&path, &CAROL, json!({"name":"Still owned by Studio"}))
        .await;
    assert_eq!(status, 200);
    assert_eq!(room_after_transfer["organization"]["id"], "studio");
    drop(writer);
    drop(reader);
    server.stop().await;
    fixture.abort();
}

#[tokio::test]
async fn interface_bearer_requires_current_account_access_and_public_contract() {
    let server = TestServer::start().await;
    let (_, spec) = server.api(Method::GET, "/openapi.json", None, None).await;
    assert_eq!(spec["openapi"], "3.1.0");
    assert!(spec["paths"]["/v1/rooms/{room}/invitations"]["post"].is_object());
    // However many requests bring a token at once, Accounts is asked about it once.
    let token = server.token(&ALICE);
    let me = |token: String| {
        let server = &server;
        async move { server.api(Method::GET, "/v1/me", Some(&token), None).await }
    };
    let burst = futures::future::join_all((0..8).map(|_| me(token.clone()))).await;
    assert!(burst.iter().all(|(status, _)| *status == 200));
    assert_eq!(server.accounts.introspections(), 1);
    let answers = [
        json!({"active":false}),
        json!({"active":true,"client_id":"another-app","sub":ALICE.uuid,"token_type":"access_token"}),
        json!({"active":true,"client_id":"silicon-stream","sub":BOB.uuid,"token_type":"access_token"}),
        json!({"active":true,"client_id":"silicon-stream","sub":ALICE.uuid,"token_type":"refresh_token"}),
    ];
    for (n, answer) in answers.into_iter().enumerate() {
        server.accounts.introspection(Some(answer));
        let token = server
            .accounts
            .mint(&ALICE, "silicon-stream", 300 + n as i64, ISSUER, "k1");
        let (status, body) = me(token).await;
        assert_eq!(
            (status.as_u16(), &body["error"]["code"]),
            (401, &json!("unauthorized"))
        );
        assert_eq!(server.accounts.introspections(), n + 2);
    }
    // None of these is worth a question.
    for bad in [
        server.accounts.foreign_token(&ALICE),
        server
            .accounts
            .mint(&ALICE, "silicon-stream", -1, ISSUER, "k1"),
        server.accounts.mint(&ALICE, "briefcase", 600, ISSUER, "k1"),
        server
            .accounts
            .mint(&ALICE, "silicon-stream", 600, "https://other.example", "k1"),
    ] {
        let (status, body) = me(bad).await;
        assert_eq!(
            (status.as_u16(), &body["error"]["code"]),
            (401, &json!("unauthorized"))
        );
    }
    assert_eq!(server.accounts.introspections(), 5);
    server.stop().await;
}

fn kicked(msg: &ServerMsg) -> bool {
    matches!(
        msg,
        ServerMsg::Kicked {
            reason: KickReason::Unauthorized,
            ..
        }
    )
}

fn pong(msg: &ServerMsg) -> bool {
    matches!(msg, ServerMsg::Pong { n: 1 })
}

/// A server that checks its sessions all the time, and hears about sign-outs.
async fn checking(remember: Duration) -> (TestServer, Uuid) {
    let server = TestServer::start_with(|c| {
        c.authority_interval = Duration::from_millis(50);
        c.remember_tokens_for = remember;
    })
    .await;
    let room = server
        .create_room(&BOB, json!({"join":{"mode":"everyone"}}))
        .await;
    server.accounts.heard().await;
    (server, room.id)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accounts_is_asked_about_a_token_once_until_its_person_signs_out() {
    let (server, room) = checking(Duration::from_millis(100)).await;
    let token = server.token(&ALICE);
    let me = || server.api(Method::GET, "/v1/me", Some(&token), None);
    let asked = server.accounts.introspections();
    let mut quic = server.quic_hello(&token, room, true).await;
    let mut ws = server.ws_hello(&token, room, room).await;
    // Twenty checks of each session, and ten times as long as an answer is used without the news.
    for _ in 0..50 {
        assert_eq!(me().await.0, 200);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    quic.send_msg(&ClientMsg::Ping { n: 1 }).await;
    ws.send_msg(&ClientMsg::Ping { n: 1 }).await;
    quic.wait_for("pong over QUIC", pong).await;
    ws.wait_for("pong over WebSocket", pong).await;
    assert_eq!(server.accounts.introspections(), asked + 1);

    server.accounts.sign_out(&ALICE);
    quic.wait_for("kick over QUIC", kicked).await;
    ws.wait_for("kick over WebSocket", kicked).await;
    let (status, body) = me().await;
    assert_eq!(
        (status.as_u16(), &body["error"]["code"]),
        (401, &json!("unauthorized"))
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_news_a_signed_out_person_is_noticed_within_the_limit() {
    let limit = Duration::from_secs(2);
    let (server, room) = checking(limit).await;
    server.accounts.feed_down(true);
    let token = server.token(&ALICE);
    let me = || server.api(Method::GET, "/v1/me", Some(&token), None);
    let asked = server.accounts.introspections();
    let started = std::time::Instant::now();
    let mut quic = server.quic_hello(&token, room, true).await;
    let mut ws = server.ws_hello(&token, room, room).await;
    server.accounts.sign_out(&ALICE);
    assert_eq!(me().await.0, 200, "nobody told the server");
    quic.wait_for("kick over QUIC", kicked).await;
    let after = started.elapsed();
    ws.wait_for("kick over WebSocket", kicked).await;
    assert!(
        after >= limit && after < 2 * limit,
        "kicked after {after:?}"
    );
    assert_eq!(me().await.0, 401);
    assert_eq!(server.accounts.introspections(), asked + 2);
    server.stop().await;
}

#[tokio::test]
async fn contact_proofs_limit_each_address_book_and_rank_across_pages() {
    let png = Uuid::new_v4();
    let list = move |h: HeaderMap, Query(q): Query<std::collections::HashMap<String, String>>| async move {
        let proof = h["authorization"].to_str().unwrap();
        if proof == format!("Proof fixture-contacts.read-{}", BOB.uuid) {
            return Json(json!({"items":[],"total":0}));
        }
        assert_eq!(proof, format!("Proof fixture-contacts.read-{}", ALICE.uuid));
        let later = q.get("offset").is_some_and(|o| o == "1");
        let (u, name, trust) = if later {
            (&CAROL, "Ally Carter", 200)
        } else {
            (&BOB, "Ally Baker", 2)
        };
        let row = json!({"uuid":u.uuid,"account":{"uuid":u.uuid,"id":u.id,"kind":u.kind,"display_name":"Account profile","pfp_url":"https://example.test/avatar"},"name":name,"trust":trust,"photo_id":png});
        Json(json!({"items":[row],"total":2}))
    };
    let app = Router::new()
        .route(
            "/v1/contacts",
            get(list).post(|h: HeaderMap, Json(v): Json<Value>| async move {
                assert_eq!(
                    h["authorization"],
                    format!("Proof fixture-contacts.write-{}", ALICE.uuid)
                );
                assert_eq!(v["trust"], 225);
                Json(v)
            }),
        )
        .route(
            "/v1/photos/{id}",
            get(|h: HeaderMap| async move {
                assert_eq!(
                    h["authorization"],
                    format!("Proof fixture-contacts.read-{}", ALICE.uuid)
                );
                b"\x89PNG\r\n\x1a\nfixture".as_slice()
            }),
        );
    let (url, fixture) = serve(app).await;
    let server = TestServer::start_with(|config| config.contacts_backend_url = url).await;
    let search = "/v1/people?contacts=true&saved_only=true&q=alyl";
    let (status, v) = server.get(search, &ALICE).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["items"][0]["uuid"], CAROL.uuid.to_string());
    assert_eq!(v["items"][0]["photo_id"], png.to_string());
    assert_eq!(v["items"][1]["name"], "Ally Baker");
    assert_eq!(server.get(search, &BOB).await.1["total"], 0);
    assert_eq!(
        server
            .api(
                Method::POST,
                "/v1/contacts",
                Some(&server.token(&ALICE)),
                Some(json!({"id":BOB.id,"name":"Ally Baker","trust":225}))
            )
            .await
            .0,
        200
    );
    let image = reqwest::Client::new()
        .get(format!("{}/v1/contacts/photos/{png}", server.base))
        .bearer_auth(server.token(&ALICE))
        .send()
        .await
        .unwrap();
    assert_eq!(image.headers()["content-type"], "image/png");
    assert_eq!(image.headers()["cache-control"], "private, no-store");
    assert!(image.bytes().await.unwrap().starts_with(b"\x89PNG"));
    server.stop().await;
    fixture.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_outlive_an_accounts_outage_but_not_a_refusal() {
    let (server, room) = checking(Duration::from_millis(100)).await;
    let mut quic = server.quic(&ALICE, room).await;
    let mut ws = server.ws(&BOB, room).await;

    server.accounts.introspection_down(true);
    server.accounts.feed_down(true);
    let asked = server.accounts.introspections();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        server.accounts.introspections() > asked + 1,
        "nothing was checked"
    );
    quic.send_msg(&ClientMsg::Ping { n: 1 }).await;
    ws.send_msg(&ClientMsg::Ping { n: 1 }).await;
    quic.wait_for("pong over QUIC", pong).await;
    ws.wait_for("pong over WebSocket", pong).await;
    // Whoever comes now has to come again later, and is not told that the token is bad.
    let (status, body) = server.get("/v1/me", &CAROL).await;
    assert_eq!(
        (status.as_u16(), &body["error"]["code"]),
        (503, &json!("accounts_unavailable"))
    );

    server.accounts.introspection(Some(json!({"active":false})));
    server.accounts.introspection_down(false);
    quic.wait_for("kick over QUIC", kicked).await;
    ws.wait_for("kick over WebSocket", kicked).await;
    server.stop().await;
}
