//! Real Stream HTTP/QUIC against recording Accounts and Ting peers. No production calls.
#![allow(clippy::unwrap_used, clippy::expect_used)]
mod common;
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use common::{ALICE, BOB, CAROL, MALLORY, TestServer};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Default)]
struct StateData {
    types: Vec<Value>,
    sends: Vec<Value>,
    accepted: HashMap<String, (Value, Value)>,
    subscriptions: Vec<Value>,
    mode: String,
}
struct FakeTing {
    url: String,
    data: Arc<Mutex<StateData>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for FakeTing {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl FakeTing {
    async fn start() -> Self {
        let data = Arc::new(Mutex::new(StateData::default()));
        let app = Router::new().route("/v1/apps/silicon-stream/types", get(|State(data): State<Arc<Mutex<StateData>>>| async move {
            Json(json!({"items":data.lock().unwrap().types}))
        }).post(|State(data): State<Arc<Mutex<StateData>>>, h: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(h["authorization"], "Bearer sap_test_types.manage");
            assert_eq!(body["schema"]["additionalProperties"], false);
            data.lock().unwrap().types.push(body.clone()); Json(body)
        })).route("/v1/subscriptions", post(|State(data): State<Arc<Mutex<StateData>>>, h: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(h["authorization"], "Bearer sap_test_subscriptions.register");
            data.lock().unwrap().subscriptions.push(body.clone()); Json(json!({"id":"sub_test","app_id":body["app_id"],"for":body["for"]}))
        })).route("/v1/tings", post(|State(data): State<Arc<Mutex<StateData>>>, h: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(h["authorization"], "Bearer sap_test_tings.send");
            let mut data = data.lock().unwrap(); data.sends.push(body.clone());
            if body["session_id"] == "recv_gone" || body["session_id"] == "recv_wrong_account" {
                return (StatusCode::CONFLICT, Json(json!({"error":{"code":"session_not_found"}}))).into_response();
            }
            let key = body["key"].as_str().unwrap().to_owned();
            if let Some((original, receipt)) = data.accepted.get(&key) {
                return if original == &body { Json(receipt.clone()).into_response() } else {
                    (StatusCode::CONFLICT, Json(json!({"error":{"code":"idempotency_conflict"}}))).into_response()
                };
            }
            let receipt = json!({"id":Uuid::new_v4(),"status":if data.mode == "blocked" {"blocked"} else {"accepted"},"silent":data.mode == "silent"});
            data.accepted.insert(key, (body, receipt.clone()));
            if data.mode == "lost_response" { return (StatusCode::BAD_GATEWAY, "uncertain").into_response() }
            Json(receipt).into_response()
        })).with_state(data.clone());
        let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", tcp.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(tcp, app).await.unwrap();
        });
        Self { url, data, task }
    }
}
fn request(recipient: &str) -> Value {
    json!({"request_id":Uuid::new_v4(),"recipient":recipient,"message":"Join the discussion"})
}
async fn send(s: &TestServer, room: Uuid, body: Value) -> (StatusCode, Value) {
    s.api(
        reqwest::Method::POST,
        &format!("/v1/rooms/{room}/invitations"),
        Some(&s.token(&ALICE)),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn invitations_preserve_exact_targets_attribution_and_retry_identity() {
    let ting = FakeTing::start().await;
    let s = TestServer::start_with(|c| c.ting_backend_url = Some(ting.url.clone())).await;
    let room = s
        .create_room(&ALICE, json!({"join":{"mode":"everyone"}}))
        .await;
    let client = silicon_stream::StreamClient::builder()
        .api_url(&s.base)
        .access_token(s.token(&ALICE))
        .build()
        .unwrap();
    assert!(client.notifications().await.unwrap().enabled);
    let owner = s.quic(&ALICE, room.id).await;
    let req = json!({"request_id":Uuid::new_v4(),"recipient":BOB.id,"ting_session_id":"recv_bob_one","from_session":owner.welcome().session,"message":"Come here"});
    let request: silicon_stream::InviteRequest = serde_json::from_value(req.clone()).unwrap();
    let first = client.invite(room.id, &request).await.unwrap();
    s.patch(
        &format!("/v1/rooms/{}", room.id),
        &ALICE,
        json!({"name":"renamed"}),
    )
    .await;
    let second = client.invite(room.id, &request).await.unwrap();
    assert_eq!(first.notification, second.notification);
    {
        let data = ting.data.lock().unwrap();
        assert_eq!(data.accepted.len(), 1);
        assert_eq!(data.types.len(), 1);
        assert_eq!(data.sends[0], data.sends[1]);
        assert_eq!(data.sends[0]["for"], BOB.uuid.to_string());
        assert_eq!(data.sends[0]["from"], ALICE.uuid.to_string());
        assert_eq!(data.sends[0]["session_id"], "recv_bob_one");
        assert_eq!(data.sends[0]["type"], "silicon-stream.roomInvitation");
        assert_eq!(
            data.sends[0]["data"]["from_session"],
            owner.welcome().session.to_string()
        );
        assert!(!data.sends[0].to_string().contains("sap_test"));
    }
    let mut changed = req;
    changed["message"] = json!("different");
    assert_eq!(
        send(&s, room.id, changed).await.1["error"]["code"],
        "ting_idempotency_conflict"
    );
}

#[tokio::test]
async fn access_and_source_session_are_checked_before_publishing() {
    let ting = FakeTing::start().await;
    let s = TestServer::start_with(|c| c.ting_backend_url = Some(ting.url.clone())).await;
    let room = s
        .create_room(&ALICE, json!({"join":{"mode":"only","accounts":[BOB.id]}}))
        .await;
    let path = format!("/v1/rooms/{}/invitations", room.id);
    for (who, status) in [
        (&BOB, StatusCode::FORBIDDEN),
        (&MALLORY, StatusCode::NOT_FOUND),
    ] {
        assert_eq!(
            s.api(
                reqwest::Method::POST,
                &path,
                Some(&s.token(who)),
                Some(request(BOB.id))
            )
            .await
            .0,
            status
        );
    }
    assert_eq!(
        s.api(reqwest::Method::POST, &path, None, Some(request(BOB.id)))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(&s, room.id, request(CAROL.id)).await.1["error"]["code"],
        "recipient_cannot_join"
    );
    let peer = s.quic(&BOB, room.id).await;
    let mut req = request(BOB.id);
    req["from_session"] = json!(peer.welcome().session);
    assert_eq!(
        send(&s, room.id, req).await.1["error"]["code"],
        "source_session_gone"
    );
    let mut req = request(BOB.id);
    req["from_session"] = json!(Uuid::new_v4());
    assert_eq!(
        send(&s, room.id, req).await.1["error"]["code"],
        "source_session_gone"
    );
    let mut req = request(BOB.id);
    req["ting_session_id"] = json!(peer.welcome().session);
    assert_eq!(
        send(&s, room.id, req).await.1["error"]["code"],
        "invalid_invitation"
    );
    let mut req = request(BOB.id);
    req["ting_session_id"] = json!("recv_");
    assert_eq!(
        send(&s, room.id, req).await.1["error"]["code"],
        "invalid_invitation"
    );
    assert!(ting.data.lock().unwrap().sends.is_empty());
    assert!(s.accounts.proofs().is_empty());
}

#[tokio::test]
async fn dead_or_mismatched_target_never_falls_back_and_preferences_survive() {
    let ting = FakeTing::start().await;
    let s = TestServer::start_with(|c| c.ting_backend_url = Some(ting.url.clone())).await;
    let room = s
        .create_room(&ALICE, json!({"join":{"mode":"everyone"}}))
        .await;
    for target in ["recv_gone", "recv_wrong_account"] {
        let mut req = request(BOB.id);
        req["ting_session_id"] = json!(target);
        assert_eq!(
            send(&s, room.id, req).await.1["error"]["code"],
            "ting_session_not_found"
        );
    }
    assert_eq!(ting.data.lock().unwrap().sends.len(), 2);
    for mode in ["silent", "blocked"] {
        ting.data.lock().unwrap().mode = mode.into();
        let (status, receipt) = send(&s, room.id, request(BOB.id)).await;
        assert_eq!(status, StatusCode::OK);
        if mode == "silent" {
            assert_eq!(receipt["notification"]["silent"], true);
        } else {
            assert_eq!(receipt["notification"]["status"], "blocked");
        }
    }
    assert!(
        ting.data.lock().unwrap().sends[2]
            .get("session_id")
            .is_none()
    );
}

#[tokio::test]
async fn uncertain_answer_is_retried_with_original_bytes_and_revocation_blocks_new_sends() {
    let ting = FakeTing::start().await;
    let s = TestServer::start_with(|c| c.ting_backend_url = Some(ting.url.clone())).await;
    let room = s
        .create_room(&ALICE, json!({"join":{"mode":"everyone"}}))
        .await;
    let req = request(BOB.id);
    ting.data.lock().unwrap().mode = "lost_response".into();
    assert_eq!(
        send(&s, room.id, req.clone()).await.1["error"]["code"],
        "ting_unavailable"
    );
    ting.data.lock().unwrap().mode.clear();
    assert_eq!(send(&s, room.id, req).await.0, StatusCode::OK);
    assert_eq!(ting.data.lock().unwrap().accepted.len(), 1);
    s.patch(
        &format!("/v1/rooms/{}", room.id),
        &ALICE,
        json!({"join":{"mode":"only","accounts":[]}}),
    )
    .await;
    assert_eq!(
        send(&s, room.id, request(BOB.id)).await.1["error"]["code"],
        "recipient_cannot_join"
    );
    assert_eq!(ting.data.lock().unwrap().sends.len(), 2);
}

#[tokio::test]
async fn recipient_enable_uses_only_callers_delegated_token_and_disabled_is_explicit() {
    let ting = FakeTing::start().await;
    let s = TestServer::start_with(|c| c.ting_backend_url = Some(ting.url.clone())).await;
    let token = s.token(&BOB);
    assert_eq!(
        s.api(
            reqwest::Method::POST,
            "/v1/notifications/enable",
            Some(&token),
            Some(json!({"for":ALICE.id}))
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(
        ting.data.lock().unwrap().subscriptions[0]["for"],
        BOB.uuid.to_string()
    );
    let proofs = s.accounts.proofs();
    assert_eq!(proofs[0]["subject_token"], token);
    assert_eq!(proofs[0]["scopes"], json!(["subscriptions.register"]));
    let disabled = TestServer::start().await;
    assert_eq!(
        disabled.get("/v1/notifications", &BOB).await.1["enabled"],
        false
    );
    assert_eq!(
        disabled
            .api(
                reqwest::Method::POST,
                "/v1/notifications/enable",
                Some(&disabled.token(&BOB)),
                None
            )
            .await
            .1["error"]["code"],
        "notifications_unavailable"
    );
}

#[tokio::test]
async fn team_invitations_use_current_roster_policy_and_per_account_retry_keys() {
    let ting = FakeTing::start().await;
    let context = json!({"account_uuid":ALICE.uuid,"organizations":[{"org_id":"studio","name":"Studio","capabilities":{"admin":true,"owner":true}}],
        "groups":["organization:studio"],"share_targets":[{"type":"team","org_id":"studio","id":"studio/design","name":"Design"}]});
    let settings = json!({"mode":"everywhere","apps":[],"extra_apps":[],"excluded_apps":[]});
    let blocked =
        json!({"excluded_apps":["silicon-stream"],"mode":"everywhere","apps":[],"extra_apps":[]});
    let members = [ALICE.uuid, BOB.uuid, CAROL.uuid, MALLORY.uuid];
    let roster = json!({"capabilities":{"admin":true},"org":{"org_id":"studio","settings":settings},
        "teams":[{"id":"design","members":members,"settings":settings}],
        "members":members.iter().map(|id|json!({"uuid":id,"effective_admin":*id==ALICE.uuid,"settings":if *id==MALLORY.uuid {&blocked} else {&settings},"removed_at":null})).collect::<Vec<_>>()});
    let app = Router::new()
        .route(
            "/v1/integrations/silicon-stream/me",
            get(|| async move { Json(context) }),
        )
        .route(
            "/v1/integrations/silicon-stream/orgs/studio",
            get(|| async move { Json(roster) }),
        );
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let org = format!("http://{}", tcp.local_addr().unwrap());
    let fixture = tokio::spawn(async move { axum::serve(tcp, app).await.unwrap() });
    let server = TestServer::start_with(|c| {
        c.ting_backend_url = Some(ting.url.clone());
        c.organizations_backend_url = org;
    })
    .await;
    let room = server
        .create_room(
            &ALICE,
            json!({"organization":{"id":"studio","teams":{"design":"read"}}}),
        )
        .await;
    let message = request("team:studio/design");
    let (status, answer) = send(&server, room.id, message.clone()).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["notification"]["status"], "complete");
    let sent = answer["notification"]["recipients"].as_array().unwrap();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(
        |r| r["recipient"] == BOB.uuid.to_string() || r["recipient"] == CAROL.uuid.to_string()
    ));
    assert_eq!(send(&server, room.id, message).await.1, answer);
    assert_eq!(ting.data.lock().unwrap().accepted.len(), 2);
    assert_eq!(send(&server, room.id, request(MALLORY.id)).await.0, 403);
    assert_eq!(
        send(&server, room.id, request("team:studio/other")).await.0,
        422
    );
    server.stop().await;
    fixture.abort();
}
