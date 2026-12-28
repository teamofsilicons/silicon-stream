//! The HTTP API against a small axum mock: requests (paths, auth, bodies, query) and how
//! replies and failures map to `Error`.

// Helper functions in integration tests are not covered by clippy.toml's allow-unwrap-in-tests.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes as Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use serde_json::{Value, json};
use silicon_stream::proto::{ALPN_STR, WS_PATH};
use silicon_stream::{
    AccountKind, AccountRef, CreateRoom, Error, Meta, Mode, QuicInfo, Room, RoomLive, Rule,
    ServerLimits, StreamClient, UpdateRoom, Uuid,
};
use time::macros::datetime;

const ROOM: &str = "0192f3a0-7c41-7d2e-9a8b-3c4d5e6f7a8b";
const ALICE: &str = "550e8400-e29b-41d4-a716-446655440000";

#[derive(Debug, Clone)]
struct Seen {
    method: String,
    path: String,
    auth: Option<String>,
    content_type: Option<String>,
    query: Value,
    body: Body,
}

#[derive(Clone, Default)]
struct Mock {
    seen: Arc<Mutex<Vec<Seen>>>,
}

impl Mock {
    fn last(&self) -> Seen {
        self.seen.lock().unwrap().last().cloned().unwrap()
    }
}

fn alice() -> AccountRef {
    AccountRef {
        uuid: Uuid::parse_str(ALICE).unwrap().into(),
        id: "si:alice".into(),
        kind: AccountKind::Silicon,
    }
}

fn room(name: &str, live: RoomLive) -> Room {
    Room {
        organization: None,
        id: Uuid::parse_str(ROOM).unwrap(),
        name: name.into(),
        owner: alice(),
        join: Rule::Everyone,
        send: Rule::Everyone,
        created_at: datetime!(2026-10-31 12:00 UTC),
        updated_at: datetime!(2026-10-31 12:00 UTC),
        live,
    }
}

fn counts() -> RoomLive {
    RoomLive::Counts {
        members: 0,
        tracks: 0,
    }
}

fn meta() -> Meta {
    Meta {
        app_id: "silicon-stream".into(),
        version: "0.1.0".into(),
        quic: QuicInfo {
            host: "localhost".into(),
            port: 8781,
            alpn: ALPN_STR.into(),
            enabled: true,
        },
        ws_path: WS_PATH.into(),
        accounts_url: "http://127.0.0.1:9".into(),
        limits: ServerLimits::default(),
    }
}

fn error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        axum::Json(json!({"error": {"code": code, "message": message}})),
    )
        .into_response()
}

fn record(
    mock: &Mock,
    method: &str,
    path: String,
    headers: &HeaderMap,
    query: Value,
    body: Body,
) -> Option<String> {
    let header = |name: &str| headers.get(name).map(|v| v.to_str().unwrap().to_owned());
    let auth = header("authorization");
    mock.seen.lock().unwrap().push(Seen {
        method: method.into(),
        path,
        auth: auth.clone(),
        content_type: header("content-type"),
        query,
        body,
    });
    auth
}

/// `Bearer good` is signed in; `Bearer html` gets a non-JSON 502; `Bearer garbage` gets a
/// 200 that is not JSON; `Bearer slow` waits 2 s.
async fn gate(auth: Option<String>) -> Result<(), Box<Response>> {
    match auth.as_deref() {
        Some("Bearer good") => Ok(()),
        Some("Bearer html") => Err(Box::new(
            (StatusCode::BAD_GATEWAY, "<html>bad gateway</html>").into_response(),
        )),
        Some("Bearer garbage") => Err(Box::new((StatusCode::OK, "not json").into_response())),
        Some("Bearer slow") => {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(())
        }
        _ => Err(Box::new(error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "The access token is missing or expired.",
        ))),
    }
}

async fn serve(mock: Mock) -> String {
    let app = Router::new()
        .route(
            "/v1/meta",
            get(|State(m): State<Mock>, h: HeaderMap| async move {
                record(&m, "GET", "/v1/meta".into(), &h, Value::Null, Body::new());
                axum::Json(meta())
            }),
        )
        .route(
            "/v1/me",
            get(|State(m): State<Mock>, h: HeaderMap| async move {
                let auth = record(&m, "GET", "/v1/me".into(), &h, Value::Null, Body::new());
                if let Err(r) = gate(auth).await {
                    return *r;
                }
                axum::Json(alice()).into_response()
            }),
        )
        .route(
            "/v1/rooms",
            post(|State(m): State<Mock>, h: HeaderMap, body: Body| async move {
                let auth = record(&m, "POST", "/v1/rooms".into(), &h, Value::Null, body.clone());
                if let Err(r) = gate(auth).await {
                    return *r;
                }
                let req: CreateRoom = serde_json::from_slice(&body).unwrap();
                let name = req.name.unwrap_or_default();
                (StatusCode::CREATED, axum::Json(room(&name, counts()))).into_response()
            })
            .get(|State(m): State<Mock>, h: HeaderMap| async move {
                let auth = record(&m, "GET", "/v1/rooms".into(), &h, Value::Null, Body::new());
                if let Err(r) = gate(auth).await {
                    return *r;
                }
                axum::Json(json!({"rooms": [room("demo", counts())]})).into_response()
            }),
        )
        .route(
            "/v1/rooms/{room}",
            get(
                |State(m): State<Mock>, Path(id): Path<String>, h: HeaderMap| async move {
                    let auth = record(&m, "GET", format!("/v1/rooms/{id}"), &h, Value::Null, Body::new());
                    if let Err(r) = gate(auth).await {
                        return *r;
                    }
                    if id != ROOM {
                        return error(StatusCode::NOT_FOUND, "not_found", "No such room.");
                    }
                    let live = RoomLive::Full {
                        members: vec![],
                        tracks: vec![],
                    };
                    axum::Json(room("demo", live)).into_response()
                },
            )
            .patch(
                |State(m): State<Mock>, Path(id): Path<String>, h: HeaderMap, body: Body| async move {
                    let auth = record(&m, "PATCH", format!("/v1/rooms/{id}"), &h, Value::Null, body.clone());
                    if let Err(r) = gate(auth).await {
                        return *r;
                    }
                    let patch: UpdateRoom = serde_json::from_slice(&body).unwrap();
                    axum::Json(room(&patch.name.unwrap_or_default(), counts())).into_response()
                },
            )
            .delete(
                |State(m): State<Mock>, Path(id): Path<String>, h: HeaderMap| async move {
                    let auth = record(&m, "DELETE", format!("/v1/rooms/{id}"), &h, Value::Null, Body::new());
                    if let Err(r) = gate(auth).await {
                        return *r;
                    }
                    if id != ROOM {
                        return error(StatusCode::FORBIDDEN, "forbidden", "Only the owner may delete the room.");
                    }
                    StatusCode::NO_CONTENT.into_response()
                },
            ),
        )
        .route(
            "/v1/rooms/{room}/send",
            post(
                |State(m): State<Mock>,
                 Path(id): Path<String>,
                 Query(q): Query<std::collections::HashMap<String, String>>,
                 h: HeaderMap,
                 body: Body| async move {
                    let query = serde_json::to_value(&q).unwrap();
                    let auth = record(&m, "POST", format!("/v1/rooms/{id}/send"), &h, query, body.clone());
                    if let Err(r) = gate(auth).await {
                        return *r;
                    }
                    if body.len() > 10 {
                        return error(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", "The frame is above max_frame_bytes.");
                    }
                    (StatusCode::ACCEPTED, axum::Json(json!({"delivered_to": 2, "track": 4}))).into_response()
                },
            ),
        )
        .with_state(mock);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

fn client(url: &str, token: &str) -> StreamClient {
    StreamClient::builder()
        .api_url(url)
        .access_token(token)
        .timeout(Duration::from_millis(500))
        .build()
        .unwrap()
}

#[tokio::test]
async fn rooms_round_trip() {
    let mock = Mock::default();
    let url = serve(mock.clone()).await;
    let c = client(&format!("{url}/"), "good");

    let meta = c.meta().await.unwrap();
    assert_eq!(meta.quic.alpn, ALPN_STR);
    assert_eq!(mock.last().auth, None, "meta needs no token");

    assert_eq!(c.me().await.unwrap(), alice());
    assert_eq!(mock.last().auth.as_deref(), Some("Bearer good"));

    let created = c
        .create_room(&CreateRoom {
            name: Some("demo".into()),
            join: Some(Rule::only(["si:bob".to_string()])),
            send: None,
        })
        .await
        .unwrap();
    assert_eq!(created.name, "demo");
    let seen = mock.last();
    assert_eq!(
        (seen.method.as_str(), seen.path.as_str()),
        ("POST", "/v1/rooms")
    );
    assert_eq!(seen.content_type.as_deref(), Some("application/json"));
    assert_eq!(
        serde_json::from_slice::<Value>(&seen.body).unwrap(),
        json!({"name": "demo", "join": {"mode": "only", "accounts": ["si:bob"]}})
    );

    let rooms = c.list_rooms().await.unwrap();
    assert_eq!(rooms.len(), 1);
    assert_eq!(rooms[0].live.member_count(), 0);

    let id = created.id;
    let got = c.get_room(id).await.unwrap();
    assert!(matches!(got.live, RoomLive::Full { .. }));

    let patched = c
        .update_room(
            id,
            &UpdateRoom {
                name: Some("renamed".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(patched.name, "renamed");
    assert_eq!(
        serde_json::from_slice::<Value>(&mock.last().body).unwrap(),
        json!({"name": "renamed"})
    );

    c.delete_room(id).await.unwrap();
    assert_eq!(mock.last().method, "DELETE");
}

#[tokio::test]
async fn send_http_builds_the_request() {
    let mock = Mock::default();
    let url = serve(mock.clone()).await;
    let c = client(&url, "good");
    let room = Uuid::parse_str(ROOM).unwrap();

    let receipt = c
        .send_http(room, "chat", Mode::Lossy, "text/plain", "hi")
        .await
        .unwrap();
    assert_eq!((receipt.delivered_to, receipt.track), (2, 4));
    let seen = mock.last();
    assert_eq!(seen.path, format!("/v1/rooms/{ROOM}/send"));
    assert_eq!(seen.query, json!({"track": "chat", "mode": "lossy"}));
    assert_eq!(seen.content_type.as_deref(), Some("text/plain"));
    assert_eq!(&seen.body[..], b"hi");

    c.send_http(room, "bin", Mode::Reliable, None, vec![1u8, 2])
        .await
        .unwrap();
    let seen = mock.last();
    assert_eq!(seen.query, json!({"track": "bin", "mode": "reliable"}));
    assert_eq!(seen.content_type, None);

    let too_big = c
        .send_http(room, "chat", Mode::Reliable, None, vec![0u8; 11])
        .await
        .unwrap_err();
    assert_eq!(too_big.status(), Some(413));
    assert_eq!(too_big.code(), "payload_too_large");

    // checked locally, never sent
    let before = mock.seen.lock().unwrap().len();
    let bad = c
        .send_http(room, "no spaces", Mode::Reliable, None, "x")
        .await
        .unwrap_err();
    assert_eq!(bad.code(), "invalid_track_name");
    let bad = c
        .send_http(room, "chat", Mode::Reliable, "tab\there", "x")
        .await
        .unwrap_err();
    assert_eq!(bad.code(), "invalid_content_type");
    assert_eq!(mock.seen.lock().unwrap().len(), before);
}

#[tokio::test]
async fn api_errors_are_typed() {
    let mock = Mock::default();
    let url = serve(mock.clone()).await;

    let signed_out = client(&url, "expired").me().await.unwrap_err();
    assert!(signed_out.is_signed_out(), "{signed_out:?}");
    assert_eq!(signed_out.status(), Some(401));
    assert_eq!(
        signed_out.message(),
        "The access token is missing or expired."
    );
    assert!(signed_out.hint().is_some());

    let c = client(&url, "good");
    let missing = c.get_room(Uuid::new_v4()).await.unwrap_err();
    assert!(missing.is_not_found());
    assert!(matches!(
        missing,
        Error::Api {
            status: Some(404),
            ..
        }
    ));

    let forbidden = c.delete_room(Uuid::new_v4()).await.unwrap_err();
    assert_eq!(
        (forbidden.code(), forbidden.status()),
        ("forbidden", Some(403))
    );

    let html = client(&url, "html").list_rooms().await.unwrap_err();
    assert_eq!((html.code(), html.status()), ("internal", Some(502)));
    assert!(html.message().contains("bad gateway"), "{}", html.message());

    let garbage = client(&url, "garbage").me().await.unwrap_err();
    assert!(matches!(garbage, Error::Protocol { .. }), "{garbage:?}");

    let slow = client(&url, "slow").me().await.unwrap_err();
    assert!(
        matches!(
            slow,
            Error::Timeout {
                what: "HTTP request",
                ..
            }
        ),
        "{slow:?}"
    );
    assert!(slow.is_transport());

    // invalid input is caught before sending
    let before = mock.seen.lock().unwrap().len();
    let bad = c
        .create_room(&CreateRoom {
            join: Some(Rule::only(["@bob".to_string()])),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(bad.code(), "invalid_account");
    assert_eq!(mock.seen.lock().unwrap().len(), before);
}

#[tokio::test]
async fn missing_token_and_unreachable_server() {
    let url = serve(Mock::default()).await;
    let anonymous = StreamClient::builder().api_url(&url).build().unwrap();
    anonymous.meta().await.unwrap();
    let e = anonymous.me().await.unwrap_err();
    assert!(e.is_signed_out());
    assert_eq!(e.code(), silicon_stream::NO_TOKEN);
    let e = anonymous
        .join(Uuid::new_v4(), Default::default())
        .await
        .unwrap_err();
    assert_eq!(e.code(), silicon_stream::NO_TOKEN);

    // a port nothing listens on
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let e = client(&dead, "good").me().await.unwrap_err();
    assert!(matches!(e, Error::Transport { .. }), "{e:?}");
    assert!(e.is_transport());
    assert!(e.message().contains(&dead), "{}", e.message());
}
