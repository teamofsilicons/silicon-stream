//! Test harness: a fake Silicon Accounts on 127.0.0.1 that speaks what the CLI and the server
//! use (SLT exchange, Silicon login + short-lived tokens, device flow, keyed refresh with
//! recovery, revoke, JWKS, account lookups), minting EdDSA access tokens a real
//! `stream-server` accepts. It runs on its own thread, so tests can drive the CLI binary
//! with blocking `assert_cmd`.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Form, Path as UrlPath, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};

pub const SECRET: &str = "sa_app_test_secret";
pub const STK: &str = "stk-0123456789ab";

#[derive(Debug, PartialEq, Eq)]
pub struct User {
    pub uuid: &'static str,
    pub id: &'static str,
    pub kind: &'static str,
}

pub const ALICE: User = User {
    uuid: "550e8400-e29b-41d4-a716-446655440000",
    id: "si:alice",
    kind: "silicon",
};
pub const BOB: User = User {
    uuid: "6f1c2a7e-3b9d-4c55-9e1a-2d4f8b7c6a01",
    id: "c:bob",
    kind: "carbon",
};
pub const MALLORY: User = User {
    uuid: "0d0d0d0d-0000-4000-8000-00000000bad1",
    id: "si:mallory",
    kind: "silicon",
};
const USERS: [&User; 3] = [&ALICE, &BOB, &MALLORY];

/// What the fake saw.
#[derive(Debug, Default, Clone)]
pub struct Log {
    /// Each refresh request: (refresh token, Idempotency-Key).
    pub refreshes: Vec<(String, Option<String>)>,
    pub revoked: Vec<String>,
    pub device_polls: u32,
    pub silicon_logins: u32,
}

struct Family {
    user: &'static User,
    /// Spent: the key it was spent with and the reply it got (for recovery).
    spent: Option<(Option<String>, Value)>,
}

struct Inner {
    url: Mutex<String>,
    key: EncodingKey,
    jwks: Value,
    lifetime: AtomicI64,
    counter: AtomicU64,
    slts: Mutex<HashMap<String, &'static User>>,
    refresh: Mutex<HashMap<String, Family>>,
    lose_next_reply: AtomicBool,
    log: Mutex<Log>,
}

/// The issuer the fake names. As in production it is not the address programs call.
const ISSUER: &str = "https://accounts.example";

#[derive(Clone)]
pub struct FakeAccounts {
    pub url: String,
    inner: Arc<Inner>,
}

fn oauth_error(status: StatusCode, error: &str, description: &str) -> Response {
    (
        status,
        Json(json!({"error": error, "error_description": description})),
    )
        .into_response()
}

fn summary(user: &User) -> Value {
    json!({"uuid": user.uuid, "kind": user.kind, "id": user.id, "display_name": user.id,
           "pfp_url": "", "status": "active"})
}

impl FakeAccounts {
    pub fn start() -> Self {
        let signing = SigningKey::from_bytes(&[7; 32]);
        let der = signing.to_pkcs8_der().unwrap();
        let x = URL_SAFE_NO_PAD.encode(signing.verifying_key().as_bytes());
        let inner = Arc::new(Inner {
            url: Mutex::new(String::new()),
            key: EncodingKey::from_ed_der(der.as_bytes()),
            jwks: json!({"keys": [{"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "k1", "x": x}]}),
            lifetime: AtomicI64::new(1800),
            counter: AtomicU64::new(1),
            slts: Mutex::new(HashMap::new()),
            refresh: Mutex::new(HashMap::new()),
            lose_next_reply: AtomicBool::new(false),
            log: Mutex::new(Log::default()),
        });
        let (tx, rx) = std::sync::mpsc::channel();
        let state = inner.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                *state.url.lock().unwrap() = url.clone();
                tx.send(url).unwrap();
                axum::serve(listener, router(state)).await.unwrap();
            });
        });
        let url = rx.recv().unwrap();
        Self { url, inner }
    }

    /// A single-use short-lived token for `user`.
    pub fn slt(&self, user: &'static User) -> String {
        let n = self.inner.counter.fetch_add(1, Ordering::Relaxed);
        let slt = format!("slt_test_{n}_{}", user.id.replace(':', "_"));
        self.inner.slts.lock().unwrap().insert(slt.clone(), user);
        slt
    }

    /// How long new access tokens last (default 1800 s).
    pub fn set_lifetime(&self, secs: i64) {
        self.inner.lifetime.store(secs, Ordering::Relaxed);
    }

    /// The next refresh is committed but its answer is lost (HTTP 500).
    pub fn lose_next_refresh_reply(&self) {
        self.inner.lose_next_reply.store(true, Ordering::Relaxed);
    }

    /// Ends every sign-in (as if revoked on the account site).
    pub fn revoke_all(&self) {
        self.inner.refresh.lock().unwrap().clear();
    }

    pub fn log(&self) -> Log {
        self.inner.log.lock().unwrap().clone()
    }

    pub fn mint(&self, user: &User, exp_in: i64) -> String {
        mint(&self.inner, user, exp_in)
    }
}

fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

fn mint(inner: &Inner, user: &User, exp_in: i64) -> String {
    let now = now();
    // A jti, so two tokens minted in the same second differ (Ed25519 is deterministic).
    let jti = inner.counter.fetch_add(1, Ordering::Relaxed);
    let claims = json!({
        "iss": ISSUER, "sub": user.uuid, "aud": "silicon-stream", "exp": now + exp_in,
        "iat": now, "nbf": now - 5, "kind": user.kind, "id": user.id, "jti": jti.to_string(),
        "mid": format!("silicon-stream:{}", user.uuid), "fid": "f1",
    });
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some("k1".to_owned());
    jsonwebtoken::encode(&header, &claims, &inner.key).unwrap()
}

/// A fresh app sign-in (or rotation) for `user`: a token response with a new refresh token.
fn tokens(inner: &Inner, user: &'static User) -> Value {
    let lifetime = inner.lifetime.load(Ordering::Relaxed);
    let n = inner.counter.fetch_add(1, Ordering::Relaxed);
    let refresh = format!("sar_test_{n}");
    inner
        .refresh
        .lock()
        .unwrap()
        .insert(refresh.clone(), Family { user, spent: None });
    json!({
        "access_token": mint(inner, user, lifetime),
        "token_type": "Bearer",
        "expires_in": lifetime,
        "refresh_token": refresh,
        "refresh_token_expires_at": "2029-03-25T02:56:36.117Z",
        "membership_id": format!("silicon-stream:{}", user.uuid),
        "account": {"uuid": user.uuid, "membership_id": format!("silicon-stream:{}", user.uuid),
                    "kind": user.kind, "id": user.id, "display_name": format!("{} (test)", user.id), "pfp_url": ""},
    })
}

fn router(state: Arc<Inner>) -> Router {
    Router::new()
        .route("/v1/oauth/introspect", axum::routing::post(|headers: HeaderMap, axum::Form(body): axum::Form<std::collections::HashMap<String,String>>| async move {
                assert!(app_auth_ok(&headers));

                let claims: Value = body.get("token").and_then(|t| t.split('.').nth(1))
                    .and_then(|p| URL_SAFE_NO_PAD.decode(p).ok())
                    .and_then(|p| serde_json::from_slice(&p).ok()).unwrap_or(Value::Null);
                Json(json!({"active": claims["sub"].is_string(), "sub":claims["sub"], "client_id":claims["aud"], "token_type":"access_token", "exp":claims["exp"]}))
            }))
            .route(
            "/.well-known/openid-configuration",
            get(|State(s): State<Arc<Inner>>| async move {
                let me = s.url.lock().unwrap().clone();
                Json(json!({"issuer": ISSUER, "authorization_endpoint": format!("{ISSUER}/authorize"),
                            "token_endpoint": format!("{me}/v1/oauth/token"),
                            "jwks_uri": format!("{me}/.well-known/jwks.json")}))
            }),
        )
            .route(
            "/.well-known/jwks.json",
            get(|State(s): State<Arc<Inner>>| async move { Json(s.jwks.clone()) }),
        )
        .route("/v1/accounts/by-id/{id}", get(lookup_by_id))
        .route("/v1/accounts/{uuid}", get(lookup))
        .route("/v1/oauth/token", post(token))
        .route("/v1/oauth/revoke", post(revoke))
        .route("/v1/device/authorize", post(device_authorize))
        .route("/v1/silicons/login", post(silicon_login))
        .route("/v1/me/short-lived-tokens", post(short_lived_token))
        .with_state(state)
}

fn app_auth_ok(headers: &HeaderMap) -> bool {
    let expected = format!(
        "Basic {}",
        STANDARD.encode(format!("silicon-stream:{SECRET}"))
    );
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == expected)
}

fn account_answer(headers: &HeaderMap, user: Option<&User>) -> Response {
    if !app_auth_ok(headers) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": {"code": "invalid_client", "message": "Bad app credentials."}})),
        )
            .into_response();
    }
    match user {
        Some(user) => Json(summary(user)).into_response(),
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({"error": {"code": "not_found", "message": "No such account."}})),
        )
            .into_response(),
    }
}

async fn lookup_by_id(headers: HeaderMap, UrlPath(id): UrlPath<String>) -> Response {
    account_answer(&headers, USERS.iter().copied().find(|u| u.id == id))
}

async fn lookup(headers: HeaderMap, UrlPath(uuid): UrlPath<String>) -> Response {
    account_answer(&headers, USERS.iter().copied().find(|u| u.uuid == uuid))
}

async fn token(
    State(s): State<Arc<Inner>>,
    headers: HeaderMap,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    if form.get("client_id").map(String::as_str) != Some("silicon-stream") {
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "invalid_client",
            "Unknown client.",
        );
    }
    let field = |k: &str| form.get(k).cloned().unwrap_or_default();
    match field("grant_type").as_str() {
        "urn:silicon:params:oauth:grant-type:slt" | "slt" => {
            let user = s.slts.lock().unwrap().remove(&field("slt"));
            match user {
                Some(user) => Json(tokens(&s, user)).into_response(),
                None => oauth_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_grant",
                    "The short-lived token is unknown, used or expired.",
                ),
            }
        }
        "refresh_token" => {
            let presented = field("refresh_token");
            let key = headers
                .get("idempotency-key")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            s.log
                .lock()
                .unwrap()
                .refreshes
                .push((presented.clone(), key.clone()));
            let mut families = s.refresh.lock().unwrap();
            let Some(family) = families.get_mut(&presented) else {
                return oauth_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_grant",
                    "The refresh token is not known to Silicon Accounts.",
                );
            };
            if let Some((spent_key, reply)) = &family.spent {
                if key.is_some() && spent_key == &key {
                    // A recognized retry: the committed reply again.
                    return Json(reply.clone()).into_response();
                }
                families.clear();
                return oauth_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_grant",
                    "This refresh token was already used once; the sign-in is now revoked.",
                );
            }
            let user = family.user;
            drop(families);
            let reply = tokens(&s, user);
            if let Some(family) = s.refresh.lock().unwrap().get_mut(&presented) {
                family.spent = Some((key, reply.clone()));
            }
            if s.lose_next_reply.swap(false, Ordering::Relaxed) {
                return (StatusCode::INTERNAL_SERVER_ERROR, "lost").into_response();
            }
            Json(reply).into_response()
        }
        "urn:ietf:params:oauth:grant-type:device_code" => {
            let polls = {
                let mut log = s.log.lock().unwrap();
                log.device_polls += 1;
                log.device_polls
            };
            if field("device_code") != "sad_test" {
                return oauth_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_grant",
                    "Unknown device code.",
                );
            }
            if polls < 2 {
                return oauth_error(
                    StatusCode::BAD_REQUEST,
                    "authorization_pending",
                    "Not approved yet.",
                );
            }
            Json(tokens(&s, &BOB)).into_response()
        }
        other => oauth_error(
            StatusCode::BAD_REQUEST,
            "unsupported_grant_type",
            &format!("{other} is not supported here."),
        ),
    }
}

async fn revoke(
    State(s): State<Arc<Inner>>,
    Form(form): Form<HashMap<String, String>>,
) -> Response {
    let token = form.get("token").cloned().unwrap_or_default();
    s.refresh.lock().unwrap().remove(&token);
    s.log.lock().unwrap().revoked.push(token);
    StatusCode::OK.into_response()
}

async fn device_authorize(State(s): State<Arc<Inner>>, Json(body): Json<Value>) -> Response {
    if body["client_id"] != "silicon-stream" {
        return oauth_error(
            StatusCode::UNAUTHORIZED,
            "invalid_client",
            "Unknown client.",
        );
    }
    let url = s.url.lock().unwrap().clone();
    Json(json!({
        "device_code": "sad_test",
        "user_code": "WDJB-MJHT",
        "verification_uri": format!("{url}/device"),
        "verification_uri_complete": format!("{url}/device?code=WDJB-MJHT"),
        "expires_in": 600,
        "interval": 1,
    }))
    .into_response()
}

async fn silicon_login(State(s): State<Arc<Inner>>, Json(body): Json<Value>) -> Response {
    s.log.lock().unwrap().silicon_logins += 1;
    if body["id"] != ALICE.id || body["stk"] != STK {
        return (
            StatusCode::UNAUTHORIZED,
            Json(
                json!({"error": {"code": "invalid_credentials", "message": "Wrong si:id or STK."}}),
            ),
        )
            .into_response();
    }
    Json(
        json!({"access_token": "fp_access_alice", "token_type": "Bearer", "expires_in": 1800,
                "refresh_token": "sar_first_party_alice"}),
    )
    .into_response()
}

async fn short_lived_token(
    State(s): State<Arc<Inner>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let ok = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "Bearer fp_access_alice");
    if !ok || body["app_id"] != "silicon-stream" {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": {"code": "unauthorized", "message": "No."}})),
        )
            .into_response();
    }
    let n = s.counter.fetch_add(1, Ordering::Relaxed);
    let slt = format!("slt_minted_{n}");
    s.slts.lock().unwrap().insert(slt.clone(), &ALICE);
    Json(json!({"slt": slt, "app_id": "silicon-stream", "expires_at": "2099-01-01T00:00:00.000Z"}))
        .into_response()
}

/// The CLI binary with a private home and the given URLs.
pub fn cli(home: &Path, api_url: &str, accounts_url: &str) -> assert_cmd::Command {
    let mut cmd = assert_cmd::Command::cargo_bin("silicon-stream").unwrap();
    cmd.env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("SILICON_HOME", home)
        .env("SILICON_STREAM_BACKEND_URL", api_url)
        .env("SILICON_ACCOUNTS_BACKEND_URL", accounts_url)
        .timeout(std::time::Duration::from_secs(60));
    cmd
}

pub fn json_of(output: &[u8]) -> Value {
    serde_json::from_slice(output)
        .unwrap_or_else(|e| panic!("not JSON ({e}): {}", String::from_utf8_lossy(output)))
}

pub fn session_file(home: &Path) -> std::path::PathBuf {
    home.join(".stream").join("session.json")
}

pub fn read_session(home: &Path) -> Value {
    json_of(&std::fs::read(session_file(home)).unwrap())
}
