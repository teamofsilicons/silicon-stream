//! Test harness: a fake Silicon Accounts (JWKS + lookups, checked by the real
//! silicon-accounts-client code paths), EdDSA tokens minted for it, the real server on
//! 127.0.0.1:0 ports, a minimal QUIC client built from stream-proto + quinn, and a
//! WebSocket client (tokio-tungstenite).

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use futures::{SinkExt, StreamExt};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use serde_json::{Value, json};
use silicon_accounts_client::{Jwk, Jwks};
use silicon_stream_proto::{
    ALPN, ClientMsg, Frame, Mode, Room, ServerMsg, Token, TrackInfo, UniHeader, Welcome,
    decode_control_text, decode_datagram, decode_ws_frame, encode_control_text, encode_datagram,
    encode_ws_frame, read_control, read_uni_header, write_control, write_lossy_stream,
};
use silicon_stream_server::{AppSecret, Config, RunningServer};
use tokio::sync::mpsc;
use uuid::Uuid;

pub const SECRET: &str = "sa_app_test_secret";
pub const WAIT: Duration = Duration::from_secs(5);
/// How long a hello may wait for its answer: until the time of a copy that died is over.
const FIRST_ANSWER: Duration = Duration::from_secs(12);
/// So many tests with Postgres run at once. Each has up to two servers, and a computer has only
/// so many open files, Postgres only so many connections.
static PLACES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

pub struct User {
    pub uuid: Uuid,
    pub id: &'static str,
    pub kind: &'static str,
}

pub const ALICE: User = User {
    uuid: Uuid::from_u128(0x550e8400_e29b_41d4_a716_446655440000),
    id: "si:alice",
    kind: "silicon",
};
pub const BOB: User = User {
    uuid: Uuid::from_u128(0x6f1c2a7e_3b9d_4c55_9e1a_2d4f8b7c6a01),
    id: "c:bob",
    kind: "carbon",
};
pub const CAROL: User = User {
    uuid: Uuid::from_u128(0x0c0c0c0c_0000_4000_8000_0000000ca201),
    id: "c:carol",
    kind: "carbon",
};
pub const MALLORY: User = User {
    uuid: Uuid::from_u128(0x0d0d0d0d_0000_4000_8000_00000000bad1),
    id: "si:mallory",
    kind: "silicon",
};
const USERS: [&User; 4] = [&ALICE, &BOB, &CAROL, &MALLORY];

// ---------------------------------------------------------------------------------------
// Fake Silicon Accounts
// ---------------------------------------------------------------------------------------

/// The issuer the fake names, in its discovery document and its tokens. As in production it is
/// not the address the server calls.
pub const ISSUER: &str = "https://accounts.example";

pub struct FakeAccounts {
    /// The service address.
    pub url: String,
    key: EncodingKey,
    state: Arc<FakeState>,
    task: tokio::task::JoinHandle<()>,
}

struct FakeState {
    pub introspection: std::sync::Mutex<Option<Value>>,
    introspections: AtomicUsize,
    introspection_down: AtomicBool,
    /// Accounts whose sign-ins ended.
    signed_out: std::sync::Mutex<Vec<Uuid>>,
    /// The open streams that tell about sign-outs, and whether new ones are refused.
    feeds: std::sync::Mutex<Vec<mpsc::UnboundedSender<String>>>,
    feed_down: AtomicBool,
    /// How many acknowledgements arrived.
    acknowledged: AtomicUsize,
    /// Published instead of the fake's own `jwks_uri`, when set.
    jwks_uri: std::sync::Mutex<Option<String>>,
    proofs: std::sync::Mutex<Vec<Value>>,
    jwks: std::sync::RwLock<Jwks>,
    fetches: std::sync::atomic::AtomicUsize,
    /// Added to every JWKS answer (milliseconds), to simulate a slow Silicon Accounts.
    jwks_delay_ms: std::sync::atomic::AtomicU64,
}

fn keypair(seed: u8) -> (EncodingKey, String) {
    let signing = SigningKey::from_bytes(&[seed; 32]);
    let der = signing.to_pkcs8_der().unwrap();
    let x = URL_SAFE_NO_PAD.encode(signing.verifying_key().as_bytes());
    (EncodingKey::from_ed_der(der.as_bytes()), x)
}

fn summary(user: &User) -> Value {
    json!({"uuid": user.uuid, "kind": user.kind, "id": user.id, "display_name": user.id,
           "pfp_url": "", "status": "active"})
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

fn account_answer(headers: &HeaderMap, user: Option<&User>) -> axum::response::Response {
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

impl FakeAccounts {
    pub async fn start() -> Self {
        let (key, x) = keypair(7);
        let state = Arc::new(FakeState {
            proofs: Default::default(),
            introspection: Default::default(),
            introspections: Default::default(),
            introspection_down: Default::default(),
            signed_out: Default::default(),
            feeds: Default::default(),
            feed_down: Default::default(),
            acknowledged: Default::default(),
            jwks_uri: Default::default(),
            jwks: std::sync::RwLock::new(Jwks::new(ISSUER, vec![Jwk::ed25519("k1", x)])),
            fetches: std::sync::atomic::AtomicUsize::new(0),
            jwks_delay_ms: std::sync::atomic::AtomicU64::new(0),
        });
        let app = Router::new()
            .route("/v1/oauth/introspect", axum::routing::post(|axum::extract::State(state): axum::extract::State<Arc<FakeState>>, headers: HeaderMap, axum::Form(body): axum::Form<std::collections::HashMap<String,String>>| async move {
                assert!(app_auth_ok(&headers));
                state.introspections.fetch_add(1, Ordering::SeqCst);
                if state.introspection_down.load(Ordering::SeqCst) { return Err(StatusCode::SERVICE_UNAVAILABLE); }
                if let Some(answer) = state.introspection.lock().unwrap().clone() { return Ok(Json(answer)); }
                let claims: Value = body.get("token").and_then(|t| t.split('.').nth(1))
                    .and_then(|p| URL_SAFE_NO_PAD.decode(p).ok())
                    .and_then(|p| serde_json::from_slice(&p).ok()).unwrap_or(Value::Null);
                let ended = state.signed_out.lock().unwrap().iter().any(|who| claims["sub"] == json!(who));
                if ended { return Ok(Json(json!({"active":false}))); }
                Ok(Json(json!({"active": claims["sub"].is_string(), "sub":claims["sub"], "client_id":claims["aud"], "token_type":"access_token", "exp":claims["exp"]})))
            }))
            // Every stream is a new receiver here: it starts with a reset, and then it is ready.
            .route("/v1/events/stream", get(|State(s): State<Arc<FakeState>>, headers: HeaderMap, Query(q): Query<std::collections::HashMap<String, String>>| async move {
                assert!(app_auth_ok(&headers));
                assert_eq!(q["feed"], "sign_outs");
                if s.feed_down.load(Ordering::SeqCst) { return StatusCode::SERVICE_UNAVAILABLE.into_response(); }
                let (tx, rx) = mpsc::unbounded_channel::<String>();
                tx.send("event: reset\ndata: {}\nid: 0\n\nevent: ready\ndata: {}\n\n".to_owned()).unwrap();
                s.feeds.lock().unwrap().push(tx);
                let frames = futures::stream::unfold(rx, |mut rx| async move {
                    let frame = rx.recv().await?;
                    Some((Ok::<_, std::convert::Infallible>(frame), rx))
                });
                axum::body::Body::from_stream(frames).into_response()
            }))
            .route("/v1/events/ack", axum::routing::post(|State(s): State<Arc<FakeState>>| async move {
                s.acknowledged.fetch_add(1, Ordering::SeqCst);
                Json(json!({}))
            }))
            // The token checker reads the keys here.
            .route("/.well-known/jwks.json", get(|State(s): State<Arc<FakeState>>| async move {
                Json(s.jwks.read().unwrap().clone())
            }))
            .route("/v1/proofs/{kind}", axum::routing::post(|State(s): State<Arc<FakeState>>, headers: HeaderMap, Path(kind): Path<String>, Json(body): Json<Value>| async move {
                assert!(app_auth_ok(&headers));
                assert!(headers.contains_key("idempotency-key"));
                if body["receiving_app"] == "silicon-contacts" {
                    assert_eq!(kind, "user-verification");
                    let payload = body["subject_token"].as_str().unwrap().split('.').nth(1).unwrap();
                    let claims: Value = serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap();
                    let subject = claims["sub"].as_str().unwrap();
                    let scope = body["scopes"][0].as_str().unwrap();
                    s.proofs.lock().unwrap().push(body.clone());
                    return Json(json!({"kind":"user_verification","proof_token":format!("fixture-{scope}-{subject}"),"receiving_app":"silicon-contacts","scopes":[scope],"user":{"uuid":subject}}));
                }
                assert_eq!(body["receiving_app"], "ting");
                assert!(matches!(kind.as_str(), "app-verification" | "user-verification"));
                s.proofs.lock().unwrap().push(body.clone());
                Json(json!({"proof_token":format!("sap_test_{}",body["scopes"][0].as_str().unwrap()),"receiving_app":"ting","scopes":body["scopes"]}))
            }))
            .route(
                "/.well-known/openid-configuration",
                get(|State(s): State<Arc<FakeState>>, headers: HeaderMap| async move {
                    let me = format!("http://{}", headers["host"].to_str().unwrap());
                    let jwks_uri = s.jwks_uri.lock().unwrap().clone();
                    Json(json!({
                        "issuer": ISSUER,
                        "authorization_endpoint": format!("{ISSUER}/authorize"),
                        "token_endpoint": format!("{me}/v1/oauth/token"),
                        "jwks_uri": jwks_uri.unwrap_or_else(|| format!("{me}/keys.json")),
                    }))
                }),
            )
            // Not where the client package looks by itself: the document says where.
            .route(
                "/keys.json",
                get(|State(s): State<Arc<FakeState>>| async move {
                    s.fetches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let delay = s.jwks_delay_ms.load(std::sync::atomic::Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    Json(s.jwks.read().unwrap().clone())
                }),
            )
            .route(
                "/v1/accounts/by-id/{id}",
                get(|headers: HeaderMap, Path(id): Path<String>| async move {
                    account_answer(&headers, USERS.iter().copied().find(|u| u.id == id))
                }),
            )
            .route(
                "/v1/accounts/{uuid}",
                get(|headers: HeaderMap, Path(raw): Path<String>| async move {
                    let uuid = Uuid::try_parse(&raw).ok();
                    account_answer(
                        &headers,
                        USERS.iter().copied().find(|u| Some(u.uuid) == uuid),
                    )
                }),
            )
            .route("/v1/apps/silicon-stream/users", get(|headers: HeaderMap| async move {
                assert!(app_auth_ok(&headers)); Json(json!({"items":[]}))
            }))
            // The stream of sign-outs stays open. Nothing else does, because many tests run at once
            // and macOS allows a program 256 open files by default.
            .layer(axum::middleware::map_response(
                |mut answer: axum::response::Response| async move {
                    let close = axum::http::HeaderValue::from_static("close");
                    answer.headers_mut().insert("connection", close);
                    answer
                },
            ))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            url,
            key,
            state,
            task,
        }
    }

    /// Publishes this address for the signing keys.
    pub fn set_jwks_uri(&self, uri: &str) {
        *self.state.jwks_uri.lock().unwrap() = Some(uri.to_owned());
    }

    /// Answers every introspection with `value`.
    pub fn introspection(&self, value: Option<Value>) {
        *self.state.introspection.lock().unwrap() = value;
    }

    /// How many times the server asked whether a token is active.
    pub fn introspections(&self) -> usize {
        self.state.introspections.load(Ordering::SeqCst)
    }

    /// Makes introspection answer 503.
    pub fn introspection_down(&self, down: bool) {
        self.state.introspection_down.store(down, Ordering::SeqCst);
    }

    /// Ends the sign-ins of `user`, and says so to everybody who listens.
    pub fn sign_out(&self, user: &User) {
        self.state.signed_out.lock().unwrap().push(user.uuid);
        let data = json!({"account_uuid": user.uuid});
        let event = format!("event: signed_out\ndata: {data}\nid: 1\n\n");
        let feeds = self.state.feeds.lock().unwrap();
        for feed in feeds.iter() {
            let _ = feed.send(event.clone());
        }
    }

    /// Breaks the streams that tell about sign-outs, and refuses new ones.
    pub fn feed_down(&self, down: bool) {
        self.state.feed_down.store(down, Ordering::SeqCst);
        if down {
            self.state.feeds.lock().unwrap().clear();
        }
    }

    /// Waits until the server hears about sign-outs, which begins with the first token it checks.
    pub async fn heard(&self) {
        for _ in 0..500 {
            if self.state.acknowledged.load(Ordering::SeqCst) > 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the server does not listen for sign-outs");
    }

    pub fn proofs(&self) -> Vec<Value> {
        self.state.proofs.lock().unwrap().clone()
    }

    /// Publishes another signing key (key rotation).
    pub fn add_key(&self, kid: &str, seed: u8) {
        let (_, x) = keypair(seed);
        self.state
            .jwks
            .write()
            .unwrap()
            .keys
            .push(Jwk::ed25519(kid, x));
    }

    /// Makes every later JWKS answer take `delay`.
    pub fn delay_jwks(&self, delay: Duration) {
        let ms = u64::try_from(delay.as_millis()).unwrap();
        self.state
            .jwks_delay_ms
            .store(ms, std::sync::atomic::Ordering::SeqCst);
    }

    /// How often the JWKS was fetched.
    pub fn jwks_fetches(&self) -> usize {
        self.state.fetches.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A 10-minute token signed with the key from `seed`, announced as `kid`.
    pub fn mint_key(&self, user: &User, seed: u8, kid: &str) -> String {
        let (key, _) = keypair(seed);
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let claims = json!({"iss": ISSUER, "sub": user.uuid.to_string(), "aud": "silicon-stream",
                            "exp": now + 600, "iat": now, "kind": user.kind, "id": user.id,
                            "mid": format!("silicon-stream:{}", user.uuid), "fid": "f1"});
        let mut header = Header::new(Algorithm::EdDSA);
        header.kid = Some(kid.to_owned());
        jsonwebtoken::encode(&header, &claims, &key).unwrap()
    }

    /// A 10-minute access token for `user`.
    pub fn token(&self, user: &User) -> String {
        self.mint(user, "silicon-stream", 600, ISSUER, "k1")
    }

    pub fn mint(&self, user: &User, aud: &str, exp_in: i64, iss: &str, kid: &str) -> String {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let claims = json!({
            "iss": iss, "sub": user.uuid.to_string(), "aud": aud, "exp": now + exp_in,
            "iat": now, "nbf": now - 5, "kind": user.kind, "id": user.id,
            "mid": format!("{aud}:{}", user.uuid), "fid": "f1",
        });
        let mut header = Header::new(Algorithm::EdDSA);
        header.kid = Some(kid.to_owned());
        jsonwebtoken::encode(&header, &claims, &self.key).unwrap()
    }

    /// A token signed with a key the JWKS does not have.
    pub fn foreign_token(&self, user: &User) -> String {
        self.mint_key(user, 9, "k2")
    }
}

impl Drop for FakeAccounts {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// ---------------------------------------------------------------------------------------
// The server under test
// ---------------------------------------------------------------------------------------

pub struct TestServer {
    server: Option<RunningServer>,
    pub accounts: Arc<FakeAccounts>,
    pub base: String,
    pub quic: SocketAddr,
    pub cert_pem: String,
    pub dir: tempfile::TempDir,
    pub http: reqwest::Client,
}

pub fn test_config(accounts_url: &str, dir: &std::path::Path) -> Config {
    Config {
        http_addr: "127.0.0.1:0".parse().unwrap(),
        quic_addr: "127.0.0.1:0".parse().unwrap(),
        dev: true,
        dev_cert_out: dir.join("dev-cert.pem"),
        accounts_backend_url: accounts_url.to_owned(),
        accounts_app_secret: Some(AppSecret::new(SECRET)),
        ..Config::default()
    }
}

/// A Postgres database of its own for one test, with the tables.
///
/// `STREAM_TEST_DATABASE_URL` names a Postgres where tests may create databases, for example
/// `postgres://postgres:test@127.0.0.1:5432/postgres`.
pub struct Database {
    admin: sqlx::PgPool,
    name: String,
    pub url: String,
    /// For looking into the tables.
    pub db: sqlx::PgPool,
    _place: tokio::sync::SemaphorePermit<'static>,
}

/// What the copies of one test prove to each other with.
pub const COPY_SECRET: &str = "a-made-up-secret-for-tests-that-is-long-enough";

impl Database {
    /// `None`, with a message, when there is no Postgres to test with.
    pub async fn new() -> Option<Self> {
        let Ok(server) = std::env::var("STREAM_TEST_DATABASE_URL") else {
            eprintln!("NOTE: nothing was checked: STREAM_TEST_DATABASE_URL is not set");
            return None;
        };
        let place = PLACES.acquire().await.unwrap();
        let admin = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&server)
            .await
            .unwrap();
        let name = format!("stream_test_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut url = url::Url::parse(&server).unwrap();
        url.set_path(&name);
        let url = url.to_string();
        let db = sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();
        silicon_stream_server::db::migrate(&db).await.unwrap();
        Some(Self {
            admin,
            name,
            url,
            db,
            _place: place,
        })
    }

    /// The settings of a copy that uses this database.
    pub fn config(&self, accounts_url: &str, dir: &std::path::Path) -> Config {
        Config {
            database_url: Some(silicon_stream_server::db::DatabaseUrl::new(&self.url)),
            database_connections: 3,
            copy_secret: Some(COPY_SECRET.parse().unwrap()),
            ownership: Duration::from_secs(2),
            drain: Duration::from_secs(20),
            ..test_config(accounts_url, dir)
        }
    }

    /// Starts a copy of the server on this database.
    pub async fn copy(
        &self,
        accounts: &Arc<FakeAccounts>,
        tweak: impl FnOnce(&mut Config),
    ) -> TestServer {
        let dir = tempfile::tempdir().unwrap();
        let mut config = self.config(&accounts.url, dir.path());
        tweak(&mut config);
        TestServer::start_config(accounts.clone(), dir, config).await
    }

    /// Removes the database.
    pub async fn end(self) {
        self.db.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE {} WITH (FORCE)",
            self.name
        )))
        .execute(&self.admin)
        .await
        .unwrap();
    }
}

/// The way to Postgres, which a test can break.
pub struct Line {
    /// Postgres at this end of the line.
    pub url: String,
    state: tokio::sync::watch::Sender<LineState>,
}

#[derive(Clone, Copy, PartialEq)]
enum LineState {
    Works,
    /// Nothing arrives any more, and nobody says so.
    Silent,
    /// Connections break, and new ones are refused at once.
    Cut,
}

impl Line {
    pub async fn to(postgres: &str) -> Self {
        let mut url = url::Url::parse(postgres).unwrap();
        let to = format!("{}:{}", url.host_str().unwrap(), url.port().unwrap_or(5432));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        url.set_host(Some("127.0.0.1")).unwrap();
        url.set_port(Some(listener.local_addr().unwrap().port()))
            .unwrap();
        let (state, seen) = tokio::sync::watch::channel(LineState::Works);
        tokio::spawn(async move {
            while let Ok((near, _)) = listener.accept().await {
                if *seen.borrow() == LineState::Cut {
                    continue;
                }
                let far = tokio::net::TcpStream::connect(&to).await.unwrap();
                let (near, far) = (near.into_split(), far.into_split());
                tokio::spawn(pass(near.0, far.1, seen.clone()));
                tokio::spawn(pass(far.0, near.1, seen.clone()));
            }
        });
        Self {
            url: url.to_string(),
            state,
        }
    }

    /// Breaks it.
    pub fn stop(&self, silent: bool) {
        self.state.send_replace(match silent {
            true => LineState::Silent,
            false => LineState::Cut,
        });
    }

    pub fn go_on(&self) {
        self.state.send_replace(LineState::Works);
    }
}

/// Copies one direction. What broke while the line was silent stays broken, as with a machine
/// that is gone for good.
async fn pass(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut state: tokio::sync::watch::Receiver<LineState>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut piece = vec![0; 16 * 1024];
    loop {
        tokio::select! {
            biased;
            changed = state.changed() => match changed.map(|()| *state.borrow()) {
                Ok(LineState::Works) => {}
                Ok(LineState::Silent) => std::future::pending().await,
                Ok(LineState::Cut) | Err(_) => return,
            },
            read = from.read(&mut piece) => match read {
                Ok(n) if n > 0 => if to.write_all(&piece[..n]).await.is_err() { return },
                _ => return,
            },
        }
    }
}

/// Stands for the address of a server without QUIC.
pub const NO_QUIC: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 0);

/// The real program, started with `serve`. It listens on free ports of its own choice, which
/// are read from its log.
pub struct Program {
    child: tokio::process::Child,
    pub base: String,
    pub quic: Option<SocketAddr>,
}

impl Program {
    /// Starts it with only these variables.
    pub async fn start(settings: &[(&str, &str)]) -> Self {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_stream-server"))
            .env_clear()
            .env("STREAM_HTTP_ADDR", "127.0.0.1:0")
            .env("STREAM_QUIC_ADDR", "127.0.0.1:0")
            .envs(settings.iter().copied())
            .env("RUST_LOG", "info")
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut log = BufReader::new(child.stderr.take().unwrap()).lines();
        let started = tokio::time::timeout(Duration::from_secs(20), async {
            while let Some(line) = log.next_line().await.unwrap() {
                eprintln!("{line}");
                let line: Value = serde_json::from_str(&line).unwrap_or_default();
                if line["fields"]["message"] == "silicon stream server listening" {
                    return line["fields"].clone();
                }
            }
            panic!("the program ended before it listened");
        })
        .await
        .expect("the program did not start in time");
        // The log has to be read to the end, or the program waits for it.
        tokio::spawn(async move {
            while let Ok(Some(line)) = log.next_line().await {
                eprintln!("{line}");
            }
        });
        Self {
            child,
            base: format!("http://{}", started["http"].as_str().unwrap()),
            quic: started["quic"].as_str().map(|addr| addr.parse().unwrap()),
        }
    }

    /// The test clients, talking to this program.
    pub fn clients(&self, accounts: &Arc<FakeAccounts>, cert_pem: &str) -> TestServer {
        TestServer {
            server: None,
            accounts: accounts.clone(),
            base: self.base.clone(),
            quic: self.quic.unwrap_or(NO_QUIC),
            cert_pem: cert_pem.to_owned(),
            dir: tempfile::tempdir().unwrap(),
            http: reqwest::Client::new(),
        }
    }

    /// The process id.
    pub fn pid(&self) -> u32 {
        self.child.id().unwrap()
    }

    /// Sends a signal by its name: `TERM`, `STOP`, `CONT`, `KILL`.
    pub fn signal(&self, name: &str) {
        let pid = self.child.id().unwrap().to_string();
        let sent = std::process::Command::new("kill")
            .args([&format!("-{name}"), &pid])
            .status()
            .unwrap();
        assert!(sent.success());
    }

    /// Waits for its end.
    pub async fn ended(&mut self, wait: Duration) -> std::process::ExitStatus {
        tokio::time::timeout(wait, self.child.wait())
            .await
            .expect("the program did not end in time")
            .unwrap()
    }
}

impl TestServer {
    pub async fn start() -> Self {
        Self::start_with(|_| {}).await
    }

    pub async fn start_with(tweak: impl FnOnce(&mut Config)) -> Self {
        let accounts = FakeAccounts::start().await;
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(&accounts.url, dir.path());
        tweak(&mut config);
        Self::start_config(accounts, dir, config).await
    }

    pub async fn start_config(
        accounts: impl Into<Arc<FakeAccounts>>,
        dir: tempfile::TempDir,
        config: Config,
    ) -> Self {
        let cert_out = config.dev_cert_out.clone();
        let server = silicon_stream_server::start(config).await.unwrap();
        let cert_pem = std::fs::read_to_string(&cert_out).unwrap_or_default();
        assert_eq!(cert_pem, server.dev_cert_pem().unwrap_or_default());
        Self {
            base: format!("http://{}", server.http_addr()),
            quic: server.quic_addr().unwrap_or(NO_QUIC),
            cert_pem,
            server: Some(server),
            accounts: accounts.into(),
            dir,
            http: reqwest::Client::new(),
        }
    }

    /// Stops the server; returns the fake Accounts and the temp dir for a restart.
    pub async fn stop(mut self) -> (Arc<FakeAccounts>, tempfile::TempDir) {
        if let Some(server) = self.server.take() {
            server.shutdown().await;
        }
        (self.accounts, self.dir)
    }

    pub fn token(&self, user: &User) -> String {
        self.accounts.token(user)
    }

    pub async fn api(
        &self,
        method: reqwest::Method,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut req = self.http.request(method, format!("{}{path}", self.base));
        if let Some(token) = token {
            req = req.bearer_auth(token);
        }
        if let Some(body) = body {
            req = req.json(&body);
        }
        let resp = req.send().await.unwrap();
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
        let text = resp.text().await.unwrap();
        let value = serde_json::from_str(&text).unwrap_or(Value::String(text));
        (status, value)
    }

    pub async fn get(&self, path: &str, user: &User) -> (StatusCode, Value) {
        self.api(reqwest::Method::GET, path, Some(&self.token(user)), None)
            .await
    }

    pub async fn patch(&self, path: &str, user: &User, body: Value) -> (StatusCode, Value) {
        self.api(
            reqwest::Method::PATCH,
            path,
            Some(&self.token(user)),
            Some(body),
        )
        .await
    }

    pub async fn create_room(&self, owner: &User, body: Value) -> Room {
        let (status, value) = self
            .api(
                reqwest::Method::POST,
                "/v1/rooms",
                Some(&self.token(owner)),
                Some(body),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{value}");
        serde_json::from_value(value).unwrap()
    }

    /// `POST /v1/rooms/{room}/send` with a raw body.
    pub async fn http_send(
        &self,
        user: &User,
        room: Uuid,
        query: &str,
        content_type: Option<&str>,
        body: Vec<u8>,
    ) -> (StatusCode, Value) {
        let mut req = self
            .http
            .post(format!("{}/v1/rooms/{room}/send?{query}", self.base))
            .bearer_auth(self.token(user))
            .body(body);
        if let Some(ct) = content_type {
            req = req.header("content-type", ct);
        }
        let resp = req.send().await.unwrap();
        let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
        let text = resp.text().await.unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    }

    // --- QUIC ------------------------------------------------------------------------

    pub fn quic_client_config(&self, transport: quinn::TransportConfig) -> quinn::ClientConfig {
        let mut config = self.quic_client_config_for(ALPN);
        config.transport_config(Arc::new(transport));
        config
    }

    /// A client that speaks this protocol.
    pub fn quic_client_config_for(&self, alpn: &[u8]) -> quinn::ClientConfig {
        self.quic_client_config_with(rustls::crypto::aws_lc_rs::default_provider(), alpn)
    }

    /// The same with this cryptography.
    pub fn quic_client_config_with(
        &self,
        provider: rustls::crypto::CryptoProvider,
        alpn: &[u8],
    ) -> quinn::ClientConfig {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(self.cert_pem.as_bytes()) {
            roots.add(cert.unwrap()).unwrap();
        }
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![alpn.to_vec()];
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
        quinn::ClientConfig::new(Arc::new(crypto))
    }

    pub async fn quic_connect(
        &self,
        transport: quinn::TransportConfig,
    ) -> (quinn::Endpoint, quinn::Connection) {
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        endpoint.set_default_client_config(self.quic_client_config(transport));
        let conn = endpoint
            .connect(self.quic, "localhost")
            .unwrap()
            .await
            .unwrap();
        (endpoint, conn)
    }

    /// Connects and sends `hello`; returns the peer and its first server message.
    pub async fn quic_hello(&self, token: &str, room: Uuid, receive: bool) -> QuicPeer {
        self.quic_hello_with(token, room, receive, default_transport())
            .await
    }

    pub async fn quic_hello_with(
        &self,
        token: &str,
        room: Uuid,
        receive: bool,
        transport: quinn::TransportConfig,
    ) -> QuicPeer {
        let (endpoint, conn) = self.quic_connect(transport).await;
        let (mut send, recv) = conn.open_bi().await.unwrap();
        let hello = ClientMsg::Hello {
            token: Token::new(token),
            room,
            receive,
            client: Some("stream-server-tests".into()),
        };
        write_control(&mut send, &hello).await.unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        tokio::spawn(read_controls(recv, tx));
        let first = tokio::time::timeout(FIRST_ANSWER, rx.recv())
            .await
            .expect("no first message")
            .expect("control stream ended before the first message");
        QuicPeer {
            endpoint,
            conn,
            send,
            rx,
            first,
            next_req: 1,
        }
    }

    /// Joins as `user`; panics unless the server answers `welcome`.
    pub async fn quic(&self, user: &User, room: Uuid) -> QuicPeer {
        let peer = self.quic_hello(&self.token(user), room, true).await;
        peer.welcome();
        peer
    }

    // --- WebSocket ---------------------------------------------------------------------

    pub async fn ws_hello(&self, token: &str, path_room: Uuid, hello_room: Uuid) -> WsPeer {
        let url = format!(
            "ws://{}/v1/rooms/{path_room}/ws",
            self.base.trim_start_matches("http://")
        );
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let hello = ClientMsg::Hello {
            token: Token::new(token),
            room: hello_room,
            receive: true,
            client: None,
        };
        ws.send(tokio_tungstenite::tungstenite::Message::text(
            encode_control_text(&hello).unwrap(),
        ))
        .await
        .unwrap();
        let mut peer = WsPeer {
            ws,
            first: ServerMsg::Unknown,
            next_req: 1,
        };
        peer.first = match peer.try_next(FIRST_ANSWER).await {
            WsEvent::Control(msg) => msg,
            other => panic!("expected a control message first, got {other:?}"),
        };
        peer
    }

    pub async fn ws(&self, user: &User, room: Uuid) -> WsPeer {
        let peer = self.ws_hello(&self.token(user), room, room).await;
        assert!(
            matches!(peer.first, ServerMsg::Welcome(_)),
            "expected welcome, got {:?}",
            peer.first
        );
        peer
    }
}

pub fn default_transport() -> quinn::TransportConfig {
    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(Duration::from_secs(5)));
    transport.max_concurrent_uni_streams(1024u32.into());
    transport
}

async fn read_controls(mut recv: quinn::RecvStream, tx: mpsc::UnboundedSender<ServerMsg>) {
    while let Ok(Some(msg)) = read_control::<ServerMsg, _>(&mut recv).await {
        if tx.send(msg).is_err() {
            return;
        }
    }
}

// ---------------------------------------------------------------------------------------
// A minimal QUIC session
// ---------------------------------------------------------------------------------------

pub struct QuicPeer {
    pub endpoint: quinn::Endpoint,
    pub conn: quinn::Connection,
    pub send: quinn::SendStream,
    rx: mpsc::UnboundedReceiver<ServerMsg>,
    pub first: ServerMsg,
    next_req: u32,
}

impl QuicPeer {
    pub fn welcome(&self) -> &Welcome {
        match &self.first {
            ServerMsg::Welcome(w) => w,
            other => panic!("expected welcome, got {other:?}"),
        }
    }

    pub async fn send_msg(&mut self, msg: &ClientMsg) {
        write_control(&mut self.send, msg).await.unwrap();
    }

    /// The next control message, or `None` after `wait` (or when the stream ended).
    pub async fn try_msg(&mut self, wait: Duration) -> Option<ServerMsg> {
        tokio::time::timeout(wait, self.rx.recv())
            .await
            .ok()
            .flatten()
    }

    pub async fn msg(&mut self) -> ServerMsg {
        self.try_msg(WAIT)
            .await
            .expect("no control message in time")
    }

    /// Skips messages until one matches.
    pub async fn wait_for(&mut self, what: &str, pred: impl Fn(&ServerMsg) -> bool) -> ServerMsg {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.try_msg(left).await {
                Some(msg) if pred(&msg) => return msg,
                Some(_) => {}
                None => panic!("no {what} in time"),
            }
        }
    }

    pub async fn open_track(
        &mut self,
        name: &str,
        mode: Mode,
        content_type: Option<&str>,
    ) -> TrackInfo {
        let req = self.next_req;
        self.next_req += 1;
        self.send_msg(&ClientMsg::OpenTrack {
            req,
            name: name.into(),
            mode,
            content_type: content_type.map(str::to_owned),
        })
        .await;
        match self
            .wait_for("track_opened reply", |m| match m {
                ServerMsg::TrackOpened { req: r, .. } | ServerMsg::Error { req: r, .. } => {
                    *r == Some(req)
                }
                _ => false,
            })
            .await
        {
            ServerMsg::TrackOpened { track, .. } => track,
            other => panic!("open_track failed: {other:?}"),
        }
    }

    /// Opens this session's reliable stream for `track` (header written).
    pub async fn reliable_stream(&self, track: u32) -> quinn::SendStream {
        let mut stream = self.conn.open_uni().await.unwrap();
        stream
            .write_all(&UniHeader::Reliable { track }.encode())
            .await
            .unwrap();
        stream
    }

    pub fn datagram(&self, track: u32, seq: u32, payload: &[u8]) {
        self.conn
            .send_datagram(encode_datagram(track, seq, payload))
            .unwrap();
    }

    pub async fn lossy_stream(&self, track: u32, seq: u32, payload: &[u8]) {
        let mut stream = self.conn.open_uni().await.unwrap();
        write_lossy_stream(&mut stream, track, seq, payload)
            .await
            .unwrap();
    }

    /// The next uni stream from the server, with its header read.
    pub async fn accept_uni(&self, wait: Duration) -> Option<(UniHeader, quinn::RecvStream)> {
        let mut stream = tokio::time::timeout(wait, self.conn.accept_uni())
            .await
            .ok()?
            .ok()?;
        let header = read_uni_header(&mut stream).await.unwrap();
        Some((header, stream))
    }

    pub async fn datagram_frame(&self, wait: Duration) -> Option<Frame> {
        let data = tokio::time::timeout(wait, self.conn.read_datagram())
            .await
            .ok()?
            .ok()?;
        Some(decode_datagram(data).unwrap())
    }

    /// Waits for the connection to close; returns the application close code and reason.
    pub async fn closed(&self) -> Option<(u64, String)> {
        match tokio::time::timeout(WAIT, self.conn.closed()).await.ok()? {
            quinn::ConnectionError::ApplicationClosed(close) => Some((
                close.error_code.into_inner(),
                String::from_utf8_lossy(&close.reason).into_owned(),
            )),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------------------
// A WebSocket session
// ---------------------------------------------------------------------------------------

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

pub struct WsPeer {
    pub ws: Ws,
    pub first: ServerMsg,
    next_req: u32,
}

#[derive(Debug)]
pub enum WsEvent {
    Control(ServerMsg),
    Frame(Frame),
    Closed(Option<(u16, String)>),
    Timeout,
}

impl WsPeer {
    /// A connected socket that has not said hello.
    pub fn from_stream(ws: Ws) -> Self {
        Self {
            ws,
            first: ServerMsg::Unknown,
            next_req: 1,
        }
    }

    pub fn welcome(&self) -> &Welcome {
        match &self.first {
            ServerMsg::Welcome(w) => w,
            other => panic!("expected welcome, got {other:?}"),
        }
    }

    pub async fn send_msg(&mut self, msg: &ClientMsg) {
        self.ws
            .send(tokio_tungstenite::tungstenite::Message::text(
                encode_control_text(msg).unwrap(),
            ))
            .await
            .unwrap();
    }

    pub async fn send_frame(&mut self, mode: Mode, track: u32, seq: u32, payload: &[u8]) {
        self.ws
            .send(tokio_tungstenite::tungstenite::Message::binary(
                encode_ws_frame(mode, track, seq, payload),
            ))
            .await
            .unwrap();
    }

    pub async fn try_next(&mut self, wait: Duration) -> WsEvent {
        use tokio_tungstenite::tungstenite::Message;
        loop {
            let Ok(msg) = tokio::time::timeout(wait, self.ws.next()).await else {
                return WsEvent::Timeout;
            };
            return match msg {
                Some(Ok(Message::Text(text))) => {
                    WsEvent::Control(decode_control_text(text.as_str()).unwrap())
                }
                Some(Ok(Message::Binary(data))) => WsEvent::Frame(decode_ws_frame(data).unwrap()),
                Some(Ok(Message::Close(frame))) => WsEvent::Closed(
                    frame.map(|f| (u16::from(f.code), f.reason.as_str().to_owned())),
                ),
                Some(Ok(_)) => continue,
                Some(Err(_)) | None => WsEvent::Closed(None),
            };
        }
    }

    pub async fn next(&mut self) -> WsEvent {
        self.try_next(WAIT).await
    }

    /// Skips events until a control message matches.
    pub async fn wait_for(&mut self, what: &str, pred: impl Fn(&ServerMsg) -> bool) -> ServerMsg {
        loop {
            match self.next().await {
                WsEvent::Control(msg) if pred(&msg) => return msg,
                WsEvent::Control(_) | WsEvent::Frame(_) => {}
                other => panic!("no {what}: {other:?}"),
            }
        }
    }

    /// The next frame, skipping control messages.
    pub async fn frame(&mut self) -> Frame {
        loop {
            match self.next().await {
                WsEvent::Frame(frame) => return frame,
                WsEvent::Control(_) => {}
                other => panic!("expected a frame, got {other:?}"),
            }
        }
    }

    pub async fn open_track(&mut self, name: &str, mode: Mode) -> TrackInfo {
        let req = self.next_req;
        self.next_req += 1;
        self.send_msg(&ClientMsg::OpenTrack {
            req,
            name: name.into(),
            mode,
            content_type: None,
        })
        .await;
        match self
            .wait_for("track_opened reply", |m| match m {
                ServerMsg::TrackOpened { req: r, .. } | ServerMsg::Error { req: r, .. } => {
                    *r == Some(req)
                }
                _ => false,
            })
            .await
        {
            ServerMsg::TrackOpened { track, .. } => track,
            other => panic!("open_track failed: {other:?}"),
        }
    }
}

pub fn is_kicked(msg: &ServerMsg, reason: silicon_stream_proto::KickReason) -> bool {
    matches!(msg, ServerMsg::Kicked { reason: r, .. } if *r == reason)
}
