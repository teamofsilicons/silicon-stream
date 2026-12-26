//! Stand-ins for Accounts, Organizations, Contacts and Ting. Everybody in them is made up.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::extract::{Form, MatchedPath, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};
use uuid::Uuid;

/// Stream's made-up secret at the made-up Accounts.
pub const APP_SECRET: &str = "sa_app_made_up_for_this_test";
const ISSUER: &str = "https://accounts.example";
/// The organization of everybody except Mallory, and its teams.
pub const ORG: &str = "studio";
pub const PHOTO: Uuid = Uuid::from_u128(0x0f0f_0000_0000_4000_8000_0000_0000_0001);
pub const PNG: &[u8] = b"\x89PNG\r\n\x1a\nmade up";

#[derive(Debug, PartialEq, Eq)]
pub struct User {
    pub uuid: Uuid,
    pub id: &'static str,
    pub kind: &'static str,
    /// Her or his team in the organization.
    team: Option<&'static str>,
}

/// Manages the organization.
pub static ALICE: User = User {
    uuid: Uuid::from_u128(0x550e_8400_e29b_41d4_a716_4466_5544_0000),
    id: "si:alice",
    kind: "silicon",
    team: Some("writers"),
};
pub static BOB: User = User {
    uuid: Uuid::from_u128(0x6f1c_2a7e_3b9d_4c55_9e1a_2d4f_8b7c_6a01),
    id: "c:bob",
    kind: "carbon",
    team: Some("readers"),
};
pub static CAROL: User = User {
    uuid: Uuid::from_u128(0x0c0c_0c0c_0000_4000_8000_0000_000c_a201),
    id: "c:carol",
    kind: "carbon",
    team: Some("writers"),
};
/// Knows nobody.
pub static MALLORY: User = User {
    uuid: Uuid::from_u128(0x0d0d_0d0d_0000_4000_8000_0000_0000_bad1),
    id: "si:mallory",
    kind: "silicon",
    team: None,
};

fn user(is: impl Fn(&User) -> bool) -> Option<&'static User> {
    [&ALICE, &BOB, &CAROL, &MALLORY].into_iter().find(|u| is(u))
}

struct Inner {
    key: EncodingKey,
    keys: Value,
    count: AtomicU64,
    /// One-time sign-ins and refresh tokens of the command line client.
    grants: Mutex<HashMap<String, &'static User>>,
    /// Address books: whose, and about whom.
    contacts: Mutex<HashMap<(Uuid, Uuid), Value>>,
    ting: Mutex<Ting>,
    /// How often the server asked, by neighbour and call.
    asked: Mutex<BTreeMap<String, u64>>,
}

#[derive(Default)]
struct Ting {
    types: Vec<Value>,
    sent: HashMap<String, (Value, Value)>,
}

type Shared = State<Arc<Inner>>;

pub struct Neighbours {
    pub accounts: String,
    pub organizations: String,
    pub contacts: String,
    pub ting: String,
    inner: Arc<Inner>,
}

impl Neighbours {
    pub async fn start() -> Self {
        let signing = SigningKey::from_bytes(&[7; 32]);
        let der = signing.to_pkcs8_der().expect("a key");
        let x = URL_SAFE_NO_PAD.encode(signing.verifying_key().as_bytes());
        let inner = Arc::new(Inner {
            key: EncodingKey::from_ed_der(der.as_bytes()),
            keys: json!({"keys": [{"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": "k1", "x": x}]}),
            count: AtomicU64::new(1),
            grants: Mutex::default(),
            contacts: Mutex::default(),
            ting: Mutex::default(),
            asked: Mutex::default(),
        });
        Self {
            accounts: serve("accounts", accounts(inner.clone()), &inner).await,
            organizations: serve("organizations", organizations(), &inner).await,
            contacts: serve("contacts", contacts(inner.clone()), &inner).await,
            ting: serve("ting", ting(inner.clone()), &inner).await,
            inner,
        }
    }

    /// A sign-in token of `user` for Stream, good for an hour.
    pub fn token(&self, user: &User) -> String {
        self.token_for(user, "silicon-stream", 3600)
    }

    pub fn token_for(&self, user: &User, app: &str, seconds: i64) -> String {
        mint(&self.inner, user, app, seconds)
    }

    /// How often the server asked its neighbours until now, by neighbour and call.
    pub fn asked(&self) -> BTreeMap<String, u64> {
        self.inner.asked.lock().expect("counting").clone()
    }

    /// What `silicon-stream login --slt-stdin` takes, once.
    pub fn one_time(&self, user: &'static User) -> String {
        grant(&self.inner, "slt", user)
    }
}

fn mint(inner: &Inner, user: &User, app: &str, seconds: i64) -> String {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let claims = json!({
        "iss": ISSUER, "sub": user.uuid, "aud": app, "exp": now + seconds, "iat": now, "nbf": now - 5,
        "kind": user.kind, "id": user.id, "mid": format!("{app}:{}", user.uuid), "fid": "f1",
        "jti": inner.count.fetch_add(1, Ordering::Relaxed).to_string(),
    });
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some("k1".to_owned());
    jsonwebtoken::encode(&header, &claims, &inner.key).expect("a token")
}

fn grant(inner: &Inner, kind: &str, user: &'static User) -> String {
    let n = inner.count.fetch_add(1, Ordering::Relaxed);
    let grant = format!("{kind}_test_{n}");
    inner
        .grants
        .lock()
        .expect("grants")
        .insert(grant.clone(), user);
    grant
}

async fn serve(name: &'static str, app: Router, inner: &Arc<Inner>) -> String {
    let inner = inner.clone();
    let count = move |request: Request, next: Next| {
        let path = request.extensions().get::<MatchedPath>();
        let path = path.map_or("an unknown path", MatchedPath::as_str);
        let call = format!("{name} {} {path}", request.method());
        *inner
            .asked
            .lock()
            .expect("counting")
            .entry(call)
            .or_default() += 1;
        next.run(request)
    };
    let app = app.layer(axum::middleware::from_fn(count));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let url = format!("http://{}", listener.local_addr().expect("an address"));
    tokio::spawn(async move { axum::serve(listener, app).await });
    url
}

fn refuse(status: StatusCode, code: &str) -> Response {
    let error =
        json!({"error": {"code": code, "message": format!("The stand-in refuses this: {code}.")}});
    (status, Json(error)).into_response()
}

/// Who a token is about. Stand-ins look only at that.
fn subject(token: &str) -> Option<&'static User> {
    let claims = URL_SAFE_NO_PAD.decode(token.split('.').nth(1)?).ok()?;
    let claims: Value = serde_json::from_slice(&claims).ok()?;
    user(|u| claims["sub"] == json!(u.uuid))
}

fn authorization<'a>(headers: &'a HeaderMap, scheme: &str) -> Option<&'a str> {
    let value = headers.get("authorization")?.to_str().ok()?;
    value.strip_prefix(scheme)?.strip_prefix(' ')
}

fn from_stream(headers: &HeaderMap) -> bool {
    let secret = STANDARD.encode(format!("silicon-stream:{APP_SECRET}"));
    authorization(headers, "Basic") == Some(secret.as_str())
}

// ---- Accounts ----------------------------------------------------------------------------

fn profile(user: &User) -> Value {
    json!({"uuid": user.uuid, "kind": user.kind, "id": user.id, "display_name": user.id, "pfp_url": "", "status": "active"})
}

fn accounts(inner: Arc<Inner>) -> Router {
    let discovery = get(|headers: HeaderMap| async move {
        let me = format!("http://{}", headers["host"].to_str().unwrap_or_default());
        Json(
            json!({"issuer": ISSUER, "authorization_endpoint": format!("{ISSUER}/authorize"),
                    "token_endpoint": format!("{me}/v1/oauth/token"), "jwks_uri": format!("{me}/.well-known/jwks.json")}),
        )
    });
    let introspect = post(
        |headers: HeaderMap, Form(form): Form<HashMap<String, String>>| async move {
            if !from_stream(&headers) {
                return refuse(StatusCode::UNAUTHORIZED, "invalid_client");
            }
            let who = form.get("token").and_then(|t| subject(t));
            Json(json!({"active": who.is_some(), "sub": who.map(|u| u.uuid), "client_id": "silicon-stream", "token_type": "access_token"}))
                .into_response()
        },
    );
    let by_id = get(|headers: HeaderMap, Path(id): Path<String>| async move {
        account(&headers, user(|u| u.id == id))
    });
    let by_uuid = get(|headers: HeaderMap, Path(uuid): Path<String>| async move {
        account(&headers, user(|u| u.uuid.to_string() == uuid))
    });
    let users = get(|headers: HeaderMap| async move {
        if from_stream(&headers) {
            Json(json!({"items": []})).into_response()
        } else {
            refuse(StatusCode::UNAUTHORIZED, "invalid_client")
        }
    });
    Router::new()
        .route("/.well-known/openid-configuration", discovery)
        .route(
            "/.well-known/jwks.json",
            get(|State(s): Shared| async move { Json(s.keys.clone()) }),
        )
        .route("/v1/oauth/introspect", introspect)
        .route("/v1/oauth/token", post(sign_in))
        .route("/v1/oauth/revoke", post(|| async { StatusCode::OK }))
        .route("/v1/proofs/{kind}", post(proof))
        .route("/v1/accounts/by-id/{id}", by_id)
        .route("/v1/accounts/{uuid}", by_uuid)
        .route("/v1/apps/silicon-stream/users", users)
        .with_state(inner)
}

fn account(headers: &HeaderMap, user: Option<&User>) -> Response {
    match user {
        _ if !from_stream(headers) => refuse(StatusCode::UNAUTHORIZED, "invalid_client"),
        Some(user) => Json(profile(user)).into_response(),
        None => refuse(StatusCode::NOT_FOUND, "not_found"),
    }
}

/// The command line client signs in and renews its sign-in here.
async fn sign_in(State(s): Shared, Form(form): Form<HashMap<String, String>>) -> Response {
    let presented = form.get("slt").or_else(|| form.get("refresh_token"));
    let user = presented.and_then(|g| s.grants.lock().expect("grants").remove(g));
    let Some(user) = user else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant", "error_description": "Unknown."})),
        )
            .into_response();
    };
    let member = format!("silicon-stream:{}", user.uuid);
    Json(json!({
        "access_token": mint(&s, user, "silicon-stream", 1800), "token_type": "Bearer", "expires_in": 1800,
        "refresh_token": grant(&s, "sar", user), "refresh_token_expires_at": "2099-01-01T00:00:00.000Z",
        "membership_id": member,
        "account": {"uuid": user.uuid, "membership_id": member, "kind": user.kind, "id": user.id, "display_name": user.id, "pfp_url": ""},
    }))
    .into_response()
}

/// Lets Stream speak for itself, or for the person whose token it shows, at another app.
async fn proof(headers: HeaderMap, Json(body): Json<Value>) -> Response {
    if !from_stream(&headers) {
        return refuse(StatusCode::UNAUTHORIZED, "invalid_client");
    }
    let scope = body["scopes"][0].as_str().unwrap_or_default();
    let who = body["subject_token"].as_str().and_then(subject);
    let mut answer = json!({
        "proof_token": format!("proof {scope} {}", who.map_or("app".to_owned(), |u| u.uuid.to_string())),
        "receiving_app": body["receiving_app"], "scopes": body["scopes"],
    });
    if let Some(who) = who {
        answer["kind"] = json!("user_verification");
        answer["user"] = json!({"uuid": who.uuid});
    }
    Json(answer).into_response()
}

/// Whether `shown` is a proof for this scope, and whose.
fn proven(shown: Option<&str>, scope: &str) -> Option<String> {
    let who = shown?.strip_prefix("proof ")?.strip_prefix(scope)?;
    who.strip_prefix(' ').map(str::to_owned)
}

// ---- Organizations -----------------------------------------------------------------------

fn organizations() -> Router {
    let me = get(|headers: HeaderMap| async move {
        let Some(who) = authorization(&headers, "Bearer").and_then(subject) else {
            return refuse(StatusCode::UNAUTHORIZED, "unauthorized");
        };
        let Some(team) = who.team else {
            return Json(json!({"account_uuid": who.uuid, "groups": [], "organizations": [], "share_targets": []}))
                .into_response();
        };
        let manages = *who == ALICE;
        let teams = ["readers", "writers"]
            .map(|t| json!({"type": "team", "name": t, "id": format!("{ORG}/{t}"), "org_id": ORG}));
        Json(json!({
            "account_uuid": who.uuid,
            "groups": [format!("organization:{ORG}"), format!("team:{ORG}/{team}")],
            "organizations": [{"org_id": ORG, "name": "Studio", "capabilities": {"admin": manages, "owner": manages}}],
            "share_targets": teams,
        }))
        .into_response()
    });
    Router::new().route("/v1/integrations/silicon-stream/me", me)
}

// ---- Contacts ----------------------------------------------------------------------------

fn contacts(inner: Arc<Inner>) -> Router {
    Router::new()
        .route("/v1/contacts", get(list_contacts).post(save_contact))
        .route(
            "/v1/contacts/{uuid}",
            get(one_contact).delete(remove_contact),
        )
        .route("/v1/lookup", get(look_up))
        .route("/v1/photos/{id}", get(photo))
        .with_state(inner)
}

fn book(headers: &HeaderMap, scope: &str) -> Result<Uuid, Response> {
    proven(authorization(headers, "Proof"), scope)
        .and_then(|who| who.parse().ok())
        .ok_or_else(|| refuse(StatusCode::UNAUTHORIZED, "invalid_proof"))
}

async fn list_contacts(
    State(s): Shared,
    headers: HeaderMap,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let me = match book(&headers, "contacts.read") {
        Ok(me) => me,
        Err(refused) => return refused,
    };
    // The rules of the real Contacts (`paging` in its api.rs): too much is no mistake, it gets less.
    let number = |key: &str, default: i64| q.get(key).map_or(Ok(default), |v| v.parse::<i64>());
    let (Ok(offset), Ok(limit)) = (number("offset", 0), number("limit", 100)) else {
        // Not an error in the usual form: the web framework answers this one by itself.
        return (
            StatusCode::BAD_REQUEST,
            "Failed to deserialize query string",
        )
            .into_response();
    };
    let limit = limit.clamp(1, 200);
    let Ok(skip) = usize::try_from(offset) else {
        return refuse(StatusCode::UNPROCESSABLE_ENTITY, "invalid_page");
    };
    let all: Vec<Value> = {
        let books = s.contacts.lock().expect("contacts");
        books
            .iter()
            .filter(|((of, _), _)| *of == me)
            .map(|(_, row)| row.clone())
            .collect()
    };
    let items: Vec<&Value> = all.iter().skip(skip).take(limit as usize).collect();
    Json(json!({"items": items, "total": all.len(), "offset": offset, "limit": limit}))
        .into_response()
}

async fn save_contact(
    State(s): Shared,
    headers: HeaderMap,
    Json(mut row): Json<Value>,
) -> Response {
    let me = match book(&headers, "contacts.write") {
        Ok(me) => me,
        Err(refused) => return refused,
    };
    let Some(about) = user(|u| row["id"] == u.id || row["id"] == json!(u.uuid)) else {
        return refuse(StatusCode::NOT_FOUND, "account_not_found");
    };
    if let Some(fields) = row.as_object_mut() {
        fields.remove("id");
    }
    row["uuid"] = json!(about.uuid);
    row["account"] = profile(about);
    row["blocked"] = json!(false);
    s.contacts
        .lock()
        .expect("contacts")
        .insert((me, about.uuid), row.clone());
    Json(row).into_response()
}

fn about(raw: &str) -> Uuid {
    user(|u| u.id == raw || u.uuid.to_string() == raw).map_or(Uuid::nil(), |u| u.uuid)
}

async fn one_contact(State(s): Shared, headers: HeaderMap, Path(raw): Path<String>) -> Response {
    let me = match book(&headers, "contacts.read") {
        Ok(me) => me,
        Err(refused) => return refused,
    };
    let row = s
        .contacts
        .lock()
        .expect("contacts")
        .get(&(me, about(&raw)))
        .cloned();
    row.map_or_else(
        || refuse(StatusCode::NOT_FOUND, "contact_not_found"),
        |row| Json(row).into_response(),
    )
}

async fn remove_contact(State(s): Shared, headers: HeaderMap, Path(raw): Path<String>) -> Response {
    let me = match book(&headers, "contacts.write") {
        Ok(me) => me,
        Err(refused) => return refused,
    };
    let gone = s
        .contacts
        .lock()
        .expect("contacts")
        .remove(&(me, about(&raw)));
    gone.map_or_else(
        || refuse(StatusCode::NOT_FOUND, "contact_not_found"),
        |_| StatusCode::NO_CONTENT.into_response(),
    )
}

async fn look_up(headers: HeaderMap, Query(q): Query<HashMap<String, String>>) -> Response {
    if let Err(refused) = book(&headers, "contacts.read") {
        return refused;
    }
    let wanted = q.get("q").map_or("", String::as_str);
    user(|u| u.id == wanted || u.uuid.to_string() == wanted).map_or_else(
        || refuse(StatusCode::NOT_FOUND, "not_found"),
        |u| Json(profile(u)).into_response(),
    )
}

async fn photo(headers: HeaderMap, Path(id): Path<Uuid>) -> Response {
    match book(&headers, "contacts.read") {
        Err(refused) => refused,
        Ok(me) if me == ALICE.uuid && id == PHOTO => PNG.into_response(),
        Ok(_) => refuse(StatusCode::NOT_FOUND, "photo_not_found"),
    }
}

// ---- Ting --------------------------------------------------------------------------------

fn ting(inner: Arc<Inner>) -> Router {
    let types = get(|State(s): Shared| async move {
        Json(json!({"items": s.ting.lock().expect("ting").types}))
    })
    .post(
        |State(s): Shared, headers: HeaderMap, Json(body): Json<Value>| async move {
            if proven(authorization(&headers, "Bearer"), "types.manage").is_none() {
                return refuse(StatusCode::UNAUTHORIZED, "invalid_proof");
            }
            s.ting.lock().expect("ting").types.push(body.clone());
            Json(body).into_response()
        },
    );
    let subscriptions = post(|headers: HeaderMap, Json(body): Json<Value>| async move {
        // Only the person herself can switch notifications on for herself.
        match proven(authorization(&headers, "Bearer"), "subscriptions.register") {
            Some(who) if body["for"] == json!(who) => {
                Json(json!({"id": "sub_test", "app_id": body["app_id"], "for": body["for"]}))
                    .into_response()
            }
            _ => refuse(StatusCode::FORBIDDEN, "invalid_proof"),
        }
    });
    let tings = post(
        |State(s): Shared, headers: HeaderMap, Json(body): Json<Value>| async move {
            if proven(authorization(&headers, "Bearer"), "tings.send").is_none() {
                return refuse(StatusCode::UNAUTHORIZED, "invalid_proof");
            }
            let key = body["key"].as_str().unwrap_or_default().to_owned();
            let mut ting = s.ting.lock().expect("ting");
            let new = json!({"id": Uuid::new_v4(), "status": "accepted", "silent": false});
            let (first, receipt) = ting
                .sent
                .entry(key)
                .or_insert_with(|| (body.clone(), new))
                .clone();
            if first == body {
                Json(receipt).into_response()
            } else {
                refuse(StatusCode::CONFLICT, "idempotency_conflict")
            }
        },
    );
    Router::new()
        .route("/v1/apps/silicon-stream/types", types)
        .route("/v1/subscriptions", subscriptions)
        .route("/v1/tings", tings)
        .with_state(inner)
}

/// What a log must never have: Stream's secret, the start of every sign-in token, and proofs.
pub const NEVER_IN_LOGS: [&str; 3] = [APP_SECRET, "eyJ", "proof tings.send"];
