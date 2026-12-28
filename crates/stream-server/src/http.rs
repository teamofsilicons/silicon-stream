//! The HTTP API (`docs/DESIGN.md` §5, `docs/PROTOCOL.md` §4 and §9). Every error is
//! `{"error":{"code","message","hint"?}}`; a room the caller may not join is a 404, exactly
//! like a room that does not exist.
//!
//! CORS: any origin may call the API from a browser (methods GET, POST, PATCH, DELETE,
//! OPTIONS; headers Authorization and Content-Type). Credentials (cookies) are never
//! allowed: the API only takes bearer tokens, which a page must hold itself.
//!
//! A request body must arrive in full within `http_body_timeout`, or the request is
//! answered 408 `invalid_request` (the listener bounds the request head; see `listener`).

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::extract::{DefaultBodyLimit, FromRequestParts, MatchedPath, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use silicon_stream_proto::{
    AccountRef, AccountSelector, ApiError, ApiErrorBody, Meta, Mode, ProtoError, Room, RoomList,
    RoomLive, Rule, RuleSpec, SendReceipt, codes, validate_content_type, validate_room_name,
    validate_track_name,
};
use time::OffsetDateTime;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tower_http::trace::{DefaultOnFailure, TraceLayer};
use uuid::Uuid;

use crate::accounts::{AuthError, Identity, LookupError};
use crate::cluster::Place;
use crate::hub::Hub;
use crate::listener::Unread;
use crate::live::{HttpSend, LiveRoom, NO_SUCH_ROOM, NOT_HOME, Refusal};
use crate::pass_http::PassedOn;
use crate::place::counts;
use crate::rooms::{Acct, RoomConfig};

/// Largest JSON request body (a rule may list 1000 accounts).
pub(crate) const JSON_BODY_LIMIT: usize = 256 * 1024;
/// Rule entries resolved against Silicon Accounts at once.
const RESOLVE_CONCURRENCY: usize = 8;
/// How long browsers may cache a CORS preflight answer.
const CORS_MAX_AGE: Duration = Duration::from_secs(600);

type Shared = State<Arc<Hub>>;

/// The API router.
pub fn router(hub: Arc<Hub>) -> Router {
    Router::new()
        .merge(crate::contacts::routes())
        .merge(crate::people::routes())
        .route(
            "/v1/interface.md",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
                    include_str!("../../../docs/INTERFACE.md"),
                )
            }),
        )
        .route(
            "/v1/protocol.md",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
                    include_str!("../../../docs/PROTOCOL.md"),
                )
            }),
        )
        .route(
            "/openapi.json",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "application/json")],
                    include_str!("../../../docs/openapi.json"),
                )
            }),
        )
        .route("/healthz", get(|| async { "ok" }))
        .route("/health", get(health))
        .route("/readyz", get(ready))
        .route("/v1/meta", get(meta))
        .route("/v1/me", get(me))
        .route("/v1/organizations", get(crate::organizations::list))
        .route("/v1/notifications", get(crate::ting::info))
        .route("/v1/notifications/enable", post(crate::ting::enable))
        .route("/v1/rooms/{room}/invitations", post(crate::ting::invite))
        .route("/v1/rooms", post(create_room).get(list_rooms))
        .route(
            "/v1/rooms/{room}",
            get(get_room).patch(update_room).delete(delete_room),
        )
        .route("/v1/rooms/{room}/send", post(send))
        .route("/v1/rooms/{room}/ws", get(websocket))
        // Innermost: what another copy has to answer goes there from here.
        .route_layer(axum::middleware::from_fn_with_state(
            hub.clone(),
            crate::pass_http::route,
        ))
        .fallback(|| async {
            Failure::new(StatusCode::NOT_FOUND, codes::NOT_FOUND, "No such API path.")
                .hint("See GET /v1/meta for API details.")
        })
        .method_not_allowed_fallback(|| async {
            Failure::new(
                StatusCode::METHOD_NOT_ALLOWED,
                codes::INVALID_REQUEST,
                "This method is not supported on this path.",
            )
        })
        .layer(DefaultBodyLimit::max(JSON_BODY_LIMIT))
        .layer(axum::middleware::from_fn_with_state(
            hub.clone(),
            body_deadline,
        ))
        .layer(axum::middleware::from_fn_with_state(
            hub.clone(),
            |State(hub): Shared, request: Request, next: Next| async move {
                let private = request.headers().contains_key(header::AUTHORIZATION);
                let mut response = next.run(request).await;
                // The answer that begins a WebSocket needs its own `Connection: upgrade`.
                let switches = response.status() == StatusCode::SWITCHING_PROTOCOLS;
                if !switches && hub.cluster.as_ref().is_some_and(|c| c.is_draining()) {
                    // This copy is stopping: the next request should go to another one.
                    response
                        .headers_mut()
                        .insert(header::CONNECTION, HeaderValue::from_static("close"));
                }
                if private {
                    response.headers_mut().insert(
                        header::CACHE_CONTROL,
                        HeaderValue::from_static("private, no-store"),
                    );
                }
                response
            },
        ))
        .layer(axum::middleware::from_fn_with_state(
            hub.clone(),
            count_requests,
        ))
        .layer(cors())
        // Failures are logged where they happen (e.g. Accounts unreachable), not again here.
        .layer(
            TraceLayer::new_for_http()
                .on_failure(DefaultOnFailure::new().level(tracing::Level::DEBUG)),
        )
        .with_state(hub)
}

async fn health(State(hub): Shared) -> Json<Value> {
    Json(hub.health.snapshot())
}

async fn count_requests(State(hub): Shared, request: Request, next: Next) -> Response {
    let raw_path = request.uri().path().to_owned();
    let path = request
        .extensions()
        .get::<MatchedPath>()
        .map(|route| route.as_str().to_owned())
        .unwrap_or_else(|| "<unmatched>".to_owned());
    let response = next.run(request).await;
    if !matches!(
        raw_path.as_str(),
        "/health" | "/healthz" | "/readyz" | "/health/live" | "/health/ready"
    ) {
        hub.health.record(&path);
    }
    response
}

/// Any origin, bearer tokens only (no credentials), so a browser app on any site can use
/// the API with a token it holds.
fn cors() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(AllowOrigin::any())
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([header::AUTHORIZATION, header::CONTENT_TYPE])
        .allow_credentials(false)
        .max_age(CORS_MAX_AGE)
}

/// A request body that did not arrive in time (the error its reads fail with).
#[derive(Debug)]
pub(crate) struct BodyTimeout(Duration);

impl std::fmt::Display for BodyTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the request body did not arrive within {} s",
            self.0.as_secs_f32()
        )
    }
}

impl std::error::Error for BodyTimeout {}

/// Gives the request body (if it has one) a deadline of `http_body_timeout` for arriving
/// in full; past it, reading the body fails with [`BodyTimeout`]. A stalled or trickled
/// upload then cannot hold a connection and a task for ever.
///
/// An answer that comes before the whole body was read (401, 404, 413 and others) says
/// `Connection: close`: hyper closes the connection after it, but does not say so, and a client
/// that uses it again would lose its next request. The listener reads the rest ([`Unread`]).
async fn body_deadline(State(hub): Shared, req: Request, next: Next) -> Response {
    if axum::body::HttpBody::is_end_stream(req.body()) {
        return next.run(req).await;
    }
    let unread = req.extensions().get::<Unread>().cloned();
    let read = Arc::new(AtomicBool::new(false));
    let req = req.map(|body| deadline_body(body, hub.config.http_body_timeout, read.clone()));
    let mut response = next.run(req).await;
    if !read.load(Ordering::Acquire) {
        if let Some(unread) = unread {
            unread.set();
        }
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

/// `read` becomes true when the body has been read to its end.
fn deadline_body(body: Body, limit: Duration, read: Arc<AtomicBool>) -> Body {
    let deadline = Box::pin(tokio::time::sleep(limit));
    let timed = futures::stream::unfold(Some((body.into_data_stream(), deadline)), move |state| {
        let read = read.clone();
        async move {
            let (mut data, mut deadline) = state?;
            tokio::select! {
                chunk = data.next() => {
                    if chunk.is_none() {
                        read.store(true, Ordering::Release);
                    }
                    chunk.map(|chunk| (chunk, Some((data, deadline))))
                }
                () = &mut deadline => Some((Err(axum::Error::new(BodyTimeout(limit))), None)),
            }
        }
    });
    Body::from_stream(timed)
}

/// The [`BodyTimeout`] somewhere in `error`'s chain, if the error is one.
pub(crate) fn body_timeout<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a BodyTimeout> {
    let mut next = Some(error);
    while let Some(e) = next {
        if let Some(timeout) = e.downcast_ref::<BodyTimeout>() {
            return Some(timeout);
        }
        next = e.source();
    }
    None
}

/// An error response.
#[derive(Debug)]
pub struct Failure {
    status: StatusCode,
    error: ApiError,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(f)
    }
}
impl Failure {
    pub(crate) fn new(status: StatusCode, code: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            error: ApiError::new(code, message),
        }
    }

    pub(crate) fn hint(mut self, hint: impl Into<String>) -> Self {
        self.error.hint = Some(hint.into());
        self
    }

    pub(crate) fn is_not_found(&self) -> bool {
        self.status == StatusCode::NOT_FOUND
    }

    /// Another copy has to answer ([`Failure::moved`]).
    pub(crate) fn is_moved(&self) -> bool {
        self.status == StatusCode::MISDIRECTED_REQUEST
    }

    pub(crate) fn code(&self) -> &str {
        &self.error.code
    }

    pub(crate) fn not_found() -> Self {
        Self::new(StatusCode::NOT_FOUND, codes::NOT_FOUND, NO_SUCH_ROOM)
    }

    /// The server is shutting down and takes no more room changes.
    pub(crate) fn shutting_down() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            codes::SERVER_SHUTDOWN,
            "The server is shutting down; nothing was changed (rooms are kept).",
        )
        .hint("Try again in a moment.")
    }

    /// Another copy runs this room. Only copies see this answer: the one that got the request
    /// looks for the room again.
    pub(crate) fn moved() -> Self {
        Self::new(
            StatusCode::MISDIRECTED_REQUEST,
            NOT_HOME,
            "Another copy of the server runs this room.",
        )
    }

    fn bad_request(code: &str, message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, code, message)
    }

    fn proto(e: &ProtoError) -> Self {
        Self::bad_request(e.code(), e.to_string())
    }

    fn refusal(r: Refusal) -> Self {
        let status = match r.code {
            NOT_HOME => return Self::moved(),
            codes::NOT_FOUND => StatusCode::NOT_FOUND,
            codes::SEND_NOT_ALLOWED => StatusCode::FORBIDDEN,
            codes::ROOM_FULL
            | codes::MODE_MISMATCH
            | codes::TOO_MANY_TRACKS
            | codes::TOO_MANY_SESSIONS => StatusCode::CONFLICT,
            _ => StatusCode::BAD_REQUEST,
        };
        Self::new(status, r.code, r.message)
    }

    /// The request body did not arrive in time.
    pub(crate) fn body_timeout(timeout: &BodyTimeout) -> Self {
        Self::new(
            StatusCode::REQUEST_TIMEOUT,
            codes::INVALID_REQUEST,
            format!(
                "The request body did not arrive within {} s.",
                timeout.0.as_secs_f32()
            ),
        )
        .hint("Send the whole body promptly; split large frames into smaller ones.")
    }

    pub(crate) fn json(rejection: &JsonRejection) -> Self {
        if let Some(timeout) = body_timeout(rejection) {
            return Self::body_timeout(timeout);
        }
        if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
            return Self::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                codes::PAYLOAD_TOO_LARGE,
                format!("The request body is larger than {JSON_BODY_LIMIT} bytes."),
            );
        }
        Self::bad_request(codes::INVALID_REQUEST, rejection.body_text())
            .hint("Send a JSON object with Content-Type: application/json.")
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        (self.status, Json(ApiErrorBody::from(self.error))).into_response()
    }
}

impl From<AuthError> for Failure {
    fn from(e: AuthError) -> Self {
        match e {
            AuthError::Invalid { message, hint } => {
                Self::new(StatusCode::UNAUTHORIZED, codes::UNAUTHORIZED, message).hint(hint)
            }
            AuthError::Unavailable => Self::new(
                StatusCode::SERVICE_UNAVAILABLE,
                codes::ACCOUNTS_UNAVAILABLE,
                e.to_string(),
            )
            .hint("Try again in a moment."),
        }
    }
}

type Answer<T> = Result<T, Failure>;

/// The token of `Authorization: Bearer <access token>`.
pub(crate) fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, token)| token.trim())
}

/// The caller, from `Authorization: Bearer <access token>`. Extractors run before the body
/// is read, so a request without a valid token is answered 401 with its body unread.
impl FromRequestParts<Arc<Hub>> for Identity {
    type Rejection = Failure;

    async fn from_request_parts(parts: &mut Parts, hub: &Arc<Hub>) -> Answer<Self> {
        // Already verified on the way here (`pass_http::route`).
        if let Some(verified) = parts.extensions.get::<Self>() {
            return Ok(verified.clone());
        }
        let token = bearer(&parts.headers).ok_or_else(|| {
            Failure::new(
                StatusCode::UNAUTHORIZED,
                codes::UNAUTHORIZED,
                "Sign in: send Authorization: Bearer <access token>.",
            )
            .hint("Get an access token for the app `silicon-stream` from Silicon Accounts (silicon-stream login).")
        })?;
        Ok(hub.accounts.verify(token).await?)
    }
}

pub(crate) fn room_id(raw: &str) -> Answer<Uuid> {
    Uuid::try_parse(raw).map_err(|_| Failure::not_found())
}

/// A room the caller may join; the live room only if somebody is in it (or was just now).
pub(crate) struct Joinable {
    pub room: Option<Arc<LiveRoom>>,
    pub config: RoomConfig,
    pub membership: Option<crate::organizations::Membership>,
}

/// A room the caller may join, with its configuration; 404 otherwise. During shutdown
/// every live room is closed, which must not read as "no such room": 503 `server_shutdown`,
/// unless Postgres has the room.
pub(crate) async fn joinable(hub: &Hub, raw: &str, me: &Identity) -> Answer<Joinable> {
    if hub.rooms_are_gone() {
        return Err(Failure::shutting_down());
    }
    let (room, config) = match hub.find(room_id(raw)?).await? {
        Place::Here(room) => {
            let config = room.config();
            (Some(room), config)
        }
        Place::Nowhere(config) => (None, config),
        Place::Elsewhere(_) => return Err(Failure::moved()),
        Place::NoRoom => return Err(Failure::not_found()),
    };
    let membership = hub
        .organizations
        .membership(me, config.organization.as_ref())
        .await?;
    // The live room may have changed (or be gone) meanwhile.
    let config = match &room {
        Some(room) => match room.config_versioned() {
            Some((config, _)) => config,
            None if room.has_moved() => return Err(Failure::moved()),
            None if hub.shutdown.is_cancelled() => return Err(Failure::shutting_down()),
            None => return Err(Failure::not_found()),
        },
        None => config,
    };
    if !config.access(me.account.uuid, membership.as_ref()).read {
        return Err(Failure::not_found());
    }
    Ok(Joinable {
        room,
        config,
        membership,
    })
}

/// Whether the caller may see a room that another copy runs, by the saved settings.
pub(crate) async fn joinable_elsewhere(hub: &Hub, id: Uuid, me: &Identity) -> Answer<RoomConfig> {
    let Some(cluster) = &hub.cluster else {
        return Err(Failure::not_found());
    };
    let found = cluster.store().look(id).await;
    let config = found
        .map_err(crate::cluster::Unavailable::from)?
        .ok_or_else(Failure::not_found)?
        .config;
    let membership = hub
        .organizations
        .membership(me, config.organization.as_ref())
        .await?;
    if !config.access(me.account.uuid, membership.as_ref()).read {
        return Err(Failure::not_found());
    }
    Ok(config)
}

pub(crate) async fn owned(hub: &Hub, raw: &str, me: &Identity) -> Answer<Joinable> {
    let found = joinable(hub, raw, me).await?;
    let access = found
        .config
        .access(me.account.uuid, found.membership.as_ref());
    if !access.manage {
        return Err(Failure::new(
            StatusCode::FORBIDDEN,
            codes::FORBIDDEN,
            "Only the room owner or its organization administrators can manage this room.",
        ));
    }
    Ok(found)
}

/// `POST /v1/rooms` and `PATCH /v1/rooms/{room}` bodies, read loosely so a bad rule is
/// `invalid_rule` rather than a generic JSON error.
#[derive(Deserialize)]
struct RoomBody {
    organization: Option<silicon_stream_proto::OrganizationRoom>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    join: Option<serde_json::Value>,
    #[serde(default)]
    send: Option<serde_json::Value>,
}

struct RoomChange {
    name: Option<String>,
    join: Option<Rule<Acct>>,
    send: Option<Rule<Acct>>,
}

async fn room_change(hub: &Hub, body: RoomBody) -> Answer<RoomChange> {
    if let Some(name) = &body.name {
        validate_room_name(name).map_err(|e| Failure::proto(&e))?;
    }
    let join = match body.join {
        Some(rule) => Some(resolve_rule(hub, "join", rule).await?),
        None => None,
    };
    let send = match body.send {
        Some(rule) => Some(resolve_rule(hub, "send", rule).await?),
        None => None,
    };
    Ok(RoomChange {
        name: body.name,
        join,
        send,
    })
}

/// Parses a rule and resolves its accounts to uuids through Silicon Accounts.
async fn resolve_rule(hub: &Hub, field: &str, value: serde_json::Value) -> Answer<Rule<Acct>> {
    let spec: RuleSpec = serde_json::from_value(value).map_err(|e| {
        Failure::bad_request(codes::INVALID_RULE, format!("`{field}` is not a valid rule: {e}."))
            .hint(r#"Use {"mode":"everyone"}, {"mode":"only","accounts":[…]} or {"mode":"except","accounts":[…]}."#)
    })?;
    let parsed = spec.parse_accounts().map_err(|e| Failure::proto(&e))?;
    let resolved: Vec<(AccountSelector, Result<AccountRef, LookupError>)> =
        futures::stream::iter(parsed.accounts().to_vec())
            .map(|selector| async move {
                let found = hub.accounts.resolve(&selector).await;
                (selector, found)
            })
            .buffered(RESOLVE_CONCURRENCY)
            .collect()
            .await;
    let mut seen = HashSet::new();
    let mut accounts = Vec::new();
    let mut unknown = Vec::new();
    for (selector, found) in resolved {
        match found {
            Ok(account) => {
                if seen.insert(account.uuid) {
                    accounts.push(Acct::from(&account));
                }
            }
            Err(LookupError::Unknown) => unknown.push(selector),
            Err(LookupError::Unavailable(message)) => {
                return Err(Failure::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    codes::ACCOUNTS_UNAVAILABLE,
                    message,
                )
                .hint(unavailable_hint(hub.config.accounts_app_secret.is_some())));
            }
        }
    }
    if !unknown.is_empty() {
        let names: Vec<String> = unknown.iter().map(ToString::to_string).collect();
        return Err(Failure::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            codes::UNKNOWN_ACCOUNT,
            format!("Silicon Accounts does not know {}.", names.join(", ")),
        )
        .hint(unknown_account_hint(&unknown)));
    }
    Ok(parsed.with_accounts(accounts))
}

/// The hint for rule entries that could not be looked up. Uuids need the same lookup as ids
/// (a uuid is checked, so a typo is not a rule that silently matches nobody), so naming
/// accounts by uuid is never a way around it.
fn unavailable_hint(has_secret: bool) -> &'static str {
    if has_secret {
        "Silicon Accounts did not answer; try again in a moment."
    } else {
        "Have the accounts sign in to this server first, or ask its operator to set ACCOUNTS_APP_SECRET."
    }
}

/// The hint for rule entries Silicon Accounts does not know, fitting what they are.
fn unknown_account_hint(unknown: &[AccountSelector]) -> &'static str {
    let uuids = unknown
        .iter()
        .filter(|s| matches!(s, AccountSelector::Uuid(_)))
        .count();
    match (uuids, unknown.len() - uuids) {
        (0, _) => {
            "Check the spelling of the ids (c:<handle> for a Carbon, si:<handle> for a Silicon), or name the accounts by uuid."
        }
        (_, 0) => {
            "Check the uuids: each must be the uuid of an existing Silicon Accounts account (or name the accounts by c:/si: id)."
        }
        _ => {
            "Check the ids (c:<handle> or si:<handle>) and the uuids: each must name an existing Silicon Accounts account."
        }
    }
}

async fn meta(State(hub): Shared) -> Json<Meta> {
    Json(hub.meta.clone())
}

/// Whether this copy can take work: `/healthz` says that it runs, this that Postgres answers
/// and that it is not stopping.
async fn ready(State(hub): Shared) -> (StatusCode, &'static str) {
    let ready = !hub.shutdown.is_cancelled() && hub.cluster.as_ref().is_none_or(|c| c.is_ready());
    if ready {
        (StatusCode::OK, "ready")
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "not ready")
    }
}

async fn me(me: Identity) -> Json<AccountRef> {
    Json(me.account)
}

async fn create_room(
    State(hub): Shared,
    me: Identity,
    body: Result<Json<RoomBody>, JsonRejection>,
) -> Answer<(StatusCode, Json<Room>)> {
    let Json(body) = body.map_err(|e| Failure::json(&e))?;
    let organization = body.organization.clone();
    let change = room_change(&hub, body).await?;
    if let Some(policy) = &organization {
        hub.organizations
            .context(&me)
            .await?
            .validate_grants(policy)?;
    }
    let now = OffsetDateTime::now_utc();
    let config = RoomConfig {
        organization,
        id: Uuid::now_v7(),
        name: change.name.unwrap_or_default(),
        owner: Acct::from(&me.account),
        join: change.join.unwrap_or_else(Rule::owner_only),
        send: change.send.unwrap_or_else(Rule::everyone),
        created_at: now,
        updated_at: now,
    };
    let config = hub.create(config).await?;
    tracing::info!(room = %config.id, owner = %me.account, "room created");
    let view = hub.render(&config, counts(None)).await;
    Ok((StatusCode::CREATED, Json(view)))
}

#[derive(Deserialize)]
struct ListQuery {
    include: Option<String>,
}

async fn list_rooms(
    State(hub): Shared,
    me: Identity,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Answer<Json<RoomList>> {
    let Query(query) =
        query.map_err(|e| Failure::bad_request(codes::INVALID_REQUEST, e.body_text()))?;
    let shared = match query.include.as_deref() {
        None => false,
        Some("shared") => true,
        Some(_) => {
            return Err(Failure::bad_request(
                codes::INVALID_REQUEST,
                "include takes one value: shared.",
            )
            .hint("GET /v1/rooms lists the rooms you own; ?include=shared adds the rooms whose join rule names you."));
        }
    };
    // The rooms are closed during shutdown; an empty list would be wrong.
    if hub.rooms_are_gone() {
        return Err(Failure::shutting_down());
    }
    let mut listed = hub.owned_by(&me.account.uuid).await?;
    if shared {
        listed.extend(hub.shared_with(&me.account.uuid).await?);
        if hub.organizations_have_rooms().await? {
            let context = hub.organizations.context(&me).await?;
            let rooms = hub
                .rooms_of_organizations(context.organization_ids())
                .await?;
            listed.extend(rooms.into_iter().filter(|(config, ..)| {
                let affiliation = config
                    .organization
                    .as_ref()
                    .and_then(|org| context.membership(&org.id));
                config.access(me.account.uuid, affiliation.as_ref()).read
            }));
        }
    }
    let ids = hub
        .accounts
        .current(
            listed
                .iter()
                .flat_map(|(config, ..)| config.accounts())
                .collect::<Vec<_>>(),
        )
        .await;
    let rooms = listed
        .into_iter()
        .map(|(config, members, tracks)| config.render(&ids, RoomLive::Counts { members, tracks }))
        .collect();
    Ok(Json(RoomList { rooms }))
}

async fn get_room(State(hub): Shared, me: Identity, Path(raw): Path<String>) -> Answer<Json<Room>> {
    let found = joinable(&hub, &raw, &me).await?;
    let live = found.room.map_or_else(
        || RoomLive::Full {
            members: Vec::new(),
            tracks: Vec::new(),
        },
        |room| room.live_full(),
    );
    Ok(Json(hub.render(&found.config, live).await))
}

async fn update_room(
    State(hub): Shared,
    me: Identity,
    Path(raw): Path<String>,
    body: Result<Json<RoomBody>, JsonRejection>,
) -> Answer<Json<Room>> {
    let Joinable { room, config, .. } = owned(&hub, &raw, &me).await?;
    let Json(body) = body.map_err(|e| Failure::json(&e))?;
    let organization = body.organization.clone();
    let change = room_change(&hub, body).await?;
    if let Some(policy) = &organization {
        if config.organization.as_ref().map(|o| &o.id) != Some(&policy.id) {
            return Err(Failure::bad_request(
                "ownership_immutable",
                "A room’s owner is fixed at creation.",
            ));
        }
        hub.organizations
            .context(&me)
            .await?
            .validate_grants(policy)?;
    } else if config.organization.is_some() {
        owned(&hub, &raw, &me).await?;
    }
    let config = if organization.is_none()
        && change.name.is_none()
        && change.join.is_none()
        && change.send.is_none()
    {
        config
    } else {
        let updated = hub
            .change(config.id, move |c| {
                if let Some(policy) = organization {
                    c.organization = Some(policy);
                }
                if let Some(name) = change.name {
                    c.name = name;
                }
                if let Some(join) = change.join {
                    c.join = join;
                }
                if let Some(send) = change.send {
                    c.send = send;
                }
            })
            .await?;
        tracing::info!(room = %updated.id, "room updated");
        updated
    };
    Ok(Json(hub.render(&config, counts(room.as_ref())).await))
}

async fn delete_room(
    State(hub): Shared,
    me: Identity,
    Path(raw): Path<String>,
) -> Answer<StatusCode> {
    let found = owned(&hub, &raw, &me).await?;
    hub.delete(found.config.id).await?;
    tracing::info!(room = %found.config.id, "room deleted");
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct SendQuery {
    track: Option<String>,
    mode: Option<String>,
}

async fn send(
    State(hub): Shared,
    me: Identity,
    Path(raw): Path<String>,
    query: Result<Query<SendQuery>, QueryRejection>,
    headers: HeaderMap,
    body: Body,
) -> Answer<(StatusCode, Json<SendReceipt>)> {
    let Query(query) =
        query.map_err(|e| Failure::bad_request(codes::INVALID_REQUEST, e.body_text()))?;
    let name = query.track.ok_or_else(|| {
        Failure::bad_request(codes::INVALID_REQUEST, "Name the track: ?track=<name>.")
    })?;
    validate_track_name(&name).map_err(|e| Failure::proto(&e))?;
    let mode = match query.mode.as_deref() {
        None => Mode::Reliable,
        Some(mode) => mode.parse::<Mode>().map_err(|e| Failure::proto(&e))?,
    };
    let content_type = match headers.get(header::CONTENT_TYPE) {
        None => None,
        Some(value) => {
            let value = value.to_str().map_err(|_| {
                Failure::bad_request(
                    codes::INVALID_CONTENT_TYPE,
                    "The Content-Type header is not printable ASCII.",
                )
            })?;
            validate_content_type(value).map_err(|e| Failure::proto(&e))?;
            Some(value.to_owned())
        }
    };
    let Joinable {
        room,
        config,
        membership,
    } = joinable(&hub, &raw, &me).await?;
    if !config.access(me.account.uuid, membership.as_ref()).write {
        return Err(Failure::new(
            StatusCode::FORBIDDEN,
            codes::SEND_NOT_ALLOWED,
            "You may join this room but not send in it.",
        ));
    }
    let max = hub.config.max_frame_bytes as usize;
    let too_large = || {
        Failure::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            codes::PAYLOAD_TOO_LARGE,
            format!("The frame is larger than the {max}-byte limit."),
        )
        .hint("Split it into smaller frames (see limits in GET /v1/meta).")
    };
    let announced = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if announced.is_some_and(|len| len > max as u64) {
        return Err(too_large());
    }
    let payload = axum::body::to_bytes(body, max)
        .await
        .map_err(|e| match body_timeout(&e) {
            Some(timeout) => Failure::body_timeout(timeout),
            None => too_large(),
        })?;
    let room = match room {
        Some(room) => room,
        // Nobody is in it any more, and nobody can come here.
        None if hub.is_stopping() => return Err(Failure::shutting_down()),
        None => match hub.take(config.id).await? {
            Place::Here(room) => room,
            Place::Elsewhere(_) | Place::Nowhere(_) => return Err(Failure::moved()),
            Place::NoRoom => return Err(Failure::not_found()),
        },
    };
    // Its place among the sessions of the account, over all copies.
    let permit = if hub.cluster.is_some() && !room.has_http_session(&me.account.uuid) {
        Some(hub.sessions.acquire(me.account.uuid).await)
    } else {
        None
    };
    let sent = room
        .http_send(HttpSend {
            membership,
            account: me.account,
            name,
            mode,
            content_type,
            payload,
            max_members: hub.config.max_members,
            max_tracks: hub.config.max_tracks_per_session,
            sessions: hub.sessions.clone(),
            permit,
        })
        .map_err(|refusal| {
            // The room was closed while the frame arrived.
            if hub.shutdown.is_cancelled() {
                Failure::shutting_down()
            } else {
                Failure::refusal(refusal)
            }
        })?;
    hub.http_room_active(room.id());
    Ok((
        StatusCode::ACCEPTED,
        Json(SendReceipt {
            delivered_to: sent.delivered,
            track: sent.track,
        }),
    ))
}

async fn websocket(
    State(hub): Shared,
    Path(raw): Path<String>,
    passed: Option<Extension<PassedOn>>,
    upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let room = match room_id(&raw) {
        Ok(room) => room,
        Err(failure) => return failure.into_response(),
    };
    let upgrade = match upgrade {
        Ok(upgrade) => upgrade,
        Err(e) => {
            return Failure::bad_request(codes::INVALID_REQUEST, e.body_text())
                .hint("Connect with a WebSocket client; the token goes in the hello message.")
                .into_response();
        }
    };
    // Refused before any work for it (no token check, no upgrade).
    let Some(slot) = hub.connection_slot() else {
        tracing::debug!("connection limit reached: WebSocket upgrade refused");
        return Failure::new(
            StatusCode::SERVICE_UNAVAILABLE,
            codes::SERVER_BUSY,
            format!(
                "The server has the maximum of {} connections open.",
                hub.config.max_connections
            ),
        )
        .hint("Try again in a moment.")
        .into_response();
    };
    crate::ws::upgrade(hub, upgrade, room, slot, passed.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_account_hints_fit_the_entries() {
        let id = AccountSelector::parse("si:nobody").unwrap();
        let uuid = AccountSelector::parse("6f1c2a7e-3b9d-4c55-9e1a-2d4f8b7c6a01").unwrap();
        let ids = unknown_account_hint(std::slice::from_ref(&id));
        assert!(ids.contains("spelling of the ids"), "{ids}");
        assert!(!ids.contains("Check the uuids"), "{ids}");
        let uuids = unknown_account_hint(std::slice::from_ref(&uuid));
        assert!(uuids.starts_with("Check the uuids"), "{uuids}");
        assert!(!uuids.contains("use uuids"), "{uuids}");
        let both = unknown_account_hint(&[id, uuid]);
        assert!(both.contains("ids") && both.contains("uuids"), "{both}");
    }

    #[test]
    fn unavailable_hints_never_suggest_uuids() {
        for has_secret in [true, false] {
            let hint = unavailable_hint(has_secret);
            assert!(!hint.contains("uuid"), "{hint}");
        }
        assert!(unavailable_hint(false).contains("ACCOUNTS_APP_SECRET"));
        assert!(unavailable_hint(true).contains("try again"));
    }
}
