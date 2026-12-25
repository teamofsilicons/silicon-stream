//! The signed-in account's Silicon Contacts address book. Only fixed Contacts routes
//! receive delegated proofs. A proof is reused only for the same Stream token and scope.
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing::get};
use bytes::Bytes;
use lru::LruCache;
use reqwest::Method;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use silicon_accounts_client::{IssueUserVerification, ProofKind};
use silicon_stream_proto::Token;
use uuid::Uuid;

use crate::accounts::Identity;
use crate::http::{Failure, bearer};
use crate::hub::Hub;

pub(crate) type Result<T> = std::result::Result<T, Failure>;
const READ: &str = "contacts.read";
const WRITE: &str = "contacts.write";
const RECEIVER: &str = "silicon-contacts";

type ProofSlot = Arc<tokio::sync::Mutex<Option<(Token, Instant)>>>;
type ProofCache = LruCache<([u8; 32], &'static str), ProofSlot>;

pub struct Contacts {
    origin: String,
    http: reqwest::Client,
    proofs: Mutex<ProofCache>,
}

pub fn routes() -> Router<Arc<Hub>> {
    Router::new()
        .route("/v1/contacts", get(list).post(save))
        .route("/v1/contacts/{uuid}", get(detail).delete(remove))
        .route("/v1/contacts/photos/{photo}", get(photo))
}

pub(crate) fn unavailable() -> Failure {
    Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "contacts_unavailable",
        "Silicon Contacts could not complete this request. Try again.",
    )
}

pub(crate) fn invalid(message: &str) -> Failure {
    Failure::new(StatusCode::BAD_REQUEST, "invalid_request", message)
}

impl Contacts {
    pub fn new(origin: &str) -> anyhow::Result<Self> {
        Ok(Self {
            origin: origin.trim_end_matches('/').to_owned(),
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(3))
                .timeout(Duration::from_secs(25))
                .build()?,
            proofs: Mutex::new(LruCache::new(
                NonZeroUsize::new(512).unwrap_or(NonZeroUsize::MIN),
            )),
        })
    }

    pub(crate) async fn read(
        &self,
        hub: &Hub,
        headers: &HeaderMap,
        me: &Identity,
    ) -> Result<Token> {
        self.proof(hub, headers, me, READ).await
    }

    async fn proof(
        &self,
        hub: &Hub,
        headers: &HeaderMap,
        me: &Identity,
        scope: &'static str,
    ) -> Result<Token> {
        let subject = bearer(headers).ok_or_else(unavailable)?;
        let key = (Sha256::digest(subject.as_bytes()).into(), scope);
        let slot = crate::sync::lock(&self.proofs)
            .get_or_insert_mut(key, || Arc::default())
            .clone();
        let mut cached = slot.lock().await;
        if let Some((proof, until)) = &*cached
            && *until > Instant::now()
        {
            return Ok(proof.clone());
        }
        let started = Instant::now();
        let issued = hub
            .accounts
            .app()?
            .issue_user_verification(
                &IssueUserVerification {
                    receiving_app: RECEIVER.to_owned(),
                    subject_token: subject.to_owned(),
                    scopes: vec![scope.to_owned()],
                    access_ttl_seconds: Some(300),
                },
                Some(&Uuid::new_v4().to_string()),
            )
            .await
            .map_err(|_| unavailable())?;
        if issued.kind != Some(ProofKind::UserVerification)
            || issued.receiving_app.as_deref() != Some(RECEIVER)
            || issued
                .user
                .as_ref()
                .and_then(|u| silicon_stream_proto::AccountUuid::parse_str(&u.uuid).ok())
                != Some(me.account.uuid)
            || !issued.scopes.iter().any(|s| s == scope)
            || issued.proof_token.expose().is_empty()
        {
            return Err(unavailable());
        }
        let proof = Token::new(issued.proof_token.expose());
        if let Some(expires) = issued.expires_at {
            let remaining = (expires - time::OffsetDateTime::now_utc())
                .whole_seconds()
                .saturating_sub(5);
            if remaining > 0 {
                *cached = Some((
                    proof.clone(),
                    started + Duration::from_secs(remaining.min(240) as u64),
                ));
            }
        }
        Ok(proof)
    }

    async fn request(
        &self,
        proof: &Token,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Bytes> {
        let mut req = self
            .http
            .request(method, format!("{}/v1/{path}", self.origin))
            .header(header::AUTHORIZATION, format!("Proof {}", proof.expose()))
            .query(query);
        if let Some(body) = body {
            req = req.json(body);
        }
        let mut response = req.send().await.map_err(|_| unavailable())?;
        let status = response.status();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
            if bytes.len() + chunk.len() > 5 * 1024 * 1024 {
                return Err(unavailable());
            }
            bytes.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            let error: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
            return Err(match status.as_u16() {
                400 | 404 | 409 | 413 | 422 | 429 => Failure::new(
                    status,
                    error["error"]["code"].as_str().unwrap_or("contacts_error"),
                    error["error"]["message"]
                        .as_str()
                        .unwrap_or("Silicon Contacts refused this request."),
                ),
                401 | 403 => Failure::new(
                    StatusCode::FORBIDDEN,
                    "contacts_access_denied",
                    "Silicon Contacts access was refused.",
                ),
                _ => unavailable(),
            });
        }
        Ok(bytes.into())
    }

    pub(crate) async fn get(
        &self,
        proof: &Token,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<Value> {
        let bytes = self.request(proof, Method::GET, path, query, None).await?;
        serde_json::from_slice(&bytes).map_err(|_| unavailable())
    }

    pub(crate) async fn saved(&self, proof: &Token, uuid: &str) -> Result<Option<Value>> {
        match self.get(proof, &format!("contacts/{uuid}"), &[]).await {
            Ok(row) => Ok(Some(row)),
            Err(e) if e.code() == "contact_not_found" => Ok(None),
            Err(e) => Err(e),
        }
    }
}

async fn list(
    State(hub): State<Arc<Hub>>,
    me: Identity,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>> {
    let proof = hub.contacts.read(&hub, &headers, &me).await?;
    let mut params = Vec::new();
    for key in ["q", "limit", "offset", "kind", "trust"] {
        if let Some(value) = query.get(key) {
            params.push((key, value.clone()));
        }
    }
    Ok(Json(hub.contacts.get(&proof, "contacts", &params).await?))
}

async fn detail(
    State(hub): State<Arc<Hub>>,
    me: Identity,
    headers: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Json<Value>> {
    let account = silicon_stream_proto::parse_account_ref(&raw)
        .map_err(|_| invalid("Enter an account ID or UUID."))?;
    let proof = hub.contacts.read(&hub, &headers, &me).await?;
    Ok(Json(
        hub.contacts
            .get(&proof, &format!("contacts/{account}"), &[])
            .await?,
    ))
}

async fn remove(
    State(hub): State<Arc<Hub>>,
    me: Identity,
    headers: HeaderMap,
    Path(raw): Path<String>,
) -> Result<StatusCode> {
    let account = silicon_stream_proto::AccountUuid::parse_str(&raw)
        .map_err(|_| invalid("Supply the permanent account identifier."))?;
    let proof = hub.contacts.proof(&hub, &headers, &me, WRITE).await?;
    hub.contacts
        .request(
            &proof,
            Method::DELETE,
            &format!("contacts/{account}"),
            &[],
            None,
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

// Contacts saves complete snapshots. Forward only its documented writable fields.
#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct ContactInput {
    id: String,
    name: String,
    trust: u8,
    #[serde(default)]
    note: String,
    #[serde(default)]
    email: String,
    #[serde(default)]
    phone: String,
    photo_id: Option<Uuid>,
    birthday_month: Option<u8>,
    birthday_day: Option<u8>,
    birthday_year: Option<u16>,
}

async fn save(
    State(hub): State<Arc<Hub>>,
    me: Identity,
    headers: HeaderMap,
    body: std::result::Result<Json<ContactInput>, JsonRejection>,
) -> Result<Json<Value>> {
    let Json(input) = body.map_err(|e| Failure::json(&e))?;
    if input.trust == 0 || input.name.trim().is_empty() || input.name.len() > 200 {
        return Err(invalid(
            "Use a name of 1–200 bytes and a trust level of 1–255.",
        ));
    }
    silicon_stream_proto::parse_account_ref(&input.id)
        .map_err(|_| invalid("Enter an account ID or UUID."))?;
    let proof = hub.contacts.proof(&hub, &headers, &me, WRITE).await?;
    let bytes = hub
        .contacts
        .request(
            &proof,
            Method::POST,
            "contacts",
            &[],
            Some(&serde_json::to_value(input).map_err(|_| unavailable())?),
        )
        .await?;
    Ok(Json(
        serde_json::from_slice(&bytes).map_err(|_| unavailable())?,
    ))
}

async fn photo(
    State(hub): State<Arc<Hub>>,
    me: Identity,
    headers: HeaderMap,
    Path(raw): Path<String>,
) -> Result<Response> {
    let id = Uuid::parse_str(&raw).map_err(|_| invalid("Invalid contact photo ID."))?;
    let proof = hub.contacts.read(&hub, &headers, &me).await?;
    let bytes = hub
        .contacts
        .request(&proof, Method::GET, &format!("photos/{id}"), &[], None)
        .await?;
    if !bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Err(unavailable());
    }
    Ok((
        [
            (header::CONTENT_TYPE, "image/png"),
            (header::CACHE_CONTROL, "private, no-store"),
        ],
        bytes,
    )
        .into_response())
}
