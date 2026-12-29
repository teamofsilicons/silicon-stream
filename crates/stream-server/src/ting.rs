//! Explicit invitations and recipient consent. No frame, payload, or relay queue uses Ting.
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Json;
use axum::extract::{Path, State, rejection::JsonRejection};
use axum::http::{HeaderMap, StatusCode};
use lru::LruCache;
use serde_json::{Value, json};
use silicon_accounts_client::{AccountsClient, IssueAppVerification, IssueUserVerification};
use silicon_stream_proto::{
    InviteReceipt, InviteRequest, NotificationInfo, RoomLive, parse_account_ref,
};
use tokio::sync::{Mutex, Semaphore};
use uuid::Uuid;

use crate::accounts::{Identity, LookupError};
use crate::cluster::{Place, Unavailable};
use crate::config::{AppSecret, Config, check_origin};
use crate::http::{Failure, Joinable, bearer, owned};
use crate::hub::Hub;
use crate::live::LiveRoom;
use crate::rooms::RoomConfig;

type Result<T> = std::result::Result<T, Failure>;

/// Most notifications of one account in a [`MINUTE`].
const MOST_PER_MINUTE: u32 = 30;
const MINUTE: Duration = Duration::from_secs(60);

pub(crate) struct Ting {
    origin: String,
    app_id: String,
    secret: AppSecret,
    accounts: AccountsClient,
    http: reqwest::Client,
    registered: Mutex<bool>,
    slots: Semaphore,
    rates: std::sync::Mutex<LruCache<silicon_stream_proto::AccountUuid, (Instant, u32)>>,
}

fn unavailable() -> Failure {
    Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "notifications_unavailable",
        "Stream notifications are not configured.",
    )
    .hint("The operator must set SILICON_TING_BACKEND_URL and ACCOUNTS_APP_SECRET.")
}

fn upstream() -> Failure {
    Failure::new(
        StatusCode::BAD_GATEWAY,
        "ting_unavailable",
        "Ting did not return a valid answer; the invitation may have been accepted.",
    )
    .hint("Retry the exact same request and request_id. Do not create a new invitation to retry.")
}

impl Ting {
    pub(crate) fn new(config: &Config) -> anyhow::Result<Option<Self>> {
        let Some(origin) = &config.ting_backend_url else {
            return Ok(None);
        };
        check_origin(origin)?;
        let secret = config
            .accounts_app_secret
            .clone()
            .ok_or_else(|| anyhow::anyhow!("Ting requires ACCOUNTS_APP_SECRET"))?;
        Ok(Some(Self {
            origin: origin.trim_end_matches('/').to_owned(),
            app_id: config.accounts_app_id.clone(),
            secret,
            accounts: AccountsClient::builder()
                .base_url(config.accounts())
                .timeout(Duration::from_secs(10))
                .max_retries(0)
                .build()?,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .connect_timeout(Duration::from_secs(3))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            registered: Mutex::new(false),
            slots: Semaphore::new(8),
            rates: std::sync::Mutex::new(LruCache::new(
                NonZeroUsize::new(4096).unwrap_or(NonZeroUsize::MIN),
            )),
        }))
    }

    fn type_name(&self) -> String {
        format!("{}.roomInvitation", self.app_id)
    }

    /// Counts one more notification of this account, over all copies.
    async fn rate(&self, hub: &Hub, who: silicon_stream_proto::AccountUuid) -> Result<()> {
        let allowed = match &hub.cluster {
            Some(cluster) => cluster
                .store()
                .count_invitation(&who.to_string(), MOST_PER_MINUTE, MINUTE)
                .await
                .map_err(Unavailable::from)?,
            None => self.rate_here(who),
        };
        if !allowed {
            return Err(Failure::new(
                StatusCode::TOO_MANY_REQUESTS,
                "notification_rate_limit",
                "Wait a minute before sending more notifications.",
            ));
        }
        Ok(())
    }

    fn rate_here(&self, who: silicon_stream_proto::AccountUuid) -> bool {
        let mut rates = crate::sync::lock(&self.rates);
        let (since, count) = rates.get_or_insert_mut(who, || (Instant::now(), 0));
        if since.elapsed() >= MINUTE {
            *since = Instant::now();
            *count = 0;
        }
        *count += 1;
        *count <= MOST_PER_MINUTE
    }

    async fn proof(&self, scope: &str, subject: Option<&str>) -> Result<String> {
        let app = self.accounts.as_app(&self.app_id, self.secret.expose());
        let key = format!("stream-ting-{}", Uuid::new_v4());
        let issued = if let Some(subject) = subject {
            app.issue_user_verification(
                &IssueUserVerification {
                    subject_token: subject.to_owned(),
                    receiving_app: "ting".into(),
                    scopes: vec![scope.into()],
                    access_ttl_seconds: Some(60),
                },
                Some(&key),
            )
            .await
        } else {
            app.issue_app_verification(
                &IssueAppVerification {
                    receiving_app: "ting".into(),
                    scopes: vec![scope.into()],
                    access_ttl_seconds: Some(60),
                },
                Some(&key),
            )
            .await
        }
        .map_err(|_| {
            Failure::new(
                StatusCode::BAD_GATEWAY,
                "ting_authority_unavailable",
                "Silicon Accounts could not authorize this notification operation.",
            )
        })?;
        if issued.proof_token.expose().is_empty()
            || issued
                .receiving_app
                .as_deref()
                .is_some_and(|id| id != "ting")
            || !issued.scopes.iter().any(|s| s == scope)
        {
            return Err(Failure::new(
                StatusCode::BAD_GATEWAY,
                "ting_authority_invalid",
                "Silicon Accounts returned an incompatible notification proof.",
            ));
        }
        Ok(issued.proof_token.expose().to_owned())
    }

    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
        proof: Option<&str>,
    ) -> Result<Value> {
        let mut req = self.http.request(method, format!("{}{path}", self.origin));
        if let Some(body) = body {
            req = req.json(body);
        }
        if let Some(proof) = proof {
            req = req.bearer_auth(proof);
        }
        let mut res = req.send().await.map_err(|_| upstream())?;
        let status = res.status();
        let mut bytes = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(|_| upstream())? {
            if bytes.len() + chunk.len() > 1024 * 1024 {
                return Err(upstream());
            }
            bytes.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| upstream())?;
        if !status.is_success() {
            let code = value["error"]["code"]
                .as_str()
                .filter(|c| {
                    c.len() < 100 && c.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                })
                .unwrap_or("rejected");
            let response_status = match status.as_u16() {
                400 | 404 | 409 | 422 | 429 => {
                    StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY)
                }
                401 | 403 => StatusCode::FORBIDDEN,
                _ => StatusCode::BAD_GATEWAY,
            };
            return Err(Failure::new(response_status, &format!("ting_{code}"), format!("Ting rejected the request ({code})."))
                .hint("Check the recipient's Stream subscription and the current Ting session ID. A session-targeted invitation is never sent to another session."));
        }
        Ok(value)
    }

    async fn ensure_type(&self) -> Result<()> {
        let mut ready = self.registered.lock().await;
        if *ready {
            return Ok(());
        }
        let path = format!("/v1/apps/{}/types", self.app_id);
        let catalog = self.call(reqwest::Method::GET, &path, None, None).await?;
        let name = self.type_name();
        if !catalog["items"]
            .as_array()
            .is_some_and(|items| items.iter().any(|t| t["type"] == name))
        {
            let proof = self.proof("types.manage", None).await?;
            let body = json!({"type":name,"description":"An invitation to join a Stream room. Access rules still apply; acceptance does not mean the recipient joined.","schema":{
                "type":"object","additionalProperties":false,
                "required":["room_id","request_id","message","from_session"],
                "properties":{"room_id":{"type":"string","format":"uuid"},"request_id":{"type":"string","format":"uuid"},
                    "message":{"type":"string","maxLength":1000},"from_session":{"type":["string","null"]}}
            }});
            self.call(reqwest::Method::POST, &path, Some(&body), Some(&proof))
                .await?;
        }
        *ready = true;
        Ok(())
    }
}

pub(crate) async fn info(State(hub): State<Arc<Hub>>) -> Json<NotificationInfo> {
    Json(NotificationInfo {
        enabled: hub.ting.is_some(),
        ting_api_url: hub.ting.as_ref().map(|t| t.origin.clone()),
        app_id: hub.config.accounts_app_id.clone(),
        invitation_type: format!("{}.roomInvitation", hub.config.accounts_app_id),
    })
}

/// Explicit recipient consent: delegated authority is derived only from this caller's token.
pub(crate) async fn enable(
    State(hub): State<Arc<Hub>>,
    identity: Identity,
    headers: HeaderMap,
) -> Result<Json<Value>> {
    let ting = hub.ting.as_ref().ok_or_else(unavailable)?;
    ting.rate(&hub, identity.account.uuid).await?;
    let _slot = ting.slots.try_acquire().map_err(|_| {
        Failure::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "notifications_busy",
            "Try again in a moment.",
        )
    })?;
    // The token `identity` was verified from.
    let token = bearer(&headers).ok_or_else(unavailable)?;
    let proof = ting.proof("subscriptions.register", Some(token)).await?;
    let body = json!({"app_id":ting.app_id,"for":identity.account.uuid});
    Ok(Json(
        ting.call(
            reqwest::Method::POST,
            "/v1/subscriptions",
            Some(&body),
            Some(&proof),
        )
        .await?,
    ))
}

pub(crate) async fn invite(
    State(hub): State<Arc<Hub>>,
    identity: Identity,
    Path(raw): Path<String>,
    body: std::result::Result<Json<InviteRequest>, JsonRejection>,
) -> Result<Json<InviteReceipt>> {
    let Joinable { room, config, .. } = owned(&hub, &raw, &identity).await?;
    let room = InvitedTo {
        hub: &hub,
        room,
        config: &config,
    };
    let Json(body) = body.map_err(|e| Failure::json(&e))?;
    if body.request_id.is_nil()
        || body.message.len() > 1000
        || body.message.chars().any(|c| c.is_control() && c != '\n')
        || body.ting_session_id.as_ref().is_some_and(|id| {
            !id.starts_with("recv_")
                || id.len() <= 5
                || id.len() > 255
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        })
    {
        return Err(Failure::new(
            StatusCode::BAD_REQUEST,
            "invalid_invitation",
            "Use a nonzero request_id, a message of at most 1000 bytes, and a Ting receiver ID (recv_…), not a Stream session UUID.",
        ));
    }
    room.active_source(&identity, &body).await?;
    if let Some(target) = body.recipient.strip_prefix("team:") {
        let (org, team) = target.split_once('/').ok_or_else(invalid_team)?;
        if body.ting_session_id.is_some()
            || !config
                .organization
                .as_ref()
                .is_some_and(|o| o.id == org && o.teams.contains_key(team))
        {
            return Err(invalid_team());
        }
        let (ting, mut proof, _slot) = publisher(&hub, &identity).await?;
        let mut roster = hub.organizations.roster(&identity, org).await?;
        let recipients = roster
            .teams
            .iter()
            .find(|t| t.id == team)
            .ok_or_else(invalid_team)?
            .members
            .clone();
        let mut results = Vec::new();
        let mut checked = Instant::now();
        for recipient in recipients {
            if recipient == identity.account.uuid {
                continue;
            }
            if checked.elapsed() >= Duration::from_secs(15) {
                hub.accounts.verify(identity.token.expose()).await?;
                roster = hub.organizations.roster(&identity, org).await?;
                proof = ting.proof("tings.send", None).await?;
                checked = Instant::now();
            }
            room.active_source(&identity, &body).await?;
            let membership = roster.membership(recipient, &hub.config.accounts_app_id);
            let still_on_team = roster
                .teams
                .iter()
                .any(|t| t.id == team && t.members.contains(&recipient));
            if !still_on_team
                || !room.now().await?.is_some_and(|c| {
                    c.organization
                        .as_ref()
                        .is_some_and(|o| o.id == org && o.teams.contains_key(team))
                        && c.access(recipient, membership.as_ref()).read
                })
            {
                continue;
            }
            let result = publish(
                &hub,
                ting,
                &proof,
                config.id,
                &identity,
                &body,
                recipient,
                Some(target),
            )
            .await;
            results.push(match result {
                Ok(receipt) => json!({"recipient":recipient,"notification":receipt}),
                Err(e) => {
                    json!({"recipient":recipient,"error":{"code":e.code(),"message":e.to_string()}})
                }
            });
        }
        let status = if results.iter().any(|r| r.get("error").is_some()) {
            "partial"
        } else {
            "complete"
        };
        return Ok(Json(InviteReceipt {
            request_id: body.request_id,
            notification: json!({"status":status,"recipients":results}),
        }));
    }
    let selector = parse_account_ref(&body.recipient)
        .map_err(|e| Failure::new(StatusCode::BAD_REQUEST, "invalid_recipient", e.to_string()))?;
    let recipient = hub.accounts.resolve(&selector).await.map_err(|e| match e {
        LookupError::Unknown => Failure::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unknown_account",
            "The recipient does not exist.",
        ),
        LookupError::Unavailable(_) => Failure::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "accounts_unavailable",
            "The recipient could not be verified.",
        ),
    })?;
    let check_recipient = async || {
        let membership = if let Some(org) = &config.organization {
            hub.organizations
                .roster(&identity, &org.id)
                .await?
                .membership(recipient.uuid, &hub.config.accounts_app_id)
        } else {
            None
        };
        room.active_source(&identity, &body).await?;
        let config = room.now().await?.ok_or_else(Failure::not_found)?;
        if !config.access(recipient.uuid, membership.as_ref()).read {
            return Err(Failure::new(
                StatusCode::FORBIDDEN,
                "recipient_cannot_join",
                "Allow the recipient to join this room before inviting them.",
            ));
        }
        Ok(())
    };
    check_recipient().await?;
    let (ting, proof, _slot) = publisher(&hub, &identity).await?;
    check_recipient().await?;
    let notification = publish(
        &hub,
        ting,
        &proof,
        config.id,
        &identity,
        &body,
        recipient.uuid,
        None,
    )
    .await?;
    Ok(Json(InviteReceipt {
        request_id: body.request_id,
        notification,
    }))
}

/// The room somebody is invited to. It may change or go away while invitations are sent.
struct InvitedTo<'a> {
    hub: &'a Hub,
    room: Option<Arc<LiveRoom>>,
    config: &'a RoomConfig,
}

impl InvitedTo<'_> {
    /// Its settings right now; `None` when it is gone.
    async fn now(&self) -> Result<Option<RoomConfig>> {
        if let Some(room) = &self.room
            && !room.has_moved()
        {
            return Ok(room.config_versioned().map(|(config, _)| config));
        }
        Ok(match self.hub.find(self.config.id).await? {
            Place::Here(room) => room.config_versioned().map(|(config, _)| config),
            Place::Nowhere(config) => Some(config),
            Place::NoRoom => None,
            Place::Elsewhere(_) => return Err(Failure::moved()),
        })
    }

    /// The room is there, and so is the session the invitation says it comes from.
    async fn active_source(&self, identity: &Identity, body: &InviteRequest) -> Result<()> {
        if self.now().await?.is_none() {
            return Err(Failure::not_found());
        }
        let Some(source) = body.from_session else {
            return Ok(());
        };
        let live = self.room.as_ref().map(|room| room.live_full());
        let active = matches!(live, Some(RoomLive::Full { members, .. }) if members.iter().any(|m| m.session == source && m.uuid == identity.account.uuid));
        if !active {
            return Err(Failure::new(
                StatusCode::CONFLICT,
                "source_session_gone",
                "Your originating Stream session is no longer active in this room.",
            ));
        }
        Ok(())
    }
}

async fn publisher<'a>(
    hub: &'a Hub,
    identity: &Identity,
) -> Result<(&'a Ting, String, tokio::sync::SemaphorePermit<'a>)> {
    let ting = hub.ting.as_ref().ok_or_else(unavailable)?;
    ting.rate(hub, identity.account.uuid).await?;
    let _slot = ting.slots.try_acquire().map_err(|_| {
        Failure::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "notifications_busy",
            "Try again in a moment.",
        )
    })?;
    ting.ensure_type().await?;
    let proof = ting.proof("tings.send", None).await?;
    Ok((ting, proof, _slot))
}

fn invalid_team() -> Failure {
    Failure::new(
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid_team_invitation",
        "Choose a team with a saved grant in this organization room. A team invitation is account-wide.",
    )
}

#[allow(clippy::too_many_arguments)]
async fn publish(
    hub: &Hub,
    ting: &Ting,
    proof: &str,
    room: Uuid,
    identity: &Identity,
    body: &InviteRequest,
    recipient: silicon_stream_proto::AccountUuid,
    team: Option<&str>,
) -> Result<Value> {
    let mut notification = json!({"type":ting.type_name(),"for":recipient,"from":identity.account.uuid,
        "key":format!("stream:{}:{}:{}", identity.account.uuid, room, body.request_id),
        "data":{"room_id":room,"request_id":body.request_id,"message":body.message,"from_session":body.from_session},
        "metadata":{"url":format!("{}/streams/{}",hub.config.stream_url.trim_end_matches('/'),room)}});
    if let Some(team) = team {
        notification["key"] = json!(format!(
            "stream:{}:{}:{}:{}",
            identity.account.uuid, room, body.request_id, recipient
        ));
        notification["metadata"]["team"] = json!(team);
    }
    if let Some(target) = &body.ting_session_id {
        notification["session_id"] = json!(target);
    }
    ting.call(
        reqwest::Method::POST,
        "/v1/tings",
        Some(&notification),
        Some(proof),
    )
    .await
}
