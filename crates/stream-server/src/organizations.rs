//! Current organization authority for the exact Stream work account.
use axum::extract::State;
use axum::{Json, http::StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use silicon_stream_proto::{AccountUuid, OrganizationRoom, TeamAccess};
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::accounts::Identity;
use crate::contacts::Result;
use crate::http::Failure;
use crate::hub::Hub;

#[derive(Serialize, Deserialize)]
pub struct Context {
    account_uuid: AccountUuid,
    pub organizations: Vec<Organization>,
    groups: HashSet<String>,
    share_targets: Vec<Target>,
}
#[derive(Serialize, Deserialize)]
pub struct Organization {
    pub org_id: String,
    name: String,
    capabilities: Caps,
}
#[derive(Serialize, Deserialize)]
struct Caps {
    owner: bool,
    admin: bool,
}
#[derive(Serialize, Deserialize)]
struct Target {
    #[serde(rename = "type")]
    kind: String,
    id: String,
    name: String,
    org_id: String,
}

#[derive(Clone, Default)]
pub struct Membership {
    id: String,
    pub admin: bool,
    teams: HashSet<String>,
}
impl Membership {
    pub fn applies(&self, policy: &OrganizationRoom) -> bool {
        self.id == policy.id
    }
    pub fn team_access(&self, policy: &OrganizationRoom) -> Option<TeamAccess> {
        self.teams
            .iter()
            .filter_map(|t| policy.teams.get(t).copied())
            .max()
    }
}
impl Context {
    /// The ids of the account's organizations.
    pub fn organization_ids(&self) -> Vec<String> {
        self.organizations
            .iter()
            .map(|o| o.org_id.clone())
            .collect()
    }
    pub fn membership(&self, org: &str) -> Option<Membership> {
        let row = self.organizations.iter().find(|o| o.org_id == org)?;
        if !self.groups.contains(&format!("organization:{org}")) {
            return None;
        }
        let prefix = format!("team:{org}/");
        Some(Membership {
            id: org.to_owned(),
            admin: row.capabilities.admin || row.capabilities.owner,
            teams: self
                .groups
                .iter()
                .filter_map(|g| g.strip_prefix(&prefix).map(str::to_owned))
                .collect(),
        })
    }
    pub fn validate_grants(&self, policy: &OrganizationRoom) -> Result<()> {
        if !self.membership(&policy.id).is_some_and(|m| m.admin) {
            return Err(Failure::new(
                StatusCode::FORBIDDEN,
                "organization_manager_required",
                "An organization owner or admin can manage its rooms.",
            ));
        }
        if policy.teams.len() > 256
            || policy.teams.keys().any(|id| {
                !self.share_targets.iter().any(|t| {
                    t.kind == "team"
                        && t.org_id == policy.id
                        && t.id == format!("{}/{id}", policy.id)
                })
            })
        {
            return Err(Failure::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_team",
                "Choose current teams from the room’s organization (up to 256).",
            ));
        }
        Ok(())
    }
}
pub struct Organizations {
    base: url::Url,
    http: reqwest::Client,
}
fn unavailable() -> Failure {
    Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "organizations_unavailable",
        "Silicon Organizations could not verify current room access.",
    )
}
impl Organizations {
    pub fn new(origin: &str, app: &str) -> anyhow::Result<Self> {
        let mut base = url::Url::parse(origin)?;
        base.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("Invalid Organizations origin"))?
            .extend(["v1", "integrations", app]);
        Ok(Self {
            base,
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(3))
                .timeout(Duration::from_secs(10))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
        })
    }
    async fn get(&self, identity: &Identity, path: &[&str]) -> Result<Value> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|()| unavailable())?
            .extend(path);
        let mut res = self
            .http
            .get(url)
            .bearer_auth(identity.token.expose())
            .send()
            .await
            .map_err(|_| unavailable())?;
        match res.status().as_u16() {
            200 => {}
            401 => {
                return Err(Failure::new(
                    StatusCode::UNAUTHORIZED,
                    "organization_session_ended",
                    "Renew the Stream access token for this work account.",
                ));
            }
            403 | 404 => return Err(Failure::not_found()),
            _ => return Err(unavailable()),
        }
        let mut data = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(|_| unavailable())? {
            if data.len() + chunk.len() > 4 * 1024 * 1024 {
                return Err(unavailable());
            }
            data.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&data).map_err(|_| unavailable())
    }
    pub async fn context(&self, me: &Identity) -> Result<Context> {
        let ctx: Context =
            serde_json::from_value(self.get(me, &["me"]).await?).map_err(|_| unavailable())?;
        if ctx.account_uuid != me.account.uuid {
            return Err(unavailable());
        }
        Ok(ctx)
    }
    pub async fn membership(
        &self,
        me: &Identity,
        policy: Option<&OrganizationRoom>,
    ) -> Result<Option<Membership>> {
        match policy {
            Some(p) => Ok(self.context(me).await?.membership(&p.id)),
            None => Ok(None),
        }
    }
    pub async fn roster(&self, me: &Identity, org: &str) -> Result<Roster> {
        let raw = self.get(me, &["orgs", org]).await?;
        if raw["org"]["org_id"] != org || raw["capabilities"]["admin"] != true {
            return Err(Failure::not_found());
        }
        serde_json::from_value(raw).map_err(|_| unavailable())
    }
}
pub async fn list(State(hub): State<Arc<Hub>>, me: Identity) -> Result<Json<Context>> {
    Ok(Json(hub.organizations.context(&me).await?))
}

// The admin-only roster supplies recipient eligibility for Ting. Member and team
// additions/exclusions apply on top of the organization's base policy.
#[derive(Deserialize)]
pub struct Roster {
    org: OrgPolicy,
    members: Vec<Member>,
    pub teams: Vec<Team>,
}
#[derive(Deserialize)]
struct OrgPolicy {
    org_id: String,
    settings: AppPolicy,
}
#[derive(Deserialize)]
enum Mode {
    #[serde(rename = "everywhere")]
    Everywhere,
    #[serde(rename = "only")]
    Only,
    #[serde(rename = "except")]
    Except,
}
#[derive(Deserialize)]
struct AppPolicy {
    mode: Mode,
    apps: BTreeSet<String>,
    extra_apps: BTreeSet<String>,
    excluded_apps: BTreeSet<String>,
}
#[derive(Deserialize)]
struct Member {
    uuid: AccountUuid,
    effective_admin: bool,
    removed_at: Option<i64>,
    settings: AppPolicy,
}
#[derive(Deserialize)]
pub struct Team {
    pub id: String,
    pub members: BTreeSet<AccountUuid>,
    settings: AppPolicy,
}
impl Roster {
    pub fn membership(&self, who: AccountUuid, app: &str) -> Option<Membership> {
        let member = self
            .members
            .iter()
            .find(|m| m.uuid == who && m.removed_at.is_none())?;
        let base = &self.org.settings;
        let teams: Vec<_> = self
            .teams
            .iter()
            .filter(|t| t.members.contains(&who))
            .collect();
        let policies: Vec<_> = std::iter::once(base)
            .chain(std::iter::once(&member.settings))
            .chain(teams.iter().map(|t| &t.settings))
            .collect();
        let allowed = match base.mode {
            Mode::Everywhere => true,
            Mode::Only => base.apps.contains(app),
            Mode::Except => !base.apps.contains(app),
        };
        if policies.iter().any(|p| p.excluded_apps.contains(app))
            || !(allowed || policies.iter().any(|p| p.extra_apps.contains(app)))
        {
            return None;
        }
        Some(Membership {
            id: self.org.org_id.clone(),
            admin: member.effective_admin,
            teams: teams.iter().map(|t| t.id.clone()).collect(),
        })
    }
}
