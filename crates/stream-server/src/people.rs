//! People shown to the requesting account. Room identities are scoped to rooms the
//! caller can see. Saved names, photos and trust are always read on the caller's behalf.
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::{Json, Router, routing::get};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use silicon_stream_proto::AccountUuid;
use silicon_stream_proto::{AccountRef, AccountSelector, RoomLive, Token, parse_account_ref};
use uuid::Uuid;

use crate::accounts::Identity;
use crate::cluster::Place;
use crate::contacts::{Result, invalid, unavailable};
use crate::http::{Failure, joinable, joinable_elsewhere, room_id};
use crate::hub::Hub;
use crate::pass_http::room_at;

pub fn routes() -> Router<Arc<Hub>> {
    Router::new()
        .route("/v1/people", get(search))
        .route("/v1/people/resolve", get(resolve))
}

#[derive(Clone, Serialize)]
struct Person {
    #[serde(flatten)]
    account: AccountRef,
    name: String,
    account_name: String,
    pfp_url: Option<String>,
    photo_id: Option<Uuid>,
    trust: u8,
}

impl From<AccountRef> for Person {
    fn from(account: AccountRef) -> Self {
        Self {
            name: account.to_string(),
            account,
            account_name: String::new(),
            pfp_url: None,
            photo_id: None,
            trust: 0,
        }
    }
}

impl Person {
    fn profile(profile: &Value) -> Result<Self> {
        let account: AccountRef =
            serde_json::from_value(profile.clone()).map_err(|_| unavailable())?;
        if account.id.is_empty() || profile["status"] == "deleted" {
            return Err(unknown());
        }
        let mut p = Self::from(account);
        p.account_name = profile["display_name"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if !p.account_name.is_empty() {
            p.name.clone_from(&p.account_name);
        }
        p.pfp_url = profile["pfp_url"]
            .as_str()
            .filter(|s| s.starts_with("https://"))
            .map(str::to_owned);
        Ok(p)
    }

    fn overlay(&mut self, row: &Value) -> Result<()> {
        if row["uuid"] != self.account.uuid.to_string() {
            return Err(unavailable());
        }
        self.name = row["name"].as_str().ok_or_else(unavailable)?.to_owned();
        self.trust = row["trust"]
            .as_u64()
            .and_then(|n| u8::try_from(n).ok())
            .filter(|n| *n > 0)
            .ok_or_else(unavailable)?;
        self.photo_id =
            serde_json::from_value(row["photo_id"].clone()).map_err(|_| unavailable())?;
        Ok(())
    }

    fn score(&self, q: &str) -> Option<usize> {
        let id = self.account.id.to_lowercase();
        let uuid = self.account.uuid.to_string();
        if id == q || uuid == q {
            return Some(0);
        }
        let fields = [
            id.as_str(),
            &self.name.to_lowercase(),
            &self.account_name.to_lowercase(),
        ];
        let mut score = 0;
        for term in q.split_whitespace() {
            if fields.iter().any(|field| field.starts_with(term)) {
                score += 1;
                continue;
            }
            if fields.iter().any(|field| field.contains(term)) {
                score += 2;
                continue;
            }
            let n = term.chars().count();
            let tolerance = if n >= 6 { 2 } else { 1 };
            let fuzzy = n >= 3
                && fields
                    .iter()
                    .flat_map(|f| f.split(|c: char| !c.is_alphanumeric()))
                    .any(|w| {
                        n.abs_diff(w.chars().count()) <= tolerance
                            && strsim::osa_distance(term, w) <= tolerance
                    });
            if !fuzzy {
                return None;
            }
            score += 3;
        }
        Some(score)
    }
}

fn unknown() -> Failure {
    Failure::new(
        StatusCode::NOT_FOUND,
        "unknown_account",
        "No current Carbon or Silicon matches this ID.",
    )
}

async fn directory(hub: &Hub, id: &AccountSelector, proof: Option<&Token>) -> Result<Person> {
    let selector = id.to_string();
    let app = hub.accounts.app()?;
    let mut p = if let Some(proof) = proof {
        Person::profile(
            &hub.contacts
                .get(proof, "lookup", &[("q", selector)])
                .await?,
        )?
    } else {
        let profile = app.resolve(&selector).await.map_err(|e| {
            if matches!(e.status(), Some(400 | 404 | 422)) {
                unknown()
            } else {
                Failure::from(crate::accounts::AuthError::Unavailable)
            }
        })?;
        Person::profile(&serde_json::to_value(profile).map_err(|_| unavailable())?)?
    };
    if p.account_name.is_empty() || p.pfp_url.is_none() {
        match app.user(&p.account.uuid.to_string()).await {
            Ok(m) if m.status == "active" && m.granted_scopes.iter().any(|s| s == "profile") => {
                if p.account_name.is_empty() && !m.display_name.is_empty() {
                    p.name.clone_from(&m.display_name);
                    p.account_name = m.display_name;
                }
                if p.pfp_url.is_none() {
                    p.pfp_url = m.pfp_url.filter(|s| s.starts_with("https://"));
                }
            }
            Ok(_) => {}
            Err(e) if e.is_not_found() => {}
            Err(_) => return Err(crate::accounts::AuthError::Unavailable.into()),
        }
    }
    Ok(p)
}

#[derive(Deserialize)]
struct Lookup {
    id: String,
    #[serde(default)]
    contacts: bool,
}

async fn resolve(
    State(hub): State<Arc<Hub>>,
    me: Identity,
    headers: HeaderMap,
    Query(q): Query<Lookup>,
) -> Result<Json<Person>> {
    let id = parse_account_ref(&q.id)
        .map_err(|_| invalid("Enter a Carbon ID, Silicon ID or account UUID."))?;
    let proof = if q.contacts {
        Some(hub.contacts.read(&hub, &headers, &me).await?)
    } else {
        None
    };
    let mut p = directory(&hub, &id, proof.as_ref()).await?;
    if let Some(proof) = &proof
        && let Some(row) = hub
            .contacts
            .saved(proof, &p.account.uuid.to_string())
            .await?
    {
        p.overlay(&row)?;
    }
    Ok(Json(p))
}

#[derive(Deserialize)]
struct Search {
    #[serde(default)]
    q: String,
    #[serde(default)]
    contacts: bool,
    #[serde(default)]
    saved_only: bool,
    room: Option<String>,
    #[serde(default)]
    offset: usize,
    limit: Option<usize>,
}

/// Rooms on other copies whose members are asked for at once, and at most.
const ROOMS_AT_ONCE: usize = 8;
const MOST_ROOMS_ELSEWHERE: usize = 64;

// Only gather identities that this caller could already see through the room API.
async fn participants(
    hub: &Hub,
    identity: &Identity,
    current_room: Option<&str>,
) -> Result<HashMap<AccountUuid, Person>> {
    let me = identity.account.uuid;
    let mut people = HashMap::new();
    let mut named = HashSet::new();
    let mut elsewhere = Vec::new();
    let mut here = Vec::new();
    if let Some(raw) = current_room {
        match joinable(hub, raw, identity).await {
            Ok(found) => {
                named.extend(found.config.accounts());
                here.extend(found.room);
            }
            Err(e) if e.is_moved() => {
                let config = joinable_elsewhere(hub, room_id(raw)?, identity).await?;
                named.extend(config.accounts());
                elsewhere.push(config.id);
            }
            Err(e) => return Err(e),
        }
    }
    let mut rooms = hub.owned_by(&me).await?;
    rooms.extend(hub.shared_with(&me).await?);
    for (config, members, _) in rooms {
        if !config.access(me, None).read {
            continue;
        }
        named.extend(config.accounts());
        match hub.rooms.get(&config.id).filter(|room| room.is_open()) {
            Some(room) => here.push(room),
            None if members > 0 => elsewhere.push(config.id),
            None => {}
        }
    }
    let mut seen = |live: RoomLive| {
        if let RoomLive::Full { members, .. } = live {
            for member in members {
                people.insert(member.uuid, Person::from(member.account()));
            }
        }
    };
    for room in here {
        seen(room.live_full());
    }
    elsewhere.truncate(MOST_ROOMS_ELSEWHERE);
    let mut found = futures::stream::iter(elsewhere)
        .map(|id| live_elsewhere(hub, identity, id))
        .buffer_unordered(ROOMS_AT_ONCE);
    while let Some(live) = found.next().await {
        live.into_iter().for_each(&mut seen);
    }
    drop(found);
    for (uuid, account) in hub.accounts.current(named).await {
        people.entry(uuid).or_insert_with(|| Person::from(account));
    }
    Ok(people)
}

/// Who is in a room that another copy runs; nobody if that copy does not answer.
async fn live_elsewhere(hub: &Hub, identity: &Identity, id: Uuid) -> Option<RoomLive> {
    let cluster = hub.cluster.as_ref()?;
    match cluster.find(id).await.ok()? {
        Place::Here(room) => Some(room.live_full()),
        Place::Elsewhere(route) => Some(room_at(cluster, &route, identity, id).await?.live),
        Place::Nowhere(_) | Place::NoRoom => None,
    }
}

async fn search(
    State(hub): State<Arc<Hub>>,
    me: Identity,
    headers: HeaderMap,
    Query(query): Query<Search>,
) -> Result<Json<Value>> {
    let limit = query.limit.unwrap_or(20);
    if !(1..=100).contains(&limit) || query.q.len() > 200 || (query.saved_only && !query.contacts) {
        return Err(invalid(
            "Use a limit of 1–100, a query up to 200 bytes, and contacts=true for saved_only.",
        ));
    }
    let q = query.q.trim().to_lowercase();
    let mut people = if query.saved_only {
        HashMap::new()
    } else {
        participants(&hub, &me, query.room.as_deref()).await?
    };
    // Accounts can search membership fields beyond public profiles. Only keep a candidate
    // if its public ID or a specifically granted display name matches the user's query.
    if !query.saved_only && q.chars().count() >= 2 {
        let options = silicon_accounts_client::UsersQuery {
            q: Some(q.clone()),
            status: Some("active".into()),
            limit: Some(100),
            ..Default::default()
        };
        let matches = hub
            .accounts
            .app()?
            .users(&options)
            .await
            .map_err(|_| crate::accounts::AuthError::Unavailable)?;
        for member in matches.items {
            if member.status != "active" || member.account_status.as_deref() == Some("deleted") {
                continue;
            }
            let (Some(id), Some(kind), Ok(uuid)) =
                (member.id, member.kind, AccountUuid::parse_str(&member.uuid))
            else {
                continue;
            };
            let Ok(kind) = serde_json::from_value(serde_json::json!(kind)) else {
                continue;
            };
            let mut person = Person::from(AccountRef { id, kind, uuid });
            if member.granted_scopes.iter().any(|scope| scope == "profile") {
                if !member.display_name.is_empty() {
                    person.name.clone_from(&member.display_name);
                }
                person.account_name = member.display_name;
                person.pfp_url = member.pfp_url.filter(|url| url.starts_with("https://"));
            }
            if person.score(&q).is_some() {
                people.insert(uuid, person);
            }
        }
    }
    let proof = if query.contacts {
        Some(hub.contacts.read(&hub, &headers, &me).await?)
    } else {
        None
    };
    let mut blocked = HashSet::new();
    if let Some(proof) = &proof {
        let mut offset = 0;
        loop {
            let page = hub
                .contacts
                .get(
                    proof,
                    "contacts",
                    &[("limit", "200".into()), ("offset", offset.to_string())],
                )
                .await?;
            let rows = page["items"].as_array().ok_or_else(unavailable)?;
            let total = page["total"].as_u64().ok_or_else(unavailable)?;
            for row in rows {
                if row["account"]["status"] == "deleted" || row["account"]["id"].is_null() {
                    continue;
                }
                let mut p = Person::profile(&row["account"])?;
                if row["blocked"] == true {
                    blocked.insert(p.account.uuid);
                    people.remove(&p.account.uuid);
                    continue;
                }
                if let Some(existing) = people.get(&p.account.uuid) {
                    if p.pfp_url.is_none() {
                        p.pfp_url.clone_from(&existing.pfp_url);
                    }
                    if p.account_name.is_empty() {
                        p.account_name.clone_from(&existing.account_name);
                    }
                }
                p.overlay(row)?;
                people.insert(p.account.uuid, p);
            }
            offset += rows.len() as u64;
            if rows.is_empty() || offset >= total {
                break;
            }
        }
    }
    // Exact directory IDs work even when the two accounts have never shared a room.
    if !query.saved_only
        && (q.contains(':') || q.len() == 36)
        && let Ok(id) = parse_account_ref(&query.q)
        && !people
            .values()
            .any(|p| p.account.id.eq_ignore_ascii_case(&q) || p.account.uuid.to_string() == q)
    {
        match directory(&hub, &id, proof.as_ref()).await {
            Ok(p) if !blocked.contains(&p.account.uuid) => {
                people.insert(p.account.uuid, p);
            }
            Ok(_) => {}
            Err(e) if e.is_not_found() => {}
            Err(e) => return Err(e),
        }
    }
    people.remove(&me.account.uuid);
    let mut matches: Vec<_> = people
        .into_values()
        .filter_map(|p| Some((p.score(&q)?, p)))
        .collect();
    matches.sort_by_cached_key(|(score, p)| {
        (
            Reverse(p.trust),
            *score,
            p.name.to_lowercase(),
            p.account.uuid,
        )
    });
    let total = matches.len();
    let items: Vec<_> = matches
        .into_iter()
        .skip(query.offset)
        .take(limit)
        .map(|(_, p)| p)
        .collect();
    Ok(Json(
        json!({"items":items,"total":total,"offset":query.offset,"limit":limit}),
    ))
}
