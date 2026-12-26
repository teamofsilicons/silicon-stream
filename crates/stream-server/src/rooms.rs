//! Room configuration as the server stores it (uuids only, plus each account's kind, which
//! never changes) and the registry of rooms.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::{Arc, RwLock};

use serde::{Deserialize, Serialize};
use silicon_stream_proto::AccountUuid;
use silicon_stream_proto::{AccountKind, AccountRef, Room, RoomLive, Rule};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::lease::Lease;
use crate::live::LiveRoom;
use crate::sync::{read, write};

/// An account as stored in rooms: its uuid and kind. Ids are looked up when shown.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Acct {
    /// Silicon Accounts uuid.
    pub uuid: AccountUuid,
    /// Carbon or Silicon.
    pub kind: AccountKind,
}

impl From<&AccountRef> for Acct {
    fn from(a: &AccountRef) -> Self {
        Self {
            uuid: a.uuid,
            kind: a.kind,
        }
    }
}

/// A room's configuration: what Postgres holds in `rooms.config`, and what the old state file held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomConfig {
    /// UUIDv7.
    pub id: Uuid,
    /// Display name (`""` = unnamed).
    #[serde(default)]
    pub name: String,
    /// Organization ownership and team grants. Old personal snapshots omit this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization: Option<silicon_stream_proto::OrganizationRoom>,
    /// Personal owner or creating work account.
    pub owner: Acct,
    /// Who may join.
    pub join: Rule<Acct>,
    /// Who may send.
    pub send: Rule<Acct>,
    /// Creation time.
    #[serde(with = "time::serde::rfc3339")]
    pub created_at: OffsetDateTime,
    /// Last configuration change.
    #[serde(with = "time::serde::rfc3339")]
    pub updated_at: OffsetDateTime,
}

#[derive(Clone, Copy, Default)]
pub struct Access {
    pub read: bool,
    pub write: bool,
    pub manage: bool,
}

impl RoomConfig {
    pub fn access(
        &self,
        who: AccountUuid,
        affiliation: Option<&crate::organizations::Membership>,
    ) -> Access {
        let (manager, team) = if let Some(policy) = &self.organization {
            let Some(member) = affiliation.filter(|m| m.applies(policy)) else {
                return Access::default();
            };
            (member.admin, member.team_access(policy))
        } else {
            (who == self.owner.uuid, None)
        };
        let direct = self.join.allows_by(|a| a.uuid == who);
        Access {
            manage: manager,
            read: manager || direct || team.is_some(),
            write: manager
                || (direct && self.send.allows_by(|a| a.uuid == who))
                || team == Some(silicon_stream_proto::TeamAccess::Write),
        }
    }

    /// Every account the configuration names (owner first).
    pub fn accounts(&self) -> impl Iterator<Item = (AccountUuid, AccountKind)> + '_ {
        std::iter::once(&self.owner)
            .chain(self.join.accounts())
            .chain(self.send.accounts())
            .map(|a| (a.uuid, a.kind))
    }

    /// The room as the API shows it; `ids` holds current ids (see `Accounts::current`).
    pub fn render(&self, ids: &HashMap<AccountUuid, AccountRef>, live: RoomLive) -> Room {
        let show = |a: &Acct| {
            ids.get(&a.uuid).cloned().unwrap_or(AccountRef {
                uuid: a.uuid,
                id: String::new(),
                kind: a.kind,
            })
        };
        Room {
            id: self.id,
            name: self.name.clone(),
            organization: self.organization.clone(),
            owner: show(&self.owner),
            join: self
                .join
                .with_accounts(self.join.accounts().iter().map(show).collect()),
            send: self
                .send
                .with_accounts(self.send.accounts().iter().map(show).collect()),
            created_at: self.created_at,
            updated_at: self.updated_at,
            live,
        }
    }
}

/// Why a room was not added.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertError {
    /// The owner already has the maximum number of rooms.
    TooManyRooms,
    /// The server is shutting down ([`Registry::close`]).
    Closed,
}

/// The registry takes no more changes: the server is shutting down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Closed;

/// Whose limit of rooms a room counts for (`rooms.owner_key` in Postgres).
#[derive(Debug, Hash, PartialEq, Eq, Clone)]
pub enum OwnerKey {
    /// `person:<account id>`
    Personal(AccountUuid),
    /// `organization:<id>`
    Organization(String),
}

impl fmt::Display for OwnerKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Personal(account) => write!(f, "person:{account}"),
            Self::Organization(id) => write!(f, "organization:{id}"),
        }
    }
}

impl RoomConfig {
    /// `rooms.owner_key` in Postgres: `person:<account id>` or `organization:<id>`.
    pub fn owner_key_text(&self) -> String {
        self.owner_key().to_string()
    }

    /// Whose room this is.
    pub fn owner_key(&self) -> OwnerKey {
        match &self.organization {
            Some(org) => OwnerKey::Organization(org.id.clone()),
            None => OwnerKey::Personal(self.owner.uuid),
        }
    }
}
#[derive(Default)]
struct Rooms {
    by_id: HashMap<Uuid, Arc<LiveRoom>>,
    by_owner: HashMap<OwnerKey, BTreeSet<Uuid>>,
    /// Set at shutdown: rooms are no longer added or removed.
    closed: bool,
}

/// The rooms this copy runs, by id and by owner. In development mode without a database: all.
pub struct Registry {
    rooms: RwLock<Rooms>,
    /// How long they are its own.
    lease: Arc<Lease>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new(Arc::new(Lease::forever()))
    }
}

impl Registry {
    /// No rooms yet; those to come are this copy's own as long as `lease` is valid.
    pub fn new(lease: Arc<Lease>) -> Self {
        Self {
            rooms: RwLock::default(),
            lease,
        }
    }

    /// Stops running `room` here, if this very room is still the one listed.
    pub fn forget(&self, room: &Arc<LiveRoom>) {
        let same = self
            .get(&room.id())
            .is_some_and(|listed| Arc::ptr_eq(&listed, room));
        if same {
            let _ = self.remove(&room.id());
        }
    }

    /// A room by id.
    pub fn get(&self, id: &Uuid) -> Option<Arc<LiveRoom>> {
        read(&self.rooms).by_id.get(id).cloned()
    }

    /// Adds a room unless its owner has `max_per_owner` rooms already (`None` = no limit, for
    /// rooms that exist already) or the registry is closed.
    pub fn insert(
        &self,
        config: RoomConfig,
        max_per_owner: Option<u32>,
    ) -> Result<Arc<LiveRoom>, InsertError> {
        let mut rooms = write(&self.rooms);
        if rooms.closed {
            return Err(InsertError::Closed);
        }
        let owner = config.owner_key();
        let owned = rooms.by_owner.get(&owner).map_or(0, BTreeSet::len);
        if max_per_owner.is_some_and(|max| owned >= max as usize) {
            return Err(InsertError::TooManyRooms);
        }
        let id = config.id;
        let room = Arc::new(LiveRoom::owned(config, self.lease.clone()));
        rooms.by_id.insert(id, room.clone());
        rooms.by_owner.entry(owner).or_default().insert(id);
        Ok(room)
    }

    /// Removes a room (`Ok(None)` when there is no such room), unless the registry is
    /// closed.
    pub fn remove(&self, id: &Uuid) -> Result<Option<Arc<LiveRoom>>, Closed> {
        let mut rooms = write(&self.rooms);
        if rooms.closed {
            return Err(Closed);
        }
        let Some(room) = rooms.by_id.remove(id) else {
            return Ok(None);
        };
        let owner = room.with_config(RoomConfig::owner_key);
        if let Some(set) = rooms.by_owner.get_mut(&owner) {
            set.remove(id);
            if set.is_empty() {
                rooms.by_owner.remove(&owner);
            }
        }
        Ok(Some(room))
    }

    /// Stops taking changes (shutdown): later inserts and removes fail.
    pub fn close(&self) {
        write(&self.rooms).closed = true;
    }

    /// The rooms an account owns, oldest first (room ids are UUIDv7).
    pub fn owned_by(&self, owner: &AccountUuid) -> Vec<Arc<LiveRoom>> {
        let rooms = read(&self.rooms);
        rooms
            .by_owner
            .get(&OwnerKey::Personal(*owner))
            .into_iter()
            .flatten()
            .filter_map(|id| rooms.by_id.get(id).cloned())
            .collect()
    }

    /// The rooms shared with an account: rooms it does not own whose join rule is `only` and
    /// names it, oldest first. Rooms open to everyone (`everyone`, `except`) are not listed:
    /// being allowed in is not being invited.
    pub fn shared_with(&self, account: &AccountUuid) -> Vec<Arc<LiveRoom>> {
        let mut shared: Vec<Arc<LiveRoom>> = read(&self.rooms)
            .by_id
            .values()
            .filter(|room| {
                room.with_config(|config| {
                    config.organization.is_none() && config.owner.uuid != *account
                        && matches!(&config.join, Rule::Only { accounts } if accounts.iter().any(|a| a.uuid == *account))
                })
            })
            .cloned()
            .collect();
        shared.sort_by_key(|room| room.id());
        shared
    }

    /// Every room.
    pub fn all(&self) -> Vec<Arc<LiveRoom>> {
        read(&self.rooms).by_id.values().cloned().collect()
    }

    /// Every room's configuration, ordered by id.
    #[cfg(test)]
    pub fn configs(&self) -> Vec<RoomConfig> {
        let mut configs: Vec<RoomConfig> = self.all().iter().map(|r| r.config()).collect();
        configs.sort_by_key(|c| c.id);
        configs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acct(n: u128, kind: AccountKind) -> Acct {
        Acct {
            uuid: Uuid::from_u128(n).into(),
            kind,
        }
    }

    fn config(join: Rule<Acct>, send: Rule<Acct>) -> RoomConfig {
        let now = OffsetDateTime::now_utc();
        RoomConfig {
            organization: None,
            id: Uuid::now_v7(),
            name: String::new(),
            owner: acct(1, AccountKind::Silicon),
            join,
            send,
            created_at: now,
            updated_at: now,
        }
    }

    #[test]
    fn owner_always_allowed_and_send_needs_join() {
        let bob = acct(2, AccountKind::Carbon);
        let owner = Uuid::from_u128(1).into();
        let c = config(
            Rule::except([acct(1, AccountKind::Silicon)]),
            Rule::only(Vec::new()),
        );
        assert!(c.access(owner, None).read && c.access(owner, None).write);
        assert!(c.access(bob.uuid, None).read && !c.access(bob.uuid, None).write);

        let c = config(Rule::only(Vec::new()), Rule::everyone());
        assert!(!c.access(bob.uuid, None).read && !c.access(bob.uuid, None).write);
        let c = config(Rule::only([bob]), Rule::everyone());
        assert!(c.access(bob.uuid, None).read && c.access(bob.uuid, None).write);
        let c = config(Rule::everyone(), Rule::except([bob]));
        assert!(c.access(bob.uuid, None).read && !c.access(bob.uuid, None).write);
        assert_eq!(c.accounts().count(), 2);
    }

    #[test]
    fn config_json_stores_uuids_and_kinds_only() {
        let c = config(Rule::only([acct(2, AccountKind::Carbon)]), Rule::everyone());
        let json = serde_json::to_value(&c).unwrap();
        assert_eq!(
            json["join"],
            serde_json::json!({"mode": "only", "accounts": [{"uuid": Uuid::from_u128(2), "kind": "carbon"}]})
        );
        assert_eq!(serde_json::from_value::<RoomConfig>(json).unwrap(), c);
    }

    #[test]
    fn registry_limits_per_owner() {
        let r = Registry::default();
        let a = config(Rule::everyone(), Rule::everyone());
        let b = config(Rule::everyone(), Rule::everyone());
        r.insert(a.clone(), Some(1)).unwrap();
        assert_eq!(
            r.insert(b.clone(), Some(1)).err(),
            Some(InsertError::TooManyRooms)
        );
        r.insert(b.clone(), None).unwrap();
        assert_eq!(r.owned_by(&a.owner.uuid).len(), 2);
        assert!(r.remove(&a.id).unwrap().is_some());
        assert!(r.remove(&a.id).unwrap().is_none());
        assert_eq!(r.owned_by(&a.owner.uuid).len(), 1);
        assert_eq!(r.configs().len(), 1);
    }

    #[test]
    fn shared_lists_only_rooms_naming_the_account() {
        let r = Registry::default();
        let bob = acct(2, AccountKind::Carbon);
        let carol = acct(3, AccountKind::Carbon);
        let named = config(Rule::only([bob, carol]), Rule::everyone());
        let open = config(Rule::everyone(), Rule::everyone());
        let all_but = config(Rule::except([carol]), Rule::everyone());
        let private = config(Rule::only(Vec::new()), Rule::everyone());
        let mut own = config(Rule::only([bob]), Rule::everyone());
        own.owner = bob;
        for c in [&named, &open, &all_but, &private, &own] {
            r.insert(c.clone(), None).unwrap();
        }
        let ids =
            |rooms: Vec<Arc<LiveRoom>>| rooms.iter().map(|room| room.id()).collect::<Vec<_>>();
        assert_eq!(ids(r.shared_with(&bob.uuid)), vec![named.id]);
        assert_eq!(ids(r.shared_with(&carol.uuid)), vec![named.id]);
        assert!(r.shared_with(&Uuid::from_u128(1).into()).is_empty());
        assert_eq!(ids(r.owned_by(&bob.uuid)), vec![own.id]);
    }

    #[test]
    fn a_closed_registry_takes_no_changes() {
        let r = Registry::default();
        let a = config(Rule::everyone(), Rule::everyone());
        r.insert(a.clone(), None).unwrap();
        r.close();
        let b = config(Rule::everyone(), Rule::everyone());
        assert_eq!(r.insert(b, None).err(), Some(InsertError::Closed));
        assert_eq!(r.remove(&a.id).err(), Some(Closed));
        assert_eq!(r.configs(), [a]);
    }
}
