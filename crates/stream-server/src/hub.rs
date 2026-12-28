//! What every task of one copy of the server shares: configuration, Accounts, the rooms it runs,
//! the other copies, the shutdown signal, the connection and per-account session caps, and the
//! HTTP-send idle sweeper.

use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use silicon_stream_proto::AccountUuid;
use silicon_stream_proto::{Meta, Room, RoomLive};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::accounts::Accounts;
use crate::cluster::Cluster;
use crate::config::Config;
use crate::outbox::{Outbox, QueueLimits, Wire};
use crate::rooms::{Registry, RoomConfig};
use crate::store::Store;
use crate::sync::lock;

/// Shared by every task of the server.
pub struct Hub {
    /// The configuration.
    pub config: Config,
    /// Silicon Accounts.
    pub accounts: Accounts,
    /// Optional control-plane notification publisher. Never used by frame relay tasks.
    pub ting: Option<crate::ting::Ting>,
    pub contacts: crate::contacts::Contacts,
    pub organizations: crate::organizations::Organizations,
    /// The rooms this copy runs. Without other copies (`cluster` is `None`): all rooms.
    pub rooms: Arc<Registry>,
    /// The other copies, and what all copies share in Postgres. `None` in development mode
    /// without a database: rooms live in memory.
    pub cluster: Option<Arc<Cluster>>,
    /// `GET /v1/meta`.
    pub meta: Meta,
    /// Cancelled when the server starts shutting down.
    pub shutdown: CancellationToken,
    /// Tracks connection tasks so shutdown can wait for them.
    pub tracker: TaskTracker,
    /// Live sessions per account (`STREAM_MAX_SESSIONS_PER_ACCOUNT`).
    pub sessions: Arc<AccountSessions>,
    /// QUIC + WebSocket connections (`STREAM_MAX_CONNECTIONS`).
    connections: Arc<Semaphore>,
    /// Rooms that have HTTP virtual sessions (the sweeper visits only these).
    http_rooms: Mutex<HashSet<Uuid>>,
    /// Process-local counters exposed by the unauthenticated `/health` endpoint.
    pub health: HealthMetrics,
}

pub struct HealthMetrics {
    started: Instant,
    requests_total: AtomicU64,
    requests_by_endpoint: Mutex<HashMap<String, u64>>,
}

impl HealthMetrics {
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            requests_total: AtomicU64::new(0),
            requests_by_endpoint: Mutex::new(HashMap::new()),
        }
    }
    pub fn record(&self, endpoint: &str) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut counts) = self.requests_by_endpoint.lock() {
            *counts.entry(endpoint.to_owned()).or_default() += 1;
        }
    }
    pub fn snapshot(&self) -> Value {
        let used = proc_kb("VmRSS");
        let total = proc_kb_from("/proc/meminfo", "MemTotal");
        let (storage_used, storage_total) = std::process::Command::new("df")
            .args(["-Pk", "."])
            .output()
            .ok()
            .and_then(|output| String::from_utf8(output.stdout).ok())
            .and_then(|text| text.lines().last().map(str::to_owned))
            .and_then(|line| {
                let fields: Vec<_> = line.split_whitespace().collect();
                Some((
                    fields.get(2)?.parse::<u64>().ok()? * 1024,
                    fields.get(1)?.parse::<u64>().ok()? * 1024,
                ))
            })
            .map(|(used, total)| (Some(used), Some(total)))
            .unwrap_or((None, None));
        let requests_by_endpoint = self
            .requests_by_endpoint
            .lock()
            .map(|counts| counts.clone())
            .unwrap_or_default();
        json!({"status":"ok", "service":"silicon-stream", "uptime_seconds":self.started.elapsed().as_secs(),
            "memory":{"used_bytes":used.map(|value| value * 1024),"total_bytes":total.map(|value| value * 1024)},
            "storage":{"used_bytes":storage_used,"total_bytes":storage_total},
            "requests_total":self.requests_total.load(Ordering::Relaxed), "requests_by_endpoint":requests_by_endpoint,
            "process":{"pid":std::process::id()}})
    }
}

impl Default for HealthMetrics {
    fn default() -> Self {
        Self::new()
    }
}

fn proc_kb(key: &str) -> Option<u64> {
    proc_kb_from("/proc/self/status", key)
}
fn proc_kb_from(path: &str, key: &str) -> Option<u64> {
    std::fs::read_to_string(path)
        .ok()?
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            (name == key)
                .then(|| value.split_whitespace().next()?.parse::<u64>().ok())
                .flatten()
        })
}

impl Hub {
    /// Assembles the hub.
    pub fn new(
        config: Config,
        accounts: Accounts,
        rooms: Arc<Registry>,
        sessions: Arc<AccountSessions>,
        cluster: Option<Arc<Cluster>>,
        meta: Meta,
        ting: Option<crate::ting::Ting>,
    ) -> anyhow::Result<Self> {
        let contacts = crate::contacts::Contacts::new(&config.contacts_backend_url)?;
        let organizations = crate::organizations::Organizations::new(
            &config.organizations_backend_url,
            &config.accounts_app_id,
        )?;
        let connections = Arc::new(Semaphore::new(config.max_connections as usize));
        Ok(Self {
            config,
            organizations,
            accounts,
            ting,
            contacts,
            rooms,
            cluster,
            meta,
            shutdown: CancellationToken::new(),
            tracker: TaskTracker::new(),
            sessions,
            connections,
            http_rooms: Mutex::new(HashSet::new()),
            health: HealthMetrics::new(),
        })
    }

    /// Whether this copy starts no rooms any more, because it is stopping.
    pub fn is_stopping(&self) -> bool {
        self.shutdown.is_cancelled() || self.cluster.as_ref().is_some_and(|c| c.is_draining())
    }

    /// Whether rooms can be neither read nor changed any more: the server stops, and they are
    /// only in its memory.
    pub fn rooms_are_gone(&self) -> bool {
        self.shutdown.is_cancelled() && self.cluster.is_none()
    }

    /// A slot for one more QUIC or WebSocket connection, held for the connection's
    /// lifetime; `None` when `STREAM_MAX_CONNECTIONS` are open.
    pub fn connection_slot(&self) -> Option<OwnedSemaphorePermit> {
        self.connections.clone().try_acquire_owned().ok()
    }

    /// A fresh outbox with the configured queue bounds.
    pub fn outbox(&self, wire: Wire) -> Arc<Outbox> {
        Arc::new(Outbox::new(
            wire,
            QueueLimits {
                lossy_frames: self.config.lossy_queue_frames,
                lossy_bytes: self.config.lossy_queue_bytes,
                reliable_bytes: self.config.reliable_queue_bytes,
            },
        ))
    }

    /// A room as the API shows it, with current account ids.
    pub async fn render(&self, config: &RoomConfig, live: RoomLive) -> Room {
        let ids = self.accounts.current(config.accounts()).await;
        config.render(&ids, live)
    }

    /// Remembers that `room` has an HTTP virtual session.
    pub fn http_room_active(&self, room: Uuid) {
        lock(&self.http_rooms).insert(room);
    }

    /// Closes idle HTTP-send tracks until shutdown.
    pub async fn sweep_http(self: Arc<Self>) {
        let idle = self.config.http_track_idle;
        let period = (idle / 4).clamp(Duration::from_millis(20), Duration::from_secs(5));
        let mut tick = tokio::time::interval(period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                () = self.shutdown.cancelled() => return,
            }
            let rooms: Vec<Uuid> = lock(&self.http_rooms).iter().copied().collect();
            let now = Instant::now();
            for id in rooms {
                // Holding the set while sweeping one room means a virtual session created
                // meanwhile re-adds its room only after this removal.
                let mut set = lock(&self.http_rooms);
                let keep = self
                    .rooms
                    .get(&id)
                    .is_some_and(|room| room.sweep_http(now, idle));
                if !keep {
                    set.remove(&id);
                }
            }
        }
    }
}

/// The account has as many live sessions as it may have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooManySessions;

/// Counts live sessions per account against `STREAM_MAX_SESSIONS_PER_ACCOUNT`, over all copies.
///
/// `live` is what this copy has. The other copies see it in Postgres: a new session is counted
/// there before it starts, under a lock for the account, so two copies cannot both give away
/// the last place; an ended one follows right after ([`AccountSessions::share`]).
pub struct AccountSessions {
    max: u32,
    live: Mutex<HashMap<AccountUuid, u32>>,
    shared: Option<Shared>,
}

struct Shared {
    store: Store,
    me: Uuid,
    /// Accounts whose count here may differ from the one in Postgres.
    changed: Mutex<HashSet<AccountUuid>>,
    wake: Notify,
}

impl AccountSessions {
    /// A counter allowing `max` sessions per account, for this program only.
    pub fn new(max: u32) -> Self {
        Self {
            max,
            live: Mutex::new(HashMap::new()),
            shared: None,
        }
    }

    /// A counter allowing `max` sessions per account over all copies; `me` is this one.
    pub fn over_all_copies(max: u32, store: Store, me: Uuid) -> Self {
        Self {
            shared: Some(Shared {
                store,
                me,
                changed: Mutex::new(HashSet::new()),
                wake: Notify::new(),
            }),
            ..Self::new(max)
        }
    }

    /// Counts one more session of `account`, released when the permit drops.
    ///
    /// When Postgres does not answer, only the sessions here count: a limit against misuse is
    /// no reason to keep people out of a room that goes on.
    pub async fn acquire(
        self: &Arc<Self>,
        account: AccountUuid,
    ) -> Result<SessionPermit, TooManySessions> {
        let Some(shared) = &self.shared else {
            return self.try_acquire(account).ok_or(TooManySessions);
        };
        let mut permit = None;
        let counted = shared
            .store
            .count_session(&account.to_string(), shared.me, |elsewhere| {
                permit = self.acquire_beside(account, elsewhere);
                permit.as_ref().map(|_| self.count(&account))
            })
            .await;
        match counted {
            Ok(true) => permit.ok_or(TooManySessions),
            Ok(false) => Err(TooManySessions),
            Err(e) => {
                tracing::debug!(error = %e, "a session could not be counted over all copies");
                let permit = permit.or_else(|| self.try_acquire(account));
                self.tell_others(account);
                permit.ok_or(TooManySessions)
            }
        }
    }

    /// Counts one more session of `account` here only, released when the permit drops; `None`
    /// when the account already has the maximum.
    pub fn try_acquire(self: &Arc<Self>, account: AccountUuid) -> Option<SessionPermit> {
        self.acquire_beside(account, 0)
    }

    fn acquire_beside(
        self: &Arc<Self>,
        account: AccountUuid,
        elsewhere: u32,
    ) -> Option<SessionPermit> {
        let mut live = lock(&self.live);
        let n = live.entry(account).or_insert(0);
        if n.saturating_add(elsewhere) >= self.max {
            if *n == 0 {
                live.remove(&account);
            }
            return None;
        }
        *n += 1;
        Some(SessionPermit {
            sessions: self.clone(),
            account,
        })
    }

    /// The account's live sessions on this copy.
    pub fn count(&self, account: &AccountUuid) -> u32 {
        lock(&self.live).get(account).copied().unwrap_or(0)
    }

    /// Has the account's count written to Postgres soon.
    fn tell_others(&self, account: AccountUuid) {
        if let Some(shared) = &self.shared {
            lock(&shared.changed).insert(account);
            shared.wake.notify_one();
        }
    }

    /// Has every count written again: Postgres forgot this copy.
    pub fn tell_all(&self) {
        let accounts: Vec<AccountUuid> = lock(&self.live).keys().copied().collect();
        for account in accounts {
            self.tell_others(account);
        }
    }

    /// Writes changed counts to Postgres until `stop`.
    pub async fn share(self: Arc<Self>, stop: CancellationToken) {
        let Some(shared) = &self.shared else { return };
        loop {
            tokio::select! {
                () = shared.wake.notified() => {}
                () = stop.cancelled() => return,
            }
            let accounts: Vec<AccountUuid> = lock(&shared.changed).drain().collect();
            let names: Vec<String> = accounts.iter().map(ToString::to_string).collect();
            if names.is_empty() {
                continue;
            }
            let written = shared
                .store
                .write_sessions(&names, shared.me, || {
                    accounts.iter().map(|a| self.count(a)).collect()
                })
                .await;
            if let Err(e) = written {
                tracing::debug!(error = %e, "the session counts could not be written");
                lock(&shared.changed).extend(accounts);
                shared.wake.notify_one();
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }

    /// The message for a session over the limit.
    pub fn refusal(&self) -> String {
        format!(
            "This account already has {} live sessions on this server, the most it may have; leave one before joining again.",
            self.max
        )
    }
}

/// One counted session; dropping it releases the count.
pub struct SessionPermit {
    sessions: Arc<AccountSessions>,
    account: AccountUuid,
}

impl std::fmt::Debug for SessionPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPermit")
            .field("account", &self.account)
            .finish()
    }
}

impl Drop for SessionPermit {
    fn drop(&mut self) {
        let mut live = lock(&self.sessions.live);
        if let Some(n) = live.get_mut(&self.account) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                live.remove(&self.account);
            }
        }
        drop(live);
        self.sessions.tell_others(self.account);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sessions_per_account_are_capped_and_released() {
        let sessions = Arc::new(AccountSessions::new(2));
        let (a, b) = (Uuid::from_u128(1).into(), Uuid::from_u128(2).into());
        let first = sessions.try_acquire(a).unwrap();
        let second = sessions.try_acquire(a).unwrap();
        assert!(sessions.try_acquire(a).is_none());
        assert_eq!(sessions.count(&a), 2);
        let other = sessions.try_acquire(b).unwrap();
        drop(first);
        assert_eq!(sessions.count(&a), 1);
        let third = sessions.try_acquire(a).unwrap();
        drop((second, third, other));
        assert_eq!(sessions.count(&a), 0);
        assert!(lock(&sessions.live).is_empty());
        assert!(Arc::new(AccountSessions::new(0)).try_acquire(a).is_none());
        assert!(sessions.refusal().contains("2 live sessions"));
    }
}
