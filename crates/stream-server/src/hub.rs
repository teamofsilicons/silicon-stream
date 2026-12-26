//! Server-wide shared state: configuration, Accounts, the room registry, the state saver,
//! the shutdown signal, the connection and per-account session caps, and the HTTP-send idle
//! sweeper.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use silicon_stream_proto::AccountUuid;
use silicon_stream_proto::{Meta, Room, RoomLive};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::accounts::Accounts;
use crate::config::Config;
use crate::outbox::{Outbox, QueueLimits, Wire};
use crate::rooms::{Registry, RoomConfig};
use crate::state::Saver;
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
    /// All rooms.
    pub rooms: Arc<Registry>,
    /// Writes `STREAM_STATE_FILE`.
    pub saver: Arc<Saver>,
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
}

impl Hub {
    /// Assembles the hub.
    pub fn new(
        config: Config,
        accounts: Accounts,
        rooms: Arc<Registry>,
        saver: Arc<Saver>,
        meta: Meta,
        ting: Option<crate::ting::Ting>,
    ) -> anyhow::Result<Self> {
        let contacts = crate::contacts::Contacts::new(&config.contacts_backend_url)?;
        let organizations = crate::organizations::Organizations::new(
            &config.organizations_backend_url,
            &config.accounts_app_id,
        )?;
        let sessions = Arc::new(AccountSessions::new(config.max_sessions_per_account));
        let connections = Arc::new(Semaphore::new(config.max_connections as usize));
        Ok(Self {
            config,
            organizations,
            accounts,
            ting,
            contacts,
            rooms,
            saver,
            meta,
            shutdown: CancellationToken::new(),
            tracker: TaskTracker::new(),
            sessions,
            connections,
            http_rooms: Mutex::new(HashSet::new()),
        })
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

/// Counts live sessions per account against `STREAM_MAX_SESSIONS_PER_ACCOUNT`.
pub struct AccountSessions {
    max: u32,
    live: Mutex<HashMap<AccountUuid, u32>>,
}

impl AccountSessions {
    /// A counter allowing `max` sessions per account.
    pub fn new(max: u32) -> Self {
        Self {
            max,
            live: Mutex::new(HashMap::new()),
        }
    }

    /// Counts one more session of `account`, released when the permit drops; `None` when
    /// the account already has the maximum.
    pub fn try_acquire(self: &Arc<Self>, account: AccountUuid) -> Option<SessionPermit> {
        let mut live = lock(&self.live);
        let n = live.entry(account).or_insert(0);
        if *n >= self.max {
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

    /// The account's live sessions.
    #[cfg(test)]
    pub fn count(&self, account: &AccountUuid) -> u32 {
        lock(&self.live).get(account).copied().unwrap_or(0)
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
