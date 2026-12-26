//! What the copies of the server share, in Postgres: rooms, which copy runs which room, and
//! the counts for limits that hold over all copies. SQL only; [`crate::cluster`] decides.
//!
//! Every operation uses one connection and asks nobody else while it holds it, so a few
//! connections are enough. Times are always Postgres's own.

use std::net::SocketAddr;
use std::time::Duration;

use sqlx::postgres::{PgPool, PgRow};
use sqlx::types::Json;
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use crate::rooms::RoomConfig;

/// Longest wait for an answer from Postgres.
const ANSWER: Duration = Duration::from_secs(5);

type Result<T> = std::result::Result<T, sqlx::Error>;

/// Another running copy of the server.
#[derive(Debug, Clone)]
pub struct Peer {
    /// Its id, new at every start.
    pub id: Uuid,
    /// Its HTTP address inside the cluster.
    pub http: SocketAddr,
    /// Where it takes QUIC, if it does.
    pub quic: Option<PeerQuic>,
    /// How long its rooms are still its own (zero: over).
    pub left: Duration,
}

/// Where a copy takes QUIC connections from other copies.
#[derive(Debug, Clone, Copy)]
pub struct PeerQuic {
    /// Its address inside the cluster.
    pub addr: SocketAddr,
    /// SHA-256 of the certificate it shows.
    pub certificate: [u8; 32],
}

/// A room as Postgres has it.
#[derive(Debug, Clone)]
pub struct Stored {
    /// The settings.
    pub config: RoomConfig,
    /// Its home copy, if it has one (also one whose time is over).
    pub home: Option<Peer>,
}

/// The result of taking a room.
#[derive(Debug)]
pub enum Taken {
    /// This copy is its home now (or was already).
    Mine(RoomConfig),
    /// A living copy is.
    Elsewhere(Peer),
    /// There is no such room.
    NoRoom,
    /// This copy may take no rooms: it is stopping, or the others think it is gone.
    NotNow,
}

/// The result of changing or deleting a room.
#[derive(Debug)]
pub enum Changed {
    /// Saved. The settings as they are now (deleted: as they were).
    Done(Box<RoomConfig>),
    /// A living copy is its home: it has to do this.
    Elsewhere,
    /// There is no such room.
    NoRoom,
}

/// The result of a renewal.
#[derive(Debug)]
pub enum Renewed {
    /// This copy goes on with these rooms.
    Rooms {
        /// The rooms Postgres says are its own.
        rooms: Vec<Uuid>,
        /// All copies Postgres knows, and how long each one still owns its rooms (zero: over).
        copies: Vec<(Uuid, Duration)>,
        /// The homes of the asked rooms.
        homes: Vec<(Uuid, Uuid)>,
    },
    /// Another copy thought this one was gone and removed it.
    Gone,
}

/// A room in a list, with its counts as its home last wrote them.
pub type Listed = (RoomConfig, u32, u32);

/// The shared tables.
#[derive(Clone)]
pub struct Store {
    pool: PgPool,
    /// One connection for renewals only, so that busy requests never make a copy lose its rooms.
    own: PgPool,
}

const PEER: &str = "c.id, c.http_addr, c.quic_addr, c.certificate_sha256, \
    extract(epoch FROM c.valid_until - clock_timestamp())::float8 AS time_left";

fn peer(row: &PgRow) -> Result<Peer> {
    let bad = |what: &str| sqlx::Error::Decode(format!("copies.{what} is not valid").into());
    let left: f64 = row.try_get("time_left")?;
    let quic = match (
        row.try_get::<Option<String>, _>("quic_addr")?,
        row.try_get::<Option<Vec<u8>>, _>("certificate_sha256")?,
    ) {
        (Some(addr), Some(certificate)) => Some(PeerQuic {
            addr: addr.parse().map_err(|_| bad("quic_addr"))?,
            certificate: certificate
                .try_into()
                .map_err(|_| bad("certificate_sha256"))?,
        }),
        _ => None,
    };
    Ok(Peer {
        id: row.try_get("id")?,
        http: row
            .try_get::<String, _>("http_addr")?
            .parse()
            .map_err(|_| bad("http_addr"))?,
        quic,
        left: seconds(left),
    })
}

fn seconds(left: f64) -> Duration {
    Duration::try_from_secs_f64(left.max(0.0)).unwrap_or(Duration::MAX)
}

/// The room's row, locked until the transaction ends.
async fn locked(tx: &mut PgConnection, room: Uuid) -> Result<Option<RoomConfig>> {
    let config: Option<Json<RoomConfig>> =
        sqlx::query_scalar("SELECT config FROM rooms WHERE id = $1 FOR UPDATE")
            .bind(room)
            .fetch_optional(tx)
            .await?;
    Ok(config.map(|Json(config)| config))
}

/// The room's home. One whose time is over is locked, so that it cannot renew its time while
/// this transaction takes the room; if it did so just before, the answer says so.
async fn home(tx: &mut PgConnection, room: Uuid, me: Uuid) -> Result<Option<Peer>> {
    let from = "FROM room_homes h JOIN copies c ON c.id = h.copy WHERE h.room = $1";
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT {PEER} {from}")))
        .bind(room)
        .fetch_optional(&mut *tx)
        .await?;
    let Some(found) = row.as_ref().map(peer).transpose()? else {
        return Ok(None);
    };
    if found.id == me || !found.left.is_zero() {
        return Ok(Some(found));
    }
    sqlx::query("SELECT 1 FROM copies WHERE id = $1 FOR UPDATE")
        .bind(found.id)
        .execute(&mut *tx)
        .await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT {PEER} {from}")))
        .bind(room)
        .fetch_optional(tx)
        .await?;
    row.as_ref().map(peer).transpose()
}

/// Gives up a question to Postgres that takes too long, also one without any answer.
async fn answer<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(ANSWER, work)
        .await
        .unwrap_or(Err(sqlx::Error::PoolTimedOut))
}

/// Lets only one transaction at a time go on for `what`, over all copies.
async fn one_at_a_time(tx: &mut PgConnection, what: &str) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(what)
        .execute(tx)
        .await?;
    Ok(())
}

impl Store {
    /// The store on these connections.
    pub fn new(pool: PgPool, own: PgPool) -> Self {
        Self { pool, own }
    }

    // --- Copies ------------------------------------------------------------------------

    /// Makes this copy known, with its time running from now.
    pub async fn register(&self, me: &Peer, lease: Duration, draining: bool) -> Result<()> {
        answer(async move {
        sqlx::query(
            "INSERT INTO copies (id, http_addr, quic_addr, certificate_sha256, draining, valid_until)
             VALUES ($1, $2, $3, $4, $5, clock_timestamp() + make_interval(secs => $6))
             ON CONFLICT (id) DO UPDATE SET draining = excluded.draining,
                valid_until = excluded.valid_until",
        )
        .bind(me.id)
        .bind(me.http.to_string())
        .bind(me.quic.map(|quic| quic.addr.to_string()))
        .bind(me.quic.map(|quic| quic.certificate.to_vec()))
        .bind(draining)
        .bind(lease.as_secs_f64())
        .execute(&self.own)
        .await?;
        Ok(())
        })
        .await
    }

    /// "I am alive": moves this copy's time forward, writes the counts that changed, and reads
    /// which rooms are still its own, how long the other copies own theirs, and who has the
    /// rooms in `passing`.
    ///
    /// The rooms are read by a statement of their own, after this copy's row is written: if
    /// another copy just took one, the write waited for it, and the list no longer has it.
    pub async fn renew(
        &self,
        me: Uuid,
        lease: Duration,
        counts: &[(Uuid, u32, u32)],
        passing: &[Uuid],
    ) -> Result<Renewed> {
        let mut tx = self.own.begin().await?;
        let known = sqlx::query(
            "UPDATE copies SET valid_until = clock_timestamp() + make_interval(secs => $2)
             WHERE id = $1",
        )
        .bind(me)
        .bind(lease.as_secs_f64())
        .execute(&mut *tx)
        .await?;
        if known.rows_affected() == 0 {
            return Ok(Renewed::Gone);
        }
        if !counts.is_empty() {
            let rooms: Vec<Uuid> = counts.iter().map(|c| c.0).collect();
            let members: Vec<i32> = counts.iter().map(|c| int(c.1)).collect();
            let tracks: Vec<i32> = counts.iter().map(|c| int(c.2)).collect();
            sqlx::query(
                "UPDATE room_homes h SET members = c.members, tracks = c.tracks
                 FROM unnest($2::uuid[], $3::int[], $4::int[]) AS c (room, members, tracks)
                 WHERE h.room = c.room AND h.copy = $1",
            )
            .bind(me)
            .bind(rooms)
            .bind(members)
            .bind(tracks)
            .execute(&mut *tx)
            .await?;
        }
        let rooms = sqlx::query_scalar("SELECT room FROM room_homes WHERE copy = $1")
            .bind(me)
            .fetch_all(&mut *tx)
            .await?;
        // The living ones first. Those that are gone stay for an hour (`tidy`), so a server that
        // breaks again and again leaves many.
        let copies: Vec<(Uuid, f64)> = sqlx::query_as(
            "SELECT id, extract(epoch FROM valid_until - clock_timestamp())::float8
             FROM copies ORDER BY valid_until DESC LIMIT 200",
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut homes = Vec::new();
        if !passing.is_empty() {
            homes = sqlx::query_as("SELECT room, copy FROM room_homes WHERE room = ANY($1)")
                .bind(passing)
                .fetch_all(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(Renewed::Rooms {
            rooms,
            copies: copies.into_iter().map(|(id, s)| (id, seconds(s))).collect(),
            homes,
        })
    }

    /// Removes this copy, and with it everything that says where its rooms are.
    pub async fn unregister(&self, me: Uuid) -> Result<()> {
        answer(async move {
            sqlx::query("DELETE FROM copies WHERE id = $1")
                .bind(me)
                .execute(&self.own)
                .await?;
            Ok(())
        })
        .await
    }

    /// Removes copies that have been gone for long, and invitation counts nobody needs any
    /// more. Every copy may do this at any time: the second one finds nothing.
    pub async fn tidy(&self) -> Result<()> {
        answer(async move {
            sqlx::query(
                "DELETE FROM copies WHERE valid_until < clock_timestamp() - interval '1 hour'",
            )
            .execute(&self.own)
            .await?;
            sqlx::query("DELETE FROM invitation_counts WHERE since < now() - interval '1 hour'")
                .execute(&self.own)
                .await?;
            Ok(())
        })
        .await
    }

    /// Another living copy that still takes rooms, the one with the fewest.
    pub async fn another(&self, me: Uuid) -> Result<Option<Peer>> {
        answer(async move {
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {PEER} FROM copies c
             WHERE c.id <> $1 AND NOT c.draining AND c.valid_until > clock_timestamp()
             ORDER BY (SELECT count(*) FROM room_homes h WHERE h.copy = c.id), random() LIMIT 1"
            )))
            .bind(me)
            .fetch_optional(&self.pool)
            .await?;
            row.as_ref().map(peer).transpose()
        })
        .await
    }

    // --- Rooms -------------------------------------------------------------------------

    /// A room and its home.
    pub async fn look(&self, room: Uuid) -> Result<Option<Stored>> {
        answer(async move {
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT r.config, {PEER} FROM rooms r
             LEFT JOIN room_homes h ON h.room = r.id LEFT JOIN copies c ON c.id = h.copy
             WHERE r.id = $1"
            )))
            .bind(room)
            .fetch_optional(&self.pool)
            .await?;
            let Some(row) = row else { return Ok(None) };
            let Json(config) = row.try_get("config")?;
            let home = match row.try_get::<Option<Uuid>, _>("id")? {
                Some(_) => Some(peer(&row)?),
                None => None,
            };
            Ok(Some(Stored { config, home }))
        })
        .await
    }

    /// Makes `me` the room's home, unless a living copy is. At most one copy gets it: the
    /// room's row is locked, and so is an old home whose time is over.
    pub async fn take(&self, room: Uuid, me: Uuid) -> Result<Taken> {
        answer(async move {
            let mut tx = self.pool.begin().await?;
            let Some(config) = locked(&mut tx, room).await? else {
                return Ok(Taken::NoRoom);
            };
            if let Some(home) = home(&mut tx, room, me).await? {
                if home.id == me {
                    return Ok(Taken::Mine(config));
                }
                if !home.left.is_zero() {
                    return Ok(Taken::Elsewhere(home));
                }
            }
            let taken = sqlx::query(
                "INSERT INTO room_homes (room, copy)
             SELECT $1, id FROM copies WHERE id = $2 AND NOT draining
             ON CONFLICT (room) DO UPDATE SET copy = excluded.copy, members = 0, tracks = 0",
            )
            .bind(room)
            .bind(me)
            .execute(&mut *tx)
            .await?;
            if taken.rows_affected() == 0 {
                return Ok(Taken::NotNow);
            }
            tx.commit().await?;
            Ok(Taken::Mine(config))
        })
        .await
    }

    /// Gives a room free again.
    pub async fn give_back(&self, room: Uuid, me: Uuid) -> Result<()> {
        answer(async move {
            sqlx::query("DELETE FROM room_homes WHERE room = $1 AND copy = $2")
                .bind(room)
                .bind(me)
                .execute(&self.pool)
                .await?;
            Ok(())
        })
        .await
    }

    /// Saves a new room. `None` when its owner already has `max` rooms.
    pub async fn create(&self, mut config: RoomConfig, max: u32) -> Result<Option<RoomConfig>> {
        answer(async move {
            let owner = config.owner_key_text();
            let mut tx = self.pool.begin().await?;
            one_at_a_time(&mut tx, &format!("rooms of {owner}")).await?;
            let (owned, now): (i64, time::OffsetDateTime) =
                sqlx::query_as("SELECT count(*), now() FROM rooms WHERE owner_key = $1")
                    .bind(&owner)
                    .fetch_one(&mut *tx)
                    .await?;
            if owned >= i64::from(max) {
                return Ok(None);
            }
            (config.created_at, config.updated_at) = (now, now);
            sqlx::query("INSERT INTO rooms (id, owner_key, config) VALUES ($1, $2, $3)")
                .bind(config.id)
                .bind(&owner)
                .bind(Json(&config))
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(Some(config))
        })
        .await
    }

    /// Changes a room's settings, unless a living copy other than `me` is its home.
    pub async fn change(
        &self,
        room: Uuid,
        me: Uuid,
        change: impl FnOnce(&mut RoomConfig),
    ) -> Result<Changed> {
        answer(async move {
            let mut tx = self.pool.begin().await?;
            let Some(mut config) = locked(&mut tx, room).await? else {
                return Ok(Changed::NoRoom);
            };
            if home(&mut tx, room, me)
                .await?
                .is_some_and(|home| home.id != me && !home.left.is_zero())
            {
                return Ok(Changed::Elsewhere);
            }
            change(&mut config);
            config.updated_at = sqlx::query_scalar("SELECT now()")
                .fetch_one(&mut *tx)
                .await?;
            sqlx::query("UPDATE rooms SET config = $2, version = version + 1 WHERE id = $1")
                .bind(room)
                .bind(Json(&config))
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(Changed::Done(Box::new(config)))
        })
        .await
    }

    /// Deletes a room, unless a living copy other than `me` is its home.
    pub async fn delete(&self, room: Uuid, me: Uuid) -> Result<Changed> {
        answer(async move {
            let mut tx = self.pool.begin().await?;
            let Some(config) = locked(&mut tx, room).await? else {
                return Ok(Changed::NoRoom);
            };
            if home(&mut tx, room, me)
                .await?
                .is_some_and(|home| home.id != me && !home.left.is_zero())
            {
                return Ok(Changed::Elsewhere);
            }
            sqlx::query("DELETE FROM rooms WHERE id = $1")
                .bind(room)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(Changed::Done(Box::new(config)))
        })
        .await
    }

    // --- Lists -------------------------------------------------------------------------

    /// The rooms of these owners (`rooms.owner_key`), oldest first.
    pub async fn owned_by(&self, owners: &[String]) -> Result<Vec<Listed>> {
        answer(async move {
            self.listed("r.owner_key = ANY($1)", |q| q.bind(owners.to_vec()))
                .await
        })
        .await
    }

    /// The personal rooms of others whose join rule is `only` and names the account.
    pub async fn shared_with(&self, account: &str) -> Result<Vec<Listed>> {
        answer(async move {
            let named = serde_json::json!([{ "uuid": account }]);
            self.listed(
                "r.config -> 'join' ->> 'mode' = 'only' AND r.config -> 'join' -> 'accounts' @> $1
             AND r.owner_key LIKE 'person:%' AND r.owner_key <> 'person:' || $2",
                |q| q.bind(Json(named)).bind(account.to_owned()),
            )
            .await
        })
        .await
    }

    /// Whether any organization has a room.
    pub async fn organizations_have_rooms(&self) -> Result<bool> {
        answer(async move {
            sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM rooms WHERE owner_key >= 'organization:'
             AND owner_key < 'organization;')",
            )
            .fetch_one(&self.pool)
            .await
        })
        .await
    }

    /// Which of these rooms have an open track on a living copy.
    pub async fn with_tracks(&self, rooms: &[Uuid]) -> Result<std::collections::HashSet<Uuid>> {
        answer(async move {
            let rooms: Vec<Uuid> = sqlx::query_scalar(
                "SELECT h.room FROM room_homes h JOIN copies c ON c.id = h.copy
             WHERE h.room = ANY($1) AND h.tracks > 0 AND c.valid_until > clock_timestamp()",
            )
            .bind(rooms)
            .fetch_all(&self.pool)
            .await?;
            Ok(rooms.into_iter().collect())
        })
        .await
    }

    async fn listed<'q>(
        &self,
        which: &str,
        bind: impl FnOnce(
            sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
        )
            -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    ) -> Result<Vec<Listed>> {
        let sql = format!(
            "SELECT r.config, coalesce(h.members, 0) AS members, coalesce(h.tracks, 0) AS tracks
             FROM rooms r LEFT JOIN (room_homes h JOIN copies c
                ON c.id = h.copy AND c.valid_until > clock_timestamp()) ON h.room = r.id
             WHERE {which} ORDER BY r.id"
        );
        let rows = bind(sqlx::query(sqlx::AssertSqlSafe(sql)))
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                let Json(config) = row.try_get("config")?;
                let count = |name| Ok::<_, sqlx::Error>(count(row.try_get::<i32, _>(name)?));
                Ok((config, count("members")?, count("tracks")?))
            })
            .collect()
    }

    // --- Limits over all copies --------------------------------------------------------

    /// Counts one more session of `account`, unless all living copies together have `max`.
    /// `mine` is asked while nobody else can count this account: it gets the sessions on other
    /// copies and says how many this copy has with the new one (`None`: too many).
    pub async fn count_session(
        &self,
        account: &str,
        me: Uuid,
        mine: impl FnOnce(u32) -> Option<u32>,
    ) -> Result<bool> {
        answer(async move {
            let mut tx = self.pool.begin().await?;
            one_at_a_time(&mut tx, &format!("sessions of {account}")).await?;
            let others: i64 = sqlx::query_scalar(
                "SELECT coalesce(sum(s.sessions), 0) FROM account_sessions s
             JOIN copies c ON c.id = s.copy AND c.valid_until > clock_timestamp()
             WHERE s.account = $1 AND s.copy <> $2",
            )
            .bind(account)
            .bind(me)
            .fetch_one(&mut *tx)
            .await?;
            let Some(sessions) = mine(u32::try_from(others).unwrap_or(u32::MAX)) else {
                return Ok(false);
            };
            sqlx::query(
                "INSERT INTO account_sessions (account, copy, sessions) VALUES ($1, $2, $3)
             ON CONFLICT (account, copy) DO UPDATE SET sessions = excluded.sessions",
            )
            .bind(account)
            .bind(me)
            .bind(int(sessions))
            .execute(&mut *tx)
            .await?;
            tx.commit().await?;
            Ok(true)
        })
        .await
    }

    /// Writes how many sessions these accounts have on this copy after some ended. `now` is
    /// asked once nobody else can count them.
    pub async fn write_sessions(
        &self,
        accounts: &[String],
        me: Uuid,
        now: impl FnOnce() -> Vec<u32>,
    ) -> Result<()> {
        answer(async move {
        let mut tx = self.pool.begin().await?;
        // In one order everywhere, so that two copies never wait for each other in a circle.
        sqlx::query(
            "SELECT pg_advisory_xact_lock(k) FROM
             (SELECT hashtextextended('sessions of ' || a, 0) AS k FROM unnest($1::text[]) a
              ORDER BY 1) AS keys",
        )
        .bind(accounts)
        .execute(&mut *tx)
        .await?;
        let sessions: Vec<i32> = now().into_iter().map(int).collect();
        sqlx::query("DELETE FROM account_sessions WHERE copy = $1 AND account = ANY($2)")
            .bind(me)
            .bind(accounts)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO account_sessions (account, copy, sessions)
             SELECT account, $1, sessions FROM unnest($2::text[], $3::int[]) AS n (account, sessions)
             WHERE sessions > 0",
        )
        .bind(me)
        .bind(accounts)
        .bind(sessions)
        .execute(&mut *tx)
        .await?;
        tx.commit().await
        })
        .await
    }

    /// Counts one more invitation of `account`; `false` when it already sent `max` within
    /// `window`, counted from the first one.
    pub async fn count_invitation(
        &self,
        account: &str,
        max: u32,
        window: Duration,
    ) -> Result<bool> {
        answer(async move {
            let counted = sqlx::query(
                "INSERT INTO invitation_counts AS i (account, sent) VALUES ($1, 1)
             ON CONFLICT (account) DO UPDATE SET
                sent = CASE WHEN i.since <= now() - make_interval(secs => $3) THEN 1
                       ELSE i.sent + 1 END,
                since = CASE WHEN i.since <= now() - make_interval(secs => $3) THEN now()
                        ELSE i.since END
             WHERE i.sent < $2 OR i.since <= now() - make_interval(secs => $3)",
            )
            .bind(account)
            .bind(int(max))
            .bind(window.as_secs_f64())
            .execute(&self.pool)
            .await?;
            Ok(counted.rows_affected() > 0)
        })
        .await
    }
}

fn int(n: u32) -> i32 {
    i32::try_from(n).unwrap_or(i32::MAX)
}

fn count(n: i32) -> u32 {
    u32::try_from(n).unwrap_or(0)
}
