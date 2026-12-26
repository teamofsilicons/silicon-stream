//! This copy among the other copies of the server (`docs/DESIGN.md`, "Several copies").
//!
//! Every room with people in it has one home copy, noted in Postgres. All live work for the
//! room happens there. The others pass on what they get for it (`pass_http`, `pass_ws`,
//! `pass_quic`).
//!
//! A copy owns its rooms only as long as it renews that in Postgres ([`Cluster::keep`]). It may
//! be slow, paused or cut off: [`Lease`] says at every moment whether it still may send.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::conn_ids::ConnectionIds;
use crate::hub::AccountSessions;
use crate::lease::{Gate, Lease};
use crate::live::{LiveRoom, Unless};
use crate::proof::CopySecret;
use crate::rooms::{Registry, RoomConfig};
use crate::store::{Changed, Peer, Renewed, Store, Taken};
use crate::sync::lock;

/// The rooms of a stopping copy move one after the other, all of them within this time.
const MOVE_ALL_WITHIN: Duration = Duration::from_secs(15);
/// Longest pause between two of them.
const MOVE_PAUSE: Duration = Duration::from_millis(250);
/// How long a room that moves waits for what is still in its queues.
const SETTLE: Duration = Duration::from_secs(1);
/// How long it waits for its people to be told (their writers take a second at most).
const GOODBYE: Duration = Duration::from_secs(2);
/// How often a stopping copy looks which of its rooms it can give away.
const DRAIN_CHECK: Duration = Duration::from_millis(250);
/// How often a stopping copy asks whether there is still another one.
const ALONE_CHECK: Duration = Duration::from_secs(3);
/// How long it waits for the answer.
const ALONE_ANSWER: Duration = Duration::from_secs(5);
/// How often a connection that is passed on looks whether the other copy is still there.
const GONE_CHECK: Duration = Duration::from_millis(300);
/// How long after `STREAM_DRAIN_SECONDS` a copy may still need to give its rooms away.
const DRAIN_REST: Duration = Duration::from_secs(20);
/// How often old rows are removed from Postgres.
const TIDY: Duration = Duration::from_secs(600);

/// Postgres does not answer (or not in time), so nobody can say which copy runs a room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unavailable;

impl From<sqlx::Error> for Unavailable {
    fn from(e: sqlx::Error) -> Self {
        tracing::warn!(error = %e, "Postgres did not do what was asked");
        Self
    }
}

/// The way to another copy.
#[derive(Clone)]
pub struct Route {
    /// The copy.
    pub peer: Peer,
    /// How long its rooms are its own, as far as this copy knows: frames it sent are passed
    /// on only as long as this is valid.
    pub lease: Arc<Lease>,
}

/// Where a room is.
pub enum Place {
    /// This copy runs it.
    Here(Arc<LiveRoom>),
    /// No copy does. Its settings.
    Nowhere(RoomConfig),
    /// Another copy does.
    Elsewhere(Route),
    /// There is no such room.
    NoRoom,
}

/// What the cluster is made of.
pub struct Parts {
    /// Postgres.
    pub store: Store,
    /// This copy.
    pub me: Peer,
    /// How long ownership lasts after a renewal.
    pub lease_time: Duration,
    /// After this long without Postgres the rooms are closed.
    pub lost_after: Duration,
    /// How long an empty room stays here.
    pub keep_empty: Duration,
    /// `STREAM_COPY_SECRET`.
    pub secret: CopySecret,
    /// The lease the registry's rooms go by.
    pub lease: Arc<Lease>,
    /// The rooms this copy runs.
    pub rooms: Arc<Registry>,
    /// Sessions per account.
    pub sessions: Arc<AccountSessions>,
    /// For QUIC connections to other copies, if this one has QUIC.
    pub endpoint: Option<quinn::Endpoint>,
    /// Whose QUIC connections are over: it has to know which copies are gone.
    pub ids: Option<Arc<ConnectionIds>>,
}

/// A connection that is passed on.
struct Passing {
    room: Uuid,
    /// The copy at the other end.
    home: Uuid,
    stop: CancellationToken,
    /// Ends it at once and drops what waits in it.
    cut: Box<dyn Fn() + Send + Sync>,
}

/// This copy among the others.
pub struct Cluster {
    parts: Parts,
    /// Calls to other copies.
    pub http: reqwest::Client,
    /// The leases of copies this one passes things on to.
    peers: Mutex<HashMap<Uuid, Arc<Lease>>>,
    busy: Keyed,
    draining: AtomicBool,
    answering: AtomicBool,
    passing: Mutex<HashMap<Uuid, Passing>>,
}

impl Cluster {
    /// Makes this copy known to the others.
    pub async fn join(parts: Parts) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(1))
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()?;
        let before = Instant::now();
        parts
            .store
            .register(&parts.me, parts.lease_time, false)
            .await?;
        parts.lease.extend(own_until(before, parts.lease_time));
        Ok(Self {
            parts,
            http,
            peers: Mutex::default(),
            busy: Keyed::default(),
            draining: AtomicBool::new(false),
            answering: AtomicBool::new(true),
            passing: Mutex::default(),
        })
    }

    /// This copy's id.
    pub fn id(&self) -> Uuid {
        self.parts.me.id
    }

    /// The shared tables.
    pub fn store(&self) -> &Store {
        &self.parts.store
    }

    /// The rooms this copy runs.
    pub fn rooms(&self) -> Arc<Registry> {
        self.parts.rooms.clone()
    }

    /// Sessions per account, over all copies.
    pub fn sessions(&self) -> Arc<AccountSessions> {
        self.parts.sessions.clone()
    }

    /// For QUIC connections to other copies, if this one has QUIC.
    pub fn endpoint(&self) -> Option<&quinn::Endpoint> {
        self.parts.endpoint.as_ref()
    }

    /// `STREAM_COPY_SECRET`.
    pub fn secret(&self) -> &CopySecret {
        &self.parts.secret
    }

    /// Whether this copy is stopping.
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    /// Whether this copy can work: Postgres answered the last renewal, and it is not stopping.
    pub fn is_ready(&self) -> bool {
        self.answering.load(Ordering::Acquire) && !self.is_draining()
    }

    /// How long somebody who arrives may wait for a room whose copy just died: until its time
    /// is over, and a little for the rest. Our clients wait ten seconds for an answer.
    pub fn patience(&self) -> Duration {
        self.parts.lease_time + Duration::from_secs(1)
    }

    // --- Where a room is ---------------------------------------------------------------

    /// Where the room is right now; for a stopping copy, where a room without a home can start.
    pub async fn find(&self, id: Uuid) -> Result<Place, Unavailable> {
        if let Some(room) = self.here(id) {
            return Ok(Place::Here(room));
        }
        let before = Instant::now();
        let Some(found) = self.parts.store.look(id).await? else {
            return Ok(Place::NoRoom);
        };
        if let Some(home) = found.home
            && home.id != self.id()
            && !home.left.is_zero()
        {
            return Ok(Place::Elsewhere(self.route(home, before)));
        }
        // A stopping copy starts no rooms: another one can.
        if self.is_draining()
            && let Some(other) = self.parts.store.another(self.id()).await?
        {
            return Ok(Place::Elsewhere(self.route(other, before)));
        }
        Ok(Place::Nowhere(found.config))
    }

    /// Makes this copy the room's home, unless another one is. Only for somebody who may use
    /// the room. A stopping copy takes none.
    pub async fn take(&self, id: Uuid) -> Result<Place, Unavailable> {
        let _busy = self.busy.lock(id).await;
        if let Some(room) = self.here(id) {
            return Ok(Place::Here(room));
        }
        if self.is_draining() || !self.parts.lease.valid() {
            return Err(Unavailable);
        }
        let before = Instant::now();
        let taken = self.parts.store.take(id, self.id()).await?;
        match taken {
            // If the time ran out meanwhile, another copy may have taken it again already. The
            // renewal gives it back.
            Taken::Mine(_) if !self.parts.lease.valid() => Err(Unavailable),
            Taken::Mine(config) => self
                .parts
                .rooms
                .insert(config, None)
                .map(Place::Here)
                .map_err(|_| Unavailable),
            Taken::Elsewhere(home) => Ok(Place::Elsewhere(self.route(home, before))),
            Taken::NoRoom => Ok(Place::NoRoom),
            Taken::NotNow => Err(Unavailable),
        }
    }

    /// The room, if this copy runs it.
    pub fn here(&self, id: Uuid) -> Option<Arc<LiveRoom>> {
        self.parts.rooms.get(&id).filter(|room| room.is_open())
    }

    /// The way to a copy whose remaining time was asked for after `before`.
    fn route(&self, peer: Peer, before: Instant) -> Route {
        let lease = lock(&self.peers)
            .entry(peer.id)
            .or_insert_with(|| Arc::new(Lease::over()))
            .clone();
        if !peer.left.is_zero() {
            lease.extend(own_until(before, peer.left));
        }
        Route { peer, lease }
    }

    // --- Changes -----------------------------------------------------------------------

    /// Changes a room: saved first, then applied to the live room, then answered. The rest
    /// happens also when the request that asked for it is gone.
    pub async fn change(
        self: &Arc<Self>,
        id: Uuid,
        change: impl FnOnce(&mut RoomConfig) + Send + 'static,
    ) -> Result<Changed, Unavailable> {
        let this = self.clone();
        let done = tokio::spawn(async move {
            let _busy = this.busy.lock(id).await;
            let changed = this.parts.store.change(id, this.id(), change).await;
            this.applied(id, &changed);
            changed
        });
        Ok(done.await.map_err(|_| Unavailable)??)
    }

    /// Deletes a room, in the same order.
    pub async fn delete(self: &Arc<Self>, id: Uuid) -> Result<Changed, Unavailable> {
        let this = self.clone();
        let done = tokio::spawn(async move {
            let _busy = this.busy.lock(id).await;
            let deleted = this.parts.store.delete(id, this.id()).await;
            if let (Ok(Changed::Done(_)), Some(room)) = (&deleted, this.here(id)) {
                this.parts.rooms.forget(&room);
                room.delete();
            } else {
                this.applied(id, &deleted);
            }
            deleted
        });
        Ok(done.await.map_err(|_| Unavailable)??)
    }

    /// Brings the live room, if it is here, in line with what happened in Postgres.
    fn applied(self: &Arc<Self>, id: Uuid, changed: &Result<Changed, sqlx::Error>) {
        let Some(room) = self.here(id) else { return };
        match changed {
            Ok(Changed::Done(config)) => room.replace(config.as_ref().clone()),
            Ok(Changed::NoRoom) => {
                self.parts.rooms.forget(&room);
                room.delete();
            }
            Ok(Changed::Elsewhere) => self.lose(&room),
            // It may be saved or not: read it again, or somebody could keep an access that
            // was taken away.
            Err(_) => {
                tokio::spawn(self.clone().read_again(room));
            }
        }
    }

    async fn read_again(self: Arc<Self>, room: Arc<LiveRoom>) {
        while room.is_open() {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _busy = self.busy.lock(room.id()).await;
            match self.parts.store.look(room.id()).await {
                Ok(Some(found)) => return room.replace(found.config),
                Ok(None) => {
                    self.parts.rooms.forget(&room);
                    return room.delete();
                }
                Err(_) => {}
            }
        }
    }

    // --- Owning rooms ------------------------------------------------------------------

    /// Renews this copy's ownership until `stop`, and gives empty rooms back.
    pub async fn keep(self: Arc<Self>, stop: CancellationToken) {
        let mut tick = tokio::time::interval(self.parts.lease_time / 4);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut last_answer = Instant::now();
        let mut written = HashMap::new();
        let mut unknown = HashSet::new();
        let mut tidied = Instant::now();
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                () = stop.cancelled() => return,
            }
            let renewed = tokio::time::timeout(
                self.parts.lease_time / 2,
                self.renew(&mut written, &mut unknown),
            );
            let answered = matches!(renewed.await, Ok(Ok(())));
            if answered != self.answering.swap(answered, Ordering::AcqRel) {
                if answered {
                    tracing::info!("Postgres answers again");
                } else {
                    tracing::error!("Postgres does not answer: rooms stand still soon");
                }
            }
            if answered {
                last_answer = Instant::now();
            } else if last_answer.elapsed() >= self.parts.lost_after {
                self.lose_all("Postgres has not answered for too long");
                continue;
            }
            self.give_empty_back();
            if answered && tidied.elapsed() >= TIDY {
                tidied = Instant::now();
                if let Err(e) = self.parts.store.tidy().await {
                    tracing::debug!(error = %e, "old rows could not be removed");
                }
            }
        }
    }

    async fn renew(
        self: &Arc<Self>,
        written: &mut HashMap<Uuid, (u32, u32)>,
        unknown: &mut HashSet<Uuid>,
    ) -> Result<(), sqlx::Error> {
        // Which rooms are here is read before Postgres is asked: a room taken while the
        // question is on its way may not be in the answer yet, and is not lost for that.
        let rooms = self.parts.rooms.all();
        let now: HashMap<Uuid, (u32, u32)> = rooms.iter().map(|r| (r.id(), r.counts())).collect();
        let counts: Vec<(Uuid, u32, u32)> = now
            .iter()
            .filter(|(id, counts)| written.get(id) != Some(counts))
            .map(|(id, counts)| (*id, counts.0, counts.1))
            .collect();
        lock(&self.peers).retain(|_, lease| Arc::strong_count(lease) > 1);
        // After a lapse (this program may have been paused): are the rooms whose connections it
        // passes on still where they were?
        let passing: Vec<Uuid> = if self.parts.lease.valid() {
            Vec::new()
        } else {
            lock(&self.passing).values().map(|p| p.room).collect()
        };
        let before = Instant::now();
        let answer = self
            .parts
            .store
            .renew(self.id(), self.parts.lease_time, &counts, &passing)
            .await?;
        match answer {
            Renewed::Rooms {
                rooms: mine,
                copies,
                homes,
            } => {
                let mine: HashSet<Uuid> = mine.into_iter().collect();
                // As long as this copy's time never ran out, nobody could take a room. If it
                // did, also those count that came here after the question was sent.
                let rooms = if self.parts.lease.valid() {
                    rooms
                } else {
                    self.parts.rooms.all()
                };
                // First the rooms another copy has taken, then the others go on.
                for room in rooms.iter().filter(|room| !mine.contains(&room.id())) {
                    if room.is_open() {
                        self.lose(room);
                    }
                }
                for room in passing {
                    let home = homes
                        .iter()
                        .find(|(id, _)| *id == room)
                        .map(|(_, copy)| *copy);
                    for p in lock(&self.passing).values() {
                        if p.room == room && Some(p.home) != home {
                            (p.cut)();
                        }
                    }
                }
                self.parts
                    .lease
                    .extend(own_until(before, self.parts.lease_time));
                if let Some(ids) = &self.parts.ids {
                    ids.heard(&copies, before + self.parts.lease_time);
                }
                let leases = lock(&self.peers);
                for (id, left) in copies {
                    if let Some(lease) = leases.get(&id)
                        && !left.is_zero()
                    {
                        lease.extend(own_until(before, left));
                    }
                }
                drop(leases);
                *written = now;
                self.give_unknown_back(&mine, unknown);
            }
            Renewed::Gone => {
                self.lose_all("the other copies thought this copy was gone");
                written.clear();
                let before = Instant::now();
                self.parts
                    .store
                    .register(&self.parts.me, self.parts.lease_time, self.is_draining())
                    .await?;
                self.parts
                    .lease
                    .extend(own_until(before, self.parts.lease_time));
                self.parts.sessions.tell_all();
            }
        }
        Ok(())
    }

    /// Another copy runs the room now.
    fn lose(&self, room: &Arc<LiveRoom>) {
        tracing::warn!(room = %room.id(), "another copy runs this room now: closed here");
        self.parts.rooms.forget(room);
        room.lost();
    }

    fn lose_all(&self, why: &str) {
        let rooms = self.parts.rooms.all();
        if !rooms.is_empty() {
            tracing::error!(rooms = rooms.len(), "{why}: all rooms are closed here");
        }
        for room in rooms {
            self.parts.rooms.forget(&room);
            room.lost();
        }
    }

    /// Rooms Postgres gives this copy twice in a row though it does not run them (the request
    /// that took one was gone, or giving it back failed) are given back.
    fn give_unknown_back(self: &Arc<Self>, mine: &HashSet<Uuid>, before: &mut HashSet<Uuid>) {
        let unknown: HashSet<Uuid> = mine
            .iter()
            .filter(|id| self.parts.rooms.get(id).is_none())
            .copied()
            .collect();
        for id in unknown.intersection(before).copied() {
            let this = self.clone();
            tokio::spawn(async move {
                let _busy = this.busy.lock(id).await;
                if this.parts.rooms.get(&id).is_none() {
                    let _ = this.parts.store.give_back(id, this.id()).await;
                }
            });
        }
        *before = unknown;
    }

    fn give_empty_back(self: &Arc<Self>) {
        for room in self.parts.rooms.all() {
            if room.counts() != (0, 0) {
                continue;
            }
            let this = self.clone();
            tokio::spawn(async move {
                let unless = Unless::UsedWithin(this.parts.keep_empty);
                this.hand_over(&room, unless).await;
            });
        }
    }

    /// Ends the room here and gives it free. Its people get what was taken in, then
    /// `server_shutdown`, while the room is still this copy's own: after it is free, not one
    /// frame of it may go out any more. Who is back before that waits a moment ([`Self::take`]
    /// and `session::enter`).
    async fn hand_over(&self, room: &Arc<LiveRoom>, unless: Unless) -> bool {
        let _busy = self.busy.lock(room.id()).await;
        if !room.stop(unless) {
            return false;
        }
        wait_until(SETTLE, || room.settled()).await;
        room.shutdown();
        wait_until(GOODBYE, || room.is_deserted()).await;
        room.gate().end();
        self.parts.rooms.forget(room);
        let freed = self.parts.store.give_back(room.id(), self.id());
        if !matches!(tokio::time::timeout(GOODBYE, freed).await, Ok(Ok(()))) {
            tracing::warn!(room = %room.id(), "the room could not be given free: it is when this copy's time is over");
        }
        true
    }

    // --- Stopping ----------------------------------------------------------------------

    /// Takes no new rooms and gives the others away: those without an open track now, the rest
    /// when their last track closes, or after `limit`.
    ///
    /// Without another copy that could take them there is nothing to wait for: people could
    /// join nowhere meanwhile. Then it returns, and everybody left is told to connect again.
    pub async fn drain(self: &Arc<Self>, limit: Duration) {
        self.draining.store(true, Ordering::Release);
        let told = self
            .parts
            .store
            .register(&self.parts.me, self.parts.lease_time, true);
        if !matches!(tokio::time::timeout(GOODBYE, told).await, Ok(Ok(()))) {
            tracing::warn!("the other copies could not be told that this one is stopping");
        }
        let limit = Instant::now() + limit;
        let mut moving = tokio::task::JoinSet::new();
        let mut asked: Option<Instant> = None;
        loop {
            if asked.is_none_or(|asked| asked.elapsed() >= ALONE_CHECK) {
                if self.is_alone().await {
                    tracing::info!("no other copy can take the rooms: stopping at once");
                    return;
                }
                asked = Some(Instant::now());
            }
            let now = Instant::now();
            let unless = if now >= limit {
                Unless::Anything
            } else {
                Unless::Tracks
            };
            let quiet = |room: &Arc<LiveRoom>| now >= limit || !room.has_tracks();
            let rooms: Vec<_> = self.parts.rooms.all().into_iter().filter(quiet).collect();
            let passed = self.passed_on_and_quiet(now >= limit).await;
            let moves = u32::try_from(rooms.len() + passed.len()).unwrap_or(u32::MAX);
            let pause = (MOVE_ALL_WITHIN / moves.max(1)).min(MOVE_PAUSE);
            for room in rooms {
                let this = self.clone();
                moving.spawn(async move { this.hand_over(&room, unless).await });
                tokio::time::sleep(pause).await;
            }
            while moving.join_next().await.is_some() {}
            for stops in passed {
                for stop in stops {
                    stop.cancel();
                }
                tokio::time::sleep(pause).await;
            }
            let left = self.parts.rooms.all().len();
            if (left == 0 && lock(&self.passing).is_empty()) || now >= limit + DRAIN_REST {
                return;
            }
            tokio::time::sleep(DRAIN_CHECK).await;
        }
    }

    /// Whether no other copy could take this one's rooms.
    async fn is_alone(&self) -> bool {
        let asking = async {
            loop {
                match self.parts.store.another(self.id()).await {
                    Ok(other) => return other.is_none(),
                    Err(_) => tokio::time::sleep(DRAIN_CHECK).await,
                }
            }
        };
        // Without Postgres no room can move, and after a while they all stand still.
        tokio::time::timeout(ALONE_ANSWER, asking)
            .await
            .unwrap_or(true)
    }

    /// The last thing: this copy's name and its rooms leave Postgres, so that nobody has to
    /// wait for its time to be over. Nothing of the rooms may go out any more.
    pub async fn leave(&self) {
        for room in self.parts.rooms.all() {
            room.gate().end();
        }
        let gone = self.parts.store.unregister(self.id());
        if !matches!(tokio::time::timeout(GOODBYE, gone).await, Ok(Ok(()))) {
            tracing::warn!("this copy could not be removed from Postgres");
        }
    }

    /// Looks after a connection to the room's home over `route`.
    pub fn watch(self: &Arc<Self>, route: Route, room: Uuid) -> Watch {
        Watch {
            cluster: self.clone(),
            gate: Arc::new(Gate::of_another_copy(route.lease.clone())),
            route,
            room,
        }
    }

    /// Notes a connection for `room` that is passed on; it has to end when the token says so.
    /// `cut` ends it at once and drops what waits in it.
    fn passes_on(
        self: &Arc<Self>,
        room: Uuid,
        home: Uuid,
        cut: Box<dyn Fn() + Send + Sync>,
    ) -> PassingOn {
        let (id, stop) = (Uuid::new_v4(), CancellationToken::new());
        let passing = Passing {
            room,
            home,
            stop: stop.clone(),
            cut,
        };
        lock(&self.passing).insert(id, passing);
        PassingOn {
            cluster: self.clone(),
            id,
            stop,
        }
    }

    /// The connections this copy passes on to a room without an open track, room by room.
    async fn passed_on_and_quiet(&self, all: bool) -> Vec<Vec<CancellationToken>> {
        let mut by_room: HashMap<Uuid, Vec<CancellationToken>> = HashMap::new();
        for passing in lock(&self.passing).values() {
            by_room
                .entry(passing.room)
                .or_default()
                .push(passing.stop.clone());
        }
        if !all && !by_room.is_empty() {
            let rooms: Vec<Uuid> = by_room.keys().copied().collect();
            match self.parts.store.with_tracks(&rooms).await {
                Ok(busy) => by_room.retain(|room, _| !busy.contains(room)),
                Err(_) => by_room.clear(),
            }
        }
        by_room.into_values().collect()
    }
}

/// Waits until `done`, but not longer than `limit`.
async fn wait_until(limit: Duration, done: impl Fn() -> bool) {
    let end = Instant::now() + limit;
    while !done() && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Until when ownership counts here, if Postgres gave `time` for a question sent at `before`:
/// an eighth of it is left as a margin (one second of the usual eight).
fn own_until(before: Instant, time: Duration) -> Instant {
    before + (time - time / 8)
}

/// A connection that is passed on, noted until dropped.
pub struct PassingOn {
    cluster: Arc<Cluster>,
    id: Uuid,
    /// This copy is stopping: tell the client to connect again.
    pub stop: CancellationToken,
}

impl Drop for PassingOn {
    fn drop(&mut self) {
        lock(&self.cluster.passing).remove(&self.id);
    }
}

/// Looks after a connection that is passed on: whether the copy at the other end is still the
/// room's home, so that nothing of it reaches the client after another copy started the room.
pub struct Watch {
    cluster: Arc<Cluster>,
    route: Route,
    room: Uuid,
    /// The other copy's frames pass it.
    pub gate: Arc<Gate>,
}

impl Watch {
    /// Notes the connection as one that this copy passes on. `cut` ends it at once and drops
    /// what waits in it.
    pub fn passes_on(&self, cut: impl Fn() + Send + Sync + 'static) -> PassingOn {
        self.cluster
            .passes_on(self.room, self.route.peer.id, Box::new(cut))
    }

    /// Resolves when the other copy is gone (its time is over although Postgres answers) or
    /// another one has the room. Has to run beside the connection: it is also what opens the
    /// gate again after a lapse that did not cost the other copy the room.
    pub async fn gone(&self) {
        let mut over = 0;
        while over < 3 {
            tokio::time::sleep(GONE_CHECK).await;
            if self.gate.open() {
                over = 0;
            } else if self.route.lease.valid() {
                let lapses = self.route.lease.lapses();
                match self.cluster.find(self.room).await {
                    Ok(Place::Elsewhere(route)) if route.peer.id == self.route.peer.id => {
                        self.gate.confirm(lapses);
                    }
                    Ok(_) => break,
                    Err(Unavailable) => {}
                }
            } else if self.cluster.answering.load(Ordering::Acquire) {
                over += 1;
            }
        }
        self.gate.end();
    }
}

/// One thing at a time for each room, on this copy.
#[derive(Default)]
struct Keyed(Mutex<HashMap<Uuid, Arc<tokio::sync::Mutex<()>>>>);

struct KeyedGuard<'a> {
    keyed: &'a Keyed,
    id: Uuid,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Keyed {
    async fn lock(&self, id: Uuid) -> KeyedGuard<'_> {
        let one = lock(&self.0).entry(id).or_default().clone();
        // Made first, so that waiting and being cancelled tidies up as well.
        let mut held = KeyedGuard {
            keyed: self,
            id,
            guard: None,
        };
        held.guard = Some(one.lock_owned().await);
        held
    }
}

impl Drop for KeyedGuard<'_> {
    fn drop(&mut self) {
        let mut all = lock(&self.keyed.0);
        self.guard = None;
        if all
            .get(&self.id)
            .is_some_and(|one| Arc::strong_count(one) == 1)
        {
            all.remove(&self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn one_thing_at_a_time_and_nothing_left_behind() {
        let keyed = Arc::new(Keyed::default());
        let (a, b) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let first = keyed.lock(a).await;
        let other = keyed.lock(b).await;
        let waits = tokio::time::timeout(Duration::from_millis(20), keyed.lock(a)).await;
        assert!(waits.is_err());
        drop((first, other));
        drop(keyed.lock(a).await);
        assert!(lock(&keyed.0).is_empty());
    }

    #[test]
    fn a_copy_stops_before_its_time_is_over() {
        let now = Instant::now();
        assert_eq!(
            own_until(now, Duration::from_secs(8)),
            now + Duration::from_secs(7)
        );
    }
}
