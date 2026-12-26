//! Until when a copy's rooms are its own (`docs/DESIGN.md`, "Several copies").
//!
//! A copy renews its ownership in Postgres every few seconds and counts for itself, with a
//! clock that only goes forward, from the moment before it sent the renewal, less a margin.
//! Postgres counts from the later moment it wrote it, so the copy always stops before another
//! one may start. That also holds when this program was paused: the check is made again right
//! before a frame is written.

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::Notify;

/// Never ends: rooms in memory have only one copy.
const FOREVER: u64 = u64::MAX;

/// How long something may still be done. One comparison to check.
pub struct Lease {
    start: Instant,
    /// Microseconds after `start`.
    until: AtomicU64,
    /// It was over and is valid again.
    renewed: Notify,
    /// How often that happened.
    lapses: AtomicU64,
}

impl Lease {
    /// A lease that never ends.
    pub fn forever() -> Self {
        Self::ending(FOREVER)
    }

    /// A lease that is over until [`Lease::extend`].
    pub fn over() -> Self {
        Self::ending(0)
    }

    fn ending(until: u64) -> Self {
        Self {
            start: Instant::now(),
            until: AtomicU64::new(until),
            renewed: Notify::new(),
            lapses: AtomicU64::new(0),
        }
    }

    /// Whether it is valid at this moment.
    pub fn valid(&self) -> bool {
        let until = self.until.load(Ordering::Acquire);
        until == FOREVER || micros(self.start.elapsed()) < until
    }

    /// Valid until `end`, unless it already is for longer.
    pub fn extend(&self, end: Instant) {
        let was_valid = self.valid();
        let until = micros(end.saturating_duration_since(self.start));
        if !was_valid {
            // Before it is valid again, so that nobody sees one without the other.
            self.lapses.fetch_add(1, Ordering::AcqRel);
        }
        self.until.fetch_max(until, Ordering::AcqRel);
        if !was_valid {
            self.renewed.notify_waiters();
        }
    }

    /// How often it became valid after it was not. Whoever waited may ask what happened.
    pub fn lapses(&self) -> u64 {
        self.lapses.load(Ordering::Acquire)
    }

    /// Resolves once it is valid.
    pub async fn wait(&self) {
        loop {
            let mut renewed = pin!(self.renewed.notified());
            renewed.as_mut().enable();
            if self.valid() {
                return;
            }
            renewed.await;
        }
    }
}

/// Whether one room's frames may still go out: its copy's lease, and an end of its own for a
/// room that moves to another copy.
pub struct Gate {
    lease: Arc<Lease>,
    over: AtomicBool,
    /// For the lease of another copy: its lapses that are known not to have cost it the room.
    /// This copy's own renewal needs none: it closes the lost rooms before the lease goes on.
    confirmed: Option<AtomicU64>,
    changed: Notify,
}

impl Gate {
    /// For a room of this copy: open while `lease` is valid.
    pub fn new(lease: Arc<Lease>) -> Self {
        Self {
            lease,
            over: AtomicBool::new(false),
            confirmed: None,
            changed: Notify::new(),
        }
    }

    /// For a room of another copy, with that copy's lease. After a lapse it stays closed until
    /// [`Gate::confirm`]: the copy may own its rooms again, but another one had the time to
    /// take this room.
    pub fn of_another_copy(lease: Arc<Lease>) -> Self {
        Self {
            confirmed: Some(AtomicU64::new(lease.lapses())),
            ..Self::new(lease)
        }
    }

    /// The room survived these lapses.
    pub fn confirm(&self, lapses: u64) {
        if let Some(confirmed) = &self.confirmed {
            confirmed.store(lapses, Ordering::Release);
            self.changed.notify_waiters();
        }
    }

    /// Whether a frame may pass at this moment.
    pub fn open(&self) -> bool {
        !self.over.load(Ordering::Acquire) && self.lease.valid() && self.is_confirmed()
    }

    fn is_confirmed(&self) -> bool {
        let lapses = |confirmed: &AtomicU64| confirmed.load(Ordering::Acquire);
        self.confirmed
            .as_ref()
            .is_none_or(|confirmed| lapses(confirmed) == self.lease.lapses())
    }

    /// Closes it for ever.
    pub fn end(&self) {
        self.over.store(true, Ordering::Release);
    }

    /// Resolves once it is open; never after [`Gate::end`], so wait for the session's end too.
    pub async fn wait(&self) {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            if self.over.load(Ordering::Acquire) {
                std::future::pending::<()>().await;
            }
            if self.open() {
                return;
            }
            if self.lease.valid() {
                changed.await;
            } else {
                self.lease.wait().await;
            }
        }
    }

    /// Runs `work`, but every single step of it only while the gate is open: a write that
    /// waited (or a program that was paused) does not go on when it is closed. After
    /// [`Gate::end`] it never finishes.
    pub async fn during<F: Future>(&self, work: F) -> F::Output {
        let mut work = pin!(work);
        let mut waiting: Option<Pin<Box<dyn Future<Output = ()> + Send + '_>>> = None;
        std::future::poll_fn(move |cx| {
            loop {
                if self.open() {
                    waiting = None;
                    return work.as_mut().poll(cx);
                }
                let wait = waiting.get_or_insert_with(|| Box::pin(self.wait()));
                match wait.as_mut().poll(cx) {
                    Poll::Ready(()) => waiting = None,
                    Poll::Pending => return Poll::Pending,
                }
            }
        })
        .await
    }
}

fn micros(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(FOREVER - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn it_ends_by_itself_and_can_go_on() {
        assert!(Lease::forever().valid());
        let lease = Arc::new(Lease::over());
        assert!(!lease.valid());
        lease.extend(Instant::now() + Duration::from_millis(30));
        assert!(lease.valid());
        // A shorter end never takes anything away.
        lease.extend(Instant::now());
        assert!(lease.valid());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!lease.valid());

        let steps = Arc::new(AtomicU64::new(0));
        let gate = Arc::new(Gate::new(lease.clone()));
        let (gate2, steps2) = (gate.clone(), steps.clone());
        let work = tokio::spawn(async move {
            gate2
                .during(async {
                    steps2.fetch_add(1, Ordering::SeqCst);
                })
                .await;
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            steps.load(Ordering::SeqCst),
            0,
            "nothing runs while it is over"
        );
        lease.extend(Instant::now() + Duration::from_secs(5));
        work.await.unwrap();
        assert_eq!(steps.load(Ordering::SeqCst), 1);
        gate.end();
        assert!(lease.valid() && !gate.open());
        let wait = tokio::time::timeout(Duration::from_millis(20), gate.wait());
        assert!(wait.await.is_err(), "an ended gate stays closed");
    }

    #[tokio::test]
    async fn another_copy_has_to_be_confirmed_after_a_lapse() {
        let lease = Arc::new(Lease::over());
        lease.extend(Instant::now() + Duration::from_millis(20));
        let gate = Arc::new(Gate::of_another_copy(lease.clone()));
        assert!(gate.open());
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!gate.open());
        lease.extend(Instant::now() + Duration::from_secs(5));
        assert!(lease.valid() && !gate.open(), "who has the room now?");
        let gate2 = gate.clone();
        let waits = tokio::spawn(async move { gate2.wait().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waits.is_finished());
        gate.confirm(lease.lapses());
        waits.await.unwrap();
        assert!(gate.open());
    }
}
