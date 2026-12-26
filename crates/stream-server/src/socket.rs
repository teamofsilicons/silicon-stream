//! The UDP socket under QUIC, for a server with other copies.
//!
//! Frames that were handed to quinn wait inside this program until their packets go out. If the
//! program was paused meanwhile, another copy may have started the rooms. So after a pause not
//! one packet leaves before this copy knows again which rooms are its own: quinn sees that as
//! ordinary packet loss and sends again later, if the connection is still there.

use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, Runtime, TokioRuntime, UdpPoller};
use quinn_proto::HashedConnectionIdGenerator;
use tokio_util::sync::CancellationToken;

use crate::lease::Lease;
use crate::proof::QuicKeys;

/// How often [`Wakefulness::watch`] notes that the program runs.
const TICK: Duration = Duration::from_millis(250);
/// Without a note for this long, the program was paused.
const PAUSED: Duration = Duration::from_secs(1);

/// Tells a program that was paused from one that was awake while its lease ran out.
///
/// Awake without a lease (Postgres does not answer) the packets still go: the connections would
/// die otherwise, and no new frame is handed over anyway.
pub struct Wakefulness {
    lease: Arc<Lease>,
    start: Instant,
    /// Milliseconds after `start`.
    noted: AtomicU64,
    /// It was paused, and has not renewed its lease since.
    slept: AtomicBool,
}

impl Wakefulness {
    /// Awake now.
    pub fn new(lease: Arc<Lease>) -> Self {
        Self {
            lease,
            start: Instant::now(),
            noted: AtomicU64::new(0),
            slept: AtomicBool::new(false),
        }
    }

    /// Notes that the program runs, until `stop`.
    pub async fn watch(self: Arc<Self>, stop: CancellationToken) {
        let mut tick = tokio::time::interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = tick.tick() => self.note(),
                () = stop.cancelled() => return,
            }
        }
    }

    fn note(&self) {
        // The order matters: once the note is fresh, only `slept` tells of the pause.
        if self.lease.valid() {
            self.slept.store(false, Ordering::Release);
        } else if self.since_note() > PAUSED {
            self.slept.store(true, Ordering::Release);
        }
        self.noted.store(self.millis(), Ordering::Release);
    }

    fn millis(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn since_note(&self) -> Duration {
        let noted = self.noted.load(Ordering::Acquire);
        Duration::from_millis(self.millis().saturating_sub(noted))
    }

    /// Whether packets may leave.
    fn may_send(&self) -> bool {
        self.lease.valid() || (self.since_note() <= PAUSED && !self.slept.load(Ordering::Acquire))
    }
}

/// A UDP socket that says nothing after a pause until the lease is valid again.
struct Guarded {
    socket: Arc<dyn AsyncUdpSocket>,
    awake: Arc<Wakefulness>,
}

impl fmt::Debug for Guarded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.socket.fmt(f)
    }
}

impl AsyncUdpSocket for Guarded {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        self.socket.clone().create_io_poller()
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        if self.awake.may_send() {
            self.socket.try_send(transmit)
        } else {
            Ok(())
        }
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        self.socket.poll_recv(cx, bufs, meta)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    fn max_transmit_segments(&self) -> usize {
        self.socket.max_transmit_segments()
    }

    fn max_receive_segments(&self) -> usize {
        self.socket.max_receive_segments()
    }

    fn may_fragment(&self) -> bool {
        self.socket.may_fragment()
    }
}

/// A QUIC endpoint on `addr`, whose packets go by `awake`. With `keys` it recognizes the
/// connections of an earlier copy at the same address and ends them.
pub fn endpoint(
    server: quinn::ServerConfig,
    addr: SocketAddr,
    awake: Arc<Wakefulness>,
    keys: Option<QuicKeys>,
) -> io::Result<quinn::Endpoint> {
    let runtime = Arc::new(TokioRuntime);
    let socket = runtime.wrap_udp_socket(std::net::UdpSocket::bind(addr)?)?;
    let guarded = Arc::new(Guarded { socket, awake });
    let config = match keys {
        Some(QuicKeys { ids, reset }) => {
            let mut config = quinn::EndpointConfig::new(Arc::new(reset));
            config.cid_generator(move || Box::new(HashedConnectionIdGenerator::from_key(ids)));
            config
        }
        None => quinn::EndpointConfig::default(),
    };
    quinn::Endpoint::new_with_abstract_socket(config, Some(server), guarded, runtime)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn silent_only_after_a_pause() {
        let lease = Arc::new(Lease::over());
        let soon = |ms| Instant::now() + Duration::from_millis(ms);
        lease.extend(soon(20));
        let mut awake = Wakefulness::new(lease.clone());
        assert!(awake.may_send());
        // It runs out while the program is awake: the connections stay alive.
        std::thread::sleep(Duration::from_millis(30));
        awake.note();
        assert!(!lease.valid() && awake.may_send());
        // A pause: silent at once, and still when the program goes on without an answer.
        awake.start = awake.start.checked_sub(PAUSED * 2).unwrap();
        assert!(!awake.may_send());
        awake.note();
        awake.note();
        assert!(!awake.may_send());
        // The renewal ends it.
        lease.extend(soon(20));
        assert!(awake.may_send());
        awake.note();
        std::thread::sleep(Duration::from_millis(30));
        assert!(!lease.valid() && awake.may_send());
        // A pause shorter than the lease changes nothing.
        lease.extend(soon(60_000));
        awake.start = awake.start.checked_sub(PAUSED * 2).unwrap();
        assert!(awake.may_send());
    }
}
