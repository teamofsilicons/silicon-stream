//! The ids of this server's QUIC connections, and which of them are over.
//!
//! Packets of a connection that nobody runs any more are answered with a stateless reset, so
//! that people notice at once that their copy died. The key for it is the same on every copy:
//! only that way another one can answer for a copy that is gone. But then somebody who can read
//! a person's packets could send one to the wrong copy, and the answer would end a connection
//! that is alive (RFC 9000, section 21.11). So every copy marks its ids in a way of its own, and
//! a copy answers only when Postgres has said that the copy with this mark is gone.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use quinn_proto::{ConnectionId, ConnectionIdGenerator, HashedConnectionIdGenerator, InvalidCid};
use uuid::Uuid;

use crate::proof::QuicKeys;
use crate::sync::lock;

/// How long a copy that is no longer in Postgres is remembered. Its connections end by
/// themselves long before that.
const REMEMBERED: Duration = Duration::from_secs(600);

/// Knows whose connection an id belongs to.
pub struct ConnectionIds {
    keys: QuicKeys,
    /// The mark of this copy.
    mine: u64,
    others: Mutex<Others>,
}

#[derive(Default)]
struct Others {
    copies: HashMap<Uuid, Other>,
    /// What is known about them counts until then.
    good_until: Option<Instant>,
}

struct Other {
    mark: u64,
    gone: bool,
    /// When Postgres last had it.
    seen: Instant,
}

impl ConnectionIds {
    /// For the connections of copy `me`.
    pub fn new(keys: QuicKeys, me: Uuid) -> Self {
        Self {
            mine: keys.mark(me),
            keys,
            others: Mutex::default(),
        }
    }

    /// Takes over what Postgres says: the copies, and how long the rooms of each one are still
    /// its own (zero: it is gone). It counts until `good_until`.
    pub fn heard(&self, copies: &[(Uuid, Duration)], good_until: Instant) {
        let now = Instant::now();
        let mut others = lock(&self.others);
        // One that is missing now has left.
        for other in others.copies.values_mut() {
            other.gone = true;
        }
        for (id, left) in copies {
            let other = others.copies.entry(*id).or_insert_with(|| Other {
                mark: self.keys.mark(*id),
                gone: true,
                seen: now,
            });
            other.gone = left.is_zero();
            other.seen = now;
        }
        others
            .copies
            .retain(|_, other| now.duration_since(other.seen) < REMEMBERED);
        others.good_until = Some(good_until);
    }

    /// Whether nobody runs the connection with this id any more. This copy is only asked about
    /// ids it does not know, so its own are over.
    fn is_over(&self, id: &ConnectionId) -> bool {
        if is_marked(id, self.mine) {
            return true;
        }
        let others = lock(&self.others);
        others.good_until.is_some_and(|end| Instant::now() < end)
            && others
                .copies
                .values()
                .any(|other| other.gone && is_marked(id, other.mark))
    }

    /// The settings of a QUIC endpoint with these ids.
    pub fn endpoint_config(self: Arc<Self>) -> quinn::EndpointConfig {
        let mut config = quinn::EndpointConfig::new(Arc::new(self.keys.reset.clone()));
        config.cid_generator(move || {
            Box::new(Generator {
                own: HashedConnectionIdGenerator::from_key(self.mine),
                ids: self.clone(),
            })
        });
        config
    }
}

fn is_marked(id: &ConnectionId, mark: u64) -> bool {
    HashedConnectionIdGenerator::from_key(mark)
        .validate(id)
        .is_ok()
}

/// Makes this copy's ids, and tells quinn which unknown ones get a stateless reset.
struct Generator {
    own: HashedConnectionIdGenerator,
    ids: Arc<ConnectionIds>,
}

impl ConnectionIdGenerator for Generator {
    fn generate_cid(&mut self) -> ConnectionId {
        self.own.generate_cid()
    }

    fn validate(&self, id: &ConnectionId) -> Result<(), InvalidCid> {
        if self.ids.is_over(id) {
            Ok(())
        } else {
            Err(InvalidCid)
        }
    }

    fn cid_len(&self) -> usize {
        self.own.cid_len()
    }

    fn cid_lifetime(&self) -> Option<Duration> {
        self.own.cid_lifetime()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proof::CopySecret;

    fn ids(secret: &str, copy: u128) -> ConnectionIds {
        let secret: CopySecret = secret.parse().unwrap();
        ConnectionIds::new(secret.quic_keys().unwrap(), Uuid::from_u128(copy))
    }

    fn id_of(ids: &ConnectionIds) -> ConnectionId {
        HashedConnectionIdGenerator::from_key(ids.mine).generate_cid()
    }

    #[test]
    fn only_connections_of_a_copy_that_is_gone_are_over() {
        const SECRET: &str = "a-made-up-secret-for-these-tests-01";
        let (me, other) = (ids(SECRET, 1), ids(SECRET, 2));
        let theirs = id_of(&other);
        let soon = Instant::now() + Duration::from_secs(60);
        let (living, gone) = (Duration::from_secs(5), Duration::ZERO);
        let (id, nobody) = (Uuid::from_u128(2), Uuid::from_u128(3));

        assert!(me.is_over(&id_of(&me)), "its own that it doesn't know");
        assert!(!me.is_over(&theirs), "nothing heard yet");
        me.heard(&[(nobody, gone)], soon);
        assert!(!me.is_over(&theirs), "a copy it never heard of may be new");
        me.heard(&[(id, living), (nobody, gone)], soon);
        assert!(!me.is_over(&theirs), "it is alive");
        me.heard(&[(id, gone)], soon);
        assert!(me.is_over(&theirs), "its time is over");
        me.heard(&[(id, living)], soon);
        assert!(!me.is_over(&theirs), "it was only paused");
        me.heard(&[], soon);
        assert!(me.is_over(&theirs), "it has left");
        me.heard(&[(id, gone)], Instant::now());
        assert!(
            !me.is_over(&theirs),
            "Postgres has not answered for too long"
        );

        let stranger = ids("another-made-up-secret-for-tests-02", 2);
        me.heard(&[(id, gone)], soon);
        assert!(!me.is_over(&id_of(&stranger)), "another secret");
    }

    /// A new copy at the same place has the same key, so its answer is understood.
    #[test]
    fn every_copy_has_the_same_reset_key() {
        const SECRET: &str = "a-made-up-secret-for-these-tests-01";
        let sign = |ids: &ConnectionIds| aws_lc_rs::hmac::sign(&ids.keys.reset, b"id");
        let (a, b) = (ids(SECRET, 1), ids(SECRET, 2));
        assert_eq!(sign(&a).as_ref(), sign(&b).as_ref());
        assert_ne!(a.mine, b.mine);
    }
}
