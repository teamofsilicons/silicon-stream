//! How a copy proves to another copy that a request passed on to it comes from a copy
//! (`STREAM_COPY_SECRET`). The secret is never sent, only an HMAC-SHA256 made with it. The
//! proof gives nobody access to a room: the token is checked as always.

use std::fmt;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::hmac;
use uuid::Uuid;

/// The header a passed-on HTTP request or WebSocket upgrade carries.
pub const HEADER: &str = "silicon-stream-copy";
/// How far the times of two copies may be apart, and how long a header is good for.
const GOOD_FOR_SECS: u64 = 30;
/// The first message of a QUIC connection between copies: from, to, HMAC.
pub const QUIC_PROOF_LEN: usize = 16 + 16 + 32;
/// Shortest secret.
const MIN_LEN: usize = 32;

/// `STREAM_COPY_SECRET`: one value, or two with a comma between them while it is being
/// changed. The first one signs, both are accepted. `Debug` never shows it.
#[derive(Clone)]
pub struct CopySecret {
    keys: Vec<hmac::Key>,
    /// Kept to check it when the server starts: a flag can hold anything.
    shortest: usize,
}

impl fmt::Debug for CopySecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CopySecret(<redacted>)")
    }
}

impl FromStr for CopySecret {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let values: Vec<&str> = s.trim().split(',').map(str::trim).collect();
        Ok(Self {
            shortest: values.iter().map(|v| v.len()).min().unwrap_or(0),
            keys: values
                .iter()
                .map(|v| hmac::Key::new(hmac::HMAC_SHA256, v.as_bytes()))
                .collect(),
        })
    }
}

/// What a QUIC endpoint needs to recognize connections of a copy that died.
pub struct QuicKeys {
    /// Makes the marks of connection ids.
    ids: hmac::Key,
    /// Makes the token that ends a connection nobody runs any more.
    pub reset: hmac::Key,
}

impl QuicKeys {
    /// What marks the connection ids of this copy.
    pub fn mark(&self, copy: Uuid) -> u64 {
        let tag = hmac::sign(&self.ids, copy.as_bytes());
        let first = tag.as_ref().iter().take(8);
        first.fold(0, |mark, byte| (mark << 8) | u64::from(*byte))
    }
}

impl CopySecret {
    /// One or two values of at least 32 characters.
    pub fn check(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.shortest >= MIN_LEN && self.keys.len() <= 2,
            "STREAM_COPY_SECRET must be one value of at least {MIN_LEN} characters, or two with a comma between them"
        );
        Ok(())
    }

    fn sign(&self, message: &[u8]) -> Option<hmac::Tag> {
        self.keys.first().map(|key| hmac::sign(key, message))
    }

    /// The keys of the QUIC endpoint. Every copy has the same ones, also after a restart, so
    /// another copy can tell people of a copy that died that their connection is over. They are
    /// made from the first value; `None` never happens after [`Self::check`].
    pub fn quic_keys(&self) -> Option<QuicKeys> {
        let key = |label: &[u8]| {
            let made = self.sign(label)?;
            Some(hmac::Key::new(hmac::HMAC_SHA256, made.as_ref()))
        };
        Some(QuicKeys {
            ids: key(b"silicon-stream quic connection ids")?,
            reset: key(b"silicon-stream quic stateless reset")?,
        })
    }

    /// Compares in constant time.
    fn accepts(&self, message: &[u8], tag: &[u8]) -> bool {
        self.keys
            .iter()
            .any(|key| hmac::verify(key, message, tag).is_ok())
    }

    /// The header for a request `from` this copy `to` another one.
    pub fn header(&self, from: Uuid, to: Uuid, method: &str, path: &str) -> String {
        let at = unix_now();
        let tag = self.sign(http_message(from, to, at, method, path).as_bytes());
        format!(
            "{from} {to} {at} {}",
            hex(tag.as_ref().map_or(&[], AsRef::as_ref))
        )
    }

    /// Whether `header` proves that a copy sent this request to copy `me`, just now.
    pub fn accepts_header(&self, header: &str, me: Uuid, method: &str, path: &str) -> bool {
        self.header_at(header, me, method, path, unix_now())
    }

    fn header_at(&self, header: &str, me: Uuid, method: &str, path: &str, now: u64) -> bool {
        let mut parts = header.split(' ');
        let (Some(from), Some(to), Some(at), Some(tag), None) = (
            parts.next().and_then(|v| Uuid::try_parse(v).ok()),
            parts.next().and_then(|v| Uuid::try_parse(v).ok()),
            parts.next().and_then(|v| v.parse::<u64>().ok()),
            parts.next().and_then(unhex),
            parts.next(),
        ) else {
            return false;
        };
        to == me
            && at.abs_diff(now) <= GOOD_FOR_SECS
            && self.accepts(http_message(from, to, at, method, path).as_bytes(), &tag)
    }

    /// The first message on a QUIC connection to another copy. `exported` comes from the
    /// connection's own keys, so the message is worth nothing on another connection.
    pub fn quic(&self, from: Uuid, to: Uuid, exported: &[u8; 32]) -> [u8; QUIC_PROOF_LEN] {
        let mut proof = [0; QUIC_PROOF_LEN];
        proof[..16].copy_from_slice(from.as_bytes());
        proof[16..32].copy_from_slice(to.as_bytes());
        if let Some(tag) = self.sign(&quic_message(&proof[..32], exported)) {
            proof[32..].copy_from_slice(tag.as_ref());
        }
        proof
    }

    /// Whether `proof` was made by a copy, for copy `me`, on the connection with these keys.
    pub fn accepts_quic(
        &self,
        proof: &[u8; QUIC_PROOF_LEN],
        me: Uuid,
        exported: &[u8; 32],
    ) -> bool {
        proof[16..32] == *me.as_bytes()
            && self.accepts(&quic_message(&proof[..32], exported), &proof[32..])
    }
}

fn http_message(from: Uuid, to: Uuid, at: u64, method: &str, path: &str) -> String {
    format!("silicon-stream http\n{from}\n{to}\n{at}\n{method}\n{path}")
}

fn quic_message(copies: &[u8], exported: &[u8; 32]) -> Vec<u8> {
    [b"silicon-stream quic\n", copies, &exported[..]].concat()
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn hex(bytes: &[u8]) -> String {
    use fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "first-made-up-secret-for-tests-0001";
    const B: &str = "second-made-up-secret-for-tests-002";

    fn secret(s: &str) -> CopySecret {
        s.parse().unwrap()
    }

    #[test]
    fn length_and_number_are_checked_and_nothing_shows() {
        for bad in ["", "short", &format!("{A},short"), &format!("{A},{B},{A}")] {
            assert!(secret(bad).check().is_err(), "{bad}");
        }
        secret(A).check().unwrap();
        secret(&format!("{A}, {B}")).check().unwrap();
        assert!(!format!("{:?}", secret(A)).contains(A));
    }

    #[test]
    fn a_header_is_good_for_one_request_to_one_copy() {
        let (from, to) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let header = secret(A).header(from, to, "POST", "/v1/rooms/x/send?track=a");
        let good =
            |s: &CopySecret, h: &str, me, method, path| s.accepts_header(h, me, method, path);
        let path = "/v1/rooms/x/send?track=a";
        assert!(good(&secret(A), &header, to, "POST", path));
        assert!(!header.contains(A));
        assert!(
            !good(&secret(B), &header, to, "POST", path),
            "another secret"
        );
        assert!(
            !good(&secret(A), &header, from, "POST", path),
            "another copy"
        );
        assert!(
            !good(&secret(A), &header, to, "GET", path),
            "another method"
        );
        assert!(
            !good(&secret(A), &header, to, "POST", "/v1/rooms/y"),
            "another path"
        );
        assert!(!good(&secret(A), "1", to, "POST", path));
        assert!(!good(&secret(A), &format!("{header} x"), to, "POST", path));
        let at = unix_now();
        assert!(secret(A).header_at(&header, to, "POST", path, at + 30));
        assert!(
            !secret(A).header_at(&header, to, "POST", path, at + 40),
            "too old"
        );
        // While the secret is being changed, both sides understand each other.
        let both = secret(&format!("{B},{A}"));
        assert!(good(&both, &header, to, "POST", path));
        let new = both.header(from, to, "POST", path);
        assert!(good(&secret(B), &new, to, "POST", path));
        assert!(
            !good(&secret(A), &new, to, "POST", path),
            "the first one signs"
        );
    }

    #[test]
    fn a_quic_proof_is_good_for_one_connection() {
        let (from, to) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let proof = secret(A).quic(from, to, &[7; 32]);
        assert!(secret(A).accepts_quic(&proof, to, &[7; 32]));
        assert!(
            !secret(A).accepts_quic(&proof, to, &[8; 32]),
            "another connection"
        );
        assert!(
            !secret(A).accepts_quic(&proof, from, &[7; 32]),
            "another copy"
        );
        assert!(
            !secret(B).accepts_quic(&proof, to, &[7; 32]),
            "another secret"
        );
        assert!(!secret(A).accepts_quic(&[0; QUIC_PROOF_LEN], to, &[7; 32]));
    }
}
