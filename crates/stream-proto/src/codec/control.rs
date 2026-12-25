//! Control message framing: `[len u32 BE][len bytes of UTF-8 JSON]` (QUIC control stream),
//! or the bare JSON as a WebSocket text message.
//!
//! The largest allowed `len` depends on the direction: client → server messages
//! ([`ClientMsg`]) are at most [`MAX_CONTROL_BYTES`] (64 KiB), server → client messages
//! ([`ServerMsg`]) at most [`MAX_SERVER_CONTROL_BYTES`] (4 MiB, so a `welcome` always fits).
//! Every function here takes the limit from the message type ([`ControlMessage`]).

use bytes::{Buf, Bytes, BytesMut};
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

use super::{read_full, read_full_or_eof};
use crate::consts::{CONTROL_HEADER_LEN, MAX_CONTROL_BYTES, MAX_SERVER_CONTROL_BYTES};
use crate::error::ProtoError;
use crate::msg::{ClientMsg, ServerMsg};

/// A control message type, with the largest JSON encoding allowed for it.
///
/// Encoders refuse to produce a bigger message and decoders refuse to read one (before
/// reading its body), with [`ProtoError::ControlTooLarge`].
pub trait ControlMessage {
    /// The largest JSON encoding, in bytes (the QUIC length prefix not counted).
    const MAX_BYTES: usize;
}

impl ControlMessage for ClientMsg {
    const MAX_BYTES: usize = MAX_CONTROL_BYTES;
}

impl ControlMessage for ServerMsg {
    const MAX_BYTES: usize = MAX_SERVER_CONTROL_BYTES;
}

/// Raw JSON (tests and tools): the larger, server → client limit.
impl ControlMessage for serde_json::Value {
    const MAX_BYTES: usize = MAX_SERVER_CONTROL_BYTES;
}

fn check_len<T: ControlMessage + ?Sized>(len: usize) -> Result<(), ProtoError> {
    if len > T::MAX_BYTES {
        return Err(ProtoError::ControlTooLarge {
            len,
            max: T::MAX_BYTES,
        });
    }
    Ok(())
}

/// Encodes one control message with its length prefix.
pub fn encode_control<T: Serialize + ControlMessage + ?Sized>(
    msg: &T,
) -> Result<Bytes, ProtoError> {
    let mut buf = Vec::with_capacity(128);
    buf.extend_from_slice(&[0; CONTROL_HEADER_LEN]);
    serde_json::to_writer(&mut buf, msg)?;
    let len = buf.len() - CONTROL_HEADER_LEN;
    check_len::<T>(len)?;
    // len ≤ MAX_SERVER_CONTROL_BYTES, so it fits a u32.
    buf[..CONTROL_HEADER_LEN].copy_from_slice(&(len as u32).to_be_bytes());
    Ok(Bytes::from(buf))
}

/// Decodes one length-prefixed control message from the front of `buf`, consuming it.
/// `Ok(None)` when `buf` does not hold a whole message yet (nothing is consumed). An
/// oversized length is an error as soon as the prefix is in.
pub fn decode_control<T: DeserializeOwned + ControlMessage>(
    buf: &mut BytesMut,
) -> Result<Option<T>, ProtoError> {
    let Some(prefix) = buf.get(..CONTROL_HEADER_LEN) else {
        return Ok(None);
    };
    let mut prefix = prefix;
    let len = prefix.get_u32() as usize;
    check_len::<T>(len)?;
    if buf.len() < CONTROL_HEADER_LEN + len {
        return Ok(None);
    }
    buf.advance(CONTROL_HEADER_LEN);
    let body = buf.split_to(len);
    Ok(Some(serde_json::from_slice(&body)?))
}

/// Encodes a control message as JSON text (a WebSocket text message).
pub fn encode_control_text<T: Serialize + ControlMessage + ?Sized>(
    msg: &T,
) -> Result<String, ProtoError> {
    let text = serde_json::to_string(msg)?;
    check_len::<T>(text.len())?;
    Ok(text)
}

/// Decodes a control message from JSON text (a WebSocket text message).
pub fn decode_control_text<T: DeserializeOwned + ControlMessage>(
    text: &str,
) -> Result<T, ProtoError> {
    check_len::<T>(text.len())?;
    Ok(serde_json::from_str(text)?)
}

/// Reads one length-prefixed control message. `Ok(None)` when the stream ended cleanly
/// before a message; [`ProtoError::Truncated`] when it ended inside one.
///
/// After [`ProtoError::ControlTooLarge`] or [`ProtoError::Json`] the stream position is past
/// the bad message (oversized: only past the prefix), so close the session.
pub async fn read_control<T, R>(r: &mut R) -> Result<Option<T>, ProtoError>
where
    T: DeserializeOwned + ControlMessage,
    R: AsyncRead + Unpin + ?Sized,
{
    let mut prefix = [0u8; CONTROL_HEADER_LEN];
    if !read_full_or_eof(r, &mut prefix, "control message").await? {
        return Ok(None);
    }
    let len = u32::from_be_bytes(prefix) as usize;
    check_len::<T>(len)?;
    let mut body = vec![0u8; len];
    read_full(r, &mut body, "control message").await?;
    Ok(Some(serde_json::from_slice(&body)?))
}

/// Writes one length-prefixed control message (one `write_all`) and flushes.
pub async fn write_control<T, W>(w: &mut W, msg: &T) -> Result<(), ProtoError>
where
    T: Serialize + ControlMessage + ?Sized,
    W: AsyncWrite + Unpin + ?Sized,
{
    let frame = encode_control(msg)?;
    w.write_all(&frame).await?;
    w.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::msg::{ClientMsg, ServerMsg};

    #[test]
    fn encode_layout() {
        let frame = encode_control(&ClientMsg::Leave).unwrap();
        assert_eq!(&frame[..], b"\x00\x00\x00\x0d{\"t\":\"leave\"}");
        let frame = encode_control(&ClientMsg::Ping { n: 7 }).unwrap();
        assert_eq!(&frame[..4], &(frame.len() as u32 - 4).to_be_bytes());
    }

    #[test]
    fn streaming_decode_handles_partial_and_multiple() {
        let a = encode_control(&ClientMsg::Ping { n: 1 }).unwrap();
        let b = encode_control(&ClientMsg::Leave).unwrap();
        let all: Vec<u8> = [&a[..], &b[..]].concat();
        // feed one byte at a time
        let mut buf = BytesMut::new();
        let mut got = Vec::new();
        for byte in all {
            buf.extend_from_slice(&[byte]);
            while let Some(m) = decode_control::<ClientMsg>(&mut buf).unwrap() {
                got.push(m);
            }
        }
        assert_eq!(got, vec![ClientMsg::Ping { n: 1 }, ClientMsg::Leave]);
        assert!(buf.is_empty());
    }

    #[test]
    fn decode_rejects_oversize_before_body_arrives() {
        let prefix = |len: usize| BytesMut::from(&(len as u32).to_be_bytes()[..]);
        // client -> server: 64 KiB
        let err = decode_control::<ClientMsg>(&mut prefix(MAX_CONTROL_BYTES + 1)).unwrap_err();
        assert_eq!(err.code(), "control_too_large");
        assert!(
            decode_control::<ClientMsg>(&mut prefix(MAX_CONTROL_BYTES))
                .unwrap()
                .is_none()
        );
        // server -> client: 4 MiB
        assert!(
            decode_control::<ServerMsg>(&mut prefix(MAX_CONTROL_BYTES + 1))
                .unwrap()
                .is_none()
        );
        let err =
            decode_control::<ServerMsg>(&mut prefix(MAX_SERVER_CONTROL_BYTES + 1)).unwrap_err();
        assert_eq!(err.code(), "control_too_large");
        // exactly the max is fine (as far as framing goes)
        assert!(
            decode_control::<Value>(&mut prefix(MAX_SERVER_CONTROL_BYTES))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn limits_follow_the_direction() {
        // A client message above 64 KiB is refused on both ends...
        let token = crate::msg::Token::new("t".repeat(MAX_CONTROL_BYTES));
        let reauth = ClientMsg::Reauth { token };
        assert_eq!(
            encode_control(&reauth).unwrap_err().code(),
            "control_too_large"
        );
        assert_eq!(
            encode_control_text(&reauth).unwrap_err().code(),
            "control_too_large"
        );
        // ...while a server message of the same size goes through.
        let big = ServerMsg::error("x", "m".repeat(MAX_CONTROL_BYTES * 2));
        let frame = encode_control(&big).unwrap();
        let mut buf = BytesMut::from(&frame[..]);
        assert_eq!(decode_control::<ServerMsg>(&mut buf).unwrap(), Some(big));
        let huge = ServerMsg::error("x", "m".repeat(MAX_SERVER_CONTROL_BYTES));
        assert_eq!(
            encode_control(&huge).unwrap_err().code(),
            "control_too_large"
        );
    }

    #[test]
    fn decode_rejects_bad_json_and_empty_body() {
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x03{x}"[..]);
        assert_eq!(
            decode_control::<Value>(&mut buf).unwrap_err().code(),
            "invalid_message"
        );
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x00"[..]);
        assert_eq!(
            decode_control::<Value>(&mut buf).unwrap_err().code(),
            "invalid_message"
        );
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x02\xff\xfe"[..]);
        assert!(decode_control::<Value>(&mut buf).is_err());
    }

    #[test]
    fn encode_rejects_oversize() {
        let big =
            json!({"t": "error", "code": "x", "message": "m".repeat(MAX_SERVER_CONTROL_BYTES)});
        assert_eq!(
            encode_control(&big).unwrap_err().code(),
            "control_too_large"
        );
        assert_eq!(
            encode_control_text(&big).unwrap_err().code(),
            "control_too_large"
        );
        // largest message that fits: pad so the JSON is exactly the max
        let overhead = serde_json::to_vec(&json!({"p": ""})).unwrap().len();
        let exact = json!({"p": "a".repeat(MAX_SERVER_CONTROL_BYTES - overhead)});
        let frame = encode_control(&exact).unwrap();
        assert_eq!(frame.len(), CONTROL_HEADER_LEN + MAX_SERVER_CONTROL_BYTES);
    }

    #[test]
    fn text_round_trip_and_limits() {
        let text = encode_control_text(&ServerMsg::Pong { n: 9 }).unwrap();
        assert_eq!(text, r#"{"t":"pong","n":9}"#);
        assert_eq!(
            decode_control_text::<ServerMsg>(&text).unwrap(),
            ServerMsg::Pong { n: 9 }
        );
        let huge = " ".repeat(MAX_CONTROL_BYTES + 1);
        assert_eq!(
            decode_control_text::<ClientMsg>(&huge).unwrap_err().code(),
            "control_too_large"
        );
        // not too large for a server message, just not JSON
        assert_eq!(
            decode_control_text::<ServerMsg>(&huge).unwrap_err().code(),
            "invalid_message"
        );
        let huge = " ".repeat(MAX_SERVER_CONTROL_BYTES + 1);
        assert_eq!(
            decode_control_text::<ServerMsg>(&huge).unwrap_err().code(),
            "control_too_large"
        );
        assert_eq!(
            decode_control_text::<ServerMsg>("nope").unwrap_err().code(),
            "invalid_message"
        );
    }

    #[tokio::test]
    async fn async_round_trip_over_duplex() {
        let (mut a, mut b) = tokio::io::duplex(64);
        let msgs = vec![
            ClientMsg::Ping { n: 1 },
            ClientMsg::CloseTrack { track: 2 },
            ClientMsg::Leave,
        ];
        let sent = msgs.clone();
        let writer = tokio::spawn(async move {
            for m in &sent {
                write_control(&mut a, m).await.unwrap();
            }
            a.shutdown().await.unwrap();
        });
        let mut got = Vec::new();
        while let Some(m) = read_control::<ClientMsg, _>(&mut b).await.unwrap() {
            got.push(m);
        }
        writer.await.unwrap();
        assert_eq!(got, msgs);
    }

    #[tokio::test]
    async fn async_errors() {
        // clean EOF
        let mut empty: &[u8] = &[];
        assert!(
            read_control::<Value, _>(&mut empty)
                .await
                .unwrap()
                .is_none()
        );
        // EOF inside the prefix
        let mut short: &[u8] = &[0, 0];
        assert_eq!(
            read_control::<Value, _>(&mut short)
                .await
                .unwrap_err()
                .code(),
            "truncated"
        );
        // EOF inside the body
        let mut body: &[u8] = b"\x00\x00\x00\x0a{\"t\":";
        assert_eq!(
            read_control::<Value, _>(&mut body)
                .await
                .unwrap_err()
                .code(),
            "truncated"
        );
        // oversize prefix
        let prefix = ((MAX_CONTROL_BYTES as u32) + 1).to_be_bytes();
        let mut big: &[u8] = &prefix;
        assert_eq!(
            read_control::<ClientMsg, _>(&mut big)
                .await
                .unwrap_err()
                .code(),
            "control_too_large"
        );
        let prefix = ((MAX_SERVER_CONTROL_BYTES as u32) + 1).to_be_bytes();
        let mut big: &[u8] = &prefix;
        assert_eq!(
            read_control::<Value, _>(&mut big).await.unwrap_err().code(),
            "control_too_large"
        );
        // bad JSON
        let mut bad: &[u8] = b"\x00\x00\x00\x01x";
        assert_eq!(
            read_control::<Value, _>(&mut bad).await.unwrap_err().code(),
            "invalid_message"
        );
    }
}
