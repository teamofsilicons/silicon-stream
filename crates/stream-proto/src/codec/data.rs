//! Data encodings (same in both directions):
//!
//! | where | layout |
//! |---|---|
//! | QUIC datagram (lossy) | `[track u32][seq u32][payload]` |
//! | QUIC uni stream, lossy frame | `[0x01][track u32][seq u32][payload … FIN]` |
//! | QUIC uni stream, reliable track | `[0x02][track u32]` then repeated `[len u32][payload]` |
//! | WebSocket binary message | `[kind u8][track u32][seq u32][payload]` (seq 0 if reliable) |

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::{read_full, read_full_or_eof};
use crate::consts::{
    DATAGRAM_HEADER_LEN, KIND_LOSSY, KIND_RELIABLE, LOSSY_STREAM_HEADER_LEN, RECORD_HEADER_LEN,
    RELIABLE_STREAM_HEADER_LEN, WS_HEADER_LEN,
};
use crate::error::ProtoError;
use crate::types::Mode;

/// One decoded frame. `seq` is the sender's per-track lossy sequence number (wrapping `u32`,
/// forwarded unchanged); it is 0 for reliable frames.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Lossy or reliable.
    pub mode: Mode,
    /// Track id.
    pub track: u32,
    /// Lossy sequence number (0 for reliable).
    pub seq: u32,
    /// The opaque payload (a zero-copy slice of the input).
    pub payload: Bytes,
}

fn truncated(what: &'static str, needed: usize) -> ProtoError {
    ProtoError::Truncated { what, needed }
}

/// Encodes a lossy datagram: `[track u32][seq u32][payload]`.
pub fn encode_datagram(track: u32, seq: u32, payload: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(DATAGRAM_HEADER_LEN + payload.len());
    buf.put_u32(track);
    buf.put_u32(seq);
    buf.put_slice(payload);
    buf.freeze()
}

/// Decodes a datagram (always [`Mode::Lossy`]). The payload may be empty. Size policy
/// (`max_frame_bytes`) is the caller's check: the track is known only after decoding.
pub fn decode_datagram(data: Bytes) -> Result<Frame, ProtoError> {
    let mut header = data
        .get(..DATAGRAM_HEADER_LEN)
        .ok_or_else(|| truncated("datagram", DATAGRAM_HEADER_LEN))?;
    let track = header.get_u32();
    let seq = header.get_u32();
    Ok(Frame {
        mode: Mode::Lossy,
        track,
        seq,
        payload: data.slice(DATAGRAM_HEADER_LEN..),
    })
}

/// The header that starts every unidirectional stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UniHeader {
    /// `[0x01][track u32][seq u32]`: one lossy frame; the payload runs to FIN.
    Lossy {
        /// Track id.
        track: u32,
        /// Sequence number.
        seq: u32,
    },
    /// `[0x02][track u32]`: a reliable track; `[len u32][payload]` records follow.
    Reliable {
        /// Track id.
        track: u32,
    },
}

impl UniHeader {
    /// The track id.
    pub fn track(&self) -> u32 {
        match *self {
            Self::Lossy { track, .. } | Self::Reliable { track } => track,
        }
    }

    /// The mode the header announces.
    pub fn mode(&self) -> Mode {
        match self {
            Self::Lossy { .. } => Mode::Lossy,
            Self::Reliable { .. } => Mode::Reliable,
        }
    }

    /// Encoded length: 9 (lossy) or 5 (reliable).
    pub fn encoded_len(&self) -> usize {
        match self {
            Self::Lossy { .. } => LOSSY_STREAM_HEADER_LEN,
            Self::Reliable { .. } => RELIABLE_STREAM_HEADER_LEN,
        }
    }

    /// Encodes the header.
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(self.encoded_len());
        match *self {
            Self::Lossy { track, seq } => {
                buf.put_u8(KIND_LOSSY);
                buf.put_u32(track);
                buf.put_u32(seq);
            }
            Self::Reliable { track } => {
                buf.put_u8(KIND_RELIABLE);
                buf.put_u32(track);
            }
        }
        buf.freeze()
    }

    /// Decodes a header from the front of `buf`; returns it and the bytes it used.
    pub fn decode(buf: &[u8]) -> Result<(Self, usize), ProtoError> {
        let kind = *buf
            .first()
            .ok_or_else(|| truncated("uni stream header", 1))?;
        let len = match kind {
            KIND_LOSSY => LOSSY_STREAM_HEADER_LEN,
            KIND_RELIABLE => RELIABLE_STREAM_HEADER_LEN,
            kind => {
                return Err(ProtoError::UnknownKind {
                    what: "uni stream",
                    kind,
                });
            }
        };
        let mut rest = buf
            .get(1..len)
            .ok_or_else(|| truncated("uni stream header", len))?;
        let track = rest.get_u32();
        let header = if kind == KIND_LOSSY {
            Self::Lossy {
                track,
                seq: rest.get_u32(),
            }
        } else {
            Self::Reliable { track }
        };
        Ok((header, len))
    }
}

/// Reads the header at the start of a unidirectional stream.
pub async fn read_uni_header<R>(r: &mut R) -> Result<UniHeader, ProtoError>
where
    R: AsyncRead + Unpin + ?Sized,
{
    let mut buf = [0u8; LOSSY_STREAM_HEADER_LEN];
    read_full(r, &mut buf[..1], "uni stream header").await?;
    let len = match buf[0] {
        KIND_LOSSY => LOSSY_STREAM_HEADER_LEN,
        KIND_RELIABLE => RELIABLE_STREAM_HEADER_LEN,
        kind => {
            return Err(ProtoError::UnknownKind {
                what: "uni stream",
                kind,
            });
        }
    };
    read_full(r, &mut buf[1..len], "uni stream header").await?;
    UniHeader::decode(&buf[..len]).map(|(header, _)| header)
}

/// Reads the rest of a lossy-frame stream (after its header) up to FIN, at most
/// `max_frame_bytes`. A longer stream fails with [`ProtoError::FrameTooLarge`] after reading
/// `max_frame_bytes + 1` bytes; stop the stream then.
pub async fn read_lossy_payload<R>(r: &mut R, max_frame_bytes: u32) -> Result<Bytes, ProtoError>
where
    R: AsyncRead + Unpin + ?Sized,
{
    let max = max_frame_bytes as usize;
    let mut buf = Vec::new();
    (&mut *r)
        .take(u64::from(max_frame_bytes) + 1)
        .read_to_end(&mut buf)
        .await?;
    if buf.len() > max {
        return Err(ProtoError::FrameTooLarge {
            len: buf.len(),
            max,
        });
    }
    Ok(Bytes::from(buf))
}

/// Writes a whole lossy-frame stream: header, payload, then FIN (`shutdown`, which is
/// `finish()` on a quinn `SendStream`).
pub async fn write_lossy_stream<W>(
    w: &mut W,
    track: u32,
    seq: u32,
    payload: &[u8],
) -> Result<(), ProtoError>
where
    W: AsyncWrite + Unpin + ?Sized,
{
    w.write_all(&UniHeader::Lossy { track, seq }.encode())
        .await?;
    w.write_all(payload).await?;
    w.shutdown().await?;
    Ok(())
}

/// The `[len u32]` prefix of a reliable record, for writers that send header and payload
/// as separate chunks (e.g. quinn `write_all_chunks`, zero-copy).
pub fn encode_record_header(payload_len: usize) -> Result<[u8; RECORD_HEADER_LEN], ProtoError> {
    let len = u32::try_from(payload_len).map_err(|_| ProtoError::FrameTooLarge {
        len: payload_len,
        max: u32::MAX as usize,
    })?;
    Ok(len.to_be_bytes())
}

/// Encodes one reliable record: `[len u32][payload]`.
pub fn encode_record(payload: &[u8]) -> Result<Bytes, ProtoError> {
    let header = encode_record_header(payload.len())?;
    let mut buf = BytesMut::with_capacity(RECORD_HEADER_LEN + payload.len());
    buf.put_slice(&header);
    buf.put_slice(payload);
    Ok(buf.freeze())
}

/// Decodes one reliable record from the front of `buf`, consuming it (zero-copy).
/// `Ok(None)` when `buf` does not hold a whole record yet (nothing is consumed). A length
/// above `max_frame_bytes` is an error as soon as the prefix is in; the stream cannot be
/// resynchronized after it.
pub fn decode_record(
    buf: &mut BytesMut,
    max_frame_bytes: u32,
) -> Result<Option<Bytes>, ProtoError> {
    let Some(mut prefix) = buf.get(..RECORD_HEADER_LEN) else {
        return Ok(None);
    };
    let len = prefix.get_u32();
    if len > max_frame_bytes {
        return Err(ProtoError::FrameTooLarge {
            len: len as usize,
            max: max_frame_bytes as usize,
        });
    }
    let len = len as usize;
    if buf.len() < RECORD_HEADER_LEN + len {
        return Ok(None);
    }
    buf.advance(RECORD_HEADER_LEN);
    Ok(Some(buf.split_to(len).freeze()))
}

/// Reads one reliable record. `Ok(None)` when the stream ended cleanly between records;
/// [`ProtoError::Truncated`] when it ended inside one; [`ProtoError::FrameTooLarge`] when
/// the length is above `max_frame_bytes` (stop the stream then).
pub async fn read_record<R>(r: &mut R, max_frame_bytes: u32) -> Result<Option<Bytes>, ProtoError>
where
    R: AsyncRead + Unpin + ?Sized,
{
    let mut prefix = [0u8; RECORD_HEADER_LEN];
    if !read_full_or_eof(r, &mut prefix, "reliable record").await? {
        return Ok(None);
    }
    let len = u32::from_be_bytes(prefix);
    if len > max_frame_bytes {
        return Err(ProtoError::FrameTooLarge {
            len: len as usize,
            max: max_frame_bytes as usize,
        });
    }
    let len = len as usize;
    // Not zeroed: the memory of a record a peer announces and never sends stays untouched.
    let mut payload = Vec::with_capacity(len);
    (&mut *r).take(len as u64).read_to_end(&mut payload).await?;
    if payload.len() < len {
        return Err(ProtoError::Truncated {
            what: "reliable record",
            needed: len,
        });
    }
    Ok(Some(Bytes::from(payload)))
}

/// Writes one reliable record (`[len u32][payload]`). Does not flush (quinn needs none;
/// flush a buffered writer yourself).
pub async fn write_record<W>(w: &mut W, payload: &[u8]) -> Result<(), ProtoError>
where
    W: AsyncWrite + Unpin + ?Sized,
{
    w.write_all(&encode_record_header(payload.len())?).await?;
    w.write_all(payload).await?;
    Ok(())
}

/// Encodes a WebSocket binary message: `[kind u8][track u32][seq u32][payload]`. For
/// [`Mode::Reliable`] the seq written is always 0.
pub fn encode_ws_frame(mode: Mode, track: u32, seq: u32, payload: &[u8]) -> Bytes {
    let seq = match mode {
        Mode::Lossy => seq,
        Mode::Reliable => 0,
    };
    let mut buf = BytesMut::with_capacity(WS_HEADER_LEN + payload.len());
    buf.put_u8(mode.kind_byte());
    buf.put_u32(track);
    buf.put_u32(seq);
    buf.put_slice(payload);
    buf.freeze()
}

/// Decodes a WebSocket binary message. For reliable frames the seq is reported as 0
/// whatever was sent. Size policy is the caller's check, as for datagrams.
pub fn decode_ws_frame(data: Bytes) -> Result<Frame, ProtoError> {
    let mut header = data
        .get(..WS_HEADER_LEN)
        .ok_or_else(|| truncated("websocket frame", WS_HEADER_LEN))?;
    let kind = header.get_u8();
    let mode = Mode::from_kind_byte(kind).ok_or(ProtoError::UnknownKind {
        what: "websocket frame",
        kind,
    })?;
    let track = header.get_u32();
    let seq = match mode {
        Mode::Lossy => header.get_u32(),
        Mode::Reliable => 0,
    };
    Ok(Frame {
        mode,
        track,
        seq,
        payload: data.slice(WS_HEADER_LEN..),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datagram_layout_and_round_trip() {
        let d = encode_datagram(7, 0x0102_0304, b"hi");
        assert_eq!(&d[..], b"\x00\x00\x00\x07\x01\x02\x03\x04hi");
        let f = decode_datagram(d.clone()).unwrap();
        assert_eq!(
            f,
            Frame {
                mode: Mode::Lossy,
                track: 7,
                seq: 0x0102_0304,
                payload: Bytes::from_static(b"hi")
            }
        );
        // zero-copy: the payload points into the datagram
        assert_eq!(f.payload.as_ptr(), d[8..].as_ptr());
        let empty = decode_datagram(encode_datagram(u32::MAX, u32::MAX, b"")).unwrap();
        assert_eq!((empty.track, empty.seq), (u32::MAX, u32::MAX));
        assert!(empty.payload.is_empty());
    }

    #[test]
    fn datagram_truncated() {
        for len in 0..DATAGRAM_HEADER_LEN {
            let err = decode_datagram(Bytes::from(vec![0u8; len])).unwrap_err();
            assert_eq!(err.code(), "truncated", "len {len}");
        }
    }

    #[test]
    fn uni_header_layout_and_round_trip() {
        let lossy = UniHeader::Lossy { track: 5, seq: 9 };
        assert_eq!(&lossy.encode()[..], b"\x01\x00\x00\x00\x05\x00\x00\x00\x09");
        let reliable = UniHeader::Reliable { track: 0x0a0b_0c0d };
        assert_eq!(&reliable.encode()[..], b"\x02\x0a\x0b\x0c\x0d");
        for h in [lossy, reliable] {
            let mut bytes = h.encode().to_vec();
            bytes.extend_from_slice(b"trailing");
            assert_eq!(UniHeader::decode(&bytes).unwrap(), (h, h.encoded_len()));
        }
        assert_eq!(lossy.mode(), Mode::Lossy);
        assert_eq!(reliable.mode(), Mode::Reliable);
        assert_eq!(reliable.track(), 0x0a0b_0c0d);
    }

    #[test]
    fn uni_header_errors() {
        assert_eq!(UniHeader::decode(b"").unwrap_err().code(), "truncated");
        assert_eq!(
            UniHeader::decode(b"\x01\x00\x00").unwrap_err().code(),
            "truncated"
        );
        assert_eq!(
            UniHeader::decode(b"\x02\x00\x00\x00").unwrap_err().code(),
            "truncated"
        );
        let err = UniHeader::decode(b"\x03\x00\x00\x00\x00").unwrap_err();
        assert_eq!(err.code(), "unknown_kind");
        assert!(err.to_string().contains("0x03"), "{err}");
        assert_eq!(
            UniHeader::decode(b"\x00").unwrap_err().code(),
            "unknown_kind"
        );
    }

    #[tokio::test]
    async fn uni_header_async() {
        let mut lossy: &[u8] = b"\x01\x00\x00\x00\x05\x00\x00\x00\x09payload";
        assert_eq!(
            read_uni_header(&mut lossy).await.unwrap(),
            UniHeader::Lossy { track: 5, seq: 9 }
        );
        assert_eq!(lossy, b"payload");
        let mut reliable: &[u8] = b"\x02\x00\x00\x00\x05\x00\x00\x00\x01x";
        assert_eq!(
            read_uni_header(&mut reliable).await.unwrap(),
            UniHeader::Reliable { track: 5 }
        );
        assert_eq!(reliable, b"\x00\x00\x00\x01x");
        let mut empty: &[u8] = b"";
        assert_eq!(
            read_uni_header(&mut empty).await.unwrap_err().code(),
            "truncated"
        );
        let mut short: &[u8] = b"\x01\x00";
        assert_eq!(
            read_uni_header(&mut short).await.unwrap_err().code(),
            "truncated"
        );
        let mut bad: &[u8] = b"\x09rest";
        assert_eq!(
            read_uni_header(&mut bad).await.unwrap_err().code(),
            "unknown_kind"
        );
    }

    #[tokio::test]
    async fn lossy_stream_round_trip_and_cap() {
        let (mut a, mut b) = tokio::io::duplex(16);
        let payload = vec![0xabu8; 100];
        let sent = payload.clone();
        let writer =
            tokio::spawn(async move { write_lossy_stream(&mut a, 3, 77, &sent).await.unwrap() });
        let header = read_uni_header(&mut b).await.unwrap();
        assert_eq!(header, UniHeader::Lossy { track: 3, seq: 77 });
        let got = read_lossy_payload(&mut b, 100).await.unwrap();
        writer.await.unwrap();
        assert_eq!(&got[..], &payload[..]);

        let mut over: &[u8] = &[1u8; 101];
        let err = read_lossy_payload(&mut over, 100).await.unwrap_err();
        assert!(
            matches!(err, ProtoError::FrameTooLarge { len: 101, max: 100 }),
            "{err}"
        );
        let mut empty: &[u8] = b"";
        assert!(
            read_lossy_payload(&mut empty, 100)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn record_layout_and_streaming_decode() {
        assert_eq!(&encode_record(b"abc").unwrap()[..], b"\x00\x00\x00\x03abc");
        assert_eq!(encode_record_header(0).unwrap(), [0, 0, 0, 0]);
        let mut stream = BytesMut::new();
        stream.extend_from_slice(&encode_record(b"one").unwrap());
        stream.extend_from_slice(&encode_record(b"").unwrap());
        stream.extend_from_slice(&encode_record(b"three").unwrap());
        let all = stream.split().freeze();
        let mut buf = BytesMut::new();
        let mut got = Vec::new();
        for chunk in all.chunks(2) {
            buf.extend_from_slice(chunk);
            while let Some(r) = decode_record(&mut buf, 16).unwrap() {
                got.push(r);
            }
        }
        assert_eq!(
            got,
            vec![
                Bytes::from_static(b"one"),
                Bytes::new(),
                Bytes::from_static(b"three")
            ]
        );
        assert!(buf.is_empty());
    }

    #[test]
    fn record_decode_cap() {
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x11"[..]);
        let err = decode_record(&mut buf, 16).unwrap_err();
        assert!(matches!(
            err,
            ProtoError::FrameTooLarge { len: 17, max: 16 }
        ));
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x10"[..]);
        assert!(decode_record(&mut buf, 16).unwrap().is_none());
        assert_eq!(buf.len(), 4, "nothing consumed while incomplete");
    }

    #[tokio::test]
    async fn reliable_stream_round_trip() {
        let (mut a, mut b) = tokio::io::duplex(8);
        let records: Vec<Vec<u8>> = vec![b"hello".to_vec(), vec![], vec![7u8; 300]];
        let sent = records.clone();
        let writer = tokio::spawn(async move {
            a.write_all(&UniHeader::Reliable { track: 11 }.encode())
                .await
                .unwrap();
            for r in &sent {
                write_record(&mut a, r).await.unwrap();
            }
            a.shutdown().await.unwrap();
        });
        assert_eq!(
            read_uni_header(&mut b).await.unwrap(),
            UniHeader::Reliable { track: 11 }
        );
        let mut got = Vec::new();
        while let Some(r) = read_record(&mut b, 1024).await.unwrap() {
            got.push(r.to_vec());
        }
        writer.await.unwrap();
        assert_eq!(got, records);
    }

    #[tokio::test]
    async fn read_record_errors() {
        let mut over: &[u8] = b"\x00\x00\x04\x01";
        let err = read_record(&mut over, 1024).await.unwrap_err();
        assert!(matches!(
            err,
            ProtoError::FrameTooLarge {
                len: 1025,
                max: 1024
            }
        ));
        let mut cut_prefix: &[u8] = b"\x00\x00";
        assert_eq!(
            read_record(&mut cut_prefix, 1024).await.unwrap_err().code(),
            "truncated"
        );
        let mut cut_body: &[u8] = b"\x00\x00\x00\x05abc";
        assert_eq!(
            read_record(&mut cut_body, 1024).await.unwrap_err().code(),
            "truncated"
        );
        let mut exact: &[u8] = b"\x00\x00\x00\x02ab";
        assert_eq!(
            read_record(&mut exact, 2).await.unwrap(),
            Some(Bytes::from_static(b"ab"))
        );
        assert_eq!(read_record(&mut exact, 2).await.unwrap(), None);
    }

    #[test]
    fn ws_layout_and_round_trip() {
        let lossy = encode_ws_frame(Mode::Lossy, 2, 3, b"xy");
        assert_eq!(&lossy[..], b"\x01\x00\x00\x00\x02\x00\x00\x00\x03xy");
        let reliable = encode_ws_frame(Mode::Reliable, 2, 99, b"z");
        assert_eq!(&reliable[..], b"\x02\x00\x00\x00\x02\x00\x00\x00\x00z");
        let f = decode_ws_frame(lossy.clone()).unwrap();
        assert_eq!(
            f,
            Frame {
                mode: Mode::Lossy,
                track: 2,
                seq: 3,
                payload: Bytes::from_static(b"xy")
            }
        );
        assert_eq!(f.payload.as_ptr(), lossy[9..].as_ptr());
        let f =
            decode_ws_frame(Bytes::from_static(b"\x02\x00\x00\x00\x02\x00\x00\x00\x07z")).unwrap();
        assert_eq!(
            (f.mode, f.seq),
            (Mode::Reliable, 0),
            "reliable seq reads as 0"
        );
        let empty = decode_ws_frame(encode_ws_frame(Mode::Reliable, 1, 0, b"")).unwrap();
        assert!(empty.payload.is_empty());
    }

    #[test]
    fn ws_errors() {
        for len in 0..WS_HEADER_LEN {
            let mut v = vec![0u8; len];
            if let Some(first) = v.first_mut() {
                *first = 1;
            }
            assert_eq!(
                decode_ws_frame(Bytes::from(v)).unwrap_err().code(),
                "truncated"
            );
        }
        let err = decode_ws_frame(Bytes::from_static(b"\x03\x00\x00\x00\x01\x00\x00\x00\x00"))
            .unwrap_err();
        assert_eq!(err.code(), "unknown_kind");
    }
}
