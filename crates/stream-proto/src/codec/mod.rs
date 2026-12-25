//! Byte codecs: control framing and the data encodings (`docs/PROTOCOL.md` §4–§5).
//!
//! All integers are big-endian. Decoders return payloads as zero-copy slices of the input
//! [`Bytes`](bytes::Bytes). The async helpers work over any tokio `AsyncRead` / `AsyncWrite`
//! (quinn streams, TCP, `tokio::io::duplex` in tests).

mod control;
mod data;

pub use control::{
    ControlMessage, decode_control, decode_control_text, encode_control, encode_control_text,
    read_control, write_control,
};
pub use data::{
    Frame, UniHeader, decode_datagram, decode_record, decode_ws_frame, encode_datagram,
    encode_record, encode_record_header, encode_ws_frame, read_lossy_payload, read_record,
    read_uni_header, write_lossy_stream, write_record,
};

use tokio::io::{AsyncRead, AsyncReadExt};

use crate::error::ProtoError;

/// Fills `buf` completely. `Ok(false)` when the input ended before the first byte (a clean
/// end at a message boundary); [`ProtoError::Truncated`] when it ended part-way.
async fn read_full_or_eof<R>(
    r: &mut R,
    buf: &mut [u8],
    what: &'static str,
) -> Result<bool, ProtoError>
where
    R: AsyncRead + Unpin + ?Sized,
{
    let mut filled = 0;
    while filled < buf.len() {
        let n = r.read(&mut buf[filled..]).await?;
        if n == 0 {
            if filled == 0 {
                return Ok(false);
            }
            return Err(ProtoError::Truncated {
                what,
                needed: buf.len(),
            });
        }
        filled += n;
    }
    Ok(true)
}

/// Fills `buf` completely; any early end is [`ProtoError::Truncated`].
async fn read_full<R>(r: &mut R, buf: &mut [u8], what: &'static str) -> Result<(), ProtoError>
where
    R: AsyncRead + Unpin + ?Sized,
{
    if read_full_or_eof(r, buf, what).await? {
        Ok(())
    } else {
        Err(ProtoError::Truncated {
            what,
            needed: buf.len(),
        })
    }
}
