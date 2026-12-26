//! # silicon-stream-proto
//!
//! The Silicon Stream wire contract, shared by the server, the `silicon-stream` package and
//! the CLI. `docs/PROTOCOL.md` is the language-neutral reference and matches this crate.
//!
//! - [`types`]: JSON of the HTTP API and of control messages ([`Room`], [`TrackInfo`],
//!   [`Member`], [`Meta`], [`ApiErrorBody`]…).
//! - [`rule`]: access rules, generic over the account form ([`RuleSpec`] in, [`Rule`] out),
//!   and the CLI syntax ([`parse_rule`], `Display`).
//! - [`msg`]: control messages ([`ClientMsg`], [`ServerMsg`]).
//! - [`codec`]: control framing and the binary data encodings (datagrams, uni streams,
//!   reliable records, WebSocket binary), sync and async.
//! - [`validate`]: track name, content type, room name, rule size, account reference.
//! - [`consts`]: ALPN, version, ports, default limits, timeouts.
//! - [`endpoints`]: the default addresses of Silicon Stream and the services it calls.
//!
//! Everything but [`endpoints`] is re-exported at the crate root.

pub mod account;
pub mod codec;
pub mod consts;
pub mod endpoints;
pub mod error;
pub mod invitations;
pub mod msg;
pub mod rule;
pub mod types;
pub mod validate;

pub use account::{AccountKind, AccountRef, AccountSelector, AccountUuid};
pub use codec::{
    ControlMessage, Frame, UniHeader, decode_control, decode_control_text, decode_datagram,
    decode_record, decode_ws_frame, encode_control, encode_control_text, encode_datagram,
    encode_record, encode_record_header, encode_ws_frame, read_control, read_lossy_payload,
    read_record, read_uni_header, write_control, write_lossy_stream, write_record,
};
pub use consts::*;
pub use error::{ProtoError, codes};
pub use invitations::{InviteReceipt, InviteRequest, NotificationInfo};
pub use msg::{
    ClientMsg, KickReason, MemberLeftReason, ServerMsg, Token, TrackClosedReason, Welcome,
};
pub use rule::{Rule, RuleSpec, parse_rule};
pub use types::{
    ApiError, ApiErrorBody, CreateRoom, Limits, Member, Meta, Mode, OrganizationRoom, QuicInfo,
    Room, RoomList, RoomLive, SendReceipt, ServerLimits, TeamAccess, TrackInfo, UpdateRoom, Via,
};
pub use validate::{
    parse_account_ref, validate_content_type, validate_room_name, validate_rule_size,
    validate_track_name,
};
