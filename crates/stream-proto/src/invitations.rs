//! Invitations are control-plane notifications; streamed frames never enter Ting.
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// An owner asks an account to join a room it already has access to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InviteRequest {
    /// Stable caller-chosen operation ID. Reuse the entire request after an uncertain answer.
    pub request_id: Uuid,
    /// Canonical account ID or immutable UUID. Always required, including targeted sends.
    pub recipient: String,
    /// One live Ting receiver. Omit to notify the account; never a Stream session UUID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ting_session_id: Option<String>,
    /// An optional live Stream session owned by the inviter in this room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_session: Option<Uuid>,
    /// An invitation message, at most 1000 UTF-8 bytes. Never a streamed frame.
    #[serde(default)]
    pub message: String,
}

/// Ting acceptance is not evidence the recipient joined the room.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InviteReceipt {
    /// The original operation ID.
    pub request_id: Uuid,
    /// Ting's receipt, including its message ID/status (blocked/silent are preserved).
    pub notification: serde_json::Value,
}

/// Notification integration discovery. No credential is returned.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NotificationInfo {
    /// Whether the operator configured Ting.
    pub enabled: bool,
    /// Ting origin; credentials are never sent to an origin chosen by an invitation.
    pub ting_api_url: Option<String>,
    /// Canonical sending app ID.
    pub app_id: String,
    /// Invitation type in Ting's catalog.
    pub invitation_type: String,
}
