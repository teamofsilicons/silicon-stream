//! One dedicated Ting receiver per running agent. Reconnect explicitly: its address changes.
use serde_json::Value;
use silicon_stream_proto::AccountUuid;
use ting_client::{
    Client, Error, Result,
    websocket::{Event, WebSocket},
};

/// Receives Stream invitations for one account. It never joins a room or executes message text.
pub struct InvitationReceiver {
    socket: WebSocket,
    invitation_type: String,
    account: String,
    pending: std::collections::VecDeque<Value>,
}

impl InvitationReceiver {
    /// Attach an existing Ting login and verify that the server attached the expected Stream account.
    /// Applications that compile multiple rustls providers must select their default before calling.
    pub async fn connect(
        origin: &str,
        token: &str,
        account: impl Into<AccountUuid>,
        app_id: &str,
    ) -> Result<Self> {
        let account = account.into();
        let client = Client::new(origin)?;
        let mut socket = WebSocket::connect(&client).await?;
        let registered = socket.register(&[], Some(token)).await?;
        if registered["for"]
            .as_str()
            .and_then(|id| AccountUuid::parse_str(id).ok())
            != Some(account)
        {
            return Err(Error::new(
                "account_mismatch",
                "Ting and Stream must be signed in as the same account.",
                "Use the same SILICON_HOME profile and identity for both apps.",
                false,
            ));
        }
        Ok(Self {
            socket,
            invitation_type: format!("{app_id}.roomInvitation"),
            account: account.to_string(),
            pending: Default::default(),
        })
    }

    /// Ephemeral Ting address. This is different from a Stream room session UUID.
    pub fn session_id(&self) -> &str {
        self.socket.session_id()
    }

    /// Next invitation. Ping/pong is serviced by Ting's background transport.
    /// Errors end this receiver; a caller must publish any replacement session ID explicitly.
    pub async fn next_invitation(&mut self) -> Result<Value> {
        loop {
            if let Some(value) = self.pending.pop_front() {
                return Ok(value);
            }
            match self.socket.next_event().await? {
                Event::Tings { tings, .. } | Event::SilentDigest { tings, .. } => {
                    let session_id = self.socket.session_id();
                    self.pending.extend(tings.into_iter().filter(|t| {
                        t["type"] == self.invitation_type
                            && t["for"] == self.account
                            && t.get("session_id")
                                .is_none_or(|id| id.is_null() || id == session_id)
                    }));
                }
                Event::Paused { .. } => {
                    return Err(Error::new(
                        "receiver_paused",
                        "Ting paused this receiver.",
                        "Check the Ting login and subscription before reconnecting.",
                        false,
                    ));
                }
                _ => {}
            }
        }
    }
}
