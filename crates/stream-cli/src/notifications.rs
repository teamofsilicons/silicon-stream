//! Explicit invitations, opt-in, and one dedicated Ting receiver per agent process.
use crate::{
    ctx::Ctx,
    error::{CliError, CliResult},
    output, rooms,
};
use serde_json::json;
use silicon_stream::{InviteRequest, RoomLive, Uuid, notifications::InvitationReceiver};

fn ting_error(error: ting_client::Error) -> CliError {
    CliError::new(error.code, error.message, error.hint)
}

pub async fn status(ctx: &Ctx) -> CliResult<()> {
    let info = ctx.builder()?.build()?.notifications().await?;
    ctx.emit(&info, || {
        if info.enabled {
            format!(
                "Stream invitations use {}.",
                info.ting_api_url.as_deref().unwrap_or("Ting")
            )
        } else {
            "This Stream server has not enabled Ting notifications.".into()
        }
    });
    Ok(())
}

pub async fn enable(ctx: &Ctx) -> CliResult<()> {
    let receipt = ctx.client().await?.enable_notifications().await?;
    ctx.emit(&receipt, || "Stream notifications enabled. Manage silence/block rules in Ting; use silicon-stream notifications listen for a dedicated agent receiver.".into());
    Ok(())
}

pub async fn invite(ctx: &Ctx, room: &str, request: InviteRequest) -> CliResult<()> {
    let client = ctx.client().await?;
    let room = rooms::resolve(&client, room).await?;
    // Report the stable ID before any mutation, including in quiet mode and on network failure.
    output::err_line(
        json!({"request_id": request.request_id, "room_id":room, "retry":"Reuse this request_id and the same invitation arguments after an uncertain answer."}),
    );
    let receipt = client.invite(room, &request).await?;
    ctx.emit(&receipt, || {
        format!(
            "Ting receipt: {}\nRequest: {}. Check room members to confirm a join.",
            receipt.notification, receipt.request_id
        )
    });
    Ok(())
}

pub async fn listen(ctx: &Ctx) -> CliResult<()> {
    // This executable includes two providers: aws-lc-rs (Accounts, Stream) and ring (Ting).
    // Ting's WebSocket needs an explicit choice; the stateless Stream library sets no global.
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    let client = ctx.client().await?;
    let me = client.me().await?;
    let info = client.notifications().await?;
    if !info.enabled {
        return Err(CliError::new(
            "notifications_unavailable",
            "This Stream server has not enabled Ting.",
            "Ask its operator to configure SILICON_TING_BACKEND_URL.",
        ));
    }
    // Use the profile's saved origin: a valid Ting login may use the web/API alias.
    // Never copy credentials from the user's other homes or send them to a notification's URL.
    let profile = ting_client::Profile::current().map_err(ting_error)?;
    let session: ting_client::Session = profile.read("session.json").map_err(ting_error)?.ok_or_else(||
        CliError::new("ting_login_required", "Sign in to Ting as the same account first.", "Use ting login --token-stdin with the same SILICON_HOME, then silicon-stream notifications enable."))?;
    let mut receiver =
        InvitationReceiver::connect(&session.api_url, &session.token, me.uuid, &info.app_id)
            .await
            .map_err(ting_error)?;
    let id = receiver.session_id().to_owned();
    output::out_line(
        json!({"type":"receiver_ready","account":me.id,"ting_session_id":id,"app_id":info.app_id}),
    );
    let stop = crate::ctx::stop_signal();
    tokio::pin!(stop);
    loop {
        let notification = tokio::select! {
            () = &mut stop => return Ok(()),
            event = receiver.next_invitation() => event.map_err(ting_error)?,
        };
        let room_id = notification["data"]["room_id"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok());
        let source = notification["data"]["from_session"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok());
        let (joinable, source_active) = if let Some(room_id) = room_id {
            match ctx.client().await?.get_room(room_id).await {
                Ok(room) => {
                    let source_active = source.map(|id| match room.live {
                        RoomLive::Full { ref members, .. } => members.iter().any(|m| {
                            m.session == id
                                && notification["from"].as_str()
                                    == Some(m.uuid.to_string().as_str())
                        }),
                        _ => false,
                    });
                    (Some(true), source_active)
                }
                Err(error) if error.is_not_found() => (Some(false), source.map(|_| false)),
                Err(error) if error.is_signed_out() => return Err(error.into()),
                Err(error) => {
                    // Already taken from Ting, which does not replay: pass it on, access unknown.
                    ctx.warn(format!("Couldn't check room {room_id} just now: {error}"));
                    (None, None)
                }
            }
        } else {
            (Some(false), None)
        };
        // Machine-readable, no shell interpolation or automatic execution of the inviter's message.
        use std::io::Write;
        let mut stdout = std::io::stdout().lock();
        if let Err(e) = writeln!(stdout, "{}", json!({"type":"invitation","ting_session_id":id,"joinable":joinable,"source_session_active":source_active,"notification":notification})).and_then(|_| stdout.flush()) { return output::stdout_failed(&e) }
    }
}
