//! What a failed command says: a stable code, what happened, what to do, and its exit code.
//!
//! Exit codes: 0 done, 1 failed (the service refused, something isn't there, the network
//! failed, the session was kicked), 2 usage (the command line can't be acted on as written: a
//! bad flag, value, rule, file or input), 3 signed out (no sign-in, or it ended or was refused),
//! 130 stopped with Ctrl-C.

use serde_json::{Value, json};

/// Exit codes.
pub mod exit {
    /// Something failed.
    pub const FAILURE: u8 = 1;
    /// The command line can't be acted on as written.
    pub const USAGE: u8 = 2;
    /// Not signed in, or the sign-in ended or was refused.
    pub const SIGNED_OUT: u8 = 3;
    /// Stopped with Ctrl-C.
    pub const INTERRUPTED: u8 = 130;
}

/// What to do when a running command couldn't renew its session's sign-in in time.
pub const RENEW_HINT: &str = "silicon-stream renews the sign-in of a running command by itself but couldn't in time (the warnings above say why). Run the command again; silicon-stream login status shows whether you are still signed in.";

/// How each kind of account signs in.
pub const SIGN_IN_HINT: &str = "Carbons: silicon-stream login. Silicons: silicon-stream login --silicon si:you --stk-stdin, or silicon-accounts login --app silicon-stream -q | silicon-stream login --slt-stdin.";

#[derive(Debug, Clone)]
pub struct CliError {
    pub code: String,
    pub message: String,
    pub hint: Option<String>,
    pub status: Option<u16>,
    pub exit: u8,
    /// A live session ended this way ([`from_close`](Self::from_close)): its sign-in was
    /// taken when it joined, so this is never explained as a refused sign-in.
    pub session_ended: bool,
}

pub type CliResult<T> = Result<T, CliError>;

impl CliError {
    /// A failure (exit 1).
    pub fn new(
        code: impl Into<String>,
        message: impl Into<String>,
        hint: impl Into<String>,
    ) -> Self {
        let hint = hint.into();
        Self {
            code: code.into(),
            message: message.into(),
            hint: (!hint.is_empty()).then_some(hint),
            status: None,
            exit: exit::FAILURE,
            session_ended: false,
        }
    }

    /// A usage error (exit 2).
    pub fn usage(message: impl Into<String>, hint: impl Into<String>) -> Self {
        Self::usage_code("usage", message, hint)
    }

    /// A usage error with its own code (exit 2).
    pub fn usage_code(
        code: impl Into<String>,
        message: impl Into<String>,
        hint: impl Into<String>,
    ) -> Self {
        Self {
            exit: exit::USAGE,
            ..Self::new(code, message, hint)
        }
    }

    /// A local file couldn't be read or written (exit 2: the path given is the problem).
    pub fn file(message: impl Into<String>) -> Self {
        Self::usage_code(
            "file",
            message,
            "Check the path, its permissions and the free space.",
        )
    }

    /// Not signed in, or the sign-in ended (exit 3).
    pub fn signed_out(message: impl Into<String>, hint: impl Into<String>) -> Self {
        Self {
            exit: exit::SIGNED_OUT,
            ..Self::new("signed_out", message, hint)
        }
    }

    /// Stopped with Ctrl-C (exit 130).
    pub fn interrupted(message: impl Into<String>) -> Self {
        Self {
            exit: exit::INTERRUPTED,
            ..Self::new("interrupted", message, "")
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new("internal", message, "Retry the command.")
    }

    /// True when Silicon Stream refused a sign-in it was given (a 401, or a `hello` refused
    /// at join), which `main` explains and answers with `login --force`. Not when there is no
    /// sign-in (`signed_out`), and not when a live session ended ([`from_close`]), e.g. kicked
    /// `token_expired` because renewing its sign-in failed: that sign-in was taken, so signing
    /// in again is not the fix.
    ///
    /// [`from_close`]: Self::from_close
    pub fn is_refused_sign_in(&self) -> bool {
        self.exit == exit::SIGNED_OUT && self.code != "signed_out" && !self.session_ended
    }

    /// `{"error": {"code", "message", "hint", "status", "exit_code"}}`.
    pub fn to_json(&self) -> Value {
        let mut error =
            json!({ "code": self.code, "message": self.message, "exit_code": self.exit });
        if let Some(hint) = &self.hint {
            error["hint"] = json!(hint);
        }
        if let Some(status) = self.status {
            error["status"] = json!(status);
        }
        json!({ "error": error })
    }
}

impl std::fmt::Display for CliError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// Codes of [`silicon_stream::Error::Invalid`] that mean the input given on the command line
/// is the problem (exit 2) rather than the setup.
const INPUT_CODES: &[&str] = &[
    "invalid_track_name",
    "invalid_content_type",
    "invalid_room_name",
    "invalid_rule",
    "invalid_account",
    "too_many_accounts",
    "frame_too_large",
    "invalid_url",
    "invalid_cert",
];

/// What to do about a Stream error code that came without a hint of its own.
fn code_hint(code: &str) -> Option<&'static str> {
    Some(match code {
        "send_not_allowed" => {
            "The room's send rule doesn't include you; its owner can change it with silicon-stream rooms set ROOM --send RULE."
        }
        "forbidden" => {
            "Ask the room's owner (silicon-stream rooms show ROOM names them) to make the change."
        }
        "too_many_rooms" => {
            "Delete rooms you no longer need (silicon-stream rooms ls, then rooms rm ROOM)."
        }
        "too_many_tracks" => {
            "Close tracks this session no longer needs, or send on one of the open ones."
        }
        "mode_mismatch" => {
            "That track is already open with the other mode: pass the matching --mode, or use another --track."
        }
        "payload_too_large" | "frame_too_large" => {
            "Cut the input into smaller frames with --chunk BYTES or --lines."
        }
        "unknown_account" => {
            "Check the ids: c:handle for Carbons, si:handle for Silicons (or their uuids)."
        }
        "accounts_unavailable" => {
            "Silicon Stream can't reach Silicon Accounts right now; try again in a moment."
        }
        _ => return None,
    })
}

impl From<silicon_stream::Error> for CliError {
    fn from(e: silicon_stream::Error) -> Self {
        let exit = if e.is_signed_out() {
            exit::SIGNED_OUT
        } else if matches!(&e, silicon_stream::Error::Invalid { code, .. } if INPUT_CODES.contains(code))
        {
            exit::USAGE
        } else {
            exit::FAILURE
        };
        let hint = if e.is_signed_out() && e.hint().is_none_or(|h| h.starts_with("Get a fresh")) {
            // The package's own hint is for programs; the CLI refreshes by itself.
            Some(SIGN_IN_HINT.to_owned())
        } else {
            e.hint().or_else(|| code_hint(e.code())).map(str::to_owned)
        };
        Self {
            code: e.code().to_owned(),
            message: e.message(),
            hint,
            status: e.status(),
            exit,
            session_ended: false,
        }
    }
}

impl CliError {
    /// Why a live session ended, as an error (for a session that was meant to go on).
    pub fn from_close(reason: silicon_stream::CloseReason) -> Self {
        Self {
            session_ended: true,
            ..Self::close_error(reason)
        }
    }

    fn close_error(reason: silicon_stream::CloseReason) -> Self {
        use silicon_stream::{CloseReason, KickReason};
        match reason {
            CloseReason::Kicked { reason, message } => {
                let mut e = Self::from(silicon_stream::Error::Kicked {
                    reason,
                    message: message.clone(),
                });
                e.code = reason.as_str().to_owned();
                e.message = if message.is_empty() {
                    format!("Silicon Stream closed the session ({reason}).")
                } else {
                    format!("Silicon Stream closed the session ({reason}): {message}")
                };
                if reason == KickReason::TokenExpired {
                    // The sign-in was fine; renewing it failed for long enough (warnings say why).
                    e.hint = Some(RENEW_HINT.to_owned());
                }
                e
            }
            CloseReason::Lost { message }
                if message.contains(silicon_stream::proto::codes::SERVER_SHUTDOWN) =>
            {
                Self::new(
                    silicon_stream::proto::codes::SERVER_SHUTDOWN,
                    "Silicon Stream is shutting down or restarting; the session ended.",
                    "Run the command again in a moment.",
                )
            }
            CloseReason::Lost { message } => Self::new(
                "connection_lost",
                format!("The connection to Silicon Stream was lost: {message}"),
                "Check the network (QUIC uses UDP) and run the command again.",
            ),
            _ => Self::new(
                "closed",
                "Silicon Stream ended the session.",
                "Run the command again.",
            ),
        }
    }
}

impl From<silicon_accounts_client::Error> for CliError {
    fn from(e: silicon_accounts_client::Error) -> Self {
        let code = if e.is_transport() {
            "network".to_owned()
        } else if let Some(o) = e.as_oauth() {
            o.error.clone()
        } else {
            e.code().to_owned()
        };
        let mut message = e.message();
        if e.is_transport() {
            message = format!("Can't reach Silicon Accounts: {message}");
        }
        let exit =
            if e.is_code("invalid_input") || e.is_code("invalid_stk") || e.is_code("invalid_id") {
                exit::USAGE
            } else {
                exit::FAILURE
            };
        Self {
            code,
            message,
            hint: e.hint(),
            status: e.status(),
            exit,
            session_ended: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use silicon_stream::{ApiError, KickReason};

    #[test]
    fn exit_codes_follow_the_kind_of_failure() {
        assert_eq!(CliError::usage("x", "y").exit, 2);
        assert_eq!(CliError::file("nope").exit, 2);
        assert_eq!(CliError::signed_out("x", "y").exit, 3);
        assert_eq!(CliError::interrupted("x").exit, 130);
        assert_eq!(CliError::new("x", "y", "").exit, 1);
        assert_eq!(CliError::new("x", "y", "").hint, None);
    }

    #[test]
    fn stream_errors_map_to_exit_codes() {
        let unauthorized = silicon_stream::Error::Api {
            status: Some(401),
            error: ApiError::new("unauthorized", "Expired."),
        };
        let e = CliError::from(unauthorized);
        assert_eq!(e.exit, 3);
        assert_eq!(e.hint.as_deref(), Some(SIGN_IN_HINT));
        assert_eq!(e.status, Some(401));
        assert!(e.is_refused_sign_in());
        assert!(
            !CliError::signed_out("x", "y").is_refused_sign_in(),
            "no sign-in at all is not a refused one"
        );

        let kicked = silicon_stream::Error::Kicked {
            reason: KickReason::TokenExpired,
            message: String::new(),
        };
        let e = CliError::from(kicked);
        assert_eq!(e.exit, 3);
        assert!(
            !e.session_ended && e.is_refused_sign_in(),
            "a hello refused at join is a refused sign-in"
        );

        let refused = silicon_stream::Error::Api {
            status: Some(422),
            error: ApiError::new("unknown_account", "No si:nobody.").with_hint("Check the ids."),
        };
        let e = CliError::from(refused);
        assert_eq!((e.exit, e.code.as_str()), (1, "unknown_account"));
        assert_eq!(e.hint.as_deref(), Some("Check the ids."));
        let j = e.to_json();
        assert_eq!(j["error"]["status"], 422);
        assert_eq!(j["error"]["exit_code"], 1);

        // A live session whose token expired was not refused a sign-in: it says so, and
        // what to do, and main doesn't explain it as a refusal.
        let e = CliError::from_close(silicon_stream::CloseReason::Kicked {
            reason: KickReason::TokenExpired,
            message: "The access token expired.".into(),
        });
        assert_eq!((e.exit, e.code.as_str()), (3, "token_expired"));
        assert!(e.session_ended);
        assert!(
            !e.is_refused_sign_in(),
            "a streaming send or listen kicked token_expired is not told to sign in again"
        );
        assert_eq!(e.hint.as_deref(), Some(RENEW_HINT));
        let e = CliError::from_close(silicon_stream::CloseReason::Kicked {
            reason: KickReason::AccessRemoved,
            message: String::new(),
        });
        assert_eq!((e.exit, e.session_ended), (1, true));

        let input: silicon_stream::Error = silicon_stream::proto::validate_track_name("a b")
            .unwrap_err()
            .into();
        assert_eq!(CliError::from(input).exit, 2);
    }
}
