//! [`Error`]: everything that can go wrong, each with a stable [`code`](Error::code), a human
//! [`message`](Error::message) and, when there is something useful to say, a
//! [`hint`](Error::hint).

use std::time::Duration;

use silicon_stream_proto::{ApiError, ApiErrorBody, KickReason, ProtoError, codes};

/// `Result` with [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A boxed error source (the underlying transport error).
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Code of [`Error::Invalid`] when a call needs an access token and the client has none.
pub const NO_TOKEN: &str = "no_token";

const HINT_SIGN_IN: &str = "Get a fresh Silicon Accounts access token for the app `silicon-stream` and pass it to the client.";
const HINT_NOT_FOUND: &str =
    "Check the room id. A room whose join rule does not include you is reported as not found.";
const HINT_TRANSPORT: &str = "Check the API URL and that the server is running and reachable (the QUIC endpoint is UDP). For a development server, trust its certificate with ca_cert_pem / ca_cert_path (STREAM_CA_CERT).";
const HINT_TIMEOUT: &str = "The server did not answer in time. Check that it is reachable, or raise the client's timeouts.";
const HINT_TOO_SLOW: &str =
    "Call next_event() more often, or join with receive: false if this session only sends.";
const HINT_ROOM_FULL: &str = "The room has the most sessions the server allows; try again later.";
const HINT_TOO_MANY_SESSIONS: &str = "This account has the most live sessions the server allows (across all rooms); leave one first.";
const HINT_PROTOCOL: &str =
    "The server sent something this client does not understand; check that both are up to date.";

/// Everything that can go wrong in this package.
///
/// Match on the variant for the kind of failure, or use the helpers ([`code`](Self::code),
/// [`is_signed_out`](Self::is_signed_out), [`is_not_found`](Self::is_not_found),
/// [`is_transport`](Self::is_transport)…) which work across variants.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The server refused the request: an HTTP error body (`{"error":{code,message,hint}}`,
    /// `status` set) or a control `error` reply on a session (`status` is `None`), e.g.
    /// `send_not_allowed` for `open_track` or `invalid_token` for `reauth`.
    #[error("{error}")]
    Api {
        /// HTTP status, when the error came from the HTTP API.
        status: Option<u16>,
        /// Code, message and hint as the server sent them.
        error: ApiError,
    },
    /// The server closed the session with `kicked` (also how a refused `hello` is
    /// reported: `unauthorized`, `not_found`, `room_full`).
    #[error("kicked ({reason}){}{message}", if .message.is_empty() { "" } else { ": " })]
    Kicked {
        /// Why.
        reason: KickReason,
        /// The server's message.
        message: String,
    },
    /// The server could not be reached or the connection broke (DNS, connect, TLS, QUIC),
    /// including a live session whose connection was lost
    /// ([`CloseReason::Lost`](crate::CloseReason::Lost)).
    #[error("{message}")]
    Transport {
        /// What failed, with the underlying causes.
        message: String,
        /// The underlying error.
        #[source]
        source: Option<BoxError>,
    },
    /// No answer in time.
    #[error("{what} got no answer within {after:?}")]
    Timeout {
        /// What was waited for (`HTTP request`, `QUIC handshake`, `welcome`, `open_track`…).
        what: &'static str,
        /// How long.
        after: Duration,
    },
    /// The session has ended (after [`leave`](crate::SessionHandle::leave) or a normal
    /// close), or the track is closed.
    #[error("{message}")]
    Closed {
        /// What is closed and why.
        message: String,
    },
    /// Input rejected before anything was sent: a bad URL or certificate, a track name,
    /// content type or room name the server would refuse, a frame above `max_frame_bytes`,
    /// a missing access token ([`NO_TOKEN`]).
    #[error("{message}")]
    Invalid {
        /// A stable code, e.g. `invalid_track_name`, `frame_too_large`, `invalid_url`.
        code: &'static str,
        /// What is wrong and how to fix it.
        message: String,
    },
    /// The server answered with something this client cannot understand (malformed JSON,
    /// an unexpected message or status).
    #[error("{message}")]
    Protocol {
        /// What was wrong.
        message: String,
    },
}

impl Error {
    /// A stable, machine-readable code: the server's error code ([`Error::Api`]), the kick
    /// reason ([`Error::Kicked`], e.g. `not_found`), `transport`, `timeout`, `closed`, the
    /// validation code ([`Error::Invalid`]) or `protocol_error`.
    pub fn code(&self) -> &str {
        match self {
            Self::Api { error, .. } => &error.code,
            Self::Kicked { reason, .. } => reason.as_str(),
            Self::Transport { .. } => "transport",
            Self::Timeout { .. } => "timeout",
            Self::Closed { .. } => "closed",
            Self::Invalid { code, .. } => code,
            Self::Protocol { .. } => "protocol_error",
        }
    }

    /// What went wrong, without the code or hint.
    pub fn message(&self) -> String {
        match self {
            Self::Api { error, .. } => error.message.clone(),
            Self::Kicked { message, reason } if message.is_empty() => {
                format!("The server closed the session ({reason}).")
            }
            Self::Kicked { message, .. }
            | Self::Transport { message, .. }
            | Self::Closed { message }
            | Self::Invalid { message, .. }
            | Self::Protocol { message } => message.clone(),
            Self::Timeout { .. } => self.to_string(),
        }
    }

    /// What to do about it, when there is something useful to say. The server's own hint
    /// wins; otherwise a hint for the kind of failure.
    pub fn hint(&self) -> Option<&str> {
        if let Self::Api { error, .. } = self
            && let Some(hint) = error.hint.as_deref().filter(|h| !h.is_empty())
        {
            return Some(hint);
        }
        if self.is_signed_out() {
            return Some(HINT_SIGN_IN);
        }
        if self.is_not_found() {
            return Some(HINT_NOT_FOUND);
        }
        match self {
            Self::Kicked {
                reason: KickReason::TooSlow,
                ..
            } => Some(HINT_TOO_SLOW),
            Self::Kicked {
                reason: KickReason::RoomFull,
                ..
            } => Some(HINT_ROOM_FULL),
            Self::Kicked {
                reason: KickReason::TooManySessions,
                ..
            } => Some(HINT_TOO_MANY_SESSIONS),
            Self::Transport { .. } => Some(HINT_TRANSPORT),
            Self::Timeout { .. } => Some(HINT_TIMEOUT),
            Self::Protocol { .. } => Some(HINT_PROTOCOL),
            _ => None,
        }
    }

    /// The HTTP status, when the error is an HTTP API error.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Api { status, .. } => *status,
            _ => None,
        }
    }

    /// The kick reason, when the server kicked the session.
    pub fn kick_reason(&self) -> Option<KickReason> {
        match self {
            Self::Kicked { reason, .. } => Some(*reason),
            _ => None,
        }
    }

    /// True when the code is `code`.
    pub fn is_code(&self, code: &str) -> bool {
        self.code() == code
    }

    /// True when the access token is missing, invalid or expired: HTTP 401 / `unauthorized`,
    /// a session kicked with `unauthorized` or `token_expired`, or no token given
    /// ([`NO_TOKEN`]). Sign in again (or refresh) and retry.
    pub fn is_signed_out(&self) -> bool {
        match self {
            Self::Api { status, error } => {
                *status == Some(401) || error.code == codes::UNAUTHORIZED
            }
            Self::Kicked { reason, .. } => {
                matches!(reason, KickReason::Unauthorized | KickReason::TokenExpired)
            }
            Self::Invalid { code, .. } => *code == NO_TOKEN,
            _ => false,
        }
    }

    /// True for "no such room" (HTTP 404 / `not_found`, or a `hello` kicked with
    /// `not_found`). Rooms the caller may not join look exactly the same.
    pub fn is_not_found(&self) -> bool {
        match self {
            Self::Api { status, error } => *status == Some(404) || error.code == codes::NOT_FOUND,
            Self::Kicked { reason, .. } => *reason == KickReason::NotFound,
            _ => false,
        }
    }

    /// True when the server could not be reached or did not answer in time
    /// ([`Error::Transport`] or [`Error::Timeout`]); retrying later may help.
    pub fn is_transport(&self) -> bool {
        matches!(self, Self::Transport { .. } | Self::Timeout { .. })
    }

    /// An HTTP error response: the standard error body when there is one, otherwise a code
    /// derived from the status.
    pub(crate) fn from_http(status: u16, body: &[u8]) -> Self {
        if let Ok(parsed) = serde_json::from_slice::<ApiErrorBody>(body) {
            return Self::Api {
                status: Some(status),
                error: parsed.error,
            };
        }
        let code = match status {
            400 => codes::INVALID_REQUEST,
            401 => codes::UNAUTHORIZED,
            403 => codes::FORBIDDEN,
            404 => codes::NOT_FOUND,
            413 => codes::PAYLOAD_TOO_LARGE,
            500..=599 => codes::INTERNAL,
            _ => "http_error",
        };
        let text = String::from_utf8_lossy(body);
        let text = text.trim();
        let message = if text.is_empty() {
            format!("The server answered HTTP {status}.")
        } else {
            let short: String = text.chars().take(200).collect();
            format!("The server answered HTTP {status}: {short}")
        };
        Self::Api {
            status: Some(status),
            error: ApiError::new(code, message),
        }
    }

    /// A transport error with the whole cause chain in the message.
    pub(crate) fn transport(context: &str, source: impl Into<BoxError>) -> Self {
        let source = source.into();
        let mut message = format!("{context}: {source}");
        let mut cause = source.source();
        while let Some(c) = cause {
            let text = c.to_string();
            if !message.contains(&text) {
                message.push_str(": ");
                message.push_str(&text);
            }
            cause = c.source();
        }
        Self::Transport {
            message,
            source: Some(source),
        }
    }

    pub(crate) fn invalid(code: &'static str, message: impl Into<String>) -> Self {
        Self::Invalid {
            code,
            message: message.into(),
        }
    }

    pub(crate) fn protocol(message: impl Into<String>) -> Self {
        Self::Protocol {
            message: message.into(),
        }
    }

    pub(crate) fn closed(message: impl Into<String>) -> Self {
        Self::Closed {
            message: message.into(),
        }
    }
}

impl From<ProtoError> for Error {
    /// Validation errors keep their code (`invalid_track_name`…); framing errors from the
    /// server are protocol errors.
    fn from(e: ProtoError) -> Self {
        match e {
            ProtoError::Invalid { code, message } => Self::Invalid { code, message },
            ProtoError::Io(io) => Self::transport("i/o error", io),
            other => Self::protocol(other.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_error_body_is_kept() {
        let e = Error::from_http(
            422,
            br#"{"error":{"code":"unknown_account","message":"Silicon Accounts does not know si:nobody.","hint":"Check the ids."}}"#,
        );
        assert_eq!(e.code(), "unknown_account");
        assert_eq!(e.status(), Some(422));
        assert_eq!(e.message(), "Silicon Accounts does not know si:nobody.");
        assert_eq!(e.hint(), Some("Check the ids."));
        assert!(!e.is_signed_out());
        assert_eq!(
            e.to_string(),
            "Silicon Accounts does not know si:nobody. (unknown_account)"
        );
    }

    #[test]
    fn non_json_bodies_get_a_code_from_the_status() {
        let e = Error::from_http(401, b"");
        assert_eq!(e.code(), "unauthorized");
        assert!(e.is_signed_out());
        assert_eq!(e.hint(), Some(HINT_SIGN_IN));
        assert_eq!(e.message(), "The server answered HTTP 401.");

        let e = Error::from_http(404, b"<html>nope</html>");
        assert!(e.is_not_found());
        assert_eq!(
            e.message(),
            "The server answered HTTP 404: <html>nope</html>"
        );

        let e = Error::from_http(502, &[b'x'; 1000]);
        assert_eq!(e.code(), "internal");
        assert!(e.message().len() < 260);
        assert_eq!(Error::from_http(418, b"").code(), "http_error");
    }

    #[test]
    fn unauthorized_without_hint_gets_the_sign_in_hint() {
        let e = Error::from_http(
            401,
            br#"{"error":{"code":"unauthorized","message":"Expired."}}"#,
        );
        assert!(e.is_signed_out());
        assert_eq!(e.hint(), Some(HINT_SIGN_IN));
    }

    #[test]
    fn kicks() {
        let e = Error::Kicked {
            reason: KickReason::NotFound,
            message: "No such room.".into(),
        };
        assert!(e.is_not_found());
        assert_eq!(e.code(), "not_found");
        assert_eq!(e.kick_reason(), Some(KickReason::NotFound));
        assert_eq!(e.hint(), Some(HINT_NOT_FOUND));
        for reason in [KickReason::Unauthorized, KickReason::TokenExpired] {
            let e = Error::Kicked {
                reason,
                message: String::new(),
            };
            assert!(e.is_signed_out());
            assert!(e.message().contains(reason.as_str()));
        }
        let slow = Error::Kicked {
            reason: KickReason::TooSlow,
            message: String::new(),
        };
        assert_eq!(slow.hint(), Some(HINT_TOO_SLOW));
        assert!(!slow.is_signed_out());
    }

    #[test]
    fn control_errors_have_no_status() {
        let e = Error::Api {
            status: None,
            error: ApiError::new("send_not_allowed", "You may not send here."),
        };
        assert_eq!(e.status(), None);
        assert!(e.is_code("send_not_allowed"));
        assert!(!e.is_transport());
    }

    #[test]
    fn transport_messages_carry_the_cause_chain() {
        let inner = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "refused");
        let e = Error::transport("cannot reach http://127.0.0.1:1", inner);
        assert!(e.is_transport());
        assert_eq!(e.code(), "transport");
        assert!(e.message().contains("refused"), "{}", e.message());
        assert!(std::error::Error::source(&e).is_some());
        assert_eq!(e.hint(), Some(HINT_TRANSPORT));
        let t = Error::Timeout {
            what: "welcome",
            after: Duration::from_secs(10),
        };
        assert!(t.is_transport());
        assert_eq!(t.message(), "welcome got no answer within 10s");
    }

    #[test]
    fn proto_errors_map_by_kind() {
        let e: Error = silicon_stream_proto::validate_track_name("a b")
            .unwrap_err()
            .into();
        assert_eq!(e.code(), "invalid_track_name");
        let e: Error = ProtoError::Truncated {
            what: "x",
            needed: 4,
        }
        .into();
        assert_eq!(e.code(), "protocol_error");
        let no_token = Error::invalid(NO_TOKEN, "no token");
        assert!(no_token.is_signed_out());
    }
}
