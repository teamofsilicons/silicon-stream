//! What every command needs: the URLs, the sign-in, the Stream client, and how to print.
//!
//! A sign-in belongs to the Silicon Stream service and the Silicon Accounts it was made with.
//! A command pointed at other URLs (a flag, an environment variable, a saved setting or a new
//! default) doesn't use it, so tokens never travel to another service.

use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use silicon_stream::proto::endpoints::{ACCOUNTS_BACKEND_URL, STREAM_BACKEND_URL};
use silicon_stream::{StreamClient, StreamClientBuilder};

use crate::error::{CliError, CliResult, SIGN_IN_HINT};
use crate::output;
use crate::session::{Provider, Session, Store, USER_AGENT};
use crate::settings::Settings;

pub struct Options {
    pub json: bool,
    pub quiet: bool,
    pub api_url: Option<String>,
    pub accounts_url: Option<String>,
    pub ca_cert: Option<PathBuf>,
}

pub struct Ctx {
    pub json: bool,
    pub quiet: bool,
    pub api_url: String,
    pub accounts_url: String,
    /// Where each URL came from (`flag or environment`, `saved setting`, `default`).
    pub api_url_source: &'static str,
    pub accounts_url_source: &'static str,
    pub ca_cert: Option<PathBuf>,
    pub store: Store,
    pub provider: Arc<Provider>,
    pub signed_in: bool,
    /// A sign-in stored here for other URLs than this command uses (so it isn't used).
    pub elsewhere: Option<Session>,
    /// Why the stored sign-in couldn't be read, when it couldn't.
    pub session_problem: Option<CliError>,
}

pub fn clean(url: Option<String>) -> Option<String> {
    url.map(|u| u.trim().trim_end_matches('/').to_owned())
        .filter(|u| !u.is_empty())
}

/// The services a command talks to, and where each address came from.
pub struct Addresses {
    pub stream: String,
    pub stream_source: &'static str,
    pub accounts: String,
    pub accounts_source: &'static str,
}

impl Addresses {
    /// A flag or environment variable wins, then the saved setting, then the default.
    pub fn pick(stream: Option<String>, accounts: Option<String>, saved: &Settings) -> Self {
        let pick = |given: Option<String>, saved: &Option<String>, default: &str| {
            if let Some(url) = clean(given) {
                (url, "flag or environment")
            } else if let Some(url) = clean(saved.clone()) {
                (url, "saved setting")
            } else {
                (default.to_owned(), "default")
            }
        };
        let (stream, stream_source) = pick(stream, &saved.stream_backend_url, STREAM_BACKEND_URL);
        let (accounts, accounts_source) =
            pick(accounts, &saved.accounts_backend_url, ACCOUNTS_BACKEND_URL);
        Self {
            stream,
            stream_source,
            accounts,
            accounts_source,
        }
    }
}

/// True when a stored sign-in was made with these URLs.
pub fn session_matches(s: &Session, api_url: &str, accounts_url: &str) -> bool {
    let same = |a: &str, b: &str| {
        a.trim_end_matches('/')
            .eq_ignore_ascii_case(b.trim_end_matches('/'))
    };
    (s.api_url.is_empty() || same(&s.api_url, api_url)) && same(&s.accounts_url, accounts_url)
}

/// Checks a service URL: https, or plain http only for this machine (localhost, 127.0.0.0/8,
/// ::1), because tokens and STKs travel to it.
pub fn check_url(what: &str, raw: &str) -> CliResult<()> {
    let bad = |why: String| {
        CliError::usage_code(
            "invalid_url",
            format!("The {what} URL {raw:?} {why}."),
            "Use https://…, or http:// only for this machine (http://127.0.0.1:PORT, http://localhost:PORT).",
        )
    };
    let url = url::Url::parse(raw).map_err(|e| bad(format!("is not a valid URL ({e})")))?;
    match url.scheme() {
        "https" => {}
        "http" => {
            let loopback = match url.host() {
                Some(url::Host::Domain(d)) => d == "localhost" || d.ends_with(".localhost"),
                Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                None => false,
            };
            if !loopback {
                return Err(bad(
                    "uses plain http for a host that is not this machine, so tokens would travel unencrypted".into(),
                ));
            }
        }
        other => return Err(bad(format!("uses {other}://; only https and http work"))),
    }
    if url.host().is_none() {
        return Err(bad("has no host".into()));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(bad("has a query or fragment; pass only the base URL".into()));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(bad("contains credentials".into()));
    }
    Ok(())
}

impl Ctx {
    pub fn new(options: Options) -> CliResult<Self> {
        let (dir, _) = crate::session::home()?;
        let store = Store::new(dir);
        let (session, session_problem) = match store.load() {
            Ok(s) => (s, None),
            Err(e) => (None, Some(e)),
        };
        let Addresses {
            stream: api_url,
            stream_source: api_url_source,
            accounts: accounts_url,
            accounts_source: accounts_url_source,
        } = Addresses::pick(options.api_url, options.accounts_url, &store.settings()?);
        let (usable, elsewhere) = match session {
            Some(s) if session_matches(&s, &api_url, &accounts_url) => (Some(s), None),
            Some(s) => (None, Some(s)),
            None => (None, None),
        };
        let signed_in = usable.is_some();
        Ok(Self {
            json: options.json,
            quiet: options.quiet,
            api_url,
            accounts_url,
            api_url_source,
            accounts_url_source,
            ca_cert: options.ca_cert.filter(|p| !p.as_os_str().is_empty()),
            provider: Arc::new(Provider::new(store.clone(), usable)),
            store,
            signed_in,
            elsewhere,
            session_problem,
        })
    }

    /// A Stream client without a token (for `GET /v1/meta`).
    pub fn builder(&self) -> CliResult<StreamClientBuilder> {
        check_url("Silicon Stream", &self.api_url)?;
        let mut builder = StreamClient::builder()
            .api_url(&self.api_url)
            .user_agent(format!("{USER_AGENT} {}", silicon_stream::USER_AGENT));
        if let Some(path) = &self.ca_cert {
            builder = builder.ca_cert_path(path);
        }
        Ok(builder)
    }

    /// A signed-in Stream client, its token refreshed first when it is about to expire.
    pub async fn client(&self) -> CliResult<StreamClient> {
        self.require_session()?;
        let builder = self.builder()?;
        let token = self.provider.valid_token().await?;
        Ok(builder.access_token(token).build()?)
    }

    /// Prints the result: pretty JSON on stdout with `--json`, otherwise the readable text.
    pub fn emit<T: Serialize + ?Sized>(&self, value: &T, readable: impl FnOnce() -> String) {
        let mut out = std::io::stdout().lock();
        if self.json {
            let text = serde_json::to_string_pretty(value).unwrap_or_else(|_| "null".into());
            let _ = writeln!(out, "{text}");
        } else {
            let text = readable();
            if !text.is_empty() {
                let _ = if text.ends_with('\n') {
                    write!(out, "{text}")
                } else {
                    writeln!(out, "{text}")
                };
            }
        }
        let _ = out.flush();
    }

    /// A notice on stderr (not with `--json` or `-q`).
    pub fn note(&self, text: impl AsRef<str>) {
        if !self.json && !self.quiet {
            output::err_line(text.as_ref());
        }
    }

    /// A warning on stderr (shown even with `-q`; with `--json`, as a JSON line on stderr).
    pub fn warn(&self, text: impl AsRef<str>) {
        output::warn(self.json, text.as_ref());
    }

    /// Why this command has no sign-in to use.
    pub fn signed_out_error(&self) -> CliError {
        if let Some(problem) = &self.session_problem {
            return problem.clone();
        }
        if let Some(s) = &self.elsewhere {
            return CliError::signed_out(
                format!(
                    "You are signed in to Silicon Stream as {} at {} (Silicon Accounts {}), but this command uses {} (Silicon Accounts {}); a sign-in is never sent to another service.",
                    s.account.id, s.api_url, s.accounts_url, self.api_url, self.accounts_url
                ),
                "Sign in here with silicon-stream login --force (that replaces the other sign-in in this SILICON_HOME), or use another SILICON_HOME. silicon-stream config show says where these addresses come from.",
            );
        }
        crate::session::signed_out_error()
    }

    pub fn require_session(&self) -> CliResult<()> {
        if self.signed_in {
            Ok(())
        } else {
            Err(self.signed_out_error())
        }
    }

    /// A refused sign-in, explained: when the server trusts another Silicon Accounts than the
    /// one this sign-in came from, say so (asks `GET /v1/meta`, briefly).
    pub async fn explain_refusal(&self, mut e: CliError) -> CliError {
        let Some(session) = self.provider.session().await else {
            return e;
        };
        let meta = match self.builder().and_then(|b| Ok(b.build()?)) {
            Ok(client) => tokio::time::timeout(Duration::from_secs(5), client.meta())
                .await
                .ok()
                .and_then(Result::ok),
            Err(_) => None,
        };
        if let Some(meta) = meta
            && suggestable(&meta.accounts_url)
            && !session_matches(&session, &self.api_url, &meta.accounts_url)
        {
            e.hint = Some(format!(
                "This Silicon Stream ({}) takes sign-ins from Silicon Accounts {}, but you signed in at {}. If you trust that Silicon Accounts, sign in there: silicon-stream config set accounts-backend-url {} && silicon-stream login --force",
                self.api_url, meta.accounts_url, session.accounts_url, meta.accounts_url
            ));
        } else {
            e.message = format!(
                "Silicon Stream refused the sign-in of {}: {}",
                session.account.id, e.message
            );
            e.hint = Some(format!(
                "Sign in again with silicon-stream login --force. {SIGN_IN_HINT}"
            ));
        }
        e
    }
}

/// Whether a URL a server named may be put in a command for the reader to run: a checked
/// service URL made of plain characters only (nothing a shell or a terminal acts on).
fn suggestable(url: &str) -> bool {
    check_url("Silicon Accounts", url).is_ok()
        && url
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._:/[]".contains(&b))
}

/// Resolves on Ctrl-C (and SIGTERM on unix).
pub async fn stop_signal() {
    // If the handler can't be installed, never resolve (rather than stopping at once).
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = ctrl_c => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    ctrl_c.await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::SessionAccount;

    #[test]
    fn only_plain_checked_urls_are_suggested() {
        for ok in [
            "https://backend.accounts.teamofsilicons.com",
            "http://localhost:8689",
            "http://[::1]:8689/",
        ] {
            assert!(suggestable(ok), "{ok}");
        }
        for bad in [
            "http://accounts.example",
            "https://a.example/$(id)",
            "https://a.example/;x",
            "https://a.example/\u{1b}[2J",
            "https://a.example/ --stk",
            "not a url",
        ] {
            assert!(!suggestable(bad), "{bad}");
        }
    }

    #[test]
    fn sign_ins_stay_with_their_service() {
        let s = Session {
            app_id: "silicon-stream".into(),
            access_token: "t".into(),
            refresh_token: None,
            refresh_key: None,
            expires_at: 0,
            refresh_expires_at: None,
            account: SessionAccount::default(),
            accounts_url: ACCOUNTS_BACKEND_URL.into(),
            api_url: STREAM_BACKEND_URL.into(),
            method: "slt".into(),
            signed_in_at: 0,
        };
        assert!(session_matches(
            &s,
            "https://backend.stream.teamofsilicons.com/",
            ACCOUNTS_BACKEND_URL
        ));
        assert!(!session_matches(
            &s,
            "http://127.0.0.1:8780",
            ACCOUNTS_BACKEND_URL
        ));
        assert!(!session_matches(
            &s,
            STREAM_BACKEND_URL,
            "http://127.0.0.1:9989"
        ));
        // Not even at the page address of the same app.
        assert!(!session_matches(
            &s,
            STREAM_BACKEND_URL,
            "https://accounts.teamofsilicons.com"
        ));
        assert_eq!(
            clean(Some(" http://127.0.0.1:8780/ ".into())).as_deref(),
            Some("http://127.0.0.1:8780")
        );
        assert_eq!(clean(Some("  ".into())), None);
    }

    #[test]
    fn a_flag_wins_then_the_saved_setting_then_the_default() {
        let saved = Settings {
            accounts_backend_url: Some("https://saved.example/".into()),
            ..Settings::default()
        };
        let a = Addresses::pick(Some(" ".into()), None, &saved);
        assert_eq!(
            (a.stream.as_str(), a.stream_source),
            (STREAM_BACKEND_URL, "default")
        );
        assert_eq!(
            (a.accounts.as_str(), a.accounts_source),
            ("https://saved.example", "saved setting")
        );
        let a = Addresses::pick(None, Some("https://flag.example".into()), &saved);
        assert_eq!(
            (a.accounts.as_str(), a.accounts_source),
            ("https://flag.example", "flag or environment")
        );
    }

    #[test]
    fn plain_http_only_for_this_machine() {
        for ok in [
            STREAM_BACKEND_URL,
            "https://example.com/prefix",
            "http://127.0.0.1:8780",
            "http://localhost:8780",
            "http://[::1]:8780",
            "http://stream.localhost",
        ] {
            assert!(check_url("Silicon Stream", ok).is_ok(), "{ok}");
        }
        for bad in [
            "http://stream.example.com",
            "http://10.0.0.1:8780",
            "ftp://x",
            "stream.teamofsilicons.com",
            "https://x?y=1",
            "https://user:pw@x",
        ] {
            let e = check_url("Silicon Stream", bad).unwrap_err();
            assert_eq!((e.code.as_str(), e.exit), ("invalid_url", 2), "{bad}");
        }
    }
}
