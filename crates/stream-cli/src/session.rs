//! The sign-in: `session.json` in `$SILICON_HOME/.stream` (else `~/.stream`), mode 0600 in a
//! 0700 directory, refreshed by itself about two minutes before the access token expires.
//!
//! Refresh tokens rotate, and presenting a spent one without its operation key ends the whole
//! sign-in, so a refresh is single-flight across every `silicon-stream` process sharing the
//! home: a lock file serializes it, the session is read again under the lock (a process that
//! comes second adopts what the first one saved), a random `Idempotency-Key` is saved with the
//! refresh token *before* the request is sent (so a lost reply can be recovered by retrying
//! with the same key), and the rotated tokens are written atomically before they are used.
//!
//! silicon-accounts-client only revokes Silicon Accounts' own clients, and had no keyed refresh
//! for an app's public client before 0.9 (`refresh_app_public_client_with_key`), so those two
//! requests are sent here directly; token responses still parse into its [`TokenResponse`].

use std::fs::{self, File, OpenOptions};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use silicon_accounts_client::{AccountsClient, IDEMPOTENCY_HEADER, TokenResponse};
use tokio::sync::Mutex;

use crate::error::{CliError, CliResult, SIGN_IN_HINT};
use crate::settings::Settings;

/// Silicon Stream's app id at Silicon Accounts.
pub const APP_ID: &str = silicon_stream::proto::APP_ID;
/// Refresh when the access token has less than this left.
pub const REFRESH_MARGIN_SECS: i64 = 120;
/// A token whose refresh failed for a passing reason is still used while it has this long left.
pub const USABLE_SECS: i64 = 10;
/// How often a refresh is sent again after `refresh_in_progress` or a passing failure.
const REFRESH_ATTEMPTS: u32 = 3;
const HTTP_TIMEOUT: Duration = Duration::from_secs(20);

pub const USER_AGENT: &str = concat!("silicon-stream-cli/", env!("CARGO_PKG_VERSION"));

/// The account a session belongs to.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct SessionAccount {
    pub uuid: String,
    pub id: String,
    pub kind: String,
    pub display_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
}

/// What `session.json` holds.
#[derive(Clone, Serialize, Deserialize)]
pub struct Session {
    #[serde(default = "app_id")]
    pub app_id: String,
    pub access_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    /// The `Idempotency-Key` of a refresh of `refresh_token` that was started and has not
    /// been answered yet. Saved before the request goes out; cleared with the new tokens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_key: Option<String>,
    /// Unix seconds.
    pub expires_at: i64,
    /// Unix seconds when the sign-in ends at the latest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_expires_at: Option<i64>,
    pub account: SessionAccount,
    /// The Silicon Accounts service the tokens came from (refreshes and sign-outs go there).
    pub accounts_url: String,
    /// The Silicon Stream service this sign-in is for.
    #[serde(default)]
    pub api_url: String,
    /// `device` (a Carbon's browser approval), `slt` (a short-lived token) or `silicon`
    /// (si:id and STK).
    pub method: String,
    /// Unix seconds.
    pub signed_in_at: i64,
}

fn app_id() -> String {
    APP_ID.to_owned()
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("account", &self.account)
            .field("expires_at", &self.expires_at)
            .field("method", &self.method)
            .finish_non_exhaustive()
    }
}

pub fn now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

pub fn rfc3339(unix: i64) -> String {
    time::OffsetDateTime::from_unix_timestamp(unix)
        .ok()
        .and_then(|t| {
            t.format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_default()
}

fn lifetime(tokens: &TokenResponse) -> i64 {
    i64::try_from(tokens.expires_in).unwrap_or(1800)
}

impl Session {
    /// A session from a sign-in's token response, received at `now`.
    pub fn from_tokens(
        tokens: &TokenResponse,
        accounts_url: &str,
        api_url: &str,
        method: &str,
        now: i64,
    ) -> Self {
        let account = tokens
            .account
            .as_ref()
            .map(|a| SessionAccount {
                uuid: a.uuid.clone(),
                id: a.id.clone(),
                kind: a.kind.as_str().to_owned(),
                display_name: a.display_name.clone(),
                email: a.email.clone(),
            })
            .unwrap_or_default();
        Self {
            app_id: APP_ID.to_owned(),
            access_token: tokens.access_token.expose().to_owned(),
            refresh_token: tokens.refresh_token.as_ref().map(|t| t.expose().to_owned()),
            refresh_key: None,
            expires_at: now.saturating_add(lifetime(tokens)),
            refresh_expires_at: tokens.refresh_token_expires_at.map(|t| t.unix_timestamp()),
            account,
            accounts_url: accounts_url.to_owned(),
            api_url: api_url.to_owned(),
            method: method.to_owned(),
            signed_in_at: now,
        }
    }

    /// Takes the tokens of a refresh received at `now`, keeping what they don't say.
    /// `expires_in` is the remaining lifetime (also for a recovered reply, where it may be 0).
    pub fn apply_refresh(&mut self, tokens: &TokenResponse, now: i64) {
        self.access_token = tokens.access_token.expose().to_owned();
        if let Some(r) = &tokens.refresh_token {
            self.refresh_token = Some(r.expose().to_owned());
        }
        self.refresh_key = None;
        self.expires_at = now.saturating_add(lifetime(tokens));
        if let Some(at) = tokens.refresh_token_expires_at {
            self.refresh_expires_at = Some(at.unix_timestamp());
        }
        if let Some(a) = &tokens.account {
            if !a.id.is_empty() {
                self.account.id = a.id.clone();
            }
            if !a.display_name.is_empty() {
                self.account.display_name = a.display_name.clone();
            }
            if a.email.is_some() {
                self.account.email = a.email.clone();
            }
        }
    }

    /// The token that ends this sign-in when it is revoked: the refresh token, else the
    /// access token.
    pub fn ending_token(&self) -> &str {
        self.refresh_token.as_deref().unwrap_or(&self.access_token)
    }

    /// True when the access token has less than [`REFRESH_MARGIN_SECS`] left at `now`.
    pub fn needs_refresh(&self, now: i64) -> bool {
        self.expires_at - now < REFRESH_MARGIN_SECS
    }

    /// True while the access token can still be sent (more than [`USABLE_SECS`] left).
    pub fn usable(&self, now: i64) -> bool {
        self.expires_at - now > USABLE_SECS
    }

    /// True when the sign-in reached its end (it can't be refreshed any more).
    pub fn ended(&self, now: i64) -> bool {
        self.refresh_expires_at.is_some_and(|t| t <= now)
            || (self.refresh_token.is_none() && self.expires_at <= now)
    }
}

/// When a live session whose token expires at `expires_at` should get a fresh one and
/// `reauth`: [`REFRESH_MARGIN_SECS`] before, but for short-lived tokens not before halfway
/// there, and never before `now`.
pub fn renew_at(expires_at: i64, now: i64) -> i64 {
    let before = expires_at - REFRESH_MARGIN_SECS;
    let halfway = now + (expires_at - now) / 2;
    before.max(halfway).max(now)
}

/// The home that holds the sign-in, and what named it: `$SILICON_HOME/.stream`, else
/// `~/.stream`.
pub fn home() -> CliResult<(PathBuf, &'static str)> {
    if let Some(base) = std::env::var_os("SILICON_HOME").filter(|v| !v.is_empty()) {
        return Ok((PathBuf::from(base).join(".stream"), "SILICON_HOME"));
    }
    match std::env::home_dir().filter(|h| !h.as_os_str().is_empty()) {
        Some(h) => Ok((h.join(".stream"), "home directory")),
        None => Err(CliError::usage_code(
            "no_home",
            "Can't find a home directory to keep the sign-in in.",
            "Set SILICON_HOME to a directory; the sign-in is kept in $SILICON_HOME/.stream.",
        )),
    }
}

/// Where the session lives.
#[derive(Debug, Clone)]
pub struct Store {
    dir: PathBuf,
}

impl Store {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    pub fn path(&self) -> PathBuf {
        self.dir.join("session.json")
    }

    fn ensure_dir(&self) -> CliResult<()> {
        fs::create_dir_all(&self.dir)
            .map_err(|e| CliError::file(format!("Can't create {}: {e}.", self.dir.display())))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&self.dir, fs::Permissions::from_mode(0o700)).map_err(|e| {
                CliError::file(format!("Can't make {} private: {e}.", self.dir.display()))
            })?;
        }
        Ok(())
    }

    /// The stored session, if any. Never writes.
    pub fn load(&self) -> CliResult<Option<Session>> {
        let path = self.path();
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| {
                CliError::new(
                    "session_unreadable",
                    format!(
                        "The saved sign-in at {} can't be read ({e}).",
                        path.display()
                    ),
                    "Sign in again with silicon-stream login --force; that replaces the file.",
                )
            }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(CliError::file(format!(
                "Can't read {}: {e}.",
                path.display()
            ))),
        }
    }

    pub fn settings_path(&self) -> PathBuf {
        self.dir.join("config.json")
    }

    /// The saved settings (none yet: the empty ones). Never writes.
    pub fn settings(&self) -> CliResult<Settings> {
        let path = self.settings_path();
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| {
                // Not ignored: the command would then talk to another service than was chosen.
                CliError::new(
                    "settings_unreadable",
                    format!(
                        "The saved settings at {} can't be read ({e}).",
                        path.display()
                    ),
                    "Fix or delete the file, then save them again with silicon-stream config set.",
                )
            }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Settings::default()),
            Err(e) => Err(CliError::file(format!(
                "Can't read {}: {e}.",
                path.display()
            ))),
        }
    }

    pub fn save_settings(&self, settings: &Settings) -> CliResult<()> {
        self.write(&self.settings_path(), "settings", settings)
    }

    pub fn save(&self, session: &Session) -> CliResult<()> {
        self.write(&self.path(), "sign-in", session)
    }

    /// Writes a file atomically (a temporary file, then a rename) with mode 0600.
    fn write<T: Serialize>(&self, path: &Path, what: &str, value: &T) -> CliResult<()> {
        self.ensure_dir()?;
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let tmp = self.dir.join(format!(".{name}.{}.tmp", std::process::id()));
        let json = serde_json::to_vec_pretty(value)
            .map_err(|e| CliError::internal(format!("Can't encode the {what}: {e}.")))?;
        let write = || -> std::io::Result<()> {
            let mut options = OpenOptions::new();
            options.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&tmp)?;
            #[cfg(unix)]
            {
                // An old temporary file may have been made with other permissions.
                use std::os::unix::fs::PermissionsExt;
                file.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
            file.write_all(&json)?;
            file.sync_all()?;
            fs::rename(&tmp, path)
        };
        write().map_err(|e| {
            let _ = fs::remove_file(&tmp);
            CliError::file(format!("Can't save the {what} to {}: {e}.", path.display()))
        })
    }

    pub fn delete(&self) -> CliResult<bool> {
        match fs::remove_file(self.path()) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(CliError::file(format!(
                "Can't delete {}: {e}.",
                self.path().display()
            ))),
        }
    }

    /// Takes the cross-process sign-in lock (released when the returned file is dropped).
    pub async fn lock(&self) -> CliResult<File> {
        self.ensure_dir()?;
        let path = self.dir.join("session.lock");
        tokio::task::spawn_blocking(move || -> std::io::Result<File> {
            let mut options = OpenOptions::new();
            options.create(true).truncate(false).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.open(&path)?;
            file.lock()?;
            Ok(file)
        })
        .await
        .map_err(|e| CliError::internal(format!("Waiting for the sign-in lock failed: {e}.")))?
        .map_err(|e| CliError::file(format!("Can't lock the sign-in: {e}.")))
    }
}

/// A Silicon Accounts client for `url` (plain http only for this machine).
pub fn accounts_client(url: &str) -> CliResult<AccountsClient> {
    AccountsClient::builder()
        .base_url(url)
        .user_agent(USER_AGENT)
        .build()
        .map_err(CliError::from)
}

pub fn signed_out_error() -> CliError {
    CliError::signed_out("You are not signed in to Silicon Stream.", SIGN_IN_HINT)
}

fn ended_error(id: &str, why: &str) -> CliError {
    CliError::signed_out(
        format!("Your Silicon Stream sign-in as {id} ended: {why}"),
        format!("Sign in again. {SIGN_IN_HINT}"),
    )
}

/// The session of this command, refreshed when needed.
pub struct Provider {
    store: Store,
    current: Mutex<Option<Session>>,
}

impl Provider {
    pub fn new(store: Store, session: Option<Session>) -> Self {
        Self {
            store,
            current: Mutex::new(session),
        }
    }

    /// The session as it is now (after any refresh).
    pub async fn session(&self) -> Option<Session> {
        self.current.lock().await.clone()
    }

    /// An access token with at least [`REFRESH_MARGIN_SECS`] left, refreshed first when
    /// needed. When Silicon Accounts can't be reached but the token still works, it is used.
    pub async fn valid_token(&self) -> CliResult<String> {
        Ok(self.valid_token_and_expiry().await?.0)
    }

    /// [`valid_token`](Self::valid_token), and when that token expires (unix seconds).
    pub async fn valid_token_and_expiry(&self) -> CliResult<(String, i64)> {
        let mut current = self.current.lock().await;
        let Some(session) = current.as_ref() else {
            return Err(signed_out_error());
        };
        let now = now();
        if !session.needs_refresh(now) {
            return Ok((session.access_token.clone(), session.expires_at));
        }
        let fallback = session
            .usable(now)
            .then(|| (session.access_token.clone(), session.expires_at));
        match self
            .refresh_locked(&mut current, &|s, now| !s.needs_refresh(now))
            .await
        {
            Ok(fresh) => Ok((fresh.access_token, fresh.expires_at)),
            Err(e) if e.code == "network" => fallback.ok_or(e),
            Err(e) => Err(e),
        }
    }

    /// An access token that expires after `than` (unix seconds) and has at least
    /// [`REFRESH_MARGIN_SECS`] left: what a live session `reauth`s with.
    pub async fn token_expiring_after(&self, than: i64) -> CliResult<(String, i64)> {
        let mut current = self.current.lock().await;
        let ok = move |s: &Session, now: i64| s.expires_at > than && !s.needs_refresh(now);
        match current.as_ref() {
            None => Err(signed_out_error()),
            Some(s) if ok(s, now()) => Ok((s.access_token.clone(), s.expires_at)),
            Some(_) => {
                let fresh = self.refresh_locked(&mut current, &ok).await?;
                Ok((fresh.access_token, fresh.expires_at))
            }
        }
    }

    /// Refreshes under the lock file. Whoever comes second finds a session on disk that is
    /// `good` and adopts it instead of refreshing again.
    async fn refresh_locked(
        &self,
        current: &mut Option<Session>,
        good: &(dyn Fn(&Session, i64) -> bool + Sync),
    ) -> CliResult<Session> {
        let _lock = self.store.lock().await?;
        let Some(mut session) = self.store.load()? else {
            *current = None;
            return Err(CliError::signed_out(
                "You were signed out of Silicon Stream while this command ran.",
                SIGN_IN_HINT,
            ));
        };
        // Another account, or the same one at another service: its tokens are not for the
        // service this command talks to.
        if let Some(mine) = current.as_ref()
            && (mine.account.uuid != session.account.uuid
                || !crate::ctx::session_matches(&session, &mine.api_url, &mine.accounts_url))
        {
            return Err(CliError::signed_out(
                format!(
                    "The sign-in changed while this command ran: it was {} at {}, it is now {} at {}.",
                    mine.account.id, mine.api_url, session.account.id, session.api_url
                ),
                "Run the command again.",
            ));
        }
        if good(&session, now()) {
            *current = Some(session.clone());
            return Ok(session);
        }
        // A recovered reply can carry an access token that already expired (`expires_in`
        // 0): then its successor is rotated once more, with a new key.
        for _ in 0..2 {
            let Some(refresh_token) = session.refresh_token.clone() else {
                return Err(ended_error(
                    &session.account.id,
                    "the access token expired and the sign-in has no refresh token.",
                ));
            };
            let key = match &session.refresh_key {
                Some(key) => key.clone(),
                None => {
                    let key = uuid::Uuid::new_v4().to_string();
                    session.refresh_key = Some(key.clone());
                    // Saved before sending, so a lost reply is recovered with the same key.
                    self.store.save(&session)?;
                    key
                }
            };
            match keyed_refresh(&session.accounts_url, &session.app_id, &refresh_token, &key).await
            {
                Ok(tokens) => {
                    session.apply_refresh(&tokens, now());
                    self.store.save(&session)?;
                    *current = Some(session.clone());
                    if session.expires_at > now() {
                        return Ok(session);
                    }
                }
                Err(failure) => return Err(self.refresh_failed(failure, &session, current)),
            }
        }
        Ok(session)
    }

    fn refresh_failed(
        &self,
        f: Failure,
        session: &Session,
        current: &mut Option<Session>,
    ) -> CliError {
        let id = &session.account.id;
        match f.code.as_str() {
            // The sign-in is over: revoked, reused, access removed, 900 days passed, or a
            // lost reply that can no longer be recovered.
            "invalid_grant" | "refresh_result_unavailable" => {
                let _ = self.store.delete();
                *current = None;
                ended_error(
                    id,
                    &format!("Silicon Accounts refused to refresh it ({}).", f.message),
                )
            }
            "refresh_superseded" => CliError::signed_out(
                format!(
                    "The sign-in as {id} was refreshed somewhere else (a copy of {}?), so this copy can't be refreshed: {}",
                    self.store.path().display(),
                    f.message
                ),
                format!("Sign in again with silicon-stream login --force. {SIGN_IN_HINT}"),
            ),
            "network" => CliError::new(
                "network",
                format!(
                    "Can't refresh the sign-in at Silicon Accounts ({}): {}",
                    session.accounts_url, f.message
                ),
                "Check the connection and retry; the refresh is retried safely with the same key.",
            ),
            "invalid_client" | "unauthorized_client" => CliError::new(
                f.code.clone(),
                format!(
                    "Silicon Accounts at {} refused to refresh the sign-in for the app silicon-stream: {}",
                    session.accounts_url, f.message
                ),
                "Check that --accounts-backend-url points at the Silicon Accounts this Silicon Stream uses.",
            ),
            _ => {
                let mut e = CliError::new(
                    f.code.clone(),
                    format!(
                        "Silicon Accounts refused to refresh the sign-in: {}",
                        f.message
                    ),
                    "Retry the command; if it keeps failing, sign in again with silicon-stream login --force.",
                );
                e.status = f.status;
                e
            }
        }
    }
}

/// Why a request to Silicon Accounts failed. `code` is `network` when no answer came (or a
/// 5xx), else the OAuth `error` or the API error code.
#[derive(Debug)]
struct Failure {
    status: Option<u16>,
    code: String,
    message: String,
    retry_after: Option<Duration>,
}

impl Failure {
    fn network(message: String) -> Self {
        Self {
            status: None,
            code: "network".into(),
            message,
            retry_after: None,
        }
    }

    /// From an error answer: `{"error":"…","error_description":"…"}` (OAuth) or
    /// `{"error":{"code","message"}}` (API).
    fn from_answer(status: u16, body: &[u8], retry_after: Option<Duration>) -> Self {
        let v: Value = serde_json::from_slice(body).unwrap_or_default();
        let text = |v: &Value| v.as_str().map(str::to_owned);
        let (code, message) = match &v["error"] {
            Value::String(code) => (code.clone(), text(&v["error_description"])),
            Value::Object(o) => (
                o.get("code").and_then(text).unwrap_or_default(),
                o.get("message").and_then(text),
            ),
            _ => (String::new(), None),
        };
        let code = if status >= 500 {
            "network".to_owned()
        } else if code.is_empty() {
            format!("http_{status}")
        } else {
            code
        };
        Self {
            status: Some(status),
            code,
            message: message.unwrap_or_else(|| format!("HTTP {status}")),
            retry_after,
        }
    }

    fn worth_retrying(&self) -> bool {
        self.code == "network" || self.code == "refresh_in_progress"
    }
}

fn http_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .user_agent(USER_AGENT)
        .timeout(HTTP_TIMEOUT)
        .connect_timeout(Duration::from_secs(10))
        // The body holds the refresh token: it goes to Silicon Accounts and nowhere else.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| format!("can't set up HTTPS: {e}"))
}

/// `POST /v1/oauth/token` (`grant_type=refresh_token`, the app's `client_id` alone) with
/// `Idempotency-Key`. Retried with the same key after `refresh_in_progress` or a failure that
/// got no answer.
async fn keyed_refresh(
    accounts_url: &str,
    app_id: &str,
    refresh_token: &str,
    key: &str,
) -> Result<TokenResponse, Failure> {
    crate::ctx::check_url("Silicon Accounts", accounts_url)
        .map_err(|e| Failure::network(e.message))?;
    let http = http_client().map_err(Failure::network)?;
    let url = format!("{}/v1/oauth/token", accounts_url.trim_end_matches('/'));
    let form = [
        ("grant_type", "refresh_token"),
        ("refresh_token", refresh_token),
        ("client_id", app_id),
    ];
    let mut attempt = 0;
    loop {
        attempt += 1;
        let result = match http
            .post(&url)
            .header(IDEMPOTENCY_HEADER, key)
            .form(&form)
            .send()
            .await
        {
            Err(e) => Err(Failure::network(transport_message(&e))),
            Ok(resp) if resp.status().is_success() => {
                let body = resp
                    .bytes()
                    .await
                    .map_err(|e| Failure::network(transport_message(&e)))?;
                serde_json::from_slice::<TokenResponse>(&body).map_err(|e| Failure {
                    status: Some(200),
                    code: "bad_answer".into(),
                    message: format!("the refresh answer is not a token response ({e})"),
                    retry_after: None,
                })
            }
            Ok(resp) => {
                let status = resp.status().as_u16();
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.trim().parse::<u64>().ok())
                    .map(Duration::from_secs);
                let body = resp.bytes().await.unwrap_or_default();
                Err(Failure::from_answer(status, &body, retry_after))
            }
        };
        match result {
            Err(f) if f.worth_retrying() && attempt < REFRESH_ATTEMPTS => {
                let wait = f.retry_after.unwrap_or(Duration::from_secs(1));
                tokio::time::sleep(wait.min(Duration::from_secs(5))).await;
            }
            other => return other,
        }
    }
}

fn transport_message(e: &reqwest::Error) -> String {
    let mut message = e.to_string();
    let mut cause = std::error::Error::source(e);
    while let Some(c) = cause {
        let text = c.to_string();
        if !message.contains(&text) {
            message = format!("{message}: {text}");
        }
        cause = c.source();
    }
    message
}

/// Ends a sign-in at Silicon Accounts (RFC 7009 revoke with Stream's `client_id`).
pub async fn revoke(accounts_url: &str, app_id: &str, token: &str) -> CliResult<()> {
    let unreachable = |why: String| {
        CliError::new(
            "network",
            format!("Can't reach Silicon Accounts at {accounts_url} to end the sign-in: {why}."),
            "Check the connection; the sign-in can also be ended on the account site under Apps.",
        )
    };
    crate::ctx::check_url("Silicon Accounts", accounts_url)?;
    let http = http_client().map_err(unreachable)?;
    let url = format!("{}/v1/oauth/revoke", accounts_url.trim_end_matches('/'));
    let hint = if token.starts_with("sar_") {
        "refresh_token"
    } else {
        "access_token"
    };
    let resp = http
        .post(&url)
        .form(&[
            ("token", token),
            ("token_type_hint", hint),
            ("client_id", app_id),
        ])
        .send()
        .await
        .map_err(|e| unreachable(transport_message(&e)))?;
    if resp.status().is_success() {
        return Ok(());
    }
    let status = resp.status().as_u16();
    let body = resp.bytes().await.unwrap_or_default();
    let f = Failure::from_answer(status, &body, None);
    Err(CliError::new(
        "revoke_failed",
        format!(
            "Silicon Accounts refused to end the sign-in (HTTP {status}): {}",
            f.message
        ),
        "It was removed from this machine anyway; it can also be ended on the account site under Apps.",
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;

    pub(crate) fn sample() -> Session {
        Session {
            app_id: APP_ID.into(),
            access_token: "at".into(),
            refresh_token: Some("sar_x".into()),
            refresh_key: None,
            expires_at: NOW + 1800,
            refresh_expires_at: None,
            account: SessionAccount {
                uuid: "550e8400-e29b-41d4-a716-446655440000".into(),
                id: "si:alice".into(),
                kind: "silicon".into(),
                ..Default::default()
            },
            accounts_url: "http://127.0.0.1:9".into(),
            api_url: "http://127.0.0.1:8".into(),
            method: "slt".into(),
            signed_in_at: NOW,
        }
    }

    #[test]
    fn refreshes_two_minutes_before_expiry() {
        let s = sample();
        assert!(!s.needs_refresh(NOW));
        assert!(!s.needs_refresh(NOW + 1800 - 121));
        assert!(!s.needs_refresh(NOW + 1800 - 120));
        assert!(s.needs_refresh(NOW + 1800 - 119));
        assert!(s.needs_refresh(NOW + 1800 + 5));
        assert!(s.usable(NOW + 1800 - 11));
        assert!(!s.usable(NOW + 1800 - 10));
    }

    #[test]
    fn live_sessions_renew_before_expiry_without_spinning() {
        // A normal 30-minute token: two minutes before it expires.
        assert_eq!(renew_at(NOW + 1800, NOW), NOW + 1800 - 120);
        // Halfway for tokens shorter than twice the margin.
        assert_eq!(renew_at(NOW + 60, NOW), NOW + 30);
        assert_eq!(renew_at(NOW + 200, NOW), NOW + 100);
        // Due now, never in the past.
        assert_eq!(renew_at(NOW - 5, NOW), NOW);
        assert_eq!(renew_at(NOW, NOW), NOW);
        // Never later than the expiry itself.
        for left in [1, 30, 119, 120, 121, 239, 240, 241, 1800] {
            let at = renew_at(NOW + left, NOW);
            assert!(at >= NOW && at < NOW + left, "left {left}: {at}");
        }
    }

    #[test]
    fn knows_when_a_sign_in_ended() {
        let mut s = sample();
        assert!(!s.ended(NOW));
        s.refresh_expires_at = Some(NOW - 1);
        assert!(s.ended(NOW));
        let mut s = sample();
        s.refresh_token = None;
        assert!(!s.ended(NOW));
        assert!(s.ended(NOW + 1800));
    }

    fn tokens(json: Value) -> TokenResponse {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn a_refresh_rotates_and_clears_the_key() {
        let mut s = sample();
        s.refresh_key = Some("k1".into());
        s.apply_refresh(
            &tokens(serde_json::json!({"access_token":"at2","expires_in":1800,"refresh_token":"sar_y",
                "account":{"uuid":"550e8400-e29b-41d4-a716-446655440000","kind":"silicon","id":"si:alice2","display_name":"Alice"}})),
            NOW + 100,
        );
        assert_eq!(s.access_token, "at2");
        assert_eq!(s.refresh_token.as_deref(), Some("sar_y"));
        assert_eq!(s.refresh_key, None);
        assert_eq!(s.expires_at, NOW + 1900);
        assert_eq!(s.account.id, "si:alice2");
        assert_eq!(s.account.display_name, "Alice");
        // A recovered reply: expires_in is what is left, possibly 0.
        s.apply_refresh(
            &tokens(serde_json::json!({"access_token":"at3","expires_in":0})),
            NOW + 200,
        );
        assert_eq!(s.refresh_token.as_deref(), Some("sar_y"));
        assert!(!s.usable(NOW + 200));
    }

    #[test]
    fn saves_atomically_and_privately() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path().join(".stream"));
        assert!(store.load().unwrap().is_none());
        let mut s = sample();
        s.refresh_key = Some("key-1".into());
        store.save(&s).unwrap();
        let loaded = store.load().unwrap().unwrap();
        assert_eq!(loaded.account.id, "si:alice");
        assert_eq!(loaded.refresh_key.as_deref(), Some("key-1"));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(store.path()).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            let dir_mode = fs::metadata(store.path().parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
        }
        let leftovers: Vec<_> = fs::read_dir(store.path().parent().unwrap())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty());
        let debug = format!("{loaded:?}");
        assert!(debug.contains("si:alice"));
        assert!(
            !debug.contains("sar_x") && !debug.contains("\"at\""),
            "{debug}"
        );
        assert!(store.delete().unwrap());
        assert!(!store.delete().unwrap());
    }

    #[test]
    fn unreadable_sessions_say_so() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        fs::write(store.path(), "{not json").unwrap();
        assert_eq!(store.load().unwrap_err().code, "session_unreadable");
    }

    #[tokio::test]
    async fn adopts_tokens_another_process_refreshed() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let mut stale = sample();
        stale.expires_at = now() + 30;
        let mut fresh = sample();
        fresh.access_token = "at2".into();
        fresh.expires_at = now() + 1800;
        store.save(&fresh).unwrap();
        // Nothing listens at the Accounts URL: the fresh token on disk is adopted.
        let provider = Provider::new(store.clone(), Some(stale.clone()));
        assert_eq!(provider.valid_token().await.unwrap(), "at2");
        let provider = Provider::new(store.clone(), Some(stale.clone()));
        let (token, exp) = provider
            .token_expiring_after(stale.expires_at)
            .await
            .unwrap();
        assert_eq!((token.as_str(), exp), ("at2", fresh.expires_at));
        // A sign-in at another service is not adopted, even for the same account.
        fresh.api_url = "http://127.0.0.1:7".into();
        store.save(&fresh).unwrap();
        let provider = Provider::new(store, Some(stale));
        let e = provider.valid_token().await.unwrap_err();
        assert_eq!(e.exit, crate::error::exit::SIGNED_OUT);
        assert!(e.message.contains("sign-in changed"), "{}", e.message);
    }

    #[tokio::test]
    async fn passing_failures_keep_the_key_and_a_working_token() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let mut s = sample();
        s.expires_at = now() + 60; // due, but still usable
        s.accounts_url = "http://127.0.0.1:1".into(); // nothing listens there
        store.save(&s).unwrap();
        let provider = Provider::new(store.clone(), Some(s.clone()));
        assert_eq!(provider.valid_token().await.unwrap(), "at");
        // The key was saved before the request and kept after it failed.
        let key = store.load().unwrap().unwrap().refresh_key.unwrap();
        assert!(uuid::Uuid::try_parse(&key).is_ok());
        // The next try reuses it.
        let e = provider
            .token_expiring_after(s.expires_at)
            .await
            .unwrap_err();
        assert_eq!(e.code, "network");
        assert_eq!(
            store.load().unwrap().unwrap().refresh_key.as_deref(),
            Some(key.as_str())
        );
    }

    #[test]
    fn error_answers_are_read_in_both_shapes() {
        let f = Failure::from_answer(
            400,
            br#"{"error":"invalid_grant","error_description":"Reused."}"#,
            None,
        );
        assert_eq!(
            (f.code.as_str(), f.message.as_str()),
            ("invalid_grant", "Reused.")
        );
        let f = Failure::from_answer(
            409,
            br#"{"error":{"code":"refresh_in_progress","message":"Busy."}}"#,
            Some(Duration::from_secs(1)),
        );
        assert!(f.worth_retrying());
        assert_eq!(Failure::from_answer(502, b"", None).code, "network");
        assert_eq!(Failure::from_answer(418, b"teapot", None).code, "http_418");
    }
}
