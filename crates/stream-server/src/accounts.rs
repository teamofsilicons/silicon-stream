//! Silicon Accounts: access-token verification against the cached keys and issuer (both read
//! from its `/.well-known/openid-configuration`), rule-entry resolution (id → uuid) and
//! current-id lookups (uuid → id), cached for five minutes.
//!
//! Pattern: `silicon-calc/crates/calc-api/src/accounts.rs`. Locks here are std locks held
//! only for map operations, never across an `.await`; JWKS fetches are serialized by an
//! async mutex so a burst of requests causes one fetch.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use anyhow::Context;
use futures::StreamExt;
use lru::LruCache;
use silicon_accounts_client::{
    AccountSummary, AccountsClient, Error as AccountsError, Jwks, TokenChecker,
    TokenCheckerOptions, TokenError, VerifyOptions, verify_access_token,
};
use silicon_stream_proto::AccountUuid as Uuid;
use silicon_stream_proto::{ACCOUNT_CACHE_TTL, AccountKind, AccountRef, AccountSelector};
use time::OffsetDateTime;

use crate::config::{AppSecret, Config, check_private};
use crate::sync::{lock, read, write};

const CACHE_CAPACITY: usize = 20_000;
/// A failed lookup is retried after this long (the stale value, if any, is shown meanwhile).
const FAILED_LOOKUP_TTL: Duration = Duration::from_secs(30);
/// Without any cached keys, a failed JWKS fetch is retried after this long.
const JWKS_RETRY_AFTER_FAILURE: Duration = Duration::from_secs(3);
const LOOKUP_CONCURRENCY: usize = 8;

/// A verified access token.
#[derive(Debug, Clone)]
pub struct Identity {
    /// The account (`id` as of when the token was issued).
    pub account: AccountRef,
    /// The token's `exp`.
    pub expires_at: OffsetDateTime,
    pub token: silicon_stream_proto::Token,
}

/// Why a token was not accepted.
#[derive(Debug, Clone, thiserror::Error)]
pub enum AuthError {
    /// The token is missing, malformed, expired, for another app or not signed by Accounts.
    #[error("{message}")]
    Invalid {
        /// What is wrong.
        message: String,
        /// What to do.
        hint: &'static str,
    },
    /// Silicon Accounts could not be asked.
    #[error("Silicon Stream can't reach Silicon Accounts to check the access token right now.")]
    Unavailable,
}

impl AuthError {
    fn invalid(message: impl Into<String>, hint: &'static str) -> Self {
        Self::Invalid {
            message: message.into(),
            hint,
        }
    }
}

/// Why a rule entry could not be resolved.
#[derive(Debug, Clone, thiserror::Error)]
pub enum LookupError {
    /// Silicon Accounts does not know it.
    #[error("unknown account")]
    Unknown,
    /// Silicon Accounts could not be asked.
    #[error("{0}")]
    Unavailable(String),
}

#[derive(Default)]
struct KeySet {
    /// What makes a token Silicon Accounts' own: the keys that sign it, and the issuer it names
    /// ([`Jwks::issuer`]). That is a name Accounts publishes, not the address it is called at.
    keys: Option<Arc<Jwks>>,
    fetched: Option<Instant>,
    failed: Option<Instant>,
}

#[derive(Clone)]
struct Cached {
    account: AccountRef,
    expires: Instant,
}

/// The Silicon Accounts side of the server.
pub struct Accounts {
    client: AccountsClient,
    http: reqwest::Client,
    app_id: String,
    secret: Option<AppSecret>,
    refetch_interval: Duration,
    jwks: RwLock<KeySet>,
    fetching: tokio::sync::Mutex<()>,
    by_uuid: Mutex<LruCache<Uuid, Cached>>,
    by_id: Mutex<LruCache<String, (Uuid, Instant)>>,
    /// Whether people are still signed in. One for the whole process: it asks Accounts once per
    /// token, and Accounts tells it about sign-outs. `None` without the app's secret.
    checker: Option<TokenChecker>,
}

impl Accounts {
    /// Builds the client for `SILICON_ACCOUNTS_BACKEND_URL`. No network call happens here: the
    /// issuer and keys are fetched on first use, so the server starts even when Accounts is
    /// unreachable.
    pub fn new(config: &Config) -> anyhow::Result<Self> {
        let client = AccountsClient::builder()
            .base_url(config.accounts())
            .user_agent(format!("silicon-stream-server/{}", crate::VERSION))
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(3))
            .max_retries(1)
            .build()
            .map_err(|e| anyhow::anyhow!("SILICON_ACCOUNTS_BACKEND_URL: {e}"))?;
        let app_id = config.accounts_app_id.trim().to_owned();
        let checker = config.accounts_app_secret.as_ref().map(|secret| {
            let options = TokenCheckerOptions {
                remember_for: config.remember_tokens_for,
                ..TokenCheckerOptions::default()
            };
            TokenChecker::with_options(client.clone(), &app_id, secret.expose(), options)
        });
        let capacity = NonZeroUsize::new(CACHE_CAPACITY).unwrap_or(NonZeroUsize::MIN);
        Ok(Self {
            client,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .connect_timeout(Duration::from_secs(3))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            app_id,
            secret: config.accounts_app_secret.clone(),
            refetch_interval: config.jwks_refetch_interval,
            jwks: RwLock::new(KeySet::default()),
            fetching: tokio::sync::Mutex::new(()),
            by_uuid: Mutex::new(LruCache::new(capacity)),
            by_id: Mutex::new(LruCache::new(capacity)),
            checker,
        })
    }

    /// Verifies an access token: EdDSA signature by a JWKS key, `exp`/`nbf`, `aud` = the app
    /// id and `iss` = the issuer Accounts publishes. An unknown key triggers one JWKS refetch
    /// (at most every 30 s, `jwks_refetch_interval`), which is how key rotation shows up.
    /// The person must also still be signed in, which the shared [`TokenChecker`] knows.
    pub async fn verify(&self, token: &str) -> Result<Identity, AuthError> {
        let token = token.trim();
        if token.is_empty() {
            return Err(AuthError::invalid(
                "No access token was given.",
                "Sign in to Silicon Accounts for the app `silicon-stream` and pass the access token.",
            ));
        }
        let keys = self.keys(false).await?;
        let fresh;
        let mut options = VerifyOptions::for_app(&self.app_id);
        options.leeway_seconds = 0;
        let claims = match verify_access_token(&keys, token, &options) {
            Ok(claims) => claims,
            Err(e) if is_key_problem(&e) => {
                fresh = self.keys(true).await?;
                if Arc::ptr_eq(&fresh, &keys) {
                    return Err(token_error(&e));
                }
                verify_access_token(&fresh, token, &options).map_err(|e| token_error(&e))?
            }
            Err(e) => return Err(token_error(&e)),
        };
        let bad_claims = |what: &str| {
            AuthError::invalid(
                format!("The access token's `{what}` claim is not valid."),
                "Pass the access token from Silicon Accounts exactly as received.",
            )
        };
        let uuid = Uuid::parse_str(&claims.sub).map_err(|_| bad_claims("sub"))?;
        let id = claims.id.unwrap_or_default().trim().to_ascii_lowercase();
        let kind = match claims.kind {
            Some(silicon_accounts_client::AccountKind::Silicon) => AccountKind::Silicon,
            Some(silicon_accounts_client::AccountKind::Carbon) => AccountKind::Carbon,
            None => AccountKind::from_id(&id).ok_or_else(|| bad_claims("kind"))?,
        };
        let expires_at =
            OffsetDateTime::from_unix_timestamp(claims.exp).map_err(|_| bad_claims("exp"))?;
        self.confirm(token, &claims.sub).await?;
        let account = AccountRef { uuid, id, kind };
        self.seed(&account);
        Ok(Identity {
            token: silicon_stream_proto::Token::new(token),
            account,
            expires_at,
        })
    }

    /// Makes sure the person is still signed in.
    async fn confirm(&self, token: &str, sub: &str) -> Result<(), AuthError> {
        let checker = self.checker.as_ref().ok_or(AuthError::Unavailable)?;
        // An error never says that the token is bad.
        let live = checker
            .check(token)
            .await
            .map_err(|_| AuthError::Unavailable)?;
        if !live.active
            || live.token_type.as_deref() != Some("access_token")
            || live.client_id.as_deref() != Some(&self.app_id)
            || live.sub.as_deref() != Some(sub)
        {
            return Err(AuthError::invalid(
                "Silicon Accounts did not confirm an active Stream access token.",
                "Renew the Stream access token or sign in again.",
            ));
        }
        Ok(())
    }

    pub(crate) fn app(&self) -> Result<silicon_accounts_client::AppClient<'_>, AuthError> {
        let secret = self.secret.as_ref().ok_or(AuthError::Unavailable)?;
        Ok(self.client.as_app(&self.app_id, secret.expose()))
    }

    /// Reads the issuer and signing keys Silicon Accounts publishes.
    async fn trusted(&self) -> anyhow::Result<Jwks> {
        let discovery = self.client.oidc_discovery().await?;
        let jwks_uri = url::Url::parse(&discovery.jwks_uri)?;
        check_private(&jwks_uri).with_context(|| format!("jwks_uri is {jwks_uri}"))?;
        let published: Jwks = self
            .http
            .get(jwks_uri)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(Jwks::new(discovery.issuer, published.keys))
    }

    async fn keys(&self, force: bool) -> Result<Arc<Jwks>, AuthError> {
        if !force && let Some(keys) = read(&self.jwks).keys.clone() {
            return Ok(keys);
        }
        let _one_fetch = self.fetching.lock().await;
        {
            let state = read(&self.jwks);
            match &state.keys {
                Some(keys) if !force => return Ok(keys.clone()),
                Some(keys)
                    if state
                        .fetched
                        .is_some_and(|t| t.elapsed() < self.refetch_interval) =>
                {
                    return Ok(keys.clone());
                }
                None if state
                    .failed
                    .is_some_and(|t| t.elapsed() < JWKS_RETRY_AFTER_FAILURE) =>
                {
                    return Err(AuthError::Unavailable);
                }
                _ => {}
            }
        }
        match self.trusted().await {
            Ok(trusted) => {
                let keys = Arc::new(trusted);
                let mut state = write(&self.jwks);
                state.keys = Some(keys.clone());
                state.fetched = Some(Instant::now());
                state.failed = None;
                tracing::debug!(
                    issuer = keys.issuer,
                    keys = keys.keys.len(),
                    "fetched the Silicon Accounts keys"
                );
                Ok(keys)
            }
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), "fetching the Silicon Accounts keys failed");
                let mut state = write(&self.jwks);
                state.failed = Some(Instant::now());
                // A failed forced refresh keeps the old keys (and the refetch interval).
                if let Some(keys) = state.keys.clone() {
                    state.fetched = Some(Instant::now());
                    return Ok(keys);
                }
                Err(AuthError::Unavailable)
            }
        }
    }

    /// Remembers what a verified token says about its account, unless a fresher lookup is
    /// cached.
    fn seed(&self, account: &AccountRef) {
        let now = Instant::now();
        let mut cache = lock(&self.by_uuid);
        if cache.get(&account.uuid).is_some_and(|c| c.expires > now) {
            return;
        }
        cache.put(
            account.uuid,
            Cached {
                account: account.clone(),
                expires: now + ACCOUNT_CACHE_TTL,
            },
        );
        drop(cache);
        if !account.id.is_empty() {
            lock(&self.by_id).put(account.id.clone(), (account.uuid, now + ACCOUNT_CACHE_TTL));
        }
    }

    fn remember(&self, account: &AccountRef) {
        let expires = Instant::now() + ACCOUNT_CACHE_TTL;
        lock(&self.by_uuid).put(
            account.uuid,
            Cached {
                account: account.clone(),
                expires,
            },
        );
        if !account.id.is_empty() {
            lock(&self.by_id).put(account.id.clone(), (account.uuid, expires));
        }
    }

    fn fresh(&self, uuid: &Uuid) -> Option<AccountRef> {
        let now = Instant::now();
        lock(&self.by_uuid)
            .get(uuid)
            .filter(|c| c.expires > now && !c.account.id.is_empty())
            .map(|c| c.account.clone())
    }

    /// Resolves a rule entry to an account. Uuids are checked too, so a typo in a uuid is an
    /// unknown account rather than a rule that silently matches nobody.
    pub async fn resolve(&self, selector: &AccountSelector) -> Result<AccountRef, LookupError> {
        let now = Instant::now();
        let cached_uuid = match selector {
            AccountSelector::Uuid(uuid) => Some(*uuid),
            AccountSelector::Id(id) => lock(&self.by_id)
                .get(id)
                .filter(|(_, expires)| *expires > now)
                .map(|(uuid, _)| *uuid),
        };
        if let Some(uuid) = cached_uuid
            && let Some(account) = self.fresh(&uuid)
        {
            return Ok(account);
        }
        let Some(secret) = &self.secret else {
            return Err(LookupError::Unavailable(format!(
                "This server has no ACCOUNTS_APP_SECRET, so it cannot look up {selector}; only accounts that already signed in here can be named."
            )));
        };
        let app = self
            .client
            .as_app(self.app_id.clone(), secret.expose().to_owned());
        let found = match selector {
            AccountSelector::Uuid(uuid) => app.lookup(&uuid.to_string()).await,
            AccountSelector::Id(id) => app.lookup_by_id(id).await,
        };
        match found {
            Ok(summary) => {
                let account = summary_ref(&summary).ok_or(LookupError::Unknown)?;
                self.remember(&account);
                Ok(account)
            }
            Err(e) if matches!(e.status(), Some(400 | 404 | 422)) => Err(LookupError::Unknown),
            Err(e) => {
                tracing::warn!(error = %e, account = %selector, "Silicon Accounts lookup failed");
                Err(LookupError::Unavailable(
                    "Silicon Stream can't look accounts up in Silicon Accounts right now."
                        .to_owned(),
                ))
            }
        }
    }

    /// The current ids of these accounts (deduplicated). Never fails: when Accounts can't be
    /// asked, the last known id is used, or `""` when none is known.
    pub async fn current(
        &self,
        accounts: impl IntoIterator<Item = (Uuid, AccountKind)>,
    ) -> HashMap<Uuid, AccountRef> {
        let now = Instant::now();
        let mut out = HashMap::new();
        let mut missing = HashSet::new();
        let mut misses = Vec::new();
        {
            let mut cache = lock(&self.by_uuid);
            for (uuid, kind) in accounts {
                if out.contains_key(&uuid) || !missing.insert(uuid) {
                    continue;
                }
                match cache.get(&uuid) {
                    Some(c) if c.expires > now => {
                        out.insert(uuid, c.account.clone());
                    }
                    stale => misses.push((uuid, kind, stale.map(|c| c.account.id.clone()))),
                }
            }
        }
        if misses.is_empty() {
            return out;
        }
        let Some(secret) = &self.secret else {
            for (uuid, kind, stale) in misses {
                let id = stale.unwrap_or_default();
                out.insert(uuid, AccountRef { uuid, id, kind });
            }
            return out;
        };
        let looked_up: Vec<_> = futures::stream::iter(misses)
            .map(|(uuid, kind, stale)| {
                let secret = secret.expose().to_owned();
                async move {
                    let app = self.client.as_app(self.app_id.clone(), secret);
                    let found = app.lookup(&uuid.to_string()).await;
                    (uuid, kind, stale, found)
                }
            })
            .buffer_unordered(LOOKUP_CONCURRENCY)
            .collect()
            .await;
        for (uuid, kind, stale, found) in looked_up {
            let account = match found.as_ref().ok().and_then(summary_ref) {
                Some(account) if account.uuid == uuid => {
                    self.remember(&account);
                    account
                }
                _ => {
                    if let Err(e) = &found
                        && !e.is_not_found()
                    {
                        tracing::warn!(error = %e, %uuid, "Silicon Accounts lookup failed");
                    }
                    let account = AccountRef {
                        uuid,
                        id: stale.unwrap_or_default(),
                        kind,
                    };
                    lock(&self.by_uuid).put(
                        uuid,
                        Cached {
                            account: account.clone(),
                            expires: Instant::now() + FAILED_LOOKUP_TTL,
                        },
                    );
                    account
                }
            };
            out.insert(uuid, account);
        }
        out
    }
}

fn summary_ref(summary: &AccountSummary) -> Option<AccountRef> {
    let uuid = Uuid::parse_str(summary.uuid.trim()).ok()?;
    let id = summary.id.trim().to_ascii_lowercase();
    if id.is_empty() || summary.status == "deleted" {
        return None;
    }
    let kind = match summary.kind {
        silicon_accounts_client::AccountKind::Silicon => AccountKind::Silicon,
        silicon_accounts_client::AccountKind::Carbon => AccountKind::Carbon,
    };
    Some(AccountRef { uuid, id, kind })
}

fn is_key_problem(e: &AccountsError) -> bool {
    matches!(
        e,
        AccountsError::Token(
            TokenError::UnknownKey { .. } | TokenError::BadSignature | TokenError::InvalidKey(_)
        )
    )
}

fn token_error(e: &AccountsError) -> AuthError {
    match e {
        AccountsError::Token(t) => AuthError::invalid(t.message(), t.hint()),
        other => AuthError::invalid(
            format!("The access token could not be checked: {other}"),
            "Pass a Silicon Accounts access token for the app `silicon-stream`.",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The connection on which Accounts tells about sign-outs stays open for long, so it must not
    /// be readable later either.
    #[tokio::test]
    async fn sign_outs_arrive_over_a_post_quantum_connection() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config = Config {
            accounts_backend_url: format!("https://{}", listener.local_addr().unwrap()),
            accounts_app_secret: Some(AppSecret::new("sa_app_test_secret")),
            ..Config::default()
        };
        let accounts = Accounts::new(&config).unwrap();
        // Not a token, so nothing but the sign-outs is asked for.
        let answer = accounts.checker.as_ref().unwrap().check("x").await.unwrap();
        assert!(!answer.active);
        let offered = tokio::task::spawn_blocking(move || {
            let (mut connection, _) = listener.accept().unwrap();
            let mut acceptor = rustls::server::Acceptor::default();
            loop {
                acceptor.read_tls(&mut connection).unwrap();
                if let Some(accepted) = acceptor.accept().map_err(|(e, _)| e).unwrap() {
                    return accepted.client_hello().named_groups().unwrap().to_vec();
                }
            }
        });
        let offered = tokio::time::timeout(Duration::from_secs(5), offered).await;
        assert_eq!(
            offered.unwrap().unwrap()[0],
            rustls::NamedGroup::X25519MLKEM768
        );
    }
}
