//! Keeping a long-running command's sign-in fresh. Access tokens last minutes, but `listen` and
//! a streaming `send` (`tail -f app.log | silicon-stream send ROOM --stdin --lines`) can run for
//! days. A live QUIC session `reauth`s with a fresh token shortly before its token expires
//! ([`Renewer`]); `send --via http` takes a fresh token before a request once its token is due
//! ([`FreshClient`]). Fresh tokens come from the stored sign-in: refreshed, or adopted when
//! another `silicon-stream` process refreshed it first.

use std::sync::Arc;
use std::time::Duration;

use silicon_stream::{SessionHandle, StreamClient};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::error::{CliError, CliResult, exit};
use crate::output;
use crate::session::{Provider, USABLE_SECS, now, renew_at};

/// Wait after a failed renewal before trying again.
const RETRY: Duration = Duration::from_secs(15);
/// A fresh token must outlive the current one by at least this much (so clock skew can never
/// make the same token count as fresh).
const FRESHER_BY_SECS: i64 = 60;

/// Why a token wasn't renewed.
enum Problem {
    /// The command can't go on: the sign-in ended, or the token stops working before it
    /// could be renewed.
    Fatal(CliError),
    /// A passing failure (e.g. Silicon Accounts can't be reached right now): try again.
    Passing(String),
}

/// A token to replace one that expires at `exp` and stops working at `deadline` (unix
/// seconds).
async fn fresh_token(
    provider: &Provider,
    exp: i64,
    deadline: i64,
) -> Result<(String, i64), Problem> {
    match provider.token_expiring_after(exp + FRESHER_BY_SECS).await {
        Ok(fresh) => Ok(fresh),
        Err(e) if e.exit == exit::SIGNED_OUT || now() >= deadline => Err(Problem::Fatal(e)),
        Err(e) => Err(Problem::Passing(e.message)),
    }
}

fn retrying(json: bool, problem: &str, wait: Duration) {
    output::warn(
        json,
        &format!(
            "Couldn't renew the sign-in ({problem}); trying again in {} s.",
            wait.as_secs()
        ),
    );
}

/// Keeps a live session's sign-in fresh until it closes or this is dropped: about two minutes
/// before its token expires, gets a fresh token and sends `reauth`.
pub struct Renewer {
    task: JoinHandle<()>,
    fatal: mpsc::Receiver<CliError>,
}

impl Renewer {
    /// Starts renewing in a task. `json` picks how warnings are printed.
    pub fn start(provider: Arc<Provider>, handle: SessionHandle, json: bool) -> Self {
        let (tx, fatal) = mpsc::channel(1);
        let task = tokio::spawn(keep_signed_in(provider, handle, json, tx));
        Self { task, fatal }
    }

    /// Resolves with the error when the sign-in ended or can no longer be renewed in time;
    /// never resolves otherwise. Cancel-safe.
    pub async fn failed(&mut self) -> CliError {
        match self.fatal.recv().await {
            Some(e) => e,
            None => std::future::pending().await,
        }
    }
}

impl Drop for Renewer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The loop of a [`Renewer`]. A failed renewal is tried again every [`RETRY`] (with a
/// warning) until the server would end the session ([`TOKEN_GRACE`] after the token expires);
/// then, or when the sign-in ended, the error goes to `fatal`.
///
/// [`TOKEN_GRACE`]: silicon_stream::proto::TOKEN_GRACE
async fn keep_signed_in(
    provider: Arc<Provider>,
    handle: SessionHandle,
    json: bool,
    fatal: mpsc::Sender<CliError>,
) {
    let grace = silicon_stream::proto::TOKEN_GRACE.as_secs() as i64;
    loop {
        let exp = handle.token_expires_at().unix_timestamp();
        let wait = (renew_at(exp, now()) - now()).max(0) as u64;
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(wait)) => {}
            _ = handle.closed() => return,
        }
        let problem = match fresh_token(&provider, exp, exp + grace).await {
            Ok((token, _)) => match handle.reauth(token).await {
                Ok(new_exp) if new_exp.unix_timestamp() > exp => continue,
                Ok(_) => "Silicon Stream kept the old expiry".to_owned(),
                Err(_) if handle.is_closed() => return,
                Err(e) => e.message(),
            },
            Err(Problem::Fatal(e)) => {
                let _ = fatal.send(e).await;
                return;
            }
            Err(Problem::Passing(problem)) => problem,
        };
        retrying(json, &problem, RETRY);
        tokio::select! {
            _ = tokio::time::sleep(RETRY) => {}
            _ = handle.closed() => return,
        }
    }
}

/// The client `send --via http` sends each request with. Before a request, once its token is
/// due (when a live session's would be), it takes a fresh one; the HTTP connections are kept.
pub struct FreshClient {
    provider: Arc<Provider>,
    client: StreamClient,
    /// When the client's token expires (unix seconds).
    exp: i64,
    /// When to renew it, or try again.
    due: i64,
    json: bool,
}

impl FreshClient {
    /// `client` sends with a token that expires at `exp` (unix seconds).
    pub fn new(provider: Arc<Provider>, client: StreamClient, exp: i64, json: bool) -> Self {
        Self {
            due: renew_at(exp, now()),
            provider,
            client,
            exp,
            json,
        }
    }

    /// The client, with a fresh token when its token was due. Fails when the sign-in ended,
    /// or when the token stops working before it could be renewed.
    pub async fn get(&mut self) -> CliResult<&StreamClient> {
        if now() >= self.due {
            // A token this close to expiring may expire on its way (see Session::usable).
            let deadline = self.exp - USABLE_SECS;
            match fresh_token(&self.provider, self.exp, deadline).await {
                Ok((token, exp)) => {
                    self.client = self.client.with_access_token(token)?;
                    self.exp = exp;
                    self.due = renew_at(exp, now());
                }
                Err(Problem::Fatal(e)) => return Err(e),
                Err(Problem::Passing(problem)) => {
                    // Again before the old token stops working, so it is never sent expired.
                    let again = (now() + RETRY.as_secs() as i64).min(deadline);
                    retrying(
                        self.json,
                        &problem,
                        Duration::from_secs((again - now()).max(0) as u64),
                    );
                    self.due = again;
                }
            }
        }
        Ok(&self.client)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{Store, tests::sample};

    fn client(token: &str) -> StreamClient {
        StreamClient::builder()
            .api_url("http://127.0.0.1:9")
            .access_token(token)
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn an_http_send_takes_a_fresh_token_once_its_own_is_due() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        // Another process refreshed the stored sign-in: its token lasts 30 minutes. Nothing
        // listens at its Accounts URL, so it can only be adopted.
        let mut stored = sample();
        stored.access_token = "fresh".into();
        stored.expires_at = now() + 1800;
        store.save(&stored).unwrap();
        // This command sends with the token it started with, 100 s from expiring.
        let mut old = stored.clone();
        old.access_token = "old".into();
        old.expires_at = now() + 100;
        let provider = Arc::new(Provider::new(store, Some(old.clone())));
        let mut fresh = FreshClient::new(provider, client("old"), old.expires_at, false);

        // Not due yet (a short-lived token is renewed halfway).
        fresh.get().await.unwrap();
        assert_eq!(fresh.exp, old.expires_at);
        // Due: the next request goes with the fresh token.
        fresh.due = now();
        fresh.get().await.unwrap();
        assert_eq!(fresh.exp, stored.expires_at, "renewed before sending");
        assert!(
            fresh.due > now() + 1500,
            "not due again for almost 30 minutes"
        );
    }

    #[tokio::test]
    async fn an_http_send_keeps_a_working_token_while_accounts_is_away() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::new(dir.path());
        let mut s = sample();
        s.expires_at = now() + 60;
        s.accounts_url = "http://127.0.0.1:1".into(); // nothing listens there
        store.save(&s).unwrap();
        let provider = Arc::new(Provider::new(store, Some(s.clone())));
        let mut fresh = FreshClient::new(provider, client("at"), s.expires_at, false);
        fresh.due = now();
        // The refresh fails, but the token still works: it is sent, and renewed again before
        // it stops working.
        fresh.get().await.unwrap();
        assert_eq!(fresh.exp, s.expires_at);
        assert!(fresh.due > now() && fresh.due <= s.expires_at - USABLE_SECS);
        // Once it can't be renewed before it stops working, the send fails with why.
        fresh.exp = now() + USABLE_SECS;
        fresh.due = now();
        let e = fresh.get().await.err().unwrap();
        assert_eq!((e.code.as_str(), e.exit), ("network", exit::FAILURE), "{e}");
    }

    #[tokio::test]
    async fn an_http_send_stops_when_the_sign_in_ended() {
        let dir = tempfile::tempdir().unwrap();
        // Signed out meanwhile: nothing is stored any more.
        let store = Store::new(dir.path());
        let mut old = sample();
        old.expires_at = now() + 60;
        let provider = Arc::new(Provider::new(store, Some(old.clone())));
        let mut fresh = FreshClient::new(provider, client("at"), old.expires_at, false);
        fresh.due = now();
        let e = fresh.get().await.err().unwrap();
        assert_eq!(e.exit, exit::SIGNED_OUT, "{e}");
    }
}
