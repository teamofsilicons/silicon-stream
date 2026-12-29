//! codex-live: watch Codex work, live, from the moment you send a message to the moment the
//! turn completes.
//!
//! ```text
//!  browser ──WebSocket──▶ Silicon Stream room "codex-live" ◀──QUIC── this bridge ──▶ omni ──▶ Codex
//!          "prompt" track ─────────────────────────────────────▶ (prompt)
//!          ◀──────────────────────────────────────────────────── "codex" track (every event)
//! ```
//!
//! The bridge signs in to Silicon Accounts as one Silicon, owns a private room, and is a member
//! of it. The page it serves joins the same room over Stream's WebSocket transport with a token
//! of the same Silicon. A frame on the page's `prompt` track becomes a Codex turn through
//! silicon omni; every omni event of that turn goes back on the bridge's `codex` track as one
//! JSON frame. Nothing is stored anywhere along the way.
//!
//! Demo only: the page gets the bridge's access token from `GET /config`, so the bridge listens
//! on loopback only and checks the `Host` header.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use silicon_accounts_client::{AccountsClient, TokenResponse};
use silicon_omni::Ask;
use silicon_omni::raw::{Client, OpenOptions};
use silicon_stream::{
    CreateRoom, Event, JoinOptions, Mode, Rule, RuleSpec, StreamClient, UpdateRoom, Uuid,
};
use tokio::sync::{mpsc, watch};

/// The Silicon Accounts app id (ACCOUNTS_APP_ID overrides it, for a local stack that registered
/// the app under another id).
const DEFAULT_APP_ID: &str = "silicon-stream";
const ROOM_NAME: &str = "codex-live";
const PROMPT_TRACK: &str = "prompt";
const CODEX_TRACK: &str = "codex";
const CODEX: &str = "codex-app-server";
/// Tool output beyond this is cut, so one event stays well under a 1 MiB frame.
const RESULT_LIMIT: usize = 200 * 1024;
/// Renew the access token this long before it expires.
const RENEW_BEFORE: Duration = Duration::from_secs(5 * 60);

struct Config {
    app_id: String,
    api_url: String,
    ca_cert: Option<PathBuf>,
    accounts_url: String,
    /// The bridge's si:id and STK: how it signs in, and signs in again if a refresh fails.
    /// Without them it signs in once with a short-lived token read from stdin (`--slt-stdin`)
    /// and then lives on refreshes.
    silicon: Option<String>,
    stk: Option<String>,
    /// Who besides the bridge may join its room (and so watch Codex and message it).
    viewers: Vec<String>,
    addr: SocketAddr,
    codex_key: String,
    codex_cwd: PathBuf,
}

impl Config {
    fn from_env() -> Result<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        let silicon = var("ACCOUNTS_SILICON");
        let stk = var("ACCOUNTS_STK");
        if stk.is_some() && silicon.is_none() {
            bail!("ACCOUNTS_STK is set without ACCOUNTS_SILICON (the bridge's si:id)");
        }
        let viewers = var("STREAM_VIEWERS")
            .map(|list| {
                list.split(',')
                    .map(|id| id.trim().to_owned())
                    .filter(|id| !id.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let addr: SocketAddr = var("DEMO_ADDR")
            .unwrap_or_else(|| "127.0.0.1:8790".into())
            .parse()
            .context("DEMO_ADDR must be ip:port")?;
        if !addr.ip().is_loopback() {
            bail!("DEMO_ADDR must be a loopback address: the page hands out a sign-in token");
        }
        let home = var("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        Ok(Self {
            app_id: var("ACCOUNTS_APP_ID").unwrap_or_else(|| DEFAULT_APP_ID.into()),
            api_url: var("SILICON_STREAM_BACKEND_URL")
                .unwrap_or_else(|| "http://127.0.0.1:8780".into()),
            ca_cert: var("STREAM_CA_CERT").map(PathBuf::from),
            accounts_url: var("SILICON_ACCOUNTS_BACKEND_URL")
                .unwrap_or_else(|| silicon_stream::proto::endpoints::ACCOUNTS_BACKEND_URL.into()),
            silicon,
            stk,
            viewers,
            addr,
            codex_key: var("CODEX_KEY").unwrap_or_else(|| "fast".into()),
            codex_cwd: var("CODEX_CWD")
                .map(PathBuf::from)
                .unwrap_or_else(|| home.join(".omni/cwd/codex-live")),
        })
    }

    fn stream(&self, token: &str) -> Result<StreamClient> {
        let mut builder = StreamClient::builder()
            .api_url(&self.api_url)
            .access_token(token)
            .user_agent("codex-live");
        if let Some(path) = &self.ca_cert {
            builder = builder.ca_cert_path(path);
        }
        Ok(builder.build()?)
    }

    fn ws_url(&self, room: Uuid) -> String {
        let base = self.api_url.trim_end_matches('/');
        let base = base
            .strip_prefix("https://")
            .map(|rest| format!("wss://{rest}"))
            .or_else(|| {
                base.strip_prefix("http://")
                    .map(|rest| format!("ws://{rest}"))
            })
            .unwrap_or_else(|| base.to_owned());
        format!("{base}/v1/rooms/{room}/ws")
    }
}

/// The sign-in the bridge holds for the app `silicon-stream`.
struct SignIn {
    access: String,
    refresh: Option<String>,
    expires_in: Duration,
}

impl From<TokenResponse> for SignIn {
    fn from(t: TokenResponse) -> Self {
        Self {
            access: t.access_token.expose().to_owned(),
            refresh: t.refresh_token.map(|r| r.expose().to_owned()),
            expires_in: Duration::from_secs(t.expires_in),
        }
    }
}

/// Silicon sign-in: si:id + STK → a short-lived token for `silicon-stream` → its tokens.
async fn sign_in(accounts: &AccountsClient, cfg: &Config) -> Result<SignIn> {
    let (Some(silicon), Some(stk)) = (&cfg.silicon, &cfg.stk) else {
        bail!(
            "the sign-in cannot be renewed: no ACCOUNTS_SILICON/ACCOUNTS_STK to sign in again with (start the bridge again with a fresh --slt-stdin)"
        );
    };
    let first = accounts
        .silicon_login(silicon, stk, Some("codex-live demo"))
        .await
        .context("signing in to Silicon Accounts")?;
    let minted = accounts
        .with_token(first.access_token.expose())
        .short_lived_token(&cfg.app_id)
        .await;
    // That first sign-in only mints the short-lived token: end it whatever happened.
    let first = first.refresh_token.unwrap_or(first.access_token);
    let _ = accounts.revoke_first_party(first.expose()).await;
    let slt = minted.context("getting a short-lived token for Silicon Stream")?;
    let tokens = accounts
        .exchange_slt_public_client(&cfg.app_id, slt.slt.expose())
        .await
        .context("exchanging the short-lived token")?;
    Ok(tokens.into())
}

/// Keeps the sign-in fresh: refreshes before expiry (signs in again if that fails) and
/// publishes each new access token.
async fn keep_signed_in(
    accounts: AccountsClient,
    cfg: Arc<Config>,
    mut current: SignIn,
    out: watch::Sender<String>,
) {
    loop {
        tokio::time::sleep(
            current
                .expires_in
                .saturating_sub(RENEW_BEFORE)
                .max(Duration::from_secs(30)),
        )
        .await;
        let refreshed = match &current.refresh {
            Some(r) => accounts
                .refresh_app_public_client(&cfg.app_id, r)
                .await
                .map(SignIn::from)
                .ok(),
            None => None,
        };
        let next = match refreshed {
            Some(next) => Ok(next),
            None => sign_in(&accounts, &cfg).await,
        };
        match next {
            Ok(next) => {
                current = next;
                let _ = out.send(current.access.clone());
                log("renewed the sign-in");
            }
            Err(e) => {
                log(&format!(
                    "renewing the sign-in failed, retrying in 30 s: {e:#}"
                ));
                current.expires_in = RENEW_BEFORE + Duration::from_secs(30);
            }
        }
    }
}

/// What a newly joined page should know before the next turn.
#[derive(Default)]
struct Status {
    busy: bool,
    model: String,
    session: String,
}

/// A short-lived token for the app `silicon-stream`, piped in (`silicon-accounts login --app silicon-stream -q |
/// codex-live --slt-stdin`): exchanged once, never stored.
async fn sign_in_with_slt(accounts: &AccountsClient, cfg: &Config, slt: &str) -> Result<SignIn> {
    let tokens = accounts
        .exchange_slt_public_client(&cfg.app_id, slt)
        .await
        .context("exchanging the short-lived token from stdin")?;
    Ok(tokens.into())
}

fn main() -> Result<()> {
    let cfg = Config::from_env()?;
    let slt = if std::env::args().any(|a| a == "--slt-stdin") {
        let mut line = String::new();
        std::io::stdin()
            .read_line(&mut line)
            .context("reading the short-lived token from stdin")?;
        let slt = line.trim().to_owned();
        if slt.is_empty() {
            bail!("--slt-stdin: stdin held no short-lived token");
        }
        Some(slt)
    } else {
        if cfg.stk.is_none() {
            bail!(
                "no way to sign in: set ACCOUNTS_SILICON and ACCOUNTS_STK, or pipe a short-lived token for the app silicon-stream into --slt-stdin"
            );
        }
        None
    };
    // The STK stays in memory only. Nothing this process starts (the omni daemon, and through
    // it Codex, which runs shell commands whose output is streamed) may inherit it.
    // SAFETY: no other thread exists yet: the async runtime is built below.
    unsafe { std::env::remove_var("ACCOUNTS_STK") };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(run(Arc::new(cfg), slt))
}

/// The join rule the room should have: the bridge alone, or it and STREAM_VIEWERS.
fn join_rule(cfg: &Config) -> RuleSpec {
    if cfg.viewers.is_empty() {
        Rule::owner_only()
    } else {
        Rule::only(cfg.viewers.clone())
    }
}

async fn run(cfg: Arc<Config>, slt: Option<String>) -> Result<()> {
    let accounts = AccountsClient::builder()
        .base_url(&cfg.accounts_url)
        .user_agent("codex-live")
        .build()?;
    let first = match &slt {
        Some(slt) => sign_in_with_slt(&accounts, &cfg, slt).await?,
        None => sign_in(&accounts, &cfg).await?,
    };
    let client = cfg.stream(&first.access)?;
    let me = client
        .me()
        .await
        .context("asking Silicon Stream who we are")?;
    let room = match client
        .list_rooms()
        .await?
        .into_iter()
        .find(|r| r.name == ROOM_NAME)
    {
        Some(room) => {
            // Keep the join rule in step with STREAM_VIEWERS (it applies live).
            let want: Vec<&str> = cfg.viewers.iter().map(String::as_str).collect();
            let have: Vec<&str> = match &room.join {
                Rule::Only { accounts } => accounts.iter().map(|a| a.id.as_str()).collect(),
                _ => vec!["(not only)"],
            };
            let same = want.len() == have.len() && want.iter().all(|id| have.contains(id));
            if same {
                room
            } else {
                client
                    .update_room(
                        room.id,
                        &UpdateRoom {
                            name: None,
                            join: Some(join_rule(&cfg)),
                            send: None,
                        },
                    )
                    .await
                    .context("setting the room's join rule to STREAM_VIEWERS")?
            }
        }
        None => {
            client
                .create_room(&CreateRoom {
                    name: Some(ROOM_NAME.into()),
                    join: Some(join_rule(&cfg)),
                    send: None,
                })
                .await?
        }
    };
    log(&format!(
        "signed in as {}; room {} ({}); who may join: {}",
        me.id,
        room.id,
        room.name,
        if cfg.viewers.is_empty() {
            "only the bridge".to_owned()
        } else {
            format!("the bridge and {}", cfg.viewers.join(", "))
        }
    ));

    let (token_tx, token_rx) = watch::channel(first.access.clone());
    tokio::spawn(keep_signed_in(
        accounts.clone(),
        cfg.clone(),
        first,
        token_tx,
    ));

    let status = Arc::new(Mutex::new(Status::default()));
    let (prompt_tx, prompt_rx) = std_mpsc::channel::<String>();
    let (event_tx, event_rx) = mpsc::channel::<Value>(1024);
    {
        let (cfg, status) = (cfg.clone(), status.clone());
        std::thread::spawn(move || codex_worker(&cfg, prompt_rx, event_tx, status));
    }

    let web = Web {
        room: room.id,
        ws_url: cfg.ws_url(room.id),
        account: me.id.clone(),
        token: token_rx.clone(),
        port: cfg.addr.port(),
    };
    let app = Router::new()
        .route("/", get(page))
        .route("/config", get(config))
        .with_state(web);
    let listener = tokio::net::TcpListener::bind(cfg.addr)
        .await
        .with_context(|| format!("binding {}", cfg.addr))?;
    log(&format!("open http://{}/", cfg.addr));
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, app).await {
            log(&format!("the web server stopped: {e}"));
        }
    });

    tokio::select! {
        () = relay(&cfg, room.id, prompt_tx, event_rx, token_rx, status) => {}
        _ = tokio::signal::ctrl_c() => log("stopping"),
    }
    Ok(())
}

/// The bridge's life in the room: forwards prompts to Codex and Codex's events to the room.
/// Rejoins after any disconnect (a server restart, say); frames sent meanwhile are gone, as
/// Silicon Stream stores nothing.
async fn relay(
    cfg: &Config,
    room: Uuid,
    prompts: std_mpsc::Sender<String>,
    mut events: mpsc::Receiver<Value>,
    mut token: watch::Receiver<String>,
    status: Arc<Mutex<Status>>,
) {
    loop {
        let joined = async {
            let client = cfg.stream(&token.borrow_and_update())?;
            let options = JoinOptions {
                client_name: Some("codex-live bridge".into()),
                ..Default::default()
            };
            let session = client.join(room, options).await?;
            let track = session
                .open_track(CODEX_TRACK, Mode::Reliable, "application/json")
                .await?;
            anyhow::Ok((session, track))
        }
        .await;
        let (mut session, track) = match joined {
            Ok(joined) => joined,
            Err(e) => {
                log(&format!("joining the room failed, retrying: {e:#}"));
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };
        log("in the room, waiting for messages");
        loop {
            tokio::select! {
                event = session.next_event() => match event {
                    Some(Event::Frame { track: from, payload, .. }) if from.name == PROMPT_TRACK => {
                        let text = String::from_utf8_lossy(&payload).trim().to_owned();
                        if text.is_empty() {
                            continue;
                        }
                        let note = json!({"kind": "received", "text": text, "from": from.sender.id});
                        let _ = track.send(note.to_string()).await;
                        if prompts.send(text).is_err() {
                            return;
                        }
                    }
                    Some(Event::MemberJoined(member)) => {
                        let note = {
                            let s = status.lock().unwrap_or_else(|p| p.into_inner());
                            json!({"kind": "status", "busy": s.busy, "model": s.model, "session": s.session,
                                   "provider": CODEX, "key": cfg.codex_key, "cwd": cfg.codex_cwd, "joined": member.id})
                        };
                        let _ = track.send(note.to_string()).await;
                    }
                    Some(Event::Kicked { reason, message }) => {
                        log(&format!("kicked ({reason}): {message}"));
                        break;
                    }
                    Some(Event::Closed(reason)) => {
                        log(&format!("session closed: {reason}"));
                        break;
                    }
                    None => break,
                    Some(_) => {}
                },
                Some(event) = events.recv() => {
                    if let Err(e) = track.send(event.to_string()).await {
                        log(&format!("sending to the room failed: {e}"));
                        break;
                    }
                }
                Ok(()) = token.changed() => {
                    let fresh = token.borrow_and_update().clone();
                    if let Err(e) = session.reauth(fresh).await {
                        log(&format!("reauth failed: {e}"));
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Runs on its own thread (omni's client is synchronous): one omni conversation with Codex.
/// Prompts become turns (or land mid-turn, which omni injects); every event goes out.
fn codex_worker(
    cfg: &Config,
    prompts: std_mpsc::Receiver<String>,
    out: mpsc::Sender<Value>,
    status: Arc<Mutex<Status>>,
) {
    let session = format!("codex-live-{}", unix_now());
    status.lock().unwrap_or_else(|p| p.into_inner()).session = session.clone();
    loop {
        match converse(cfg, &session, &prompts, &out, &status) {
            Ok(()) => return,
            Err(e) => {
                status.lock().unwrap_or_else(|p| p.into_inner()).busy = false;
                let _ =
                    out.blocking_send(json!({"kind": "error", "message": format!("omni: {e}")}));
                log(&format!("omni failed, reconnecting in 3 s: {e}"));
                std::thread::sleep(Duration::from_secs(3));
            }
        }
    }
}

fn converse(
    cfg: &Config,
    session: &str,
    prompts: &std_mpsc::Receiver<String>,
    out: &mpsc::Sender<Value>,
    status: &Mutex<Status>,
) -> Result<()> {
    std::fs::create_dir_all(&cfg.codex_cwd)
        .with_context(|| format!("creating {}", cfg.codex_cwd.display()))?;
    // Opened the way the omni CLI opens: the folder is offered for the new session (not a
    // mid-session `cwd` change, which asks omni to move a running session), the model is a
    // setting applied before Codex launches, and only events from now on are wanted.
    let client = Client::connect()?;
    let options = OpenOptions::new(session)
        .from_seq(-1)
        .providers([CODEX])
        .cwd(cfg.codex_cwd.to_string_lossy())
        .setting("model", serde_json::to_value(Ask::key(&cfg.codex_key))?);
    let omni = client.open(options)?;
    for _ in 0..omni.opened().replayed {
        omni.recv()?;
    }
    log(&format!(
        "omni session {session}: Codex ({}) in {}",
        cfg.codex_key,
        cfg.codex_cwd.display()
    ));
    loop {
        loop {
            match prompts.try_recv() {
                Ok(text) => {
                    if !omni.send(&text)? {
                        let _ = out.blocking_send(
                            json!({"kind": "error", "message": "omni did not accept the message"}),
                        );
                    }
                }
                Err(std_mpsc::TryRecvError::Empty) => break,
                Err(std_mpsc::TryRecvError::Disconnected) => return Ok(()),
            }
        }
        let Some(frame) = omni.recv_timeout(Duration::from_millis(50))? else {
            continue;
        };
        if let Some(snapshot) = &frame.snapshot {
            let mut s = status.lock().unwrap_or_else(|p| p.into_inner());
            s.busy = snapshot.status == "busy";
            if !snapshot.model.is_empty() {
                s.model = snapshot.model.clone();
            }
        }
        let Some(event) = frame.event else { continue };
        let mut event = serde_json::to_value(&event)?;
        trim(&mut event);
        if out
            .blocking_send(json!({"kind": "event", "event": event}))
            .is_err()
        {
            return Ok(());
        }
    }
}

/// Drops provider bookkeeping and cuts huge tool output (a cut result becomes text).
fn trim(event: &mut Value) {
    let Some(map) = event.as_object_mut() else {
        return;
    };
    map.remove("native");
    let Some(result) = map.get_mut("result") else {
        return;
    };
    let text = match &mut *result {
        Value::String(s) if s.len() > RESULT_LIMIT => std::mem::take(s),
        Value::String(_) | Value::Null => return,
        other => {
            let text = other.to_string();
            if text.len() <= RESULT_LIMIT {
                return;
            }
            text
        }
    };
    let mut cut = RESULT_LIMIT;
    while !text.is_char_boundary(cut) {
        cut -= 1;
    }
    *result = Value::String(format!(
        "{}\n… ({} more bytes not shown)",
        &text[..cut],
        text.len() - cut
    ));
}

#[derive(Clone)]
struct Web {
    room: Uuid,
    ws_url: String,
    account: String,
    token: watch::Receiver<String>,
    port: u16,
}

async fn page() -> Html<&'static str> {
    Html(include_str!("../web/index.html"))
}

/// The room and a token for the page. Only for this machine: the Host header must name the
/// loopback address the bridge listens on, which stops DNS-rebinding pages from reading it.
async fn config(State(web): State<Web>, headers: HeaderMap) -> Response {
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    let allowed = [
        format!("127.0.0.1:{}", web.port),
        format!("localhost:{}", web.port),
        format!("[::1]:{}", web.port),
    ];
    if !allowed.iter().any(|a| a == host) {
        return (
            StatusCode::FORBIDDEN,
            "open this page at http://127.0.0.1 or localhost",
        )
            .into_response();
    }
    let token = web.token.borrow().clone();
    (
        [(header::CACHE_CONTROL, "no-store")],
        axum::Json(
            json!({"room": web.room, "ws_url": web.ws_url, "token": token, "account": web.account}),
        ),
    )
        .into_response()
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn log(message: &str) {
    eprintln!("codex-live: {message}");
}
