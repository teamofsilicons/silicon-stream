//! Server configuration: environment variables and the matching command-line flags
//! (`docs/DESIGN.md` §5). Flags win over the environment.

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use anyhow::Context;
use clap::builder::BoolishValueParser;
use clap::{ArgAction, Parser};
use silicon_stream_proto::endpoints::{
    ACCOUNTS_BACKEND_URL, CONTACTS_BACKEND_URL, ORGANIZATIONS_BACKEND_URL, STREAM_URL,
};
use silicon_stream_proto::{
    APP_ID, DEFAULT_LOSSY_QUEUE_BYTES, DEFAULT_LOSSY_QUEUE_FRAMES, DEFAULT_MAX_CONNECTIONS,
    DEFAULT_MAX_FRAME_BYTES, DEFAULT_MAX_MEMBERS, DEFAULT_MAX_ROOMS_PER_OWNER,
    DEFAULT_MAX_SESSIONS_PER_ACCOUNT, DEFAULT_MAX_TRACKS_PER_SESSION, DEFAULT_PUBLIC_QUIC_HOST,
    DEFAULT_RELIABLE_QUEUE_BYTES, HELLO_TIMEOUT, HTTP_TRACK_IDLE, IDLE_TIMEOUT,
    JWKS_REFETCH_MIN_INTERVAL, KEEP_ALIVE_INTERVAL, MAX_FRAME_BYTES_CEILING, ServerLimits,
    TOKEN_GRACE,
};

use crate::db::DatabaseUrl;
use crate::proof::CopySecret;

/// How long a QUIC listener may withhold the stream credit the server needs to open a
/// reliable track's stream before it is kicked `too_slow`.
pub const UNI_STREAM_TIMEOUT: Duration = Duration::from_secs(10);
/// How long an HTTP client has to send a request head, from its first byte. A new connection has
/// that long from the start.
pub const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// How long an HTTP connection may be quiet between two requests. Longer than the load balancer
/// keeps it (900 s): otherwise a request can be on its way while the server closes the connection,
/// and the load balancer answers it with 502.
pub const HTTP_QUIET_TIMEOUT: Duration = Duration::from_secs(910);
/// How long an HTTP request body may take to arrive in full.
pub const HTTP_BODY_TIMEOUT: Duration = Duration::from_secs(30);
/// Most plain HTTP connections open at once (WebSocket sessions count toward
/// `STREAM_MAX_CONNECTIONS` instead, once upgraded).
pub const MAX_HTTP_CONNECTIONS: u32 = 10_000;

/// Most connections one copy opens to Postgres.
pub const DEFAULT_DATABASE_CONNECTIONS: u32 = 5;
/// How long a copy owns its rooms after a renewal.
pub const DEFAULT_OWNERSHIP: Duration = Duration::from_secs(8);
/// How long a stopping copy waits for rooms with an open track.
pub const DEFAULT_DRAIN: Duration = Duration::from_secs(600);
/// How long rooms stand still without Postgres before they are closed.
pub const DATABASE_LOST_AFTER: Duration = Duration::from_secs(180);
/// How long a copy keeps a room that nobody is in.
pub const EMPTY_ROOM_KEPT: Duration = Duration::from_secs(60);

fn seconds(text: &str) -> Result<Duration, String> {
    let seconds = text.trim().parse::<f64>().map_err(|e| e.to_string())?;
    Duration::try_from_secs_f64(seconds).map_err(|e| e.to_string())
}

fn on_or_off(text: &str) -> Result<bool, String> {
    match text.trim() {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err("it must be on or off".to_owned()),
    }
}

/// The Silicon Accounts app secret. `Debug` never shows it.
#[derive(Clone, PartialEq, Eq)]
pub struct AppSecret(String);

impl AppSecret {
    /// Wraps a secret.
    pub fn new(secret: impl Into<String>) -> Self {
        Self(secret.into())
    }

    /// The secret text. Do not log it.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for AppSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AppSecret(<redacted>)")
    }
}

impl FromStr for AppSecret {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(Self(s.trim().to_owned()))
    }
}

/// Everything the server needs to run. Build it with [`Config::parse`] (env + flags) or
/// start from [`Config::default`] (tests).
#[derive(Debug, Clone, Parser)]
#[command(
    name = "stream-server",
    version,
    about = "Silicon Stream relay server: QUIC, WebSocket and HTTP (see docs/DESIGN.md)"
)]
pub struct Config {
    /// HTTP API and WebSocket listen address.
    #[arg(long, env = "STREAM_HTTP_ADDR", default_value = silicon_stream_proto::DEFAULT_HTTP_ADDR)]
    pub http_addr: SocketAddr,

    /// QUIC, on or off. Off: no UDP port is open, people use the WebSocket, and the settings for
    /// QUIC (address, public host and port, certificate and key) are not needed.
    #[arg(long, env = "STREAM_QUIC", default_value = "on", action = ArgAction::Set, value_parser = on_or_off)]
    pub quic: bool,

    /// QUIC (UDP) listen address.
    #[arg(long, env = "STREAM_QUIC_ADDR", default_value = silicon_stream_proto::DEFAULT_QUIC_ADDR)]
    pub quic_addr: SocketAddr,

    /// QUIC host advertised in `GET /v1/meta` (also the TLS server name clients use).
    #[arg(long, env = "STREAM_PUBLIC_QUIC_HOST", default_value = DEFAULT_PUBLIC_QUIC_HOST)]
    pub public_quic_host: String,

    /// QUIC port advertised in `GET /v1/meta` (default: the bound port).
    #[arg(long, env = "STREAM_PUBLIC_QUIC_PORT")]
    pub public_quic_port: Option<u16>,

    /// TLS certificate chain (PEM).
    #[arg(long, env = "STREAM_TLS_CERT", requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,

    /// TLS private key (PEM).
    #[arg(long, env = "STREAM_TLS_KEY", requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,

    /// Development mode: without a certificate, generate a self-signed one.
    #[arg(long, env = "STREAM_DEV", action = ArgAction::SetTrue, value_parser = BoolishValueParser::new())]
    pub dev: bool,

    /// Where development mode writes its self-signed certificate (PEM).
    #[arg(
        long,
        env = "STREAM_DEV_CERT_OUT",
        default_value = "./stream-dev-cert.pem"
    )]
    pub dev_cert_out: PathBuf,

    /// Postgres, where rooms are kept: postgres://user:password@host/database. Only
    /// development mode runs without it, with rooms in memory.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub database_url: Option<DatabaseUrl>,

    /// Most connections to Postgres.
    #[arg(long, env = "STREAM_DATABASE_CONNECTIONS", default_value_t = DEFAULT_DATABASE_CONNECTIONS)]
    pub database_connections: u32,

    /// The secret with which copies of the server prove to each other that they are copies: at
    /// least 32 random characters, the same for all of them. Two values with a comma between
    /// them while it is being changed: the first one signs, both are accepted.
    #[arg(long, env = "STREAM_COPY_SECRET", hide_env_values = true)]
    pub copy_secret: Option<CopySecret>,

    /// This copy's own address inside the cluster, where the other copies reach it.
    #[arg(long, env = "POD_IP")]
    pub pod_ip: Option<IpAddr>,

    /// How long a copy owns its rooms after it last heard from Postgres, in seconds. It renews
    /// that four times as often. If it dies, its rooms start on another copy after this time.
    #[arg(long, env = "STREAM_OWNERSHIP_SECONDS", default_value = "8", value_parser = seconds)]
    pub ownership: Duration,

    /// How long a stopping copy waits for rooms with an open track, in seconds. Without another
    /// copy that could take its rooms it does not wait at all.
    #[arg(long, env = "STREAM_DRAIN_SECONDS", default_value = "600", value_parser = seconds)]
    pub drain: Duration,

    /// How long rooms stand still without Postgres before everybody has to connect again.
    #[arg(skip = DATABASE_LOST_AFTER)]
    pub database_lost_after: Duration,

    /// How long a copy keeps a room that nobody is in.
    #[arg(skip = EMPTY_ROOM_KEPT)]
    pub empty_room_kept: Duration,

    /// Silicon Accounts' service (HTTPS, or HTTP on this machine). The issuer tokens must carry
    /// and the keys that sign them are read from its /.well-known/openid-configuration.
    #[arg(long, env = "SILICON_ACCOUNTS_BACKEND_URL", default_value = ACCOUNTS_BACKEND_URL)]
    pub accounts_backend_url: String,

    /// The Silicon Accounts app id (the token audience).
    #[arg(long, env = "ACCOUNTS_APP_ID", default_value = APP_ID)]
    pub accounts_app_id: String,

    /// The app secret, needed to look accounts up (rules naming c:/si: ids, current ids).
    #[arg(long, env = "ACCOUNTS_APP_SECRET", hide_env_values = true)]
    pub accounts_app_secret: Option<AppSecret>,

    /// Enable invitations through this Silicon Ting service (HTTPS, or HTTP on this machine).
    #[arg(long, env = "SILICON_TING_BACKEND_URL")]
    pub ting_backend_url: Option<String>,

    /// Silicon Organizations' service: work membership and teams.
    #[arg(long, env = "SILICON_ORGANIZATIONS_BACKEND_URL", default_value = ORGANIZATIONS_BACKEND_URL)]
    pub organizations_backend_url: String,

    /// Silicon Contacts' service: the signed-in account's address book.
    #[arg(long, env = "SILICON_CONTACTS_BACKEND_URL", default_value = CONTACTS_BACKEND_URL)]
    pub contacts_backend_url: String,

    /// How often an open connection checks its current Accounts authorization.
    #[arg(skip = Duration::from_secs(60))]
    pub authority_interval: Duration,

    /// Silicon Stream's website, where invitation links lead.
    #[arg(long, env = "SILICON_STREAM_URL", default_value = STREAM_URL)]
    pub stream_url: String,

    /// Largest frame payload, in bytes.
    #[arg(long, env = "STREAM_MAX_FRAME_BYTES", default_value_t = DEFAULT_MAX_FRAME_BYTES)]
    pub max_frame_bytes: u32,

    /// Most sessions in one room.
    #[arg(long, env = "STREAM_MAX_MEMBERS", default_value_t = DEFAULT_MAX_MEMBERS)]
    pub max_members: u32,

    /// Most rooms one account may own.
    #[arg(long, env = "STREAM_MAX_ROOMS_PER_OWNER", default_value_t = DEFAULT_MAX_ROOMS_PER_OWNER)]
    pub max_rooms_per_owner: u32,

    /// Most tracks one session may have open.
    #[arg(long, env = "STREAM_MAX_TRACKS_PER_SESSION", default_value_t = DEFAULT_MAX_TRACKS_PER_SESSION)]
    pub max_tracks_per_session: u32,

    /// Most live sessions one account may have, across all rooms and transports (HTTP
    /// virtual sessions included). Over it, `hello` is kicked `too_many_sessions`.
    #[arg(long, env = "STREAM_MAX_SESSIONS_PER_ACCOUNT", default_value_t = DEFAULT_MAX_SESSIONS_PER_ACCOUNT)]
    pub max_sessions_per_account: u32,

    /// Most concurrent QUIC + WebSocket connections. Over it, new ones are refused before
    /// any token is checked (QUIC: CONNECTION_REFUSED; WebSocket: 503 `server_busy`).
    #[arg(long, env = "STREAM_MAX_CONNECTIONS", default_value_t = DEFAULT_MAX_CONNECTIONS)]
    pub max_connections: u32,

    /// Lossy queue per listener, in frames (when full, the oldest ones are dropped).
    #[arg(long, env = "STREAM_LOSSY_QUEUE_FRAMES", default_value_t = DEFAULT_LOSSY_QUEUE_FRAMES)]
    pub lossy_queue_frames: usize,

    /// Lossy queue per listener, in bytes.
    #[arg(long, env = "STREAM_LOSSY_QUEUE_BYTES", default_value_t = DEFAULT_LOSSY_QUEUE_BYTES)]
    pub lossy_queue_bytes: usize,

    /// Reliable queue per listener, in bytes (when full, the listener is kicked `too_slow`).
    #[arg(long, env = "STREAM_RELIABLE_QUEUE_BYTES", default_value_t = DEFAULT_RELIABLE_QUEUE_BYTES)]
    pub reliable_queue_bytes: usize,

    /// The client must send `hello` within this time.
    #[arg(skip = HELLO_TIMEOUT)]
    pub hello_timeout: Duration,

    /// QUIC keep-alive / WebSocket ping interval.
    #[arg(skip = KEEP_ALIVE_INTERVAL)]
    pub keep_alive: Duration,

    /// QUIC idle timeout / WebSocket silence timeout.
    #[arg(skip = IDLE_TIMEOUT)]
    pub idle_timeout: Duration,

    /// Grace after a session token's `exp` before `kicked` `token_expired`.
    #[arg(skip = TOKEN_GRACE)]
    pub token_grace: Duration,

    /// HTTP-send tracks close after this long without sends.
    #[arg(skip = HTTP_TRACK_IDLE)]
    pub http_track_idle: Duration,

    /// Minimum time between JWKS refetches triggered by an unknown signing key.
    #[arg(skip = JWKS_REFETCH_MIN_INTERVAL)]
    pub jwks_refetch_interval: Duration,

    /// How long a QUIC listener may withhold stream credit before it is kicked `too_slow`.
    #[arg(skip = UNI_STREAM_TIMEOUT)]
    pub uni_stream_timeout: Duration,

    /// How long an HTTP client has to send each request head, from its first byte (a new
    /// connection: from the start); then the connection is closed.
    #[arg(skip = HTTP_HEADER_TIMEOUT)]
    pub http_header_timeout: Duration,

    /// How long an HTTP connection may be quiet between two requests; then it is closed.
    #[arg(skip = HTTP_QUIET_TIMEOUT)]
    pub http_quiet_timeout: Duration,

    /// How long an HTTP request body may take to arrive in full; then the request is
    /// answered 408.
    #[arg(skip = HTTP_BODY_TIMEOUT)]
    pub http_body_timeout: Duration,

    /// Most plain HTTP connections open at once; over it, a new one gets 503 `server_busy`
    /// and is closed.
    #[arg(skip = MAX_HTTP_CONNECTIONS)]
    pub max_http_connections: u32,

    /// Worker threads for the async runtime. By itself: one for every CPU, at most 2.
    /// More workers rarely help a relay (docs/DESIGN.md §8), and there are several copies.
    #[arg(long, env = "STREAM_WORKER_THREADS")]
    pub worker_threads: Option<usize>,
}

/// The default worker count: the number of CPUs, at most 2.
pub const DEFAULT_MAX_WORKER_THREADS: usize = 2;

impl Config {
    /// The worker threads the runtime should use: `STREAM_WORKER_THREADS` when set, else the
    /// number of CPUs, at most [`DEFAULT_MAX_WORKER_THREADS`].
    pub fn runtime_workers(&self) -> usize {
        self.worker_threads.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get)
                .min(DEFAULT_MAX_WORKER_THREADS)
        })
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            http_addr: SocketAddr::from(([127, 0, 0, 1], silicon_stream_proto::DEFAULT_HTTP_PORT)),
            quic: true,
            quic_addr: SocketAddr::from(([0, 0, 0, 0], silicon_stream_proto::DEFAULT_QUIC_PORT)),
            public_quic_host: DEFAULT_PUBLIC_QUIC_HOST.to_owned(),
            public_quic_port: None,
            tls_cert: None,
            tls_key: None,
            dev: false,
            dev_cert_out: PathBuf::from("./stream-dev-cert.pem"),
            database_url: None,
            database_connections: DEFAULT_DATABASE_CONNECTIONS,
            copy_secret: None,
            pod_ip: None,
            ownership: DEFAULT_OWNERSHIP,
            drain: DEFAULT_DRAIN,
            database_lost_after: DATABASE_LOST_AFTER,
            empty_room_kept: EMPTY_ROOM_KEPT,
            accounts_backend_url: ACCOUNTS_BACKEND_URL.to_owned(),
            accounts_app_id: APP_ID.to_owned(),
            accounts_app_secret: None,
            ting_backend_url: None,
            organizations_backend_url: ORGANIZATIONS_BACKEND_URL.to_owned(),
            contacts_backend_url: CONTACTS_BACKEND_URL.to_owned(),
            authority_interval: Duration::from_secs(60),
            stream_url: STREAM_URL.to_owned(),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            max_members: DEFAULT_MAX_MEMBERS,
            max_rooms_per_owner: DEFAULT_MAX_ROOMS_PER_OWNER,
            max_tracks_per_session: DEFAULT_MAX_TRACKS_PER_SESSION,
            max_sessions_per_account: DEFAULT_MAX_SESSIONS_PER_ACCOUNT,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            lossy_queue_frames: DEFAULT_LOSSY_QUEUE_FRAMES,
            lossy_queue_bytes: DEFAULT_LOSSY_QUEUE_BYTES,
            reliable_queue_bytes: DEFAULT_RELIABLE_QUEUE_BYTES,
            hello_timeout: HELLO_TIMEOUT,
            keep_alive: KEEP_ALIVE_INTERVAL,
            idle_timeout: IDLE_TIMEOUT,
            token_grace: TOKEN_GRACE,
            http_track_idle: HTTP_TRACK_IDLE,
            jwks_refetch_interval: JWKS_REFETCH_MIN_INTERVAL,
            uni_stream_timeout: UNI_STREAM_TIMEOUT,
            http_header_timeout: HTTP_HEADER_TIMEOUT,
            http_quiet_timeout: HTTP_QUIET_TIMEOUT,
            http_body_timeout: HTTP_BODY_TIMEOUT,
            max_http_connections: MAX_HTTP_CONNECTIONS,
            worker_threads: None,
        }
    }
}

/// Tokens, app secrets and proofs travel to these addresses: HTTPS, or HTTP on this machine.
pub(crate) fn check_private(url: &url::Url) -> anyhow::Result<()> {
    let local = match url.host() {
        Some(url::Host::Domain(host)) => host == "localhost",
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    anyhow::ensure!(
        url.scheme() == "https" || (url.scheme() == "http" && local),
        "it must use https:// (http:// only for this machine)"
    );
    Ok(())
}

/// An address that is only `https://host[:port]`.
pub(crate) fn check_origin(raw: &str) -> anyhow::Result<()> {
    let url = url::Url::parse(raw)?;
    check_private(&url)?;
    anyhow::ensure!(
        url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/",
        "it must be an origin without credentials, path, query or fragment"
    );
    Ok(())
}

impl Config {
    /// Checks the values that clap cannot: TLS source, limits.
    pub fn validate(&self) -> anyhow::Result<()> {
        for (name, url) in [
            ("SILICON_STREAM_URL", Some(&self.stream_url)),
            (
                "SILICON_CONTACTS_BACKEND_URL",
                Some(&self.contacts_backend_url),
            ),
            (
                "SILICON_ORGANIZATIONS_BACKEND_URL",
                Some(&self.organizations_backend_url),
            ),
            ("SILICON_TING_BACKEND_URL", self.ting_backend_url.as_ref()),
        ] {
            if let Some(url) = url {
                check_origin(url).with_context(|| format!("{name} is {url:?}"))?;
            }
        }
        if self.ting_backend_url.is_some() {
            anyhow::ensure!(
                self.accounts_app_secret.is_some(),
                "Ting requires ACCOUNTS_APP_SECRET"
            );
        }
        if !self.dev {
            anyhow::ensure!(
                self.database_url.is_some(),
                "set DATABASE_URL: rooms are kept in Postgres (only STREAM_DEV=1 runs without it, with rooms in memory)"
            );
            anyhow::ensure!(
                !self.quic
                    || !matches!(self.public_quic_host.trim(), "" | DEFAULT_PUBLIC_QUIC_HOST),
                "set STREAM_PUBLIC_QUIC_HOST: the name clients use for QUIC (or STREAM_QUIC=off)"
            );
        }
        if let Some(database) = &self.database_url {
            database.options()?;
            self.copy_secret
                .as_ref()
                .context("set STREAM_COPY_SECRET: with it the copies of the server prove to each other that they are copies")?
                .check()?;
            anyhow::ensure!(
                self.database_connections >= 2,
                "STREAM_DATABASE_CONNECTIONS must be at least 2"
            );
            anyhow::ensure!(
                (Duration::from_secs(2)..=Duration::from_secs(60)).contains(&self.ownership),
                "STREAM_OWNERSHIP_SECONDS must be between 2 and 60"
            );
        }
        if self.quic && self.tls_cert.is_none() && !self.dev {
            anyhow::bail!(
                "no TLS certificate: set STREAM_TLS_CERT and STREAM_TLS_KEY (PEM files), STREAM_QUIC=off, or STREAM_DEV=1 for a self-signed development certificate"
            );
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            anyhow::bail!("set both STREAM_TLS_CERT and STREAM_TLS_KEY, or neither");
        }
        if self.max_frame_bytes == 0 || self.max_frame_bytes > MAX_FRAME_BYTES_CEILING {
            anyhow::bail!(
                "STREAM_MAX_FRAME_BYTES must be between 1 and {MAX_FRAME_BYTES_CEILING} (got {})",
                self.max_frame_bytes
            );
        }
        for (name, value) in [
            ("STREAM_MAX_MEMBERS", self.max_members as usize),
            (
                "STREAM_MAX_ROOMS_PER_OWNER",
                self.max_rooms_per_owner as usize,
            ),
            (
                "STREAM_MAX_TRACKS_PER_SESSION",
                self.max_tracks_per_session as usize,
            ),
            (
                "STREAM_MAX_SESSIONS_PER_ACCOUNT",
                self.max_sessions_per_account as usize,
            ),
            ("STREAM_MAX_CONNECTIONS", self.max_connections as usize),
            ("max_http_connections", self.max_http_connections as usize),
            ("STREAM_LOSSY_QUEUE_FRAMES", self.lossy_queue_frames),
            ("STREAM_LOSSY_QUEUE_BYTES", self.lossy_queue_bytes),
            ("STREAM_RELIABLE_QUEUE_BYTES", self.reliable_queue_bytes),
            ("STREAM_WORKER_THREADS", self.runtime_workers()),
        ] {
            if value == 0 {
                anyhow::bail!("{name} must be at least 1");
            }
        }
        if self.http_header_timeout.is_zero()
            || self.http_quiet_timeout.is_zero()
            || self.http_body_timeout.is_zero()
        {
            anyhow::bail!("the HTTP header, quiet and body timeouts must be longer than zero");
        }
        if self.accounts_app_id.trim().is_empty() {
            anyhow::bail!("ACCOUNTS_APP_ID must not be empty");
        }
        Ok(())
    }

    /// Silicon Accounts' service address, without a trailing slash.
    pub fn accounts(&self) -> &str {
        self.accounts_backend_url.trim().trim_end_matches('/')
    }

    /// The limits advertised in `GET /v1/meta`.
    pub fn limits(&self) -> ServerLimits {
        ServerLimits {
            max_frame_bytes: self.max_frame_bytes,
            max_tracks_per_session: self.max_tracks_per_session,
            max_members: self.max_members,
            max_rooms_per_owner: self.max_rooms_per_owner,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_threads_default_to_the_cpus_at_most_two() {
        let cpus = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        let c = Config::default();
        assert_eq!(c.runtime_workers(), cpus.min(DEFAULT_MAX_WORKER_THREADS));
        assert!((1..=DEFAULT_MAX_WORKER_THREADS).contains(&c.runtime_workers()));
        let c = Config::try_parse_from(["stream-server", "--worker-threads", "9"]).unwrap();
        assert_eq!(c.runtime_workers(), 9);
        let c = Config {
            worker_threads: Some(0),
            ..Config::default()
        };
        assert!(c.validate().is_err(), "0 workers is refused");
    }

    #[test]
    fn without_quic_its_settings_are_not_needed() {
        let on = Config {
            database_url: Some(DatabaseUrl::new("postgres://stream@localhost/stream")),
            copy_secret: Some(
                "a-made-up-secret-for-tests-that-is-long-enough"
                    .parse()
                    .unwrap(),
            ),
            ..Config::default()
        };
        assert!(on.quic && on.validate().is_err());
        let off = Config { quic: false, ..on };
        off.validate().unwrap();
        for (text, quic) in [("on", true), ("off", false)] {
            let c = Config::try_parse_from(["stream-server", "--quic", text]).unwrap();
            assert_eq!(c.quic, quic);
        }
        assert!(Config::try_parse_from(["stream-server"]).unwrap().quic);
        for text in ["", "no", "OFF "] {
            assert!(
                Config::try_parse_from(["stream-server", "--quic", text]).is_err(),
                "{text:?}"
            );
        }
    }

    #[test]
    fn flags_and_defaults() {
        let c = Config::try_parse_from([
            "stream-server",
            "--dev",
            "--http-addr",
            "127.0.0.1:0",
            "--max-frame-bytes",
            "1000",
            "--accounts-app-secret",
            "sa_app_x",
        ])
        .unwrap();
        assert!(c.dev);
        assert_eq!(c.http_addr.port(), 0);
        assert_eq!(c.max_frame_bytes, 1000);
        assert_eq!(c.accounts_app_id, "silicon-stream");
        assert_eq!(c.hello_timeout, HELLO_TIMEOUT);
        assert_eq!(
            (
                c.http_header_timeout,
                c.http_quiet_timeout,
                c.http_body_timeout,
                c.max_http_connections
            ),
            (
                HTTP_HEADER_TIMEOUT,
                HTTP_QUIET_TIMEOUT,
                HTTP_BODY_TIMEOUT,
                MAX_HTTP_CONNECTIONS
            )
        );
        // The load balancer keeps a quiet connection for 900 s, and has to be the first to close it.
        assert!(HTTP_QUIET_TIMEOUT > Duration::from_secs(900));
        assert!(!format!("{c:?}").contains("sa_app_x"));
        assert_eq!(c.accounts_app_secret.as_ref().unwrap().expose(), "sa_app_x");
        let d = Config::default();
        assert_eq!(d.max_members, DEFAULT_MAX_MEMBERS);
        assert_eq!(d.max_sessions_per_account, 200);
        assert!(d.max_sessions_per_account < d.max_members);
        assert_eq!(d.max_connections, 10_000);
        let caps = Config::try_parse_from([
            "stream-server",
            "--max-sessions-per-account",
            "3",
            "--max-connections",
            "7",
        ])
        .unwrap();
        assert_eq!(
            (caps.max_sessions_per_account, caps.max_connections),
            (3, 7)
        );
    }

    #[test]
    fn services_are_called_at_their_backend_addresses() {
        let d = Config::try_parse_from(["stream-server"]).unwrap();
        for (url, app) in [
            (&d.accounts_backend_url, "accounts"),
            (&d.contacts_backend_url, "contacts"),
            (&d.organizations_backend_url, "organizations"),
        ] {
            assert_eq!(url, &format!("https://backend.{app}.teamofsilicons.com"));
        }
        assert_eq!(d.stream_url, "https://stream.teamofsilicons.com");
        assert_eq!(d.ting_backend_url, None);
        // Every one of them can be named on the command line.
        let own = Config::try_parse_from([
            "stream-server",
            "--accounts-backend-url",
            "https://accounts-api.example/",
            "--contacts-backend-url",
            "https://contacts.example",
            "--organizations-backend-url",
            "https://organizations.example",
            "--ting-backend-url",
            "https://ting.example",
            "--stream-url",
            "https://stream.example",
        ])
        .unwrap();
        assert_eq!(own.accounts(), "https://accounts-api.example");
        assert_eq!(own.contacts_backend_url, "https://contacts.example");
        assert_eq!(
            own.organizations_backend_url,
            "https://organizations.example"
        );
        assert_eq!(
            own.ting_backend_url.as_deref(),
            Some("https://ting.example")
        );
        assert_eq!(own.stream_url, "https://stream.example");
        // Proofs and tokens travel there: never over plain http to another machine.
        for bad in [
            "http://contacts.example",
            "https://contacts.example/v1",
            "https://u:p@contacts.example",
        ] {
            let c = Config {
                dev: true,
                contacts_backend_url: bad.into(),
                ..Config::default()
            };
            let e = format!("{:#}", c.validate().unwrap_err());
            assert!(e.contains("SILICON_CONTACTS_BACKEND_URL"), "{e}");
        }
    }

    #[test]
    fn a_real_service_needs_its_database_secret_and_quic_name() {
        let dir = PathBuf::from("/tls");
        let good = Config {
            database_url: Some(DatabaseUrl::new("postgres://db.example/stream")),
            copy_secret: Some("made-up-secret-for-this-test-0001".parse().unwrap()),
            public_quic_host: "quic.stream.example".into(),
            tls_cert: Some(dir.join("cert.pem")),
            tls_key: Some(dir.join("key.pem")),
            ..Config::default()
        };
        good.validate().unwrap();
        let missing = |name: &str, c: Config| {
            let e = format!("{:#}", c.validate().unwrap_err());
            assert!(e.contains(name), "{name}: {e}");
        };
        let mut c = good.clone();
        c.database_url = None;
        missing("DATABASE_URL", c);
        let mut c = good.clone();
        c.copy_secret = None;
        missing("STREAM_COPY_SECRET", c.clone());
        c.copy_secret = Some("short".parse().unwrap());
        missing("STREAM_COPY_SECRET", c);
        let mut c = good.clone();
        c.public_quic_host = DEFAULT_PUBLIC_QUIC_HOST.into();
        missing("STREAM_PUBLIC_QUIC_HOST", c);
        let mut c = good.clone();
        c.ownership = Duration::from_millis(100);
        missing("STREAM_OWNERSHIP_SECONDS", c);
        // The defaults of the command line are those of the code.
        let c = Config::try_parse_from(["stream-server", "--drain", "1.5"]).unwrap();
        assert_eq!(c.drain, Duration::from_millis(1500));
        assert_eq!(c.ownership, DEFAULT_OWNERSHIP);
        let c = Config::try_parse_from(["stream-server"]).unwrap();
        assert_eq!(c.drain, DEFAULT_DRAIN);
    }

    #[test]
    fn validation() {
        let mut c = Config::default();
        assert!(c.validate().is_err(), "no TLS and not dev");
        c.dev = true;
        c.validate().unwrap();
        c.max_frame_bytes = 0;
        assert!(c.validate().is_err());
        c.max_frame_bytes = 10;
        c.max_connections = 0;
        assert!(c.validate().is_err());
        c.max_connections = 1;
        c.max_sessions_per_account = 0;
        assert!(c.validate().is_err());
        c.max_sessions_per_account = 1;
        c.validate().unwrap();
    }
}
