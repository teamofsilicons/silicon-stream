//! Starting and stopping the server.

use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use quinn::VarInt;
use silicon_stream_proto::{ALPN_STR, Meta, QUIC_CLOSE_NORMAL, QUIC_OFF_HOST, QuicInfo, WS_PATH};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::accounts::Accounts;
use crate::cluster::{Cluster, Parts};
use crate::config::Config;
use crate::conn_ids::ConnectionIds;
use crate::db::{self, DatabaseUrl};
use crate::hub::{AccountSessions, Hub};
use crate::lease::Lease;
use crate::proof::CopySecret;
use crate::rooms::Registry;
use crate::socket::Wakefulness;
use crate::store::{Peer, PeerQuic, Store};
use crate::{SERVER_SHUTDOWN, VERSION, http, listener, quic, tls};

/// How long shutdown waits for sessions to say goodbye.
const DRAIN: Duration = Duration::from_secs(5);
/// How long running HTTP requests may take to finish, from the moment the server is told to
/// stop. One second is left for the rest of the program (`main`): it ends within 25.
const RUNNING_REQUESTS: Duration = Duration::from_secs(24);
/// How long they get at least, when running streams kept this copy for longer than that.
const REQUESTS_AFTER_DRAIN: Duration = Duration::from_secs(10);

/// A started server. Dropping it does not stop it; call [`RunningServer::shutdown`].
pub struct RunningServer {
    hub: Arc<Hub>,
    http_addr: SocketAddr,
    quic: Option<Quic>,
    http: JoinHandle<()>,
    /// Ends the renewal of this copy's rooms, the very last thing.
    keeping: CancellationToken,
}

/// The QUIC side of the server (`STREAM_QUIC=on`).
struct Quic {
    endpoint: quinn::Endpoint,
    addr: SocketAddr,
    certs: Arc<tls::CertStore>,
    dev_cert_pem: Option<String>,
}

impl Quic {
    /// Loads the certificate and binds the UDP port.
    fn start(
        config: &Config,
        awake: Arc<Wakefulness>,
        ids: Option<Arc<ConnectionIds>>,
    ) -> anyhow::Result<Self> {
        let identity = tls::load_identity(config)?;
        let dev_cert_pem = identity.dev_pem.clone();
        let certs = Arc::new(tls::CertStore::new(config, identity)?);
        let endpoint = quic::endpoint(config, certs.clone(), awake, ids)?;
        Ok(Self {
            addr: endpoint.local_addr().context("reading the QUIC address")?,
            endpoint,
            certs,
            dev_cert_pem,
        })
    }
}

/// What `GET /v1/meta` says about QUIC.
fn quic_info(config: &Config, quic: Option<&Quic>) -> QuicInfo {
    let (host, port) = match quic {
        Some(quic) => (
            config.public_quic_host.clone(),
            config.public_quic_port.unwrap_or(quic.addr.port()),
        ),
        None => (QUIC_OFF_HOST.to_owned(), 443),
    };
    QuicInfo {
        host,
        port,
        alpn: ALPN_STR.to_owned(),
        enabled: quic.is_some(),
    }
}

/// Validates the configuration, binds HTTP and QUIC, joins the other copies (Postgres) and
/// starts serving. Silicon Accounts is not contacted until the first token arrives.
pub async fn start(config: Config) -> anyhow::Result<RunningServer> {
    config.validate()?;
    let lease = Arc::new(match &config.database_url {
        Some(_) => Lease::over(),
        None => Lease::forever(),
    });
    let awake = Arc::new(Wakefulness::new(lease.clone()));
    let id = Uuid::new_v4();
    let keys = config.copy_secret.as_ref().and_then(CopySecret::quic_keys);
    let ids = keys.map(|keys| Arc::new(ConnectionIds::new(keys, id)));
    let quic = match config.quic {
        true => Some(Quic::start(&config, awake.clone(), ids.clone())?),
        false => None,
    };
    let listener = tokio::net::TcpListener::bind(config.http_addr)
        .await
        .with_context(|| format!("binding HTTP to {} (STREAM_HTTP_ADDR)", config.http_addr))?;
    let http_addr = listener.local_addr().context("reading the HTTP address")?;
    let meta = Meta {
        app_id: config.accounts_app_id.clone(),
        version: VERSION.to_owned(),
        quic: quic_info(&config, quic.as_ref()),
        ws_path: WS_PATH.to_owned(),
        accounts_url: config.accounts().to_owned(),
        limits: config.limits(),
    };
    let accounts = Accounts::new(&config)?;
    if config.accounts_app_secret.is_none() {
        tracing::warn!(
            "ACCOUNTS_APP_SECRET is not set: authenticated requests will return accounts_unavailable until introspection is configured"
        );
    }
    let ting = crate::ting::Ting::new(&config)?;
    let (rooms, sessions, cluster) = match &config.database_url {
        Some(url) => {
            let ip = own_ip(&config, url)?;
            let me = Peer {
                id,
                http: SocketAddr::new(ip, http_addr.port()),
                quic: quic.as_ref().map(|quic| PeerQuic {
                    addr: SocketAddr::new(ip, quic.addr.port()),
                    certificate: quic.certs.fingerprint(),
                }),
                left: Duration::ZERO,
            };
            let cluster = join(
                &config,
                url,
                me,
                lease,
                quic.as_ref().map(|quic| quic.endpoint.clone()),
                ids,
            )
            .await?;
            (cluster.rooms(), cluster.sessions(), Some(Arc::new(cluster)))
        }
        None => {
            tracing::warn!("no DATABASE_URL: rooms live in memory and are gone after a restart");
            let sessions = AccountSessions::new(config.max_sessions_per_account);
            (Arc::new(Registry::default()), Arc::new(sessions), None)
        }
    };
    let hub = Arc::new(Hub::new(
        config, accounts, rooms, sessions, cluster, meta, ting,
    )?);

    let keeping = CancellationToken::new();
    if let Some(cluster) = &hub.cluster {
        tokio::spawn(cluster.clone().keep(keeping.clone()));
        tokio::spawn(hub.sessions.clone().share(keeping.clone()));
        tokio::spawn(awake.watch(keeping.clone()));
    }
    tokio::spawn(hub.clone().sweep_http());
    if let Some(quic) = &quic {
        let certs = quic.certs.clone();
        tokio::spawn(certs.watch(tls::RELOAD_CHECK, hub.shutdown.clone()));
        tokio::spawn(quic::serve(hub.clone(), quic.endpoint.clone()));
    }
    let app = http::router(hub.clone());
    let http = tokio::spawn(listener::serve(hub.clone(), listener, app));
    tracing::info!(
        http = %http_addr,
        quic = quic.as_ref().map(|quic| quic.addr.to_string()),
        version = VERSION,
        accounts = %hub.meta.accounts_url,
        copy = hub.cluster.as_ref().map(|c| c.id().to_string()),
        "silicon stream server listening"
    );
    Ok(RunningServer {
        hub,
        http_addr,
        quic,
        http,
        keeping,
    })
}

/// Connects to Postgres and makes this copy known to the others.
async fn join(
    config: &Config,
    url: &DatabaseUrl,
    me: Peer,
    lease: Arc<Lease>,
    endpoint: Option<quinn::Endpoint>,
    ids: Option<Arc<ConnectionIds>>,
) -> anyhow::Result<Cluster> {
    let secret = config
        .copy_secret
        .clone()
        .context("STREAM_COPY_SECRET is not set")?;
    // One connection only says that this copy is alive, whatever else goes on.
    let pool = db::connect(url, config.database_connections - 1).await?;
    let own = db::connect(url, 1).await?;
    anyhow::ensure!(
        db::migrated(&pool).await?,
        "the tables are not up to date: run `stream-server migrate` first"
    );
    let store = Store::new(pool, own);
    let sessions =
        AccountSessions::over_all_copies(config.max_sessions_per_account, store.clone(), me.id);
    tracing::info!(copy = %me.id, http = %me.http, quic = ?me.quic.map(|quic| quic.addr), "this copy's address for the others");
    Cluster::join(Parts {
        store,
        me,
        lease_time: config.ownership,
        lost_after: config.database_lost_after,
        keep_empty: config.empty_room_kept,
        secret,
        rooms: Arc::new(Registry::new(lease.clone())),
        lease,
        sessions: Arc::new(sessions),
        endpoint,
        ids,
    })
    .await
}

/// Where the other copies reach this one: `POD_IP`, else the address HTTP listens on, else the
/// one this machine uses to reach Postgres.
fn own_ip(config: &Config, url: &DatabaseUrl) -> anyhow::Result<IpAddr> {
    if let Some(ip) = config.pod_ip {
        return Ok(ip);
    }
    if !config.http_addr.ip().is_unspecified() {
        return Ok(config.http_addr.ip());
    }
    let options = url.options()?;
    // Nothing is sent: connecting a UDP socket only chooses the way.
    let ip = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
        .and_then(|socket| {
            socket.connect((options.get_host(), options.get_port()))?;
            socket.local_addr()
        })
        .map(|addr| addr.ip());
    ip.context("finding this copy's own address (set POD_IP)")
}

impl RunningServer {
    /// The bound HTTP address (useful with port 0).
    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    /// The bound QUIC address (useful with port 0). `None` without QUIC.
    pub fn quic_addr(&self) -> Option<SocketAddr> {
        self.quic.as_ref().map(|quic| quic.addr)
    }

    /// The development certificate (PEM), when the server generated one.
    pub fn dev_cert_pem(&self) -> Option<&str> {
        self.quic.as_ref()?.dev_cert_pem.as_deref()
    }

    /// Tells everybody to connect again and stops. HTTP requests that are running are finished,
    /// beside everything else; nobody new is let in meanwhile.
    ///
    /// Alone it ends within 25 s, also when Postgres does not answer and nobody reads what they
    /// are sent. The steps take at most 16 s (telling the others 2, asking for others 5, sessions
    /// 5, leaving 2, QUIC 2), requests until 24 s (`RUNNING_REQUESTS`), and the runtime 1 (`main`).
    /// Without a running request it is mostly well under a second.
    ///
    /// While there is another copy, it first gives its rooms away, those with an open track when
    /// that ends or after `STREAM_DRAIN_SECONDS`.
    pub async fn shutdown(self) {
        tracing::info!("shutting down");
        let told = Instant::now();
        if let Some(cluster) = &self.hub.cluster {
            cluster.drain(self.hub.config.drain).await;
        }
        let requests_until = (told + RUNNING_REQUESTS).max(Instant::now() + REQUESTS_AFTER_DRAIN);
        self.hub.shutdown.cancel();
        // From here on no room starts here. With Postgres, running requests still read and
        // change rooms there; without it they answer 503 `server_shutdown`.
        self.hub.rooms.close();
        for room in self.hub.rooms.all() {
            room.shutdown();
        }
        self.hub.tracker.close();
        if tokio::time::timeout(DRAIN, self.hub.tracker.wait())
            .await
            .is_err()
        {
            tracing::warn!("some sessions did not finish in time");
        }
        self.keeping.cancel();
        // Before the rooms are free for another copy: this drops what still waits in QUIC.
        if let Some(quic) = &self.quic {
            let code = VarInt::from_u32(QUIC_CLOSE_NORMAL);
            quic.endpoint.close(code, SERVER_SHUTDOWN.as_bytes());
        }
        if let Some(cluster) = &self.hub.cluster {
            cluster.leave().await;
        }
        if let Some(quic) = &self.quic {
            let idle = quic.endpoint.wait_idle();
            let _ = tokio::time::timeout(Duration::from_secs(2), idle).await;
        }
        if tokio::time::timeout_at(requests_until, self.http)
            .await
            .is_err()
        {
            tracing::warn!("some HTTP requests did not finish in time");
        }
        tracing::info!("stopped");
    }
}
