//! Starting and stopping the server.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use quinn::VarInt;
use silicon_stream_proto::{ALPN_STR, Meta, QUIC_CLOSE_NORMAL, QuicInfo, WS_PATH};
use tokio::task::JoinHandle;

use crate::accounts::Accounts;
use crate::config::Config;
use crate::hub::Hub;
use crate::rooms::Registry;
use crate::state::{self, Saver};
use crate::{SERVER_SHUTDOWN, VERSION, http, listener, quic, tls};

/// How long shutdown waits for sessions to say goodbye.
const DRAIN: Duration = Duration::from_secs(5);

/// A started server. Dropping it does not stop it; call [`RunningServer::shutdown`].
pub struct RunningServer {
    hub: Arc<Hub>,
    http_addr: SocketAddr,
    quic_addr: SocketAddr,
    dev_cert_pem: Option<String>,
    endpoint: quinn::Endpoint,
    http: JoinHandle<()>,
}

/// Validates the configuration, loads the state file, binds HTTP and QUIC and starts
/// serving. Silicon Accounts is not contacted until the first token arrives.
pub async fn start(config: Config) -> anyhow::Result<RunningServer> {
    config.validate()?;
    let rooms = Arc::new(Registry::default());
    if let Some(path) = &config.state_file {
        let configs = state::load(path)?;
        let count = configs.len();
        for room in configs {
            // Rooms already exist: the per-owner limit only applies to new ones.
            let _ = rooms.insert(room, None);
        }
        tracing::info!(rooms = count, path = %path.display(), "loaded the room state");
    }
    let identity = tls::load_identity(&config)?;
    let dev_cert_pem = identity.dev_pem.clone();
    let certs = Arc::new(tls::CertStore::new(&config, identity)?);
    let endpoint = quic::endpoint(&config, certs.clone())?;
    let quic_addr = endpoint.local_addr().context("reading the QUIC address")?;
    let listener = tokio::net::TcpListener::bind(config.http_addr)
        .await
        .with_context(|| format!("binding HTTP to {} (STREAM_HTTP_ADDR)", config.http_addr))?;
    let http_addr = listener.local_addr().context("reading the HTTP address")?;
    let meta = Meta {
        app_id: config.accounts_app_id.clone(),
        version: VERSION.to_owned(),
        quic: QuicInfo {
            host: config.public_quic_host.clone(),
            port: config.public_quic_port.unwrap_or(quic_addr.port()),
            alpn: ALPN_STR.to_owned(),
        },
        ws_path: WS_PATH.to_owned(),
        accounts_url: config.accounts_url.trim().trim_end_matches('/').to_owned(),
        limits: config.limits(),
    };
    let accounts = Accounts::new(&config)?;
    if config.accounts_app_secret.is_none() {
        tracing::warn!(
            "ACCOUNTS_APP_SECRET is not set: authenticated requests will return accounts_unavailable until introspection is configured"
        );
    }
    let saver = Arc::new(Saver::new(config.state_file.clone(), rooms.clone()));
    let ting = crate::ting::Ting::new(&config)?;
    let hub = Arc::new(Hub::new(
        config,
        accounts,
        rooms,
        saver.clone(),
        meta,
        ting,
    )?);

    tokio::spawn(saver.run(hub.shutdown.clone()));
    tokio::spawn(certs.watch(tls::RELOAD_CHECK, hub.shutdown.clone()));
    tokio::spawn(hub.clone().sweep_http());
    tokio::spawn(quic::serve(hub.clone(), endpoint.clone()));
    let app = http::router(hub.clone());
    let http = tokio::spawn(listener::serve(hub.clone(), listener, app));
    tracing::info!(
        http = %http_addr,
        quic = %quic_addr,
        version = VERSION,
        accounts = %hub.meta.accounts_url,
        "silicon stream server listening"
    );
    Ok(RunningServer {
        hub,
        http_addr,
        quic_addr,
        dev_cert_pem,
        endpoint,
        http,
    })
}

impl RunningServer {
    /// The bound HTTP address (useful with port 0).
    pub fn http_addr(&self) -> SocketAddr {
        self.http_addr
    }

    /// The bound QUIC address (useful with port 0).
    pub fn quic_addr(&self) -> SocketAddr {
        self.quic_addr
    }

    /// The development certificate (PEM), when the server generated one.
    pub fn dev_cert_pem(&self) -> Option<&str> {
        self.dev_cert_pem.as_deref()
    }

    /// Stops accepting, stops taking room changes, closes every session (they get `error`
    /// `server_shutdown`, then a close), writes the state file and stops the listeners.
    pub async fn shutdown(self) {
        tracing::info!("shutting down");
        self.hub.shutdown.cancel();
        // From here on, room creation and deletion answer 503 `server_shutdown`, and a closed
        // room refuses reconfiguration: the one snapshot below then holds every change that
        // was answered with success, even for requests still in flight now.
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
        if let Err(e) = self.hub.saver.flush().await {
            tracing::error!(error = %format!("{e:#}"), "writing the state file failed");
        }
        self.endpoint.close(
            VarInt::from_u32(QUIC_CLOSE_NORMAL),
            SERVER_SHUTDOWN.as_bytes(),
        );
        let _ = tokio::time::timeout(Duration::from_secs(2), self.endpoint.wait_idle()).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), self.http).await;
        tracing::info!("stopped");
    }
}
