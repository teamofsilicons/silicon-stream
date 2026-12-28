//! TLS for the QUIC endpoint: PEM files, or a self-signed development certificate.
//!
//! Both ring and aws-lc-rs are compiled in (see the workspace manifest), so every rustls
//! config here names the aws-lc-rs provider explicitly.
//!
//! Certificates from files are reloaded while the server runs: [`CertStore::watch`] looks at
//! the files' modification times every [`RELOAD_CHECK`] and swaps in the new pair once both
//! parse and match, so a renewed certificate (Let's Encrypt, every ~60 days) takes effect
//! for new connections without a restart. A pair that fails to load is logged and the
//! current one kept.

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};

use anyhow::Context;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use silicon_stream_proto::ALPN;
use tokio_util::sync::CancellationToken;

use crate::config::Config;

/// How often [`CertStore::watch`] checks the certificate files for changes.
pub const RELOAD_CHECK: Duration = Duration::from_secs(60);

/// The protocol between copies of the server. No client is ever told about it, and a connection
/// with it has to prove itself before anything else is read (`pass_quic`).
pub const COPY_ALPN: &[u8] = b"silicon-stream-copy/1";

/// SHA-256 of a certificate.
pub fn fingerprint(der: &[u8]) -> [u8; 32] {
    use sha2::Digest;
    sha2::Sha256::digest(der).into()
}

/// A certificate chain and its key.
pub struct Identity {
    /// Leaf first.
    pub chain: Vec<CertificateDer<'static>>,
    /// The private key.
    pub key: PrivateKeyDer<'static>,
    /// The self-signed certificate as PEM (development mode only).
    pub dev_pem: Option<String>,
}

/// Loads the configured certificate, or (dev mode) generates one and writes its PEM to
/// `STREAM_DEV_CERT_OUT`.
pub fn load_identity(config: &Config) -> anyhow::Result<Identity> {
    match (&config.tls_cert, &config.tls_key) {
        (Some(cert), Some(key)) => load_pem(cert, key),
        _ if config.dev => {
            let identity = self_signed(&config.public_quic_host)?;
            let pem = identity.dev_pem.as_deref().unwrap_or_default();
            std::fs::write(&config.dev_cert_out, pem).with_context(|| {
                format!(
                    "writing the development certificate to {}",
                    config.dev_cert_out.display()
                )
            })?;
            tracing::info!(
                path = %config.dev_cert_out.display(),
                "development mode: self-signed certificate written; clients trust it with STREAM_CA_CERT / --ca-cert"
            );
            Ok(identity)
        }
        _ => anyhow::bail!("no TLS certificate configured (STREAM_TLS_CERT / STREAM_TLS_KEY)"),
    }
}

fn load_pem(cert: &Path, key: &Path) -> anyhow::Result<Identity> {
    let chain = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("reading the TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing the TLS certificate {}", cert.display()))?;
    if chain.is_empty() {
        anyhow::bail!("{} holds no PEM certificate", cert.display());
    }
    let key = PrivateKeyDer::from_pem_file(key)
        .with_context(|| format!("reading the TLS key {}", key.display()))?;
    Ok(Identity {
        chain,
        key,
        dev_pem: None,
    })
}

/// A self-signed certificate for `localhost`, `127.0.0.1`, `::1` and the public QUIC host.
pub fn self_signed(public_host: &str) -> anyhow::Result<Identity> {
    let mut names = vec![
        "localhost".to_owned(),
        "127.0.0.1".to_owned(),
        "::1".to_owned(),
    ];
    let host = public_host.trim();
    if !host.is_empty() && !names.iter().any(|n| n == host) {
        names.push(host.to_owned());
    }
    let certified = rcgen::generate_simple_self_signed(names)
        .context("generating the development certificate")?;
    let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
    Ok(Identity {
        chain: vec![certified.cert.der().clone()],
        key: PrivateKeyDer::Pkcs8(key),
        dev_pem: Some(certified.cert.pem()),
    })
}

/// Turns a chain and key into a [`CertifiedKey`], checking that they belong together.
fn certified(identity: Identity) -> anyhow::Result<CertifiedKey> {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let certified = CertifiedKey::from_der(identity.chain, identity.key, &provider)
        .context("the TLS certificate and key do not match or are not supported")?;
    Ok(certified)
}

/// When a certificate pair was last changed, as far as the file system says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    cert: SystemTime,
    key: SystemTime,
}

fn stamp(cert: &Path, key: &Path) -> std::io::Result<Stamp> {
    Ok(Stamp {
        cert: std::fs::metadata(cert)?.modified()?,
        key: std::fs::metadata(key)?.modified()?,
    })
}

/// The QUIC endpoint's certificate, replaceable while the server runs.
pub struct CertStore {
    current: RwLock<Arc<CertifiedKey>>,
    /// What other copies of the server get to see: made at every start, known to them by its
    /// fingerprint ([`CertStore::fingerprint`]).
    between_copies: Arc<CertifiedKey>,
    /// The PEM files it came from (`None`: a development certificate, never reloaded).
    files: Option<(PathBuf, PathBuf)>,
    loaded: Mutex<Option<Stamp>>,
}

impl fmt::Debug for CertStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertStore")
            .field("files", &self.files)
            .finish_non_exhaustive()
    }
}

impl CertStore {
    /// The certificate [`load_identity`] found; files given in the config are watched.
    pub fn new(config: &Config, identity: Identity) -> anyhow::Result<Self> {
        let files = config.tls_cert.clone().zip(config.tls_key.clone());
        let loaded = match &files {
            Some((cert, key)) => stamp(cert, key).ok(),
            None => None,
        };
        Ok(Self {
            current: RwLock::new(Arc::new(certified(identity)?)),
            between_copies: Arc::new(certified(self_signed("")?)?),
            files,
            loaded: Mutex::new(loaded),
        })
    }

    /// SHA-256 of the certificate for other copies.
    pub fn fingerprint(&self) -> [u8; 32] {
        let der = self.between_copies.cert.first();
        fingerprint(der.map_or(&[], |der| der.as_ref()))
    }

    /// Whether the certificate comes from files (and [`CertStore::watch`] has work to do).
    pub fn watches_files(&self) -> bool {
        self.files.is_some()
    }

    /// Loads the files again if they changed since the last load. `Ok(true)`: a new
    /// certificate is in use. An error leaves the current certificate in place (and the
    /// next check tries again).
    pub fn reload_if_changed(&self) -> anyhow::Result<bool> {
        let Some((cert, key)) = &self.files else {
            return Ok(false);
        };
        let now = stamp(cert, key).context("reading the TLS files' modification times")?;
        if *crate::sync::lock(&self.loaded) == Some(now) {
            return Ok(false);
        }
        let fresh = certified(load_pem(cert, key)?)?;
        *crate::sync::write(&self.current) = Arc::new(fresh);
        *crate::sync::lock(&self.loaded) = Some(now);
        Ok(true)
    }

    /// Checks the files every `every` until `stop`, reloading them when they change.
    pub async fn watch(self: Arc<Self>, every: Duration, stop: CancellationToken) {
        if !self.watches_files() {
            return;
        }
        let mut ticks = tokio::time::interval(every);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                _ = ticks.tick() => {}
            }
            let store = self.clone();
            match tokio::task::spawn_blocking(move || store.reload_if_changed()).await {
                Ok(Ok(true)) => tracing::info!("reloaded the TLS certificate"),
                Ok(Ok(false)) => {}
                Ok(Err(e)) => tracing::warn!(
                    error = %format!("{e:#}"),
                    "the TLS certificate files changed but could not be loaded; keeping the current certificate"
                ),
                Err(e) => tracing::warn!(error = %e, "checking the TLS certificate failed"),
            }
        }
    }
}

impl ResolvesServerCert for CertStore {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let mut names = hello.alpn().into_iter().flatten();
        if names.any(|name| name == COPY_ALPN) {
            return Some(self.between_copies.clone());
        }
        Some(crate::sync::read(&self.current).clone())
    }
}

/// The QUIC server config: TLS 1.3 with the aws-lc-rs provider and ALPN `silicon-stream/1` (and
/// [`COPY_ALPN`] when there are `copies`), with the certificate from `store`.
pub fn quic_server_config(
    store: Arc<CertStore>,
    transport: quinn::TransportConfig,
    copies: bool,
) -> anyhow::Result<quinn::ServerConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("TLS 1.3 is not available")?
        .with_no_client_auth()
        .with_cert_resolver(store);
    tls.alpn_protocols = vec![ALPN.to_vec()];
    if copies {
        tls.alpn_protocols.push(COPY_ALPN.to_vec());
    }
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .context("the TLS configuration is not usable for QUIC")?;
    let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    config.transport_config(Arc::new(transport));
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pem_files_and_dev_certs_make_quic_configs() {
        let dir = tempfile::tempdir().unwrap();
        let certified =
            rcgen::generate_simple_self_signed(vec!["stream.example".to_owned()]).unwrap();
        let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
        std::fs::write(&cert, certified.cert.pem()).unwrap();
        std::fs::write(&key, certified.signing_key.serialize_pem()).unwrap();
        let config = Config {
            tls_cert: Some(cert.clone()),
            tls_key: Some(key.clone()),
            ..Config::default()
        };
        let identity = load_identity(&config).unwrap();
        assert_eq!(identity.chain.len(), 1);
        assert!(identity.dev_pem.is_none());
        let store = Arc::new(CertStore::new(&config, identity).unwrap());
        assert!(store.watches_files());
        quic_server_config(store, quinn::TransportConfig::default(), true).unwrap();

        let dev = Config {
            dev: true,
            dev_cert_out: dir.path().join("dev.pem"),
            public_quic_host: "relay.local".into(),
            ..Config::default()
        };
        let identity = load_identity(&dev).unwrap();
        let written = std::fs::read_to_string(&dev.dev_cert_out).unwrap();
        assert_eq!(identity.dev_pem.as_deref(), Some(written.as_str()));
        let store = Arc::new(CertStore::new(&dev, identity).unwrap());
        assert!(!store.watches_files() && !store.reload_if_changed().unwrap());
        quic_server_config(store, quinn::TransportConfig::default(), true).unwrap();

        std::fs::write(&key, "not a key").unwrap();
        assert!(load_identity(&config).is_err());
        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, "").unwrap();
        let config = Config {
            tls_cert: Some(empty),
            tls_key: Some(key),
            ..Config::default()
        };
        assert!(load_identity(&config).is_err());
    }

    fn leaf(store: &CertStore) -> Vec<u8> {
        crate::sync::read(&store.current).cert[0].as_ref().to_vec()
    }

    #[test]
    fn changed_files_are_reloaded_and_bad_ones_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
        let write_pair = |name: &str| {
            let c = rcgen::generate_simple_self_signed(vec![name.to_owned()]).unwrap();
            std::fs::write(&cert, c.cert.pem()).unwrap();
            std::fs::write(&key, c.signing_key.serialize_pem()).unwrap();
            c.cert.der().to_vec()
        };
        let first = write_pair("one.example");
        let config = Config {
            tls_cert: Some(cert.clone()),
            tls_key: Some(key.clone()),
            ..Config::default()
        };
        let store = CertStore::new(&config, load_identity(&config).unwrap()).unwrap();
        assert!(!store.reload_if_changed().unwrap());
        assert_eq!(leaf(&store), first);

        // A renewal: new files, newer modification times.
        std::thread::sleep(Duration::from_millis(20));
        let second = write_pair("two.example");
        let later = SystemTime::now() + Duration::from_secs(5);
        for f in [&cert, &key] {
            std::fs::File::options()
                .write(true)
                .open(f)
                .unwrap()
                .set_modified(later)
                .unwrap();
        }
        assert!(store.reload_if_changed().unwrap());
        assert_eq!(leaf(&store), second);
        assert!(!store.reload_if_changed().unwrap());

        // A half-written renewal (a key that does not match) keeps the current certificate,
        // and is tried again on the next check.
        let other = rcgen::generate_simple_self_signed(vec!["three.example".to_owned()]).unwrap();
        std::fs::write(&key, other.signing_key.serialize_pem()).unwrap();
        let later = SystemTime::now() + Duration::from_secs(10);
        std::fs::File::options()
            .write(true)
            .open(&key)
            .unwrap()
            .set_modified(later)
            .unwrap();
        assert!(store.reload_if_changed().is_err());
        assert_eq!(leaf(&store), second);
        assert!(store.reload_if_changed().is_err());
    }
}
