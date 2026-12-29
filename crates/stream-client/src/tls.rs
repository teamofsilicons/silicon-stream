//! TLS: trusted roots, the quinn client configuration and the rustls configuration for
//! HTTPS.
//!
//! Every config names the *aws-lc-rs* provider explicitly, whose first key exchange is the
//! post-quantum X25519MLKEM768 (X25519 is the fallback). None relies on a process-default
//! provider (reqwest uses `rustls-no-provider`), and this package must not install one behind
//! its host app's back.

use std::sync::Arc;

use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use silicon_stream_proto::{ALPN, IDLE_TIMEOUT, KEEP_ALIVE_INTERVAL, MIN_SERVER_UNI_STREAMS};

use crate::error::{Error, Result};

/// How many unidirectional streams the server may have open to this client at once. The
/// server keeps one open per reliable track of every other session in the room (a room has
/// at most `MAX_RELIABLE_TRACKS_PER_ROOM`, 512), plus one per lossy frame too big for a
/// datagram.
const MAX_INCOMING_UNI_STREAMS: u32 = MIN_SERVER_UNI_STREAMS;
/// Received stream data quinn may hold that this client has not read yet, across all
/// streams of the connection (quinn's default is unlimited). This is what bounds the memory
/// of a session whose app reads events slowly: the readers of reliable streams stop reading
/// while the frame buffer is full, and the server's acknowledged data would otherwise pile up
/// in up to [`MAX_INCOMING_UNI_STREAMS`] per-stream windows. The control stream and lossy
/// streams are read without waiting for the app, and a reliable reader waits only for room
/// in the frame buffer (or briefly for its `track_opened`, which the control stream brings
/// ahead of it), so the window frees up as soon as the app reads events. 8 MiB still lets
/// 80 MiB/s through at 100 ms of round-trip time.
const RECEIVE_WINDOW: u32 = 8 * 1024 * 1024;
/// The same for one stream (quinn's default, written out so the bound above stays exact).
const STREAM_RECEIVE_WINDOW: u32 = 1_250_000;
/// Received datagrams quinn holds until the datagram reader takes them (quinn's default).
/// The reader never waits for the app, so this is only a cushion for scheduling delays.
const DATAGRAM_RECEIVE_BUFFER: usize = 1_250_000;

/// Parses every certificate in a PEM bundle. Empty bundles are an error.
pub(crate) fn parse_pem_certs(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_slice_iter(pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| {
            Error::invalid(
                "invalid_cert",
                format!("the CA certificate PEM is not valid: {e}"),
            )
        })?;
    if certs.is_empty() {
        return Err(Error::invalid(
            "invalid_cert",
            "the CA certificate PEM holds no certificate (expected -----BEGIN CERTIFICATE-----)",
        ));
    }
    Ok(certs)
}

fn tls_error(e: impl std::fmt::Display) -> Error {
    Error::invalid("tls_config", format!("cannot set up TLS for QUIC: {e}"))
}

fn https_error(e: impl std::fmt::Display) -> Error {
    Error::invalid("http_config", format!("cannot set up TLS for HTTPS: {e}"))
}

fn root_store(certs: &[CertificateDer<'static>]) -> Result<rustls::RootCertStore> {
    let mut store = rustls::RootCertStore::empty();
    for cert in certs {
        store.add(cert.clone()).map_err(|e| {
            Error::invalid(
                "invalid_cert",
                format!("the CA certificate cannot be used: {e}"),
            )
        })?;
    }
    Ok(store)
}

/// The rustls configuration for the HTTP API over `https://` (TLS 1.2 or 1.3, ALPN
/// `http/1.1`): the platform verifier, with `roots` added to the platform's roots when
/// given. Handed to reqwest preconfigured, so reqwest never needs a crypto provider of its
/// own (or a process default).
pub(crate) fn https_client_config(
    roots: Option<&[CertificateDer<'static>]>,
) -> Result<rustls::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(https_error)?;
    let mut tls = match roots {
        None => {
            let verifier =
                rustls_platform_verifier::Verifier::new(provider).map_err(https_error)?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth()
        }
        // Where the platform verifier takes extra roots (as reqwest itself does).
        #[cfg(any(all(unix, not(target_os = "android")), target_os = "windows"))]
        Some(certs) => {
            let verifier = rustls_platform_verifier::Verifier::new_with_extra_roots(
                certs.iter().cloned(),
                provider,
            )
            .map_err(|e| {
                Error::invalid(
                    "invalid_cert",
                    format!("the CA certificate cannot be used for HTTPS: {e}"),
                )
            })?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth()
        }
        // Elsewhere: only the given roots.
        #[cfg(not(any(all(unix, not(target_os = "android")), target_os = "windows")))]
        Some(certs) => builder
            .with_root_certificates(root_store(certs)?)
            .with_no_client_auth(),
    };
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(tls)
}

/// The quinn client configuration: TLS 1.3 with ALPN `silicon-stream/1`, trusting only
/// `roots` when given (development certificates), otherwise the platform verifier; QUIC
/// keep-alive 10 s, idle timeout 30 s, datagrams on, no server-opened bidirectional streams,
/// and bounded receive windows ([`RECEIVE_WINDOW`]).
pub(crate) fn quic_client_config(
    roots: Option<&[CertificateDer<'static>]>,
) -> Result<quinn::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(tls_error)?;
    let mut tls = match roots {
        Some(certs) => builder
            .with_root_certificates(root_store(certs)?)
            .with_no_client_auth(),
        None => {
            let verifier = rustls_platform_verifier::Verifier::new(provider).map_err(tls_error)?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth()
        }
    };
    tls.alpn_protocols = vec![ALPN.to_vec()];
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).map_err(tls_error)?;
    let mut transport = quinn::TransportConfig::default();
    transport
        .keep_alive_interval(Some(KEEP_ALIVE_INTERVAL))
        .max_idle_timeout(Some(
            quinn::IdleTimeout::try_from(IDLE_TIMEOUT).map_err(tls_error)?,
        ))
        .max_concurrent_bidi_streams(0u32.into())
        .max_concurrent_uni_streams(MAX_INCOMING_UNI_STREAMS.into())
        .receive_window(RECEIVE_WINDOW.into())
        .stream_receive_window(STREAM_RECEIVE_WINDOW.into())
        .datagram_receive_buffer_size(Some(DATAGRAM_RECEIVE_BUFFER));
    let mut config = quinn::ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport));
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pem_parsing() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let pem = cert.cert.pem();
        let certs = parse_pem_certs(pem.as_bytes()).unwrap();
        assert_eq!(certs.len(), 1);
        assert_eq!(certs[0].as_ref(), cert.cert.der().as_ref());
        let two = format!("{pem}\n{pem}");
        assert_eq!(parse_pem_certs(two.as_bytes()).unwrap().len(), 2);
        assert_eq!(parse_pem_certs(b"").unwrap_err().code(), "invalid_cert");
        assert_eq!(
            parse_pem_certs(b"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n")
                .unwrap_err()
                .code(),
            "invalid_cert"
        );
    }

    #[test]
    fn configs_build_with_both_trust_modes() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let certs = parse_pem_certs(cert.cert.pem().as_bytes()).unwrap();
        quic_client_config(Some(&certs)).unwrap();
        quic_client_config(None).unwrap();
        let https = https_client_config(Some(&certs)).unwrap();
        assert_eq!(https.alpn_protocols, [b"http/1.1".to_vec()]);
        https_client_config(None).unwrap();
    }
}
