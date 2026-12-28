//! A QUIC connection for a room that another copy runs: this copy opens one to that copy and
//! passes everything on, both ways. Control streams and reliable tracks are copied piece by
//! piece with QUIC's own flow control, so a slow side holds the other one back. Lossy frames
//! go through the same kind of queue as at the room's home, which drops them when they are old.
//!
//! Between copies the protocol has a name of its own ([`crate::tls::COPY_ALPN`]) and starts
//! with a proof: made with `STREAM_COPY_SECRET` and the keys of this one connection. The other
//! direction is proven by the certificate, whose fingerprint is in Postgres.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use futures::FutureExt;
use quinn::crypto::rustls::{HandshakeData, QuicClientConfig};
use quinn::{Connection, ConnectionError, ReadError, RecvStream, SendStream, VarInt, WriteError};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::WebPkiSupportedAlgorithms;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
use silicon_stream_proto::{
    ClientMsg, KIND_LOSSY, KickReason, MIN_SERVER_UNI_STREAMS, QUIC_CLOSE_KICKED,
    QUIC_CLOSE_NORMAL, ServerMsg, read_control, write_control,
};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::SERVER_SHUTDOWN;
use crate::cluster::{Cluster, Route, Watch};
use crate::config::Config;
use crate::hub::Hub;
use crate::lease::Gate;
use crate::outbox::{Close, Outbox, Wire};
use crate::pass_ws::{CONNECT, FIRST_ANSWER};
use crate::proof::QUIC_PROOF_LEN;
use crate::quic::{
    DATAGRAM_SEND_BUFFER, LAST_WORD, STOP_REJECTED, authenticated_windows,
    grant_authenticated_window, last_word, lossy_loop,
};
use crate::session::Hello;
use crate::tls::{COPY_ALPN, fingerprint};

/// What the proof's key material is for.
const EXPORT_LABEL: &[u8] = b"silicon-stream-copy";
/// Largest piece of a stream that is held at once.
const PIECE: usize = 64 * 1024;

/// The session at the copy that runs the room.
pub struct There {
    conn: Connection,
    send: SendStream,
    recv: RecvStream,
    /// What it answered to the hello.
    first: ServerMsg,
    watch: Watch,
}

// --- The room's home -------------------------------------------------------------------

/// Whether the connection speaks the protocol between copies.
pub fn is_from_copy(conn: &Connection) -> bool {
    conn.handshake_data()
        .and_then(|data| data.downcast::<HandshakeData>().ok())
        .is_some_and(|data| data.protocol.as_deref() == Some(COPY_ALPN))
}

/// Reads the proof, the very first thing on such a connection, and checks it.
pub async fn is_proven(
    hub: &Hub,
    conn: &Connection,
    recv: &mut RecvStream,
    deadline: Instant,
) -> bool {
    let Some(cluster) = &hub.cluster else {
        return false;
    };
    let mut proof = [0; QUIC_PROOF_LEN];
    let read = tokio::time::timeout_at(deadline, recv.read_exact(&mut proof)).await;
    matches!(read, Ok(Ok(())))
        && exported(conn)
            .is_some_and(|keys| cluster.secret().accepts_quic(&proof, cluster.id(), &keys))
}

/// Bytes that only the two ends of this connection know.
fn exported(conn: &Connection) -> Option<[u8; 32]> {
    let mut keys = [0; 32];
    conn.export_keying_material(&mut keys, EXPORT_LABEL, b"")
        .ok()?;
    Some(keys)
}

// --- The copy in between ---------------------------------------------------------------

/// Accepts only the certificate whose fingerprint the other copy wrote to Postgres.
#[derive(Debug)]
struct Pinned {
    fingerprint: [u8; 32],
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        certificate: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if fingerprint(certificate) == self.fingerprint {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(CertificateError::ApplicationVerificationFailure.into())
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, certificate, signature, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, certificate, signature, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// How to connect to the copy with this certificate.
fn client_config(config: &Config, fingerprint: [u8; 32]) -> anyhow::Result<quinn::ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = Pinned {
        fingerprint,
        algorithms: provider.signature_verification_algorithms,
    };
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("TLS 1.3 is not available")?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    tls.alpn_protocols = vec![COPY_ALPN.to_vec()];
    let mut transport = quinn::TransportConfig::default();
    // What a client allows, and some more: a stream ends here a little later than there.
    transport.max_concurrent_uni_streams((MIN_SERVER_UNI_STREAMS + 64).into());
    transport.max_concurrent_bidi_streams(VarInt::from_u32(0));
    let (connection, stream) = authenticated_windows(config);
    transport.receive_window(connection);
    transport.stream_receive_window(stream);
    transport.keep_alive_interval(Some(config.keep_alive));
    transport.max_idle_timeout(Some(quinn::IdleTimeout::try_from(config.idle_timeout)?));
    transport.datagram_send_buffer_size(DATAGRAM_SEND_BUFFER);
    let mut client = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls)?));
    client.transport_config(Arc::new(transport));
    Ok(client)
}

/// Opens a connection to the room's home and says hello there. `None`: it is not there, or no
/// longer the home.
pub async fn open(hub: Arc<Hub>, route: Route, hello: Hello) -> Option<There> {
    let cluster = hub.cluster.clone()?;
    match say_hello(&hub, &cluster, route, hello).await {
        Ok(there) => there,
        Err(e) => {
            tracing::debug!(error = %format!("{e:#}"), "no QUIC connection to another copy");
            None
        }
    }
}

async fn say_hello(
    hub: &Hub,
    cluster: &Arc<Cluster>,
    route: Route,
    hello: Hello,
) -> anyhow::Result<Option<There>> {
    let endpoint = cluster.endpoint().context("this copy has no QUIC")?;
    let quic = route.peer.quic.context("the other copy has no QUIC")?;
    let config = client_config(&hub.config, quic.certificate)?;
    let connecting = endpoint.connect_with(config, quic.addr, "localhost")?;
    let conn = tokio::time::timeout(CONNECT, connecting).await??;
    // Closed if this function gives up.
    let conn = CloseLater(Some(conn));
    let to = conn.get()?;
    let keys = exported(to).context("no key material")?;
    let proof = cluster.secret().quic(cluster.id(), route.peer.id, &keys);
    let watch = cluster.watch(route, hello.room);
    let (mut send, mut recv) = to.open_bi().await?;
    send.write_all(&proof).await?;
    let hello = ClientMsg::Hello {
        token: hello.token,
        room: hello.room,
        receive: hello.receive,
        client: hello.client,
    };
    write_control(&mut send, &hello).await?;
    let first = tokio::time::timeout(FIRST_ANSWER, read_control::<ServerMsg, _>(&mut recv))
        .await??
        .context("closed without an answer")?;
    if matches!(&first, ServerMsg::Error { code, .. } if code == SERVER_SHUTDOWN) {
        return Ok(None);
    }
    Ok(conn.keep().map(|conn| There {
        conn,
        send,
        recv,
        first,
        watch,
    }))
}

/// Closes the connection unless somebody keeps it.
struct CloseLater(Option<Connection>);

impl CloseLater {
    fn get(&self) -> anyhow::Result<&Connection> {
        self.0.as_ref().context("no connection")
    }

    fn keep(mut self) -> Option<Connection> {
        self.0.take()
    }
}

impl Drop for CloseLater {
    fn drop(&mut self) {
        if let Some(conn) = &self.0 {
            conn.close(VarInt::from_u32(QUIC_CLOSE_NORMAL), b"");
        }
    }
}

/// Why passing on ended.
enum End {
    /// The client's connection ended.
    Client,
    /// The other copy ended the session: every message before that is on its way.
    Home,
    /// The client gives no credit for new streams.
    TooSlow(String),
    /// The other copy is gone, or no longer the room's home.
    Gone,
    /// This copy is stopping.
    Stopping,
}

/// Passes everything on until one side ends.
pub async fn run(
    hub: &Arc<Hub>,
    client: Connection,
    (mut to_client, from_client): (SendStream, RecvStream),
    there: There,
) {
    let There {
        conn: home,
        send: to_home,
        recv: from_home,
        first,
        watch,
    } = there;
    let gate = watch.gate.clone();
    let passing = watch.passes_on({
        let (gate, client) = (gate.clone(), client.clone());
        move || {
            gate.end();
            let code = VarInt::from_u32(QUIC_CLOSE_NORMAL);
            client.close(code, SERVER_SHUTDOWN.as_bytes());
        }
    });
    if matches!(first, ServerMsg::Welcome { .. }) {
        grant_authenticated_window(&client, &hub.config);
    }
    let budget = hub.config.lossy_queue_bytes;
    let (up, down) = (hub.outbox(Wire::Quic), hub.outbox(Wire::Quic));
    down.hold_to(gate.clone());
    let end = {
        let controls_down = async {
            if gate
                .during(write_control(&mut to_client, &first))
                .await
                .is_err()
            {
                return End::Client;
            }
            copy(from_home, &mut to_client, Some(&gate)).await;
            End::Home
        };
        let controls_up = async {
            let mut to_home = to_home;
            copy(from_client, &mut to_home, None).await;
            // The client ended its control stream (or its connection): so does this copy.
            let _ = to_home.finish();
            std::future::pending::<()>().await;
        };
        tokio::select! {
            end = controls_down => end,
            () = controls_up => End::Client,
            slow = streams_down(hub, &home, &client, &gate) => End::TooSlow(slow),
            () = streams_up(&client, &home) => End::Client,
            () = until_closed(&home, datagrams(&home, &down)) => End::Home,
            () = datagrams(&client, &up) => End::Client,
            () = lossy_loop(client.clone(), down.clone(), budget) => End::Client,
            () = until_closed(&home, lossy_loop(home.clone(), up.clone(), budget)) => End::Home,
            _ = client.closed() => End::Client,
            () = watch.gone() => End::Gone,
            () = passing.stop.cancelled() => End::Stopping,
            () = hub.shutdown.cancelled() => End::Stopping,
        }
    };
    let normal = VarInt::from_u32(QUIC_CLOSE_NORMAL);
    match end {
        End::Client => {
            let (code, reason) = closed_with(&client).unwrap_or((normal, Bytes::new()));
            home.close(code, &reason);
            client.close(normal, b"");
        }
        End::Home => {
            // The other copy closes the connection right after its last word.
            let ended = tokio::time::timeout(LAST_WORD, home.closed()).await;
            if ended.is_ok_and(|_| closed_with(&home).is_some()) {
                let (code, reason) = closed_with(&home).unwrap_or((normal, Bytes::new()));
                say_goodbye(&mut to_client, &gate).await;
                client.close(code, &reason);
            } else {
                shutdown(&client, &mut to_client, &gate).await;
            }
        }
        End::TooSlow(message) => {
            let code = VarInt::from_u32(QUIC_CLOSE_KICKED);
            home.close(code, KickReason::TooSlow.as_str().as_bytes());
            let close = Close::Kick(KickReason::TooSlow, message);
            last_word(&client, &mut to_client, close).await;
        }
        End::Gone => client.close(normal, SERVER_SHUTDOWN.as_bytes()),
        End::Stopping => shutdown(&client, &mut to_client, &gate).await,
    }
    up.close(Close::Disconnected);
    down.close(Close::Disconnected);
    home.close(normal, b"");
}

/// Tells the client to connect again. If the room may be somebody else's already, nothing that
/// still waits in the connection may go out: closing it drops that.
async fn shutdown(client: &Connection, to_client: &mut SendStream, gate: &Gate) {
    if gate.open() {
        last_word(client, to_client, Close::Shutdown).await;
    } else {
        let code = VarInt::from_u32(QUIC_CLOSE_NORMAL);
        client.close(code, SERVER_SHUTDOWN.as_bytes());
    }
}

/// Waits until the client has everything on the control stream.
async fn say_goodbye(to_client: &mut SendStream, gate: &Gate) {
    if gate.open() {
        // It may be finished already.
        let _ = to_client.finish();
        let _ = tokio::time::timeout(LAST_WORD, to_client.stopped()).await;
    }
}

fn closed_with(conn: &Connection) -> Option<(VarInt, Bytes)> {
    match conn.close_reason()? {
        ConnectionError::ApplicationClosed(close) => Some((close.error_code, close.reason)),
        _ => None,
    }
}

/// Runs `work` beside the control stream. When the home closes the connection, its last words
/// are still on the control stream: they get the time to reach the client.
async fn until_closed(home: &Connection, work: impl Future<Output = ()>) {
    work.await;
    home.closed().await;
    tokio::time::sleep(LAST_WORD).await;
}

/// Queues incoming datagrams until the connection ends.
async fn datagrams(from: &Connection, out: &Outbox) {
    while let Ok(data) = from.read_datagram().await {
        out.push_lossy(data);
    }
}

/// Copies the client's streams to the room's home, until the client's connection ends.
async fn streams_up(client: &Connection, home: &Connection) {
    let mut copies = JoinSet::new();
    loop {
        tokio::select! {
            stream = client.accept_uni() => match stream {
                Ok(stream) => {
                    let home = home.clone();
                    copies.spawn(async move {
                        let _ = copy_stream(stream, &home, None, None).await;
                    });
                }
                Err(_) => return,
            },
            Some(_) = copies.join_next(), if !copies.is_empty() => {}
        }
    }
}

/// Copies the home's streams to the client, until the client gives no credit for one in time:
/// what it gets to know then.
async fn streams_down(
    hub: &Hub,
    home: &Connection,
    client: &Connection,
    gate: &Arc<Gate>,
) -> String {
    let wait = hub.config.uni_stream_timeout;
    let mut copies = JoinSet::new();
    loop {
        tokio::select! {
            stream = home.accept_uni() => match stream {
                Ok(stream) => {
                    let (client, gate) = (client.clone(), gate.clone());
                    copies.spawn(async move {
                        copy_stream(stream, &client, Some(&gate), Some(wait)).await
                    });
                }
                // The control stream says how the session ended.
                Err(_) => std::future::pending().await,
            },
            Some(done) = copies.join_next(), if !copies.is_empty() => {
                if let Ok(Err(NoCredit)) = done {
                    return format!(
                        "The session gave the server no unidirectional stream credit for {} s (allow at least {MIN_SERVER_UNI_STREAMS} concurrent streams and keep reading them).",
                        wait.as_secs()
                    );
                }
            }
        }
    }
}

struct NoCredit;

/// Copies one stream to a new one on the connection `to`. A lossy frame never waits for stream
/// credit, or while the room stands still: then it is dropped.
async fn copy_stream(
    mut from: RecvStream,
    to: &Connection,
    gate: Option<&Gate>,
    credit: Option<Duration>,
) -> Result<(), NoCredit> {
    let mut kind = [0];
    if from.read_exact(&mut kind).await.is_err() {
        return Ok(());
    }
    let opened = if kind[0] == KIND_LOSSY {
        if gate.is_some_and(|gate| !gate.open()) {
            None
        } else {
            to.open_uni().now_or_never()
        }
    } else if let Some(credit) = credit {
        let opened = tokio::time::timeout(credit, to.open_uni()).await;
        Some(opened.map_err(|_| NoCredit)?)
    } else {
        Some(to.open_uni().await)
    };
    let Some(Ok(mut stream)) = opened else {
        let _ = from.stop(STOP_REJECTED);
        return Ok(());
    };
    match during(gate, stream.write_all(&kind)).await {
        Ok(()) => copy(from, &mut stream, gate).await,
        Err(WriteError::Stopped(code)) => {
            let _ = from.stop(code);
        }
        Err(_) => {}
    }
    Ok(())
}

async fn during<F: Future>(gate: Option<&Gate>, work: F) -> F::Output {
    match gate {
        Some(gate) => gate.during(work).await,
        None => work.await,
    }
}

/// Copies a stream to its end. How one side ends it early, the other side gets to know.
async fn copy(mut from: RecvStream, to: &mut SendStream, gate: Option<&Gate>) {
    let stopped = to.stopped().fuse();
    tokio::pin!(stopped);
    loop {
        let piece = tokio::select! {
            piece = from.read_chunk(PIECE, true) => piece,
            Ok(Some(code)) = &mut stopped => {
                let _ = from.stop(code);
                return;
            }
        };
        let written = match piece {
            Ok(Some(piece)) => during(gate, to.write_chunk(piece.bytes)).await,
            Ok(None) => {
                let _ = to.finish();
                return;
            }
            Err(ReadError::Reset(code)) => {
                let _ = to.reset(code);
                return;
            }
            Err(_) => return,
        };
        match written {
            Ok(()) => {}
            Err(WriteError::Stopped(code)) => {
                let _ = from.stop(code);
                return;
            }
            Err(_) => return,
        }
    }
}
