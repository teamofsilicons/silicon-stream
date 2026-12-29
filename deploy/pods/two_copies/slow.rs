//! A viewer who stops reading, so that frames pile up for her inside the copy. When she reads
//! again she counts what still comes.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use quinn::VarInt;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use silicon_stream::proto::{ALPN, ClientMsg, ServerMsg, Token, read_control, write_control};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use super::neighbours::User;
use super::person::{Way, hello_ws};
use super::world::{Door, QUIC_NAME, World};

/// She has joined and reads nothing until [`Slow::read`].
pub enum Slow {
    Ws(
        Box<
            tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >,
        >,
    ),
    Quic {
        conn: quinn::Connection,
        _control: quinn::SendStream,
        _endpoint: quinn::Endpoint,
    },
}

/// Counts the bytes of frames as they come.
pub struct Reading {
    arrived: mpsc::UnboundedReceiver<usize>,
    pub bytes: usize,
}

impl Slow {
    pub async fn join(world: &World, user: &User, room: Uuid, way: Way, door: Door) -> Self {
        match way {
            Way::Ws => Self::Ws(Box::new(
                hello_ws(world, user, room, door).await.expect("joining"),
            )),
            Way::Quic => join_quic(world, user, room, door).await,
        }
    }

    /// Starts to read everything, as fast as it comes, until the connection ends.
    pub fn read(self) -> Reading {
        let (tx, arrived) = mpsc::unbounded_channel();
        match self {
            Self::Ws(mut socket) => {
                tokio::spawn(async move {
                    while let Some(Ok(message)) = socket.next().await {
                        if let Message::Binary(data) = message {
                            let _ = tx.send(data.len());
                        }
                    }
                });
            }
            Self::Quic {
                conn,
                _control,
                _endpoint,
            } => {
                tokio::spawn(async move {
                    // Kept until the end: dropping them would close the connection.
                    let _kept = (_control, _endpoint);
                    while let Ok(mut stream) = conn.accept_uni().await {
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            while let Ok(Some(chunk)) = stream.read_chunk(65536, true).await {
                                let _ = tx.send(chunk.bytes.len());
                            }
                        });
                    }
                });
            }
        }
        Reading { arrived, bytes: 0 }
    }
}

impl Reading {
    /// Reads until nothing has come for a second.
    pub async fn until_quiet(&mut self) {
        while let Ok(Some(bytes)) =
            tokio::time::timeout(Duration::from_secs(1), self.arrived.recv()).await
        {
            self.bytes += bytes;
        }
    }
}

async fn join_quic(world: &World, user: &User, room: Uuid, door: Door) -> Slow {
    let mut roots = rustls::RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(world.certificate().as_bytes()) {
        roots
            .add(certificate.expect("a certificate"))
            .expect("a root");
    }
    // A small window: what does not fit waits inside the copy.
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window(VarInt::from_u32(64 * 1024));
    transport.receive_window(VarInt::from_u32(256 * 1024));
    transport.max_concurrent_uni_streams(VarInt::from_u32(1024));
    transport.keep_alive_interval(Some(Duration::from_secs(5)));
    let tls = tls().with_root_certificates(roots).with_no_client_auth();
    let endpoint = quic_endpoint(tls, ALPN, transport);
    let conn = endpoint
        .connect(door.quic(), QUIC_NAME)
        .expect("an address")
        .await
        .expect("a QUIC connection");
    let (mut control, mut answers) = conn.open_bi().await.expect("the control stream");
    let hello = ClientMsg::Hello {
        token: Token::new(world.neighbours.token(user)),
        room,
        receive: true,
        client: None,
    };
    write_control(&mut control, &hello).await.expect("hello");
    let first = read_control::<ServerMsg, _>(&mut answers)
        .await
        .expect("an answer");
    assert!(
        matches!(first, Some(ServerMsg::Welcome(_))),
        "no welcome: {first:?}"
    );
    tokio::spawn(async move {
        while let Ok(Some(_)) = read_control::<ServerMsg, _>(&mut answers).await {}
    });
    Slow::Quic {
        conn,
        _control: control,
        _endpoint: endpoint,
    }
}

pub fn tls() -> rustls::ConfigBuilder<rustls::ClientConfig, rustls::WantsVerifier> {
    rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .expect("TLS 1.3")
}

pub fn quic_endpoint(
    mut tls: rustls::ClientConfig,
    alpn: &[u8],
    transport: quinn::TransportConfig,
) -> quinn::Endpoint {
    tls.alpn_protocols = vec![alpn.to_vec()];
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).expect("QUIC's TLS");
    let mut config = quinn::ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport));
    let mut endpoint =
        quinn::Endpoint::client("127.0.0.1:0".parse().expect("an address")).expect("a UDP port");
    endpoint.set_default_client_config(config);
    endpoint
}
