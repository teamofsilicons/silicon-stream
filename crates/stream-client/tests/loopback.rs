//! The session API over real QUIC against a tiny fake peer built from stream-proto and quinn:
//! it answers `hello` (or refuses it), opens an "echo" track from another session for every
//! track the client opens and sends every frame back on it, and acts out server events
//! (members, access changes, kicks) when the client opens tracks with special names.

// Helper functions in integration tests are not covered by clippy.toml's allow-unwrap-in-tests.
#![allow(clippy::unwrap_used)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::routing::get;
use bytes::Bytes;
use quinn::rustls;
use rustls::crypto::CryptoProvider;
use rustls::crypto::aws_lc_rs::kx_group::{X25519, X25519MLKEM768};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use silicon_stream::proto::{
    ALPN, ALPN_STR, ClientMsg, ServerMsg, UniHeader, WS_PATH, Welcome, decode_datagram,
    encode_datagram, read_control, read_lossy_payload, read_record, read_uni_header, write_control,
    write_lossy_stream, write_record,
};
use silicon_stream::{
    AccountKind, AccountRef, CloseReason, Error, Event, JoinOptions, KickReason, Limits, Member,
    MemberLeftReason, Meta, Mode, QuicInfo, Room, RoomLive, Rule, ServerLimits, Session,
    SessionHandle, StreamClient, Track, TrackClosedReason, TrackInfo, Uuid, Via,
};
use time::OffsetDateTime;
use time::macros::datetime;
use tokio::sync::mpsc;

const ROOM_OK: Uuid = Uuid::from_u128(0x0192f3a0_0000_7000_8000_000000000001);
const ROOM_NOT_FOUND: Uuid = Uuid::from_u128(0x0192f3a0_0000_7000_8000_000000000002);
const ROOM_CLOSE_ONLY: Uuid = Uuid::from_u128(0x0192f3a0_0000_7000_8000_000000000003);
const ROOM_SILENT: Uuid = Uuid::from_u128(0x0192f3a0_0000_7000_8000_000000000004);
/// Its `welcome` claims the largest frame limit a `u32` holds.
const ROOM_GREEDY: Uuid = Uuid::from_u128(0x0192f3a0_0000_7000_8000_000000000005);
const ALICE_SESSION: Uuid = Uuid::from_u128(0x0192f3a1_0000_7000_8000_00000000a11c);
const BOB_SESSION: Uuid = Uuid::from_u128(0x0192f3a1_0000_7000_8000_000000000b0b);
const CAROL_SESSION: Uuid = Uuid::from_u128(0x0192f3a1_0000_7000_8000_00000000ca01);
const MAX_FRAME: u32 = 64 * 1024;
const ECHO: u32 = 100;
/// First track id of a `burst-N` scenario.
const BURST: u32 = 1000;
/// First track id of a `bulk-NxM` scenario.
const BULK: u32 = 5000;
const REAUTH_EXPIRY: OffsetDateTime = datetime!(2030-01-01 0:00 UTC);
const WAIT: Duration = Duration::from_secs(5);

fn account(uuid: u128, id: &str, kind: AccountKind) -> AccountRef {
    AccountRef {
        uuid: Uuid::from_u128(uuid).into(),
        id: id.into(),
        kind,
    }
}

fn alice() -> AccountRef {
    account(
        0x550e8400_e29b_41d4_a716_446655440000,
        "si:alice",
        AccountKind::Silicon,
    )
}

fn bob() -> AccountRef {
    account(
        0x6f1c2a7e_3b9d_4c55_9e1a_2d4f8b7c6a01,
        "c:bob",
        AccountKind::Carbon,
    )
}

fn member(session: Uuid, who: AccountRef) -> Member {
    Member {
        session,
        uuid: who.uuid,
        id: who.id,
        kind: who.kind,
        can_send: true,
        receive: true,
        via: Via::Quic,
    }
}

fn bob_track(id: u32, name: &str, mode: Mode, content_type: Option<String>) -> TrackInfo {
    TrackInfo {
        id,
        name: name.into(),
        mode,
        content_type,
        session: BOB_SESSION,
        sender: bob(),
        via: Via::Quic,
    }
}

fn welcome(room: Uuid, receive: bool) -> Welcome {
    Welcome {
        session: ALICE_SESSION,
        you: alice(),
        room: Room {
            organization: None,
            id: room,
            name: "demo".into(),
            owner: alice(),
            join: Rule::Everyone,
            send: Rule::Everyone,
            created_at: datetime!(2026-10-31 12:00 UTC),
            updated_at: datetime!(2026-10-31 12:00 UTC),
            live: RoomLive::Counts {
                members: 2,
                tracks: 1,
            },
        },
        can_send: true,
        receive,
        tracks: vec![bob_track(
            1,
            "status",
            Mode::Reliable,
            Some("application/json".into()),
        )],
        members: vec![member(BOB_SESSION, bob())],
        limits: Limits {
            max_frame_bytes: if room == ROOM_GREEDY {
                u32::MAX
            } else {
                MAX_FRAME
            },
            max_tracks_per_session: 32,
        },
        token_expires_at: OffsetDateTime::now_utc() + Duration::from_secs(1800),
    }
}

// ---- the fake peer ---------------------------------------------------------------------

struct Fake {
    api_url: String,
    cert_pem: String,
    /// What the peer saw: `hello:<room>:<receive>:<client>`, `close_track:<id>`, `leave`,
    /// `closed:<code>`.
    seen: mpsc::UnboundedReceiver<String>,
}

impl Fake {
    async fn start() -> Self {
        Self::start_with(rustls::crypto::aws_lc_rs::default_provider()).await
    }

    /// A peer that speaks QUIC with this cryptography.
    async fn start_with(provider: CryptoProvider) -> Self {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
        let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.cert.der().clone()], key)
            .unwrap();
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap();
        let config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
        let endpoint = quinn::Endpoint::server(config, "127.0.0.1:0".parse().unwrap()).unwrap();
        let quic_port = endpoint.local_addr().unwrap().port();
        let (seen_tx, seen) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(incoming) = endpoint.accept().await {
                let seen = seen_tx.clone();
                tokio::spawn(async move {
                    if let Ok(conn) = incoming.await {
                        peer(conn, seen).await;
                    }
                });
            }
        });

        let meta = Meta {
            app_id: "silicon-stream".into(),
            version: "test".into(),
            quic: QuicInfo {
                host: "localhost".into(),
                port: quic_port,
                alpn: ALPN_STR.into(),
                enabled: true,
            },
            ws_path: WS_PATH.into(),
            accounts_url: "http://127.0.0.1:9".into(),
            limits: ServerLimits::default(),
        };
        let app = Router::new().route("/v1/meta", get(move || async move { axum::Json(meta) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http: SocketAddr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            api_url: format!("http://{http}"),
            cert_pem: cert.cert.pem(),
            seen,
        }
    }

    fn client(&self, token: &str) -> StreamClient {
        StreamClient::builder()
            .api_url(&self.api_url)
            .access_token(token)
            .ca_cert_pem(&self.cert_pem)
            .reply_timeout(Duration::from_millis(1500))
            .connect_timeout(Duration::from_secs(3))
            .build()
            .unwrap()
    }

    async fn join(&self) -> Session {
        self.client("good")
            .join(ROOM_OK, JoinOptions::default())
            .await
            .unwrap()
    }

    /// The next thing the peer saw that starts with `prefix`.
    async fn saw(&mut self, prefix: &str) -> String {
        self.saw_within(prefix, WAIT).await
    }

    /// [`saw`](Self::saw), waiting up to `max`.
    async fn saw_within(&mut self, prefix: &str, max: Duration) -> String {
        let wait = async {
            loop {
                let line = self.seen.recv().await.unwrap();
                if line.starts_with(prefix) {
                    return line;
                }
            }
        };
        tokio::time::timeout(max, wait)
            .await
            .unwrap_or_else(|_| panic!("the peer never saw {prefix:?}"))
    }
}

type Seen = mpsc::UnboundedSender<String>;

async fn send(out: &mut quinn::SendStream, msg: ServerMsg) {
    write_control(out, &msg).await.unwrap();
}

/// `kicked`, delivered before the close (code 1, reason bytes = the kick reason).
async fn kick(out: &mut quinn::SendStream, conn: &quinn::Connection, reason: KickReason) {
    send(
        out,
        ServerMsg::kicked(reason, format!("test kick: {reason}")),
    )
    .await;
    let _ = out.finish();
    let _ = tokio::time::timeout(Duration::from_secs(1), out.stopped()).await;
    conn.close(1u32.into(), reason.as_str().as_bytes());
}

async fn peer(conn: quinn::Connection, seen: Seen) {
    let Ok((mut out, mut recv)) = conn.accept_bi().await else {
        return;
    };
    let Ok(Some(ClientMsg::Hello {
        token,
        room,
        receive,
        client,
    })) = read_control::<ClientMsg, _>(&mut recv).await
    else {
        return;
    };
    let _ = seen.send(format!(
        "hello:{room}:{receive}:{}",
        client.unwrap_or_default()
    ));
    if token.expose() == "expired" {
        return kick(&mut out, &conn, KickReason::Unauthorized).await;
    }
    match room {
        ROOM_NOT_FOUND => return kick(&mut out, &conn, KickReason::NotFound).await,
        ROOM_CLOSE_ONLY => return conn.close(1u32.into(), b"room_full"),
        ROOM_SILENT => {
            conn.closed().await;
            return;
        }
        _ => {}
    }
    send(
        &mut out,
        ServerMsg::Welcome(Box::new(welcome(room, receive))),
    )
    .await;
    tokio::spawn(echo_datagrams(conn.clone()));
    tokio::spawn(echo_streams(conn.clone()));

    let mut next_id = 10;
    while let Ok(Some(msg)) = read_control::<ClientMsg, _>(&mut recv).await {
        match msg {
            ClientMsg::OpenTrack {
                req,
                name,
                mode,
                content_type,
            } => {
                let id = next_id;
                next_id += 1;
                let opened = TrackInfo {
                    id,
                    name: name.clone(),
                    mode,
                    content_type: content_type.clone(),
                    session: ALICE_SESSION,
                    sender: alice(),
                    via: Via::Quic,
                };
                let reply = ServerMsg::TrackOpened {
                    track: opened,
                    req: Some(req),
                };
                match name.as_str() {
                    "denied" => {
                        let mut e =
                            ServerMsg::error("send_not_allowed", "You may not send in this room.");
                        if let ServerMsg::Error { req: r, .. } = &mut e {
                            *r = Some(req);
                        }
                        send(&mut out, e).await;
                    }
                    "silent" => {}
                    "kick-me" => return kick(&mut out, &conn, KickReason::AccessRemoved).await,
                    "close-only" => return conn.close(1u32.into(), b"room_deleted"),
                    "revoke" => {
                        send(&mut out, reply).await;
                        send(&mut out, ServerMsg::AccessChanged { can_send: false }).await;
                        send(
                            &mut out,
                            ServerMsg::TrackClosed {
                                track: id,
                                reason: TrackClosedReason::AccessRemoved,
                            },
                        )
                        .await;
                    }
                    "members" => {
                        send(&mut out, reply).await;
                        let carol = member(
                            CAROL_SESSION,
                            account(0xca01, "si:carol", AccountKind::Silicon),
                        );
                        send(&mut out, ServerMsg::MemberJoined { member: carol }).await;
                        send(
                            &mut out,
                            ServerMsg::MemberLeft {
                                session: CAROL_SESSION,
                                reason: MemberLeftReason::Disconnected,
                            },
                        )
                        .await;
                    }
                    "stray" => {
                        send(&mut out, reply).await;
                        let _ = conn.send_datagram(encode_datagram(999, 0, b"nobody's"));
                        let mut e =
                            ServerMsg::error("frame_too_large", "Dropped a frame on your track.");
                        if let ServerMsg::Error { track, .. } = &mut e {
                            *track = Some(id);
                        }
                        send(&mut out, e).await;
                    }
                    "oversize" => {
                        send(&mut out, reply).await;
                        let echo = bob_track(id + ECHO, &name, mode, content_type);
                        send(
                            &mut out,
                            ServerMsg::TrackOpened {
                                track: echo,
                                req: None,
                            },
                        )
                        .await;
                        let mut s = conn.open_uni().await.unwrap();
                        let big = vec![7u8; MAX_FRAME as usize + 1000];
                        write_lossy_stream(&mut s, id + ECHO, 0, &big)
                            .await
                            .unwrap();
                    }
                    "early" => {
                        // Frames on the echo track *before* its track_opened.
                        send(&mut out, reply).await;
                        let mut s = conn.open_uni().await.unwrap();
                        let header = UniHeader::Reliable { track: id + ECHO }.encode();
                        s.write_all(&header).await.unwrap();
                        write_record(&mut s, b"early bird").await.unwrap();
                        let _ = conn.send_datagram(encode_datagram(id + ECHO, 5, b"too early"));
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        let echo = bob_track(id + ECHO, &name, Mode::Reliable, content_type);
                        send(
                            &mut out,
                            ServerMsg::TrackOpened {
                                track: echo,
                                req: None,
                            },
                        )
                        .await;
                        write_record(&mut s, b"second").await.unwrap();
                    }
                    "late-close" => {
                        // The echo track opens and closes on the control stream before its
                        // reliable stream (with the frame sent while it was open) arrives.
                        send(&mut out, reply).await;
                        let echo = bob_track(id + ECHO, &name, Mode::Reliable, content_type);
                        send(
                            &mut out,
                            ServerMsg::TrackOpened {
                                track: echo,
                                req: None,
                            },
                        )
                        .await;
                        send(
                            &mut out,
                            ServerMsg::TrackClosed {
                                track: id + ECHO,
                                reason: TrackClosedReason::Left,
                            },
                        )
                        .await;
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        let mut s = conn.open_uni().await.unwrap();
                        let header = UniHeader::Reliable { track: id + ECHO }.encode();
                        s.write_all(&header).await.unwrap();
                        write_record(&mut s, b"sent while open").await.unwrap();
                        let _ = s.finish();
                    }
                    "orphan" => {
                        // A reliable stream for a track that is never announced.
                        send(&mut out, reply).await;
                        let mut s = conn.open_uni().await.unwrap();
                        let header = UniHeader::Reliable { track: id + ECHO }.encode();
                        s.write_all(&header).await.unwrap();
                        write_record(&mut s, b"nobody's").await.unwrap();
                    }
                    burst if burst.starts_with("burst-") => {
                        // Short reliable tracks of another session reaching a listener that
                        // was behind in one burst: each opens and closes on the control
                        // stream before its stream (with the frame sent while it was open)
                        // arrives.
                        send(&mut out, reply).await;
                        let n: u32 = burst["burst-".len()..].parse().unwrap();
                        for i in 0..n {
                            let info = bob_track(BURST + i, &format!("short{i}"), mode, None);
                            send(
                                &mut out,
                                ServerMsg::TrackOpened {
                                    track: info,
                                    req: None,
                                },
                            )
                            .await;
                            send(
                                &mut out,
                                ServerMsg::TrackClosed {
                                    track: BURST + i,
                                    reason: TrackClosedReason::Closed,
                                },
                            )
                            .await;
                        }
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        for i in 0..n {
                            let mut s = conn.open_uni().await.unwrap();
                            let header = UniHeader::Reliable { track: BURST + i }.encode();
                            s.write_all(&header).await.unwrap();
                            write_record(&mut s, format!("short {i}").as_bytes())
                                .await
                                .unwrap();
                            let _ = s.finish();
                        }
                    }
                    bulk if bulk.starts_with("bulk-") => {
                        // `bulk-<tracks>x<records>`: that many reliable tracks of another
                        // session, all sending at once.
                        send(&mut out, reply).await;
                        let (tracks, records) = bulk["bulk-".len()..].split_once('x').unwrap();
                        let (tracks, records): (u32, u32) =
                            (tracks.parse().unwrap(), records.parse().unwrap());
                        for i in 0..tracks {
                            let info = bob_track(BULK + i, &format!("bulk{i}"), mode, None);
                            send(
                                &mut out,
                                ServerMsg::TrackOpened {
                                    track: info,
                                    req: None,
                                },
                            )
                            .await;
                        }
                        tokio::spawn(bulk_streams(conn.clone(), seen.clone(), tracks, records));
                    }
                    flood if flood.starts_with("flood-") => {
                        // Many control events at once (members joining).
                        send(&mut out, reply).await;
                        let n: u32 = flood["flood-".len()..].parse().unwrap();
                        for i in 0..n {
                            let who = member(
                                Uuid::from_u128(0xf100_d000_0000 + u128::from(i)),
                                account(0xca01, "si:carol", AccountKind::Silicon),
                            );
                            send(&mut out, ServerMsg::MemberJoined { member: who }).await;
                        }
                    }
                    "early-lossy" => {
                        // A datagram on the echo track overtakes its track_opened (as the
                        // first frame of an HTTP-send lossy track does).
                        send(&mut out, reply).await;
                        let _ = conn.send_datagram(encode_datagram(id + ECHO, 0, b"first"));
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        let echo = bob_track(id + ECHO, &name, Mode::Lossy, content_type);
                        send(
                            &mut out,
                            ServerMsg::TrackOpened {
                                track: echo,
                                req: None,
                            },
                        )
                        .await;
                        let _ = conn.send_datagram(encode_datagram(id + ECHO, 1, b"second"));
                    }
                    _ => {
                        send(&mut out, reply).await;
                        let echo = bob_track(id + ECHO, &name, mode, content_type);
                        send(
                            &mut out,
                            ServerMsg::TrackOpened {
                                track: echo,
                                req: None,
                            },
                        )
                        .await;
                    }
                }
            }
            ClientMsg::CloseTrack { track } => {
                let _ = seen.send(format!("close_track:{track}"));
                send(
                    &mut out,
                    ServerMsg::TrackClosed {
                        track: track + ECHO,
                        reason: TrackClosedReason::Closed,
                    },
                )
                .await;
            }
            ClientMsg::Ping { n } => send(&mut out, ServerMsg::Pong { n }).await,
            ClientMsg::Reauth { token } => {
                let reply = match token.expose() {
                    "bad" => ServerMsg::error("invalid_token", "The token does not verify."),
                    "other" => ServerMsg::error(
                        "reauth_wrong_account",
                        "That token is for another account.",
                    ),
                    _ => ServerMsg::Reauthed {
                        token_expires_at: REAUTH_EXPIRY,
                    },
                };
                send(&mut out, reply).await;
            }
            ClientMsg::Leave => {
                let _ = seen.send("leave".into());
                conn.close(0u32.into(), b"");
                return;
            }
            ClientMsg::Hello { .. } | ClientMsg::Unknown => {}
        }
    }
    let line = match conn.closed().await {
        quinn::ConnectionError::ApplicationClosed(c) => format!("closed:{}", c.error_code),
        other => format!("closed:{other}"),
    };
    let _ = seen.send(line);
}

/// Writes `records` records of `MAX_FRAME` bytes (starting with the track index and the
/// record number) on a reliable stream of each of `tracks` bulk tracks, all at once. Reports
/// `bulk:<bytes the client let in>:<bytes in all>` once every record is written or none
/// has gone out for 500 ms (the client's flow control holds the rest back).
async fn bulk_streams(conn: quinn::Connection, seen: Seen, tracks: u32, records: u32) {
    let accepted = Arc::new(AtomicU64::new(0));
    let mut writers = tokio::task::JoinSet::new();
    for i in 0..tracks {
        let mut s = conn.open_uni().await.unwrap();
        let accepted = accepted.clone();
        writers.spawn(async move {
            let header = UniHeader::Reliable { track: BULK + i }.encode();
            if s.write_all(&header).await.is_err() {
                return;
            }
            for j in 0..records {
                let mut record = vec![0u8; MAX_FRAME as usize];
                record[..4].copy_from_slice(&i.to_be_bytes());
                record[4..8].copy_from_slice(&j.to_be_bytes());
                if write_record(&mut s, &record).await.is_err() {
                    return;
                }
                accepted.fetch_add(u64::from(MAX_FRAME), Ordering::Relaxed);
            }
            let _ = s.finish();
        });
    }
    let total = u64::from(tracks) * u64::from(records) * u64::from(MAX_FRAME);
    let (mut last, mut still) = (0, 0);
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = accepted.load(Ordering::Relaxed);
        if now == total {
            break;
        }
        if now == last && now > 0 {
            still += 1;
            if still == 5 {
                break;
            }
        } else {
            (last, still) = (now, 0);
        }
    }
    let _ = seen.send(format!("bulk:{}:{total}", accepted.load(Ordering::Relaxed)));
    while writers.join_next().await.is_some() {}
}

/// Every datagram comes back on the echo track with the same seq.
async fn echo_datagrams(conn: quinn::Connection) {
    while let Ok(data) = conn.read_datagram().await {
        let Ok(frame) = decode_datagram(data) else {
            continue;
        };
        let _ = conn.send_datagram(encode_datagram(
            frame.track + ECHO,
            frame.seq,
            &frame.payload,
        ));
    }
}

/// Every lossy stream and reliable stream comes back on the echo track.
async fn echo_streams(conn: quinn::Connection) {
    while let Ok(mut recv) = conn.accept_uni().await {
        let conn = conn.clone();
        tokio::spawn(async move {
            let Ok(header) = read_uni_header(&mut recv).await else {
                return;
            };
            let Ok(mut out) = conn.open_uni().await else {
                return;
            };
            match header {
                UniHeader::Lossy { track, seq } => {
                    let Ok(payload) = read_lossy_payload(&mut recv, 10 << 20).await else {
                        return;
                    };
                    let _ = write_lossy_stream(&mut out, track + ECHO, seq, &payload).await;
                }
                UniHeader::Reliable { track } => {
                    let header = UniHeader::Reliable {
                        track: track + ECHO,
                    }
                    .encode();
                    if out.write_all(&header).await.is_err() {
                        return;
                    }
                    while let Ok(Some(record)) = read_record(&mut recv, 10 << 20).await {
                        if write_record(&mut out, &record).await.is_err() {
                            return;
                        }
                    }
                    let _ = out.finish();
                }
            }
        });
    }
}

// ---- helpers ---------------------------------------------------------------------------

async fn next(session: &mut Session) -> Event {
    tokio::time::timeout(WAIT, session.next_event())
        .await
        .expect("no event in time")
        .expect("the session ended")
}

/// The next frame, skipping other events.
async fn next_frame(session: &mut Session) -> (Arc<TrackInfo>, Option<u32>, Bytes) {
    loop {
        if let Event::Frame {
            track,
            seq,
            payload,
        } = next(session).await
        {
            return (track, seq, payload);
        }
    }
}

async fn opened(session: &mut Session) -> Arc<TrackInfo> {
    match next(session).await {
        Event::TrackOpened(info) => info,
        other => panic!("expected TrackOpened, got {other:?}"),
    }
}

/// Every remaining event up to and including `Closed`, then checks that `None` follows.
async fn drain_to_closed(session: &mut Session) -> (Vec<Event>, CloseReason) {
    let mut before = Vec::new();
    loop {
        match next(session).await {
            Event::Closed(reason) => {
                let end = tokio::time::timeout(WAIT, session.next_event())
                    .await
                    .unwrap();
                assert!(end.is_none(), "an event after Closed: {end:?}");
                return (before, reason);
            }
            other => before.push(other),
        }
    }
}

// ---- tests -----------------------------------------------------------------------------

#[test]
fn handles_are_clone_send_sync() {
    fn check<T: Clone + Send + Sync + 'static>() {}
    fn send<T: Send + 'static>() {}
    check::<Track>();
    check::<SessionHandle>();
    check::<StreamClient>();
    send::<Session>();
}

/// Every buffer a frame is read into is sized by the server's `max_frame_bytes`: a server
/// cannot raise it past the ceiling.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_welcome_cannot_raise_the_frame_limit_past_the_ceiling() {
    let fake = Fake::start().await;
    let session = fake
        .client("good")
        .join(ROOM_GREEDY, JoinOptions::default())
        .await
        .unwrap();
    assert_eq!(
        session.limits().max_frame_bytes,
        silicon_stream::proto::MAX_FRAME_BYTES_CEILING
    );
}

/// A caller that stops waiting for `close` (a timeout, a `select!`) must not leave the track
/// open on the server.
#[tokio::test]
async fn a_close_that_is_dropped_still_closes_the_track() {
    let mut fake = Fake::start().await;
    let session = fake.join().await;
    let notes = session
        .open_track("notes", Mode::Reliable, None)
        .await
        .unwrap();
    notes.send("last words").await.unwrap();
    // Polled once and dropped: the flush it waits for takes a round trip.
    tokio::select! {
        biased;
        done = notes.close() => panic!("the close finished at once: {done:?}"),
        () = std::future::ready(()) => {}
    }
    assert!(notes.is_closed());
    assert_eq!(
        fake.saw("close_track:").await,
        format!("close_track:{}", notes.id())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_open_send_receive_reauth_ping_leave() {
    let mut fake = Fake::start().await;
    let mut session = fake.join().await;
    assert!(
        fake.saw("hello:")
            .await
            .ends_with(&format!(":true:{}", silicon_stream::USER_AGENT))
    );

    // state from welcome
    assert_eq!(session.id(), ALICE_SESSION);
    assert_eq!(session.you(), &alice());
    assert_eq!(session.room().id, ROOM_OK);
    assert!(session.can_send());
    assert!(session.receive());
    assert_eq!(session.limits().max_frame_bytes, MAX_FRAME);
    assert_eq!(session.members(), vec![member(BOB_SESSION, bob())]);
    let tracks = session.tracks();
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].name, "status");
    assert_eq!(session.track(1).unwrap().sender, bob());

    // reliable: frames come back in order on the echo track
    let chat = session
        .open_track("chat", Mode::Reliable, "text/plain")
        .await
        .unwrap();
    assert_eq!(
        (chat.id(), chat.name(), chat.mode()),
        (10, "chat", Mode::Reliable)
    );
    assert_eq!(chat.info().content_type.as_deref(), Some("text/plain"));
    let echo = opened(&mut session).await;
    assert_eq!((echo.id, echo.sender.clone()), (10 + ECHO, bob()));
    assert_eq!(session.track(10 + ECHO).unwrap().name, "chat");
    for i in 0..100 {
        chat.send(format!("message {i}")).await.unwrap();
    }
    for i in 0..100 {
        let (track, seq, payload) = next_frame(&mut session).await;
        assert_eq!(
            (track.id, track.mode, seq),
            (10 + ECHO, Mode::Reliable, None)
        );
        assert_eq!(payload, Bytes::from(format!("message {i}")));
    }

    // a clone sends on the same stream from another task
    let clone = chat.clone();
    tokio::spawn(async move { clone.send("from a task").await.unwrap() })
        .await
        .unwrap();
    assert_eq!(next_frame(&mut session).await.2, Bytes::from("from a task"));

    // lossy: small frames go as datagrams, big ones on their own streams; seq counts up
    let video = session
        .open_track("video", Mode::Lossy, None)
        .await
        .unwrap();
    assert_eq!(opened(&mut session).await.id, video.id() + ECHO);
    video.send(Bytes::from_static(b"small")).await.unwrap();
    video.send(vec![9u8; 4000]).await.unwrap();
    let mut got = [
        next_frame(&mut session).await,
        next_frame(&mut session).await,
    ];
    got.sort_by_key(|(_, seq, _)| *seq);
    assert_eq!((got[0].1, &got[0].2[..]), (Some(0), &b"small"[..]));
    assert_eq!((got[1].1, got[1].2.len()), (Some(1), 4000));
    assert!(
        got.iter()
            .all(|(t, _, _)| t.mode == Mode::Lossy && t.id == video.id() + ECHO)
    );

    // limits are enforced before sending
    let too_big = video
        .send(vec![0u8; MAX_FRAME as usize + 1])
        .await
        .unwrap_err();
    assert_eq!(too_big.code(), "frame_too_large");
    let too_big = chat
        .send(vec![0u8; MAX_FRAME as usize + 1])
        .await
        .unwrap_err();
    assert!(matches!(
        too_big,
        Error::Invalid {
            code: "frame_too_large",
            ..
        }
    ));
    chat.send(vec![1u8; MAX_FRAME as usize]).await.unwrap();
    assert_eq!(next_frame(&mut session).await.2.len(), MAX_FRAME as usize);

    // replies
    let rtt = session.ping().await.unwrap();
    assert!(rtt < WAIT);
    assert_eq!(session.reauth("fresh").await.unwrap(), REAUTH_EXPIRY);
    assert_eq!(session.token_expires_at(), REAUTH_EXPIRY);
    let bad = session.reauth("bad").await.unwrap_err();
    assert_eq!((bad.code(), bad.status()), ("invalid_token", None));
    let other = session.handle().reauth("other").await.unwrap_err();
    assert_eq!(other.code(), "reauth_wrong_account");
    let denied = session
        .open_track("denied", Mode::Reliable, None)
        .await
        .unwrap_err();
    assert!(
        matches!(&denied, Error::Api { status: None, error } if error.code == "send_not_allowed")
    );
    let silent = session
        .open_track("silent", Mode::Reliable, None)
        .await
        .unwrap_err();
    assert!(matches!(
        silent,
        Error::Timeout {
            what: "open_track",
            ..
        }
    ));
    let local = session
        .open_track("bad name", Mode::Lossy, None)
        .await
        .unwrap_err();
    assert_eq!(local.code(), "invalid_track_name");
    let local = session.open_track("ok", Mode::Lossy, "").await.unwrap_err();
    assert_eq!(local.code(), "invalid_content_type");

    // closing a track: the peer hears close_track; sends then fail
    chat.close().await.unwrap();
    assert_eq!(fake.saw("close_track:").await, "close_track:10");
    match next(&mut session).await {
        Event::TrackClosed {
            track,
            info,
            reason,
            own,
        } => {
            assert_eq!(
                (track, reason, own),
                (10 + ECHO, TrackClosedReason::Closed, false)
            );
            assert_eq!(info.unwrap().name, "chat");
        }
        other => panic!("expected TrackClosed, got {other:?}"),
    }
    assert!(chat.is_closed());
    let closed = chat.send("late").await.unwrap_err();
    assert_eq!(closed.code(), "closed");
    chat.close().await.unwrap();

    // leaving: the peer hears leave, the session ends with Left
    let handle = session.handle();
    handle.leave().await.unwrap();
    assert_eq!(fake.saw("leave").await, "leave");
    let (_, reason) = drain_to_closed(&mut session).await;
    assert_eq!(reason, CloseReason::Left);
    assert!(handle.is_closed());
    assert_eq!(handle.close_reason(), Some(CloseReason::Left));
    assert_eq!(handle.ping().await.unwrap_err().code(), "closed");
    assert_eq!(video.send("x").await.unwrap_err().code(), "closed");
    handle.leave().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_events_drops_and_kick() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;

    // members joining and leaving
    session
        .open_track("members", Mode::Reliable, None)
        .await
        .unwrap();
    match next(&mut session).await {
        Event::MemberJoined(m) => assert_eq!(m.id, "si:carol"),
        other => panic!("expected MemberJoined, got {other:?}"),
    }
    match next(&mut session).await {
        Event::MemberLeft {
            session: s,
            member,
            reason,
        } => {
            assert_eq!((s, reason), (CAROL_SESSION, MemberLeftReason::Disconnected));
            assert_eq!(member.unwrap().id, "si:carol");
        }
        other => panic!("expected MemberLeft, got {other:?}"),
    }
    assert_eq!(session.members().len(), 1);

    // losing send: AccessChanged, then this session's track closes
    let revoked = session
        .open_track("revoke", Mode::Reliable, None)
        .await
        .unwrap();
    assert!(matches!(
        next(&mut session).await,
        Event::AccessChanged { can_send: false }
    ));
    match next(&mut session).await {
        Event::TrackClosed {
            track,
            reason,
            own,
            info,
        } => {
            assert_eq!(
                (track, reason, own),
                (revoked.id(), TrackClosedReason::AccessRemoved, true)
            );
            assert_eq!(info.unwrap().name, "revoke");
        }
        other => panic!("expected TrackClosed, got {other:?}"),
    }
    assert!(!session.can_send());
    assert!(revoked.is_closed());
    let e = revoked.send("x").await.unwrap_err();
    assert_eq!(e.code(), "closed");
    assert!(e.message().contains("access_removed"), "{}", e.message());

    // a server error about a track, and a datagram for a track nobody announced
    let stray = session
        .open_track("stray", Mode::Lossy, None)
        .await
        .unwrap();
    match next(&mut session).await {
        Event::Error { code, track, .. } => assert_eq!(
            (code.as_str(), track),
            ("frame_too_large", Some(stray.id()))
        ),
        other => panic!("expected Error, got {other:?}"),
    }
    // a lossy frame above max_frame_bytes
    session
        .open_track("oversize", Mode::Lossy, None)
        .await
        .unwrap();
    opened(&mut session).await;
    let deadline = tokio::time::Instant::now() + WAIT;
    while session.stats().dropped_incoming < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{:?}",
            session.stats()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // kicked while waiting for a reply: the call fails with the kick, then Kicked, Closed
    let e = session
        .open_track("kick-me", Mode::Reliable, None)
        .await
        .unwrap_err();
    assert_eq!(e.kick_reason(), Some(KickReason::AccessRemoved), "{e:?}");
    let (before, reason) = drain_to_closed(&mut session).await;
    assert!(
        matches!(
            before.as_slice(),
            [Event::Kicked {
                reason: KickReason::AccessRemoved,
                ..
            }]
        ),
        "{before:?}"
    );
    assert_eq!(
        reason,
        CloseReason::Kicked {
            reason: KickReason::AccessRemoved,
            message: "test kick: access_removed".into()
        }
    );
    assert_eq!(
        stray.send("x").await.unwrap_err().kick_reason(),
        Some(KickReason::AccessRemoved)
    );
    assert!(session.ping().await.unwrap_err().kick_reason().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_code_alone_reports_the_kick() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;
    let e = session
        .open_track("close-only", Mode::Reliable, None)
        .await
        .unwrap_err();
    assert_eq!(e.kick_reason(), Some(KickReason::RoomDeleted), "{e:?}");
    let (before, reason) = drain_to_closed(&mut session).await;
    assert!(before.is_empty(), "{before:?}");
    assert_eq!(
        reason,
        CloseReason::Kicked {
            reason: KickReason::RoomDeleted,
            message: String::new()
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_hellos_are_typed_errors() {
    let fake = Fake::start().await;
    let client = fake.client("good");

    let e = client
        .join(ROOM_NOT_FOUND, JoinOptions::default())
        .await
        .unwrap_err();
    assert!(e.is_not_found(), "{e:?}");
    assert_eq!(e.message(), "test kick: not_found");

    let e = fake
        .client("expired")
        .join(ROOM_OK, JoinOptions::default())
        .await
        .unwrap_err();
    assert!(e.is_signed_out(), "{e:?}");

    let e = client
        .join(ROOM_CLOSE_ONLY, JoinOptions::default())
        .await
        .unwrap_err();
    assert_eq!(e.kick_reason(), Some(KickReason::RoomFull), "{e:?}");

    let e = client
        .join(ROOM_SILENT, JoinOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(
            e,
            Error::Timeout {
                what: "welcome",
                ..
            }
        ),
        "{e:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn untrusted_certificates_are_refused() {
    let fake = Fake::start().await;
    let client = StreamClient::builder()
        .api_url(&fake.api_url)
        .access_token("good")
        .connect_timeout(Duration::from_secs(20))
        .build()
        .unwrap();
    // `localhost` is 127.0.0.1 and ::1; the peer is on 127.0.0.1 only. Its certificate
    // refusal is final: the client must not go on to time out on ::1 and report that.
    let start = std::time::Instant::now();
    let e = client
        .join(ROOM_OK, JoinOptions::default())
        .await
        .unwrap_err();
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );
    assert!(matches!(e, Error::Transport { .. }), "{e:?}");
    assert!(
        e.message().to_lowercase().contains("certificate"),
        "{}",
        e.message()
    );
    assert!(e.hint().unwrap().contains("ca_cert"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_session_closes_the_connection() {
    let mut fake = Fake::start().await;
    let options = JoinOptions {
        receive: false,
        client_name: Some("loopback-test/1".into()),
        ..Default::default()
    };
    let session = fake.client("good").join(ROOM_OK, options).await.unwrap();
    assert_eq!(
        fake.saw("hello:").await,
        format!("hello:{ROOM_OK}:false:loopback-test/1")
    );
    assert!(!session.receive());
    let track = session
        .open_track("chat", Mode::Reliable, None)
        .await
        .unwrap();
    let handle = session.handle();
    drop(session);
    assert_eq!(fake.saw("closed:").await, "closed:0");
    assert_eq!(handle.closed().await, CloseReason::Left);
    assert_eq!(track.send("x").await.unwrap_err().code(), "closed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_frame_buffer_drops_lossy_frames() {
    let fake = Fake::start().await;
    let options = JoinOptions {
        frame_buffer: 1,
        ..Default::default()
    };
    let mut session = fake.client("good").join(ROOM_OK, options).await.unwrap();
    let flood = session
        .open_track("flood", Mode::Lossy, None)
        .await
        .unwrap();
    opened(&mut session).await;
    for i in 0..50u32 {
        flood.send(i.to_be_bytes().to_vec()).await.unwrap();
    }
    let deadline = tokio::time::Instant::now() + WAIT;
    while session.stats().dropped_incoming == 0 {
        assert!(tokio::time::Instant::now() < deadline, "nothing dropped");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // the session still works: the buffered frame comes out, control still flows
    let (_, seq, _) = next_frame(&mut session).await;
    assert!(seq.is_some());
    session.ping().await.unwrap();
    session.leave().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_before_track_opened_are_held_briefly() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;
    let track = session
        .open_track("early", Mode::Reliable, None)
        .await
        .unwrap();
    // The reliable stream arrived 200 ms before its track_opened: its frames wait for it,
    // so TrackOpened comes first. The datagram that came that early is held too, then
    // dropped: it names a reliable track.
    assert_eq!(opened(&mut session).await.id, track.id() + ECHO);
    let (info, seq, payload) = next_frame(&mut session).await;
    assert_eq!(
        (info.id, seq, &payload[..]),
        (track.id() + ECHO, None, &b"early bird"[..])
    );
    assert_eq!(next_frame(&mut session).await.2, Bytes::from("second"));
    // The datagram reader (its own task) drops the held datagram once the track_opened
    // shows it names a reliable track; the frames above can come out before that task runs.
    let deadline = tokio::time::Instant::now() + WAIT;
    while session.stats().dropped_incoming == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the early datagram was never dropped"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(session.stats().dropped_incoming, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_datagram_before_track_opened_is_held_and_delivered() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;
    let track = session
        .open_track("early-lossy", Mode::Lossy, None)
        .await
        .unwrap();
    let mut got = Vec::new();
    let deadline = tokio::time::Instant::now() + WAIT;
    while got.len() < 2 {
        let event = tokio::time::timeout_at(deadline, session.next_event())
            .await
            .expect("frames in time")
            .expect("an event");
        if let Event::Frame {
            track: info,
            seq,
            payload,
        } = event
        {
            assert_eq!(info.id, track.id() + ECHO);
            got.push((seq, payload));
        }
    }
    assert_eq!(
        got,
        vec![
            (Some(0), Bytes::from("first")),
            (Some(1), Bytes::from("second"))
        ]
    );
    assert_eq!(session.stats().dropped_incoming, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_just_after_track_closed_are_still_delivered() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;
    let track = session
        .open_track("late-close", Mode::Reliable, None)
        .await
        .unwrap();
    assert_eq!(opened(&mut session).await.id, track.id() + ECHO);
    assert!(matches!(
        next(&mut session).await,
        Event::TrackClosed { own: false, .. }
    ));
    // Well within TRACK_WAIT: the track is remembered as just closed.
    let (info, seq, payload) =
        tokio::time::timeout(Duration::from_secs(2), next_frame(&mut session))
            .await
            .expect("the frame without waiting for TRACK_WAIT");
    assert_eq!(
        (info.id, seq, &payload[..]),
        (track.id() + ECHO, None, &b"sent while open"[..])
    );
    assert!(session.track(track.id() + ECHO).is_none(), "still closed");
    assert_eq!(session.stats().dropped_incoming, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_reliable_stream_is_reported_to_the_app() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;
    let track = session
        .open_track("orphan", Mode::Reliable, None)
        .await
        .unwrap();
    // After TRACK_WAIT (5 s) without a track_opened, the stream is stopped and reported.
    let event = tokio::time::timeout(Duration::from_secs(8), session.next_event())
        .await
        .expect("an event in time")
        .expect("the session is open");
    match event {
        Event::Error { code, track: t, .. } => {
            assert_eq!(code, "unknown_track");
            assert_eq!(t, Some(track.id() + ECHO));
        }
        other => panic!("expected an error event, got {other:?}"),
    }
    assert_eq!(session.stats().dropped_incoming, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replies_do_not_wait_for_unread_events() {
    let fake = Fake::start().await;
    let session = fake.join().await;
    // 1000 control events the app does not read (far more than used to fit): ping and
    // open_track replies must still come through.
    session
        .open_track("flood-1000", Mode::Lossy, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    session.ping().await.unwrap();
    session
        .open_track("after", Mode::Lossy, None)
        .await
        .unwrap();
    assert_eq!(session.members().len(), 1001);
    assert!(!session.is_closed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_app_that_never_reads_events_is_closed_with_a_reason() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;
    session
        .open_track("flood-5000", Mode::Lossy, None)
        .await
        .unwrap();
    let reason = tokio::time::timeout(WAIT, session.closed())
        .await
        .expect("the session closes");
    match &reason {
        CloseReason::Lost { message } => assert!(message.contains("next_event"), "{message}"),
        other => panic!("expected Lost, got {other:?}"),
    }
    // The events that fit are still there, then Closed.
    let (before, last) = drain_to_closed(&mut session).await;
    assert_eq!(last, reason);
    assert_eq!(before.len(), 4096);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_tracks_closed_before_their_streams_arrive_loses_no_frame() {
    let fake = Fake::start().await;
    let mut session = fake.join().await;
    // 600 short reliable tracks of another session, each opened and closed on the control
    // stream 300 ms before its stream (with the frame sent while it was open) arrives: many
    // more than the 256 most recently closed tracks.
    let n = 600u32;
    session
        .open_track(&format!("burst-{n}"), Mode::Reliable, None)
        .await
        .unwrap();
    let mut frames = std::collections::BTreeSet::new();
    let mut closed = 0;
    // Well within TRACK_WAIT (5 s): no stream waits for a track it cannot find.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    while frames.len() < n as usize {
        let event = tokio::time::timeout_at(deadline, session.next_event())
            .await
            .unwrap_or_else(|_| panic!("only {} of {n} frames in time", frames.len()))
            .expect("the session is open");
        match event {
            Event::Frame { track, payload, .. } => {
                let i = track.id - BURST;
                assert_eq!(track.name, format!("short{i}"));
                assert_eq!(payload, Bytes::from(format!("short {i}")));
                assert!(frames.insert(i), "frame {i} twice");
            }
            Event::TrackClosed { own: false, .. } => closed += 1,
            Event::TrackOpened(_) => {}
            other => panic!("unexpected event {other:?}"),
        }
    }
    // Every frame came after its track's TrackClosed (allowed, and documented).
    assert_eq!(closed, n);
    assert_eq!(session.stats().dropped_incoming, 0);
    assert!(session.tracks().iter().all(|t| t.id < BURST));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_reader_lets_in_a_bounded_amount_of_reliable_data_and_gets_all_of_it() {
    let mut fake = Fake::start().await;
    let mut session = fake
        .client("good")
        .join(
            ROOM_OK,
            JoinOptions {
                frame_buffer: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // 16 reliable tracks of 1.5 MiB each (24 MiB) arrive while the app reads nothing. Each
    // per-stream window alone (1.25 MB) would let nearly all of it in (about 21 MB); the
    // connection's receive window (8 MiB) stops the server after about 8 MiB plus the frame
    // each track's reader holds.
    let (tracks, records) = (16u32, 24u32);
    session
        .open_track(&format!("bulk-{tracks}x{records}"), Mode::Reliable, None)
        .await
        .unwrap();
    let report = fake.saw_within("bulk:", Duration::from_secs(30)).await;
    let mut parts = report["bulk:".len()..].split(':');
    let accepted: u64 = parts.next().unwrap().parse().unwrap();
    let total: u64 = parts.next().unwrap().parse().unwrap();
    assert!(
        accepted < total,
        "nothing held the server back: {accepted} of {total}"
    );
    assert!(
        accepted <= 14 << 20,
        "the client let in {accepted} bytes without reading them"
    );

    // Once the app reads, every frame arrives, in order on each track.
    let mut next_record = vec![0u32; tracks as usize];
    let mut got = 0;
    while got < tracks * records {
        match next(&mut session).await {
            Event::Frame { track, payload, .. } => {
                let i = track.id - BULK;
                assert_eq!(payload.len(), MAX_FRAME as usize);
                let index = u32::from_be_bytes(payload[..4].try_into().unwrap());
                let record = u32::from_be_bytes(payload[4..8].try_into().unwrap());
                assert_eq!((index, record), (i, next_record[i as usize]));
                next_record[i as usize] += 1;
                got += 1;
            }
            Event::TrackOpened(_) => {}
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert!(next_record.iter().all(|&n| n == records));
    assert_eq!(session.stats().dropped_incoming, 0);
    session.ping().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_send_only_session_gets_replies_without_reading_events() {
    let fake = Fake::start().await;
    let session = fake
        .client("good")
        .join(
            ROOM_OK,
            JoinOptions {
                receive: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(!session.receive());
    // A busy room: 1000 events the app never reads.
    session
        .open_track("flood-1000", Mode::Lossy, None)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    session.ping().await.unwrap();
    session
        .open_track("after", Mode::Lossy, None)
        .await
        .unwrap();
    // A reauth in time keeps working, so the session is not kicked token_expired.
    assert_eq!(session.reauth("fresh").await.unwrap(), REAUTH_EXPIRY);
    assert_eq!(session.token_expires_at(), REAUTH_EXPIRY);
    assert!(!session.is_closed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_whose_events_are_discarded_lives_on_its_handle() {
    let fake = Fake::start().await;
    let mut session = fake
        .client("good")
        .join(
            ROOM_OK,
            JoinOptions {
                receive: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    // The pattern the Session docs show for apps that do not care about events.
    let handle = session.handle();
    let drain = tokio::spawn(async move {
        let mut n = 0usize;
        while session.next_event().await.is_some() {
            n += 1;
        }
        n
    });
    // More events than may wait unread.
    handle
        .open_track("flood-5000", Mode::Lossy, None)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + WAIT;
    while handle.members().len() < 5001 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the flood never ended"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handle.ping().await.unwrap();
    assert!(!handle.is_closed());
    handle.leave().await.unwrap();
    assert_eq!(handle.close_reason(), Some(CloseReason::Left));
    // 5000 MemberJoined, then Closed.
    let n = tokio::time::timeout(WAIT, drain).await.unwrap().unwrap();
    assert_eq!(n, 5001);
}

// ---- post-quantum keys -----------------------------------------------------------------

/// Joins over QUIC with a peer that knows only one key exchange, so that is the one they use.
#[tokio::test]
async fn quic_uses_post_quantum_keys_and_an_older_server_still_works() {
    for group in [X25519MLKEM768, X25519] {
        let fake = Fake::start_with(CryptoProvider {
            kx_groups: vec![group],
            ..rustls::crypto::aws_lc_rs::default_provider()
        })
        .await;
        fake.join().await;
    }
}

/// The API over `https://`: the group both sides agreed on, without a second round trip.
#[tokio::test]
async fn https_prefers_post_quantum_keys_and_an_older_server_still_works() {
    use std::io::{Read, Write};
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    for (groups, expected) in [
        (vec![X25519MLKEM768, X25519], X25519MLKEM768),
        (vec![X25519], X25519),
    ] {
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der()));
        let tls = rustls::ServerConfig::builder_with_provider(Arc::new(CryptoProvider {
            kx_groups: groups,
            ..rustls::crypto::aws_lc_rs::default_provider()
        }))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)
        .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let (mut tcp, _) = listener.accept().unwrap();
            let mut conn = rustls::ServerConnection::new(Arc::new(tls)).unwrap();
            let mut stream = rustls::Stream::new(&mut conn, &mut tcp);
            let mut request = [0; 1024];
            assert!(stream.read(&mut request).unwrap() > 0);
            let answer = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n";
            stream.write_all(answer.as_bytes()).unwrap();
            let group = conn.negotiated_key_exchange_group().unwrap().name();
            (group, conn.handshake_kind())
        });
        let client = StreamClient::builder()
            .api_url(format!("https://localhost:{port}"))
            .ca_cert_pem(cert.cert.pem())
            .build()
            .unwrap();
        client.meta().await.unwrap_err();
        let agreed = (expected.name(), Some(rustls::HandshakeKind::Full));
        assert_eq!(server.join().unwrap(), agreed);
    }
}
