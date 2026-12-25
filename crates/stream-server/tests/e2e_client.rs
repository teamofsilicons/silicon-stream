//! End to end: the real Rust package (`silicon_stream::StreamClient`) against the real server
//! (in process, on 127.0.0.1:0) and the fake Silicon Accounts from `common`. This guards
//! client <-> server interop: the HTTP API, QUIC sessions (join, tracks, reliable and lossy
//! frames), HTTP send, WebSocket peers, live rule changes, reauth and token expiry.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common::{ALICE, BOB, CAROL, TestServer, User, WAIT, WsEvent, is_kicked};
use silicon_stream::{
    Bytes, CloseReason, CreateRoom, Event, JoinOptions, KickReason, MemberLeftReason, Mode, Room,
    RuleSpec, Session, StreamClient, TrackClosedReason, TrackInfo, UpdateRoom, Via, parse_rule,
};

fn client_with(server: &TestServer, token: String) -> StreamClient {
    StreamClient::builder()
        .api_url(&server.base)
        .access_token(token)
        .ca_cert_pem(&server.cert_pem)
        .build()
        .unwrap()
}

fn client(server: &TestServer, user: &User) -> StreamClient {
    client_with(server, server.token(user))
}

fn rule(text: &str) -> Option<RuleSpec> {
    Some(parse_rule(text).unwrap())
}

async fn open_room(owner: &StreamClient) -> Room {
    owner
        .create_room(&CreateRoom {
            name: Some("e2e".into()),
            join: rule("everyone"),
            send: None,
        })
        .await
        .unwrap()
}

async fn join(client: &StreamClient, room: &Room) -> Session {
    client.join(room.id, JoinOptions::default()).await.unwrap()
}

/// The next event within `wait`.
async fn next_within(session: &mut Session, wait: Duration) -> Event {
    tokio::time::timeout(wait, session.next_event())
        .await
        .expect("an event in time")
        .expect("the session is still open")
}

/// Skips events until one matches.
async fn wait_for(session: &mut Session, what: &str, pred: impl Fn(&Event) -> bool) -> Event {
    wait_within(session, what, WAIT, pred).await
}

async fn wait_within(
    session: &mut Session,
    what: &str,
    wait: Duration,
    pred: impl Fn(&Event) -> bool,
) -> Event {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let event = tokio::time::timeout(left, session.next_event())
            .await
            .unwrap_or_else(|_| panic!("no {what} in time"))
            .unwrap_or_else(|| panic!("the session ended before {what}"));
        if pred(&event) {
            return event;
        }
    }
}

/// The next frame, skipping other events.
async fn next_frame(session: &mut Session) -> (Arc<TrackInfo>, Option<u32>, Bytes) {
    match wait_for(session, "a frame", |e| matches!(e, Event::Frame { .. })).await {
        Event::Frame {
            track,
            seq,
            payload,
        } => (track, seq, payload),
        _ => unreachable!(),
    }
}

/// Reads events up to `Event::Closed` and returns its reason; `next_event` is `None` after.
async fn closed_reason(session: &mut Session) -> CloseReason {
    let reason = match wait_for(session, "Closed", |e| matches!(e, Event::Closed(_))).await {
        Event::Closed(reason) => reason,
        _ => unreachable!(),
    };
    assert!(session.next_event().await.is_none());
    reason
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_api_through_the_client() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let meta = alice.meta().await.unwrap();
    assert_eq!(meta.app_id, "silicon-stream");
    assert_eq!(meta.quic.port, server.quic.port());
    assert_eq!(meta.quic.alpn, "silicon-stream/1");
    assert_eq!(meta.accounts_url, server.accounts.url);
    assert_eq!(alice.me().await.unwrap().id, "si:alice");

    let room = alice
        .create_room(&CreateRoom {
            name: Some("demo".into()),
            join: rule(&format!("only:C:Bob,c:bob,{}", ALICE.uuid)),
            send: None,
        })
        .await
        .unwrap();
    assert_eq!(room.owner.uuid, ALICE.uuid);
    // resolved, lowercased, deduplicated; the owner may be listed too
    let ids: Vec<_> = room.join.accounts().iter().map(|a| a.id.as_str()).collect();
    assert_eq!(ids, ["c:bob", "si:alice"]);
    assert_eq!(room.send.mode(), "everyone");
    let listed = alice.list_rooms().await.unwrap();
    assert_eq!(
        listed.iter().map(|r| r.id).collect::<Vec<_>>(),
        [room.id],
        "{listed:?}"
    );

    // bob may join: he sees the room; carol may not: not found, like a missing room
    let bob = client(&server, &BOB);
    assert_eq!(bob.get_room(room.id).await.unwrap().name, "demo");
    assert!(bob.list_rooms().await.unwrap().is_empty());
    let carol = client(&server, &CAROL);
    let e = carol.get_room(room.id).await.unwrap_err();
    assert!(e.is_not_found(), "{e:?}");
    let e = bob
        .update_room(
            room.id,
            &UpdateRoom {
                name: Some("mine".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!((e.code(), e.status()), ("forbidden", Some(403)));
    let e = bob.delete_room(room.id).await.unwrap_err();
    assert_eq!(e.status(), Some(403));

    let e = alice
        .update_room(
            room.id,
            &UpdateRoom {
                join: rule("only:si:nobody,c:bob"),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!((e.code(), e.status()), ("unknown_account", Some(422)));
    assert!(e.message().contains("si:nobody"), "{}", e.message());

    let updated = alice
        .update_room(
            room.id,
            &UpdateRoom {
                name: Some(String::new()),
                send: rule("except:c:bob"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.name, "");
    assert_eq!(updated.send.mode(), "except");
    assert!(updated.updated_at >= room.updated_at);

    // signed out: no token, a token for another app, an expired token
    let anon = StreamClient::builder()
        .api_url(&server.base)
        .build()
        .unwrap();
    assert!(anon.me().await.unwrap_err().is_signed_out());
    assert!(anon.meta().await.is_ok(), "meta needs no token");
    let other_app = server
        .accounts
        .mint(&BOB, "calc", 600, &server.accounts.url, "k1");
    let e = client_with(&server, other_app).me().await.unwrap_err();
    assert!(e.is_signed_out() && e.status() == Some(401), "{e:?}");
    let expired = server
        .accounts
        .mint(&BOB, "silicon-stream", -600, &server.accounts.url, "k1");
    assert!(
        client_with(&server, expired)
            .list_rooms()
            .await
            .unwrap_err()
            .is_signed_out()
    );

    alice.delete_room(room.id).await.unwrap();
    assert!(alice.get_room(room.id).await.unwrap_err().is_not_found());
    assert!(alice.list_rooms().await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quic_sessions_relay_reliable_and_lossy_frames() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut bob = join(&client(&server, &BOB), &room).await;
    let mut carol = join(&client(&server, &CAROL), &room).await;
    let mut sender = alice
        .join(
            room.id,
            JoinOptions {
                receive: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(sender.can_send());
    assert_eq!(sender.you().id, "si:alice");
    assert_eq!(sender.members().len(), 2);
    let sender_id = sender.id();
    match wait_for(
        &mut bob,
        "alice joining",
        |e| matches!(e, Event::MemberJoined(m) if m.session == sender_id),
    )
    .await
    {
        Event::MemberJoined(m) => {
            assert_eq!(
                (m.uuid, m.receive, m.via),
                (ALICE.uuid.into(), false, Via::Quic)
            );
        }
        _ => unreachable!(),
    }

    // reliable: in order, never dropped, a 200 KB frame whole
    let chat = sender
        .open_track("chat", Mode::Reliable, "text/plain")
        .await
        .unwrap();
    for i in 0..200u32 {
        chat.send(format!("msg {i}")).await.unwrap();
    }
    let big = Bytes::from(
        (0..200_000u32)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<u8>>(),
    );
    chat.send(big.clone()).await.unwrap();
    for listener in [&mut bob, &mut carol] {
        for i in 0..200u32 {
            let (track, seq, payload) = next_frame(listener).await;
            assert_eq!((track.id, seq), (chat.id(), None));
            assert_eq!(track.sender.uuid, ALICE.uuid);
            assert_eq!(track.content_type.as_deref(), Some("text/plain"));
            assert_eq!(payload, format!("msg {i}"));
        }
        assert_eq!(next_frame(listener).await.2, big);
    }

    // lossy: small frames as datagrams, a 200 KB one on a lossy stream; seq is kept
    let audio = sender.open_track("audio", Mode::Lossy, None).await.unwrap();
    for i in 0..5u32 {
        audio.send(format!("a{i}")).await.unwrap();
    }
    audio.send(big.clone()).await.unwrap();
    for listener in [&mut bob, &mut carol] {
        let mut got = BTreeMap::new();
        while got.len() < 6 {
            let (track, seq, payload) = next_frame(listener).await;
            assert_eq!((track.id, track.mode), (audio.id(), Mode::Lossy));
            got.insert(seq.expect("lossy frames carry seq"), payload);
        }
        assert_eq!(got.keys().copied().collect::<Vec<_>>(), [0, 1, 2, 3, 4, 5]);
        assert_eq!(got[&0], "a0");
        assert_eq!(got[&5], big);
    }

    // a session never gets its own frames
    let mine = bob.open_track("bob", Mode::Reliable, None).await.unwrap();
    mine.send("from bob").await.unwrap();
    assert_eq!(next_frame(&mut carol).await.2, "from bob");
    chat.send("marker").await.unwrap();
    assert_eq!(next_frame(&mut bob).await.2, "marker");

    // close_track and leave reach the others
    chat.close().await.unwrap();
    let chat_id = chat.id();
    wait_for(&mut bob, "chat closing", |e| {
        matches!(e, Event::TrackClosed { track, reason: TrackClosedReason::Closed, own: false, .. } if *track == chat_id)
    })
    .await;
    sender.leave().await.unwrap();
    assert_eq!(closed_reason(&mut sender).await, CloseReason::Left);
    wait_for(&mut carol, "alice leaving", |e| {
        matches!(e, Event::MemberLeft { session, reason: MemberLeftReason::Left, .. } if *session == sender_id)
    })
    .await;
    // her open lossy track went with her
    let audio_id = audio.id();
    assert!(carol.track(audio_id).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_joiner_gets_only_later_frames() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut carol = join(&client(&server, &CAROL), &room).await;
    let sender = join(&alice, &room).await;
    let chat = sender
        .open_track("chat", Mode::Reliable, None)
        .await
        .unwrap();
    chat.send("before").await.unwrap();
    // carol got it, so the server relayed it before bob joins
    assert_eq!(next_frame(&mut carol).await.2, "before");
    let mut bob = join(&client(&server, &BOB), &room).await;
    assert_eq!(
        bob.tracks().iter().map(|t| t.id).collect::<Vec<_>>(),
        [chat.id()],
        "welcome lists the open track"
    );
    chat.send("after").await.unwrap();
    assert_eq!(next_frame(&mut bob).await.2, "after");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_send_reaches_quic_sessions_including_the_first_lossy_frame() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut bob = join(&client(&server, &BOB), &room).await;

    // The first frame of an HTTP-send lossy track goes out right behind its track_opened, so
    // its datagram usually overtakes it; the client holds it until the track is known.
    for name in ["pos1", "pos2", "pos3"] {
        let receipt = alice
            .send_http(
                room.id,
                name,
                Mode::Lossy,
                "application/json",
                Bytes::from_static(b"{\"x\":1}"),
            )
            .await
            .unwrap();
        assert_eq!(receipt.delivered_to, 1);
        let (track, seq, payload) = next_frame(&mut bob).await;
        assert_eq!(
            (track.name.as_str(), track.via, seq, &payload[..]),
            (name, Via::Http, Some(0), &b"{\"x\":1}"[..])
        );
        assert_eq!(track.content_type.as_deref(), Some("application/json"));
        assert_eq!(track.sender.uuid, ALICE.uuid);
    }

    let receipt = alice
        .send_http(room.id, "log", Mode::Reliable, None, "line 1")
        .await
        .unwrap();
    let (track, seq, payload) = next_frame(&mut bob).await;
    assert_eq!(
        (track.id, seq, &payload[..]),
        (receipt.track, None, &b"line 1"[..])
    );
    alice
        .send_http(room.id, "log", Mode::Reliable, None, "line 2")
        .await
        .unwrap();
    assert_eq!(next_frame(&mut bob).await.2, "line 2");

    let e = alice
        .send_http(room.id, "log", Mode::Lossy, None, "x")
        .await
        .unwrap_err();
    assert_eq!((e.code(), e.status()), ("mode_mismatch", Some(409)));
    let too_big = vec![0u8; silicon_stream::proto::DEFAULT_MAX_FRAME_BYTES as usize + 1];
    let e = alice
        .send_http(room.id, "big", Mode::Reliable, None, too_big)
        .await
        .unwrap_err();
    assert_eq!((e.code(), e.status()), ("payload_too_large", Some(413)));
    // carol may join but not send
    alice
        .update_room(
            room.id,
            &UpdateRoom {
                send: rule("except:c:carol"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let e = client(&server, &CAROL)
        .send_http(room.id, "chat", Mode::Reliable, None, "hi")
        .await
        .unwrap_err();
    assert_eq!((e.code(), e.status()), ("send_not_allowed", Some(403)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rule_changes_apply_to_live_client_sessions() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = alice
        .create_room(&CreateRoom {
            name: None,
            join: rule("only:c:bob,c:carol"),
            send: None,
        })
        .await
        .unwrap();
    let mut bob = join(&client(&server, &BOB), &room).await;
    let mut carol = join(&client(&server, &CAROL), &room).await;
    let voice = carol
        .open_track("voice", Mode::Reliable, None)
        .await
        .unwrap();
    let voice_id = voice.id();
    wait_for(
        &mut bob,
        "carol's track",
        |e| matches!(e, Event::TrackOpened(t) if t.id == voice_id),
    )
    .await;

    // carol loses send: her track closes (access_removed), then access_changed(false)
    let set_send = |text: &'static str| UpdateRoom {
        send: rule(text),
        ..Default::default()
    };
    alice
        .update_room(room.id, &set_send("except:c:carol"))
        .await
        .unwrap();
    let closed = next_within(&mut carol, WAIT).await;
    assert!(
        matches!(closed, Event::TrackClosed { track, reason: TrackClosedReason::AccessRemoved, own: true, .. } if track == voice_id),
        "{closed:?}"
    );
    let changed = next_within(&mut carol, WAIT).await;
    assert!(
        matches!(changed, Event::AccessChanged { can_send: false }),
        "{changed:?}"
    );
    assert!(!carol.can_send() && voice.is_closed());
    assert!(voice.send("x").await.is_err());
    let e = carol
        .open_track("again", Mode::Reliable, None)
        .await
        .unwrap_err();
    assert_eq!(e.code(), "send_not_allowed");
    wait_for(&mut bob, "carol's track closing", |e| {
        matches!(e, Event::TrackClosed { track, reason: TrackClosedReason::AccessRemoved, own: false, .. } if *track == voice_id)
    })
    .await;

    // and gets it back
    alice
        .update_room(room.id, &set_send("everyone"))
        .await
        .unwrap();
    wait_for(&mut carol, "access_changed(true)", |e| {
        matches!(e, Event::AccessChanged { can_send: true })
    })
    .await;
    let again = carol
        .open_track("again", Mode::Reliable, None)
        .await
        .unwrap();
    again.send("back").await.unwrap();
    assert_eq!(next_frame(&mut bob).await.2, "back");

    // bob is no longer allowed in: kicked, the others see him leave
    let bob_session = bob.id();
    alice
        .update_room(
            room.id,
            &UpdateRoom {
                join: rule("only:c:carol"),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    wait_for(&mut bob, "the kick", |e| {
        matches!(
            e,
            Event::Kicked {
                reason: KickReason::AccessRemoved,
                ..
            }
        )
    })
    .await;
    assert!(matches!(
        closed_reason(&mut bob).await,
        CloseReason::Kicked {
            reason: KickReason::AccessRemoved,
            ..
        }
    ));
    wait_for(&mut carol, "bob leaving", |e| {
        matches!(e, Event::MemberLeft { session, reason: MemberLeftReason::Kicked, .. } if *session == bob_session)
    })
    .await;
    // and a new join reads as a missing room
    let e = client(&server, &BOB)
        .join(room.id, JoinOptions::default())
        .await
        .unwrap_err();
    assert!(e.is_not_found(), "{e:?}");
    assert_eq!(e.kick_reason(), Some(KickReason::NotFound));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reauth_keeps_a_session_and_expiry_ends_one() {
    let server = TestServer::start_with(|c| c.token_grace = Duration::from_secs(1)).await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let url = server.accounts.url.clone();

    // bob joins with a token that expires in 3 s, then reauths
    let short = server.accounts.mint(&BOB, "silicon-stream", 3, &url, "k1");
    let bob = join(&client_with(&server, short), &room).await;
    let first = bob.token_expires_at();
    let e = bob.reauth(server.token(&CAROL)).await.unwrap_err();
    assert_eq!(e.code(), "reauth_wrong_account");
    let e = bob.reauth("not-a-token").await.unwrap_err();
    assert_eq!(e.code(), "invalid_token");
    let renewed = bob.reauth(server.token(&BOB)).await.unwrap();
    assert!(renewed > first + time::Duration::minutes(5), "{renewed}");
    assert_eq!(bob.token_expires_at(), renewed);

    // carol does not: she is kicked token_expired after exp + grace
    let short = server
        .accounts
        .mint(&CAROL, "silicon-stream", 2, &url, "k1");
    let mut carol = join(&client_with(&server, short), &room).await;
    wait_within(
        &mut carol,
        "the expiry kick",
        Duration::from_secs(10),
        |e| {
            matches!(
                e,
                Event::Kicked {
                    reason: KickReason::TokenExpired,
                    ..
                }
            )
        },
    )
    .await;
    let reason = closed_reason(&mut carol).await;
    assert!(
        matches!(
            reason,
            CloseReason::Kicked {
                reason: KickReason::TokenExpired,
                ..
            }
        ),
        "{reason:?}"
    );

    // bob, past his first token's exp + grace, is still in
    tokio::time::sleep(Duration::from_secs(2)).await;
    bob.ping().await.unwrap();
    assert!(!bob.is_closed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn websocket_and_quic_sessions_interoperate() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut quic = join(&alice, &room).await;
    let mut ws = server.ws(&BOB, room.id).await;
    assert_eq!(ws.welcome().members.len(), 1);
    wait_for(
        &mut quic,
        "the WebSocket member",
        |e| matches!(e, Event::MemberJoined(m) if m.via == Via::Ws && m.uuid == BOB.uuid),
    )
    .await;

    // WebSocket -> QUIC
    let reliable = ws.open_track("ws-chat", Mode::Reliable).await;
    ws.send_frame(Mode::Reliable, reliable.id, 0, b"hello from ws")
        .await;
    let (track, seq, payload) = next_frame(&mut quic).await;
    assert_eq!(
        (track.id, track.via, track.sender.uuid, seq, &payload[..]),
        (
            reliable.id,
            Via::Ws,
            BOB.uuid.into(),
            None,
            &b"hello from ws"[..]
        )
    );
    let lossy = ws.open_track("ws-pos", Mode::Lossy).await;
    ws.send_frame(Mode::Lossy, lossy.id, 7, b"pos 7").await;
    let (track, seq, payload) = next_frame(&mut quic).await;
    assert_eq!(
        (track.id, seq, &payload[..]),
        (lossy.id, Some(7), &b"pos 7"[..])
    );

    // QUIC -> WebSocket
    let chat = quic
        .open_track("q-chat", Mode::Reliable, "text/plain")
        .await
        .unwrap();
    chat.send("hello from quic").await.unwrap();
    let frame = ws.frame().await;
    assert_eq!(
        (frame.track, frame.mode, &frame.payload[..]),
        (chat.id(), Mode::Reliable, &b"hello from quic"[..])
    );
    let pos = quic.open_track("q-pos", Mode::Lossy, None).await.unwrap();
    pos.send("p0").await.unwrap();
    let frame = ws.frame().await;
    assert_eq!(
        (frame.track, frame.mode, frame.seq, &frame.payload[..]),
        (pos.id(), Mode::Lossy, 0, &b"p0"[..])
    );

    // deleting the room kicks both transports
    alice.delete_room(room.id).await.unwrap();
    assert!(matches!(
        closed_reason(&mut quic).await,
        CloseReason::Kicked {
            reason: KickReason::RoomDeleted,
            ..
        }
    ));
    ws.wait_for("the kick", |m| is_kicked(m, KickReason::RoomDeleted))
        .await;
    match ws.next().await {
        WsEvent::Closed(Some((code, reason))) => {
            assert_eq!((code, reason.as_str()), (4000, "room_deleted"));
        }
        other => panic!("expected the WebSocket to close, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hello_refusals_come_back_as_errors() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let private = alice.create_room(&CreateRoom::default()).await.unwrap();
    // a room bob may not join and a room that does not exist look the same
    for id in [private.id, silicon_stream::Uuid::now_v7()] {
        let e = client(&server, &BOB)
            .join(id, JoinOptions::default())
            .await
            .unwrap_err();
        assert!(e.is_not_found(), "{e:?}");
    }
    let foreign = server.accounts.foreign_token(&BOB);
    let e = client_with(&server, foreign)
        .join(private.id, JoinOptions::default())
        .await
        .unwrap_err();
    assert!(e.is_signed_out(), "{e:?}");
    assert_eq!(e.kick_reason(), Some(KickReason::Unauthorized));
    // the owner always may
    let session = join(&alice, &private).await;
    assert!(session.can_send());
    session.leave().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_receives_more_reliable_tracks_than_quinns_default_stream_limit() {
    // The server keeps one uni stream open per (reliable track, listener); quinn allows 100
    // concurrent incoming uni streams unless the client raises it.
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut bob = join(&client(&server, &BOB), &room).await;
    let mut senders = Vec::new();
    let mut tracks = Vec::new();
    for _ in 0..5 {
        let sender = alice
            .join(
                room.id,
                JoinOptions {
                    receive: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for t in 0..30 {
            tracks.push(
                sender
                    .open_track(&format!("t{t}"), Mode::Reliable, None)
                    .await
                    .unwrap(),
            );
        }
        senders.push(sender);
    }
    for track in &tracks {
        track.send(format!("on {}", track.id())).await.unwrap();
    }
    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < tracks.len() {
        let (track, _, payload) = next_frame(&mut bob).await;
        assert_eq!(payload, format!("on {}", track.id));
        seen.insert(track.id);
    }
    assert!(!bob.is_closed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_shutdown_tells_client_sessions_to_reconnect() {
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut bob = join(&client(&server, &BOB), &room).await;
    let _accounts_and_dir = server.stop().await;
    wait_for(
        &mut bob,
        "the shutdown error",
        |e| matches!(e, Event::Error { code, .. } if code == "server_shutdown"),
    )
    .await;
    match closed_reason(&mut bob).await {
        CloseReason::Lost { message } => assert!(message.contains("server_shutdown"), "{message}"),
        other => panic!("expected Lost (reconnect), got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_room_at_the_reliable_track_cap_never_stalls_a_listener() {
    // The server keeps one uni stream per (reliable track, listener). A room holds at most
    // MAX_RELIABLE_TRACKS_PER_ROOM reliable tracks, well within the stream credit clients
    // give, so a full room never leaves a listener without credit (frames and replies
    // stuck); one more reliable track is refused at its source instead.
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut bob = join(&client(&server, &BOB), &room).await;
    let max = silicon_stream::proto::MAX_RELIABLE_TRACKS_PER_ROOM as usize;
    let mut senders = Vec::new();
    let mut tracks = Vec::new();
    while tracks.len() < max {
        let sender = alice
            .join(
                room.id,
                JoinOptions {
                    receive: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for t in 0..32 {
            if tracks.len() == max {
                break;
            }
            tracks.push(
                sender
                    .open_track(&format!("t{t}"), Mode::Reliable, None)
                    .await
                    .unwrap(),
            );
        }
        senders.push(sender);
    }
    let extra = alice
        .join(
            room.id,
            JoinOptions {
                receive: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let refused = extra
        .open_track("one-too-many", Mode::Reliable, None)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), "too_many_tracks", "{refused:?}");
    // Lossy tracks are not limited this way.
    extra.open_track("video", Mode::Lossy, None).await.unwrap();
    for track in &tracks {
        track.send(format!("on {}", track.id())).await.unwrap();
    }
    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < tracks.len() {
        let (track, _, payload) = next_frame(&mut bob).await;
        assert_eq!(payload, format!("on {}", track.id));
        seen.insert(track.id);
    }
    bob.ping().await.unwrap();
    assert!(!bob.is_closed());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_behind_on_events_still_gets_every_reliable_frame() {
    // Bob does not read events for longer than the client's 5 s track wait, while far more
    // control events pile up than used to fit its event queue. The track_opened for chat
    // must still be applied in time, so the chat stream is kept, not stopped (which made
    // the server drop every later chat frame for bob).
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut bob = join(&client(&server, &BOB), &room).await;
    let sender = join(&alice, &room).await;
    for n in 0..200 {
        let t = sender
            .open_track(&format!("churn{n}"), Mode::Lossy, None)
            .await
            .unwrap();
        t.close().await.unwrap();
    }
    let chat = sender
        .open_track("chat", Mode::Reliable, "text/plain")
        .await
        .unwrap();
    chat.send("first").await.unwrap();
    // Replies are not stuck behind the unread events either.
    bob.ping().await.unwrap();
    tokio::time::sleep(Duration::from_secs(6)).await;
    for n in 0..5 {
        chat.send(format!("later {n}")).await.unwrap();
    }
    let mut got = Vec::new();
    while got.len() < 6 {
        let (track, _, payload) = next_frame(&mut bob).await;
        assert_eq!(track.id, chat.id());
        got.push(String::from_utf8(payload.to_vec()).unwrap());
    }
    assert_eq!(got[0], "first");
    assert_eq!(got[5], "later 4");
    assert_eq!(bob.stats().dropped_incoming, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_big_welcome_reaches_the_client_whole() {
    // 300 open tracks with long names: a welcome of well over 64 KiB, which the server used
    // to cut down (and clients could not read). It comes whole now.
    let server = TestServer::start_with(|c| c.max_tracks_per_session = 300).await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let sender = join(&alice, &room).await;
    let content_type = "application/".to_owned() + &"x".repeat(100);
    let mut tracks = Vec::new();
    for n in 0..300 {
        let name = format!("{n:03}-{}", "n".repeat(60));
        tracks.push(
            sender
                .open_track(&name, Mode::Lossy, content_type.as_str())
                .await
                .unwrap(),
        );
    }
    let bob = join(&client(&server, &BOB), &room).await;
    let seen = bob.tracks();
    assert_eq!(seen.len(), 300);
    assert_eq!(
        seen[299].content_type.as_deref(),
        Some(content_type.as_str())
    );
    assert_eq!(bob.members().len(), 1);
    let welcome_len: usize = seen
        .iter()
        .map(|t| serde_json::to_vec(&**t).unwrap().len())
        .sum();
    assert!(welcome_len > silicon_stream::proto::MAX_CONTROL_BYTES);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_over_the_cap_are_refused_early() {
    let server = TestServer::start_with(|c| c.max_connections = 1).await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let first = join(&alice, &room).await;
    // QUIC: refused in the handshake, before any token check.
    let e = client(&server, &BOB)
        .join(room.id, JoinOptions::default())
        .await
        .unwrap_err();
    assert!(e.is_transport(), "{e:?}");
    assert!(e.message().contains("server_busy"), "{e:?}");
    // WebSocket: 503 server_busy instead of the upgrade.
    let url = format!(
        "ws://{}/v1/rooms/{}/ws",
        server.base.trim_start_matches("http://"),
        room.id
    );
    match tokio_tungstenite::connect_async(url.as_str()).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
            assert_eq!(resp.status().as_u16(), 503);
            let body = String::from_utf8(resp.body().clone().unwrap_or_default()).unwrap();
            assert!(body.contains("server_busy"), "{body}");
        }
        other => panic!("expected a 503, got {:?}", other.map(|_| ())),
    }
    // HTTP calls are not connections.
    alice.get_room(room.id).await.unwrap();
    // A freed slot is usable again.
    first.leave().await.unwrap();
    drop(first);
    let deadline = tokio::time::Instant::now() + WAIT;
    let second = loop {
        match client(&server, &BOB)
            .join(room.id, JoinOptions::default())
            .await
        {
            Ok(session) => break session,
            Err(e) if tokio::time::Instant::now() < deadline => {
                assert!(e.is_transport(), "{e:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("the slot was never freed: {e:?}"),
        }
    };
    second.leave().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_short_track_behind_a_backlog_loses_no_frame() {
    // Bob's frame buffer is full of a bulk backlog while a short track opens, sends three
    // frames and closes (or its sender leaves). Bob's client applies the short track's
    // track_opened and track_closed long before it gets to the track's frames; those frames
    // must still be delivered, not dropped as frames of an unknown track.
    let server = TestServer::start().await;
    let alice = client(&server, &ALICE);
    let room = open_room(&alice).await;
    let mut bob = client(&server, &BOB)
        .join(
            room.id,
            JoinOptions {
                frame_buffer: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for leave in [false, true] {
        let sender = alice
            .join(
                room.id,
                JoinOptions {
                    receive: false,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let bulk = sender
            .open_track("bulk", Mode::Reliable, None)
            .await
            .unwrap();
        for n in 0..48u8 {
            bulk.send(vec![n; 64 * 1024]).await.unwrap();
        }
        let short = sender
            .open_track("short", Mode::Reliable, "text/plain")
            .await
            .unwrap();
        for n in 0..3 {
            short.send(format!("short {n}")).await.unwrap();
        }
        if leave {
            sender.leave().await.unwrap();
        } else {
            short.close().await.unwrap();
        }
        let (mut bulk_got, mut short_got) = (Vec::new(), Vec::new());
        while bulk_got.len() < 48 || short_got.len() < 3 {
            let (track, _, payload) = next_frame(&mut bob).await;
            if track.id == bulk.id() {
                assert_eq!(payload.len(), 64 * 1024);
                bulk_got.push(payload[0]);
            } else {
                assert_eq!(track.id, short.id(), "leave = {leave}");
                short_got.push(String::from_utf8(payload.to_vec()).unwrap());
            }
        }
        assert_eq!(bulk_got, (0..48u8).collect::<Vec<_>>(), "leave = {leave}");
        assert_eq!(
            short_got,
            ["short 0", "short 1", "short 2"],
            "leave = {leave}"
        );
        assert_eq!(bob.stats().dropped_incoming, 0, "leave = {leave}");
        if !leave {
            sender.leave().await.unwrap();
        }
    }
    bob.ping().await.unwrap();
    assert!(!bob.is_closed());
}
