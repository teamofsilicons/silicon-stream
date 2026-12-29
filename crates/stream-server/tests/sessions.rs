//! Live sessions over QUIC and WebSocket, and the HTTP virtual sender, against the real
//! server and a fake Silicon Accounts.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::time::Duration;

use axum::http::StatusCode;
use common::*;
use futures::FutureExt;
use serde_json::json;
use silicon_stream_proto::{
    ClientMsg, KickReason, MemberLeftReason, Mode, ServerMsg, Token, TrackClosedReason, UniHeader,
    Via, read_control, read_record, write_control, write_record,
};
use uuid::Uuid;

const QUIET: Duration = Duration::from_millis(400);
const MAX: u32 = 1024 * 1024;

async fn public_room(t: &TestServer) -> Uuid {
    t.create_room(&ALICE, json!({"join": {"mode": "everyone"}}))
        .await
        .id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hello_failures_are_kicks() {
    let t = TestServer::start().await;
    let private = t.create_room(&ALICE, json!({})).await.id;
    let cases = [
        (
            "garbage token",
            "nope".to_owned(),
            private,
            KickReason::Unauthorized,
        ),
        (
            "expired",
            t.accounts
                .mint(&ALICE, "silicon-stream", -120, ISSUER, "k1"),
            private,
            KickReason::Unauthorized,
        ),
        (
            "wrong aud",
            t.accounts.mint(&ALICE, "calc", 600, ISSUER, "k1"),
            private,
            KickReason::Unauthorized,
        ),
        ("private room", t.token(&BOB), private, KickReason::NotFound),
        (
            "no such room",
            t.token(&BOB),
            Uuid::now_v7(),
            KickReason::NotFound,
        ),
    ];
    for (what, token, room, reason) in cases {
        let peer = t.quic_hello(&token, room, true).await;
        assert!(is_kicked(&peer.first, reason), "{what}: {:?}", peer.first);
        assert_eq!(
            peer.closed().await,
            Some((1, reason.as_str().to_owned())),
            "{what}"
        );
    }

    // The first message must be hello.
    let (_endpoint, conn) = t.quic_connect(default_transport()).await;
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    write_control(&mut send, &ClientMsg::Ping { n: 1 })
        .await
        .unwrap();
    let msg: ServerMsg = read_control(&mut recv).await.unwrap().unwrap();
    assert!(is_kicked(&msg, KickReason::ProtocolError), "{msg:?}");

    // A second hello is a protocol error too.
    let mut peer = t.quic(&ALICE, private).await;
    peer.send_msg(&ClientMsg::Hello {
        token: Token::new(t.token(&ALICE)),
        room: private,
        receive: true,
        client: None,
    })
    .await;
    let msg = peer
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&msg, KickReason::ProtocolError));
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_rules_and_owner() {
    let t = TestServer::start().await;
    let only = t
        .create_room(&ALICE, json!({"join": {"mode": "only", "accounts": ["c:bob"]}, "send": {"mode": "only", "accounts": []}}))
        .await
        .id;
    let except = t
        .create_room(
            &ALICE,
            json!({"join": {"mode": "except", "accounts": ["si:mallory", "si:alice"]}}),
        )
        .await
        .id;
    let everyone = public_room(&t).await;

    let bob = t.quic(&BOB, only).await;
    let w = bob.welcome();
    assert_eq!(w.you.id, "c:bob");
    assert!(!w.can_send, "send is owner only");
    assert!(w.receive);
    assert_eq!(w.room.id, only);
    assert_eq!(w.limits.max_frame_bytes, MAX);
    let carol = t.quic_hello(&t.token(&CAROL), only, true).await;
    assert!(is_kicked(&carol.first, KickReason::NotFound));
    let owner = t.quic(&ALICE, only).await;
    assert!(owner.welcome().can_send, "the owner may always send");
    assert_eq!(owner.welcome().members.len(), 1, "bob is there");
    assert_eq!(owner.welcome().members[0].id, "c:bob");

    let mallory = t.quic_hello(&t.token(&MALLORY), except, true).await;
    assert!(is_kicked(&mallory.first, KickReason::NotFound));
    t.quic(&CAROL, except).await;
    let owner = t.quic(&ALICE, except).await;
    assert!(
        owner.welcome().can_send,
        "excluding the owner does not lock them out"
    );

    t.quic(&MALLORY, everyone).await;
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn room_full() {
    let t = TestServer::start_with(|c| c.max_members = 2).await;
    let room = public_room(&t).await;
    let _a = t.quic(&ALICE, room).await;
    let _b = t.quic(&BOB, room).await;
    let c = t.quic_hello(&t.token(&CAROL), room, true).await;
    assert!(is_kicked(&c.first, KickReason::RoomFull), "{:?}", c.first);
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reliable_order_over_1000_frames_without_echo() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    let mut bob = t.quic(&BOB, room).await;
    alice
        .wait_for(
            "member_joined",
            |m| matches!(m, ServerMsg::MemberJoined { member } if member.id == "c:bob"),
        )
        .await;
    let track = alice
        .open_track("chat", Mode::Reliable, Some("text/plain"))
        .await;
    assert_eq!(track.via, Via::Quic);
    let seen = bob
        .wait_for("track_opened", |m| {
            matches!(m, ServerMsg::TrackOpened { .. })
        })
        .await;
    assert!(
        matches!(seen, ServerMsg::TrackOpened { req: None, ref track } if track.name == "chat" && track.content_type.as_deref() == Some("text/plain"))
    );

    let sender = tokio::spawn({
        let mut stream = alice.reliable_stream(track.id).await;
        async move {
            for i in 0..1000u32 {
                write_record(&mut stream, format!("frame-{i}").as_bytes())
                    .await
                    .unwrap();
            }
            stream
        }
    });
    let (header, mut stream) = bob.accept_uni(WAIT).await.expect("no reliable stream");
    assert_eq!(header, UniHeader::Reliable { track: track.id });
    for i in 0..1000u32 {
        let record = tokio::time::timeout(WAIT, read_record(&mut stream, MAX))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(record, format!("frame-{i}").as_bytes(), "frame {i}");
    }
    let _stream = sender.await.unwrap();
    assert!(
        alice.accept_uni(QUIET).await.is_none(),
        "a sender never gets its own frames"
    );

    // Closing the track finishes the listener's stream; the closer gets no track_closed.
    alice
        .send_msg(&ClientMsg::CloseTrack { track: track.id })
        .await;
    let closed = bob
        .wait_for("track_closed", |m| {
            matches!(m, ServerMsg::TrackClosed { .. })
        })
        .await;
    assert!(matches!(
        closed,
        ServerMsg::TrackClosed {
            reason: TrackClosedReason::Closed,
            ..
        }
    ));
    assert!(
        read_record(&mut stream, MAX).await.unwrap().is_none(),
        "stream finished"
    );
    alice
        .send_msg(&ClientMsg::CloseTrack { track: track.id })
        .await;
    let err = alice
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(
        matches!(err, ServerMsg::Error { ref code, track: Some(_), .. } if code == "unknown_track"),
        "{err:?}"
    );
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lossy_datagrams_and_large_lossy_streams() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    let mut bob = t.quic(&BOB, room).await;
    let track = alice.open_track("video", Mode::Lossy, None).await;
    bob.wait_for("track_opened", |m| {
        matches!(m, ServerMsg::TrackOpened { .. })
    })
    .await;

    for seq in 1..=5u32 {
        alice.datagram(track.id, seq, format!("small-{seq}").as_bytes());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let frame = bob.datagram_frame(WAIT).await.expect("no datagram");
    assert_eq!(frame.track, track.id);
    assert!((1..=5).contains(&frame.seq));
    assert_eq!(frame.payload, format!("small-{}", frame.seq).as_bytes());

    let big: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    alice.lossy_stream(track.id, 99, &big).await;
    let (header, mut stream) = bob.accept_uni(WAIT).await.expect("no lossy stream");
    assert_eq!(
        header,
        UniHeader::Lossy {
            track: track.id,
            seq: 99
        }
    );
    let payload = stream.read_to_end(1 << 20).await.unwrap();
    assert_eq!(payload, big);
    assert!(alice.datagram_frame(QUIET).await.is_none(), "no echo");

    // A datagram on a reliable track is dropped and reported once (with the track id).
    let chat = alice.open_track("chat", Mode::Reliable, None).await;
    alice.datagram(chat.id, 1, b"wrong");
    alice.datagram(chat.id, 2, b"wrong");
    let err = alice
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(
        matches!(err, ServerMsg::Error { ref code, track: Some(id), .. } if code == "mode_mismatch" && id == chat.id),
        "{err:?}"
    );
    assert!(
        alice.try_msg(QUIET).await.is_none(),
        "reported once per track"
    );
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receive_false_and_late_joiners() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    let chat = alice.open_track("chat", Mode::Reliable, None).await;
    let mut stream = alice.reliable_stream(chat.id).await;
    // Nobody listens yet: accepted and dropped.
    write_record(&mut stream, b"early").await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut carol = t.quic_hello(&t.token(&CAROL), room, false).await;
    assert!(!carol.welcome().receive);
    let bob = t.quic(&BOB, room).await;
    let w = bob.welcome();
    assert_eq!(w.tracks.len(), 1, "late joiners see open tracks");
    assert_eq!(w.tracks[0].id, chat.id);
    assert_eq!(w.members.len(), 2);

    write_record(&mut stream, b"late").await.unwrap();
    let (header, mut incoming) = bob.accept_uni(WAIT).await.expect("no stream");
    assert_eq!(header, UniHeader::Reliable { track: chat.id });
    assert_eq!(
        read_record(&mut incoming, MAX).await.unwrap().unwrap(),
        &b"late"[..],
        "only frames sent after joining"
    );

    let video = alice.open_track("video", Mode::Lossy, None).await;
    alice.datagram(video.id, 1, b"x");
    // Carol still gets control messages, but no frames.
    carol
        .wait_for(
            "track_opened",
            |m| matches!(m, ServerMsg::TrackOpened { track, .. } if track.id == video.id),
        )
        .await;
    assert!(carol.accept_uni(QUIET).await.is_none());
    assert!(carol.datagram_frame(QUIET).await.is_none());
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_patch_kicks_and_revokes() {
    let t = TestServer::start().await;
    let room = t
        .create_room(
            &ALICE,
            json!({"join": {"mode": "only", "accounts": ["c:bob", "c:carol"]}}),
        )
        .await
        .id;
    let path = format!("/v1/rooms/{room}");
    let mut alice = t.quic(&ALICE, room).await;
    let mut bob = t.quic(&BOB, room).await;
    let mut carol = t.quic(&CAROL, room).await;
    let bob_track = bob.open_track("bob-chat", Mode::Reliable, None).await;
    let carol_track = carol.open_track("carol-chat", Mode::Reliable, None).await;
    let mut carol_stream = carol.reliable_stream(carol_track.id).await;
    write_record(&mut carol_stream, b"before").await.unwrap();
    let (_, mut at_alice) = loop {
        let (header, stream) = alice.accept_uni(WAIT).await.expect("carol's stream");
        if header.track() == carol_track.id {
            break (header, stream);
        }
    };
    assert_eq!(
        read_record(&mut at_alice, MAX).await.unwrap().unwrap(),
        &b"before"[..]
    );

    // Bob loses join: kicked; the others see his track close and him leave.
    let (status, body) = t
        .patch(
            &path,
            &ALICE,
            json!({"join": {"mode": "only", "accounts": ["c:carol"]}}),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let kicked = bob
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&kicked, KickReason::AccessRemoved));
    assert_eq!(bob.closed().await, Some((1, "access_removed".to_owned())));
    alice
        .wait_for("bob's track_closed", |m| matches!(m, ServerMsg::TrackClosed { track, reason: TrackClosedReason::Left } if *track == bob_track.id))
        .await;
    let left = alice
        .wait_for("member_left", |m| matches!(m, ServerMsg::MemberLeft { .. }))
        .await;
    assert!(
        matches!(left, ServerMsg::MemberLeft { session, reason: MemberLeftReason::Kicked } if session == bob.welcome().session)
    );

    // Carol loses send: her tracks close, she is told, her frames are dropped.
    let (status, _) = t
        .patch(
            &path,
            &ALICE,
            json!({"send": {"mode": "only", "accounts": []}}),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    carol
        .wait_for("track_closed", |m| matches!(m, ServerMsg::TrackClosed { track, reason: TrackClosedReason::AccessRemoved } if *track == carol_track.id))
        .await;
    let changed = carol
        .wait_for("access_changed", |m| {
            matches!(m, ServerMsg::AccessChanged { .. })
        })
        .await;
    assert!(matches!(
        changed,
        ServerMsg::AccessChanged { can_send: false }
    ));
    alice
        .wait_for("track_closed", |m| matches!(m, ServerMsg::TrackClosed { track, reason: TrackClosedReason::AccessRemoved } if *track == carol_track.id))
        .await;
    assert!(
        read_record(&mut at_alice, MAX).await.unwrap().is_none(),
        "alice's copy of the track finished"
    );
    let _ = write_record(&mut carol_stream, b"after").await;
    let err = carol
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(
        matches!(err, ServerMsg::Error { track: Some(id), .. } if id == carol_track.id),
        "{err:?}"
    );
    assert!(
        alice.accept_uni(QUIET).await.is_none(),
        "dropped frames reach nobody"
    );
    carol
        .send_msg(&ClientMsg::OpenTrack {
            req: 9,
            name: "again".into(),
            mode: Mode::Lossy,
            content_type: None,
        })
        .await;
    let err = carol
        .wait_for("error", |m| {
            matches!(m, ServerMsg::Error { req: Some(9), .. })
        })
        .await;
    assert!(matches!(err, ServerMsg::Error { ref code, .. } if code == "send_not_allowed"));

    // And gets it back.
    t.patch(&path, &ALICE, json!({"send": {"mode": "everyone"}}))
        .await;
    let changed = carol
        .wait_for("access_changed", |m| {
            matches!(m, ServerMsg::AccessChanged { .. })
        })
        .await;
    assert!(matches!(
        changed,
        ServerMsg::AccessChanged { can_send: true }
    ));
    carol.open_track("again", Mode::Lossy, None).await;
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_kicks_everyone() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut bob = t.quic(&BOB, room).await;
    let mut carol = t.ws(&CAROL, room).await;
    let (status, _) = t
        .api(
            reqwest::Method::DELETE,
            &format!("/v1/rooms/{room}"),
            Some(&t.token(&ALICE)),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let msg = bob
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&msg, KickReason::RoomDeleted));
    assert_eq!(bob.closed().await, Some((1, "room_deleted".to_owned())));
    let msg = carol
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&msg, KickReason::RoomDeleted));
    match carol.next().await {
        WsEvent::Closed(Some((code, reason))) => {
            assert_eq!((code, reason.as_str()), (4000, "room_deleted"))
        }
        other => panic!("expected a 4000 close, got {other:?}"),
    }
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reauth_ping_and_token_expiry() {
    let t = TestServer::start_with(|c| c.token_grace = Duration::from_millis(500)).await;
    let room = public_room(&t).await;

    let mut bob = t.quic(&BOB, room).await;
    bob.send_msg(&ClientMsg::Ping { n: 42 }).await;
    assert!(matches!(
        bob.wait_for("pong", |m| matches!(m, ServerMsg::Pong { .. }))
            .await,
        ServerMsg::Pong { n: 42 }
    ));
    bob.send_msg(&ClientMsg::Reauth {
        token: Token::new(t.token(&CAROL)),
    })
    .await;
    let err = bob
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(
        matches!(err, ServerMsg::Error { ref code, .. } if code == "reauth_wrong_account"),
        "{err:?}"
    );
    bob.send_msg(&ClientMsg::Reauth {
        token: Token::new("garbage"),
    })
    .await;
    let err = bob
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(
        matches!(err, ServerMsg::Error { ref code, .. } if code == "invalid_token"),
        "{err:?}"
    );
    bob.send_msg(&ClientMsg::Reauth {
        token: Token::new(t.token(&BOB)),
    })
    .await;
    let reauthed = bob
        .wait_for("reauthed", |m| matches!(m, ServerMsg::Reauthed { .. }))
        .await;
    assert!(
        matches!(reauthed, ServerMsg::Reauthed { token_expires_at } if token_expires_at > time::OffsetDateTime::now_utc() + time::Duration::minutes(9))
    );

    // Unknown message types are answered, not fatal.
    write_control(&mut bob.send, &json!({"t": "wave", "hand": "left"}))
        .await
        .unwrap();
    let err = bob
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(
        matches!(err, ServerMsg::Error { ref code, .. } if code == "unknown_message"),
        "{err:?}"
    );

    // A token that expires: kicked after exp + grace, unless reauthed.
    // (`exp` is in whole seconds, so this one is good for between one and two.)
    let short = t.accounts.mint(&CAROL, "silicon-stream", 2, ISSUER, "k1");
    let mut carol = t.quic_hello(&short, room, true).await;
    carol.welcome();
    let renewed = t.accounts.mint(&MALLORY, "silicon-stream", 2, ISSUER, "k1");
    let mut mallory = t.quic_hello(&renewed, room, true).await;
    mallory.welcome();
    mallory
        .send_msg(&ClientMsg::Reauth {
            token: Token::new(t.token(&MALLORY)),
        })
        .await;
    mallory
        .wait_for("reauthed", |m| matches!(m, ServerMsg::Reauthed { .. }))
        .await;
    let kicked = carol
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&kicked, KickReason::TokenExpired));
    assert_eq!(carol.closed().await, Some((1, "token_expired".to_owned())));
    tokio::time::sleep(Duration::from_millis(500)).await;
    mallory.send_msg(&ClientMsg::Ping { n: 7 }).await;
    let msg = mallory
        .wait_for("pong", |m| {
            matches!(m, ServerMsg::Pong { .. } | ServerMsg::Kicked { .. })
        })
        .await;
    assert!(
        matches!(msg, ServerMsg::Pong { n: 7 }),
        "reauth kept the session: {msg:?}"
    );
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_reliable_listener_is_kicked_too_slow() {
    let t = TestServer::start_with(|c| c.reliable_queue_bytes = 1024 * 1024).await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    // Bob never reads his uni streams; a small stream window makes the server's writes block.
    let mut transport = default_transport();
    transport.stream_receive_window(16_384u32.into());
    let mut bob = t
        .quic_hello_with(&t.token(&BOB), room, true, transport)
        .await;
    bob.welcome();
    let mut carol = t.quic(&CAROL, room).await;
    let track = alice.open_track("bulk", Mode::Reliable, None).await;
    let mut stream = alice.reliable_stream(track.id).await;
    let chunk = vec![7u8; 4096];
    let writer = tokio::spawn(async move {
        // 1.6 MB, paced (about 25 MB/s) so a listener that reads keeps up easily.
        for i in 0..400 {
            if write_record(&mut stream, &chunk).await.is_err() {
                break;
            }
            if i % 32 == 31 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        stream
    });
    let kicked = bob
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&kicked, KickReason::TooSlow), "{kicked:?}");
    let left = alice
        .wait_for("member_left", |m| matches!(m, ServerMsg::MemberLeft { .. }))
        .await;
    assert!(matches!(
        left,
        ServerMsg::MemberLeft {
            reason: MemberLeftReason::Kicked,
            ..
        }
    ));
    // A slow listener does not hurt the others: carol gets every byte.
    let (_, mut incoming) = carol.accept_uni(WAIT).await.expect("carol's stream");
    for i in 0..400 {
        let record = tokio::time::timeout(WAIT, read_record(&mut incoming, MAX))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.map(|r| r.len()), Some(4096), "record {i}");
    }
    let _stream = writer.await.unwrap();
    carol.send_msg(&ClientMsg::Ping { n: 1 }).await;
    carol
        .wait_for("pong", |m| matches!(m, ServerMsg::Pong { n: 1 }))
        .await;
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_send_reaches_a_quic_listener() {
    let t = TestServer::start_with(|c| {
        c.http_track_idle = Duration::from_millis(400);
        c.max_frame_bytes = 4096;
    })
    .await;
    let room = t
        .create_room(&ALICE, json!({"join": {"mode": "everyone"}, "send": {"mode": "except", "accounts": ["c:carol"]}}))
        .await
        .id;
    let mut bob = t.quic(&BOB, room).await;

    let (status, body) = t
        .http_send(
            &ALICE,
            room,
            "track=telemetry",
            Some("application/json"),
            br#"{"x":1}"#.to_vec(),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["delivered_to"], 1);
    let track = body["track"].as_u64().unwrap() as u32;
    let joined = bob
        .wait_for("member_joined", |m| {
            matches!(m, ServerMsg::MemberJoined { .. })
        })
        .await;
    assert!(
        matches!(joined, ServerMsg::MemberJoined { ref member } if member.via == Via::Http && member.id == "si:alice")
    );
    let opened = bob
        .wait_for("track_opened", |m| {
            matches!(m, ServerMsg::TrackOpened { .. })
        })
        .await;
    assert!(
        matches!(opened, ServerMsg::TrackOpened { track: ref info, .. } if info.id == track && info.via == Via::Http && info.mode == Mode::Reliable && info.content_type.as_deref() == Some("application/json"))
    );
    let (header, mut stream) = bob.accept_uni(WAIT).await.expect("no stream");
    assert_eq!(header, UniHeader::Reliable { track });
    assert_eq!(
        read_record(&mut stream, MAX).await.unwrap().unwrap(),
        &br#"{"x":1}"#[..]
    );

    let (status, body) = t
        .http_send(
            &ALICE,
            room,
            "track=telemetry&mode=reliable",
            None,
            b"2".to_vec(),
        )
        .await;
    assert_eq!(
        (status, body["track"].as_u64()),
        (StatusCode::ACCEPTED, Some(u64::from(track)))
    );
    assert_eq!(
        read_record(&mut stream, MAX).await.unwrap().unwrap(),
        &b"2"[..]
    );
    let (status, body) = t
        .http_send(
            &ALICE,
            room,
            "track=telemetry&mode=lossy",
            None,
            b"3".to_vec(),
        )
        .await;
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (StatusCode::CONFLICT, Some("mode_mismatch"))
    );

    let (status, body) = t
        .http_send(&ALICE, room, "track=pos&mode=lossy", None, b"p".to_vec())
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let frame = bob.datagram_frame(WAIT).await.expect("lossy http frame");
    assert_eq!(
        (frame.track, &frame.payload[..]),
        (body["track"].as_u64().unwrap() as u32, &b"p"[..])
    );

    // Errors.
    let (status, body) = t
        .http_send(&CAROL, room, "track=x", None, b"no".to_vec())
        .await;
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (StatusCode::FORBIDDEN, Some("send_not_allowed"))
    );
    let (status, _) = t
        .http_send(&BOB, Uuid::now_v7(), "track=x", None, b"no".to_vec())
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, body) = t
        .http_send(&ALICE, room, "mode=lossy", None, b"no".to_vec())
        .await;
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (StatusCode::BAD_REQUEST, Some("invalid_request"))
    );
    let (status, body) = t
        .http_send(&ALICE, room, "track=bad%20name", None, b"no".to_vec())
        .await;
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (StatusCode::BAD_REQUEST, Some("invalid_track_name"))
    );
    let (status, body) = t
        .http_send(&ALICE, room, "track=big", None, vec![0; 5000])
        .await;
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (StatusCode::PAYLOAD_TOO_LARGE, Some("payload_too_large"))
    );

    // Idle tracks close, then the virtual session leaves.
    let closed = bob
        .wait_for("idle track_closed", |m| matches!(m, ServerMsg::TrackClosed { track: id, reason: TrackClosedReason::Idle } if *id == track))
        .await;
    assert!(matches!(closed, ServerMsg::TrackClosed { .. }));
    bob.wait_for("member_left", |m| {
        matches!(
            m,
            ServerMsg::MemberLeft {
                reason: MemberLeftReason::Left,
                ..
            }
        )
    })
    .await;
    assert!(read_record(&mut stream, MAX).await.unwrap().is_none());
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn websocket_interop_with_quic() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    let mut bob = t.ws(&BOB, room).await;
    assert_eq!(bob.welcome().members[0].via, Via::Quic);
    let joined = alice
        .wait_for("member_joined", |m| {
            matches!(m, ServerMsg::MemberJoined { .. })
        })
        .await;
    assert!(matches!(joined, ServerMsg::MemberJoined { ref member } if member.via == Via::Ws));

    // WebSocket → QUIC, reliable and lossy.
    let chat = bob.open_track("chat", Mode::Reliable).await;
    alice.wait_for("track_opened", |m| matches!(m, ServerMsg::TrackOpened { track, .. } if track.id == chat.id && track.via == Via::Ws)).await;
    for i in 0..3u32 {
        bob.send_frame(Mode::Reliable, chat.id, 77, format!("ws-{i}").as_bytes())
            .await;
    }
    let (header, mut stream) = alice.accept_uni(WAIT).await.expect("no stream from ws");
    assert_eq!(header, UniHeader::Reliable { track: chat.id });
    for i in 0..3u32 {
        assert_eq!(
            read_record(&mut stream, MAX).await.unwrap().unwrap(),
            format!("ws-{i}").as_bytes()
        );
    }
    let pos = bob.open_track("pos", Mode::Lossy).await;
    alice
        .wait_for(
            "track_opened",
            |m| matches!(m, ServerMsg::TrackOpened { track, .. } if track.id == pos.id),
        )
        .await;
    bob.send_frame(Mode::Lossy, pos.id, 7, b"xy").await;
    let frame = alice
        .datagram_frame(WAIT)
        .await
        .expect("no datagram from ws");
    assert_eq!(
        (frame.track, frame.seq, &frame.payload[..]),
        (pos.id, 7, &b"xy"[..])
    );

    // QUIC → WebSocket, reliable and lossy.
    let notes = alice.open_track("notes", Mode::Reliable, None).await;
    let video = alice.open_track("video", Mode::Lossy, None).await;
    bob.wait_for(
        "track_opened",
        |m| matches!(m, ServerMsg::TrackOpened { track, .. } if track.id == video.id),
    )
    .await;
    let mut out = alice.reliable_stream(notes.id).await;
    write_record(&mut out, b"from quic").await.unwrap();
    let frame = bob.frame().await;
    assert_eq!(
        (frame.mode, frame.track, frame.seq, &frame.payload[..]),
        (Mode::Reliable, notes.id, 0, &b"from quic"[..])
    );
    alice.datagram(video.id, 41, b"dg");
    let frame = bob.frame().await;
    assert_eq!(
        (frame.mode, frame.track, frame.seq, &frame.payload[..]),
        (Mode::Lossy, video.id, 41, &b"dg"[..])
    );

    // Leaving tells the others.
    bob.send_msg(&ClientMsg::Leave).await;
    alice.wait_for("track_closed", |m| matches!(m, ServerMsg::TrackClosed { track, reason: TrackClosedReason::Left } if *track == chat.id)).await;
    let left = alice
        .wait_for("member_left", |m| matches!(m, ServerMsg::MemberLeft { .. }))
        .await;
    assert!(matches!(
        left,
        ServerMsg::MemberLeft {
            reason: MemberLeftReason::Left,
            ..
        }
    ));
    match bob.next().await {
        WsEvent::Closed(Some((code, _))) => assert_eq!(code, 1000),
        other => panic!("expected a normal close, got {other:?}"),
    }

    // WebSocket hello failures.
    let mut wrong = t.ws_hello(&t.token(&BOB), room, Uuid::now_v7()).await;
    assert!(
        is_kicked(&wrong.first, KickReason::ProtocolError),
        "{:?}",
        wrong.first
    );
    assert!(
        matches!(wrong.next().await, WsEvent::Closed(Some((4000, ref r))) if r == "protocol_error")
    );
    let mut bad = t.ws_hello("garbage", room, room).await;
    assert!(is_kicked(&bad.first, KickReason::Unauthorized));
    assert!(
        matches!(bad.next().await, WsEvent::Closed(Some((4000, ref r))) if r == "unauthorized")
    );
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_closes_sessions() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut bob = t.quic(&BOB, room).await;
    let mut carol = t.ws(&CAROL, room).await;
    let stop = tokio::spawn(t.stop());
    let msg = bob
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(matches!(msg, ServerMsg::Error { ref code, .. } if code == "server_shutdown"));
    assert_eq!(bob.closed().await, Some((0, "server_shutdown".to_owned())));
    carol
        .wait_for(
            "error",
            |m| matches!(m, ServerMsg::Error { code, .. } if code == "server_shutdown"),
        )
        .await;
    assert!(matches!(
        carol.next().await,
        WsEvent::Closed(Some((1001, _)))
    ));
    stop.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hello_timeout() {
    let t = TestServer::start_with(|c| c.hello_timeout = Duration::from_millis(300)).await;
    let room = public_room(&t).await;
    // QUIC: no control stream at all.
    let (_endpoint, conn) = t.quic_connect(default_transport()).await;
    let closed = tokio::time::timeout(WAIT, conn.closed()).await.unwrap();
    assert!(
        matches!(closed, quinn::ConnectionError::ApplicationClosed(ref c) if c.error_code.into_inner() == 1 && &c.reason[..] == b"protocol_error"),
        "{closed:?}"
    );
    // QUIC: a control stream, but no hello.
    let (_endpoint, conn) = t.quic_connect(default_transport()).await;
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    send.write_all(&[0, 0]).await.unwrap();
    let msg: ServerMsg = read_control(&mut recv).await.unwrap().unwrap();
    assert!(is_kicked(&msg, KickReason::ProtocolError), "{msg:?}");
    // WebSocket: connected, silent.
    let url = format!(
        "ws://{}/v1/rooms/{room}/ws",
        t.base.trim_start_matches("http://")
    );
    let (ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let mut peer = WsPeer::from_stream(ws);
    let msg = peer
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&msg, KickReason::ProtocolError));
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_and_foreign_frames_are_dropped_and_reported() {
    let t = TestServer::start_with(|c| c.max_frame_bytes = 1000).await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    let mut bob = t.quic(&BOB, room).await;
    assert_eq!(bob.welcome().limits.max_frame_bytes, 1000);
    let lossy = alice.open_track("lossy", Mode::Lossy, None).await;
    let reliable = alice.open_track("reliable", Mode::Reliable, None).await;
    let small = alice.open_track("small", Mode::Lossy, None).await;

    let report = |track: u32, code: &'static str| move |m: &ServerMsg| matches!(m, ServerMsg::Error { code: c, track: Some(t), .. } if c == code && *t == track);
    alice.lossy_stream(lossy.id, 1, &[1; 2000]).await;
    alice
        .wait_for(
            "frame_too_large (stream)",
            report(lossy.id, "frame_too_large"),
        )
        .await;
    let mut stream = alice.reliable_stream(reliable.id).await;
    let _ = write_record(&mut stream, &[2; 2000]).await;
    alice
        .wait_for(
            "frame_too_large (record)",
            report(reliable.id, "frame_too_large"),
        )
        .await;
    alice.datagram(small.id, 1, &[3; 1100]);
    alice
        .wait_for(
            "frame_too_large (datagram)",
            report(small.id, "frame_too_large"),
        )
        .await;

    // Bob may not send on alice's track, nor on a track that does not exist.
    bob.datagram(small.id, 2, b"mine?");
    bob.wait_for("not_track_owner", report(small.id, "not_track_owner"))
        .await;
    bob.datagram(4242, 2, b"anyone?");
    bob.wait_for("unknown_track", report(4242, "unknown_track"))
        .await;

    // None of it reached anyone; a valid frame still does.
    assert!(bob.accept_uni(QUIET).await.is_none());
    assert!(
        bob.datagram_frame(Duration::from_millis(50))
            .await
            .is_none()
    );
    alice.datagram(small.id, 9, b"ok");
    assert_eq!(bob.datagram_frame(WAIT).await.unwrap().seq, 9);
    t.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_per_account_are_capped_across_rooms_and_transports() {
    let t = TestServer::start_with(|c| c.max_sessions_per_account = 2).await;
    let room = public_room(&t).await;
    let other = public_room(&t).await;
    let quic = t.quic(&ALICE, room).await;
    let ws = t.ws(&ALICE, other).await;
    // A third live session of alice, in either room, over either transport, is refused.
    let third = t.quic_hello(&t.token(&ALICE), room, true).await;
    assert!(
        is_kicked(&third.first, KickReason::TooManySessions),
        "{:?}",
        third.first
    );
    let third_ws = t.ws_hello(&t.token(&ALICE), other, other).await;
    assert!(
        is_kicked(&third_ws.first, KickReason::TooManySessions),
        "{:?}",
        third_ws.first
    );
    // ...and so is a new HTTP virtual session.
    let (status, body) = t
        .http_send(&ALICE, room, "track=chat", None, b"hi".to_vec())
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "too_many_sessions");
    // Others are not affected.
    let bob = t.quic(&BOB, room).await;
    // A room alice may not join stays not_found, even at the cap.
    let private = t.create_room(&BOB, json!({})).await.id;
    let hidden = t.quic_hello(&t.token(&ALICE), private, true).await;
    assert!(
        is_kicked(&hidden.first, KickReason::NotFound),
        "{:?}",
        hidden.first
    );
    // Leaving frees a place.
    drop(ws);
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let (status, body) = t
            .http_send(&ALICE, room, "track=chat", None, b"hi".to_vec())
            .await;
        if status == StatusCode::ACCEPTED {
            break;
        }
        assert_eq!(body["error"]["code"], "too_many_sessions");
        assert!(
            tokio::time::Instant::now() < deadline,
            "the place was never freed"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Now the HTTP virtual session holds the second place.
    let again = t.quic_hello(&t.token(&ALICE), room, true).await;
    assert!(
        is_kicked(&again.first, KickReason::TooManySessions),
        "{:?}",
        again.first
    );
    drop((quic, bob));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_without_stream_credit_is_kicked_too_slow() {
    let t = TestServer::start_with(|c| c.uni_stream_timeout = Duration::from_millis(500)).await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    // Bob allows the server only 2 concurrent uni streams and never reads them.
    let mut transport = default_transport();
    transport.max_concurrent_uni_streams(2u32.into());
    let mut bob = t
        .quic_hello_with(&t.token(&BOB), room, true, transport)
        .await;
    bob.welcome();
    let mut streams = Vec::new();
    for n in 0..3 {
        let track = alice
            .open_track(&format!("r{n}"), Mode::Reliable, None)
            .await;
        let mut s = alice.reliable_stream(track.id).await;
        write_record(&mut s, b"x").await.unwrap();
        streams.push(s);
    }
    // The third track's stream can never be opened: bob is kicked instead of stalling
    // silently (its ping would never be answered).
    let kicked = bob
        .wait_for("kicked", |m| matches!(m, ServerMsg::Kicked { .. }))
        .await;
    assert!(is_kicked(&kicked, KickReason::TooSlow), "{kicked:?}");
    assert_eq!(bob.closed().await, Some((1, "too_slow".to_owned())));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopped_reliable_track_is_no_longer_sent_or_counted() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let bob = t.quic(&BOB, room).await;
    let (status, body) = t
        .http_send(&ALICE, room, "track=feed", None, b"one".to_vec())
        .await;
    assert_eq!(
        (status, body["delivered_to"].as_u64()),
        (StatusCode::ACCEPTED, Some(1))
    );
    // Bob stops the track's stream: he does not want this track.
    let (header, mut stream) = bob.accept_uni(WAIT).await.expect("the feed stream");
    assert!(matches!(header, UniHeader::Reliable { .. }));
    assert_eq!(
        read_record(&mut stream, MAX).await.unwrap().unwrap(),
        &b"one"[..]
    );
    stream.stop(7u32.into()).unwrap();
    // Once the server has noticed (on its next write), later frames of the track are
    // neither queued for bob nor counted as delivered to him.
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let (_, body) = t
            .http_send(&ALICE, room, "track=feed", None, b"more".to_vec())
            .await;
        if body["delivered_to"] == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "still counted: {body}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (_, body) = t
        .http_send(&ALICE, room, "track=feed", None, b"again".to_vec())
        .await;
    assert_eq!(body["delivered_to"], 0);
    // Other tracks still reach bob.
    let (_, body) = t
        .http_send(&ALICE, room, "track=other", None, b"x".to_vec())
        .await;
    assert_eq!(body["delivered_to"], 1);
    let (_, mut other) = bob.accept_uni(WAIT).await.expect("the other stream");
    assert_eq!(
        read_record(&mut other, MAX).await.unwrap().unwrap(),
        &b"x"[..]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hello_still_verifying_at_shutdown_gets_server_shutdown() {
    let t = TestServer::start_with(|c| c.jwks_refetch_interval = Duration::ZERO).await;
    let room = public_room(&t).await;
    // A token signed with a new key makes the server refetch the JWKS, which is slow: the
    // hellos are still being verified when shutdown closes the rooms.
    t.accounts.add_key("k2", 9);
    t.accounts.delay_jwks(Duration::from_millis(1200));
    let token = t.accounts.foreign_token(&BOB);
    let hello = ClientMsg::Hello {
        token: Token::new(token.clone()),
        room,
        receive: true,
        client: None,
    };
    let (_endpoint, conn) = t.quic_connect(default_transport()).await;
    let (mut send, mut recv) = conn.open_bi().await.unwrap();
    write_control(&mut send, &hello).await.unwrap();
    let url = format!(
        "ws://{}/v1/rooms/{room}/ws",
        t.base.trim_start_matches("http://")
    );
    let (ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    let mut ws = WsPeer::from_stream(ws);
    ws.send_msg(&hello).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let stop = tokio::spawn(t.stop());

    let first: ServerMsg = tokio::time::timeout(WAIT, read_control(&mut recv))
        .await
        .expect("no answer to the hello")
        .unwrap()
        .unwrap();
    assert!(
        matches!(first, ServerMsg::Error { ref code, .. } if code == "server_shutdown"),
        "QUIC: {first:?}"
    );
    let closed = tokio::time::timeout(WAIT, conn.closed()).await.unwrap();
    assert!(
        matches!(closed, quinn::ConnectionError::ApplicationClosed(ref c) if c.error_code.into_inner() == 0 && &c.reason[..] == b"server_shutdown"),
        "{closed:?}"
    );
    match ws.next().await {
        WsEvent::Control(ServerMsg::Error { code, .. }) => assert_eq!(code, "server_shutdown"),
        other => panic!("WebSocket: {other:?}"),
    }
    assert!(matches!(ws.next().await, WsEvent::Closed(Some((1001, _)))));
    stop.await.unwrap();
}

/// Before `hello` is accepted, the server grants no unidirectional-stream credit, so an
/// unauthenticated peer cannot open uni streams to make the server buffer their data (the
/// SECU-1 / PERF-1 memory amplification). After a valid hello the credit arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unauthenticated_peer_gets_no_uni_stream_credit() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    // Connect and open the control (bidi) stream, but send no hello.
    let (_endpoint, conn) = t.quic_connect(default_transport()).await;
    let (_send, _recv) = conn.open_bi().await.unwrap();
    // Opening a client->server uni stream and writing to it cannot make progress: the server
    // advertises zero uni-stream credit until a hello is accepted. `open_uni` stays pending.
    let opened = tokio::time::timeout(Duration::from_secs(2), async {
        let mut s = conn.open_uni().await?;
        s.write_all(&UniHeader::Reliable { track: 1 }.encode())
            .await?;
        // Try to write a 1 MiB record; without credit this never completes.
        write_record(&mut s, &vec![0u8; 1024 * 1024]).await?;
        Ok::<_, anyhow::Error>(())
    })
    .await;
    assert!(
        opened.is_err(),
        "an unauthenticated peer was able to open and fill a uni stream: {opened:?}"
    );
    drop(conn);

    // A joined session does get the credit and can send a reliable frame.
    let mut alice = t.quic(&ALICE, room).await;
    let bob = t.quic(&BOB, room).await;
    let track = alice.open_track("chat", Mode::Reliable, None).await;
    let mut stream = alice.reliable_stream(track.id).await;
    write_record(&mut stream, b"hi").await.unwrap();
    let (_header, mut incoming) = bob.accept_uni(WAIT).await.expect("no reliable stream");
    assert_eq!(
        read_record(&mut incoming, MAX).await.unwrap().unwrap(),
        &b"hi"[..]
    );
    t.stop().await;
}

/// A reliable frame waiting on a slow listener's flow control does not hold back that
/// listener's lossy frames: datagrams keep flowing while the reliable write waits (PERF-3).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_reliable_write_does_not_hold_back_lossy_frames() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut alice = t.quic(&ALICE, room).await;
    // Bob gives each stream only 64 KiB of credit and does not read his reliable stream
    // for now, so the server's write of a 512 KiB frame to him waits on flow control.
    let mut transport = default_transport();
    transport.stream_receive_window(quinn::VarInt::from_u32(64 * 1024));
    let bob = t
        .quic_hello_with(&t.token(&BOB), room, true, transport)
        .await;
    bob.welcome();
    let img = alice.open_track("img", Mode::Reliable, None).await;
    let audio = alice.open_track("audio", Mode::Lossy, None).await;
    let big: Vec<u8> = (0..512 * 1024u32).map(|i| (i % 251) as u8).collect();
    let mut stream = alice.reliable_stream(img.id).await;
    write_record(&mut stream, &big).await.unwrap();
    // Let the server start its write to bob (it cannot finish).
    tokio::time::sleep(Duration::from_millis(300)).await;
    for seq in 0..20 {
        alice.datagram(audio.id, seq, b"tick");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut got = 0;
    while let Some(frame) = bob.datagram_frame(Duration::from_millis(500)).await {
        assert_eq!((frame.track, &frame.payload[..]), (audio.id, &b"tick"[..]));
        got += 1;
        if got == 20 {
            break;
        }
    }
    assert!(
        got >= 15,
        "only {got} of 20 lossy frames reached a listener whose reliable stream is full"
    );
    // Once bob reads it, the reliable frame arrives whole.
    let (_header, mut incoming) = bob.accept_uni(WAIT).await.expect("the img stream");
    assert_eq!(
        read_record(&mut incoming, MAX).await.unwrap().unwrap(),
        &big[..]
    );
    t.stop().await;
}

/// Opens a track like `QuicPeer::open_track`, but keeps the `error`s that arrive meanwhile.
async fn open_track_noting_errors(
    peer: &mut QuicPeer,
    req: u32,
    name: &str,
    mode: Mode,
    errors: &mut Vec<ServerMsg>,
) -> u32 {
    peer.send_msg(&ClientMsg::OpenTrack {
        req,
        name: name.into(),
        mode,
        content_type: None,
    })
    .await;
    loop {
        match peer.msg().await {
            ServerMsg::TrackOpened { track, req: r } if r == Some(req) => return track.id,
            msg @ ServerMsg::Error { .. } => errors.push(msg),
            _ => {}
        }
    }
}

/// A QUIC sender that writes its last reliable frame, finishes the stream and sends
/// `close_track` at once (without waiting for the stream to be acknowledged) still gets the
/// frame to listeners ahead of `track_closed`, and hears no `unknown_track` about its own
/// track (CONC-2: QUIC does not order the control stream with the track's stream).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_frame_before_close_track_is_delivered() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut bob = t.quic(&BOB, room).await;
    let mut alice = t.quic(&ALICE, room).await;
    let mut errors = Vec::new();
    for round in 0..20u32 {
        let name = format!("t{round}");
        let track =
            open_track_noting_errors(&mut alice, round + 1, &name, Mode::Reliable, &mut errors)
                .await;
        let last = format!("last-{round}");
        let mut stream = alice.reliable_stream(track).await;
        write_record(&mut stream, last.as_bytes()).await.unwrap();
        stream.finish().unwrap();
        alice.send_msg(&ClientMsg::CloseTrack { track }).await;
        let (header, mut incoming) = bob
            .accept_uni(WAIT)
            .await
            .unwrap_or_else(|| panic!("round {round}: the frame never reached the listener"));
        assert_eq!(header.track(), track);
        assert_eq!(
            read_record(&mut incoming, MAX).await.unwrap().unwrap(),
            last.as_bytes()
        );
        bob.wait_for("track_closed", |m| {
            matches!(m, ServerMsg::TrackClosed { track: t, reason: TrackClosedReason::Closed } if *t == track)
        })
        .await;
        assert!(
            read_record(&mut incoming, MAX).await.unwrap().is_none(),
            "the listener's stream ends with the track"
        );
    }
    while let Some(msg) = alice.try_msg(QUIET).await {
        if matches!(msg, ServerMsg::Error { .. }) {
            errors.push(msg);
        }
    }
    assert!(errors.is_empty(), "the sender was told off: {errors:?}");
    // A track is closed only once, and its slot was free right after close_track.
    alice.send_msg(&ClientMsg::CloseTrack { track: 1 }).await;
    let err = alice
        .wait_for("error", |m| matches!(m, ServerMsg::Error { .. }))
        .await;
    assert!(
        matches!(err, ServerMsg::Error { ref code, track: Some(1), .. } if code == "unknown_track"),
        "{err:?}"
    );
    t.stop().await;
}

/// The same for `leave`: a frame written, finished and followed at once by `leave` reaches
/// the listeners before the sender's `track_closed` and `member_left`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_frame_before_leave_is_delivered() {
    let t = TestServer::start().await;
    let room = public_room(&t).await;
    let mut bob = t.quic(&BOB, room).await;
    for round in 0..10u32 {
        let mut carol = t.quic(&CAROL, room).await;
        let track = carol.open_track("chat", Mode::Reliable, None).await.id;
        let last = format!("bye-{round}");
        let mut stream = carol.reliable_stream(track).await;
        write_record(&mut stream, last.as_bytes()).await.unwrap();
        stream.finish().unwrap();
        carol.send_msg(&ClientMsg::Leave).await;
        let (header, mut incoming) = bob
            .accept_uni(WAIT)
            .await
            .unwrap_or_else(|| panic!("round {round}: the frame never reached the listener"));
        assert_eq!(header.track(), track);
        assert_eq!(
            read_record(&mut incoming, MAX).await.unwrap().unwrap(),
            last.as_bytes()
        );
        bob.wait_for("track_closed", |m| {
            matches!(m, ServerMsg::TrackClosed { track: t, reason: TrackClosedReason::Left } if *t == track)
        })
        .await;
        bob.wait_for("member_left", |m| {
            matches!(
                m,
                ServerMsg::MemberLeft {
                    reason: MemberLeftReason::Left,
                    ..
                }
            )
        })
        .await;
        assert_eq!(carol.closed().await, Some((0, String::new())));
    }
    t.stop().await;
}

/// A session can have only so many uni streams being read at once (reliable: twice
/// `max_tracks_per_session`; lossy: 16), since each may hold a partial frame of up to
/// `max_frame_bytes` that the transport's flow control no longer counts. Streams over the
/// cap are stopped; the others keep working (PERF-1).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uni_streams_read_at_once_per_session_are_capped() {
    let t = TestServer::start_with(|c| c.max_tracks_per_session = 2).await;
    let room = public_room(&t).await;
    let bob = t.quic(&BOB, room).await;
    let mut alice = t.quic(&ALICE, room).await;
    let chat = alice.open_track("chat", Mode::Reliable, None).await.id;
    let video = alice.open_track("video", Mode::Lossy, None).await.id;
    // Each stream starts a 1000-byte record (or lossy frame) and stalls.
    let mut reliable = Vec::new();
    for _ in 0..5 {
        let mut s = alice.reliable_stream(chat).await;
        s.write_all(&1000u32.to_be_bytes()).await.unwrap();
        s.write_all(b"partial").await.unwrap();
        reliable.push(s);
    }
    let mut lossy = Vec::new();
    for seq in 0..17u32 {
        let mut s = alice.conn.open_uni().await.unwrap();
        s.write_all(&[0x01]).await.unwrap();
        s.write_all(&video.to_be_bytes()).await.unwrap();
        s.write_all(&seq.to_be_bytes()).await.unwrap();
        s.write_all(b"partial").await.unwrap();
        lossy.push(s);
    }
    // Headers are read concurrently, so any one stream of each group may be the one over
    // the cap: exactly one of each is stopped.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let stopped = |s: &quinn::SendStream| matches!(s.stopped().now_or_never(), Some(Ok(Some(_))));
    assert_eq!(
        reliable.iter().filter(|s| stopped(s)).count(),
        1,
        "reliable"
    );
    assert_eq!(lossy.iter().filter(|s| stopped(s)).count(), 1, "lossy");
    reliable.retain(|s| !stopped(s));
    // Finishing one stream's record frees its place: a new stream is read again.
    let mut first = reliable.remove(0);
    first.write_all(&[b'x'; 1000 - 7]).await.unwrap();
    first.finish().unwrap();
    let (_header, mut incoming) = bob.accept_uni(WAIT).await.expect("the chat stream");
    let record = read_record(&mut incoming, MAX).await.unwrap().unwrap();
    assert_eq!((record.len(), &record[..7]), (1000, &b"partial"[..]));
    let mut again = alice.reliable_stream(chat).await;
    write_record(&mut again, b"after").await.unwrap();
    again.finish().unwrap();
    assert_eq!(
        read_record(&mut incoming, MAX).await.unwrap().unwrap(),
        &b"after"[..]
    );
    t.stop().await;
}

/// Notes which key exchange was finished: quinn does not say what both sides agreed on.
mod noted {
    use std::sync::Mutex;

    use rustls::crypto::aws_lc_rs::kx_group;
    use rustls::crypto::{ActiveKeyExchange, SharedSecret, SupportedKxGroup};
    use rustls::{Error, NamedGroup};

    pub static AGREED: Mutex<Option<NamedGroup>> = Mutex::new(None);
    pub static BOTH: [&dyn SupportedKxGroup; 2] =
        [&Noted(kx_group::X25519MLKEM768), &Noted(kx_group::X25519)];

    #[derive(Debug)]
    struct Noted(&'static dyn SupportedKxGroup);

    impl SupportedKxGroup for Noted {
        fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
            Ok(Box::new(Started(self.0.start()?)))
        }

        fn name(&self) -> NamedGroup {
            self.0.name()
        }
    }

    struct Started(Box<dyn ActiveKeyExchange>);

    impl ActiveKeyExchange for Started {
        fn complete(self: Box<Self>, theirs: &[u8]) -> Result<SharedSecret, Error> {
            *AGREED.lock().unwrap() = Some(self.0.group());
            self.0.complete(theirs)
        }

        fn hybrid_component(&self) -> Option<(NamedGroup, &[u8])> {
            self.0.hybrid_component()
        }

        fn complete_hybrid_component(
            self: Box<Self>,
            theirs: &[u8],
        ) -> Result<SharedSecret, Error> {
            *AGREED.lock().unwrap() = self.0.hybrid_component().map(|(group, _)| group);
            self.0.complete_hybrid_component(theirs)
        }

        fn pub_key(&self) -> &[u8] {
            self.0.pub_key()
        }

        fn group(&self) -> NamedGroup {
            self.0.group()
        }
    }
}

/// The client sends a key for both, so the choice is the server's. A client that knows only X25519,
/// like the command lines up to 0.2.0, still connects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_server_prefers_post_quantum_keys() {
    use rustls::NamedGroup::{X25519, X25519MLKEM768};
    let t = TestServer::start().await;
    for (groups, expected) in [
        (&noted::BOTH[..], X25519MLKEM768),
        (&noted::BOTH[1..], X25519),
    ] {
        let provider = rustls::crypto::CryptoProvider {
            kx_groups: groups.to_vec(),
            ..rustls::crypto::aws_lc_rs::default_provider()
        };
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        endpoint.set_default_client_config(
            t.quic_client_config_with(provider, silicon_stream_proto::ALPN),
        );
        endpoint
            .connect(t.quic, "localhost")
            .unwrap()
            .await
            .unwrap();
        assert_eq!(*noted::AGREED.lock().unwrap(), Some(expected));
    }
}
