//! Keeps `docs/PROTOCOL.md` honest: every ```json <Type> and ```hex <kind> example in it is
//! decoded with this crate and re-encoded, and must come out identical.

// Helper functions in integration tests are not covered by clippy.toml's allow-unwrap-in-tests.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;

use bytes::{Bytes, BytesMut};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use silicon_stream_proto::{
    AccountRef, ApiErrorBody, ClientMsg, ControlMessage, CreateRoom, Frame, Member, Meta, Mode,
    Room, RoomList, RoomLive, Rule, RuleSpec, SendReceipt, ServerMsg, TrackInfo, UniHeader,
    UpdateRoom, decode_control, decode_control_text, decode_datagram, decode_record,
    decode_ws_frame, encode_control, encode_datagram, encode_record, encode_ws_frame,
    validate_content_type, validate_room_name, validate_track_name,
};

struct Example {
    line: usize,
    lang: String,
    kind: String,
    body: String,
}

fn examples(doc: &str) -> Vec<Example> {
    let mut out = Vec::new();
    let mut current: Option<Example> = None;
    for (i, line) in doc.lines().enumerate() {
        if let Some(info) = line.strip_prefix("```") {
            match current.take() {
                Some(ex) => out.push(ex),
                None => {
                    let mut words = info.split_whitespace();
                    let lang = words.next().unwrap_or("").to_owned();
                    let kind = words.next().unwrap_or("").to_owned();
                    current = Some(Example {
                        line: i + 1,
                        lang,
                        kind,
                        body: String::new(),
                    });
                }
            }
        } else if let Some(ex) = current.as_mut() {
            ex.body.push_str(line);
            ex.body.push('\n');
        }
    }
    assert!(current.is_none(), "unterminated code block in PROTOCOL.md");
    out
}

fn same_json<T: Serialize + DeserializeOwned>(ex: &Example) -> T {
    let value: Value = serde_json::from_str(&ex.body)
        .unwrap_or_else(|e| panic!("line {}: not JSON: {e}", ex.line));
    let typed: T = serde_json::from_value(value.clone())
        .unwrap_or_else(|e| panic!("line {}: not a valid {}: {e}", ex.line, ex.kind));
    let back = serde_json::to_value(&typed).unwrap();
    assert_eq!(
        back, value,
        "line {}: the code writes this {} differently",
        ex.line, ex.kind
    );
    typed
}

fn control_text<T: Serialize + DeserializeOwned + ControlMessage>(ex: &Example) -> T {
    same_json::<T>(ex);
    let typed: T = decode_control_text(ex.body.trim()).unwrap();
    // and the QUIC framing round-trips too
    let frame = encode_control(&typed).unwrap();
    let mut buf = BytesMut::from(&frame[..]);
    let again: T = decode_control(&mut buf).unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&again).unwrap(),
        serde_json::to_value(&typed).unwrap()
    );
    typed
}

// --- the examples must also pass the validation helpers --------------------------------------

fn valid_track(t: &TrackInfo, line: usize) {
    validate_track_name(&t.name).unwrap_or_else(|e| panic!("line {line}: {e}"));
    if let Some(ct) = &t.content_type {
        validate_content_type(ct).unwrap_or_else(|e| panic!("line {line}: {e}"));
    }
}

fn valid_rule(r: &RuleSpec, line: usize) {
    r.parse_accounts()
        .unwrap_or_else(|e| panic!("line {line}: {e}"));
}

fn valid_room(r: &Room, line: usize) {
    validate_room_name(&r.name).unwrap_or_else(|e| panic!("line {line}: {e}"));
    if let RoomLive::Full { tracks, .. } = &r.live {
        tracks.iter().for_each(|t| valid_track(t, line));
    }
}

fn valid_client(m: &ClientMsg, line: usize) {
    if let ClientMsg::OpenTrack {
        name, content_type, ..
    } = m
    {
        validate_track_name(name).unwrap_or_else(|e| panic!("line {line}: {e}"));
        if let Some(ct) = content_type {
            validate_content_type(ct).unwrap_or_else(|e| panic!("line {line}: {e}"));
        }
    }
}

fn valid_server(m: &ServerMsg, line: usize) {
    match m {
        ServerMsg::Welcome(w) => {
            valid_room(&w.room, line);
            w.tracks.iter().for_each(|t| valid_track(t, line));
        }
        ServerMsg::TrackOpened { track, .. } => valid_track(track, line),
        _ => {}
    }
}

fn hex_bytes(ex: &Example) -> Bytes {
    let mut out = Vec::new();
    for line in ex.body.lines() {
        let data = line.split('#').next().unwrap_or("");
        for token in data.split_whitespace() {
            assert_eq!(token.len(), 2, "line {}: bad hex token {token:?}", ex.line);
            out.push(
                u8::from_str_radix(token, 16)
                    .unwrap_or_else(|e| panic!("line {}: bad hex {token:?}: {e}", ex.line)),
            );
        }
    }
    Bytes::from(out)
}

/// What the `# comments` of a hex example claim: `track = N`, `seq = N`, `len = N`,
/// `kind = …`, and quoted payloads (`# payload "hi"` or `# "hi"`).
#[derive(Default)]
struct Notes {
    track: Option<u32>,
    seq: Option<u32>,
    lens: Vec<u32>,
    kind: Option<String>,
    payloads: Vec<Vec<u8>>,
}

fn notes(ex: &Example) -> Notes {
    let mut n = Notes::default();
    for line in ex.body.lines() {
        let Some((_, comment)) = line.split_once('#') else {
            continue;
        };
        let comment = comment.trim();
        let number = |rest: &str| -> u32 {
            rest.split_whitespace()
                .next()
                .and_then(|t| t.parse().ok())
                .unwrap_or_else(|| panic!("line {}: bad number in {comment:?}", ex.line))
        };
        if let Some(rest) = comment.strip_prefix("track = ") {
            n.track = Some(number(rest));
        } else if let Some(rest) = comment.strip_prefix("seq = ") {
            n.seq = Some(number(rest));
        } else if let Some(rest) = comment.strip_prefix("len = ") {
            n.lens.push(number(rest));
        } else if let Some(rest) = comment.strip_prefix("kind = ") {
            n.kind = Some(rest.to_owned());
        } else if comment.starts_with('"') || comment.starts_with("payload \"") {
            let quoted = comment
                .split('"')
                .nth(1)
                .unwrap_or_else(|| panic!("line {}: bad payload note", ex.line));
            n.payloads.push(quoted.as_bytes().to_vec());
        }
    }
    n
}

fn check_frame_notes(n: &Notes, f: &Frame, line: usize) {
    assert_eq!(n.track, Some(f.track), "line {line}: track note");
    if f.mode == Mode::Lossy {
        assert_eq!(n.seq, Some(f.seq), "line {line}: seq note");
    }
    assert_eq!(
        n.payloads.concat(),
        f.payload.to_vec(),
        "line {line}: payload note"
    );
}

fn check_hex(ex: &Example) {
    let bytes = hex_bytes(ex);
    let line = ex.line;
    let n = notes(ex);
    match ex.kind.as_str() {
        "control" => {
            let mut buf = BytesMut::from(&bytes[..]);
            let msg: ClientMsg = decode_control(&mut buf).unwrap().unwrap();
            assert!(buf.is_empty(), "line {line}: trailing bytes");
            assert_ne!(msg, ClientMsg::Unknown, "line {line}");
            assert_eq!(encode_control(&msg).unwrap(), bytes, "line {line}");
            assert_eq!(
                n.lens,
                vec![bytes.len() as u32 - 4],
                "line {line}: len note"
            );
        }
        "datagram" => {
            let f = decode_datagram(bytes.clone()).unwrap();
            check_frame_notes(&n, &f, line);
            assert_eq!(
                encode_datagram(f.track, f.seq, &f.payload),
                bytes,
                "line {line}"
            );
        }
        "ws" => {
            let f = decode_ws_frame(bytes.clone()).unwrap();
            check_frame_notes(&n, &f, line);
            let kind = n.kind.as_deref().unwrap_or("");
            assert!(
                kind.starts_with(f.mode.as_str()),
                "line {line}: kind note {kind:?}"
            );
            assert_eq!(
                encode_ws_frame(f.mode, f.track, f.seq, &f.payload),
                bytes,
                "line {line}"
            );
        }
        "uni" => {
            let (header, used) = UniHeader::decode(&bytes).unwrap();
            let mut again = header.encode().to_vec();
            let kind = n.kind.clone().unwrap_or_default();
            assert_eq!(n.track, Some(header.track()), "line {line}: track note");
            match header {
                UniHeader::Lossy { seq, .. } => {
                    assert!(kind.starts_with("lossy"), "line {line}: kind note {kind:?}");
                    assert_eq!(n.seq, Some(seq), "line {line}: seq note");
                    assert_eq!(n.payloads.concat(), &bytes[used..], "line {line}: payload");
                    again.extend_from_slice(&bytes[used..]);
                }
                UniHeader::Reliable { .. } => {
                    assert!(
                        kind.starts_with("reliable"),
                        "line {line}: kind note {kind:?}"
                    );
                    let mut rest = BytesMut::from(&bytes[used..]);
                    let mut records = Vec::new();
                    while let Some(r) = decode_record(&mut rest, u32::MAX).unwrap() {
                        again.extend_from_slice(&encode_record(&r).unwrap());
                        records.push(r.to_vec());
                    }
                    assert!(rest.is_empty(), "line {line}: partial record");
                    assert!(!records.is_empty(), "line {line}: no records");
                    assert_eq!(records, n.payloads, "line {line}: record notes");
                    let lens: Vec<u32> = records.iter().map(|r| r.len() as u32).collect();
                    assert_eq!(lens, n.lens, "line {line}: len notes");
                }
            }
            assert_eq!(Bytes::from(again), bytes, "line {line}");
        }
        other => panic!("line {line}: unknown hex example kind {other:?}"),
    }
}

#[test]
fn every_protocol_example_matches_the_code() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/PROTOCOL.md");
    let Ok(doc) = std::fs::read_to_string(path) else {
        eprintln!("{path} not found (packaged crate?); skipping");
        return;
    };
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for ex in examples(&doc) {
        let key = format!("{} {}", ex.lang, ex.kind);
        match (ex.lang.as_str(), ex.kind.as_str()) {
            ("json", "client") => valid_client(&control_text::<ClientMsg>(&ex), ex.line),
            ("json", "server") => valid_server(&control_text::<ServerMsg>(&ex), ex.line),
            ("json", "Room") => valid_room(&same_json::<Room>(&ex), ex.line),
            ("json", "RoomList") => {
                let list = same_json::<RoomList>(&ex);
                list.rooms.iter().for_each(|r| valid_room(r, ex.line));
            }
            ("json", "Meta") => drop(same_json::<Meta>(&ex)),
            ("json", "AccountRef") => drop(same_json::<AccountRef>(&ex)),
            ("json", "CreateRoom") => {
                let c = same_json::<CreateRoom>(&ex);
                if let Some(name) = &c.name {
                    validate_room_name(name).unwrap();
                }
                c.join
                    .iter()
                    .chain(&c.send)
                    .for_each(|r| valid_rule(r, ex.line));
            }
            ("json", "UpdateRoom") => {
                let u = same_json::<UpdateRoom>(&ex);
                if let Some(name) = &u.name {
                    validate_room_name(name).unwrap();
                }
                u.join
                    .iter()
                    .chain(&u.send)
                    .for_each(|r| valid_rule(r, ex.line));
            }
            ("json", "SendReceipt") => drop(same_json::<SendReceipt>(&ex)),
            ("json", "InviteRequest") => {
                drop(same_json::<silicon_stream_proto::InviteRequest>(&ex))
            }
            ("json", "ApiErrorBody") => drop(same_json::<ApiErrorBody>(&ex)),
            ("json", "RuleSpec") => valid_rule(&same_json::<RuleSpec>(&ex), ex.line),
            ("json", "Rule") => drop(same_json::<Rule>(&ex)),
            ("json", "Member") => drop(same_json::<Member>(&ex)),
            ("json", "TrackInfo") => valid_track(&same_json::<TrackInfo>(&ex), ex.line),
            ("json", other) => panic!(
                "line {}: json example without a known type: {other:?}",
                ex.line
            ),
            ("hex", _) => check_hex(&ex),
            _ => continue, // diagrams, shell snippets
        }
        *seen.entry(key).or_default() += 1;
    }
    // every client and server message has an example
    let client = seen.get("json client").copied().unwrap_or(0);
    let server = seen.get("json server").copied().unwrap_or(0);
    assert!(client >= 6, "only {client} client examples");
    assert!(server >= 10, "only {server} server examples");
    for kind in ["control", "datagram", "ws", "uni"] {
        assert!(
            seen.contains_key(&format!("hex {kind}")),
            "no hex {kind} example"
        );
    }
    let tags = |kind: &str| -> std::collections::BTreeSet<String> {
        examples(&doc)
            .into_iter()
            .filter(|e| e.lang == "json" && e.kind == kind)
            .map(|e| {
                serde_json::from_str::<Value>(&e.body).unwrap()["t"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    };
    let client_tags = tags("client");
    for t in [
        "hello",
        "reauth",
        "open_track",
        "close_track",
        "ping",
        "leave",
    ] {
        assert!(client_tags.contains(t), "no example of client message {t}");
    }
    let server_tags = tags("server");
    for t in [
        "welcome",
        "track_opened",
        "track_closed",
        "member_joined",
        "member_left",
        "access_changed",
        "reauthed",
        "pong",
        "error",
        "kicked",
    ] {
        assert!(server_tags.contains(t), "no example of server message {t}");
    }
}
