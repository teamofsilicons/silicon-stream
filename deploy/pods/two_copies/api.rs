//! The complete backend test: every call of `docs/openapi.json` at both copies, in the normal
//! case, without a sign-in, with somebody else's sign-in and with wrong input.
//!
//! The list of calls comes from the file itself. A call without cases here fails the test, and
//! so does an answer that does not look as the file says.

use reqwest::Method;
use serde_json::{Value, json};
use uuid::Uuid;

use super::neighbours::{ALICE, BOB, CAROL, MALLORY, ORG, PHOTO, PNG, User};
use super::person::{Person, WAIT, Way};
use super::world::{Answer, Door, QUIC_NAME, World, id_of};

const SPEC: &str = include_str!("../../../docs/openapi.json");

enum Body {
    None,
    Json(Value),
    Bytes(Vec<u8>),
}

/// One request and what has to come back.
struct Case {
    what: &'static str,
    user: Option<&'static User>,
    path: String,
    body: Body,
    status: u16,
    /// The error code, or something the answer has to contain.
    says: String,
    /// Something of somebody else that must not be in the answer.
    never: Option<String>,
}

fn case(
    what: &'static str,
    user: &'static User,
    path: impl Into<String>,
    status: u16,
    says: impl Into<String>,
) -> Case {
    Case {
        what,
        user: Some(user),
        path: path.into(),
        body: Body::None,
        status,
        says: says.into(),
        never: None,
    }
}

impl Case {
    fn json(mut self, body: Value) -> Self {
        self.body = Body::Json(body);
        self
    }

    fn bytes(mut self, body: Vec<u8>) -> Self {
        self.body = Body::Bytes(body);
        self
    }

    fn never(mut self, text: impl Into<String>) -> Self {
        self.never = Some(text.into());
        self
    }

    fn signed_out(mut self) -> Self {
        self.user = None;
        self
    }
}

/// What the cases of one call can use: made new for each call, so that no call disturbs another one.
struct Things {
    /// Alice's. Bob may join and send, Carol may only join, Mallory may nothing.
    room: Uuid,
    /// The organization's. Everybody in it may join.
    org_room: Uuid,
}

async fn things(world: &World, door: Door) -> Things {
    let body = json!({"name": "Alice's room", "join": {"mode": "only", "accounts": [BOB.id, CAROL.id]},
                      "send": {"mode": "only", "accounts": [BOB.id]}});
    let room = world
        .ask_as(&ALICE, door, Method::POST, "/v1/rooms", Some(body), 201)
        .await;
    let body = json!({"name": "the studio's room", "organization": {"id": ORG, "teams": {"readers": "read", "writers": "write"}}});
    let org_room = world
        .ask_as(&ALICE, door, Method::POST, "/v1/rooms", Some(body), 201)
        .await;
    Things {
        room: id_of(&room),
        org_room: id_of(&org_room),
    }
}

/// Rooms for a rule with too many accounts, and so on.
fn many(n: u128) -> Vec<String> {
    (0..n)
        .map(|i| Uuid::from_u128(0x4000_8000_0000_0000_0000 + i).to_string())
        .collect()
}

fn cases(method: &str, path: &str, t: &Things) -> Vec<Case> {
    let room = format!("/v1/rooms/{}", t.room);
    let org_room = format!("/v1/rooms/{}", t.org_room);
    let nowhere = "/v1/rooms/0192f3a0-0000-7000-8000-00000000dead";
    let send = format!("{room}/send?track=chat");
    let invite = |recipient: &str| json!({"request_id": Uuid::new_v4(), "recipient": recipient, "message": "Join us"});
    let contact = |id: &str| json!({"id": id, "name": "Bobby", "trust": 200, "note": "made up"});
    match (method, path) {
        ("GET", "/v1/interface.md") => vec![case("normal", &ALICE, path, 200, "# ").signed_out()],
        ("GET", "/v1/protocol.md") => {
            vec![case("normal", &ALICE, path, 200, "server_shutdown").signed_out()]
        }
        ("GET", "/openapi.json") => {
            vec![case("normal", &ALICE, path, 200, "\"openapi\"").signed_out()]
        }
        ("GET", "/healthz" | "/health") => {
            vec![case("normal", &ALICE, path, 200, "ok").signed_out()]
        }
        ("GET", "/readyz") => vec![case("normal", &ALICE, path, 200, "ready").signed_out()],
        ("GET", "/v1/meta") => vec![case("normal", &ALICE, path, 200, "\"quic\"").signed_out()],
        ("GET", "/v1/notifications") => {
            vec![case("normal", &ALICE, path, 200, "\"enabled\":true").signed_out()]
        }
        ("GET", "/v1/me") => vec![
            case("normal", &ALICE, path, 200, ALICE.id),
            case("somebody else", &MALLORY, path, 200, MALLORY.id).never(ALICE.id),
        ],
        ("GET", "/v1/organizations") => vec![
            case("normal", &ALICE, path, 200, "\"admin\":true"),
            case("a member", &BOB, path, 200, "\"admin\":false"),
            case("somebody else", &MALLORY, path, 200, "\"organizations\":[]").never("Studio"),
        ],
        ("GET", "/v1/rooms") => vec![
            case("normal", &ALICE, path, 200, t.room.to_string()),
            case(
                "shared with me",
                &BOB,
                "/v1/rooms?include=shared",
                200,
                t.room.to_string(),
            ),
            case(
                "the organization's",
                &CAROL,
                "/v1/rooms?include=shared",
                200,
                t.org_room.to_string(),
            ),
            case("not my own", &BOB, path, 200, "\"rooms\"").never(t.room.to_string()),
            case(
                "somebody else",
                &MALLORY,
                "/v1/rooms?include=shared",
                200,
                "\"rooms\"",
            )
            .never("Alice's room"),
            case(
                "wrong include",
                &ALICE,
                "/v1/rooms?include=everything",
                400,
                "invalid_request",
            ),
        ],
        ("POST", "/v1/rooms") => vec![
            case("normal", &ALICE, path, 201, "new 🦀")
                .json(json!({"name": "new 🦀", "join": {"mode": "except", "accounts": [BOB.id]}})),
            case("nothing given", &ALICE, path, 201, "\"name\":\"\"").json(json!({})),
            case(
                "somebody else's organization",
                &MALLORY,
                path,
                403,
                "organization_manager_required",
            )
            .json(json!({"organization": {"id": ORG}})),
            case(
                "only a member",
                &BOB,
                path,
                403,
                "organization_manager_required",
            )
            .json(json!({"organization": {"id": ORG}})),
            case("unknown team", &ALICE, path, 422, "invalid_team")
                .json(json!({"organization": {"id": ORG, "teams": {"nobody": "read"}}})),
            case("unknown account", &ALICE, path, 422, "unknown_account")
                .json(json!({"join": {"mode": "only", "accounts": ["c:nobody"]}})),
            case("wrong rule", &ALICE, path, 400, "invalid_rule")
                .json(json!({"join": {"mode": "sometimes"}})),
            case("too many accounts", &ALICE, path, 400, "")
                .json(json!({"join": {"mode": "only", "accounts": many(1001)}})),
            case("name too long", &ALICE, path, 400, "").json(json!({"name": "x".repeat(101)})),
            case("not JSON", &ALICE, path, 400, "invalid_request").bytes(b"name=x".to_vec()),
            case("too large", &ALICE, path, 413, "payload_too_large")
                .json(json!({"name": "x".repeat(300_000)})),
        ],
        ("GET", "/v1/rooms/{room}") => vec![
            case("normal", &ALICE, &room, 200, "Alice's room"),
            case("may join", &BOB, &room, 200, "Alice's room"),
            case(
                "the organization's",
                &CAROL,
                &org_room,
                200,
                "the studio's room",
            ),
            case("somebody else", &MALLORY, &room, 404, "not_found").never("Alice"),
            case(
                "not in the organization",
                &MALLORY,
                &org_room,
                404,
                "not_found",
            )
            .never("studio"),
            case("no such room", &ALICE, nowhere, 404, "not_found"),
            case("not an id", &ALICE, "/v1/rooms/hello", 404, "not_found"),
        ],
        ("PATCH", "/v1/rooms/{room}") => vec![
            case("normal", &ALICE, &room, 200, "renamed").json(json!({"name": "renamed"})),
            case("the organization's", &ALICE, &org_room, 200, "\"read\"")
                .json(json!({"organization": {"id": ORG, "teams": {"writers": "read"}}})),
            case("may only join", &BOB, &room, 403, "forbidden").json(json!({"name": "taken"})),
            case("somebody else", &MALLORY, &room, 404, "not_found").json(json!({"name": "taken"})),
            case("wrong rule", &ALICE, &room, 400, "invalid_rule")
                .json(json!({"send": {"mode": "only", "accounts": 5}})),
            case("not JSON", &ALICE, &room, 400, "invalid_request").bytes(b"{".to_vec()),
        ],
        ("DELETE", "/v1/rooms/{room}") => vec![
            case("may only join", &BOB, &room, 403, "forbidden"),
            case("somebody else", &MALLORY, &room, 404, "not_found"),
            case("normal", &ALICE, &room, 204, ""),
            case("already gone", &ALICE, &room, 404, "not_found"),
            case("not an id", &ALICE, "/v1/rooms/hello", 404, "not_found"),
        ],
        ("POST", "/v1/rooms/{room}/send") => vec![
            case("normal", &BOB, &send, 202, "\"delivered_to\":0").bytes(b"hello".to_vec()),
            case(
                "lossy",
                &ALICE,
                format!("{room}/send?track=lossy&mode=lossy"),
                202,
                "\"track\"",
            )
            .bytes(vec![0, 255, 1]),
            case(
                "the largest frame",
                &BOB,
                format!("{room}/send?track=big"),
                202,
                "",
            )
            .bytes(vec![7; 1024 * 1024]),
            case(
                "one byte too many",
                &BOB,
                format!("{room}/send?track=big"),
                413,
                "payload_too_large",
            )
            .bytes(vec![7; 1024 * 1024 + 1]),
            case("may only join", &CAROL, &send, 403, "send_not_allowed").bytes(b"hello".to_vec()),
            case("somebody else", &MALLORY, &send, 404, "not_found").bytes(b"hello".to_vec()),
            case(
                "no track",
                &BOB,
                format!("{room}/send"),
                400,
                "invalid_request",
            )
            .bytes(b"hello".to_vec()),
            case(
                "wrong track",
                &BOB,
                format!("{room}/send?track=a%20b"),
                400,
                "",
            )
            .bytes(b"hello".to_vec()),
            case("wrong mode", &BOB, format!("{send}&mode=fast"), 400, "").bytes(b"hello".to_vec()),
        ],
        ("GET", "/v1/rooms/{room}/ws") => vec![
            // Joining itself is tested in `sockets`.
            case(
                "not a WebSocket",
                &ALICE,
                format!("{room}/ws"),
                400,
                "invalid_request",
            )
            .signed_out(),
            case("not an id", &ALICE, "/v1/rooms/hello/ws", 404, "not_found").signed_out(),
        ],
        ("GET", "/v1/people") => vec![
            case(
                "normal",
                &ALICE,
                format!("{path}?q=bob&room={}", t.room),
                200,
                BOB.id,
            ),
            case(
                "nobody",
                &ALICE,
                format!("{path}?q=zzzzzz"),
                200,
                "\"total\":0",
            ),
            case(
                "only saved ones",
                &ALICE,
                format!("{path}?contacts=true&saved_only=true"),
                200,
                "\"items\"",
            ),
            case(
                "somebody else",
                &MALLORY,
                format!("{path}?q=bob"),
                200,
                "\"items\"",
            )
            .never(BOB.id),
            case(
                "somebody else's room",
                &MALLORY,
                format!("{path}?room={}", t.room),
                404,
                "not_found",
            ),
            case(
                "wrong limit",
                &ALICE,
                format!("{path}?limit=0"),
                400,
                "invalid_request",
            ),
        ],
        ("GET", "/v1/people/resolve") => vec![
            case(
                "normal",
                &ALICE,
                format!("{path}?id=c:bob"),
                200,
                BOB.uuid.to_string(),
            ),
            case(
                "with contacts",
                &ALICE,
                format!("{path}?id=c:carol&contacts=true"),
                200,
                CAROL.uuid.to_string(),
            ),
            // Public profiles are for everybody who is signed in, but not Alice's contacts.
            case(
                "somebody else",
                &MALLORY,
                format!("{path}?id=c:bob&contacts=true"),
                200,
                BOB.id,
            )
            .never("Bobby"),
            case(
                "unknown",
                &ALICE,
                format!("{path}?id=c:nobody"),
                404,
                "unknown_account",
            ),
            case(
                "not an id",
                &ALICE,
                format!("{path}?id=%20"),
                400,
                "invalid_request",
            ),
        ],
        ("GET", "/v1/contacts") => vec![
            case("normal", &ALICE, path, 200, "\"total\""),
            case("somebody else", &MALLORY, path, 200, "\"total\":0").never("Bobby"),
            case(
                "a large page",
                &ALICE,
                format!("{path}?limit=1000"),
                200,
                "\"limit\":200",
            ),
            case(
                "wrong page",
                &ALICE,
                format!("{path}?offset=-1"),
                422,
                "invalid_page",
            ),
            case(
                "no number",
                &ALICE,
                format!("{path}?limit=many"),
                400,
                "contacts_error",
            ),
        ],
        ("POST", "/v1/contacts") => vec![
            case("normal", &ALICE, path, 200, "Bobby").json(contact(BOB.id)),
            case("somebody else, for herself", &MALLORY, path, 200, "Bobby")
                .json(contact(ALICE.id)),
            case("unknown", &ALICE, path, 404, "account_not_found").json(contact("c:nobody")),
            case("no trust", &ALICE, path, 400, "invalid_request")
                .json(json!({"id": BOB.id, "name": "x", "trust": 0})),
            case("unknown field", &ALICE, path, 400, "invalid_request")
                .json(json!({"id": BOB.id, "name": "x", "trust": 1, "secret": 1})),
        ],
        ("GET", "/v1/contacts/{uuid}") => vec![
            case("save it first", &ALICE, "/v1/contacts", 200, "Bobby").json(contact(BOB.id)),
            case(
                "normal",
                &ALICE,
                format!("/v1/contacts/{}", BOB.uuid),
                200,
                "Bobby",
            ),
            case(
                "somebody else",
                &MALLORY,
                format!("/v1/contacts/{}", BOB.uuid),
                404,
                "contact_not_found",
            )
            .never("Bobby"),
            case(
                "not an id",
                &ALICE,
                "/v1/contacts/%20",
                400,
                "invalid_request",
            ),
        ],
        ("DELETE", "/v1/contacts/{uuid}") => vec![
            case("save it first", &ALICE, "/v1/contacts", 200, "Bobby").json(contact(CAROL.id)),
            case(
                "somebody else",
                &MALLORY,
                format!("/v1/contacts/{}", CAROL.uuid),
                404,
                "contact_not_found",
            ),
            case(
                "normal",
                &ALICE,
                format!("/v1/contacts/{}", CAROL.uuid),
                204,
                "",
            ),
            case(
                "already gone",
                &ALICE,
                format!("/v1/contacts/{}", CAROL.uuid),
                404,
                "contact_not_found",
            ),
            case(
                "not an id",
                &ALICE,
                "/v1/contacts/%20",
                400,
                "invalid_request",
            ),
        ],
        ("GET", "/v1/contacts/photos/{photo}") => vec![
            case(
                "normal",
                &ALICE,
                format!("/v1/contacts/photos/{PHOTO}"),
                200,
                "PNG",
            ),
            case(
                "somebody else",
                &MALLORY,
                format!("/v1/contacts/photos/{PHOTO}"),
                404,
                "photo_not_found",
            ),
            case(
                "not an id",
                &ALICE,
                "/v1/contacts/photos/me.png",
                400,
                "invalid_request",
            ),
        ],
        ("POST", "/v1/notifications/enable") => vec![
            case("normal", &ALICE, path, 200, ALICE.uuid.to_string()),
            case(
                "somebody else, for herself",
                &MALLORY,
                path,
                200,
                MALLORY.uuid.to_string(),
            )
            .never(ALICE.uuid.to_string()),
        ],
        ("POST", "/v1/rooms/{room}/invitations") => {
            let path = format!("{room}/invitations");
            let mut nil = invite(BOB.id);
            nil["request_id"] = json!(Uuid::nil());
            let mut session = invite(BOB.id);
            session["ting_session_id"] = json!("not a receiver");
            vec![
                case("normal", &ALICE, &path, 200, "\"accepted\"").json(invite(BOB.id)),
                case("may only join", &BOB, &path, 403, "forbidden").json(invite(CAROL.id)),
                case("somebody else", &MALLORY, &path, 404, "not_found").json(invite(BOB.id)),
                case(
                    "the invited one may not join",
                    &ALICE,
                    &path,
                    403,
                    "recipient_cannot_join",
                )
                .json(invite(MALLORY.id)),
                case("unknown account", &ALICE, &path, 422, "unknown_account")
                    .json(invite("c:nobody")),
                case("no request id", &ALICE, &path, 400, "invalid_invitation").json(nil),
                case("wrong receiver", &ALICE, &path, 400, "invalid_invitation").json(session),
                case("not JSON", &ALICE, &path, 400, "invalid_request").bytes(b"hello".to_vec()),
            ]
        }
        _ => panic!("{method} {path} is in docs/openapi.json, but this test has no cases for it"),
    }
}

pub async fn every_call() {
    let world = World::start(&[]).await;
    let spec: Value = serde_json::from_str(SPEC).expect("docs/openapi.json");
    let (mut calls, mut requests) = (0, 0);
    let mut problems: Vec<String> = Vec::new();
    for (path, methods) in spec["paths"].as_object().expect("paths") {
        for (method, call) in methods.as_object().expect("methods") {
            if method == "parameters" {
                continue;
            }
            calls += 1;
            let method = method.to_uppercase();
            let public = call["security"].as_array().is_some_and(Vec::is_empty);
            for (door, other) in world
                .doors()
                .into_iter()
                .zip(world.doors().into_iter().rev())
            {
                // Made at one copy, used at the other one.
                let things = things(&world, other).await;
                let mut all = cases(&method, path, &things);
                assert_eq!(
                    all.iter().any(|c| c.status < 300),
                    path != "/v1/rooms/{room}/ws",
                    "{method} {path}: normal case"
                );
                if !public {
                    let somewhere = path
                        .replace("{room}", &things.room.to_string())
                        .replace("{uuid}", &BOB.uuid.to_string());
                    let somewhere = somewhere.replace("{photo}", &PHOTO.to_string());
                    all.push(
                        case(
                            "not signed in",
                            &ALICE,
                            somewhere.clone(),
                            401,
                            "unauthorized",
                        )
                        .signed_out(),
                    );
                    let now = &world.neighbours;
                    let bad = [
                        ("a made-up token", "hello".to_owned()),
                        (
                            "a token for another app",
                            now.token_for(&ALICE, "silicon-hook", 600),
                        ),
                        (
                            "an old token",
                            now.token_for(&ALICE, "silicon-stream", -600),
                        ),
                        ("a changed token", change(&now.token(&ALICE))),
                    ];
                    for (what, token) in bad {
                        let answer =
                            request(&world, door, &method, &somewhere, Some(&token), &Body::None)
                                .await;
                        requests += 1;
                        if answer.status != 401 || answer.code() != "unauthorized" {
                            problems.push(format!(
                                "{method} {path} at {door:?}, {what}: {} {}",
                                answer.status,
                                text(&answer)
                            ));
                        }
                    }
                }
                for case in all {
                    let token = case.user.map(|u| world.neighbours.token(u));
                    // Only the preparation of a call uses another method.
                    let verb = if case.what == "save it first" {
                        "POST"
                    } else {
                        method.as_str()
                    };
                    let answer =
                        request(&world, door, verb, &case.path, token.as_deref(), &case.body).await;
                    requests += 1;
                    if let Err(problem) = check(&spec, call, &case, &answer) {
                        problems.push(format!(
                            "{method} {path} at {door:?}, {}: {problem}",
                            case.what
                        ));
                    }
                }
            }
        }
        // A method nobody knows is an answer in the usual form, not a surprise.
        let answer = request(
            &world,
            Door::Copy(1),
            "PUT",
            &path.replace(['{', '}'], "x"),
            None,
            &Body::None,
        )
        .await;
        requests += 1;
        if answer.status != 405 || answer.code().is_empty() {
            problems.push(format!("PUT {path}: {} {}", answer.status, text(&answer)));
        }
    }
    sockets(&world, &mut problems).await;
    assert!(
        problems.is_empty(),
        "{} of {requests} requests were answered wrongly:\n{}",
        problems.len(),
        problems.join("\n")
    );
    assert!(calls >= 24, "only {calls} calls in docs/openapi.json");
    println!("{calls} calls, {requests} requests, all answered as docs/openapi.json says");
}

/// Joining over a WebSocket and QUIC, with the right and the wrong sign-in.
async fn sockets(world: &World, problems: &mut Vec<String>) {
    let ways: &[Way] = if world.quic() {
        &[Way::Ws, Way::Quic]
    } else {
        &[Way::Ws]
    };
    for door in world.doors() {
        // Clients learn here whether there is QUIC, and where.
        let meta = request(world, door, "GET", "/v1/meta", None, &Body::None).await;
        let quic = &meta.json()["quic"];
        let right = if world.quic() {
            quic["host"] == QUIC_NAME && quic["enabled"] != false
        } else {
            quic["host"] == "quic-is-off.invalid" && quic["enabled"] == false
        };
        if !right {
            problems.push(format!("GET /v1/meta at {door:?} says about QUIC: {quic}"));
        }
        let things = things(world, door).await;
        for &way in ways {
            let mut bob = Person::join(world, &BOB, things.room, way, door).await;
            let carol = Person::join(world, &CAROL, things.room, way, door).await;
            for (who, room) in [
                (&MALLORY, things.room),
                (&MALLORY, things.org_room),
                (&ALICE, Uuid::from_u128(1)),
            ] {
                match Person::try_join(world, who, room, way, door).await {
                    Err(e) if e.contains("not_found") => {}
                    Err(e) => problems.push(format!(
                        "{} joins a room that is not hers over {way:?}: {e}",
                        who.id
                    )),
                    Ok(_) => problems.push(format!(
                        "{} is in a room that is not hers over {way:?} at {door:?}",
                        who.id
                    )),
                }
            }
            world
                .send_http(
                    &BOB,
                    door,
                    things.room,
                    &format!("to-{way:?}"),
                    "reliable",
                    b"hello".to_vec(),
                )
                .await;
            let frame = |w: &super::person::What| {
                matches!(w, super::person::What::Frame { .. }).then_some(())
            };
            bob.until("frame", WAIT, frame).await;
            drop(carol);
        }
    }
}

/// The same token with one letter of its signature changed.
fn change(token: &str) -> String {
    let (rest, signature) = token.rsplit_once('.').expect("a token");
    let first = if signature.starts_with('A') { 'B' } else { 'A' };
    format!("{rest}.{first}{}", &signature[1..])
}

fn text(answer: &Answer) -> String {
    String::from_utf8_lossy(&answer.bytes)
        .chars()
        .take(300)
        .collect()
}

async fn request(
    world: &World,
    door: Door,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &Body,
) -> Answer {
    let method: Method = method.parse().expect("a method");
    let mut request = world
        .http
        .request(method.clone(), format!("{}{path}", door.http()));
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    request = match body {
        Body::None => request,
        Body::Json(value) => request.json(value),
        Body::Bytes(bytes) => request.body(bytes.clone()),
    };
    let response = request
        .send()
        .await
        .unwrap_or_else(|e| panic!("{method} {path} at {door:?}: {e:?}"));
    Answer {
        status: response.status().as_u16(),
        headers: response.headers().clone(),
        bytes: response.bytes().await.expect("the whole answer").to_vec(),
    }
}

fn check(spec: &Value, call: &Value, case: &Case, answer: &Answer) -> Result<(), String> {
    let text = text(answer);
    if answer.status != case.status {
        return Err(format!(
            "status {} instead of {}: {text}",
            answer.status, case.status
        ));
    }
    let whole = String::from_utf8_lossy(&answer.bytes);
    if answer.status >= 400 {
        if !case.says.is_empty() && answer.code() != case.says {
            return Err(format!(
                "code {:?} instead of {:?}",
                answer.code(),
                case.says
            ));
        }
    } else if !whole.contains(&case.says) {
        return Err(format!("no {:?} in the answer: {text}", case.says));
    }
    if let Some(never) = case.never.as_ref().filter(|n| whole.contains(n.as_str())) {
        return Err(format!("the answer shows {never:?}: {text}"));
    }
    if case.what == "save it first" {
        return Ok(());
    }
    // What the file says about this answer.
    let status = answer.status.to_string();
    let described = call["responses"]
        .get(&status)
        .or_else(|| call["responses"].get("default"));
    let described = described.ok_or(format!("docs/openapi.json does not know status {status}"))?;
    let described = resolve(spec, described);
    let Some((kind, content)) = described["content"]
        .as_object()
        .and_then(|c| c.iter().next())
    else {
        return if answer.bytes.is_empty() {
            Ok(())
        } else {
            Err(format!("an answer that has to be empty: {text}"))
        };
    };
    let shown = answer
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if !shown.starts_with(kind.as_str()) {
        return Err(format!("content type {shown:?} instead of {kind:?}"));
    }
    if kind == "application/json" {
        fits(spec, &content["schema"], &answer.json(), "answer")?;
    } else if kind == "image/png" && answer.bytes != PNG {
        return Err("another picture".into());
    }
    Ok(())
}

fn resolve<'a>(spec: &'a Value, node: &'a Value) -> &'a Value {
    match node["$ref"].as_str().and_then(|r| r.strip_prefix('#')) {
        Some(pointer) => spec
            .pointer(pointer)
            .unwrap_or_else(|| panic!("no {pointer} in docs/openapi.json")),
        None => node,
    }
}

/// Whether a value looks as the schema says. Knows the words docs/openapi.json uses.
fn fits(spec: &Value, schema: &Value, value: &Value, at: &str) -> Result<(), String> {
    let schema = resolve(spec, schema);
    for words in ["oneOf", "anyOf"] {
        if let Some(options) = schema[words].as_array() {
            let tried: Vec<String> = options
                .iter()
                .filter_map(|o| fits(spec, o, value, at).err())
                .collect();
            if tried.len() == options.len() {
                return Err(format!(
                    "{at} fits nothing of {words}: {}",
                    tried.join("; ")
                ));
            }
        }
    }
    let right = match schema["type"].as_str() {
        Some("object") => value.is_object(),
        Some("array") => value.is_array(),
        Some("string") => value.is_string(),
        Some("integer") => value.is_i64() || value.is_u64(),
        Some("number") => value.is_number(),
        Some("boolean") => value.is_boolean(),
        Some("null") => value.is_null(),
        _ => true,
    };
    if !right {
        return Err(format!("{at} is not of type {}: {value}", schema["type"]));
    }
    if schema["enum"]
        .as_array()
        .is_some_and(|all| !all.contains(value))
    {
        return Err(format!("{at} is {value}, which is not in the list"));
    }
    for name in schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        if value.get(name).is_none() {
            return Err(format!("{at}.{name} is missing"));
        }
    }
    if let (Some(properties), Some(fields)) = (schema["properties"].as_object(), value.as_object())
    {
        for (name, field) in fields {
            if let Some(schema) = properties.get(name) {
                fits(spec, schema, field, &format!("{at}.{name}"))?;
            }
        }
    }
    if let (Some(items), Some(list)) = (schema.get("items"), value.as_array()) {
        for (i, item) in list.iter().enumerate() {
            fits(spec, items, item, &format!("{at}.{i}"))?;
        }
    }
    Ok(())
}
