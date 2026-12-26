//! What a copy needs in a small pod. `measure.sh` gives it a quarter of a processor and 128 MB.
//!
//! Every number is one line that starts with `measured:`, so that two runs can be compared.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::StreamExt;
use reqwest::Method;
use reqwest::header::{AUTHORIZATION, ETAG, IF_NONE_MATCH};
use serde_json::json;
use tokio::time::{Instant, sleep, sleep_until};

use super::neighbours::{ALICE, BOB, CAROL, ORG};
use super::person::{Person, WAIT, Way, What, hello_ws_with};
use super::world::{Door, World, id_of};

/// One connection for many requests, like a browser or the load balancer in front of a pod.
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(40))
        .build()
        .expect("an HTTP client")
}

/// A copy that nobody uses.
pub async fn idle() {
    const TIME: Duration = Duration::from_secs(30);
    let world = World::start(&[]).await;
    sleep(Duration::from_secs(10)).await;
    let before = world.processor(1).await;
    sleep(TIME).await;
    let after = world.processor(1).await;
    println!("measured: idle: memory {}", world.memory(1).await);
    println!(
        "measured: idle: {:.2} % of one processor, over {:.0} s",
        100.0 * (after.used - before.used) / (after.at - before.at),
        after.at - before.at
    );
}

/// As many frames over HTTP as a copy takes, to a room with one listener.
pub async fn sends() {
    const AT_ONCE: usize = 8;
    const WARM_UP: Duration = Duration::from_secs(3);
    const TIME: Duration = Duration::from_secs(30);
    let world = World::start(&[]).await;
    let door = Door::Copy(1);
    let room = world.open_room(&ALICE, door).await;
    let mut listener = Person::join(&world, &BOB, room, Way::Ws, door).await;
    let (http, token) = (client(), world.neighbours.token(&CAROL));

    let before = world.processor(1).await;
    let start = Instant::now() + WARM_UP;
    let senders = (0..AT_ONCE).map(|i| {
        let url = format!(
            "{}/v1/rooms/{room}/send?track=sender-{i}&mode=reliable",
            door.http()
        );
        let (http, token) = (&http, &token);
        async move {
            let (mut all, mut times) = (0_usize, Vec::new());
            loop {
                let asked = Instant::now();
                if asked >= start + TIME {
                    return (all, times);
                }
                let request = http.post(&url).bearer_auth(token).body(vec![b'x'; 100]);
                let answer = request.send().await.expect("sending over HTTP");
                let status = answer.status().as_u16();
                let text = answer.text().await.expect("an answer");
                assert_eq!(status, 202, "sending over HTTP: {text}");
                all += 1;
                if asked >= start {
                    times.push(asked.elapsed());
                }
            }
        }
    });
    let done = futures::future::join_all(senders).await;
    let after = world.processor(1).await;

    // A copy that is fast because it loses frames is not fast.
    let sent: usize = done.iter().map(|(all, _)| all).sum();
    let mut came = 0;
    while came < sent {
        let Some(seen) = listener.next(WAIT).await else {
            panic!("only {came} of {sent} frames came");
        };
        match seen.what {
            What::Frame { .. } => came += 1,
            What::Ended(why) => panic!("the listener was thrown out after {came} frames: {why}"),
            _ => {}
        }
    }
    let mut times: Vec<Duration> = done.into_iter().flat_map(|(_, times)| times).collect();
    times.sort_unstable();
    let milliseconds = |part: usize| times[times.len() * part / 100].as_secs_f64() * 1000.0;
    println!(
        "measured: HTTP sends: {:.0} a second ({AT_ONCE} senders, 100 bytes, one listener)",
        times.len() as f64 / TIME.as_secs_f64()
    );
    println!(
        "measured: HTTP sends: the slowest 5 in 100 took {:.1} ms or longer",
        milliseconds(95)
    );
    println!(
        "measured: HTTP sends: half of them took less than {:.1} ms",
        milliseconds(50)
    );
    println!(
        "measured: HTTP sends: {:.2} ms of processor time for each",
        1000.0 * (after.used - before.used) / sent as f64
    );
}

/// The website in one tab: its requests to the API, all with the same token.
struct Browser {
    http: reqwest::Client,
    door: Door,
    token: String,
    requests: AtomicU64,
    bytes: AtomicU64,
}

impl Browser {
    /// The status and the ETag of the answer.
    async fn get(&self, path: &str, known: Option<&str>) -> (u16, Option<String>) {
        let mut request = self
            .http
            .request(Method::GET, format!("{}{path}", self.door.http()))
            .header(AUTHORIZATION, format!("Bearer {}", self.token));
        if let Some(known) = known {
            request = request.header(IF_NONE_MATCH, known);
        }
        let answer = request.send().await.expect("an answer");
        let status = answer.status().as_u16();
        let tag = answer.headers().get(ETAG);
        let tag = tag.map(|tag| tag.to_str().expect("an ETag").to_owned());
        let body = answer.bytes().await.expect("the whole answer");
        assert!(matches!(status, 200 | 304), "GET {path}: {status}");
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
        (status, tag)
    }
}

const ROOMS: &str = "/v1/rooms?include=shared";
const ORGANIZATIONS: &str = "/v1/organizations";
/// Both in one answer, with "nothing changed". Servers before December 2026 don't know it.
const BOTH: &str = "/v1/rooms?include=shared,organizations";

/// Somebody opens the website, sees the cards of ten rooms of her organization, and leaves the
/// tab open for five minutes while nothing happens. (`web/components/shell/app-shell.tsx`)
///
/// It takes five real minutes. Faster would count too little: the server remembers what Accounts
/// said for 30 seconds, and asks again about every open session once a minute.
pub async fn website() {
    const OPEN: Duration = Duration::from_secs(300);
    let world = World::start(&[]).await;
    let door = Door::Copy(1);
    let mut rooms = Vec::new();
    for _ in 0..10 {
        let body = json!({"name": "made up", "organization": {"id": ORG, "teams": {"readers": "read", "writers": "write"}}});
        let made = world
            .ask_as(&ALICE, door, Method::POST, "/v1/rooms", Some(body), 201)
            .await;
        rooms.push(id_of(&made));
    }
    // Which website belongs to this server. Alice asks, so that nothing is remembered about Bob.
    let token = world.neighbours.token(&ALICE);
    let known = world
        .call(door, Method::GET, BOTH, Some(&token), None)
        .await;
    let one_call = known.status == 200 && known.headers.contains_key(ETAG);
    println!(
        "the website that asks {}",
        if one_call {
            "for rooms and organizations in one call"
        } else {
            "for rooms and organizations in two calls"
        }
    );

    let browser = Browser {
        http: client(),
        door,
        token: world.neighbours.token(&BOB),
        requests: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
    };
    let before = world.neighbours.asked();
    let start = Instant::now();
    // The website's own server puts the rooms into the first page.
    browser.get(ROOMS, None).await;
    // Then the browser asks for the rest, and every card on the screen connects.
    let first = if one_call { BOTH } else { ORGANIZATIONS };
    let cards = rooms
        .iter()
        .map(|room| hello_ws_with(browser.token.clone(), *room, door));
    let ((_, mut tag), cards) =
        tokio::join!(browser.get(first, None), futures::future::join_all(cards));
    let cards: Vec<_> = cards
        .into_iter()
        .map(|card| {
            let mut card = card.expect("a card connects");
            // Reads, so that the connection answers the server's pings.
            tokio::spawn(async move { while let Some(Ok(_)) = card.next().await {} })
        })
        .collect();

    if one_call {
        // 15 seconds after a change, then 30, then 60 while nothing changes.
        let mut pause = 15;
        let mut next = start + Duration::from_secs(pause);
        while next < start + OPEN {
            sleep_until(next).await;
            let (status, new) = browser.get(BOTH, tag.as_deref()).await;
            if status == 304 {
                pause = (pause * 2).min(60);
            } else {
                (pause, tag) = (15, new);
            }
            next += Duration::from_secs(pause);
        }
    } else {
        for quarter in 1..20 {
            sleep_until(start + Duration::from_secs(15 * quarter)).await;
            if quarter % 2 == 0 {
                tokio::join!(browser.get(ROOMS, None), browser.get(ORGANIZATIONS, None));
            } else {
                browser.get(ROOMS, None).await;
            }
        }
    }
    sleep_until(start + OPEN).await;
    let after = world.neighbours.asked();
    assert!(
        cards.iter().all(|card| !card.is_finished()),
        "a card lost its connection"
    );

    let mut asked: BTreeMap<&str, u64> = BTreeMap::new();
    for (call, count) in &after {
        let new = count - before.get(call).copied().unwrap_or_default();
        if new > 0 {
            println!("{new} times {call}");
            *asked
                .entry(call.split(' ').next().unwrap_or(call))
                .or_default() += new;
        }
    }
    let what = "website, ten organization rooms, five minutes";
    println!(
        "measured: {what}: {} requests to Stream, and 10 WebSockets",
        browser.requests.load(Ordering::Relaxed)
    );
    println!(
        "measured: {what}: {:.1} KB of answers from Stream",
        browser.bytes.load(Ordering::Relaxed) as f64 / 1000.0
    );
    for (neighbour, name) in [("accounts", "Accounts"), ("organizations", "Organizations")] {
        println!(
            "measured: {what}: {} requests from Stream to {name}",
            asked.get(neighbour).copied().unwrap_or_default()
        );
    }
}
