//! One part's own small world: Postgres, two copies of the image, the neighbours, and the load
//! balancers in front.
//!
//! This program can't start containers. It asks `two-copies.sh` for that: a line on stdout that
//! starts with `@ `, answered with one line on stdin. Everything shares this container's network,
//! so everybody is on 127.0.0.1 and the copies have different ports. That also keeps the rule
//! that plain HTTP to a neighbour works only on the same machine.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use reqwest::Method;
use serde_json::{Value, json};
use silicon_stream::StreamClient;
use tokio::io::{AsyncBufReadExt, BufReader, Stdin};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use uuid::Uuid;

use super::neighbours::{APP_SECRET, Neighbours, User};

/// The name QUIC has outside. two-copies.sh makes it lead to this machine.
pub const QUIC_NAME: &str = "quic.stream.test";
const FRONT_HTTP: u16 = 8000;
const FRONT_QUIC: u16 = 8443;
/// This folder is `/shared`, read-only, in every copy.
pub const SHARED: &str = "/shared";

/// Where a pod has QUIC's certificate and its key. The copies have this folder too, read-only.
pub const CERTIFICATE: &str = "/certificate/tls.crt";
const KEY: &str = "/certificate/tls.key";

/// Where somebody arrives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Door {
    /// Straight at this copy.
    Copy(u8),
    /// At the load balancers, which choose a copy.
    Front,
}

impl Door {
    fn http_port(self) -> u16 {
        match self {
            Self::Copy(n) => 8080 + u16::from(n),
            Self::Front => FRONT_HTTP,
        }
    }

    pub fn http(self) -> String {
        format!("http://127.0.0.1:{}", self.http_port())
    }

    pub fn ws(self) -> String {
        format!("ws://127.0.0.1:{}", self.http_port())
    }

    pub fn quic(self) -> SocketAddr {
        let port = match self {
            Self::Copy(n) => 8780 + u16::from(n),
            Self::Front => FRONT_QUIC,
        };
        SocketAddr::from(([127, 0, 0, 1], port))
    }
}

/// One answer of the API.
#[derive(Debug, Clone)]
pub struct Answer {
    pub status: u16,
    pub headers: reqwest::header::HeaderMap,
    pub bytes: Vec<u8>,
}

impl Answer {
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.bytes).unwrap_or(Value::Null)
    }

    pub fn code(&self) -> String {
        self.json()["error"]["code"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    }
}

/// How long a program has used a processor until now, in seconds.
#[derive(Debug, Clone, Copy)]
pub struct Processor {
    pub used: f64,
    /// When that was, in seconds since the machine started.
    pub at: f64,
}

pub struct World {
    pub neighbours: Neighbours,
    pub front: Front,
    pub http: reqwest::Client,
    script: tokio::sync::Mutex<tokio::io::Lines<BufReader<Stdin>>>,
    /// How many copies this run is about: one or two.
    copies: u8,
    /// Nothing when the copies run with `STREAM_QUIC=off`.
    certificate: Option<String>,
}

impl World {
    /// Postgres with the tables, the neighbours and the load balancers, but no copy yet.
    pub async fn empty() -> Self {
        // two-copies.sh says it: `--quic on` or `--quic off`.
        let quic = match std::env::var("STREAM_QUIC").as_deref() {
            Ok("on") => true,
            Ok("off") => false,
            other => panic!("STREAM_QUIC has to be on or off, not {other:?}"),
        };
        let certificate = quic.then(make_certificate);
        let copies = match std::env::var("STREAM_TEST_COPIES").as_deref() {
            Ok("1") => 1,
            Ok("2") => 2,
            other => panic!("STREAM_TEST_COPIES has to be 1 or 2, not {other:?}"),
        };
        let world = Self {
            neighbours: Neighbours::start().await,
            front: Front::start(quic).await,
            // A new connection for every request, like people who don't know each other.
            http: reqwest::Client::builder()
                .pool_max_idle_per_host(0)
                .timeout(Duration::from_secs(40))
                .build()
                .expect("an HTTP client"),
            script: tokio::sync::Mutex::new(BufReader::new(tokio::io::stdin()).lines()),
            copies,
            certificate,
        };
        world.ask("postgres").await;
        world
    }

    /// The same with running copies: one or two, as two-copies.sh says.
    pub async fn start(settings: &[(&str, &str)]) -> Self {
        let world = Self::empty().await;
        let (code, out) = world.run("migrate").await;
        assert_eq!(code, 0, "migrate failed:\n{out}");
        world.start_all(settings).await;
        world.front.only(&world.all());
        // This program and the copies share one network, so it sees their ports too.
        let udp = udp_ports();
        assert_eq!(!udp.is_empty(), world.quic(), "open UDP ports: {udp:?}");
        world
    }

    pub async fn start_all(&self, settings: &[(&str, &str)]) {
        let all = self.all();
        futures::future::join_all(all.iter().map(|n| self.start_copy(*n, settings))).await;
    }

    /// The numbers of the copies the run starts with.
    pub fn all(&self) -> Vec<u8> {
        (1..=self.copies).collect()
    }

    pub fn doors(&self) -> Vec<Door> {
        self.all().into_iter().map(Door::Copy).collect()
    }

    /// The first copy and the last one. With one copy both are the same.
    pub fn pair(&self) -> [Door; 2] {
        [Door::Copy(1), Door::Copy(self.copies)]
    }

    /// Whether the copies speak QUIC.
    pub fn quic(&self) -> bool {
        self.certificate.is_some()
    }

    // ---- what two-copies.sh does for us --------------------------------------------------

    /// Asks the script for something, and returns what it says after `ok`.
    async fn ask(&self, what: &str) -> String {
        let mut answers = self.script.lock().await;
        println!("@ {what}");
        let answer = answers
            .next_line()
            .await
            .expect("stdin")
            .expect("two-copies.sh went away");
        let Some(rest) = answer.strip_prefix("ok") else {
            panic!("two-copies.sh could not do `{what}`: {answer}");
        };
        rest.trim().to_owned()
    }

    fn settings(&self, extra: &[(&str, &str)]) -> String {
        let n = &self.neighbours;
        let mut all: BTreeMap<&str, String> = [
            ("ACCOUNTS_APP_SECRET", APP_SECRET.to_owned()),
            ("SILICON_ACCOUNTS_BACKEND_URL", n.accounts.clone()),
            ("SILICON_ORGANIZATIONS_BACKEND_URL", n.organizations.clone()),
            ("SILICON_CONTACTS_BACKEND_URL", n.contacts.clone()),
            ("SILICON_TING_BACKEND_URL", n.ting.clone()),
            ("POD_IP", "127.0.0.1".to_owned()),
        ]
        .into();
        if self.quic() {
            all.extend([
                ("STREAM_PUBLIC_QUIC_HOST", QUIC_NAME.to_owned()),
                ("STREAM_PUBLIC_QUIC_PORT", FRONT_QUIC.to_string()),
                ("STREAM_TLS_CERT", CERTIFICATE.to_owned()),
                ("STREAM_TLS_KEY", KEY.to_owned()),
            ]);
        } else {
            // Nothing else about QUIC: the copies have to work without it.
            all.insert("STREAM_QUIC", "off".to_owned());
        }
        for (name, value) in extra {
            all.insert(name, (*value).to_owned());
        }
        all.iter()
            .map(|(name, value)| format!(" {name}={value}"))
            .collect()
    }

    /// Runs one command of the image to its end: its exit code and everything it printed.
    pub async fn run(&self, command: &str) -> (i32, String) {
        let answer = self.ask(&format!("run {command}")).await;
        let (code, out) = answer.split_once(' ').unwrap_or((&answer, ""));
        (code.parse().expect("an exit code"), decode(out))
    }

    /// Starts copy `n` and waits until it can work.
    pub async fn start_copy(&self, n: u8, extra: &[(&str, &str)]) {
        let http = format!("0.0.0.0:{}", 8080 + u16::from(n));
        let quic = format!("0.0.0.0:{}", 8780 + u16::from(n));
        let mut all = vec![("STREAM_HTTP_ADDR", http.as_str())];
        if self.quic() {
            all.push(("STREAM_QUIC_ADDR", quic.as_str()));
        }
        all.extend_from_slice(extra);
        self.ask(&format!("start {n}{}", self.settings(&all))).await;
        let started = Instant::now();
        while self.ready(n).await != Some(200) {
            if started.elapsed() > Duration::from_secs(30) {
                let (state, logs) = (self.state(n).await, self.logs(n).await);
                panic!("copy {n} is not ready after 30 s ({state:?}):\n{logs}");
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn terminate(&self, n: u8) {
        self.ask(&format!("term {n}")).await;
    }

    pub async fn kill(&self, n: u8) {
        self.ask(&format!("kill {n}")).await;
    }

    pub async fn pause(&self, n: u8) {
        self.ask(&format!("pause {n}")).await;
    }

    pub async fn unpause(&self, n: u8) {
        self.ask(&format!("unpause {n}")).await;
    }

    /// Removes a stopped copy, so that a new one can take its number.
    pub async fn remove(&self, n: u8) {
        self.ask(&format!("rm {n}")).await;
    }

    /// Whether the copy runs, and else its exit code.
    pub async fn state(&self, n: u8) -> Result<(), i32> {
        match self.ask(&format!("state {n}")).await.split_once(' ') {
            Some(("exited", code)) => Err(code.parse().expect("an exit code")),
            _ => Ok(()),
        }
    }

    /// Waits until the copy has ended by itself: how long that took, and the exit code.
    pub async fn ended(&self, n: u8, limit: Duration) -> (Duration, i32) {
        let started = Instant::now();
        loop {
            if let Err(code) = self.state(n).await {
                return (started.elapsed(), code);
            }
            assert!(
                started.elapsed() < limit,
                "copy {n} still runs after {limit:?}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub async fn logs(&self, n: u8) -> String {
        decode(&self.ask(&format!("logs {n}")).await)
    }

    pub async fn memory(&self, n: u8) -> String {
        self.ask(&format!("memory {n}")).await
    }

    pub async fn processor(&self, n: u8) -> Processor {
        let answer = self.ask(&format!("processor {n}")).await;
        let numbers: Vec<f64> = answer
            .split(' ')
            .map(|number| number.parse().expect("a number"))
            .collect();
        let [ticks, a_second, at] = numbers[..] else {
            panic!("three numbers, not {answer:?}");
        };
        Processor {
            used: ticks / a_second,
            at,
        }
    }

    /// What Postgres answers: one line per row, `|` between columns.
    pub async fn sql(&self, sql: &str) -> String {
        decode(&self.ask(&format!("sql {}", STANDARD.encode(sql))).await)
    }

    // ---- the API -------------------------------------------------------------------------

    pub async fn ready(&self, n: u8) -> Option<u16> {
        let url = format!("{}/readyz", Door::Copy(n).http());
        let answer = self
            .http
            .get(url)
            .timeout(Duration::from_secs(2))
            .send()
            .await;
        answer.ok().map(|r| r.status().as_u16())
    }

    pub async fn call(
        &self,
        door: Door,
        method: Method,
        path: &str,
        token: Option<&str>,
        body: Option<&Value>,
    ) -> Answer {
        self.try_call(door, method.clone(), path, token, body)
            .await
            .unwrap_or_else(|e| panic!("{method} {path} at {door:?}: {e:?}"))
    }

    pub async fn try_call(
        &self,
        door: Door,
        method: Method,
        path: &str,
        token: Option<&str>,
        body: Option<&Value>,
    ) -> reqwest::Result<Answer> {
        let mut request = self.http.request(method, format!("{}{path}", door.http()));
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await?;
        Ok(Answer {
            status: response.status().as_u16(),
            headers: response.headers().clone(),
            bytes: response.bytes().await?.to_vec(),
        })
    }

    /// The same as `user`, who has to get `status`.
    pub async fn ask_as(
        &self,
        user: &User,
        door: Door,
        method: Method,
        path: &str,
        body: Option<Value>,
        status: u16,
    ) -> Value {
        let token = self.neighbours.token(user);
        let answer = self
            .call(door, method.clone(), path, Some(&token), body.as_ref())
            .await;
        assert_eq!(
            answer.status,
            status,
            "{method} {path} as {} at {door:?}: {}",
            user.id,
            String::from_utf8_lossy(&answer.bytes)
        );
        answer.json()
    }

    /// A new room that everybody may join.
    pub async fn open_room(&self, owner: &User, door: Door) -> Uuid {
        let body = json!({"name": "made up", "join": {"mode": "everyone"}});
        id_of(
            &self
                .ask_as(owner, door, Method::POST, "/v1/rooms", Some(body), 201)
                .await,
        )
    }

    /// `POST /v1/rooms/{room}/send`: how many people it was for.
    pub async fn send_http(
        &self,
        user: &User,
        door: Door,
        room: Uuid,
        track: &str,
        mode: &str,
        payload: Vec<u8>,
    ) -> u64 {
        let sent = self.try_send_http(user, door, room, track, mode, payload);
        sent.await
            .unwrap_or_else(|e| panic!("sending over HTTP at {door:?}: {e}"))
    }

    /// The same when the server may be away: what went wrong, or how many people it was for.
    pub async fn try_send_http(
        &self,
        user: &User,
        door: Door,
        room: Uuid,
        track: &str,
        mode: &str,
        payload: Vec<u8>,
    ) -> Result<u64, String> {
        let url = format!(
            "{}/v1/rooms/{room}/send?track={track}&mode={mode}",
            door.http()
        );
        let request = self
            .http
            .post(url)
            .bearer_auth(self.neighbours.token(user))
            .body(payload);
        let response = request.send().await.map_err(|e| format!("{e:?}"))?;
        let status = response.status();
        let text = response.text().await.map_err(|e| format!("{e:?}"))?;
        if status != 202 {
            return Err(format!("{status} {text}"));
        }
        let receipt: Value = serde_json::from_str(&text).expect("JSON");
        Ok(receipt["delivered_to"].as_u64().expect("a number"))
    }

    /// The Rust package, as a program of `user` uses it.
    pub fn client(&self, user: &User, door: Door) -> StreamClient {
        StreamClient::builder()
            .api_url(door.http())
            .access_token(self.neighbours.token(user))
            .ca_cert_pem(self.certificate())
            .quic_addr(door.quic())
            .build()
            .expect("a client")
    }

    pub fn certificate(&self) -> &str {
        self.certificate.as_deref().expect("a run with QUIC")
    }
}

pub fn id_of(room: &Value) -> Uuid {
    serde_json::from_value(room["id"].clone()).expect("a room id")
}

fn decode(base64: &str) -> String {
    let bytes = STANDARD.decode(base64).expect("base64 from two-copies.sh");
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Every open UDP port in this network, as Linux writes them down.
fn udp_ports() -> Vec<String> {
    ["/proc/net/udp", "/proc/net/udp6"]
        .iter()
        .filter_map(|file| std::fs::read_to_string(file).ok())
        .flat_map(|all| {
            let lines = all.lines().skip(1);
            let ports = lines.filter_map(|line| line.split_whitespace().nth(1));
            ports.map(str::to_owned).collect::<Vec<_>>()
        })
        .collect()
}

/// QUIC's certificate, made now and good only for this run.
fn make_certificate() -> String {
    let made =
        rcgen::generate_simple_self_signed(vec![QUIC_NAME.to_owned()]).expect("a certificate");
    std::fs::write(CERTIFICATE, made.cert.pem()).expect("writing the certificate");
    std::fs::write(KEY, made.signing_key.serialize_pem()).expect("writing its key");
    made.cert.pem()
}

// ---- the load balancers ------------------------------------------------------------------

/// Two load balancers, one for TCP and one for UDP. Each new connection goes to the next copy.
pub struct Front {
    copies: Arc<Mutex<Vec<u8>>>,
}

impl Front {
    async fn start(quic: bool) -> Self {
        let copies = Arc::new(Mutex::new(Vec::new()));
        let tcp = TcpListener::bind(("127.0.0.1", FRONT_HTTP))
            .await
            .expect("the TCP port");
        tokio::spawn(pass_tcp(tcp, copies.clone()));
        if quic {
            let udp = UdpSocket::bind(("127.0.0.1", FRONT_QUIC))
                .await
                .expect("the UDP port");
            tokio::spawn(pass_udp(Arc::new(udp), copies.clone()));
        }
        Self { copies }
    }

    /// From now on new connections go only to these copies. Open ones stay.
    pub fn only(&self, copies: &[u8]) {
        *self.copies.lock().expect("copies") = copies.to_vec();
    }
}

static TURN: AtomicUsize = AtomicUsize::new(0);

/// All copies, the one whose turn it is first.
fn in_turn(copies: &Mutex<Vec<u8>>) -> Vec<Door> {
    let mut all: Vec<Door> = copies
        .lock()
        .expect("copies")
        .iter()
        .map(|n| Door::Copy(*n))
        .collect();
    if !all.is_empty() {
        let first = TURN.fetch_add(1, Ordering::Relaxed) % all.len();
        all.rotate_left(first);
    }
    all
}

async fn pass_tcp(listener: TcpListener, copies: Arc<Mutex<Vec<u8>>>) {
    while let Ok((mut person, _)) = listener.accept().await {
        let doors = in_turn(&copies);
        tokio::spawn(async move {
            for door in doors {
                // A copy that is gone refuses at once. Then the next one gets it.
                if let Ok(mut copy) = TcpStream::connect(("127.0.0.1", door.http_port())).await {
                    let _ = person.set_nodelay(true);
                    let _ = copy.set_nodelay(true);
                    let _ = tokio::io::copy_bidirectional(&mut person, &mut copy).await;
                    return;
                }
            }
        });
    }
}

async fn pass_udp(outside: Arc<UdpSocket>, copies: Arc<Mutex<Vec<u8>>>) {
    let mut people: HashMap<SocketAddr, Arc<UdpSocket>> = HashMap::new();
    let mut packet = vec![0; 65536];
    loop {
        // An error here is about an earlier packet to somebody who is gone.
        let Ok((len, person)) = outside.recv_from(&mut packet).await else {
            continue;
        };
        let inside = match people.get(&person) {
            Some(inside) => inside.clone(),
            None => {
                let Some(door) = in_turn(&copies).first().copied() else {
                    continue;
                };
                let inside = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("a UDP port"));
                inside.connect(door.quic()).await.expect("connecting UDP");
                tokio::spawn(pass_back(inside.clone(), outside.clone(), person));
                people.insert(person, inside.clone());
                inside
            }
        };
        let _ = inside.send(&packet[..len]).await;
    }
}

async fn pass_back(inside: Arc<UdpSocket>, outside: Arc<UdpSocket>, person: SocketAddr) {
    let mut packet = vec![0; 65536];
    loop {
        match inside.recv(&mut packet).await {
            Ok(len) => {
                let _ = outside.send_to(&packet[..len], person).await;
            }
            // The copy is gone. The person finds out by herself.
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}
