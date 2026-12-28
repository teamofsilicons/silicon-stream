//! [`StreamClient`]: the HTTP API, and [`join`](StreamClient::join) for live sessions.

use std::fmt;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Method, RequestBuilder, Response};
use rustls::pki_types::CertificateDer;
use secrecy::{ExposeSecret, SecretString};
use serde::Serialize;
use serde::de::DeserializeOwned;
use silicon_stream_proto::endpoints::STREAM_BACKEND_URL;
use silicon_stream_proto::{
    AccountRef, CreateRoom, Meta, Mode, Room, RoomList, RuleSpec, SendReceipt, UpdateRoom,
    validate_content_type, validate_room_name, validate_track_name,
};
use uuid::Uuid;

use crate::error::{Error, NO_TOKEN, Result};
use crate::session::{self, JoinOptions, Session};
use crate::tls;

/// Default timeout of one HTTP request.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
/// Default timeout to connect (TCP + TLS for HTTP; the QUIC handshake).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default time to wait for a session reply (`welcome`, `track_opened`, `reauthed`, `pong`).
pub const DEFAULT_REPLY_TIMEOUT: Duration = Duration::from_secs(10);

/// Most bytes of one API reply this client reads. Far above any real reply (the biggest, a
/// long list of rooms with long rules, is some megabytes): it only stops a reply without end.
const MAX_REPLY_BYTES: usize = 256 * 1024 * 1024;

/// The default user agent (and `hello.client`): `silicon-stream/<version>`.
pub const USER_AGENT: &str = concat!("silicon-stream/", env!("CARGO_PKG_VERSION"));

/// A Silicon Stream client: the HTTP API (rooms, one-shot sends) and
/// [`join`](Self::join) for live QUIC sessions.
///
/// Stateless: it never stores or refreshes tokens; you hand it an access token (and a new
/// one with [`with_access_token`](Self::with_access_token)). Cheap to clone; clones share
/// the HTTP connection pool and the cached `GET /v1/meta`. `Debug` never shows the token.
///
/// ```no_run
/// # async fn demo(token: String) -> Result<(), silicon_stream::Error> {
/// use silicon_stream::{CreateRoom, Rule, StreamClient};
///
/// let client = StreamClient::builder()
///     .api_url("https://backend.stream.teamofsilicons.com")
///     .access_token(token)
///     .build()?;
/// let room = client
///     .create_room(&CreateRoom { name: Some("demo".into()), join: Some(Rule::everyone()), send: None })
///     .await?;
/// println!("created {} ({})", room.id, room.name);
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct StreamClient {
    inner: Arc<Inner>,
}

struct Inner {
    http: reqwest::Client,
    api_url: String,
    token: Option<SecretString>,
    quic: quinn::ClientConfig,
    quic_addr: Option<SocketAddr>,
    user_agent: String,
    timeout: Duration,
    connect_timeout: Duration,
    reply_timeout: Duration,
    meta: Arc<Mutex<Option<Arc<Meta>>>>,
}

impl fmt::Debug for StreamClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamClient")
            .field("api_url", &self.inner.api_url)
            .field(
                "access_token",
                &self.inner.token.as_ref().map(|_| "<redacted>"),
            )
            .field("quic_addr", &self.inner.quic_addr)
            .field("user_agent", &self.inner.user_agent)
            .finish_non_exhaustive()
    }
}

/// Builds a [`StreamClient`]. Every setting has a default; see each method.
#[derive(Default)]
pub struct StreamClientBuilder {
    api_url: Option<String>,
    token: Option<SecretString>,
    ca_pem: Vec<u8>,
    ca_paths: Vec<std::path::PathBuf>,
    quic_addr: Option<SocketAddr>,
    user_agent: Option<String>,
    timeout: Option<Duration>,
    connect_timeout: Option<Duration>,
    reply_timeout: Option<Duration>,
}

impl fmt::Debug for StreamClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamClientBuilder")
            .field("api_url", &self.api_url)
            .field("access_token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("quic_addr", &self.quic_addr)
            .finish_non_exhaustive()
    }
}

impl StreamClientBuilder {
    /// The API base URL, e.g. `https://backend.stream.teamofsilicons.com` or
    /// `http://127.0.0.1:8780` (default [`STREAM_BACKEND_URL`]). A trailing `/` is ignored; a
    /// path prefix is kept. Plain `http://` is accepted only for this machine (localhost,
    /// 127.0.0.0/8, ::1): the access token travels to this URL.
    pub fn api_url(mut self, url: impl Into<String>) -> Self {
        self.api_url = Some(url.into());
        self
    }

    /// The Silicon Accounts access token (`aud = silicon-stream`) used for every call and for the
    /// `hello` of [`join`](StreamClient::join). Kept secret: never in `Debug` output or logs.
    /// Without one, only [`meta`](StreamClient::meta) works.
    pub fn access_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(SecretString::from(token.into()));
        self
    }

    /// Trust these CA certificates (PEM, one or more), e.g. the certificate a development
    /// server (`STREAM_DEV=1`) writes out. For QUIC they replace the platform roots; for
    /// HTTPS they are added to them. May be called more than once.
    pub fn ca_cert_pem(mut self, pem: impl AsRef<[u8]>) -> Self {
        self.ca_pem.extend_from_slice(pem.as_ref());
        self.ca_pem.push(b'\n');
        self
    }

    /// Like [`ca_cert_pem`](Self::ca_cert_pem), read from a file when the client is built
    /// (`STREAM_CA_CERT` / `--ca-cert` in the CLI).
    pub fn ca_cert_path(mut self, path: impl AsRef<Path>) -> Self {
        self.ca_paths.push(path.as_ref().to_path_buf());
        self
    }

    /// Connect QUIC sessions to this address instead of the host and port the server
    /// advertises in `GET /v1/meta`. The TLS server name stays the advertised host.
    pub fn quic_addr(mut self, addr: SocketAddr) -> Self {
        self.quic_addr = Some(addr);
        self
    }

    /// The HTTP `User-Agent` and the `client` sent in `hello` (default [`USER_AGENT`]).
    pub fn user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = Some(user_agent.into());
        self
    }

    /// Timeout of one HTTP request (default [`DEFAULT_TIMEOUT`]).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Timeout to connect: TCP + TLS for HTTP, the handshake for QUIC (default
    /// [`DEFAULT_CONNECT_TIMEOUT`]).
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// How long a session waits for a reply: `welcome` after `hello`, `track_opened`,
    /// `reauthed`, `pong` (default [`DEFAULT_REPLY_TIMEOUT`]).
    pub fn reply_timeout(mut self, timeout: Duration) -> Self {
        self.reply_timeout = Some(timeout);
        self
    }

    /// Builds the client. Fails on a bad URL, an unreadable or invalid CA certificate, or
    /// a token that cannot be sent in a header.
    pub fn build(self) -> Result<StreamClient> {
        let api_url = normalize_api_url(self.api_url.as_deref().unwrap_or(STREAM_BACKEND_URL))?;
        if let Some(token) = &self.token {
            bearer(token)?;
        }
        let mut pem = self.ca_pem;
        for path in &self.ca_paths {
            let bytes = std::fs::read(path).map_err(|e| {
                Error::invalid(
                    "invalid_cert",
                    format!("cannot read the CA certificate {}: {e}", path.display()),
                )
            })?;
            pem.extend_from_slice(&bytes);
            pem.push(b'\n');
        }
        let roots = if pem.iter().all(u8::is_ascii_whitespace) {
            None
        } else {
            Some(tls::parse_pem_certs(&pem)?)
        };
        let user_agent = self.user_agent.unwrap_or_else(|| USER_AGENT.to_owned());
        let timeout = self.timeout.unwrap_or(DEFAULT_TIMEOUT);
        let connect_timeout = self.connect_timeout.unwrap_or(DEFAULT_CONNECT_TIMEOUT);
        let http = http_client(&user_agent, timeout, connect_timeout, roots.as_deref())?;
        let quic = tls::quic_client_config(roots.as_deref())?;
        Ok(StreamClient {
            inner: Arc::new(Inner {
                http,
                api_url,
                token: self.token,
                quic,
                quic_addr: self.quic_addr,
                user_agent,
                timeout,
                connect_timeout,
                reply_timeout: self.reply_timeout.unwrap_or(DEFAULT_REPLY_TIMEOUT),
                meta: Arc::default(),
            }),
        })
    }
}

fn normalize_api_url(raw: &str) -> Result<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let url = url::Url::parse(trimmed).map_err(|e| {
        Error::invalid(
            "invalid_url",
            format!("the API URL {trimmed:?} is not a valid URL: {e} (e.g. {STREAM_BACKEND_URL})"),
        )
    })?;
    if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
        return Err(Error::invalid(
            "invalid_url",
            format!("the API URL {trimmed:?} must be an http:// or https:// URL with a host"),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(Error::invalid(
            "invalid_url",
            format!("the API URL {trimmed:?} must not have a query or fragment"),
        ));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(Error::invalid(
            "invalid_url",
            "the API URL must not contain credentials",
        ));
    }
    // The access token goes to this URL, and its /v1/meta says where `hello` (with the token)
    // goes: plain http is only for this machine.
    let loopback = match url.host() {
        Some(url::Host::Domain(d)) => d == "localhost" || d.ends_with(".localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    if url.scheme() == "http" && !loopback {
        return Err(Error::invalid(
            "invalid_url",
            format!(
                "the API URL {trimmed:?} uses plain http for a host that is not this machine, so the access token would travel unencrypted; use https://"
            ),
        ));
    }
    Ok(trimmed.to_owned())
}

fn bearer(token: &SecretString) -> Result<HeaderValue> {
    let mut value =
        HeaderValue::from_str(&format!("Bearer {}", token.expose_secret())).map_err(|_| {
            Error::invalid(
                "invalid_token",
                "the access token contains characters that cannot be sent in an HTTP header",
            )
        })?;
    value.set_sensitive(true);
    Ok(value)
}

fn http_client(
    user_agent: &str,
    timeout: Duration,
    connect_timeout: Duration,
    roots: Option<&[CertificateDer<'static>]>,
) -> Result<reqwest::Client> {
    // Our own rustls config (ring): reqwest is built with `rustls-no-provider`, so it must
    // never pick a provider itself, and this package installs no process default.
    let tls = tls::https_client_config(roots)?;
    reqwest::Client::builder()
        .user_agent(user_agent)
        .timeout(timeout)
        .connect_timeout(connect_timeout)
        // The API answers where it is asked; a redirect would carry request bodies elsewhere.
        .redirect(reqwest::redirect::Policy::none())
        .tls_backend_preconfigured(tls)
        .build()
        .map_err(|e| Error::invalid("http_config", format!("cannot set up the HTTP client: {e}")))
}

impl StreamClient {
    /// Discover the server's optional Ting integration. No token is required.
    pub async fn notifications(&self) -> Result<silicon_stream_proto::NotificationInfo> {
        let response = self
            .send(self.request(Method::GET, "/v1/notifications"), false)
            .await?;
        decode(response, "GET /v1/notifications").await
    }

    /// Explicitly consent to receive Stream notifications through Ting.
    pub async fn enable_notifications(&self) -> Result<serde_json::Value> {
        self.json(
            Method::POST,
            "/v1/notifications/enable",
            Some(&serde_json::json!({})),
        )
        .await
    }

    /// Invite an already-authorized recipient. Reuse the request unchanged after an uncertain result.
    /// A target Ting session is never replaced by account-wide delivery.
    pub async fn invite(
        &self,
        room: Uuid,
        invitation: &silicon_stream_proto::InviteRequest,
    ) -> Result<silicon_stream_proto::InviteReceipt> {
        self.json(
            Method::POST,
            &format!("/v1/rooms/{room}/invitations"),
            Some(invitation),
        )
        .await
    }
    /// Starts a [`StreamClientBuilder`].
    pub fn builder() -> StreamClientBuilder {
        StreamClientBuilder::default()
    }

    /// The API base URL (normalized, no trailing `/`).
    pub fn api_url(&self) -> &str {
        &self.inner.api_url
    }

    /// Whether the client has an access token.
    pub fn has_access_token(&self) -> bool {
        self.inner.token.is_some()
    }

    /// The same client with another access token (e.g. after a refresh). The HTTP pool and
    /// the meta cache are shared. Live sessions keep theirs; use
    /// [`SessionHandle::reauth`](crate::SessionHandle::reauth) for them.
    pub fn with_access_token(&self, token: impl Into<String>) -> Result<Self> {
        let token = SecretString::from(token.into());
        bearer(&token)?;
        let i = &self.inner;
        Ok(Self {
            inner: Arc::new(Inner {
                http: i.http.clone(),
                api_url: i.api_url.clone(),
                token: Some(token),
                quic: i.quic.clone(),
                quic_addr: i.quic_addr,
                user_agent: i.user_agent.clone(),
                timeout: i.timeout,
                connect_timeout: i.connect_timeout,
                reply_timeout: i.reply_timeout,
                meta: i.meta.clone(),
            }),
        })
    }

    /// `GET /v1/meta` (no token needed): where the QUIC endpoint is, the Silicon Accounts
    /// URL tokens come from, and the server's limits. Always asks the server and refreshes
    /// the copy [`join`](Self::join) uses.
    pub async fn meta(&self) -> Result<Meta> {
        let resp = self
            .send(self.request(Method::GET, "/v1/meta"), false)
            .await?;
        let meta: Meta = decode(resp, "GET /v1/meta").await?;
        if let Ok(mut cached) = self.inner.meta.lock() {
            *cached = Some(Arc::new(meta.clone()));
        }
        Ok(meta)
    }

    /// The cached meta, fetching it on first use.
    pub(crate) async fn cached_meta(&self) -> Result<Arc<Meta>> {
        let cached = self.inner.meta.lock().ok().and_then(|m| m.clone());
        match cached {
            Some(meta) => Ok(meta),
            None => Ok(Arc::new(self.meta().await?)),
        }
    }

    /// `GET /v1/me`: the account the access token belongs to.
    pub async fn me(&self) -> Result<AccountRef> {
        self.json(Method::GET, "/v1/me", None::<&()>).await
    }

    /// `POST /v1/rooms`: creates a room owned by the caller. Absent fields take the
    /// defaults: unnamed, `join` owner only, `send` everyone. The name and rules are checked
    /// locally first (the server checks again and resolves the accounts).
    pub async fn create_room(&self, room: &CreateRoom) -> Result<Room> {
        check_room_fields(
            room.name.as_deref(),
            [room.join.as_ref(), room.send.as_ref()],
        )?;
        self.json(Method::POST, "/v1/rooms", Some(room)).await
    }

    /// `GET /v1/rooms`: the rooms the caller owns (with live counts).
    pub async fn list_rooms(&self) -> Result<Vec<Room>> {
        let list: RoomList = self.json(Method::GET, "/v1/rooms", None::<&()>).await?;
        Ok(list.rooms)
    }

    /// `GET /v1/rooms?include=shared`: the rooms the caller owns, then the rooms shared with
    /// it (rooms it does not own whose `join` rule is `only` and names it). Rooms open to
    /// everyone are not listed.
    pub async fn list_rooms_with_shared(&self) -> Result<Vec<Room>> {
        let list: RoomList = self
            .json(Method::GET, "/v1/rooms?include=shared", None::<&()>)
            .await?;
        Ok(list.rooms)
    }

    /// `GET /v1/rooms/{room}`: one room the caller may join, with its live members and
    /// tracks ([`RoomLive::Full`](crate::RoomLive::Full)). A room the caller may not join is
    /// `not_found` ([`Error::is_not_found`]).
    pub async fn get_room(&self, room: Uuid) -> Result<Room> {
        self.json(Method::GET, &format!("/v1/rooms/{room}"), None::<&()>)
            .await
    }

    /// `PATCH /v1/rooms/{room}` (owner only): changes the name and/or rules; absent fields
    /// stay, `name: Some("")` clears the name. Rule changes apply at once to live sessions.
    pub async fn update_room(&self, room: Uuid, patch: &UpdateRoom) -> Result<Room> {
        check_room_fields(
            patch.name.as_deref(),
            [patch.join.as_ref(), patch.send.as_ref()],
        )?;
        self.json(Method::PATCH, &format!("/v1/rooms/{room}"), Some(patch))
            .await
    }

    /// `DELETE /v1/rooms/{room}` (owner only). Everyone in it is kicked (`room_deleted`).
    pub async fn delete_room(&self, room: Uuid) -> Result<()> {
        let rb = self.request(Method::DELETE, &format!("/v1/rooms/{room}"));
        self.send(rb, true).await?;
        Ok(())
    }

    /// `POST /v1/rooms/{room}/send`: sends one frame without a session. The server opens the
    /// named track on first use (with `content_type`, if any) and closes it after 60 s
    /// without sends. Returns how many listeners the frame was queued for.
    ///
    /// ```no_run
    /// # async fn demo(client: silicon_stream::StreamClient, room: uuid::Uuid) -> silicon_stream::Result<()> {
    /// use silicon_stream::Mode;
    /// let receipt = client.send_http(room, "chat", Mode::Reliable, "text/plain", "hello").await?;
    /// println!("delivered to {}", receipt.delivered_to);
    /// client.send_http(room, "telemetry", Mode::Lossy, None, vec![1, 2, 3]).await?;
    /// # Ok(()) }
    /// ```
    pub async fn send_http<'a>(
        &self,
        room: Uuid,
        track: &str,
        mode: Mode,
        content_type: impl Into<Option<&'a str>>,
        body: impl Into<Bytes>,
    ) -> Result<SendReceipt> {
        validate_track_name(track)?;
        let content_type = content_type.into();
        if let Some(ct) = content_type {
            validate_content_type(ct)?;
        }
        let mut url = url::Url::parse(&format!("{}/v1/rooms/{room}/send", self.inner.api_url))
            .map_err(|e| {
                Error::invalid("invalid_url", format!("cannot build the send URL: {e}"))
            })?;
        url.query_pairs_mut()
            .append_pair("track", track)
            .append_pair("mode", mode.as_str());
        let mut rb = self.inner.http.post(url).body(body.into());
        if let Some(ct) = content_type {
            rb = rb.header(CONTENT_TYPE, ct);
        }
        let resp = self.send(rb, true).await?;
        decode(resp, "POST /v1/rooms/{room}/send").await
    }

    /// Joins a room over QUIC and returns the live [`Session`] once the server has said
    /// `welcome`.
    ///
    /// Uses `GET /v1/meta` (cached after the first call) to find the QUIC endpoint, connects
    /// with ALPN `silicon-stream/1`, opens the control stream and sends `hello` with this
    /// client's access token. A refused `hello` is an [`Error::Kicked`]:
    /// `unauthorized` ([`Error::is_signed_out`]), `not_found` ([`Error::is_not_found`]; also
    /// for rooms you may not join) or `room_full`.
    pub async fn join(&self, room: Uuid, options: JoinOptions) -> Result<Session> {
        let token = self.inner.token.as_ref().ok_or_else(no_token)?;
        let meta = self.cached_meta().await?;
        let client_name = options
            .client_name
            .clone()
            .unwrap_or_else(|| self.inner.user_agent.clone());
        session::connect(session::ConnectParams {
            config: self.inner.quic.clone(),
            host: meta.quic.host.clone(),
            port: meta.quic.port,
            addr: self.inner.quic_addr,
            token: token.expose_secret().to_owned(),
            room,
            client_name,
            options,
            connect_timeout: self.inner.connect_timeout,
            reply_timeout: self.inner.reply_timeout,
        })
        .await
        .inspect_err(|_| {
            // The QUIC endpoint may have moved: the next join reads /v1/meta again.
            if let Ok(mut cached) = self.inner.meta.lock() {
                *cached = None;
            }
        })
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.inner
            .http
            .request(method, format!("{}{path}", self.inner.api_url))
    }

    /// Sends a request (with the token when `auth`), mapping transport failures and error
    /// statuses.
    async fn send(&self, rb: RequestBuilder, auth: bool) -> Result<Response> {
        let rb = if auth {
            let token = self.inner.token.as_ref().ok_or_else(no_token)?;
            rb.header(AUTHORIZATION, bearer(token)?)
        } else {
            rb
        };
        let resp = rb.send().await.map_err(|e| self.transport_error(e))?;
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let body = body(resp, "the request", MAX_REPLY_BYTES)
            .await
            .unwrap_or_default();
        Err(Error::from_http(status.as_u16(), &body))
    }

    async fn json<T: DeserializeOwned, B: Serialize + ?Sized>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
    ) -> Result<T> {
        let mut rb = self.request(method.clone(), path);
        if let Some(body) = body {
            let bytes = serde_json::to_vec(body).map_err(|e| {
                Error::invalid("invalid_request", format!("cannot encode the request: {e}"))
            })?;
            rb = rb.header(CONTENT_TYPE, "application/json").body(bytes);
        }
        let resp = self.send(rb, true).await?;
        decode(resp, &format!("{method} {path}")).await
    }

    fn transport_error(&self, e: reqwest::Error) -> Error {
        if e.is_timeout() {
            return Error::Timeout {
                what: "HTTP request",
                after: self.inner.timeout,
            };
        }
        Error::transport(&format!("cannot reach {}", self.inner.api_url), e)
    }
}

fn no_token() -> Error {
    Error::invalid(
        NO_TOKEN,
        "this call needs a Silicon Accounts access token; build the client with .access_token(…)",
    )
}

fn check_room_fields<'a>(
    name: Option<&str>,
    rules: impl IntoIterator<Item = Option<&'a RuleSpec>>,
) -> Result<()> {
    if let Some(name) = name {
        validate_room_name(name)?;
    }
    for rule in rules.into_iter().flatten() {
        rule.parse_accounts()?;
    }
    Ok(())
}

/// Reads a reply's body, at most `max` bytes of it.
async fn body(mut resp: Response, what: &str, max: usize) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| Error::transport(&format!("reading the reply to {what}"), e))?
    {
        if body.len() + chunk.len() > max {
            return Err(Error::protocol(format!(
                "the reply to {what} is larger than {max} bytes"
            )));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

async fn decode<T: DeserializeOwned>(resp: Response, what: &str) -> Result<T> {
    let body = body(resp, what, MAX_REPLY_BYTES).await?;
    serde_json::from_slice(&body).map_err(|e| {
        Error::protocol(format!(
            "the reply to {what} is not what this client expects: {e}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_urls_are_normalized_and_checked() {
        assert_eq!(
            normalize_api_url(" http://127.0.0.1:8780/ ").unwrap(),
            "http://127.0.0.1:8780"
        );
        assert_eq!(
            normalize_api_url("https://x.example/stream/").unwrap(),
            "https://x.example/stream"
        );
        assert!(normalize_api_url("http://[::1]:8780").is_ok());
        assert!(normalize_api_url("http://dev.localhost:8780").is_ok());
        for bad in [
            "",
            "localhost:8780",
            "ftp://x",
            "https://x?y=1",
            "http://",
            // Plain http would send the token unencrypted to another machine.
            "http://stream.example",
            "http://10.0.0.5:8780",
            "http://localhost.example",
            "https://user:pass@x.example",
        ] {
            assert_eq!(
                normalize_api_url(bad).unwrap_err().code(),
                "invalid_url",
                "{bad:?}"
            );
        }
    }

    /// The package compiles only ring and hands reqwest its own TLS config: building a
    /// client must work with no process-default provider, and must not install one. (Run
    /// with `cargo test -p silicon-stream`, where reqwest has no provider at all, a
    /// regression to reqwest's own TLS setup panics here.)
    #[test]
    fn builds_without_a_process_default_crypto_provider() {
        assert!(rustls::crypto::CryptoProvider::get_default().is_none());
        StreamClient::builder()
            .api_url("https://stream.example")
            .build()
            .unwrap();
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        StreamClient::builder()
            .ca_cert_pem(cert.cert.pem())
            .build()
            .unwrap();
        assert!(
            rustls::crypto::CryptoProvider::get_default().is_none(),
            "the package must not install a process-wide provider"
        );
    }

    #[test]
    fn builder_defaults_and_secret_token() {
        let client = StreamClient::builder().build().unwrap();
        assert_eq!(client.api_url(), STREAM_BACKEND_URL);
        assert!(!client.has_access_token());
        let client = StreamClient::builder()
            .api_url("http://127.0.0.1:8780/")
            .access_token("super-secret-token")
            .user_agent("test/1")
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        assert!(client.has_access_token());
        let debug = format!("{client:?}");
        assert!(!debug.contains("super-secret-token"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        let builder = StreamClient::builder().access_token("super-secret-token");
        assert!(!format!("{builder:?}").contains("super-secret-token"));
        let other = client.with_access_token("other-token").unwrap();
        assert!(!format!("{other:?}").contains("other-token"));
        assert_eq!(other.api_url(), "http://127.0.0.1:8780");
    }

    #[test]
    fn builder_rejects_bad_inputs() {
        let e = StreamClient::builder()
            .access_token("bad\ntoken")
            .build()
            .unwrap_err();
        assert_eq!(e.code(), "invalid_token");
        let e = StreamClient::builder()
            .ca_cert_pem("not a cert")
            .build()
            .unwrap_err();
        assert_eq!(e.code(), "invalid_cert");
        let e = StreamClient::builder()
            .ca_cert_path("/definitely/not/here.pem")
            .build()
            .unwrap_err();
        assert_eq!(e.code(), "invalid_cert");
        assert!(e.message().contains("/definitely/not/here.pem"));
    }

    #[test]
    fn builder_accepts_dev_certs() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let dir = std::env::temp_dir().join(format!("silicon-stream-test-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cert.pem");
        std::fs::write(&path, cert.cert.pem()).unwrap();
        StreamClient::builder().ca_cert_path(&path).build().unwrap();
        StreamClient::builder()
            .ca_cert_pem(cert.cert.pem())
            .build()
            .unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn replies_are_read_up_to_a_limit() {
        let reply = |text: &'static str| Response::from(axum::http::Response::new(text));
        assert_eq!(body(reply("12345"), "a test", 5).await.unwrap(), b"12345");
        let e = body(reply("123456"), "a test", 5).await.unwrap_err();
        assert_eq!(e.code(), "protocol_error");
        assert!(e.message().contains("larger than 5 bytes"), "{e}");
    }

    #[test]
    fn room_fields_are_checked_locally() {
        let bad_name = CreateRoom {
            name: Some("a\nb".into()),
            ..Default::default()
        };
        assert_eq!(
            check_room_fields(bad_name.name.as_deref(), [None])
                .unwrap_err()
                .code(),
            "invalid_room_name"
        );
        let bad_rule: RuleSpec = silicon_stream_proto::Rule::only(["@bob".to_string()]);
        assert_eq!(
            check_room_fields(None, [Some(&bad_rule)])
                .unwrap_err()
                .code(),
            "invalid_account"
        );
        let good: RuleSpec = silicon_stream_proto::Rule::only(["si:bob".to_string()]);
        check_room_fields(Some("demo"), [Some(&good), None]).unwrap();
    }
}
