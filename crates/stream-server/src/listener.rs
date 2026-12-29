//! The HTTP listener: HTTP/1.1 connections (WebSocket upgrades included), served with hyper
//! directly because `axum::serve` sets no timeouts.
//!
//! - A connection has `http_header_timeout` to send each request head, and may sit idle
//!   between requests no longer than that, so a peer trickling (or never sending) a request
//!   cannot hold a connection before any token is checked. Request bodies have their own
//!   deadline (`http_body_timeout`, see `http`).
//! - At most `max_http_connections` plain HTTP connections are open at once (apart from the
//!   QUIC + WebSocket count, which an upgraded WebSocket joins); over it, a new connection
//!   gets 503 `server_busy` and is closed.
//! - An answer can come before the whole request was read (401, 413 and others). The rest is
//!   then read and thrown away before the connection is closed, up to a limit: closing with
//!   unread data resets the connection, and a client that is still writing loses its answer.
//! - On shutdown, accepting stops and open connections finish the request they are serving. So do
//!   those the system has connected already but nobody has accepted yet: closing the listener
//!   would reset them, and their requests would be lost.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::{Service, service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use silicon_stream_proto::{ApiError, ApiErrorBody, codes};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::hub::Hub;

/// Pause after a failed `accept` (e.g. out of file descriptors) before trying again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);
/// How much is read, and how long, from a client that has its answer and still sends.
const REST_BYTES: usize = 2 * 1024 * 1024;
const REST_TIME: Duration = Duration::from_secs(2);
/// How long a connection without any request yet may still send its first one when the server
/// stops. It follows right behind the connecting; hyper would close such a connection at once.
const FIRST_REQUEST: Duration = Duration::from_millis(250);

/// With every request: whether its connection was answered before the whole request was read.
#[derive(Clone, Default)]
pub(crate) struct Unread(Arc<AtomicBool>);

impl Unread {
    pub(crate) fn set(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn is_set(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Serves `app` on `listener` until shutdown, then waits for open connections to finish.
pub async fn serve(hub: Arc<Hub>, listener: TcpListener, app: Router) {
    let (max, head) = (
        hub.config.max_http_connections,
        hub.config.http_header_timeout,
    );
    serve_until(hub.shutdown.clone(), max, head, listener, app).await;
}

async fn serve_until(
    stop: CancellationToken,
    max: u32,
    header_timeout: Duration,
    listener: TcpListener,
    app: Router,
) {
    let slots = Arc::new(Semaphore::new(max as usize));
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(header_timeout);
    let connections = TaskTracker::new();
    let start = |tcp: TcpStream| {
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            tracing::debug!("HTTP connection limit reached: connection refused");
            busy(&tcp, max);
            return;
        };
        let _ = tcp.set_nodelay(true);
        let unread = Unread::default();
        let asked = CancellationToken::new();
        let service = {
            let app = TowerToHyperService::new(app.clone());
            let unread = unread.clone();
            let asked = asked.clone();
            service_fn(move |mut request: hyper::Request<Incoming>| {
                asked.cancel();
                request.extensions_mut().insert(unread.clone());
                app.call(request)
            })
        };
        let mut conn = builder
            .serve_connection(TokioIo::new(tcp), service)
            .with_upgrades();
        let stop = stop.clone();
        connections.spawn(async move {
            let stopping = async {
                stop.cancelled().await;
                let _ = tokio::time::timeout(FIRST_REQUEST, asked.cancelled()).await;
            };
            let served = tokio::select! {
                // First the connection: a request that is here already is read, and then answered.
                biased;
                served = &mut conn => served,
                () = stopping => {
                    Pin::new(&mut conn).graceful_shutdown();
                    (&mut conn).await
                }
            };
            if let Err(e) = served {
                tracing::debug!(error = %e, "an HTTP connection ended with an error");
            }
            // A WebSocket has taken the socket with it (`None`).
            if unread.is_set()
                && let Some(parts) = conn.into_parts()
            {
                read_rest(parts.io.into_inner()).await;
            }
            drop(slot);
        });
    };
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((tcp, _)) => start(tcp),
                Err(e) => {
                    tracing::debug!(error = %e, "accepting an HTTP connection failed");
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                }
            },
        }
    }
    for tcp in waiting(listener) {
        start(tcp);
    }
    // New connections are refused from now on, and do not wait for an answer.
    connections.close();
    connections.wait().await;
}

/// Closes the listener, and gives the connections that were waiting at that moment. It asks the
/// system itself: Tokio knows of a new connection only a moment later.
fn waiting(listener: TcpListener) -> Vec<TcpStream> {
    let mut found = Vec::new();
    match listener.into_std() {
        Ok(listener) => {
            while let Ok((tcp, _)) = listener.accept() {
                if tcp.set_nonblocking(true).is_ok()
                    && let Ok(tcp) = TcpStream::from_std(tcp)
                {
                    found.push(tcp);
                }
            }
        }
        Err(e) => tracing::debug!(error = %e, "the last HTTP connections could not be accepted"),
    }
    found
}

/// Reads what a client still sends after its answer, until it hangs up.
async fn read_rest(mut tcp: TcpStream) {
    let mut buffer = vec![0; 16 * 1024];
    let mut left = REST_BYTES;
    let reading = async {
        while left > 0 {
            match tcp.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(n) => left = left.saturating_sub(n),
            }
        }
    };
    let _ = tokio::time::timeout(REST_TIME, reading).await;
}

/// Tells a connection over the cap why it is closed (best effort: never waits).
fn busy(tcp: &TcpStream, max: u32) {
    let mut error = ApiError::new(
        codes::SERVER_BUSY,
        format!("The server has the maximum of {max} HTTP connections open."),
    );
    error.hint = Some("Try again in a moment.".to_owned());
    let body = serde_json::to_string(&ApiErrorBody::from(error)).unwrap_or_default();
    let response = format!(
        "HTTP/1.1 503 Service Unavailable\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = tcp.try_write(response.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    /// Whoever was connected when the server stopped still gets an answer, and is not reset.
    #[tokio::test]
    async fn connections_waiting_when_it_stops_are_answered() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut clients = Vec::new();
        for _ in 0..50 {
            let mut tcp = TcpStream::connect(address).await.unwrap();
            tcp.write_all(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n")
                .await
                .unwrap();
            clients.push(tcp);
        }
        let stop = CancellationToken::new();
        stop.cancel();
        let app = Router::new().route("/", axum::routing::get(|| async { "here" }));
        let limit = Duration::from_secs(5);
        tokio::time::timeout(limit * 2, serve_until(stop, 100, limit, listener, app))
            .await
            .expect("the server did not stop");
        for mut tcp in clients {
            let mut answer = String::new();
            tcp.read_to_string(&mut answer).await.expect("an answer");
            assert!(answer.ends_with("here"), "{answer}");
        }
        assert!(TcpStream::connect(address).await.is_err());
    }

    /// Nobody can keep the server from stopping by connecting and saying nothing.
    #[tokio::test]
    async fn a_silent_connection_holds_nothing_up() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _silent = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let stop = CancellationToken::new();
        stop.cancel();
        let serving = serve_until(stop, 100, Duration::from_secs(60), listener, Router::new());
        tokio::time::timeout(FIRST_REQUEST * 8, serving)
            .await
            .expect("a silent connection held the server up");
    }
}
