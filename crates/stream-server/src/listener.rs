//! The HTTP listener: HTTP/1.1 connections (WebSocket upgrades included), served with hyper
//! directly because `axum::serve` sets no timeouts.
//!
//! - A connection has `http_header_timeout` to send each request head, from its first byte, so a
//!   peer trickling (or never sending) a request cannot hold a connection before any token is
//!   checked. Request bodies have their own deadline (`http_body_timeout`, see `http`).
//! - Between two requests a connection may be quiet for `http_quiet_timeout`, longer than the load
//!   balancer keeps it (see `quiet`).
//! - At most `max_http_connections` plain HTTP connections are open at once (apart from the
//!   QUIC + WebSocket count, which an upgraded WebSocket joins); over it, a new connection
//!   gets 503 `server_busy` and is closed. While more than half of them are taken, a connection
//!   is closed after its answer (which says so), so quiet connections never fill the places.
//! - An answer can come before the whole request was read (401, 413 and others). The rest is
//!   then read and thrown away before the connection is closed, up to a limit: closing with
//!   unread data resets the connection, and a client that is still writing loses its answer.
//! - On shutdown, accepting stops and open connections finish the request they are serving.

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use hyper::StatusCode;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::{Service, service_fn};
use hyper_util::rt::TokioIo;
use hyper_util::service::TowerToHyperService;
use silicon_stream_proto::{ApiError, ApiErrorBody, codes};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::task::TaskTracker;

use crate::hub::Hub;
use crate::quiet::{self, Watched};

/// Pause after a failed `accept` (e.g. out of file descriptors) before trying again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);
/// How much is read, and how long, from a client that has its answer and still sends.
const REST_BYTES: usize = 2 * 1024 * 1024;
const REST_TIME: Duration = Duration::from_secs(2);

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
    let max = hub.config.max_http_connections;
    let slots = Arc::new(Semaphore::new(max as usize));
    let connections = TaskTracker::new();
    let stop = hub.shutdown.clone();
    loop {
        let tcp = tokio::select! {
            () = stop.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((tcp, _)) => tcp,
                Err(e) => {
                    tracing::debug!(error = %e, "accepting an HTTP connection failed");
                    tokio::time::sleep(ACCEPT_BACKOFF).await;
                    continue;
                }
            },
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            tracing::debug!("HTTP connection limit reached: connection refused");
            busy(&tcp, max);
            continue;
        };
        let _ = tcp.set_nodelay(true);
        let unread = Unread::default();
        let service = {
            let app = TowerToHyperService::new(app.clone());
            let unread = unread.clone();
            let slots = slots.clone();
            service_fn(move |mut request: hyper::Request<Incoming>| {
                request.extensions_mut().insert(unread.clone());
                let answer = app.call(request);
                let slots = slots.clone();
                async move {
                    let mut answer = answer.await?;
                    // The answer that begins a WebSocket needs its own `Connection: upgrade`.
                    if answer.status() != StatusCode::SWITCHING_PROTOCOLS
                        && slots.available_permits() * 2 < max as usize
                    {
                        answer
                            .headers_mut()
                            .insert(CONNECTION, HeaderValue::from_static("close"));
                    }
                    Ok::<_, Infallible>(answer)
                }
            })
        };
        let (tcp, timer) = quiet::watch(tcp, hub.config.http_header_timeout);
        let mut conn = http1::Builder::new()
            .timer(timer)
            .header_read_timeout(hub.config.http_quiet_timeout)
            .serve_connection(TokioIo::new(tcp), service)
            .with_upgrades();
        let stop = stop.clone();
        connections.spawn(async move {
            let served = tokio::select! {
                served = &mut conn => served,
                () = stop.cancelled() => {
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
                let tcp: Watched = parts.io.into_inner();
                read_rest(tcp.into_inner()).await;
            }
            drop(slot);
        });
    }
    // New connections are refused from now on, and do not wait for an answer.
    drop(listener);
    connections.close();
    connections.wait().await;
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
