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
//! - On shutdown, accepting stops and open connections finish the request they are serving.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use hyper::server::conn::http1;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::service::TowerToHyperService;
use silicon_stream_proto::{ApiError, ApiErrorBody, codes};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio_util::task::TaskTracker;

use crate::hub::Hub;

/// Pause after a failed `accept` (e.g. out of file descriptors) before trying again.
const ACCEPT_BACKOFF: Duration = Duration::from_millis(50);

/// Serves `app` on `listener` until shutdown, then waits for open connections to finish.
pub async fn serve(hub: Arc<Hub>, listener: TcpListener, app: Router) {
    let max = hub.config.max_http_connections;
    let slots = Arc::new(Semaphore::new(max as usize));
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(hub.config.http_header_timeout);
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
        let service = TowerToHyperService::new(app.clone());
        let conn = builder
            .serve_connection(TokioIo::new(tcp), service)
            .with_upgrades();
        let stop = stop.clone();
        connections.spawn(async move {
            let mut conn = std::pin::pin!(conn);
            let served = tokio::select! {
                served = conn.as_mut() => served,
                () = stop.cancelled() => {
                    conn.as_mut().graceful_shutdown();
                    conn.await
                }
            };
            if let Err(e) = served {
                tracing::debug!(error = %e, "an HTTP connection ended with an error");
            }
            drop(slot);
        });
    }
    // New connections are refused from now on, and do not wait for an answer.
    drop(listener);
    connections.close();
    connections.wait().await;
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
