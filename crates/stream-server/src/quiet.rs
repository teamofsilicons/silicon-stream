//! Two time limits for an HTTP connection that waits for a request head, where hyper has one.
//!
//! - **Between two calls** a connection may be quiet for a long time (`http_quiet_timeout`): longer
//!   than the load balancer keeps it. If the server closed it first, a call could already be on its
//!   way over it, and the load balancer would answer that call with 502.
//! - **From the first byte of a call** its head has only `http_header_timeout`, so that a peer that
//!   trickles a head, or never finishes one, cannot hold the connection. A new connection has only
//!   that time too, from the start: whoever connects has something to ask.
//!
//! hyper asks its [`Timer`] for a new time each time it begins to wait for a head, and looks at that
//! time only until the head is complete. So nothing else is ever measured: not a request body, not
//! an answer, and not what a WebSocket sends after it has taken the connection over.
//!
//! If a client sends the start of its next call before it has the answer to this one, hyper may have
//! read that start already. Such a connection counts as quiet until the next byte comes.

use std::future::Future;
use std::io::{IoSlice, Result};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use hyper::rt::{Sleep, Timer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// The connection and its timer, for one `serve_connection`. hyper's `header_read_timeout` has to
/// be the time for a quiet connection.
pub(crate) fn watch(tcp: TcpStream, header_timeout: Duration) -> (Watched, HeadTimer) {
    let quiet = Arc::new(AtomicBool::new(false));
    let timer = HeadTimer {
        quiet: quiet.clone(),
        header_timeout,
        used: AtomicBool::new(false),
    };
    (Watched { tcp, quiet }, timer)
}

/// A TCP connection that notices when something arrives.
pub(crate) struct Watched {
    tcp: TcpStream,
    /// Whether nothing has arrived since hyper began to wait for the next call.
    quiet: Arc<AtomicBool>,
}

impl Watched {
    pub(crate) fn into_inner(self) -> TcpStream {
        self.tcp
    }
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.tcp).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.quiet.store(false, Ordering::Release);
        }
        read
    }
}

impl AsyncWrite for Watched {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<Result<usize>> {
        Pin::new(&mut self.tcp).poll_write(cx, data)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[IoSlice<'_>],
    ) -> Poll<Result<usize>> {
        Pin::new(&mut self.tcp).poll_write_vectored(cx, data)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.tcp).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.tcp).poll_shutdown(cx)
    }
}

/// hyper's timer for the request heads of one connection.
pub(crate) struct HeadTimer {
    quiet: Arc<AtomicBool>,
    header_timeout: Duration,
    /// Whether hyper has asked before: then a call came and was answered.
    used: AtomicBool,
}

impl Timer for HeadTimer {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Sleep>> {
        self.sleep_until(Instant::now() + duration)
    }

    /// hyper begins to wait for a head, and would wait for it until `deadline`.
    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Sleep>> {
        let between_calls = self.used.swap(true, Ordering::AcqRel);
        self.quiet.store(between_calls, Ordering::Release);
        let deadline = if between_calls {
            deadline
        } else {
            Instant::now() + self.header_timeout
        };
        Box::pin(HeadSleep {
            sleep: Box::pin(tokio::time::sleep_until(deadline.into())),
            waits_for_first_byte: between_calls,
            quiet: self.quiet.clone(),
            header_timeout: self.header_timeout,
        })
    }
}

/// Ends when the connection has waited long enough for a head. hyper looks at it after every read
/// that did not complete the head.
struct HeadSleep {
    sleep: Pin<Box<tokio::time::Sleep>>,
    waits_for_first_byte: bool,
    quiet: Arc<AtomicBool>,
    header_timeout: Duration,
}

impl Sleep for HeadSleep {}

impl Future for HeadSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.waits_for_first_byte && !self.quiet.load(Ordering::Acquire) {
            self.waits_for_first_byte = false;
            let deadline = tokio::time::Instant::now() + self.header_timeout;
            self.sleep.as_mut().reset(deadline);
        }
        self.sleep.as_mut().poll(cx)
    }
}
