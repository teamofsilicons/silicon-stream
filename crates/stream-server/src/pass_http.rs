//! HTTP requests for a room that another copy runs go to that copy, and its answer comes back
//! (`docs/DESIGN.md`, "Several copies"). The token is checked before anything is passed on, and
//! again by the other copy, which also decides about access to the room.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, BodyDataStream, Bytes};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use futures::StreamExt;
use silicon_stream_proto::{Room, codes};
use uuid::Uuid;

use crate::accounts::Identity;
use crate::cluster::{Cluster, Place, Route};
use crate::http::{Failure, JSON_BODY_LIMIT, body_timeout};
use crate::hub::Hub;
use crate::proof;

/// Pause before a room is looked for again.
const AGAIN: Duration = Duration::from_millis(200);
/// Longest a passed-on request may take: the other copy may have to ask our services.
const ANSWER: Duration = Duration::from_secs(45);
/// Largest answer that is passed back (a room with everybody in it).
const ANSWER_LIMIT: usize = 16 * 1024 * 1024;

/// On a request another copy passed on, with a valid proof: it is never passed on again.
#[derive(Clone, Copy)]
pub struct PassedOn;

/// Whether the request came from another copy. An error if it says so without a valid proof.
fn from_copy(cluster: &Cluster, parts: &Parts) -> Result<bool, Failure> {
    let Some(header) = parts.headers.get(proof::HEADER) else {
        return Ok(false);
    };
    let valid = header.to_str().is_ok_and(|header| {
        cluster.secret().accepts_header(
            header,
            cluster.id(),
            parts.method.as_str(),
            path_and_query(parts),
        )
    });
    if valid {
        return Ok(true);
    }
    tracing::warn!("a request with a wrong proof of coming from another copy was refused");
    Err(Failure::new(
        StatusCode::FORBIDDEN,
        codes::FORBIDDEN,
        "This request does not come from another copy of the server.",
    ))
}

fn path_and_query(parts: &Parts) -> &str {
    parts.uri.path_and_query().map_or("/", |p| p.as_str())
}

/// The room of a request that the room's home has to answer.
fn room_of(parts: &Parts) -> Option<Uuid> {
    let rest = parts.uri.path().strip_prefix("/v1/rooms/")?;
    let (room, action) = rest.split_once('/').unwrap_or((rest, ""));
    let ours = match action {
        "" => matches!(
            parts.method,
            Method::GET | Method::HEAD | Method::PATCH | Method::DELETE
        ),
        "send" | "invitations" => parts.method == Method::POST,
        _ => false,
    };
    ours.then(|| Uuid::try_parse(room).ok()).flatten()
}

/// Answers here, or has the copy answer that runs the room.
pub async fn route(State(hub): State<Arc<Hub>>, request: Request, next: Next) -> Response {
    let Some(cluster) = hub.cluster.clone() else {
        return next.run(request).await;
    };
    let (mut parts, body) = request.into_parts();
    match from_copy(&cluster, &parts) {
        Err(refused) => return refused.into_response(),
        Ok(true) => {
            parts.extensions.insert(PassedOn);
            return next.run(Request::from_parts(parts, body)).await;
        }
        Ok(false) => {}
    }
    let Some(room) = room_of(&parts) else {
        return next.run(Request::from_parts(parts, body)).await;
    };
    let me = match Identity::from_request_parts(&mut parts, &hub).await {
        Ok(me) => me,
        Err(refused) => return refused.into_response(),
    };
    parts.extensions.insert(me.clone());
    let body = Replay::new(body);
    let end = Instant::now() + cluster.patience();
    while Instant::now() < end && !hub.shutdown.is_cancelled() {
        match cluster.find(room).await {
            Err(e) => return Failure::from(e).into_response(),
            Ok(Place::Elsewhere(route)) => {
                match pass(&hub, &cluster, &route, &parts, &body, &me, room).await {
                    Passed::Answer(answer) => return answer,
                    Passed::Again => {}
                }
            }
            Ok(_) => {
                let request = Request::from_parts(parts.clone(), body.body());
                let answer = next.clone().run(request).await;
                if answer.status() != StatusCode::MISDIRECTED_REQUEST {
                    return answer;
                }
            }
        }
        // The room is moving, or its home just died and still has some seconds.
        tokio::time::sleep(AGAIN).await;
    }
    Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        codes::SERVER_BUSY,
        "The room is moving to another copy of the server.",
    )
    .hint("Try again in a moment.")
    .into_response()
}

enum Passed {
    Answer(Response),
    /// Nothing was done: look for the room again.
    Again,
}

async fn pass(
    hub: &Hub,
    cluster: &Cluster,
    route: &Route,
    parts: &Parts,
    body: &Replay,
    me: &Identity,
    room: Uuid,
) -> Passed {
    let limit = if parts.uri.path().ends_with("/send") {
        hub.config.max_frame_bytes as usize
    } else {
        JSON_BODY_LIMIT
    };
    // One byte more than allowed is enough for the room's home to say what is wrong.
    let body = match body.collect(limit + 1).await {
        Ok(body) => body,
        Err(e) => {
            let answer = match crate::http::joinable_elsewhere(hub, room, me).await {
                Err(refused) => refused,
                Ok(_) => match body_timeout(&e) {
                    Some(timeout) => Failure::body_timeout(timeout),
                    None => Failure::new(
                        StatusCode::BAD_REQUEST,
                        codes::INVALID_REQUEST,
                        "The request body could not be read.",
                    ),
                },
            };
            return Passed::Answer(answer.into_response());
        }
    };
    let mut request =
        send_to(cluster, route, parts.method.clone(), path_and_query(parts)).body(body);
    for name in [header::AUTHORIZATION, header::CONTENT_TYPE] {
        if let Some(value) = parts.headers.get(&name) {
            request = request.header(name, value);
        }
    }
    let answer = match request.send().await {
        Ok(answer) => answer,
        // Nobody is there: not even begun.
        Err(e) if e.is_connect() => return Passed::Again,
        Err(e) => {
            tracing::debug!(error = %e, "another copy did not answer a request passed on to it");
            return unsure(parts);
        }
    };
    if answer.status() == StatusCode::MISDIRECTED_REQUEST {
        return Passed::Again;
    }
    let (status, headers) = (answer.status(), kept(answer.headers()));
    match read(answer, ANSWER_LIMIT).await {
        Some(body) => Passed::Answer((status, headers, body).into_response()),
        None => unsure(parts),
    }
}

/// The other copy went away before its answer was complete.
fn unsure(parts: &Parts) -> Passed {
    if matches!(parts.method, Method::GET | Method::HEAD) {
        return Passed::Again;
    }
    let failure = Failure::new(
        StatusCode::SERVICE_UNAVAILABLE,
        codes::SERVER_SHUTDOWN,
        "The copy of the server that runs this room went away. The request may have been done or not.",
    )
    .hint("Look at the room before you try again.");
    Passed::Answer(failure.into_response())
}

/// A request to another copy, with this copy's proof.
fn send_to(
    cluster: &Cluster,
    route: &Route,
    method: Method,
    path: &str,
) -> reqwest::RequestBuilder {
    let peer = &route.peer;
    let proof = cluster
        .secret()
        .header(cluster.id(), peer.id, method.as_str(), path);
    cluster
        .http
        .request(method, format!("http://{}{path}", peer.http))
        .timeout(ANSWER)
        .header(proof::HEADER, proof)
}

/// The headers of an answer that go back to the client.
fn kept(headers: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    for name in [header::CONTENT_TYPE, header::ALLOW] {
        if let Some(value) = headers.get(&name) {
            out.insert(name, value.clone());
        }
    }
    out
}

async fn read(mut answer: reqwest::Response, limit: usize) -> Option<Bytes> {
    let mut body = Vec::new();
    while let Some(chunk) = answer.chunk().await.ok()? {
        if body.len() + chunk.len() > limit {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    Some(body.into())
}

/// A room with everybody in it, from the copy that runs it, as `me` may see it.
pub async fn room_at(cluster: &Cluster, route: &Route, me: &Identity, room: Uuid) -> Option<Room> {
    let path = format!("/v1/rooms/{room}");
    let answer = send_to(cluster, route, Method::GET, &path)
        .bearer_auth(me.token.expose())
        .send()
        .await
        .ok()?;
    if !answer.status().is_success() {
        return None;
    }
    serde_json::from_slice(&read(answer, ANSWER_LIMIT).await?).ok()
}

/// The headers of a WebSocket upgrade to another copy.
pub fn upgrade_proof(cluster: &Cluster, to: Uuid, path: &str) -> Option<(HeaderName, HeaderValue)> {
    let proof = cluster.secret().header(cluster.id(), to, "GET", path);
    let value = HeaderValue::from_str(&proof).ok()?;
    Some((HeaderName::from_static(proof::HEADER), value))
}

/// A request body that can be read again from the start: a room may move while a request for
/// it is being answered. It keeps what was read, and nobody reads more than their limit.
#[derive(Clone)]
struct Replay(Arc<tokio::sync::Mutex<Read>>);

struct Read {
    chunks: Vec<Bytes>,
    rest: Option<BodyDataStream>,
}

impl Replay {
    fn new(body: Body) -> Self {
        Self(Arc::new(tokio::sync::Mutex::new(Read {
            chunks: Vec::new(),
            rest: Some(body.into_data_stream()),
        })))
    }

    async fn chunk(&self, at: usize) -> Option<Result<Bytes, axum::Error>> {
        let mut read = self.0.lock().await;
        if let Some(chunk) = read.chunks.get(at) {
            return Some(Ok(chunk.clone()));
        }
        let next = read.rest.as_mut()?.next().await;
        match &next {
            Some(Ok(chunk)) => read.chunks.push(chunk.clone()),
            Some(Err(_)) | None => read.rest = None,
        }
        next
    }

    fn body(&self) -> Body {
        let start = (self.clone(), 0);
        Body::from_stream(futures::stream::unfold(start, |(this, at)| async move {
            let chunk = this.chunk(at).await?;
            Some((chunk, (this, at + 1)))
        }))
    }

    /// The whole body, or its first `limit` bytes.
    async fn collect(&self, limit: usize) -> Result<Bytes, axum::Error> {
        let mut all = Vec::new();
        let mut at = 0;
        while let Some(chunk) = self.chunk(at).await {
            let chunk = chunk?;
            let room = limit - all.len();
            all.extend_from_slice(&chunk[..chunk.len().min(room)]);
            if all.len() == limit {
                break;
            }
            at += 1;
        }
        Ok(all.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_body_can_be_read_again() {
        let chunks = ["ab", "cd", "ef"].map(|c| Ok::<_, std::io::Error>(Bytes::from(c)));
        let body = Replay::new(Body::from_stream(futures::stream::iter(chunks)));
        assert_eq!(body.collect(3).await.unwrap(), "abc");
        for _ in 0..2 {
            let all = axum::body::to_bytes(body.body(), 100).await.unwrap();
            assert_eq!(all, "abcdef");
        }
        assert_eq!(body.collect(100).await.unwrap(), "abcdef");
    }

    #[test]
    fn only_requests_about_one_room_are_passed_on() {
        let room = Uuid::now_v7();
        let of = |method: Method, path: String| {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .body(Body::empty())
                .unwrap();
            room_of(&request.into_parts().0)
        };
        assert_eq!(of(Method::GET, format!("/v1/rooms/{room}")), Some(room));
        let send = format!("/v1/rooms/{room}/send?track=a");
        assert_eq!(of(Method::POST, send.clone()), Some(room));
        for (method, path) in [
            (Method::GET, send),
            (Method::GET, "/v1/rooms".into()),
            (Method::GET, "/v1/rooms/nonsense".into()),
            (Method::GET, format!("/v1/rooms/{room}/ws")),
            (Method::GET, "/v1/meta".into()),
        ] {
            assert_eq!(of(method, path.clone()), None, "{path}");
        }
    }
}
