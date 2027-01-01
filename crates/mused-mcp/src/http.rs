//! Axum Streamable HTTP & SSE MCP transport with non-loopback refusal and constant-time Bearer auth.
//!
//! Response encoding: handlers dispatch through the typed
//! [`JsonRpcResponse`] core and serialize it exactly once into [`Bytes`].
//! The JSON body and the SSE `message` frame share that one allocation
//! (cloning `Bytes` is a refcount bump), so a huge tool result is neither
//! deep-cloned into a `Value` tree (`to_value`) nor serialized twice.
//! The `content` text + `structuredContent` shape is unchanged.
//!
//! SSE session bounds (documented limits, enforced server-side):
//! - at most [`MAX_SSE_SESSIONS`] concurrent `/sse` sessions; further
//!   connects get `503` until a session disconnects;
//! - each session queues at most [`SSE_QUEUE_CAPACITY`] undelivered
//!   messages;
//! - delivering to a full queue waits at most [`SSE_SEND_TIMEOUT`], then
//!   the slow session is cancelled and removed instead of blocking the
//!   `/messages` caller or queueing unbounded huge results in memory.
//!   The caller still receives its response body either way.
//! - a session is removed from the map when its stream is dropped
//!   (client disconnect) via a drop guard, so the map cannot leak.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Query, Request, State};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use mused_core::MusedError;
use serde::Deserialize;
use serde_json::{json, Value};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

use crate::protocol::{handle_jsonrpc_value_response, JsonRpcResponse};
use crate::tools::McpToolRegistry;

/// Maximum concurrent legacy SSE (`/sse`) sessions. Connects beyond this
/// are refused with `503` so idle or abandoned sessions cannot grow the
/// session map (and their queued messages) without bound.
pub const MAX_SSE_SESSIONS: usize = 128;

/// Undelivered messages buffered per SSE session. Tool results can be
/// tens of megabytes, so the queue is deliberately shallow; a consumer
/// that falls further behind than this plus [`SSE_SEND_TIMEOUT`] is
/// disconnected and may reconnect.
pub const SSE_QUEUE_CAPACITY: usize = 4;

/// How long `/messages` waits for room in a full SSE queue before
/// cancelling the slow session. Bounds caller latency when an SSE
/// client stops reading.
pub const SSE_SEND_TIMEOUT: Duration = Duration::from_secs(1);

const SSE_KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// Return true only when `host` is `localhost` or a valid loopback IP address (`127.0.0.0/8`, `::1`).
pub fn is_loopback_host(host: &str) -> bool {
    let mut cleaned = host.trim();
    if cleaned.is_empty() {
        return false;
    }
    if cleaned.starts_with('[') && cleaned.ends_with(']') && cleaned.len() >= 2 {
        cleaned = cleaned[1..cleaned.len() - 1].trim();
    }
    if cleaned.eq_ignore_ascii_case("localhost") {
        return true;
    }
    cleaned
        .parse::<IpAddr>()
        .map(|ip| ip.is_loopback())
        .unwrap_or(false)
}

/// Refuse non-loopback HTTP/SSE bindings unless a non-empty Bearer token or explicit override is set.
pub fn validate_http_binding(
    host: &str,
    token: Option<&str>,
    allow_unauthenticated: bool,
) -> Result<(), MusedError> {
    if is_loopback_host(host) {
        return Ok(());
    }
    if token.map(str::trim).is_some_and(|t| !t.is_empty()) {
        return Ok(());
    }
    if allow_unauthenticated {
        return Ok(());
    }
    Err(MusedError::Config(format!(
        "Refusing to bind MCP HTTP/SSE server to non-loopback host {host:?} without authentication. Provide --token or set MUSED_MCP_TOKEN, bind to a loopback host (127.0.0.1, localhost, ::1), or pass --allow-unauthenticated to override."
    )))
}

/// One registered SSE session: the bounded queue feeding its stream and
/// a cancellation flag that ends the stream (discarding queued messages)
/// when the consumer is too slow.
#[derive(Clone)]
struct SseSession {
    tx: mpsc::Sender<Bytes>,
    cancel: watch::Sender<bool>,
}

type SseSessions = Arc<Mutex<HashMap<String, SseSession>>>;

#[derive(Clone)]
struct HttpState {
    registry: Arc<McpToolRegistry>,
    sse_sessions: SseSessions,
}

fn lock_sessions(sessions: &SseSessions) -> MutexGuard<'_, HashMap<String, SseSession>> {
    // The map is only touched for short, non-awaiting critical sections;
    // recover from poisoning instead of failing every later request.
    sessions.lock().unwrap_or_else(|e| e.into_inner())
}

/// Removes its session from the map when the SSE stream is dropped
/// (client disconnect, server shutdown, or cancellation), so sessions
/// cannot leak in the map after their connection is gone.
struct SessionGuard {
    sessions: SseSessions,
    session_id: String,
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        lock_sessions(&self.sessions).remove(&self.session_id);
    }
}

#[derive(Debug, Deserialize)]
struct MessageQuery {
    session_id: Option<String>,
}

fn is_bearer_authorized(req: &Request, expected_token: &str) -> bool {
    let mut auth_headers = req.headers().get_all(AUTHORIZATION).iter();
    let Some(first) = auth_headers.next() else {
        return false;
    };
    if auth_headers.next().is_some() {
        return false;
    }
    let Ok(val) = first.to_str() else {
        return false;
    };
    let trimmed = val.trim();
    let Some((scheme, provided)) = trimmed.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    let provided_bytes = provided.as_bytes();
    let expected_bytes = expected_token.as_bytes();
    if provided_bytes.len() != expected_bytes.len() {
        return false;
    }
    bool::from(provided_bytes.ct_eq(expected_bytes))
}

async fn bearer_auth_middleware(
    State(expected_token): State<Arc<String>>,
    req: Request,
    next: Next,
) -> Response {
    if is_bearer_authorized(&req, expected_token.as_str()) {
        return next.run(req).await;
    }
    let body = serde_json::to_string(&json!({
        "ok": false,
        "code": "unauthorized",
        "error": "Missing or invalid Bearer token."
    }))
    .unwrap_or_else(|_| r#"{"ok":false,"code":"unauthorized"}"#.to_string());

    let mut resp = (StatusCode::UNAUTHORIZED, body).into_response();
    resp.headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    resp.headers_mut().insert(
        WWW_AUTHENTICATE,
        HeaderValue::from_static(r#"Bearer realm="mused-mcp""#),
    );
    resp
}

/// Serialize a typed response exactly once. The returned [`Bytes`] is
/// shared (refcounted) between the JSON body and any SSE frame.
fn encode_response(resp: &JsonRpcResponse) -> Bytes {
    match serde_json::to_vec(resp) {
        Ok(vec) => Bytes::from(vec),
        Err(_) => Bytes::from_static(
            b"{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32603,\"message\":\"Failed to serialize MCP response\"}}",
        ),
    }
}

fn json_bytes_response(status: StatusCode, bytes: Bytes) -> Response {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn handle_streamable_post(
    State(state): State<HttpState>,
    Json(payload): Json<Value>,
) -> Response {
    match handle_jsonrpc_value_response(&state.registry, payload).await {
        Some(resp) => json_bytes_response(StatusCode::OK, encode_response(&resp)),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

/// State for one SSE byte stream. Frames are emitted as shared [`Bytes`]
/// chunks (`event:`/`data:` header, the already-encoded payload, blank
/// line) so delivering a huge result over SSE copies no payload bytes.
/// Encoded JSON contains no raw newlines, so one `data:` line per
/// message is byte-identical to the previous axum `Event` framing.
struct SseStreamState {
    rx: mpsc::Receiver<Bytes>,
    pending: VecDeque<Bytes>,
    keep_alive: tokio::time::Interval,
    cancel_rx: Option<watch::Receiver<bool>>,
    // Keeps the channel open for the streamable-HTTP GET stream, which
    // has no registered session feeding it.
    _keep_tx: Option<mpsc::Sender<Bytes>>,
    _guard: Option<SessionGuard>,
}

fn sse_response(state: SseStreamState) -> Response {
    let stream = futures_util::stream::unfold(state, |mut st| async move {
        loop {
            if let Some(chunk) = st.pending.pop_front() {
                return Some((Ok::<Bytes, Infallible>(chunk), st));
            }
            if st.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                // Cancelled slow consumer: end the stream and drop the
                // queue instead of retaining huge undelivered results.
                return None;
            }
            enum Wake {
                Message(Option<Bytes>),
                KeepAlive,
                Cancelled,
            }
            let wake = {
                let rx = &mut st.rx;
                let keep_alive = &mut st.keep_alive;
                let cancel_rx = &mut st.cancel_rx;
                tokio::select! {
                    msg = rx.recv() => Wake::Message(msg),
                    _ = keep_alive.tick() => Wake::KeepAlive,
                    changed = async {
                        match cancel_rx.as_mut() {
                            Some(rx) => rx.changed().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        let _ = changed;
                        Wake::Cancelled
                    }
                }
            };
            match wake {
                Wake::Message(Some(bytes)) => {
                    st.pending
                        .push_back(Bytes::from_static(b"event: message\ndata: "));
                    st.pending.push_back(bytes);
                    st.pending.push_back(Bytes::from_static(b"\n\n"));
                }
                Wake::Message(None) => return None,
                Wake::KeepAlive => {
                    st.pending.push_back(Bytes::from_static(b":\n\n"));
                }
                Wake::Cancelled => {
                    if st.cancel_rx.as_ref().is_some_and(|rx| *rx.borrow()) {
                        return None;
                    }
                    // Cancel sender dropped without cancelling; stop
                    // selecting on it so it cannot spin the stream.
                    st.cancel_rx = None;
                }
            }
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, "text/event-stream")
        .header(CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn new_keep_alive() -> tokio::time::Interval {
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + SSE_KEEP_ALIVE_INTERVAL,
        SSE_KEEP_ALIVE_INTERVAL,
    );
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

async fn handle_streamable_get() -> Response {
    // No server-initiated notifications exist yet; hold the stream open
    // with keep-alives until the client disconnects.
    let (tx, rx) = mpsc::channel::<Bytes>(1);
    sse_response(SseStreamState {
        rx,
        pending: VecDeque::new(),
        keep_alive: new_keep_alive(),
        cancel_rx: None,
        _keep_tx: Some(tx),
        _guard: None,
    })
}

async fn handle_streamable_delete() -> StatusCode {
    StatusCode::NO_CONTENT
}

/// Register a new SSE session, enforcing [`MAX_SSE_SESSIONS`].
/// Returns the session id, queue receiver, cancel receiver, and the
/// drop guard that unregisters the session with its stream.
fn register_session(
    sessions: &SseSessions,
) -> Option<(
    String,
    mpsc::Receiver<Bytes>,
    watch::Receiver<bool>,
    SessionGuard,
)> {
    let session_id = Uuid::new_v4().to_string();
    let (tx, rx) = mpsc::channel::<Bytes>(SSE_QUEUE_CAPACITY);
    let (cancel_tx, cancel_rx) = watch::channel(false);
    {
        let mut map = lock_sessions(sessions);
        map.retain(|_, session| !session.tx.is_closed());
        if map.len() >= MAX_SSE_SESSIONS {
            return None;
        }
        map.insert(
            session_id.clone(),
            SseSession {
                tx,
                cancel: cancel_tx,
            },
        );
    }
    let guard = SessionGuard {
        sessions: Arc::clone(sessions),
        session_id: session_id.clone(),
    };
    Some((session_id, rx, cancel_rx, guard))
}

fn remove_and_cancel(sessions: &SseSessions, session_id: &str, session: &SseSession) {
    lock_sessions(sessions).remove(session_id);
    let _ = session.cancel.send(true);
}

/// Deliver one already-encoded response to an SSE session without ever
/// blocking the caller on a slow consumer: try immediately, wait at
/// most `timeout` for queue room, then cancel and drop the session.
async fn deliver_to_session(
    sessions: &SseSessions,
    session_id: &str,
    session: &SseSession,
    bytes: Bytes,
    timeout: Duration,
) {
    match session.tx.try_send(bytes) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Full(bytes)) => {
            match tokio::time::timeout(timeout, session.tx.send(bytes)).await {
                Ok(Ok(())) => {}
                // Queue stayed full (slow consumer) or the stream is
                // gone: unregister and cancel so queued huge results
                // are discarded instead of retained.
                Ok(Err(_)) | Err(_) => remove_and_cancel(sessions, session_id, session),
            }
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            remove_and_cancel(sessions, session_id, session);
        }
    }
}

async fn handle_sse_connect(State(state): State<HttpState>) -> Response {
    let Some((session_id, rx, cancel_rx, guard)) = register_session(&state.sse_sessions) else {
        let body = serde_json::to_vec(&json!({
            "ok": false,
            "code": "too_many_sse_sessions",
            "error": format!("Too many concurrent SSE sessions (max {MAX_SSE_SESSIONS}); disconnect one and retry.")
        }))
        .unwrap_or_default();
        return json_bytes_response(StatusCode::SERVICE_UNAVAILABLE, Bytes::from(body));
    };

    let mut pending = VecDeque::new();
    pending.push_back(Bytes::from(format!(
        "event: endpoint\ndata: /messages?session_id={session_id}\n\n"
    )));
    sse_response(SseStreamState {
        rx,
        pending,
        keep_alive: new_keep_alive(),
        cancel_rx: Some(cancel_rx),
        _keep_tx: None,
        _guard: Some(guard),
    })
}

async fn handle_sse_messages(
    State(state): State<HttpState>,
    Query(query): Query<MessageQuery>,
    Json(payload): Json<Value>,
) -> Response {
    let response = handle_jsonrpc_value_response(&state.registry, payload).await;
    if let Some(resp) = response {
        // Serialize once; the SSE frame and this response body share
        // the same allocation.
        let bytes = encode_response(&resp);
        if let Some(sid) = query.session_id {
            let session = lock_sessions(&state.sse_sessions).get(&sid).cloned();
            if let Some(session) = session {
                deliver_to_session(
                    &state.sse_sessions,
                    &sid,
                    &session,
                    bytes.clone(),
                    SSE_SEND_TIMEOUT,
                )
                .await;
            }
            return json_bytes_response(StatusCode::ACCEPTED, bytes);
        }
        return json_bytes_response(StatusCode::OK, bytes);
    }
    StatusCode::ACCEPTED.into_response()
}

/// Build the Axum router serving both Streamable HTTP (`/mcp`) and SSE (`/sse`, `/messages`),
/// protected by constant-time Bearer token middleware when `token` is configured.
pub fn build_http_router(registry: Arc<McpToolRegistry>, token: Option<String>) -> Router {
    let state = HttpState {
        registry,
        sse_sessions: Arc::new(Mutex::new(HashMap::new())),
    };

    let router = Router::new()
        .route(
            "/mcp",
            post(handle_streamable_post)
                .get(handle_streamable_get)
                .delete(handle_streamable_delete),
        )
        .route("/sse", get(handle_sse_connect))
        .route("/messages", post(handle_sse_messages))
        .with_state(state);

    let cleaned_token = token
        .map(|t| t.trim().to_string())
        .filter(|t| !t.is_empty());

    if let Some(tok) = cleaned_token {
        router.layer(middleware::from_fn_with_state(
            Arc::new(tok),
            bearer_auth_middleware,
        ))
    } else {
        router
    }
}

/// Validate host/auth binding, bind `TcpListener`, and serve the MCP HTTP/SSE router.
pub async fn serve_http(
    registry: Arc<McpToolRegistry>,
    host: &str,
    port: u16,
    token: Option<String>,
    allow_unauthenticated: bool,
) -> Result<(), MusedError> {
    validate_http_binding(host, token.as_deref(), allow_unauthenticated)?;

    let router = build_http_router(registry, token);
    let addr = resolve_bind_addr(host, port)?;
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "mused MCP HTTP/SSE server listening");
    axum::serve(listener, router)
        .await
        .map_err(|e| MusedError::Config(format!("MCP HTTP server error: {e}")))
}

fn resolve_bind_addr(host: &str, port: u16) -> Result<SocketAddr, MusedError> {
    let trimmed = host.trim();
    if trimmed.eq_ignore_ascii_case("localhost") {
        return Ok(SocketAddr::from(([127, 0, 0, 1], port)));
    }
    let bare = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    let ip: IpAddr = bare
        .parse()
        .map_err(|e| MusedError::Config(format!("Invalid bind host {host:?}: {e}")))?;
    Ok(SocketAddr::new(ip, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_sessions() -> SseSessions {
        Arc::new(Mutex::new(HashMap::new()))
    }

    #[test]
    fn disconnect_drop_guard_removes_session_from_map() {
        let sessions = empty_sessions();
        let (_id, _rx, _cancel_rx, guard) = register_session(&sessions).unwrap();
        assert_eq!(lock_sessions(&sessions).len(), 1);
        drop(guard);
        assert_eq!(
            lock_sessions(&sessions).len(),
            0,
            "session map must not leak"
        );
    }

    #[test]
    fn session_cap_refuses_beyond_max_and_recovers_after_disconnect() {
        let sessions = empty_sessions();
        let mut guards = Vec::new();
        let mut receivers = Vec::new();
        for _ in 0..MAX_SSE_SESSIONS {
            let (_id, rx, _cancel_rx, guard) = register_session(&sessions).unwrap();
            receivers.push(rx);
            guards.push(guard);
        }
        assert!(register_session(&sessions).is_none(), "cap must refuse");
        drop(guards.pop());
        let (_id, _rx, _cancel_rx, _guard) =
            register_session(&sessions).expect("slot freed by disconnect");
    }

    #[tokio::test]
    async fn slow_sse_consumer_times_out_cancels_and_unregisters() {
        let sessions = empty_sessions();
        let (id, _rx, cancel_rx, _guard) = register_session(&sessions).unwrap();
        let session = lock_sessions(&sessions).get(&id).cloned().unwrap();
        // Fill the bounded queue; nobody drains it (slow consumer).
        for _ in 0..SSE_QUEUE_CAPACITY {
            session.tx.try_send(Bytes::from_static(b"x")).unwrap();
        }
        let started = std::time::Instant::now();
        deliver_to_session(
            &sessions,
            &id,
            &session,
            Bytes::from_static(b"huge"),
            Duration::from_millis(50),
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "delivery must not block on a slow SSE consumer"
        );
        assert_eq!(lock_sessions(&sessions).len(), 0, "slow session removed");
        assert!(*cancel_rx.borrow(), "slow session stream cancelled");
    }

    #[tokio::test]
    async fn deliver_to_draining_consumer_succeeds_within_timeout() {
        let sessions = empty_sessions();
        let (id, mut rx, _cancel_rx, _guard) = register_session(&sessions).unwrap();
        let session = lock_sessions(&sessions).get(&id).cloned().unwrap();
        for _ in 0..SSE_QUEUE_CAPACITY {
            session.tx.try_send(Bytes::from_static(b"x")).unwrap();
        }
        let deliver = tokio::spawn({
            let sessions = Arc::clone(&sessions);
            let id = id.clone();
            let session = session.clone();
            async move {
                deliver_to_session(
                    &sessions,
                    &id,
                    &session,
                    Bytes::from_static(b"next"),
                    Duration::from_secs(5),
                )
                .await
            }
        });
        // Drain one slot; the waiting delivery must land, not cancel.
        assert_eq!(rx.recv().await.unwrap(), Bytes::from_static(b"x"));
        deliver.await.unwrap();
        assert_eq!(
            lock_sessions(&sessions).len(),
            1,
            "session stays registered"
        );
        let mut drained = Vec::new();
        while let Ok(bytes) = rx.try_recv() {
            drained.push(bytes);
        }
        assert_eq!(drained.last().unwrap(), &Bytes::from_static(b"next"));
    }
}
