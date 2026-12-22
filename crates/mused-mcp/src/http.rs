//! Axum Streamable HTTP & SSE MCP transport with non-loopback refusal and constant-time Bearer auth.

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, Request, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, WWW_AUTHENTICATE};
use axum::http::{HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use mused_core::MusedError;
use serde::Deserialize;
use serde_json::{json, Value};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Mutex};
use tokio_stream::wrappers::ReceiverStream;
use uuid::Uuid;

use crate::protocol::handle_jsonrpc_value;
use crate::tools::McpToolRegistry;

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

#[derive(Clone)]
struct HttpState {
    registry: Arc<McpToolRegistry>,
    sse_sessions: Arc<Mutex<HashMap<String, mpsc::Sender<String>>>>,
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

async fn handle_streamable_post(
    State(state): State<HttpState>,
    Json(payload): Json<Value>,
) -> Response {
    match handle_jsonrpc_value(&state.registry, payload).await {
        Some(resp) => (StatusCode::OK, Json(resp)).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

async fn handle_streamable_get() -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>>
{
    let (_tx, rx) = mpsc::channel::<String>(1);
    let stream = ReceiverStream::new(rx).map(|data| Ok(Event::default().data(data)));
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

async fn handle_streamable_delete() -> StatusCode {
    StatusCode::NO_CONTENT
}

async fn handle_sse_connect(
    State(state): State<HttpState>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let session_id = Uuid::new_v4().to_string();
    let (tx, rx) = mpsc::channel::<String>(64);
    {
        let mut sessions = state.sse_sessions.lock().await;
        sessions.insert(session_id.clone(), tx);
    }

    let endpoint_event = Event::default()
        .event("endpoint")
        .data(format!("/messages?session_id={session_id}"));

    let initial =
        futures_util::stream::once(async move { Ok::<Event, Infallible>(endpoint_event) });
    let updates = ReceiverStream::new(rx)
        .map(|msg| Ok::<Event, Infallible>(Event::default().event("message").data(msg)));

    Sse::new(initial.chain(updates)).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

async fn handle_sse_messages(
    State(state): State<HttpState>,
    Query(query): Query<MessageQuery>,
    Json(payload): Json<Value>,
) -> Response {
    let response = handle_jsonrpc_value(&state.registry, payload).await;
    if let Some(resp) = response {
        if let Some(sid) = query.session_id {
            let sender = { state.sse_sessions.lock().await.get(&sid).cloned() };
            if let Some(tx) = sender {
                if let Ok(encoded) = serde_json::to_string(&resp) {
                    let _ = tx.send(encoded).await;
                }
            }
            return (StatusCode::ACCEPTED, Json(resp)).into_response();
        }
        return (StatusCode::OK, Json(resp)).into_response();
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
