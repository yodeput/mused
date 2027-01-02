//! Loopback Live VM Browser Viewer server (HTTP + WebSocket -> Noise-XX RFB/websockify).
//!
//! Binds exclusively to `127.0.0.1:0` with a per-process 256-bit CSPRNG token and strict
//! loopback `Host`/`Origin` validation so users can watch Muse's cloud VM browser live,
//! click **Take Control** (`browser_task.takeover` + heartbeat), interact directly via noVNC,
//! and click **Give Back Control** (`browser_task.release`) right inside an ACP browser panel
//! or local browser tab.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::ws::{CloseFrame, Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Query as AxumQuery, State};
use axum::http::header::{self, HeaderMap, HeaderValue};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, patch, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use mused_core::{DuplexReader, DuplexStream, DuplexWriter, MuseClient, MusedError};

const VIEWER_HTML_TEMPLATE: &str = include_str!("../assets/live_browser.html");
const NOVNC_RFB_JS: &str = include_str!("../assets/novnc-rfb.min.js");

/// Split read half of a raw binary VM browser stream.
#[async_trait]
pub trait LiveStreamRead: Send {
    async fn recv_chunk(&mut self) -> Result<Option<Vec<u8>>, MusedError>;
}

/// Split write half of a raw binary VM browser stream.
pub trait LiveStreamWrite: Send + Sync {
    fn send_chunk(&self, data: Vec<u8>) -> Result<(), MusedError>;
    fn close_stream(&self);
}

#[async_trait]
impl LiveStreamRead for DuplexReader {
    async fn recv_chunk(&mut self) -> Result<Option<Vec<u8>>, MusedError> {
        self.recv().await
    }
}

impl LiveStreamWrite for DuplexWriter {
    fn send_chunk(&self, data: Vec<u8>) -> Result<(), MusedError> {
        self.send(data)
    }

    fn close_stream(&self) {
        self.close();
    }
}

/// Split live binary RFB stream returned by [`LiveBrowserBackend::browser_stream_attach`].
pub struct AttachedBrowserStream {
    pub reader: Box<dyn LiveStreamRead>,
    pub writer: Box<dyn LiveStreamWrite>,
}

impl AttachedBrowserStream {
    pub fn from_duplex(stream: DuplexStream) -> Self {
        let (r, w) = stream.split();
        Self {
            reader: Box::new(r),
            writer: Box::new(w),
        }
    }
}

/// Backend operations needed by [`LiveBrowserServer`].
#[async_trait]
pub trait LiveBrowserBackend: Send + Sync {
    async fn browser_task_get(&self, task_id: &str) -> Result<Value, MusedError>;
    async fn browser_task_present(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError>;
    async fn browser_task_takeover(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError>;
    async fn browser_task_heartbeat(&self, task_id: &str) -> Result<Value, MusedError>;
    async fn browser_task_release(
        &self,
        task_id: &str,
        takeover_id: Option<&str>,
    ) -> Result<Value, MusedError>;
    async fn browser_task_stop(&self, task_id: &str) -> Result<Value, MusedError>;
    async fn browser_task_close(&self, task_id: &str) -> Result<Value, MusedError>;
    async fn browser_task_viewer(&self, task_id: &str, viewer: &Value)
        -> Result<Value, MusedError>;
    async fn browser_stream_attach(
        &self,
        task_id: &str,
    ) -> Result<AttachedBrowserStream, MusedError>;

    async fn fetch_remote_bytes(&self, _remote_path: &str) -> Result<Vec<u8>, MusedError> {
        Err(MusedError::Validation(
            "remote screenshot fetch unavailable".into(),
        ))
    }
}

/// Production [`LiveBrowserBackend`] backed by [`MuseClient`].
pub struct MuseClientLiveBrowserBackend {
    client: Arc<MuseClient>,
}

impl MuseClientLiveBrowserBackend {
    pub fn new(client: Arc<MuseClient>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl LiveBrowserBackend for MuseClientLiveBrowserBackend {
    async fn browser_task_get(&self, task_id: &str) -> Result<Value, MusedError> {
        self.client.browser_task_get(task_id).await
    }

    async fn browser_task_present(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        self.client.browser_task_present(task_id, viewer).await
    }

    async fn browser_task_takeover(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        self.client.browser_task_takeover(task_id, viewer).await
    }

    async fn browser_task_heartbeat(&self, task_id: &str) -> Result<Value, MusedError> {
        self.client.browser_task_heartbeat(task_id).await
    }

    async fn browser_task_release(
        &self,
        task_id: &str,
        takeover_id: Option<&str>,
    ) -> Result<Value, MusedError> {
        self.client.browser_task_release(task_id, takeover_id).await
    }

    async fn browser_task_stop(&self, task_id: &str) -> Result<Value, MusedError> {
        self.client.browser_task_stop(task_id).await
    }

    async fn browser_task_close(&self, task_id: &str) -> Result<Value, MusedError> {
        self.client.browser_task_close(task_id).await
    }

    async fn browser_task_viewer(
        &self,
        task_id: &str,
        viewer: &Value,
    ) -> Result<Value, MusedError> {
        self.client.browser_task_viewer(task_id, viewer).await
    }

    async fn browser_stream_attach(
        &self,
        task_id: &str,
    ) -> Result<AttachedBrowserStream, MusedError> {
        let duplex = self.client.browser_stream_attach(task_id).await?;
        Ok(AttachedBrowserStream::from_duplex(duplex))
    }

    async fn fetch_remote_bytes(&self, remote_path: &str) -> Result<Vec<u8>, MusedError> {
        let gw = self.client.media_gateway(None, None).await?;
        gw.download_raw_bytes(
            remote_path,
            Some(mused_core::DEFAULT_MAX_AUTO_BYTES),
            std::time::Duration::from_secs(20),
        )
        .await
    }
}

/// Metadata for a VM browser task tracked by [`LiveBrowserServer`] for multi-browser
/// tab switching and automatic active-task following, strictly scoped by `session_id`
/// when associated with an ACP session.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackedBrowserTask {
    pub task_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub domain: Option<String>,
    pub url: Option<String>,
    pub title: Option<String>,
    pub activity: Option<String>,
    pub status: String,
    pub active: bool,
    pub updated_at_ms: u64,
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// One viewer screenshot payload shared by cache hits and flight followers.
#[derive(Clone)]
struct ShotPayload {
    bytes: Bytes,
    etag: String,
    ext: Option<String>,
}

struct ShotCacheEntry {
    key: String,
    payload: ShotPayload,
}

/// In-flight screenshot load; slot semantics mirror the desktop window
/// flight: `None` pending, `Some(None)` leader failed/cancelled
/// (followers retry), `Some(Some(payload))` shared result.
struct ShotFlight {
    slot: StdMutex<Option<Option<ShotPayload>>>,
    done: tokio::sync::Notify,
}

impl ShotFlight {
    fn complete(&self, result: Option<ShotPayload>) {
        if let Ok(mut slot) = self.slot.lock() {
            if slot.is_none() {
                *slot = Some(result);
            }
        }
        self.done.notify_waiters();
    }
}

struct ShotFlightGuard {
    flight: Arc<ShotFlight>,
    armed: bool,
}

impl Drop for ShotFlightGuard {
    fn drop(&mut self) {
        if self.armed {
            self.flight.complete(None);
        }
    }
}

/// Bounded viewer-screenshot cache + singleflight map. Entries are
/// MRU-first; retention is restricted to sources that cannot go stale
/// silently (local file keyed by path+mtime+len, or a remote path that
/// is normalized, image-typed, and carries a unique timestamp/hash/UUID
/// token). Generic remote paths are singleflighted but never retained.
#[derive(Default)]
struct ScreenshotCache {
    entries: Vec<ShotCacheEntry>,
    flights: HashMap<String, Arc<ShotFlight>>,
}

const SHOT_CACHE_MAX_ENTRIES: usize = 32;
const SHOT_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;

impl ScreenshotCache {
    fn get(&mut self, key: &str) -> Option<ShotPayload> {
        let pos = self.entries.iter().position(|e| e.key == key)?;
        let entry = self.entries.remove(pos);
        let payload = entry.payload.clone();
        self.entries.insert(0, entry);
        Some(payload)
    }

    fn insert(&mut self, key: String, payload: ShotPayload) {
        if payload.bytes.len() > SHOT_CACHE_MAX_BYTES {
            return;
        }
        self.entries.retain(|e| e.key != key);
        self.entries.insert(0, ShotCacheEntry { key, payload });
        while self.entries.len() > SHOT_CACHE_MAX_ENTRIES
            || (self.entries.len() > 1
                && self
                    .entries
                    .iter()
                    .map(|e| e.payload.bytes.len())
                    .sum::<usize>()
                    > SHOT_CACHE_MAX_BYTES)
        {
            self.entries.pop();
        }
    }
}

/// True when a remote screenshot path is safe to retain: already in
/// normalized form (no traversal/absolute/backslash tricks), an image
/// extension, and a unique-looking token (>=8 consecutive digits, >=16
/// consecutive hex chars, or a UUID) so an overwritten generic name like
/// `screenshot.png` can never serve stale bytes forever.
fn remote_screenshot_cacheable(path: &str) -> bool {
    if mused_core::normalize_remote_path(path).ok().as_deref() != Some(path) {
        return false;
    }
    let ext = path
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !matches!(ext.as_str(), "png" | "jpg" | "jpeg" | "webp") {
        return false;
    }
    let mut digits = 0usize;
    let mut hex = 0usize;
    for ch in path.chars() {
        digits = if ch.is_ascii_digit() { digits + 1 } else { 0 };
        hex = if ch.is_ascii_hexdigit() { hex + 1 } else { 0 };
        if digits >= 8 || hex >= 16 {
            return true;
        }
    }
    // UUID shape anywhere in the path.
    path.as_bytes().windows(36).any(|w| {
        w.iter().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => *b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
    })
}

fn etag_matches(if_none_match: &str, etag: &str) -> bool {
    if_none_match.split(',').any(|candidate| {
        let candidate = candidate.trim();
        candidate == "*"
            || candidate == etag
            || candidate.strip_prefix("W/").is_some_and(|c| c == etag)
    })
}

#[derive(Clone)]
struct ServerState {
    token: String,
    backend: Arc<dyn LiveBrowserBackend>,
    screenshots: Arc<RwLock<HashMap<String, PathBuf>>>,
    remote_screenshots: Arc<RwLock<HashMap<String, String>>>,
    screenshot_cache: Arc<RwLock<ScreenshotCache>>,
    tasks: Arc<RwLock<HashMap<String, TrackedBrowserTask>>>,
    latest_active_task_id: Arc<RwLock<Option<String>>>,
}

/// Running single-port loopback HTTP + WebSocket Live VM Browser Viewer server.
///
/// Binds ONE loopback port (`127.0.0.1:0`) per session and exposes `/v/{token}/live` which
/// automatically routes to whichever VM browser task is currently active on Muse's `:98` display,
/// plus a built-in multi-browser tab switcher when Muse runs concurrent browser tasks.
pub struct LiveBrowserServer {
    addr: SocketAddr,
    token: String,
    screenshots: Arc<RwLock<HashMap<String, PathBuf>>>,
    remote_screenshots: Arc<RwLock<HashMap<String, String>>>,
    tasks: Arc<RwLock<HashMap<String, TrackedBrowserTask>>>,
    latest_active_task_id: Arc<RwLock<Option<String>>>,
    auto_opened_tasks: Arc<RwLock<HashSet<String>>>,
    auto_opened_sessions: Arc<RwLock<HashSet<String>>>,
    auto_opened_session: Arc<AtomicBool>,
    shutdown: CancellationToken,
    handle: Option<tokio::task::JoinHandle<()>>,
}

fn build_live_browser_router(state: ServerState) -> Router {
    Router::new()
        .route("/v/{token}/live", get(handle_live_page))
        .route(
            "/v/{token}/session/{session_id}/live",
            get(handle_session_live_page),
        )
        .route("/v/{token}/task/{task_id}", get(handle_viewer_page))
        .route("/v/{token}/assets/novnc-rfb.min.js", get(handle_novnc_js))
        .route("/ws/{token}/task/{task_id}", get(handle_ws_upgrade))
        .route("/api/{token}/tasks", get(handle_tasks_list))
        .route("/api/{token}/task/{task_id}", get(handle_task_get))
        .route(
            "/api/{token}/task/{task_id}/present",
            post(handle_task_present),
        )
        .route(
            "/api/{token}/task/{task_id}/takeover",
            post(handle_task_takeover),
        )
        .route(
            "/api/{token}/task/{task_id}/heartbeat",
            post(handle_task_heartbeat),
        )
        .route(
            "/api/{token}/task/{task_id}/release",
            post(handle_task_release),
        )
        .route("/api/{token}/task/{task_id}/stop", post(handle_task_stop))
        .route("/api/{token}/task/{task_id}/close", post(handle_task_close))
        .route(
            "/api/{token}/task/{task_id}/viewer",
            patch(handle_task_viewer),
        )
        .route(
            "/api/{token}/task/{task_id}/screenshot",
            get(handle_task_screenshot),
        )
        .with_state(state)
}

impl LiveBrowserServer {
    /// Bind on `127.0.0.1:0` and start serving the single-port Live VM Browser Viewer.
    pub async fn start(backend: Arc<dyn LiveBrowserBackend>) -> Result<Self, MusedError> {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(|e| MusedError::Config(format!("failed to bind live browser server: {e}")))?;
        let addr = listener.local_addr().map_err(|e| {
            MusedError::Config(format!("failed to read live browser listener addr: {e}"))
        })?;

        let mut token_bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut token_bytes);
        let token = hex::encode(token_bytes);
        let screenshots = Arc::new(RwLock::new(HashMap::new()));
        let remote_screenshots = Arc::new(RwLock::new(HashMap::new()));
        let tasks = Arc::new(RwLock::new(HashMap::new()));
        let latest_active_task_id = Arc::new(RwLock::new(None));
        let state = ServerState {
            token: token.clone(),
            backend,
            screenshots: Arc::clone(&screenshots),
            remote_screenshots: Arc::clone(&remote_screenshots),
            screenshot_cache: Arc::new(RwLock::new(ScreenshotCache::default())),
            tasks: Arc::clone(&tasks),
            latest_active_task_id: Arc::clone(&latest_active_task_id),
        };

        let app = build_live_browser_router(state);

        let shutdown = CancellationToken::new();
        let shutdown_signal = shutdown.clone();
        let handle = tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                shutdown_signal.cancelled().await;
            });
            if let Err(err) = server.await {
                warn!("live browser server stopped with error: {err}");
            }
        });

        Ok(Self {
            addr,
            token,
            screenshots,
            remote_screenshots,
            tasks,
            latest_active_task_id,
            auto_opened_tasks: Arc::new(RwLock::new(HashSet::new())),
            auto_opened_sessions: Arc::new(RwLock::new(HashSet::new())),
            auto_opened_session: Arc::new(AtomicBool::new(false)),
            shutdown,
            handle: Some(handle),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    /// Build the single-port auto-routing live viewer URL (`/v/{token}/live`) that always
    /// follows the currently active VM browser task.
    pub fn live_url(&self) -> String {
        format!(
            "http://127.0.0.1:{}/v/{}/live",
            self.addr.port(),
            self.token
        )
    }

    /// Build a session-isolated live viewer URL (`/v/{token}/session/{session_id}/live`) so
    /// browser tasks from other ACP sessions / projects never leak into this session's viewer.
    pub fn session_live_url(&self, session_id: &str) -> String {
        let encoded: String = url::form_urlencoded::byte_serialize(session_id.as_bytes()).collect();
        format!(
            "http://127.0.0.1:{}/v/{}/session/{}/live",
            self.addr.port(),
            self.token,
            encoded
        )
    }

    /// Build the authenticated loopback viewer URL for a given `browser_task_id` on the
    /// single session port.
    pub fn viewer_url(&self, task_id: &str) -> String {
        let encoded: String = url::form_urlencoded::byte_serialize(task_id.as_bytes()).collect();
        format!(
            "http://127.0.0.1:{}/v/{}/task/{}",
            self.addr.port(),
            self.token,
            encoded
        )
    }

    /// Record the latest locally downloaded screenshot for a task (used as viewer fallback).
    pub async fn register_screenshot(&self, task_id: &str, path: PathBuf) {
        let mut map = self.screenshots.write().await;
        map.insert(task_id.to_string(), path);
    }

    /// Record the normalized remote VM screenshot path for lazy on-demand viewer fallback.
    pub async fn register_remote_screenshot(&self, task_id: &str, remote_path: String) {
        let mut map = self.remote_screenshots.write().await;
        map.insert(task_id.to_string(), remote_path);
    }

    /// Claim one-time auto-open permission for a `browser_task_id` across the entire session.
    ///
    /// Returns `true` only on the first call for a given `task_id`, ensuring subsequent MCP
    /// rounds or follow-up user turns never re-fire `preview_open` for an already-opened task.
    pub async fn try_claim_auto_open(&self, task_id: &str) -> bool {
        let mut set = self.auto_opened_tasks.write().await;
        set.insert(task_id.to_string())
    }

    /// Claim one-time preview-tab auto-open permission for the whole viewer server.
    pub fn try_claim_session_auto_open(&self) -> bool {
        !self.auto_opened_session.swap(true, Ordering::SeqCst)
    }

    /// Claim one-time preview-tab auto-open permission strictly scoped to `session_id`.
    pub async fn try_claim_auto_open_for_session(&self, session_id: &str) -> bool {
        let mut set = self.auto_opened_sessions.write().await;
        set.insert(session_id.to_string())
    }

    /// Insert or update a tracked VM browser task so the live viewer can show a tab switcher
    /// and automatically follow whichever browser Muse is actively driving.
    pub async fn upsert_task(&self, mut task: TrackedBrowserTask) {
        if task.updated_at_ms == 0 {
            task.updated_at_ms = now_epoch_ms();
        }
        let tid = task.task_id.clone();
        let is_active = task.active;
        let mut map = self.tasks.write().await;
        if let Some(prev) = map.get(&tid) {
            if task.session_id.is_none() {
                task.session_id = prev.session_id.clone();
            }
            if task.domain.is_none() {
                task.domain = prev.domain.clone();
            }
            if task.url.is_none() {
                task.url = prev.url.clone();
            }
            if task.title.is_none() {
                task.title = prev.title.clone();
            }
            if task.activity.is_none() {
                task.activity = prev.activity.clone();
            }
        }
        map.insert(tid.clone(), task);

        let mut latest = self.latest_active_task_id.write().await;
        if is_active {
            *latest = Some(tid);
        } else if latest.as_deref() == Some(tid.as_str()) {
            *latest = map
                .values()
                .filter(|t| t.active)
                .max_by_key(|t| t.updated_at_ms)
                .map(|t| t.task_id.clone());
        }
    }

    /// Gracefully stop the loopback server.
    pub async fn shutdown(mut self) {
        self.shutdown.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for LiveBrowserServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

// ---------------------------------------------------------------------------
// Security Validation Helpers
// ---------------------------------------------------------------------------

fn verify_token(expected: &str, provided: &str) -> bool {
    expected.len() == provided.len() && bool::from(expected.as_bytes().ct_eq(provided.as_bytes()))
}

fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim();
    if trimmed.is_empty() {
        return false;
    }
    let host_only = if let Some(rest) = trimmed.strip_prefix('[') {
        rest.split(']').next().unwrap_or("")
    } else {
        trimmed.split(':').next().unwrap_or("")
    };
    matches!(
        host_only.to_ascii_lowercase().as_str(),
        "127.0.0.1" | "localhost" | "::1"
    )
}

fn validate_loopback_headers(headers: &HeaderMap) -> Result<(), Response> {
    if let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        if !is_loopback_host(host) {
            return Err((StatusCode::FORBIDDEN, "non-loopback Host rejected").into_response());
        }
    }
    if let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
        let parsed = url::Url::parse(origin).ok();
        let ok = parsed
            .as_ref()
            .and_then(|u| u.host_str())
            .is_some_and(is_loopback_host);
        if !ok {
            return Err((StatusCode::FORBIDDEN, "non-loopback Origin rejected").into_response());
        }
    }
    Ok(())
}

fn validate_task_id(task_id: &str) -> Result<&str, Response> {
    let trimmed = task_id.trim();
    if trimmed.is_empty()
        || trimmed.len() > 256
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.chars().any(|c| c.is_control())
    {
        return Err((StatusCode::BAD_REQUEST, "invalid task_id").into_response());
    }
    Ok(trimmed)
}

fn guard_request(
    state: &ServerState,
    headers: &HeaderMap,
    token: &str,
    task_id: Option<&str>,
) -> Result<(), Response> {
    validate_loopback_headers(headers)?;
    if !verify_token(&state.token, token) {
        return Err((StatusCode::UNAUTHORIZED, "invalid live viewer token").into_response());
    }
    if let Some(tid) = task_id {
        let _ = validate_task_id(tid)?;
    }
    Ok(())
}

fn api_error_response(err: MusedError) -> Response {
    let status = match &err {
        MusedError::Validation(_) => StatusCode::BAD_REQUEST,
        MusedError::Auth(_) => StatusCode::UNAUTHORIZED,
        MusedError::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
        MusedError::VMUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
        MusedError::Gateway { status, .. } if (400..600).contains(status) => {
            StatusCode::from_u16(*status as u16).unwrap_or(StatusCode::BAD_GATEWAY)
        }
        _ => StatusCode::BAD_GATEWAY,
    };
    (status, Json(json!({ "error": err.to_string() }))).into_response()
}

// ---------------------------------------------------------------------------
// Route Handlers
// ---------------------------------------------------------------------------

fn render_viewer_html(token: &str, task_id: &str, session_scope: Option<&str>) -> Response {
    let encoded_tid: String = url::form_urlencoded::byte_serialize(task_id.as_bytes()).collect();
    let assets_base = format!("/v/{token}/assets");
    let api_root = format!("/api/{token}");
    let ws_root = format!("/ws/{token}");
    let api_base = format!("/api/{token}/task/{encoded_tid}");
    let ws_url = format!("/ws/{token}/task/{encoded_tid}");

    let html = VIEWER_HTML_TEMPLATE
        .replace("__ASSETS_BASE__", &assets_base)
        .replace(
            "__TASK_ID_JSON__",
            &serde_json::to_string(task_id).unwrap_or_else(|_| "\"\"".into()),
        )
        .replace(
            "__SESSION_ID_JSON__",
            &serde_json::to_string(&session_scope).unwrap_or_else(|_| "null".into()),
        )
        .replace(
            "__API_ROOT_JSON__",
            &serde_json::to_string(&api_root).unwrap_or_else(|_| "\"\"".into()),
        )
        .replace(
            "__WS_ROOT_JSON__",
            &serde_json::to_string(&ws_root).unwrap_or_else(|_| "\"\"".into()),
        )
        .replace(
            "__API_BASE_JSON__",
            &serde_json::to_string(&api_base).unwrap_or_else(|_| "\"\"".into()),
        )
        .replace(
            "__WS_URL_JSON__",
            &serde_json::to_string(&ws_url).unwrap_or_else(|_| "\"\"".into()),
        );

    let mut resp = Html(html).into_response();
    resp.headers_mut().insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self' ws: wss:",
        ),
    );
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn handle_live_page(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath(token): AxumPath<String>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, None) {
        return resp;
    }
    let resolved_tid = {
        let latest = state.latest_active_task_id.read().await.clone();
        if let Some(tid) = latest {
            tid
        } else {
            state
                .tasks
                .read()
                .await
                .values()
                .max_by_key(|t| (t.active, t.updated_at_ms))
                .map(|t| t.task_id.clone())
                .unwrap_or_default()
        }
    };
    render_viewer_html(&token, &resolved_tid, None)
}

async fn handle_session_live_page(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, session_id)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&session_id)) {
        return resp;
    }
    let resolved_tid = state
        .tasks
        .read()
        .await
        .values()
        .filter(|t| t.session_id.as_deref() == Some(session_id.as_str()))
        .max_by_key(|t| (t.active, t.updated_at_ms))
        .map(|t| t.task_id.clone())
        .unwrap_or_default();
    render_viewer_html(&token, &resolved_tid, Some(&session_id))
}

async fn handle_viewer_page(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    // Ensure the requested task_id is registered in the task switcher even when opened directly.
    let scope_sid = {
        let mut map = state.tasks.write().await;
        let entry = map
            .entry(task_id.clone())
            .or_insert_with(|| TrackedBrowserTask {
                task_id: task_id.clone(),
                session_id: None,
                domain: None,
                url: None,
                title: None,
                activity: None,
                status: "running".to_string(),
                active: true,
                updated_at_ms: now_epoch_ms(),
            });
        entry.session_id.clone()
    };
    render_viewer_html(&token, &task_id, scope_sid.as_deref())
}

async fn handle_novnc_js(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath(token): AxumPath<String>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, None) {
        return resp;
    }
    let mut resp = Response::new(Body::from(NOVNC_RFB_JS));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/javascript; charset=utf-8"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=3600"),
    );
    resp
}

#[derive(Deserialize, Default)]
struct TasksListQuery {
    session_id: Option<String>,
}

async fn handle_tasks_list(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath(token): AxumPath<String>,
    AxumQuery(query): AxumQuery<TasksListQuery>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, None) {
        return resp;
    }
    let filter_sid = query
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut list: Vec<TrackedBrowserTask> = state
        .tasks
        .read()
        .await
        .values()
        .filter(|t| match filter_sid {
            Some(sid) => t.session_id.as_deref() == Some(sid),
            None => true,
        })
        .cloned()
        .collect();
    list.sort_by(|a, b| {
        b.active
            .cmp(&a.active)
            .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
            .then_with(|| a.task_id.cmp(&b.task_id))
    });
    let latest_active_task_id = match filter_sid {
        Some(_) => list.iter().find(|t| t.active).map(|t| t.task_id.clone()),
        None => state.latest_active_task_id.read().await.clone(),
    };
    Json(json!({
        "tasks": list,
        "latest_active_task_id": latest_active_task_id,
        "server_now_ms": now_epoch_ms(),
    }))
    .into_response()
}

async fn handle_task_get(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    match state.backend.browser_task_get(&task_id).await {
        Ok(val) => {
            // Keep tracked metadata fresh from live snapshot.
            let pres = val
                .get("task_context")
                .and_then(|tc| tc.get("presentation"))
                .unwrap_or(&val);
            let domain = pres
                .get("current_site")
                .and_then(|s| s.get("domain"))
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let url = pres
                .get("current_site")
                .and_then(|s| s.get("url"))
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let title = pres
                .get("current_site")
                .and_then(|s| s.get("page_title"))
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let activity = pres
                .get("activity_title")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let raw_status = pres
                .get("display_state")
                .or_else(|| pres.get("status"))
                .and_then(|v| v.as_str())
                .unwrap_or("working")
                .to_ascii_lowercase();
            let preview_avail = pres
                .get("preview_available")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let active = preview_avail
                && !matches!(
                    raw_status.as_str(),
                    "stopped" | "closed" | "failed" | "error" | "cancelled" | "canceled"
                );
            let mut map = state.tasks.write().await;
            if let Some(entry) = map.get_mut(&task_id) {
                if domain.is_some() {
                    entry.domain = domain;
                }
                if url.is_some() {
                    entry.url = url;
                }
                if title.is_some() {
                    entry.title = title;
                }
                if activity.is_some() {
                    entry.activity = activity;
                }
                entry.status = raw_status;
                entry.active = active;
            }
            drop(map);
            // Refresh the cached remote screenshot path so Standby Live Snapshots always
            // fetch the newest frame for this browser task even while another task owns :98.
            if let Some(raw_shot) = pres
                .get("latest_screenshot")
                .or_else(|| val.get("latest_screenshot"))
                .and_then(|s| s.get("url").or_else(|| s.get("path")))
                .and_then(|v| v.as_str())
            {
                if let Ok(norm) = mused_core::normalize_remote_path(raw_shot) {
                    state
                        .remote_screenshots
                        .write()
                        .await
                        .insert(task_id.clone(), norm);
                }
            }
            Json(val).into_response()
        }
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_present(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    let viewer = body.as_ref().and_then(|Json(v)| v.get("viewer"));
    match state.backend.browser_task_present(&task_id, viewer).await {
        Ok(val) => Json(val).into_response(),
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_takeover(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
    body: Option<Json<Value>>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    let viewer = body.as_ref().and_then(|Json(v)| v.get("viewer"));
    match state.backend.browser_task_takeover(&task_id, viewer).await {
        Ok(val) => Json(val).into_response(),
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_heartbeat(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    match state.backend.browser_task_heartbeat(&task_id).await {
        Ok(val) => Json(val).into_response(),
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_release(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
    body: Bytes,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    let parsed: Option<Value> = if body.is_empty() {
        None
    } else {
        serde_json::from_slice(&body).ok()
    };
    let takeover_id = parsed
        .as_ref()
        .and_then(|v| v.get("takeover_id").or_else(|| v.get("takeoverId")))
        .and_then(|v| v.as_str());
    match state
        .backend
        .browser_task_release(&task_id, takeover_id)
        .await
    {
        Ok(val) => Json(val).into_response(),
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_stop(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    match state.backend.browser_task_stop(&task_id).await {
        Ok(val) => Json(val).into_response(),
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_close(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    match state.backend.browser_task_close(&task_id).await {
        Ok(val) => Json(val).into_response(),
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_viewer(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    let viewer = body.get("viewer").unwrap_or(&body);
    match state.backend.browser_task_viewer(&task_id, viewer).await {
        Ok(val) => Json(val).into_response(),
        Err(err) => api_error_response(err),
    }
}

async fn handle_task_screenshot(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    // Resolve the source descriptor first (no bytes yet) so the cache /
    // singleflight key is known before any file read or remote fetch.
    enum Source {
        Local(PathBuf),
        Remote(String),
    }
    let local_path = {
        let map = state.screenshots.read().await;
        map.get(&task_id).cloned()
    };
    let (source, key, retain) = if let Some(path) = local_path {
        // Cheap stat keys the cache entry; a changed file (mtime/len)
        // misses and reloads. Stat failure keeps the old 404 behavior.
        let Ok(meta) = tokio::fs::metadata(&path).await else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let key = format!("{task_id}\u{1f}local:{path:?}:{mtime_ns}:{}", meta.len());
        (Source::Local(path), key, true)
    } else {
        let mut remote = {
            let map = state.remote_screenshots.read().await;
            map.get(&task_id).cloned()
        };
        if remote.is_none() {
            if let Ok(snap) = state.backend.browser_task_get(&task_id).await {
                if let Some(raw_shot) = snap
                    .get("task_context")
                    .and_then(|tc| tc.get("presentation"))
                    .and_then(|p| p.get("latest_screenshot"))
                    .or_else(|| snap.get("latest_screenshot"))
                    .and_then(|s| s.get("url").or_else(|| s.get("path")))
                    .and_then(|v| v.as_str())
                {
                    if let Ok(norm) = mused_core::normalize_remote_path(raw_shot) {
                        state
                            .remote_screenshots
                            .write()
                            .await
                            .insert(task_id.clone(), norm.clone());
                        remote = Some(norm);
                    }
                }
            }
        }
        let Some(remote_path) = remote else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let retain = remote_screenshot_cacheable(&remote_path);
        let key = format!("{task_id}\u{1f}remote:{remote_path}");
        (Source::Remote(remote_path), key, retain)
    };

    // Cache hit, else join/start the singleflight load for this key.
    let payload = loop {
        let (flight, leader) = {
            let mut cache = state.screenshot_cache.write().await;
            if retain {
                if let Some(hit) = cache.get(&key) {
                    break hit;
                }
            }
            match cache.flights.get(&key) {
                Some(existing) => (Arc::clone(existing), false),
                None => {
                    let flight = Arc::new(ShotFlight {
                        slot: StdMutex::new(None),
                        done: tokio::sync::Notify::new(),
                    });
                    cache.flights.insert(key.clone(), Arc::clone(&flight));
                    (flight, true)
                }
            }
        };
        if leader {
            let mut guard = ShotFlightGuard {
                flight: Arc::clone(&flight),
                armed: true,
            };
            let loaded = match &source {
                Source::Local(path) => tokio::fs::read(path).await.ok().map(|data| {
                    let ext = path
                        .extension()
                        .and_then(|e| e.to_str())
                        .map(|s| s.to_ascii_lowercase());
                    (data, ext)
                }),
                Source::Remote(remote_path) => state
                    .backend
                    .fetch_remote_bytes(remote_path)
                    .await
                    .ok()
                    .map(|data| {
                        let ext = remote_path
                            .rsplit('.')
                            .next()
                            .map(|s| s.to_ascii_lowercase());
                        (data, ext)
                    }),
            };
            let payload = loaded.map(|(data, ext)| ShotPayload {
                etag: format!("\"{}\"", mused_core::sha256_hex(&data)),
                bytes: Bytes::from(data),
                ext,
            });
            {
                let mut cache = state.screenshot_cache.write().await;
                if cache
                    .flights
                    .get(&key)
                    .is_some_and(|existing| Arc::ptr_eq(existing, &flight))
                {
                    cache.flights.remove(&key);
                }
                if retain {
                    if let Some(payload) = &payload {
                        cache.insert(key.clone(), payload.clone());
                    }
                }
            }
            flight.complete(payload.clone());
            guard.armed = false;
            match payload {
                Some(payload) => break payload,
                None => return StatusCode::NOT_FOUND.into_response(),
            }
        }
        // Follower: share the leader's payload, or retry on failure.
        let shared = loop {
            let notified = flight.done.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            let slot = flight
                .slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            match slot {
                Some(result) => break result,
                None => notified.await,
            }
        };
        match shared {
            Some(payload) => break payload,
            None => continue,
        }
    };

    let content_type = match payload.ext.as_deref() {
        Some("png") => "image/png",
        Some("webp") => "image/webp",
        _ => "image/jpeg",
    };
    // Revalidation: the viewer polls standby snapshots; a matching
    // If-None-Match answers 304 with no body instead of re-sending the
    // image. `private, no-cache` forces revalidation (never stale)
    // while allowing the ETag round trip.
    if let Some(if_none_match) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        if etag_matches(if_none_match, &payload.etag) {
            let mut resp = Response::new(Body::empty());
            *resp.status_mut() = StatusCode::NOT_MODIFIED;
            resp.headers_mut().insert(
                header::ETAG,
                HeaderValue::from_str(&payload.etag)
                    .unwrap_or_else(|_| HeaderValue::from_static("\"\"")),
            );
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("private, no-cache"),
            );
            return resp;
        }
    }
    let mut resp = Response::new(Body::from(payload.bytes));
    resp.headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    if let Ok(etag) = HeaderValue::from_str(&payload.etag) {
        resp.headers_mut().insert(header::ETAG, etag);
    }
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-cache"),
    );
    resp
}

async fn handle_ws_upgrade(
    State(state): State<ServerState>,
    headers: HeaderMap,
    AxumPath((token, task_id)): AxumPath<(String, String)>,
    ws: WebSocketUpgrade,
) -> Response {
    if let Err(resp) = guard_request(&state, &headers, &token, Some(&task_id)) {
        return resp;
    }
    let backend = Arc::clone(&state.backend);
    ws.protocols(["binary"])
        .on_upgrade(move |socket| bridge_ws_to_vm(socket, backend, task_id))
}

async fn bridge_ws_to_vm(socket: WebSocket, backend: Arc<dyn LiveBrowserBackend>, task_id: String) {
    let attached = match backend.browser_stream_attach(&task_id).await {
        Ok(stream) => stream,
        Err(MusedError::Gateway { status: 409, .. }) => {
            // Do NOT auto-call `browser_task_present` here: Muse VM shares a single Xvfb
            // display (:98), so blindly presenting on 409 would kick another open browser tab
            // off :98 and cause an infinite ping-pong reconnect loop. Signal 4009 instead so
            // the viewer cleanly transitions into Standby Live Snapshots mode.
            debug!("browser_stream.attach parked (409) for {task_id}; closing with 4009");
            let (mut ws_tx, _) = socket.split();
            let _ = ws_tx
                .send(WsMessage::Close(Some(CloseFrame {
                    code: 4009,
                    reason: "parked_not_presented".into(),
                })))
                .await;
            return;
        }
        Err(err) => {
            warn!("browser_stream.attach failed for {task_id}: {err}");
            let (mut ws_tx, _) = socket.split();
            let _ = ws_tx.send(WsMessage::Close(None)).await;
            return;
        }
    };

    let AttachedBrowserStream { mut reader, writer } = attached;
    let writer = Arc::new(writer);
    let (mut ws_tx, mut ws_rx) = socket.split();

    let vm_to_ws = async {
        loop {
            match reader.recv_chunk().await {
                Ok(Some(bytes)) => {
                    if !bytes.is_empty()
                        && ws_tx.send(WsMessage::Binary(bytes.into())).await.is_err()
                    {
                        break;
                    }
                }
                Ok(None) => {
                    let _ = ws_tx.send(WsMessage::Close(None)).await;
                    break;
                }
                Err(err) => {
                    debug!("VM RFB stream error for {task_id}: {err}");
                    let _ = ws_tx.send(WsMessage::Close(None)).await;
                    break;
                }
            }
        }
    };

    let writer_for_ws = Arc::clone(&writer);
    let ws_to_vm = async move {
        while let Some(msg_res) = ws_rx.next().await {
            match msg_res {
                Ok(WsMessage::Binary(data)) => {
                    if !data.is_empty() && writer_for_ws.send_chunk(data.to_vec()).is_err() {
                        break;
                    }
                }
                Ok(WsMessage::Close(_)) | Err(_) => break,
                Ok(_) => {}
            }
        }
        writer_for_ws.close_stream();
    };

    tokio::select! {
        _ = vm_to_ws => {
            writer.close_stream();
        }
        _ = ws_to_vm => {}
    }
}

fn build_preview_open_args(url: &str, new_tab: bool) -> Value {
    if let Ok(parsed) = url::Url::parse(url) {
        let is_loop = parsed.host_str().is_some_and(is_loopback_host);
        if is_loop {
            if let Some(port) = parsed.port() {
                let mut path = parsed.path().to_string();
                if let Some(q) = parsed.query() {
                    path.push('?');
                    path.push_str(q);
                }
                let mut obj = json!({
                    "target": {
                        "kind": "environment-port",
                        "port": port,
                        "protocol": parsed.scheme(),
                        "path": path
                    },
                    "open": true
                });
                if new_tab {
                    obj["reuseExistingTab"] = Value::Bool(false);
                }
                return obj;
            }
        }
    }
    let mut obj = json!({ "url": url, "open": true });
    if new_tab {
        obj["reuseExistingTab"] = Value::Bool(false);
    }
    obj
}

/// Dedicated timeout for background `preview_open` panel calls so a slow browser startup
/// can never hang or starve the main agent messaging / MCP lane.
const PREVIEW_OPEN_TIMEOUT: Duration = Duration::from_secs(10);

/// If the session's MCP bridge exposes an ACP client browser preview tool (such as T3 Code's
/// `preview_open`, either directly or behind `tool_call`), invoke it to open `url` in the
/// client's Browser Side Panel. Returns `true` if a preview call succeeded.
pub async fn try_open_in_client_preview_panel(
    bridge: &crate::mcp_bridge::SessionMcpBridge,
    url: &str,
    cancel: CancellationToken,
) -> bool {
    try_open_in_client_preview_panel_with_tab(bridge, url, cancel, false).await
}

/// Open `url` in the ACP client's Browser Side Panel, optionally forcing a dedicated new tab
/// (`reuseExistingTab: false`) so multiple concurrent VM browsers each get their own tab/port.
pub async fn try_open_in_client_preview_panel_with_tab(
    bridge: &crate::mcp_bridge::SessionMcpBridge,
    url: &str,
    cancel: CancellationToken,
    new_tab: bool,
) -> bool {
    let tools = bridge.get_tools().await;
    let primary_args = build_preview_open_args(url, new_tab);
    let mut fallback_args = json!({ "url": url, "open": true });
    if new_tab {
        fallback_args["reuseExistingTab"] = Value::Bool(false);
    }

    for (srv, list) in tools.iter() {
        if list
            .iter()
            .any(|t| t.get("name").and_then(|v| v.as_str()) == Some("preview_open"))
        {
            let res = bridge
                .call_tool_with_timeout(
                    srv,
                    "preview_open",
                    &primary_args,
                    None,
                    cancel.clone(),
                    PREVIEW_OPEN_TIMEOUT,
                )
                .await;
            if !res.is_error {
                return true;
            }
            if primary_args != fallback_args {
                let retry = bridge
                    .call_tool_with_timeout(
                        srv,
                        "preview_open",
                        &fallback_args,
                        None,
                        cancel.clone(),
                        PREVIEW_OPEN_TIMEOUT,
                    )
                    .await;
                return !retry.is_error;
            }
            return false;
        }
    }
    for (srv, list) in tools.iter() {
        let is_t3_like = srv.to_ascii_lowercase().contains("t3");
        if is_t3_like
            && list
                .iter()
                .any(|t| t.get("name").and_then(|v| v.as_str()) == Some("tool_call"))
        {
            let res = bridge
                .call_tool_with_timeout(
                    srv,
                    "tool_call",
                    &json!({
                        "name": "preview_open",
                        "arguments": primary_args
                    }),
                    None,
                    cancel.clone(),
                    PREVIEW_OPEN_TIMEOUT,
                )
                .await;
            if !res.is_error {
                return true;
            }
            if primary_args != fallback_args {
                let retry = bridge
                    .call_tool_with_timeout(
                        srv,
                        "tool_call",
                        &json!({
                            "name": "preview_open",
                            "arguments": fallback_args
                        }),
                        None,
                        cancel.clone(),
                        PREVIEW_OPEN_TIMEOUT,
                    )
                    .await;
                return !retry.is_error;
            }
            return false;
        }
    }
    false
}
