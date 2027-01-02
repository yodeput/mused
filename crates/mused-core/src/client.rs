//! Unified high-level `MuseClient` facade shared by CLI, MCP, and ACP layers.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{stream, StreamExt};
use regex::Regex;
use serde_json::{json, Map, Value};
use tokio::sync::{Mutex, Notify};

use crate::activity::{build_activity_snapshot, extract_vm_activity, ActivitySnapshot};
use crate::auth::{
    auth_stored_vm_id, connect_gateway_state, validate_cookies_state, wake_vm_state,
};
use crate::config::{load_config_at, resolve_cookies_path, resolve_paths, EnvMap, MusedPaths};
use crate::error::MusedError;
use crate::gateway::{ConnectAuthState, DuplexStream, Gateway, GatewayEndpoints, Subscription};
use crate::media::{
    collect_turn_reply_summary, download_dir_for, download_reply_resources,
    latest_commentary_after, latest_streaming_reply, normalize_remote_path, replace_widget_tokens,
    upload_file_chunked, MEDIA_UPLOAD_CONCURRENCY, STREAM_CAPABILITIES,
};
use crate::projects::ProjectStore;
use crate::proto::routes;
use crate::usage::{extract_disk_info, fetch_usage, DiskInfo, UsageInfo};
use crate::wait_reply::{ReplyWaitStep, ReplyWaiter};

const NON_CREDENTIAL_TOKEN_KEYS: &[&str] = &[
    "token_count",
    "token_limit",
    "token_usage",
    "page_token",
    "next_page_token",
    "continuation_token",
    "cookies_path",
    "cookie_path",
    "cookies_file",
    "cookie_file",
    "cookie_count",
    "cookies_count",
    "auth_error",
    "auth_ok",
    "auth_required",
    "auth_status",
];

fn camel_split_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"([a-z0-9])([A-Z])").unwrap())
}

fn sensitive_key_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)(?:^|[_\-.])(token|secret|cookie|cookies|password|passwd|authorization|api[_-]?key|private[_-]?key|client[_-]?secret|session[_-]?key|bearer|credential|credentials|jwt|signature|otp|hatch_sess)(?:$|[_\-.])",
        )
        .unwrap()
    })
}

/// Checks shared by the fast and slow sensitive-key paths, on the
/// camel-split, ASCII-lowercased key. `None` means the segment rule
/// (a sensitive word bounded by start/end or `_`/`-`/`.`) decides.
/// Single-pass equivalent of the old `contains` chain over the
/// credential words, dispatched on each word's first byte.
fn contains_sensitive_word(normalized: &str) -> bool {
    let bytes = normalized.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if !matches!(b, b's' | b'c' | b'p' | b'a' | b'h') {
            continue;
        }
        // Dispatch bytes are ASCII, so `i` is a char boundary.
        let rest = &normalized[i..];
        let hit = match b {
            b's' => rest.starts_with("secret"),
            b'c' => rest.starts_with("cookie"),
            b'p' => {
                rest.starts_with("password")
                    || rest.starts_with("passwd")
                    || rest.starts_with("private_key")
            }
            b'a' => {
                rest.starts_with("authorization")
                    || rest.starts_with("api_key")
                    || rest.starts_with("apikey")
            }
            b'h' => rest.starts_with("hatch_sess"),
            _ => false,
        };
        if hit {
            return true;
        }
    }
    false
}

fn sensitive_key_common(normalized: &str) -> Option<bool> {
    if normalized.is_empty() || NON_CREDENTIAL_TOKEN_KEYS.contains(&normalized) {
        return Some(false);
    }
    if matches!(
        normalized,
        "token"
            | "secret"
            | "cookie"
            | "cookies"
            | "set-cookie"
            | "password"
            | "passwd"
            | "authorization"
            | "auth"
            | "credential"
            | "credentials"
            | "jwt"
            | "signature"
            | "otp"
            | "api_key"
            | "apikey"
            | "x-api-key"
            | "private_key"
            | "secret_key"
            | "access_token"
            | "refresh_token"
            | "client_secret"
            | "hatch_sess"
    ) {
        return Some(true);
    }
    if contains_sensitive_word(normalized) {
        return Some(true);
    }
    if normalized.ends_with("_token")
        || normalized.ends_with("-token")
        || normalized.starts_with("token_")
    {
        return Some(true);
    }
    None
}

/// Segment rule without regex: a sensitive word at the start or after
/// `_`/`-`/`.`, ending at the end or before `_`/`-`/`.`. This is exactly
/// `sensitive_key_re` restricted to ASCII input (the regex is only used
/// for non-ASCII keys, where its Unicode case folding could differ).
fn sensitive_key_segment(normalized: &str) -> bool {
    let bytes = normalized.as_bytes();
    for i in 0..bytes.len() {
        if i > 0 && !matches!(bytes[i - 1], b'_' | b'-' | b'.') {
            continue;
        }
        let words: &[&str] = match bytes[i] {
            b'a' => &["authorization", "api_key", "api-key", "apikey"],
            b'b' => &["bearer"],
            b'c' => &[
                "cookie",
                "cookies",
                "client_secret",
                "client-secret",
                "clientsecret",
                "credential",
                "credentials",
            ],
            b'h' => &["hatch_sess"],
            b'j' => &["jwt"],
            b'o' => &["otp"],
            b'p' => &[
                "password",
                "passwd",
                "private_key",
                "private-key",
                "privatekey",
            ],
            b's' => &[
                "secret",
                "session_key",
                "session-key",
                "sessionkey",
                "signature",
            ],
            b't' => &["token"],
            _ => continue,
        };
        for word in words {
            if normalized[i..].starts_with(word) {
                let after = i + word.len();
                if after == bytes.len() || matches!(bytes[after], b'_' | b'-' | b'.') {
                    return true;
                }
            }
        }
    }
    false
}

fn is_sensitive_key(key: &str) -> bool {
    let trimmed = key.trim();
    if !trimmed.is_ascii() {
        // Preserve the original regex semantics (Unicode trim/case
        // folding) for non-ASCII keys instead of approximating them.
        let normalized = camel_split_re()
            .replace_all(trimmed, "${1}_${2}")
            .to_ascii_lowercase();
        return sensitive_key_common(&normalized)
            .unwrap_or_else(|| sensitive_key_re().is_match(&normalized));
    }
    // Camel-split + ASCII-lowercase into a stack buffer (heap only for
    // very long keys): no regex, no allocation for ordinary keys. A split
    // is inserted between [a-z0-9] and [A-Z] exactly as the regex did,
    // including its non-overlapping scan (`aBC` -> `a_bc`).
    let bytes = trimmed.as_bytes();
    if !bytes.iter().any(|b| b.is_ascii_uppercase()) {
        // Already normalized: no camel split, no case folding.
        return sensitive_key_common(trimmed).unwrap_or_else(|| sensitive_key_segment(trimmed));
    }
    let mut stack = [0u8; 128];
    let mut heap: Vec<u8> = Vec::new();
    let out: &mut [u8] = if bytes.len() <= 85 {
        &mut stack
    } else {
        heap.resize(bytes.len() + bytes.len() / 2 + 1, 0);
        &mut heap
    };
    let mut n = 0usize;
    let mut prev = 0u8;
    for &b in bytes {
        if (prev.is_ascii_lowercase() || prev.is_ascii_digit()) && b.is_ascii_uppercase() {
            out[n] = b'_';
            n += 1;
        }
        out[n] = b.to_ascii_lowercase();
        n += 1;
        prev = b;
    }
    let normalized = std::str::from_utf8(&out[..n]).unwrap_or("");
    sensitive_key_common(normalized).unwrap_or_else(|| sensitive_key_segment(normalized))
}

/// Recursively redact credential-like keys in nested JSON objects and
/// arrays, in place. Callers that already own the value (raw gateway
/// replies, status payloads) avoid cloning the whole tree.
pub fn redact_sensitive_in_place(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, child) in map.iter_mut() {
                if is_sensitive_key(key) {
                    if child.as_str() != Some("[REDACTED]") {
                        *child = Value::String("[REDACTED]".to_string());
                    }
                } else if matches!(child, Value::Object(_) | Value::Array(_)) {
                    redact_sensitive_in_place(child);
                }
            }
        }
        Value::Array(items) => {
            for child in items {
                if matches!(child, Value::Object(_) | Value::Array(_)) {
                    redact_sensitive_in_place(child);
                }
            }
        }
        _ => {}
    }
}

/// Whether any credential-like key exists in nested JSON objects/arrays,
/// using the exact predicate [`redact_sensitive_in_place`] applies. Lets
/// borrowed serializers skip cloning a tree that needs no redaction.
pub fn has_sensitive_keys(value: &Value) -> bool {
    match value {
        Value::Object(map) => map.iter().any(|(key, child)| {
            is_sensitive_key(key)
                || (matches!(child, Value::Object(_) | Value::Array(_))
                    && has_sensitive_keys(child))
        }),
        Value::Array(items) => items.iter().any(|child| {
            matches!(child, Value::Object(_) | Value::Array(_)) && has_sensitive_keys(child)
        }),
        _ => false,
    }
}

/// Recursively redact credential-like keys in nested JSON objects and arrays.
pub fn redact_sensitive(value: &Value) -> Value {
    let mut out = value.clone();
    redact_sensitive_in_place(&mut out);
    out
}

fn unwrap_list(payload: &Value, keys: &[&str]) -> Vec<Value> {
    if let Some(arr) = payload.as_array() {
        return arr.iter().filter(|v| v.is_object()).cloned().collect();
    }
    if let Some(obj) = payload.as_object() {
        for key in keys {
            if let Some(arr) = obj.get(*key).and_then(|v| v.as_array()) {
                return arr.iter().filter(|v| v.is_object()).cloned().collect();
            }
        }
    }
    Vec::new()
}

fn is_archived_session(session: &Value) -> bool {
    if session.get("archived").and_then(|v| v.as_bool()) == Some(true)
        || session.get("is_archived").and_then(|v| v.as_bool()) == Some(true)
    {
        return true;
    }
    session
        .get("status")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("archived"))
}

/// Options for [`MuseClient::send`].
#[derive(Debug, Clone)]
pub struct SendOptions {
    pub session_id: Option<String>,
    pub files: Vec<PathBuf>,
    pub images: Vec<PathBuf>,
    pub timeout: Duration,
    pub poll_interval: Duration,
    pub wait: bool,
    pub download_media: bool,
    pub download_dir: Option<PathBuf>,
}

impl Default for SendOptions {
    fn default() -> Self {
        Self {
            session_id: None,
            files: Vec::new(),
            images: Vec::new(),
            timeout: Duration::from_secs(120),
            poll_interval: Duration::from_millis(1500),
            wait: true,
            download_media: true,
            download_dir: None,
        }
    }
}

/// Unified high-level Muse API facade shared by CLI, MCP, and ACP.
///
/// Uses two independent Noise-XX [`Gateway`] lanes in production:
/// - `gw`: low-latency Control / Chat / Agent RPC lane (`chat.stream`, `chat.subscribe`,
///   `chat.history`, `sessions.*`, `egress.*`, `model.*`).
/// - `media_gw`: dedicated Browser / RFB media lane (`browser_stream.attach`, `browser_task.*`,
///   and lazy VM browser screenshot fetches) so live noVNC traffic never starves chat/agent lanes.
const ACCESS_TOKEN_CACHE_TTL: Duration = Duration::from_secs(300);

/// Cached access token + rotated cookies, with the time the token was
/// validated/fetched (TTL is not extended by reuse, so a stale token is
/// revalidated on schedule and refreshed early on Auth failure).
struct CachedAccess {
    state: ConnectAuthState,
    stored_at: Instant,
}

/// Cloneable form of [`MusedError`] shared with singleflight followers.
#[derive(Clone)]
enum SharedConnectError {
    Auth(String),
    BrowserNotFound(String),
    HeadlessEnvironment(String),
    Gateway { status: i32, payload: Value },
    VMUnavailable(String),
    Timeout(String),
    Config(String),
    Validation(String),
    Io(String),
}

impl From<&MusedError> for SharedConnectError {
    fn from(err: &MusedError) -> Self {
        match err {
            MusedError::Auth(m) => Self::Auth(m.clone()),
            MusedError::BrowserNotFound(m) => Self::BrowserNotFound(m.clone()),
            MusedError::HeadlessEnvironment(m) => Self::HeadlessEnvironment(m.clone()),
            MusedError::Gateway { status, payload } => Self::Gateway {
                status: *status,
                payload: payload.clone(),
            },
            MusedError::VMUnavailable(m) => Self::VMUnavailable(m.clone()),
            MusedError::Timeout(m) => Self::Timeout(m.clone()),
            MusedError::Config(m) => Self::Config(m.clone()),
            MusedError::Validation(m) => Self::Validation(m.clone()),
            MusedError::Io(e) => Self::Io(e.to_string()),
        }
    }
}

impl SharedConnectError {
    fn into_error(self) -> MusedError {
        match self {
            Self::Auth(m) => MusedError::Auth(m),
            Self::BrowserNotFound(m) => MusedError::BrowserNotFound(m),
            Self::HeadlessEnvironment(m) => MusedError::HeadlessEnvironment(m),
            Self::Gateway { status, payload } => MusedError::Gateway { status, payload },
            Self::VMUnavailable(m) => MusedError::VMUnavailable(m),
            Self::Timeout(m) => MusedError::Timeout(m),
            Self::Config(m) => MusedError::Config(m),
            Self::Validation(m) => MusedError::Validation(m),
            Self::Io(m) => MusedError::Io(std::io::Error::other(m)),
        }
    }
}

/// One in-flight lane connect shared by concurrent callers (singleflight:
/// exactly one auth/hatch/WS chain per lane, however many callers arrive).
struct LaneFlight {
    leader_should_wake: bool,
    result: StdMutex<Option<Result<Arc<Gateway>, SharedConnectError>>>,
    done: Notify,
}

impl LaneFlight {
    async fn wait(&self) -> Result<Arc<Gateway>, SharedConnectError> {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Some(result) = self.result.lock().ok().and_then(|g| g.clone()) {
                return result;
            }
            notified.await;
        }
    }
}

/// A gateway lane: cached connection plus at most one connect flight.
/// Locks are only held for short state checks, never across a connect, so
/// `close`/reset and the other lane are never blocked behind auth/hatch/WS.
struct GatewayLane {
    cached: StdMutex<Option<Arc<Gateway>>>,
    flight: StdMutex<Option<Arc<LaneFlight>>>,
}

impl GatewayLane {
    fn new() -> Self {
        Self {
            cached: StdMutex::new(None),
            flight: StdMutex::new(None),
        }
    }

    fn set_cached(&self, gw: Arc<Gateway>) {
        if let Ok(mut guard) = self.cached.lock() {
            *guard = Some(gw);
        }
    }

    fn take_if_same(&self, target: &Arc<Gateway>) -> Option<Arc<Gateway>> {
        let mut guard = self.cached.lock().ok()?;
        if guard.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, target)) {
            guard.take()
        } else {
            None
        }
    }

    fn current_flight(&self) -> Option<Arc<LaneFlight>> {
        self.flight.lock().ok().and_then(|g| g.clone())
    }

    fn finish_flight(
        &self,
        flight: &Arc<LaneFlight>,
        result: Result<Arc<Gateway>, SharedConnectError>,
    ) {
        if let Ok(mut guard) = flight.result.lock() {
            if guard.is_none() {
                *guard = Some(result);
            }
        }
        if let Ok(mut slot) = self.flight.lock() {
            if slot.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, flight)) {
                *slot = None;
            }
        }
        flight.done.notify_waiters();
    }

    /// Wait out any in-flight connect, then evict (and optionally close)
    /// the cached gateway. Preserves the old close semantics where a
    /// connect already running finishes before the lane is torn down.
    async fn close_cached(&self, close_it: bool) {
        while let Some(flight) = self.current_flight() {
            let _ = flight.wait().await;
        }
        let existing = self.cached.lock().ok().and_then(|mut g| g.take());
        if let Some(gw) = existing {
            if close_it {
                gw.close().await;
            }
        }
    }
}

/// Completes a lane flight even if the leader future is cancelled, so
/// followers never hang and the lane is never poisoned by a dropped caller.
struct FlightGuard<'a> {
    lane: &'a GatewayLane,
    flight: Arc<LaneFlight>,
    completed: bool,
}

impl FlightGuard<'_> {
    fn complete(
        mut self,
        result: Result<Arc<Gateway>, SharedConnectError>,
    ) -> Result<Arc<Gateway>, SharedConnectError> {
        self.lane.finish_flight(&self.flight, result.clone());
        self.completed = true;
        result
    }
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.lane.finish_flight(
                &self.flight,
                Err(SharedConnectError::Timeout(
                    "gateway connect cancelled".to_string(),
                )),
            );
        }
    }
}

/// How long a `sessions.list` result may be reused. Short enough that a
/// thread created/archived/deleted elsewhere shows up within seconds;
/// mutations through this client invalidate immediately (below).
const SESSIONS_LIST_TTL: Duration = Duration::from_secs(3);

/// One in-flight `sessions.list` fetch shared by concurrent callers.
struct SessionsListFlight {
    generation: u64,
    leader_should_wake: bool,
    result: StdMutex<Option<Result<Arc<Value>, SharedConnectError>>>,
    done: Notify,
}

impl SessionsListFlight {
    async fn wait(&self) -> Result<Arc<Value>, SharedConnectError> {
        loop {
            let notified = self.done.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if let Some(result) = self.result.lock().ok().and_then(|g| g.clone()) {
                return result;
            }
            notified.await;
        }
    }
}

#[derive(Default)]
struct SessionsListState {
    /// Bumped on every invalidation. A flight from an older generation
    /// must neither be joined by new callers nor populate the cache:
    /// its result may predate the mutation that invalidated.
    generation: u64,
    cached: Option<(Instant, Arc<Value>)>,
    flight: Option<Arc<SessionsListFlight>>,
}

/// TTL cache + singleflight for the no-argument `sessions.list` RPC,
/// shared by status/activity/threads, the ACP backend, and raw calls.
/// Repeat callers inside the TTL get the same `Arc<Value>` with no RPC
/// (and no VM wake); concurrent callers share one fetch. Errors are
/// shared with the flight's followers but never cached, so the next
/// call retries. A follower's own timeout bounds its wait without
/// cancelling the leader's fetch.
struct SessionsListCache {
    ttl: Duration,
    state: StdMutex<SessionsListState>,
}

impl SessionsListCache {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            state: StdMutex::new(SessionsListState::default()),
        }
    }

    fn invalidate(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.generation = state.generation.wrapping_add(1);
            state.cached = None;
        }
    }

    fn finish(
        &self,
        flight: &Arc<SessionsListFlight>,
        result: Result<Arc<Value>, SharedConnectError>,
    ) {
        if let Ok(mut guard) = flight.result.lock() {
            if guard.is_none() {
                *guard = Some(result.clone());
            }
        }
        if let Ok(mut state) = self.state.lock() {
            if state
                .flight
                .as_ref()
                .is_some_and(|cur| Arc::ptr_eq(cur, flight))
            {
                state.flight = None;
                if flight.generation == state.generation {
                    if let Ok(value) = &result {
                        state.cached = Some((Instant::now(), Arc::clone(value)));
                    }
                }
            }
        }
        flight.done.notify_waiters();
    }

    async fn get_or_fetch<F, Fut>(
        &self,
        should_wake: bool,
        wait_timeout: Duration,
        fetch: F,
    ) -> Result<Arc<Value>, MusedError>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<Value, MusedError>>,
    {
        loop {
            enum Decision {
                Hit(Arc<Value>),
                Lead(Arc<SessionsListFlight>),
                Follow(Arc<SessionsListFlight>),
                WaitStale(Arc<SessionsListFlight>),
            }
            let decision = {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                let fresh = match &state.cached {
                    Some((stored_at, value)) if stored_at.elapsed() < self.ttl => {
                        Some(Arc::clone(value))
                    }
                    Some(_) => {
                        state.cached = None;
                        None
                    }
                    None => None,
                };
                match fresh {
                    Some(value) => Decision::Hit(value),
                    None => match &state.flight {
                        Some(flight) if flight.generation == state.generation => {
                            Decision::Follow(Arc::clone(flight))
                        }
                        Some(flight) => Decision::WaitStale(Arc::clone(flight)),
                        None => {
                            let flight = Arc::new(SessionsListFlight {
                                generation: state.generation,
                                leader_should_wake: should_wake,
                                result: StdMutex::new(None),
                                done: Notify::new(),
                            });
                            state.flight = Some(Arc::clone(&flight));
                            Decision::Lead(flight)
                        }
                    },
                }
            };
            match decision {
                Decision::Hit(value) => return Ok(value),
                Decision::Lead(flight) => {
                    // Guard completes the flight even if this future is
                    // cancelled, so followers never hang.
                    struct Guard<'a> {
                        cache: &'a SessionsListCache,
                        flight: Arc<SessionsListFlight>,
                        completed: bool,
                    }
                    impl Drop for Guard<'_> {
                        fn drop(&mut self) {
                            if !self.completed {
                                self.cache.finish(
                                    &self.flight,
                                    Err(SharedConnectError::Timeout(
                                        "sessions.list fetch cancelled".to_string(),
                                    )),
                                );
                            }
                        }
                    }
                    let mut guard = Guard {
                        cache: self,
                        flight: Arc::clone(&flight),
                        completed: false,
                    };
                    let result = fetch().await.map(Arc::new);
                    let shared = result.map_err(|e| SharedConnectError::from(&e));
                    self.finish(&flight, shared.clone());
                    guard.completed = true;
                    return shared.map_err(|e| e.into_error());
                }
                Decision::Follow(flight) => {
                    match tokio::time::timeout(wait_timeout, flight.wait()).await {
                        Ok(Ok(value)) => return Ok(value),
                        // Leader connected without waking and found the VM
                        // asleep; a follower that may wake retries as its
                        // own flight (mirrors the gateway lane rule).
                        Ok(Err(SharedConnectError::VMUnavailable(_)))
                            if should_wake && !flight.leader_should_wake =>
                        {
                            continue;
                        }
                        Ok(Err(shared)) => return Err(shared.into_error()),
                        Err(_) => {
                            return Err(MusedError::Timeout(format!(
                                "sessions.list did not finish within {wait_timeout:?}"
                            )));
                        }
                    }
                }
                Decision::WaitStale(flight) => {
                    // A pre-invalidation fetch is still running. Its
                    // result may predate the mutation, so wait it out
                    // (bounded by our own timeout) and fetch fresh.
                    if tokio::time::timeout(wait_timeout, flight.wait())
                        .await
                        .is_err()
                    {
                        return Err(MusedError::Timeout(format!(
                            "sessions.list did not finish within {wait_timeout:?}"
                        )));
                    }
                    continue;
                }
            }
        }
    }
}

pub struct MuseClient {
    pub env: Option<EnvMap>,
    pub paths: MusedPaths,
    pub auto_wake: bool,
    pub wake_timeout: Duration,
    pub projects: ProjectStore,
    gw: GatewayLane,
    media_gw: GatewayLane,
    cached_access: Mutex<Option<CachedAccess>>,
    /// Singleflight for `/api/auth/check`: parallel lanes share one
    /// validation instead of each repeating it cold.
    auth_flight: Mutex<()>,
    endpoints: GatewayEndpoints,
    pinned_single_gateway: bool,
    sessions_list_cache: SessionsListCache,
}

impl MuseClient {
    pub fn new(env: Option<EnvMap>, auto_wake: bool, wake_timeout: Duration) -> Self {
        let paths = resolve_paths(env.as_ref());
        let projects = ProjectStore::new(paths.projects_file.clone());
        Self {
            env,
            paths,
            auto_wake,
            wake_timeout,
            projects,
            gw: GatewayLane::new(),
            media_gw: GatewayLane::new(),
            cached_access: Mutex::new(None),
            auth_flight: Mutex::new(()),
            endpoints: GatewayEndpoints::default(),
            pinned_single_gateway: false,
            sessions_list_cache: SessionsListCache::new(SESSIONS_LIST_TTL),
        }
    }

    /// Point this client at explicit gateway endpoints instead of production.
    ///
    /// Test seam for driving the real connect chain against a local fake
    /// gateway; production callers never set this.
    pub fn with_gateway_endpoints(mut self, endpoints: GatewayEndpoints) -> Self {
        self.endpoints = endpoints;
        self
    }

    async fn cached_access_state(&self) -> Option<ConnectAuthState> {
        let guard = self.cached_access.lock().await;
        guard
            .as_ref()
            .filter(|cached| cached.stored_at.elapsed() < ACCESS_TOKEN_CACHE_TTL)
            .map(|cached| cached.state.clone())
    }

    async fn store_access_state(&self, state: ConnectAuthState) {
        *self.cached_access.lock().await = Some(CachedAccess {
            state,
            stored_at: Instant::now(),
        });
    }

    /// Cache the token a connect/wake ended with. A token that merely came
    /// back unchanged keeps its original TTL timestamp (only rotated
    /// cookies are merged in); a fetched/refreshed token starts a new TTL.
    async fn store_outcome_state(
        &self,
        used: Option<&ConnectAuthState>,
        outcome: Option<ConnectAuthState>,
    ) {
        let Some(outcome) = outcome else { return };
        if used.is_some_and(|used| used.token == outcome.token) {
            if outcome.cookies.is_some() {
                let mut guard = self.cached_access.lock().await;
                if let Some(cached) = guard.as_mut() {
                    if cached.state.token == outcome.token {
                        cached.state.cookies = outcome.cookies;
                    }
                }
            }
            return;
        }
        self.store_access_state(outcome).await;
    }

    async fn clear_cached_access(&self) {
        *self.cached_access.lock().await = None;
    }

    async fn clear_cached_access_if_token(&self, token: &str) {
        let mut guard = self.cached_access.lock().await;
        if guard
            .as_ref()
            .is_some_and(|cached| cached.state.token == token)
        {
            *guard = None;
        }
    }

    /// Return a usable access state, validating cookies exactly once even
    /// when both lanes connect cold in parallel (auth singleflight).
    async fn ensure_access_state(&self) -> Result<ConnectAuthState, MusedError> {
        if let Some(state) = self.cached_access_state().await {
            return Ok(state);
        }
        let _flight = self.auth_flight.lock().await;
        if let Some(state) = self.cached_access_state().await {
            return Ok(state);
        }
        let state = validate_cookies_state(&self.paths, self.env.as_ref(), &self.endpoints).await?;
        self.store_access_state(state.clone()).await;
        Ok(state)
    }

    /// Construct a `MuseClient` pre-bound to an existing [`Gateway`] (useful for tests).
    pub fn with_gateway(env: Option<EnvMap>, gw: Arc<Gateway>) -> Self {
        let mut client = Self::new(env, false, Duration::from_secs(60));
        client.gw.set_cached(Arc::clone(&gw));
        client.media_gw.set_cached(gw);
        client.pinned_single_gateway = true;
        client
    }

    pub async fn close(&self) {
        self.clear_cached_access().await;
        self.gw.close_cached(true).await;
        self.media_gw
            .close_cached(!self.pinned_single_gateway)
            .await;
    }

    async fn connect_lane(
        &self,
        should_wake: bool,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Gateway, MusedError> {
        // One shared auth/check up front (cached from any earlier status,
        // check, wake, or lane connect); the connect chain then only pays
        // hatch + WS, and whatever token it ends with is cached back.
        let state = self.ensure_access_state().await?;
        let (result, outcome) = connect_gateway_state(
            &self.paths,
            self.env.as_ref(),
            Some(state.clone()),
            should_wake,
            self.wake_timeout,
            on_waking,
            &self.endpoints,
        )
        .await;
        match result {
            Ok(gw) => {
                self.store_outcome_state(Some(&state), outcome.or_else(|| gw.auth_state()))
                    .await;
                Ok(gw)
            }
            Err(MusedError::Auth(_)) => {
                // Stale cached token: drop it, revalidate once (shared with
                // any parallel lane), and retry the connect exactly once.
                self.clear_cached_access_if_token(&state.token).await;
                let fresh = self.ensure_access_state().await?;
                let (retry, retry_outcome) = connect_gateway_state(
                    &self.paths,
                    self.env.as_ref(),
                    Some(fresh.clone()),
                    should_wake,
                    self.wake_timeout,
                    on_waking,
                    &self.endpoints,
                )
                .await;
                match retry {
                    Ok(gw) => {
                        self.store_outcome_state(
                            Some(&fresh),
                            retry_outcome.or_else(|| gw.auth_state()),
                        )
                        .await;
                        Ok(gw)
                    }
                    Err(e @ MusedError::VMUnavailable(_)) => {
                        // Hatch accepted the token; cache it for the next try.
                        self.store_outcome_state(Some(&fresh), retry_outcome).await;
                        Err(e)
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e @ MusedError::VMUnavailable(_)) => {
                self.store_outcome_state(Some(&state), outcome).await;
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    /// Singleflight lane access: concurrent callers share one connect;
    /// a follower that wanted auto-wake retries as its own flight when the
    /// leader (e.g. prewarm) connected without waking and found the VM asleep.
    async fn lane_gateway(
        &self,
        lane: &GatewayLane,
        stale: impl Fn(&Gateway) -> bool,
        should_wake: bool,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Arc<Gateway>, MusedError> {
        loop {
            let (flight, leader, stale_gw) = {
                let mut cached = lane.cached.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(existing) = cached.as_ref() {
                    if existing.is_alive() && !stale(existing) {
                        return Ok(Arc::clone(existing));
                    }
                }
                let stale_gw = cached.take();
                let mut slot = lane.flight.lock().unwrap_or_else(|e| e.into_inner());
                match slot.as_ref() {
                    Some(existing) => (Arc::clone(existing), false, stale_gw),
                    None => {
                        let flight = Arc::new(LaneFlight {
                            leader_should_wake: should_wake,
                            result: StdMutex::new(None),
                            done: Notify::new(),
                        });
                        *slot = Some(Arc::clone(&flight));
                        (flight, true, stale_gw)
                    }
                }
            };
            if let Some(stale) = stale_gw {
                stale.close().await;
            }
            if !leader {
                match flight.wait().await {
                    Ok(gw) => return Ok(gw),
                    Err(SharedConnectError::VMUnavailable(_))
                        if should_wake && !flight.leader_should_wake =>
                    {
                        continue;
                    }
                    Err(shared) => return Err(shared.into_error()),
                }
            }
            let guard = FlightGuard {
                lane,
                flight,
                completed: false,
            };
            let result = self
                .connect_lane(should_wake, on_waking)
                .await
                .map(Arc::new);
            if let Ok(arc) = &result {
                lane.set_cached(Arc::clone(arc));
            }
            let shared = result.map_err(|e| SharedConnectError::from(&e));
            return guard.complete(shared).map_err(|shared| shared.into_error());
        }
    }

    /// Return a live cached Control/Chat [`Gateway`], connecting lazily (and optionally waking a sleeping VM).
    pub async fn gateway(
        &self,
        auto_wake_override: Option<bool>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Arc<Gateway>, MusedError> {
        let should_wake = auto_wake_override.unwrap_or(self.auto_wake);
        self.lane_gateway(&self.gw, |_| false, should_wake, on_waking)
            .await
    }

    /// No-argument `sessions.list`, TTL-cached and singleflighted
    /// (see [`SessionsListCache`]). A fresh hit performs no RPC and
    /// does not wake/connect the VM. `timeout` bounds both the leader's
    /// RPC and a follower's wait for the shared flight.
    pub async fn sessions_list(
        &self,
        timeout: Duration,
        auto_wake_override: Option<bool>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Arc<Value>, MusedError> {
        let should_wake = auto_wake_override.unwrap_or(self.auto_wake);
        self.sessions_list_cache
            .get_or_fetch(should_wake, timeout, || async move {
                let gw = self.gateway(Some(should_wake), on_waking).await?;
                gw.request("sessions.list", None, None, None, timeout).await
            })
            .await
    }

    /// Drop any cached `sessions.list` result. Called after every
    /// successful session mutation through this client
    /// (create/delete/archive/unarchive/rename/pin/unpin).
    pub fn invalidate_sessions_list(&self) {
        self.sessions_list_cache.invalidate();
    }

    /// Whether the control/chat gateway is already connected and alive,
    /// so a `vm.health` probe through it cannot wake a sleeping VM.
    pub fn gateway_alive(&self) -> bool {
        self.gw
            .cached
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|gw| gw.is_alive()))
            .unwrap_or(false)
    }

    /// Return a live dedicated Browser/Media [`Gateway`] lane isolated from the chat/control lane.
    ///
    /// Keeps high-bandwidth RFB/noVNC duplex frames, browser control heartbeats, and lazy VM
    /// browser screenshot fetches on their own Noise-XX WebSocket so they never contend with
    /// `chat.stream`, `chat.subscribe`, or agent messaging RPCs.
    ///
    /// Proactively recycles idle media sockets with no active streams after 45s to avoid
    /// silent NAT/proxy half-open drops before a large media transfer starts.
    pub async fn media_gateway(
        &self,
        auto_wake_override: Option<bool>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Arc<Gateway>, MusedError> {
        const MEDIA_IDLE_RECONNECT_SECS: u64 = 45;
        if self.pinned_single_gateway {
            return self.gateway(auto_wake_override, on_waking).await;
        }
        let should_wake = auto_wake_override.unwrap_or(self.auto_wake);
        self.lane_gateway(
            &self.media_gw,
            |existing| {
                !existing.has_active_streams()
                    && existing.idle_duration() >= Duration::from_secs(MEDIA_IDLE_RECONNECT_SECS)
            },
            should_wake,
            on_waking,
        )
        .await
    }

    /// Close and evict the cached media gateway only if it is still the exact same `Arc`.
    pub async fn reset_media_gateway_if_same(&self, target: &Arc<Gateway>) {
        if self.pinned_single_gateway {
            return;
        }
        if let Some(gw) = self.media_gw.take_if_same(target) {
            gw.close().await;
        }
    }

    /// Download a remote file over the dedicated media lane, reconnecting and retrying once
    /// if the cached WebSocket died mid-idle (e.g., keepalive ping timeout / half-open drop).
    pub async fn download_raw_with_retry(
        &self,
        remote_path: &str,
        dest: &Path,
        max_bytes: Option<u64>,
        timeout: Duration,
        auto_wake_override: Option<bool>,
    ) -> Result<u64, MusedError> {
        let gw = self.media_gateway(auto_wake_override, None).await?;
        match gw.download_raw(remote_path, dest, max_bytes, timeout).await {
            Ok(written) => Ok(written),
            Err(err)
                if !self.pinned_single_gateway
                    && crate::gateway::is_retryable_transport_error(&err) =>
            {
                self.reset_media_gateway_if_same(&gw).await;
                let fresh = self.media_gateway(auto_wake_override, None).await?;
                fresh
                    .download_raw(remote_path, dest, max_bytes, timeout)
                    .await
            }
            Err(err) => Err(err),
        }
    }

    /// Subscribe to a live Muse NDJSON event stream (e.g. `chat.subscribe`).
    pub async fn subscribe(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<Subscription, MusedError> {
        let gw = self.gateway(None, None).await?;
        gw.subscribe(method, path_params, body, query, timeout)
            .await
    }

    // -- status, usage & wake ----------------------------------------------

    pub async fn status(&self, check_vm: bool, include_usage: bool) -> Value {
        let cfg = load_config_at(&self.paths, self.env.as_ref()).unwrap_or_default();
        let cookies_path = resolve_cookies_path(Some(&self.paths), self.env.as_ref());

        // Validate cookies ONCE and cache the resulting access_token so gateway() reuses it
        // without issuing a duplicate POST /api/auth/check round-trip.
        let (authenticated, auth_error) =
            match validate_cookies_state(&self.paths, self.env.as_ref(), &self.endpoints).await {
                Ok(state) => {
                    self.store_access_state(state).await;
                    (true, None)
                }
                Err(e) => {
                    self.clear_cached_access().await;
                    (false, Some(e.to_string()))
                }
            };

        let initial_vm_id = cfg
            .get("vm_id")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .or_else(|| auth_stored_vm_id(&cookies_path));

        // Run VM gateway probes (multiplexing vm.health, identity, and sessions.list concurrently)
        // in parallel with live subscription usage so doctor finishes in a single critical path.
        let vm_fut = async {
            if !(authenticated && check_vm) {
                return (
                    initial_vm_id.clone(),
                    "unknown".to_string(),
                    Value::Null,
                    Value::Null,
                    None,
                    None,
                );
            }
            match self.gateway(Some(false), None).await {
                Ok(gw) => {
                    let resolved_id = if !gw.vm_id().is_empty() {
                        Some(gw.vm_id().to_string())
                    } else {
                        initial_vm_id.clone()
                    };
                    let (health_res, id_res, sess_res) = tokio::join!(
                        gw.request("vm.health", None, None, None, Duration::from_secs(20)),
                        gw.request("identity", None, None, None, Duration::from_secs(6)),
                        self.sessions_list(Duration::from_secs(4), Some(false), None),
                    );
                    match health_res {
                        Ok(h) => {
                            let id_val = id_res.unwrap_or(Value::Null);
                            let tcount = sess_res.ok().map(|sess| {
                                let items = unwrap_list(&sess, &["sessions", "items"]);
                                items.iter().filter(|s| !is_archived_session(s)).count()
                            });
                            (resolved_id, "online".to_string(), h, id_val, tcount, None)
                        }
                        Err(MusedError::VMUnavailable(e)) => (
                            resolved_id,
                            "sleeping".to_string(),
                            Value::Null,
                            Value::Null,
                            None,
                            Some(e),
                        ),
                        Err(e) => (
                            resolved_id,
                            "error".to_string(),
                            Value::Null,
                            Value::Null,
                            None,
                            Some(e.to_string()),
                        ),
                    }
                }
                Err(MusedError::VMUnavailable(e)) => (
                    initial_vm_id.clone(),
                    "sleeping".to_string(),
                    Value::Null,
                    Value::Null,
                    None,
                    Some(e),
                ),
                Err(e) => (
                    initial_vm_id.clone(),
                    "error".to_string(),
                    Value::Null,
                    Value::Null,
                    None,
                    Some(e.to_string()),
                ),
            }
        };

        let usage_fut = async {
            if include_usage && authenticated {
                Some(self.usage().await)
            } else {
                None
            }
        };

        let ((vm_id, vm_status, health, identity, thread_count, vm_error), usage_opt) =
            tokio::join!(vm_fut, usage_fut);

        let disk = extract_disk_info(&health);
        let activity = extract_vm_activity(&health);
        let mut res = json!({
            "ok": authenticated && (!check_vm || vm_status == "online"),
            "authenticated": authenticated,
            "auth_error": auth_error,
            "cookies_path": cookies_path.display().to_string(),
            "vm_id": vm_id,
            "vm_status": vm_status,
            "vm_error": vm_error,
            "disk": disk,
            "activity": activity,
            "health": health,
            "identity": identity,
            "thread_count": thread_count,
        });

        if include_usage {
            match usage_opt {
                Some(Ok(u)) => {
                    res["usage"] = serde_json::to_value(u).unwrap_or(Value::Null);
                }
                Some(Err(e)) => {
                    res["usage"] = Value::Null;
                    res["usage_error"] = Value::String(e.to_string());
                }
                None => {
                    res["usage"] = Value::Null;
                }
            }
        }

        redact_sensitive_in_place(&mut res);
        res
    }

    pub async fn usage(&self) -> Result<UsageInfo, MusedError> {
        fetch_usage(self.env.as_ref(), None).await
    }

    /// Best-effort fetch of cloud VM disk usage without waking a sleeping VM.
    pub async fn disk_info_if_awake(&self) -> Option<DiskInfo> {
        let gw = self.gateway(Some(false), None).await.ok()?;
        let health = gw
            .request("vm.health", None, None, None, Duration::from_secs(5))
            .await
            .ok()?;
        extract_disk_info(&health)
    }

    /// Fetch a live 0-token Muse VM activity snapshot (`vm.health`, `sessions.list`,
    /// `subagents.status`, and `tasks.list` fetched concurrently over the gateway).
    pub async fn activity(&self, recent_limit: usize) -> Result<ActivitySnapshot, MusedError> {
        let gw = self.gateway(None, None).await?;
        let vm_id = if gw.vm_id().is_empty() {
            None
        } else {
            Some(gw.vm_id().to_string())
        };

        let (health_res, sessions_res, subagents_res, tasks_res) = tokio::join!(
            gw.request("vm.health", None, None, None, Duration::from_secs(15)),
            self.sessions_list(Duration::from_secs(15), None, None),
            gw.request(
                "subagents.status",
                None,
                None,
                None,
                Duration::from_secs(10)
            ),
            gw.request("tasks.list", None, None, None, Duration::from_secs(10)),
        );

        let health = health_res?;
        Ok(build_activity_snapshot(
            vm_id,
            &health,
            sessions_res.as_ref().ok().map(|arc| &**arc),
            subagents_res.ok().as_ref(),
            tasks_res.ok().as_ref(),
            recent_limit,
            chrono::Utc::now(),
        ))
    }

    /// Best-effort warm-up of both lanes in parallel without waking a
    /// sleeping VM, so first media use does not pay a cold connect.
    /// The lanes share one auth validation; no-op without saved cookies.
    pub async fn prewarm(&self) {
        let cookies_path = resolve_cookies_path(Some(&self.paths), self.env.as_ref());
        if !cookies_path.exists() {
            return;
        }
        if self.pinned_single_gateway {
            let _ = self.gateway(Some(false), None).await;
            return;
        }
        let _ = tokio::join!(
            self.gateway(Some(false), None),
            self.media_gateway(Some(false), None)
        );
    }

    /// Validate saved cookies against `/api/auth/check`, caching the
    /// resulting token so the next connect skips re-authentication.
    pub async fn check_auth(&self) -> (bool, Option<String>) {
        match validate_cookies_state(&self.paths, self.env.as_ref(), &self.endpoints).await {
            Ok(state) => {
                self.store_access_state(state).await;
                (true, None)
            }
            Err(e) => {
                self.clear_cached_access().await;
                (false, Some(e.to_string()))
            }
        }
    }

    pub async fn wake(
        &self,
        wait_ready: bool,
        timeout: Option<Duration>,
    ) -> Result<Value, MusedError> {
        // Thread the cached token into the wake (no repeat auth/check) and
        // cache whatever token the wake ends with for the next connect.
        let initial = self.cached_access_state().await;
        let (value, outcome) = wake_vm_state(
            &self.paths,
            self.env.as_ref(),
            wait_ready,
            timeout.unwrap_or(self.wake_timeout),
            &self.endpoints,
            initial.clone(),
        )
        .await?;
        self.store_outcome_state(initial.as_ref(), outcome).await;
        Ok(value)
    }

    // -- threads -----------------------------------------------------------

    pub async fn threads(
        &self,
        include_archived: bool,
        limit: Option<usize>,
    ) -> Result<Vec<Value>, MusedError> {
        let raw = self
            .sessions_list(Duration::from_secs(30), None, None)
            .await?;
        let mut items = unwrap_list(&raw, &["sessions", "items", "threads"]);
        if !include_archived {
            items.retain(|s| !is_archived_session(s));
        }
        if let Some(n) = limit {
            items.truncate(n);
        }
        Ok(items)
    }

    pub async fn thread_get(&self, session_id: &str) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("id".to_string(), session_id.to_string());
        gw.request(
            "sessions.get",
            Some(&params),
            None,
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn thread_create(&self, title: Option<&str>) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut start_params = json!({
            "origin": "fresh",
            "lifecycle": "persistent",
        });
        if let Some(t) = title {
            start_params["title"] = Value::String(t.to_string());
        }
        let body = json!({
            "method": "/api/session/start",
            "params": start_params,
        });
        let res = gw
            .request(
                "session.start",
                None,
                Some(&body),
                None,
                Duration::from_secs(30),
            )
            .await?;
        self.invalidate_sessions_list();
        if let Some(obj) = res.as_object() {
            if let Some(nested) = obj.get("session").and_then(|v| v.as_object()) {
                let mut merged = obj.clone();
                for (k, v) in nested {
                    merged.insert(k.clone(), v.clone());
                }
                return Ok(Value::Object(merged));
            }
        }
        Ok(res)
    }

    /// Rename a Muse thread (flat payload, no `method` wrapper).
    pub async fn thread_rename(&self, session_id: &str, title: &str) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let body = json!({
            "session_id": session_id,
            "title": title,
        });
        let res = gw
            .request(
                "session.rename",
                None,
                Some(&body),
                None,
                Duration::from_secs(30),
            )
            .await?;
        self.invalidate_sessions_list();
        Ok(res)
    }

    pub async fn thread_archive(
        &self,
        session_id: &str,
        archived: bool,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let (route, method_path) = if archived {
            ("session.archive", "/api/session/archive")
        } else {
            ("session.unarchive", "/api/session/unarchive")
        };
        let body = json!({
            "method": method_path,
            "session_id": session_id,
        });
        let res = gw
            .request(route, None, Some(&body), None, Duration::from_secs(30))
            .await?;
        self.invalidate_sessions_list();
        Ok(res)
    }

    pub async fn thread_pin(&self, session_id: &str, pinned: bool) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let (route, method_path) = if pinned {
            ("session.pin", "/api/session/pin")
        } else {
            ("session.unpin", "/api/session/unpin")
        };
        let body = json!({
            "method": method_path,
            "session_id": session_id,
        });
        let res = gw
            .request(route, None, Some(&body), None, Duration::from_secs(30))
            .await?;
        self.invalidate_sessions_list();
        Ok(res)
    }

    pub async fn thread_delete(&self, session_id: &str) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let body = json!({
            "method": "/api/session/delete",
            "session_id": session_id,
        });
        let res = gw
            .request(
                "session.delete",
                None,
                Some(&body),
                None,
                Duration::from_secs(30),
            )
            .await?;
        self.invalidate_sessions_list();
        let _ = self.projects.unbind_by_session(session_id);
        Ok(res)
    }

    // -- chat, history & feed ----------------------------------------------

    pub async fn history(
        &self,
        session_id: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Value>, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut query = vec![("limit".to_string(), limit.to_string())];
        if let Some(sid) = session_id {
            query.push(("session_id".to_string(), sid.to_string()));
        }
        let raw = gw
            .request(
                "chat.history",
                None,
                None,
                Some(&query),
                Duration::from_secs(30),
            )
            .await?;
        Ok(unwrap_list(
            &raw,
            &["chat_events", "events", "messages", "items"],
        ))
    }

    pub async fn wait_reply(
        &self,
        session_id: Option<&str>,
        baseline: i64,
        timeout: Duration,
        poll_interval: Duration,
        download_media: bool,
        download_dir: Option<&Path>,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let start = Instant::now();
        let mut last_commentary_seq = baseline;
        let mut last_commentary: Option<String> = None;
        let mut partial_text = String::new();

        // Subscribe after the baseline seq and wake on assistant/done
        // instead of polling history(50) every poll interval; history is
        // collected once per wake/safety tick as the authoritative reply
        // source. Subscribe failure/EOF falls back to the poll cadence
        // (see crate::wait_reply).
        let mut sub_body = json!({
            "after_chat_event_seq": baseline,
            "capabilities": STREAM_CAPABILITIES,
        });
        if let Some(sid) = session_id {
            sub_body["session_id"] = Value::String(sid.to_string());
        }
        let subscribe_timeout = timeout.min(Duration::from_secs(15));
        let mut waiter = ReplyWaiter::start(
            session_id,
            baseline,
            timeout,
            poll_interval,
            || false,
            gw.subscribe(
                "chat.subscribe",
                None,
                Some(&sub_body),
                None,
                subscribe_timeout,
            ),
        )
        .await;

        loop {
            let step = waiter
                .next_history(|| false, || self.history(session_id, 50))
                .await?;
            let (events, final_snapshot) = match step {
                ReplyWaitStep::History {
                    events,
                    final_snapshot,
                } => (events, final_snapshot),
                // No cancellation source on this path.
                ReplyWaitStep::Cancelled => (Vec::new(), true),
            };
            if let Some(reply) = collect_turn_reply_summary(&events, baseline) {
                waiter.close().await;
                let choices_map: HashMap<String, Vec<String>> = reply
                    .get("choices")
                    .and_then(|v| serde_json::from_value(v.clone()).ok())
                    .unwrap_or_default();
                let raw_text = reply.get("text").and_then(|v| v.as_str()).unwrap_or("");
                let rendered_text = replace_widget_tokens(raw_text, &choices_map, false);
                let mut resources = reply
                    .get("resources")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                if download_media && !resources.is_empty() {
                    let dl_dir = download_dir.unwrap_or(self.paths.download_dir.as_path());
                    resources = download_reply_resources(
                        &gw,
                        &resources,
                        session_id,
                        Some(dl_dir),
                        None,
                        self.env.as_ref(),
                    )
                    .await;
                }
                return Ok(json!({
                    "status": "completed",
                    "session_id": session_id,
                    "seq": reply["seq"],
                    "baseline": baseline,
                    "text": rendered_text,
                    "choices": choices_map,
                    "resources": resources,
                }));
            }

            if let Some((seq, text)) = latest_commentary_after(&events, last_commentary_seq) {
                last_commentary_seq = seq;
                last_commentary = Some(text);
            } else if let Some((_, partial)) = latest_streaming_reply(&events, baseline) {
                partial_text = partial;
            }

            if final_snapshot {
                waiter.close().await;
                return Ok(json!({
                    "status": "still_running",
                    "session_id": session_id,
                    "baseline": baseline,
                    "partial_text": partial_text,
                    "last_commentary": last_commentary,
                    "elapsed_seconds": start.elapsed().as_secs_f64(),
                }));
            }
        }
    }

    pub async fn send(&self, message: &str, opts: SendOptions) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let prior = self.history(opts.session_id.as_deref(), 10).await?;
        let baseline = prior
            .iter()
            .filter_map(|ev| ev.get("seq").and_then(|v| v.as_i64()))
            .max()
            .unwrap_or(0);

        // Attachments upload with bounded parallelism (MCP sends go
        // through here too). Slots are preassigned in files-then-images
        // order, so `uploaded` and prompt notes keep input order.
        // Start registration and failure recording share one gate
        // mutex: once a failure is recorded, no queued upload can
        // register a start, so nothing new begins after the first
        // recorded failure. Uploads already registered (at most
        // MEDIA_UPLOAD_CONCURRENCY = 8, including the failing one) may
        // still complete; with no remote-delete cleanup that is the
        // orphan bound on failure (raised 4 -> 8 with the bound),
        // never the whole batch. The earliest-index error is returned
        // deterministically, regardless of which upload failed first.
        let jobs: Vec<(PathBuf, String)> = opts
            .files
            .iter()
            .map(|p| (p.clone(), "file".to_string()))
            .chain(opts.images.iter().map(|p| (p.clone(), "image".to_string())))
            .collect();
        // `true` once a failure is recorded. Locked only for the
        // synchronous check-and-register / record steps, never across
        // an await; `None` slots are uploads that never attempted.
        let failed = std::sync::Mutex::new(false);
        let mut results: Vec<(usize, Option<Result<Value, MusedError>>)> =
            stream::iter(jobs.into_iter().enumerate().map(|(idx, (path, kind))| {
                let gw = &gw;
                let failed = &failed;
                async move {
                    {
                        let gate = failed.lock().unwrap_or_else(|e| e.into_inner());
                        if *gate {
                            return (idx, None);
                        }
                    }
                    let result =
                        upload_file_chunked(gw, &path, None, true)
                            .await
                            .map(|mut info| {
                                info["attachment_kind"] = Value::String(kind);
                                info
                            });
                    if result.is_err() {
                        *failed.lock().unwrap_or_else(|e| e.into_inner()) = true;
                    }
                    (idx, Some(result))
                }
            }))
            .buffer_unordered(MEDIA_UPLOAD_CONCURRENCY)
            .collect()
            .await;
        results.sort_by_key(|(idx, _)| *idx);
        let mut uploaded = Vec::with_capacity(results.len());
        let mut notes = Vec::new();
        for (_, result) in results {
            // Never-attempted slots only follow a recorded failure,
            // whose earliest-index error returns above them in order.
            let Some(result) = result else { continue };
            let info = result?;
            if let Some(rp) = info.get("remote_path").and_then(|v| v.as_str()) {
                let kind = info
                    .get("attachment_kind")
                    .and_then(|v| v.as_str())
                    .unwrap_or("file");
                notes.push(format!("[Attached {kind}: {rp}]"));
            }
            uploaded.push(info);
        }

        let prompt_text = if notes.is_empty() {
            message.to_string()
        } else if message.is_empty() {
            notes.join("\n")
        } else {
            format!("{message}\n\n{}", notes.join("\n"))
        };

        let mut body = json!({ "message": prompt_text });
        if let Some(sid) = &opts.session_id {
            body["session_id"] = Value::String(sid.clone());
        }
        gw.open_stream(
            "chat.stream",
            None,
            Some(&body),
            None,
            Duration::from_secs(15),
        )
        .await?;

        if !opts.wait || opts.timeout.is_zero() {
            return Ok(json!({
                "status": "still_running",
                "session_id": opts.session_id,
                "baseline": baseline,
                "uploaded": uploaded,
            }));
        }

        let mut res = self
            .wait_reply(
                opts.session_id.as_deref(),
                baseline,
                opts.timeout,
                opts.poll_interval,
                opts.download_media,
                opts.download_dir.as_deref(),
            )
            .await?;
        res["uploaded"] = Value::Array(uploaded);
        Ok(res)
    }

    pub async fn feed(&self, limit: Option<usize>) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut query = Vec::new();
        if let Some(n) = limit {
            query.push(("limit".to_string(), n.to_string()));
        }
        let q = if query.is_empty() {
            None
        } else {
            Some(query.as_slice())
        };
        gw.request("feed.list", None, None, q, Duration::from_secs(30))
            .await
    }

    // -- memory ------------------------------------------------------------

    pub async fn memory_search(
        &self,
        query: &str,
        limit: Option<usize>,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut body = json!({ "query": query });
        if let Some(n) = limit {
            body["limit"] = json!(n);
        }
        gw.request(
            "memory.search",
            None,
            Some(&body),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn memory_get(
        &self,
        path: &str,
        start_line: Option<usize>,
        end_line: Option<usize>,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut body = json!({ "path": path });
        if let Some(s) = start_line {
            body["start_line"] = json!(s);
        }
        if let Some(e) = end_line {
            body["end_line"] = json!(e);
        }
        gw.request(
            "memory.get",
            None,
            Some(&body),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    // -- scheduled tasks ---------------------------------------------------

    pub async fn tasks(&self) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        gw.request("tasks.list", None, None, None, Duration::from_secs(30))
            .await
    }

    pub async fn task_runs(
        &self,
        job_id: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut query = Vec::new();
        if let Some(id) = job_id {
            query.push(("job_id".to_string(), id.to_string()));
        }
        if let Some(n) = limit {
            query.push(("limit".to_string(), n.to_string()));
        }
        let q = if query.is_empty() {
            None
        } else {
            Some(query.as_slice())
        };
        gw.request("tasks.runs", None, None, q, Duration::from_secs(30))
            .await
    }

    pub async fn task_delete(&self, job_id: &str) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("job_id".to_string(), job_id.to_string());
        gw.request(
            "tasks.delete",
            Some(&params),
            None,
            None,
            Duration::from_secs(30),
        )
        .await
    }

    // -- Sentinel egress permissions & approvals ---------------------------

    pub async fn permissions_list(&self) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        gw.request(
            "egress.permissions",
            None,
            None,
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn permissions_approvals(&self, include_history: bool) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let route = if include_history {
            "egress.approval.history"
        } else {
            "egress.approvals"
        };
        gw.request(route, None, None, None, Duration::from_secs(30))
            .await
    }

    pub async fn permissions_decide(
        &self,
        approval_id: &str,
        decision: &str,
        scope: Option<&str>,
        note: Option<&str>,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("approval_id".to_string(), approval_id.to_string());
        let mut body = json!({ "decision": decision });
        if let Some(s) = scope {
            body["scope"] = Value::String(s.to_string());
        }
        if let Some(n) = note {
            body["note"] = Value::String(n.to_string());
        }
        gw.request(
            "egress.approval.decide",
            Some(&params),
            Some(&body),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn permissions_revoke(
        &self,
        rule_id: Option<&str>,
        domain: Option<&str>,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let mut body = Map::new();
        if let Some(r) = rule_id {
            body.insert("rule_id".into(), Value::String(r.to_string()));
        }
        if let Some(d) = domain {
            body.insert("domain".into(), Value::String(d.to_string()));
        }
        gw.request(
            "egress.permissions.revoke",
            None,
            Some(&Value::Object(body)),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn permissions_reset(&self) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        gw.request(
            "egress.permissions.reset",
            None,
            Some(&json!({})),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    // -- files, upload & download ------------------------------------------

    pub async fn files(&self, path: &str) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        gw.request(
            "fs.list",
            None,
            Some(&json!({ "path": path })),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn upload(
        &self,
        local_path: &Path,
        remote_path: Option<&str>,
        overwrite: bool,
    ) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        upload_file_chunked(&gw, local_path, remote_path, overwrite).await
    }

    pub async fn download(
        &self,
        remote_path: &str,
        dest_path: Option<&Path>,
        max_bytes: Option<u64>,
    ) -> Result<Value, MusedError> {
        let norm = normalize_remote_path(remote_path)?;
        let target = match dest_path {
            Some(p) => p.to_path_buf(),
            None => {
                let dl_dir =
                    download_dir_for(Some(&self.paths.download_dir), None, self.env.as_ref());
                fs::create_dir_all(&dl_dir)?;
                let fname = norm.rsplit('/').next().unwrap_or("download.bin");
                let mut cand = dl_dir.join(fname);
                if cand.exists() {
                    let stem = cand
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or("download")
                        .to_string();
                    let ext = cand
                        .extension()
                        .and_then(|e| e.to_str())
                        .map(|e| format!(".{e}"))
                        .unwrap_or_default();
                    for idx in 1..1000 {
                        let alt = dl_dir.join(format!("{stem}-{idx}{ext}"));
                        if !alt.exists() {
                            cand = alt;
                            break;
                        }
                    }
                }
                cand
            }
        };

        let written = self
            .download_raw_with_retry(&norm, &target, max_bytes, Duration::from_secs(120), None)
            .await?;
        Ok(json!({
            "ok": true,
            "remote_path": norm,
            "local_path": target.display().to_string(),
            "size_bytes": written,
        }))
    }

    // -- config & model ----------------------------------------------------

    pub async fn model_get(&self) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        gw.request("model.get", None, None, None, Duration::from_secs(30))
            .await
    }

    pub async fn config_get(&self) -> Result<Value, MusedError> {
        let gw = self.gateway(None, None).await?;
        let model = gw
            .request("model.get", None, None, None, Duration::from_secs(30))
            .await;
        let config = gw
            .request("config.get", None, None, None, Duration::from_secs(30))
            .await;
        match (model, config) {
            (Err(e), Err(_)) => Err(e),
            (m, c) => Ok(json!({
                "model": m.ok(),
                "config": c.ok(),
            })),
        }
    }

    pub async fn config_update(
        &self,
        model: Option<&str>,
        thought_level: Option<&str>,
        config_patch: Option<&Value>,
    ) -> Result<Value, MusedError> {
        if model.is_none() && thought_level.is_none() && config_patch.is_none() {
            return Err(MusedError::Validation(
                "provide at least one of model, thought_level, or config_patch".into(),
            ));
        }
        let gw = self.gateway(None, None).await?;
        let mut model_res = Value::Null;
        let mut config_res = Value::Null;

        if model.is_some() || thought_level.is_some() {
            let mut body = Map::new();
            if let Some(m) = model {
                body.insert("model".into(), Value::String(m.to_string()));
            }
            if let Some(tl) = thought_level {
                body.insert("thought_level".into(), Value::String(tl.to_string()));
            }
            model_res = gw
                .request(
                    "model.set",
                    None,
                    Some(&Value::Object(body)),
                    None,
                    Duration::from_secs(30),
                )
                .await?;
        }

        if let Some(patch) = config_patch {
            config_res = gw
                .request(
                    "config.update",
                    None,
                    Some(patch),
                    None,
                    Duration::from_secs(30),
                )
                .await?;
        }

        Ok(json!({
            "ok": true,
            "model": model_res,
            "config": config_res,
        }))
    }

    // -- browser task live control & websockify stream (dedicated media lane) -

    pub async fn browser_task_get(&self, task_id: &str) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        gw.request(
            "browser_task.get",
            Some(&params),
            None,
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn browser_task_present(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        let body = match viewer {
            Some(v) if !v.is_null() => json!({ "viewer": v }),
            _ => json!({}),
        };
        gw.request(
            "browser_task.present",
            Some(&params),
            Some(&body),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn browser_task_takeover(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        let body = match viewer {
            Some(v) if !v.is_null() => json!({ "viewer": v }),
            _ => json!({}),
        };
        gw.request(
            "browser_task.takeover",
            Some(&params),
            Some(&body),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn browser_task_heartbeat(&self, task_id: &str) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        gw.request(
            "browser_task.heartbeat",
            Some(&params),
            Some(&json!({})),
            None,
            Duration::from_secs(20),
        )
        .await
    }

    pub async fn browser_task_release(
        &self,
        task_id: &str,
        takeover_id: Option<&str>,
    ) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        let body = match takeover_id.map(str::trim).filter(|s| !s.is_empty()) {
            Some(tid) => json!({ "takeover_id": tid }),
            None => json!({}),
        };
        gw.request(
            "browser_task.release",
            Some(&params),
            Some(&body),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn browser_task_stop(&self, task_id: &str) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        gw.request(
            "browser_task.stop",
            Some(&params),
            Some(&json!({})),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn browser_task_close(&self, task_id: &str) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        gw.request(
            "browser_task.close",
            Some(&params),
            Some(&json!({})),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    pub async fn browser_task_viewer(
        &self,
        task_id: &str,
        viewer: &Value,
    ) -> Result<Value, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        let body = json!({ "viewer": viewer });
        gw.request(
            "browser_task.viewer",
            Some(&params),
            Some(&body),
            None,
            Duration::from_secs(20),
        )
        .await
    }

    pub async fn browser_stream_attach(&self, task_id: &str) -> Result<DuplexStream, MusedError> {
        let task_id = task_id.trim();
        if task_id.is_empty() {
            return Err(MusedError::Validation("task_id must not be empty".into()));
        }
        let gw = self.media_gateway(None, None).await?;
        let mut params = HashMap::new();
        params.insert("task_id".to_string(), task_id.to_string());
        gw.open_duplex_stream(
            "browser_stream.attach",
            Some(&params),
            None,
            Duration::from_secs(30),
        )
        .await
    }

    // -- raw route ---------------------------------------------------------

    pub async fn raw(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
        redact: bool,
    ) -> Result<Value, MusedError> {
        if !routes().contains_key(method) {
            return Err(MusedError::Validation(format!(
                "Unknown Muse route: {method:?}"
            )));
        }
        // The exact no-argument list shares the TTL/singleflight cache;
        // any parameterized variant bypasses it untouched.
        if method == "sessions.list"
            && path_params.is_none_or(|p| p.is_empty())
            && body.is_none()
            && query.is_none_or(|q| q.is_empty())
        {
            let res = self.sessions_list(timeout, None, None).await?;
            return Ok(if redact {
                redact_sensitive(&res)
            } else {
                (*res).clone()
            });
        }
        let gw = self.gateway(None, None).await?;
        let mut res = gw
            .request(method, path_params, body, query, timeout)
            .await?;
        if matches!(
            method,
            "session.start"
                | "session.delete"
                | "session.archive"
                | "session.unarchive"
                | "session.rename"
                | "session.pin"
                | "session.unpin"
        ) {
            self.invalidate_sessions_list();
        }
        if redact {
            redact_sensitive_in_place(&mut res);
        }
        Ok(res)
    }
}

#[cfg(test)]
mod redact_tests {
    use super::*;

    /// Verbatim pre-optimization key check, kept as the differential
    /// reference: the fast path must agree with it on every key, so the
    /// speedup can never silently un-redact a credential field.
    fn is_sensitive_key_reference(key: &str) -> bool {
        let normalized = camel_split_re()
            .replace_all(key.trim(), "${1}_${2}")
            .to_ascii_lowercase();
        if normalized.is_empty() || NON_CREDENTIAL_TOKEN_KEYS.contains(&normalized.as_str()) {
            return false;
        }
        if matches!(
            normalized.as_str(),
            "token"
                | "secret"
                | "cookie"
                | "cookies"
                | "set-cookie"
                | "password"
                | "passwd"
                | "authorization"
                | "auth"
                | "credential"
                | "credentials"
                | "jwt"
                | "signature"
                | "otp"
                | "api_key"
                | "apikey"
                | "x-api-key"
                | "private_key"
                | "secret_key"
                | "access_token"
                | "refresh_token"
                | "client_secret"
                | "hatch_sess"
        ) {
            return true;
        }
        if normalized.contains("secret")
            || normalized.contains("cookie")
            || normalized.contains("password")
            || normalized.contains("passwd")
            || normalized.contains("authorization")
            || normalized.contains("api_key")
            || normalized.contains("apikey")
            || normalized.contains("private_key")
            || normalized.contains("hatch_sess")
        {
            return true;
        }
        if normalized.ends_with("_token")
            || normalized.ends_with("-token")
            || normalized.starts_with("token_")
        {
            return true;
        }
        sensitive_key_re().is_match(&normalized)
    }

    fn redact_reference(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut out = Map::with_capacity(map.len());
                for (k, v) in map {
                    if is_sensitive_key_reference(k) {
                        out.insert(k.clone(), Value::String("[REDACTED]".to_string()));
                    } else {
                        out.insert(k.clone(), redact_reference(v));
                    }
                }
                Value::Object(out)
            }
            Value::Array(arr) => Value::Array(arr.iter().map(redact_reference).collect()),
            other => other.clone(),
        }
    }

    fn corpus() -> Vec<String> {
        let words = [
            "token",
            "secret",
            "cookie",
            "cookies",
            "password",
            "passwd",
            "authorization",
            "auth",
            "api",
            "key",
            "apikey",
            "api_key",
            "api-key",
            "private",
            "client",
            "session",
            "bearer",
            "credential",
            "credentials",
            "jwt",
            "signature",
            "otp",
            "hatch_sess",
            "hatch",
            "sess",
            "access",
            "refresh",
            "count",
            "path",
            "name",
            "value",
            "x",
            "monkey",
            "author",
            "public",
            "page",
            "next",
            "continuation",
        ];
        let seps = ["", "_", "-", ".", " ", "/"];
        let mut keys: Vec<String> = Vec::new();
        for w in words {
            keys.push(w.to_string());
            keys.push(w.to_ascii_uppercase());
            for sep in seps {
                keys.push(format!("x{sep}{w}"));
                keys.push(format!("{w}{sep}x"));
                keys.push(format!("x{sep}{w}{sep}y"));
                keys.push(format!("my{sep}{w}{sep}count"));
            }
            for other in words {
                keys.push(format!("{w}_{other}"));
                keys.push(format!("{w}-{other}"));
                keys.push(format!("{w}.{other}"));
                // camelCase join
                let mut camel = w.to_string();
                let mut chars = other.chars();
                if let Some(first) = chars.next() {
                    camel.extend(first.to_uppercase());
                    camel.push_str(chars.as_str());
                }
                keys.push(camel);
            }
        }
        keys.extend(
            [
                "",
                " ",
                "  token  ",
                "\ttoken\n",
                "OTPCode",
                "otpcode",
                "myOTP",
                "aBC",
                "ABc",
                "a1B2C",
                "api.key",
                "hatchsess",
                "token count",
                "my token",
                "set-cookie",
                "x-api-key",
                "sessionkey",
                "privatekey",
                "clientsecret",
                "tokenCount",
                "cookiesPath",
                "authOk",
                "t\u{f6}k\u{e9}n",
                "\u{17f}ecret",
                "\u{212a}ey",
                "caf\u{e9}_token",
                "\u{a0}token\u{a0}",
            ]
            .iter()
            .map(|s| s.to_string()),
        );
        keys.push(format!("{}_token", "a".repeat(100)));
        keys.push(format!("{}token", "a".repeat(100)));
        keys.push(format!("{}Token", "a".repeat(100)));
        keys.push(format!("token_{}", "b".repeat(120)));
        keys
    }

    #[test]
    fn sensitive_key_fast_path_matches_reference_on_corpus() {
        let keys = corpus();
        assert!(keys.len() > 5_000, "corpus too small: {}", keys.len());
        for key in &keys {
            assert_eq!(
                is_sensitive_key(key),
                is_sensitive_key_reference(key),
                "key {key:?}"
            );
        }
    }

    #[test]
    fn sensitive_key_explicit_expectations() {
        for key in [
            "access_token",
            "accessToken",
            "apiKey",
            "x-api-key",
            "client_secret",
            "clientSecret",
            "sessionKey",
            "sessionkey",
            "private-key",
            "privatekey",
            "my.bearer",
            "bearer",
            "jwt_value",
            "myOTP",
            "otp_code",
            "credentials_file",
            "signatureValue",
            "hatch_sess",
            "set-cookie",
            "my_cookie_count",
            "token_foo",
            "foo.token",
            "token-foo",
            "foo_token_bar",
            "auth",
            "authorizationHeader",
            "passwordHash",
            "secret_key",
            "mySecret",
            "cookieJar",
            "secretive",
        ] {
            assert!(is_sensitive_key(key), "{key} must redact");
        }
        for key in [
            "token_count",
            "tokenCount",
            "page_token",
            "next_page_token",
            "cookies_path",
            "cookie_count",
            "auth_ok",
            "auth_error",
            "author",
            "authority",
            "tokenx",
            "xtoken",
            "mytoken",
            "bearerx",
            "xbearer",
            "jwtvalue",
            "OTPCode",
            "otpcode",
            "api.key",
            "hatchsess",
            "session",
            "key",
            "public_key",
            "monkey",
            "keyboard",
            "",
            " ",
            "name",
            "token count",
            "my token",
        ] {
            assert!(!is_sensitive_key(key), "{key} must stay visible");
        }
    }

    #[test]
    fn redact_in_place_matches_reference_on_corpus() {
        let items: Vec<Value> = corpus()
            .into_iter()
            .map(|key| {
                let mut map = Map::new();
                map.insert(
                    key,
                    json!({ "nested_token": "v", "safe": [1, { "password": "p" }] }),
                );
                Value::Object(map)
            })
            .collect();
        let input = json!({ "items": items, "access_token": "x", "token_count": 3 });
        let expected = redact_reference(&input);
        assert_eq!(redact_sensitive(&input), expected);
        let mut owned = input.clone();
        redact_sensitive_in_place(&mut owned);
        assert_eq!(owned, expected);
        // Idempotent: a second pass changes nothing.
        redact_sensitive_in_place(&mut owned);
        assert_eq!(owned, expected);
    }

    #[test]
    fn has_sensitive_keys_agrees_with_redaction() {
        for value in [
            json!({"ok": true, "items": [{"name": "a"}, {"token_count": 3}]}),
            json!({"access_token": "x"}),
            json!([{"nested": {"cookie": "y"}}]),
            json!("plain"),
            json!(42),
            json!(null),
        ] {
            assert_eq!(
                has_sensitive_keys(&value),
                redact_sensitive(&value) != value,
                "{value}"
            );
        }
    }
}

#[cfg(test)]
mod sessions_list_cache_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn counting_fetch(
        counter: &Arc<AtomicUsize>,
    ) -> impl Fn() -> std::future::Ready<Result<Value, MusedError>> + '_ {
        move || {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            std::future::ready(Ok(
                json!({ "sessions": [{ "session_id": format!("s{n}") }] }),
            ))
        }
    }

    #[tokio::test]
    async fn repeat_hit_is_identical_arc_and_stale_within_ttl() {
        let cache = SessionsListCache::new(Duration::from_secs(3));
        let counter = Arc::new(AtomicUsize::new(0));
        let fetch = counting_fetch(&counter);
        let first = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap();
        let second = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(*first, *second);
        assert_eq!(counter.load(Ordering::SeqCst), 1, "one fetch, then hits");
    }

    #[tokio::test]
    async fn expiry_and_invalidate_refetch() {
        let cache = SessionsListCache::new(Duration::from_millis(30));
        let counter = Arc::new(AtomicUsize::new(0));
        let fetch = counting_fetch(&counter);
        let first = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(45)).await;
        let second = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        assert_ne!(*first, *second);
        cache.invalidate();
        let third = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap();
        assert_ne!(*second, *third);
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn errors_are_not_cached_and_retry_succeeds() {
        let cache = SessionsListCache::new(Duration::from_secs(3));
        let counter = Arc::new(AtomicUsize::new(0));
        let fetch = {
            let counter = Arc::clone(&counter);
            move || {
                let counter = Arc::clone(&counter);
                async move {
                    if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                        Err(MusedError::Gateway {
                            status: 500,
                            payload: json!({ "error": "boom" }),
                        })
                    } else {
                        Ok(json!({ "sessions": [] }))
                    }
                }
            }
        };
        let err = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap_err();
        assert!(matches!(err, MusedError::Gateway { status: 500, .. }));
        let ok = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap();
        assert_eq!(*ok, json!({ "sessions": [] }));
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_callers_share_one_fetch() {
        let cache = Arc::new(SessionsListCache::new(Duration::from_secs(3)));
        let counter = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let cache = Arc::clone(&cache);
            let counter = Arc::clone(&counter);
            tasks.push(tokio::spawn(async move {
                cache
                    .get_or_fetch(false, Duration::from_secs(5), move || {
                        let counter = Arc::clone(&counter);
                        async move {
                            counter.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Ok(json!({ "sessions": [{ "session_id": "only" }] }))
                        }
                    })
                    .await
                    .unwrap()
            }));
        }
        let mut results = Vec::new();
        for task in tasks {
            results.push(task.await.unwrap());
        }
        assert_eq!(counter.load(Ordering::SeqCst), 1);
        assert!(results.iter().all(|r| Arc::ptr_eq(r, &results[0])));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn invalidate_during_flight_forces_fresh_fetch_for_new_callers() {
        let cache = Arc::new(SessionsListCache::new(Duration::from_secs(3)));
        let counter = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let make_fetch =
            |counter: Arc<AtomicUsize>, started: Arc<AtomicBool>, release: Arc<Notify>| {
                move || {
                    let counter = Arc::clone(&counter);
                    let started = Arc::clone(&started);
                    let release = Arc::clone(&release);
                    async move {
                        let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            started.store(true, Ordering::SeqCst);
                            release.notified().await;
                        }
                        Ok(json!({ "sessions": [{ "session_id": format!("s{n}") }] }))
                    }
                }
            };
        let leader = {
            let cache = Arc::clone(&cache);
            let fetch = make_fetch(
                Arc::clone(&counter),
                Arc::clone(&started),
                Arc::clone(&release),
            );
            tokio::spawn(async move {
                cache
                    .get_or_fetch(false, Duration::from_secs(5), fetch)
                    .await
                    .unwrap()
            })
        };
        while !started.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // Mutation lands while the pre-mutation fetch is in flight.
        cache.invalidate();
        let newcomer = {
            let cache = Arc::clone(&cache);
            let fetch = make_fetch(
                Arc::clone(&counter),
                Arc::clone(&started),
                Arc::clone(&release),
            );
            tokio::spawn(async move {
                cache
                    .get_or_fetch(false, Duration::from_secs(5), fetch)
                    .await
                    .unwrap()
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        release.notify_waiters();
        let leader_value = leader.await.unwrap();
        let newcomer_value = newcomer.await.unwrap();
        assert_eq!(
            leader_value["sessions"][0]["session_id"],
            json!("s1"),
            "leader keeps its pre-mutation result"
        );
        assert_eq!(
            newcomer_value["sessions"][0]["session_id"],
            json!("s2"),
            "post-invalidation caller must not join the stale flight"
        );
        assert_eq!(counter.load(Ordering::SeqCst), 2);
        // And the fresh value is what got cached.
        let fetch = counting_fetch(&counter);
        let cached = cache
            .get_or_fetch(false, Duration::from_secs(1), &fetch)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&cached, &newcomer_value));
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn wake_follower_retries_after_no_wake_leader_finds_vm_asleep() {
        let cache = Arc::new(SessionsListCache::new(Duration::from_secs(3)));
        let counter = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let make_fetch =
            |counter: Arc<AtomicUsize>, started: Arc<AtomicBool>, release: Arc<Notify>| {
                move || {
                    let counter = Arc::clone(&counter);
                    let started = Arc::clone(&started);
                    let release = Arc::clone(&release);
                    async move {
                        let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            started.store(true, Ordering::SeqCst);
                            release.notified().await;
                            Err(MusedError::VMUnavailable("sleeping".into()))
                        } else {
                            Ok(json!({ "sessions": [] }))
                        }
                    }
                }
            };
        let leader = {
            let cache = Arc::clone(&cache);
            let fetch = make_fetch(
                Arc::clone(&counter),
                Arc::clone(&started),
                Arc::clone(&release),
            );
            tokio::spawn(async move {
                cache
                    .get_or_fetch(false, Duration::from_secs(5), fetch)
                    .await
            })
        };
        while !started.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let follower = {
            let cache = Arc::clone(&cache);
            let fetch = make_fetch(
                Arc::clone(&counter),
                Arc::clone(&started),
                Arc::clone(&release),
            );
            tokio::spawn(async move {
                cache
                    .get_or_fetch(true, Duration::from_secs(5), fetch)
                    .await
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        release.notify_waiters();
        assert!(matches!(
            leader.await.unwrap(),
            Err(MusedError::VMUnavailable(_))
        ));
        assert!(follower.await.unwrap().is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn follower_timeout_does_not_cancel_leader_or_poison_cache() {
        let cache = Arc::new(SessionsListCache::new(Duration::from_secs(3)));
        let counter = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(Notify::new());
        let make_fetch =
            |counter: Arc<AtomicUsize>, started: Arc<AtomicBool>, release: Arc<Notify>| {
                move || {
                    let counter = Arc::clone(&counter);
                    let started = Arc::clone(&started);
                    let release = Arc::clone(&release);
                    async move {
                        counter.fetch_add(1, Ordering::SeqCst);
                        started.store(true, Ordering::SeqCst);
                        release.notified().await;
                        Ok(json!({ "sessions": [] }))
                    }
                }
            };
        let leader = {
            let cache = Arc::clone(&cache);
            let fetch = make_fetch(
                Arc::clone(&counter),
                Arc::clone(&started),
                Arc::clone(&release),
            );
            tokio::spawn(async move {
                cache
                    .get_or_fetch(false, Duration::from_secs(5), fetch)
                    .await
            })
        };
        while !started.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let impatient = cache
            .get_or_fetch(
                false,
                Duration::from_millis(20),
                make_fetch(
                    Arc::clone(&counter),
                    Arc::clone(&started),
                    Arc::clone(&release),
                ),
            )
            .await;
        assert!(matches!(impatient, Err(MusedError::Timeout(_))));
        release.notify_waiters();
        assert!(leader.await.unwrap().is_ok());
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}
