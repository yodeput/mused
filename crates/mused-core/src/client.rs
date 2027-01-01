//! Unified high-level `MuseClient` facade shared by CLI, MCP, and ACP layers.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use regex::Regex;
use serde_json::{json, Map, Value};
use tokio::sync::Mutex;

use crate::activity::{build_activity_snapshot, extract_vm_activity, ActivitySnapshot};
use crate::auth::{
    auth_stored_vm_id, connect_gateway_with_token_and_endpoints,
    validate_cookies_with_token_and_endpoints, wake_vm_with_endpoints,
};
use crate::config::{load_config_at, resolve_cookies_path, resolve_paths, EnvMap, MusedPaths};
use crate::error::MusedError;
use crate::gateway::{DuplexStream, Gateway, GatewayEndpoints, Subscription};
use crate::media::{
    collect_turn_reply, download_dir_for, download_reply_resources, latest_commentary_after,
    latest_streaming_reply, normalize_remote_path, replace_widget_tokens, upload_file_chunked,
    STREAM_CAPABILITIES,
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

fn is_sensitive_key(key: &str) -> bool {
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

/// Recursively redact credential-like keys in nested JSON objects and arrays.
pub fn redact_sensitive(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                if is_sensitive_key(k) {
                    out.insert(k.clone(), Value::String("[REDACTED]".to_string()));
                } else {
                    out.insert(k.clone(), redact_sensitive(v));
                }
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(redact_sensitive).collect()),
        other => other.clone(),
    }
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

pub struct MuseClient {
    pub env: Option<EnvMap>,
    pub paths: MusedPaths,
    pub auto_wake: bool,
    pub wake_timeout: Duration,
    pub projects: ProjectStore,
    gw: Mutex<Option<Arc<Gateway>>>,
    media_gw: Mutex<Option<Arc<Gateway>>>,
    cached_access_token: Mutex<Option<(String, Instant)>>,
    endpoints: GatewayEndpoints,
    pinned_single_gateway: bool,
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
            gw: Mutex::new(None),
            media_gw: Mutex::new(None),
            cached_access_token: Mutex::new(None),
            endpoints: GatewayEndpoints::default(),
            pinned_single_gateway: false,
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

    async fn get_cached_access_token(&self) -> Option<String> {
        let guard = self.cached_access_token.lock().await;
        guard
            .as_ref()
            .filter(|(_, ts)| ts.elapsed() < ACCESS_TOKEN_CACHE_TTL)
            .map(|(tok, _)| tok.clone())
    }

    async fn store_cached_access_token(&self, token: String) {
        *self.cached_access_token.lock().await = Some((token, Instant::now()));
    }

    async fn clear_cached_access_token(&self) {
        *self.cached_access_token.lock().await = None;
    }

    /// Construct a `MuseClient` pre-bound to an existing [`Gateway`] (useful for tests).
    pub fn with_gateway(env: Option<EnvMap>, gw: Arc<Gateway>) -> Self {
        let mut client = Self::new(env, false, Duration::from_secs(60));
        *client.gw.blocking_lock() = Some(Arc::clone(&gw));
        *client.media_gw.blocking_lock() = Some(gw);
        client.pinned_single_gateway = true;
        client
    }

    pub async fn close(&self) {
        self.clear_cached_access_token().await;
        let existing_gw = { self.gw.lock().await.take() };
        let existing_media = { self.media_gw.lock().await.take() };
        if let Some(gw) = existing_gw {
            gw.close().await;
        }
        if let Some(mgw) = existing_media {
            if !self.pinned_single_gateway {
                mgw.close().await;
            }
        }
    }

    async fn connect_lane(
        &self,
        should_wake: bool,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Gateway, MusedError> {
        let cached_tok = self.get_cached_access_token().await;
        match connect_gateway_with_token_and_endpoints(
            &self.paths,
            self.env.as_ref(),
            cached_tok.as_deref(),
            should_wake,
            self.wake_timeout,
            on_waking,
            &self.endpoints,
        )
        .await
        {
            Ok(gw) => Ok(gw),
            Err(MusedError::Auth(_)) if cached_tok.is_some() => {
                self.clear_cached_access_token().await;
                connect_gateway_with_token_and_endpoints(
                    &self.paths,
                    self.env.as_ref(),
                    None,
                    should_wake,
                    self.wake_timeout,
                    on_waking,
                    &self.endpoints,
                )
                .await
            }
            Err(e) => Err(e),
        }
    }

    /// Return a live cached Control/Chat [`Gateway`], connecting lazily (and optionally waking a sleeping VM).
    pub async fn gateway(
        &self,
        auto_wake_override: Option<bool>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Arc<Gateway>, MusedError> {
        let mut guard = self.gw.lock().await;
        if let Some(existing) = guard.as_ref() {
            if existing.is_alive() {
                return Ok(Arc::clone(existing));
            }
            if let Some(stale) = guard.take() {
                stale.close().await;
            }
        }
        let should_wake = auto_wake_override.unwrap_or(self.auto_wake);
        let connected = self.connect_lane(should_wake, on_waking).await?;
        let arc = Arc::new(connected);
        *guard = Some(Arc::clone(&arc));
        Ok(arc)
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
        let mut guard = self.media_gw.lock().await;
        if let Some(existing) = guard.as_ref() {
            let idle_stale = !existing.has_active_streams()
                && existing.idle_duration() >= Duration::from_secs(MEDIA_IDLE_RECONNECT_SECS);
            if existing.is_alive() && !idle_stale {
                return Ok(Arc::clone(existing));
            }
            if let Some(stale) = guard.take() {
                stale.close().await;
            }
        }
        let should_wake = auto_wake_override.unwrap_or(self.auto_wake);
        let connected = self.connect_lane(should_wake, on_waking).await?;
        let arc = Arc::new(connected);
        *guard = Some(Arc::clone(&arc));
        Ok(arc)
    }

    /// Close and evict the cached media gateway only if it is still the exact same `Arc`.
    pub async fn reset_media_gateway_if_same(&self, target: &Arc<Gateway>) {
        if self.pinned_single_gateway {
            return;
        }
        let stale = {
            let mut guard = self.media_gw.lock().await;
            if guard
                .as_ref()
                .map(|cur| Arc::ptr_eq(cur, target))
                .unwrap_or(false)
            {
                guard.take()
            } else {
                None
            }
        };
        if let Some(gw) = stale {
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
        let (authenticated, auth_error) = match validate_cookies_with_token_and_endpoints(
            &self.paths,
            self.env.as_ref(),
            &self.endpoints,
        )
        .await
        {
            Ok(tok) => {
                self.store_cached_access_token(tok).await;
                (true, None)
            }
            Err(e) => {
                self.clear_cached_access_token().await;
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
                        gw.request("sessions.list", None, None, None, Duration::from_secs(4)),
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

        redact_sensitive(&res)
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
            gw.request("sessions.list", None, None, None, Duration::from_secs(15)),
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
            sessions_res.ok().as_ref(),
            subagents_res.ok().as_ref(),
            tasks_res.ok().as_ref(),
            recent_limit,
            chrono::Utc::now(),
        ))
    }

    /// Best-effort warm-up of the control/chat lane without waking a
    /// sleeping VM. No-op when no cookies are saved yet.
    pub async fn prewarm(&self) {
        let cookies_path = resolve_cookies_path(Some(&self.paths), self.env.as_ref());
        if cookies_path.exists() {
            let _ = self.gateway(Some(false), None).await;
        }
    }

    /// Validate saved cookies against `/api/auth/check`.
    pub async fn check_auth(&self) -> (bool, Option<String>) {
        match validate_cookies_with_token_and_endpoints(
            &self.paths,
            self.env.as_ref(),
            &self.endpoints,
        )
        .await
        {
            Ok(_) => (true, None),
            Err(e) => (false, Some(e.to_string())),
        }
    }

    pub async fn wake(
        &self,
        wait_ready: bool,
        timeout: Option<Duration>,
    ) -> Result<Value, MusedError> {
        wake_vm_with_endpoints(
            &self.paths,
            self.env.as_ref(),
            wait_ready,
            timeout.unwrap_or(self.wake_timeout),
            &self.endpoints,
        )
        .await
    }

    // -- threads -----------------------------------------------------------

    pub async fn threads(
        &self,
        include_archived: bool,
        limit: Option<usize>,
    ) -> Result<Vec<Value>, MusedError> {
        let gw = self.gateway(None, None).await?;
        let raw = gw
            .request("sessions.list", None, None, None, Duration::from_secs(30))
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
        gw.request(
            "session.rename",
            None,
            Some(&body),
            None,
            Duration::from_secs(30),
        )
        .await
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
        gw.request(route, None, Some(&body), None, Duration::from_secs(30))
            .await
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
        gw.request(route, None, Some(&body), None, Duration::from_secs(30))
            .await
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
            if let Some(reply) = collect_turn_reply(&events, baseline) {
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

        let mut uploaded = Vec::new();
        let mut notes = Vec::new();
        for p in &opts.files {
            let mut info = upload_file_chunked(&gw, p, None, true).await?;
            info["attachment_kind"] = Value::String("file".to_string());
            if let Some(rp) = info.get("remote_path").and_then(|v| v.as_str()) {
                notes.push(format!("[Attached file: {rp}]"));
            }
            uploaded.push(info);
        }
        for p in &opts.images {
            let mut info = upload_file_chunked(&gw, p, None, true).await?;
            info["attachment_kind"] = Value::String("image".to_string());
            if let Some(rp) = info.get("remote_path").and_then(|v| v.as_str()) {
                notes.push(format!("[Attached image: {rp}]"));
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
        let gw = self.gateway(None, None).await?;
        let res = gw
            .request(method, path_params, body, query, timeout)
            .await?;
        Ok(if redact { redact_sensitive(&res) } else { res })
    }
}
