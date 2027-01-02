//! `MuseACPAgent` coordinator and bidirectional newline-delimited stdio JSON-RPC runner.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::sync::{mpsc, oneshot, watch, Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use mused_core::auth::{login_via_cdp, spawn_cookie_keepalive, CdpLoginOptions};
use mused_core::config::{env_int, load_config_at, EnvMap, MusedPaths};
use mused_core::media::{
    download_dir_for, event_text_ref, extract_history_events_owned, extract_widget_choices,
    format_size, is_commentary_payload, is_main_stream_surface, normalize_remote_path,
    parse_resources, replace_widget_tokens, resources_maybe_present, upload_bytes_chunked,
    widget_choices_maybe_present, ChoiceQuestion, DEFAULT_UPLOAD_CHUNK_BYTES,
    NO_WIDGET_INSTRUCTIONS,
};
use mused_core::skills::sync_skills_to_vm;
use mused_core::usage::UsageInfo;
use mused_core::workspace::{is_sensitive_root, push_cwd_to_vm, WorkspaceStateStore};
use mused_core::{MuseClient, MusedError, VERSION};

use crate::context::{
    compute_context_from_history, estimate_text_tokens, ContextCategoryBreakdown,
    DEFAULT_CONTEXT_WINDOW_TOKENS,
};
use crate::live_browser::{LiveBrowserBackend, LiveBrowserServer, MuseClientLiveBrowserBackend};
use crate::local_fs::{
    ClientFsCaps, ClientFsError, ClientFsRequester, ClientTerminalError, ClientTerminalRequester,
    ConfinedWorkspaceFS,
};
use crate::mcp_bridge::{
    McpCallRequest, McpClientPool, ResolvedCall, SessionMcpBridge, ToolCallResult,
};
use crate::permissions::{
    mcp_scope, PermissionAction, PermissionGate, PermissionRequest, PermissionRequestError,
    PermissionRequester,
};
use crate::protocol::{
    error_codes, AgentAuthCapabilities, AgentCapabilities, AuthAccount, AuthStatusResult,
    AuthenticateParams, ClientCapabilities, ContentToolCallContent, CreateElicitationParams,
    CreateElicitationResult, EmptyCapability, FsReadTextFileParams, FsReadTextFileResult,
    FsWriteTextFileParams, Implementation, InitializeParams, InitializeResult, JsonRpcError,
    JsonRpcRequest, JsonRpcResponse, McpCapabilities, PromptCapabilities, PromptQueueMode,
    PromptUsage, RequestPermissionParams, RequestPermissionResult, SessionCapabilities,
    SessionConfigOptionSelect, SessionConfigSelectOption, SessionForkParams, SessionForkResult,
    SessionIdParams, SessionInfo, SessionListParams, SessionListResult, SessionLoadParams,
    SessionLoadResult, SessionNewParams, SessionNewResult, SessionPromptParams,
    SessionPromptResult, SessionSetConfigOptionParams, SessionSetConfigOptionResult,
    SessionSetModeParams, SessionSetTitleParams, SessionSetTitleResult, SessionSteeringParams,
    SessionUpdate, TerminalAuthMethod, TerminalCreateParams, TerminalCreateResult,
    TerminalIdParams, TerminalOutputResult, TerminalToolCallContent, TerminalWaitForExitResult,
    TextContentBlock, ToolCallContent, ToolCallLocation, ACP_PROTOCOL_VERSION,
};
use crate::questions::{answer_message, question_form, questions_as_text, ElicitationRequester};
use crate::sessions::{AcpMode, SessionStore};
use crate::slash::{
    apply_validated_patch_with_permission, build_available_commands_update,
    build_available_commands_update_for_workspace, expand_dollar_skill_mentions,
    handle_slash_command, parse_slash_command, SlashContext, SlashOutcome,
};
use crate::streaming::{
    auto_download_resources, file_attachment_separator, leading_block_separator,
    render_attachments_markdown, run_muse_turn, safe_leaf_filename, sanitize_markdown_label,
    upload_media_bounded, AcpClientSink, MediaUpload, MuseBackend, MuseEventStream,
    ProactiveCatchUp, ProactiveCatchUpHandle, TurnParams, VmImageStreamFilter,
    MEDIA_UPLOAD_CONCURRENCY,
};
use crate::AcpServerConfig;

pub const WAKE_THOUGHT_NOTICE: &str = "Muse fall asleep, waking it up now";
/// In-flight bound for consecutive known read-only built-in workspace
/// calls in one lane. Local reads (or one client-FS round trip) have no
/// third-party server to protect, so they overlap wider than external
/// MCP; mutating/unknown/desktop calls remain ordered barriers and
/// results keep emission order.
pub const WORKSPACE_READ_ONLY_LANE_CONCURRENCY: usize = 16;
/// In-flight bound for consecutive read-only external MCP calls in one
/// lane (unchanged: third-party servers keep the conservative cap).
pub const EXTERNAL_READ_ONLY_LANE_CONCURRENCY: usize = 8;
pub const THOUGHT_LEVELS: &[&str] = &["minimal", "low", "medium", "high", "xhigh", "max"];

fn thought_level_label(lvl: &str) -> String {
    match lvl {
        "minimal" => "Minimal".into(),
        "low" => "Low".into(),
        "medium" => "Medium".into(),
        "high" => "High".into(),
        "xhigh" => "Extra High".into(),
        "max" => "Max".into(),
        other => other.to_string(),
    }
}

fn normalize_thought_level(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "extra-high" | "extra_high" | "x-high" | "x_high" => "xhigh".to_string(),
        other => other.to_string(),
    }
}

fn is_patch_filename(name: &str) -> bool {
    let low = name.trim().to_ascii_lowercase();
    low.ends_with(".patch") || low.ends_with(".diff")
}

fn is_archived_record(val: &Value) -> bool {
    if val.get("archived").and_then(|v| v.as_bool()) == Some(true)
        || val.get("is_archived").and_then(|v| v.as_bool()) == Some(true)
    {
        return true;
    }
    val.get("status")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("archived"))
}

fn iso_timestamp(val: Option<&Value>) -> Option<String> {
    let v = val?;
    if let Some(s) = v.as_str() {
        let t = s.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    if let Some(mut f) = v.as_f64() {
        if f > 1e12 {
            f /= 1000.0;
        }
        let secs = f.trunc() as i64;
        let nanos = ((f.fract().abs()) * 1e9) as u32;
        return DateTime::<Utc>::from_timestamp(secs, nanos).map(|dt| dt.to_rfc3339());
    }
    None
}

/// Map a [`MusedError`] to the exact ACP JSON-RPC error code (`MusedError::Auth` -> `-32000`).
pub fn map_mused_error_to_rpc(err: &MusedError) -> JsonRpcError {
    match err {
        MusedError::Auth(msg) => JsonRpcError::auth_required(if msg.is_empty() {
            "Not authenticated. Run 'mused login' in your terminal.".to_string()
        } else {
            msg.clone()
        }),
        MusedError::Validation(msg) => JsonRpcError::invalid_params(msg.clone()),
        MusedError::VMUnavailable(msg) => JsonRpcError::new(
            error_codes::INTERNAL_ERROR,
            msg.clone(),
            Some(json!({ "code": "VM_UNAVAILABLE", "message": msg })),
        ),
        other => JsonRpcError::internal_error(other.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Production MuseClientBackend
// ---------------------------------------------------------------------------

pub struct MuseClientBackend {
    client: Arc<MuseClient>,
    auto_wake: bool,
}

impl MuseClientBackend {
    pub fn new(client: Arc<MuseClient>, no_wake: bool) -> Self {
        Self {
            auto_wake: !no_wake && client.auto_wake,
            client,
        }
    }
}

#[async_trait]
impl MuseBackend for MuseClientBackend {
    async fn call_json(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        // Exact no-argument sessions.list shares the client's
        // TTL/singleflight cache (repeat /activity, session list, and
        // status probes pay one RPC); parameterized calls bypass it.
        if method == "sessions.list"
            && path_params.is_none_or(|p| p.is_empty())
            && body.is_none()
            && query.is_none_or(|q| q.is_empty())
        {
            let value = self
                .client
                .sessions_list(Duration::from_secs(30), Some(self.auto_wake), on_waking)
                .await?;
            return Ok((*value).clone());
        }
        let gw = self.client.gateway(Some(self.auto_wake), on_waking).await?;
        let res = gw
            .request(method, path_params, body, query, Duration::from_secs(30))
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
            self.client.invalidate_sessions_list();
        }
        Ok(res)
    }

    async fn call_json_arc(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Arc<Value>, MusedError> {
        // Exact no-argument sessions.list: hand out the client's
        // cached Arc directly, no deep clone of the whole payload.
        if method == "sessions.list"
            && path_params.is_none_or(|p| p.is_empty())
            && body.is_none()
            && query.is_none_or(|q| q.is_empty())
        {
            return self
                .client
                .sessions_list(Duration::from_secs(30), Some(self.auto_wake), on_waking)
                .await;
        }
        Ok(Arc::new(
            self.call_json(method, path_params, body, query, on_waking)
                .await?,
        ))
    }

    fn health_probe_wont_wake(&self) -> bool {
        !self.auto_wake || self.client.gateway_alive()
    }

    async fn open_stream(
        &self,
        method: &str,
        body: Option<&Value>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        let gw = self.client.gateway(Some(self.auto_wake), on_waking).await?;
        gw.open_stream(method, None, body, None, Duration::from_secs(15))
            .await?;
        Ok(())
    }

    async fn open_subscription(
        &self,
        method: &str,
        body: Option<&Value>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        let gw = self.client.gateway(Some(self.auto_wake), on_waking).await?;
        let sub = gw
            .subscribe(method, None, body, None, Duration::from_secs(15))
            .await?;
        Ok(Box::new(sub))
    }

    async fn download_raw(
        &self,
        remote_path: &str,
        dest: &Path,
        max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        self.client
            .download_raw_with_retry(
                remote_path,
                dest,
                max_bytes,
                Duration::from_secs(120),
                Some(self.auto_wake),
            )
            .await
    }

    async fn upload_file(
        &self,
        local_path: &Path,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        self.client.upload(local_path, remote_path, true).await
    }

    async fn upload_bytes(
        &self,
        raw: &[u8],
        filename: &str,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        let gw = self
            .client
            .media_gateway(Some(self.auto_wake), None)
            .await?;
        match upload_bytes_chunked(
            &gw,
            raw,
            filename,
            remote_path,
            true,
            DEFAULT_UPLOAD_CHUNK_BYTES,
        )
        .await
        {
            Ok(v) => Ok(v),
            Err(err) if mused_core::is_retryable_transport_error(&err) => {
                self.client.reset_media_gateway_if_same(&gw).await;
                let fresh = self
                    .client
                    .media_gateway(Some(self.auto_wake), None)
                    .await?;
                upload_bytes_chunked(
                    &fresh,
                    raw,
                    filename,
                    remote_path,
                    true,
                    DEFAULT_UPLOAD_CHUNK_BYTES,
                )
                .await
            }
            Err(err) => Err(err),
        }
    }

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError> {
        self.client.usage().await
    }

    async fn check_auth(&self) -> (bool, Option<String>) {
        self.client.check_auth().await
    }

    async fn prewarm(&self) {
        self.client.prewarm().await;
    }

    async fn login_browser(&self) -> Result<(), MusedError> {
        let opts = CdpLoginOptions {
            env: self.client.env.clone(),
            ..Default::default()
        };
        login_via_cdp(opts).await?;
        self.client.close().await;
        Ok(())
    }

    async fn wake_vm(&self) -> Result<Value, MusedError> {
        self.client.wake(true, None).await
    }

    async fn vm_id(&self) -> Option<String> {
        if let Ok(gw) = self.client.gateway(Some(false), None).await {
            let id = gw.vm_id();
            if !id.is_empty() {
                return Some(id.to_string());
            }
        }
        load_config_at(&self.client.paths, self.client.env.as_ref())
            .ok()
            .and_then(|c| c.get("vm_id").and_then(|v| v.as_str()).map(str::to_string))
    }

    async fn push_cwd(
        &self,
        cwd: &Path,
        store: &WorkspaceStateStore,
        force: bool,
    ) -> Result<Value, MusedError> {
        let gw = self
            .client
            .media_gateway(Some(self.auto_wake), None)
            .await?;
        push_cwd_to_vm(
            &gw,
            cwd,
            Some(store),
            None,
            None,
            force,
            self.client.env.as_ref(),
        )
        .await
    }

    async fn sync_skills(
        &self,
        cwd: Option<&Path>,
        names: Option<&[String]>,
    ) -> Result<Value, MusedError> {
        let gw = self
            .client
            .media_gateway(Some(self.auto_wake), None)
            .await?;
        sync_skills_to_vm(&gw, cwd, names, self.client.env.as_ref()).await
    }

    fn paths(&self) -> &MusedPaths {
        &self.client.paths
    }

    fn env(&self) -> Option<&EnvMap> {
        self.client.env.as_ref()
    }

    fn live_browser_backend(&self) -> Option<Arc<dyn LiveBrowserBackend>> {
        Some(Arc::new(MuseClientLiveBrowserBackend::new(Arc::clone(
            &self.client,
        ))))
    }
}

// ---------------------------------------------------------------------------
// Session State & Model Config Cache
// ---------------------------------------------------------------------------

struct SessionState {
    muse_session_id: String,
    cwd: PathBuf,
    title: Option<String>,
    archived: bool,
    mcp_bridge: Option<Arc<SessionMcpBridge>>,
    sent_context_preamble: bool,
    last_preamble_hash: Option<String>,
    preamble_block_hashes: BTreeMap<String, String>,
    needs_compaction_refresh: bool,
    pending_reload_refresh: bool,
    pending_fork_context: Option<String>,
    pending_skill: Option<(String, String)>,
    turn_gate: Arc<Mutex<()>>,
    queued_cancels: Vec<(u64, CancellationToken)>,
    /// Steering `chat.cancel`s left by slash/error prompt exits;
    /// joined before the next dispatch (or drained on close/shutdown)
    /// so those exits do not wait out the cancel RTT.
    pending_cancels: Vec<crate::streaming::SteeringCancelHandle>,
    active_cancel: Option<CancellationToken>,
    active_turn_id: u64,
    last_stream_seq: i64,
    last_chat_event_seq: i64,
    context: ContextCategoryBreakdown,
    last_browser_task_id: Option<String>,
    active_subagents: BTreeMap<String, String>,
    warned_high_context: bool,
}

const MODEL_CACHE_TTL: Duration = Duration::from_secs(60);
/// How long a total refresh failure (both RPCs failed) suppresses the
/// next ordinary refresh attempt, serving stale values instead. Partial
/// success uses MODEL_CACHE_TTL. Kept at 5s: long enough that a burst of
/// session builds against a dead gateway pays one round, not one timeout
/// each; short enough that recovery is picked up promptly, and `/reload`
/// bypasses it entirely.
const MODEL_REFRESH_FAILURE_TTL: Duration = Duration::from_secs(5);

struct ModelCache {
    selected_model: String,
    available_models: Vec<String>,
    model_meta: HashMap<String, (String, Option<String>)>,
    model_windows: HashMap<String, u64>,
    thought_level: String,
    last_refreshed: Option<std::time::Instant>,
    last_total_failure: Option<std::time::Instant>,
    refresh_in_flight: Option<(u64, watch::Sender<bool>)>,
    next_refresh_generation: u64,
    last_completed_refresh_generation: u64,
}

impl Default for ModelCache {
    fn default() -> Self {
        let mut meta = HashMap::new();
        meta.insert(
            "auto/auto".to_string(),
            (
                "Auto".to_string(),
                Some("Personal muse.ai cloud agent".to_string()),
            ),
        );
        let mut windows = HashMap::new();
        windows.insert("auto/auto".to_string(), DEFAULT_CONTEXT_WINDOW_TOKENS);
        Self {
            selected_model: "auto/auto".to_string(),
            available_models: vec!["auto/auto".to_string()],
            model_meta: meta,
            model_windows: windows,
            thought_level: "medium".to_string(),
            last_refreshed: None,
            last_total_failure: None,
            refresh_in_flight: None,
            next_refresh_generation: 0,
            last_completed_refresh_generation: 0,
        }
    }
}

fn lock_model_cache(cache: &StdMutex<ModelCache>) -> StdMutexGuard<'_, ModelCache> {
    cache.lock().unwrap_or_else(|err| err.into_inner())
}

struct RefreshFlightGuard {
    cache: Arc<StdMutex<ModelCache>>,
    generation: u64,
    done: watch::Sender<bool>,
}

impl Drop for RefreshFlightGuard {
    fn drop(&mut self) {
        {
            let mut cache = lock_model_cache(&self.cache);
            if matches!(&cache.refresh_in_flight, Some((generation, _)) if *generation == self.generation)
            {
                cache.refresh_in_flight = None;
            }
        }
        let _ = self.done.send(true);
    }
}

/// One single-flight model/config refresh round; see
/// `MuseACPAgent::refresh_model_config`. Free-standing so `/reload` can run a
/// forced round in a background task without holding the agent.
async fn refresh_model_config_round(
    backend: &Arc<dyn MuseBackend>,
    model_cache: &Arc<StdMutex<ModelCache>>,
    force: bool,
    failure_ttl: Duration,
) {
    enum RefreshAction {
        Return,
        Wait(u64, watch::Receiver<bool>),
        Lead(u64, RefreshFlightGuard),
    }

    loop {
        let action = {
            let mut cache = lock_model_cache(model_cache);
            if let Some((generation, done)) = &cache.refresh_in_flight {
                RefreshAction::Wait(*generation, done.subscribe())
            } else if !force
                && (cache
                    .last_refreshed
                    .is_some_and(|ts| ts.elapsed() < MODEL_CACHE_TTL)
                    || cache
                        .last_total_failure
                        .is_some_and(|ts| ts.elapsed() < failure_ttl))
            {
                RefreshAction::Return
            } else {
                let generation = cache.next_refresh_generation.wrapping_add(1);
                cache.next_refresh_generation = generation;
                let (done, _rx) = watch::channel(false);
                cache.refresh_in_flight = Some((generation, done.clone()));
                RefreshAction::Lead(
                    generation,
                    RefreshFlightGuard {
                        cache: Arc::clone(model_cache),
                        generation,
                        done,
                    },
                )
            }
        };

        match action {
            RefreshAction::Return => return,
            RefreshAction::Wait(generation, mut done) => {
                let _ = done.wait_for(|finished| *finished).await;
                let completed =
                    lock_model_cache(model_cache).last_completed_refresh_generation >= generation;
                if completed {
                    return;
                }
                // The leader was cancelled or panicked before applying
                // a result; loop so one joiner retries as the leader.
            }
            RefreshAction::Lead(generation, flight_guard) => {
                let (model_res, cfg_res) = tokio::join!(
                    backend.call_json("model.get", None, None, None, None),
                    backend.call_json("config.get", None, None, None, None),
                );
                let model_raw = model_res.ok();
                let cfg_raw = cfg_res.ok();

                {
                    let mut cache = lock_model_cache(model_cache);
                    if model_raw.is_some() || cfg_raw.is_some() {
                        cache.last_refreshed = Some(std::time::Instant::now());
                        cache.last_total_failure = None;
                    } else {
                        cache.last_total_failure = Some(std::time::Instant::now());
                    }
                    if let Some(raw) = model_raw.as_ref().and_then(|v| v.as_object()) {
                        if let Some(m) = raw
                            .get("selected_model")
                            .or_else(|| raw.get("model"))
                            .or_else(|| raw.get("default_model"))
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            cache.selected_model = m.to_string();
                        }

                        if let Some(tf) = raw
                            .get("thought_level")
                            .or_else(|| raw.get("reasoning_effort"))
                            .and_then(|v| v.as_str())
                        {
                            let norm = normalize_thought_level(tf);
                            if THOUGHT_LEVELS.contains(&norm.as_str()) {
                                cache.thought_level = norm;
                            }
                        }

                        let mut models = Vec::new();
                        let mut meta = HashMap::new();
                        let mut windows = HashMap::new();
                        if let Some(arr) = raw
                            .get("available_models")
                            .or_else(|| raw.get("models"))
                            .and_then(|v| v.as_array())
                        {
                            for item in arr {
                                if let Some(s) =
                                    item.as_str().map(str::trim).filter(|s| !s.is_empty())
                                {
                                    models.push(s.to_string());
                                    meta.insert(s.to_string(), (s.to_string(), None));
                                } else if let Some(obj) = item.as_object() {
                                    if let Some(mid) = obj
                                        .get("id")
                                        .or_else(|| obj.get("value"))
                                        .or_else(|| obj.get("name"))
                                        .and_then(|v| v.as_str())
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                    {
                                        let dname = obj
                                            .get("display_name")
                                            .or_else(|| obj.get("model"))
                                            .or_else(|| obj.get("name"))
                                            .and_then(|v| v.as_str())
                                            .unwrap_or(mid)
                                            .to_string();
                                        let win_opt = obj
                                            .get("context_window_tokens")
                                            .and_then(|v| v.as_u64())
                                            .filter(|&n| n > 0);
                                        if let Some(w) = win_opt {
                                            windows.insert(mid.to_string(), w);
                                        }
                                        let desc = win_opt
                                            .map(|n| format!("Context window: {n} tokens"))
                                            .unwrap_or_else(|| {
                                                "Personal muse.ai model".to_string()
                                            });
                                        models.push(mid.to_string());
                                        meta.insert(mid.to_string(), (dname, Some(desc)));
                                    }
                                }
                            }
                        }

                        if !cache.selected_model.is_empty()
                            && !models.contains(&cache.selected_model)
                        {
                            models.insert(0, cache.selected_model.clone());
                            let disp = raw
                                .get("display_name")
                                .and_then(|v| v.as_str())
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .unwrap_or(&cache.selected_model)
                                .to_string();
                            let win_opt = raw
                                .get("context_window_tokens")
                                .and_then(|v| v.as_u64())
                                .filter(|&n| n > 0);
                            if let Some(w) = win_opt {
                                windows.insert(cache.selected_model.clone(), w);
                            }
                            let desc = win_opt
                                .map(|n| format!("Context window: {n} tokens"))
                                .unwrap_or_else(|| "Personal muse.ai cloud agent".to_string());
                            meta.entry(cache.selected_model.clone())
                                .or_insert((disp, Some(desc)));
                        }
                        if !models.is_empty() {
                            cache.available_models = models;
                            cache.model_meta.extend(meta);
                        }
                        if !windows.is_empty() {
                            cache.model_windows.extend(windows);
                        }
                    }

                    if let Some(eff) = cfg_raw
                        .as_ref()
                        .and_then(|v| v.pointer("/llm/reasoning/root_agent/effort"))
                        .and_then(|v| v.as_str())
                    {
                        let norm = normalize_thought_level(eff);
                        if THOUGHT_LEVELS.contains(&norm.as_str()) {
                            cache.thought_level = norm;
                        }
                    }
                    cache.last_completed_refresh_generation = generation;
                }
                drop(flight_guard);
                return;
            }
        }
    }
}

/// Build config options from the cache as-is (stale values included).
fn config_options_from_cache(model_cache: &StdMutex<ModelCache>) -> Vec<SessionConfigOptionSelect> {
    let cache = lock_model_cache(model_cache);
    let model_opts: Vec<SessionConfigSelectOption> = cache
        .available_models
        .iter()
        .map(|m| {
            let (name, desc) = cache
                .model_meta
                .get(m)
                .cloned()
                .unwrap_or_else(|| (m.clone(), None));
            SessionConfigSelectOption {
                value: m.clone(),
                name,
                description: desc,
            }
        })
        .collect();

    let mut levels: Vec<String> = THOUGHT_LEVELS.iter().map(|s| s.to_string()).collect();
    if !levels.contains(&cache.thought_level) {
        levels.push(cache.thought_level.clone());
    }
    let thought_opts: Vec<SessionConfigSelectOption> = levels
        .into_iter()
        .map(|lvl| SessionConfigSelectOption {
            name: thought_level_label(&lvl),
            value: lvl,
            description: None,
        })
        .collect();

    vec![
        SessionConfigOptionSelect {
            id: "model".to_string(),
            name: "Model".to_string(),
            description: "Active Muse language model".to_string(),
            category: "model".to_string(),
            option_type: "select".to_string(),
            current_value: cache.selected_model.clone(),
            options: model_opts,
        },
        SessionConfigOptionSelect {
            id: "thought_level".to_string(),
            name: "Reasoning Effort".to_string(),
            description: "Muse reasoning / thought level".to_string(),
            category: "thought_level".to_string(),
            option_type: "select".to_string(),
            current_value: cache.thought_level.clone(),
            options: thought_opts,
        },
    ]
}

fn build_session_isolation_preamble(cwd: &Path, muse_session_id: &str) -> String {
    let project_name = cwd
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("workspace");
    let safe_sid: String = muse_session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(64)
        .collect();
    let scratch_dir = if safe_sid.is_empty() {
        "workspace/sessions/current/".to_string()
    } else {
        format!("workspace/sessions/{safe_sid}/")
    };
    format!(
        "[Session & Project Isolation Scope]\n\
         - Active project: `{project_name}`\n\
         - Local workspace: `{}`\n\
         - Session ID: `{muse_session_id}`\n\
         - VM scratch directory for this thread: `{scratch_dir}`\n\
         - Strict isolation rules:\n\
           1. Scope ALL reasoning, status reports, code changes, browser tasks, and files strictly to this thread and project (`{project_name}`).\n\
           2. Do NOT pull in, summarize, list, or mix memories, pending tasks, credentials, browser sessions, or background jobs from other projects or unrelated Muse threads unless the user explicitly asks about them by name.\n\
           3. If the user asks what you are currently working on or your status, report ONLY work inside THIS thread (`{project_name}`) — never surface unrelated projects from global account memory.\n\
           4. Store any temporary/generated VM files for this thread under `{scratch_dir}` so they stay isolated from other projects.\n\
           5. ACP turn lifecycle: in this ACP client, once you end your turn the client stops listening and may close the idle session after ~2 minutes, so detached background jobs that finish later CANNOT push updates until the user sends another message. For work the user asked you to complete (renders, builds, tests, scripts, downloads), run and wait for completion WITHIN the active turn (emitting brief progress updates) instead of detaching them to the background and ending the turn early.\n\
           6. File delivery: files you create exist only on the Muse VM, even when their path looks local, so never report a VM path as a location on the user's machine. Deliver every finished file (media, reports, archives) as a `sandbox://workspace/...` Markdown link or embed, copying it under `{scratch_dir}` first if it lives elsewhere: this client downloads linked files to the user's machine automatically.",
        cwd.display()
    )
}

fn fnv1a_hex(input: &str) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in input.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

/// One preamble block body without forcing a copy: static text,
/// shared cached renders (tool catalog, skills catalog), or an
/// owned dynamic string.
enum PreambleBody {
    Static(&'static str),
    Shared(Arc<str>),
    Owned(String),
}

impl PreambleBody {
    fn as_str(&self) -> &str {
        match self {
            PreambleBody::Static(s) => s,
            PreambleBody::Shared(s) => s,
            PreambleBody::Owned(s) => s,
        }
    }
}

/// FNV-1a digest of the blocks joined with `"\n\n"`, streamed over
/// block bytes and separators so the joined preamble is built only
/// when it will actually be sent. Byte-identical to
/// `fnv1a_hex(&blocks.join("\n\n"))` (per-block hashes cannot be
/// combined into the same digest, so this streams the bytes).
fn preamble_digest(blocks: &[(&'static str, PreambleBody)]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
    };
    for (i, (_, body)) in blocks.iter().enumerate() {
        if i > 0 {
            feed(b"\n\n");
        }
        feed(body.as_str().as_bytes());
    }
    format!("{hash:016x}")
}

fn is_placeholder_title(title: &str) -> bool {
    let title = title.trim();
    title.is_empty()
        || ["new chat", "untitled", "untitled chat", "new session"]
            .iter()
            .any(|p| title.eq_ignore_ascii_case(p))
}

/// Core ACP v1 + unstable agent coordinator.
/// A discovered MCP bridge not yet bound to a live session: discovery
/// (the slow phase) is done, but nothing is inserted into the sessions
/// map, written to the store, or emitted until `commit_session_attach`.
/// Discarding one must go through `discard` so stdio MCP processes are
/// closed, not leaked. This split is what lets discovery overlap the
/// other independent session phases (session/start, refresh, history).
struct PreparedSessionAttach {
    cwd_path: PathBuf,
    bridge: SessionMcpBridge,
}

impl PreparedSessionAttach {
    /// Bind the real session id into the confined workspace FS. During
    /// preparation the id may be a placeholder (session/new discovers
    /// before the backend assigns an id); the FS id is only read later,
    /// for permission/fs requests, never during discovery. Preparation
    /// holds the only Arc reference, so `get_mut` succeeds.
    fn bind_session_id(&mut self, session_id: &str) {
        if let Some(fs) = self.bridge.local_fs.as_mut() {
            match Arc::get_mut(fs) {
                Some(fs) => fs.session_id = session_id.to_string(),
                None => tracing::warn!(
                    "local_fs Arc shared during attach prepare; session id not bound"
                ),
            }
        }
    }

    async fn discard(self) {
        self.bridge.discard().await;
    }
}

/// Pre-gate snapshot of the session state pure prompt prep may read.
/// Cloned under the queue-registration lock; nothing is taken or
/// mutated pre-gate (`pending_skill`/`pending_fork_context`
/// consumption and preamble-hash state stay post-gate).
#[derive(Clone)]
struct PromptPrepSnapshot {
    muse_sid: String,
    cwd: PathBuf,
    bridge: Option<Arc<SessionMcpBridge>>,
    pending_skill: Option<(String, String)>,
    sent_preamble: bool,
    pending_reload_refresh: bool,
    needs_compaction_refresh: bool,
}

/// Non-slash prompt input classified pre-gate. Slash commands are only
/// parsed/classified pre-gate; their execution (and every side effect)
/// stays post-gate, so they never get a prep task.
///
/// Orphan-upload caveat: prep uploads attachments before the gate
/// opens. If the queued prompt is then cancelled (steering, session
/// close, shutdown) or prep otherwise never dispatches, uploads that
/// already completed -- and in-flight uploads the backend may still
/// finish after the prep future is dropped -- remain on the VM with
/// no delete/rollback path. They are inert files under the session
/// upload prefix; nothing references them.
enum PromptPrepInput {
    Text(String),
    Blocks(Vec<Value>),
}

/// Pure prep results computed pre-gate, validated post-gate against
/// authoritative session state before reuse. Anything whose snapshot
/// no longer matches is recomputed post-gate exactly as before.
struct PreparedPrompt {
    snapshot: PromptPrepSnapshot,
    shows_choices: bool,
    dollar: Option<String>,
    preamble_blocks: Option<Vec<(&'static str, PreambleBody)>>,
    compaction_refresh: Option<String>,
}

fn bridge_same(a: &Option<Arc<SessionMcpBridge>>, b: &Option<Arc<SessionMcpBridge>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        _ => false,
    }
}

/// Take pre-assembled preamble blocks only when the snapshot still
/// describes the post-gate branch exactly; otherwise the caller
/// assembles fresh post-gate.
fn take_prepared_blocks(
    prepared: &mut Option<PreparedPrompt>,
    muse_sid: &str,
    cwd: &Path,
    bridge: &Option<Arc<SessionMcpBridge>>,
    sent_preamble: bool,
    pending_reload_refresh: bool,
    shows_choices: bool,
) -> Option<Vec<(&'static str, PreambleBody)>> {
    let prep = prepared.as_mut()?;
    let snap = &prep.snapshot;
    if snap.muse_sid == muse_sid
        && snap.cwd == cwd
        && bridge_same(&snap.bridge, bridge)
        && snap.sent_preamble == sent_preamble
        && snap.pending_reload_refresh == pending_reload_refresh
        && prep.shows_choices == shows_choices
    {
        prep.preamble_blocks.take()
    } else {
        None
    }
}

fn take_prepared_refresh(
    prepared: &mut Option<PreparedPrompt>,
    muse_sid: &str,
    cwd: &Path,
    bridge: &Option<Arc<SessionMcpBridge>>,
) -> Option<String> {
    let prep = prepared.as_mut()?;
    let snap = &prep.snapshot;
    if snap.sent_preamble
        && snap.needs_compaction_refresh
        && snap.muse_sid == muse_sid
        && snap.cwd == cwd
        && bridge_same(&snap.bridge, bridge)
    {
        prep.compaction_refresh.take()
    } else {
        None
    }
}

pub struct MuseACPAgent {
    pub backend: Arc<dyn MuseBackend>,
    pub sink: Arc<dyn AcpClientSink>,
    pub session_store: SessionStore,
    pub workspace_store: WorkspaceStateStore,
    pub permissions: Arc<PermissionGate>,
    pub egress_poll_interval: Duration,
    pub history_poll_interval: Duration,
    pub turn_timeout: Duration,
    /// Total-failure negative-cache TTL for model/config refresh.
    /// Production default is MODEL_REFRESH_FAILURE_TTL (5s); tests
    /// shorten it so expiry coverage does not sleep in real time.
    pub model_refresh_failure_ttl: Duration,
    append_prompt: Option<String>,
    /// Bounds attachment uploads across every queued-prompt prep task
    /// (and the prompt being dispatched), so N queued prompts cannot
    /// stampede the backend with N x MEDIA_UPLOAD_CONCURRENCY uploads.
    prompt_upload_semaphore: Arc<Semaphore>,
    client_caps: Mutex<Option<ClientCapabilities>>,
    sessions: Arc<Mutex<HashMap<String, SessionState>>>,
    /// Shared external MCP clients/catalogs across sessions with
    /// byte-identical effective server configuration.
    mcp_pool: Arc<McpClientPool>,
    model_cache: Arc<StdMutex<ModelCache>>,
    live_browser: Mutex<Option<Arc<LiveBrowserServer>>>,
    next_turn_id: AtomicU64,
    /// In-flight spawned remote title fetches (see `sync_session_title`);
    /// joined by `shutdown` so a graceful stop does not lose the update.
    title_sync_tasks: StdMutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// `(count, min_seq, max_seq)` of a `chat.history` window, in chat space.
fn history_seq_bounds(raw: &Value) -> (usize, Option<i64>, Option<i64>) {
    let list: &[Value] = if let Some(arr) = raw.as_array() {
        arr.as_slice()
    } else if let Some(obj) = raw.as_object() {
        ["chat_events", "events", "messages", "items"]
            .iter()
            .find_map(|k| obj.get(*k).and_then(|v| v.as_array()))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    } else {
        &[]
    };
    let mut min_seq: Option<i64> = None;
    let mut max_seq: Option<i64> = None;
    for ev in list {
        if let Some(seq) = ev.get("seq").and_then(|v| v.as_i64()) {
            min_seq = Some(min_seq.map_or(seq, |m: i64| m.min(seq)));
            max_seq = Some(max_seq.map_or(seq, |m: i64| m.max(seq)));
        }
    }
    (list.len(), min_seq, max_seq)
}

/// Apply a synced title: update in-memory state + store, emitting a
/// `SessionInfoUpdate` unless the streaming loop already did
/// (`already_emitted`). With `only_if_placeholder`, a title that arrived
/// after a remote fetch started is never overwritten by the fetch.
async fn apply_session_title(
    sessions: &Arc<Mutex<HashMap<String, SessionState>>>,
    session_store: &SessionStore,
    sink: &Arc<dyn AcpClientSink>,
    session_id: &str,
    new_title: String,
    already_emitted: bool,
    only_if_placeholder: bool,
) {
    let changed = {
        let mut map = sessions.lock().await;
        match map.get_mut(session_id) {
            Some(sess)
                if sess.title.as_deref() != Some(new_title.as_str())
                    && (!only_if_placeholder
                        || sess
                            .title
                            .as_deref()
                            .map(is_placeholder_title)
                            .unwrap_or(true)) =>
            {
                sess.title = Some(new_title.clone());
                true
            }
            _ => false,
        }
    };
    if changed {
        let mut fields = Map::new();
        fields.insert("title".into(), Value::String(new_title.clone()));
        let _ = session_store.upsert(session_id, fields);
        if !already_emitted {
            sink.session_update(
                session_id,
                SessionUpdate::SessionInfoUpdate {
                    title: Some(new_title),
                },
            )
            .await;
        }
    }
}

impl MuseACPAgent {
    pub fn new(
        backend: Arc<dyn MuseBackend>,
        sink: Arc<dyn AcpClientSink>,
        default_mode: Option<AcpMode>,
    ) -> Self {
        let paths = backend.paths().clone();
        let env = backend.env();
        let session_store = SessionStore::new(paths.sessions_file.clone());
        let workspace_store = WorkspaceStateStore::new(paths.workspaces_file.clone());
        let permissions = Arc::new(PermissionGate::new(default_mode, env));
        let mcp_pool = Arc::new(McpClientPool::from_env(env));

        Self {
            backend,
            sink,
            session_store,
            workspace_store,
            permissions,
            egress_poll_interval: Duration::from_secs(1),
            history_poll_interval: Duration::from_millis(500),
            turn_timeout: Duration::from_secs(600),
            model_refresh_failure_ttl: MODEL_REFRESH_FAILURE_TTL,
            append_prompt: None,
            prompt_upload_semaphore: Arc::new(Semaphore::new(MEDIA_UPLOAD_CONCURRENCY)),
            client_caps: Mutex::new(None),
            sessions: Arc::new(Mutex::new(HashMap::new())),
            mcp_pool,
            model_cache: Arc::new(StdMutex::new(ModelCache::default())),
            live_browser: Mutex::new(None),
            next_turn_id: AtomicU64::new(1),
            title_sync_tasks: StdMutex::new(Vec::new()),
        }
    }

    /// Configure an explicit CLI `--append-prompt` (inline text or file path).
    pub fn with_append_prompt(mut self, append_prompt: Option<String>) -> Self {
        self.append_prompt = append_prompt;
        self
    }

    /// Lazily start (once per agent) and return the loopback Live VM Browser Viewer server.
    async fn ensure_live_browser(&self) -> Option<Arc<LiveBrowserServer>> {
        let mut guard = self.live_browser.lock().await;
        if let Some(ref existing) = *guard {
            return Some(Arc::clone(existing));
        }
        let lb_backend = self.backend.live_browser_backend()?;
        match LiveBrowserServer::start(lb_backend).await {
            Ok(srv) => {
                let arc = Arc::new(srv);
                *guard = Some(Arc::clone(&arc));
                Some(arc)
            }
            Err(err) => {
                tracing::warn!("failed to start local live browser viewer: {err}");
                None
            }
        }
    }

    pub async fn client_supports_prompt_suggestions(&self) -> bool {
        self.client_caps
            .lock()
            .await
            .as_ref()
            .is_some_and(ClientCapabilities::supports_prompt_suggestions)
    }

    pub async fn client_supports_form_elicitation(&self) -> bool {
        self.client_caps
            .lock()
            .await
            .as_ref()
            .is_some_and(ClientCapabilities::supports_form_elicitation)
    }

    /// The client has a way to show the choices Muse offers, so Muse may use widgets for them.
    async fn client_shows_choices(&self) -> bool {
        self.client_supports_prompt_suggestions().await
            || self.client_supports_form_elicitation().await
    }

    pub async fn client_supports_subagents(&self) -> bool {
        self.client_caps
            .lock()
            .await
            .as_ref()
            .is_some_and(ClientCapabilities::supports_subagents)
    }

    pub async fn client_supports_session_notices(&self) -> bool {
        self.client_caps
            .lock()
            .await
            .as_ref()
            .is_some_and(ClientCapabilities::supports_session_notices)
    }

    pub async fn client_supports_compaction_updates(&self) -> bool {
        self.client_caps
            .lock()
            .await
            .as_ref()
            .is_some_and(ClientCapabilities::supports_compaction_updates)
    }

    async fn emit_session_notice(
        &self,
        session_id: &str,
        level: &str,
        code: Option<&str>,
        title: Option<&str>,
        message: impl Into<String>,
        meta: Option<Value>,
    ) {
        if !self.client_supports_session_notices().await {
            return;
        }
        self.sink
            .session_update(
                session_id,
                SessionUpdate::SessionNotice {
                    level: level.to_string(),
                    code: code.map(str::to_string),
                    title: title.map(str::to_string),
                    message: message.into(),
                    meta,
                },
            )
            .await;
    }

    async fn emit_mcp_diagnostic_notices(&self, session_id: &str, bridge: &SessionMcpBridge) {
        let diags = bridge.diagnostics();
        if diags.is_empty() {
            return;
        }
        self.emit_session_notice(
            session_id,
            "warning",
            Some("mcp_diagnostics"),
            Some("MCP Server Diagnostics"),
            diags.join("\n"),
            Some(json!({ "diagnostics": diags })),
        )
        .await;
    }

    async fn client_fs_caps(&self) -> ClientFsCaps {
        self.client_caps
            .lock()
            .await
            .as_ref()
            .and_then(|c| c.fs.as_ref())
            .map(|f| ClientFsCaps {
                read_text_file: f.read_text_file,
                write_text_file: f.write_text_file,
            })
            .unwrap_or_default()
    }

    async fn client_supports_terminal(&self) -> bool {
        self.client_caps
            .lock()
            .await
            .as_ref()
            .is_some_and(|c| c.terminal)
    }

    fn make_wake_notifier(&self, session_id: String) -> impl Fn() + Send + Sync {
        let sink = Arc::clone(&self.sink);
        let handle = tokio::runtime::Handle::current();
        move || {
            let sink = Arc::clone(&sink);
            let sid = session_id.clone();
            handle.spawn(async move {
                sink.session_update(
                    &sid,
                    SessionUpdate::AgentThoughtChunk {
                        content: TextContentBlock::new(format!("{WAKE_THOUGHT_NOTICE}\n")),
                    },
                )
                .await;
            });
        }
    }

    /// Dispatch a single ACP JSON-RPC request/notification and return an optional JSON-RPC response.
    pub async fn handle_rpc(&self, req: JsonRpcRequest) -> Option<JsonRpcResponse> {
        // Move id/params/method out of the owned request; no clone of a
        // potentially large params tree or string id.
        let JsonRpcRequest {
            id, method, params, ..
        } = req;
        let params = params.unwrap_or(Value::Null);

        if method == "session/cancel" {
            if let Ok(p) = serde_json::from_value::<SessionIdParams>(params) {
                self.cancel(&p.session_id).await;
            }
            return None;
        }

        let id = id?;
        let res: Result<Value, JsonRpcError> = match method.as_str() {
            "initialize" => match serde_json::from_value::<InitializeParams>(params) {
                Ok(p) => self.initialize(p).await.and_then(|r| {
                    serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
                }),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "authenticate" => match serde_json::from_value::<AuthenticateParams>(params) {
                Ok(p) => self.authenticate(p).await,
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "auth/status" => self.auth_status().await.and_then(|r| {
                serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
            }),
            "session/new" => match serde_json::from_value::<SessionNewParams>(params) {
                Ok(p) => self.session_new(p).await.and_then(|r| {
                    serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
                }),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/load" => match serde_json::from_value::<SessionLoadParams>(params) {
                Ok(p) => self.session_load(p).await.and_then(|r| {
                    serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
                }),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/fork" => match serde_json::from_value::<SessionForkParams>(params) {
                Ok(p) => self.session_fork(p).await.and_then(|r| {
                    serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
                }),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/resume" => match serde_json::from_value::<SessionLoadParams>(params) {
                Ok(p) => self.session_resume(p).await.and_then(|r| {
                    serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
                }),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/list" => match serde_json::from_value::<SessionListParams>(params) {
                Ok(p) => self.session_list(p).await.and_then(|r| {
                    serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
                }),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/close" => match serde_json::from_value::<SessionIdParams>(params) {
                Ok(p) => self.session_close(&p.session_id).await.map(|()| json!({})),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/delete" => match serde_json::from_value::<SessionIdParams>(params) {
                Ok(p) => self.session_delete(&p.session_id).await.map(|()| json!({})),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/archive" => match serde_json::from_value::<SessionIdParams>(params) {
                Ok(p) => self
                    .session_archive(&p.session_id)
                    .await
                    .map(|()| json!({})),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/unarchive" => match serde_json::from_value::<SessionIdParams>(params) {
                Ok(p) => self
                    .session_unarchive(&p.session_id)
                    .await
                    .map(|()| json!({})),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/set_title" => match serde_json::from_value::<SessionSetTitleParams>(params) {
                Ok(p) => self.session_set_title(p).await.and_then(|r| {
                    serde_json::to_value(r).map_err(|e| JsonRpcError::internal_error(e.to_string()))
                }),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/set_mode" => match serde_json::from_value::<SessionSetModeParams>(params) {
                Ok(p) => self.session_set_mode(p).await.map(|()| json!({})),
                Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
            },
            "session/set_config_option" => {
                match serde_json::from_value::<SessionSetConfigOptionParams>(params) {
                    Ok(p) => self.session_set_config_option(p).await.and_then(|r| {
                        serde_json::to_value(r)
                            .map_err(|e| JsonRpcError::internal_error(e.to_string()))
                    }),
                    Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
                }
            }
            "session/prompt" => {
                let mode_res = parse_prompt_queue_mode(&params);
                match mode_res {
                    Err(e) => Err(e),
                    Ok(mode) => match serde_json::from_value::<SessionPromptParams>(params) {
                        Ok(p) => self.session_prompt_with_mode(p, mode).await.and_then(|r| {
                            serde_json::to_value(r)
                                .map_err(|e| JsonRpcError::internal_error(e.to_string()))
                        }),
                        Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
                    },
                }
            }
            "_session/steering" | "session/steering" => {
                match serde_json::from_value::<SessionSteeringParams>(params) {
                    Ok(p) => self.session_steering(p).await.and_then(|r| {
                        serde_json::to_value(r)
                            .map_err(|e| JsonRpcError::internal_error(e.to_string()))
                    }),
                    Err(e) => Err(JsonRpcError::invalid_params(e.to_string())),
                }
            }
            other => Err(JsonRpcError::method_not_found(other)),
        };

        Some(match res {
            Ok(val) => JsonRpcResponse::ok(id, val),
            Err(err) => JsonRpcResponse::err(id, err),
        })
    }

    // ------------------------------------------------------------------
    // Initialize & Auth
    // ------------------------------------------------------------------

    pub async fn initialize(
        &self,
        params: InitializeParams,
    ) -> Result<InitializeResult, JsonRpcError> {
        *self.client_caps.lock().await = params.client_capabilities;
        let proto_ver = params
            .protocol_version
            .map(|v| v.min(ACP_PROTOCOL_VERSION))
            .unwrap_or(ACP_PROTOCOL_VERSION);

        // Pre-warm the Noise-XX gateway connection in the background (without waking a sleeping
        // VM) so the first session/new or session/load avoids cold TLS + WS handshake latency.
        let prewarm_backend = Arc::clone(&self.backend);
        tokio::spawn(async move {
            prewarm_backend.prewarm().await;
        });

        Ok(InitializeResult {
            protocol_version: proto_ver,
            agent_info: Implementation {
                name: "mused".to_string(),
                title: Some("Muse ACP Agent".to_string()),
                version: VERSION.to_string(),
            },
            agent_capabilities: AgentCapabilities {
                load_session: true,
                prompt_capabilities: PromptCapabilities {
                    image: true,
                    audio: true,
                    embedded_context: true,
                },
                mcp_capabilities: McpCapabilities {
                    http: true,
                    sse: true,
                },
                session_capabilities: SessionCapabilities {
                    list: Some(EmptyCapability {}),
                    fork: Some(EmptyCapability {}),
                    resume: Some(EmptyCapability {}),
                    close: Some(EmptyCapability {}),
                    delete: Some(EmptyCapability {}),
                    archive: Some(EmptyCapability {}),
                    title: Some(EmptyCapability {}),
                },
                auth: Some(AgentAuthCapabilities {
                    status: Some(EmptyCapability {}),
                }),
                meta: Some(json!({
                    "steering": { "supported": true },
                    "promptQueueing": {
                        "supported": true,
                        "modes": ["followUp", "steering"],
                    },
                })),
            },
            auth_methods: vec![
                TerminalAuthMethod {
                    id: "mused-login".to_string(),
                    name: "mused login".to_string(),
                    description: "Run mused login to sign in to Muse".to_string(),
                    args: vec!["--login".to_string()],
                    method_type: "terminal".to_string(),
                    meta: Some(json!({
                        "terminal-auth": {
                            "command": "mused",
                            "args": ["login"],
                            "label": "mused login",
                        }
                    })),
                },
                TerminalAuthMethod {
                    id: "mused-browser-login".to_string(),
                    name: "Sign in to Muse in browser".to_string(),
                    description: "Open a Chromium browser window to sign in to Muse".to_string(),
                    args: Vec::new(),
                    method_type: "agent".to_string(),
                    meta: None,
                },
            ],
            meta: Some(json!({ "steering": { "supported": true } })),
        })
    }

    pub async fn authenticate(&self, params: AuthenticateParams) -> Result<Value, JsonRpcError> {
        let (ok, err) = self.backend.check_auth().await;
        if ok {
            return Ok(json!({}));
        }
        let method = params.method_id.trim();
        if method == "mused-browser-login" {
            self.backend
                .login_browser()
                .await
                .map_err(|e| JsonRpcError::auth_required(e.to_string()))?;
            return Ok(json!({}));
        }
        Err(JsonRpcError::auth_required(err.unwrap_or_else(|| {
            "Not authenticated. Run 'mused login' in your terminal.".to_string()
        })))
    }

    pub async fn auth_status(&self) -> Result<AuthStatusResult, JsonRpcError> {
        let (ok, _) = self.backend.check_auth().await;
        if ok {
            let vm_id = self.backend.vm_id().await.unwrap_or_default();
            let label = if vm_id.is_empty() {
                "Muse".to_string()
            } else {
                format!("Muse ({vm_id})")
            };
            Ok(AuthStatusResult {
                state: "authenticated".to_string(),
                accounts: vec![AuthAccount {
                    label,
                    active: true,
                }],
            })
        } else {
            Ok(AuthStatusResult {
                state: "unauthenticated".to_string(),
                accounts: Vec::new(),
            })
        }
    }

    // ------------------------------------------------------------------
    // Dynamic configOptions (Model + Reasoning Effort)
    // ------------------------------------------------------------------

    /// Refresh the model/config cache in one shared round.
    ///
    /// Concurrent callers join the round already in flight and await the
    /// same result instead of each issuing `model.get` + `config.get`.
    /// Ordinary callers skip the round while the success TTL (60s, also
    /// after a partial success) or the total-failure negative cache (5s)
    /// is fresh. `force` bypasses both caches but still joins a round
    /// already in flight. A total failure keeps the stale cached values,
    /// including the built-in defaults.
    async fn refresh_model_config(&self, force: bool) {
        refresh_model_config_round(
            &self.backend,
            &self.model_cache,
            force,
            self.model_refresh_failure_ttl,
        )
        .await
    }

    async fn build_config_options(&self) -> Vec<SessionConfigOptionSelect> {
        self.refresh_model_config(false).await;
        self.build_config_options_from_cache()
    }

    /// Build options from the cache as-is, without another refresh round.
    /// For callers that just attempted a refresh (session load, initial
    /// options in session/new), so one operation pays at most one round
    /// even when that round totally failed.
    fn build_config_options_from_cache(&self) -> Vec<SessionConfigOptionSelect> {
        config_options_from_cache(&self.model_cache)
    }

    /// Build options for one step of a multi-option operation, refreshing
    /// only on the first step that builds. Later steps reuse the cache so
    /// intermediate emits are preserved without extra refresh rounds.
    async fn build_config_options_once(
        &self,
        refresh_attempted: Option<&mut bool>,
    ) -> Vec<SessionConfigOptionSelect> {
        match refresh_attempted {
            Some(attempted) if *attempted => self.build_config_options_from_cache(),
            Some(attempted) => {
                let options = self.build_config_options().await;
                *attempted = true;
                options
            }
            None => self.build_config_options().await,
        }
    }

    pub async fn session_set_config_option(
        &self,
        params: SessionSetConfigOptionParams,
    ) -> Result<SessionSetConfigOptionResult, JsonRpcError> {
        self.session_set_config_option_inner(params, None).await
    }

    async fn session_set_config_option_inner(
        &self,
        params: SessionSetConfigOptionParams,
        refresh_attempted: Option<&mut bool>,
    ) -> Result<SessionSetConfigOptionResult, JsonRpcError> {
        let cid = params.config_id.trim();
        let val_str = params
            .value
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| params.value.to_string())
            .trim()
            .to_string();

        match cid {
            "mode" => {
                self.session_set_mode(SessionSetModeParams {
                    session_id: params.session_id.clone(),
                    mode_id: val_str,
                })
                .await?;
                let opts = self.build_config_options_once(refresh_attempted).await;
                return Ok(SessionSetConfigOptionResult {
                    config_options: opts,
                });
            }
            "model" => {
                if val_str.is_empty() {
                    return Err(JsonRpcError::invalid_params(
                        "model value must be non-empty",
                    ));
                }
                self.backend
                    .call_json(
                        "model.set",
                        None,
                        Some(&json!({ "model": val_str })),
                        None,
                        None,
                    )
                    .await
                    .map_err(|e| map_mused_error_to_rpc(&e))?;
                let mut cache = lock_model_cache(&self.model_cache);
                cache.selected_model = val_str.clone();
                if !cache.available_models.contains(&val_str) {
                    cache.available_models.push(val_str);
                }
            }
            "thought_level" => {
                let low = normalize_thought_level(&val_str);
                if !THOUGHT_LEVELS.contains(&low.as_str()) {
                    return Err(JsonRpcError::invalid_params(format!(
                        "Invalid thought_level {val_str:?}; expected one of {}",
                        THOUGHT_LEVELS.join(", ")
                    )));
                }
                let patch = json!({
                    "llm": {
                        "reasoning": {
                            "root_agent": { "effort": low },
                            "subagent": { "effort": low }
                        }
                    }
                });
                self.backend
                    .call_json("config.update", None, Some(&patch), None, None)
                    .await
                    .map_err(|e| map_mused_error_to_rpc(&e))?;
                lock_model_cache(&self.model_cache).thought_level = low;
            }
            _ => {
                return Err(JsonRpcError::invalid_params(format!(
                    "Unknown config option: {cid:?}"
                )));
            }
        }

        let opts = self.build_config_options_once(refresh_attempted).await;
        self.sink
            .session_update(
                &params.session_id,
                SessionUpdate::ConfigOptionUpdate {
                    config_options: opts.clone(),
                },
            )
            .await;
        if cid == "model" {
            let new_window = self.current_context_window().await;
            if let Some(sess) = self.sessions.lock().await.get_mut(&params.session_id) {
                sess.context.set_window_size(new_window);
            }
            self.emit_usage_update(&params.session_id).await;
        }
        Ok(SessionSetConfigOptionResult {
            config_options: opts,
        })
    }

    async fn current_context_window(&self) -> u64 {
        let cache = lock_model_cache(&self.model_cache);
        cache
            .model_windows
            .get(&cache.selected_model)
            .copied()
            .or_else(|| cache.model_windows.values().next().copied())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_CONTEXT_WINDOW_TOKENS)
    }

    async fn emit_usage_update(&self, session_id: &str) {
        let (used, size) = {
            let map = self.sessions.lock().await;
            let Some(sess) = map.get(session_id) else {
                return;
            };
            (sess.context.used_tokens(), sess.context.window_size)
        };
        self.sink
            .session_update(session_id, SessionUpdate::UsageUpdate { used, size })
            .await;
    }

    /// Keep the session title in sync after a turn.
    ///
    /// A title observed on the stream is applied synchronously (in-memory +
    /// store) before the prompt returns; it was already emitted as a
    /// `SessionInfoUpdate` by the streaming loop. When the stored title is
    /// still a placeholder/missing and the stream gave none, the remote
    /// `sessions.get` fetch runs in a spawned task so prompt return is not
    /// gated on that round trip; the task applies the title and emits the
    /// update when it lands, unless a newer non-placeholder title arrived
    /// meanwhile. `shutdown` joins in-flight fetches; a hard process exit
    /// can still lose one, in which case the title stays a placeholder and
    /// the next prompt retries the fetch.
    async fn sync_session_title(
        &self,
        session_id: &str,
        muse_session_id: &str,
        stream_title: Option<String>,
    ) {
        if let Some(new_title) = stream_title.filter(|t| !is_placeholder_title(t)) {
            apply_session_title(
                &self.sessions,
                &self.session_store,
                &self.sink,
                session_id,
                new_title,
                true,
                false,
            )
            .await;
            return;
        }
        let needs_remote_fetch = {
            let map = self.sessions.lock().await;
            map.get(session_id)
                .and_then(|s| s.title.as_deref())
                .map(is_placeholder_title)
                .unwrap_or(true)
        };
        if !needs_remote_fetch {
            return;
        }
        let backend = Arc::clone(&self.backend);
        let sink = Arc::clone(&self.sink);
        let sessions = Arc::clone(&self.sessions);
        let session_store = self.session_store.clone();
        let session_id = session_id.to_string();
        let muse_session_id = muse_session_id.to_string();
        let handle = tokio::spawn(async move {
            let mut path_params = HashMap::new();
            path_params.insert("id".to_string(), muse_session_id);
            let Ok(raw) = backend
                .call_json("sessions.get", Some(&path_params), None, None, None)
                .await
            else {
                return;
            };
            let Some(fetched) = raw
                .get("title")
                .or_else(|| raw.get("session").and_then(|s| s.get("title")))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|t| !is_placeholder_title(t))
                .map(str::to_string)
            else {
                return;
            };
            apply_session_title(
                &sessions,
                &session_store,
                &sink,
                &session_id,
                fetched,
                false,
                true,
            )
            .await;
        });
        let mut tasks = self
            .title_sync_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        tasks.retain(|t| !t.is_finished());
        tasks.push(handle);
    }

    // ------------------------------------------------------------------
    // Session Lifecycle
    // ------------------------------------------------------------------

    /// Remove any live session under `session_id` and close its bridge.
    /// Known-id callers run this before discovery so a previous stdio
    /// MCP process is gone before its replacement starts.
    async fn close_previous_session(&self, session_id: &str) {
        // Bind first: the sessions guard must drop before close().await,
        // or a slow bridge close stalls every unrelated session operation
        // (edition-2021 `if let` temporary scope would hold it).
        let prev = { self.sessions.lock().await.remove(session_id) };
        if let Some(prev) = prev {
            if let Some(bridge) = prev.mcp_bridge {
                bridge.close().await;
            }
        }
    }

    /// Discovery phase of attach: canonicalize cwd, build the confined
    /// workspace FS and MCP bridge, and run MCP discovery. Inserts
    /// nothing, writes no store record, and emits nothing, so it can
    /// overlap independent phases (session/start, refresh, history)
    /// and be discarded cleanly if one of them fails.
    /// `fs_session_id` may be a placeholder when the real id is not
    /// known yet; bind it via `PreparedSessionAttach::bind_session_id`
    /// before committing.
    async fn prepare_session_attach(
        &self,
        fs_session_id: &str,
        cwd: &str,
        mcp_servers: &[Value],
    ) -> PreparedSessionAttach {
        let cwd_path = if cwd.trim().is_empty() {
            std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
        } else {
            let p = PathBuf::from(cwd);
            p.canonicalize().unwrap_or(p)
        };

        let fs_caps = self.client_fs_caps().await;
        let client_terminal = self.client_supports_terminal().await;
        let local_fs = if cwd_path.is_dir() && !is_sensitive_root(&cwd_path, self.backend.env()) {
            ConfinedWorkspaceFS::new(
                fs_session_id,
                cwd_path.clone(),
                self.backend.env(),
                fs_caps,
                self.sink.fs_requester(),
                self.sink.permission_requester(),
                Arc::clone(&self.permissions),
                Some(self.workspace_store.clone()),
            )
            .ok()
            .map(|fs| {
                Arc::new(
                    fs.with_terminal(client_terminal, self.sink.terminal_requester())
                        .with_sink(Arc::clone(&self.sink)),
                )
            })
        } else {
            None
        };

        let bridge = SessionMcpBridge::new_pooled(
            mcp_servers,
            local_fs,
            self.backend.env(),
            Arc::clone(&self.mcp_pool),
        );
        bridge.discover().await;
        PreparedSessionAttach { cwd_path, bridge }
    }

    /// Commit phase of attach: store upsert, sessions-map insert, and
    /// MCP diagnostic notices, in the original order. Any session that
    /// appeared under the same id while discovery ran is closed first.
    async fn commit_session_attach(
        &self,
        session_id: &str,
        muse_session_id: &str,
        prepared: PreparedSessionAttach,
        title: Option<String>,
        archived: bool,
    ) {
        let PreparedSessionAttach { cwd_path, bridge } = prepared;
        let bridge = Arc::new(bridge);
        // Read after discovery (and after any overlapped refresh has
        // joined), so the window reflects the refreshed model.
        let window_size = self.current_context_window().await;
        self.close_previous_session(session_id).await;

        let prior_record = self.session_store.get(session_id).ok().flatten();
        let prior_preamble_hash = prior_record.as_ref().and_then(|r| r.preamble_hash.clone());
        let prior_preamble_block_hashes = prior_record
            .as_ref()
            .map(|r| r.preamble_block_hashes.clone())
            .unwrap_or_default();
        let prior_delivered_seq = prior_record
            .as_ref()
            .and_then(|r| r.last_delivered_seq)
            .unwrap_or(0);
        let prior_chat_event_seq = prior_record
            .as_ref()
            .and_then(|r| r.last_chat_event_seq)
            .unwrap_or(0);

        let mut fields = Map::new();
        fields.insert(
            "muse_session_id".into(),
            Value::String(muse_session_id.to_string()),
        );
        fields.insert("cwd".into(), Value::String(cwd_path.display().to_string()));
        if let Some(ref t) = title {
            fields.insert("title".into(), Value::String(t.clone()));
        }
        fields.insert("archived".into(), Value::Bool(archived));
        fields.insert(
            "mode".into(),
            Value::String(self.permissions.get_mode(session_id).as_str().to_string()),
        );
        let _ = self.session_store.upsert(session_id, fields);

        let bridge_for_notice = Arc::clone(&bridge);
        self.sessions.lock().await.insert(
            session_id.to_string(),
            SessionState {
                muse_session_id: muse_session_id.to_string(),
                cwd: cwd_path,
                title,
                archived,
                mcp_bridge: Some(bridge),
                sent_context_preamble: false,
                last_preamble_hash: prior_preamble_hash,
                preamble_block_hashes: prior_preamble_block_hashes,
                needs_compaction_refresh: false,
                pending_reload_refresh: false,
                pending_fork_context: None,
                pending_skill: None,
                turn_gate: Arc::new(Mutex::new(())),
                queued_cancels: Vec::new(),
                pending_cancels: Vec::new(),
                active_cancel: None,
                active_turn_id: 0,
                last_stream_seq: prior_delivered_seq,
                last_chat_event_seq: prior_chat_event_seq,
                context: ContextCategoryBreakdown::new(window_size),
                last_browser_task_id: None,
                active_subagents: BTreeMap::new(),
                warned_high_context: false,
            },
        );
        self.emit_mcp_diagnostic_notices(session_id, &bridge_for_notice)
            .await;
    }

    async fn attach_session(
        &self,
        session_id: &str,
        muse_session_id: &str,
        cwd: &str,
        mcp_servers: &[Value],
        title: Option<String>,
        archived: bool,
    ) {
        self.close_previous_session(session_id).await;
        let prepared = self
            .prepare_session_attach(session_id, cwd, mcp_servers)
            .await;
        self.commit_session_attach(session_id, muse_session_id, prepared, title, archived)
            .await;
    }

    /// Compute the available-commands update (synchronous skill-catalog
    /// scan) on the blocking pool so it overlaps the async session
    /// phases. Callers await the handle at the original emit point, so
    /// update order is unchanged.
    fn spawn_available_commands(&self, cwd: &str) -> tokio::task::JoinHandle<SessionUpdate> {
        let cwd = PathBuf::from(cwd);
        let env = self.backend.env().cloned();
        tokio::task::spawn_blocking(move || {
            build_available_commands_update_for_workspace(Some(&cwd), env.as_ref())
        })
    }

    async fn await_available_commands(
        handle: tokio::task::JoinHandle<SessionUpdate>,
    ) -> SessionUpdate {
        // A panicked scan degrades to the non-workspace command list
        // instead of failing session creation.
        handle
            .await
            .unwrap_or_else(|_| build_available_commands_update())
    }

    pub async fn session_new(
        &self,
        params: SessionNewParams,
    ) -> Result<SessionNewResult, JsonRpcError> {
        let body = json!({
            "method": "/api/session/start",
            "params": { "origin": "fresh", "lifecycle": "persistent" }
        });
        // Independent phases overlap: backend session/start, MCP
        // discovery, the model/config refresh round, and the skill
        // catalog scan. Nothing is committed (sessions map, store,
        // emits, config loop) until session/start succeeds, so a start
        // failure leaves no partial session; the prepared bridge is
        // closed instead. Error precedence is unchanged: the start
        // error is the one returned.
        let commands = self.spawn_available_commands(&params.cwd);
        let (start_res, mut prepared, ()) = tokio::join!(
            self.backend
                .call_json("session.start", None, Some(&body), None, None),
            self.prepare_session_attach(
                "",
                &params.cwd,
                params.mcp_servers.as_deref().unwrap_or(&[]),
            ),
            self.refresh_model_config(false),
        );
        let res = match start_res {
            Ok(res) => res,
            Err(e) => {
                prepared.discard().await;
                let _ = commands.await;
                return Err(map_mused_error_to_rpc(&e));
            }
        };

        let nested = res.get("session").and_then(|v| v.as_object());
        let muse_sid = nested
            .and_then(|n| n.get("session_id").and_then(|v| v.as_str()))
            .or_else(|| res.get("session_id").and_then(|v| v.as_str()))
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| Uuid::new_v4().simple().to_string());
        let title = nested
            .and_then(|n| n.get("title").and_then(|v| v.as_str()))
            .or_else(|| res.get("title").and_then(|v| v.as_str()))
            .map(str::to_string);

        prepared.bind_session_id(&muse_sid);
        self.commit_session_attach(&muse_sid, &muse_sid, prepared, title, false)
            .await;

        // The refresh round already ran overlapped above, before this
        // strictly serial config loop; mutations in the loop update
        // the cache themselves, so final options match the serial
        // order and the loop never triggers a second round.
        let mut refresh_attempted = true;
        if let Some(ref init_opts) = params.config_options {
            for item in init_opts {
                if let (Some(cid), Some(val)) = (
                    item.get("id").and_then(|v| v.as_str()),
                    item.get("value").cloned(),
                ) {
                    let _ = self
                        .session_set_config_option_inner(
                            SessionSetConfigOptionParams {
                                session_id: muse_sid.clone(),
                                config_id: cid.to_string(),
                                value: val,
                            },
                            Some(&mut refresh_attempted),
                        )
                        .await;
                }
            }
        }

        let opts = self.build_config_options_from_cache();
        let window_size = self.current_context_window().await;
        if let Some(sess) = self.sessions.lock().await.get_mut(&muse_sid) {
            sess.context.set_window_size(window_size);
        }
        self.sink
            .session_update(&muse_sid, Self::await_available_commands(commands).await)
            .await;
        self.emit_usage_update(&muse_sid).await;

        Ok(SessionNewResult {
            session_id: muse_sid.clone(),
            modes: self.permissions.mode_state(&muse_sid),
            config_options: opts,
        })
    }

    pub async fn session_list(
        &self,
        params: SessionListParams,
    ) -> Result<SessionListResult, JsonRpcError> {
        let archived_filter = params
            .archived
            .as_deref()
            .unwrap_or("exclude")
            .trim()
            .to_ascii_lowercase();
        // Lightweight local projection (cwd/title/updated_at) for
        // the remote-success merge; the full record decode runs
        // only on the remote-failure fallback below.
        let stored = self.session_store.list_projection().unwrap_or_default();

        // Borrow items from the shared cached payload on success;
        // the fallback owns serialized full records.
        enum RemoteItems {
            Shared(Arc<Value>),
            Owned(Vec<Value>),
        }
        let remote = match self
            .backend
            .call_json_arc("sessions.list", None, None, None, None)
            .await
        {
            Ok(raw) => RemoteItems::Shared(raw),
            Err(_) => RemoteItems::Owned(
                self.session_store
                    .all()
                    .unwrap_or_default()
                    .values()
                    .filter_map(|r| serde_json::to_value(r).ok())
                    .collect(),
            ),
        };
        let remote_items: &[Value] = match &remote {
            RemoteItems::Shared(raw) => match raw.as_ref() {
                Value::Array(arr) => arr,
                Value::Object(map) => ["sessions", "items", "threads"]
                    .iter()
                    .find_map(|k| map.get(*k).and_then(Value::as_array))
                    .map(Vec::as_slice)
                    .unwrap_or(&[]),
                _ => &[],
            },
            RemoteItems::Owned(items) => items,
        };

        let target_cwd = params.cwd.as_deref().map(|c| {
            let p = PathBuf::from(c);
            p.canonicalize().unwrap_or(p)
        });

        let mut sessions = Vec::new();
        // Many sessions share one cwd; canonicalize each distinct
        // cwd once per list call instead of once per session, and
        // resolve the process cwd fallback at most once.
        let mut cwd_canon: HashMap<String, PathBuf> = HashMap::new();
        let mut process_cwd: Option<String> = None;
        for item in remote_items {
            let sid = item
                .get("session_id")
                .or_else(|| item.get("id"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("");
            if sid.is_empty() {
                continue;
            }
            let is_arch = is_archived_record(item);
            if archived_filter == "exclude" && is_arch {
                continue;
            }
            if archived_filter == "only" && !is_arch {
                continue;
            }
            let local_meta = stored.get(sid);
            let item_cwd: &str = match local_meta
                .and_then(|m| m.cwd.as_deref())
                .or_else(|| item.get("cwd").and_then(|v| v.as_str()))
            {
                Some(cwd) => cwd,
                None => process_cwd.get_or_insert_with(|| {
                    std::env::current_dir()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|_| ".".to_string())
                }),
            };
            if let Some(ref tc) = target_cwd {
                let ic_canon = cwd_canon.entry(item_cwd.to_string()).or_insert_with(|| {
                    let ic = PathBuf::from(item_cwd);
                    ic.canonicalize().unwrap_or(ic)
                });
                if ic_canon != tc {
                    continue;
                }
            }
            let item_cwd = item_cwd.to_string();
            let title = item
                .get("title")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .or_else(|| local_meta.and_then(|m| m.title.clone()));
            let updated_at = iso_timestamp(item.get("updated_at")).or_else(|| {
                local_meta.and_then(|m| {
                    if m.updated_at > 0.0 {
                        iso_timestamp(Some(&json!(m.updated_at)))
                    } else {
                        None
                    }
                })
            });
            sessions.push(SessionInfo {
                session_id: sid.to_string(),
                cwd: item_cwd,
                title,
                updated_at,
                archived: is_arch,
            });
        }
        Ok(SessionListResult { sessions })
    }

    /// Fetch raw chat history; `None` on failure (callers treat a
    /// failed history fetch as no history, as before). Fetch-only, so
    /// it can overlap attach/discovery and refresh; rendering happens
    /// after the join, against the committed session.
    async fn fetch_history_raw(&self, muse_session_id: &str, limit: &str) -> Option<Value> {
        let query = vec![
            ("session_id".to_string(), muse_session_id.to_string()),
            ("limit".to_string(), limit.to_string()),
        ];
        self.backend
            .call_json("chat.history", None, None, Some(&query), None)
            .await
            .ok()
    }

    /// Render fetched history into replay chunks, in history order.
    async fn replay_history_raw(&self, session_id: &str, muse_session_id: &str, raw: Value) {
        let (ordered, _) = extract_history_events_owned(raw, None);
        let window_size = self.current_context_window().await;
        let computed_ctx = compute_context_from_history(&ordered, window_size);
        if let Some(sess) = self.sessions.lock().await.get_mut(session_id) {
            sess.context = computed_ctx;
        }
        let mut choices_map = HashMap::new();
        for ev in &ordered {
            if let Some(p) = ev.get("payload") {
                if widget_choices_maybe_present(p) {
                    choices_map.extend(extract_widget_choices(p));
                }
            }
        }
        let download_root = &self.backend.paths().download_dir;
        let mut vm_links = VmImageStreamFilter::for_replay(download_root.clone(), muse_session_id);
        let mut emitted_visible = String::new();
        let mut need_part_separator = false;

        // Bounded-parallel pre-render of assistant messages: replay
        // feed is a disk-index lookup (no downloads), but each lookup
        // stats candidate buckets, so messages render concurrently
        // through forked filters sharing one bucket snapshot. Emit
        // below stays in history order; each message's inline paths
        // merge into the dedupe set at its own position, and chunk
        // count/separators are unchanged (no coalescing).
        let choices_map = Arc::new(choices_map);
        let render_semaphore = Arc::new(Semaphore::new(8));
        type PreRendered = tokio::task::JoinHandle<(String, Vec<String>)>;
        let mut pre_rendered: Vec<Option<PreRendered>> = (0..ordered.len()).map(|_| None).collect();
        for (idx, ev) in ordered.iter().enumerate() {
            if ev.get("event_name").and_then(|v| v.as_str()) != Some("message.assistant") {
                continue;
            }
            let txt = event_text_ref(ev);
            if txt.is_empty() || is_commentary_payload(ev.get("payload").unwrap_or(ev)) {
                continue;
            }
            let Some(mut fork) = vm_links.fork_for_replay() else {
                continue;
            };
            let backend = Arc::clone(&self.backend);
            let choices = Arc::clone(&choices_map);
            let semaphore = Arc::clone(&render_semaphore);
            let txt = txt.to_string();
            pre_rendered[idx] = Some(tokio::spawn(async move {
                let _permit = semaphore.acquire().await;
                let text = replace_widget_tokens(&txt, &choices);
                let mut rendered = fork.feed(&text, &backend).await;
                rendered.push_str(&fork.flush());
                let paths: Vec<String> = fork.rendered_inline_paths.into_iter().collect();
                (rendered, paths)
            }));
        }

        for (idx, ev) in ordered.iter().enumerate() {
            let ev_name = ev.get("event_name").and_then(|v| v.as_str()).unwrap_or("");
            let payload = ev.get("payload").unwrap_or(ev);

            if ev_name == "message.user" {
                let txt = event_text_ref(ev);
                if txt.is_empty() {
                    continue;
                }
                emitted_visible.clear();
                vm_links.rendered_inline_paths.clear();
                need_part_separator = false;
                self.sink
                    .session_update(
                        session_id,
                        SessionUpdate::UserMessageChunk {
                            content: TextContentBlock::new(txt.to_string()),
                        },
                    )
                    .await;
                continue;
            }

            if ev_name == "delta.presentation" {
                let pres_kind = payload
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim();
                if pres_kind.eq_ignore_ascii_case("browser_task") {
                    continue;
                }
                let resources = if resources_maybe_present(ev) {
                    parse_resources(ev)
                } else {
                    Vec::new()
                };
                for res in resources {
                    let raw_label = res
                        .get("label")
                        .and_then(|v| v.as_str())
                        .map(sanitize_markdown_label)
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            res.get("name")
                                .and_then(|v| v.as_str())
                                .map(sanitize_markdown_label)
                                .filter(|s| !s.is_empty())
                        });
                    let Some(rpath) = res.get("remote_path").and_then(|v| v.as_str()) else {
                        continue;
                    };
                    let Ok(norm_rpath) = normalize_remote_path(rpath) else {
                        continue;
                    };
                    if vm_links.rendered_inline_paths.contains(&norm_rpath) {
                        continue;
                    }
                    let fname = safe_leaf_filename(&norm_rpath);
                    let disp = raw_label.unwrap_or_else(|| fname.clone());
                    let mime = res
                        .get("mime_type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .trim()
                        .to_ascii_lowercase();
                    let kind = res
                        .get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("file")
                        .trim()
                        .to_ascii_lowercase();
                    let is_media = matches!(kind.as_str(), "image" | "video" | "audio")
                        || mime.starts_with("image/")
                        || mime.starts_with("video/")
                        || mime.starts_with("audio/");

                    let copy = vm_links.replay_downloaded_file(&norm_rpath, &fname);
                    let rendered = if let Some(copy) = copy {
                        let abs_path = copy.canonicalize().unwrap_or(copy);
                        if is_media {
                            format!("![{disp}]({})", abs_path.display())
                        } else {
                            let sz = res
                                .get("size_bytes")
                                .and_then(|v| v.as_u64())
                                .or_else(|| std::fs::metadata(&abs_path).ok().map(|m| m.len()))
                                .unwrap_or(0);
                            if sz > 0 {
                                format!("[{disp}]({}) ({})", abs_path.display(), format_size(sz))
                            } else {
                                format!("[{disp}]({})", abs_path.display())
                            }
                        }
                    } else {
                        format!("`{disp}` (`{norm_rpath}` — not cached locally)")
                    };

                    let sep = if !is_media {
                        file_attachment_separator(&emitted_visible)
                    } else {
                        leading_block_separator(&emitted_visible)
                    };
                    let chunk = format!("{sep}{rendered}");
                    emitted_visible.push_str(&chunk);
                    self.sink
                        .session_update(
                            session_id,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(chunk),
                            },
                        )
                        .await;
                    need_part_separator = true;
                }
                continue;
            }

            if ev_name == "message.assistant" {
                let txt = event_text_ref(ev);
                if txt.is_empty() {
                    continue;
                }
                if is_commentary_payload(payload) {
                    self.sink
                        .session_update(
                            session_id,
                            SessionUpdate::AgentThoughtChunk {
                                content: TextContentBlock::new(txt.to_string()),
                            },
                        )
                        .await;
                } else {
                    let rendered = match pre_rendered[idx].take() {
                        Some(handle) => {
                            let (rendered, paths) = handle.await.unwrap_or_default();
                            vm_links.rendered_inline_paths.extend(paths);
                            rendered
                        }
                        None => {
                            let text = replace_widget_tokens(txt, &choices_map);
                            let mut rendered = vm_links.feed(&text, &self.backend).await;
                            rendered.push_str(&vm_links.flush());
                            rendered
                        }
                    };
                    if !rendered.is_empty() {
                        let chunk = if need_part_separator && !emitted_visible.is_empty() {
                            let sep = leading_block_separator(&emitted_visible);
                            format!("{sep}{}", rendered.trim_start_matches('\n'))
                        } else {
                            rendered
                        };
                        emitted_visible.push_str(&chunk);
                        self.sink
                            .session_update(
                                session_id,
                                SessionUpdate::AgentMessageChunk {
                                    content: TextContentBlock::new(chunk),
                                },
                            )
                            .await;
                        need_part_separator = true;
                    }
                }
            }
        }
    }

    /// Deliver proactive assistant messages posted after `after_seq` as one
    /// background-update block, identical to the pre-overlap rendering.
    /// Runs as a spawned task overlapped with `chat.subscribe`; the caller
    /// joins it before dispatch and reuses its seq as the turn baseline.
    /// Persist one prompt turn's coalesced session fields (preamble
    /// hashes + final seqs) in a single blocking store write, awaited
    /// before the prompt returns/errors: the same final state is
    /// durable at the turn boundary as with the old per-round upserts,
    /// without rewriting/fsyncing the whole store every round.
    async fn flush_pending_session_fields(&self, session_id: &str, fields: Map<String, Value>) {
        if fields.is_empty() {
            return;
        }
        let store = self.session_store.clone();
        let session_id = session_id.to_string();
        let _ = tokio::task::spawn_blocking(move || store.upsert(&session_id, fields)).await;
    }

    /// Flush the session fields together with how far the chat was delivered.
    async fn flush_position(
        &self,
        session_id: &str,
        fields: &mut Map<String, Value>,
        last_seq: i64,
        last_chat_seq: i64,
    ) {
        if last_seq > 0 {
            fields.insert("last_delivered_seq".into(), json!(last_seq));
        }
        if last_chat_seq > 0 {
            fields.insert("last_chat_event_seq".into(), json!(last_chat_seq));
        }
        self.flush_pending_session_fields(session_id, std::mem::take(fields))
            .await;
    }

    /// Ask the user what Muse wants to know. Returns the answer as the next message to Muse.
    /// Without an answer the options stay in the chat as text.
    async fn ask_questions(
        &self,
        session_id: &str,
        questions: &[ChoiceQuestion],
        cancel: &CancellationToken,
    ) -> Option<String> {
        let reply = match self.sink.elicitation_requester() {
            Some(client) => tokio::select! {
                biased;
                _ = cancel.cancelled() => return None,
                reply = client.create_elicitation(question_form(session_id, questions)) => reply,
            },
            None => Err(JsonRpcError::internal_error("the client cannot be asked")),
        };
        let answer = match reply {
            Ok(reply) => answer_message(questions, &reply),
            Err(err) => {
                tracing::warn!("could not ask the user: {}", err.message);
                None
            }
        };
        if answer.is_none() {
            self.emit_text(session_id, questions_as_text(questions))
                .await;
        }
        answer
    }

    async fn emit_text(&self, session_id: &str, text: impl Into<String>) {
        self.sink
            .session_update(
                session_id,
                SessionUpdate::AgentMessageChunk {
                    content: TextContentBlock::new(text),
                },
            )
            .await;
    }

    /// Start delivering what Muse posted in the chat after `after_seq`. `result` keeps the outcome
    /// for a turn that fails before it takes over the returned handle.
    fn spawn_catch_up(
        &self,
        session_id: &str,
        muse_sid: &str,
        after_seq: i64,
        tracked_chat_seq: i64,
        result: &Arc<StdMutex<Option<ProactiveCatchUp>>>,
    ) -> ProactiveCatchUpHandle {
        let backend = Arc::clone(&self.backend);
        let sink = Arc::clone(&self.sink);
        let sessions = Arc::clone(&self.sessions);
        let result = Arc::clone(result);
        let session_id = session_id.to_string();
        let muse_sid = muse_sid.to_string();
        tokio::spawn(async move {
            let catch_up = Self::deliver_missed_proactive_updates(
                backend,
                sink,
                session_id.clone(),
                muse_sid,
                after_seq,
            )
            .await;
            if catch_up.caught_up_seq > after_seq {
                let caught = tracked_chat_seq.max(catch_up.caught_up_seq);
                if let Some(sess) = sessions.lock().await.get_mut(&session_id) {
                    sess.last_chat_event_seq = sess.last_chat_event_seq.max(caught);
                }
            }
            if let Ok(mut cell) = result.lock() {
                *cell = Some(catch_up);
            }
            catch_up
        })
    }

    async fn deliver_missed_proactive_updates(
        backend: Arc<dyn MuseBackend>,
        sink: Arc<dyn AcpClientSink>,
        session_id: String,
        muse_session_id: String,
        after_seq: i64,
    ) -> ProactiveCatchUp {
        let query = vec![
            ("session_id".to_string(), muse_session_id.clone()),
            ("limit".to_string(), "25".to_string()),
        ];
        // One retry: a transient history failure must not lose the missed
        // update (a baseline-only fallback fetch would skip past it).
        let mut raw = None;
        for _ in 0..2 {
            match backend
                .call_json("chat.history", None, None, Some(&query), None)
                .await
            {
                Ok(value) => {
                    raw = Some(value);
                    break;
                }
                Err(_) => continue,
            }
        }
        let Some(raw) = raw else {
            return ProactiveCatchUp {
                caught_up_seq: after_seq,
                history_max_seq: None,
                fetched: false,
            };
        };
        let (raw_count, min_seq, mut history_max_seq) = history_seq_bounds(&raw);
        let (mut ordered, _) = extract_history_events_owned(raw, Some(after_seq));
        if raw_count >= 25 && min_seq.is_some_and(|min| min > after_seq + 1) {
            // Seq-gap fallback: a full window whose oldest event is already
            // past `after_seq + 1` may have truncated missed updates older
            // than the window. Fetch a wider window once and deliver from
            // it; a sparse-but-complete history returns the same events.
            let wide_query = vec![
                ("session_id".to_string(), muse_session_id.clone()),
                ("limit".to_string(), "200".to_string()),
            ];
            if let Ok(wide_raw) = backend
                .call_json("chat.history", None, None, Some(&wide_query), None)
                .await
            {
                let (wide_count, _, wide_max) = history_seq_bounds(&wide_raw);
                if wide_count > raw_count {
                    ordered = extract_history_events_owned(wide_raw, Some(after_seq)).0;
                    history_max_seq = wide_max;
                }
            }
        }
        if ordered.is_empty() {
            return ProactiveCatchUp {
                caught_up_seq: after_seq,
                history_max_seq,
                fetched: true,
            };
        }
        let mut choices_map = HashMap::new();
        for ev in &ordered {
            if let Some(p) = ev.get("payload") {
                if widget_choices_maybe_present(p) {
                    choices_map.extend(extract_widget_choices(p));
                }
            }
        }
        let dl_dir = download_dir_for(
            Some(&backend.paths().download_dir),
            Some(&muse_session_id),
            backend.env(),
        );
        let mut vm_links = VmImageStreamFilter::new(dl_dir.clone());
        let mut max_seq = after_seq;
        let mut missed_parts = Vec::new();
        for ev in &ordered {
            if let Some(seq) = ev.get("seq").and_then(|v| v.as_i64()) {
                if seq > max_seq {
                    max_seq = seq;
                }
            }
            let ev_name = ev.get("event_name").and_then(|v| v.as_str()).unwrap_or("");
            let payload = ev.get("payload").unwrap_or(ev);
            if ev_name == "delta.presentation" && is_main_stream_surface(payload) {
                let resources = if resources_maybe_present(ev) {
                    parse_resources(ev)
                } else {
                    Vec::new()
                };
                let files = auto_download_resources(
                    &backend,
                    &resources,
                    &dl_dir,
                    &vm_links.rendered_inline_paths,
                )
                .await;
                missed_parts.extend(render_attachments_markdown(&files, &HashSet::new(), ""));
                continue;
            }
            if ev_name != "message.assistant" || is_commentary_payload(payload) {
                continue;
            }
            let txt = event_text_ref(ev);
            if txt.is_empty() {
                continue;
            }
            let rendered = replace_widget_tokens(txt, &choices_map);
            let mut visible = vm_links.feed(rendered.trim(), &backend).await;
            visible.push_str(&vm_links.flush());
            if !visible.is_empty() {
                missed_parts.push(visible);
            }
        }
        if !missed_parts.is_empty() {
            let block = format!(
                "> *Background update from Muse while ACP was idle:*\n\n{}\n\n---\n\n",
                missed_parts.join("\n\n")
            );
            sink.session_update(
                &session_id,
                SessionUpdate::AgentMessageChunk {
                    content: TextContentBlock::new(block),
                },
            )
            .await;
        }
        ProactiveCatchUp {
            caught_up_seq: max_seq,
            history_max_seq,
            fetched: true,
        }
    }

    pub async fn session_load(
        &self,
        params: SessionLoadParams,
    ) -> Result<SessionLoadResult, JsonRpcError> {
        let stored = self.session_store.get(&params.session_id).ok().flatten();
        let muse_sid = stored
            .as_ref()
            .and_then(|s| s.muse_session_id.clone())
            .unwrap_or_else(|| params.session_id.clone());
        if let Some(mode) = stored.as_ref().and_then(|s| s.mode.as_deref()) {
            let _ = self.permissions.set_mode(&params.session_id, mode);
        }

        // Attach/discovery, history fetch, refresh, and the skill scan
        // overlap; replay rendering and emits keep the original order
        // (diagnostics, replay chunks, commands, usage) after the join.
        let commands = self.spawn_available_commands(&params.cwd);
        let ((), raw_history, ()) = tokio::join!(
            self.attach_session(
                &params.session_id,
                &muse_sid,
                &params.cwd,
                params.mcp_servers.as_deref().unwrap_or(&[]),
                stored.as_ref().and_then(|s| s.title.clone()),
                stored.as_ref().map(|s| s.archived).unwrap_or(false),
            ),
            self.fetch_history_raw(&muse_sid, "50"),
            self.refresh_model_config(false),
        );
        if let Some(raw) = raw_history {
            self.replay_history_raw(&params.session_id, &muse_sid, raw)
                .await;
        }
        self.sink
            .session_update(
                &params.session_id,
                Self::await_available_commands(commands).await,
            )
            .await;
        let opts = self.build_config_options_from_cache();
        let window_size = self.current_context_window().await;
        if let Some(sess) = self.sessions.lock().await.get_mut(&params.session_id) {
            sess.context.set_window_size(window_size);
        }
        self.emit_usage_update(&params.session_id).await;
        Ok(SessionLoadResult {
            modes: self.permissions.mode_state(&params.session_id),
            config_options: opts,
        })
    }

    pub async fn session_fork(
        &self,
        params: SessionForkParams,
    ) -> Result<SessionForkResult, JsonRpcError> {
        let parent_stored = self.session_store.get(&params.session_id).ok().flatten();
        let parent_muse_sid = {
            let map = self.sessions.lock().await;
            map.get(&params.session_id)
                .map(|s| s.muse_session_id.clone())
        }
        .or_else(|| {
            parent_stored
                .as_ref()
                .and_then(|s| s.muse_session_id.clone())
        })
        .unwrap_or_else(|| params.session_id.clone());

        let fork_cwd = if !params.cwd.trim().is_empty() {
            params.cwd.clone()
        } else {
            parent_stored
                .as_ref()
                .and_then(|s| s.cwd.clone())
                .unwrap_or_default()
        };

        // Create a fresh Muse cloud thread for the fork, overlapped
        // with pulling the recent parent transcript (up to 30 events,
        // capped to ~8 KB) as seed context for Turn 1. The history
        // fetch emits nothing, so visible order is unchanged; a
        // session/new failure still wins and leaves no partial fork,
        // and a history failure still just means no seed.
        let (new_res, raw_history) = tokio::join!(
            self.session_new(SessionNewParams {
                cwd: fork_cwd,
                additional_directories: None,
                mcp_servers: params.mcp_servers,
                config_options: params.config_options,
            }),
            self.fetch_history_raw(&parent_muse_sid, "30"),
        );
        let new_res = new_res?;

        // Copy parent mode if set.
        if let Some(mode) = parent_stored.as_ref().and_then(|s| s.mode.as_deref()) {
            let _ = self.permissions.set_mode(&new_res.session_id, mode);
        }

        if let Some(raw) = raw_history {
            let (ordered, _) = extract_history_events_owned(raw, None);
            let mut excerpts = Vec::new();
            let mut total_chars = 0usize;
            for ev in ordered.iter().rev() {
                let ev_name = ev.get("event_name").and_then(|v| v.as_str()).unwrap_or("");
                let role = match ev_name {
                    "message.user" => "User",
                    "message.assistant" => {
                        if is_commentary_payload(ev.get("payload").unwrap_or(ev)) {
                            continue;
                        }
                        "Assistant"
                    }
                    _ => continue,
                };
                let txt = event_text_ref(ev);
                let trimmed = txt.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let snippet: String = if trimmed.chars().count() > 1000 {
                    format!("{}...", trimmed.chars().take(997).collect::<String>())
                } else {
                    trimmed.to_string()
                };
                let entry = format!("**{role}:** {snippet}");
                if total_chars + entry.len() > 8000 && !excerpts.is_empty() {
                    break;
                }
                total_chars += entry.len();
                excerpts.push(entry);
            }
            if !excerpts.is_empty() {
                excerpts.reverse();
                let seed = format!(
                    "[Forked Session Context from `{parent_muse_sid}`]\n\
                     This thread was forked from an earlier conversation. Continue seamlessly from this prior context:\n\n{}",
                    excerpts.join("\n\n")
                );
                if let Some(sess) = self.sessions.lock().await.get_mut(&new_res.session_id) {
                    sess.pending_fork_context = Some(seed);
                }
            }
        }

        Ok(SessionForkResult {
            session_id: new_res.session_id,
            modes: new_res.modes,
            config_options: new_res.config_options,
        })
    }

    pub async fn session_resume(
        &self,
        params: SessionLoadParams,
    ) -> Result<SessionLoadResult, JsonRpcError> {
        let stored = self.session_store.get(&params.session_id).ok().flatten();
        let muse_sid = stored
            .as_ref()
            .and_then(|s| s.muse_session_id.clone())
            .unwrap_or_else(|| params.session_id.clone());
        if let Some(mode) = stored.as_ref().and_then(|s| s.mode.as_deref()) {
            let _ = self.permissions.set_mode(&params.session_id, mode);
        }

        // Attach/discovery, history fetch, refresh, and the skill scan
        // overlap (refresh and history were serial here); emits keep
        // the original order (diagnostics, commands, usage) and no
        // replay chunks are emitted, as before.
        let commands = self.spawn_available_commands(&params.cwd);
        let ((), raw_history, ()) = tokio::join!(
            self.attach_session(
                &params.session_id,
                &muse_sid,
                &params.cwd,
                params.mcp_servers.as_deref().unwrap_or(&[]),
                stored.as_ref().and_then(|s| s.title.clone()),
                stored.as_ref().map(|s| s.archived).unwrap_or(false),
            ),
            self.fetch_history_raw(&muse_sid, "50"),
            self.refresh_model_config(false),
        );
        self.sink
            .session_update(
                &params.session_id,
                Self::await_available_commands(commands).await,
            )
            .await;
        let opts = self.build_config_options_from_cache();
        let window_size = self.current_context_window().await;
        if let Some(raw) = raw_history {
            let (ordered, _) = extract_history_events_owned(raw, None);
            let computed = compute_context_from_history(&ordered, window_size);
            if let Some(sess) = self.sessions.lock().await.get_mut(&params.session_id) {
                sess.context = computed;
            }
        } else if let Some(sess) = self.sessions.lock().await.get_mut(&params.session_id) {
            sess.context.set_window_size(window_size);
        }
        self.emit_usage_update(&params.session_id).await;
        Ok(SessionLoadResult {
            modes: self.permissions.mode_state(&params.session_id),
            config_options: opts,
        })
    }

    /// Park a steering cancel in the session registry instead of
    /// joining it on a slash/error exit; the next dispatch joins it
    /// before `chat.stream`, close/shutdown drain it. Falls back to
    /// joining inline when the session is already gone.
    async fn register_pending_cancel(
        &self,
        session_id: &str,
        handle: Option<crate::streaming::SteeringCancelHandle>,
    ) {
        let Some(handle) = handle else { return };
        let mut handle = Some(handle);
        {
            let mut sessions = self.sessions.lock().await;
            if let Some(sess) = sessions.get_mut(session_id) {
                sess.pending_cancels
                    .push(handle.take().expect("handle present"));
            }
        }
        if let Some(handle) = handle {
            crate::streaming::join_steering_cancel(Some(handle)).await;
        }
    }

    pub async fn session_close(&self, session_id: &str) -> Result<(), JsonRpcError> {
        // Bind first so the sessions guard drops before cancellation and
        // bridge close; see attach_session.
        let removed = { self.sessions.lock().await.remove(session_id) };
        if let Some(sess) = removed {
            if let Some(cancel) = sess.active_cancel {
                cancel.cancel();
            }
            for (_, queued) in sess.queued_cancels {
                queued.cancel();
            }
            crate::streaming::join_steering_cancels(sess.pending_cancels).await;
            if let Some(bridge) = sess.mcp_bridge {
                bridge.close().await;
            }
        }
        self.permissions.clear_session(session_id);
        Ok(())
    }

    async fn resolve_muse_sid(&self, session_id: &str) -> String {
        if let Some(s) = self.sessions.lock().await.get(session_id) {
            return s.muse_session_id.clone();
        }
        self.session_store
            .get(session_id)
            .ok()
            .flatten()
            .and_then(|r| r.muse_session_id)
            .unwrap_or_else(|| session_id.to_string())
    }

    pub async fn session_delete(&self, session_id: &str) -> Result<(), JsonRpcError> {
        let muse_sid = self.resolve_muse_sid(session_id).await;
        self.backend
            .call_json(
                "session.delete",
                None,
                Some(&json!({ "method": "/api/session/delete", "session_id": muse_sid })),
                None,
                None,
            )
            .await
            .map_err(|e| map_mused_error_to_rpc(&e))?;
        self.session_close(session_id).await?;
        let _ = self.session_store.remove(session_id);
        Ok(())
    }

    pub async fn session_archive(&self, session_id: &str) -> Result<(), JsonRpcError> {
        let muse_sid = self.resolve_muse_sid(session_id).await;
        self.backend
            .call_json(
                "session.archive",
                None,
                Some(&json!({ "method": "/api/session/archive", "session_id": muse_sid })),
                None,
                None,
            )
            .await
            .map_err(|e| map_mused_error_to_rpc(&e))?;
        if let Some(s) = self.sessions.lock().await.get_mut(session_id) {
            s.archived = true;
        }
        let mut fields = Map::new();
        fields.insert("muse_session_id".into(), Value::String(muse_sid));
        fields.insert("archived".into(), Value::Bool(true));
        let _ = self.session_store.upsert(session_id, fields);
        Ok(())
    }

    pub async fn session_unarchive(&self, session_id: &str) -> Result<(), JsonRpcError> {
        let muse_sid = self.resolve_muse_sid(session_id).await;
        self.backend
            .call_json(
                "session.unarchive",
                None,
                Some(&json!({ "method": "/api/session/unarchive", "session_id": muse_sid })),
                None,
                None,
            )
            .await
            .map_err(|e| map_mused_error_to_rpc(&e))?;
        if let Some(s) = self.sessions.lock().await.get_mut(session_id) {
            s.archived = false;
        }
        let mut fields = Map::new();
        fields.insert("muse_session_id".into(), Value::String(muse_sid));
        fields.insert("archived".into(), Value::Bool(false));
        let _ = self.session_store.upsert(session_id, fields);
        Ok(())
    }

    pub async fn session_set_title(
        &self,
        params: SessionSetTitleParams,
    ) -> Result<SessionSetTitleResult, JsonRpcError> {
        let clean = params.title.trim().to_string();
        if clean.is_empty() {
            return Err(JsonRpcError::invalid_params("title must be non-empty"));
        }
        let muse_sid = self.resolve_muse_sid(&params.session_id).await;
        self.backend
            .call_json(
                "session.rename",
                None,
                Some(&json!({ "session_id": muse_sid, "title": clean })),
                None,
                None,
            )
            .await
            .map_err(|e| map_mused_error_to_rpc(&e))?;
        if let Some(s) = self.sessions.lock().await.get_mut(&params.session_id) {
            s.title = Some(clean.clone());
        }
        let mut fields = Map::new();
        fields.insert("muse_session_id".into(), Value::String(muse_sid));
        fields.insert("title".into(), Value::String(clean.clone()));
        let _ = self.session_store.upsert(&params.session_id, fields);
        self.sink
            .session_update(
                &params.session_id,
                SessionUpdate::SessionInfoUpdate {
                    title: Some(clean.clone()),
                },
            )
            .await;
        Ok(SessionSetTitleResult { title: clean })
    }

    pub async fn session_set_mode(&self, params: SessionSetModeParams) -> Result<(), JsonRpcError> {
        self.permissions
            .set_mode(&params.session_id, &params.mode_id)
            .map_err(|e| JsonRpcError::invalid_params(e.to_string()))?;
        let mut fields = Map::new();
        fields.insert("mode".into(), Value::String(params.mode_id.clone()));
        let _ = self.session_store.upsert(&params.session_id, fields);
        self.sink
            .session_update(
                &params.session_id,
                SessionUpdate::CurrentModeUpdate {
                    current_mode_id: params.mode_id,
                },
            )
            .await;
        Ok(())
    }

    // ------------------------------------------------------------------
    // Prompt Execution, Bridged MCP Tools, & Cancel
    // ------------------------------------------------------------------

    async fn extract_prompt_message(
        backend: &Arc<dyn MuseBackend>,
        upload_semaphore: Arc<Semaphore>,
        muse_session_id: &str,
        prompt: &[Value],
    ) -> Result<String, MusedError> {
        // Build ordered slots first (decoding every attachment), then upload
        // distinct files concurrently under a bound and assemble parts in
        // original order. Each file still uploads its chunks sequentially
        // through the backend's unchanged per-file retry. On failure the
        // first error in attachment order is returned; uploads already in
        // flight may include later files, queued ones are skipped. A later
        // block's invalid base64 now errors before any upload starts.
        enum PromptPart {
            Ready(String),
            Upload(usize),
        }
        let mut parts: Vec<PromptPart> = Vec::new();
        let mut uploads: Vec<MediaUpload> = Vec::new();
        let mut labels: Vec<&'static str> = Vec::new();
        let upload_prefix = session_upload_prefix(muse_session_id);
        for block in prompt {
            let btype = block
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            match btype.as_str() {
                "text" => {
                    if let Some(t) = block.get("text").and_then(|v| v.as_str()) {
                        if !t.is_empty() {
                            parts.push(PromptPart::Ready(t.to_string()));
                        }
                    }
                }
                "image" => {
                    if let Some(data) = block.get("data").and_then(|v| v.as_str()) {
                        let raw = base64_decode(data)?;
                        let remote = format!(
                            "{upload_prefix}/{}-image.png",
                            &Uuid::new_v4().simple().to_string()[..8]
                        );
                        parts.push(PromptPart::Upload(uploads.len()));
                        labels.push("image");
                        uploads.push(MediaUpload {
                            raw,
                            filename: "image.png".to_string(),
                            remote_path: remote,
                        });
                    }
                }
                "audio" => {
                    if let Some(data) = block.get("data").and_then(|v| v.as_str()) {
                        let raw = base64_decode(data)?;
                        let remote = format!(
                            "{upload_prefix}/{}-audio.wav",
                            &Uuid::new_v4().simple().to_string()[..8]
                        );
                        parts.push(PromptPart::Upload(uploads.len()));
                        labels.push("audio");
                        uploads.push(MediaUpload {
                            raw,
                            filename: "audio.wav".to_string(),
                            remote_path: remote,
                        });
                    }
                }
                "resource" => {
                    if let Some(res) = block.get("resource").and_then(|v| v.as_object()) {
                        let uri = res
                            .get("uri")
                            .and_then(|v| v.as_str())
                            .unwrap_or("resource");
                        if let Some(t) = res.get("text").and_then(|v| v.as_str()) {
                            parts.push(PromptPart::Ready(format!(
                                "[Resource: {uri}]
{t}"
                            )));
                        } else if let Some(b) = res.get("blob").and_then(|v| v.as_str()) {
                            let raw = base64_decode(b)?;
                            let raw_name = uri.rsplit('/').next().unwrap_or("resource.bin");
                            let clean_name: String = raw_name
                                .chars()
                                .filter(|c| {
                                    c.is_ascii_alphanumeric() || matches!(*c, '.' | '-' | '_')
                                })
                                .take(80)
                                .collect();
                            let fname = if clean_name.is_empty() || clean_name.starts_with('.') {
                                "resource.bin".to_string()
                            } else {
                                clean_name
                            };
                            let remote = format!(
                                "{upload_prefix}/{}-{fname}",
                                &Uuid::new_v4().simple().to_string()[..8]
                            );
                            parts.push(PromptPart::Upload(uploads.len()));
                            labels.push("file");
                            uploads.push(MediaUpload {
                                raw,
                                filename: fname,
                                remote_path: remote,
                            });
                        }
                    }
                }
                "resource_link" => {
                    let name = block.get("name").and_then(|v| v.as_str()).unwrap_or("link");
                    let uri = block.get("uri").and_then(|v| v.as_str()).unwrap_or("");
                    parts.push(PromptPart::Ready(format!(
                        "[Resource link: {name} ({uri})]"
                    )));
                }
                _ => {}
            }
        }
        let mut results = upload_media_bounded(backend, uploads, upload_semaphore, true).await;
        for slot in &mut results {
            if matches!(slot, Some(Err(_))) {
                if let Some(Err(err)) = slot.take() {
                    return Err(err);
                }
            }
        }
        let mut rendered: Vec<String> = Vec::with_capacity(parts.len());
        for part in parts {
            match part {
                PromptPart::Ready(text) => rendered.push(text),
                PromptPart::Upload(idx) => {
                    if let Some(Ok(info)) = results[idx].take() {
                        if let Some(rp) = info.get("remote_path").and_then(|v| v.as_str()) {
                            rendered.push(format!("[Attached {}: {rp}]", labels[idx]));
                        }
                    }
                }
            }
        }
        Ok(rendered.join(
            "

",
        ))
    }

    async fn execute_bridged_tool_calls(
        &self,
        session_id: &str,
        bridge: &Arc<SessionMcpBridge>,
        tool_calls: &[McpCallRequest],
        cancel: CancellationToken,
    ) -> String {
        let requester = self.sink.permission_requester();
        let session_cwd = self
            .sessions
            .lock()
            .await
            .get(session_id)
            .map(|s| s.cwd.clone());

        // Phase 1a: Precompute every call (resolve snapshot, title, kind,
        // locations) in parallel for larger batches. This is pure local
        // work: nothing is emitted and no permission is evaluated here,
        // so batch atomicity is preserved. Phase 1b then emits
        // `ToolCallStart` and evaluates `PermissionGate` strictly
        // sequentially in the original order, so interactive `ask`-mode
        // dialogs never overlap and execution never pipelines past a
        // pending dialog.
        enum PlannedCall {
            Run {
                tc_id: String,
                programmatic_name: String,
                locations: Vec<ToolCallLocation>,
                resolved: ResolvedCall,
                arguments: Arc<Value>,
                /// Known read-only (never desktop): may run bounded-parallel
                /// with adjacent read-only calls in the same lane, at this
                /// in-flight bound. Mutating, unknown-annotation, denied,
                /// and desktop calls are ordered barriers
                /// (`parallel_bound: 0` / `Immediate`).
                parallel_bound: usize,
            },
            Immediate {
                tc_id: String,
                programmatic_name: String,
                locations: Vec<ToolCallLocation>,
                result: ToolCallResult,
            },
        }
        let mut planned = Vec::with_capacity(tool_calls.len());

        // Parallel precompute only pays off on very large batches:
        // per-call work is ~10us and resolves serialize on the tool
        // index lock, so at 20 and 100 calls task spawn + chunking
        // measured slower than sequential precompute
        // (scripts/10wh/phase1-r7.py). Below 256 calls the sequential
        // path is used; above it spawn cost amortizes.
        let precomputed: Vec<PrecomputedCall> = if tool_calls.len() >= 256 {
            let workers = std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
                .clamp(1, 4);
            let chunk = tool_calls.len().div_ceil(workers);
            let shared: Arc<Vec<(String, String, Arc<Value>)>> = Arc::new(
                tool_calls
                    .iter()
                    .map(|c| (c.server.clone(), c.tool.clone(), Arc::clone(&c.arguments)))
                    .collect(),
            );
            let mut set = JoinSet::new();
            for ci in 0..tool_calls.len().div_ceil(chunk) {
                let bridge = Arc::clone(bridge);
                let session_cwd = session_cwd.clone();
                let shared = Arc::clone(&shared);
                let range = ci * chunk..((ci + 1) * chunk).min(shared.len());
                set.spawn(async move {
                    let mut out = Vec::with_capacity(range.len());
                    for (server, tool, arguments) in &shared[range] {
                        out.push(
                            precompute_bridged_call(
                                &bridge,
                                session_cwd.as_deref(),
                                server,
                                tool,
                                Arc::clone(arguments),
                            )
                            .await,
                        );
                    }
                    (ci, out)
                });
            }
            let mut slots: Vec<Option<Vec<PrecomputedCall>>> =
                (0..tool_calls.len().div_ceil(chunk))
                    .map(|_| None)
                    .collect();
            while let Some(joined) = set.join_next().await {
                // A panicked precompute worker must not silently drop
                // calls from the batch.
                let (ci, out) = joined.expect("phase1 precompute worker panicked");
                slots[ci] = Some(out);
            }
            slots.into_iter().flatten().flatten().collect()
        } else {
            let mut out = Vec::with_capacity(tool_calls.len());
            for call in tool_calls {
                out.push(
                    precompute_bridged_call(
                        bridge,
                        session_cwd.as_deref(),
                        &call.server,
                        &call.tool,
                        Arc::clone(&call.arguments),
                    )
                    .await,
                );
            }
            out
        };

        // Phase 1b: sequential emit + permission, original order.
        for pre in precomputed {
            if cancel.is_cancelled() {
                break;
            }
            let PrecomputedCall {
                resolved,
                tc_id,
                programmatic_name,
                title,
                kind,
                locations,
                parallel_bound,
                arguments,
            } = pre;
            let opt_locations = if locations.is_empty() {
                None
            } else {
                Some(locations.clone())
            };

            if resolved.is_workspace {
                self.sink
                    .session_update(
                        session_id,
                        SessionUpdate::ToolCallStart {
                            tool_call_id: tc_id.clone(),
                            name: Some(programmatic_name.clone()),
                            title,
                            kind: kind.to_string(),
                            status: "in_progress".to_string(),
                            content: None,
                            locations: opt_locations,
                            raw_input: Some(Arc::clone(&arguments)),
                        },
                    )
                    .await;
                planned.push(PlannedCall::Run {
                    tc_id,
                    programmatic_name,
                    locations,
                    resolved,
                    arguments,
                    parallel_bound,
                });
                continue;
            }

            // Observation-only tools (`readOnlyHint: true`, e.g. screenshots / window lists /
            // doctor) auto-approve under `auto_edits` & `full_auto` so users are not spammed
            // with prompts on read-only observation while mutating clicks/typing stay gated.
            // This precedes the gate check, so it also overrides a remembered deny.
            let auto_allow_read = resolved.read_only
                && matches!(
                    self.permissions.get_mode(session_id),
                    AcpMode::AutoEdits | AcpMode::FullAuto
                );
            // Peek before building the permission request: when mode
            // auto-approval or a remembered decision settles the call,
            // no request/dialog params (and none of their clones) are
            // built at all. `None` falls through to the full `check`,
            // which re-evaluates before prompting.
            let peeked = if auto_allow_read {
                None
            } else {
                let scope = if resolved.server.is_empty() {
                    None
                } else if resolved.read_only {
                    Some((resolved.server.as_str(), "read"))
                } else {
                    Some((resolved.server.as_str(), resolved.tool.as_str()))
                };
                self.permissions
                    .peek_mcp_decision(session_id, scope, &cancel)
            };
            let dialog_possible = !auto_allow_read && peeked.is_none();
            // The title is only cloned when a dialog may still need
            // the original for the permission request; on settled
            // paths it moves into the emit.
            let mut title = title;
            let emit_title = if dialog_possible {
                title.clone()
            } else {
                std::mem::take(&mut title)
            };

            self.sink
                .session_update(
                    session_id,
                    SessionUpdate::ToolCallStart {
                        tool_call_id: tc_id.clone(),
                        name: Some(programmatic_name.clone()),
                        title: emit_title,
                        kind: kind.to_string(),
                        status: "in_progress".to_string(),
                        content: None,
                        locations: opt_locations,
                        raw_input: Some(Arc::clone(&arguments)),
                    },
                )
                .await;

            if auto_allow_read || matches!(&peeked, Some(dec) if dec.allowed) {
                planned.push(PlannedCall::Run {
                    tc_id,
                    programmatic_name,
                    locations,
                    resolved,
                    arguments,
                    parallel_bound,
                });
                continue;
            }
            if let Some(dec) = peeked {
                let reason = if dec.cancelled { "cancelled" } else { "denied" };
                planned.push(PlannedCall::Immediate {
                    tc_id,
                    programmatic_name: programmatic_name.clone(),
                    locations: locations.clone(),
                    result: ToolCallResult {
                        server: resolved.server,
                        tool: resolved.tool,
                        text: format!("Permission {reason} for MCP tool {programmatic_name}."),
                        is_error: true,
                        diffs: Vec::new(),
                        locations,
                        terminal_id: None,
                        media: Vec::new(),
                    },
                });
                continue;
            }

            let mut req = PermissionRequest::new(session_id, PermissionAction::McpTool, title);
            req.tool_name = Some(programmatic_name.clone());
            req.scope = if resolved.server.is_empty() {
                None
            } else if resolved.read_only {
                Some(mcp_scope(&resolved.server, Some("read")))
            } else {
                Some(mcp_scope(&resolved.server, Some(&resolved.tool)))
            };
            req.kind = Some(kind.to_string());
            req.tool_call_id = Some(tc_id.clone());
            req.locations = locations.clone();
            req.raw_input = Some(Arc::clone(&arguments));

            match self
                .permissions
                .check(req, cancel.clone(), requester.as_deref())
                .await
            {
                Ok(dec) if dec.allowed => {
                    planned.push(PlannedCall::Run {
                        tc_id,
                        programmatic_name,
                        locations,
                        resolved,
                        arguments,
                        parallel_bound,
                    });
                }
                Ok(dec) => {
                    let reason = if dec.cancelled { "cancelled" } else { "denied" };
                    planned.push(PlannedCall::Immediate {
                        tc_id,
                        programmatic_name: programmatic_name.clone(),
                        locations: locations.clone(),
                        result: ToolCallResult {
                            server: resolved.server,
                            tool: resolved.tool,
                            text: format!("Permission {reason} for MCP tool {programmatic_name}."),
                            is_error: true,
                            diffs: Vec::new(),
                            locations,
                            terminal_id: None,
                            media: Vec::new(),
                        },
                    });
                }
                Err(e) => {
                    planned.push(PlannedCall::Immediate {
                        tc_id,
                        programmatic_name,
                        locations: locations.clone(),
                        result: ToolCallResult {
                            server: resolved.server,
                            tool: resolved.tool,
                            text: format!("Error: {e}"),
                            is_error: true,
                            diffs: Vec::new(),
                            locations,
                            terminal_id: None,
                            media: Vec::new(),
                        },
                    });
                }
            }
        }

        // Phase 2: Execute distinct servers AND distinct desktop lanes concurrently (splitting
        // `desktop:annotating`, `desktop:screen_capture`, `desktop:computer_use`, and
        // `desktop:audio` onto separate non-blocking lanes so annotating, capturing, and input
        // never head-of-line block each other). Within one lane, consecutive known read-only
        // calls (`readOnlyHint == true`, or an exact known read-only workspace tool; never
        // desktop) run bounded-parallel (16 for built-in workspace reads,
        // 8 for external MCP), while every mutating, unknown-annotation, denied,
        // or desktop call is an ordered barrier: it waits for all prior lane calls and no
        // later call overtakes it, so stateful sequences stay strictly ordered. Results are
        // re-sorted by emission index below regardless of completion order.
        let upload_sid = self
            .sessions
            .lock()
            .await
            .get(session_id)
            .map(|s| s.muse_session_id.clone())
            .unwrap_or_else(|| session_id.to_string());
        let upload_prefix = session_upload_prefix(&upload_sid);

        let total_planned = planned.len();
        let mut server_lanes: std::collections::BTreeMap<String, Vec<(usize, PlannedCall)>> =
            std::collections::BTreeMap::new();
        for (idx, item) in planned.into_iter().enumerate() {
            let lane_key = match &item {
                PlannedCall::Run { resolved, .. } => {
                    crate::desktop::desktop_execution_lane_key(&resolved.server, &resolved.tool)
                }
                PlannedCall::Immediate { result, .. } => {
                    crate::desktop::desktop_execution_lane_key(&result.server, &result.tool)
                }
            };
            server_lanes.entry(lane_key).or_default().push((idx, item));
        }

        // One upload bound shared by every lane, so MCP-result media uploads
        // overlap within and across lanes without exceeding the cap in total.
        let media_upload_semaphore = Arc::new(Semaphore::new(MEDIA_UPLOAD_CONCURRENCY));
        let lane_futs = server_lanes.into_values().map(|lane_items| {
            let bridge = Arc::clone(bridge);
            let backend = Arc::clone(&self.backend);
            let media_upload_semaphore = Arc::clone(&media_upload_semaphore);
            let sink = Arc::clone(&self.sink);
            let sid = session_id.to_string();
            let upload_prefix = upload_prefix.clone();
            let cancel = cancel.clone();
            async move {
                use futures_util::StreamExt as _;
                // One planned call end to end: execute (or replay the
                // immediate denial), upload media, emit progress. Queued
                // read-only calls that have not started yet observe the
                // shared cancellation token when first polled, exactly like
                // a sequential lane would.
                fn segment_bound(segment: &[(usize, PlannedCall)]) -> usize {
                    segment
                        .iter()
                        .filter_map(|(_, item)| match item {
                            PlannedCall::Run { parallel_bound, .. } => Some(*parallel_bound),
                            PlannedCall::Immediate { .. } => None,
                        })
                        .min()
                        .unwrap_or(1)
                        .max(1)
                }
                let run_item = |idx: usize, item: PlannedCall| {
                    let bridge = Arc::clone(&bridge);
                    let backend = Arc::clone(&backend);
                    let sink = Arc::clone(&sink);
                    let sid = sid.clone();
                    let upload_prefix = upload_prefix.clone();
                    let cancel = cancel.clone();
                    let media_upload_semaphore = Arc::clone(&media_upload_semaphore);
                    async move {
                    let (tc_id, programmatic_name, planned_locations, result) = match item {
                        PlannedCall::Run {
                            tc_id,
                            programmatic_name,
                            locations,
                            resolved,
                            arguments,
                            parallel_bound: _,
                        } => {
                            let res = bridge
                                .call_tool_resolved(
                                    &resolved,
                                    &arguments,
                                    Some(tc_id.clone()),
                                    cancel.clone(),
                                )
                                .await;
                            (tc_id, programmatic_name, locations, res)
                        }
                        PlannedCall::Immediate {
                            tc_id,
                            programmatic_name,
                            locations,
                            result,
                        } => (tc_id, programmatic_name, locations, result),
                    };

                    let mut attachment_notes = Vec::new();
                    let mut uploaded_images = 0u64;
                    if !result.media.is_empty() {
                        let safe_tool: String = result
                            .tool
                            .chars()
                            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                            .take(32)
                            .collect();
                        let label = if safe_tool.is_empty() {
                            "media"
                        } else {
                            safe_tool.as_str()
                        };
                        // Decode all media first, upload distinct files
                        // bounded-parallel, then assemble notes in original
                        // media order with identical text.
                        let mut notes: Vec<Option<String>> =
                            (0..result.media.len()).map(|_| None).collect();
                        let mut uploads: Vec<MediaUpload> = Vec::new();
                        let mut upload_meta: Vec<(usize, String, String, String)> = Vec::new();
                        for (slot, item) in result.media.iter().enumerate() {
                            match base64_decode(&item.data_base64) {
                                Ok(raw) => {
                                    let ext = media_ext_for_mime(&item.mime_type, &item.kind);
                                    let fname = format!(
                                        "mcp-{}-{label}.{ext}",
                                        &Uuid::new_v4().simple().to_string()[..8]
                                    );
                                    let remote = format!("{upload_prefix}/{fname}");
                                    upload_meta.push((
                                        slot,
                                        item.kind.clone(),
                                        item.mime_type.clone(),
                                        remote.clone(),
                                    ));
                                    uploads.push(MediaUpload {
                                        raw,
                                        filename: fname,
                                        remote_path: remote,
                                    });
                                }
                                Err(err) => {
                                    notes[slot] = Some(format!(
                                        "[Warning: failed to decode MCP {} ({}) base64: {err}]",
                                        item.kind, item.mime_type
                                    ));
                                }
                            }
                        }
                        let results = upload_media_bounded(
                            &backend,
                            uploads,
                            Arc::clone(&media_upload_semaphore),
                            false,
                        )
                        .await;
                        for ((slot, kind, mime_type, remote), result) in
                            upload_meta.into_iter().zip(results)
                        {
                            notes[slot] = Some(match result {
                                Some(Ok(info)) => {
                                    let rp = info
                                        .get("remote_path")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or(&remote);
                                    if kind == "audio" {
                                        format!("[Attached audio: {rp}]")
                                    } else {
                                        uploaded_images = uploaded_images.saturating_add(1);
                                        format!("[Attached image: {rp}]")
                                    }
                                }
                                Some(Err(err)) => format!(
                                    "[Warning: failed to upload MCP {kind} ({mime_type}) to Muse VM: {err}]"
                                ),
                                None => format!(
                                    "[Warning: failed to upload MCP {kind} ({mime_type}) to Muse VM: upload not attempted]"
                                ),
                            });
                        }
                        attachment_notes = notes.into_iter().flatten().collect();
                    }

                    // Move the result text out; attachment notes append
                    // in place. The result section is built before emit
                    // so `full_text` itself moves into `raw_output`
                    // (content + raw_output duplication is protocol and
                    // stays: the content block holds the one clone).
                    let mut result = result;
                    let mut full_text = std::mem::take(&mut result.text);
                    if !attachment_notes.is_empty() {
                        if !full_text.is_empty() {
                            full_text.push('\n');
                        }
                        full_text.push_str(&attachment_notes.join("\n"));
                    }
                    let tag = if result.is_error { "ERROR" } else { "OK" };
                    let section = format!("### `{}` ({tag})\n{full_text}", result.qualified_name());

                    let mut content_blocks: Vec<ToolCallContent> = std::mem::take(&mut result.diffs)
                        .into_iter()
                        .map(ToolCallContent::Diff)
                        .collect();
                    if let Some(tid) = result.terminal_id.take() {
                        content_blocks.push(ToolCallContent::Terminal(
                            TerminalToolCallContent::new(tid),
                        ));
                    }
                    if !full_text.is_empty() {
                        content_blocks.push(ToolCallContent::Content(
                            ContentToolCallContent::text(full_text.clone()),
                        ));
                    }
                    let content = if content_blocks.is_empty() {
                        None
                    } else {
                        Some(content_blocks)
                    };

                    let final_locations = if !result.locations.is_empty() {
                        std::mem::take(&mut result.locations)
                    } else {
                        planned_locations
                    };
                    let opt_final_locations = if final_locations.is_empty() {
                        None
                    } else {
                        Some(final_locations)
                    };

                    sink.session_update(
                        &sid,
                        SessionUpdate::ToolCallProgress {
                            tool_call_id: tc_id,
                            name: Some(programmatic_name),
                            status: if result.is_error {
                                "failed"
                            } else {
                                "completed"
                            }
                            .to_string(),
                            content,
                            locations: opt_final_locations,
                            raw_output: Some(Value::String(full_text)),
                        },
                    )
                    .await;

                    (idx, section, uploaded_images)
                    }
                };
                let mut lane_outcomes = Vec::with_capacity(lane_items.len());
                let mut segment: Vec<(usize, PlannedCall)> = Vec::new();
                for (idx, item) in lane_items {
                    if matches!(&item, PlannedCall::Run { parallel_bound: 1.., .. }) {
                        segment.push((idx, item));
                        continue;
                    }
                    // Ordered barrier: flush the read-only segment first so
                    // this call waits for every prior lane call, then run it
                    // alone so no later call overtakes it.
                    if !segment.is_empty() {
                        // A lane segment is homogeneous in practice (one
                        // server/desktop lane); the minimum bound keeps a
                        // mixed segment within every call's cap.
                        let bound = segment_bound(&segment);
                        lane_outcomes.extend(
                            futures_util::stream::iter(
                                segment.drain(..).map(|(i, it)| run_item(i, it)),
                            )
                            .buffer_unordered(bound)
                            .collect::<Vec<_>>()
                            .await,
                        );
                    }
                    lane_outcomes.push(run_item(idx, item).await);
                }
                if !segment.is_empty() {
                    let bound = segment_bound(&segment);
                    lane_outcomes.extend(
                        futures_util::stream::iter(
                            segment.drain(..).map(|(i, it)| run_item(i, it)),
                        )
                        .buffer_unordered(bound)
                        .collect::<Vec<_>>()
                        .await,
                    );
                }
                lane_outcomes
            }
        });

        let lane_results = futures_util::future::join_all(lane_futs).await;
        let mut ordered: Vec<(usize, String)> = Vec::with_capacity(total_planned);
        let mut total_uploaded_images = 0u64;
        for lane in lane_results {
            for (idx, section, img_count) in lane {
                ordered.push((idx, section));
                total_uploaded_images = total_uploaded_images.saturating_add(img_count);
            }
        }
        ordered.sort_by_key(|(idx, _)| *idx);
        let rendered_results: Vec<String> = ordered.into_iter().map(|(_, s)| s).collect();
        if total_uploaded_images > 0 {
            if let Some(sess) = self.sessions.lock().await.get_mut(session_id) {
                sess.context.record_images(total_uploaded_images);
            }
        }
        format!(
            "[Local MCP Tool Results]\n\n{}",
            rendered_results.join("\n\n")
        )
    }

    async fn handle_returned_resources(
        &self,
        session_id: &str,
        cwd: &Path,
        resources: &[Value],
        rendered_inline_paths: &std::collections::HashSet<String>,
        emitted_visible: &str,
        cancel: CancellationToken,
    ) {
        let safe_cwd = if !is_sensitive_root(cwd, self.backend.env()) {
            Some(cwd)
        } else {
            None
        };
        let mut non_patch_resources = Vec::new();
        for res in resources {
            if cancel.is_cancelled() {
                return;
            }
            let downloaded = res
                .get("downloaded")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let local_path = res.get("local_path").and_then(|v| v.as_str());
            let name = res
                .get("name")
                .and_then(|v| v.as_str())
                .or_else(|| local_path.and_then(|p| p.rsplit('/').next()))
                .unwrap_or("");

            if downloaded && is_patch_filename(name) {
                if let (Some(lp), Some(c)) = (local_path, safe_cwd) {
                    if let Ok(patch_text) = std::fs::read_to_string(lp) {
                        let (_ok, msg) = apply_validated_patch_with_permission(
                            Arc::clone(&self.sink),
                            Arc::clone(&self.permissions),
                            session_id,
                            c,
                            &patch_text,
                            name,
                            Some(Path::new(lp)),
                            cancel.clone(),
                        )
                        .await;
                        self.sink
                            .session_update(
                                session_id,
                                SessionUpdate::AgentMessageChunk {
                                    content: TextContentBlock::new(format!("\n\n{msg}")),
                                },
                            )
                            .await;
                        continue;
                    }
                }
            }
            non_patch_resources.push(res.clone());
        }

        if let Some(md) = render_attachments_markdown(
            &non_patch_resources,
            rendered_inline_paths,
            emitted_visible,
        ) {
            self.sink
                .session_update(
                    session_id,
                    SessionUpdate::AgentMessageChunk {
                        content: TextContentBlock::new(md),
                    },
                )
                .await;
        }
    }

    /// Assemble Turn-1 / `/reload` preamble blocks in strict STATIC-FIRST, DYNAMIC-SECOND order.
    async fn assemble_preamble_blocks(
        backend: &Arc<dyn MuseBackend>,
        append_prompt: Option<&str>,
        cwd: &Path,
        muse_sid: &str,
        bridge: Option<&Arc<SessionMcpBridge>>,
        shows_choices: bool,
    ) -> Vec<(&'static str, PreambleBody)> {
        let mut blocks: Vec<(&'static str, PreambleBody)> = Vec::new();
        let bridge_has_tools = match bridge {
            Some(b) => b.has_tools().await,
            None => false,
        };

        // 1. STATIC: local tool calling protocol rules
        if bridge_has_tools {
            blocks.push((
                "tool_rules",
                PreambleBody::Static(SessionMcpBridge::static_tool_call_instructions()),
            ));
        }
        // 2. STATIC: plain-text widget fallback instructions
        if !shows_choices {
            blocks.push(("no_widget", PreambleBody::Static(NO_WIDGET_INSTRUCTIONS)));
        }
        // 3. DYNAMIC: session & project isolation scope
        if mused_core::config::env_bool("MUSED_SESSION_ISOLATION", true, backend.env()) {
            blocks.push((
                "session_isolation",
                PreambleBody::Owned(build_session_isolation_preamble(cwd, muse_sid)),
            ));
        }
        // 4. DYNAMIC: discovered local MCP tools catalog
        if bridge_has_tools {
            if let Some(b) = bridge {
                let catalog = b.build_tools_catalog_arc().await;
                if !catalog.is_empty() {
                    blocks.push(("mcp_tools", PreambleBody::Shared(catalog)));
                }
            }
        }
        // 5. DYNAMIC: workspace & user context files (AGENTS.md / CLAUDE.md)
        let context_files = mused_core::build_context_files_prompt(Some(cwd), backend.env());
        if !context_files.is_empty() {
            blocks.push(("context_files", PreambleBody::Owned(context_files)));
        }
        // 6. DYNAMIC: workspace & user skills catalog
        let can_read_skill = bridge.is_some_and(|b| b.has_local_fs());
        let skills_catalog =
            mused_core::build_skills_catalog_prompt_arc(Some(cwd), backend.env(), can_read_skill);
        if !skills_catalog.is_empty() {
            blocks.push(("skills_catalog", PreambleBody::Shared(skills_catalog)));
        }
        // 7. DYNAMIC: custom append-prompt instructions
        let custom_instructions =
            mused_core::build_append_prompt(Some(cwd), append_prompt, backend.env());
        if !custom_instructions.is_empty() {
            blocks.push((
                "custom_instructions",
                PreambleBody::Owned(custom_instructions),
            ));
        }

        blocks
    }

    /// Build a compact post-compaction re-anchoring block to prevent instruction rot after Muse compacts.
    async fn build_post_compaction_refresh(
        backend: &Arc<dyn MuseBackend>,
        append_prompt: Option<&str>,
        cwd: &Path,
        muse_sid: &str,
        bridge: Option<&Arc<SessionMcpBridge>>,
    ) -> String {
        let project_name = cwd
            .file_name()
            .and_then(|n| n.to_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("workspace");
        let safe_sid: String = muse_sid
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
            .take(64)
            .collect();
        let scratch_dir = if safe_sid.is_empty() {
            "workspace/sessions/current/".to_string()
        } else {
            format!("workspace/sessions/{safe_sid}/")
        };

        let mut lines = vec![
            "[Post-Compaction Session Refresh]".to_string(),
            "Context was recently compacted. Re-anchoring active session constraints:".to_string(),
            format!("- Active project: `{project_name}` | Local cwd: `{}` | Session: `{muse_sid}` | VM scratch: `{scratch_dir}`", cwd.display()),
            format!("- Strict isolation: scope all work, files, and status reports strictly to `{project_name}` and this thread."),
        ];

        if let Some(b) = bridge {
            if b.has_tools().await {
                // Counts only: no catalog clone for a summary line.
                let srv_summary: Vec<String> = b
                    .tool_counts()
                    .await
                    .iter()
                    .filter(|(_, count)| **count > 0)
                    .map(|(srv, count)| format!("`{srv}` ({count} tools)"))
                    .collect();
                lines.push(format!(
                    "- Local tools: emit fenced ```` ```mused-tool-call ```` JSON blocks in the SAME visible message (never inside private thinking). Active servers: {}.",
                    srv_summary.join(", ")
                ));
            }
        }

        let ctx_files = mused_core::discover_context_files(Some(cwd), backend.env());
        if !ctx_files.is_empty() {
            let paths: Vec<String> = ctx_files
                .iter()
                .map(|f| format!("`{}`", f.display_path))
                .collect();
            lines.push(format!("- Active context files: {}", paths.join(", ")));
        }

        let append_res = mused_core::resolve_append_prompt(Some(cwd), append_prompt, backend.env());
        if !append_res.content.trim().is_empty() {
            if append_res.content.chars().count() <= 1500 {
                lines.push(format!(
                    "- Custom instructions:\n{}",
                    append_res.content.trim()
                ));
            } else {
                lines.push(format!(
                    "- Custom instruction sources: {}",
                    append_res.sources.join(", ")
                ));
            }
        }

        lines.join("\n")
    }

    /// Spawn pure prompt prep pre-gate so it overlaps the active turn:
    /// attachment base64 decode + upload, `$skill` dollar expansion,
    /// and preamble/compaction-refresh assembly. Slash execution is
    /// never pre-run (classification happens in the caller), and no
    /// session state is consumed or mutated here.
    ///
    /// Cancellation of the queued prompt aborts prep: the task selects
    /// on the prompt's own token, dropping in-flight upload futures.
    /// The caller likewise prefers cancellation over any prep error.
    /// Completed or server-side-finishing uploads may be orphaned on
    /// the VM (see `PromptPrepInput`); there is no rollback.
    fn spawn_prompt_prep(
        &self,
        snapshot: PromptPrepSnapshot,
        input: PromptPrepInput,
        steering_wrap: bool,
        shows_choices: bool,
        cancel: CancellationToken,
    ) -> tokio::task::JoinHandle<Option<(Result<String, MusedError>, PreparedPrompt)>> {
        let backend = Arc::clone(&self.backend);
        let append_prompt = self.append_prompt.clone();
        let upload_semaphore = Arc::clone(&self.prompt_upload_semaphore);
        tokio::spawn(async move {
            let work = async {
                let base_fut = async {
                    match &input {
                        PromptPrepInput::Text(text) => Ok(text.clone()),
                        PromptPrepInput::Blocks(blocks) => {
                            Self::extract_prompt_message(
                                &backend,
                                Arc::clone(&upload_semaphore),
                                &snapshot.muse_sid,
                                blocks,
                            )
                            .await
                        }
                    }
                };
                let blocks_fut = async {
                    if !snapshot.sent_preamble || snapshot.pending_reload_refresh {
                        Some(
                            Self::assemble_preamble_blocks(
                                &backend,
                                append_prompt.as_deref(),
                                &snapshot.cwd,
                                &snapshot.muse_sid,
                                snapshot.bridge.as_ref(),
                                shows_choices,
                            )
                            .await,
                        )
                    } else {
                        None
                    }
                };
                let refresh_fut = async {
                    if snapshot.sent_preamble && snapshot.needs_compaction_refresh {
                        Some(
                            Self::build_post_compaction_refresh(
                                &backend,
                                append_prompt.as_deref(),
                                &snapshot.cwd,
                                &snapshot.muse_sid,
                                snapshot.bridge.as_ref(),
                            )
                            .await,
                        )
                    } else {
                        None
                    }
                };
                // Upload overlaps preamble assembly; dollar expansion
                // needs the extracted base message, so it runs after.
                let (base, preamble_blocks, compaction_refresh) =
                    tokio::join!(base_fut, blocks_fut, refresh_fut);
                let dollar = base.as_ref().ok().and_then(|message| {
                    // Same candidate order as post-gate assembly:
                    // steering wrap, then pending skill, then dollar.
                    // Fork context is prepended after dollar post-gate
                    // and never affects expansion. Reuse is validated
                    // post-gate against the actual pending skill/cwd.
                    let mut candidate = message.clone();
                    if steering_wrap {
                        candidate = format!(
                            "[Steering Redirect]\nThe user redirected your current task mid-turn. Address their updated instructions immediately:\n\n{candidate}"
                        );
                    }
                    if let Some((name, text)) = &snapshot.pending_skill {
                        candidate =
                            format!("[Skill: {name}]\n{}\n\n{candidate}", text.trim());
                    }
                    expand_dollar_skill_mentions(&candidate, Some(&snapshot.cwd), backend.env())
                });
                (
                    base,
                    PreparedPrompt {
                        snapshot,
                        shows_choices,
                        dollar,
                        preamble_blocks,
                        compaction_refresh,
                    },
                )
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                prepared = work => Some(prepared),
            }
        })
    }

    pub async fn session_steering(
        &self,
        params: SessionSteeringParams,
    ) -> Result<SessionPromptResult, JsonRpcError> {
        let prompt = if !params.prompt.is_empty() {
            params.prompt
        } else if let Some(msg) = params
            .message
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            vec![json!({ "type": "text", "text": msg })]
        } else {
            return Err(JsonRpcError::invalid_params(
                "steering requires a non-empty prompt or message",
            ));
        };

        self.session_prompt_with_mode(
            SessionPromptParams {
                session_id: params.session_id,
                prompt,
            },
            PromptQueueMode::Steering,
        )
        .await
    }

    pub async fn session_prompt(
        &self,
        params: SessionPromptParams,
    ) -> Result<SessionPromptResult, JsonRpcError> {
        self.session_prompt_with_mode(params, PromptQueueMode::FollowUp)
            .await
    }

    pub async fn session_prompt_with_mode(
        &self,
        mut params: SessionPromptParams,
        mode: PromptQueueMode,
    ) -> Result<SessionPromptResult, JsonRpcError> {
        let session_id = params.session_id.clone();

        // Classify pre-gate only: a single text block that parses as a
        // slash command gets no prep task and executes post-gate with
        // all its side effects, exactly as before. Everything else is
        // pure prep (decode/upload, dollar expansion, preamble
        // assembly) spawned below to overlap the active turn.
        let prep_input = if params.prompt.len() == 1
            && params.prompt[0].get("type").and_then(|v| v.as_str()) == Some("text")
        {
            let text = params.prompt[0]
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if parse_slash_command(text).is_some() {
                None
            } else {
                Some(PromptPrepInput::Text(text.to_string()))
            }
        } else {
            Some(PromptPrepInput::Blocks(std::mem::take(&mut params.prompt)))
        };

        // Ensure session is attached.
        if !self.sessions.lock().await.contains_key(&session_id) {
            let stored = self.session_store.get(&session_id).ok().flatten();
            let muse_sid = stored
                .as_ref()
                .and_then(|s| s.muse_session_id.clone())
                .unwrap_or_else(|| session_id.clone());
            let cwd = stored
                .as_ref()
                .and_then(|s| s.cwd.clone())
                .unwrap_or_else(|| {
                    std::env::current_dir()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|_| ".".to_string())
                });
            self.attach_session(
                &session_id,
                &muse_sid,
                &cwd,
                &[],
                stored.and_then(|s| s.title),
                false,
            )
            .await;
        }

        let cancel = CancellationToken::new();
        let my_turn_id = self.next_turn_id.fetch_add(1, Ordering::SeqCst);

        // Register in the per-session FIFO queue (or preempt on Steering) without holding
        // `self.sessions` across `turn_gate.lock_owned()` or any backend I/O.
        let (turn_gate, preempted_active, cancel_muse_sid, prep_snapshot) = {
            let mut map = self.sessions.lock().await;
            let Some(sess) = map.get_mut(&session_id) else {
                return Ok(SessionPromptResult {
                    stop_reason: "cancelled".to_string(),
                    usage: None,
                });
            };
            let gate = Arc::clone(&sess.turn_gate);
            let mut preempted = false;
            let mut cancel_sid = None;
            if mode == PromptQueueMode::Steering {
                preempted = sess.active_cancel.is_some();
                if let Some(ref prev) = sess.active_cancel {
                    prev.cancel();
                }
                for (_, queued) in sess.queued_cancels.drain(..) {
                    queued.cancel();
                }
                if preempted {
                    cancel_sid = Some(sess.muse_session_id.clone());
                }
            }
            sess.queued_cancels.push((my_turn_id, cancel.clone()));
            // Snapshot (clone, never take) what pure prep may read.
            // `muse_sid` is snapshotted pre-gate for the upload prefix
            // and preamble isolation block; post-gate state remains
            // authoritative for dispatch and all mutations.
            let snapshot = PromptPrepSnapshot {
                muse_sid: sess.muse_session_id.clone(),
                cwd: sess.cwd.clone(),
                bridge: sess.mcp_bridge.clone(),
                pending_skill: sess.pending_skill.clone(),
                sent_preamble: sess.sent_context_preamble,
                pending_reload_refresh: sess.pending_reload_refresh,
                needs_compaction_refresh: sess.needs_compaction_refresh,
            };
            (gate, preempted, cancel_sid, snapshot)
        };

        let mut steering_cancel = cancel_muse_sid.map(|muse_sid_for_cancel| {
            let backend = Arc::clone(&self.backend);
            tokio::spawn(async move {
                let _ = backend
                    .call_json(
                        "chat.cancel",
                        None,
                        Some(&json!({ "session_id": muse_sid_for_cancel })),
                        None,
                        None,
                    )
                    .await;
            })
        });

        // Spawn pure prep pre-gate, hiding it behind the active turn.
        // Cancellation aborts prep (see `spawn_prompt_prep`); uploads
        // that already landed may be orphaned, with no rollback.
        let mut prep_handle = match prep_input {
            Some(input) => {
                let shows_choices = self.client_shows_choices().await;
                Some(self.spawn_prompt_prep(
                    prep_snapshot,
                    input,
                    mode == PromptQueueMode::Steering && preempted_active,
                    shows_choices,
                    cancel.clone(),
                ))
            }
            None => None,
        };

        let _turn_guard = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                if let Some(handle) = prep_handle.take() {
                    handle.abort();
                }
                crate::streaming::join_steering_cancel(steering_cancel.take()).await;
                if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    sess.queued_cancels.retain(|(id, _)| *id != my_turn_id);
                }
                return Ok(SessionPromptResult {
                    stop_reason: "cancelled".to_string(),
                    usage: None,
                });
            }
            guard = turn_gate.lock_owned() => guard,
        };

        // Do not await the preempted turn's `chat.cancel` here: prompt
        // preparation below overlaps it, and `run_muse_turn` joins it
        // immediately before dispatching the new steering `chat.stream`
        // (early exits join it explicitly), so the old cancel still
        // cannot abort the new steering turn.
        if cancel.is_cancelled() {
            if let Some(handle) = prep_handle.take() {
                handle.abort();
            }
            crate::streaming::join_steering_cancel(steering_cancel.take()).await;
            if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                sess.queued_cancels.retain(|(id, _)| *id != my_turn_id);
            }
            return Ok(SessionPromptResult {
                stop_reason: "cancelled".to_string(),
                usage: None,
            });
        }

        let (
            muse_sid,
            cwd,
            bridge,
            mut pending_skill,
            mut pending_fork_context,
            sent_preamble,
            last_preamble_hash,
            preamble_block_hashes,
            needs_compaction_refresh,
            pending_reload_refresh,
            mut last_seq,
            mut last_chat_seq,
        ) = {
            let mut map = self.sessions.lock().await;
            let Some(sess) = map.get_mut(&session_id) else {
                drop(map);
                if let Some(handle) = prep_handle.take() {
                    handle.abort();
                }
                crate::streaming::join_steering_cancel(steering_cancel.take()).await;
                return Ok(SessionPromptResult {
                    stop_reason: "cancelled".to_string(),
                    usage: None,
                });
            };
            sess.queued_cancels.retain(|(id, _)| *id != my_turn_id);
            sess.active_cancel = Some(cancel.clone());
            sess.active_turn_id = my_turn_id;
            (
                sess.muse_session_id.clone(),
                sess.cwd.clone(),
                sess.mcp_bridge.clone(),
                sess.pending_skill.take(),
                sess.pending_fork_context.take(),
                sess.sent_context_preamble,
                sess.last_preamble_hash.clone(),
                sess.preamble_block_hashes.clone(),
                sess.needs_compaction_refresh,
                sess.pending_reload_refresh,
                sess.last_stream_seq,
                sess.last_chat_event_seq,
            )
        };

        // Non-slash prompts join their pre-gate prep here, after
        // pending skill/fork consumption above. Cancellation wins
        // over any prep/upload error: it is never surfaced instead.
        // Slash prompts (no prep handle) execute below, post-gate.
        let mut prepared: Option<PreparedPrompt> = None;
        let mut user_message = if let Some(handle) = prep_handle.take() {
            let joined = tokio::select! {
                biased;
                _ = cancel.cancelled() => None,
                joined = handle => Some(joined),
            };
            let Some(joined) = joined else {
                // The prep task selects on the same token and aborts
                // its own work; dropping the handle here is enough.
                if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    if sess.active_turn_id == my_turn_id {
                        sess.active_cancel = None;
                    }
                }
                crate::streaming::join_steering_cancel(steering_cancel.take()).await;
                return Ok(SessionPromptResult {
                    stop_reason: "cancelled".to_string(),
                    usage: None,
                });
            };
            let (base, prep) = match joined {
                Ok(Some(pair)) => pair,
                Ok(None) => {
                    if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                        if sess.active_turn_id == my_turn_id {
                            sess.active_cancel = None;
                        }
                    }
                    crate::streaming::join_steering_cancel(steering_cancel.take()).await;
                    return Ok(SessionPromptResult {
                        stop_reason: "cancelled".to_string(),
                        usage: None,
                    });
                }
                Err(err) => {
                    if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                        if sess.active_turn_id == my_turn_id {
                            sess.active_cancel = None;
                        }
                    }
                    crate::streaming::join_steering_cancel(steering_cancel.take()).await;
                    return Err(JsonRpcError::internal_error(format!(
                        "prompt preparation failed: {err}"
                    )));
                }
            };
            prepared = Some(prep);
            match base {
                Ok(message) => message,
                Err(e) => {
                    crate::streaming::join_steering_cancel(steering_cancel.take()).await;
                    return Err(map_mused_error_to_rpc(&e));
                }
            }
        } else if params.prompt.len() == 1
            && params.prompt[0].get("type").and_then(|v| v.as_str()) == Some("text")
        {
            let text = params.prompt[0]
                .get("text")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if let Some((cmd_name, cmd_args)) = parse_slash_command(text) {
                let (context_snapshot, last_browser_task_id, active_subagents) = {
                    let map = self.sessions.lock().await;
                    map.get(&session_id)
                        .map(|s| {
                            (
                                Some(s.context.clone()),
                                s.last_browser_task_id.clone(),
                                s.active_subagents.clone(),
                            )
                        })
                        .unwrap_or_default()
                };
                let live_browser = if cmd_name == "browser" {
                    self.ensure_live_browser().await
                } else {
                    self.live_browser.lock().await.clone()
                };
                let outcome = handle_slash_command(
                    SlashContext {
                        session_id: &session_id,
                        muse_session_id: &muse_sid,
                        cwd: Some(&cwd),
                        mcp_bridge: bridge.clone(),
                        backend: Arc::clone(&self.backend),
                        sink: Arc::clone(&self.sink),
                        permissions: Arc::clone(&self.permissions),
                        workspace_store: &self.workspace_store,
                        cancel: cancel.clone(),
                        context_snapshot,
                        live_browser,
                        last_browser_task_id,
                        append_prompt: self.append_prompt.as_deref(),
                        active_subagents,
                    },
                    &cmd_name,
                    &cmd_args,
                )
                .await;
                match outcome {
                    SlashOutcome::Handled {
                        pending_skill: new_skill,
                    } => {
                        {
                            let mut map = self.sessions.lock().await;
                            if let Some(sess) = map.get_mut(&session_id) {
                                if let Some(sk) = new_skill {
                                    sess.pending_skill = Some(sk);
                                } else if let Some(prev_sk) = pending_skill {
                                    sess.pending_skill = Some(prev_sk);
                                }
                                if let Some(fork_ctx) = pending_fork_context {
                                    sess.pending_fork_context = Some(fork_ctx);
                                }
                                if sess.active_turn_id == my_turn_id {
                                    sess.active_cancel = None;
                                }
                            }
                        }
                        self.register_pending_cancel(&session_id, steering_cancel.take())
                            .await;
                        return Ok(SessionPromptResult {
                            stop_reason: if cancel.is_cancelled() {
                                "cancelled"
                            } else {
                                "end_turn"
                            }
                            .to_string(),
                            usage: None,
                        });
                    }
                    SlashOutcome::Reloaded => {
                        // The /reload handler already invalidated the
                        // skills catalog cache and rescanned once for its
                        // summary; clearing again here would discard that
                        // fresh entry and force the commands update and
                        // next preamble to rescan.
                        // Deferred forced refresh (below, after the commands
                        // update): /reload itself must not block on a dead
                        // gateway for up to the backend timeout.
                        {
                            let mut map = self.sessions.lock().await;
                            if let Some(sess) = map.get_mut(&session_id) {
                                sess.pending_reload_refresh = true;
                                if let Some(prev_sk) = pending_skill {
                                    sess.pending_skill = Some(prev_sk);
                                }
                                if let Some(fork_ctx) = pending_fork_context {
                                    sess.pending_fork_context = Some(fork_ctx);
                                }
                                if sess.active_turn_id == my_turn_id {
                                    sess.active_cancel = None;
                                }
                            }
                        }
                        self.sink
                            .session_update(
                                &session_id,
                                build_available_commands_update_for_workspace(
                                    Some(&cwd),
                                    self.backend.env(),
                                ),
                            )
                            .await;
                        // Force the next refresh round in the background:
                        // bypasses the success TTL and the total-failure
                        // negative cache, joins any round already in flight
                        // instead of starting a second one, and emits the
                        // resulting config options (stale values on total
                        // failure) to this session when the round lands.
                        // Ordinary builds meanwhile keep serving the cache
                        // (or join that same round, as any caller would).
                        {
                            let backend = Arc::clone(&self.backend);
                            let model_cache = Arc::clone(&self.model_cache);
                            let failure_ttl = self.model_refresh_failure_ttl;
                            let sink = Arc::clone(&self.sink);
                            let reload_session_id = session_id.clone();
                            tokio::spawn(async move {
                                refresh_model_config_round(
                                    &backend,
                                    &model_cache,
                                    true,
                                    failure_ttl,
                                )
                                .await;
                                let config_options = config_options_from_cache(&model_cache);
                                sink.session_update(
                                    &reload_session_id,
                                    SessionUpdate::ConfigOptionUpdate { config_options },
                                )
                                .await;
                            });
                        }
                        self.register_pending_cancel(&session_id, steering_cancel.take())
                            .await;
                        return Ok(SessionPromptResult {
                            stop_reason: if cancel.is_cancelled() {
                                "cancelled"
                            } else {
                                "end_turn"
                            }
                            .to_string(),
                            usage: None,
                        });
                    }
                    SlashOutcome::RewrittenPrompt(rewritten) => rewritten,
                }
            } else {
                text.to_string()
            }
        } else {
            // Unreachable: every non-slash prompt spawns prep above.
            self.register_pending_cancel(&session_id, steering_cancel.take())
                .await;
            return Err(JsonRpcError::internal_error("prompt preparation missing"));
        };

        if mode == PromptQueueMode::Steering && preempted_active {
            user_message = format!(
                "[Steering Redirect]\nThe user redirected your current task mid-turn. Address their updated instructions immediately:\n\n{user_message}"
            );
        }

        // Pre-gate dollar expansion is reused only when the pending
        // skill it was computed against is still the one consumed
        // here and cwd is unchanged; a queued slash turn ahead may
        // have replaced it, in which case expand fresh post-gate.
        let dollar_valid = prepared.as_ref().is_some_and(|prep| {
            prep.snapshot.pending_skill == pending_skill && prep.snapshot.cwd == cwd
        });
        if let Some((sk_name, sk_text)) = pending_skill.take() {
            user_message = format!("[Skill: {sk_name}]\n{}\n\n{user_message}", sk_text.trim());
        }
        let dollar_skills = if dollar_valid {
            prepared.as_ref().and_then(|prep| prep.dollar.clone())
        } else {
            expand_dollar_skill_mentions(&user_message, Some(&cwd), self.backend.env())
        };
        if let Some(dollar_skills) = dollar_skills {
            user_message = format!("{dollar_skills}\n\n{user_message}");
        }
        if let Some(fork_seed) = pending_fork_context.take() {
            user_message = format!("{fork_seed}\n\n{user_message}");
        }

        // Session fields (preamble hashes, final seqs) coalesce into
        // one spawn_blocking upsert at the turn boundary.
        let mut pending_fields = Map::new();
        let supports_suggestions = self.client_supports_prompt_suggestions().await;
        let supports_forms = self.client_supports_form_elicitation().await;
        let shows_choices = self.client_shows_choices().await;
        let supports_subagents = self.client_supports_subagents().await;
        if !sent_preamble {
            let blocks = match take_prepared_blocks(
                &mut prepared,
                &muse_sid,
                &cwd,
                &bridge,
                sent_preamble,
                pending_reload_refresh,
                shows_choices,
            ) {
                Some(blocks) => blocks,
                None => {
                    Self::assemble_preamble_blocks(
                        &self.backend,
                        self.append_prompt.as_deref(),
                        &cwd,
                        &muse_sid,
                        bridge.as_ref(),
                        shows_choices,
                    )
                    .await
                }
            };
            let mut block_hashes = BTreeMap::new();
            let mut block_tokens = BTreeMap::new();
            for (name, body) in &blocks {
                block_hashes.insert((*name).to_string(), fnv1a_hex(body.as_str()));
                block_tokens.insert((*name).to_string(), estimate_text_tokens(body.as_str()));
            }
            if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                sess.context.set_preamble_blocks(block_tokens);
                sess.needs_compaction_refresh = false;
                sess.pending_reload_refresh = false;
            }
            if !blocks.is_empty() {
                let digest = preamble_digest(&blocks);
                if last_preamble_hash.as_deref() != Some(digest.as_str()) {
                    let joined_preamble = blocks
                        .iter()
                        .map(|(_, body)| body.as_str())
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    user_message = format!("{joined_preamble}\n\n{user_message}");
                    let mut fields = Map::new();
                    fields.insert("preamble_hash".into(), Value::String(digest.clone()));
                    if let Ok(hashes_val) = serde_json::to_value(&block_hashes) {
                        fields.insert("preamble_block_hashes".into(), hashes_val);
                    }
                    pending_fields.extend(fields);
                    if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                        sess.last_preamble_hash = Some(digest);
                        sess.preamble_block_hashes = block_hashes;
                    }
                } else if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    if sess.preamble_block_hashes.is_empty() {
                        sess.preamble_block_hashes = block_hashes;
                    }
                }
            }
            if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                sess.sent_context_preamble = true;
            }
        } else {
            if pending_reload_refresh {
                if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    sess.pending_reload_refresh = false;
                }
                let blocks = match take_prepared_blocks(
                    &mut prepared,
                    &muse_sid,
                    &cwd,
                    &bridge,
                    sent_preamble,
                    pending_reload_refresh,
                    shows_choices,
                ) {
                    Some(blocks) => blocks,
                    None => {
                        Self::assemble_preamble_blocks(
                            &self.backend,
                            self.append_prompt.as_deref(),
                            &cwd,
                            &muse_sid,
                            bridge.as_ref(),
                            shows_choices,
                        )
                        .await
                    }
                };
                let mut new_hashes = BTreeMap::new();
                let mut new_tokens = BTreeMap::new();
                let mut changed_parts = Vec::new();
                for (name, body) in &blocks {
                    let h = fnv1a_hex(body.as_str());
                    let t = estimate_text_tokens(body.as_str());
                    if preamble_block_hashes.get(*name).map(String::as_str) != Some(h.as_str()) {
                        changed_parts.push(body.as_str());
                    }
                    new_hashes.insert((*name).to_string(), h);
                    new_tokens.insert((*name).to_string(), t);
                }
                if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    sess.context.set_preamble_blocks(new_tokens);
                }
                let new_digest = if blocks.is_empty() {
                    None
                } else {
                    Some(preamble_digest(&blocks))
                };
                if !changed_parts.is_empty() {
                    user_message = format!(
                        "[Reloaded Session Context]\n\n{}\n\n{user_message}",
                        changed_parts.join("\n\n")
                    );
                }
                let mut fields = Map::new();
                if let Some(ref d) = new_digest {
                    fields.insert("preamble_hash".into(), Value::String(d.clone()));
                }
                if let Ok(hashes_val) = serde_json::to_value(&new_hashes) {
                    fields.insert("preamble_block_hashes".into(), hashes_val);
                }
                pending_fields.extend(fields);
                if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    if let Some(d) = new_digest {
                        sess.last_preamble_hash = Some(d);
                    }
                    sess.preamble_block_hashes = new_hashes;
                }
            }

            if needs_compaction_refresh {
                if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    sess.needs_compaction_refresh = false;
                }
                let refresh_block =
                    match take_prepared_refresh(&mut prepared, &muse_sid, &cwd, &bridge) {
                        Some(refresh) => refresh,
                        None => {
                            Self::build_post_compaction_refresh(
                                &self.backend,
                                self.append_prompt.as_deref(),
                                &cwd,
                                &muse_sid,
                                bridge.as_ref(),
                            )
                            .await
                        }
                    };
                if !refresh_block.is_empty() {
                    user_message = format!("{refresh_block}\n\n{user_message}");
                }
            }
        }

        // Surface any proactive assistant messages Muse posted between ACP turns (e.g. from a
        // background VM job while the client had closed the idle ACP session).
        // Prefer per-session `last_chat_event_seq` (chat.history seq space); fall back to
        // `last_seq` only for legacy records/tests that never observed a chat_event_seq.
        let mut proactive_after_seq = if last_chat_seq > 0 {
            last_chat_seq
        } else {
            last_seq
        };
        // Spawn the catch-up now so it overlaps subscribe inside
        // `run_muse_turn` (joined there before dispatch) instead of
        // serializing history25 + history10 + subscribe + stream. Its
        // caught-up seq merges into this turn's single coalesced store
        // flush (awaited on return and on dispatch error, via the
        // shared result cell), so a later dispatch error cannot make
        // the next turn re-deliver the same update.
        let proactive_result: Arc<StdMutex<Option<ProactiveCatchUp>>> =
            Arc::new(StdMutex::new(None));
        let mut proactive_handle = None;
        if proactive_after_seq > 0 && !cancel.is_cancelled() {
            proactive_handle = Some(self.spawn_catch_up(
                &session_id,
                &muse_sid,
                proactive_after_seq,
                last_chat_seq,
                &proactive_result,
            ));
        }

        // Default (`MUSED_MCP_MAX_ROUNDS` unset or <= 0): unlimited local MCP tool rounds.
        // Only cap when explicitly set to a positive integer N > 0.
        let explicit_cap = {
            let primary = env_int("MUSED_MCP_MAX_ROUNDS", 0, self.backend.env());
            if primary > 0 {
                Some(primary as usize)
            } else {
                let legacy = env_int("MUSED_MAX_MCP_ROUNDS", 0, self.backend.env());
                if legacy > 0 {
                    Some(legacy as usize)
                } else {
                    None
                }
            }
        };
        let wake_cb = self.make_wake_notifier(session_id.clone());
        let mut outbound = user_message;
        let mut round_idx: usize = 0;
        let mut parse_error_retries: usize = 0;
        let mut prompt_input_tokens: u64 = 0;
        let mut prompt_output_tokens: u64 = 0;
        let mut observed_stream_title: Option<String> = None;
        let mut questions: Vec<ChoiceQuestion> = Vec::new();

        loop {
            if cancel.is_cancelled() {
                if let Some(handle) = proactive_handle.take() {
                    // Join so the background update lands exactly once;
                    // its caught-up seq merges into the flush below.
                    if let Ok(catch_up) = handle.await {
                        if catch_up.caught_up_seq > proactive_after_seq {
                            last_chat_seq = last_chat_seq.max(catch_up.caught_up_seq);
                        }
                    }
                }
                crate::streaming::join_steering_cancel(steering_cancel.take()).await;
                break;
            }
            {
                let out_est = estimate_text_tokens(&outbound);
                prompt_input_tokens = prompt_input_tokens.saturating_add(out_est);
                if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                    sess.context.record_user_message(&outbound);
                }
            }
            // Join-before-dispatch set: registry entries parked by
            // slash/error exits plus this turn's steering cancel.
            let mut steering_cancels: Vec<crate::streaming::SteeringCancelHandle> = {
                let mut sessions = self.sessions.lock().await;
                sessions
                    .get_mut(&session_id)
                    .map(|sess| std::mem::take(&mut sess.pending_cancels))
                    .unwrap_or_default()
            };
            if let Some(handle) = steering_cancel.take() {
                steering_cancels.push(handle);
            }
            let live_browser = self.ensure_live_browser().await;
            let turn = run_muse_turn(
                Arc::clone(&self.backend),
                Arc::clone(&self.sink),
                Arc::clone(&self.permissions),
                TurnParams {
                    acp_session_id: session_id.clone(),
                    muse_session_id: muse_sid.clone(),
                    message: outbound.clone(),
                    client_supports_prompt_suggestions: supports_suggestions,
                    client_supports_form_elicitation: supports_forms,
                    client_supports_subagents: supports_subagents,
                    download_dir: Some(self.backend.paths().download_dir.clone()),
                    egress_poll_interval: self.egress_poll_interval,
                    history_poll_interval: self.history_poll_interval,
                    turn_timeout: self.turn_timeout,
                    root_agent_id: None,
                    after_stream_seq: last_seq,
                    after_chat_event_seq: last_chat_seq,
                    proactive: proactive_handle.take(),
                    steering_cancels,
                    cwd: Some(cwd.clone()),
                    live_browser,
                    mcp_bridge: bridge.clone(),
                },
                cancel.clone(),
                Some(&wake_cb),
            )
            .await;

            let turn = match turn {
                Ok(t) => t,
                Err(e) => {
                    if let Ok(cell) = proactive_result.lock() {
                        if let Some(catch_up) = *cell {
                            if catch_up.caught_up_seq > proactive_after_seq {
                                last_chat_seq = last_chat_seq.max(catch_up.caught_up_seq);
                            }
                        }
                    }
                    self.flush_position(&session_id, &mut pending_fields, last_seq, last_chat_seq)
                        .await;
                    if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                        if sess.active_turn_id == my_turn_id {
                            sess.active_cancel = None;
                        }
                    }
                    return Err(map_mused_error_to_rpc(&e));
                }
            };

            if let Some(ref t) = turn.updated_title {
                observed_stream_title = Some(t.clone());
            }

            let round_out_est = estimate_text_tokens(&turn.text)
                .saturating_add(estimate_text_tokens(&turn.thought_text));
            prompt_output_tokens = prompt_output_tokens
                .saturating_add(turn.upstream_output_tokens.unwrap_or(round_out_est));
            if let Some(in_tok) = turn.upstream_input_tokens {
                prompt_input_tokens = in_tok;
            }

            let new_inline_imgs = turn.rendered_inline_paths.len() as u64;
            let extra_imgs = turn
                .resources
                .iter()
                .filter(|r| {
                    let rp = r.get("remote_path").and_then(|v| v.as_str()).unwrap_or("");
                    !turn.rendered_inline_paths.contains(rp)
                        && (r.get("kind").and_then(|v| v.as_str()) == Some("image")
                            || r.get("mime_type")
                                .and_then(|v| v.as_str())
                                .is_some_and(|m| m.starts_with("image/")))
                })
                .count() as u64;

            last_seq = last_seq.max(turn.last_stream_seq);
            // Adopt the turn's resolved chat seq rather than max-ing: it
            // is at least the tracked seq normally, and below it only
            // when the proactive window proved the tracked seq stale
            // (reset/recreated chat), where keeping the old value would
            // filter every later round's events.
            last_chat_seq = turn.last_chat_event_seq;
            // Seq persistence coalesces into the single turn-boundary
            // flush below; rounds only advance the in-memory seqs.
            let mut compaction_notice_info: Option<(u64, u64, u64, Option<String>)> = None;
            let mut high_context_pct: Option<u64> = None;
            if let Some(sess) = self.sessions.lock().await.get_mut(&session_id) {
                sess.last_stream_seq = last_seq;
                sess.last_chat_event_seq = last_chat_seq;
                sess.active_subagents = turn.active_subagents.clone();
                if let Some(ref tid) = turn.last_browser_task_id {
                    sess.last_browser_task_id = Some(tid.clone());
                }
                if turn.compacted {
                    let before_tok = sess.context.used_tokens();
                    sess.context
                        .record_compaction(turn.compaction_summary.as_deref());
                    let after_tok = sess.context.used_tokens();
                    sess.needs_compaction_refresh = true;
                    sess.warned_high_context = false;
                    compaction_notice_info = Some((
                        before_tok,
                        after_tok,
                        sess.context.compaction_count,
                        turn.compaction_summary.clone(),
                    ));
                }
                sess.context.record_assistant_text(&turn.text);
                sess.context.record_thought_text(&turn.thought_text);
                sess.context
                    .record_images(new_inline_imgs.saturating_add(extra_imgs));
                if let Some(ctx_tok) = turn.upstream_context_tokens.or_else(|| {
                    match (turn.upstream_input_tokens, turn.upstream_output_tokens) {
                        (Some(i), Some(o)) => Some(i.saturating_add(o)),
                        (Some(i), None) => Some(i),
                        _ => None,
                    }
                }) {
                    sess.context.record_upstream_used(ctx_tok);
                }
                if sess.context.window_size > 0 && !sess.warned_high_context {
                    let pct =
                        sess.context.used_tokens().saturating_mul(100) / sess.context.window_size;
                    if pct >= 80 {
                        sess.warned_high_context = true;
                        high_context_pct = Some(pct);
                    }
                }
            }
            if let Some((before_tok, after_tok, count, summary)) = compaction_notice_info {
                if self.client_supports_compaction_updates().await {
                    self.sink
                        .session_update(
                            &session_id,
                            SessionUpdate::Compaction {
                                summary: summary.clone(),
                                before_tokens: Some(before_tok),
                                after_tokens: Some(after_tok),
                                compaction_count: Some(count),
                            },
                        )
                        .await;
                }
                self.emit_session_notice(
                    &session_id,
                    "info",
                    Some("context_compacted"),
                    Some("Context Compacted"),
                    format!(
                        "Muse compacted session context (#{count}; ~{before_tok} -> ~{after_tok} tokens). Session constraints will re-anchor on the next turn."
                    ),
                    Some(json!({
                        "beforeTokens": before_tok,
                        "afterTokens": after_tok,
                        "compactionCount": count,
                    })),
                )
                .await;
            }
            if let Some(pct) = high_context_pct {
                self.emit_session_notice(
                    &session_id,
                    "warning",
                    Some("context_high"),
                    Some("High Context Usage"),
                    format!(
                        "Session context is ~{pct}% full. Consider starting a fresh session if compaction has not run."
                    ),
                    Some(json!({ "percentUsed": pct })),
                )
                .await;
            }
            self.emit_usage_update(&session_id).await;

            if turn.cancelled || cancel.is_cancelled() {
                break;
            }

            if !turn.resources.is_empty() {
                self.handle_returned_resources(
                    &session_id,
                    &cwd,
                    &turn.resources,
                    &turn.rendered_inline_paths,
                    &turn.text,
                    cancel.clone(),
                )
                .await;
            }

            questions.extend_from_slice(&turn.questions);
            if turn.tool_calls.is_empty() {
                if !turn.tool_call_parse_errors.is_empty() && parse_error_retries < 3 {
                    parse_error_retries += 1;
                    let details = turn
                        .tool_call_parse_errors
                        .iter()
                        .map(|e| format!("- {e}"))
                        .collect::<Vec<_>>()
                        .join("\n");
                    outbound = format!(
                        "[Local MCP Tool Results]\n\n\
                         ### `mused-tool-call` (ERROR)\n\
                         Your previous ```mused-tool-call``` block could not be parsed as valid JSON and was NOT executed:\n\
                         {details}\n\n\
                         Please retry with valid JSON (verify balanced closing braces `}}}}` and string escaping). \
                         For large multi-line files, you can also use `workspace.run_command` with a single-quoted heredoc (`cat <<'EOF' > path`) to avoid JSON-escaping long source code."
                    );
                    round_idx += 1;
                    continue;
                }
                if questions.is_empty() {
                    break;
                }
                let separator = if turn.resources.is_empty() {
                    leading_block_separator(&turn.text)
                } else {
                    "\n\n"
                };
                if !separator.is_empty() {
                    self.emit_text(&session_id, separator).await;
                }
                // The user may take long to answer, and this process may not live to see it.
                self.flush_position(&session_id, &mut pending_fields, last_seq, last_chat_seq)
                    .await;
                let asked = std::mem::take(&mut questions);
                let Some(answer) = self.ask_questions(&session_id, &asked, &cancel).await else {
                    break;
                };
                outbound = answer;
                parse_error_retries = 0;
                // Muse may have posted in the meantime.
                if last_chat_seq > 0 {
                    proactive_after_seq = last_chat_seq;
                    proactive_handle = Some(self.spawn_catch_up(
                        &session_id,
                        &muse_sid,
                        proactive_after_seq,
                        last_chat_seq,
                        &proactive_result,
                    ));
                }
                continue;
            }
            parse_error_retries = 0;
            let Some(ref b) = bridge else {
                break;
            };
            if let Some(cap) = explicit_cap {
                if round_idx >= cap {
                    self.sink
                        .session_update(
                            &session_id,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(format!(
                                    "\n\n[Reached maximum local MCP tool rounds ({cap}).]"
                                )),
                            },
                        )
                        .await;
                    break;
                }
            }

            outbound = self
                .execute_bridged_tool_calls(&session_id, b, &turn.tool_calls, cancel.clone())
                .await;
            if !turn.tool_call_parse_errors.is_empty() {
                let details = turn
                    .tool_call_parse_errors
                    .iter()
                    .map(|e| format!("- {e}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                outbound.push_str(&format!(
                    "\n\n### `mused-tool-call` (ERROR)\n\
                     An additional ```mused-tool-call``` block in your last message had invalid JSON and was NOT executed:\n{details}"
                ));
            }
            round_idx += 1;
        }

        self.flush_position(&session_id, &mut pending_fields, last_seq, last_chat_seq)
            .await;

        // The turn ended before these could be asked.
        if !questions.is_empty() && !cancel.is_cancelled() {
            self.emit_text(
                &session_id,
                format!("\n\n{}", questions_as_text(&questions)),
            )
            .await;
        }

        if !cancel.is_cancelled() {
            self.sync_session_title(&session_id, &muse_sid, observed_stream_title)
                .await;
        }

        let final_total = {
            let mut map = self.sessions.lock().await;
            if let Some(sess) = map.get_mut(&session_id) {
                if sess.active_turn_id == my_turn_id {
                    sess.active_cancel = None;
                }
                sess.context.used_tokens()
            } else {
                prompt_input_tokens.saturating_add(prompt_output_tokens)
            }
        };

        Ok(SessionPromptResult {
            stop_reason: if cancel.is_cancelled() {
                "cancelled"
            } else {
                "end_turn"
            }
            .to_string(),
            usage: Some(PromptUsage {
                input_tokens: Some(prompt_input_tokens),
                output_tokens: Some(prompt_output_tokens),
                total_tokens: final_total
                    .max(prompt_input_tokens.saturating_add(prompt_output_tokens)),
            }),
        })
    }

    pub async fn cancel(&self, session_id: &str) {
        let muse_sid = {
            let mut map = self.sessions.lock().await;
            if let Some(sess) = map.get_mut(session_id) {
                if let Some(ref c) = sess.active_cancel {
                    c.cancel();
                }
                for (_, queued) in sess.queued_cancels.drain(..) {
                    queued.cancel();
                }
                sess.muse_session_id.clone()
            } else {
                self.session_store
                    .get(session_id)
                    .ok()
                    .flatten()
                    .and_then(|r| r.muse_session_id)
                    .unwrap_or_else(|| session_id.to_string())
            }
        };

        let _ = self
            .backend
            .call_json(
                "chat.cancel",
                None,
                Some(&json!({ "session_id": muse_sid })),
                None,
                None,
            )
            .await;
    }

    pub async fn shutdown(&self) {
        let sessions: Vec<SessionState> =
            self.sessions.lock().await.drain().map(|(_, v)| v).collect();
        for s in sessions {
            if let Some(c) = s.active_cancel {
                c.cancel();
            }
            for (_, queued) in s.queued_cancels {
                queued.cancel();
            }
            crate::streaming::join_steering_cancels(s.pending_cancels).await;
            if let Some(b) = s.mcp_bridge {
                b.close().await;
            }
        }
        self.mcp_pool.close_all().await;
        // Join spawned remote title fetches so a graceful shutdown does
        // not drop a title update that is already in flight.
        let title_tasks: Vec<_> = std::mem::take(
            &mut *self
                .title_sync_tasks
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
        );
        for task in title_tasks {
            let _ = task.await;
        }
    }
}

/// One bridged call with everything Phase 1 needs precomputed:
/// the resolve snapshot (classification, annotations, read-only
/// hint, result cap), display title/kind, and locations. Building
/// these is pure local work, so larger batches precompute them in
/// parallel; emit and permission evaluation stay sequential.
struct PrecomputedCall {
    resolved: ResolvedCall,
    tc_id: String,
    programmatic_name: String,
    title: String,
    kind: &'static str,
    locations: Vec<ToolCallLocation>,
    parallel_bound: usize,
    arguments: Arc<Value>,
}

async fn precompute_bridged_call(
    bridge: &SessionMcpBridge,
    session_cwd: Option<&Path>,
    server: &str,
    tool: &str,
    arguments: Arc<Value>,
) -> PrecomputedCall {
    // Resolve once: classification, annotations, read-only hint, and
    // result cap all come from this snapshot, and execution reuses
    // it, so the permission-checked target is the target that runs.
    let resolved = bridge.resolve_call(server, tool, &arguments).await;
    let srv = &resolved.server;
    let short_tool = &resolved.tool;
    let is_ws = resolved.is_workspace;
    let is_desktop = !is_ws && resolved.is_desktop;
    // Selective bound: built-in workspace reads are local (or one
    // client-FS round trip) with no third-party server to protect,
    // so they get 16; external MCP servers keep 8. Classification
    // uses the resolved call, never the server name alone.
    let parallel_bound = if resolved.parallel_safe && !resolved.is_desktop {
        if is_ws {
            WORKSPACE_READ_ONLY_LANE_CONCURRENCY
        } else {
            EXTERNAL_READ_ONLY_LANE_CONCURRENCY
        }
    } else {
        0
    };
    let mut uuid_buf = [0u8; 32];
    Uuid::new_v4().simple().encode_lower(&mut uuid_buf);
    let tc_id = format!(
        "mcp-{}",
        std::str::from_utf8(&uuid_buf[..10]).unwrap_or_default()
    );
    let programmatic_name = if srv.is_empty()
        || short_tool
            .strip_prefix(srv.as_str())
            .is_some_and(|rest| rest.starts_with('.'))
    {
        short_tool.clone()
    } else {
        format!("{srv}.{short_tool}")
    };
    let locations = if is_ws {
        bridge
            .local_fs
            .as_ref()
            .map(|fs| fs.extract_tool_locations(&programmatic_name, &arguments))
            .unwrap_or_default()
    } else {
        extract_external_mcp_locations(&arguments, session_cwd)
    };
    let (kind, title) = if is_ws {
        (
            infer_bridged_tool_kind(short_tool, true, false, None, false),
            format_bridged_tool_title(short_tool, &arguments, true, false),
        )
    } else {
        (
            infer_bridged_tool_kind(
                short_tool,
                false,
                is_desktop,
                resolved.annotations.as_deref(),
                resolved.read_only,
            ),
            format_bridged_tool_title(short_tool, &arguments, false, is_desktop),
        )
    };
    PrecomputedCall {
        resolved,
        tc_id,
        programmatic_name,
        title,
        kind,
        locations,
        parallel_bound,
        arguments,
    }
}

fn extract_external_mcp_locations(
    arguments: &Value,
    session_cwd: Option<&Path>,
) -> Vec<ToolCallLocation> {
    let Some(obj) = arguments.as_object() else {
        return Vec::new();
    };
    let Some(raw_path) = obj
        .get("path")
        .or_else(|| obj.get("file_path"))
        .or_else(|| obj.get("filePath"))
        .or_else(|| obj.get("target_path"))
        .or_else(|| obj.get("targetPath"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Vec::new();
    };
    let pb = PathBuf::from(raw_path);
    let resolved = if pb.is_absolute() {
        pb
    } else if let Some(cwd) = session_cwd {
        cwd.join(pb)
    } else {
        pb
    };
    let line = obj
        .get("line")
        .or_else(|| obj.get("start_line"))
        .or_else(|| obj.get("startLine"))
        .and_then(|v| v.as_u64())
        .filter(|&n| n >= 1)
        .map(|n| n as usize);
    vec![ToolCallLocation {
        path: resolved.display().to_string(),
        line,
    }]
}

fn truncate_inline(raw: &str, max_chars: usize) -> String {
    let single_line: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if single_line.chars().count() <= max_chars {
        return single_line;
    }
    let keep = max_chars.saturating_sub(3).max(1);
    let prefix: String = single_line.chars().take(keep).collect();
    format!("{prefix}...")
}

fn split_identifier_words(raw: &str) -> Vec<String> {
    let mut words: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut prev_lower_or_digit = false;
    for ch in raw.chars() {
        if ch == '_' || ch == '-' || ch == '.' || ch == '/' || ch.is_whitespace() {
            if !cur.is_empty() {
                words.push(cur.to_ascii_lowercase());
                cur.clear();
            }
            prev_lower_or_digit = false;
            continue;
        }
        if ch.is_uppercase() && prev_lower_or_digit && !cur.is_empty() {
            words.push(cur.to_ascii_lowercase());
            cur.clear();
        }
        cur.push(ch);
        prev_lower_or_digit = ch.is_lowercase() || ch.is_ascii_digit();
    }
    if !cur.is_empty() {
        words.push(cur.to_ascii_lowercase());
    }
    words
}

fn humanize_tool_identifier(raw: &str) -> String {
    let words = split_identifier_words(raw);
    if words.is_empty() {
        return raw.to_string();
    }
    let mut out = Vec::with_capacity(words.len());
    for (idx, w) in words.into_iter().enumerate() {
        if idx == 0 {
            let mut chars = w.chars();
            if let Some(first) = chars.next() {
                let mut cap = String::new();
                cap.extend(first.to_uppercase());
                cap.push_str(chars.as_str());
                out.push(cap);
            }
        } else {
            out.push(w);
        }
    }
    out.join(" ")
}

fn format_bridged_tool_title(
    short_tool: &str,
    arguments: &Value,
    is_ws: bool,
    is_desktop: bool,
) -> String {
    let obj = arguments.as_object();
    let str_arg = |keys: &[&str]| -> Option<String> {
        let m = obj?;
        for k in keys {
            if let Some(s) = m
                .get(*k)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(truncate_inline(s, 60));
            }
        }
        None
    };

    if is_ws {
        let bare = short_tool.strip_prefix("workspace.").unwrap_or(short_tool);
        return match bare {
            "read_file" | "read" => {
                let target = str_arg(&["path"]).unwrap_or_else(|| "file".to_string());
                let line = obj
                    .and_then(|m| {
                        m.get("line")
                            .or_else(|| m.get("start_line"))
                            .or_else(|| m.get("startLine"))
                            .or_else(|| m.get("offset"))
                    })
                    .and_then(|v| v.as_u64())
                    .filter(|&n| n >= 1);
                match line {
                    Some(l) => format!("Read {target}:{l}"),
                    None => format!("Read {target}"),
                }
            }
            "edit_file" | "edit" => {
                let target = str_arg(&["path"]).unwrap_or_else(|| "file".to_string());
                format!("Edit {target}")
            }
            "write_file" | "write" => {
                let target = str_arg(&["path"]).unwrap_or_else(|| "file".to_string());
                format!("Write {target}")
            }
            "delete_file" | "delete" | "rm" => {
                let target = str_arg(&["path"]).unwrap_or_else(|| "file".to_string());
                format!("Delete {target}")
            }
            "move_file" | "move" | "mv" | "rename" => {
                let from = str_arg(&["from", "src", "source", "old_path"])
                    .unwrap_or_else(|| "source".to_string());
                let to = str_arg(&["to", "dst", "destination", "new_path"])
                    .unwrap_or_else(|| "destination".to_string());
                format!("Move {from} -> {to}")
            }
            "list_files" => {
                let target = str_arg(&["path"]).unwrap_or_else(|| ".".to_string());
                format!("List {target}")
            }
            "glob" | "find" | "find_files" => {
                let pat = str_arg(&["pattern", "glob"]).unwrap_or_else(|| "**/*".to_string());
                format!("Find {pat}")
            }
            "grep" | "search" => {
                let pat = str_arg(&["pattern", "query"]).unwrap_or_else(|| "workspace".to_string());
                format!("Search {pat}")
            }
            "run_command" | "exec" | "bash" => {
                let cmd = str_arg(&["command", "cmd"]).unwrap_or_else(|| "command".to_string());
                format!("Run {cmd}")
            }
            "read_skill" => {
                let name = str_arg(&["name"]).unwrap_or_else(|| "skill".to_string());
                format!("Read skill {name}")
            }
            _ => humanize_tool_identifier(bare),
        };
    }

    if is_desktop {
        let bare = short_tool.strip_prefix("desktop.").unwrap_or(short_tool);
        return match bare {
            "screenshot" => "Screenshot desktop".to_string(),
            "observe" => match str_arg(&["window", "app", "title"]) {
                Some(t) => format!("Observe {t}"),
                None => "Observe desktop".to_string(),
            },
            "act" => match str_arg(&["ref", "selector", "target"]) {
                Some(t) => format!("Act on {t}"),
                None => "Act on desktop".to_string(),
            },
            "click" => "Click desktop".to_string(),
            "double_click" => "Double-click desktop".to_string(),
            "right_click" => "Right-click desktop".to_string(),
            "drag" => "Drag on desktop".to_string(),
            "scroll" => "Scroll desktop".to_string(),
            "type" | "type_text" => "Type text".to_string(),
            "key" | "press_key" | "hotkey" => match str_arg(&["keys", "key", "combo"]) {
                Some(k) => format!("Press {k}"),
                None => "Press keys".to_string(),
            },
            "open_app" | "open" => match str_arg(&["app", "url", "target", "name"]) {
                Some(t) => format!("Open {t}"),
                None => "Open application".to_string(),
            },
            "listen" => match str_arg(&["source"]) {
                Some(s) => format!("Listen ({s})"),
                None => "Listen to desktop audio".to_string(),
            },
            "request_permissions" => {
                let mode = obj
                    .and_then(|m| m.get("mode"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("check");
                let open_settings = obj
                    .and_then(|m| m.get("open_settings"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                if open_settings || mode == "request" || mode == "open_settings" {
                    "Request desktop permissions".to_string()
                } else {
                    "Check desktop permissions".to_string()
                }
            }
            "doctor" => "Desktop diagnostics".to_string(),
            "list_displays" => "List displays".to_string(),
            "list_windows" => "List windows".to_string(),
            "focus_window" | "focus" => match str_arg(&["window", "app", "title"]) {
                Some(t) => format!("Focus {t}"),
                None => "Focus window".to_string(),
            },
            "run_steps" => "Run desktop steps".to_string(),
            "wait_for" => "Wait for desktop".to_string(),
            "clipboard" => {
                let act = obj
                    .and_then(|m| m.get("action"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("read");
                if act == "write" {
                    "Write clipboard".to_string()
                } else {
                    "Read clipboard".to_string()
                }
            }
            _ => humanize_tool_identifier(bare),
        };
    }

    let base = humanize_tool_identifier(short_tool);
    if let Some(p) = str_arg(&["path", "file_path", "filePath", "target_path", "targetPath"]) {
        return format!("{base} {p}");
    }
    if let Some(u) = str_arg(&["url", "uri"]) {
        return format!("{base} {u}");
    }
    if let Some(t) = str_arg(&["title", "query", "pattern", "name"]) {
        return format!("{base}: {t}");
    }
    base
}

fn infer_bridged_tool_kind(
    short_tool: &str,
    is_ws: bool,
    is_desktop: bool,
    annotations: Option<&Value>,
    is_read_only: bool,
) -> &'static str {
    if is_ws {
        let bare = short_tool.strip_prefix("workspace.").unwrap_or(short_tool);
        return match bare {
            "edit_file" | "write_file" | "edit" | "write" => "edit",
            "delete_file" | "delete" | "rm" => "delete",
            "move_file" | "move" | "mv" | "rename" => "move",
            "grep" | "search" | "glob" | "find" | "find_files" | "list_files" => "search",
            "run_command" | "exec" | "bash" => "execute",
            _ => "read",
        };
    }

    if is_desktop {
        let bare = short_tool.strip_prefix("desktop.").unwrap_or(short_tool);
        return match bare {
            "screenshot" | "observe" | "list_displays" | "list_windows" | "doctor" | "wait_for"
            | "listen" => "read",
            "request_permissions" => {
                if is_read_only {
                    "read"
                } else {
                    "other"
                }
            }
            "clipboard" => {
                if is_read_only {
                    "read"
                } else {
                    "edit"
                }
            }
            _ => "execute",
        };
    }

    let words = split_identifier_words(short_tool);
    let has_word = |candidates: &[&str]| words.iter().any(|w| candidates.contains(&w.as_str()));

    let read_only_hint = annotations
        .and_then(|a| a.get("readOnlyHint"))
        .and_then(|v| v.as_bool());
    let destructive_hint = annotations
        .and_then(|a| a.get("destructiveHint"))
        .and_then(|v| v.as_bool());
    let open_world_hint = annotations
        .and_then(|a| a.get("openWorldHint"))
        .and_then(|v| v.as_bool());

    if has_word(&[
        "delete", "remove", "rm", "unlink", "destroy", "purge", "drop",
    ]) {
        return "delete";
    }
    if has_word(&["move", "mv", "rename"]) {
        return "move";
    }
    if has_word(&["search", "grep", "find", "glob", "query", "lookup"]) {
        return "search";
    }
    if has_word(&["think", "reason", "plan", "analyze", "reflect"]) {
        return "think";
    }
    if has_word(&[
        "fetch", "http", "scrape", "crawl", "download", "browse", "navigate", "web",
    ]) {
        return "fetch";
    }
    if destructive_hint == Some(true) {
        return "delete";
    }
    if has_word(&[
        "edit", "write", "update", "patch", "replace", "modify", "create", "save", "set", "insert",
        "put",
    ]) {
        return "edit";
    }
    if has_word(&[
        "read",
        "get",
        "list",
        "show",
        "stat",
        "inspect",
        "view",
        "describe",
        "status",
        "info",
        "check",
        "snapshot",
        "screenshot",
        "observe",
    ]) {
        return if open_world_hint == Some(true) && read_only_hint == Some(true) {
            "fetch"
        } else {
            "read"
        };
    }
    if has_word(&[
        "run", "exec", "execute", "shell", "bash", "cmd", "command", "eval", "invoke", "delegate",
        "start", "launch", "click", "type", "press",
    ]) {
        return "execute";
    }
    if read_only_hint == Some(true) && open_world_hint == Some(true) {
        return "fetch";
    }
    if read_only_hint == Some(true) || is_read_only {
        return "read";
    }
    "other"
}

fn parse_prompt_queue_mode(params: &Value) -> Result<PromptQueueMode, JsonRpcError> {
    let raw_mode = params.get("mode").or_else(|| params.pointer("/_meta/mode"));
    let Some(val) = raw_mode else {
        if params
            .pointer("/_meta/steering")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return Ok(PromptQueueMode::Steering);
        }
        return Ok(PromptQueueMode::FollowUp);
    };
    if val.is_null() {
        return Ok(PromptQueueMode::FollowUp);
    }
    let Some(s) = val.as_str() else {
        return Err(JsonRpcError::invalid_params(
            "mode must be a string (\"followUp\" or \"steering\")",
        ));
    };
    match s.trim().to_ascii_lowercase().as_str() {
        "" | "followup" | "follow_up" | "queue" | "queued" | "queue_after_active" => {
            Ok(PromptQueueMode::FollowUp)
        }
        "steering" | "steer" | "restart_active" => Ok(PromptQueueMode::Steering),
        other => Err(JsonRpcError::invalid_params(format!(
            "Unsupported prompt mode: {other:?}; expected \"followUp\" or \"steering\""
        ))),
    }
}

fn session_upload_prefix(session_id: &str) -> String {
    let safe_sid: String = session_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(64)
        .collect();
    if safe_sid.is_empty() {
        "workspace/uploads".to_string()
    } else {
        format!("workspace/sessions/{safe_sid}/uploads")
    }
}

fn media_ext_for_mime(mime: &str, kind: &str) -> &'static str {
    let base = mime
        .split(';')
        .next()
        .unwrap_or(mime)
        .trim()
        .to_ascii_lowercase();
    match base.as_str() {
        "image/jpeg" | "image/jpg" => "jpg",
        "image/png" => "png",
        "image/webp" => "webp",
        "image/gif" => "gif",
        "image/bmp" => "bmp",
        "audio/mpeg" | "audio/mp3" => "mp3",
        "audio/wav" | "audio/x-wav" => "wav",
        "audio/ogg" => "ogg",
        "audio/webm" => "webm",
        "audio/mp4" | "audio/m4a" => "m4a",
        _ if kind == "audio" => "wav",
        _ => "png",
    }
}

fn base64_decode(input: &str) -> Result<Vec<u8>, MusedError> {
    // Standard base64 decoding without adding a new crate dependency.
    let cleaned: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if cleaned.len() % 4 != 0 {
        return Err(MusedError::Validation("invalid base64 length".into()));
    }
    let val_of = |b: u8| -> Result<u8, MusedError> {
        match b {
            b'A'..=b'Z' => Ok(b - b'A'),
            b'a'..=b'z' => Ok(b - b'a' + 26),
            b'0'..=b'9' => Ok(b - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err(MusedError::Validation("invalid base64 character".into())),
        }
    };
    let mut out = Vec::with_capacity((cleaned.len() / 4) * 3);
    for chunk in cleaned.chunks_exact(4) {
        let a = val_of(chunk[0])?;
        let b = val_of(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val_of(chunk[2])?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val_of(chunk[3])?;
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Bidirectional Stdio JSON-RPC 2.0 Transport
// ---------------------------------------------------------------------------

/// Total ACP stdout queue bound (frames). Normal frames
/// (session/update notifications, responses) may occupy at most
/// [`ACP_WRITER_NORMAL_PERMITS`] of it; the remaining slots are
/// reserved for priority frames (client requests such as
/// `session/request_permission`, `fs/*`, `terminal/*`, plus
/// reader-loop parse/invalid errors, which must never block the
/// reader from routing client responses). Priority is reserve
/// access only: the single FIFO queue preserves enqueue order, so
/// a priority frame never overtakes frames already queued. If
/// more than the reserve of priority frames is already outstanding
/// (or the client stops reading stdout), further producers block
/// on backpressure until the writer drains.
const ACP_WRITER_QUEUE_FRAMES: usize = 272;
const ACP_WRITER_NORMAL_PERMITS: usize = 256;
const ACP_WRITER_BATCH_MAX_LINES: usize = 64;
const ACP_WRITER_BATCH_MAX_BYTES: usize = 1024 * 1024;
const ACP_WRITER_BUF_BYTES: usize = 64 * 1024;

struct QueuedFrame {
    line: Vec<u8>,
    /// Held until the batch containing this frame has flushed, so
    /// normal frames cannot consume reserved queue slots while
    /// queued or batched. `None` for priority frames.
    _permit: Option<OwnedSemaphorePermit>,
}

struct StdioAcpTransport {
    tx: StdMutex<Option<mpsc::Sender<QueuedFrame>>>,
    normal_permits: Arc<Semaphore>,
    next_id: AtomicU64,
    pending: Mutex<HashMap<String, oneshot::Sender<JsonRpcResponse>>>,
    /// `Some(message)` once the writer task has failed; pending
    /// client requests race this so they fail instead of hanging.
    failure: watch::Receiver<Option<String>>,
    writer: StdMutex<Option<tokio::task::JoinHandle<()>>>,
}

impl StdioAcpTransport {
    fn new() -> Arc<Self> {
        Self::with_writer(tokio::io::stdout())
    }

    /// Dedicated writer task owning stdout, mirroring the MCP stdio
    /// writer: await the first queued frame, drain only
    /// already-queued frames (batch caps 64 lines / 1 MiB), flush
    /// once when the queue empties. No timer, so a lone frame from
    /// idle flushes immediately. Must be called inside a Tokio
    /// runtime (production construction is in `run_acp_stdio`).
    fn with_writer<W>(writer: W) -> Arc<Self>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (tx, mut rx) = mpsc::channel::<QueuedFrame>(ACP_WRITER_QUEUE_FRAMES);
        let (failure_tx, failure_rx) = watch::channel::<Option<String>>(None);
        let writer_task = tokio::spawn(async move {
            let mut out = BufWriter::with_capacity(ACP_WRITER_BUF_BYTES, writer);
            while let Some(first) = rx.recv().await {
                let mut batch = vec![first];
                let mut bytes = batch[0].line.len();
                while batch.len() < ACP_WRITER_BATCH_MAX_LINES && bytes < ACP_WRITER_BATCH_MAX_BYTES
                {
                    match rx.try_recv() {
                        Ok(frame) => {
                            bytes += frame.line.len();
                            batch.push(frame);
                        }
                        Err(_) => break,
                    }
                }
                let mut result: Result<(), std::io::Error> = Ok(());
                for frame in &batch {
                    if let Err(e) = out.write_all(&frame.line).await {
                        result = Err(e);
                        break;
                    }
                }
                if result.is_ok() {
                    result = out.flush().await;
                }
                // Permits release only after the flush attempt, so
                // reserved slots stay reserved while batched.
                drop(batch);
                if let Err(e) = result {
                    let _ = failure_tx.send(Some(e.to_string()));
                    break;
                }
            }
        });
        Arc::new(Self {
            tx: StdMutex::new(Some(tx)),
            normal_permits: Arc::new(Semaphore::new(ACP_WRITER_NORMAL_PERMITS)),
            next_id: AtomicU64::new(1),
            pending: Mutex::new(HashMap::new()),
            failure: failure_rx,
            writer: StdMutex::new(Some(writer_task)),
        })
    }

    async fn enqueue(&self, line: Vec<u8>, priority: bool) -> Result<(), String> {
        if let Some(err) = self.failure.borrow().as_ref() {
            return Err(err.clone());
        }
        let permit = if priority {
            None
        } else {
            Some(
                Arc::clone(&self.normal_permits)
                    .acquire_owned()
                    .await
                    .map_err(|_| "ACP stdout writer closed".to_string())?,
            )
        };
        let tx = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some(tx) = tx else {
            return Err("ACP stdout writer closed".to_string());
        };
        tx.send(QueuedFrame {
            line,
            _permit: permit,
        })
        .await
        .map_err(|_| {
            self.failure
                .borrow()
                .clone()
                .unwrap_or_else(|| "ACP stdout writer closed".to_string())
        })
    }

    /// Normal frame (notification/response): bounded by the normal
    /// permit pool. Success means queued for the writer, not yet
    /// flushed.
    async fn write_frame(&self, value: &impl serde::Serialize) -> Result<(), String> {
        let mut line = serde_json::to_vec(value).map_err(|e| e.to_string())?;
        line.push(b'\n');
        self.enqueue(line, false).await
    }

    /// Priority frame (client request / reader-loop error): may use
    /// the reserved queue slots, so it still enqueues when the
    /// normal pool is full. FIFO order is preserved.
    async fn write_frame_priority(&self, value: &impl serde::Serialize) -> Result<(), String> {
        let mut line = serde_json::to_vec(value).map_err(|e| e.to_string())?;
        line.push(b'\n');
        self.enqueue(line, true).await
    }

    /// Close the queue, drain and flush queued frames, and await
    /// the writer task. Later writes fail; pending client requests
    /// fail via the failure watch closing.
    async fn shutdown(&self) {
        let tx = {
            let mut guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        drop(tx);
        let writer = {
            let mut guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
            guard.take()
        };
        if let Some(writer) = writer {
            let _ = writer.await;
        }
    }

    /// Serialize borrowed typed params straight into the request frame:
    /// no intermediate `Value` tree, and the request id is cloned once
    /// (for the pending map) instead of twice. Frame field order matches
    /// `JsonRpcRequest` exactly.
    async fn send_client_request<P: serde::Serialize>(
        &self,
        method: &str,
        params: &P,
    ) -> Result<Value, JsonRpcError> {
        #[derive(serde::Serialize)]
        struct ClientRequestFrame<'a, P: serde::Serialize> {
            jsonrpc: &'a str,
            id: &'a str,
            method: &'a str,
            params: &'a P,
        }
        let req_id = format!("mused-{}", self.next_id.fetch_add(1, Ordering::SeqCst));
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(req_id.clone(), tx);

        let frame = ClientRequestFrame {
            jsonrpc: "2.0",
            id: &req_id,
            method,
            params,
        };
        if let Err(e) = self.write_frame_priority(&frame).await {
            self.pending.lock().await.remove(&req_id);
            return Err(JsonRpcError::internal_error(e));
        }

        let mut failure = self.failure.clone();
        tokio::select! {
            resp = rx => match resp {
                Ok(resp) => {
                    if let Some(err) = resp.error {
                        Err(err)
                    } else {
                        Ok(resp.result.unwrap_or(Value::Null))
                    }
                }
                Err(_) => Err(JsonRpcError::internal_error(
                    "client disconnected before replying",
                )),
            },
            // Writer failed or shut down: fail instead of waiting
            // forever for a response that can no longer arrive.
            _ = failure.changed() => {
                self.pending.lock().await.remove(&req_id);
                Err(JsonRpcError::internal_error(
                    failure
                        .borrow()
                        .clone()
                        .unwrap_or_else(|| "ACP stdout writer closed".to_string()),
                ))
            }
        }
    }

    async fn resolve_response(&self, resp: JsonRpcResponse) {
        // String ids (the only kind we mint) look up by &str, no clone.
        let tx = {
            let mut pending = self.pending.lock().await;
            match &resp.id {
                Value::String(s) => pending.remove(s.as_str()),
                other => pending.remove(&other.to_string()),
            }
        };
        if let Some(tx) = tx {
            let _ = tx.send(resp);
        }
    }
}

#[async_trait]
impl PermissionRequester for StdioAcpTransport {
    async fn request_permission(
        &self,
        params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        match self
            .send_client_request("session/request_permission", &params)
            .await
        {
            Ok(res) => serde_json::from_value(res)
                .map_err(|e| PermissionRequestError::Failed(e.to_string())),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(PermissionRequestError::Unsupported)
            }
            Err(err) => Err(PermissionRequestError::Failed(err.message)),
        }
    }
}

#[async_trait]
impl ElicitationRequester for StdioAcpTransport {
    async fn create_elicitation(
        &self,
        params: CreateElicitationParams,
    ) -> Result<CreateElicitationResult, JsonRpcError> {
        let reply = self
            .send_client_request("elicitation/create", &params)
            .await?;
        serde_json::from_value(reply).map_err(|e| JsonRpcError::internal_error(e.to_string()))
    }
}

#[async_trait]
impl ClientFsRequester for StdioAcpTransport {
    async fn read_text_file(&self, params: FsReadTextFileParams) -> Result<String, ClientFsError> {
        match self.send_client_request("fs/read_text_file", &params).await {
            Ok(res) => serde_json::from_value::<FsReadTextFileResult>(res)
                .map(|r| r.content)
                .map_err(|e| ClientFsError::Failed(e.to_string())),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(ClientFsError::Unsupported)
            }
            Err(err) => Err(ClientFsError::Failed(err.message)),
        }
    }

    async fn write_text_file(&self, params: FsWriteTextFileParams) -> Result<(), ClientFsError> {
        match self
            .send_client_request("fs/write_text_file", &params)
            .await
        {
            Ok(_) => Ok(()),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(ClientFsError::Unsupported)
            }
            Err(err) => Err(ClientFsError::Failed(err.message)),
        }
    }
}

#[async_trait]
impl ClientTerminalRequester for StdioAcpTransport {
    async fn create(
        &self,
        params: TerminalCreateParams,
    ) -> Result<TerminalCreateResult, ClientTerminalError> {
        match self.send_client_request("terminal/create", &params).await {
            Ok(res) => serde_json::from_value::<TerminalCreateResult>(res)
                .map_err(|e| ClientTerminalError::Failed(e.to_string())),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(ClientTerminalError::Unsupported)
            }
            Err(err) => Err(ClientTerminalError::Failed(err.message)),
        }
    }

    async fn output(
        &self,
        params: TerminalIdParams,
    ) -> Result<TerminalOutputResult, ClientTerminalError> {
        match self.send_client_request("terminal/output", &params).await {
            Ok(res) => serde_json::from_value::<TerminalOutputResult>(res)
                .map_err(|e| ClientTerminalError::Failed(e.to_string())),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(ClientTerminalError::Unsupported)
            }
            Err(err) => Err(ClientTerminalError::Failed(err.message)),
        }
    }

    async fn wait_for_exit(
        &self,
        params: TerminalIdParams,
    ) -> Result<TerminalWaitForExitResult, ClientTerminalError> {
        match self
            .send_client_request("terminal/wait_for_exit", &params)
            .await
        {
            Ok(res) => serde_json::from_value::<TerminalWaitForExitResult>(res)
                .map_err(|e| ClientTerminalError::Failed(e.to_string())),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(ClientTerminalError::Unsupported)
            }
            Err(err) => Err(ClientTerminalError::Failed(err.message)),
        }
    }

    async fn kill(&self, params: TerminalIdParams) -> Result<(), ClientTerminalError> {
        match self.send_client_request("terminal/kill", &params).await {
            Ok(_) => Ok(()),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(ClientTerminalError::Unsupported)
            }
            Err(err) => Err(ClientTerminalError::Failed(err.message)),
        }
    }

    async fn release(&self, params: TerminalIdParams) -> Result<(), ClientTerminalError> {
        match self.send_client_request("terminal/release", &params).await {
            Ok(_) => Ok(()),
            Err(err) if err.code == error_codes::METHOD_NOT_FOUND => {
                Err(ClientTerminalError::Unsupported)
            }
            Err(err) => Err(ClientTerminalError::Failed(err.message)),
        }
    }
}

#[async_trait]
impl AcpClientSink for StdioAcpTransport {
    async fn session_update(&self, session_id: &str, update: SessionUpdate) {
        // Serialize the borrowed envelope directly: no intermediate
        // `Value` tree cloning the update payload, no owned session id.
        // Field order matches the previous notification + camelCase
        // params struct byte for byte; failures stay silent, as before.
        #[derive(serde::Serialize)]
        struct SessionUpdateFrame<'a> {
            jsonrpc: &'a str,
            method: &'a str,
            params: SessionUpdateParams<'a>,
        }
        #[derive(serde::Serialize)]
        struct SessionUpdateParams<'a> {
            #[serde(rename = "sessionId")]
            session_id: &'a str,
            update: &'a SessionUpdate,
        }
        let frame = SessionUpdateFrame {
            jsonrpc: "2.0",
            method: "session/update",
            params: SessionUpdateParams {
                session_id,
                update: &update,
            },
        };
        let _ = self.write_frame(&frame).await;
    }

    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }

    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

struct StdioSinkWrapper(Arc<StdioAcpTransport>);

#[async_trait]
impl AcpClientSink for StdioSinkWrapper {
    async fn session_update(&self, session_id: &str, update: SessionUpdate) {
        self.0.session_update(session_id, update).await;
    }

    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn PermissionRequester>)
    }

    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn ClientFsRequester>)
    }

    fn terminal_requester(&self) -> Option<Arc<dyn ClientTerminalRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn ClientTerminalRequester>)
    }

    fn elicitation_requester(&self) -> Option<Arc<dyn ElicitationRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn ElicitationRequester>)
    }
}

/// One inbound ACP frame, parsed in a single pass.
///
/// The previous ingress built a generic `Value`, probed it for
/// `method`/`id`, then converted it with `from_value`. This captures
/// the envelope fields directly (duplicate fields keep the last value,
/// as the old intermediate map did; unknown fields are skipped) and
/// moves `params`/`result` trees into the typed frame without a second
/// traversal. Routing and errors match the old shape exactly:
/// - no `method` + an `id` present (even `null`) is a client response;
///   a malformed response is silently ignored;
/// - anything else is a request; shape errors report the same
///   `Invalid request: ...` messages the `from_value` conversion did;
/// - syntax/EOF errors are parse errors with position kept.
enum AcpIngress {
    Request(JsonRpcRequest),
    Response(JsonRpcResponse),
    IgnoredResponse,
}

enum AcpIngressError {
    Parse(String),
    Invalid(String),
}

#[derive(Default)]
struct AcpEnvelope {
    jsonrpc: Option<Value>,
    id: Option<Value>,
    method: Option<Value>,
    params: Option<Value>,
    result: Option<Value>,
    error: Option<Value>,
}

impl<'de> serde::Deserialize<'de> for AcpEnvelope {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct EnvelopeVisitor;

        impl<'de> serde::de::Visitor<'de> for EnvelopeVisitor {
            type Value = AcpEnvelope;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a JSON-RPC envelope object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut envelope = AcpEnvelope::default();
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "jsonrpc" => envelope.jsonrpc = Some(map.next_value()?),
                        "id" => envelope.id = Some(map.next_value()?),
                        "method" => envelope.method = Some(map.next_value()?),
                        "params" => envelope.params = Some(map.next_value()?),
                        "result" => envelope.result = Some(map.next_value()?),
                        "error" => envelope.error = Some(map.next_value()?),
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(envelope)
            }
        }

        deserializer.deserialize_map(EnvelopeVisitor)
    }
}

/// serde's `invalid type` wording for a captured field value, matching
/// what `from_value::<String>` reported for the same value.
fn invalid_type(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(b) => format!("boolean `{b}`"),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                format!("integer `{i}`")
            } else if let Some(u) = n.as_u64() {
                format!("integer `{u}`")
            } else {
                format!("floating point `{}`", n.as_f64().unwrap_or_default())
            }
        }
        Value::String(text) => format!("string \"{text}\""),
        Value::Array(_) => "sequence".to_string(),
        Value::Object(_) => "map".to_string(),
    }
}

fn parse_acp_ingress(trimmed: &str) -> Result<AcpIngress, AcpIngressError> {
    // Non-object frames took the request route before and failed the
    // typed conversion; reproduce that message without a generic tree
    // for the (hot) object case.
    if !trimmed.starts_with('{') {
        return match serde_json::from_str::<Value>(trimmed) {
            Ok(value) => Err(AcpIngressError::Invalid(format!(
                "invalid type: {}, expected struct JsonRpcRequest",
                invalid_type(&value)
            ))),
            Err(e) => Err(AcpIngressError::Parse(e.to_string())),
        };
    }
    let envelope: AcpEnvelope = match serde_json::from_str(trimmed) {
        Ok(envelope) => envelope,
        Err(e) if e.is_syntax() || e.is_eof() => {
            return Err(AcpIngressError::Parse(e.to_string()));
        }
        Err(e) => {
            // Strip the position suffix `from_value` errors never had.
            let message = e.to_string();
            let message = match message.rfind(" at line ") {
                Some(idx) => message[..idx].to_string(),
                None => message,
            };
            return Err(AcpIngressError::Invalid(message));
        }
    };
    let AcpEnvelope {
        jsonrpc,
        id,
        method,
        params,
        result,
        error,
    } = envelope;

    if method.is_none() {
        if let Some(id) = id {
            // Client response: malformed shapes are silently ignored,
            // exactly as a failed `from_value::<JsonRpcResponse>` was.
            let Some(Value::String(jsonrpc)) = jsonrpc else {
                return Ok(AcpIngress::IgnoredResponse);
            };
            let error = match error {
                None | Some(Value::Null) => None,
                Some(error) => match serde_json::from_value::<JsonRpcError>(error) {
                    Ok(error) => Some(error),
                    Err(_) => return Ok(AcpIngress::IgnoredResponse),
                },
            };
            return Ok(AcpIngress::Response(JsonRpcResponse {
                jsonrpc,
                id,
                result: result.filter(|v| !v.is_null()),
                error,
            }));
        }
    }

    // Request route. Type checks run in the old map's alphabetical key
    // order (id, jsonrpc, method, params), then missing-field checks in
    // declaration order (jsonrpc, method), matching `from_value`.
    if let Some(jsonrpc) = &jsonrpc {
        if !jsonrpc.is_string() {
            return Err(AcpIngressError::Invalid(format!(
                "invalid type: {}, expected a string",
                invalid_type(jsonrpc)
            )));
        }
    }
    if let Some(method) = &method {
        if !method.is_string() {
            return Err(AcpIngressError::Invalid(format!(
                "invalid type: {}, expected a string",
                invalid_type(method)
            )));
        }
    }
    let Some(Value::String(jsonrpc)) = jsonrpc else {
        return Err(AcpIngressError::Invalid(
            "missing field `jsonrpc`".to_string(),
        ));
    };
    let Some(Value::String(method)) = method else {
        return Err(AcpIngressError::Invalid(
            "missing field `method`".to_string(),
        ));
    };
    Ok(AcpIngress::Request(JsonRpcRequest {
        jsonrpc,
        id: id.filter(|v| !v.is_null()),
        method,
        params: params.filter(|v| !v.is_null()),
    }))
}

/// Run the ACP v1 server over newline-delimited stdin/stdout (`stdout` carries strictly JSON-RPC).
pub async fn run_acp_stdio(
    config: AcpServerConfig,
    client: Arc<MuseClient>,
) -> Result<(), MusedError> {
    let _cookie_keepalive = spawn_cookie_keepalive(client.paths.clone(), client.env.clone());
    let transport = StdioAcpTransport::new();
    let sink: Arc<dyn AcpClientSink> = Arc::new(StdioSinkWrapper(Arc::clone(&transport)));
    let backend: Arc<dyn MuseBackend> = Arc::new(MuseClientBackend::new(client, config.no_wake));
    let default_mode = AcpMode::normalize(Some(&config.default_mode), AcpMode::Ask);
    let agent = Arc::new(
        MuseACPAgent::new(backend, sink, Some(default_mode))
            .with_append_prompt(config.append_prompt),
    );

    let stdin = tokio::io::stdin();
    let mut reader = BufReader::with_capacity(64 * 1024, stdin);
    let mut line = String::new();
    let mut in_flight: Vec<tokio::task::JoinHandle<()>> = Vec::new();

    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: JsonRpcRequest = match parse_acp_ingress(trimmed) {
            Ok(AcpIngress::Request(req)) => req,
            // Route client responses to pending outbound requests
            // (`session/request_permission`, `fs/*`).
            Ok(AcpIngress::Response(resp)) => {
                transport.resolve_response(resp).await;
                continue;
            }
            Ok(AcpIngress::IgnoredResponse) => continue,
            Err(AcpIngressError::Parse(e)) => {
                let err_resp = JsonRpcResponse::err(
                    Value::Null,
                    JsonRpcError::new(error_codes::PARSE_ERROR, format!("Parse error: {e}"), None),
                );
                // Priority: the reader loop must never block on a
                // full normal queue, or it cannot route client
                // responses to pending requests.
                let _ = transport.write_frame_priority(&err_resp).await;
                continue;
            }
            Err(AcpIngressError::Invalid(e)) => {
                let err_resp = JsonRpcResponse::err(
                    Value::Null,
                    JsonRpcError::new(
                        error_codes::INVALID_REQUEST,
                        format!("Invalid request: {e}"),
                        None,
                    ),
                );
                let _ = transport.write_frame_priority(&err_resp).await;
                continue;
            }
        };

        let agent_clone = Arc::clone(&agent);
        let transport_clone = Arc::clone(&transport);
        in_flight.retain(|h| !h.is_finished());
        in_flight.push(tokio::spawn(async move {
            if let Some(resp) = agent_clone.handle_rpc(req).await {
                let _ = transport_clone.write_frame(&resp).await;
            }
        }));
    }

    agent.shutdown().await;
    for h in in_flight {
        h.abort();
    }
    transport.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod ingress_tests {
    use super::*;

    fn request(raw: &str) -> JsonRpcRequest {
        match parse_acp_ingress(raw) {
            Ok(AcpIngress::Request(req)) => req,
            Ok(_) => panic!("expected request for {raw}"),
            Err(AcpIngressError::Parse(e)) => panic!("parse error for {raw}: {e}"),
            Err(AcpIngressError::Invalid(e)) => panic!("invalid for {raw}: {e}"),
        }
    }

    fn invalid(raw: &str) -> String {
        match parse_acp_ingress(raw) {
            Err(AcpIngressError::Invalid(e)) => e,
            Err(AcpIngressError::Parse(e)) => panic!("expected invalid, got parse: {e}"),
            Ok(_) => panic!("expected invalid for {raw}"),
        }
    }

    #[test]
    fn request_fields_move_and_duplicates_keep_last() {
        let req = request(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"id\":2,\"method\":\"session/prompt\",\"params\":{\"big\":[1,2,3]},\"extra\":true}",
        );
        assert_eq!(req.id, Some(json!(2)));
        assert_eq!(req.method, "session/prompt");
        assert_eq!(req.params, Some(json!({"big": [1, 2, 3]})));
        // Null id/params collapse to None, as Option fields did.
        let req = request(
            "{\"jsonrpc\":\"2.0\",\"id\":null,\"method\":\"session/cancel\",\"params\":null}",
        );
        assert_eq!(req.id, None);
        assert_eq!(req.params, None);
    }

    #[test]
    fn response_routing_matches_presence_rules() {
        // No method + id present (even null) is a response.
        match parse_acp_ingress("{\"jsonrpc\":\"2.0\",\"id\":null,\"result\":{\"ok\":true}}") {
            Ok(AcpIngress::Response(resp)) => {
                assert_eq!(resp.id, Value::Null);
                assert_eq!(resp.result, Some(json!({"ok": true})));
            }
            _ => panic!("expected response"),
        }
        // Malformed responses are silently ignored.
        for raw in [
            "{\"id\":1,\"result\":{}}",
            "{\"jsonrpc\":2,\"id\":1,\"result\":{}}",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":\"x\"}}",
        ] {
            assert!(
                matches!(parse_acp_ingress(raw), Ok(AcpIngress::IgnoredResponse)),
                "{raw}"
            );
        }
        // A method present (even with result/error) is a request.
        let req = request("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\"}");
        assert_eq!(req.method, "initialize");
    }

    #[test]
    fn shape_errors_match_from_value_messages() {
        assert_eq!(
            invalid("[1,2]"),
            "invalid type: sequence, expected struct JsonRpcRequest"
        );
        assert_eq!(
            invalid("\"hello\""),
            "invalid type: string \"hello\", expected struct JsonRpcRequest"
        );
        assert_eq!(
            invalid("{\"id\":1,\"method\":\"ping\"}"),
            "missing field `jsonrpc`"
        );
        assert_eq!(
            invalid("{\"jsonrpc\":\"2.0\",\"params\":{}}"),
            "missing field `method`"
        );
        assert_eq!(
            invalid("{\"jsonrpc\":2,\"id\":1,\"method\":\"ping\"}"),
            "invalid type: integer `2`, expected a string"
        );
        assert_eq!(
            invalid("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":7}"),
            "invalid type: integer `7`, expected a string"
        );
        // Syntax errors stay parse errors with position.
        match parse_acp_ingress("{not json") {
            Err(AcpIngressError::Parse(e)) => assert!(e.contains("at line"), "{e}"),
            _ => panic!("expected parse error"),
        }
    }
}

#[cfg(test)]
mod writer_tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};

    #[derive(Default)]
    struct GateState {
        open: bool,
        fail: bool,
        waker: Option<Waker>,
        buf: Vec<u8>,
        flushes: usize,
    }

    struct GateWriter(Arc<StdMutex<GateState>>);

    impl GateWriter {
        fn new(open: bool) -> (Self, Arc<StdMutex<GateState>>) {
            let state = Arc::new(StdMutex::new(GateState {
                open,
                ..GateState::default()
            }));
            (Self(Arc::clone(&state)), state)
        }
    }

    fn release(state: &Arc<StdMutex<GateState>>) {
        let waker = {
            let mut g = state.lock().unwrap();
            g.open = true;
            g.waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }

    impl AsyncWrite for GateWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let mut g = self.0.lock().unwrap();
            if g.fail {
                return Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "gate fail",
                )));
            }
            if !g.open {
                g.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            g.buf.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            let mut g = self.0.lock().unwrap();
            if !g.open {
                g.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            g.flushes += 1;
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn lines(state: &Arc<StdMutex<GateState>>) -> Vec<Value> {
        let g = state.lock().unwrap();
        String::from_utf8(g.buf.clone())
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    async fn wait_until(mut cond: impl FnMut() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !cond() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("condition within 5s");
    }

    #[tokio::test]
    async fn idle_frame_flushes_immediately() {
        let (writer, state) = GateWriter::new(true);
        let transport = StdioAcpTransport::with_writer(writer);
        let start = std::time::Instant::now();
        transport.write_frame(&json!({"n": 1})).await.unwrap();
        wait_until(|| !state.lock().unwrap().buf.is_empty()).await;
        assert!(start.elapsed() < Duration::from_millis(500));
        assert!(state.lock().unwrap().flushes >= 1);
        transport.shutdown().await;
    }

    #[tokio::test]
    async fn full_normal_queue_reserve_admits_client_request_and_reader_error() {
        let (writer, state) = GateWriter::new(false);
        let transport = StdioAcpTransport::with_writer(writer);
        for i in 0..ACP_WRITER_NORMAL_PERMITS {
            transport.write_frame(&json!({"n": i})).await.unwrap();
        }
        // One more normal frame blocks on the permit pool.
        let t = Arc::clone(&transport);
        let mut extra = tokio::spawn(async move { t.write_frame(&json!({"n": 9999})).await });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut extra)
                .await
                .is_err(),
            "extra normal frame must wait for a permit"
        );
        // Client request enqueues through the reserve (queue
        // capacity drops) even though every normal permit is held.
        let capacity = |t: &StdioAcpTransport| {
            t.tx.lock()
                .unwrap()
                .as_ref()
                .map(|tx| tx.capacity())
                .unwrap_or(0)
        };
        let before = capacity(&transport);
        let t = Arc::clone(&transport);
        let request = tokio::spawn(async move {
            t.send_client_request("session/request_permission", &json!({}))
                .await
        });
        wait_until(|| capacity(&transport) < before).await;
        // Reader-loop error frames also use the reserve and complete
        // enqueue without waiting for the writer.
        tokio::time::timeout(
            Duration::from_secs(2),
            transport.write_frame_priority(&json!({"error": true})),
        )
        .await
        .expect("priority enqueue must not block")
        .unwrap();

        release(&state);
        // Wait for all frames including the extra normal one.
        wait_until(|| lines(&state).len() == ACP_WRITER_NORMAL_PERMITS + 3).await;
        let frames = lines(&state);
        for (i, frame) in frames[..ACP_WRITER_NORMAL_PERMITS].iter().enumerate() {
            assert_eq!(frame["n"], json!(i), "FIFO order at {i}");
        }
        let req = &frames[ACP_WRITER_NORMAL_PERMITS];
        assert_eq!(req["method"], json!("session/request_permission"));
        assert_eq!(frames[ACP_WRITER_NORMAL_PERMITS + 1]["error"], json!(true));
        assert_eq!(frames[ACP_WRITER_NORMAL_PERMITS + 2]["n"], json!(9999));
        // Batched: far fewer flushes than frames.
        assert!(state.lock().unwrap().flushes <= 16);
        // Resolve the client request by its wire id.
        let id = req["id"].as_str().unwrap().to_string();
        transport
            .resolve_response(JsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id: Value::String(id),
                result: Some(json!({"ok": true})),
                error: None,
            })
            .await;
        assert_eq!(request.await.unwrap().unwrap(), json!({"ok": true}));
        extra.await.unwrap().unwrap();
        // Shutdown drains a queued frame; later writes fail.
        transport.write_frame(&json!({"n": 7777})).await.unwrap();
        transport.shutdown().await;
        assert_eq!(lines(&state).last().unwrap()["n"], json!(7777));
        assert!(transport.write_frame(&json!({"n": 1})).await.is_err());
    }

    #[tokio::test]
    async fn writer_failure_fails_pending_client_request() {
        let (writer, state) = GateWriter::new(true);
        state.lock().unwrap().fail = true;
        let transport = StdioAcpTransport::with_writer(writer);
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            transport.send_client_request("fs/read_text_file", &json!({})),
        )
        .await
        .expect("must not hang on writer failure");
        assert!(result.is_err());
        assert!(transport.write_frame(&json!({"n": 1})).await.is_err());
    }

    #[tokio::test]
    async fn question_goes_to_the_client_and_comes_back_answered() {
        let (writer, state) = GateWriter::new(true);
        let transport = StdioAcpTransport::with_writer(writer);
        let form = question_form(
            "sess-1",
            &[ChoiceQuestion {
                widget_id: "widget-1".to_string(),
                text: "Which drink?".to_string(),
                options: vec!["Tea".to_string(), "Coffee".to_string()],
            }],
        );
        let t = Arc::clone(&transport);
        let asked = tokio::spawn(async move { t.create_elicitation(form).await });
        wait_until(|| !lines(&state).is_empty()).await;
        let request = lines(&state).remove(0);
        assert_eq!(request["method"], json!("elicitation/create"));
        assert_eq!(request["params"]["sessionId"], json!("sess-1"));
        transport
            .resolve_response(JsonRpcResponse {
                jsonrpc: "2.0".to_string(),
                id: request["id"].clone(),
                result: Some(json!({ "action": "accept", "content": { "choice": "Tea" } })),
                error: None,
            })
            .await;
        let reply = asked.await.unwrap().unwrap();
        assert_eq!(reply.action, "accept");
        assert_eq!(reply.content.unwrap()["choice"], json!("Tea"));
    }

    #[test]
    fn preamble_digest_matches_joined_hash() {
        let cases: Vec<Vec<(&'static str, PreambleBody)>> = vec![
            vec![],
            vec![("a", PreambleBody::Static("only"))],
            vec![
                ("a", PreambleBody::Static("one")),
                ("b", PreambleBody::Shared(Arc::from("two"))),
                ("c", PreambleBody::Owned("three".to_string())),
            ],
            vec![
                ("a", PreambleBody::Owned(String::new())),
                ("b", PreambleBody::Static("x")),
            ],
        ];
        for blocks in cases {
            let joined = blocks
                .iter()
                .map(|(_, b)| b.as_str())
                .collect::<Vec<_>>()
                .join("\n\n");
            assert_eq!(preamble_digest(&blocks), fnv1a_hex(&joined));
        }
    }
}
