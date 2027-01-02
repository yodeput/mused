//! Live Muse subscription router, history-polling fallback, Sentinel egress
//! approval watcher, and Markdown attachment renderer.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::{Mutex, Semaphore};
use tokio_util::sync::CancellationToken;

use mused_core::config::{env_bool, EnvMap, MusedPaths};
use mused_core::gateway::{Subscription, SubscriptionNext};
use mused_core::media::{
    auto_download_limit, collect_turn_reply_summary, download_dest_for, download_dir_for,
    event_session_id_ref, event_text_ref, extract_history_events_owned,
    extract_transcript_text_cow, extract_widget_choices, format_size, has_turn_reply_or_streaming,
    history_max_seq, is_commentary_payload, is_main_stream_surface, latest_commentary_after,
    latest_streaming_reply, normalize_remote_path, parse_resources, payload_text_ref,
    read_download_index, record_downloaded_files, resources_maybe_present,
    widget_choices_maybe_present, ChoiceQuestion, DownloadedFileIndex, PlainTextChoiceStreamFilter,
    StreamTextDeduper, STREAM_CAPABILITIES,
};
use mused_core::usage::UsageInfo;
use mused_core::wait_reply::{ReplyWaitStep, ReplyWaiter, WaitEventStream};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::{is_service_unavailable, MusedError};

use crate::context::{extract_upstream_token_usage, is_compaction_event};
use crate::live_browser::{
    try_open_in_client_preview_panel, LiveBrowserBackend, LiveBrowserServer, TrackedBrowserTask,
};
use crate::local_fs::{ClientFsRequester, ClientTerminalRequester};
use crate::mcp_bridge::{McpCallRequest, SessionMcpBridge, ToolCallStreamFilter};
use crate::permissions::{
    PermissionAction, PermissionGate, PermissionRequest, PermissionRequester,
};
use crate::protocol::{
    ContentToolCallContent, PlanEntry, PromptSuggestion, SessionToolCallContent, SessionUpdate,
    TextContentBlock, ToolCallContent, ToolCallLocation,
};
use crate::questions::ElicitationRequester;

/// How often a prompt is retried while the Muse service is down, and the wait before each retry.
/// Most outages seen so far took 10 to 20 seconds, the longest 80.
const SERVICE_RETRIES: usize = 3;
const SERVICE_RETRY_WAIT: Duration = Duration::from_secs(60);

/// Async sink for sending ACP updates/requests back to the connected ACP client.
#[async_trait]
pub trait AcpClientSink: Send + Sync {
    async fn session_update(&self, session_id: &str, update: SessionUpdate);
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>>;
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>>;
    fn terminal_requester(&self) -> Option<Arc<dyn ClientTerminalRequester>> {
        None
    }
    fn elicitation_requester(&self) -> Option<Arc<dyn ElicitationRequester>> {
        None
    }
}

/// Async stream of decoded JSON events from Muse `chat.subscribe`.
#[async_trait]
pub trait MuseEventStream: Send {
    async fn next_event(
        &mut self,
        timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError>;
    async fn close(&mut self);
}

#[async_trait]
impl MuseEventStream for Subscription {
    async fn next_event(
        &mut self,
        timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        self.next_json(timeout).await
    }

    async fn close(&mut self) {
        Subscription::close(self);
    }
}

/// Adapter so the ACP backend's boxed event stream can drive the core
/// subscribe-and-wake reply waiter.
struct BoxedWaitEventStream(Box<dyn MuseEventStream>);

impl WaitEventStream for BoxedWaitEventStream {
    fn next_event(
        &mut self,
        timeout: Duration,
    ) -> impl std::future::Future<Output = Result<SubscriptionNext<Value>, MusedError>> + Send {
        self.0.next_event(timeout)
    }

    fn close(&mut self) -> impl std::future::Future<Output = ()> + Send {
        self.0.close()
    }
}

/// High-level backend abstraction over [`mused_core::MuseClient`] for production and tests.
#[async_trait]
pub trait MuseBackend: Send + Sync {
    async fn call_json(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError>;

    /// Shared-payload variant of [`Self::call_json`] for callers that
    /// only borrow the result (session list merge). The production
    /// backend returns the client's cached `Arc<Value>` for exact
    /// no-argument `sessions.list` instead of deep-cloning it; the
    /// default wraps the owned result.
    async fn call_json_arc(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Arc<Value>, MusedError> {
        Ok(Arc::new(
            self.call_json(method, path_params, body, query, on_waking)
                .await?,
        ))
    }

    async fn open_stream(
        &self,
        method: &str,
        body: Option<&Value>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError>;

    async fn open_subscription(
        &self,
        method: &str,
        body: Option<&Value>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError>;

    async fn download_raw(
        &self,
        remote_path: &str,
        dest: &Path,
        max_bytes: Option<u64>,
    ) -> Result<u64, MusedError>;

    async fn upload_file(
        &self,
        local_path: &Path,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError>;

    async fn upload_bytes(
        &self,
        raw: &[u8],
        filename: &str,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError>;

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError>;

    /// Whether a `vm.health` probe through this backend is guaranteed
    /// not to wake a sleeping VM (no-wake mode, or gateway already
    /// connected). Slash `/usage` only overlaps its health probe with
    /// the usage fetch when this holds; otherwise it preserves the
    /// old order (health only after usage succeeds) so a failed usage
    /// lookup never wakes the VM just to discard the result.
    fn health_probe_wont_wake(&self) -> bool {
        false
    }
    async fn check_auth(&self) -> (bool, Option<String>);
    async fn prewarm(&self) {}
    async fn login_browser(&self) -> Result<(), MusedError> {
        Err(MusedError::Auth(
            "Browser login is unavailable on this backend. Run 'mused login' in your terminal."
                .into(),
        ))
    }
    async fn wake_vm(&self) -> Result<Value, MusedError>;
    async fn vm_id(&self) -> Option<String>;

    async fn push_cwd(
        &self,
        cwd: &Path,
        store: &WorkspaceStateStore,
        force: bool,
    ) -> Result<Value, MusedError>;

    async fn sync_skills(
        &self,
        cwd: Option<&Path>,
        names: Option<&[String]>,
    ) -> Result<Value, MusedError>;

    fn paths(&self) -> &MusedPaths;
    fn env(&self) -> Option<&EnvMap>;

    fn live_browser_backend(&self) -> Option<Arc<dyn LiveBrowserBackend>> {
        None
    }
}

/// Structured outcome of a single Muse streaming/polling turn.
#[derive(Debug, Default, Clone)]
pub struct TurnResult {
    pub text: String,
    pub thought_text: String,
    pub tool_calls: Vec<McpCallRequest>,
    pub tool_call_parse_errors: Vec<String>,
    pub resources: Vec<Value>,
    pub rendered_inline_paths: HashSet<String>,
    pub suggestions: Vec<String>,
    /// Choices to ask the user about once the reply needs no more work.
    pub questions: Vec<ChoiceQuestion>,
    pub cancelled: bool,
    pub used_fallback: bool,
    pub last_stream_seq: i64,
    pub last_chat_event_seq: i64,
    pub compacted: bool,
    pub compaction_summary: Option<String>,
    pub upstream_input_tokens: Option<u64>,
    pub upstream_output_tokens: Option<u64>,
    pub upstream_context_tokens: Option<u64>,
    pub updated_title: Option<String>,
    pub last_browser_task_id: Option<String>,
    pub active_subagents: std::collections::BTreeMap<String, String>,
}

// ---------------------------------------------------------------------------
// Strict Sentinel egress approval filtering & mapping
// ---------------------------------------------------------------------------

/// Parse a trace/metadata field that arrived as a JSON string. Object
/// fields are borrowed in place by [`trace_map`]; only the string form
/// allocates, and only the parsed value (never a cloned map).
fn parse_trace_string(raw: Option<&Value>) -> Option<Value> {
    match raw {
        Some(Value::String(s)) if s.trim_start().starts_with('{') => {
            serde_json::from_str::<Value>(s).ok()
        }
        _ => None,
    }
}

fn trace_map<'a>(
    raw: Option<&'a Value>,
    owned: &'a Option<Value>,
) -> Option<&'a serde_json::Map<String, Value>> {
    match raw {
        Some(Value::Object(map)) => Some(map),
        Some(Value::String(_)) => owned.as_ref().and_then(|v| v.as_object()),
        _ => None,
    }
}

fn approval_id_cow(approval: &Value) -> Cow<'_, str> {
    for key in ["approval_id", "id"] {
        let Some(val) = approval.get(key) else {
            continue;
        };
        if let Some(s) = val.as_str() {
            let trimmed = s.trim();
            if !trimmed.is_empty() && trimmed != "null" {
                return Cow::Borrowed(trimmed);
            }
        } else {
            let rendered = val.to_string();
            let trimmed = rendered.trim();
            if !trimmed.is_empty() && trimmed != "null" {
                return Cow::Owned(trimmed.to_string());
            }
        }
    }
    Cow::Borrowed("")
}

pub fn approval_id_of(approval: &Value) -> String {
    approval_id_cow(approval).into_owned()
}

/// Strictly verify an egress approval belongs to `target_session_id`.
///
/// Approvals with missing trace/session metadata or belonging to another
/// session/thread ALWAYS return `false` so cross-session approvals never leak.
pub fn approval_matches_session(
    approval: &Value,
    target_session_id: &str,
    root_agent_id: Option<&str>,
) -> bool {
    let Some(obj) = approval.as_object() else {
        return false;
    };
    let target = target_session_id.trim();
    let target_root = root_agent_id.map(str::trim).unwrap_or("");
    if target.is_empty() && target_root.is_empty() {
        return false;
    }

    let trace_owned = parse_trace_string(obj.get("runtime_request_trace"));
    let meta_owned = parse_trace_string(obj.get("metadata"));
    let trace = trace_map(obj.get("runtime_request_trace"), &trace_owned);
    let meta = trace_map(obj.get("metadata"), &meta_owned);

    let mut has_session_candidate = false;
    let mut root_matches = false;
    for container in [trace, Some(obj), meta].into_iter().flatten() {
        for key in ["thread_id", "session_id", "chat_id"] {
            if let Some(candidate) = container
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                has_session_candidate = true;
                if !target.is_empty() && candidate == target {
                    return true;
                }
            }
        }
        if let Some(candidate) = container
            .get("root_agent_id")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if !target_root.is_empty() && candidate == target_root {
                root_matches = true;
            }
        }
    }

    // Any session candidate decides alone; the root agent is only a
    // fallback when no container carried a session/thread/chat id.
    !has_session_candidate && root_matches
}

/// Borrow the approval items out of an `egress.approvals` payload without
/// cloning them. The watcher polls this every second, usually over
/// approvals belonging to other sessions, so extraction must stay a
/// reference walk; only an approval that will actually prompt is cloned.
pub fn pending_approval_items(payload: &Value) -> &[Value] {
    if let Some(arr) = payload.as_array() {
        return arr;
    }
    if let Some(obj) = payload.as_object() {
        for key in ["approvals", "pending", "items"] {
            if let Some(arr) = obj.get(key).and_then(|v| v.as_array()) {
                return arr;
            }
        }
    }
    &[]
}

/// The approval id when `item` is a pending approval, else `None`.
pub fn pending_approval_id(item: &Value) -> Option<Cow<'_, str>> {
    if !item.is_object() {
        return None;
    }
    let status = item
        .get("status")
        .and_then(|v| v.as_str())
        .unwrap_or("pending")
        .trim();
    if !(status.is_empty() || status.eq_ignore_ascii_case("pending")) {
        return None;
    }
    let aid = approval_id_cow(item);
    if aid.is_empty() {
        None
    } else {
        Some(aid)
    }
}

pub fn extract_pending_approvals(payload: &Value) -> Vec<Value> {
    pending_approval_items(payload)
        .iter()
        .filter(|item| pending_approval_id(item).is_some())
        .cloned()
        .collect()
}

/// Per-prompt egress admission state: approvals already prompted for
/// (`seen`) and approvals already decided to belong to another session
/// (`rejected`) are skipped by id before any trace parsing, so repeated
/// polls over foreign approvals cost a hash lookup instead of a deep
/// clone plus trace/metadata parse per item per poll.
///
/// Rejecting by id is fail-closed: if an id first seen as foreign later
/// reappears claiming this session, it stays unprompted for the rest of
/// the prompt (the manual `/approve` listing does not use this filter).
#[derive(Debug, Default)]
pub struct EgressApprovalFilter {
    seen: HashSet<String>,
    rejected: HashSet<String>,
}

impl EgressApprovalFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the approval id exactly once for a pending approval that
    /// belongs to this session; `None` for non-pending, foreign,
    /// unscoped, already-prompted, or already-rejected approvals.
    pub fn admit(
        &mut self,
        item: &Value,
        target_session_id: &str,
        root_agent_id: Option<&str>,
    ) -> Option<String> {
        let aid = pending_approval_id(item)?;
        if self.seen.contains(aid.as_ref()) || self.rejected.contains(aid.as_ref()) {
            return None;
        }
        if !approval_matches_session(item, target_session_id, root_agent_id) {
            self.rejected.insert(aid.into_owned());
            return None;
        }
        let aid = aid.into_owned();
        self.seen.insert(aid.clone());
        Some(aid)
    }
}

pub fn map_egress_decision(option_id: &str) -> Value {
    match option_id.trim().to_ascii_lowercase().as_str() {
        "allow" | "allow_once" | "once" => json!({ "decision": "allow_once" }),
        "allow_session" | "session" => {
            json!({ "decision": "allow_session", "scope": "session" })
        }
        "allow_always" | "always" | "domain" => {
            json!({ "decision": "allow_always", "scope": "domain" })
        }
        "reject" | "deny" | "reject_once" | "deny_once" => json!({ "decision": "reject_once" }),
        "reject_always" | "deny_always" => {
            json!({ "decision": "reject_always", "scope": "domain" })
        }
        other => json!({
            "decision": if other.is_empty() { "reject_once" } else { other }
        }),
    }
}

pub fn format_approval_title(approval: &Value) -> String {
    let method = approval
        .get("method")
        .or_else(|| approval.get("http_method"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_uppercase())
        .unwrap_or_default();
    let url = approval
        .get("url")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("");
    let domain = approval
        .get("domain")
        .or_else(|| approval.get("host"))
        .or_else(|| approval.get("target"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("");
    let aid = approval_id_of(approval);
    let target = if !url.is_empty() {
        url.to_string()
    } else if !domain.is_empty() {
        domain.to_string()
    } else if !aid.is_empty() {
        aid
    } else {
        "network request".to_string()
    };

    if !method.is_empty() && !url.is_empty() {
        format!("Approve Muse egress: {method} {target}")
    } else {
        format!("Approve Muse egress: {target}")
    }
}

/// Session-scoped background watcher that bridges Muse Sentinel approvals to ACP
/// with deterministic teardown on prompt end or cancellation.
pub struct EgressApprovalWatcher {
    stop: CancellationToken,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl EgressApprovalWatcher {
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        backend: Arc<dyn MuseBackend>,
        sink: Arc<dyn AcpClientSink>,
        permissions: Arc<PermissionGate>,
        acp_session_id: String,
        muse_session_id: String,
        cancel: CancellationToken,
        poll_interval: Duration,
        root_agent_id: Option<String>,
    ) -> Self {
        let stop = CancellationToken::new();
        if poll_interval.is_zero() {
            return Self {
                stop,
                handle: Mutex::new(None),
            };
        }
        let stop_child = stop.clone();
        let task = tokio::spawn(async move {
            let mut approval_filter = EgressApprovalFilter::new();
            let requester = sink.permission_requester();
            while !stop_child.is_cancelled() && !cancel.is_cancelled() {
                let raw = tokio::select! {
                    biased;
                    _ = stop_child.cancelled() => break,
                    _ = cancel.cancelled() => break,
                    res = backend.call_json("egress.approvals", None, None, None, None) => res.ok(),
                };

                if let Some(payload) = raw {
                    for item in pending_approval_items(&payload) {
                        if stop_child.is_cancelled() || cancel.is_cancelled() {
                            break;
                        }
                        let Some(aid) =
                            approval_filter.admit(item, &muse_session_id, root_agent_id.as_deref())
                        else {
                            continue;
                        };
                        let title = format_approval_title(item);
                        let mut req = PermissionRequest::new(
                            &acp_session_id,
                            PermissionAction::MuseEgress,
                            title.clone(),
                        );
                        req.kind = Some("fetch".to_string());
                        req.tool_call_id = Some(format!("egress-{aid}"));
                        req.raw_input = Some(Arc::new(item.clone()));

                        // Race against both turn cancel and watcher stop.
                        let race_cancel = CancellationToken::new();
                        let rc1 = race_cancel.clone();
                        let s1 = stop_child.clone();
                        let c1 = cancel.clone();
                        let relay = tokio::spawn(async move {
                            tokio::select! {
                                _ = s1.cancelled() => rc1.cancel(),
                                _ = c1.cancelled() => rc1.cancel(),
                            }
                        });

                        let decision = permissions
                            .check(req, race_cancel, requester.as_deref())
                            .await;
                        relay.abort();

                        let Ok(dec) = decision else {
                            continue;
                        };
                        if dec.cancelled || stop_child.is_cancelled() || cancel.is_cancelled() {
                            break;
                        }
                        if dec.option_id == "unsupported" {
                            sink.session_update(
                                &acp_session_id,
                                SessionUpdate::AgentMessageChunk {
                                    content: TextContentBlock::new(format!(
                                        "\n[Muse Sentinel Approval Required] {title}\n\
                                         Approval ID: `{aid}` — run `/approve {aid} allow_once` \
                                         or `/approve {aid} reject_once`.\n"
                                    )),
                                },
                            )
                            .await;
                            continue;
                        }
                        let mut params = HashMap::new();
                        params.insert("approval_id".to_string(), aid);
                        let body = map_egress_decision(&dec.option_id);
                        let _ = tokio::select! {
                            biased;
                            _ = stop_child.cancelled() => None,
                            _ = cancel.cancelled() => None,
                            res = backend.call_json(
                                "egress.approval.decide",
                                Some(&params),
                                Some(&body),
                                None,
                                None,
                            ) => Some(res),
                        };
                    }
                }

                tokio::select! {
                    biased;
                    _ = stop_child.cancelled() => break,
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
        });
        Self {
            stop,
            handle: Mutex::new(Some(task)),
        }
    }

    /// Deterministically stop and await the watcher task so zero background tasks leak
    /// and turn teardown never stalls local MCP tool dispatch.
    pub async fn stop(&self) {
        self.stop.cancel();
        if let Some(mut handle) = self.handle.lock().await.take() {
            if tokio::time::timeout(Duration::from_millis(250), &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Inline Remote VM Image Rewriter & Structured Media Renderer
// ---------------------------------------------------------------------------

pub fn safe_leaf_filename(norm_rpath: &str) -> String {
    let candidate = norm_rpath.rsplit('/').next().unwrap_or("").trim();
    if candidate.is_empty()
        || candidate == "."
        || candidate == ".."
        || candidate.contains('/')
        || candidate.contains('\\')
        || candidate.contains('\0')
    {
        return "attachment.bin".to_string();
    }
    let mut comps = Path::new(candidate).components();
    match (comps.next(), comps.next()) {
        (Some(std::path::Component::Normal(_)), None) => candidate.to_string(),
        _ => "attachment.bin".to_string(),
    }
}

fn extract_vm_workspace_target(raw_target: &str) -> Option<&str> {
    let trimmed = raw_target.trim();
    let inner = trimmed
        .strip_prefix('<')
        .and_then(|s| s.strip_suffix('>'))
        .unwrap_or(trimmed)
        .trim();
    if inner.starts_with("sandbox://workspace/") {
        return Some(inner);
    }
    if let Some(rest) = inner.strip_prefix("/home/hatch/") {
        if rest.starts_with("workspace/") {
            return Some(rest);
        }
    }
    if inner.starts_with("workspace/") {
        return Some(inner);
    }
    None
}

pub fn sanitize_markdown_label(raw: &str) -> String {
    raw.replace(['\r', '\n'], " ")
        .replace(['[', ']'], "")
        .trim()
        .to_string()
}

pub fn leading_block_separator(emitted_visible: &str) -> &'static str {
    if emitted_visible.is_empty() || emitted_visible.ends_with("\n\n") {
        ""
    } else if emitted_visible.ends_with('\n') {
        "\n"
    } else {
        "\n\n"
    }
}

pub fn file_attachment_separator(emitted_visible: &str) -> &'static str {
    if emitted_visible.ends_with(": ") {
        ""
    } else if emitted_visible.ends_with(':') {
        " "
    } else {
        leading_block_separator(emitted_visible)
    }
}

fn is_embeddable_media_path(path: &str) -> bool {
    let lower = path.trim().to_ascii_lowercase();
    let ext = lower.rsplit('.').next().unwrap_or("");
    matches!(
        ext,
        "png"
            | "jpg"
            | "jpeg"
            | "webp"
            | "gif"
            | "svg"
            | "bmp"
            | "avif"
            | "mp4"
            | "webm"
            | "mov"
            | "mp3"
            | "wav"
            | "ogg"
            | "m4a"
    )
}

/// Max inline VM-link downloads in flight per stream filter. Links in one
/// completed chunk used to download strictly sequentially, so N images cost
/// N round trips of head-of-line delay before any later text could emit.
/// Matches [`STRUCTURED_DOWNLOAD_CONCURRENCY`]: same multiplexed gateway,
/// same stream-to-temp-file shape, same per-file size cap, so a chunk with
/// up to 32 links downloads in one wave instead of four.
pub const INLINE_DOWNLOAD_CONCURRENCY: usize = 32;
/// Max structured `auto_download` transfers in flight. This path already
/// used `join_all` unbounded, and bounding it at 8 regressed a typical
/// 20-file reply from one wave to three (20 x 300ms: ~306ms -> ~907ms).
/// 32 restores the single wave for replies up to 32 files while still
/// capping a pathological hundreds-file reply. The load is cheap to
/// overlap: downloads stream frame-by-frame to a temp file over the one
/// multiplexed gateway connection (no whole-file buffer in RAM, unlike
/// uploads), so 32 in flight is 32 streams + temp files, each still
/// subject to the per-file auto-download size cap on disk.
pub const STRUCTURED_DOWNLOAD_CONCURRENCY: usize = 32;
/// Max prompt-attachment / MCP-media uploads in flight. Each file still
/// uploads its 48KiB chunks sequentially (server cap unknown); only
/// distinct files overlap. Raised 4 -> 8: on a fail-fast prompt the
/// orphan bound (already-started uploads that may complete with no
/// remote-delete cleanup) rises with it, from 4 to 8 files.
pub const MEDIA_UPLOAD_CONCURRENCY: usize = 8;

/// One distinct file to upload through [`upload_media_bounded`].
pub struct MediaUpload {
    pub raw: Vec<u8>,
    pub filename: String,
    pub remote_path: String,
}

/// Upload distinct files concurrently under `semaphore`, returning one slot
/// per input in input order (`None` = never attempted). Each attempted file
/// calls `backend.upload_bytes` exactly once, so the backend's per-file
/// retry/idempotence behaviour is unchanged.
///
/// Callers decode (preflight) every file's base64 before calling this, so
/// a malformed later attachment errors before any upload starts.
///
/// With `fail_fast`, start registration and failure recording share one
/// gate mutex: once a failure is recorded, no queued upload can register
/// a start, so nothing new begins after the first recorded failure.
/// Uploads already registered (at most the semaphore bound, including
/// the failing one) may still complete and may include files after the
/// failing one, unlike the old sequential path. [`MuseBackend`] has no
/// remote-delete operation, so those already-uploaded files cannot be
/// cleaned up here; the orphan bound on failure is therefore the
/// semaphore bound (8 for prompt attachments), never the whole batch.
/// The caller reports the first error in input order, deterministically,
/// regardless of which upload failed first in time.
pub async fn upload_media_bounded(
    backend: &Arc<dyn MuseBackend>,
    uploads: Vec<MediaUpload>,
    semaphore: Arc<Semaphore>,
    fail_fast: bool,
) -> Vec<Option<Result<Value, MusedError>>> {
    // `true` once a failure is recorded. Locked only for the synchronous
    // check-and-register / record steps, never across an await.
    let failed = Arc::new(StdMutex::new(false));
    let futs = uploads.into_iter().map(|upload| {
        let backend = Arc::clone(backend);
        let semaphore = Arc::clone(&semaphore);
        let failed = Arc::clone(&failed);
        async move {
            // Fast path: a failure recorded before this upload even queues
            // on the semaphore skips it without consuming a permit.
            if fail_fast && *failed.lock().unwrap_or_else(|e| e.into_inner()) {
                return None;
            }
            let _permit = match semaphore.acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => {
                    return Some(Err(MusedError::Validation(
                        "media upload semaphore closed".into(),
                    )))
                }
            };
            if fail_fast {
                // Register the start under the same gate that records
                // failures: either this start precedes the first recorded
                // failure (and counts against the in-flight bound), or it
                // observes the failure and never starts. No window exists
                // where a check passes and the upload begins after a
                // failure has been recorded.
                let gate = failed.lock().unwrap_or_else(|e| e.into_inner());
                if *gate {
                    return None;
                }
                drop(gate);
            }
            let result = backend
                .upload_bytes(&upload.raw, &upload.filename, Some(&upload.remote_path))
                .await;
            if fail_fast && result.is_err() {
                *failed.lock().unwrap_or_else(|e| e.into_inner()) = true;
            }
            Some(result)
        }
    });
    futures_util::future::join_all(futs).await
}

/// One piece of a fed chunk, in original order. Completed VM links that
/// need a download become `Download` plans so every link in the chunk can
/// start downloading before the ordered output is assembled.
enum FeedSegment {
    Text(String),
    Ready(String),
    Link {
        is_image_syntax: bool,
        alt: String,
        raw_target: String,
    },
    Download(FeedDownload),
}

struct FeedDownload {
    render_bang: String,
    alt: String,
    fname: String,
    norm_remote: String,
    job: usize,
}

struct InlineDownloadJob {
    norm_remote: String,
    dest: PathBuf,
}

fn push_feed_text(segments: &mut Vec<FeedSegment>, text: &str) {
    if text.is_empty() {
        return;
    }
    if let Some(FeedSegment::Text(last)) = segments.last_mut() {
        last.push_str(text);
    } else {
        segments.push(FeedSegment::Text(text.to_string()));
    }
}

/// Incremental streaming filter that rewrites Markdown image links (`![alt](...)`)
/// AND plain Markdown links (`[label](...)`) pointing to Muse VM workspace paths
/// (`sandbox://workspace/...`, `/home/hatch/workspace/...`, or `workspace/...`,
/// optionally angle-bracketed) into local downloaded absolute paths inline.
///
/// Only holds potential partial `![...` or `[...` tokens until a newline, closing `)`,
/// or stream flush so normal prose streams without delay.
/// Resumable scan state for a held partial link token. Offsets are byte
/// positions in the held buffer; `scanned` is how far the alt/target
/// terminator search already reached with no terminator found, so the
/// next chunk only searches its own bytes instead of rescanning the
/// whole held token on every delta. There is deliberately no cap on
/// the held length: a long partial token stays held, exactly as before,
/// it just stops costing quadratic rescans and copies.
#[derive(Clone, Copy)]
enum HeldKind {
    /// Trailing `!` that may start `![` on the next chunk.
    Bang,
    /// Inside `[alt` / `![alt`: no `[`, `]`, or newline in
    /// `held[alt_start..scanned]`.
    Alt {
        image: bool,
        alt_start: usize,
        scanned: usize,
    },
    /// Complete `[alt]` / `![alt]` waiting to see if `(` follows.
    AfterBracket {
        image: bool,
        alt_start: usize,
        alt_end: usize,
    },
    /// Inside `[alt](target`: no `)` or newline in
    /// `held[target_start..scanned]`.
    Target {
        image: bool,
        alt_start: usize,
        alt_end: usize,
        target_start: usize,
        scanned: usize,
    },
}

#[derive(Clone, Copy)]
struct HeldState {
    token_start: usize,
    kind: HeldKind,
}

impl HeldState {
    fn shift(&mut self, by: usize) {
        self.token_start -= by;
        match &mut self.kind {
            HeldKind::Bang => {}
            HeldKind::Alt {
                alt_start, scanned, ..
            } => {
                *alt_start -= by;
                *scanned -= by;
            }
            HeldKind::AfterBracket {
                alt_start, alt_end, ..
            } => {
                *alt_start -= by;
                *alt_end -= by;
            }
            HeldKind::Target {
                alt_start,
                alt_end,
                target_start,
                scanned,
                ..
            } => {
                *alt_start -= by;
                *alt_end -= by;
                *target_start -= by;
                *scanned -= by;
            }
        }
    }
}

pub struct VmImageStreamFilter {
    /// Buffer retaining the held partial token at `held_state.token_start`
    /// (bytes before it were already emitted). The allocation is kept
    /// across feeds so appending a chunk never copies the held token.
    held: String,
    held_state: Option<HeldState>,
    pub rendered_inline_paths: HashSet<String>,
    downloaded_by_remote: HashMap<String, PathBuf>,
    download_dir: PathBuf,
    download_semaphore: Arc<Semaphore>,
    /// Set for history replay: per-replay index over this session's
    /// copies already on disk (link them, never download). Shared by
    /// inline-link rewriting and structured-resource rendering so a
    /// whole replay scans the buckets once, negatives included.
    replay: Option<DownloadedFileIndex>,
}

impl VmImageStreamFilter {
    pub fn new(download_dir: PathBuf) -> Self {
        Self {
            held: String::new(),
            held_state: None,
            rendered_inline_paths: HashSet::new(),
            downloaded_by_remote: HashMap::new(),
            download_dir,
            download_semaphore: Arc::new(Semaphore::new(INLINE_DOWNLOAD_CONCURRENCY)),
            replay: None,
        }
    }

    /// Filter for replaying history, where `download_root` holds every day's downloads.
    pub fn for_replay(download_root: PathBuf, muse_session_id: &str) -> Self {
        Self {
            replay: Some(DownloadedFileIndex::new(
                download_root.clone(),
                muse_session_id,
            )),
            ..Self::new(download_root)
        }
    }

    /// Fork for parallel replay prefetch: shares the download-bucket
    /// snapshot, fresh held/paths state. `None` outside replay.
    pub fn fork_for_replay(&mut self) -> Option<Self> {
        let replay = self.replay.as_mut()?.fork();
        Some(Self {
            held: String::new(),
            held_state: None,
            rendered_inline_paths: HashSet::new(),
            downloaded_by_remote: HashMap::new(),
            download_dir: self.download_dir.clone(),
            download_semaphore: Arc::clone(&self.download_semaphore),
            replay: Some(replay),
        })
    }

    /// Replay lookup for one structured resource, through the same
    /// per-replay index as inline links. `None` outside replay.
    pub fn replay_downloaded_file(&mut self, remote_path: &str, filename: &str) -> Option<PathBuf> {
        self.replay.as_mut()?.find_for_remote(remote_path, filename)
    }

    /// Feed a streamed text chunk and return safe visible text with completed
    /// VM image and `sandbox://workspace/...` link references rewritten inline.
    pub async fn feed(&mut self, chunk: &str, backend: &Arc<dyn MuseBackend>) -> String {
        if chunk.is_empty() {
            return String::new();
        }
        // Retain the held buffer allocation: appending the chunk is
        // amortized, and a still-held token is kept by moving `buf`
        // back instead of copying the token into a fresh string.
        let mut buf = std::mem::take(&mut self.held);
        let resume = self.held_state.take();
        buf.push_str(chunk);
        let buf_len = buf.len();

        let mut segments: Vec<FeedSegment> = Vec::new();
        let mut cursor = resume.map(|state| state.token_start).unwrap_or(0);
        let mut held_state: Option<HeldState> = None;

        // Token scan as a stage machine. A resumed held token enters
        // directly at its stage and searches only bytes past `scanned`;
        // fresh text enters at `General`. Each stage transition is the
        // old loop's decision for the earliest terminator, so split
        // links, nested brackets, and newline aborts behave identically.
        #[derive(Clone, Copy)]
        enum Stage {
            General,
            Held(HeldState),
        }
        let mut stage = match resume {
            Some(state) => Stage::Held(state),
            None => Stage::General,
        };
        loop {
            match stage {
                Stage::General => {
                    if cursor >= buf.len() {
                        break;
                    }
                    let rest = &buf[cursor..];
                    // `find(char)` is memchr-backed; the resume bound
                    // below is what removes the quadratic rescan.
                    let Some(rel_start) =
                        [rest.find('!'), rest.find('[')].into_iter().flatten().min()
                    else {
                        push_feed_text(&mut segments, rest);
                        break;
                    };
                    push_feed_text(&mut segments, &rest[..rel_start]);
                    let token_start = cursor + rel_start;
                    stage = if buf.as_bytes()[token_start] == b'!' {
                        Stage::Held(HeldState {
                            token_start,
                            kind: HeldKind::Bang,
                        })
                    } else {
                        Stage::Held(HeldState {
                            token_start,
                            kind: HeldKind::Alt {
                                image: false,
                                alt_start: token_start + 1,
                                scanned: token_start + 1,
                            },
                        })
                    };
                }
                Stage::Held(state) => match state.kind {
                    HeldKind::Bang => {
                        let token_start = state.token_start;
                        if token_start + 1 >= buf.len() {
                            held_state = Some(state);
                            break;
                        }
                        if buf.as_bytes()[token_start + 1] != b'[' {
                            push_feed_text(&mut segments, "!");
                            cursor = token_start + 1;
                            stage = Stage::General;
                        } else {
                            stage = Stage::Held(HeldState {
                                token_start,
                                kind: HeldKind::Alt {
                                    image: true,
                                    alt_start: token_start + 2,
                                    scanned: token_start + 2,
                                },
                            });
                        }
                    }
                    HeldKind::Alt {
                        image,
                        alt_start,
                        scanned,
                    } => {
                        let rest = &buf[scanned..];
                        let found = [rest.find('['), rest.find(']'), rest.find('\n')]
                            .into_iter()
                            .flatten()
                            .min();
                        let Some(rel) = found else {
                            held_state = Some(HeldState {
                                token_start: state.token_start,
                                kind: HeldKind::Alt {
                                    image,
                                    alt_start,
                                    scanned: buf.len(),
                                },
                            });
                            break;
                        };
                        let pos = scanned + rel;
                        if buf.as_bytes()[pos] == b']' {
                            stage = Stage::Held(HeldState {
                                token_start: state.token_start,
                                kind: HeldKind::AfterBracket {
                                    image,
                                    alt_start,
                                    alt_end: pos,
                                },
                            });
                        } else {
                            // Nested `[` or newline before `]`: emit the
                            // prefix and rescan the alt text as prose.
                            push_feed_text(&mut segments, &buf[state.token_start..alt_start]);
                            cursor = alt_start;
                            stage = Stage::General;
                        }
                    }
                    HeldKind::AfterBracket {
                        image,
                        alt_start,
                        alt_end,
                    } => {
                        if alt_end + 1 >= buf.len() {
                            held_state = Some(state);
                            break;
                        }
                        if buf.as_bytes()[alt_end + 1] != b'(' {
                            push_feed_text(&mut segments, &buf[state.token_start..alt_end + 1]);
                            cursor = alt_end + 1;
                            stage = Stage::General;
                        } else {
                            stage = Stage::Held(HeldState {
                                token_start: state.token_start,
                                kind: HeldKind::Target {
                                    image,
                                    alt_start,
                                    alt_end,
                                    target_start: alt_end + 2,
                                    scanned: alt_end + 2,
                                },
                            });
                        }
                    }
                    HeldKind::Target {
                        image,
                        alt_start,
                        alt_end,
                        target_start,
                        scanned,
                    } => {
                        let rest = &buf[scanned..];
                        let found = [rest.find(')'), rest.find('\n')]
                            .into_iter()
                            .flatten()
                            .min();
                        let Some(rel) = found else {
                            held_state = Some(HeldState {
                                token_start: state.token_start,
                                kind: HeldKind::Target {
                                    image,
                                    alt_start,
                                    alt_end,
                                    target_start,
                                    scanned: buf.len(),
                                },
                            });
                            break;
                        };
                        let pos = scanned + rel;
                        if buf.as_bytes()[pos] == b'\n' {
                            push_feed_text(&mut segments, &buf[state.token_start..target_start]);
                            cursor = target_start;
                            stage = Stage::General;
                        } else {
                            segments.push(FeedSegment::Link {
                                is_image_syntax: image,
                                alt: buf[alt_start..alt_end].to_string(),
                                raw_target: buf[target_start..pos].to_string(),
                            });
                            cursor = pos + 1;
                            stage = Stage::General;
                        }
                    }
                },
            }
        }

        if let Some(mut state) = held_state {
            // Compact the already-emitted prefix only when it dominates
            // the buffer, so the copy is charged to dead bytes and the
            // retained allocation cannot grow with the whole stream.
            let dead = state.token_start;
            if dead >= 8192 && dead >= buf.len() - dead {
                buf.drain(..dead);
                state.shift(dead);
                if buf.capacity() > 65_536 && buf.len() * 4 < buf.capacity() {
                    buf.shrink_to_fit();
                }
            }
            self.held = buf;
            self.held_state = Some(state);
        }

        // Text-only delta (the common case): no classification, download
        // bookkeeping, or assembly allocations.
        if segments
            .iter()
            .all(|segment| matches!(segment, FeedSegment::Text(_)))
        {
            if segments.len() == 1 {
                if let FeedSegment::Text(text) = segments.pop().unwrap() {
                    return text;
                }
            }
            let mut out = String::with_capacity(buf_len);
            for segment in segments {
                if let FeedSegment::Text(text) = segment {
                    out.push_str(&text);
                }
            }
            return out;
        }

        // Classify every completed link in the chunk before awaiting any
        // download, so all downloads overlap. A link split across deltas
        // only reaches this point in the feed that completes it (its target
        // may still grow before `)`), where it joins that chunk's batch.
        // Duplicate remotes share one job. Distinct remotes that resolve
        // to the same leaf get deterministic suffix destinations (and a
        // recorded remote->leaf index entry), so neither overwrites the
        // other and a reopened chat links each to its own copy.
        let mut download_index = None;
        let mut used_leaves: HashSet<String> = HashSet::new();
        let mut jobs: Vec<InlineDownloadJob> = Vec::new();
        let mut job_by_remote: HashMap<String, usize> = HashMap::new();
        let mut resolved: Vec<FeedSegment> = Vec::with_capacity(segments.len());
        for segment in segments {
            let FeedSegment::Link {
                is_image_syntax,
                alt,
                raw_target,
            } = segment
            else {
                resolved.push(segment);
                continue;
            };
            let bang = if is_image_syntax { "!" } else { "" };
            let Some(candidate) = extract_vm_workspace_target(&raw_target) else {
                resolved.push(FeedSegment::Ready(format!("{bang}[{alt}]({raw_target})")));
                continue;
            };
            let norm_remote = match normalize_remote_path(candidate) {
                Ok(p) => p,
                Err(e) => {
                    let name = if alt.trim().is_empty() {
                        candidate
                            .rsplit('/')
                            .next()
                            .filter(|s| !s.is_empty())
                            .unwrap_or("attachment")
                    } else {
                        alt.trim()
                    };
                    resolved.push(FeedSegment::Ready(format!(
                        "`{name}` (`{candidate}` \u{2014} not downloaded: {e})"
                    )));
                    continue;
                }
            };
            let render_bang = if is_image_syntax || is_embeddable_media_path(&norm_remote) {
                "!"
            } else {
                ""
            };
            if let Some(existing_local) = self.downloaded_by_remote.get(&norm_remote) {
                let existing_local = existing_local.clone();
                self.rendered_inline_paths.insert(norm_remote);
                resolved.push(FeedSegment::Ready(format!(
                    "{render_bang}[{alt}]({})",
                    existing_local.display()
                )));
                continue;
            }
            let fname = safe_leaf_filename(&norm_remote);
            if self.replay.is_some() {
                let copy = self.replay_downloaded_file(&norm_remote, &fname);
                self.rendered_inline_paths.insert(norm_remote.clone());
                resolved.push(FeedSegment::Ready(match copy {
                    Some(path) => {
                        let abs = path.canonicalize().unwrap_or(path);
                        format!("{render_bang}[{alt}]({})", abs.display())
                    }
                    None => {
                        let name = Some(alt.trim()).filter(|s| !s.is_empty()).unwrap_or(&fname);
                        format!("`{name}` (`{norm_remote}` \u{2014} not cached locally)")
                    }
                }));
                continue;
            }
            if let Some(&job) = job_by_remote.get(&norm_remote) {
                resolved.push(FeedSegment::Download(FeedDownload {
                    render_bang: render_bang.to_string(),
                    alt,
                    fname,
                    norm_remote,
                    job,
                }));
                continue;
            }
            let index =
                download_index.get_or_insert_with(|| read_download_index(&self.download_dir));
            let dest = download_dest_for(
                &self.download_dir,
                &norm_remote,
                &fname,
                index,
                &mut used_leaves,
            );
            if dest.parent() != Some(self.download_dir.as_path()) {
                self.rendered_inline_paths.insert(norm_remote.clone());
                let name = if alt.trim().is_empty() {
                    fname.as_str()
                } else {
                    alt.trim()
                };
                resolved.push(FeedSegment::Ready(format!(
                    "`{name}` (`{norm_remote}` \u{2014} not downloaded: invalid destination filename)"
                )));
                continue;
            }
            let job = jobs.len();
            job_by_remote.insert(norm_remote.clone(), job);
            jobs.push(InlineDownloadJob {
                norm_remote: norm_remote.clone(),
                dest,
            });
            resolved.push(FeedSegment::Download(FeedDownload {
                render_bang: render_bang.to_string(),
                alt,
                fname,
                norm_remote,
                job,
            }));
        }

        // Run the chunk's downloads bounded-parallel. Ordered emission still
        // waits for the slowest link in the chunk (later text cannot jump an
        // earlier pending link), but downloads overlap each other instead
        // of serializing, and the rest of the chunk is already parsed.
        let mut job_results: Vec<Option<Result<(), String>>> =
            (0..jobs.len()).map(|_| None).collect();
        if !jobs.is_empty() {
            let _ = std::fs::create_dir_all(&self.download_dir);
            let limit = auto_download_limit(backend.env());
            let mut groups: Vec<Vec<usize>> = Vec::new();
            let mut group_by_dest: HashMap<PathBuf, usize> = HashMap::new();
            for (idx, job) in jobs.iter().enumerate() {
                let group = *group_by_dest.entry(job.dest.clone()).or_insert_with(|| {
                    groups.push(Vec::new());
                    groups.len() - 1
                });
                groups[group].push(idx);
            }
            let futs = groups.into_iter().map(|group| {
                let backend = Arc::clone(backend);
                let semaphore = Arc::clone(&self.download_semaphore);
                let items: Vec<(usize, String, PathBuf)> = group
                    .into_iter()
                    .map(|idx| (idx, jobs[idx].norm_remote.clone(), jobs[idx].dest.clone()))
                    .collect();
                async move {
                    let _permit = semaphore.acquire_owned().await.ok();
                    let mut results = Vec::with_capacity(items.len());
                    for (idx, norm_remote, dest) in items {
                        let result = backend
                            .download_raw(&norm_remote, &dest, Some(limit))
                            .await
                            .map(|_| ())
                            .map_err(|e| e.to_string());
                        results.push((idx, result));
                    }
                    results
                }
            });
            for group_results in futures_util::future::join_all(futs).await {
                for (idx, result) in group_results {
                    job_results[idx] = Some(result);
                }
            }
            let recorded: Vec<(String, PathBuf)> = jobs
                .iter()
                .zip(&job_results)
                .filter(|(_, result)| matches!(result, Some(Ok(()))))
                .map(|(job, _)| (job.norm_remote.clone(), job.dest.clone()))
                .collect();
            let _ = record_downloaded_files(&self.download_dir, &recorded);
        }

        // Assemble in original segment order; failure notes keep their exact
        // position and text.
        let mut out = String::with_capacity(buf_len);
        for segment in resolved {
            match segment {
                FeedSegment::Text(text) | FeedSegment::Ready(text) => out.push_str(&text),
                FeedSegment::Link { .. } => unreachable!("links classified above"),
                FeedSegment::Download(plan) => {
                    self.rendered_inline_paths.insert(plan.norm_remote.clone());
                    match job_results[plan.job].as_ref().expect("job ran") {
                        Ok(()) => {
                            let dest = jobs[plan.job].dest.clone();
                            let abs = dest.canonicalize().unwrap_or(dest);
                            self.downloaded_by_remote
                                .insert(plan.norm_remote.clone(), abs.clone());
                            out.push_str(&format!(
                                "{}[{}]({})",
                                plan.render_bang,
                                plan.alt,
                                abs.display()
                            ));
                        }
                        Err(e) => {
                            let name = if plan.alt.trim().is_empty() {
                                plan.fname.as_str()
                            } else {
                                plan.alt.trim()
                            };
                            out.push_str(&format!(
                                "`{name}` (`{}` \u{2014} not downloaded: {e})",
                                plan.norm_remote
                            ));
                        }
                    }
                }
            }
        }
        out
    }

    /// Flush any incomplete trailing fragment at the end of a stream.
    pub fn flush(&mut self) -> String {
        let out = match self.held_state.take() {
            Some(state) => self.held[state.token_start..].to_string(),
            None => String::new(),
        };
        self.held.clear();
        out
    }
}

/// Why a file above the auto-download limit stayed on the VM, and how to fetch it anyway.
fn over_limit_reason(size: u64, limit: u64, remote_path: &str) -> String {
    format!(
        "not downloaded: {} exceeds the {} auto-download limit; run `/download {remote_path}`",
        format_size(size),
        format_size(limit)
    )
}

/// Download structured reply files into `dl_dir` concurrently (bounded by
/// [`STRUCTURED_DOWNLOAD_CONCURRENCY`]), skipping any already rendered inline.
/// Same-leaf files from different remote directories no longer race one path:
/// the first keeps the plain leaf, later ones get deterministic `-2`, `-3`,
/// ... suffixes in input order, and every success is recorded in the
/// bucket index so reopened-chat replay links each resource to its own
/// copy. Entries come back in input order with
/// `downloaded` set, plus `local_path` or the reason for the miss.
pub async fn auto_download_resources(
    backend: &Arc<dyn MuseBackend>,
    resources: &[Value],
    dl_dir: &Path,
    rendered_inline_paths: &HashSet<String>,
) -> Vec<Value> {
    let limit = auto_download_limit(backend.env());
    let _ = std::fs::create_dir_all(dl_dir);
    let semaphore = Arc::new(Semaphore::new(STRUCTURED_DOWNLOAD_CONCURRENCY));
    // Pre-assign destinations in input order, only for resources that will
    // actually attempt a download, so skipped entries never consume a leaf
    // name and colliding leaves disambiguate deterministically.
    let mut used_leaves: HashSet<String> = HashSet::new();
    let download_index = read_download_index(dl_dir);
    let mut futs = Vec::with_capacity(resources.len());
    for res in resources {
        let raw = res.get("remote_path").and_then(|v| v.as_str());
        let already_rendered = raw.is_some_and(|raw| {
            rendered_inline_paths.contains(raw)
                || normalize_remote_path(raw).is_ok_and(|p| rendered_inline_paths.contains(&p))
        });
        if already_rendered {
            continue;
        }
        let dest = raw
            .and_then(|raw| normalize_remote_path(raw).ok())
            .and_then(|remote| {
                let leaf = safe_leaf_filename(&remote);
                if dl_dir.join(&leaf).parent() != Some(dl_dir) {
                    return None;
                }
                let declared = res.get("size_bytes").and_then(|v| v.as_u64());
                if declared.is_some_and(|size| size > limit) {
                    return None;
                }
                Some(download_dest_for(
                    dl_dir,
                    &remote,
                    &leaf,
                    &download_index,
                    &mut used_leaves,
                ))
            });
        futs.push(auto_download_resource(
            backend,
            res,
            dl_dir,
            limit,
            dest,
            Arc::clone(&semaphore),
        ));
    }
    let entries = futures_util::future::join_all(futs).await;
    let recorded: Vec<(String, PathBuf)> = entries
        .iter()
        .filter(|entry| entry.get("downloaded").and_then(|v| v.as_bool()) == Some(true))
        .filter_map(|entry| {
            Some((
                entry.get("remote_path")?.as_str()?.to_string(),
                PathBuf::from(entry.get("local_path")?.as_str()?),
            ))
        })
        .collect();
    let _ = record_downloaded_files(dl_dir, &recorded);
    entries
}

async fn auto_download_resource(
    backend: &Arc<dyn MuseBackend>,
    res: &Value,
    dl_dir: &Path,
    limit: u64,
    dest_override: Option<PathBuf>,
    semaphore: Arc<Semaphore>,
) -> Value {
    let attempt = async {
        let skipped = |reason: String| ("skipped", reason);
        let raw = res
            .get("remote_path")
            .and_then(|v| v.as_str())
            .ok_or_else(|| skipped("no downloadable remote_path".into()))?;
        let remote =
            normalize_remote_path(raw).map_err(|e| skipped(format!("invalid remote_path: {e}")))?;
        let dest = dest_override.unwrap_or_else(|| dl_dir.join(safe_leaf_filename(&remote)));
        if dest.parent() != Some(dl_dir) {
            return Err(skipped("invalid destination filename".into()));
        }
        let declared = res.get("size_bytes").and_then(|v| v.as_u64());
        if let Some(size) = declared.filter(|size| *size > limit) {
            return Err(skipped(over_limit_reason(size, limit, &remote)));
        }
        let _permit = semaphore.acquire_owned().await.ok();
        let written = backend
            .download_raw(&remote, &dest, Some(limit))
            .await
            .map_err(|e| ("error", e.to_string()))?;
        Ok((dest, written))
    };
    let outcome: Result<(PathBuf, u64), (&str, String)> = attempt.await;

    let mut entry = res.clone();
    if let Some(obj) = entry.as_object_mut() {
        obj.insert("downloaded".into(), Value::Bool(outcome.is_ok()));
        match outcome {
            Ok((dest, written)) => {
                obj.insert("local_path".into(), json!(dest.display().to_string()));
                obj.insert("size_bytes".into(), json!(written));
            }
            Err((key, reason)) => {
                obj.insert(key.into(), Value::String(reason));
            }
        }
    }
    entry
}

/// Render remaining structured Muse media outputs directly inline without any
/// `**Attachments:**` wrapper or duplicate bullet links under media embeds.
pub fn render_attachments_markdown(
    resources: &[Value],
    rendered_inline_paths: &HashSet<String>,
    emitted_visible: &str,
) -> Option<String> {
    let mut lines = Vec::new();
    for res in resources {
        if let Some(raw_remote) = res.get("remote_path").and_then(|v| v.as_str()) {
            let norm =
                normalize_remote_path(raw_remote).unwrap_or_else(|_| raw_remote.trim().to_string());
            if rendered_inline_paths.contains(&norm) || rendered_inline_paths.contains(raw_remote) {
                continue;
            }
        }

        let downloaded = res
            .get("downloaded")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let local_path = res
            .get("local_path")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty());

        if !downloaded || local_path.is_none() {
            if let Some(remote_path) = res.get("remote_path").and_then(|v| v.as_str()) {
                let name = res
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or_else(|| remote_path.rsplit('/').next().unwrap_or(remote_path));
                let reason = res
                    .get("skipped")
                    .or_else(|| res.get("error"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("not downloaded");
                lines.push(format!("- `{name}` (`{remote_path}`) — {reason}"));
            }
            continue;
        }

        let lp = PathBuf::from(local_path.unwrap());
        let abs_path = lp.canonicalize().unwrap_or(lp);
        let name = res
            .get("name")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| {
                abs_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("attachment")
                    .to_string()
            });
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

        let path_str = abs_path.display().to_string();
        if matches!(kind.as_str(), "image" | "video" | "audio")
            || mime.starts_with("image/")
            || mime.starts_with("video/")
            || mime.starts_with("audio/")
        {
            lines.push(format!("![{name}]({path_str})"));
            continue;
        }

        let mut meta_parts = Vec::new();
        if !mime.is_empty() {
            meta_parts.push(mime.clone());
        }
        if let (Some(w), Some(h)) = (
            res.get("width").and_then(|v| v.as_u64()),
            res.get("height").and_then(|v| v.as_u64()),
        ) {
            if w > 0 && h > 0 {
                meta_parts.push(format!("{w}x{h}"));
            }
        }
        if let Some(sz) = res.get("size_bytes").and_then(|v| v.as_u64()) {
            meta_parts.push(format_size(sz));
        }
        let meta_suffix = if meta_parts.is_empty() {
            String::new()
        } else {
            format!(" ({})", meta_parts.join(", "))
        };
        lines.push(format!("- [{name}]({path_str}){meta_suffix}"));
    }

    if lines.is_empty() {
        None
    } else {
        let sep = if emitted_visible.is_empty() || emitted_visible.ends_with("\n\n") {
            ""
        } else if emitted_visible.ends_with('\n') {
            "\n"
        } else {
            "\n\n"
        };
        Some(format!("{sep}{}", lines.join("\n")))
    }
}

// ---------------------------------------------------------------------------
// Live Streaming Turn Runner
// ---------------------------------------------------------------------------

/// Merge harvested resources into `existing`, deduped by
/// remote_path/uri/name. `seen` is the caller's persistent key set for
/// `existing` (kept across events for the whole turn): rebuilding it from
/// `existing` on every event made harvest O(collected) per delta, which
/// is quadratic over a long stream with many attachments. The caller must
/// only mutate `existing` through this function so the set stays exact.
fn merge_resources(existing: &mut Vec<Value>, seen: &mut HashSet<String>, incoming: Vec<Value>) {
    for res in incoming {
        if let Some(key) = res
            .get("remote_path")
            .or_else(|| res.get("uri"))
            .or_else(|| res.get("name"))
            .and_then(|v| v.as_str())
        {
            if !key.is_empty() && !seen.contains(key) {
                seen.insert(key.to_string());
                existing.push(res);
            }
        }
    }
}

fn extract_delta_text(payload: &Value) -> &str {
    for key in ["delta", "text", "content", "chunk", "display_text"] {
        if let Some(s) = payload.get(key).and_then(|v| v.as_str()) {
            if !s.is_empty() {
                return s;
            }
        }
    }
    ""
}

/// Bounds for one drain-available coalesced text batch. The drain never
/// waits (zero-timeout polls only), so these caps only bound how much
/// already-available text is merged into one filter pass / ACP update
/// before the loop re-checks its tool-flush, quiesce, and turn deadlines.
const COALESCE_MAX_DELTAS: usize = 256;
const COALESCE_MAX_BYTES: usize = 64 * 1024;

/// Text that must not be merged across a delta boundary. The tool-call,
/// widget-choice, and image-link filters treat a fence / widget token /
/// image marker at the start of a chunk (or split across chunks)
/// differently from the same bytes mid-line in one concatenated chunk
/// (e.g. prose before an own-line fence is trimmed), so any delta touching
/// these markers flushes the batch and goes through the filters exactly as
/// it arrived.
fn text_has_coalesce_marker(text: &str) -> bool {
    text.contains('`') || text.contains("[[") || text.contains("![") || text.starts_with('[')
}

struct PureTextDelta<'a> {
    text: &'a str,
    outer_seq: Option<i64>,
    chat_seq: i64,
    delta_seq: i64,
}

/// Classify a drained event as a pure text delta that may be coalesced
/// into the current batch, or `None` when it must flush the batch and go
/// through the full event loop. Pure means: same message and
/// commentary/main class as the batch, no marker text, and a strict key
/// whitelist, so full processing would have had no side effects beyond
/// the seq tracking, delta dedupe, and commentary marking the drain
/// replicates — no widget/resource harvest, token usage, compaction,
/// plan, subagent, title, or tool handling can hide in the event.
fn pure_text_delta<'a>(
    ev: &'a Value,
    expect_msg_id: &str,
    expect_commentary: bool,
    muse_session_id: &str,
    baseline: i64,
    msg_is_commentary: &HashMap<String, bool>,
) -> Option<PureTextDelta<'a>> {
    const EV_KEYS: &[&str] = &["seq", "event_name", "event", "payload"];
    const PAYLOAD_KEYS: &[&str] = &[
        "session_id",
        "message_id",
        "message_seq",
        "chat_event_seq",
        "seq",
        "delta",
        "text",
        "content",
        "chunk",
        "display_text",
        "stream_lane",
        "transcript_surface",
        "message_kind",
        "public_commentary",
        "recipient",
        "channel",
        "metadata",
    ];
    const METADATA_KEYS: &[&str] = &["message_kind", "public_commentary", "recipient", "channel"];

    let obj = ev.as_object()?;
    if !obj.keys().all(|k| EV_KEYS.contains(&k.as_str())) {
        return None;
    }
    let ev_name = obj
        .get("event_name")
        .or_else(|| obj.get("event"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    if ![
        "delta.text_append",
        "delta.text",
        "delta.content",
        "delta.chunk",
    ]
    .iter()
    .any(|name| ev_name.eq_ignore_ascii_case(name))
    {
        return None;
    }
    let payload = obj.get("payload")?;
    let payload_obj = payload.as_object()?;
    if !payload_obj
        .keys()
        .all(|k| PAYLOAD_KEYS.contains(&k.as_str()))
    {
        return None;
    }
    if let Some(metadata) = payload_obj.get("metadata") {
        let metadata_obj = metadata.as_object()?;
        if !metadata_obj
            .keys()
            .all(|k| METADATA_KEYS.contains(&k.as_str()))
        {
            return None;
        }
        // A metadata message_kind naming compaction is a compaction event
        // in the full loop, not commentary text.
        if metadata_obj
            .get("message_kind")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.to_ascii_lowercase().contains("compaction"))
        {
            return None;
        }
    }
    if let Some(sid) = payload_obj
        .get("session_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !muse_session_id.is_empty() && sid != muse_session_id {
            return None;
        }
    }
    let msg_id = payload_obj
        .get("message_id")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    if msg_id != expect_msg_id {
        return None;
    }
    let message_seq = payload_obj
        .get("message_seq")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let chat_seq = payload_obj
        .get("chat_event_seq")
        .or_else(|| payload_obj.get("message_seq"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    if (message_seq > 0 && message_seq <= baseline) || (chat_seq > 0 && chat_seq <= baseline) {
        return None;
    }
    let is_commentary =
        msg_is_commentary.get(msg_id).copied().unwrap_or(false) || is_commentary_event(payload);
    if is_commentary != expect_commentary {
        return None;
    }
    if !expect_commentary && !is_main_stream_surface(payload) {
        return None;
    }
    let text = extract_delta_text(payload);
    if text.is_empty() || text_has_coalesce_marker(text) {
        return None;
    }
    Some(PureTextDelta {
        text,
        outer_seq: obj.get("seq").and_then(|v| v.as_i64()),
        chat_seq,
        delta_seq: obj
            .get("seq")
            .or_else(|| payload_obj.get("seq"))
            .and_then(|v| v.as_i64())
            .unwrap_or(0),
    })
}

/// Drain already-available consecutive pure text deltas into `batch`
/// with zero-timeout polls, stopping at the first non-text / impure /
/// duplicate event (kept in `pending_ev` for the full loop, so ordering
/// is preserved), at stream end (`pending_stream_end`), on timeout,
/// cancellation, the drain deadline, or the batch caps. Never waits:
/// spaced deltas flush immediately exactly as before.
#[allow(clippy::too_many_arguments)]
async fn drain_available_text_deltas(
    stream: &mut (dyn MuseEventStream + Send),
    batch: &mut String,
    msg_id: &str,
    commentary: bool,
    muse_session_id: &str,
    baseline: i64,
    drain_deadline: tokio::time::Instant,
    cancel: &CancellationToken,
    last_stream_seq: &mut i64,
    last_chat_event_seq: &mut i64,
    seen_delta_seqs: &mut HashMap<String, HashSet<i64>>,
    msg_is_commentary: &mut HashMap<String, bool>,
    msg_streamed_thought: &mut HashMap<String, bool>,
    pending_ev: &mut Option<Value>,
    pending_stream_end: &mut bool,
) {
    if text_has_coalesce_marker(batch) || batch.len() >= COALESCE_MAX_BYTES {
        return;
    }
    let mut drained = 0usize;
    loop {
        if drained >= COALESCE_MAX_DELTAS
            || batch.len() >= COALESCE_MAX_BYTES
            || cancel.is_cancelled()
        {
            return;
        }
        if drained % 64 == 0 && tokio::time::Instant::now() >= drain_deadline {
            return;
        }
        let ev = match stream.next_event(Duration::ZERO).await {
            Ok(SubscriptionNext::Timeout) => return,
            Ok(SubscriptionNext::Eof) | Err(_) => {
                *pending_stream_end = true;
                return;
            }
            Ok(SubscriptionNext::Item(ev)) => ev,
        };
        let Some(pure) = pure_text_delta(
            &ev,
            msg_id,
            commentary,
            muse_session_id,
            baseline,
            msg_is_commentary,
        ) else {
            *pending_ev = Some(ev);
            return;
        };
        if batch.len() + pure.text.len() > COALESCE_MAX_BYTES {
            *pending_ev = Some(ev);
            return;
        }
        // Duplicate deltas still harvest in the full loop before being
        // dropped, so they flush instead of coalescing.
        if !msg_id.is_empty() && pure.delta_seq > 0 {
            match seen_delta_seqs.get_mut(msg_id) {
                Some(seen) => {
                    if seen.contains(&pure.delta_seq) {
                        *pending_ev = Some(ev);
                        return;
                    }
                    seen.insert(pure.delta_seq);
                }
                None => {
                    seen_delta_seqs.insert(msg_id.to_string(), HashSet::from([pure.delta_seq]));
                }
            }
        }
        if let Some(outer_seq) = pure.outer_seq {
            if outer_seq > *last_stream_seq {
                *last_stream_seq = outer_seq;
            }
        }
        if pure.chat_seq > *last_chat_event_seq {
            *last_chat_event_seq = pure.chat_seq;
        }
        if commentary && !msg_id.is_empty() {
            if !msg_is_commentary.contains_key(msg_id) {
                msg_is_commentary.insert(msg_id.to_string(), true);
            }
            if !msg_streamed_thought.contains_key(msg_id) {
                msg_streamed_thought.insert(msg_id.to_string(), true);
            }
        }
        batch.push_str(pure.text);
        drained += 1;
    }
}

fn tool_id_from_payload(payload: &Value) -> String {
    for key in [
        "tool_call_id",
        "call_id",
        "id",
        "invocation_id",
        "message_id",
    ] {
        if let Some(v) = payload.get(key) {
            let s = v
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| v.to_string());
            let trimmed = s.trim();
            if !trimmed.is_empty() && trimmed != "null" {
                return trimmed.to_string();
            }
        }
    }
    "muse-tool".to_string()
}

fn tool_name_from_payload(payload: &Value) -> Option<String> {
    for key in ["tool_name", "tool", "name", "tool_type"] {
        if let Some(s) = payload
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_string());
        }
    }
    None
}

fn tool_title_from_payload(payload: &Value) -> String {
    for key in ["title", "detail", "name", "tool", "tool_name", "tool_type"] {
        if let Some(s) = payload
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return s.to_string();
        }
    }
    "Muse tool".to_string()
}

/// Infer standard ACP tool-call `kind` (`read`, `edit`, `delete`, `move`, `search`,
/// `execute`, `think`, `fetch`, `other`) from a Muse VM tool payload.
pub fn infer_vm_tool_kind(payload: &Value) -> &'static str {
    let mut name_parts = Vec::new();
    for key in ["tool_name", "tool", "name", "tool_type", "title", "kind"] {
        if let Some(s) = payload
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            name_parts.push(s.to_ascii_lowercase());
        }
    }
    let combined = name_parts.join(" ");
    if combined.is_empty() {
        return "other";
    }
    if combined.contains("delete")
        || combined.contains("remove")
        || combined.contains("unlink")
        || combined.contains("fs.delete")
    {
        return "delete";
    }
    if combined.contains("rename") || combined.contains("move") || combined.contains("fs.rename") {
        return "move";
    }
    if combined.contains("edit")
        || combined.contains("write")
        || combined.contains("patch")
        || combined.contains("str_replace")
        || combined.contains("create_file")
        || combined.contains("fs.write")
    {
        return "edit";
    }
    if combined.contains("search")
        || combined.contains("grep")
        || combined.contains("find")
        || combined.contains("glob")
        || combined.contains("list_dir")
        || combined.contains("list_files")
        || combined.contains("fs.list")
        || combined.contains("fs.search")
    {
        return "search";
    }
    if combined.contains("read")
        || combined.contains("view")
        || combined.contains("inspect")
        || combined.contains("cat")
        || combined.contains("fs.read")
        || combined.contains("fs.stat")
    {
        return "read";
    }
    if combined.contains("bash")
        || combined.contains("shell")
        || combined.contains("exec")
        || combined.contains("terminal")
        || combined.contains("command")
        || combined.contains("python")
        || combined.contains("run_")
        || combined.contains("code_interpreter")
    {
        return "execute";
    }
    if combined.contains("browser")
        || combined.contains("fetch")
        || combined.contains("http")
        || combined.contains("web")
        || combined.contains("curl")
        || combined.contains("navigate")
        || combined.contains("screenshot")
        || combined.contains("url")
    {
        return "fetch";
    }
    if combined.contains("think")
        || combined.contains("reason")
        || combined.contains("plan")
        || combined.contains("todo")
    {
        return "think";
    }
    "other"
}

/// Resolve a Muse VM workspace path (e.g. `/home/hatch/workspace/src/main.rs`,
/// `workspace/src/main.rs`, or `sandbox://workspace/src/main.rs`) to a confined local file
/// inside `cwd` if it exists on disk, so clicking the tool card opens the real local file in
/// the ACP client's Files side panel.
fn map_vm_path_to_local_cwd(raw_path: &str, cwd: Option<&Path>) -> String {
    let Some(base) = cwd else {
        return raw_path.to_string();
    };
    let trimmed = raw_path.trim();
    let stripped_scheme = trimmed
        .strip_prefix("sandbox://")
        .or_else(|| trimmed.strip_prefix("file://"))
        .unwrap_or(trimmed);
    let rel = stripped_scheme
        .strip_prefix("/home/hatch/workspace/")
        .or_else(|| stripped_scheme.strip_prefix("/workspace/"))
        .or_else(|| stripped_scheme.strip_prefix("workspace/"))
        .or_else(|| stripped_scheme.strip_prefix("./"));
    let Some(rel) = rel else {
        return raw_path.to_string();
    };
    if rel.is_empty()
        || rel.contains('\0')
        || rel.contains('\\')
        || rel.starts_with('/')
        || rel.split('/').any(|seg| seg == "..")
    {
        return raw_path.to_string();
    }
    let Ok(base_canon) = base.canonicalize() else {
        return raw_path.to_string();
    };
    let candidate = base_canon.join(rel);
    if let Ok(cand_canon) = candidate.canonicalize() {
        if cand_canon.starts_with(&base_canon) && cand_canon.is_file() {
            return cand_canon.display().to_string();
        }
    }
    raw_path.to_string()
}

/// Extract ACP `ToolCallLocation` entries from Muse VM tool input/arguments when present.
pub fn extract_vm_tool_locations(payload: &Value) -> Option<Vec<ToolCallLocation>> {
    extract_vm_tool_locations_with_cwd(payload, None)
}

/// Extract ACP `ToolCallLocation` entries, mapping VM `workspace/...` paths to local `cwd`
/// files when they exist inside `cwd`.
pub fn extract_vm_tool_locations_with_cwd(
    payload: &Value,
    cwd: Option<&Path>,
) -> Option<Vec<ToolCallLocation>> {
    let mut locs = Vec::new();
    let containers = [
        Some(payload),
        payload.get("input"),
        payload.get("arguments"),
        payload.get("args"),
        payload.get("params"),
    ];
    for obj in containers.into_iter().flatten() {
        for key in ["path", "file_path", "filePath", "target_path", "file"] {
            if let Some(p) = obj
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let resolved = map_vm_path_to_local_cwd(p, cwd);
                let line = obj
                    .get("line")
                    .or_else(|| obj.get("start_line"))
                    .or_else(|| obj.get("startLine"))
                    .and_then(|v| v.as_u64())
                    .map(|n| n as usize);
                if !locs.iter().any(|l: &ToolCallLocation| l.path == resolved) {
                    locs.push(ToolCallLocation {
                        path: resolved,
                        line,
                    });
                }
            }
        }
    }
    if locs.is_empty() {
        None
    } else {
        Some(locs)
    }
}

fn eq_any_ignore_case(raw: &str, names: &[&str]) -> bool {
    let raw = raw.trim();
    names.iter().any(|n| raw.eq_ignore_ascii_case(n))
}

fn normalize_plan_status(raw: &str) -> &'static str {
    if eq_any_ignore_case(raw, &["completed", "done", "finished", "passed", "success"]) {
        "completed"
    } else if eq_any_ignore_case(
        raw,
        &["in_progress", "in-progress", "running", "active", "working"],
    ) {
        "in_progress"
    } else {
        "pending"
    }
}

fn normalize_plan_priority(raw: &str) -> &'static str {
    if eq_any_ignore_case(raw, &["high", "critical", "p0", "p1"]) {
        "high"
    } else if eq_any_ignore_case(raw, &["low", "minor", "p3"]) {
        "low"
    } else {
        "medium"
    }
}

/// Structured ACP plan update supporting multi-plan IDs, titles, and incremental operations
/// (`replace`, `upsert`, `clear`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanUpdate {
    pub entries: Arc<[PlanEntry]>,
    pub plan_id: Option<String>,
    pub title: Option<String>,
    pub operation: Option<String>,
}

/// Extract structured ACP [`PlanUpdate`] (entries + optional `plan_id`/`title`/`operation`)
/// from Muse plan/todo events or plan tool payloads.
pub fn extract_plan_update(ev_name: &str, payload: &Value) -> Option<PlanUpdate> {
    let tool_name = payload
        .get("tool_name")
        .or_else(|| payload.get("tool"))
        .or_else(|| payload.get("name"))
        .and_then(|v| v.as_str())
        .unwrap_or("");

    let is_plan_event = eq_any_ignore_case(
        ev_name,
        &[
            "plan.updated",
            "plan.update",
            "plan.cleared",
            "plan.clear",
            "delta.plan",
            "todo.updated",
            "todos.updated",
            "task.plan",
        ],
    ) || eq_any_ignore_case(
        tool_name,
        &[
            "update_plan",
            "write_todos",
            "todo_write",
            "todowrite",
            "plan_update",
            "set_plan",
            "clear_plan",
        ],
    );
    if !is_plan_event {
        return None;
    }

    let containers = [
        Some(payload),
        payload.get("data"),
        payload.get("plan"),
        payload.get("input"),
        payload.get("arguments"),
        payload.get("output"),
        payload.get("result"),
    ];
    let mut plan_id: Option<String> = None;
    let mut title: Option<String> = None;
    let mut operation: Option<String> =
        if eq_any_ignore_case(ev_name, &["plan.cleared", "plan.clear"])
            || tool_name.trim().eq_ignore_ascii_case("clear_plan")
        {
            Some("clear".to_string())
        } else {
            None
        };

    for container in containers.iter().flatten() {
        if plan_id.is_none() {
            plan_id = container
                .get("plan_id")
                .or_else(|| container.get("planId"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }
        if title.is_none() {
            title = container
                .get("plan_title")
                .or_else(|| container.get("planTitle"))
                .or_else(|| {
                    // Only treat `title` as plan title when the container is a plan object,
                    // not a generic tool wrapper.
                    if container.get("entries").is_some()
                        || container.get("steps").is_some()
                        || container.get("todos").is_some()
                        || container.get("operation").is_some()
                    {
                        container.get("title")
                    } else {
                        None
                    }
                })
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }
        if operation.is_none() {
            operation = container
                .get("operation")
                .or_else(|| container.get("op"))
                .and_then(|v| v.as_str())
                .and_then(|s| {
                    ["replace", "upsert", "clear"]
                        .into_iter()
                        .find(|op| s.trim().eq_ignore_ascii_case(op))
                })
                .map(str::to_string);
        }
    }

    for container in containers.into_iter().flatten() {
        let arr = container
            .as_array()
            .or_else(|| container.get("entries").and_then(|v| v.as_array()))
            .or_else(|| container.get("todos").and_then(|v| v.as_array()))
            .or_else(|| container.get("steps").and_then(|v| v.as_array()))
            .or_else(|| container.get("items").and_then(|v| v.as_array()))
            .or_else(|| container.get("tasks").and_then(|v| v.as_array()));
        let Some(items) = arr else {
            continue;
        };
        let mut entries = Vec::new();
        for item in items {
            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                entries.push(PlanEntry {
                    content: s.to_string(),
                    priority: "medium".to_string(),
                    status: "pending".to_string(),
                });
                continue;
            }
            let Some(obj) = item.as_object() else {
                continue;
            };
            let content = obj
                .get("content")
                .or_else(|| obj.get("title"))
                .or_else(|| obj.get("step"))
                .or_else(|| obj.get("text"))
                .or_else(|| obj.get("description"))
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let Some(content) = content else {
                continue;
            };
            let status = obj
                .get("status")
                .or_else(|| obj.get("state"))
                .and_then(|v| v.as_str())
                .map(normalize_plan_status)
                .unwrap_or_else(|| {
                    if obj.get("completed").and_then(|v| v.as_bool()) == Some(true)
                        || obj.get("done").and_then(|v| v.as_bool()) == Some(true)
                    {
                        "completed"
                    } else {
                        "pending"
                    }
                });
            let priority = obj
                .get("priority")
                .and_then(|v| v.as_str())
                .map(normalize_plan_priority)
                .unwrap_or("medium");
            entries.push(PlanEntry {
                content: content.to_string(),
                priority: priority.to_string(),
                status: status.to_string(),
            });
        }
        if !entries.is_empty() || operation.as_deref() == Some("clear") {
            return Some(PlanUpdate {
                entries: entries.into(),
                plan_id,
                title,
                operation,
            });
        }
    }
    if operation.as_deref() == Some("clear") {
        return Some(PlanUpdate {
            entries: Arc::from(Vec::new()),
            plan_id,
            title,
            operation,
        });
    }
    None
}

/// Extract structured ACP [`PlanEntry`] items from Muse plan/todo events or plan tool payloads.
pub fn extract_plan_entries(ev_name: &str, payload: &Value) -> Option<Arc<[PlanEntry]>> {
    extract_plan_update(ev_name, payload).map(|p| p.entries)
}

fn merge_plan_entries(existing: &Arc<[PlanEntry]>, incoming: &[PlanEntry]) -> Arc<[PlanEntry]> {
    // Duplicate upsert (the common harvest case): every incoming entry
    // already matches its slot, so the merged plan is the existing Arc.
    let unchanged = incoming.iter().all(|item| {
        existing.iter().any(|e| {
            e.content.eq_ignore_ascii_case(&item.content)
                && e.status == item.status
                && e.priority == item.priority
        })
    });
    if unchanged {
        return Arc::clone(existing);
    }
    let mut merged = existing.to_vec();
    for item in incoming {
        if let Some(slot) = merged
            .iter_mut()
            .find(|e| e.content.eq_ignore_ascii_case(&item.content))
        {
            slot.status = item.status.clone();
            slot.priority = item.priority.clone();
        } else {
            merged.push(item.clone());
        }
    }
    merged.into()
}

fn subagent_child_session_id(parent_acp_sid: &str, card_id: &str) -> String {
    format!("{parent_acp_sid}::{card_id}")
}

fn subagent_card_id(payload: &Value) -> String {
    for key in ["subagent_id", "agent_id", "child_agent_id", "task_id", "id"] {
        if let Some(s) = payload
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return format!("subagent-{s}");
        }
    }
    "subagent-default".to_string()
}

fn subagent_card_title(payload: &Value) -> String {
    for key in ["title", "name", "role", "label", "task", "description"] {
        if let Some(s) = payload
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return format!("Subagent: {s}");
        }
    }
    "Muse Subagent".to_string()
}

fn extract_updated_session_title(payload: &Value) -> Option<String> {
    let raw = payload
        .get("title")
        .or_else(|| payload.get("session").and_then(|s| s.get("title")))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    if eq_any_ignore_case(
        raw,
        &["new chat", "untitled", "untitled chat", "new session"],
    ) {
        return None;
    }
    Some(raw.to_string())
}

/// One-pass classification of a `delta.*` event for the streaming preamble.
///
/// Spaced deltas (one flush per delta) used to pay every preamble harvest:
/// token-usage probes, compaction checks, plan extraction, the recursive
/// widget walk, resource probes, and subagent-count probes, plus an owned
/// session-id allocation. This scan walks the top-level keys of the event
/// and payload exactly once and records, per harvest, whether it *can*
/// find anything (necessary conditions derived from each extractor), along
/// with the borrowed session id and seq values the loop needs. A harvest
/// whose flag is set runs exactly as before, so payloads carrying
/// usage/compaction/plan/widget/resource/subagent keys on `delta.*` names
/// are still harvested identically; only provably-empty harvests are
/// skipped. Non-delta events (and `delta.presentation`, whose resource
/// fallback differs) return `None` and keep the original path.
struct DeltaPreamble<'a> {
    usage: bool,
    compaction: bool,
    plan: bool,
    widget: bool,
    resources: bool,
    subagent: bool,
    session_id: Option<&'a str>,
    outer_seq: Option<i64>,
    chat_seq: i64,
}

fn scan_delta_preamble<'a>(
    ev: &'a Value,
    payload: &'a Value,
    low_ev: &str,
) -> Option<DeltaPreamble<'a>> {
    if !low_ev.starts_with("delta.") || low_ev == "delta.presentation" {
        return None;
    }
    let ev_obj = ev.as_object()?;
    let payload_obj = payload.as_object()?;
    let mut scan = DeltaPreamble {
        usage: false,
        compaction: low_ev.contains("compaction") || low_ev == "context.compacted",
        plan: low_ev == "delta.plan",
        widget: false,
        resources: false,
        subagent: matches!(
            low_ev,
            "subagent.started"
                | "delta.subagent_start"
                | "subagent.start"
                | "subagent.completed"
                | "subagent.failed"
                | "subagent.cancelled"
                | "delta.subagent_done"
                | "delta.subagent_end"
        ),
        session_id: None,
        outer_seq: None,
        chat_seq: 0,
    };
    fn non_empty(v: &Value) -> Option<&str> {
        v.as_str().map(str::trim).filter(|s| !s.is_empty())
    }
    let mut payload_sid: [Option<&str>; 3] = [None; 3];
    let mut top_sid: [Option<&str>; 3] = [None; 3];
    let mut has_context = false;
    let mut chat_event_seq: Option<Option<i64>> = None;
    let mut message_seq: Option<Option<i64>> = None;
    for (is_payload, obj) in [(false, ev_obj), (true, payload_obj)] {
        for (key, value) in obj {
            match key.as_str() {
                "seq" if !is_payload => scan.outer_seq = value.as_i64(),
                "chat_event_seq" if is_payload => chat_event_seq = Some(value.as_i64()),
                "message_seq" if is_payload => message_seq = Some(value.as_i64()),
                "session_id" | "chat_id" | "thread_id" => {
                    let slot = match key.as_str() {
                        "session_id" => 0,
                        "chat_id" => 1,
                        _ => 2,
                    };
                    if is_payload {
                        payload_sid[slot] = non_empty(value);
                    } else {
                        top_sid[slot] = non_empty(value);
                    }
                }
                "chat_context" | "task_context" | "session" if is_payload => {
                    has_context = true;
                    scan.widget = true;
                    if key == "session" {
                        scan.subagent = true;
                    }
                }
                "data" if is_payload => {
                    has_context = true;
                    scan.widget = true;
                    scan.resources = true;
                }
                "usage" | "token_usage" | "tokenUsage" | "metrics" => {
                    scan.usage = true;
                    if is_payload {
                        scan.widget = true;
                    }
                }
                "metadata" => {
                    scan.usage = true;
                    scan.compaction = true;
                    if is_payload {
                        scan.widget = true;
                        scan.subagent = true;
                    }
                }
                "compaction" | "kind" => scan.compaction = true,
                "input_tokens"
                | "inputTokens"
                | "prompt_tokens"
                | "promptTokens"
                | "output_tokens"
                | "outputTokens"
                | "completion_tokens"
                | "completionTokens"
                | "context_tokens"
                | "contextTokens"
                | "used_tokens"
                | "usedTokens"
                | "context_used_tokens"
                | "total_tokens"
                | "totalTokens" => scan.usage = true,
                "resources" => {
                    scan.resources = true;
                    if is_payload {
                        scan.widget = true;
                    }
                }
                "image_path" if is_payload => scan.resources = true,
                "active_subagent_count" if is_payload => scan.subagent = true,
                "tool_name" | "tool" | "name" if is_payload => scan.plan = true,
                "options" | "choices" if is_payload => scan.widget = true,
                _ => {}
            }
            if is_payload {
                // Nested objects/arrays under any payload key can carry
                // options/choices (or JSON strings) at any depth the
                // extractor walks; JSON-looking strings are parsed by it.
                match value {
                    Value::Object(_) | Value::Array(_) => scan.widget = true,
                    Value::String(text) => {
                        let trimmed = text.trim();
                        if (trimmed.starts_with('{') || trimmed.starts_with('['))
                            && trimmed.len() <= 65536
                        {
                            scan.widget = true;
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    scan.chat_seq = chat_event_seq.or(message_seq).flatten().unwrap_or(0);
    scan.session_id = payload_sid.into_iter().flatten().next().or_else(|| {
        if has_context {
            event_session_id_ref(ev)
        } else {
            top_sid.into_iter().flatten().next()
        }
    });
    Some(scan)
}

fn extract_subagent_count(ev_name: &str, payload: &Value, current: usize) -> usize {
    for container in [
        Some(payload),
        payload.get("session"),
        payload.get("metadata"),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(n) = container
            .get("active_subagent_count")
            .and_then(|v| v.as_u64())
        {
            return n as usize;
        }
    }
    if eq_any_ignore_case(
        ev_name,
        &["subagent.started", "delta.subagent_start", "subagent.start"],
    ) {
        current + 1
    } else if eq_any_ignore_case(
        ev_name,
        &[
            "subagent.completed",
            "subagent.failed",
            "subagent.cancelled",
            "delta.subagent_done",
            "delta.subagent_end",
        ],
    ) {
        current.saturating_sub(1)
    } else {
        current
    }
}

fn is_commentary_event(payload: &Value) -> bool {
    if is_commentary_payload(payload) {
        return true;
    }
    let check_obj = |obj: &serde_json::Map<String, Value>| -> bool {
        if obj.get("public_commentary").and_then(|v| v.as_bool()) == Some(true) {
            return true;
        }
        if obj
            .get("message_kind")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("commentary"))
        {
            return true;
        }
        if obj
            .get("recipient")
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("commentary"))
        {
            return true;
        }
        false
    };
    if let Some(obj) = payload.as_object() {
        if check_obj(obj) {
            return true;
        }
        if let Some(meta) = obj.get("metadata").and_then(|v| v.as_object()) {
            if check_obj(meta) {
                return true;
            }
        }
    }
    false
}

fn post_subagent_grace_period(env: Option<&EnvMap>) -> Duration {
    let raw = env
        .and_then(|e| e.get("MUSED_POST_SUBAGENT_GRACE_MS").cloned())
        .or_else(|| std::env::var("MUSED_POST_SUBAGENT_GRACE_MS").ok());
    if let Some(val) = raw {
        if let Ok(ms) = val.trim().parse::<u64>() {
            return Duration::from_millis(ms);
        }
    }
    Duration::from_secs(12)
}

fn tool_call_dispatch_debounce(env: Option<&EnvMap>) -> Duration {
    let raw = env
        .and_then(|e| e.get("MUSED_TOOL_CALL_DISPATCH_DEBOUNCE_MS").cloned())
        .or_else(|| std::env::var("MUSED_TOOL_CALL_DISPATCH_DEBOUNCE_MS").ok());
    if let Some(val) = raw {
        if let Ok(ms) = val.trim().parse::<u64>() {
            return Duration::from_millis(ms);
        }
    }
    Duration::from_millis(400)
}

fn browser_task_is_terminal(payload: &Value) -> bool {
    let st = payload
        .get("data")
        .and_then(|d| d.get("display_state").or_else(|| d.get("status")))
        .or_else(|| payload.get("status"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    matches!(
        st.as_str(),
        "completed" | "failed" | "cancelled" | "canceled" | "errored" | "error" | "stopped"
    )
}

/// Outcome of the missed-proactive catch-up that runs overlapped with
/// `chat.subscribe` and joins before the prompt is dispatched.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProactiveCatchUp {
    /// Highest chat_event_seq the catch-up delivered past (or the
    /// `after_seq` it started from when nothing was missed).
    pub caught_up_seq: i64,
    /// Highest seq present in the fetched history window, when a fetch
    /// succeeded and the window was non-empty. This is the only usable
    /// chat-space baseline when the tracked chat seq was unknown and the
    /// catch-up started from a legacy stream seq.
    pub history_max_seq: Option<i64>,
    /// Whether the history fetch succeeded at all.
    pub fetched: bool,
}

pub type ProactiveCatchUpHandle = tokio::task::JoinHandle<ProactiveCatchUp>;

/// In-flight backend `chat.cancel` for a preempted turn, spawned when a
/// steering prompt registers. Prompt preparation overlaps it; it is
/// joined (3s cap, as before) immediately before the new steering
/// `chat.stream` dispatch so the old cancel can never abort the new
/// turn, and on every early exit so it is never silently detached.
pub type SteeringCancelHandle = tokio::task::JoinHandle<()>;

pub async fn join_steering_cancel(handle: Option<SteeringCancelHandle>) {
    if let Some(handle) = handle {
        let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
    }
}

/// Join every pending steering cancel (registry entries plus the
/// current turn's), each with the same 3s cap. They run concurrently
/// already; joining is concurrent too.
pub async fn join_steering_cancels(handles: Vec<SteeringCancelHandle>) {
    futures_util::future::join_all(handles.into_iter().map(|handle| async move {
        let _ = tokio::time::timeout(Duration::from_secs(3), handle).await;
    }))
    .await;
}

pub struct TurnParams {
    pub acp_session_id: String,
    pub muse_session_id: String,
    pub message: String,
    pub client_supports_prompt_suggestions: bool,
    pub client_supports_form_elicitation: bool,
    pub client_supports_subagents: bool,
    pub download_dir: Option<PathBuf>,
    pub egress_poll_interval: Duration,
    pub history_poll_interval: Duration,
    pub turn_timeout: Duration,
    pub root_agent_id: Option<String>,
    pub after_stream_seq: i64,
    /// Tracked `last_chat_event_seq` for this session; 0 means unknown,
    /// in which case the baseline is fetched from `chat.history`.
    pub after_chat_event_seq: i64,
    /// Missed-proactive catch-up already running (first round only);
    /// overlapped with subscribe and joined before dispatch.
    pub proactive: Option<ProactiveCatchUpHandle>,
    /// Steering `chat.cancel`s for preempted turns (first round only):
    /// the current turn's plus any left in the session pending-cancel
    /// registry by slash/error exits. Joined just before dispatch,
    /// after all other preparation, so no old cancel can abort the
    /// new turn.
    pub steering_cancels: Vec<SteeringCancelHandle>,
    pub cwd: Option<PathBuf>,
    pub live_browser: Option<Arc<LiveBrowserServer>>,
    pub mcp_bridge: Option<Arc<SessionMcpBridge>>,
}

/// Send a prompt to Muse and stream live delta updates (with automatic polling fallback,
/// Sentinel approval watcher, suggestion chips, and attachment downloads).
fn event_timestamp_ms(ev: &Value, payload: &Value) -> Option<i64> {
    for src in [ev, payload] {
        for key in ["occurred_at_ms", "timestamp_ms", "created_at_ms"] {
            if let Some(ts) = src.get(key).and_then(|v| v.as_i64()) {
                if ts > 0 {
                    return Some(ts);
                }
            }
        }
    }
    None
}

/// Paces one turn's attempts to reach Muse while its service restarts.
struct ServiceRetry<'a> {
    retries: usize,
    sink: &'a dyn AcpClientSink,
    acp_session_id: &'a str,
    cancel: &'a CancellationToken,
}

impl ServiceRetry<'_> {
    fn started(&self) -> bool {
        self.retries > 0
    }

    /// Tell the user in the chat itself, because clients may hide thoughts.
    async fn notify(&self, notice: &str) {
        self.sink
            .session_update(
                self.acp_session_id,
                SessionUpdate::AgentMessageChunk {
                    content: TextContentBlock::new(format!("> {notice}\n\n")),
                },
            )
            .await;
    }

    /// Announce the next retry and wait for it. Returns `false` once it is time to give up.
    async fn pause(&mut self) -> bool {
        if self.retries == SERVICE_RETRIES {
            return false;
        }
        self.retries += 1;
        self.notify(&format!(
            "Muse is not available, retry {}/{SERVICE_RETRIES} in {} seconds",
            self.retries,
            SERVICE_RETRY_WAIT.as_secs()
        ))
        .await;
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => false,
            _ = tokio::time::sleep(SERVICE_RETRY_WAIT) => true,
        }
    }
}

/// Whether Muse stored `message` after `baseline`, or `None` if it cannot tell right now.
async fn prompt_was_stored(
    backend: &dyn MuseBackend,
    muse_session_id: &str,
    baseline: i64,
    message: &str,
) -> Option<bool> {
    let query = [
        ("session_id".to_string(), muse_session_id.to_string()),
        ("limit".to_string(), "50".to_string()),
    ];
    let raw = backend
        .call_json("chat.history", None, None, Some(&query), None)
        .await
        .ok()?;
    let (events, _) = extract_history_events_owned(raw, Some(baseline));
    // Muse keeps the text as sent, apart from the whitespace around it.
    Some(events.iter().any(|ev| {
        ev.get("event_name").and_then(|v| v.as_str()) == Some("message.user")
            && event_text_ref(ev).trim() == message.trim()
    }))
}

/// Newest chat seq in Muse's history, or `None` if it cannot be read. Waits while the service is
/// down, as long as `service_retry` allows.
async fn fetch_history_baseline(
    backend: &Arc<dyn MuseBackend>,
    muse_session_id: &str,
    on_waking: Option<&(dyn Fn() + Send + Sync)>,
    service_retry: &mut ServiceRetry<'_>,
) -> Option<i64> {
    let history_query = vec![
        ("session_id".to_string(), muse_session_id.to_string()),
        ("limit".to_string(), "10".to_string()),
    ];
    loop {
        match backend
            .call_json("chat.history", None, None, Some(&history_query), on_waking)
            .await
        {
            Ok(prior) => return Some(history_max_seq(&prior)),
            Err(err) => {
                if !is_service_unavailable(&err) || !service_retry.pause().await {
                    return None;
                }
            }
        }
    }
}

/// Resolve this turn's replay baseline from the tracked chat seq and the
/// proactive catch-up result, reusing the catch-up seq instead of paying
/// a second `chat.history` fetch for the baseline.
fn resolve_baseline(baseline: i64, catch_up: Option<ProactiveCatchUp>) -> i64 {
    let Some(catch_up) = catch_up else {
        return baseline;
    };
    if !catch_up.fetched {
        return baseline;
    }
    if baseline > 0 {
        // The catch-up started from this same tracked chat seq, so its
        // caught-up seq is in chat space and at least the baseline --
        // unless the fetched window proves the tracked seq stale (a
        // reset/recreated chat whose history max is below it, or an
        // empty window). Then the window wins, exactly as the old
        // baseline fetch behaved; keeping the stale seq would filter
        // every live event and hang the turn in history polling.
        match catch_up.history_max_seq {
            Some(max) if max < baseline => max.max(0),
            None => 0,
            _ => baseline.max(catch_up.caught_up_seq),
        }
    } else {
        // Tracked chat seq was unknown and the catch-up may have started
        // from a legacy stream seq; only the fetched window's own max
        // seq is a trustworthy chat-space baseline.
        catch_up.history_max_seq.unwrap_or(0).max(0)
    }
}

pub async fn run_muse_turn(
    backend: Arc<dyn MuseBackend>,
    sink: Arc<dyn AcpClientSink>,
    permissions: Arc<PermissionGate>,
    params: TurnParams,
    cancel: CancellationToken,
    on_waking: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<TurnResult, MusedError> {
    let dl_dir = download_dir_for(
        params.download_dir.as_deref(),
        Some(&params.muse_session_id),
        backend.env(),
    );
    let mut tool_filter = ToolCallStreamFilter::new();
    let mut commentary_tool_filter = ToolCallStreamFilter::new();
    let mut choice_filter =
        PlainTextChoiceStreamFilter::new(params.client_supports_prompt_suggestions)
            .with_questions(params.client_supports_form_elicitation);
    let mut image_filter = VmImageStreamFilter::new(dl_dir.clone());
    let mut streamed_raw = StreamTextDeduper::new();
    let mut emitted_visible = String::new();
    let mut collected_resources: Vec<Value> = Vec::new();
    let mut collected_resource_keys: HashSet<String> = HashSet::new();
    let mut started_vm_tools: HashSet<String> = HashSet::new();

    // 1. Establish the history baseline before sending the prompt. The
    // tracked `last_chat_event_seq` is the baseline when known; only an
    // unknown (0) baseline with no proactive catch-up to reuse pays the
    // serial `chat.history` fetch, which also bounds subscription replay.
    let mut proactive = params.proactive;
    let mut steering_cancels = params.steering_cancels;
    let mut service_retry = ServiceRetry {
        retries: 0,
        sink: sink.as_ref(),
        acp_session_id: &params.acp_session_id,
        cancel: &cancel,
    };
    let mut baseline = params.after_chat_event_seq.max(0);
    let mut baseline_known = baseline > 0;
    if baseline == 0 && proactive.is_none() {
        let fetched = fetch_history_baseline(
            &backend,
            &params.muse_session_id,
            on_waking,
            &mut service_retry,
        )
        .await;
        baseline_known = fetched.is_some();
        baseline = fetched.unwrap_or(0);
    }

    if cancel.is_cancelled() {
        // Join the catch-up so its background update is delivered (and
        // persisted by its owner) exactly once, never detached past the
        // cancelled prompt's return.
        let catch_up = match proactive.take() {
            Some(handle) => handle.await.ok(),
            None => None,
        };
        join_steering_cancels(std::mem::take(&mut steering_cancels)).await;
        return Ok(TurnResult {
            cancelled: true,
            last_stream_seq: params.after_stream_seq,
            last_chat_event_seq: resolve_baseline(baseline, catch_up),
            ..Default::default()
        });
    }

    // 2. Open the live subscription before chat.stream so early deltas are
    // never missed, overlapped with the proactive catch-up; both join
    // before dispatch, so subscribe-before-stream is preserved and any
    // replay at or below the resolved baseline is filtered below.
    let mut last_stream_seq = params.after_stream_seq.max(0);
    let sub_body = json!({
        "after_stream_seq": last_stream_seq,
        "after_chat_event_seq": baseline,
        "session_id": params.muse_session_id,
        "capabilities": STREAM_CAPABILITIES,
    });
    let proactive_present = proactive.is_some();
    let subscribe = backend.open_subscription("chat.subscribe", Some(&sub_body), on_waking);
    let (sub_res, catch_up) = tokio::join!(subscribe, async {
        match proactive.take() {
            Some(handle) => handle.await.ok(),
            None => None,
        }
    });
    let mut sub = sub_res.ok();
    let proactive_fetched = catch_up.as_ref().is_some_and(|c| c.fetched);
    // A stale tracked seq resolves down to the history window max (see
    // resolve_baseline); the first subscription stays, since its
    // after_chat_event_seq only bounds replay and live events still
    // arrive to be filtered with the corrected baseline below.
    baseline = resolve_baseline(baseline, catch_up);
    baseline_known |= proactive_fetched;
    if baseline == 0 && proactive_present && !proactive_fetched {
        // Seq-gap fallback: the catch-up failed, so the baseline is still
        // unknown. Fetch it now, after subscribe and before dispatch;
        // replay at or below it is filtered below. (A fetched-but-empty
        // window is a known baseline of 0, not an unknown one.)
        let fetched = fetch_history_baseline(
            &backend,
            &params.muse_session_id,
            on_waking,
            &mut service_retry,
        )
        .await;
        baseline_known = fetched.is_some();
        baseline = fetched.unwrap_or(0);
    }
    let mut last_chat_event_seq = baseline;
    if cancel.is_cancelled() {
        // Stopped while waiting for the service above: do not send the prompt any more.
        if let Some(mut s) = sub.take() {
            s.close().await;
        }
        join_steering_cancels(std::mem::take(&mut steering_cancels)).await;
        return Ok(TurnResult {
            cancelled: true,
            last_stream_seq,
            last_chat_event_seq,
            ..Default::default()
        });
    }
    let turn_dispatched_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    // 3. Start Sentinel egress approval watcher strictly filtered to muse_session_id.
    let watcher = EgressApprovalWatcher::start(
        Arc::clone(&backend),
        Arc::clone(&sink),
        Arc::clone(&permissions),
        params.acp_session_id.clone(),
        params.muse_session_id.clone(),
        cancel.clone(),
        params.egress_poll_interval,
        params.root_agent_id.clone(),
    );

    // 4. Dispatch prompt to Muse. The steering cancel for the
    // preempted turn has overlapped all preparation above; join it now,
    // immediately before dispatch, so it cannot abort this new turn.
    join_steering_cancels(std::mem::take(&mut steering_cancels)).await;
    let mut stream_body = json!({
        "message": params.message,
        "capabilities": STREAM_CAPABILITIES,
    });
    if !params.muse_session_id.is_empty() {
        stream_body["session_id"] = Value::String(params.muse_session_id.clone());
    }
    while let Err(err) = backend
        .open_stream("chat.stream", Some(&stream_body), on_waking)
        .await
    {
        if let Some(mut s) = sub.take() {
            s.close().await;
        }
        // The error does not say whether Muse kept the prompt, so look before sending it again.
        let mut stored = None;
        if baseline_known && is_service_unavailable(&err) {
            while stored.is_none() && service_retry.pause().await {
                stored = prompt_was_stored(
                    backend.as_ref(),
                    &params.muse_session_id,
                    baseline,
                    &params.message,
                )
                .await;
            }
        }
        let Some(stored) = stored else {
            watcher.stop().await;
            if cancel.is_cancelled() {
                return Ok(TurnResult {
                    cancelled: true,
                    last_stream_seq,
                    last_chat_event_seq,
                    ..Default::default()
                });
            }
            if service_retry.started() {
                service_retry
                    .notify("Muse is still not available. Send a message to try again.")
                    .await;
            }
            return Err(err);
        };
        sub = backend
            .open_subscription("chat.subscribe", Some(&sub_body), on_waking)
            .await
            .ok();
        if stored {
            break;
        }
    }
    if service_retry.started() {
        service_retry.notify("Muse is back, continuing.").await;
    }
    let deadline = tokio::time::Instant::now() + params.turn_timeout.max(Duration::from_secs(1));

    let subagent_grace = post_subagent_grace_period(backend.env());
    let tool_dispatch_debounce = tool_call_dispatch_debounce(backend.env());
    let mut used_fallback = false;
    let mut turn_done = false;
    let mut done_pending_subagents = false;
    let mut subagent_quiesce_deadline: Option<tokio::time::Instant> = None;
    let mut tool_call_flush_deadline: Option<tokio::time::Instant> = None;
    let mut active_subagent_count = 0usize;
    let mut browser_task_active = false;
    let mut saw_task_status = false;
    let mut task_running = false;
    let mut turn_started = false;
    let mut saw_current_turn_evidence = false;
    let mut msg_is_commentary: HashMap<String, bool> = HashMap::new();
    let mut msg_streamed_thought: HashMap<String, bool> = HashMap::new();
    let mut active_messages: HashSet<String> = HashSet::new();
    let mut seen_delta_seqs: HashMap<String, HashSet<i64>> = HashMap::new();
    // First non-coalescable event drained while merging text deltas, and a
    // stream end seen during that drain; both are consumed at the loop's
    // fetch point so deadline checks and ordering stay as they were.
    let mut pending_ev: Option<Value> = None;
    let mut pending_stream_end = false;
    let mut last_main_msg_id: Option<String> = None;
    let mut need_part_separator = false;
    let mut last_browser_status: Option<String> = None;
    let mut started_browser_cards: HashSet<String> = HashSet::new();
    let mut auto_opened_browser_tasks: HashSet<String> = HashSet::new();
    let mut last_browser_task_id: Option<String> = None;
    let mut started_subagent_cards: HashSet<String> = HashSet::new();
    let mut active_subagents: std::collections::BTreeMap<String, String> =
        std::collections::BTreeMap::new();
    let mut last_plans: HashMap<Option<String>, Arc<[PlanEntry]>> = HashMap::new();
    let mut last_subagent_plans: HashMap<(String, Option<String>), Arc<[PlanEntry]>> =
        HashMap::new();
    let mut collected_thought_text = String::new();
    let mut compacted = false;
    let mut compaction_summary: Option<String> = None;
    let mut upstream_input_tokens: Option<u64> = None;
    let mut upstream_output_tokens: Option<u64> = None;
    let mut upstream_context_tokens: Option<u64> = None;
    let mut updated_title: Option<String> = None;

    // Helper function for emitting main text with blank-line separation between message parts.
    #[allow(clippy::too_many_arguments)]
    async fn emit_main_text(
        msg_id: &str,
        text: &str,
        last_main_msg_id: &mut Option<String>,
        need_part_separator: &mut bool,
        streamed_raw: &mut StreamTextDeduper,
        tool_filter: &mut ToolCallStreamFilter,
        choice_filter: &mut PlainTextChoiceStreamFilter,
        image_filter: &mut VmImageStreamFilter,
        backend: &Arc<dyn MuseBackend>,
        emitted_visible: &mut String,
        sink: &Arc<dyn AcpClientSink>,
        acp_session_id: &str,
        tool_call_flush_deadline: &mut Option<tokio::time::Instant>,
        tool_dispatch_debounce: Duration,
    ) {
        if text.is_empty() {
            return;
        }
        let mut chunk = text;
        let msg_changed = !msg_id.is_empty()
            && last_main_msg_id
                .as_deref()
                .is_some_and(|prev| prev != msg_id);
        if *need_part_separator || msg_changed {
            // A widget marker at the end of the previous message is still held back.
            let tail = choice_filter.end_message();
            let tail = image_filter.feed(&tail, backend).await;
            if !tail.is_empty() {
                emitted_visible.push_str(&tail);
                sink.session_update(
                    acp_session_id,
                    SessionUpdate::AgentMessageChunk {
                        content: TextContentBlock::new(tail),
                    },
                )
                .await;
            }
        }
        if (*need_part_separator || msg_changed) && !emitted_visible.is_empty() {
            let sep = leading_block_separator(emitted_visible);
            if !sep.is_empty() {
                streamed_raw.record_delta(sep);
                let vis_sep = choice_filter.push(&tool_filter.feed(sep));
                let vis_sep = image_filter.feed(&vis_sep, backend).await;
                if !vis_sep.is_empty() {
                    emitted_visible.push_str(&vis_sep);
                    sink.session_update(
                        acp_session_id,
                        SessionUpdate::AgentMessageChunk {
                            content: TextContentBlock::new(vis_sep),
                        },
                    )
                    .await;
                }
            }
            *need_part_separator = false;
            chunk = chunk.trim_start_matches('\n');
            if chunk.is_empty() {
                if !msg_id.is_empty() {
                    *last_main_msg_id = Some(msg_id.to_string());
                }
                return;
            }
        }
        if !msg_id.is_empty() {
            *last_main_msg_id = Some(msg_id.to_string());
        }
        streamed_raw.record_delta(chunk);
        let vis = choice_filter.push(&tool_filter.feed(chunk));
        let vis = image_filter.feed(&vis, backend).await;
        if !vis.is_empty() {
            emitted_visible.push_str(&vis);
            sink.session_update(
                acp_session_id,
                SessionUpdate::AgentMessageChunk {
                    content: TextContentBlock::new(vis),
                },
            )
            .await;
        }
        if tool_filter.is_in_block() {
            *tool_call_flush_deadline = None;
        } else if tool_filter.has_calls() {
            // Anchor to the first complete call: trailing text must not
            // keep extending the dispatch deadline.
            tool_call_flush_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + tool_dispatch_debounce);
        }
    }

    // 5. Consume live delta_stream events.
    if let Some(ref mut stream) = sub {
        while !cancel.is_cancelled() && !turn_done {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            if let Some(tc_dl) = tool_call_flush_deadline {
                let any_calls = tool_filter.has_calls() || commentary_tool_filter.has_calls();
                let in_any_block =
                    tool_filter.is_in_block() || commentary_tool_filter.is_in_block();
                if now >= tc_dl && any_calls && !in_any_block {
                    let tail_comm = commentary_tool_filter.flush();
                    if !tail_comm.is_empty() {
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentThoughtChunk {
                                content: TextContentBlock::new(tail_comm),
                            },
                        )
                        .await;
                    }
                    let tail_tool = tool_filter.flush();
                    let tail_choice = format!(
                        "{}{}",
                        if tail_tool.is_empty() {
                            String::new()
                        } else {
                            choice_filter.push(&tail_tool)
                        },
                        choice_filter.flush()
                    );
                    let mut tail_img = image_filter.feed(&tail_choice, &backend).await;
                    tail_img.push_str(&image_filter.flush());
                    if !tail_img.is_empty() {
                        emitted_visible.push_str(&tail_img);
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(tail_img),
                            },
                        )
                        .await;
                    }
                    turn_done = true;
                    break;
                }
            }
            if let Some(q_dl) = subagent_quiesce_deadline {
                if now >= q_dl {
                    let tail_tool = tool_filter.flush();
                    let tail_choice = format!(
                        "{}{}",
                        if tail_tool.is_empty() {
                            String::new()
                        } else {
                            choice_filter.push(&tail_tool)
                        },
                        choice_filter.flush()
                    );
                    let mut tail_img = image_filter.feed(&tail_choice, &backend).await;
                    tail_img.push_str(&image_filter.flush());
                    if !tail_img.is_empty() {
                        emitted_visible.push_str(&tail_img);
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(tail_img),
                            },
                        )
                        .await;
                    }
                    turn_done = true;
                    break;
                }
            }
            let mut effective_dl = subagent_quiesce_deadline.map_or(deadline, |q| deadline.min(q));
            if let Some(tc_dl) = tool_call_flush_deadline {
                effective_dl = effective_dl.min(tc_dl);
            }
            let wait_for = (effective_dl - now).min(Duration::from_millis(250));
            let next_res = if let Some(ev) = pending_ev.take() {
                Ok(SubscriptionNext::Item(ev))
            } else if pending_stream_end {
                pending_stream_end = false;
                Ok(SubscriptionNext::Eof)
            } else {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    res = stream.next_event(wait_for) => res,
                }
            };

            let ev = match next_res {
                Ok(SubscriptionNext::Timeout) => continue,
                Ok(SubscriptionNext::Eof) | Err(_) => {
                    if done_pending_subagents {
                        turn_done = true;
                    } else {
                        used_fallback = true;
                    }
                    break;
                }
                Ok(SubscriptionNext::Item(item)) => item,
            };

            let ev_name = ev
                .get("event_name")
                .or_else(|| ev.get("event"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            let payload = ev.get("payload").unwrap_or(&ev);

            let low_ev: Cow<'_, str> = if ev_name.bytes().any(|b| b.is_ascii_uppercase()) {
                Cow::Owned(ev_name.to_ascii_lowercase())
            } else {
                Cow::Borrowed(ev_name)
            };
            // Classify once: delta events get a single key scan gating every
            // preamble harvest below (see `scan_delta_preamble`).
            let preamble = scan_delta_preamble(&ev, payload, &low_ev);
            let outer_seq = match &preamble {
                Some(scan) => scan.outer_seq,
                None => ev.get("seq").and_then(|v| v.as_i64()),
            };
            if let Some(outer_seq) = outer_seq {
                if outer_seq > last_stream_seq {
                    last_stream_seq = outer_seq;
                }
            }

            let ev_sid = match &preamble {
                Some(scan) => scan.session_id,
                None => event_session_id_ref(&ev),
            };
            if let Some(ev_sid) = ev_sid {
                if !params.muse_session_id.is_empty() && ev_sid != params.muse_session_id {
                    continue;
                }
            }

            // Track chat_event_seq separately from VM-global outer stream seq, and drop
            // historical replayed chat/delta events at or before this turn's baseline.
            let mut chat_seq = match &preamble {
                Some(scan) => scan.chat_seq,
                None => payload
                    .get("chat_event_seq")
                    .or_else(|| payload.get("message_seq"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0),
            };
            if chat_seq == 0 && matches!(&*low_ev, "message.user" | "message.assistant") {
                chat_seq = payload.get("seq").and_then(|v| v.as_i64()).unwrap_or(0);
            }
            if chat_seq > last_chat_event_seq {
                last_chat_event_seq = chat_seq;
            }
            if baseline > 0 {
                if chat_seq > 0 {
                    if chat_seq <= baseline {
                        continue;
                    }
                    saw_current_turn_evidence = true;
                    turn_started = true;
                } else if !saw_current_turn_evidence
                    && event_timestamp_ms(&ev, payload).is_some_and(|ts| {
                        turn_dispatched_at_ms > 5_000 && ts < turn_dispatched_at_ms - 5_000
                    })
                {
                    continue;
                }
            }

            // A completion event with an outer stream seq past the tracked
            // one is new, not replay, even when it carries no chat seq
            // (e.g. a tool round that ends with only delta.turn_done).
            // Replayed completions sit at or below after_stream_seq and
            // stay guarded by saw_current_turn_evidence below.
            let new_stream_event =
                params.after_stream_seq > 0 && outer_seq.unwrap_or(0) > params.after_stream_seq;

            // Harvest upstream token telemetry, compaction markers, and session title updates.
            if preamble.as_ref().is_none_or(|scan| scan.usage) {
                if let Some((in_tok, out_tok, ctx_tok)) = extract_upstream_token_usage(&ev) {
                    if in_tok.is_some() {
                        upstream_input_tokens = in_tok;
                    }
                    if out_tok.is_some() {
                        upstream_output_tokens = out_tok;
                    }
                    if ctx_tok.is_some() {
                        upstream_context_tokens = ctx_tok;
                    }
                }
            }
            if preamble.as_ref().is_none_or(|scan| scan.compaction) && is_compaction_event(&ev) {
                compacted = true;
                let summary = event_text_ref(&ev);
                if !summary.trim().is_empty() {
                    compaction_summary = Some(summary.to_string());
                }
                continue;
            }
            if &*low_ev == "sessions.updated" || &*low_ev == "session.updated" {
                if let Some(new_title) = extract_updated_session_title(payload) {
                    if updated_title.as_deref() != Some(new_title.as_str()) {
                        updated_title = Some(new_title.clone());
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::SessionInfoUpdate {
                                title: Some(new_title),
                            },
                        )
                        .await;
                    }
                }
                continue;
            }
            if let Some(plan_update) = preamble
                .as_ref()
                .is_none_or(|scan| scan.plan)
                .then(|| extract_plan_update(ev_name, payload))
                .flatten()
            {
                let PlanUpdate {
                    entries,
                    plan_id,
                    title,
                    operation,
                } = plan_update;
                let effective_entries: Arc<[PlanEntry]> = match operation.as_deref() {
                    Some("clear") => Arc::from(Vec::new()),
                    Some("upsert") => {
                        let prior = last_plans.get(&plan_id).cloned().unwrap_or_default();
                        merge_plan_entries(&prior, &entries)
                    }
                    _ => entries,
                };
                // Skip duplicate harvests (including repeated clears):
                // final plan state is identical, clones are Arc bumps.
                if last_plans.get(&plan_id) != Some(&effective_entries) {
                    last_plans.insert(plan_id.clone(), Arc::clone(&effective_entries));
                    sink.session_update(
                        &params.acp_session_id,
                        SessionUpdate::Plan {
                            entries: effective_entries,
                            plan_id,
                            title,
                            operation,
                        },
                    )
                    .await;
                }
            }

            // Surface Muse cloud subagent lifecycle as native ACP child sessions (when client
            // advertises `subagents`) linked via `ToolCallContent::Session`, or as structured
            // tool-call cards for v1 clients.
            if matches!(
                &*low_ev,
                "subagent.started" | "delta.subagent_start" | "subagent.start"
            ) {
                turn_started = true;
                let card_id = subagent_card_id(payload);
                let title = subagent_card_title(payload);
                let child_sid = subagent_child_session_id(&params.acp_session_id, &card_id);
                started_subagent_cards.insert(card_id.clone());
                active_subagents.insert(card_id.clone(), title.clone());
                let start_content = if params.client_supports_subagents {
                    Some(vec![ToolCallContent::Session(SessionToolCallContent::new(
                        child_sid.clone(),
                        Some(title.clone()),
                        Some("in_progress".to_string()),
                    ))])
                } else {
                    None
                };
                sink.session_update(
                    &params.acp_session_id,
                    SessionUpdate::ToolCallStart {
                        tool_call_id: card_id,
                        name: Some("subagent".to_string()),
                        title: title.clone(),
                        kind: "other".to_string(),
                        status: "in_progress".to_string(),
                        content: start_content,
                        locations: None,
                        raw_input: payload
                            .get("input")
                            .or_else(|| payload.get("task"))
                            .cloned()
                            .map(Arc::new),
                    },
                )
                .await;
                if params.client_supports_subagents {
                    sink.session_update(
                        &child_sid,
                        SessionUpdate::SessionInfoUpdate { title: Some(title) },
                    )
                    .await;
                    if let Some(task_str) = payload
                        .get("task")
                        .or_else(|| payload.get("prompt"))
                        .or_else(|| payload.get("input"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        sink.session_update(
                            &child_sid,
                            SessionUpdate::UserMessageChunk {
                                content: TextContentBlock::new(task_str),
                            },
                        )
                        .await;
                    }
                }
            } else if matches!(
                &*low_ev,
                "subagent.progress"
                    | "subagent.status"
                    | "delta.subagent_update"
                    | "subagent.message"
                    | "subagent.thought"
                    | "subagent.plan"
            ) {
                let card_id = subagent_card_id(payload);
                let title = subagent_card_title(payload);
                let child_sid = subagent_child_session_id(&params.acp_session_id, &card_id);
                active_subagents
                    .entry(card_id.clone())
                    .or_insert_with(|| title.clone());
                if !started_subagent_cards.contains(&card_id) {
                    started_subagent_cards.insert(card_id.clone());
                    let start_content = if params.client_supports_subagents {
                        Some(vec![ToolCallContent::Session(SessionToolCallContent::new(
                            child_sid.clone(),
                            Some(title.clone()),
                            Some("in_progress".to_string()),
                        ))])
                    } else {
                        None
                    };
                    sink.session_update(
                        &params.acp_session_id,
                        SessionUpdate::ToolCallStart {
                            tool_call_id: card_id.clone(),
                            name: Some("subagent".to_string()),
                            title: title.clone(),
                            kind: "other".to_string(),
                            status: "in_progress".to_string(),
                            content: start_content,
                            locations: None,
                            raw_input: None,
                        },
                    )
                    .await;
                    if params.client_supports_subagents {
                        sink.session_update(
                            &child_sid,
                            SessionUpdate::SessionInfoUpdate {
                                title: Some(title.clone()),
                            },
                        )
                        .await;
                    }
                }
                let detail = payload
                    .get("message")
                    .or_else(|| payload.get("detail"))
                    .or_else(|| payload.get("status_text"))
                    .or_else(|| payload.get("text"))
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if params.client_supports_subagents {
                    if &*low_ev == "subagent.plan" {
                        if let Some(sub_plan) = extract_plan_update("plan.updated", payload) {
                            let PlanUpdate {
                                entries,
                                plan_id,
                                title,
                                operation,
                            } = sub_plan;
                            let effective_entries: Arc<[PlanEntry]> = match operation.as_deref() {
                                Some("clear") => Arc::from(Vec::new()),
                                Some("upsert") => {
                                    let prior = last_subagent_plans
                                        .get(&(child_sid.clone(), plan_id.clone()))
                                        .cloned()
                                        .unwrap_or_default();
                                    merge_plan_entries(&prior, &entries)
                                }
                                _ => entries,
                            };
                            let key = (child_sid.clone(), plan_id.clone());
                            if last_subagent_plans.get(&key) != Some(&effective_entries) {
                                last_subagent_plans.insert(key, Arc::clone(&effective_entries));
                                sink.session_update(
                                    &child_sid,
                                    SessionUpdate::Plan {
                                        entries: effective_entries,
                                        plan_id,
                                        title,
                                        operation,
                                    },
                                )
                                .await;
                            }
                        }
                    } else if let Some(d) = detail {
                        let child_update = if &*low_ev == "subagent.message" {
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(d),
                            }
                        } else {
                            SessionUpdate::AgentThoughtChunk {
                                content: TextContentBlock::new(d),
                            }
                        };
                        sink.session_update(&child_sid, child_update).await;
                    }
                }
                let mut progress_blocks = Vec::new();
                if params.client_supports_subagents {
                    progress_blocks.push(ToolCallContent::Session(SessionToolCallContent::new(
                        child_sid,
                        Some(title),
                        Some("in_progress".to_string()),
                    )));
                }
                if let Some(d) = detail {
                    progress_blocks.push(ToolCallContent::Content(ContentToolCallContent::text(d)));
                }
                sink.session_update(
                    &params.acp_session_id,
                    SessionUpdate::ToolCallProgress {
                        tool_call_id: card_id,
                        name: Some("subagent".to_string()),
                        status: "in_progress".to_string(),
                        content: if progress_blocks.is_empty() {
                            None
                        } else {
                            Some(progress_blocks)
                        },
                        locations: None,
                        raw_output: None,
                    },
                )
                .await;
            } else if matches!(
                &*low_ev,
                "subagent.completed"
                    | "subagent.failed"
                    | "subagent.cancelled"
                    | "delta.subagent_done"
                    | "delta.subagent_end"
            ) {
                let card_id = subagent_card_id(payload);
                let title = active_subagents
                    .remove(&card_id)
                    .unwrap_or_else(|| subagent_card_title(payload));
                let child_sid = subagent_child_session_id(&params.acp_session_id, &card_id);
                if !started_subagent_cards.contains(&card_id) {
                    started_subagent_cards.insert(card_id.clone());
                    let start_content = if params.client_supports_subagents {
                        Some(vec![ToolCallContent::Session(SessionToolCallContent::new(
                            child_sid.clone(),
                            Some(title.clone()),
                            Some("in_progress".to_string()),
                        ))])
                    } else {
                        None
                    };
                    sink.session_update(
                        &params.acp_session_id,
                        SessionUpdate::ToolCallStart {
                            tool_call_id: card_id.clone(),
                            name: Some("subagent".to_string()),
                            title: title.clone(),
                            kind: "other".to_string(),
                            status: "in_progress".to_string(),
                            content: start_content,
                            locations: None,
                            raw_input: None,
                        },
                    )
                    .await;
                }
                let is_err = matches!(&*low_ev, "subagent.failed" | "subagent.cancelled")
                    || payload
                        .get("status")
                        .and_then(|v| v.as_str())
                        .is_some_and(|s| {
                            matches!(
                                s.trim().to_ascii_lowercase().as_str(),
                                "failed" | "error" | "cancelled" | "canceled"
                            )
                        });
                let final_status = if is_err { "failed" } else { "completed" };
                let summary = payload
                    .get("summary")
                    .or_else(|| payload.get("output"))
                    .or_else(|| payload.get("error"))
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                if params.client_supports_subagents {
                    if let Some(s) = summary {
                        sink.session_update(
                            &child_sid,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(s),
                            },
                        )
                        .await;
                    }
                }
                let mut done_blocks = Vec::new();
                if params.client_supports_subagents {
                    done_blocks.push(ToolCallContent::Session(SessionToolCallContent::new(
                        child_sid,
                        Some(title),
                        Some(final_status.to_string()),
                    )));
                }
                if let Some(s) = summary {
                    done_blocks.push(ToolCallContent::Content(ContentToolCallContent::text(s)));
                }
                sink.session_update(
                    &params.acp_session_id,
                    SessionUpdate::ToolCallProgress {
                        tool_call_id: card_id,
                        name: Some("subagent".to_string()),
                        status: final_status.to_string(),
                        content: if done_blocks.is_empty() {
                            None
                        } else {
                            Some(done_blocks)
                        },
                        locations: None,
                        raw_output: payload
                            .get("output")
                            .or_else(|| payload.get("result"))
                            .cloned(),
                    },
                )
                .await;
            }

            // Harvest widget choices & attachments from current-turn events,
            // gated by kind/key/token presence so ordinary text deltas skip
            // the deep widget walk and resource parse entirely.
            if preamble.as_ref().is_none_or(|scan| scan.widget)
                && widget_choices_maybe_present(payload)
            {
                let choices = extract_widget_choices(payload);
                if !choices.is_empty() {
                    choice_filter.add_choices(choices);
                }
            }
            if &*low_ev != "delta.presentation"
                && preamble.as_ref().is_none_or(|scan| scan.resources)
                && resources_maybe_present(&ev)
            {
                merge_resources(
                    &mut collected_resources,
                    &mut collected_resource_keys,
                    parse_resources(&ev),
                );
            }

            if preamble.as_ref().is_none_or(|scan| scan.subagent) {
                active_subagent_count =
                    extract_subagent_count(ev_name, payload, active_subagent_count);
            }
            let has_active_child_work = active_subagent_count > 0 || browser_task_active;
            if has_active_child_work {
                subagent_quiesce_deadline = None;
            } else if done_pending_subagents && !task_running {
                // Allow a short grace window after subagents / browser tasks finish so Muse's
                // root agent has time to wake up (`task.status = running`) and emit the final
                // summary + inline screenshots before closing the turn.
                subagent_quiesce_deadline
                    .get_or_insert_with(|| tokio::time::Instant::now() + subagent_grace);
            }

            if &*low_ev == "delta.presentation" {
                if !is_main_stream_surface(payload) {
                    continue;
                }
                let pres_seq = payload
                    .get("seq")
                    .or_else(|| payload.get("chat_event_seq"))
                    .or_else(|| payload.get("message_seq"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                if baseline > 0 && pres_seq > 0 && pres_seq <= baseline {
                    continue;
                }

                let pres_kind = payload
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim().to_ascii_lowercase())
                    .unwrap_or_default();

                // CRITICAL: Short-circuit `browser_task` before resource parsing/downloading so
                // `.hatch-browser/` internal thumbnails are NEVER downloaded or rendered as chat images.
                if pres_kind == "browser_task" {
                    let is_term = browser_task_is_terminal(payload);
                    if is_term {
                        browser_task_active = false;
                        if done_pending_subagents && active_subagent_count == 0 && !task_running {
                            subagent_quiesce_deadline.get_or_insert_with(|| {
                                tokio::time::Instant::now() + subagent_grace
                            });
                        }
                    } else {
                        browser_task_active = true;
                        subagent_quiesce_deadline = None;
                    }
                    let status_text = payload
                        .get("display_text")
                        .or_else(|| {
                            payload.get("data").and_then(|d| {
                                d.get("activity_title").or_else(|| d.get("display_text"))
                            })
                        })
                        .or_else(|| payload.get("text"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .unwrap_or("");
                    let raw_browser_task_id = payload
                        .get("data")
                        .and_then(|d| d.get("browser_task_id"))
                        .or_else(|| payload.get("id"))
                        .or_else(|| payload.get("message_id"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    if let Some(ref tid) = raw_browser_task_id {
                        last_browser_task_id = Some(tid.clone());
                    }
                    let browser_card_id = raw_browser_task_id
                        .as_deref()
                        .map(|s| {
                            if s.starts_with("browser-") {
                                s.to_string()
                            } else {
                                format!("browser-{s}")
                            }
                        })
                        .unwrap_or_else(|| "browser-task".to_string());
                    let browser_domain = payload
                        .get("data")
                        .and_then(|d| d.get("current_site"))
                        .and_then(|s| s.get("domain"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty());
                    let browser_card_title = match browser_domain {
                        Some(dom) => format!("Muse VM Browser — {dom}"),
                        None => "Muse VM Browser".to_string(),
                    };

                    // Register task metadata + normalized remote thumbnail path on LiveBrowserServer
                    // for multi-browser tab switching, active-task auto-follow, and lazy on-demand
                    // screenshot fallback ONLY when a user opens the live viewer.
                    // Never download `.hatch-browser/` thumbnails eagerly during streaming.
                    if let (Some(ref lb), Some(ref tid)) =
                        (&params.live_browser, &raw_browser_task_id)
                    {
                        let site_url = payload
                            .get("data")
                            .and_then(|d| d.get("current_site"))
                            .and_then(|s| s.get("url"))
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        let page_title = payload
                            .get("data")
                            .and_then(|d| d.get("current_site"))
                            .and_then(|s| s.get("page_title"))
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_string);
                        let raw_st = payload
                            .get("data")
                            .and_then(|d| d.get("display_state").or_else(|| d.get("status")))
                            .or_else(|| payload.get("status"))
                            .and_then(|v| v.as_str())
                            .map(|s| s.trim().to_ascii_lowercase())
                            .filter(|s| !s.is_empty())
                            .unwrap_or_else(|| {
                                if is_term {
                                    "completed".to_string()
                                } else {
                                    "working".to_string()
                                }
                            });
                        lb.upsert_task(TrackedBrowserTask {
                            task_id: tid.clone(),
                            session_id: Some(params.acp_session_id.clone()),
                            domain: browser_domain.map(str::to_string),
                            url: site_url,
                            title: page_title,
                            activity: if status_text.is_empty() {
                                None
                            } else {
                                Some(status_text.to_string())
                            },
                            status: raw_st,
                            active: !is_term,
                            updated_at_ms: 0,
                        })
                        .await;
                        if let Some(shot_url) = payload
                            .get("data")
                            .and_then(|d| d.get("latest_screenshot"))
                            .and_then(|s| s.get("url").or_else(|| s.get("path")))
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            if let Ok(norm_shot) = normalize_remote_path(shot_url) {
                                lb.register_remote_screenshot(tid, norm_shot).await;
                            }
                        }
                    }

                    let live_url = match (&params.live_browser, &raw_browser_task_id) {
                        (Some(lb), Some(_)) => Some(lb.session_live_url(&params.acp_session_id)),
                        _ => None,
                    };

                    // Auto-open ONE single persistent, session-scoped Live Browser Preview tab
                    // (`/v/{token}/session/{acp_session_id}/live`) per ACP session so browser
                    // tasks from other projects/threads NEVER leak into this session's viewer.
                    if !is_term {
                        if let (Some(ref url), Some(ref tid), Some(ref bridge)) =
                            (&live_url, &raw_browser_task_id, &params.mcp_bridge)
                        {
                            let claimed = match &params.live_browser {
                                Some(lb) => {
                                    lb.try_claim_auto_open_for_session(&params.acp_session_id)
                                        .await
                                }
                                None => auto_opened_browser_tasks.insert(tid.clone()),
                            };
                            if claimed
                                && env_bool("MUSED_AUTO_OPEN_BROWSER_PREVIEW", true, backend.env())
                            {
                                auto_opened_browser_tasks.insert(tid.clone());
                                let bridge_bg = Arc::clone(bridge);
                                let url_bg = url.clone();
                                tokio::spawn(async move {
                                    let _ = try_open_in_client_preview_panel(
                                        &bridge_bg,
                                        &url_bg,
                                        CancellationToken::new(),
                                    )
                                    .await;
                                });
                            }
                        }
                    }

                    let card_text = match (status_text.is_empty(), live_url.as_deref()) {
                        (false, Some(url)) => {
                            format!("{status_text}\nLive Preview & Take Control: {url}")
                        }
                        (true, Some(url)) => {
                            format!("Live Preview & Take Control: {url}")
                        }
                        (false, None) => status_text.to_string(),
                        (true, None) => String::new(),
                    };
                    let card_content = if card_text.is_empty() {
                        None
                    } else {
                        Some(vec![ToolCallContent::Content(
                            ContentToolCallContent::text(card_text),
                        )])
                    };

                    let mut card_meta = payload
                        .get("data")
                        .and_then(|d| d.get("current_site"))
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    if let Some(obj) = card_meta.as_object_mut() {
                        if let Some(ref tid) = raw_browser_task_id {
                            obj.insert("browser_task_id".into(), Value::String(tid.clone()));
                        }
                        if let Some(ref url) = live_url {
                            obj.insert("live_preview_url".into(), Value::String(url.clone()));
                        }
                    }

                    if !started_browser_cards.contains(&browser_card_id) {
                        started_browser_cards.insert(browser_card_id.clone());
                        turn_started = true;
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::ToolCallStart {
                                tool_call_id: browser_card_id.clone(),
                                name: Some("browser".to_string()),
                                title: browser_card_title,
                                kind: "other".to_string(),
                                status: "in_progress".to_string(),
                                content: card_content,
                                locations: None,
                                raw_input: Some(Arc::new(card_meta)),
                            },
                        )
                        .await;
                    } else {
                        let card_status = if is_term {
                            let low_st = payload
                                .get("data")
                                .and_then(|d| d.get("display_state").or_else(|| d.get("status")))
                                .and_then(|v| v.as_str())
                                .map(|s| s.trim().to_ascii_lowercase())
                                .unwrap_or_default();
                            if matches!(
                                low_st.as_str(),
                                "failed" | "error" | "errored" | "cancelled" | "canceled"
                            ) {
                                "failed"
                            } else {
                                "completed"
                            }
                        } else {
                            "in_progress"
                        };
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::ToolCallProgress {
                                tool_call_id: browser_card_id,
                                name: Some("browser".to_string()),
                                status: card_status.to_string(),
                                content: card_content,
                                locations: None,
                                raw_output: Some(card_meta),
                            },
                        )
                        .await;
                    }
                    if !status_text.is_empty()
                        && last_browser_status.as_deref() != Some(status_text)
                    {
                        last_browser_status = Some(status_text.to_string());
                        turn_started = true;
                        collected_thought_text.push_str(status_text);
                        collected_thought_text.push('\n');
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentThoughtChunk {
                                content: TextContentBlock::new(format!("{status_text}\n")),
                            },
                        )
                        .await;
                    }
                    continue;
                }

                let pres_resources = if resources_maybe_present(&ev) {
                    parse_resources(&ev)
                } else {
                    Vec::new()
                };
                if !pres_resources.is_empty() {
                    turn_started = true;
                    done_pending_subagents = false;
                    subagent_quiesce_deadline = None;
                    // Flush buffered visible text first so preceding headings appear before media.
                    let tail_tool = tool_filter.flush();
                    let tail_choice = format!(
                        "{}{}",
                        if tail_tool.is_empty() {
                            String::new()
                        } else {
                            choice_filter.push(&tail_tool)
                        },
                        choice_filter.flush()
                    );
                    let mut tail_img = image_filter.feed(&tail_choice, &backend).await;
                    tail_img.push_str(&image_filter.flush());
                    if !tail_img.is_empty() {
                        emitted_visible.push_str(&tail_img);
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(tail_img),
                            },
                        )
                        .await;
                    }

                    // Pre-download valid batch resources concurrently while preserving exact
                    // original placement order when emitting markdown.
                    let _ = std::fs::create_dir_all(&dl_dir);
                    let limit = auto_download_limit(backend.env());
                    enum PresOutcome {
                        Skip,
                        Note(String),
                        Rendered {
                            rendered: String,
                            is_media: bool,
                            recorded: Option<(String, PathBuf)>,
                        },
                    }
                    // Same-leaf presentation files get suffix destinations
                    // + index records like structured downloads, under the
                    // same structured bound (was unbounded join_all).
                    let mut used_leaves: HashSet<String> = HashSet::new();
                    let download_index = read_download_index(&dl_dir);
                    let pres_semaphore = Arc::new(Semaphore::new(STRUCTURED_DOWNLOAD_CONCURRENCY));
                    let mut pres_futs = Vec::with_capacity(pres_resources.len());
                    for res in pres_resources {
                        let raw_rpath = res
                            .get("remote_path")
                            .and_then(|v| v.as_str())
                            .map(str::to_string);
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

                        let Some(rpath) = raw_rpath else {
                            let disp = raw_label.unwrap_or_else(|| "attachment".to_string());
                            pres_futs.push(futures_util::future::Either::Left(
                                futures_util::future::ready(PresOutcome::Note(format!(
                                    "`{disp}` (not downloaded: invalid remote_path)"
                                ))),
                            ));
                            continue;
                        };

                        let norm_rpath = match normalize_remote_path(&rpath) {
                            Ok(p) => p,
                            Err(e) => {
                                let disp = raw_label.unwrap_or_else(|| {
                                    rpath
                                        .rsplit('/')
                                        .next()
                                        .filter(|s| !s.is_empty())
                                        .unwrap_or("attachment")
                                        .to_string()
                                });
                                pres_futs.push(futures_util::future::Either::Left(
                                    futures_util::future::ready(PresOutcome::Note(format!(
                                        "`{disp}` (`{rpath}` — not downloaded: invalid remote_path: {e})"
                                    ))),
                                ));
                                continue;
                            }
                        };

                        if image_filter.rendered_inline_paths.contains(&norm_rpath)
                            || image_filter.rendered_inline_paths.contains(&rpath)
                        {
                            pres_futs.push(futures_util::future::Either::Left(
                                futures_util::future::ready(PresOutcome::Skip),
                            ));
                            continue;
                        }
                        image_filter
                            .rendered_inline_paths
                            .insert(norm_rpath.clone());

                        let fname = safe_leaf_filename(&norm_rpath);
                        let disp = raw_label.unwrap_or_else(|| fname.clone());
                        if dl_dir.join(&fname).parent() != Some(dl_dir.as_path()) {
                            pres_futs.push(futures_util::future::Either::Left(
                                futures_util::future::ready(PresOutcome::Note(format!(
                                    "`{disp}` (`{norm_rpath}` — not downloaded: invalid destination filename)"
                                ))),
                            ));
                            continue;
                        }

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
                        let declared_sz = res.get("size_bytes").and_then(|v| v.as_u64());
                        if let Some(size) = declared_sz.filter(|size| *size > limit) {
                            let reason = over_limit_reason(size, limit, &norm_rpath);
                            pres_futs.push(futures_util::future::Either::Left(
                                futures_util::future::ready(PresOutcome::Note(format!(
                                    "`{disp}` (`{norm_rpath}` — {reason})"
                                ))),
                            ));
                            continue;
                        }
                        let dest = download_dest_for(
                            &dl_dir,
                            &norm_rpath,
                            &fname,
                            &download_index,
                            &mut used_leaves,
                        );
                        let backend_dl = Arc::clone(&backend);
                        let pres_semaphore = Arc::clone(&pres_semaphore);

                        pres_futs.push(futures_util::future::Either::Right(async move {
                            let _permit = pres_semaphore.acquire_owned().await.ok();
                            let mut recorded = None;
                            let rendered = match backend_dl
                                .download_raw(&norm_rpath, &dest, Some(limit))
                                .await
                            {
                                Ok(written) => {
                                    recorded = Some((norm_rpath.clone(), dest.clone()));
                                    let abs_path = dest.canonicalize().unwrap_or(dest);
                                    if is_media {
                                        format!("![{disp}]({})", abs_path.display())
                                    } else {
                                        let sz = declared_sz.unwrap_or(written);
                                        if sz > 0 {
                                            format!(
                                                "[{disp}]({}) ({})",
                                                abs_path.display(),
                                                format_size(sz)
                                            )
                                        } else {
                                            format!("[{disp}]({})", abs_path.display())
                                        }
                                    }
                                }
                                Err(e) => {
                                    format!("`{disp}` (`{norm_rpath}` — not downloaded: {e})")
                                }
                            };
                            PresOutcome::Rendered {
                                rendered,
                                is_media,
                                recorded,
                            }
                        }));
                    }

                    let outcomes = futures_util::future::join_all(pres_futs).await;
                    let recorded: Vec<(String, PathBuf)> = outcomes
                        .iter()
                        .filter_map(|outcome| match outcome {
                            PresOutcome::Rendered { recorded, .. } => recorded.clone(),
                            _ => None,
                        })
                        .collect();
                    let _ = record_downloaded_files(&dl_dir, &recorded);
                    for outcome in outcomes {
                        match outcome {
                            PresOutcome::Skip => {}
                            PresOutcome::Note(note_body) => {
                                let sep = leading_block_separator(&emitted_visible);
                                let note = format!("{sep}{note_body}");
                                emitted_visible.push_str(&note);
                                sink.session_update(
                                    &params.acp_session_id,
                                    SessionUpdate::AgentMessageChunk {
                                        content: TextContentBlock::new(note),
                                    },
                                )
                                .await;
                                need_part_separator = true;
                            }
                            PresOutcome::Rendered {
                                rendered, is_media, ..
                            } => {
                                let sep = if !is_media {
                                    file_attachment_separator(&emitted_visible)
                                } else {
                                    leading_block_separator(&emitted_visible)
                                };
                                let chunk = format!("{sep}{rendered}");
                                emitted_visible.push_str(&chunk);
                                sink.session_update(
                                    &params.acp_session_id,
                                    SessionUpdate::AgentMessageChunk {
                                        content: TextContentBlock::new(chunk),
                                    },
                                )
                                .await;
                                need_part_separator = true;
                            }
                        }
                    }
                } else {
                    let progress = payload
                        .get("display_text")
                        .or_else(|| payload.get("text"))
                        .or_else(|| {
                            payload
                                .get("data")
                                .and_then(|d| d.get("display_text").or_else(|| d.get("text")))
                        })
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .unwrap_or("");
                    if !progress.is_empty() && last_browser_status.as_deref() != Some(progress) {
                        last_browser_status = Some(progress.to_string());
                        turn_started = true;
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentThoughtChunk {
                                content: TextContentBlock::new(format!("{progress}\n")),
                            },
                        )
                        .await;
                    }
                }
                continue;
            }

            if &*low_ev == "task.status" {
                let st_val = payload
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                if st_val == "running" {
                    saw_task_status = true;
                    task_running = true;
                    if baseline == 0 || saw_current_turn_evidence {
                        turn_started = true;
                    }
                    done_pending_subagents = false;
                    subagent_quiesce_deadline = None;
                } else if matches!(
                    st_val.as_str(),
                    "completed" | "interrupted" | "errored" | "shutdown"
                ) {
                    saw_task_status = true;
                    task_running = false;
                    if st_val == "interrupted" && cancel.is_cancelled() {
                        break;
                    }
                    if baseline > 0 && !saw_current_turn_evidence && !new_stream_event {
                        continue;
                    }
                    if turn_started {
                        // Local MCP tool calls must execute immediately on their own lane —
                        // NEVER hold them behind an active VM browser task or cloud subagent.
                        if tool_filter.has_calls()
                            || commentary_tool_filter.has_calls()
                            || (active_messages.is_empty()
                                && active_subagent_count == 0
                                && !browser_task_active)
                        {
                            let tail_tool = tool_filter.flush();
                            let tail_choice = format!(
                                "{}{}",
                                if tail_tool.is_empty() {
                                    String::new()
                                } else {
                                    choice_filter.push(&tail_tool)
                                },
                                choice_filter.flush()
                            );
                            let mut tail_img = image_filter.feed(&tail_choice, &backend).await;
                            tail_img.push_str(&image_filter.flush());
                            if !tail_img.is_empty() {
                                emitted_visible.push_str(&tail_img);
                                sink.session_update(
                                    &params.acp_session_id,
                                    SessionUpdate::AgentMessageChunk {
                                        content: TextContentBlock::new(tail_img),
                                    },
                                )
                                .await;
                            }
                            turn_done = true;
                            break;
                        } else if active_subagent_count > 0 || browser_task_active {
                            done_pending_subagents = true;
                            subagent_quiesce_deadline = None;
                        }
                    }
                }
                continue;
            }

            if &*low_ev == "delta.message_start" {
                if !is_main_stream_surface(payload) {
                    continue;
                }
                let msg_seq = payload
                    .get("message_seq")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                if msg_seq > 0 && msg_seq <= baseline {
                    continue;
                }
                turn_started = true;
                saw_current_turn_evidence = true;
                done_pending_subagents = false;
                subagent_quiesce_deadline = None;
                let msg_id = payload
                    .get("message_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if !msg_id.is_empty() {
                    active_messages.insert(msg_id.clone());
                    if is_commentary_event(payload) {
                        msg_is_commentary.insert(msg_id, true);
                    }
                }
                continue;
            }

            if matches!(
                &*low_ev,
                "delta.thinking" | "delta.thought" | "delta.reasoning" | "delta.commentary"
            ) {
                turn_started = true;
                let txt = extract_delta_text(payload);
                if !txt.is_empty() {
                    collected_thought_text.push_str(txt);
                    sink.session_update(
                        &params.acp_session_id,
                        SessionUpdate::AgentThoughtChunk {
                            content: TextContentBlock::new(txt),
                        },
                    )
                    .await;
                }
                continue;
            }

            if matches!(
                &*low_ev,
                "delta.tool_start"
                    | "delta.tool_call"
                    | "delta.tool_use"
                    | "tool.start"
                    | "tool_call.started"
            ) {
                if !is_main_stream_surface(payload) {
                    continue;
                }
                turn_started = true;
                saw_current_turn_evidence = true;
                done_pending_subagents = false;
                subagent_quiesce_deadline = None;
                let tc_id = tool_id_from_payload(payload);
                started_vm_tools.insert(tc_id.clone());
                sink.session_update(
                    &params.acp_session_id,
                    SessionUpdate::ToolCallStart {
                        tool_call_id: tc_id,
                        name: tool_name_from_payload(payload),
                        title: tool_title_from_payload(payload),
                        kind: infer_vm_tool_kind(payload).to_string(),
                        status: "in_progress".to_string(),
                        content: None,
                        locations: extract_vm_tool_locations_with_cwd(
                            payload,
                            params.cwd.as_deref(),
                        ),
                        raw_input: payload
                            .get("input")
                            .or_else(|| payload.get("arguments"))
                            .cloned()
                            .map(Arc::new),
                    },
                )
                .await;
                continue;
            }

            if matches!(
                &*low_ev,
                "delta.tool_done"
                    | "delta.tool_result"
                    | "delta.tool_end"
                    | "tool.result"
                    | "tool.end"
                    | "tool_call.completed"
            ) {
                if !is_main_stream_surface(payload) {
                    continue;
                }
                let tc_id = tool_id_from_payload(payload);
                let tc_name = tool_name_from_payload(payload);
                if !started_vm_tools.contains(&tc_id) {
                    started_vm_tools.insert(tc_id.clone());
                    sink.session_update(
                        &params.acp_session_id,
                        SessionUpdate::ToolCallStart {
                            tool_call_id: tc_id.clone(),
                            name: tc_name.clone(),
                            title: tool_title_from_payload(payload),
                            kind: infer_vm_tool_kind(payload).to_string(),
                            status: "in_progress".to_string(),
                            content: None,
                            locations: extract_vm_tool_locations_with_cwd(
                                payload,
                                params.cwd.as_deref(),
                            ),
                            raw_input: None,
                        },
                    )
                    .await;
                }
                let raw_status = payload
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("completed")
                    .trim()
                    .to_ascii_lowercase();
                let res_failed = payload
                    .get("result")
                    .and_then(|v| v.get("success"))
                    .and_then(|v| v.as_bool())
                    == Some(false);
                let is_err = matches!(raw_status.as_str(), "failed" | "error")
                    || payload
                        .get("is_error")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false)
                    || res_failed;
                let output = payload
                    .get("output")
                    .or_else(|| payload.get("result"))
                    .or_else(|| payload.get("text"))
                    .cloned();
                let content = output.as_ref().and_then(|v| v.as_str()).and_then(|s| {
                    if s.is_empty() {
                        None
                    } else {
                        Some(vec![ToolCallContent::Content(
                            ContentToolCallContent::text(s),
                        )])
                    }
                });
                sink.session_update(
                    &params.acp_session_id,
                    SessionUpdate::ToolCallProgress {
                        tool_call_id: tc_id,
                        name: tc_name,
                        status: if is_err { "failed" } else { "completed" }.to_string(),
                        content,
                        locations: None,
                        raw_output: output,
                    },
                )
                .await;
                continue;
            }

            if matches!(
                &*low_ev,
                "delta.text_append" | "delta.text" | "delta.content" | "delta.chunk"
            ) {
                let msg_seq = payload
                    .get("message_seq")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                if msg_seq > 0 && msg_seq <= baseline {
                    continue;
                }
                let msg_id = payload
                    .get("message_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let d_seq = ev
                    .get("seq")
                    .or_else(|| payload.get("seq"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                if !msg_id.is_empty() && d_seq > 0 {
                    match seen_delta_seqs.get_mut(msg_id) {
                        Some(seen) => {
                            if !seen.insert(d_seq) {
                                continue;
                            }
                        }
                        None => {
                            seen_delta_seqs.insert(msg_id.to_string(), HashSet::from([d_seq]));
                        }
                    }
                }
                turn_started = true;
                saw_current_turn_evidence = true;
                done_pending_subagents = false;
                subagent_quiesce_deadline = None;
                let is_comm = msg_is_commentary.get(msg_id).copied().unwrap_or(false)
                    || is_commentary_event(payload);
                if is_comm && !msg_id.is_empty() && !msg_is_commentary.contains_key(msg_id) {
                    msg_is_commentary.insert(msg_id.to_string(), true);
                }
                let txt = extract_delta_text(payload);
                if is_comm {
                    if !txt.is_empty() {
                        if !msg_id.is_empty() && !msg_streamed_thought.contains_key(msg_id) {
                            msg_streamed_thought.insert(msg_id.to_string(), true);
                        }
                        // Coalesce already-available consecutive commentary
                        // deltas into one filter pass / thought update;
                        // marker text and spaced deltas flush as before.
                        let vis_comm = if text_has_coalesce_marker(txt) {
                            commentary_tool_filter.feed(txt)
                        } else {
                            let mut batch =
                                String::with_capacity(txt.len().clamp(1024, COALESCE_MAX_BYTES));
                            batch.push_str(txt);
                            drain_available_text_deltas(
                                &mut **stream,
                                &mut batch,
                                msg_id,
                                true,
                                &params.muse_session_id,
                                baseline,
                                effective_dl,
                                &cancel,
                                &mut last_stream_seq,
                                &mut last_chat_event_seq,
                                &mut seen_delta_seqs,
                                &mut msg_is_commentary,
                                &mut msg_streamed_thought,
                                &mut pending_ev,
                                &mut pending_stream_end,
                            )
                            .await;
                            commentary_tool_filter.feed(&batch)
                        };
                        if !vis_comm.is_empty() {
                            sink.session_update(
                                &params.acp_session_id,
                                SessionUpdate::AgentThoughtChunk {
                                    content: TextContentBlock::new(vis_comm),
                                },
                            )
                            .await;
                        }
                        if commentary_tool_filter.is_in_block() {
                            tool_call_flush_deadline = None;
                        } else if commentary_tool_filter.has_calls() {
                            tool_call_flush_deadline.get_or_insert_with(|| {
                                tokio::time::Instant::now() + tool_dispatch_debounce
                            });
                        }
                    }
                } else if is_main_stream_surface(payload) && !txt.is_empty() {
                    // A pending part separator trims leading newlines of the
                    // first chunk only, so that chunk emits alone exactly
                    // as before; later chunks coalesce.
                    let separator_pending = need_part_separator
                        || (!msg_id.is_empty()
                            && last_main_msg_id
                                .as_deref()
                                .is_some_and(|prev| prev != msg_id));
                    if separator_pending || text_has_coalesce_marker(txt) {
                        emit_main_text(
                            msg_id,
                            txt,
                            &mut last_main_msg_id,
                            &mut need_part_separator,
                            &mut streamed_raw,
                            &mut tool_filter,
                            &mut choice_filter,
                            &mut image_filter,
                            &backend,
                            &mut emitted_visible,
                            &sink,
                            &params.acp_session_id,
                            &mut tool_call_flush_deadline,
                            tool_dispatch_debounce,
                        )
                        .await;
                    } else {
                        let mut batch =
                            String::with_capacity(txt.len().clamp(1024, COALESCE_MAX_BYTES));
                        batch.push_str(txt);
                        drain_available_text_deltas(
                            &mut **stream,
                            &mut batch,
                            msg_id,
                            false,
                            &params.muse_session_id,
                            baseline,
                            effective_dl,
                            &cancel,
                            &mut last_stream_seq,
                            &mut last_chat_event_seq,
                            &mut seen_delta_seqs,
                            &mut msg_is_commentary,
                            &mut msg_streamed_thought,
                            &mut pending_ev,
                            &mut pending_stream_end,
                        )
                        .await;
                        emit_main_text(
                            msg_id,
                            &batch,
                            &mut last_main_msg_id,
                            &mut need_part_separator,
                            &mut streamed_raw,
                            &mut tool_filter,
                            &mut choice_filter,
                            &mut image_filter,
                            &backend,
                            &mut emitted_visible,
                            &sink,
                            &params.acp_session_id,
                            &mut tool_call_flush_deadline,
                            tool_dispatch_debounce,
                        )
                        .await;
                    }
                }
                continue;
            }

            if &*low_ev == "message.assistant" {
                let ev_seq = payload
                    .get("seq")
                    .or_else(|| ev.get("seq"))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                if ev_seq > 0 && ev_seq <= baseline {
                    continue;
                }
                let msg_id = payload
                    .get("message_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let is_comm = msg_is_commentary.get(&msg_id).copied().unwrap_or(false)
                    || is_commentary_event(payload);
                if is_comm && !msg_id.is_empty() {
                    msg_is_commentary.insert(msg_id.clone(), true);
                }
                let txt = payload_text_ref(payload);
                if is_comm {
                    if !txt.is_empty()
                        && !msg_streamed_thought.get(&msg_id).copied().unwrap_or(false)
                    {
                        if !msg_id.is_empty() {
                            msg_streamed_thought.insert(msg_id, true);
                        }
                        let mut vis_comm = commentary_tool_filter.feed(txt);
                        vis_comm.push_str(&commentary_tool_filter.flush());
                        if !vis_comm.is_empty() {
                            sink.session_update(
                                &params.acp_session_id,
                                SessionUpdate::AgentThoughtChunk {
                                    content: TextContentBlock::new(vis_comm),
                                },
                            )
                            .await;
                        }
                        if commentary_tool_filter.has_calls() {
                            tool_call_flush_deadline.get_or_insert_with(|| {
                                tokio::time::Instant::now() + tool_dispatch_debounce
                            });
                        }
                    }
                } else if !txt.is_empty() && is_main_stream_surface(payload) {
                    turn_started = true;
                    done_pending_subagents = false;
                    subagent_quiesce_deadline = None;
                    let rem = streamed_raw.reconcile_preview(txt);
                    if !rem.is_empty() {
                        emit_main_text(
                            &msg_id,
                            &rem,
                            &mut last_main_msg_id,
                            &mut need_part_separator,
                            &mut streamed_raw,
                            &mut tool_filter,
                            &mut choice_filter,
                            &mut image_filter,
                            &backend,
                            &mut emitted_visible,
                            &sink,
                            &params.acp_session_id,
                            &mut tool_call_flush_deadline,
                            tool_dispatch_debounce,
                        )
                        .await;
                    }
                }
                continue;
            }

            if matches!(
                &*low_ev,
                "delta.message_done" | "delta.turn_done" | "chat.done" | "turn.completed"
            ) {
                if &*low_ev != "delta.message_done"
                    && baseline > 0
                    && !saw_current_turn_evidence
                    && !new_stream_event
                {
                    continue;
                }
                let mut done_msg_id = String::new();
                if &*low_ev == "delta.message_done" {
                    if !is_main_stream_surface(payload) {
                        continue;
                    }
                    let msg_seq = payload
                        .get("message_seq")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(0);
                    if msg_seq > 0 && msg_seq <= baseline {
                        continue;
                    }
                    done_msg_id = payload
                        .get("message_id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    active_messages.remove(&done_msg_id);
                    let is_comm = msg_is_commentary
                        .get(&done_msg_id)
                        .copied()
                        .unwrap_or(false)
                        || is_commentary_event(payload);
                    if is_comm && !done_msg_id.is_empty() {
                        msg_is_commentary.insert(done_msg_id.clone(), true);
                    }
                    let canonical = {
                        let t = extract_transcript_text_cow(payload);
                        if t.is_empty() {
                            std::borrow::Cow::Borrowed(event_text_ref(&ev))
                        } else {
                            t
                        }
                    };
                    if is_comm {
                        if !canonical.is_empty()
                            && !msg_streamed_thought
                                .get(&done_msg_id)
                                .copied()
                                .unwrap_or(false)
                        {
                            if !done_msg_id.is_empty() {
                                msg_streamed_thought.insert(done_msg_id, true);
                            }
                            let vis_comm = commentary_tool_filter.feed(&canonical);
                            if !vis_comm.is_empty() {
                                sink.session_update(
                                    &params.acp_session_id,
                                    SessionUpdate::AgentThoughtChunk {
                                        content: TextContentBlock::new(vis_comm),
                                    },
                                )
                                .await;
                            }
                        }
                        let tail_comm = commentary_tool_filter.flush();
                        if !tail_comm.is_empty() {
                            sink.session_update(
                                &params.acp_session_id,
                                SessionUpdate::AgentThoughtChunk {
                                    content: TextContentBlock::new(tail_comm),
                                },
                            )
                            .await;
                        }
                        if commentary_tool_filter.has_calls() {
                            turn_done = true;
                            break;
                        }
                        continue;
                    }
                    if !canonical.is_empty() {
                        let rem = streamed_raw.reconcile_preview(&canonical);
                        if !rem.is_empty() {
                            emit_main_text(
                                &done_msg_id,
                                &rem,
                                &mut last_main_msg_id,
                                &mut need_part_separator,
                                &mut streamed_raw,
                                &mut tool_filter,
                                &mut choice_filter,
                                &mut image_filter,
                                &backend,
                                &mut emitted_visible,
                                &sink,
                                &params.acp_session_id,
                                &mut tool_call_flush_deadline,
                                tool_dispatch_debounce,
                            )
                            .await;
                        }
                    }
                    // Flush any fence that ended right at `delta.message_done` (e.g. without a
                    // trailing newline) before checking whether local MCP calls are ready.
                    let tail_tool = tool_filter.flush();
                    if !tail_tool.is_empty() {
                        let tail_choice = choice_filter.push(&tail_tool);
                        let tail_img = image_filter.feed(&tail_choice, &backend).await;
                        if !tail_img.is_empty() {
                            emitted_visible.push_str(&tail_img);
                            sink.session_update(
                                &params.acp_session_id,
                                SessionUpdate::AgentMessageChunk {
                                    content: TextContentBlock::new(tail_img),
                                },
                            )
                            .await;
                        }
                    }
                    if !tool_filter.has_calls()
                        && !commentary_tool_filter.has_calls()
                        && saw_task_status
                        && task_running
                    {
                        continue;
                    }
                } else {
                    let canonical = {
                        let t = extract_transcript_text_cow(payload);
                        if t.is_empty() {
                            std::borrow::Cow::Borrowed(event_text_ref(&ev))
                        } else {
                            t
                        }
                    };
                    if !canonical.is_empty() {
                        let rem = streamed_raw.reconcile_preview(&canonical);
                        if !rem.is_empty() {
                            emit_main_text(
                                &done_msg_id,
                                &rem,
                                &mut last_main_msg_id,
                                &mut need_part_separator,
                                &mut streamed_raw,
                                &mut tool_filter,
                                &mut choice_filter,
                                &mut image_filter,
                                &backend,
                                &mut emitted_visible,
                                &sink,
                                &params.acp_session_id,
                                &mut tool_call_flush_deadline,
                                tool_dispatch_debounce,
                            )
                            .await;
                        }
                    }
                }

                let tail_tool = tool_filter.flush();
                let tail_choice = format!(
                    "{}{}",
                    if tail_tool.is_empty() {
                        String::new()
                    } else {
                        choice_filter.push(&tail_tool)
                    },
                    choice_filter.flush()
                );
                let mut tail_img = image_filter.feed(&tail_choice, &backend).await;
                tail_img.push_str(&image_filter.flush());
                if !tail_img.is_empty() {
                    emitted_visible.push_str(&tail_img);
                    sink.session_update(
                        &params.acp_session_id,
                        SessionUpdate::AgentMessageChunk {
                            content: TextContentBlock::new(tail_img),
                        },
                    )
                    .await;
                }

                // Split lane: when Muse emitted local MCP tool calls (e.g. `t3_thread_send`),
                // dispatch them immediately even if a VM browser task or cloud subagent is active.
                if tool_filter.has_calls() || commentary_tool_filter.has_calls() {
                    turn_done = true;
                    break;
                } else if active_subagent_count > 0 || browser_task_active {
                    done_pending_subagents = true;
                    subagent_quiesce_deadline = None;
                } else {
                    turn_done = true;
                    break;
                }
            }
        }
    } else {
        used_fallback = true;
    }

    if let Some(mut s) = sub.take() {
        s.close().await;
    }

    // Safety net: if the live subscription exited cleanly with zero assistant output,
    // verify against `chat.history` whether Muse actually received our prompt and is
    // still generating (or already finished) a reply after `baseline`.
    if turn_done
        && !used_fallback
        && !cancel.is_cancelled()
        && emitted_visible.is_empty()
        && streamed_raw.is_empty()
        && !tool_filter.has_calls()
        && !commentary_tool_filter.has_calls()
        && collected_resources.is_empty()
    {
        let check_query = vec![
            ("session_id".to_string(), params.muse_session_id.clone()),
            ("limit".to_string(), "15".to_string()),
        ];
        if let Ok(raw) = backend
            .call_json("chat.history", None, None, Some(&check_query), None)
            .await
        {
            let (events, max_hist_seq) = extract_history_events_owned(raw, None);
            if max_hist_seq > last_chat_event_seq {
                last_chat_event_seq = max_hist_seq;
            }
            let has_post_baseline_user = events.iter().any(|ev| {
                ev.get("event_name").and_then(|v| v.as_str()) == Some("message.user")
                    && ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0) > baseline
            });
            if has_turn_reply_or_streaming(&events, baseline) || has_post_baseline_user {
                used_fallback = true;
                turn_done = false;
            }
        }
    }

    // 6. History fallback on live stream drop or unavailable subscription.
    // Re-subscribe after the last seen chat seq and wake on assistant/done
    // (core ReplyWaiter, same helper as MuseClient::wait_reply) instead of
    // polling history(50) every history_poll_interval; a failed/EOF
    // re-subscription falls back to that poll cadence, and a slow safety
    // poll covers a silent subscription. Each snapshot still drives the
    // incremental commentary/partial emission below.
    if used_fallback && !cancel.is_cancelled() && !turn_done {
        let mut last_commentary_seq = baseline;
        let poll_query = vec![
            ("session_id".to_string(), params.muse_session_id.clone()),
            ("limit".to_string(), "50".to_string()),
        ];
        let wake_baseline = last_chat_event_seq.max(baseline);
        let sub_body = json!({
            "after_stream_seq": last_stream_seq,
            "after_chat_event_seq": wake_baseline,
            "session_id": params.muse_session_id,
            "capabilities": STREAM_CAPABILITIES,
        });
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let mut waiter = ReplyWaiter::start(
            Some(params.muse_session_id.as_str()),
            wake_baseline,
            remaining,
            params.history_poll_interval,
            || cancel.is_cancelled(),
            async {
                backend
                    .open_subscription("chat.subscribe", Some(&sub_body), None)
                    .await
                    .map(BoxedWaitEventStream)
            },
        )
        .await;

        loop {
            let step = waiter
                .next_history(
                    || cancel.is_cancelled(),
                    || async {
                        let raw = backend
                            .call_json("chat.history", None, None, Some(&poll_query), None)
                            .await
                            .unwrap_or(Value::Null);
                        Ok::<Vec<Value>, MusedError>(extract_history_events_owned(raw, None).0)
                    },
                )
                .await;
            let (events, final_snapshot) = match step {
                Ok(ReplyWaitStep::History {
                    events,
                    final_snapshot,
                }) => (events, final_snapshot),
                _ => break,
            };
            if cancel.is_cancelled() {
                break;
            }

            if let Some((seq, ctext)) = latest_commentary_after(&events, last_commentary_seq) {
                last_commentary_seq = seq;
                sink.session_update(
                    &params.acp_session_id,
                    SessionUpdate::AgentThoughtChunk {
                        content: TextContentBlock::new(ctext),
                    },
                )
                .await;
            }

            if let Some(reply) = collect_turn_reply_summary(&events, baseline) {
                if let Some(rseq) = reply.get("seq").and_then(|v| v.as_i64()) {
                    if rseq > last_chat_event_seq {
                        last_chat_event_seq = rseq;
                    }
                }
                if let Some(cmap) = reply.get("choices").and_then(|v| {
                    serde_json::from_value::<HashMap<String, Vec<String>>>(v.clone()).ok()
                }) {
                    choice_filter.add_choices(cmap);
                }
                if let Some(res_arr) = reply.get("resources").and_then(|v| v.as_array()) {
                    merge_resources(
                        &mut collected_resources,
                        &mut collected_resource_keys,
                        res_arr.clone(),
                    );
                }
                let final_text = reply.get("text").and_then(|v| v.as_str()).unwrap_or("");
                let rem = streamed_raw.reconcile_final(final_text);
                if !rem.is_empty() {
                    let vis = choice_filter.push(&tool_filter.feed(&rem));
                    let vis = image_filter.feed(&vis, &backend).await;
                    if !vis.is_empty() {
                        emitted_visible.push_str(&vis);
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(vis),
                            },
                        )
                        .await;
                    }
                }
                break;
            }

            if let Some((_, partial)) = latest_streaming_reply(&events, baseline) {
                let rem = streamed_raw.reconcile_final(&partial);
                if !rem.is_empty() {
                    let vis = choice_filter.push(&tool_filter.feed(&rem));
                    let vis = image_filter.feed(&vis, &backend).await;
                    if !vis.is_empty() {
                        emitted_visible.push_str(&vis);
                        sink.session_update(
                            &params.acp_session_id,
                            SessionUpdate::AgentMessageChunk {
                                content: TextContentBlock::new(vis),
                            },
                        )
                        .await;
                    }
                }
            }

            if final_snapshot {
                break;
            }
        }
        waiter.close().await;
    }

    // Flush any buffered tails.
    if !cancel.is_cancelled() {
        let tail_comm = commentary_tool_filter.flush();
        if !tail_comm.is_empty() {
            sink.session_update(
                &params.acp_session_id,
                SessionUpdate::AgentThoughtChunk {
                    content: TextContentBlock::new(tail_comm),
                },
            )
            .await;
        }
        let tail_tool = tool_filter.flush();
        let tail_choice = format!(
            "{}{}",
            if tail_tool.is_empty() {
                String::new()
            } else {
                choice_filter.push(&tail_tool)
            },
            choice_filter.flush()
        );
        let mut tail_img = image_filter.feed(&tail_choice, &backend).await;
        tail_img.push_str(&image_filter.flush());
        if !tail_img.is_empty() {
            emitted_visible.push_str(&tail_img);
            sink.session_update(
                &params.acp_session_id,
                SessionUpdate::AgentMessageChunk {
                    content: TextContentBlock::new(tail_img),
                },
            )
            .await;
        }
    }

    // 7. Emit native prompt_suggestions_update chips when client advertises support.
    let mut suggestions = Vec::new();
    if !cancel.is_cancelled() && params.client_supports_prompt_suggestions {
        for opt in choice_filter.emitted_choices() {
            if !opt.label.is_empty() && !suggestions.contains(&opt.label) {
                suggestions.push(opt.label.clone());
            }
        }
        if suggestions.is_empty() && choice_filter.questions().is_empty() {
            for labels in choice_filter.choices.values() {
                for label in labels {
                    if !label.is_empty() && !suggestions.contains(label) {
                        suggestions.push(label.clone());
                    }
                }
            }
        }
        if !suggestions.is_empty() {
            sink.session_update(
                &params.acp_session_id,
                SessionUpdate::PromptSuggestionsUpdate {
                    suggestions: suggestions
                        .iter()
                        .map(|label| PromptSuggestion {
                            prompt: vec![TextContentBlock::new(label)],
                        })
                        .collect(),
                },
            )
            .await;
        }
    }

    // 8. Auto-download remaining reply attachments concurrently (skipping any already rendered inline).
    let mut downloaded_resources = Vec::new();
    if !cancel.is_cancelled() && !collected_resources.is_empty() {
        downloaded_resources = auto_download_resources(
            &backend,
            &collected_resources,
            &dl_dir,
            &image_filter.rendered_inline_paths,
        )
        .await;
    }

    // Deterministic teardown of the Sentinel approval watcher.
    watcher.stop().await;

    let mut all_tool_calls = tool_filter.calls;
    all_tool_calls.extend(commentary_tool_filter.calls);
    let mut all_parse_errors = tool_filter.parse_errors;
    all_parse_errors.extend(commentary_tool_filter.parse_errors);

    Ok(TurnResult {
        text: emitted_visible,
        thought_text: collected_thought_text,
        tool_calls: all_tool_calls,
        tool_call_parse_errors: all_parse_errors,
        resources: downloaded_resources,
        rendered_inline_paths: image_filter.rendered_inline_paths,
        suggestions,
        questions: choice_filter.questions().to_vec(),
        cancelled: cancel.is_cancelled(),
        used_fallback,
        last_stream_seq,
        last_chat_event_seq,
        compacted,
        compaction_summary,
        upstream_input_tokens,
        upstream_output_tokens,
        upstream_context_tokens,
        updated_title,
        last_browser_task_id,
        active_subagents,
    })
}
