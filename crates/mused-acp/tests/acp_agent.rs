use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::{mpsc, Mutex};
use tokio_util::sync::CancellationToken;

use mused_acp::agent::{MuseACPAgent, WAKE_THOUGHT_NOTICE};
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::{PermissionGate, PermissionRequestError, PermissionRequester};
use mused_acp::protocol::{
    error_codes, ClientCapabilities, ClientSessionCapabilities, CreateElicitationParams,
    CreateElicitationResult, InitializeParams, JsonRpcError, JsonRpcRequest,
    RequestPermissionParams, RequestPermissionResult, SessionLoadParams, SessionNewParams,
    SessionPromptParams, SessionSetConfigOptionParams, SessionSteeringParams, SessionUpdate,
};
use mused_acp::questions::ElicitationRequester;
use mused_acp::sessions::{AcpMode, SessionStore};
use mused_acp::streaming::{
    approval_matches_session, pending_approval_items, AcpClientSink, EgressApprovalFilter,
    EgressApprovalWatcher, MuseBackend, MuseEventStream,
};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::media::{download_dir_for, record_downloaded_files};
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

struct MockEventStream {
    events: VecDeque<Value>,
}

#[async_trait]
impl MuseEventStream for MockEventStream {
    async fn next_event(
        &mut self,
        timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        loop {
            match self.events.pop_front() {
                Some(ev) => {
                    if let Some(ms) = ev.get("_hold_ms").and_then(|v| v.as_u64()) {
                        let wait = Duration::from_millis(ms);
                        if wait > timeout {
                            let rem = (wait - timeout).as_millis() as u64;
                            self.events.push_front(json!({ "_hold_ms": rem }));
                            tokio::time::sleep(timeout).await;
                            return Ok(SubscriptionNext::Timeout);
                        }
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                    return Ok(SubscriptionNext::Item(ev));
                }
                None => return Ok(SubscriptionNext::Eof),
            }
        }
    }

    async fn close(&mut self) {}
}

struct MockSink {
    updates: Mutex<Vec<(String, SessionUpdate)>>,
    perm_requests: Mutex<Vec<RequestPermissionParams>>,
    perm_decision: RequestPermissionResult,
    /// The questions the user was asked, as sent to the client.
    forms: Mutex<Vec<Value>>,
    /// The client's replies to them, in order. A question without a reply stays open.
    form_reply: mpsc::UnboundedSender<Result<Value, JsonRpcError>>,
    form_replies: Mutex<mpsc::UnboundedReceiver<Result<Value, JsonRpcError>>>,
}

impl MockSink {
    fn new(decision: RequestPermissionResult) -> Arc<Self> {
        let (form_reply, form_replies) = mpsc::unbounded_channel();
        Arc::new(Self {
            updates: Mutex::new(Vec::new()),
            perm_requests: Mutex::new(Vec::new()),
            perm_decision: decision,
            forms: Mutex::new(Vec::new()),
            form_reply,
            form_replies: Mutex::new(form_replies),
        })
    }

    fn reply_to_form(&self, reply: Value) {
        self.form_reply.send(Ok(reply)).unwrap();
    }

    async fn wait_for_form(&self) {
        while self.forms.lock().await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

#[async_trait]
impl ElicitationRequester for MockSink {
    async fn create_elicitation(
        &self,
        params: CreateElicitationParams,
    ) -> Result<CreateElicitationResult, JsonRpcError> {
        self.forms
            .lock()
            .await
            .push(serde_json::to_value(params).unwrap());
        let reply = self.form_replies.lock().await.recv().await.unwrap()?;
        Ok(serde_json::from_value(reply).unwrap())
    }
}

#[async_trait]
impl PermissionRequester for MockSink {
    async fn request_permission(
        &self,
        params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        self.perm_requests.lock().await.push(params);
        Ok(self.perm_decision.clone())
    }
}

struct SinkHandle(Arc<MockSink>);

#[async_trait]
impl AcpClientSink for SinkHandle {
    async fn session_update(&self, session_id: &str, update: SessionUpdate) {
        self.0
            .updates
            .lock()
            .await
            .push((session_id.to_string(), update));
    }

    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn PermissionRequester>)
    }

    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }

    fn elicitation_requester(&self) -> Option<Arc<dyn ElicitationRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn ElicitationRequester>)
    }
}

/// A Muse service restart: from the first `begins_with` call on, every call answers `status`
/// for the given time.
struct Outage {
    begins_with: &'static str,
    lasts: Duration,
    status: i32,
    /// Keep the prompt that triggered the outage, although it was answered with an error.
    stores_prompt: bool,
    until: Option<tokio::time::Instant>,
}

struct MockBackend {
    paths: MusedPaths,
    env: EnvMap,
    calls: Mutex<Vec<(String, Option<Value>)>>,
    stream_events: Mutex<VecDeque<Value>>,
    turn_streams: Mutex<VecDeque<VecDeque<Value>>>,
    history_events: Mutex<Value>,
    remote_files: Mutex<HashMap<String, Vec<u8>>>,
    fail_downloads: Mutex<HashMap<String, String>>,
    download_counts: Mutex<HashMap<String, usize>>,
    approvals: Mutex<Value>,
    json_responses: Mutex<HashMap<String, Value>>,
    effort: Mutex<String>,
    trigger_wake: AtomicBool,
    fail_with_auth: AtomicBool,
    outage: Mutex<Option<Outage>>,
}

impl MockBackend {
    fn new(tmp: &TempDir) -> Arc<Self> {
        Self::with_env(tmp, BTreeMap::new())
    }

    fn with_env(tmp: &TempDir, extra_env: EnvMap) -> Arc<Self> {
        let mut env = BTreeMap::new();
        env.insert(
            "MUSED_CONFIG_DIR".into(),
            tmp.path().join("cfg").display().to_string(),
        );
        env.insert(
            "MUSED_DATA_DIR".into(),
            tmp.path().join("data").display().to_string(),
        );
        env.insert("HOME".into(), tmp.path().join("home").display().to_string());
        for (k, v) in extra_env {
            env.insert(k, v);
        }
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            calls: Mutex::new(Vec::new()),
            stream_events: Mutex::new(VecDeque::new()),
            turn_streams: Mutex::new(VecDeque::new()),
            history_events: Mutex::new(json!({ "chat_events": [] })),
            remote_files: Mutex::new(HashMap::new()),
            fail_downloads: Mutex::new(HashMap::new()),
            download_counts: Mutex::new(HashMap::new()),
            approvals: Mutex::new(json!({ "approvals": [] })),
            json_responses: Mutex::new(HashMap::new()),
            effort: Mutex::new("medium".into()),
            trigger_wake: AtomicBool::new(false),
            fail_with_auth: AtomicBool::new(false),
            outage: Mutex::new(None),
        })
    }

    async fn check_outage(&self, method: &str, body: Option<&Value>) -> Result<(), MusedError> {
        let now = tokio::time::Instant::now();
        let mut guard = self.outage.lock().await;
        let Some(outage) = guard.as_mut() else {
            return Ok(());
        };
        if outage.until.is_none() && method == outage.begins_with {
            outage.until = Some(now + outage.lasts);
            if outage.stores_prompt {
                let message = body.map(|b| b["message"].clone());
                self.history_events.lock().await["chat_events"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({
                        "seq": 8,
                        "event_name": "message.user",
                        "payload": { "session_id": "muse-sess-1", "content": message }
                    }));
            }
        }
        match outage.until {
            Some(until) if now < until => Err(MusedError::gateway_text(outage.status, "")),
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl MuseBackend for MockBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        _query: Option<&[(String, String)]>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        if self.fail_with_auth.load(Ordering::SeqCst) {
            return Err(MusedError::Auth("session cookies expired".into()));
        }
        if self.trigger_wake.swap(false, Ordering::SeqCst) {
            if let Some(cb) = on_waking {
                cb();
            }
        }
        self.check_outage(method, body).await?;
        self.calls
            .lock()
            .await
            .push((method.to_string(), body.cloned()));
        if let Some(val) = self.json_responses.lock().await.get(method).cloned() {
            return Ok(val);
        }
        match method {
            "session.start" => Ok(json!({
                "session": { "session_id": "muse-sess-1", "title": "New Chat" }
            })),
            "model.get" => Ok(json!({
                "selected_model": "muse-pro",
                "display_name": "Muse Pro",
                "context_window_tokens": 200000,
                "available_models": [{ "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 }]
            })),
            "config.get" => {
                let eff = self.effort.lock().await.clone();
                Ok(json!({
                    "llm": { "reasoning": { "root_agent": { "effort": eff } } }
                }))
            }
            "config.update" => {
                if let Some(eff) = body
                    .and_then(|b| b.pointer("/llm/reasoning/root_agent/effort"))
                    .and_then(|v| v.as_str())
                {
                    *self.effort.lock().await = eff.to_string();
                }
                Ok(json!({ "ok": true }))
            }
            "chat.history" => Ok(self.history_events.lock().await.clone()),
            "egress.approvals" => Ok(self.approvals.lock().await.clone()),
            "egress.approval.decide" => Ok(json!({ "ok": true })),
            _ => Ok(json!({ "ok": true })),
        }
    }

    async fn open_stream(
        &self,
        method: &str,
        body: Option<&Value>,
        on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        if self.fail_with_auth.load(Ordering::SeqCst) {
            return Err(MusedError::Auth("session cookies expired".into()));
        }
        if self.trigger_wake.swap(false, Ordering::SeqCst) {
            if let Some(cb) = on_waking {
                cb();
            }
        }
        self.check_outage(method, body).await?;
        self.calls
            .lock()
            .await
            .push((method.to_string(), body.cloned()));
        Ok(())
    }

    async fn open_subscription(
        &self,
        method: &str,
        body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        self.check_outage(method, body).await?;
        self.calls
            .lock()
            .await
            .push((method.to_string(), body.cloned()));
        if let Some(next_turn) = self.turn_streams.lock().await.pop_front() {
            return Ok(Box::new(MockEventStream { events: next_turn }));
        }
        let events = std::mem::take(&mut *self.stream_events.lock().await);
        Ok(Box::new(MockEventStream { events }))
    }

    async fn download_raw(
        &self,
        remote_path: &str,
        dest: &Path,
        max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        *self
            .download_counts
            .lock()
            .await
            .entry(remote_path.to_string())
            .or_insert(0) += 1;
        if let Some(reason) = self.fail_downloads.lock().await.get(remote_path).cloned() {
            return Err(MusedError::Validation(reason));
        }
        let map = self.remote_files.lock().await;
        let data = map
            .get(remote_path)
            .cloned()
            .unwrap_or_else(|| b"mock-bytes".to_vec());
        if let Some(cap) = max_bytes.filter(|cap| data.len() as u64 > *cap) {
            return Err(MusedError::Validation(format!(
                "remote file exceeds max_bytes ({cap})"
            )));
        }
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(dest, &data)?;
        Ok(data.len() as u64)
    }

    async fn upload_file(
        &self,
        local_path: &Path,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({
            "local_path": local_path.display().to_string(),
            "remote_path": remote_path.unwrap_or("workspace/uploads/file.txt"),
            "size_bytes": 10
        }))
    }

    async fn upload_bytes(
        &self,
        raw: &[u8],
        filename: &str,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({
            "remote_path": remote_path.unwrap_or(filename),
            "size_bytes": raw.len()
        }))
    }

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError> {
        Ok(UsageInfo {
            plan_name: Some("Pro".into()),
            subscription_type: None,
            tier: json!("pro"),
            usage: UsageMetrics {
                state: Some(json!("ok")),
                percent_used: Some(json!(12)),
                resets_at: None,
                resets_in: Some("2h".into()),
                quota_status: None,
            },
            status_subtitle: None,
            usage_row_label: None,
            usage_row_value_label: None,
            topup: TopupInfo {
                label: Some(json!("Additional tokens")),
                value_label: Some(json!("0% used (31B tokens left)")),
                balance: None,
                total: None,
                eligible: None,
            },
            agreement: None,
            raw: json!({}),
        })
    }

    async fn check_auth(&self) -> (bool, Option<String>) {
        if self.fail_with_auth.load(Ordering::SeqCst) {
            (false, Some("Not authenticated".into()))
        } else {
            (true, None)
        }
    }

    async fn wake_vm(&self) -> Result<Value, MusedError> {
        Ok(json!({ "status": "ready" }))
    }

    async fn vm_id(&self) -> Option<String> {
        Some("vm-test-1".into())
    }

    async fn push_cwd(
        &self,
        _cwd: &Path,
        _store: &WorkspaceStateStore,
        _force: bool,
    ) -> Result<Value, MusedError> {
        Ok(json!({
            "ok": true,
            "remote_root": "workspace/projects/demo",
            "uploaded": ["a.txt"],
            "unchanged": 0
        }))
    }

    async fn sync_skills(
        &self,
        _cwd: Option<&Path>,
        _names: Option<&[String]>,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "synced": [], "files_uploaded": 0 }))
    }

    fn paths(&self) -> &MusedPaths {
        &self.paths
    }

    fn env(&self) -> Option<&EnvMap> {
        Some(&self.env)
    }
}

#[tokio::test]
async fn initialize_advertises_all_standard_and_unstable_acp_methods_and_modes() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);
    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(backend, Arc::new(SinkHandle(Arc::clone(&sink_raw))), None);

    let init = agent
        .initialize(InitializeParams {
            protocol_version: Some(1),
            client_capabilities: None,
            client_info: None,
        })
        .await
        .unwrap();

    assert_eq!(init.protocol_version, 1);
    assert_eq!(init.agent_info.name, "mused");
    assert!(init.agent_capabilities.load_session);
    assert!(init.agent_capabilities.mcp_capabilities.http);
    assert!(init.agent_capabilities.mcp_capabilities.sse);
    assert!(init.agent_capabilities.session_capabilities.list.is_some());
    assert!(init
        .agent_capabilities
        .session_capabilities
        .archive
        .is_some());
    assert!(init.agent_capabilities.session_capabilities.title.is_some());
    assert!(init
        .agent_capabilities
        .auth
        .as_ref()
        .and_then(|a| a.status.as_ref())
        .is_some());

    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    assert_eq!(new_res.modes.current_mode_id, "ask");
    let mode_ids: Vec<&str> = new_res
        .modes
        .available_modes
        .iter()
        .map(|m| m.id.as_str())
        .collect();
    assert_eq!(mode_ids, vec!["ask", "auto_edits", "full_auto"]);
    assert!(new_res
        .config_options
        .iter()
        .any(|c| c.id == "model" && c.current_value == "muse-pro"));
    assert!(new_res
        .config_options
        .iter()
        .any(|c| c.id == "thought_level" && c.current_value == "medium"));
}

#[tokio::test]
async fn prompt_streams_deltas_renders_markdown_attachments_and_emits_suggestions() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend
        .remote_files
        .lock()
        .await
        .insert("workspace/chart.png".into(), vec![137, 80, 78, 71]);
    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "delta.message_start",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.text_append",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1, "delta": "Hello " }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.text_append",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m1",
                "message_seq": 1,
                "delta": "world!\n[[hatch_widget:w_12345678]]\n",
                "widgets": [{ "id": "w_12345678", "type": "choice", "options": [{ "label": "Continue" }, { "label": "Explain more" }] }]
            }
        }));
        q.push_back(json!({
            "seq": 4,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "data": {
                    "images": [{
                        "name": "chart.png",
                        "path": "workspace/chart.png",
                        "mime_type": "image/png"
                    }]
                }
            }
        }));
        q.push_back(json!({
            "seq": 5,
            "event_name": "delta.message_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        backend,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::Ask),
    );

    // Advertise native prompt suggestions support
    agent
        .initialize(InitializeParams {
            protocol_version: Some(1),
            client_capabilities: Some(ClientCapabilities {
                fs: None,
                terminal: false,
                session: Some(ClientSessionCapabilities {
                    prompt_suggestions: Some(json!(true)),
                    ..Default::default()
                }),
                extra: HashMap::new(),
            }),
            client_info: None,
        })
        .await
        .unwrap();

    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let prompt_res = agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Show chart" })],
        })
        .await
        .unwrap();
    assert_eq!(prompt_res.stop_reason, "end_turn");

    let updates = sink_raw.updates.lock().await;
    let combined_text: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(combined_text.contains("Hello world!"));
    assert!(
        !combined_text.contains("**Attachments:**"),
        "structured images must render inline without Attachments wrapper"
    );
    assert!(
        !combined_text.contains("- [chart.png]("),
        "structured images must not emit duplicate bullet links"
    );
    assert!(combined_text.contains("![chart.png]("));

    let has_suggestions = updates.iter().any(|(_, u)| match u {
        SessionUpdate::PromptSuggestionsUpdate { suggestions } => {
            suggestions.len() == 2 && suggestions[0].prompt[0].text == "Continue"
        }
        _ => false,
    });
    assert!(
        has_suggestions,
        "must emit native prompt_suggestions_update"
    );
}

#[tokio::test]
async fn sentinel_approval_watcher_ignores_other_sessions_and_tears_down_cleanly_on_cancel() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);
    *backend.approvals.lock().await = json!({
        "approvals": [
            {
                "approval_id": "apr-other",
                "status": "pending",
                "url": "https://other.example/",
                "runtime_request_trace": { "session_id": "other-session" }
            },
            {
                "approval_id": "apr-missing",
                "status": "pending",
                "url": "https://unscoped.example/"
            },
            {
                "approval_id": "apr-mine",
                "status": "pending",
                "url": "https://mine.example/",
                "runtime_request_trace": { "session_id": "my-session" }
            }
        ]
    });

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let sink: Arc<dyn AcpClientSink> = Arc::new(SinkHandle(Arc::clone(&sink_raw)));
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), None));
    let cancel = CancellationToken::new();

    let watcher = EgressApprovalWatcher::start(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        sink,
        gate,
        "acp-1".into(),
        "my-session".into(),
        cancel.clone(),
        Duration::from_millis(20),
        None,
    );

    tokio::time::sleep(Duration::from_millis(80)).await;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(2), watcher.stop())
        .await
        .expect("watcher must tear down cleanly on cancel");

    let perms = sink_raw.perm_requests.lock().await;
    assert_eq!(perms.len(), 1, "must ONLY prompt for matching session");
    assert_eq!(perms[0].tool_call.tool_call_id, "egress-apr-mine");
    drop(perms);
    let decides = backend
        .calls
        .lock()
        .await
        .iter()
        .filter(|(method, _)| method == "egress.approval.decide")
        .count();
    assert_eq!(decides, 1, "exactly one decision across repeated polls");
}

#[test]
fn egress_approval_filter_prompts_once_and_rejects_foreign_by_id() {
    let mine = json!({
        "approval_id": "apr-mine", "status": "pending",
        "runtime_request_trace": "{\"session_id\": \"my-session\"}"
    });
    let foreign = json!({
        "approval_id": "apr-other", "status": "pending",
        "runtime_request_trace": { "session_id": "other-session" }
    });
    let unscoped = json!({ "approval_id": "apr-missing", "status": "pending" });
    let mut filter = EgressApprovalFilter::new();
    // Repeated polls: mine admitted exactly once, foreign/unscoped never.
    for _ in 0..3 {
        assert_eq!(filter.admit(&foreign, "my-session", None), None);
        assert_eq!(filter.admit(&unscoped, "my-session", None), None);
    }
    assert_eq!(
        filter.admit(&mine, "my-session", None).as_deref(),
        Some("apr-mine")
    );
    assert_eq!(filter.admit(&mine, "my-session", None), None, "seen");
    // Fail-closed: an id first rejected as foreign stays rejected even if
    // a later payload claims it for this session.
    let relabeled = json!({
        "approval_id": "apr-other", "status": "pending",
        "runtime_request_trace": { "session_id": "my-session" }
    });
    assert_eq!(filter.admit(&relabeled, "my-session", None), None);
    // Non-pending is not rejected: the same id can prompt once pending.
    let decided = json!({
        "approval_id": "apr-later", "status": "approved",
        "runtime_request_trace": { "session_id": "my-session" }
    });
    assert_eq!(filter.admit(&decided, "my-session", None), None);
    let later = json!({
        "approval_id": "apr-later", "status": " Pending ",
        "metadata": { "thread_id": "my-session" }
    });
    assert_eq!(
        filter.admit(&later, "my-session", None).as_deref(),
        Some("apr-later")
    );
    // Root-agent fallback only when no session candidate exists anywhere.
    let root_only = json!({
        "approval_id": "apr-root", "status": "pending",
        "runtime_request_trace": { "root_agent_id": "root-1" }
    });
    assert!(approval_matches_session(
        &root_only,
        "my-session",
        Some("root-1")
    ));
    let root_but_foreign_session = json!({
        "approval_id": "apr-root2", "status": "pending",
        "runtime_request_trace": { "root_agent_id": "root-1", "session_id": "other" }
    });
    assert!(!approval_matches_session(
        &root_but_foreign_session,
        "my-session",
        Some("root-1")
    ));
    // Borrowed extraction over every payload shape.
    assert_eq!(pending_approval_items(&json!([mine.clone()])).len(), 1);
    assert_eq!(
        pending_approval_items(&json!({ "pending": [mine.clone(), foreign] })).len(),
        2
    );
    assert!(pending_approval_items(&json!({ "nope": [] })).is_empty());
}

#[tokio::test]
async fn thought_level_config_option_routes_to_config_update_and_wake_emits_exact_notice() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );

    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // Update thought_level -> routes to config.update with llm.reasoning.{root_agent,subagent}.effort
    let cfg_res = agent
        .session_set_config_option(SessionSetConfigOptionParams {
            session_id: new_res.session_id.clone(),
            config_id: "thought_level".into(),
            value: json!("high"),
        })
        .await
        .unwrap();
    assert!(cfg_res
        .config_options
        .iter()
        .any(|c| c.id == "thought_level" && c.current_value == "high"));

    let calls = backend.calls.lock().await;
    let update_call = calls
        .iter()
        .find(|(m, _)| m == "config.update")
        .expect("must invoke config.update");
    let body = update_call.1.as_ref().unwrap();
    assert_eq!(
        body.pointer("/llm/reasoning/root_agent/effort")
            .and_then(|v| v.as_str()),
        Some("high")
    );
    assert_eq!(
        body.pointer("/llm/reasoning/subagent/effort")
            .and_then(|v| v.as_str()),
        Some("high")
    );
    drop(calls);

    // Trigger wake during prompt -> emits exact wake thought notice
    backend.trigger_wake.store(true, Ordering::SeqCst);
    backend.stream_events.lock().await.push_back(json!({
        "seq": 1,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "hello" })],
        })
        .await
        .unwrap();

    // Give spawned wake thought task a moment to deliver
    tokio::time::sleep(Duration::from_millis(40)).await;
    let updates = sink_raw.updates.lock().await;
    let saw_wake = updates.iter().any(|(_, u)| match u {
        SessionUpdate::AgentThoughtChunk { content } => content.text.contains(WAKE_THOUGHT_NOTICE),
        _ => false,
    });
    assert!(saw_wake, "must emit exact wake thought notice");
}

#[tokio::test]
async fn slash_commands_handle_push_cwd_preview_pull_patch_lifecycle_and_approve_decision() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("hello.txt"), "old line\n").unwrap();

    // Initialize git repo so `git apply --check` and `git apply` work cleanly
    let _ = Command::new("git")
        .args(["init", "-q"])
        .current_dir(&ws)
        .status();

    let patch = concat!(
        "diff --git a/hello.txt b/hello.txt\n",
        "--- a/hello.txt\n",
        "+++ b/hello.txt\n",
        "@@ -1 +1 @@\n",
        "-old line\n",
        "+new line\n",
    );

    let backend = MockBackend::new(&tmp);
    backend
        .remote_files
        .lock()
        .await
        .insert("workspace/fix.patch".into(), patch.as_bytes().to_vec());

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::Ask),
    );

    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // 1. /push-cwd shows file preview list in permission prompt
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/push-cwd" })],
        })
        .await
        .unwrap();
    {
        let perms = sink_raw.perm_requests.lock().await;
        assert_eq!(perms.len(), 1);
        let raw_in = perms[0].tool_call.raw_input.as_ref().unwrap();
        assert!(raw_in["preview"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v.as_str() == Some("hello.txt")));
    }

    // 2. /approve requires explicit decision argument
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/approve apr-1" })],
        })
        .await
        .unwrap();
    {
        let updates = sink_raw.updates.lock().await;
        let saw_usage = updates.iter().any(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => content
                .text
                .contains("Usage: `/approve <approval_id> <decision>`"),
            _ => false,
        });
        assert!(saw_usage, "/approve without decision must emit usage error");
    }

    // 3. /pull-patch emits ToolCallStart -> PermissionGate -> ToolCallProgress and applies patch
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/pull-patch workspace/fix.patch" })],
        })
        .await
        .unwrap();

    assert_eq!(
        fs::read_to_string(ws.join("hello.txt"))
            .unwrap()
            .replace("\r\n", "\n"),
        "new line\n"
    );
    let updates = sink_raw.updates.lock().await;
    assert!(updates
        .iter()
        .any(|(_, u)| matches!(u, SessionUpdate::ToolCallStart { .. })));
    assert!(updates
        .iter()
        .any(|(_, u)| matches!(u, SessionUpdate::ToolCallProgress { status, .. } if status == "completed")));
}

#[tokio::test]
async fn auth_error_maps_to_acp_auth_required_error_code() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);
    backend.fail_with_auth.store(true, Ordering::SeqCst);

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(backend, Arc::new(SinkHandle(sink_raw)), None);

    let resp = agent
        .handle_rpc(JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(json!(42)),
            method: "session/new".into(),
            params: Some(json!({ "cwd": tmp.path().display().to_string() })),
        })
        .await
        .expect("must return JSON-RPC error response");

    let err = resp.error.expect("must be an error");
    assert_eq!(err.code, error_codes::AUTH_REQUIRED);
    assert_eq!(err.code, -32000);
}

#[tokio::test]
async fn inline_vm_image_rewrites_across_chunk_splits_and_deduplicates_structured_resources() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend.remote_files.lock().await.insert(
        "workspace/screenshots/01-home.jpg".into(),
        vec![0xFF, 0xD8, 0xFF, 0xE0],
    );
    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "delta.message_start",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
        // Split `![Home](/home/hatch/workspace/screenshots/01-home.jpg)` across multiple chunks
        for (idx, chunk) in [
            "Here is the page:\n\n![Ho",
            "me](/home/hatch/work",
            "space/screenshots/01-home.jpg)\nLooks great!",
        ]
        .iter()
        .enumerate()
        {
            q.push_back(json!({
                "seq": (idx + 2) as i64,
                "event_name": "delta.text_append",
                "payload": {
                    "session_id": "muse-sess-1",
                    "message_id": "m1",
                    "message_seq": 1,
                    "delta": chunk
                }
            }));
        }
        // Same image also arrives as a structured presentation resource
        q.push_back(json!({
            "seq": 10,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "data": {
                    "images": [{
                        "name": "01-home.jpg",
                        "path": "workspace/screenshots/01-home.jpg",
                        "mime_type": "image/jpeg"
                    }]
                }
            }
        }));
        q.push_back(json!({
            "seq": 11,
            "event_name": "delta.message_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "screenshot" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let combined: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert!(
        !combined.contains("/home/hatch/"),
        "broken VM path must never appear in output: {combined}"
    );
    assert!(
        !combined.contains("**Attachments:**"),
        "Attachments wrapper must not appear: {combined}"
    );
    assert_eq!(
        combined.matches("![Home](").count(),
        1,
        "inline image must be rewritten once: {combined}"
    );
    assert_eq!(
        combined.matches("01-home.jpg)").count(),
        1,
        "structured resource must not duplicate inline image: {combined}"
    );
    assert_eq!(
        backend
            .download_counts
            .lock()
            .await
            .get("workspace/screenshots/01-home.jpg")
            .copied(),
        Some(1),
        "image should only be downloaded once"
    );
}

#[tokio::test]
async fn inline_vm_image_download_failure_emits_clean_fallback_note() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend.fail_downloads.lock().await.insert(
        "workspace/screenshots/huge.png".into(),
        "remote file exceeds max_bytes".into(),
    );
    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "delta.message_start",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.text_append",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m1",
                "message_seq": 1,
                "delta": "Preview: ![Huge](</home/hatch/workspace/screenshots/huge.png>)"
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.message_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(backend, Arc::new(SinkHandle(Arc::clone(&sink_raw))), None);
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "huge" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let combined: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert!(!combined.contains("![Huge]("));
    assert!(!combined.contains("/home/hatch/"));
    assert!(combined.contains("`Huge` (`workspace/screenshots/huge.png` — not downloaded:"));
    assert!(combined.contains("exceeds max_bytes"));
}

#[test]
fn structured_image_renders_inline_with_clean_newline_spacing_and_no_attachments_banner() {
    let tmp = TempDir::new().unwrap();
    let img = tmp.path().join("img.webp");
    fs::write(&img, b"RIFF").unwrap();
    let abs = img.canonicalize().unwrap();
    let resources = vec![json!({
        "downloaded": true,
        "local_path": img.display().to_string(),
        "remote_path": "workspace/img.webp",
        "name": "img.webp",
        "mime_type": "image/webp",
        "kind": "image",
        "size_bytes": 4
    })];
    let empty_inline = std::collections::HashSet::new();

    // Prior text without trailing newline -> adds `\n\n`
    let rendered =
        mused_acp::streaming::render_attachments_markdown(&resources, &empty_inline, "Done.")
            .unwrap();
    assert_eq!(rendered, format!("\n\n![img.webp]({})", abs.display()));
    assert!(!rendered.contains("**Attachments:**"));
    assert!(!rendered.contains("- [img.webp]("));

    // Prior text ending with `\n` -> adds single `\n`
    let rendered_one_nl =
        mused_acp::streaming::render_attachments_markdown(&resources, &empty_inline, "Done.\n")
            .unwrap();
    assert_eq!(rendered_one_nl, format!("\n![img.webp]({})", abs.display()));

    // Prior text ending with `\n\n` -> adds `""` (no quadruple newlines)
    let rendered_two_nl =
        mused_acp::streaming::render_attachments_markdown(&resources, &empty_inline, "Done.\n\n")
            .unwrap();
    assert_eq!(rendered_two_nl, format!("![img.webp]({})", abs.display()));
}

#[tokio::test]
async fn commentary_latching_never_duplicates_commentary_into_visible_message() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    {
        let mut q = backend.stream_events.lock().await;
        // 1. Top-level commentary fields on delta.message_start -> thought only
        q.push_back(json!({
            "seq": 1,
            "event_name": "delta.message_start",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-comm-1",
                "message_seq": 1,
                "message_kind": "commentary",
                "public_commentary": true,
                "recipient": "commentary"
            }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.text_append",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-comm-1",
                "message_seq": 1,
                "delta": "Thinking step 1..."
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.message_done",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-comm-1",
                "message_seq": 1
            }
        }));

        // 2. Late metadata.message_kind == "commentary" on message.assistant after
        //    delta.message_start without commentary metadata -> must NOT leak to visible message
        q.push_back(json!({
            "seq": 4,
            "event_name": "delta.message_start",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-comm-2",
                "message_seq": 2
            }
        }));
        q.push_back(json!({
            "seq": 5,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-comm-2",
                "seq": 2,
                "content": "Internal commentary 2",
                "metadata": {
                    "message_kind": "commentary",
                    "public_commentary": true,
                    "recipient": "commentary"
                }
            }
        }));

        // 3. Final real assistant reply (message_kind: "message") -> emitted once visibly
        q.push_back(json!({
            "seq": 6,
            "event_name": "delta.message_start",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-final",
                "message_seq": 3,
                "message_kind": "message"
            }
        }));
        q.push_back(json!({
            "seq": 7,
            "event_name": "delta.text_append",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-final",
                "message_seq": 3,
                "delta": "Final answer."
            }
        }));
        q.push_back(json!({
            "seq": 8,
            "event_name": "delta.message_done",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-final",
                "message_seq": 3
            }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(backend, Arc::new(SinkHandle(Arc::clone(&sink_raw))), None);
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "go" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let visible: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    let thoughts: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentThoughtChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert_eq!(visible, "Final answer.");
    assert!(thoughts.contains("Thinking step 1..."));
    assert!(thoughts.contains("Internal commentary 2"));
}

#[tokio::test]
async fn slash_status_and_usage_emit_markdown_bullets_without_json_quotes() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(backend, Arc::new(SinkHandle(Arc::clone(&sink_raw))), None);
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/status" })],
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/usage" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let texts: Vec<&str> = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    let status_msg = texts
        .iter()
        .find(|t| t.contains("**Session:**"))
        .expect("/status must emit Markdown bullet list");
    assert!(status_msg.contains("- **Session:** `"));
    assert!(status_msg.contains("- **Muse thread:** `"));
    assert!(status_msg.contains("- **Mode:** `"));

    let usage_msg = texts
        .iter()
        .find(|t| t.contains("**Plan:**"))
        .expect("/usage must emit Markdown bullet list");
    assert!(usage_msg.contains("- **Plan:** Pro"));
    assert!(usage_msg.contains("- **Used:** 12%"));
    assert!(usage_msg.contains("- **Top-up:** 0% used (31B tokens left)"));
    assert!(
        !usage_msg.contains("\"0% used"),
        "Top-up must not include literal JSON quotes: {usage_msg}"
    );
}

#[tokio::test]
async fn auto_download_confines_filename_and_fails_closed_on_invalid_remote_path() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend
        .remote_files
        .lock()
        .await
        .insert("workspace/safe.png".into(), vec![137, 80, 78, 71]);
    backend
        .remote_files
        .lock()
        .await
        .insert("workspace/sub/safe2.png".into(), vec![137, 80, 78, 71]);

    // Clean up any accidental /tmp/pwned.png sentinel check (we must never create it)
    let pwned_path = Path::new("/tmp/pwned.png");
    let had_pwned_before = pwned_path.exists();

    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "delta.message_start",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.text_append",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m1",
                "message_seq": 1,
                "delta": "Here are the files."
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "data": {
                    "images": [
                        {
                            "name": "/tmp/pwned.png",
                            "path": "workspace/safe.png",
                            "mime_type": "image/png"
                        },
                        {
                            "name": "../../escape.png",
                            "path": "workspace/sub/safe2.png",
                            "mime_type": "image/png"
                        }
                    ]
                }
            }
        }));
        q.push_back(json!({
            "seq": 4,
            "event_name": "delta.message_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "show files" })],
        })
        .await
        .unwrap();

    if !had_pwned_before {
        assert!(
            !pwned_path.exists(),
            "VM-controlled absolute name must never escape dl_dir"
        );
    }

    let dl_root = backend.paths().download_dir.canonicalize().unwrap();
    let updates = sink_raw.updates.lock().await;
    let combined: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        combined.contains(&dl_root.display().to_string()),
        "downloaded files must live strictly under download_dir: {combined}"
    );
    assert!(combined.contains("safe.png)"));
    assert!(combined.contains("safe2.png)"));
    assert!(!combined.contains("pwned.png)"));
    assert!(!combined.contains("escape.png)"));
    drop(updates);

    // Direct test for fail-closed normalize_remote_path on invalid remote_path via history fallback
    let invalid_backend = MockBackend::new(&tmp);
    let invalid_sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let invalid_turn = mused_acp::streaming::run_muse_turn(
        Arc::clone(&invalid_backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&invalid_sink))),
        Arc::new(PermissionGate::new(Some(AcpMode::Ask), None)),
        mused_acp::streaming::TurnParams {
            acp_session_id: "acp-inv".into(),
            muse_session_id: "muse-inv".into(),
            message: "test".into(),
            client_supports_prompt_suggestions: false,
            client_supports_form_elicitation: false,
            client_supports_subagents: false,
            download_dir: Some(invalid_backend.paths().download_dir.clone()),
            egress_poll_interval: Duration::ZERO,
            history_poll_interval: Duration::from_millis(20),
            turn_timeout: Duration::from_secs(5),
            root_agent_id: None,
            after_stream_seq: 0,
            after_chat_event_seq: 0,
            proactive: None,
            steering_cancels: Vec::new(),
            cwd: None,
            live_browser: None,
            mcp_bridge: None,
        },
        CancellationToken::new(),
        None,
    );
    // Inject a direct turn event carrying an already-shaped invalid `remote_path` via chat.history
    // or directly test `delta.presentation` with invalid path `../../etc/passwd`.
    invalid_backend.stream_events.lock().await.push_back(json!({
        "seq": 1,
        "event_name": "delta.presentation",
        "payload": {
            "session_id": "muse-inv",
            "resources": [{
                "name": "passwd",
                "path": "../../etc/passwd",
                "remote_path": "../../etc/passwd"
            }]
        }
    }));
    invalid_backend.stream_events.lock().await.push_back(json!({
        "seq": 2,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-inv" }
    }));

    let res = invalid_turn.await.unwrap();
    assert!(
        invalid_backend.download_counts.lock().await.is_empty(),
        "download_raw must NEVER be called for invalid remote_path"
    );
    for entry in &res.resources {
        assert_eq!(
            entry.get("downloaded").and_then(|v| v.as_bool()),
            Some(false)
        );
    }
}

#[tokio::test]
async fn local_mcp_tool_rounds_unlimited_by_default_and_capped_when_env_set() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("note.txt"), "hello").unwrap();

    // Helper to build N tool-call turns followed by a final text turn
    let build_turns = |tool_rounds: usize| -> VecDeque<VecDeque<Value>> {
        let mut turns = VecDeque::new();
        for idx in 0..tool_rounds {
            let mut q = VecDeque::new();
            let seq_base = (idx as i64) * 10;
            q.push_back(json!({
                "seq": seq_base + 1,
                "event_name": "delta.message_start",
                "payload": { "session_id": "muse-sess-1", "message_id": format!("m-{idx}"), "message_seq": seq_base + 1 }
            }));
            q.push_back(json!({
                "seq": seq_base + 2,
                "event_name": "delta.text_append",
                "payload": {
                    "session_id": "muse-sess-1",
                    "message_id": format!("m-{idx}"),
                    "message_seq": seq_base + 1,
                    "delta": "```mused-tool-call\n{\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"note.txt\"}}\n```\n"
                }
            }));
            q.push_back(json!({
                "seq": seq_base + 3,
                "event_name": "delta.message_done",
                "payload": { "session_id": "muse-sess-1", "message_id": format!("m-{idx}"), "message_seq": seq_base + 1 }
            }));
            turns.push_back(q);
        }
        let mut final_q = VecDeque::new();
        let seq_base = (tool_rounds as i64) * 10;
        final_q.push_back(json!({
            "seq": seq_base + 1,
            "event_name": "delta.message_start",
            "payload": { "session_id": "muse-sess-1", "message_id": "m-final", "message_seq": seq_base + 1 }
        }));
        final_q.push_back(json!({
            "seq": seq_base + 2,
            "event_name": "delta.text_append",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-final",
                "message_seq": seq_base + 1,
                "delta": "All 10 rounds finished!"
            }
        }));
        final_q.push_back(json!({
            "seq": seq_base + 3,
            "event_name": "delta.message_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m-final", "message_seq": seq_base + 1 }
        }));
        turns.push_back(final_q);
        turns
    };

    // 1. Default (MUSED_MCP_MAX_ROUNDS unset): 10 consecutive tool rounds succeed without cutoff
    let backend = MockBackend::new(&tmp);
    *backend.turn_streams.lock().await = build_turns(10);
    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::FullAuto),
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "run 10 rounds" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let combined: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        combined.contains("All 10 rounds finished!"),
        "10 rounds must succeed when MUSED_MCP_MAX_ROUNDS is unset: {combined}"
    );
    assert!(!combined.contains("Reached maximum local MCP tool rounds"));
    let tool_starts = updates
        .iter()
        .filter(|(_, u)| matches!(u, SessionUpdate::ToolCallStart { .. }))
        .count();
    assert_eq!(tool_starts, 10);
    drop(updates);

    // 2. Explicit positive cap: MUSED_MCP_MAX_ROUNDS=2 stops at 2 rounds and emits notice
    let mut cap_env = BTreeMap::new();
    cap_env.insert("MUSED_MCP_MAX_ROUNDS".into(), "2".into());
    let capped_backend = MockBackend::with_env(&tmp, cap_env);
    *capped_backend.turn_streams.lock().await = build_turns(5);
    let capped_sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let capped_agent = MuseACPAgent::new(
        Arc::clone(&capped_backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&capped_sink))),
        Some(AcpMode::FullAuto),
    );
    let capped_sess = capped_agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    capped_agent
        .session_prompt(SessionPromptParams {
            session_id: capped_sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "run capped" })],
        })
        .await
        .unwrap();

    let cap_updates = capped_sink.updates.lock().await;
    let cap_text: String = cap_updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        cap_text.contains("[Reached maximum local MCP tool rounds (2).]"),
        "explicit MUSED_MCP_MAX_ROUNDS=2 must emit cap notice: {cap_text}"
    );
    let cap_starts = cap_updates
        .iter()
        .filter(|(_, u)| matches!(u, SessionUpdate::ToolCallStart { .. }))
        .count();
    assert_eq!(cap_starts, 2);
}

#[tokio::test]
async fn delta_presentation_interleaves_media_inline_and_routes_text_progress_to_thought() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend
        .remote_files
        .lock()
        .await
        .insert("workspace/a.jpg".into(), vec![0xFF, 0xD8, 0xFF, 0xE0]);
    backend
        .remote_files
        .lock()
        .await
        .insert("workspace/b.jpg".into(), vec![0xFF, 0xD8, 0xFF, 0xE0]);

    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "seq": 1, "content": "**1. EN Home**" }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "data": {
                    "images": [{
                        "path": "sandbox://workspace/a.jpg",
                        "label": "EN Home",
                        "mime": "image/jpeg"
                    }]
                }
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "display_text": "Opening the Chinese contact page"
            }
        }));
        q.push_back(json!({
            "seq": 4,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "message_id": "m2", "seq": 2, "content": "**2. EN Contact**" }
        }));
        q.push_back(json!({
            "seq": 5,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "data": {
                    "images": [{
                        "path": "sandbox://workspace/b.jpg",
                        "label": "EN Contact",
                        "mime": "image/jpeg"
                    }]
                }
            }
        }));
        q.push_back(json!({
            "seq": 6,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "capture pages" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let visible: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    let thoughts: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentThoughtChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    let idx_h1 = visible.find("**1. EN Home**").expect("heading 1");
    let idx_img1 = visible.find("a.jpg)").expect("image 1");
    let idx_h2 = visible.find("**2. EN Contact**").expect("heading 2");
    let idx_img2 = visible.find("b.jpg)").expect("image 2");
    assert!(
        idx_h1 < idx_img1 && idx_img1 < idx_h2 && idx_h2 < idx_img2,
        "media must interleave in exact order: {visible}"
    );
    assert!(
        visible.contains("a.jpg)\n\n**2. EN Contact**"),
        "next heading must be separated cleanly by \\n\\n: {visible}"
    );
    assert_eq!(visible.matches("a.jpg)").count(), 1, "no duplicates");
    assert_eq!(visible.matches("b.jpg)").count(), 1, "no duplicates");
    assert!(!visible.contains("Opening the Chinese contact page"));
    assert!(thoughts.contains("Opening the Chinese contact page"));
}

#[tokio::test]
async fn video_presentation_downloads_clip_and_embeds_it_inline() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let remote = "workspace/sessions/s1/gen/clip.mp4";
    let backend = MockBackend::new(&tmp);
    backend
        .remote_files
        .lock()
        .await
        .insert(remote.into(), b"mp4-bytes".to_vec());

    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "seq": 1, "content": "Here is the clip:" }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "video",
                "display_text": "Test clip",
                "data": {
                    "fallback_text": "![Test clip](sandbox://workspace/sessions/s1/gen/clip.mp4)\n",
                    "videos": [{
                        "byte_len": 9,
                        "duration_ms": 7000,
                        "label": "Test clip",
                        "mime": "video/mp4",
                        "missing": false,
                        "path": "sandbox://workspace/sessions/s1/gen/clip.mp4"
                    }]
                }
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "make a clip" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let visible: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    let thoughts: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentThoughtChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    let local = visible
        .split_once("![Test clip](")
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(path, _)| Path::new(path).to_path_buf())
        .unwrap_or_else(|| panic!("video must be embedded inline: {visible:?}"));
    assert_eq!(fs::read(&local).unwrap(), b"mp4-bytes");
    assert!(
        !thoughts.contains("Test clip"),
        "video label must not leak into reasoning: {thoughts:?}"
    );
    assert_eq!(
        backend.download_counts.lock().await.get(remote).copied(),
        Some(1)
    );
}

#[tokio::test]
async fn files_posted_between_turns_are_downloaded_on_the_next_turn() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let files = [("late.mp4", "mp4-bytes"), ("notes.md", "notes")];
    let backend = MockBackend::new(&tmp);
    for (name, body) in files {
        backend
            .remote_files
            .lock()
            .await
            .insert(format!("workspace/gen/{name}"), body.into());
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let session_id = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .session_id;
    let turn = |seq: i64, text: &str| {
        VecDeque::from([
            json!({
                "seq": seq,
                "event_name": "delta.text",
                "payload": {
                    "session_id": "muse-sess-1",
                    "message_id": format!("m{seq}"),
                    "message_seq": seq,
                    "delta": text
                }
            }),
            json!({
                "seq": seq + 1,
                "event_name": "task.status",
                "payload": { "session_id": "muse-sess-1", "status": "completed" }
            }),
        ])
    };
    let ask = |text: &str| SessionPromptParams {
        session_id: session_id.clone(),
        prompt: vec![json!({ "type": "text", "text": text })],
    };

    backend
        .turn_streams
        .lock()
        .await
        .push_back(turn(100, "Rendering in the background."));
    agent.session_prompt(ask("render a clip")).await.unwrap();

    // The render finishes while no turn is running.
    *backend.history_events.lock().await = json!({
        "chat_events": [
            {
                "seq": 105,
                "event_name": "message.assistant",
                "payload": {
                    "session_id": "muse-sess-1",
                    "seq": 105,
                    "content": "Done, see [notes](sandbox://workspace/gen/notes.md)."
                }
            },
            {
                "seq": 106,
                "event_name": "delta.presentation",
                "payload": {
                    "session_id": "muse-sess-1",
                    "seq": 106,
                    "kind": "video",
                    "data": {
                        "videos": [{
                            "path": "sandbox://workspace/gen/late.mp4",
                            "label": "Late clip",
                            "mime": "video/mp4"
                        }]
                    }
                }
            }
        ]
    });
    sink_raw.updates.lock().await.clear();
    backend
        .turn_streams
        .lock()
        .await
        .push_back(turn(110, "Anything else?"));
    agent.session_prompt(ask("status?")).await.unwrap();

    let visible: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    for (name, body) in files {
        let local = visible
            .split(['(', ')'])
            .find(|part| part.ends_with(name) && Path::new(part).is_absolute())
            .unwrap_or_else(|| panic!("{name} must link to a local copy: {visible:?}"));
        assert_eq!(fs::read_to_string(local).unwrap(), body);
    }

    // Muse's history still holds both files, but they were delivered already.
    sink_raw.updates.lock().await.clear();
    backend
        .turn_streams
        .lock()
        .await
        .push_back(turn(120, "You're welcome."));
    agent.session_prompt(ask("thanks")).await.unwrap();
    let repeated = sink_raw.updates.lock().await.iter().any(|(_, u)| {
        matches!(u, SessionUpdate::AgentMessageChunk { content } if content.text.contains("late.mp4"))
    });
    assert!(!repeated, "a delivered file must not be sent again");
}

#[tokio::test]
async fn reopened_chat_links_files_downloaded_on_an_earlier_day() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    for (day, name, body) in [
        ("2026-01-01", "clip.mp4", "older clip"),
        ("2026-01-02", "clip.mp4", "newest clip"),
        ("2026-01-02", "notes.md", "notes"),
    ] {
        let dir = backend.paths().download_dir.join(day).join("muse-ses");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(name), body).unwrap();
    }
    let clip =
        json!({ "path": "sandbox://workspace/gen/clip.mp4", "label": "Clip", "mime": "video/mp4" });
    let notes = json!({ "path": "sandbox://workspace/gen/notes.md", "label": "notes" });
    *backend.history_events.lock().await = json!({
        "chat_events": [
            { "seq": 1, "event_name": "message.user", "payload": { "content": "render a clip" } },
            {
                "seq": 2,
                "event_name": "message.assistant",
                "payload": {
                    "content": "See [notes](sandbox://workspace/gen/notes.md) and [log](sandbox://workspace/gen/never-fetched.log)."
                }
            },
            {
                "seq": 3,
                "event_name": "delta.presentation",
                "payload": { "kind": "video", "data": { "videos": [clip] } }
            },
            {
                "seq": 4,
                "event_name": "delta.presentation",
                "payload": { "kind": "file", "data": { "files": [notes] } }
            }
        ]
    });

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let session_id = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .session_id;
    sink_raw.updates.lock().await.clear();
    agent
        .session_load(mused_acp::protocol::SessionLoadParams {
            session_id,
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let replayed: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    for (name, body) in [("clip.mp4", "newest clip"), ("notes.md", "notes")] {
        let links: Vec<&str> = replayed
            .split(['(', ')'])
            .filter(|part| part.ends_with(name) && Path::new(part).is_absolute())
            .collect();
        assert_eq!(links.len(), 1, "{name} must be linked once: {replayed:?}");
        assert_eq!(fs::read_to_string(links[0]).unwrap(), body);
    }
    assert!(
        replayed.contains("`log` (`workspace/gen/never-fetched.log` — not cached locally)"),
        "{replayed:?}"
    );
    assert!(
        backend.download_counts.lock().await.is_empty(),
        "reopening a chat must not download anything"
    );
}

#[tokio::test]
async fn reopened_chat_links_same_leaf_resources_to_their_own_copies() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    // Structured batch saved a/report.png as report.png and
    // b/report.png as report-2.png, recorded in the bucket index.
    let bucket = backend
        .paths()
        .download_dir
        .join("2026-01-02")
        .join("muse-ses");
    fs::create_dir_all(&bucket).unwrap();
    fs::write(bucket.join("report.png"), "a report").unwrap();
    fs::write(bucket.join("report-2.png"), "b report").unwrap();
    record_downloaded_files(
        &bucket,
        &[
            (
                "workspace/a/report.png".to_string(),
                bucket.join("report.png"),
            ),
            (
                "workspace/b/report.png".to_string(),
                bucket.join("report-2.png"),
            ),
        ],
    )
    .unwrap();
    *backend.history_events.lock().await = json!({
        "chat_events": [
            { "seq": 1, "event_name": "message.user", "payload": { "content": "two reports" } },
            {
                "seq": 2,
                "event_name": "delta.presentation",
                "payload": {
                    "kind": "image",
                    "data": { "images": [
                        {
                            "label": "A report",
                            "mime": "image/png",
                            "path": "sandbox://workspace/a/report.png"
                        },
                        {
                            "label": "B report",
                            "mime": "image/png",
                            "path": "sandbox://workspace/b/report.png"
                        }
                    ] }
                }
            },
            {
                "seq": 3,
                "event_name": "message.assistant",
                "payload": {
                    "content": "Inline [b](sandbox://workspace/b/report.png) too."
                }
            }
        ]
    });

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let session_id = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .session_id;
    sink_raw.updates.lock().await.clear();
    agent
        .session_load(mused_acp::protocol::SessionLoadParams {
            session_id,
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let replayed: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    // A links report.png, B (structured and inline) links
    // report-2.png; neither steals the other's copy.
    let links_to = |name: &str| -> Vec<&str> {
        replayed
            .split(['(', ')'])
            .filter(|part| {
                let path = Path::new(part);
                path.is_absolute() && path.file_name().is_some_and(|leaf| leaf == name)
            })
            .collect()
    };
    let plain = links_to("report.png");
    let suffixed = links_to("report-2.png");
    assert_eq!(plain.len(), 1, "a must link report.png once: {replayed:?}");
    assert_eq!(fs::read_to_string(plain[0]).unwrap(), "a report");
    assert_eq!(
        suffixed.len(),
        2,
        "b must link report-2.png in presentation and inline text: {replayed:?}"
    );
    assert_eq!(fs::read_to_string(suffixed[0]).unwrap(), "b report");
    assert!(
        backend.download_counts.lock().await.is_empty(),
        "reopening a chat must not download anything"
    );
}

#[tokio::test]
async fn failed_download_keeps_the_copy_already_on_disk() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let dir = download_dir_for(
        Some(&backend.paths().download_dir),
        Some("muse-sess-1"),
        None,
    );
    fs::create_dir_all(&dir).unwrap();
    let names = ["notes.md", "clip.mp4"];
    for name in names {
        fs::write(dir.join(name), "earlier copy").unwrap();
        backend
            .fail_downloads
            .lock()
            .await
            .insert(format!("workspace/gen/{name}"), "VM unreachable".into());
    }
    backend.stream_events.lock().await.extend([
        json!({
            "seq": 1,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m1",
                "seq": 1,
                "content": "Same files: [notes](sandbox://workspace/gen/notes.md)"
            }
        }),
        json!({
            "seq": 2,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "video",
                "data": { "videos": [{ "path": "sandbox://workspace/gen/clip.mp4" }] }
            }
        }),
        json!({
            "seq": 3,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }),
    ]);

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let session_id = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .session_id;
    agent
        .session_prompt(SessionPromptParams {
            session_id,
            prompt: vec![json!({ "type": "text", "text": "show them again" })],
        })
        .await
        .unwrap();

    let visible: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(visible.matches("VM unreachable").count(), 2, "{visible}");
    let kept: Vec<&str> = names
        .into_iter()
        .filter(|name| fs::read_to_string(dir.join(name)).is_ok_and(|s| s == "earlier copy"))
        .collect();
    assert_eq!(kept, names);
}

#[tokio::test]
async fn auto_download_limit_is_configurable_and_oversized_files_name_the_manual_command() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let two_mb = 2 * 1024 * 1024;
    let backend = MockBackend::with_env(
        &tmp,
        BTreeMap::from([("MUSED_AUTO_DOWNLOAD_MAX_MB".into(), "1".into())]),
    );
    {
        let mut remote = backend.remote_files.lock().await;
        remote.insert("workspace/gen/big.mp4".into(), vec![0; two_mb]);
        remote.insert("workspace/gen/unsized.zip".into(), vec![0; two_mb]);
        remote.insert("workspace/gen/small.mp4".into(), b"small".to_vec());
    }
    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m1",
                "seq": 1,
                "content": "All set: [bundle](sandbox://workspace/gen/unsized.zip)"
            }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "video",
                "data": {
                    "videos": [
                        { "path": "sandbox://workspace/gen/big.mp4", "byte_len": two_mb },
                        { "path": "sandbox://workspace/gen/small.mp4", "byte_len": 5 }
                    ]
                }
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "make clips" })],
        })
        .await
        .unwrap();

    let visible: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(visible.contains("small.mp4)"), "{visible}");
    assert!(
        visible.contains("`/download workspace/gen/big.mp4`"),
        "{visible}"
    );
    assert!(!visible.contains("big.mp4)"), "{visible}");
    assert!(!visible.contains("unsized.zip)"), "{visible}");
    // A declared size over the limit is rejected up front instead of streaming bytes to discard.
    let counts = backend.download_counts.lock().await;
    assert_eq!(counts.get("workspace/gen/big.mp4"), None);
}

#[tokio::test]
async fn sandbox_workspace_inline_image_rewrites_and_rejects_traversal() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend.remote_files.lock().await.insert(
        "workspace/your_files/foo.jpg".into(),
        vec![0xFF, 0xD8, 0xFF, 0xE0],
    );

    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "delta.message_start",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "delta.text_append",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m1",
                "message_seq": 1,
                "delta": "Good: ![Shot](sandbox://workspace/your_files/foo.jpg)\nBad: ![Bad](sandbox://workspace/../../etc/passwd)"
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.message_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "sandbox test" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let visible: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert!(visible.contains("![Shot]("));
    assert!(visible.contains("foo.jpg)"));
    assert!(!visible.contains("![Bad]("));
    assert!(!visible.contains("sandbox://workspace/your_files/foo.jpg"));
    assert!(visible.contains("`Bad` (`sandbox://workspace/../../etc/passwd` — not downloaded:"));

    let counts = backend.download_counts.lock().await;
    assert_eq!(counts.get("workspace/your_files/foo.jpg").copied(), Some(1));
    assert_eq!(counts.len(), 1, "traversal must never trigger download_raw");
}

#[tokio::test]
async fn live_wire_delta_presentation_and_session_load_replay() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend.remote_files.lock().await.insert(
        "workspace/your_files/yodeput-screenshots/01-en-home.jpg".into(),
        vec![0xFF, 0xD8, 0xFF, 0xE0],
    );
    backend.remote_files.lock().await.insert(
        "workspace/your_files/yodeput-screenshots/yodeput-xyz-screenshots.zip".into(),
        vec![0x50, 0x4B, 0x03, 0x04],
    );

    let live_events = vec![
        // 1. browser_task with internal .hatch-browser thumbnail + repeated display_text
        json!({
            "seq": 1088,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "browser_task",
                "display_text": "Screenshot contact page",
                "data": {
                    "activity_title": "Screenshot contact page",
                    "status": "running",
                    "latest_screenshot": {
                        "url": "sandbox://workspace/.hatch-browser/thumb-1.jpg"
                    }
                }
            }
        }),
        json!({
            "seq": 1089,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "browser_task",
                "display_text": "Screenshot contact page",
                "data": {
                    "latest_screenshot": {
                        "url": "sandbox://workspace/.hatch-browser/thumb-2.jpg"
                    }
                }
            }
        }),
        // 2. Assistant heading + kind: "image"
        json!({
            "seq": 1147,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-img",
                "seq": 1147,
                "content": "**1. EN home**"
            }
        }),
        json!({
            "seq": 1148,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "image",
                "data": {
                    "images": [{
                        "label": "EN home",
                        "mime": "image/jpeg",
                        "byte_len": 227522,
                        "missing": false,
                        "path": "sandbox://workspace/your_files/yodeput-screenshots/01-en-home.jpg"
                    }]
                }
            }
        }),
        // 3. Assistant colon prompt + singular kind: "file"
        json!({
            "seq": 1168,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-zip",
                "seq": 1168,
                "content": "All 12 in one file:"
            }
        }),
        json!({
            "seq": 1169,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "file",
                "data": {
                    "file": {
                        "label": "yodeput-xyz-screenshots.zip",
                        "mime": "application/zip",
                        "byte_len": 1514230,
                        "missing": false,
                        "path": "sandbox://workspace/your_files/yodeput-screenshots/yodeput-xyz-screenshots.zip"
                    }
                }
            }
        }),
        json!({
            "seq": 1170,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }),
    ];

    {
        let mut q = backend.stream_events.lock().await;
        for ev in &live_events {
            q.push_back(ev.clone());
        }
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "capture all" })],
        })
        .await
        .unwrap();

    // Verify browser_task thumbnail was NEVER downloaded and duplicate status was deduplicated
    let dl_counts = backend.download_counts.lock().await;
    assert!(!dl_counts.keys().any(|k| k.contains(".hatch-browser")));
    assert_eq!(
        dl_counts
            .get("workspace/your_files/yodeput-screenshots/01-en-home.jpg")
            .copied(),
        Some(1)
    );
    assert_eq!(
        dl_counts
            .get("workspace/your_files/yodeput-screenshots/yodeput-xyz-screenshots.zip")
            .copied(),
        Some(1)
    );
    drop(dl_counts);

    let updates = sink_raw.updates.lock().await;
    let visible: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    let thoughts: Vec<&str> = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentThoughtChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert_eq!(
        thoughts
            .iter()
            .filter(|t| t.contains("Screenshot contact page"))
            .count(),
        1,
        "repeated browser_task display_text must be deduplicated: {thoughts:?}"
    );
    assert!(!visible.contains(".hatch-browser"));
    assert!(
        visible.contains("![EN home]("),
        "image label preserved: {visible}"
    );
    assert!(
        visible.contains("All 12 in one file: [yodeput-xyz-screenshots.zip]("),
        "singular file attaches inline after colon with single space: {visible}"
    );
    assert!(
        visible.contains("(1.4 MB)"),
        "file size formatted cleanly: {visible}"
    );
    drop(updates);

    // Now verify session/load replay preserves exact interleaved placement & skips browser_task
    *backend.history_events.lock().await = json!({
        "chat_events": [
            {
                "seq": 1088,
                "event_name": "delta.presentation",
                "payload": {
                    "kind": "browser_task",
                    "display_text": "Screenshot contact page",
                    "data": { "latest_screenshot": { "url": "sandbox://workspace/.hatch-browser/thumb-1.jpg" } }
                }
            },
            {
                "seq": 1147,
                "event_name": "message.assistant",
                "payload": { "content": "**1. EN home**" }
            },
            {
                "seq": 1148,
                "event_name": "delta.presentation",
                "payload": {
                    "kind": "image",
                    "data": {
                        "images": [{
                            "label": "EN home",
                            "mime": "image/jpeg",
                            "path": "sandbox://workspace/your_files/yodeput-screenshots/01-en-home.jpg"
                        }]
                    }
                }
            },
            {
                "seq": 1168,
                "event_name": "message.assistant",
                "payload": { "content": "All 12 in one file:" }
            },
            {
                "seq": 1169,
                "event_name": "delta.presentation",
                "payload": {
                    "kind": "file",
                    "data": {
                        "file": {
                            "label": "yodeput-xyz-screenshots.zip",
                            "mime": "application/zip",
                            "byte_len": 1514230,
                            "path": "sandbox://workspace/your_files/yodeput-screenshots/yodeput-xyz-screenshots.zip"
                        }
                    }
                }
            },
            {
                "seq": 1170,
                "event_name": "delta.presentation",
                "payload": {
                    "kind": "image",
                    "data": {
                        "images": [{
                            "label": "Uncached shot",
                            "mime": "image/jpeg",
                            "path": "sandbox://workspace/your_files/not-on-disk.jpg"
                        }]
                    }
                }
            }
        ]
    });

    sink_raw.updates.lock().await.clear();
    agent
        .session_load(mused_acp::protocol::SessionLoadParams {
            session_id: new_res.session_id.clone(),
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let replayed: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert!(!replayed.contains(".hatch-browser"));
    assert!(!replayed.contains("sandbox://"));
    assert!(replayed.contains("**1. EN home**\n\n![EN home]("));
    assert!(replayed.contains("All 12 in one file: [yodeput-xyz-screenshots.zip]("));
    assert!(replayed
        .contains("`Uncached shot` (`workspace/your_files/not-on-disk.jpg` — not cached locally)"));
}

#[tokio::test]
async fn subagent_and_browser_task_completion_waits_for_root_agent_followup_in_same_turn() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    backend.remote_files.lock().await.insert(
        "workspace/shots/01.jpg".into(),
        vec![0xFF, 0xD8, 0xFF, 0xE0],
    );

    {
        let mut q = backend.stream_events.lock().await;
        // 1. Root agent starts, sends interim "On it" + spawns browser subagent, then pauses.
        q.push_back(json!({
            "seq": 1,
            "event_name": "task.status",
            "payload": { "session_id": "muse-sess-1", "status": "running" }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "message_id": "m0", "seq": 1, "content": "On it — opening VM browser." }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "subagent.started",
            "payload": { "session_id": "muse-sess-1", "active_subagent_count": 1 }
        }));
        q.push_back(json!({
            "seq": 4,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "browser_task",
                "display_text": "Opening 01-en-home",
                "data": { "display_state": "running", "status": "Running" }
            }
        }));
        q.push_back(json!({
            "seq": 5,
            "event_name": "task.status",
            "payload": { "session_id": "muse-sess-1", "status": "completed" }
        }));
        // 2. Browser subagent completes (active_subagent_count drops to 0).
        // Previously, streaming.rs broke out IMMEDIATELY here before the root agent resumed.
        q.push_back(json!({
            "seq": 6,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "browser_task",
                "display_text": "Finished screenshots",
                "data": { "display_state": "completed", "status": "Completed" }
            }
        }));
        q.push_back(json!({
            "seq": 7,
            "event_name": "subagent.completed",
            "payload": { "session_id": "muse-sess-1", "active_subagent_count": 0 }
        }));
        // 3. Root agent wakes back up inside the grace period and emits final screenshots.
        q.push_back(json!({
            "seq": 8,
            "event_name": "task.status",
            "payload": { "session_id": "muse-sess-1", "status": "running" }
        }));
        q.push_back(json!({
            "seq": 9,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "seq": 2, "content": "**01 EN Home**" }
        }));
        q.push_back(json!({
            "seq": 10,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "image",
                "data": {
                    "images": [{
                        "path": "sandbox://workspace/shots/01.jpg",
                        "label": "01-en-home",
                        "mime": "image/jpeg"
                    }]
                }
            }
        }));
        q.push_back(json!({
            "seq": 11,
            "event_name": "task.status",
            "payload": { "session_id": "muse-sess-1", "status": "completed" }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "screenshot site" })],
        })
        .await
        .unwrap();

    let visible: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert!(
        visible.contains("On it — opening VM browser."),
        "visible={visible}"
    );
    assert!(
        visible.contains("**01 EN Home**\n\n![01-en-home]("),
        "final root-agent screenshots must arrive in Turn 1 without premature exit: {visible}"
    );
    assert!(visible.contains("01.jpg)"), "visible={visible}");
}

#[tokio::test]
async fn context_window_meter_emits_usage_update_prompt_usage_status_and_context_slash() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);

    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "delta.thinking",
            "payload": { "session_id": "muse-sess-1", "text": "Checking files..." }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "seq": 1, "content": "Hello from Muse with context tracking." }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );

    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // session/new emits initial UsageUpdate { used: 0, size: 200000 } from model.get
    {
        let updates = sink_raw.updates.lock().await;
        assert!(
            updates.iter().any(|(_, u)| matches!(
                u,
                SessionUpdate::UsageUpdate {
                    used: 0,
                    size: 200_000
                }
            )),
            "expected initial 0/200000 UsageUpdate on session/new"
        );
    }

    sink_raw.updates.lock().await.clear();
    let prompt_res = agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![
                json!({ "type": "text", "text": "Explain how Rust ownership works in detail." }),
            ],
        })
        .await
        .unwrap();

    let usage = prompt_res
        .usage
        .expect("PromptResponse.usage should be populated");
    assert!(usage.total_tokens > 0);
    assert!(usage.input_tokens.unwrap_or(0) > 0);
    assert!(usage.output_tokens.unwrap_or(0) > 0);

    {
        let updates = sink_raw.updates.lock().await;
        assert!(
            updates.iter().any(|(_, u)| matches!(
                u,
                SessionUpdate::UsageUpdate { used, size: 200_000 } if *used > 0
            )),
            "expected live UsageUpdate with used > 0 after prompt"
        );
    }

    // /status includes Context line
    sink_raw.updates.lock().await.clear();
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/status" })],
        })
        .await
        .unwrap();
    let status_text: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        status_text.contains("- **Context:** ~") && status_text.contains("/ 200k tokens"),
        "expected Context line in /status: {status_text}"
    );

    // /context emits detailed per-category Markdown breakdown
    sink_raw.updates.lock().await.clear();
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/context" })],
        })
        .await
        .unwrap();
    let ctx_text: String = sink_raw
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(ctx_text.contains("- **Context window:**"), "{ctx_text}");
    assert!(ctx_text.contains("- **User prompts:**"), "{ctx_text}");
    assert!(ctx_text.contains("- **Assistant replies:**"), "{ctx_text}");
    assert!(
        ctx_text.contains("- **Thoughts & commentary:**"),
        "{ctx_text}"
    );
    assert!(
        ctx_text.contains("- **Muse compactions detected:** 0"),
        "{ctx_text}"
    );

    // Compaction reset + upstream exact override unit verification
    let history = vec![
        json!({ "event_name": "message.user", "payload": { "content": "a".repeat(4000) } }),
        json!({ "event_name": "compaction", "payload": { "compaction": { "summary": true }, "content": "Short summary." } }),
        json!({ "event_name": "message.user", "payload": { "content": "After compaction" } }),
    ];
    let after_compact = mused_acp::context::compute_context_from_history(&history, 350_000);
    assert_eq!(after_compact.compaction_count, 1);
    assert!(
        after_compact.used_tokens() < 50,
        "compaction should reset pre-compaction tokens, got {}",
        after_compact.used_tokens()
    );
}

#[tokio::test]
async fn auto_title_plan_tool_kinds_and_subagent_cards_emit_structured_acp_updates() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "sessions.updated",
            "payload": { "session_id": "muse-sess-1", "title": "Audit Rust ACP Streaming" }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "plan.updated",
            "payload": {
                "session_id": "muse-sess-1",
                "entries": [
                    { "content": "Inspect codebase", "status": "completed", "priority": "high" },
                    { "content": "Run tests", "status": "in_progress", "priority": "medium" }
                ]
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "tool_call.started",
            "payload": {
                "session_id": "muse-sess-1",
                "tool_call_id": "vm-read-1",
                "tool_name": "read_file",
                "arguments": { "path": "Cargo.toml", "line": 12 }
            }
        }));
        q.push_back(json!({
            "seq": 4,
            "event_name": "tool_call.started",
            "payload": {
                "session_id": "muse-sess-1",
                "tool_call_id": "vm-bash-1",
                "tool_name": "bash",
                "arguments": { "command": "cargo test" }
            }
        }));
        q.push_back(json!({
            "seq": 5,
            "event_name": "subagent.started",
            "payload": {
                "session_id": "muse-sess-1",
                "subagent_id": "sub-42",
                "title": "Code Reviewer",
                "active_subagent_count": 1
            }
        }));
        q.push_back(json!({
            "seq": 6,
            "event_name": "subagent.completed",
            "payload": {
                "session_id": "muse-sess-1",
                "subagent_id": "sub-42",
                "summary": "All checks passed",
                "active_subagent_count": 0
            }
        }));
        q.push_back(json!({
            "seq": 7,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "seq": 1, "content": "Done." }
        }));
        q.push_back(json!({
            "seq": 8,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }));
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        None,
    );
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    sink_raw.updates.lock().await.clear();
    agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "audit repo" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    // #3 Auto-title sync
    assert!(updates.iter().any(|(_, u)| matches!(
        u,
        SessionUpdate::SessionInfoUpdate { title: Some(t) } if t == "Audit Rust ACP Streaming"
    )));
    // #4 Structured plan
    assert!(updates.iter().any(|(_, u)| matches!(
        u,
        SessionUpdate::Plan { entries, .. }
            if entries.len() == 2
                && entries[0].content == "Inspect codebase"
                && entries[0].status == "completed"
                && entries[1].status == "in_progress"
    )));
    // #5 Proper VM tool-call kinds & locations
    assert!(updates.iter().any(|(_, u)| matches!(
        u,
        SessionUpdate::ToolCallStart {
            tool_call_id,
            kind,
            locations: Some(locs),
            ..
        } if tool_call_id == "vm-read-1"
            && kind == "read"
            && locs.iter().any(|l| l.path == "Cargo.toml" && l.line == Some(12))
    )));
    assert!(updates.iter().any(|(_, u)| matches!(
        u,
        SessionUpdate::ToolCallStart {
            tool_call_id,
            kind,
            ..
        } if tool_call_id == "vm-bash-1" && kind == "execute"
    )));
    // #8 Cloud subagent tool cards
    assert!(updates.iter().any(|(_, u)| matches!(
        u,
        SessionUpdate::ToolCallStart {
            tool_call_id,
            title,
            status,
            ..
        } if tool_call_id == "subagent-sub-42"
            && title == "Subagent: Code Reviewer"
            && status == "in_progress"
    )));
    assert!(updates.iter().any(|(_, u)| matches!(
        u,
        SessionUpdate::ToolCallProgress {
            tool_call_id,
            status,
            ..
        } if tool_call_id == "subagent-sub-42" && status == "completed"
    )));
}

#[tokio::test]
async fn browser_task_card_attaches_confined_screenshot_and_slash_browser_controls() {
    let tmp = tempfile::tempdir().unwrap();
    let backend = MockBackend::new(&tmp);
    backend.remote_files.lock().await.insert(
        "workspace/.hatch-browser/shot-live.jpg".to_string(),
        b"\xff\xd8\xff\xe0LIVE_SHOT".to_vec(),
    );
    backend.json_responses.lock().await.insert(
        "browser_task.get".into(),
        json!({
            "task_id": "bt-live-7",
            "status": "running",
            "active_tab": { "url": "https://example.org/app" },
            "lease": { "control_owner": "user", "takeover_id": "tk-7" }
        }),
    );
    backend.json_responses.lock().await.insert(
        "browser_task.present".into(),
        json!({ "presented_task_id": "bt-live-7" }),
    );
    backend.json_responses.lock().await.insert(
        "browser_task.takeover".into(),
        json!({ "lease": { "control_owner": "user", "takeover_id": "tk-7" } }),
    );
    backend.json_responses.lock().await.insert(
        "browser_task.release".into(),
        json!({ "ok": true, "lease": { "control_owner": "agent" } }),
    );
    backend
        .json_responses
        .lock()
        .await
        .insert("browser_task.stop".into(), json!({ "ok": true }));

    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 10,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "browser_task",
                "display_text": "Browsing example.org",
                "data": {
                    "browser_task_id": "bt-live-7",
                    "status": "running",
                    "current_site": { "domain": "example.org", "url": "https://example.org/app" },
                    "latest_screenshot": {
                        "url": "sandbox://workspace/.hatch-browser/shot-live.jpg"
                    }
                }
            }
        }));
        q.push_back(json!({
            "seq": 11,
            "event_name": "delta.text",
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": "m-b1",
                "delta": "Opened the page."
            }
        }));
        q.push_back(json!({
            "seq": 12,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": "muse-sess-1",
                "kind": "browser_task",
                "display_text": "Finished browsing",
                "data": {
                    "browser_task_id": "bt-live-7",
                    "status": "completed"
                }
            }
        }));
        q.push_back(json!({
            "seq": 13,
            "event_name": "task.status",
            "payload": { "session_id": "muse-sess-1", "status": "completed" }
        }));
    }

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: tmp.path().display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Open example.org" })],
        })
        .await
        .unwrap();

    let updates = sink.updates.lock().await.clone();
    let visible: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(visible.contains("Opened the page."));
    assert!(
        !visible.contains(".hatch-browser") && !visible.contains("vm-browser-"),
        "internal browser thumbnail must NEVER leak to visible chat text: {visible}"
    );
    assert!(
        !backend
            .download_counts
            .lock()
            .await
            .keys()
            .any(|k| k.contains(".hatch-browser")),
        "internal browser thumbnails must not be eagerly downloaded during streaming"
    );
    assert!(
        updates.iter().any(|(_, u)| matches!(
            u,
            SessionUpdate::ToolCallStart {
                tool_call_id,
                title,
                raw_input: Some(meta),
                ..
            } if tool_call_id == "browser-bt-live-7"
                && title.starts_with("Muse VM Browser")
                && meta.get("browser_task_id").and_then(|v| v.as_str()) == Some("bt-live-7")
        )),
        "Muse VM Browser card should include browser_task_id metadata"
    );

    // Now test /browser takeover -> /browser release -> /browser stop using remembered last_browser_task_id
    sink.updates.lock().await.clear();
    for cmd in [
        "/browser",
        "/browser takeover",
        "/browser release",
        "/browser stop",
    ] {
        agent
            .session_prompt(SessionPromptParams {
                session_id: sess.session_id.clone(),
                prompt: vec![json!({ "type": "text", "text": cmd })],
            })
            .await
            .unwrap();
    }

    let slash_out: String = sink
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(slash_out.contains("bt-live-7"), "slash output: {slash_out}");
    assert!(
        slash_out.contains("You now have control"),
        "slash output: {slash_out}"
    );
    assert!(
        slash_out.contains("Handed browser control back"),
        "slash output: {slash_out}"
    );
    assert!(slash_out.contains("stopped"), "slash output: {slash_out}");
}

#[tokio::test]
async fn stdio_mcp_client_multiplexes_slow_preview_open_and_fast_agent_message() {
    use mused_acp::mcp_bridge::{McpClient, StdioMcpClient};

    let tmp = TempDir::new().unwrap();
    let script = tmp.path().join("mock_multiplex_mcp.py");
    fs::write(
        &script,
        r#"import json, sys, threading, time

write_lock = threading.Lock()

def send(obj):
    with write_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def handle(req):
    rid = req.get("id")
    method = req.get("method")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": "2025-03-26", "capabilities": {}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": rid, "result": {"tools": [
            {"name": "preview_open", "description": "slow preview"},
            {"name": "t3_thread_send", "description": "fast send"}
        ]}})
    elif method == "tools/call":
        name = req.get("params", {}).get("name")
        if name == "preview_open":
            time.sleep(1.0)
            send({"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": "preview-opened"}]}})
        elif name == "t3_thread_send":
            send({"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": "message-sent"}]}})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    if req.get("id") is None:
        continue
    threading.Thread(target=handle, args=(req,), daemon=True).start()
"#,
    )
    .unwrap();

    let client = Arc::new(StdioMcpClient::new(
        "t3-code",
        "python3",
        vec![script.display().to_string()],
        BTreeMap::new(),
        None,
    ));

    // Warm initialize + list_tools
    let tools = client.list_tools(Duration::from_secs(5)).await.unwrap();
    assert_eq!(tools.len(), 2);

    // Launch slow `preview_open` (1.0s) and fast `t3_thread_send` concurrently on the same stdio server.
    let c_slow = Arc::clone(&client);
    let c_fast = Arc::clone(&client);
    let t0 = tokio::time::Instant::now();

    let slow_task = tokio::spawn(async move {
        let res = c_slow
            .call_tool(
                "preview_open",
                &json!({ "url": "http://127.0.0.1:9999" }),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        (res, t0.elapsed())
    });

    // Small head-start so `preview_open` is definitely in-flight first.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let fast_start = tokio::time::Instant::now();
    let (fast_text, fast_err) = c_fast
        .call_tool(
            "t3_thread_send",
            &json!({ "threadId": "main", "message": "hi" }),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    let fast_elapsed = fast_start.elapsed();

    assert!(!fast_err);
    assert_eq!(fast_text, "message-sent");
    assert!(
        fast_elapsed < Duration::from_millis(500),
        "t3_thread_send was head-of-line blocked by slow preview_open! took {fast_elapsed:?}"
    );

    let ((slow_text, slow_err), _slow_elapsed) = slow_task.await.unwrap();
    assert!(!slow_err);
    assert_eq!(slow_text, "preview-opened");
    client.close().await;
}

#[tokio::test]
async fn local_mcp_tool_call_dispatches_immediately_while_browser_task_and_subagent_stay_active() {
    let tmp = TempDir::new().unwrap();
    let log_file = tmp.path().join("mcp_calls.jsonl");
    let script = tmp.path().join("mock_t3_mcp.py");
    fs::write(
        &script,
        r#"import json, sys, threading, time

log_path = sys.argv[1]
write_lock = threading.Lock()

def send(obj):
    with write_lock:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

def log_call(name, args):
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({"name": name, "args": args}) + "\n")

def handle(req):
    rid = req.get("id")
    method = req.get("method")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": "2025-03-26", "capabilities": {}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": rid, "result": {"tools": [
            {"name": "tool_call", "description": "T3 deferred tool caller"},
            {"name": "preview_open", "description": "Open preview panel"}
        ]}})
    elif method == "tools/call":
        params = req.get("params", {})
        name = params.get("name")
        args = params.get("arguments", {})
        log_call(name, args)
        if name == "preview_open":
            time.sleep(0.6)
            send({"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": "preview-ok"}]}})
        else:
            send({"jsonrpc": "2.0", "id": rid, "result": {"content": [{"type": "text", "text": "sent-to-main-thread"}]}})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    if req.get("id") is None:
        continue
    threading.Thread(target=handle, args=(req,), daemon=True).start()
"#,
    )
    .unwrap();

    let mut extra_env = BTreeMap::new();
    extra_env.insert("MUSED_TOOL_CALL_DISPATCH_DEBOUNCE_MS".into(), "120".into());
    let backend = MockBackend::with_env(&tmp, extra_env);

    // Round 1: browser_task + cloud subagent + task.status=running are ALL STILL ACTIVE,
    // and stream stays open (`_hold_ms: 8000`). Muse emits a `mused-tool-call` to send a message
    // to another agent (`t3_thread_send`). Split-lane MUST dispatch it immediately without waiting!
    let mut round1 = VecDeque::new();
    round1.push_back(json!({
        "seq": 100,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "running" }
    }));
    round1.push_back(json!({
        "seq": 101,
        "event_name": "subagent.started",
        "payload": { "session_id": "muse-sess-1", "subagent_id": "sub-e2e", "title": "E2E Runner" }
    }));
    round1.push_back(json!({
        "seq": 102,
        "event_name": "delta.presentation",
        "payload": {
            "session_id": "muse-sess-1",
            "kind": "browser_task",
            "display_text": "Testing ujiaja.sbs",
            "data": {
                "browser_task_id": "bt-split-1",
                "status": "running",
                "current_site": { "domain": "ujiaja.sbs", "url": "https://ujiaja.sbs" }
            }
        }
    }));
    round1.push_back(json!({
        "seq": 103,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-send-1",
            "delta": "Siap, kukirim sekarang ke thread utama:\n\n```mused-tool-call\n{\"server\":\"t3-code\",\"tool\":\"tool_call\",\"arguments\":{\"name\":\"t3_thread_send\",\"arguments\":{\"threadId\":\"main-1\",\"message\":\"SMTP ready\"}}}\n```\n"
        }
    }));
    round1.push_back(json!({
        "seq": 104,
        "event_name": "delta.message_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-send-1" }
    }));
    // Stream remains open because browser/subagent are still running!
    round1.push_back(json!({ "_hold_ms": 8000 }));

    // Round 2: receives `[Local MCP Tool Results]`, gets another update for the SAME browser_task_id
    // (must NOT re-fire `preview_open`!), then finishes cleanly.
    let mut round2 = VecDeque::new();
    round2.push_back(json!({
        "seq": 105,
        "event_name": "delta.presentation",
        "payload": {
            "session_id": "muse-sess-1",
            "kind": "browser_task",
            "display_text": "Still testing ujiaja.sbs",
            "data": {
                "browser_task_id": "bt-split-1",
                "status": "completed"
            }
        }
    }));
    round2.push_back(json!({
        "seq": 106,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-send-2",
            "delta": "Sudah terkirim ke thread utama!"
        }
    }));
    round2.push_back(json!({
        "seq": 107,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(round1);
        ts.push_back(round2);
    }

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: tmp.path().display().to_string(),
            mcp_servers: Some(vec![json!({
                "name": "t3-code",
                "type": "stdio",
                "command": "python3",
                "args": [script.display().to_string(), log_file.display().to_string()]
            })]),
            ..Default::default()
        })
        .await
        .unwrap();

    let t0 = tokio::time::Instant::now();
    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Kirim detail SMTP ke thread utama" })],
        })
        .await
        .unwrap();
    let elapsed = t0.elapsed();

    assert_eq!(res.stop_reason, "end_turn");
    assert!(
        elapsed < Duration::from_secs(3),
        "Local MCP tool call waited on active browser/subagent instead of splitting lanes! took {elapsed:?}"
    );

    // Verify `[Local MCP Tool Results]` was sent back to Muse in Round 2 with `sent-to-main-thread`.
    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(
        stream_msgs.len(),
        2,
        "expected 2 chat.stream rounds: {stream_msgs:?}"
    );
    assert!(
        stream_msgs[1].contains("[Local MCP Tool Results]")
            && stream_msgs[1].contains("sent-to-main-thread"),
        "Round 2 must carry the t3_thread_send tool result: {}",
        stream_msgs[1]
    );

    // Give background preview_open task a brief moment to log if it was still running, then verify
    // `preview_open` was called AT MOST ONCE across both rounds for `bt-split-1`.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let logged = fs::read_to_string(&log_file).unwrap_or_default();
    let preview_count = logged
        .lines()
        .filter(|l| l.contains("\"preview_open\""))
        .count();
    let send_count = logged
        .lines()
        .filter(|l| l.contains("\"tool_call\""))
        .count();
    assert_eq!(
        send_count, 1,
        "expected exactly 1 t3_thread_send call: {logged}"
    );
    assert!(
        preview_count <= 1,
        "preview_open must fire at most once per browser_task_id across rounds: {logged}"
    );
    agent.shutdown().await;
}

#[tokio::test]
async fn overlapping_session_prompt_cancels_prior_turn_cleanly() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);

    // First turn stalls on an open stream; second turn finishes quickly.
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1", "delta": "working..." }
    }));
    turn1.push_back(json!({ "_hold_ms": 10000 }));

    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 2,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": "m2", "delta": "second-turn-ok" }
    }));
    turn2.push_back(json!({
        "seq": 3,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = Arc::new(MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    ));
    let sess = agent
        .session_new(SessionNewParams {
            cwd: tmp.path().display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let a1 = Arc::clone(&agent);
    let sid1 = sess.session_id.clone();
    let first = tokio::spawn(async move {
        a1.session_prompt(SessionPromptParams {
            session_id: sid1,
            prompt: vec![json!({ "type": "text", "text": "first prompt" })],
        })
        .await
        .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    let second_res = agent
        .session_steering(SessionSteeringParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "second prompt" })],
            message: None,
        })
        .await
        .unwrap();
    let first_res = first.await.unwrap();

    assert_eq!(first_res.stop_reason, "cancelled");
    assert_eq!(second_res.stop_reason, "end_turn");
}

#[tokio::test]
async fn commentary_mused_tool_call_block_is_captured_and_executed() {
    let tmp = TempDir::new().unwrap();
    fs::write(tmp.path().join("hello.txt"), "world").unwrap();
    let backend = MockBackend::new(&tmp);

    // Round 1: Muse writes prose in `message`, then emits ```mused-tool-call``` inside a
    // `commentary` message (matching live seq=5510 + seq=5511).
    let mut round1 = VecDeque::new();
    round1.push_back(json!({
        "seq": 10,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-prose",
            "delta": "Mulai cek workspace:"
        }
    }));
    round1.push_back(json!({
        "seq": 11,
        "event_name": "delta.message_start",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-comm-tool",
            "metadata": { "message_kind": "commentary", "public_commentary": true }
        }
    }));
    round1.push_back(json!({
        "seq": 12,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-comm-tool",
            "delta": "```mused-tool-call\n{\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"hello.txt\"}}\n```\n"
        }
    }));
    round1.push_back(json!({
        "seq": 13,
        "event_name": "delta.message_done",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-comm-tool"
        }
    }));

    // Round 2: Muse receives `[Local MCP Tool Results]` containing `world`.
    let mut round2 = VecDeque::new();
    round2.push_back(json!({
        "seq": 14,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-final",
            "delta": "Isi file: world"
        }
    }));
    round2.push_back(json!({
        "seq": 15,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(round1);
        ts.push_back(round2);
    }

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: tmp.path().display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Baca hello.txt" })],
        })
        .await
        .unwrap();
    assert_eq!(res.stop_reason, "end_turn");

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 2);
    assert!(
        stream_msgs[1].contains("[Local MCP Tool Results]") && stream_msgs[1].contains("world"),
        "commentary tool call must execute and return file content: {}",
        stream_msgs[1]
    );

    let thoughts: String = sink
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentThoughtChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        !thoughts.contains("mused-tool-call"),
        "raw mused-tool-call fence must be stripped from thoughts: {thoughts}"
    );
}

#[tokio::test]
async fn auto_skills_catalog_and_read_skill_load_workspace_and_user_skills_safely() {
    let tmp = TempDir::new().unwrap();
    let project = tmp.path().join("my-repo");
    fs::create_dir_all(&project).unwrap();

    // Workspace skill inside active project cwd
    let ws_skill_dir = project.join(".agents").join("skills").join("repo-guide");
    fs::create_dir_all(&ws_skill_dir).unwrap();
    fs::write(
        ws_skill_dir.join("SKILL.md"),
        "---\nname: repo-guide\ndescription: Project architecture rules.\n---\nAlways run cargo test.\n",
    )
    .unwrap();

    // User-space skill outside project cwd (under isolated HOME/.gemini/config/skills)
    let user_skill_dir = tmp
        .path()
        .join("home")
        .join(".gemini")
        .join("config")
        .join("skills")
        .join("global-style");
    fs::create_dir_all(&user_skill_dir).unwrap();
    fs::write(
        user_skill_dir.join("SKILL.md"),
        "---\nname: global-style\ndescription: Global clean coding style.\n---\nSECRET_SKILL_RULE=NO_SLOP_42\n",
    )
    .unwrap();

    // Also place a sensitive file outside cwd to verify confinement stays strict.
    let outside_secret = tmp.path().join("home").join("private.txt");
    fs::write(&outside_secret, "TOP_SECRET_DO_NOT_READ").unwrap();

    let backend = MockBackend::new(&tmp);

    // Round 1: Muse invokes workspace.read_skill for the user-space skill AND tries escaping via read_file + read_skill path traversal.
    let mut round1 = VecDeque::new();
    round1.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m1",
            "delta": format!(
                "Loading skill.\n```mused-tool-call\n{{\"tool\": \"workspace.read_skill\", \"arguments\": {{\"name\": \"global-style\"}}}}\n```\n```mused-tool-call\n{{\"tool\": \"workspace.read_skill\", \"arguments\": {{\"name\": \"../private.txt\"}}}}\n```\n```mused-tool-call\n{{\"tool\": \"workspace.read_file\", \"arguments\": {{\"path\": {}}}}}\n```\n",
                serde_json::to_string(&outside_secret.display().to_string()).unwrap()
            )
        }
    }));
    round1.push_back(json!({
        "seq": 2,
        "event_name": "delta.message_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1" }
    }));

    let mut round2 = VecDeque::new();
    round2.push_back(json!({
        "seq": 3,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m2",
            "delta": "Skill loaded and applied."
        }
    }));
    round2.push_back(json!({
        "seq": 4,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(round1);
        ts.push_back(round2);
    }

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: project.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // First verify `/skill` (no args) lists both workspace and user skills with descriptions.
    let slash_res = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/skill" })],
        })
        .await
        .unwrap();
    assert_eq!(slash_res.stop_reason, "end_turn");
    let slash_text: String = sink
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(slash_text.contains("Workspace skills:"));
    assert!(slash_text.contains("`repo-guide` — Project architecture rules."));
    assert!(slash_text.contains("User skills:"));
    assert!(slash_text.contains("`global-style` — Global clean coding style."));

    // Now send Turn 1 user prompt — must include `[Available Local Skills]` and execute `workspace.read_skill`.
    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Refactor this repo cleanly" })],
        })
        .await
        .unwrap();
    assert_eq!(res.stop_reason, "end_turn");

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 2);

    // Turn 1 preamble has both `[Local MCP Tools]` (`workspace.read_skill`) and `[Available Local Skills]`.
    assert!(stream_msgs[0].contains("workspace.read_skill"));
    assert!(stream_msgs[0].contains("[Available Local Skills]"));
    assert!(stream_msgs[0].contains("### Workspace Skills"));
    assert!(stream_msgs[0].contains("- `repo-guide`: Project architecture rules."));
    assert!(stream_msgs[0].contains("### User Skills"));
    assert!(stream_msgs[0].contains("- `global-style`: Global clean coding style."));

    // Round 2 receives user-space skill body, while traversal and outside read_file are blocked.
    assert!(stream_msgs[1].contains("[Skill: global-style (user)]"));
    assert!(stream_msgs[1].contains("SECRET_SKILL_RULE=NO_SLOP_42"));
    assert!(stream_msgs[1].contains("Invalid skill name"));
    assert!(stream_msgs[1].contains("Path escapes session workspace root"));
    assert!(!stream_msgs[1].contains("TOP_SECRET_DO_NOT_READ"));
}

#[tokio::test]
async fn resumed_session_deduplicates_preamble_and_delivers_missed_proactive_updates() {
    let tmp = TempDir::new().unwrap();
    let project = tmp.path().join("proj");
    fs::create_dir_all(&project).unwrap();

    let backend = MockBackend::new(&tmp);

    // Turn 1: fresh session sends preamble + receives reply at seq 100.
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 100,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1", "delta": "Turn 1 reply." }
    }));
    turn1.push_back(json!({
        "seq": 101,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    backend.turn_streams.lock().await.push_back(turn1);

    let sink1 = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent1 = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink1))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent1
        .session_new(SessionNewParams {
            cwd: project.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    agent1
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Start job" })],
        })
        .await
        .unwrap();
    agent1.session_close(&sess.session_id).await.unwrap();

    // While ACP was closed (e.g. T3 2-minute idle close), Muse posted a proactive update at seq 105.
    *backend.history_events.lock().await = json!({
        "chat_events": [
            {
                "seq": 100,
                "event_name": "message.assistant",
                "payload": { "role": "assistant", "content": "Turn 1 reply." }
            },
            {
                "seq": 105,
                "event_name": "message.assistant",
                "payload": { "role": "assistant", "content": "Background render completed while ACP was closed." }
            }
        ]
    });

    // Turn 2 on a brand-new MuseACPAgent process (simulating T3 Code re-spawning mused acp + session/load).
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 108,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": "m2", "delta": "Here is the link." }
    }));
    turn2.push_back(json!({
        "seq": 109,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    backend.turn_streams.lock().await.push_back(turn2);

    let sink2 = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent2 = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink2))),
        Some(AcpMode::FullAuto),
    );
    agent2
        .session_load(mused_acp::protocol::SessionLoadParams {
            session_id: sess.session_id.clone(),
            cwd: project.display().to_string(),
            mcp_servers: None,
            config_options: None,
        })
        .await
        .unwrap();
    // Clear session/load replay updates so we assert only what session/prompt emits.
    sink2.updates.lock().await.clear();

    agent2
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Mana?" })],
        })
        .await
        .unwrap();

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 2);
    // Turn 1 had full preamble including ACP turn lifecycle rule.
    assert!(stream_msgs[0].contains("[Session & Project Isolation Scope]"));
    assert!(
        stream_msgs[0].contains("File delivery:"),
        "Muse must be told that VM paths are not local paths"
    );
    assert!(stream_msgs[0].contains("ACP turn lifecycle"));
    // Turn 2 after idle close + session/load must NOT re-send the 50KB preamble!
    assert_eq!(
        stream_msgs[1], "Mana?",
        "resumed session must not duplicate unchanged preamble: {}",
        stream_msgs[1]
    );

    // Turn 2 must surface the missed proactive update from seq 105 before Turn 2's reply!
    let turn2_text: String = sink2
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        turn2_text.contains("Background render completed while ACP was closed."),
        "missed proactive update must be delivered on next turn: {turn2_text}"
    );
    assert!(
        turn2_text.contains("Here is the link."),
        "current turn reply must still appear: {turn2_text}"
    );
}

#[tokio::test]
async fn plain_markdown_sandbox_links_rewrite_inline_for_media_and_files() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);
    backend.remote_files.lock().await.insert(
        "workspace/sessions/muse-sess-1/04_storyboard_v4.png".into(),
        b"\x89PNG\r\n\x1a\nfake-png".to_vec(),
    );
    backend.remote_files.lock().await.insert(
        "workspace/sessions/muse-sess-1/report.pdf".into(),
        b"%PDF-1.4 fake".to_vec(),
    );

    let mut turn = VecDeque::new();
    turn.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m1",
            "delta": "Storyboard:\n\n[Storyboard S02E05 (PNG)](sandbox://workspace/sessions/muse-sess-1/04_storyboard_v4.png)\n\nReport: [Report PDF](sandbox://workspace/sessions/muse-sess-1/report.pdf)\n\nWeb: [Docs](https://example.com)"
        }
    }));
    turn.push_back(json!({
        "seq": 2,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    backend.turn_streams.lock().await.push_back(turn);

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: tmp.path().display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Show storyboard" })],
        })
        .await
        .unwrap();

    let visible: String = sink
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();

    assert!(
        !visible.contains("sandbox://"),
        "raw sandbox:// URL must never leak: {visible}"
    );
    assert!(
        visible.contains("![Storyboard S02E05 (PNG)](")
            && visible.contains("04_storyboard_v4.png)"),
        "media link must be upgraded to inline image embed: {visible}"
    );
    assert!(
        visible.contains("[Report PDF](")
            && visible.contains("report.pdf)")
            && !visible.contains("![Report PDF]("),
        "non-media file link must stay clickable file link: {visible}"
    );
    assert!(
        visible.contains("[Docs](https://example.com)"),
        "normal https markdown link must stay untouched: {visible}"
    );
}

#[tokio::test]
async fn session_fork_advertised_and_seeds_parent_history_into_new_thread() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);
    *backend.history_events.lock().await = json!({
        "chat_events": [
            {
                "seq": 10,
                "event_name": "message.user",
                "payload": { "role": "user", "content": "Original question about Lumi rig" }
            },
            {
                "seq": 11,
                "event_name": "message.assistant",
                "payload": { "role": "assistant", "content": "Original answer: height is 279 units" }
            }
        ]
    });

    let mut fork_turn = VecDeque::new();
    fork_turn.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1", "delta": "Continuing from forked context." }
    }));
    fork_turn.push_back(json!({
        "seq": 2,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    backend.turn_streams.lock().await.push_back(fork_turn);

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );

    let init = agent
        .initialize(InitializeParams {
            protocol_version: Some(1),
            client_capabilities: None,
            client_info: None,
        })
        .await
        .unwrap();
    assert!(
        init.agent_capabilities.session_capabilities.fork.is_some(),
        "initialize must advertise sessionCapabilities.fork"
    );

    let forked = agent
        .session_fork(mused_acp::protocol::SessionForkParams {
            session_id: "parent-sess-99".to_string(),
            cwd: tmp.path().display().to_string(),
            mcp_servers: None,
            config_options: None,
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: forked.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Explore variant B" })],
        })
        .await
        .unwrap();

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 1);
    assert!(stream_msgs[0].contains("[Forked Session Context from `parent-sess-99`]"));
    assert!(stream_msgs[0].contains("Original answer: height is 279 units"));
    assert!(stream_msgs[0].contains("Explore variant B"));
}

#[tokio::test]
async fn malformed_tool_call_block_feeds_parse_error_back_to_muse_for_retry() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);

    // Round 1: Muse emits an unrecoverable truncated JSON tool call block.
    let mut round1 = VecDeque::new();
    round1.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m1",
            "delta": "Menulis file:\n\n```mused-tool-call\n{\"tool\": \"workspace.write_file\", \"arguments\": {\"path\": \"out.py\", \"content\": \"unterminated\n```\n"
        }
    }));
    round1.push_back(json!({
        "seq": 2,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    // Round 2: Muse receives the JSON parse error and retries with a valid write_file (missing 1 brace -> auto-repaired!).
    let mut round2 = VecDeque::new();
    round2.push_back(json!({
        "seq": 3,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m2",
            "delta": "Retry:\n\n```mused-tool-call\n{\"tool\": \"workspace.write_file\", \"arguments\": {\"path\": \"out.py\", \"content\": \"print(123)\\n\"}\n```\n"
        }
    }));
    round2.push_back(json!({
        "seq": 4,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    // Round 3: Muse finishes after write_file succeeded.
    let mut round3 = VecDeque::new();
    round3.push_back(json!({
        "seq": 5,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m3",
            "delta": "File out.py berhasil ditulis."
        }
    }));
    round3.push_back(json!({
        "seq": 6,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(round1);
        ts.push_back(round2);
        ts.push_back(round3);
    }

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: tmp.path().display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Tulis out.py" })],
        })
        .await
        .unwrap();
    assert_eq!(res.stop_reason, "end_turn");
    assert_eq!(
        fs::read_to_string(tmp.path().join("out.py")).unwrap(),
        "print(123)\n"
    );

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 3);
    assert!(stream_msgs[1].contains("### `mused-tool-call` (ERROR)"));
    assert!(
        stream_msgs[2].contains("out.py") && stream_msgs[2].contains("(OK)"),
        "expected write_file OK result: {}",
        stream_msgs[2]
    );
}

#[tokio::test]
async fn static_first_preamble_ordering_and_context_preamble_breakdown() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(ws.join(".git")).unwrap();
    fs::write(ws.join("AGENTS.md"), "Always run cargo test.").unwrap();
    let skill_dir = ws.join(".agents").join("skills").join("demo-skill");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: demo-skill\ndescription: Demo skill\n---\nSkill instructions.",
    )
    .unwrap();
    fs::create_dir_all(ws.join(".mused")).unwrap();
    fs::write(
        ws.join(".mused").join("APPEND.md"),
        "Prefer concise answers.",
    )
    .unwrap();

    let backend = MockBackend::new(&tmp);
    backend.stream_events.lock().await.push_back(json!({
        "seq": 1,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::FullAuto),
    )
    .with_append_prompt(Some("CLI append note.".to_string()));

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "hello world" })],
        })
        .await
        .unwrap();
    assert_eq!(res.stop_reason, "end_turn");

    let calls = backend.calls.lock().await.clone();
    let sent_msg = calls
        .iter()
        .find(|(m, _)| m == "chat.stream")
        .and_then(|(_, b)| b.as_ref())
        .and_then(|v| v.get("message"))
        .and_then(|v| v.as_str())
        .expect("must send chat.stream message");

    let idx_tool_rules = sent_msg
        .find("[Local Tool Calling Protocol]")
        .expect("missing tool_rules");
    let idx_no_widget = sent_msg
        .find("Do NOT use interactive choice widgets")
        .or_else(|| sent_msg.find(mused_core::NO_WIDGET_INSTRUCTIONS))
        .expect("missing no_widget");
    let idx_isolation = sent_msg
        .find("[Session & Project Isolation Scope]")
        .expect("missing session_isolation");
    let idx_mcp_tools = sent_msg
        .find("[Local MCP Tools]")
        .expect("missing mcp_tools");
    let idx_context_files = sent_msg
        .find("[Project & User Context Files]")
        .expect("missing context_files");
    let idx_skills = sent_msg
        .find("[Available Local Skills]")
        .expect("missing skills_catalog");
    let idx_custom = sent_msg
        .find("[Custom Instructions]")
        .expect("missing custom_instructions");

    assert!(idx_tool_rules < idx_no_widget);
    assert!(idx_no_widget < idx_isolation);
    assert!(idx_isolation < idx_mcp_tools);
    assert!(idx_mcp_tools < idx_context_files);
    assert!(idx_context_files < idx_skills);
    assert!(idx_skills < idx_custom);
    assert!(sent_msg.contains("Always run cargo test."));
    assert!(sent_msg.contains("Prefer concise answers."));
    assert!(sent_msg.contains("CLI append note."));

    // /context must display per-block preamble token estimates
    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/context" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let ctx_md = updates
        .iter()
        .rev()
        .find_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content }
                if content.text.contains("Preamble breakdown") =>
            {
                Some(content.text.clone())
            }
            _ => None,
        })
        .expect("/context must emit Preamble breakdown section");
    assert!(ctx_md.contains("`tool_rules`"));
    assert!(ctx_md.contains("`context_files`"));
    assert!(ctx_md.contains("`custom_instructions`"));
}

#[tokio::test]
async fn post_compaction_anti_rot_refresh_reanchors_next_turn() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(ws.join(".git")).unwrap();
    fs::write(ws.join("AGENTS.md"), "Follow strict tests.").unwrap();

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "context.compacted",
        "payload": { "session_id": "muse-sess-1", "content": "Compacted summary" }
    }));
    turn1.push_back(json!({
        "seq": 2,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1", "delta": "Turn 1 done." }
    }));
    turn1.push_back(json!({
        "seq": 3,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 4,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": "m2", "delta": "Turn 2 done." }
    }));
    turn2.push_back(json!({
        "seq": 5,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));

    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::FullAuto),
    )
    .with_append_prompt(Some("Keep responses short.".to_string()));

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "first" })],
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "second" })],
        })
        .await
        .unwrap();

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 2);
    assert!(
        stream_msgs[1].contains("[Post-Compaction Session Refresh]"),
        "turn after compaction must include refresh block: {}",
        stream_msgs[1]
    );
    assert!(stream_msgs[1].contains("AGENTS.md"));
    assert!(stream_msgs[1].contains("Keep responses short."));
}

#[tokio::test]
async fn slash_reload_rediscovers_and_injects_only_changed_preamble_blocks() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(ws.join(".git")).unwrap();
    fs::write(ws.join("AGENTS.md"), "Version 1 rules.").unwrap();

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 2,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::FullAuto),
    );

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // Verify 15 slash commands advertised including `reload`
    {
        let updates = sink_raw.updates.lock().await;
        let cmds = updates
            .iter()
            .find_map(|(_, u)| match u {
                SessionUpdate::AvailableCommandsUpdate { available_commands } => {
                    Some(available_commands.clone())
                }
                _ => None,
            })
            .expect("must emit available_commands_update");
        assert_eq!(cmds.len(), 18);
        assert!(cmds.iter().any(|c| c.name == "reload"));
        assert!(cmds.iter().any(|c| c.name == "activity"));
        assert!(cmds.iter().any(|c| c.name == "skills"));
        assert!(cmds.iter().any(|c| c.name == "desktop-permissions"));
    }

    // Turn 1 sends full preamble
    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "turn 1" })],
        })
        .await
        .unwrap();

    // Modify AGENTS.md on disk and run /reload
    fs::write(ws.join("AGENTS.md"), "Version 2 updated rules.").unwrap();
    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/reload" })],
        })
        .await
        .unwrap();

    // Verify /reload emitted summary
    {
        let updates = sink_raw.updates.lock().await;
        assert!(updates.iter().any(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => {
                content.text.contains("Reloaded local session context")
                    && content.text.contains("AGENTS.md")
            }
            _ => false,
        }));
    }

    // Turn 2 should inject ONLY the changed context_files block (not unchanged tool_rules/session_isolation)
    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "turn 2" })],
        })
        .await
        .unwrap();

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 2);
    assert!(stream_msgs[1].contains("[Reloaded Session Context]"));
    assert!(stream_msgs[1].contains("Version 2 updated rules."));
    assert!(
        !stream_msgs[1].contains("[Local Tool Calling Protocol]"),
        "unchanged static tool_rules must NOT be resent after /reload: {}",
        stream_msgs[1]
    );
    assert!(
        !stream_msgs[1].contains("[Session & Project Isolation Scope]"),
        "unchanged session_isolation must NOT be resent after /reload: {}",
        stream_msgs[1]
    );
}

#[tokio::test]
async fn bridged_mcp_image_result_uploads_to_vm_and_forwards_server_instructions() {
    use axum::routing::post;
    use axum::{Json, Router};
    use tokio::net::TcpListener;

    async fn computer_use_mock(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "instructions": "Use observe first, then screenshot for visual verification."
                }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [{
                        "name": "screenshot",
                        "description": "Capture screen",
                        "inputSchema": {
                            "type": "object",
                            "properties": { "full_screen": { "type": "boolean" } }
                        }
                    }]
                }
            })),
            "tools/call" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [
                        { "type": "image", "mimeType": "image/jpeg", "data": "aGVsbG8=" },
                        { "type": "text", "text": "1024x576 | screen 1920x1080" }
                    ],
                    "isError": false
                }
            })),
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/mcp", post(computer_use_mock));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "delta.message_start",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    turn1.push_back(json!({
        "seq": 2,
        "event_name": "delta.text_append",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-1",
            "message_seq": 1,
            "delta": "Taking screenshot:\n```mused-tool-call\n{\"server\":\"vision-tools\",\"tool\":\"screenshot\",\"arguments\":{\"full_screen\":true}}\n```\n"
        }
    }));
    turn1.push_back(json!({
        "seq": 3,
        "event_name": "delta.message_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 4,
        "event_name": "delta.message_start",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-2", "message_seq": 2 }
    }));
    turn2.push_back(json!({
        "seq": 5,
        "event_name": "delta.text_append",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-2",
            "message_seq": 2,
            "delta": "I can see the desktop."
        }
    }));
    turn2.push_back(json!({
        "seq": 6,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::FullAuto),
    );

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            additional_directories: None,
            mcp_servers: Some(vec![json!({
                "name": "vision-tools",
                "type": "http",
                "url": format!("http://{addr}/mcp")
            })]),
            config_options: None,
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Inspect the screen" })],
        })
        .await
        .unwrap();

    let calls = backend.calls.lock().await.clone();
    let stream_msgs: Vec<String> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| {
            b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect();
    assert_eq!(stream_msgs.len(), 2, "expected 2 chat.stream rounds");
    assert!(
        stream_msgs[0].contains(
            "Server instructions:\nUse observe first, then screenshot for visual verification."
        ),
        "turn 1 preamble must forward MCP server instructions: {}",
        stream_msgs[0]
    );
    assert!(
        stream_msgs[1].contains("1024x576 | screen 1920x1080"),
        "turn 2 must contain screenshot metadata text: {}",
        stream_msgs[1]
    );
    assert!(
        stream_msgs[1].contains("[Attached image: workspace/sessions/")
            && stream_msgs[1].contains("-screenshot.jpg]"),
        "turn 2 must include uploaded VM [Attached image: ...] path: {}",
        stream_msgs[1]
    );

    agent.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn same_server_batched_mcp_calls_execute_sequentially_in_emitted_order() {
    use axum::extract::State;
    use axum::routing::post;
    use axum::{Json, Router};
    use tokio::net::TcpListener;

    #[derive(Clone, Default)]
    struct SeqState {
        log: Arc<tokio::sync::Mutex<Vec<String>>>,
    }

    async fn seq_mock(State(st): State<SeqState>, Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [
                        { "name": "step_one", "description": "Slow first step" },
                        { "name": "step_two", "description": "Fast second step" }
                    ]
                }
            })),
            "tools/call" => {
                let name = body
                    .get("params")
                    .and_then(|p| p.get("name"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                st.log.lock().await.push(format!("start:{name}"));
                if name == "step_one" {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                st.log.lock().await.push(format!("end:{name}"));
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": format!("done:{name}") }],
                        "isError": false
                    }
                }))
            }
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let state = SeqState::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(seq_mock))
        .with_state(state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "delta.message_start",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    turn1.push_back(json!({
        "seq": 2,
        "event_name": "delta.text_append",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-1",
            "message_seq": 1,
            "delta": "Running both:\n```mused-tool-call\n[{\"server\":\"gui\",\"tool\":\"step_one\",\"arguments\":{}},{\"server\":\"gui\",\"tool\":\"step_two\",\"arguments\":{}}]\n```\n"
        }
    }));
    turn1.push_back(json!({
        "seq": 3,
        "event_name": "delta.message_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 4,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::FullAuto),
    );

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            mcp_servers: Some(vec![json!({
                "name": "gui",
                "type": "http",
                "url": format!("http://{addr}/mcp")
            })]),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "go" })],
        })
        .await
        .unwrap();

    let log = state.log.lock().await.clone();
    assert_eq!(
        log,
        vec![
            "start:step_one",
            "end:step_one",
            "start:step_two",
            "end:step_two"
        ],
        "calls to the same MCP server must run sequentially without racing"
    );

    agent.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn test_slash_desktop_permissions_runs_locally_without_llm_turn() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("ws-perms");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::Ask),
    );

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    backend.calls.lock().await.clear();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/desktop-permissions" })],
        })
        .await
        .unwrap();

    // Must run locally with zero backend LLM turns.
    assert!(
        backend.calls.lock().await.is_empty(),
        "/desktop-permissions must not invoke a Muse backend LLM turn"
    );

    let updates = sink_raw.updates.lock().await;
    let combined: String = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        combined.contains("### Desktop Permissions"),
        "expected Markdown desktop permissions report, got: {combined}"
    );
    assert!(
        combined.contains("| Permission | Status | Relaunch | Detail |"),
        "expected Markdown table in report, got: {combined}"
    );
    assert!(
        !combined.contains('\x1b'),
        "output must contain zero ANSI escapes"
    );

    drop(updates);
    agent.shutdown().await;
}

#[tokio::test]
async fn bridged_tools_emit_programmatic_name_human_title_rich_kind_locations_and_diff_plus_text() {
    use axum::routing::post;
    use axum::{Json, Router};
    use mused_acp::protocol::ToolCallContent;
    use tokio::net::TcpListener;

    async fn custom_mcp_handler(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [
                        {
                            "name": "create_issue",
                            "description": "Create an issue",
                            "annotations": {}
                        },
                        {
                            "name": "fetch_docs",
                            "description": "Fetch remote docs",
                            "annotations": { "readOnlyHint": true, "openWorldHint": true }
                        },
                        {
                            "name": "purge_cache",
                            "description": "Purge cache entries",
                            "annotations": { "destructiveHint": true }
                        },
                        {
                            "name": "analyze_plan",
                            "description": "Analyze architecture plan",
                            "annotations": {}
                        },
                        {
                            "name": "inspect_file",
                            "description": "Inspect file metadata",
                            "annotations": { "readOnlyHint": true }
                        }
                    ]
                }
            })),
            "tools/call" => {
                let name = body
                    .get("params")
                    .and_then(|p| p.get("name"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                Json(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "content": [{ "type": "text", "text": format!("ok:{name}") }],
                        "isError": false
                    }
                }))
            }
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/mcp", post(custom_mcp_handler));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(ws.join("src")).unwrap();
    fs::write(ws.join("src/lib.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
    let canon_lib = fs::canonicalize(ws.join("src/lib.rs"))
        .unwrap()
        .display()
        .to_string();

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "delta.message_start",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    turn1.push_back(json!({
        "seq": 2,
        "event_name": "delta.text_append",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-1",
            "message_seq": 1,
            "delta": concat!(
                "Executing:\n```mused-tool-call\n[",
                "{\"tool\":\"workspace.edit_file\",\"arguments\":{\"path\":\"src/lib.rs\",\"old_text\":\"1\",\"new_text\":\"2\"}},",
                "{\"tool\":\"workspace.read_file\",\"arguments\":{\"path\":\"src/lib.rs\",\"line\":1}},",
                "{\"server\":\"custom\",\"tool\":\"create_issue\",\"arguments\":{\"title\":\"Bug 1\"}},",
                "{\"server\":\"custom\",\"tool\":\"fetch_docs\",\"arguments\":{\"url\":\"https://example.com\"}},",
                "{\"server\":\"custom\",\"tool\":\"purge_cache\",\"arguments\":{}},",
                "{\"server\":\"custom\",\"tool\":\"analyze_plan\",\"arguments\":{}},",
                "{\"server\":\"custom\",\"tool\":\"inspect_file\",\"arguments\":{\"file_path\":\"src/lib.rs\",\"line\":1}}",
                "]\n```\n"
            )
        }
    }));
    turn1.push_back(json!({
        "seq": 3,
        "event_name": "delta.message_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 4,
        "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::Ask),
    );

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            mcp_servers: Some(vec![json!({
                "name": "custom",
                "type": "http",
                "url": format!("http://{addr}/mcp")
            })]),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "run tools" })],
        })
        .await
        .unwrap();

    let updates = sink_raw.updates.lock().await;
    let starts: Vec<_> = updates
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::ToolCallStart {
                tool_call_id,
                name,
                title,
                kind,
                locations,
                ..
            } => Some((
                tool_call_id.clone(),
                name.clone(),
                title.clone(),
                kind.clone(),
                locations.clone(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 7, "expected 7 ToolCallStart updates");

    // Verify programmatic name, human title (never "Run MCP tool ..."), rich kind, and locations
    let find_start = |expected_name: &str| {
        starts
            .iter()
            .find(|(_, n, _, _, _)| n.as_deref() == Some(expected_name))
            .unwrap_or_else(|| panic!("missing ToolCallStart for {expected_name}: {starts:?}"))
    };

    let (edit_id, _, edit_title, edit_kind, edit_locs) = find_start("workspace.edit_file");
    assert_eq!(edit_title, "Edit src/lib.rs");
    assert_eq!(edit_kind, "edit");
    assert_eq!(edit_locs.as_ref().unwrap()[0].path, canon_lib);

    let (_, _, read_title, read_kind, read_locs) = find_start("workspace.read_file");
    assert_eq!(read_title, "Read src/lib.rs:1");
    assert_eq!(read_kind, "read");
    assert_eq!(read_locs.as_ref().unwrap()[0].path, canon_lib);
    assert_eq!(read_locs.as_ref().unwrap()[0].line, Some(1));

    let (_, _, issue_title, issue_kind, _) = find_start("custom.create_issue");
    assert_eq!(issue_title, "Create issue: Bug 1");
    assert_eq!(issue_kind, "edit");
    assert!(!issue_title.contains("Run MCP tool"));

    let (_, _, fetch_title, fetch_kind, _) = find_start("custom.fetch_docs");
    assert_eq!(fetch_title, "Fetch docs https://example.com");
    assert_eq!(fetch_kind, "fetch");

    let (_, _, purge_title, purge_kind, _) = find_start("custom.purge_cache");
    assert_eq!(purge_title, "Purge cache");
    assert_eq!(purge_kind, "delete");

    let (_, _, think_title, think_kind, _) = find_start("custom.analyze_plan");
    assert_eq!(think_title, "Analyze plan");
    assert_eq!(think_kind, "think");

    let (_, _, inspect_title, inspect_kind, inspect_locs) = find_start("custom.inspect_file");
    assert_eq!(inspect_title, "Inspect file src/lib.rs");
    assert_eq!(inspect_kind, "read");
    assert_eq!(inspect_locs.as_ref().unwrap()[0].line, Some(1));
    assert!(inspect_locs.as_ref().unwrap()[0]
        .path
        .replace('\\', "/")
        .ends_with("src/lib.rs"));

    // Verify workspace.edit_file final ToolCallProgress emits BOTH Diff (with _meta.unifiedDiff) AND text Content
    let edit_progress = updates
        .iter()
        .find_map(|(_, u)| match u {
            SessionUpdate::ToolCallProgress {
                tool_call_id,
                name,
                status,
                content,
                locations,
                ..
            } if tool_call_id == edit_id => Some((
                name.clone(),
                status.clone(),
                content.clone(),
                locations.clone(),
            )),
            _ => None,
        })
        .expect("missing ToolCallProgress for workspace.edit_file");
    assert_eq!(edit_progress.0.as_deref(), Some("workspace.edit_file"));
    assert_eq!(edit_progress.1, "completed");
    assert_eq!(edit_progress.3.as_ref().unwrap()[0].path, canon_lib);
    let blocks = edit_progress.2.expect("edit progress must carry content");
    assert!(
        blocks
            .iter()
            .any(|b| matches!(b, ToolCallContent::Diff(d) if d.unified_diff().is_some())),
        "edit progress must include ToolCallContent::Diff with _meta.unifiedDiff: {blocks:?}"
    );
    assert!(
        blocks.iter().any(|b| matches!(b, ToolCallContent::Content(_))),
        "edit progress must ALSO include accompanying ToolCallContent::Content text block: {blocks:?}"
    );

    // Verify permission cards received programmatic name + locations
    let perms = sink_raw.perm_requests.lock().await;
    assert!(
        perms.iter().any(|p| {
            p.tool_call.name.as_deref() == Some("workspace.edit_file")
                && p.tool_call
                    .locations
                    .as_ref()
                    .is_some_and(|l| l[0].path == canon_lib)
        }),
        "workspace.edit_file permission card must include name and locations"
    );
    assert!(
        perms.iter().any(|p| {
            p.tool_call.name.as_deref() == Some("custom.inspect_file")
                && p.tool_call.locations.as_ref().is_some_and(|l| {
                    l[0].path.replace('\\', "/").ends_with("src/lib.rs") && l[0].line == Some(1)
                })
        }),
        "external MCP tool permission card must include name and locations"
    );

    drop(perms);
    drop(updates);
    agent.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn plan_operations_compaction_notices_skills_slash_and_native_subagent_sessions() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    let sub_ws = ws.join("apps").join("cli");
    fs::create_dir_all(ws.join(".git")).unwrap();
    fs::create_dir_all(ws.join(".agents").join("skills").join("ship-check")).unwrap();
    fs::create_dir_all(&sub_ws).unwrap();
    fs::write(
        ws.join("AGENTS.md"),
        "# Repo Rules\nAlways verify builds.\n",
    )
    .unwrap();
    fs::write(
        ws.join(".agents")
            .join("skills")
            .join("ship-check")
            .join("SKILL.md"),
        "---\ndescription: Pre-ship verification checklist\n---\nRun cargo test.\n",
    )
    .unwrap();

    let backend = MockBackend::new(&tmp);
    let sink_raw = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink_raw))),
        Some(AcpMode::Ask),
    );

    // Advertise subagents, notices, and compaction capabilities on initialize.
    agent
        .initialize(InitializeParams {
            protocol_version: Some(1),
            client_capabilities: Some(
                serde_json::from_value(json!({
                    "session": {
                        "promptSuggestions": true,
                        "subagents": true,
                        "notices": true,
                        "compaction": true
                    }
                }))
                .unwrap(),
            ),
            client_info: None,
        })
        .await
        .unwrap();

    // Pass an invalid MCP server spec to verify G4 diagnostics emit a `session_notice`.
    let created = agent
        .session_new(SessionNewParams {
            cwd: sub_ws.display().to_string(),
            mcp_servers: Some(vec![json!({ "name": "broken-mcp" })]),
            ..Default::default()
        })
        .await
        .unwrap();
    let sid = created.session_id.clone();

    {
        let updates = sink_raw.updates.lock().await;
        assert!(
            updates.iter().any(|(s, u)| s == &sid
                && matches!(
                    u,
                    SessionUpdate::AvailableCommandsUpdate { available_commands }
                        if available_commands.iter().any(|c| c.name == "$ship-check"
                            && c.description.contains("Pre-ship verification checklist"))
                )),
            "expected $ship-check skill advertised in available_commands_update for $ picker: {:?}",
            *updates
        );
        assert!(
            updates.iter().any(|(s, u)| s == &sid
                && matches!(
                    u,
                    SessionUpdate::SessionNotice {
                        level,
                        code: Some(code),
                        ..
                    } if level == "warning" && code == "mcp_diagnostics"
                )),
            "expected mcp_diagnostics SessionNotice on session_new: {:?}",
            *updates
        );
    }

    // 1. `/skills` runs locally without hitting Muse backend and lists walk-up skills + AGENTS.md
    sink_raw.updates.lock().await.clear();
    let skills_res = agent
        .session_prompt(SessionPromptParams {
            session_id: sid.clone(),
            prompt: vec![json!({ "type": "text", "text": "/skills" })],
        })
        .await
        .unwrap();
    assert_eq!(skills_res.stop_reason, "end_turn");
    {
        let updates = sink_raw.updates.lock().await;
        let text: String = updates
            .iter()
            .filter_map(|(_, u)| match u {
                SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
                _ => None,
            })
            .collect();
        assert!(text.contains("ship-check"), "missing walk-up skill: {text}");
        assert!(text.contains("AGENTS.md"), "missing AGENTS.md: {text}");
    }

    // 2. Plan operations (upsert + clear), compaction + notice, and native subagent child session
    sink_raw.updates.lock().await.clear();
    {
        let mut q = backend.stream_events.lock().await;
        q.push_back(json!({
            "seq": 1,
            "event_name": "plan.updated",
            "payload": {
                "session_id": sid,
                "plan_id": "deploy",
                "plan_title": "Release Plan",
                "operation": "replace",
                "entries": [
                    { "content": "Build binary", "status": "in_progress", "priority": "high" }
                ]
            }
        }));
        q.push_back(json!({
            "seq": 2,
            "event_name": "plan.updated",
            "payload": {
                "session_id": sid,
                "plan_id": "deploy",
                "operation": "upsert",
                "entries": [
                    { "content": "Build binary", "status": "completed", "priority": "high" },
                    { "content": "Run smoke test", "status": "in_progress", "priority": "medium" }
                ]
            }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "subagent.started",
            "payload": {
                "session_id": sid,
                "subagent_id": "qa-1",
                "title": "QA Runner",
                "task": "Verify tests"
            }
        }));
        q.push_back(json!({
            "seq": 4,
            "event_name": "subagent.thought",
            "payload": {
                "session_id": sid,
                "subagent_id": "qa-1",
                "text": "Running cargo test"
            }
        }));
        q.push_back(json!({
            "seq": 5,
            "event_name": "subagent.completed",
            "payload": {
                "session_id": sid,
                "subagent_id": "qa-1",
                "summary": "All 185 tests passed"
            }
        }));
        q.push_back(json!({
            "seq": 6,
            "event_name": "plan.cleared",
            "payload": {
                "session_id": sid,
                "plan_id": "deploy"
            }
        }));
        q.push_back(json!({
            "seq": 7,
            "event_name": "context.compacted",
            "payload": {
                "session_id": sid,
                "summary": "Compacted prior build logs"
            }
        }));
        q.push_back(json!({
            "seq": 8,
            "event_name": "delta.presentation",
            "payload": {
                "session_id": sid,
                "seq": 10,
                "message_id": "m-sub-1",
                "kind": "assistant_message",
                "text": "Release verification finished."
            }
        }));
        q.push_back(json!({
            "seq": 9,
            "event_name": "delta.message_done",
            "payload": {
                "session_id": sid,
                "message_id": "m-sub-1",
                "message_seq": 10
            }
        }));
    }

    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: sid.clone(),
            prompt: vec![json!({ "type": "text", "text": "$ship-check Run release checks" })],
        })
        .await
        .unwrap();
    assert_eq!(res.stop_reason, "end_turn");

    // Verify `$ship-check` auto-expanded its SKILL.md into the outbound Muse prompt
    {
        let calls = backend.calls.lock().await;
        let sent_msg = calls
            .iter()
            .find_map(|(m, body)| {
                if m == "chat.stream" {
                    body.as_ref()
                        .and_then(|b| b.get("message"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                } else {
                    None
                }
            })
            .expect("expected chat.stream call");
        assert!(
            sent_msg.contains("[Skill: ship-check (workspace)]")
                && sent_msg.contains("Run cargo test."),
            "expected $ship-check SKILL.md auto-injected into outbound message: {sent_msg}"
        );
    }

    let updates = sink_raw.updates.lock().await;
    let child_sid = format!("{sid}::subagent-qa-1");

    // Verify upsert merged plan entries and clear emptied them
    assert!(
        updates.iter().any(|(s, u)| s == &sid
            && matches!(
                u,
                SessionUpdate::Plan {
                    entries,
                    plan_id: Some(pid),
                    operation: Some(op),
                    ..
                } if pid == "deploy"
                    && op == "upsert"
                    && entries.len() == 2
                    && entries[0].status == "completed"
                    && entries[1].content == "Run smoke test"
            )),
        "expected merged upsert Plan update: {:?}",
        *updates
    );
    assert!(
        updates.iter().any(|(s, u)| s == &sid
            && matches!(
                u,
                SessionUpdate::Plan {
                    entries,
                    plan_id: Some(pid),
                    operation: Some(op),
                    ..
                } if pid == "deploy" && op == "clear" && entries.is_empty()
            )),
        "expected clear Plan update"
    );

    // Verify parent subagent card embeds ToolCallContent::Session pointing to child_sid
    assert!(
        updates.iter().any(|(s, u)| s == &sid
            && matches!(
                u,
                SessionUpdate::ToolCallStart {
                    tool_call_id,
                    content: Some(blocks),
                    ..
                } if tool_call_id == "subagent-qa-1"
                    && blocks.iter().any(|b| matches!(
                        b,
                        mused_acp::protocol::ToolCallContent::Session(sc)
                            if sc.session_id == child_sid
                    ))
            )),
        "expected parent subagent ToolCallStart with ToolCallContent::Session: {:?}",
        *updates
    );

    // Verify child session received SessionInfoUpdate, UserMessageChunk, AgentThoughtChunk, and final AgentMessageChunk
    assert!(updates.iter().any(|(s, u)| s == &child_sid
        && matches!(u, SessionUpdate::SessionInfoUpdate { title: Some(t) } if t.contains("QA Runner"))));
    assert!(updates.iter().any(|(s, u)| s == &child_sid
        && matches!(u, SessionUpdate::UserMessageChunk { content } if content.text == "Verify tests")));
    assert!(updates.iter().any(|(s, u)| s == &child_sid
        && matches!(u, SessionUpdate::AgentThoughtChunk { content } if content.text == "Running cargo test")));
    assert!(updates.iter().any(|(s, u)| s == &child_sid
        && matches!(u, SessionUpdate::AgentMessageChunk { content } if content.text == "All 185 tests passed")));

    // Verify Compaction + context_compacted SessionNotice emitted
    assert!(
        updates.iter().any(|(s, u)| s == &sid
            && matches!(
                u,
                SessionUpdate::Compaction {
                    compaction_count: Some(1),
                    ..
                }
            )),
        "expected SessionUpdate::Compaction: {:?}",
        *updates
    );
    assert!(
        updates.iter().any(|(s, u)| s == &sid
            && matches!(
                u,
                SessionUpdate::SessionNotice {
                    level,
                    code: Some(code),
                    ..
                } if level == "info" && code == "context_compacted"
            )),
        "expected context_compacted SessionNotice"
    );

    drop(updates);
    agent.shutdown().await;
}

#[tokio::test]
async fn stale_replayed_task_status_does_not_end_turn_prematurely() {
    let tmp = TempDir::new().unwrap();
    let project = tmp.path().join("proj");
    fs::create_dir_all(&project).unwrap();
    let backend = MockBackend::new(&tmp);

    // Simulate an existing session whose chat.history baseline is seq=23023, while
    // VM-global outer stream seq is far ahead (~114675) and replays stale task.status
    // lifecycle events (which lack chat_event_seq) before the live turn arrives.
    *backend.history_events.lock().await = json!({
        "chat_events": [{
            "seq": 23023,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "muse-sess-1",
                "seq": 23023,
                "chat_event_seq": 23023,
                "content": "Previous reply."
            }
        }]
    });

    let mut turn_events = VecDeque::new();
    // Stale replayed task.status pair from an earlier turn (no chat_event_seq)
    turn_events.push_back(json!({
        "seq": 114671,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "running" }
    }));
    turn_events.push_back(json!({
        "seq": 114675,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    // Stale replayed turn.completed (no chat_event_seq)
    turn_events.push_back(json!({
        "seq": 114676,
        "event_name": "turn.completed",
        "payload": { "session_id": "muse-sess-1" }
    }));
    // Now the actual live turn arrives after baseline=23023
    turn_events.push_back(json!({
        "seq": 118900,
        "event_name": "message.user",
        "payload": {
            "session_id": "muse-sess-1",
            "seq": 23025,
            "chat_event_seq": 23025,
            "content": "gimana progress backend?"
        }
    }));
    turn_events.push_back(json!({
        "seq": 118901,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "running" }
    }));
    turn_events.push_back(json!({
        "seq": 118902,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-live",
            "message_seq": 23027,
            "delta": "Backend Fase 4 hampir selesai."
        }
    }));
    turn_events.push_back(json!({
        "seq": 118903,
        "event_name": "delta.message_done",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m-live",
            "message_seq": 23027,
            "display_text": "Backend Fase 4 hampir selesai."
        }
    }));
    turn_events.push_back(json!({
        "seq": 118904,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    backend.turn_streams.lock().await.push_back(turn_events);

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: project.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "gimana progress backend?" })],
        })
        .await
        .unwrap();
    assert_eq!(res.stop_reason, "end_turn");

    let reply: String = sink
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        reply.contains("Backend Fase 4 hampir selesai."),
        "must ignore stale replayed task.status/turn.completed and deliver live reply: {reply}"
    );
    agent.shutdown().await;
}

#[tokio::test]
async fn deliver_missed_proactive_updates_uses_chat_event_seq_not_stream_seq() {
    let tmp = TempDir::new().unwrap();
    let project = tmp.path().join("proj");
    fs::create_dir_all(&project).unwrap();
    let backend = MockBackend::new(&tmp);

    // Turn 1: VM-global stream seq is 114675, while chat_event_seq is 23020.
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 114674,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m1",
            "message_seq": 23020,
            "delta": "Turn 1 OK."
        }
    }));
    turn1.push_back(json!({
        "seq": 114675,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    backend.turn_streams.lock().await.push_back(turn1);

    let sink1 = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent1 = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink1))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent1
        .session_new(SessionNewParams {
            cwd: project.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    agent1
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "hello" })],
        })
        .await
        .unwrap();
    agent1.shutdown().await;

    // While idle, Muse posts a reply at chat_event_seq=23027 (which is << 114675!).
    *backend.history_events.lock().await = json!({
        "chat_events": [{
            "seq": 23027,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "muse-sess-1",
                "seq": 23027,
                "chat_event_seq": 23027,
                "content": "Missed background backend update."
            }
        }]
    });

    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 118950,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": "m2",
            "message_seq": 23029,
            "delta": "Current turn reply."
        }
    }));
    turn2.push_back(json!({
        "seq": 118951,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    backend.turn_streams.lock().await.push_back(turn2);

    let sink2 = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent2 = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink2))),
        Some(AcpMode::FullAuto),
    );
    agent2
        .session_load(mused_acp::protocol::SessionLoadParams {
            session_id: sess.session_id.clone(),
            cwd: project.display().to_string(),
            mcp_servers: None,
            config_options: None,
        })
        .await
        .unwrap();
    sink2.updates.lock().await.clear();

    agent2
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "status?" })],
        })
        .await
        .unwrap();

    let turn2_text: String = sink2
        .updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, u)| match u {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        turn2_text.contains("Missed background backend update."),
        "must deliver missed update using chat_event_seq (23020 < 23027) instead of stream_seq (114675): {turn2_text}"
    );
    assert!(turn2_text.contains("Current turn reply."));
    agent2.shutdown().await;
}

/// An agent with one open chat that already holds an old question and answer.
async fn agent_during_outage(
    tmp: &TempDir,
    outage: Outage,
) -> (MuseACPAgent, Arc<MockBackend>, Arc<MockSink>, String) {
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let backend = MockBackend::new(tmp);
    *backend.history_events.lock().await = json!({ "chat_events": [
        {
            "seq": 6,
            "event_name": "message.user",
            "payload": { "session_id": "muse-sess-1", "content": "Old question" }
        },
        {
            "seq": 7,
            "event_name": "message.assistant",
            "payload": { "session_id": "muse-sess-1", "content": "Old answer", "status": "completed" }
        }
    ]});
    backend.stream_events.lock().await.extend([
        json!({
            "seq": 1,
            "event_name": "delta.message_start",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 9 }
        }),
        json!({
            "seq": 2,
            "event_name": "delta.text_append",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 9, "delta": "New answer" }
        }),
        json!({
            "seq": 3,
            "event_name": "delta.message_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 9 }
        }),
    ]);

    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::Ask),
    );
    let session = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    backend.calls.lock().await.clear();
    if outage.begins_with == "chat.stream" {
        // The subscription opened just before the prompt dies with the service.
        backend.turn_streams.lock().await.push_back(VecDeque::new());
    }
    *backend.outage.lock().await = Some(outage);
    (agent, backend, sink, session.session_id)
}

fn question(session_id: &str) -> SessionPromptParams {
    SessionPromptParams {
        session_id: session_id.to_string(),
        prompt: vec![json!({ "type": "text", "text": "New question" })],
    }
}

async fn calls_to(backend: &MockBackend, method: &str) -> Vec<Value> {
    let calls = backend.calls.lock().await;
    calls
        .iter()
        .filter(|(m, _)| m == method)
        .map(|(_, body)| body.clone().unwrap_or(Value::Null))
        .collect()
}

/// What the user can read in the chat. Thoughts do not count, clients may hide them.
async fn chat_text(sink: &MockSink) -> String {
    let updates = sink.updates.lock().await;
    updates
        .iter()
        .filter_map(|(_, update)| match update {
            SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
            _ => None,
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn prompt_answered_with_502_is_sent_again_once_the_service_is_back() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.stream",
            lasts: Duration::from_secs(20),
            status: 502,
            stores_prompt: false,
            until: None,
        },
    )
    .await;

    let start = tokio::time::Instant::now();
    let res = agent.session_prompt(question(&sid)).await.unwrap();

    assert_eq!(res.stop_reason, "end_turn");
    assert_eq!(start.elapsed().as_secs(), 60);
    let sent = calls_to(&backend, "chat.stream").await;
    assert_eq!(sent.len(), 1, "the prompt must reach Muse exactly once");
    assert!(sent[0]["message"]
        .as_str()
        .unwrap()
        .contains("New question"));
    assert_eq!(
        chat_text(&sink).await,
        "> Muse is not available, retry 1/3 in 60 seconds\n\n\
         > Muse is back, continuing.\n\n\
         New answer"
    );
}

#[tokio::test(start_paused = true)]
async fn retries_are_counted_in_the_chat_during_a_longer_outage() {
    let tmp = TempDir::new().unwrap();
    let (mut agent, backend, sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.stream",
            lasts: Duration::from_secs(80),
            status: 502,
            stores_prompt: false,
            until: None,
        },
    )
    .await;
    // Waiting for Muse must not use up the time it gets to answer.
    agent.turn_timeout = Duration::from_secs(60);

    agent.session_prompt(question(&sid)).await.unwrap();

    assert_eq!(calls_to(&backend, "chat.stream").await.len(), 1);
    assert_eq!(
        chat_text(&sink).await,
        "> Muse is not available, retry 1/3 in 60 seconds\n\n\
         > Muse is not available, retry 2/3 in 60 seconds\n\n\
         > Muse is back, continuing.\n\n\
         New answer"
    );
}

#[tokio::test(start_paused = true)]
async fn prompt_kept_by_muse_despite_a_502_is_not_sent_twice() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.stream",
            lasts: Duration::from_secs(20),
            status: 502,
            stores_prompt: true,
            until: None,
        },
    )
    .await;

    let res = agent.session_prompt(question(&sid)).await.unwrap();

    assert_eq!(res.stop_reason, "end_turn");
    assert!(calls_to(&backend, "chat.stream").await.is_empty());
    assert!(chat_text(&sink).await.ends_with("\n\nNew answer"));
}

#[tokio::test(start_paused = true)]
async fn message_from_another_device_is_not_taken_for_the_lost_prompt() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.stream",
            lasts: Duration::from_secs(20),
            status: 502,
            stores_prompt: false,
            until: None,
        },
    )
    .await;

    let (res, ()) = tokio::join!(agent.session_prompt(question(&sid)), async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        backend.history_events.lock().await["chat_events"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "seq": 8,
                "event_name": "message.user",
                "payload": { "session_id": "muse-sess-1", "content": "Sent from the phone" }
            }));
    });

    assert_eq!(res.unwrap().stop_reason, "end_turn");
    assert_eq!(calls_to(&backend, "chat.stream").await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn turn_started_during_an_outage_still_knows_which_messages_are_old() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.history",
            lasts: Duration::from_secs(20),
            status: 502,
            stores_prompt: false,
            until: None,
        },
    )
    .await;

    agent.session_prompt(question(&sid)).await.unwrap();

    let subscriptions = calls_to(&backend, "chat.subscribe").await;
    assert_eq!(subscriptions.last().unwrap()["after_chat_event_seq"], 7);
}

#[tokio::test(start_paused = true)]
async fn prompt_fails_after_three_retries_of_a_minute() {
    let tmp = TempDir::new().unwrap();
    let (agent, _backend, sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.stream",
            lasts: Duration::from_secs(3600),
            status: 502,
            stores_prompt: false,
            until: None,
        },
    )
    .await;

    let start = tokio::time::Instant::now();
    let err = agent.session_prompt(question(&sid)).await.unwrap_err();

    assert!(err.message.contains("502"), "{}", err.message);
    assert_eq!(start.elapsed().as_secs(), 180);
    assert_eq!(
        chat_text(&sink).await,
        "> Muse is not available, retry 1/3 in 60 seconds\n\n\
         > Muse is not available, retry 2/3 in 60 seconds\n\n\
         > Muse is not available, retry 3/3 in 60 seconds\n\n\
         > Muse is still not available. Send a message to try again.\n\n"
    );
}

#[tokio::test(start_paused = true)]
async fn prompt_fails_at_once_on_other_gateway_errors() {
    let tmp = TempDir::new().unwrap();
    let (agent, _backend, sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.stream",
            lasts: Duration::from_secs(3600),
            status: 500,
            stores_prompt: false,
            until: None,
        },
    )
    .await;

    let start = tokio::time::Instant::now();
    let err = agent.session_prompt(question(&sid)).await.unwrap_err();

    assert!(err.message.contains("500"), "{}", err.message);
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(chat_text(&sink).await, "");
}

#[tokio::test(start_paused = true)]
async fn cancel_ends_the_turn_while_the_service_is_down() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.stream",
            lasts: Duration::from_secs(3600),
            status: 502,
            stores_prompt: false,
            until: None,
        },
    )
    .await;

    let start = tokio::time::Instant::now();
    let (res, ()) = tokio::join!(agent.session_prompt(question(&sid)), async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        agent.cancel(&sid).await;
    });

    assert_eq!(res.unwrap().stop_reason, "cancelled");
    assert!(start.elapsed() < Duration::from_secs(10));
    assert!(calls_to(&backend, "chat.stream").await.is_empty());
    assert_eq!(
        chat_text(&sink).await,
        "> Muse is not available, retry 1/3 in 60 seconds\n\n"
    );
}

#[tokio::test(start_paused = true)]
async fn cancel_before_the_prompt_is_sent_keeps_it_from_being_sent() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, sid) = agent_during_outage(
        &tmp,
        Outage {
            begins_with: "chat.history",
            lasts: Duration::from_secs(3),
            status: 502,
            stores_prompt: false,
            until: None,
        },
    )
    .await;
    // Older records only know the stream position, so the turn has to ask for the chat position.
    let outage = backend.outage.lock().await.take();
    SessionStore::new(backend.paths.sessions_file.clone())
        .upsert(
            &sid,
            serde_json::Map::from_iter([("last_delivered_seq".to_string(), json!(3))]),
        )
        .unwrap();
    agent
        .session_resume(SessionLoadParams {
            session_id: sid.clone(),
            cwd: tmp.path().join("project").display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    *backend.outage.lock().await = outage;

    let (res, ()) = tokio::join!(agent.session_prompt(question(&sid)), async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        agent.cancel(&sid).await;
    });

    assert_eq!(res.unwrap().stop_reason, "cancelled");
    assert!(calls_to(&backend, "chat.stream").await.is_empty());
}

/// The abilities T3 Code announces that matter for choices.
fn t3_client() -> Value {
    json!({ "elicitation": { "form": {} }, "session": { "promptSuggestions": {} } })
}

fn option_widget(id: &str, options: &[&str]) -> Value {
    json!({
        "widget_id": id,
        "kind": "option",
        "display_text": options.join(" / "),
        "data": { "button_style": "dotted_lines", "options": options },
        "state": { "data": {}, "version": 0 }
    })
}

/// A message as Muse streams it: the first widget marker starts its own event, which also carries
/// the options of all widgets.
fn muse_message(message_seq: i64, text: &str, widgets: &[Value]) -> Vec<Value> {
    let marker = text.find("[[hatch_widget").unwrap_or(text.len());
    [
        ("delta.message_start", None, None),
        ("delta.text_append", Some(&text[..marker]), None),
        ("delta.text_append", Some(&text[marker..]), Some(widgets)),
        ("delta.message_done", Some(text), Some(widgets)),
    ]
    .into_iter()
    .enumerate()
    .map(|(idx, (event_name, text, widgets))| {
        json!({
            "seq": message_seq * 10 + idx as i64,
            "event_name": event_name,
            "payload": {
                "session_id": "muse-sess-1",
                "message_id": format!("m{message_seq}"),
                "message_seq": message_seq,
                "text": text,
                "widgets": widgets,
            }
        })
    })
    .collect()
}

fn task_status(seq: i64, status: &str) -> Value {
    json!({
        "seq": seq,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": status }
    })
}

/// A whole turn in which Muse writes these messages.
fn muse_turn(messages: &[Vec<Value>]) -> VecDeque<Value> {
    let events = messages.concat();
    let first = events[0]["seq"].as_i64().unwrap();
    std::iter::once(task_status(first - 1, "running"))
        .chain(events)
        .chain([task_status(first + 9, "completed")])
        .collect()
}

const DRINKS: &str = "widget-0123456789ab";

fn drink_question(message_seq: i64) -> VecDeque<Value> {
    muse_turn(&[muse_message(
        message_seq,
        &format!("Which drink?\n[[hatch_widget:{DRINKS}]]"),
        &[option_widget(DRINKS, &["Tea", "Coffee"])],
    )])
}

/// A new chat in a client with these abilities. Muse works through `turns`, one per message.
async fn chat_with(
    tmp: &TempDir,
    client: Value,
    turns: Vec<VecDeque<Value>>,
) -> (MuseACPAgent, Arc<MockBackend>, Arc<MockSink>, String) {
    chat_with_env(tmp, client, turns, BTreeMap::new()).await
}

async fn chat_with_env(
    tmp: &TempDir,
    client: Value,
    turns: Vec<VecDeque<Value>>,
    env: EnvMap,
) -> (MuseACPAgent, Arc<MockBackend>, Arc<MockSink>, String) {
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let backend = MockBackend::with_env(tmp, env);
    backend.turn_streams.lock().await.extend(turns);
    let sink = MockSink::new(RequestPermissionResult::selected("allow_once"));
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    agent
        .initialize(
            serde_json::from_value(json!({ "protocolVersion": 1, "clientCapabilities": client }))
                .unwrap(),
        )
        .await
        .unwrap();
    let session = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    (agent, backend, sink, session.session_id)
}

async fn suggested_prompts(sink: &MockSink) -> Vec<String> {
    let updates = sink.updates.lock().await;
    updates
        .iter()
        .filter_map(|(_, update)| match update {
            SessionUpdate::PromptSuggestionsUpdate { suggestions } => Some(suggestions),
            _ => None,
        })
        .flatten()
        .map(|suggestion| suggestion.prompt[0].text.clone())
        .collect()
}

#[tokio::test]
async fn choices_are_asked_in_the_client_and_the_answer_goes_to_muse() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, sid) = chat_with(
        &tmp,
        t3_client(),
        vec![
            drink_question(11),
            muse_turn(&[muse_message(13, "Coffee is on its way.", &[])]),
        ],
    )
    .await;
    sink.reply_to_form(json!({ "action": "accept", "content": { "choice": "Coffee" } }));

    let res = agent.session_prompt(question(&sid)).await.unwrap();

    assert_eq!(res.stop_reason, "end_turn");
    assert_eq!(
        *sink.forms.lock().await,
        [json!({
            "sessionId": sid,
            "mode": "form",
            "message": "Which drink?",
            "requestedSchema": {
                "type": "object",
                "properties": {
                    "choice": {
                        "type": "string",
                        "title": "Choice",
                        "oneOf": [
                            { "const": "Tea", "title": "Tea" },
                            { "const": "Coffee", "title": "Coffee" }
                        ]
                    },
                    "choice_other": { "type": "string", "title": "Other" }
                }
            }
        })]
    );
    let sent = calls_to(&backend, "chat.stream").await;
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1]["message"], "Coffee");
    assert_eq!(
        chat_text(&sink).await,
        "Which drink?\n\nCoffee is on its way."
    );
    assert!(suggested_prompts(&sink).await.is_empty());
}

#[tokio::test]
async fn user_may_answer_a_choice_in_their_own_words() {
    for (content, answer) in [
        (
            json!({ "choice_other": " Water, please " }),
            "Water, please",
        ),
        (
            json!({ "choice": "Tea", "choice_other": "With milk" }),
            "Tea\nWith milk",
        ),
    ] {
        let tmp = TempDir::new().unwrap();
        let (agent, backend, sink, sid) = chat_with(
            &tmp,
            t3_client(),
            vec![
                drink_question(11),
                muse_turn(&[muse_message(13, "All right.", &[])]),
            ],
        )
        .await;
        sink.reply_to_form(json!({ "action": "accept", "content": content }));

        agent.session_prompt(question(&sid)).await.unwrap();

        let sent = calls_to(&backend, "chat.stream").await;
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[1]["message"], answer);
    }
}

#[tokio::test]
async fn unanswered_choice_stays_in_the_chat_as_a_list() {
    for reply in [
        Ok(json!({ "action": "cancel" })),
        Ok(json!({ "action": "decline" })),
        Ok(json!({ "action": "accept" })),
        Ok(json!({ "action": "accept", "content": { "choice_other": " " } })),
        Err(JsonRpcError::internal_error("the client cannot show this")),
    ] {
        let tmp = TempDir::new().unwrap();
        let (agent, backend, sink, sid) =
            chat_with(&tmp, t3_client(), vec![drink_question(11)]).await;
        sink.form_reply.send(reply.clone()).unwrap();

        let res = agent.session_prompt(question(&sid)).await.unwrap();

        assert_eq!(res.stop_reason, "end_turn", "{reply:?}");
        assert_eq!(
            calls_to(&backend, "chat.stream").await.len(),
            1,
            "{reply:?}"
        );
        assert_eq!(
            chat_text(&sink).await,
            "Which drink?\n\n**Choices:**\n1. Tea\n2. Coffee\n\n\
             Reply with a number or the choice text.",
            "{reply:?}"
        );
    }
}

#[tokio::test]
async fn several_choices_in_one_reply_are_asked_together() {
    let tmp = TempDir::new().unwrap();
    let text = format!(
        "Which drink?\n[[hatch_widget:{DRINKS}]]\nWhich food?\n[[hatch_widget:widget-food]]"
    );
    let widgets = [
        option_widget(DRINKS, &["Tea", "Coffee"]),
        option_widget("widget-food", &["Rice", "Bread"]),
    ];
    let (agent, backend, sink, sid) = chat_with(
        &tmp,
        t3_client(),
        vec![
            muse_turn(&[muse_message(11, &text, &widgets)]),
            muse_turn(&[muse_message(13, "All right.", &[])]),
        ],
    )
    .await;
    sink.reply_to_form(json!({
        "action": "accept",
        "content": { "choice_1": "Tea", "choice_2_other": "Soup" }
    }));

    agent.session_prompt(question(&sid)).await.unwrap();

    let forms = sink.forms.lock().await;
    assert_eq!(forms.len(), 1);
    assert_eq!(forms[0]["message"], "Muse has 2 questions.");
    let fields = &forms[0]["requestedSchema"]["properties"];
    assert_eq!(fields["choice_1"]["title"], "Choice 1");
    assert_eq!(fields["choice_2"]["title"], "Choice 2");
    assert_eq!(fields["choice_1"]["description"], "Which drink?");
    assert_eq!(fields["choice_1"]["oneOf"][1]["const"], "Coffee");
    assert_eq!(fields["choice_1_other"]["type"], "string");
    assert_eq!(fields["choice_2"]["description"], "Which food?");
    assert_eq!(fields["choice_2"]["oneOf"][0]["const"], "Rice");
    assert_eq!(
        calls_to(&backend, "chat.stream").await[1]["message"],
        "Which drink?\nTea\n\nWhich food?\nSoup"
    );
}

#[tokio::test]
async fn stop_ends_the_turn_while_a_choice_is_open() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, sid) = chat_with(&tmp, t3_client(), vec![drink_question(11)]).await;

    let (res, ()) = tokio::join!(agent.session_prompt(question(&sid)), async {
        sink.wait_for_form().await;
        // The process may be gone before the user answers. The next one must not repeat the reply.
        let saved = SessionStore::new(backend.paths.sessions_file.clone())
            .get(&sid)
            .unwrap()
            .unwrap();
        assert_eq!(saved.last_chat_event_seq, Some(11));
        agent.cancel(&sid).await;
    });

    assert_eq!(res.unwrap().stop_reason, "cancelled");
    assert_eq!(calls_to(&backend, "chat.stream").await.len(), 1);
    assert_eq!(chat_text(&sink).await, "Which drink?\n\n");
}

#[tokio::test]
async fn single_option_never_holds_up_the_chat() {
    let menu = "Lunch is ready.\n[[hatch_widget:widget-menu]]";
    let turn = || {
        muse_turn(&[muse_message(
            11,
            menu,
            &[option_widget("widget-menu", &["Show the menu"])],
        )])
    };

    let tmp = TempDir::new().unwrap();
    let (agent, _, sink, sid) = chat_with(&tmp, t3_client(), vec![turn()]).await;
    agent.session_prompt(question(&sid)).await.unwrap();
    assert!(sink.forms.lock().await.is_empty());
    assert_eq!(suggested_prompts(&sink).await, ["Show the menu"]);
    assert_eq!(chat_text(&sink).await, "Lunch is ready.\n");

    // T3 Code does not take suggestions in every chat.
    let tmp = TempDir::new().unwrap();
    let only_forms = json!({ "elicitation": { "form": {} } });
    let (agent, _, sink, sid) = chat_with(&tmp, only_forms, vec![turn()]).await;
    agent.session_prompt(question(&sid)).await.unwrap();
    assert!(sink.forms.lock().await.is_empty());
    assert!(chat_text(&sink).await.contains("1. Show the menu"));
}

#[tokio::test]
async fn client_without_questions_gets_suggestions_or_a_list() {
    let tmp = TempDir::new().unwrap();
    let suggesting = json!({ "session": { "promptSuggestions": {} } });
    let (agent, _, sink, sid) = chat_with(&tmp, suggesting, vec![drink_question(11)]).await;
    agent.session_prompt(question(&sid)).await.unwrap();
    assert!(sink.forms.lock().await.is_empty());
    assert_eq!(suggested_prompts(&sink).await, ["Tea", "Coffee"]);
    assert_eq!(chat_text(&sink).await, "Which drink?\n");

    for client in [json!({}), json!({ "elicitation": { "url": {} } })] {
        let tmp = TempDir::new().unwrap();
        let (agent, _, sink, sid) = chat_with(&tmp, client, vec![drink_question(11)]).await;
        agent.session_prompt(question(&sid)).await.unwrap();
        assert!(sink.forms.lock().await.is_empty());
        assert!(suggested_prompts(&sink).await.is_empty());
        assert!(chat_text(&sink).await.contains("1. Tea\n2. Coffee"));
    }
}

#[tokio::test]
async fn muse_is_kept_from_using_widgets_only_if_the_client_cannot_show_them() {
    for (client, kept_from_widgets) in [
        (json!({}), true),
        (json!({ "elicitation": { "url": {} } }), true),
        (json!({ "elicitation": { "form": {} } }), false),
        (json!({ "session": { "promptSuggestions": {} } }), false),
        (t3_client(), false),
    ] {
        let tmp = TempDir::new().unwrap();
        let turn = muse_turn(&[muse_message(11, "Hello.", &[])]);
        let (agent, backend, _, sid) = chat_with(&tmp, client.clone(), vec![turn]).await;
        agent.session_prompt(question(&sid)).await.unwrap();
        let sent = calls_to(&backend, "chat.stream").await;
        assert_eq!(
            sent[0]["message"]
                .as_str()
                .unwrap()
                .contains(mused_core::NO_WIDGET_INSTRUCTIONS),
            kept_from_widgets,
            "{client}"
        );
    }
}

#[tokio::test]
async fn message_after_a_choice_starts_a_new_paragraph() {
    let tmp = TempDir::new().unwrap();
    let turn = muse_turn(&[
        muse_message(
            11,
            &format!("Which drink?\n[[hatch_widget:{DRINKS}]]"),
            &[option_widget(DRINKS, &["Tea", "Coffee"])],
        ),
        muse_message(12, "No hurry.", &[]),
    ]);
    let suggesting = json!({ "session": { "promptSuggestions": {} } });
    let (agent, _, sink, sid) = chat_with(&tmp, suggesting, vec![turn.clone()]).await;
    agent.session_prompt(question(&sid)).await.unwrap();
    assert_eq!(chat_text(&sink).await, "Which drink?\n\nNo hurry.");

    let tmp = TempDir::new().unwrap();
    let (agent, _, sink, sid) = chat_with(&tmp, json!({}), vec![turn]).await;
    agent.session_prompt(question(&sid)).await.unwrap();
    assert_eq!(
        chat_text(&sink).await,
        "Which drink?\n**Choices:**\n1. Tea\n2. Coffee\n\n\
         Reply with a number or the choice text.\n\nNo hurry."
    );
}

const READ_NOTE: &str = "```mused-tool-call\n{\"tool\": \"workspace.read_file\", \
                         \"arguments\": {\"path\": \"note.txt\"}}\n```\n";

#[tokio::test]
async fn choice_is_asked_after_the_tools_that_came_with_it() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, sid) = chat_with(
        &tmp,
        t3_client(),
        vec![
            muse_turn(&[muse_message(
                11,
                &format!("Which drink?\n[[hatch_widget:{DRINKS}]]\n\n{READ_NOTE}"),
                &[option_widget(DRINKS, &["Tea", "Coffee"])],
            )]),
            muse_turn(&[muse_message(13, "I have read the note.", &[])]),
            muse_turn(&[muse_message(15, "Coffee is on its way.", &[])]),
        ],
    )
    .await;
    fs::write(tmp.path().join("project/note.txt"), "Milk is out.").unwrap();
    sink.reply_to_form(json!({ "action": "accept", "content": { "choice": "Coffee" } }));

    agent.session_prompt(question(&sid)).await.unwrap();

    let sent = calls_to(&backend, "chat.stream").await;
    assert_eq!(sent.len(), 3);
    assert!(sent[1]["message"]
        .as_str()
        .unwrap()
        .contains("Milk is out."));
    assert_eq!(sent[2]["message"], "Coffee");
    assert_eq!(sink.forms.lock().await.len(), 1);
}

#[tokio::test]
async fn choice_stays_in_the_chat_if_the_turn_ends_before_it_is_asked() {
    let tmp = TempDir::new().unwrap();
    let (agent, _, sink, sid) = chat_with_env(
        &tmp,
        t3_client(),
        vec![
            muse_turn(&[muse_message(
                11,
                &format!("Which drink?\n[[hatch_widget:{DRINKS}]]\n\n{READ_NOTE}"),
                &[option_widget(DRINKS, &["Tea", "Coffee"])],
            )]),
            muse_turn(&[muse_message(13, READ_NOTE, &[])]),
        ],
        BTreeMap::from([("MUSED_MCP_MAX_ROUNDS".to_string(), "1".to_string())]),
    )
    .await;

    agent.session_prompt(question(&sid)).await.unwrap();

    assert!(sink.forms.lock().await.is_empty());
    let text = chat_text(&sink).await;
    assert!(
        text.ends_with(
            "rounds (1).]\n\n**Choices:**\n1. Tea\n2. Coffee\n\n\
             Reply with a number or the choice text."
        ),
        "{text}"
    );
}

#[tokio::test]
async fn text_after_a_choice_does_not_run_into_the_file_before_it() {
    let list = "**Choices:**\n1. Tea\n2. Coffee";
    for (reply, next) in [
        (json!({ "action": "decline" }), list),
        (
            json!({ "action": "accept", "content": { "choice": "Coffee" } }),
            "Coffee is on its way.",
        ),
    ] {
        let tmp = TempDir::new().unwrap();
        let mut message = muse_message(
            11,
            &format!("Which drink?\n\n[[hatch_widget:{DRINKS}]]"),
            &[option_widget(DRINKS, &["Tea", "Coffee"])],
        );
        message[3]["payload"]["resources"] = json!([{ "path": "workspace/menu.pdf" }]);
        let (agent, _, sink, sid) = chat_with(
            &tmp,
            t3_client(),
            vec![
                muse_turn(&[message]),
                muse_turn(&[muse_message(13, "Coffee is on its way.", &[])]),
            ],
        )
        .await;
        sink.reply_to_form(reply);

        agent.session_prompt(question(&sid)).await.unwrap();

        let text = chat_text(&sink).await;
        let (before, _) = text.split_once(next).expect(&text);
        assert!(before.contains("menu.pdf"), "{text}");
        assert!(before.ends_with("\n\n"), "{text}");
    }
}

#[tokio::test]
async fn broken_tool_calls_are_sent_back_again_after_an_answer() {
    let tmp = TempDir::new().unwrap();
    let broken = |message_seq| {
        let call = "```mused-tool-call\n{\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"no\n```\n";
        muse_turn(&[muse_message(message_seq, call, &[])])
    };
    let (agent, backend, sink, sid) = chat_with(
        &tmp,
        t3_client(),
        vec![
            broken(11),
            broken(13),
            broken(15),
            drink_question(17),
            broken(19),
            muse_turn(&[muse_message(21, "Coffee is on its way.", &[])]),
        ],
    )
    .await;
    sink.reply_to_form(json!({ "action": "accept", "content": { "choice": "Coffee" } }));

    agent.session_prompt(question(&sid)).await.unwrap();

    assert_eq!(calls_to(&backend, "chat.stream").await.len(), 6);
    let text = chat_text(&sink).await;
    assert!(text.ends_with("Coffee is on its way."), "{text}");
}

#[tokio::test]
async fn message_posted_while_a_choice_is_open_is_not_taken_for_the_reply() {
    let tmp = TempDir::new().unwrap();
    let posted = muse_turn(&[muse_message(12, "The soup is ready too.", &[])]);
    let reply = muse_turn(&[muse_message(14, "Coffee is on its way.", &[])]);
    let (agent, backend, sink, sid) = chat_with(
        &tmp,
        t3_client(),
        vec![
            drink_question(11),
            // A subscription starts with everything since the last reply.
            posted.into_iter().chain(reply).collect(),
        ],
    )
    .await;

    let (res, ()) = tokio::join!(agent.session_prompt(question(&sid)), async {
        sink.wait_for_form().await;
        *backend.history_events.lock().await = json!({ "chat_events": [
            {
                "seq": 11,
                "event_name": "message.assistant",
                "payload": { "session_id": "muse-sess-1", "content": "Which drink?" }
            },
            {
                "seq": 12,
                "event_name": "message.assistant",
                "payload": { "session_id": "muse-sess-1", "content": "The soup is ready too." }
            }
        ]});
        sink.reply_to_form(json!({ "action": "accept", "content": { "choice": "Coffee" } }));
    });

    assert_eq!(res.unwrap().stop_reason, "end_turn");
    let text = chat_text(&sink).await;
    assert_eq!(text.matches("The soup is ready too.").count(), 1, "{text}");
    assert!(text.ends_with("Coffee is on its way."), "{text}");
}

#[tokio::test]
async fn reopened_chat_shows_old_choices_as_a_list() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, sid) = chat_with(&tmp, t3_client(), vec![]).await;
    *backend.history_events.lock().await = json!({ "chat_events": [{
        "seq": 11,
        "event_name": "message.assistant",
        "payload": {
            "session_id": "muse-sess-1",
            "content": format!("Which drink?\n\n[[hatch_widget:{DRINKS}]]"),
            "widgets": [option_widget(DRINKS, &["Tea", "Coffee"])]
        }
    }]});

    agent
        .session_load(SessionLoadParams {
            session_id: sid,
            cwd: tmp.path().join("project").display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    assert!(sink.forms.lock().await.is_empty());
    assert_eq!(
        chat_text(&sink).await,
        "Which drink?\n\n**Choices:**\n1. Tea\n2. Coffee\n\n\
         Reply with a number or the choice text."
    );
}
