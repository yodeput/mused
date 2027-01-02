//! Session lifecycle phase overlap: session/start, MCP discovery, skill
//! catalog, model/config refresh, and history fetch are independent
//! phases that used to run serially in session/new, session/load,
//! session/resume, and session/fork.
//!
//! Fake backend + fake HTTP MCP server only (127.0.0.1, scripted per-phase
//! delays, start/end timestamps for every call). No live or installed
//! backend, account, network, or real config/data is touched; every run
//! uses a fresh temp config/data/home/workspace tree.
//!
//! The ignored `session_overlap_bench` test is driven by
//! scripts/10wh/session-overlap.py against before/after test binaries.
//! It uses only the public agent API, so the same harness compiles and
//! runs against the code before and after the overlap change.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::PermissionRequester;
use mused_acp::protocol::{
    SessionConfigOptionSelect, SessionForkParams, SessionLoadParams, SessionNewParams,
    SessionPromptParams, SessionUpdate,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

// ---------------------------------------------------------------------------
// Call log with timestamps (backend RPCs and fake MCP methods alike).
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct CallRec {
    method: String,
    detail: String,
    start: Instant,
    end: Instant,
}

fn interval_of<'a>(calls: &'a [CallRec], method: &str) -> &'a CallRec {
    calls
        .iter()
        .find(|c| c.method == method)
        .unwrap_or_else(|| panic!("missing call {method} in {calls:?}"))
}

fn assert_overlap(a: &CallRec, b: &CallRec, label: &str) {
    let start = a.start.max(b.start);
    let end = a.end.min(b.end);
    let overlap = end.saturating_duration_since(start);
    assert!(
        overlap >= Duration::from_millis(30),
        "{label}: expected >=30ms overlap, got {overlap:?} ({} {:?}..{:?}, {} {:?}..{:?})",
        a.method,
        a.start,
        a.end,
        b.method,
        b.start,
        b.end
    );
}

fn assert_serial(a: &CallRec, b: &CallRec, label: &str) {
    assert!(
        a.end <= b.start + Duration::from_millis(5),
        "{label}: expected {} to finish before {} starts",
        a.method,
        b.method
    );
}

// ---------------------------------------------------------------------------
// Fake HTTP MCP server: initialize + tools/list with scripted delays.
// ---------------------------------------------------------------------------

struct FakeMcp {
    initialize_delay_ms: AtomicU64,
    tools_list_delay_ms: AtomicU64,
    calls: Mutex<Vec<CallRec>>,
}

async fn fake_mcp_handler(
    State(state): State<Arc<FakeMcp>>,
    Json(body): Json<Value>,
) -> Json<Value> {
    let id = body.get("id").cloned().unwrap_or(json!(null));
    let method = body
        .get("method")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let start = Instant::now();
    let delay_ms = match method.as_str() {
        "initialize" => state.initialize_delay_ms.load(Ordering::SeqCst),
        "tools/list" => state.tools_list_delay_ms.load(Ordering::SeqCst),
        _ => 0,
    };
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    state.calls.lock().await.push(CallRec {
        method: method.clone(),
        detail: String::new(),
        start,
        end: Instant::now(),
    });
    match method.as_str() {
        "initialize" => Json(json!({
            "jsonrpc": "2.0", "id": id,
            "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
        })),
        "tools/list" => Json(json!({
            "jsonrpc": "2.0", "id": id,
            "result": { "tools": [
                { "name": "fake_tool", "description": "fake",
                  "inputSchema": { "type": "object" } }
            ] }
        })),
        _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
    }
}

async fn spawn_fake_mcp() -> (String, Arc<FakeMcp>, tokio::task::JoinHandle<()>) {
    let state = Arc::new(FakeMcp {
        initialize_delay_ms: AtomicU64::new(0),
        tools_list_delay_ms: AtomicU64::new(0),
        calls: Mutex::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(fake_mcp_handler))
        .with_state(Arc::clone(&state));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/mcp"), state, server)
}

// ---------------------------------------------------------------------------
// Fake backend: per-method delays/failures, stateful model/effort so a
// refresh before vs after a config mutation reads the same server state
// a real backend would report.
// ---------------------------------------------------------------------------

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    delays_ms: Mutex<BTreeMap<String, u64>>,
    failures: Mutex<HashSet<String>>,
    calls: Mutex<Vec<CallRec>>,
    selected_model: Mutex<String>,
    effort: Mutex<String>,
    next_session: Mutex<usize>,
    history_by_session: Mutex<HashMap<String, Value>>,
    turn_streams: Mutex<VecDeque<VecDeque<Value>>>,
    stream_bodies: Mutex<Vec<Value>>,
}

impl FakeBackend {
    fn new(tmp: &TempDir) -> Arc<Self> {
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
        env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            delays_ms: Mutex::new(BTreeMap::new()),
            failures: Mutex::new(HashSet::new()),
            calls: Mutex::new(Vec::new()),
            selected_model: Mutex::new("muse-pro".into()),
            effort: Mutex::new("medium".into()),
            next_session: Mutex::new(0),
            history_by_session: Mutex::new(HashMap::new()),
            turn_streams: Mutex::new(VecDeque::new()),
            stream_bodies: Mutex::new(Vec::new()),
        })
    }

    async fn set_delay(&self, method: &str, delay_ms: u64) {
        self.delays_ms
            .lock()
            .await
            .insert(method.to_string(), delay_ms);
    }

    async fn set_phase_delays(&self, delay_ms: u64) {
        for method in ["session.start", "chat.history", "model.get", "config.get"] {
            self.set_delay(method, delay_ms).await;
        }
    }

    async fn clear_delays(&self) {
        self.delays_ms.lock().await.clear();
    }

    async fn set_failure(&self, method: &str, fail: bool) {
        let mut failures = self.failures.lock().await;
        if fail {
            failures.insert(method.to_string());
        } else {
            failures.remove(method);
        }
    }

    async fn calls(&self) -> Vec<CallRec> {
        self.calls.lock().await.clone()
    }

    async fn count(&self, method: &str) -> usize {
        self.calls
            .lock()
            .await
            .iter()
            .filter(|c| c.method == method)
            .count()
    }
}

struct FakeEventStream {
    events: VecDeque<Value>,
}

#[async_trait]
impl MuseEventStream for FakeEventStream {
    async fn next_event(
        &mut self,
        _timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        match self.events.pop_front() {
            Some(ev) => Ok(SubscriptionNext::Item(ev)),
            None => Ok(SubscriptionNext::Eof),
        }
    }
    async fn close(&mut self) {}
}

#[async_trait]
impl MuseBackend for FakeBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        let start = Instant::now();
        let delay_ms = self
            .delays_ms
            .lock()
            .await
            .get(method)
            .copied()
            .unwrap_or(0);
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let detail = query
            .and_then(|q| q.iter().find(|(k, _)| k == "session_id"))
            .map(|(_, v)| v.clone())
            .unwrap_or_default();
        self.calls.lock().await.push(CallRec {
            method: method.to_string(),
            detail,
            start,
            end: Instant::now(),
        });
        if self.failures.lock().await.contains(method) {
            return Err(MusedError::Validation(format!("fake {method} failure")));
        }
        Ok(match method {
            "session.start" => {
                let mut next = self.next_session.lock().await;
                *next += 1;
                json!({
                    "session": { "session_id": format!("muse-sess-{}", *next), "title": "New Chat" }
                })
            }
            "model.get" => {
                let selected = self.selected_model.lock().await.clone();
                json!({
                    "selected_model": selected,
                    "display_name": "Muse Pro",
                    "context_window_tokens": 200000,
                    "available_models": [
                        { "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 },
                        { "id": "auto/auto", "display_name": "Auto", "context_window_tokens": 200000 }
                    ]
                })
            }
            "config.get" => {
                let effort = self.effort.lock().await.clone();
                json!({ "llm": { "reasoning": { "root_agent": { "effort": effort } } } })
            }
            "model.set" => {
                if let Some(model) = body.and_then(|b| b.get("model")).and_then(|v| v.as_str()) {
                    *self.selected_model.lock().await = model.to_string();
                }
                json!({ "ok": true })
            }
            "config.update" => {
                if let Some(effort) = body
                    .and_then(|b| b.pointer("/llm/reasoning/root_agent/effort"))
                    .and_then(|v| v.as_str())
                {
                    *self.effort.lock().await = effort.to_string();
                }
                json!({ "ok": true })
            }
            "chat.history" => {
                let sid = query
                    .and_then(|q| q.iter().find(|(k, _)| k == "session_id"))
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                self.history_by_session
                    .lock()
                    .await
                    .get(&sid)
                    .cloned()
                    .unwrap_or_else(|| json!({ "chat_events": [] }))
            }
            "sessions.get" => json!({ "title": "Existing Chat" }),
            "egress.approvals" => json!({ "approvals": [] }),
            _ => json!({ "ok": true }),
        })
    }

    async fn open_stream(
        &self,
        method: &str,
        body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        let now = Instant::now();
        self.calls.lock().await.push(CallRec {
            method: method.to_string(),
            detail: String::new(),
            start: now,
            end: now,
        });
        if let Some(body) = body {
            self.stream_bodies.lock().await.push(body.clone());
        }
        Ok(())
    }

    async fn open_subscription(
        &self,
        _method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        let events = self
            .turn_streams
            .lock()
            .await
            .pop_front()
            .unwrap_or_default();
        Ok(Box::new(FakeEventStream { events }))
    }

    async fn download_raw(
        &self,
        _remote_path: &str,
        _dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        Ok(0)
    }

    async fn upload_file(
        &self,
        _local_path: &Path,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "remote_path": remote_path.unwrap_or("workspace/uploads/file.txt") }))
    }

    async fn upload_bytes(
        &self,
        raw: &[u8],
        filename: &str,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "remote_path": remote_path.unwrap_or(filename), "size_bytes": raw.len() }))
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
                value_label: Some(json!("0% used")),
                balance: None,
                total: None,
                eligible: None,
            },
            agreement: None,
            raw: json!({}),
        })
    }

    async fn check_auth(&self) -> (bool, Option<String>) {
        (true, None)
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
        Ok(json!({ "ok": true }))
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

// ---------------------------------------------------------------------------
// Sink + fixture.
// ---------------------------------------------------------------------------

struct FakeSink {
    updates: Mutex<Vec<(String, SessionUpdate)>>,
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, session_id: &str, update: SessionUpdate) {
        self.updates
            .lock()
            .await
            .push((session_id.to_string(), update));
    }

    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }

    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

struct Fixture {
    _tmp: TempDir,
    agent: Arc<MuseACPAgent>,
    backend: Arc<FakeBackend>,
    sink: Arc<FakeSink>,
    cwd: String,
    workspace: std::path::PathBuf,
    mcp_url: String,
    mcp: Arc<FakeMcp>,
    mcp_server: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let workspace = tmp.path().join("project");
        fs::create_dir_all(workspace.join(".git")).unwrap();
        let skill_dir = workspace.join(".agents").join("skills").join("repo-guide");
        fs::create_dir_all(&skill_dir).unwrap();
        fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: repo-guide\ndescription: Project architecture rules.\n---\nAlways run cargo test.\n",
        )
        .unwrap();
        let backend = FakeBackend::new(&tmp);
        let sink = Arc::new(FakeSink {
            updates: Mutex::new(Vec::new()),
        });
        let agent = Arc::new(MuseACPAgent::new(
            Arc::clone(&backend) as Arc<dyn MuseBackend>,
            Arc::clone(&sink) as Arc<dyn AcpClientSink>,
            Some(AcpMode::FullAuto),
        ));
        let (mcp_url, mcp, mcp_server) = spawn_fake_mcp().await;
        Self {
            cwd: workspace.display().to_string(),
            workspace,
            _tmp: tmp,
            agent,
            backend,
            sink,
            mcp_url,
            mcp,
            mcp_server,
        }
    }

    fn mcp_servers(&self) -> Option<Vec<Value>> {
        Some(vec![
            json!({ "name": "fake", "type": "http", "url": self.mcp_url }),
        ])
    }

    async fn update_kinds(&self) -> Vec<String> {
        self.sink
            .updates
            .lock()
            .await
            .iter()
            .map(|(_, update)| {
                serde_json::to_value(update).unwrap()["sessionUpdate"]
                    .as_str()
                    .unwrap_or("")
                    .to_string()
            })
            .collect()
    }

    async fn update_texts(&self) -> Vec<String> {
        self.sink
            .updates
            .lock()
            .await
            .iter()
            .filter_map(|(_, update)| match update {
                SessionUpdate::UserMessageChunk { content }
                | SessionUpdate::AgentMessageChunk { content }
                | SessionUpdate::AgentThoughtChunk { content } => Some(content.text.clone()),
                _ => None,
            })
            .collect()
    }

    async fn shutdown(self) {
        self.agent.shutdown().await;
        self.mcp_server.abort();
    }
}

fn history_events() -> Value {
    json!({
        "chat_events": [
            { "seq": 1, "event_name": "message.user",
              "payload": { "role": "user", "content": "hello from history" } },
            { "seq": 2, "event_name": "message.assistant",
              "payload": { "role": "assistant", "content": "answer from history" } }
        ]
    })
}

fn current_value<'a>(options: &'a [SessionConfigOptionSelect], id: &str) -> &'a str {
    options
        .iter()
        .find(|option| option.id == id)
        .map(|option| option.current_value.as_str())
        .unwrap_or("")
}

fn fnv1a_hex(input: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in input.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

// ---------------------------------------------------------------------------
// Correctness tests.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn session_new_overlaps_start_discovery_refresh_and_keeps_config_serial() {
    let fx = Fixture::new().await;
    fx.backend.set_phase_delays(100).await;
    fx.backend.set_delay("model.set", 50).await;
    fx.backend.set_delay("config.update", 50).await;
    fx.mcp.tools_list_delay_ms.store(100, Ordering::SeqCst);

    let started = Instant::now();
    let result = fx
        .agent
        .session_new(SessionNewParams {
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            config_options: Some(vec![
                json!({ "id": "model", "value": "auto/auto" }),
                json!({ "id": "thought_level", "value": "high" }),
            ]),
            ..Default::default()
        })
        .await
        .unwrap();
    let elapsed = started.elapsed();

    let calls = fx.backend.calls().await;
    let mcp_calls = fx.mcp.calls.lock().await.clone();
    let start = interval_of(&calls, "session.start");
    let discovery = interval_of(&mcp_calls, "tools/list");
    let refresh = interval_of(&calls, "model.get");
    assert_overlap(start, discovery, "session.start || discovery");
    assert_overlap(start, refresh, "session.start || refresh");
    assert_overlap(discovery, refresh, "discovery || refresh");

    // The initial config loop itself stays serial and ordered, and runs
    // after the overlapped phases join (so a refresh read can never
    // overwrite a config mutation applied in the loop).
    let model_set = interval_of(&calls, "model.set");
    let config_update = interval_of(&calls, "config.update");
    assert_serial(model_set, config_update, "config loop serial");
    assert_serial(refresh, model_set, "refresh joins before config loop");
    assert_eq!(fx.backend.count("model.get").await, 1);
    assert_eq!(fx.backend.count("config.get").await, 1);

    // Identical options to the serial order against the same server state.
    assert_eq!(current_value(&result.config_options, "model"), "auto/auto");
    assert_eq!(
        current_value(&result.config_options, "thought_level"),
        "high"
    );
    let model_option = result
        .config_options
        .iter()
        .find(|option| option.id == "model")
        .unwrap();
    let values: Vec<&str> = model_option
        .options
        .iter()
        .map(|option| option.value.as_str())
        .collect();
    assert_eq!(values, vec!["muse-pro", "auto/auto"]);

    // Emit order preserved: config updates (model-set also emits a
    // usage update, as before), available commands with the discovered
    // $skill, then the final usage update.
    let kinds = fx.update_kinds().await;
    assert_eq!(
        kinds,
        vec![
            "config_option_update",
            "usage_update",
            "config_option_update",
            "available_commands_update",
            "usage_update"
        ],
        "update order"
    );
    let updates = fx.sink.updates.lock().await;
    let commands = updates
        .iter()
        .find_map(|(_, update)| match update {
            SessionUpdate::AvailableCommandsUpdate { available_commands } => {
                Some(available_commands)
            }
            _ => None,
        })
        .unwrap();
    assert!(
        commands.iter().any(|command| command.name == "$repo-guide"),
        "skill catalog must include $repo-guide: {commands:?}"
    );
    drop(updates);
    assert!(
        elapsed < Duration::from_millis(350),
        "overlapped new took {elapsed:?}; serial phases would be ~400ms+"
    );
    fx.shutdown().await;
}

#[tokio::test]
async fn session_load_overlaps_history_discovery_refresh_and_replays_identically() {
    let fx = Fixture::new().await;
    fx.backend.set_phase_delays(100).await;
    fx.mcp.tools_list_delay_ms.store(100, Ordering::SeqCst);
    fx.backend
        .history_by_session
        .lock()
        .await
        .insert("load-1".into(), history_events());

    let started = Instant::now();
    let result = fx
        .agent
        .session_load(SessionLoadParams {
            session_id: "load-1".into(),
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            ..Default::default()
        })
        .await
        .unwrap();
    let elapsed = started.elapsed();

    let calls = fx.backend.calls().await;
    let mcp_calls = fx.mcp.calls.lock().await.clone();
    let history = interval_of(&calls, "chat.history");
    let discovery = interval_of(&mcp_calls, "tools/list");
    let refresh = interval_of(&calls, "model.get");
    assert_overlap(history, discovery, "load history || discovery");
    assert_overlap(history, refresh, "load history || refresh");
    assert_eq!(fx.backend.count("chat.history").await, 1);
    assert_eq!(fx.backend.count("model.get").await, 1);

    assert_eq!(current_value(&result.config_options, "model"), "muse-pro");
    assert_eq!(
        current_value(&result.config_options, "thought_level"),
        "medium"
    );
    assert_eq!(
        fx.update_texts().await,
        vec!["hello from history", "answer from history"],
        "replay chunks identical and ordered"
    );
    assert_eq!(
        fx.update_kinds().await,
        vec![
            "user_message_chunk",
            "agent_message_chunk",
            "available_commands_update",
            "usage_update"
        ]
    );
    assert!(
        elapsed < Duration::from_millis(250),
        "overlapped load took {elapsed:?}; serial attach+history would be ~300ms"
    );
    fx.shutdown().await;
}

#[tokio::test]
async fn session_resume_overlaps_refresh_history_and_discovery() {
    let fx = Fixture::new().await;
    fx.backend.set_phase_delays(100).await;
    fx.mcp.tools_list_delay_ms.store(100, Ordering::SeqCst);
    fx.backend
        .history_by_session
        .lock()
        .await
        .insert("resume-1".into(), history_events());

    let started = Instant::now();
    let result = fx
        .agent
        .session_resume(SessionLoadParams {
            session_id: "resume-1".into(),
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            ..Default::default()
        })
        .await
        .unwrap();
    let elapsed = started.elapsed();

    let calls = fx.backend.calls().await;
    let mcp_calls = fx.mcp.calls.lock().await.clone();
    let history = interval_of(&calls, "chat.history");
    let discovery = interval_of(&mcp_calls, "tools/list");
    let refresh = interval_of(&calls, "model.get");
    assert_overlap(history, refresh, "resume history || refresh");
    assert_overlap(history, discovery, "resume history || discovery");
    assert_eq!(current_value(&result.config_options, "model"), "muse-pro");
    // Resume emits no replay chunks.
    assert_eq!(
        fx.update_kinds().await,
        vec!["available_commands_update", "usage_update"]
    );
    assert!(
        elapsed < Duration::from_millis(250),
        "overlapped resume took {elapsed:?}; serial phases would be ~300ms"
    );
    fx.shutdown().await;
}

#[tokio::test]
async fn session_fork_overlaps_parent_history_with_new_and_seeds_context() {
    let fx = Fixture::new().await;
    fx.backend.set_phase_delays(100).await;
    fx.mcp.tools_list_delay_ms.store(100, Ordering::SeqCst);
    fx.backend.history_by_session.lock().await.insert(
        "parent-1".into(),
        json!({
            "chat_events": [
                { "seq": 10, "event_name": "message.user",
                  "payload": { "role": "user", "content": "Original question about Lumi rig" } },
                { "seq": 11, "event_name": "message.assistant",
                  "payload": { "role": "assistant", "content": "Original answer: height is 279 units" } }
            ]
        }),
    );

    let started = Instant::now();
    let forked = fx
        .agent
        .session_fork(SessionForkParams {
            session_id: "parent-1".into(),
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            config_options: None,
        })
        .await
        .unwrap();
    let elapsed = started.elapsed();

    let calls = fx.backend.calls().await;
    let parent_history = calls
        .iter()
        .find(|c| c.method == "chat.history" && c.detail == "parent-1")
        .expect("parent history fetch");
    let start = interval_of(&calls, "session.start");
    assert_overlap(parent_history, start, "fork parent history || session/new");
    assert_eq!(current_value(&forked.config_options, "model"), "muse-pro");
    assert!(
        elapsed < Duration::from_millis(250),
        "overlapped fork took {elapsed:?}; serial new+parent history would be ~400ms"
    );

    // The seed still lands on the forked session's first turn.
    fx.backend.clear_delays().await;
    fx.mcp.tools_list_delay_ms.store(0, Ordering::SeqCst);
    let mut turn = VecDeque::new();
    turn.push_back(json!({
        "seq": 1, "event_name": "delta.text",
        "payload": { "session_id": forked.session_id, "message_id": "m1", "delta": "Continuing." }
    }));
    turn.push_back(json!({
        "seq": 2, "event_name": "task.status",
        "payload": { "session_id": forked.session_id, "status": "completed" }
    }));
    fx.backend.turn_streams.lock().await.push_back(turn);
    fx.agent
        .session_prompt(SessionPromptParams {
            session_id: forked.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Explore variant B" })],
        })
        .await
        .unwrap();
    let stream_bodies = fx.backend.stream_bodies.lock().await;
    let message = stream_bodies
        .iter()
        .filter_map(|body| body.get("message").and_then(|v| v.as_str()))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        message.contains("[Forked Session Context from `parent-1`]"),
        "fork seed missing from first turn: {message}"
    );
    assert!(message.contains("Original answer: height is 279 units"));
    assert!(message.contains("Explore variant B"));
    drop(stream_bodies);
    fx.shutdown().await;
}

#[tokio::test]
async fn session_new_start_failure_leaves_no_partial_session_and_closes_bridge() {
    let fx = Fixture::new().await;
    // Stdio fake MCP server: discovery spawns a real process, so cleanup
    // is observable as that process being gone after the failure.
    let log_path = fx.workspace.join("fake-mcp.log");
    let script_path = fx.workspace.join("fake_mcp.py");
    fs::write(
        &script_path,
        format!(
            r#"import json, os, sys, time
with open({log:?}, "a", encoding="utf-8") as f:
    f.write("pid %d\n" % os.getpid())
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    if rid is None:
        continue
    method = req.get("method")
    time.sleep(0.05)
    if method == "initialize":
        result = {{"protocolVersion": "2025-03-26", "capabilities": {{}}}}
    elif method == "tools/list":
        result = {{"tools": [{{"name": "fake_tool", "inputSchema": {{"type": "object"}}}}]}}
    else:
        result = {{}}
    sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": rid, "result": result}}) + "\n")
    sys.stdout.flush()
"#,
            log = log_path.display().to_string()
        ),
    )
    .unwrap();

    fx.backend.set_delay("session.start", 50).await;
    fx.backend.set_delay("model.get", 50).await;
    fx.backend.set_delay("config.get", 50).await;
    fx.backend.set_failure("session.start", true).await;

    let err = fx
        .agent
        .session_new(SessionNewParams {
            cwd: fx.cwd.clone(),
            mcp_servers: Some(vec![json!({
                "name": "fake-stdio", "type": "stdio",
                "command": "python3", "args": [script_path.display().to_string()]
            })]),
            config_options: Some(vec![json!({ "id": "model", "value": "auto/auto" })]),
            ..Default::default()
        })
        .await
        .expect_err("session/start failure must surface");
    assert!(
        err.message.contains("fake session.start failure"),
        "error precedence: start error wins, got {err:?}"
    );
    // No partial session: nothing emitted, nothing stored, config loop
    // never ran.
    assert!(fx.sink.updates.lock().await.is_empty(), "no sink updates");
    assert!(
        fx.agent.session_store.all().unwrap_or_default().is_empty(),
        "no stored session record"
    );
    assert_eq!(fx.backend.count("model.set").await, 0);

    // The prepared bridge was closed: its stdio process is gone.
    let log = fs::read_to_string(&log_path).unwrap_or_default();
    let pid: i64 = log
        .lines()
        .find_map(|line| line.strip_prefix("pid "))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or_else(|| panic!("fake MCP pid not logged: {log:?}"));
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let alive = std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false);
        if !alive {
            break;
        }
        assert!(Instant::now() < deadline, "fake MCP process {pid} leaked");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Recovery: a later session/new succeeds normally.
    fx.backend.set_failure("session.start", false).await;
    fx.backend.clear_delays().await;
    let result = fx
        .agent
        .session_new(SessionNewParams {
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.session_id, "muse-sess-1");
    fx.shutdown().await;
}

#[tokio::test]
async fn session_fork_failure_precedence_and_history_failure_tolerance() {
    // session/new failure wins over a successful parent history fetch and
    // leaves no partial fork session.
    let fx = Fixture::new().await;
    fx.backend.set_phase_delays(50).await;
    fx.mcp.tools_list_delay_ms.store(50, Ordering::SeqCst);
    fx.backend
        .history_by_session
        .lock()
        .await
        .insert("parent-1".into(), history_events());
    fx.backend.set_failure("session.start", true).await;
    let err = fx
        .agent
        .session_fork(SessionForkParams {
            session_id: "parent-1".into(),
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            config_options: None,
        })
        .await
        .expect_err("fork must surface session/new failure");
    assert!(
        err.message.contains("fake session.start failure"),
        "{err:?}"
    );
    assert!(fx.sink.updates.lock().await.is_empty(), "no sink updates");
    assert!(
        fx.agent.session_store.all().unwrap_or_default().is_empty(),
        "no stored fork session"
    );
    fx.shutdown().await;

    // Parent history failure is tolerated exactly as before: the fork
    // succeeds with no seed.
    let fx = Fixture::new().await;
    fx.backend.set_failure("chat.history", true).await;
    let forked = fx
        .agent
        .session_fork(SessionForkParams {
            session_id: "parent-1".into(),
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            config_options: None,
        })
        .await
        .unwrap();
    assert_eq!(forked.session_id, "muse-sess-1");
    fx.shutdown().await;
}

#[tokio::test]
async fn session_load_history_failure_still_loads_with_options() {
    let fx = Fixture::new().await;
    fx.backend.set_failure("chat.history", true).await;
    let result = fx
        .agent
        .session_load(SessionLoadParams {
            session_id: "load-1".into(),
            cwd: fx.cwd.clone(),
            mcp_servers: fx.mcp_servers(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&result.config_options, "model"), "muse-pro");
    assert_eq!(
        fx.update_kinds().await,
        vec!["available_commands_update", "usage_update"],
        "failed history replays nothing, load still completes"
    );
    fx.shutdown().await;
}

// ---------------------------------------------------------------------------
// Bench harness (ignored; driven by scripts/10wh/session-overlap.py).
//
// Every phase is a 100ms fake: session.start, MCP tools/list discovery,
// model.get/config.get refresh (joined, so one 100ms round), and
// chat.history. Typical new serially pays start+discovery+refresh,
// typical load discovery+max(history,refresh). Extreme scenarios make
// discovery 1000ms so the overlapped total is bounded by that phase.
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn session_overlap_bench() {
    let scenario = std::env::var("MUSED_SESSION_OVERLAP_BENCH_SCENARIO")
        .unwrap_or_else(|_| "typical_new".into());
    let phase_ms: u64 = std::env::var("MUSED_SESSION_OVERLAP_BENCH_PHASE_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(100);
    let extreme_discovery_ms: u64 =
        std::env::var("MUSED_SESSION_OVERLAP_BENCH_EXTREME_DISCOVERY_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(1000);

    let fx = Fixture::new().await;
    fx.backend.set_phase_delays(phase_ms).await;
    let discovery_ms = if scenario.starts_with("extreme") {
        extreme_discovery_ms
    } else {
        phase_ms
    };
    fx.mcp
        .tools_list_delay_ms
        .store(discovery_ms, Ordering::SeqCst);
    fx.backend
        .history_by_session
        .lock()
        .await
        .insert("load-1".into(), history_events());

    let started = Instant::now();
    let mut errors = 0usize;
    let options = match scenario.as_str() {
        "typical_new" | "extreme_new" => fx
            .agent
            .session_new(SessionNewParams {
                cwd: fx.cwd.clone(),
                mcp_servers: fx.mcp_servers(),
                ..Default::default()
            })
            .await
            .map(|result| result.config_options)
            .unwrap_or_else(|_| {
                errors += 1;
                Vec::new()
            }),
        "typical_load" | "extreme_load" => fx
            .agent
            .session_load(SessionLoadParams {
                session_id: "load-1".into(),
                cwd: fx.cwd.clone(),
                mcp_servers: fx.mcp_servers(),
                ..Default::default()
            })
            .await
            .map(|result| result.config_options)
            .unwrap_or_else(|_| {
                errors += 1;
                Vec::new()
            }),
        other => panic!("unknown MUSED_SESSION_OVERLAP_BENCH_SCENARIO {other:?}"),
    };
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;

    let options_json = serde_json::to_string(&options).unwrap();
    let updates_json = {
        let updates = fx.sink.updates.lock().await;
        let values: Vec<Value> = updates
            .iter()
            .map(|(session_id, update)| {
                json!({ "session_id": session_id, "update": serde_json::to_value(update).unwrap() })
            })
            .collect();
        serde_json::to_string(&values).unwrap()
    };
    let mut counts = BTreeMap::new();
    for method in ["session.start", "chat.history", "model.get", "config.get"] {
        counts.insert(method, fx.backend.count(method).await);
    }
    let mcp_calls = fx.mcp.calls.lock().await;
    for method in ["initialize", "tools/list"] {
        counts.insert(
            method,
            mcp_calls.iter().filter(|c| c.method == method).count(),
        );
    }
    drop(mcp_calls);
    println!(
        "SESSION_OVERLAP_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "phase_ms": phase_ms,
            "discovery_ms": discovery_ms,
            "elapsed_ms": elapsed_ms,
            "options_hash": fnv1a_hex(&options_json),
            "updates_hash": fnv1a_hex(&updates_json),
            "counts": counts,
            "errors": errors,
        })
    );
    fx.shutdown().await;
    assert_eq!(errors, 0);
}
