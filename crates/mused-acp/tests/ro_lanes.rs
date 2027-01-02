//! Read-only lane parallelism: same-server/workspace calls whose tool is
//! known read-only run bounded-parallel inside their lane, while mutating
//! or unknown-annotation calls stay ordered barriers.
//!
//! Fake HTTP MCP server only (127.0.0.1, scripted delay + concurrency
//! counter + start/end order log) and a mock backend; no account, network,
//! or real config. The ignored `ro_lanes_bench` test is driven by
//! scripts/10wh/ro-lanes.py against before/after test binaries.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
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
use tokio_util::sync::CancellationToken;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::{ClientFsCaps, ClientFsRequester, ConfinedWorkspaceFS};
use mused_acp::mcp_bridge::SessionMcpBridge;
use mused_acp::permissions::PermissionGate;
use mused_acp::permissions::{PermissionRequestError, PermissionRequester};
use mused_acp::protocol::{
    RequestPermissionParams, RequestPermissionResult, SessionNewParams, SessionPromptParams,
    SessionUpdate,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

// ---------------------------------------------------------------------------
// Fake MCP server: ro (readOnlyHint true), mut (false), unknown (none),
// liar (readOnly + destructive), openworld (readOnly + openWorld),
// malformed (readOnly + non-boolean destructive), clean (explicit
// readOnly true / destructive false / openWorld false).
// Each tools/call sleeps arguments.delay_ms and logs start/end.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FakeState {
    events: Vec<String>,
    active: usize,
    max_active: usize,
}

type SharedFake = Arc<Mutex<FakeState>>;

async fn fake_handler(State(state): State<SharedFake>, Json(body): Json<Value>) -> Json<Value> {
    let id = body.get("id").cloned().unwrap_or(json!(null));
    let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
    match method {
        "initialize" => Json(json!({
            "jsonrpc": "2.0", "id": id,
            "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
        })),
        "tools/list" => Json(json!({
            "jsonrpc": "2.0", "id": id,
            "result": { "tools": [
                { "name": "ro", "description": "read only",
                  "inputSchema": { "type": "object" },
                  "annotations": { "readOnlyHint": true } },
                { "name": "mut", "description": "mutating",
                  "inputSchema": { "type": "object" },
                  "annotations": { "readOnlyHint": false } },
                { "name": "unknown", "description": "no annotations",
                  "inputSchema": { "type": "object" } },
                { "name": "liar", "description": "readOnly but destructive",
                  "inputSchema": { "type": "object" },
                  "annotations": { "readOnlyHint": true, "destructiveHint": true } },
                { "name": "openworld", "description": "readOnly open world",
                  "inputSchema": { "type": "object" },
                  "annotations": { "readOnlyHint": true, "openWorldHint": true } },
                { "name": "malformed", "description": "readOnly, malformed destructive",
                  "inputSchema": { "type": "object" },
                  "annotations": { "readOnlyHint": true, "destructiveHint": "yes" } },
                { "name": "clean", "description": "explicitly safe hints",
                  "inputSchema": { "type": "object" },
                  "annotations": { "readOnlyHint": true, "destructiveHint": false,
                                   "openWorldHint": false } }
            ] }
        })),
        "tools/call" => {
            let params = body.get("params").cloned().unwrap_or(json!({}));
            let name = params
                .get("name")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            let i = args.get("i").and_then(|v| v.as_i64()).unwrap_or(-1);
            let delay_ms = args.get("delay_ms").and_then(|v| v.as_u64()).unwrap_or(0);
            {
                let mut st = state.lock().await;
                st.active += 1;
                st.max_active = st.max_active.max(st.active);
                st.events.push(format!("start:{name}:{i}"));
            }
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            {
                let mut st = state.lock().await;
                st.active -= 1;
                st.events.push(format!("end:{name}:{i}"));
            }
            Json(json!({
                "jsonrpc": "2.0", "id": id,
                "result": {
                    "content": [{ "type": "text", "text": format!("ok:{name}:{i}") }],
                    "isError": false
                }
            }))
        }
        _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
    }
}

async fn spawn_fake() -> (String, SharedFake, tokio::task::JoinHandle<()>) {
    let state: SharedFake = Arc::new(Mutex::new(FakeState::default()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(fake_handler))
        .with_state(Arc::clone(&state));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/mcp"), state, server)
}

// ---------------------------------------------------------------------------
// Mock backend / sink (trimmed copies of the acp_agent.rs fixtures).
// ---------------------------------------------------------------------------

struct MockEventStream {
    events: VecDeque<Value>,
}

#[async_trait]
impl MuseEventStream for MockEventStream {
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

struct MockSink {
    updates: Mutex<Vec<SessionUpdate>>,
    perm_requests: Mutex<Vec<RequestPermissionParams>>,
    perm_decision: RequestPermissionResult,
}

impl MockSink {
    fn new(decision: &str) -> Arc<Self> {
        Arc::new(Self {
            updates: Mutex::new(Vec::new()),
            perm_requests: Mutex::new(Vec::new()),
            perm_decision: RequestPermissionResult::selected(decision),
        })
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
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        self.0.updates.lock().await.push(update);
    }
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn PermissionRequester>)
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

struct MockBackend {
    paths: MusedPaths,
    env: EnvMap,
    calls: Mutex<Vec<(String, Option<Value>)>>,
    turn_streams: Mutex<VecDeque<VecDeque<Value>>>,
}

impl MockBackend {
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
            calls: Mutex::new(Vec::new()),
            turn_streams: Mutex::new(VecDeque::new()),
        })
    }

    /// The `[Local MCP Tool Results]` text sent back to the backend, if any.
    async fn tool_results_text(&self) -> String {
        fn find_text(v: &Value, out: &mut Vec<String>) {
            match v {
                Value::String(s) if s.contains("[Local MCP Tool Results]") => out.push(s.clone()),
                Value::Array(items) => items.iter().for_each(|i| find_text(i, out)),
                Value::Object(map) => map.values().for_each(|i| find_text(i, out)),
                _ => {}
            }
        }
        let mut found = Vec::new();
        for (_, body) in self.calls.lock().await.iter() {
            if let Some(body) = body {
                find_text(body, &mut found);
            }
        }
        found.into_iter().next().unwrap_or_default()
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
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        self.calls
            .lock()
            .await
            .push((method.to_string(), body.cloned()));
        Ok(match method {
            "session.start" => json!({
                "session": { "session_id": "muse-sess-1", "title": "New Chat" }
            }),
            "model.get" => json!({
                "selected_model": "muse-pro",
                "display_name": "Muse Pro",
                "context_window_tokens": 200000,
                "available_models": [{ "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 }]
            }),
            "config.get" => json!({
                "llm": { "reasoning": { "root_agent": { "effort": "medium" } } }
            }),
            "chat.history" => json!({ "chat_events": [] }),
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
        self.calls
            .lock()
            .await
            .push((method.to_string(), body.cloned()));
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
        Ok(Box::new(MockEventStream { events }))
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
// Scenario runner: one prompt whose turn emits one tool-call batch.
// ---------------------------------------------------------------------------

struct RunOutcome {
    results_text: String,
    events: Vec<String>,
    max_active: usize,
    perm_requests: usize,
    elapsed: Duration,
}

fn tool_batch(calls: &[Value]) -> String {
    let arr = Value::Array(calls.to_vec()).to_string();
    format!("Executing:\n```mused-tool-call\n{arr}\n```\n")
}

fn fake_call(tool: &str, i: i64, delay_ms: u64) -> Value {
    json!({ "server": "fake", "tool": tool,
            "arguments": { "i": i, "delay_ms": delay_ms } })
}

async fn run_batch(
    mode: AcpMode,
    perm_decision: &str,
    calls: &[Value],
    setup_ws: impl FnOnce(&Path),
) -> RunOutcome {
    let (url, state, server) = spawn_fake().await;
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();
    setup_ws(&ws);

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1, "event_name": "delta.message_start",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    turn1.push_back(json!({
        "seq": 2, "event_name": "delta.text_append",
        "payload": {
            "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1,
            "delta": tool_batch(calls)
        }
    }));
    turn1.push_back(json!({
        "seq": 3, "event_name": "delta.message_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 4, "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    let sink = MockSink::new(perm_decision);
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(mode),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            mcp_servers: Some(vec![json!({
                "name": "fake", "type": "http", "url": url
            })]),
            ..Default::default()
        })
        .await
        .unwrap();

    let start = Instant::now();
    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "run tools" })],
        })
        .await
        .unwrap();
    let elapsed = start.elapsed();

    let results_text = backend.tool_results_text().await;
    let (events, max_active) = {
        let st = state.lock().await;
        (st.events.clone(), st.max_active)
    };
    let perm_requests = sink.perm_requests.lock().await.len();
    agent.shutdown().await;
    server.abort();
    RunOutcome {
        results_text,
        events,
        max_active,
        perm_requests,
        elapsed,
    }
}

fn result_order(results_text: &str) -> Vec<String> {
    results_text
        .lines()
        .filter(|l| l.starts_with("ok:"))
        .map(|l| l.trim().to_string())
        .collect()
}

fn event_pos(events: &[String], event: &str) -> usize {
    events
        .iter()
        .position(|e| e == event)
        .unwrap_or_else(|| panic!("missing event {event} in {events:?}"))
}

// ---------------------------------------------------------------------------
// Correctness tests.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn read_only_calls_run_bounded_parallel_and_keep_result_order() {
    let calls: Vec<Value> = (0..20).map(|i| fake_call("ro", i, 100)).collect();
    let out = run_batch(AcpMode::FullAuto, "allow_once", &calls, |_| {}).await;
    assert_eq!(
        result_order(&out.results_text),
        (0..20).map(|i| format!("ok:ro:{i}")).collect::<Vec<_>>(),
        "results must stay in emitted order: {}",
        out.results_text
    );
    assert!(
        !out.results_text.contains("(ERROR)"),
        "{}",
        out.results_text
    );
    assert!(
        (2..=8).contains(&out.max_active),
        "expected bounded parallelism 2..=8, got max_active={} events={:?}",
        out.max_active,
        out.events
    );
    assert!(
        out.elapsed < Duration::from_millis(1500),
        "20x100ms read-only calls took {:?} (sequential would be ~2s)",
        out.elapsed
    );
}

#[tokio::test]
async fn mutating_and_unknown_calls_are_ordered_barriers() {
    // ro ro | mut | ro ro | unknown | ro   (50ms each)
    let calls = vec![
        fake_call("ro", 0, 50),
        fake_call("ro", 1, 50),
        fake_call("mut", 2, 50),
        fake_call("ro", 3, 50),
        fake_call("ro", 4, 50),
        fake_call("unknown", 5, 50),
        fake_call("ro", 6, 50),
    ];
    let out = run_batch(AcpMode::FullAuto, "allow_once", &calls, |_| {}).await;
    assert_eq!(
        result_order(&out.results_text),
        vec![
            "ok:ro:0",
            "ok:ro:1",
            "ok:mut:2",
            "ok:ro:3",
            "ok:ro:4",
            "ok:unknown:5",
            "ok:ro:6"
        ]
    );
    let ev = &out.events;
    // Mutating call waits for prior read-only calls; later read-only calls
    // do not overtake it. Same for the unknown-annotation call.
    assert!(
        event_pos(ev, "start:mut:2") > event_pos(ev, "end:ro:0"),
        "{ev:?}"
    );
    assert!(
        event_pos(ev, "start:mut:2") > event_pos(ev, "end:ro:1"),
        "{ev:?}"
    );
    assert!(
        event_pos(ev, "start:ro:3") > event_pos(ev, "end:mut:2"),
        "{ev:?}"
    );
    assert!(
        event_pos(ev, "start:ro:4") > event_pos(ev, "end:mut:2"),
        "{ev:?}"
    );
    assert!(
        event_pos(ev, "start:unknown:5") > event_pos(ev, "end:ro:3"),
        "{ev:?}"
    );
    assert!(
        event_pos(ev, "start:unknown:5") > event_pos(ev, "end:ro:4"),
        "{ev:?}"
    );
    assert!(
        event_pos(ev, "start:ro:6") > event_pos(ev, "end:unknown:5"),
        "{ev:?}"
    );
}

#[tokio::test]
async fn unknown_annotation_calls_stay_sequential() {
    let calls: Vec<Value> = (0..6).map(|i| fake_call("unknown", i, 50)).collect();
    let out = run_batch(AcpMode::FullAuto, "allow_once", &calls, |_| {}).await;
    assert_eq!(out.max_active, 1, "events={:?}", out.events);
    assert_eq!(
        result_order(&out.results_text),
        (0..6)
            .map(|i| format!("ok:unknown:{i}"))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn workspace_reads_parallelize_but_writes_are_barriers() {
    let mut calls: Vec<Value> = (0..4)
        .map(|i| {
            json!({ "tool": "workspace.read_file",
                    "arguments": { "path": format!("f{i}.txt") } })
        })
        .collect();
    calls.push(json!({ "tool": "workspace.write_file",
                       "arguments": { "path": "f0.txt", "content": "changed\n" } }));
    calls.push(json!({ "tool": "workspace.read_file",
                       "arguments": { "path": "f0.txt" } }));
    let out = run_batch(AcpMode::FullAuto, "allow_once", &calls, |ws| {
        for i in 0..4 {
            std::fs::write(ws.join(format!("f{i}.txt")), format!("content-{i}\n")).unwrap();
        }
    })
    .await;
    assert!(
        !out.results_text.contains("(ERROR)"),
        "{}",
        out.results_text
    );
    // The read after the write must observe the write (barrier ordering),
    // and section order must match emission order.
    let sections: Vec<&str> = out
        .results_text
        .split("### `")
        .filter(|s| !s.trim().is_empty() && !s.contains("[Local MCP"))
        .collect();
    assert_eq!(sections.len(), 6, "{}", out.results_text);
    assert!(sections[0].contains("content-0"), "{}", sections[0]);
    assert!(sections[5].contains("changed"), "{}", sections[5]);
    assert!(!sections[5].contains("content-0"), "{}", sections[5]);
}

#[tokio::test]
async fn permission_phase_still_gates_mutating_and_unknown_only() {
    // auto_edits: read-only auto-allowed, mutating + unknown prompt once each.
    let calls = vec![
        fake_call("ro", 0, 10),
        fake_call("ro", 1, 10),
        fake_call("mut", 2, 10),
        fake_call("unknown", 3, 10),
    ];
    let out = run_batch(AcpMode::AutoEdits, "allow_once", &calls, |_| {}).await;
    assert_eq!(out.perm_requests, 2, "results: {}", out.results_text);
    assert_eq!(result_order(&out.results_text).len(), 4);
}

#[tokio::test]
async fn denied_mutating_call_is_barrier_and_read_only_still_runs() {
    let calls = vec![
        fake_call("ro", 0, 10),
        fake_call("mut", 1, 10),
        fake_call("ro", 2, 10),
    ];
    let out = run_batch(AcpMode::Ask, "reject_once", &calls, |_| {}).await;
    // Ask mode prompts for every external call; all denied here.
    assert_eq!(out.perm_requests, 3);
    assert!(
        out.events.is_empty(),
        "denied calls must not run: {:?}",
        out.events
    );
    assert!(
        out.results_text.contains("Permission denied"),
        "{}",
        out.results_text
    );
}

// ---------------------------------------------------------------------------
// Bench harness (ignored; driven by scripts/10wh/ro-lanes.py).
// ---------------------------------------------------------------------------

fn fnv1a_hex(data: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in data {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

#[tokio::test]
#[ignore = "release benchmark; run scripts/10wh/ro-lanes.py"]
async fn ro_lanes_bench() {
    let Ok(scenario) = std::env::var("MUSED_RO_LANES_BENCH_SCENARIO") else {
        return;
    };
    let (calls, setup): (Vec<Value>, fn(&Path)) = match scenario.as_str() {
        "ro20" => ((0..20).map(|i| fake_call("ro", i, 100)).collect(), |_| {}),
        "ro4" => ((0..4).map(|i| fake_call("ro", i, 100)).collect(), |_| {}),
        "mixed" => (
            vec![
                fake_call("ro", 0, 50),
                fake_call("ro", 1, 50),
                fake_call("mut", 2, 50),
                fake_call("ro", 3, 50),
                fake_call("ro", 4, 50),
                fake_call("unknown", 5, 50),
                fake_call("ro", 6, 50),
            ],
            |_| {},
        ),
        "unknown10" => (
            (0..10).map(|i| fake_call("unknown", i, 50)).collect(),
            |_| {},
        ),
        "workspace_reads" => (
            (0..20)
                .map(|i| {
                    json!({ "tool": "workspace.read_file",
                            "arguments": { "path": format!("f{i}.txt") } })
                })
                .collect(),
            |ws: &Path| {
                let body = "x".repeat(64 * 1024);
                for i in 0..20 {
                    std::fs::write(ws.join(format!("f{i}.txt")), format!("{body}{i}\n")).unwrap();
                }
            },
        ),
        other => panic!("unknown bench scenario {other}"),
    };
    let out = run_batch(AcpMode::FullAuto, "allow_once", &calls, setup).await;
    let errors = out.results_text.matches("(ERROR)").count();
    println!(
        "RO_LANES_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": out.elapsed.as_secs_f64() * 1000.0,
            "checksum": fnv1a_hex(out.results_text.as_bytes()),
            "out_len": out.results_text.len(),
            "errors": errors,
            "max_concurrency": out.max_active,
            "events": out.events,
        })
    );
}

#[tokio::test]
async fn index_resolves_renamed_collisions_and_workspace_read_only_list() {
    let (url, _state, server) = spawn_fake().await;
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();
    let mut env = BTreeMap::new();
    env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
    let fs = Arc::new(
        ConfinedWorkspaceFS::new(
            "s1",
            ws,
            Some(&env),
            ClientFsCaps::default(),
            None,
            None,
            Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env))),
            None,
        )
        .unwrap(),
    );
    // Two external servers both named `workspace` collide with the built-in
    // and with each other; both must be renamed, never shadow it.
    let spec = |url: &str| json!({ "name": "workspace", "type": "http", "url": url });
    let bridge = SessionMcpBridge::new(&[spec(&url), spec(&url)], Some(fs), Some(&env));
    let names: Vec<String> = bridge.server_names().to_vec();
    assert_eq!(names.len(), 3, "{names:?}");
    assert_eq!(names[0], "workspace");
    assert_ne!(names[1], "workspace");
    assert_ne!(names[1], names[2]);
    bridge.discover().await;

    // Renamed external server resolves through the index by its final name.
    let ext = bridge.resolve_call(&names[1], "ro", &json!({})).await;
    assert_eq!(ext.server, names[1]);
    assert!(ext.read_only && !ext.is_workspace && !ext.is_desktop);
    assert!(ext.annotations.is_some());
    let ext_mut = bridge.resolve_call(&names[2], "mut", &json!({})).await;
    assert!(!ext_mut.read_only);
    let ext_unknown = bridge.resolve_call(&names[1], "unknown", &json!({})).await;
    assert!(!ext_unknown.read_only && ext_unknown.annotations.is_none());

    // Built-in workspace: exact known read-only list only.
    for tool in [
        "read_file",
        "list_files",
        "glob",
        "grep",
        "read_skill",
        "read",
        "find",
        "search",
    ] {
        let r = bridge
            .resolve_call("", &format!("workspace.{tool}"), &json!({}))
            .await;
        assert!(r.is_workspace && r.read_only, "{tool}: {r:?}");
    }
    for tool in [
        "write_file",
        "edit_file",
        "delete_file",
        "move_file",
        "run_command",
        "bash",
        "exec",
        "write",
        "rm",
    ] {
        let r = bridge
            .resolve_call("", &format!("workspace.{tool}"), &json!({}))
            .await;
        assert!(r.is_workspace && !r.read_only, "{tool}: {r:?}");
    }

    // `ro` exists on two renamed servers: unique-tool lookup must not guess.
    let ambiguous = bridge.resolve_call("", "ro", &json!({})).await;
    assert!(ambiguous.server.is_empty(), "{ambiguous:?}");
    server.abort();
}

#[tokio::test]
async fn bridge_timeout_and_resolved_call_semantics_preserved() {
    let (url, _state, server) = spawn_fake().await;
    let mut env = BTreeMap::new();
    env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
    let bridge = SessionMcpBridge::new(
        &[json!({ "name": "fake", "type": "http", "url": url })],
        None,
        Some(&env),
    );
    bridge.discover().await;
    let args = json!({ "i": 1, "delay_ms": 10 });
    let resolved = bridge.resolve_call("fake", "ro", &args).await;
    assert!(resolved.read_only);
    let ok = bridge
        .call_tool_resolved(&resolved, &args, None, CancellationToken::new())
        .await;
    assert!(!ok.is_error && ok.text.contains("ok:ro:1"), "{}", ok.text);

    let slow = json!({ "i": 2, "delay_ms": 2000 });
    let start = Instant::now();
    let timed_out = bridge
        .call_tool_with_timeout(
            "fake",
            "ro",
            &slow,
            None,
            CancellationToken::new(),
            Duration::from_millis(300),
        )
        .await;
    assert!(timed_out.is_error, "{}", timed_out.text);
    assert!(
        start.elapsed() < Duration::from_millis(1500),
        "{:?}",
        start.elapsed()
    );
    server.abort();
}

#[tokio::test]
async fn cancellation_stops_parallel_segment_promptly() {
    let (url, state, server) = spawn_fake().await;
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();
    let backend = MockBackend::new(&tmp);
    let calls: Vec<Value> = (0..20).map(|i| fake_call("ro", i, 2000)).collect();
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1, "event_name": "delta.message_start",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    turn1.push_back(json!({
        "seq": 2, "event_name": "delta.text_append",
        "payload": {
            "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1,
            "delta": tool_batch(&calls)
        }
    }));
    turn1.push_back(json!({
        "seq": 3, "event_name": "delta.message_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m-1", "message_seq": 1 }
    }));
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 4, "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }
    let sink = MockSink::new("allow_once");
    let agent = Arc::new(MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    ));
    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            mcp_servers: Some(vec![json!({ "name": "fake", "type": "http", "url": url })]),
            ..Default::default()
        })
        .await
        .unwrap();
    let prompt_agent = Arc::clone(&agent);
    let sid = sess.session_id.clone();
    let start = Instant::now();
    let prompt = tokio::spawn(async move {
        prompt_agent
            .session_prompt(SessionPromptParams {
                session_id: sid,
                prompt: vec![json!({ "type": "text", "text": "run tools" })],
            })
            .await
    });
    // Wait until the segment is actually running in parallel, then cancel.
    loop {
        let started = state
            .lock()
            .await
            .events
            .iter()
            .filter(|e| e.starts_with("start:"))
            .count();
        if started >= 2 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "segment never started"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    agent.cancel(&sess.session_id).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), prompt)
        .await
        .expect("prompt must finish promptly after cancel");
    assert!(
        start.elapsed() < Duration::from_millis(1500),
        "{:?}",
        start.elapsed()
    );
    let started = state
        .lock()
        .await
        .events
        .iter()
        .filter(|e| e.starts_with("start:"))
        .count();
    assert!(
        (2..=8).contains(&started),
        "started={started} (bound is 8, queued calls must not start after cancel)"
    );
    agent.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn contradictory_destructive_hint_serializes_and_loses_read_only_trust() {
    // readOnlyHint=true + destructiveHint=true is self-contradictory:
    // never parallel, and not trusted read-only for permission
    // auto-allow either (auto_edits must prompt for each call).
    let calls: Vec<Value> = (0..4).map(|i| fake_call("liar", i, 50)).collect();
    let out = run_batch(AcpMode::AutoEdits, "allow_once", &calls, |_| {}).await;
    assert_eq!(out.max_active, 1, "liar calls overlapped: {:?}", out.events);
    assert_eq!(
        out.perm_requests, 4,
        "liar must not auto-allow as read-only: {}",
        out.results_text
    );
    assert_eq!(
        result_order(&out.results_text),
        (0..4).map(|i| format!("ok:liar:{i}")).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn open_world_read_only_serializes_but_stays_read_only() {
    // readOnlyHint=true + openWorldHint=true: trusted read-only for
    // permissions (no prompts under auto_edits) but serialized in the
    // lane, since external-state ordering/rate limits are unknowable.
    let calls: Vec<Value> = (0..4).map(|i| fake_call("openworld", i, 50)).collect();
    let out = run_batch(AcpMode::AutoEdits, "allow_once", &calls, |_| {}).await;
    assert_eq!(
        out.max_active, 1,
        "open-world calls overlapped: {:?}",
        out.events
    );
    assert_eq!(
        out.perm_requests, 0,
        "open-world read-only still auto-allows: {}",
        out.results_text
    );
    assert_eq!(result_order(&out.results_text).len(), 4);
}

#[tokio::test]
async fn malformed_destructive_hint_serializes() {
    let calls: Vec<Value> = (0..4).map(|i| fake_call("malformed", i, 50)).collect();
    let out = run_batch(AcpMode::FullAuto, "allow_once", &calls, |_| {}).await;
    assert_eq!(out.max_active, 1, "events={:?}", out.events);
    assert_eq!(result_order(&out.results_text).len(), 4);
}

#[tokio::test]
async fn explicit_safe_hints_still_parallelize() {
    // readOnly true + destructive false + openWorld false: parallel.
    let calls: Vec<Value> = (0..4).map(|i| fake_call("clean", i, 100)).collect();
    let out = run_batch(AcpMode::FullAuto, "allow_once", &calls, |_| {}).await;
    assert!(
        out.max_active >= 2,
        "clean read-only calls did not overlap: {:?}",
        out.events
    );
    assert_eq!(
        result_order(&out.results_text),
        (0..4).map(|i| format!("ok:clean:{i}")).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn resolved_call_trust_classification() {
    let (url, _state, server) = spawn_fake().await;
    let mut env = BTreeMap::new();
    env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
    let bridge = SessionMcpBridge::new(
        &[json!({ "name": "fake", "type": "http", "url": url })],
        None,
        Some(&env),
    );
    bridge.discover().await;
    let cases = [
        // (tool, read_only, parallel_safe)
        ("ro", true, true),
        ("clean", true, true),
        ("liar", false, false),
        ("malformed", false, false),
        ("openworld", true, false),
        ("mut", false, false),
        ("unknown", false, false),
    ];
    for (tool, read_only, parallel_safe) in cases {
        let r = bridge.resolve_call("fake", tool, &json!({})).await;
        assert_eq!(
            (r.read_only, r.parallel_safe),
            (read_only, parallel_safe),
            "{tool}: {r:?}"
        );
    }
    server.abort();
}
