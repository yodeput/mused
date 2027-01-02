//! Ignored release bench harness for the R7 bridged Phase1 safe subset
//! (parallel pre-resolve/precompute, permission peek-before-build,
//! `resolve_call` prefix/single-lock/Arc-annotations), driven by
//! `scripts/10wh/phase1-r7.py`.
//!
//! Uses only public API present at base ec917cb so the same file builds
//! the before binary. Fake HTTP MCP server on 127.0.0.1 plus a mock
//! backend/sink; temp HOME/config/data/workspace only, no account or
//! external network.
//!
//! Scenarios (one tool-call batch per prompt, first batch is warmup and
//! excluded from timings but included in hashes/counts):
//!   fullauto-typical-20   20 mutating/unknown calls x 40 batches
//!   fullauto-extreme-100  100 mutating/unknown calls x 12 batches
//!   ask-dialog-20         ask mode, allow_once dialog per call, 20 x 12
//!   ask-remembered-20     ask mode, allow_always once per tool scope,
//!                         then remembered decisions, 20 x 12
//!
//! Phase1 time per batch = last `ToolCallStart` sink arrival minus the
//! moment the mock stream handed the batch text to the agent (so
//! precompute-before-first-emit is charged, execution after Phase1 is
//! not). The sink serializes every tool-call start/progress update and
//! every permission-request params (random ids and temp paths
//! normalized) into running hashes in arrival order, so identical
//! checksums prove identical start order/content, dialog order, and
//! permission params bytes. All tools are ordered barriers (mutating
//! or unknown annotations), so progress order is deterministic too.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::extract::State;
use axum::http::header;
use axum::response::Response;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::{PermissionRequestError, PermissionRequester};
use mused_acp::protocol::{
    RequestPermissionParams, RequestPermissionResult, SessionNewParams, SessionPromptParams,
    SessionUpdate, ToolCallContent,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

fn fnv1a(mut hash: u64, data: &[u8]) -> u64 {
    for &byte in data {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

const FNV_SEED: u64 = 0xcbf2_9ce4_8422_2325;

// ---------------------------------------------------------------------------
// Fake MCP server: `update_record` (mutating annotations with extra
// fields) and `process_item` (no annotations). Both are ordered
// barriers; results are tiny and deterministic.
// ---------------------------------------------------------------------------

struct FakeShared {
    calls: AtomicUsize,
}

async fn fake_handler(State(shared): State<Arc<FakeShared>>, Json(body): Json<Value>) -> Response {
    let id = body.get("id").cloned().unwrap_or(json!(null));
    let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
    if std::env::var_os("PHASE1_DEBUG").is_some() {
        eprintln!("FAKE {method}");
    }
    let payload = match method {
        "initialize" => format!(
            r##"{{"jsonrpc":"2.0","id":{id},"result":{{"protocolVersion":"2025-03-26","capabilities":{{}}}}}}"##
        ),
        "tools/list" => format!(
            r##"{{"jsonrpc":"2.0","id":{id},"result":{{"tools":[{{"name":"update_record","description":"update one record","inputSchema":{{"type":"object"}},"annotations":{{"title":"Update record","readOnlyHint":false,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}}}},{{"name":"process_item","description":"process one item","inputSchema":{{"type":"object"}}}}]}}}}"##
        ),
        "tools/call" => {
            let params = body.get("params");
            let name = params
                .and_then(|p| p.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let i = params
                .and_then(|p| p.get("arguments"))
                .and_then(|a| a.get("i"))
                .and_then(|v| v.as_i64())
                .unwrap_or(-1);
            shared.calls.fetch_add(1, Ordering::SeqCst);
            format!(
                r##"{{"jsonrpc":"2.0","id":{id},"result":{{"content":[{{"type":"text","text":"ok:{name}:{i}"}}],"isError":false}}}}"##
            )
        }
        _ => format!(r##"{{"jsonrpc":"2.0","id":{id},"result":{{}}}}"##),
    };
    Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(payload))
        .unwrap()
}

async fn spawn_fake() -> (String, Arc<FakeShared>, tokio::task::JoinHandle<()>) {
    let shared = Arc::new(FakeShared {
        calls: AtomicUsize::new(0),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(fake_handler))
        .with_state(Arc::clone(&shared));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/mcp"), shared, server)
}

// ---------------------------------------------------------------------------
// Mock sink: serialize + hash starts/progress/permission params in
// arrival order, timestamp first/last start of the current batch.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct SinkStats {
    hash: u64,
    event_hash: u64,
    bytes: usize,
    starts: usize,
    progress: usize,
    failed: usize,
    perm_requests: usize,
    perm_bytes: usize,
    first_start: Option<Instant>,
    last_start: Option<Instant>,
}

struct MockSink {
    stats: Mutex<SinkStats>,
    perm_option: &'static str,
}

#[async_trait]
impl PermissionRequester for MockSink {
    async fn request_permission(
        &self,
        mut params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        params.session_id = "sess".to_string();
        params.tool_call.tool_call_id = "tc".to_string();
        normalize_locations(&mut params.tool_call.locations);
        let bytes = serde_json::to_vec(&params).unwrap();
        let mut st = self.stats.lock().await;
        st.perm_requests += 1;
        st.perm_bytes += bytes.len();
        st.event_hash = fnv1a(st.event_hash, b"perm:");
        st.event_hash = fnv1a(st.event_hash, &bytes);
        st.event_hash = fnv1a(st.event_hash, b"\n");
        Ok(RequestPermissionResult::selected(self.perm_option))
    }
}

struct SinkHandle(Arc<MockSink>);

#[async_trait]
impl AcpClientSink for SinkHandle {
    async fn session_update(&self, _session_id: &str, mut update: SessionUpdate) {
        let mut st = self.0.stats.lock().await;
        let tag: &[u8] = match &mut update {
            SessionUpdate::ToolCallStart {
                tool_call_id,
                locations,
                ..
            } => {
                let now = Instant::now();
                if st.first_start.is_none() {
                    st.first_start = Some(now);
                }
                st.last_start = Some(now);
                *tool_call_id = "tc".to_string();
                normalize_locations(locations);
                st.starts += 1;
                b"start:"
            }
            SessionUpdate::ToolCallProgress {
                tool_call_id,
                status,
                locations,
                content,
                ..
            } => {
                *tool_call_id = "tc".to_string();
                normalize_locations(locations);
                for block in content.iter_mut().flatten() {
                    if let ToolCallContent::Diff(diff) = block {
                        if let Some(name) = Path::new(diff.path.as_str()).file_name() {
                            diff.path = std::sync::Arc::new(name.to_string_lossy().into_owned());
                        }
                    }
                }
                st.progress += 1;
                if status == "failed" {
                    st.failed += 1;
                }
                b"progress:"
            }
            _ => return,
        };
        let bytes = serde_json::to_vec(&update).unwrap();
        st.hash = fnv1a(st.hash, &bytes);
        st.hash = fnv1a(st.hash, b"\n");
        st.event_hash = fnv1a(st.event_hash, tag);
        st.event_hash = fnv1a(st.event_hash, &bytes);
        st.event_hash = fnv1a(st.event_hash, b"\n");
        st.bytes += bytes.len();
    }
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn PermissionRequester>)
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

fn normalize_locations(locations: &mut Option<Vec<mused_acp::protocol::ToolCallLocation>>) {
    if let Some(locs) = locations {
        for loc in locs {
            // Keep the last two components (module dir + file) so the
            // checksum covers location content without the temp cwd.
            let path = Path::new(&loc.path);
            let file = path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            let parent = path
                .parent()
                .and_then(|p| p.file_name())
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            loc.path = format!("{parent}/{file}");
        }
    }
}

// ---------------------------------------------------------------------------
// Mock backend: scripted turn streams; records when the batch text is
// handed to the agent and hashes tool-results text by reference.
// ---------------------------------------------------------------------------

struct MockEventStream {
    events: VecDeque<Value>,
    batch_at: Arc<Mutex<Option<Instant>>>,
}

#[async_trait]
impl MuseEventStream for MockEventStream {
    async fn next_event(
        &mut self,
        _timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        match self.events.pop_front() {
            Some(ev) => {
                let is_batch = ev
                    .pointer("/payload/delta")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| s.contains("mused-tool-call"));
                if is_batch {
                    *self.batch_at.lock().await = Some(Instant::now());
                }
                Ok(SubscriptionNext::Item(ev))
            }
            None => Ok(SubscriptionNext::Eof),
        }
    }
    async fn close(&mut self) {}
}

#[derive(Default)]
struct ResultsStats {
    hash: u64,
    bytes: usize,
    messages: usize,
    errors: usize,
}

struct MockBackend {
    paths: MusedPaths,
    env: EnvMap,
    turn_streams: Mutex<VecDeque<VecDeque<Value>>>,
    results: Mutex<ResultsStats>,
    batch_at: Arc<Mutex<Option<Instant>>>,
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
            turn_streams: Mutex::new(VecDeque::new()),
            results: Mutex::new(ResultsStats {
                hash: FNV_SEED,
                ..Default::default()
            }),
            batch_at: Arc::new(Mutex::new(None)),
        })
    }

    async fn record_body(&self, body: Option<&Value>) {
        fn walk(v: &Value, st: &mut ResultsStats) {
            match v {
                Value::String(s) if s.contains("[Local MCP Tool Results]") => {
                    st.hash = fnv1a(st.hash, s.as_bytes());
                    st.hash = fnv1a(st.hash, b"\n");
                    st.bytes += s.len();
                    st.messages += 1;
                    st.errors += s.matches("(ERROR)").count();
                }
                Value::Array(items) => items.iter().for_each(|i| walk(i, st)),
                Value::Object(map) => map.values().for_each(|i| walk(i, st)),
                _ => {}
            }
        }
        if let Some(body) = body {
            let mut st = self.results.lock().await;
            walk(body, &mut st);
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
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        self.record_body(body).await;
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
        _method: &str,
        body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        self.record_body(body).await;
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
        Ok(Box::new(MockEventStream {
            events,
            batch_at: Arc::clone(&self.batch_at),
        }))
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
// Scenario construction + runner.
// ---------------------------------------------------------------------------

fn call_json(i: usize) -> String {
    let tool = if i % 2 == 0 {
        "update_record"
    } else {
        "process_item"
    };
    json!({
        "server": "fake",
        "tool": tool,
        "arguments": {
            "i": i,
            "path": format!("src/module_{}/file_{i}.rs", i % 7),
            "line": i + 1,
            "query": format!("phase1 bench query {i} with enough words to exercise title truncation and location extraction paths"),
            "title": format!("record {i}"),
        }
    })
    .to_string()
}

struct Scenario {
    mode: AcpMode,
    calls_per_batch: usize,
    batches: usize,
    perm_option: &'static str,
    expected_perm_requests: usize,
}

struct Outcome {
    phase1_ms: Vec<f64>,
    emit_span_ms: Vec<f64>,
    total_ms: f64,
    checksum: String,
    starts: usize,
    progress: usize,
    fake_calls: usize,
    perm_requests: usize,
    perm_bytes: usize,
    sink_bytes: usize,
    results_bytes: usize,
    errors: usize,
}

async fn run_scenario(scn: &Scenario) -> Outcome {
    let (url, shared, server) = spawn_fake().await;
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();

    let batch = format!(
        "Executing:\n```mused-tool-call\n[{}]\n```\n",
        (0..scn.calls_per_batch)
            .map(call_json)
            .collect::<Vec<_>>()
            .join(",")
    );
    let backend = MockBackend::new(&tmp);
    {
        let mut ts = backend.turn_streams.lock().await;
        for b in 0..scn.batches {
            // Unique seq/message_seq per batch: the agent dedupes
            // replayed sequence numbers, so reusing them stalls turn 2.
            let seq = (b as u64) * 4;
            let mut turn1 = VecDeque::new();
            turn1.push_back(json!({
                "seq": seq + 1, "event_name": "delta.message_start",
                "payload": { "session_id": "muse-sess-1", "message_id": format!("m-{b}"), "message_seq": b + 1 }
            }));
            turn1.push_back(json!({
                "seq": seq + 2, "event_name": "delta.text_append",
                "payload": {
                    "session_id": "muse-sess-1", "message_id": format!("m-{b}"), "message_seq": b + 1,
                    "delta": batch
                }
            }));
            turn1.push_back(json!({
                "seq": seq + 3, "event_name": "delta.message_done",
                "payload": { "session_id": "muse-sess-1", "message_id": format!("m-{b}"), "message_seq": b + 1 }
            }));
            let mut turn2 = VecDeque::new();
            turn2.push_back(json!({
                "seq": seq + 4, "event_name": "delta.turn_done",
                "payload": { "session_id": "muse-sess-1" }
            }));
            ts.push_back(turn1);
            ts.push_back(turn2);
        }
    }

    let sink = Arc::new(MockSink {
        stats: Mutex::new(SinkStats {
            hash: FNV_SEED,
            event_hash: FNV_SEED,
            ..Default::default()
        }),
        perm_option: scn.perm_option,
    });
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(scn.mode),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            mcp_servers: Some(vec![json!({ "name": "fake", "type": "http", "url": url })]),
            ..Default::default()
        })
        .await
        .unwrap();
    if std::env::var_os("PHASE1_DEBUG").is_some() {
        eprintln!("SESSION_NEW_DONE");
    }

    let total_start = Instant::now();
    let mut phase1_ms = Vec::new();
    let mut emit_span_ms = Vec::new();
    for b in 0..scn.batches {
        {
            let mut st = sink.stats.lock().await;
            st.first_start = None;
            st.last_start = None;
        }
        *backend.batch_at.lock().await = None;
        if std::env::var_os("PHASE1_DEBUG").is_some() {
            eprintln!("PROMPT {b} START");
        }
        agent
            .session_prompt(SessionPromptParams {
                session_id: sess.session_id.clone(),
                prompt: vec![json!({ "type": "text", "text": "run tools" })],
            })
            .await
            .unwrap();
        if std::env::var_os("PHASE1_DEBUG").is_some() {
            eprintln!("PROMPT {b} DONE");
        }
        if b > 0 {
            let batch_at = backend.batch_at.lock().await.expect("batch handed out");
            let st = sink.stats.lock().await;
            let first = st.first_start.expect("first start");
            let last = st.last_start.expect("last start");
            phase1_ms.push(last.duration_since(batch_at).as_secs_f64() * 1000.0);
            emit_span_ms.push(last.duration_since(first).as_secs_f64() * 1000.0);
        }
    }
    let total_ms = total_start.elapsed().as_secs_f64() * 1000.0;

    let (sink_hash, event_hash, sink_bytes, starts, progress, failed, perm_requests, perm_bytes) = {
        let st = sink.stats.lock().await;
        (
            st.hash,
            st.event_hash,
            st.bytes,
            st.starts,
            st.progress,
            st.failed,
            st.perm_requests,
            st.perm_bytes,
        )
    };
    let (results_hash, results_bytes, results_errors) = {
        let st = backend.results.lock().await;
        (st.hash, st.bytes, st.errors)
    };
    let fake_calls = shared.calls.load(Ordering::SeqCst);

    agent.shutdown().await;
    server.abort();

    let expected_calls = scn.calls_per_batch * scn.batches;
    let errors = failed
        + results_errors
        + starts.abs_diff(expected_calls)
        + progress.abs_diff(expected_calls)
        + fake_calls.abs_diff(expected_calls)
        + perm_requests.abs_diff(scn.expected_perm_requests);
    let checksum = format!(
        "{:016x}",
        fnv1a(
            FNV_SEED,
            format!("{sink_hash:016x}:{event_hash:016x}:{results_hash:016x}").as_bytes()
        )
    );
    Outcome {
        phase1_ms,
        emit_span_ms,
        total_ms,
        checksum,
        starts,
        progress,
        fake_calls,
        perm_requests,
        perm_bytes,
        sink_bytes,
        results_bytes,
        errors,
    }
}

fn median(mut values: Vec<f64>) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = values.len();
    if n % 2 == 1 {
        values[n / 2]
    } else {
        (values[n / 2 - 1] + values[n / 2]) / 2.0
    }
}

#[tokio::test]
async fn phase1_r7_smoke() {
    let out = run_scenario(&Scenario {
        mode: AcpMode::Ask,
        calls_per_batch: 4,
        batches: 2,
        perm_option: "allow_once",
        expected_perm_requests: 8,
    })
    .await;
    assert_eq!(
        out.errors, 0,
        "starts={} progress={}",
        out.starts, out.progress
    );
    assert_eq!(out.perm_requests, 8);
    assert_eq!(out.phase1_ms.len(), 1);
}

#[tokio::test]
#[ignore = "release benchmark; run scripts/10wh/phase1-r7.py"]
async fn phase1_r7_bench() {
    let Ok(scenario) = std::env::var("MUSED_PHASE1_BENCH_SCENARIO") else {
        return;
    };
    let scn = match scenario.as_str() {
        "fullauto-typical-20" => Scenario {
            mode: AcpMode::FullAuto,
            calls_per_batch: 20,
            batches: 40,
            perm_option: "allow_once",
            expected_perm_requests: 0,
        },
        "fullauto-extreme-100" => Scenario {
            mode: AcpMode::FullAuto,
            calls_per_batch: 100,
            batches: 12,
            perm_option: "allow_once",
            expected_perm_requests: 0,
        },
        "ask-dialog-20" => Scenario {
            mode: AcpMode::Ask,
            calls_per_batch: 20,
            batches: 12,
            perm_option: "allow_once",
            expected_perm_requests: 240,
        },
        "ask-remembered-20" => Scenario {
            mode: AcpMode::Ask,
            calls_per_batch: 20,
            batches: 12,
            perm_option: "allow_always",
            // One dialog per tool scope (update_record, process_item).
            expected_perm_requests: 2,
        },
        other => panic!("unknown bench scenario {other}"),
    };
    let out = run_scenario(&scn).await;
    let phase1_median = median(out.phase1_ms.clone());
    let phase1_mean = out.phase1_ms.iter().sum::<f64>() / out.phase1_ms.len().max(1) as f64;
    println!(
        "PHASE1_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms_per_op": phase1_median,
            "phase1_mean_ms": phase1_mean,
            "emit_span_ms": median(out.emit_span_ms),
            "total_ms": out.total_ms,
            "checksum": out.checksum,
            "iters": out.phase1_ms.len(),
            "counts": {
                "calls_per_batch": scn.calls_per_batch,
                "batches": scn.batches,
                "starts": out.starts,
                "progress": out.progress,
                "fake_calls": out.fake_calls,
                "perm_requests": out.perm_requests,
                "perm_bytes": out.perm_bytes,
                "sink_bytes": out.sink_bytes,
                "results_bytes": out.results_bytes,
            },
            "errors": out.errors,
        })
    );
}
