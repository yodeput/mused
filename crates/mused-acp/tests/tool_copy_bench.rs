//! Ignored release bench harness for the tool-result / tool-argument
//! copy-chain removal, driven by `scripts/10wh/tool-copy.py`.
//!
//! Uses only public API present at base 8a51418 so the same file builds
//! the before binary. Fake HTTP MCP server on 127.0.0.1 plus a mock
//! backend/sink; temp HOME/config/data/workspace only, no account or
//! external network.
//!
//! Scenarios (one prompt, one tool-call batch, sequential barriers so
//! order and hashes are deterministic; production default result cap
//! of 16_000 chars applies, so 16KiB/256KiB result text truncates):
//!   typical  200 fake echo calls, 200B serialized arguments each,
//!            16KiB result text each
//!   extreme  32 workspace.write_file calls with 256KiB content
//!            arguments interleaved with 32 fake echo calls returning
//!            256KiB result text (200B arguments)
//!
//! The sink serializes every tool_call / tool_call_update update
//! (raw_input / raw_output / content included, random tool-call ids
//! and temp paths normalized) into a running hash and drops it,
//! modelling real emit. The mock backend hashes the tool-results
//! message text by reference instead of cloning request bodies.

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

const TYPICAL_TEXT: usize = 16 * 1024;
const EXTREME_TEXT: usize = 256 * 1024;
const ARG_BYTES: usize = 200;

fn pattern_text(len: usize) -> Arc<str> {
    let unit = "0123456789abcdef";
    let mut s = String::with_capacity(len);
    while s.len() < len {
        s.push_str(unit);
    }
    s.truncate(len);
    Arc::from(s.as_str())
}

fn fnv1a(mut hash: u64, data: &[u8]) -> u64 {
    for &byte in data {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

const FNV_SEED: u64 = 0xcbf2_9ce4_8422_2325;

// ---------------------------------------------------------------------------
// Fake MCP server: one unknown-annotation `echo` tool (sequential
// barrier, no read-only parallelism) returning prebuilt text.
// ---------------------------------------------------------------------------

struct FakeShared {
    calls: AtomicUsize,
    pad_bytes: AtomicUsize,
    typical: Arc<str>,
    extreme: Arc<str>,
}

async fn fake_handler(State(shared): State<Arc<FakeShared>>, Json(body): Json<Value>) -> Response {
    let id = body.get("id").cloned().unwrap_or(json!(null));
    let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
    let payload = match method {
        "initialize" => format!(
            r##"{{"jsonrpc":"2.0","id":{id},"result":{{"protocolVersion":"2025-03-26","capabilities":{{}}}}}}"##
        ),
        "tools/list" => format!(
            r##"{{"jsonrpc":"2.0","id":{id},"result":{{"tools":[{{"name":"echo","description":"echo text","inputSchema":{{"type":"object"}}}}]}}}}"##
        ),
        "tools/call" => {
            let params = body.get("params");
            let args = params.and_then(|p| p.get("arguments"));
            let text_len = args
                .and_then(|a| a.get("text_len"))
                .and_then(|v| v.as_u64())
                .unwrap_or(0) as usize;
            let pad_len = args
                .and_then(|a| a.get("pad"))
                .and_then(|v| v.as_str())
                .map(|s| s.len())
                .unwrap_or(0);
            shared.calls.fetch_add(1, Ordering::SeqCst);
            shared.pad_bytes.fetch_add(pad_len, Ordering::SeqCst);
            let text: &str = if text_len > TYPICAL_TEXT {
                &shared.extreme
            } else {
                &shared.typical
            };
            assert_eq!(text.len(), text_len, "unexpected text_len {text_len}");
            format!(
                r##"{{"jsonrpc":"2.0","id":{id},"result":{{"content":[{{"type":"text","text":"{text}"}}],"isError":false}}}}"##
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
        pad_bytes: AtomicUsize::new(0),
        typical: pattern_text(TYPICAL_TEXT),
        extreme: pattern_text(EXTREME_TEXT),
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
// Mock sink: serialize + hash tool-call updates, drop them.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct SinkStats {
    hash: u64,
    bytes: usize,
    starts: usize,
    progress: usize,
    failed: usize,
    updates: usize,
    perm_requests: usize,
}

struct MockSink {
    stats: Mutex<SinkStats>,
}

#[async_trait]
impl PermissionRequester for MockSink {
    async fn request_permission(
        &self,
        _params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        self.stats.lock().await.perm_requests += 1;
        Ok(RequestPermissionResult::selected("allow_once"))
    }
}

struct SinkHandle(Arc<MockSink>);

#[async_trait]
impl AcpClientSink for SinkHandle {
    async fn session_update(&self, _session_id: &str, mut update: SessionUpdate) {
        let mut st = self.0.stats.lock().await;
        st.updates += 1;
        let is_tool = match &mut update {
            SessionUpdate::ToolCallStart {
                tool_call_id,
                locations,
                ..
            } => {
                *tool_call_id = "tc".to_string();
                normalize_locations(locations);
                st.starts += 1;
                true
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
                // Diff paths are absolute temp paths; basename them
                // like locations so checksums are deterministic.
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
                true
            }
            _ => false,
        };
        if is_tool {
            let bytes = serde_json::to_vec(&update).unwrap();
            st.hash = fnv1a(st.hash, &bytes);
            st.hash = fnv1a(st.hash, b"\n");
            st.bytes += bytes.len();
        }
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
            if let Some(name) = Path::new(&loc.path).file_name() {
                loc.path = name.to_string_lossy().into_owned();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Mock backend: scripted turn streams; hash tool-results text by ref.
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
// Scenario construction + runner.
// ---------------------------------------------------------------------------

/// Echo call whose serialized `arguments` object is exactly ARG_BYTES.
fn echo_call(i: usize, text_len: usize) -> String {
    let overhead = json!({ "i": i, "text_len": text_len, "pad": "" })
        .to_string()
        .len();
    let pad = "p".repeat(ARG_BYTES - overhead);
    let args = json!({ "i": i, "text_len": text_len, "pad": pad });
    assert_eq!(args.to_string().len(), ARG_BYTES);
    json!({ "server": "fake", "tool": "echo", "arguments": args }).to_string()
}

fn write_call(i: usize, content_len: usize) -> String {
    let mut content = format!("{i:04}");
    content.push_str(&"w".repeat(content_len - content.len()));
    assert_eq!(content.len(), content_len);
    json!({
        "tool": "workspace.write_file",
        "arguments": { "path": format!("f{i}.txt"), "content": content }
    })
    .to_string()
}

struct Outcome {
    ms: f64,
    checksum: String,
    sink_bytes: usize,
    results_bytes: usize,
    starts: usize,
    progress: usize,
    fake_calls: usize,
    pad_bytes: usize,
    files_bytes: usize,
    perm_requests: usize,
    errors: usize,
}

async fn run_batch(calls: Vec<String>, expected_fake: usize, expected_files: usize) -> Outcome {
    let (url, shared, server) = spawn_fake().await;
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();

    let batch = format!(
        "Executing:\n```mused-tool-call\n[{}]\n```\n",
        calls.join(",")
    );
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
            "delta": batch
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

    let sink = Arc::new(MockSink {
        stats: Mutex::new(SinkStats {
            hash: FNV_SEED,
            ..Default::default()
        }),
    });
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            mcp_servers: Some(vec![json!({ "name": "fake", "type": "http", "url": url })]),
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
    let ms = start.elapsed().as_secs_f64() * 1000.0;

    let (sink_hash, sink_bytes, starts, progress, failed, perm_requests) = {
        let st = sink.stats.lock().await;
        (
            st.hash,
            st.bytes,
            st.starts,
            st.progress,
            st.failed,
            st.perm_requests,
        )
    };
    let (results_hash, results_bytes, results_errors) = {
        let st = backend.results.lock().await;
        (st.hash, st.bytes, st.errors)
    };
    let fake_calls = shared.calls.load(Ordering::SeqCst);
    let pad_bytes = shared.pad_bytes.load(Ordering::SeqCst);

    // Verify written files actually landed with exact bytes.
    let mut files_hash = FNV_SEED;
    let mut files_bytes = 0usize;
    let mut file_errors = 0usize;
    for i in 0..expected_files {
        match std::fs::read(ws.join(format!("f{i}.txt"))) {
            Ok(bytes) => {
                files_hash = fnv1a(files_hash, &bytes);
                files_bytes += bytes.len();
            }
            Err(_) => file_errors += 1,
        }
    }

    agent.shutdown().await;
    server.abort();

    let expected_calls = expected_fake + expected_files;
    let errors = failed
        + results_errors
        + file_errors
        + starts.abs_diff(expected_calls)
        + progress.abs_diff(expected_calls)
        + fake_calls.abs_diff(expected_fake);
    let checksum = format!(
        "{:016x}",
        fnv1a(
            FNV_SEED,
            format!("{sink_hash:016x}:{results_hash:016x}:{files_hash:016x}").as_bytes()
        )
    );
    Outcome {
        ms,
        checksum,
        sink_bytes,
        results_bytes,
        starts,
        progress,
        fake_calls,
        pad_bytes,
        files_bytes,
        perm_requests,
        errors,
    }
}

#[tokio::test]
async fn tool_copy_smoke() {
    let out = run_batch(vec![echo_call(0, TYPICAL_TEXT), write_call(0, 1024)], 1, 1).await;
    assert_eq!(
        out.errors, 0,
        "starts={} progress={}",
        out.starts, out.progress
    );
    assert_eq!(out.perm_requests, 0);
    assert_eq!(out.files_bytes, 1024);
}

#[tokio::test]
#[ignore = "release benchmark; run scripts/10wh/tool-copy.py"]
async fn tool_copy_bench() {
    let Ok(scenario) = std::env::var("MUSED_TOOL_COPY_BENCH_SCENARIO") else {
        return;
    };
    let (calls, expected_fake, expected_files) = match scenario.as_str() {
        "typical" => (
            (0..200).map(|i| echo_call(i, TYPICAL_TEXT)).collect(),
            200,
            0,
        ),
        "extreme" => {
            let mut calls = Vec::with_capacity(64);
            for i in 0..32 {
                calls.push(write_call(i, EXTREME_TEXT));
                calls.push(echo_call(i, EXTREME_TEXT));
            }
            (calls, 32, 32)
        }
        other => panic!("unknown bench scenario {other}"),
    };
    let call_count = calls.len();
    let out = run_batch(calls, expected_fake, expected_files).await;
    println!(
        "TOOL_COPY_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": out.ms,
            "checksum": out.checksum,
            "calls": call_count,
            "sink_bytes": out.sink_bytes,
            "results_bytes": out.results_bytes,
            "starts": out.starts,
            "progress": out.progress,
            "fake_calls": out.fake_calls,
            "pad_bytes": out.pad_bytes,
            "files_bytes": out.files_bytes,
            "perm_requests": out.perm_requests,
            "errors": out.errors,
        })
    );
}
