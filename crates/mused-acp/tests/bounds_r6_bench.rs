//! Ignored release bench harness for the R6 concurrency-bound changes.
//!
//! Driven by `scripts/10wh/bounds-r6.py`, which builds this test binary
//! before and after the change and interleaves runs of both. Only public
//! API present at base 8a51418 is used, so the same file builds the
//! before binary (inline downloads 8, ACP media uploads 4, read-only
//! lanes 8 for every server) and the after binary (inline 32, uploads
//! 8, workspace read-only lane 16, external MCP lane still 8).
//!
//! Fake backends only (no account, external network, or real config):
//! - `inline-*`: VM image links in one streamed chunk through
//!   `VmImageStreamFilter::feed`; each fake download sleeps 100 ms.
//! - `acp-upload-*`: prompt resource attachments through a full
//!   `session_prompt`; each fake distinct-file upload sleeps 100 ms
//!   (per-file latency model; the 48 KiB chunking inside one file is
//!   untouched by this change and not modelled here).
//! - `workspace-lane-*`: `workspace.read_file` calls dispatched by the
//!   agent, served by a delaying ACP client-FS requester (50 ms/read),
//!   the production path when the client advertises `fs.readTextFile`.
//! - `external-lane-*`: readOnlyHint=true calls to a fake HTTP MCP
//!   server on 127.0.0.1, 50 ms/call (control: bound stays 8).
//!
//! Typical counts are at or below the old bound (expect ~1.0x);
//! extreme counts are 32. Each run prints one `BENCH_JSON {...}` line
//! with wall ms, max in-flight, error count, and a checksum over the
//! normalized observable output, which must match before/after.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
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
use mused_acp::local_fs::{ClientFsError, ClientFsRequester};
use mused_acp::permissions::{PermissionRequestError, PermissionRequester};
use mused_acp::protocol::{
    ClientCapabilities, ClientFsCapabilities, FsReadTextFileParams, FsWriteTextFileParams,
    InitializeParams, RequestPermissionParams, RequestPermissionResult, SessionNewParams,
    SessionPromptParams, SessionUpdate,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream, VmImageStreamFilter};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

#[derive(Default)]
struct Counters {
    current: AtomicUsize,
    max: AtomicUsize,
}

impl Counters {
    fn enter(&self) {
        let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.max.fetch_max(now, Ordering::SeqCst);
    }
    fn exit(&self) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
    fn max(&self) -> usize {
        self.max.load(Ordering::SeqCst)
    }
}

fn checksum(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

struct BenchEventStream {
    events: VecDeque<Value>,
}

#[async_trait]
impl MuseEventStream for BenchEventStream {
    async fn next_event(
        &mut self,
        _timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        Ok(match self.events.pop_front() {
            Some(ev) => SubscriptionNext::Item(ev),
            None => SubscriptionNext::Eof,
        })
    }
    async fn close(&mut self) {}
}

/// Delaying client-FS requester: models an ACP client whose
/// `fs/read_text_file` round trip costs a fixed 50 ms.
struct DelayFs {
    reads: Counters,
}

#[async_trait]
impl ClientFsRequester for DelayFs {
    async fn read_text_file(&self, params: FsReadTextFileParams) -> Result<String, ClientFsError> {
        self.reads.enter();
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.reads.exit();
        let leaf = Path::new(&params.path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("file")
            .to_string();
        Ok(format!("content:{leaf}\n"))
    }
    async fn write_text_file(&self, _params: FsWriteTextFileParams) -> Result<(), ClientFsError> {
        Ok(())
    }
}

struct BenchSink {
    fs: Arc<DelayFs>,
}

#[async_trait]
impl PermissionRequester for BenchSink {
    async fn request_permission(
        &self,
        _params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        Ok(RequestPermissionResult::selected("allow_once"))
    }
}

#[async_trait]
impl AcpClientSink for BenchSink {
    async fn session_update(&self, _session_id: &str, _update: SessionUpdate) {}
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        Some(Arc::clone(&self.fs) as Arc<dyn ClientFsRequester>)
    }
}

struct BenchBackend {
    paths: MusedPaths,
    env: EnvMap,
    downloads: Counters,
    uploads: Counters,
    stream_events: Mutex<VecDeque<VecDeque<Value>>>,
    stream_bodies: Mutex<Vec<Value>>,
}

impl BenchBackend {
    fn new(tmp: &TempDir) -> Arc<Self> {
        let mut env = EnvMap::new();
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
            downloads: Counters::default(),
            uploads: Counters::default(),
            stream_events: Mutex::new(VecDeque::new()),
            stream_bodies: Mutex::new(Vec::new()),
        })
    }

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
        for body in self.stream_bodies.lock().await.iter() {
            find_text(body, &mut found);
        }
        found.into_iter().next().unwrap_or_default()
    }
}

#[async_trait]
impl MuseBackend for BenchBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        _body: Option<&Value>,
        _query: Option<&[(String, String)]>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        Ok(match method {
            "session.start" => json!({
                "session": { "session_id": "muse-sess-1", "title": "Bench" }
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
            .stream_events
            .lock()
            .await
            .pop_front()
            .unwrap_or_default();
        Ok(Box::new(BenchEventStream { events }))
    }

    async fn download_raw(
        &self,
        remote_path: &str,
        dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        self.downloads.enter();
        tokio::time::sleep(Duration::from_millis(100)).await;
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(dest, remote_path)?;
        self.downloads.exit();
        Ok(remote_path.len() as u64)
    }

    async fn upload_file(
        &self,
        _local_path: &Path,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "remote_path": remote_path.unwrap_or("workspace/uploads/file") }))
    }

    async fn upload_bytes(
        &self,
        raw: &[u8],
        filename: &str,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        self.uploads.enter();
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.uploads.exit();
        Ok(json!({
            "remote_path": remote_path.unwrap_or(filename),
            "size_bytes": raw.len(),
        }))
    }

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError> {
        Ok(UsageInfo {
            plan_name: Some("Bench".into()),
            subscription_type: None,
            tier: json!("bench"),
            usage: UsageMetrics {
                state: Some(json!("ok")),
                percent_used: Some(json!(1)),
                resets_at: None,
                resets_in: None,
                quota_status: None,
            },
            status_subtitle: None,
            usage_row_label: None,
            usage_row_value_label: None,
            topup: TopupInfo {
                label: None,
                value_label: None,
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
        Some("vm-bench".into())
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

// Fake external MCP server: one readOnlyHint=true tool, 50 ms/call.
#[derive(Default)]
struct FakeMcpState {
    active: usize,
    max_active: usize,
}

async fn fake_mcp_handler(
    State(state): State<Arc<Mutex<FakeMcpState>>>,
    Json(body): Json<Value>,
) -> Json<Value> {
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
                  "annotations": { "readOnlyHint": true } }
            ] }
        })),
        "tools/call" => {
            let args = body
                .get("params")
                .and_then(|p| p.get("arguments"))
                .cloned()
                .unwrap_or(json!({}));
            let i = args.get("i").and_then(|v| v.as_i64()).unwrap_or(-1);
            {
                let mut st = state.lock().await;
                st.active += 1;
                st.max_active = st.max_active.max(st.active);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            {
                let mut st = state.lock().await;
                st.active -= 1;
            }
            Json(json!({
                "jsonrpc": "2.0", "id": id,
                "result": {
                    "content": [{ "type": "text", "text": format!("ok:ro:{i}") }],
                    "isError": false
                }
            }))
        }
        _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
    }
}

async fn spawn_fake_mcp() -> (
    String,
    Arc<Mutex<FakeMcpState>>,
    tokio::task::JoinHandle<()>,
) {
    let state = Arc::new(Mutex::new(FakeMcpState::default()));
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

fn turn_events(delta: &str) -> VecDeque<Value> {
    let mut q = VecDeque::new();
    q.push_back(json!({
        "seq": 1, "event_name": "delta.message_start",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
    }));
    q.push_back(json!({
        "seq": 2, "event_name": "delta.text_append",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1, "delta": delta }
    }));
    q.push_back(json!({
        "seq": 3, "event_name": "delta.turn_done",
        "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
    }));
    q
}

async fn make_agent(
    tmp: &TempDir,
    backend: &Arc<BenchBackend>,
    fs: &Arc<DelayFs>,
    mcp_url: Option<&str>,
) -> (MuseACPAgent, String) {
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();
    let agent = MuseACPAgent::new(
        Arc::clone(backend) as Arc<dyn MuseBackend>,
        Arc::new(BenchSink { fs: Arc::clone(fs) }),
        Some(AcpMode::FullAuto),
    );
    agent
        .initialize(InitializeParams {
            protocol_version: Some(1),
            client_capabilities: Some(ClientCapabilities {
                fs: Some(ClientFsCapabilities {
                    read_text_file: true,
                    write_text_file: true,
                }),
                ..Default::default()
            }),
            client_info: None,
        })
        .await
        .unwrap();
    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            mcp_servers: mcp_url
                .map(|url| vec![json!({ "name": "fake", "type": "http", "url": url })]),
            ..Default::default()
        })
        .await
        .unwrap();
    (agent, sess.session_id)
}

async fn scenario_inline(tmp: &TempDir, count: usize, name: &str) -> Value {
    let backend = BenchBackend::new(tmp);
    let dl_dir: PathBuf = tmp.path().join("inline-dl");
    let mut filter = VmImageStreamFilter::new(dl_dir.clone());
    let mut chunk = String::from("start\n");
    for i in 0..count {
        chunk.push_str(&format!(
            "![img{i}](sandbox://workspace/shots/img{i}.png)\n"
        ));
        chunk.push_str(&format!("text{i}\n"));
    }
    chunk.push_str("end\n");
    let started = Instant::now();
    let out = filter
        .feed(&chunk, &(Arc::clone(&backend) as Arc<dyn MuseBackend>))
        .await;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let normalized = out.replace(&dl_dir.display().to_string(), "<DL>");
    let mut contents = String::new();
    let mut errors = 0usize;
    for i in 0..count {
        match std::fs::read_to_string(dl_dir.join(format!("img{i}.png"))) {
            Ok(c) => contents.push_str(&c),
            Err(_) => errors += 1,
        }
        contents.push('\n');
    }
    json!({
        "scenario": name, "ms": ms,
        "max_in_flight": backend.downloads.max(),
        "errors": errors,
        "checksum": checksum(&format!("{normalized}|{contents}")),
    })
}

fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        out.push(TABLE[(b[0] >> 2) as usize] as char);
        out.push(TABLE[(((b[0] & 3) << 4) | (b[1] >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(((b[1] & 15) << 2) | (b[2] >> 6)) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(b[2] & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

async fn scenario_acp_upload(tmp: &TempDir, count: usize, name: &str) -> Value {
    let backend = BenchBackend::new(tmp);
    backend
        .stream_events
        .lock()
        .await
        .push_back(turn_events("done"));
    let fs = Arc::new(DelayFs {
        reads: Counters::default(),
    });
    let (agent, session_id) = make_agent(tmp, &backend, &fs, None).await;
    let blob = base64_encode(&vec![0x5au8; 1024]);
    let mut prompt = vec![json!({ "type": "text", "text": "see attached" })];
    for i in 0..count {
        prompt.push(json!({
            "type": "resource",
            "resource": { "uri": format!("file:///bench/attach{i}.bin"), "blob": blob }
        }));
    }
    let started = Instant::now();
    let res = agent
        .session_prompt(SessionPromptParams { session_id, prompt })
        .await
        .unwrap();
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(res.stop_reason, "end_turn");
    let bodies = backend.stream_bodies.lock().await;
    let body_text = bodies
        .iter()
        .map(|b| b.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    let mut order: Vec<(usize, String)> = (0..count)
        .map(|i| {
            let needle = format!("attach{i}.bin");
            (body_text.find(&needle).unwrap_or(usize::MAX), needle)
        })
        .collect();
    let errors = order.iter().filter(|(pos, _)| *pos == usize::MAX).count();
    order.sort();
    let order: Vec<String> = order.into_iter().map(|(_, n)| n).collect();
    agent.shutdown().await;
    json!({
        "scenario": name, "ms": ms,
        "max_in_flight": backend.uploads.max(),
        "errors": errors,
        "checksum": checksum(&order.join(",")),
    })
}

async fn scenario_lane(tmp: &TempDir, count: usize, name: &str, workspace: bool) -> Value {
    let backend = BenchBackend::new(tmp);
    let calls: Vec<Value> = (0..count)
        .map(|i| {
            if workspace {
                json!({ "tool": "workspace.read_file",
                        "arguments": { "path": format!("f{i}.txt") } })
            } else {
                json!({ "server": "fake", "tool": "ro",
                        "arguments": { "i": i } })
            }
        })
        .collect();
    if workspace {
        let ws = tmp.path().join("project");
        std::fs::create_dir_all(&ws).unwrap();
        for i in 0..count {
            std::fs::write(ws.join(format!("f{i}.txt")), format!("content:f{i}.txt\n")).unwrap();
        }
    }
    let batch = format!(
        "Executing:\n```mused-tool-call\n{}\n```\n",
        Value::Array(calls).to_string()
    );
    {
        let mut ts = backend.stream_events.lock().await;
        ts.push_back(turn_events(&batch));
        let mut turn2 = VecDeque::new();
        turn2.push_back(json!({
            "seq": 4, "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1" }
        }));
        ts.push_back(turn2);
    }
    let fs = Arc::new(DelayFs {
        reads: Counters::default(),
    });
    let (url, mcp_state, server) = if workspace {
        (None, None, None)
    } else {
        let (url, state, handle) = spawn_fake_mcp().await;
        (Some(url), Some(state), Some(handle))
    };
    let (agent, session_id) = make_agent(tmp, &backend, &fs, url.as_deref()).await;
    let started = Instant::now();
    agent
        .session_prompt(SessionPromptParams {
            session_id,
            prompt: vec![json!({ "type": "text", "text": "run tools" })],
        })
        .await
        .unwrap();
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let results = backend.tool_results_text().await;
    let errors = results.matches("(ERROR)").count();
    let max_in_flight = if workspace {
        fs.reads.max()
    } else {
        mcp_state.unwrap().lock().await.max_active
    };
    agent.shutdown().await;
    if let Some(handle) = server {
        handle.abort();
    }
    json!({
        "scenario": name, "ms": ms,
        "max_in_flight": max_in_flight,
        "errors": errors,
        "checksum": checksum(&results),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark; run scripts/10wh/bounds-r6.py"]
async fn bounds_r6_bench() {
    let scenario =
        std::env::var("MUSED_BOUNDS_R6_SCENARIO").unwrap_or_else(|_| "inline-typical".to_string());
    let tmp = TempDir::new().unwrap();
    let result = match scenario.as_str() {
        "inline-typical" => scenario_inline(&tmp, 4, &scenario).await,
        "inline-extreme" => scenario_inline(&tmp, 32, &scenario).await,
        "acp-upload-typical" => scenario_acp_upload(&tmp, 4, &scenario).await,
        "acp-upload-extreme" => scenario_acp_upload(&tmp, 32, &scenario).await,
        "workspace-lane-typical" => scenario_lane(&tmp, 4, &scenario, true).await,
        "workspace-lane-extreme" => scenario_lane(&tmp, 32, &scenario, true).await,
        "external-lane-typical" => scenario_lane(&tmp, 4, &scenario, false).await,
        "external-lane-extreme" => scenario_lane(&tmp, 32, &scenario, false).await,
        other => panic!("unknown scenario {other}"),
    };
    println!("BENCH_JSON {}", serde_json::to_string(&result).unwrap());
}
