//! Ignored bench harness for shared external MCP clients, driven by
//! `scripts/10wh/shared-mcp.py`.
//!
//! It uses only the public agent API plus a local fake backend and fake
//! stdio MCP servers (this same test binary re-invoked as the server), so
//! the identical harness compiles and runs before and after the pool
//! change. No live or installed backend, account, network, or real
//! config/data is touched: every run uses a fresh temp tree.
//!
//! Scenarios (env `MUSED_SHARED_MCP_BENCH_SCENARIO`):
//!   typical  8 fake stdio servers, 300ms `tools/list` delay each,
//!            `session_new` repeated (default 10) in one agent.
//!   extreme  1 fake stdio server, 2000ms `tools/list` delay,
//!            `session_new` repeated (default 10) in one agent.
//!
//! The measured interval is the sequential `session_new` loop only.
//! Catalog identity is the FNV-1a hash of the last session's `/tools`
//! status markdown; spawn/initialize/list counts come from per-process
//! fake-server log files.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::PermissionRequester;
use mused_acp::protocol::{SessionNewParams, SessionPromptParams, SessionUpdate};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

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

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    next_session: AtomicUsize,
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
        env.insert("MUSED_MCP_INHERIT_DESKTOP_ENV".into(), "0".into());
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            next_session: AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl MuseBackend for FakeBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        _body: Option<&Value>,
        _query: Option<&[(String, String)]>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        match method {
            "model.get" => Ok(json!({
                "selected_model": "auto/auto",
                "display_name": "Auto",
                "context_window_tokens": 200000,
                "available_models": [
                    { "id": "auto/auto", "display_name": "Auto", "context_window_tokens": 200000 }
                ]
            })),
            "config.get" => Ok(json!({
                "llm": { "reasoning": { "root_agent": { "effort": "medium" } } }
            })),
            "session.start" => {
                let n = self.next_session.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(json!({
                    "session": { "session_id": format!("muse-sess-{n}"), "title": "New Chat" }
                }))
            }
            "chat.history" => Ok(json!({ "chat_events": [] })),
            _ => Ok(json!({ "ok": true })),
        }
    }

    async fn open_stream(
        &self,
        _method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        Ok(())
    }

    async fn open_subscription(
        &self,
        _method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        Err(MusedError::Validation("fake backend has no stream".into()))
    }

    async fn download_raw(
        &self,
        _remote_path: &str,
        _dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        Err(MusedError::Validation(
            "fake backend has no downloads".into(),
        ))
    }

    async fn upload_file(
        &self,
        _local_path: &Path,
        _remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "ok": true }))
    }

    async fn upload_bytes(
        &self,
        _raw: &[u8],
        _filename: &str,
        _remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "ok": true }))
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
        Some("vm-fake".into())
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
        Ok(json!({ "synced": [] }))
    }

    fn paths(&self) -> &MusedPaths {
        &self.paths
    }

    fn env(&self) -> Option<&EnvMap> {
        Some(&self.env)
    }
}

fn fnv1a_hex(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

fn fake_spec(name: &str, log_dir: &Path, delay_ms: u64) -> Value {
    let exe = std::env::current_exe().expect("resolve current test binary");
    json!({
        "name": name,
        "type": "stdio",
        "command": exe.display().to_string(),
        "args": ["--ignored", "--exact", "shared_mcp_fake_server_entry", "--quiet", "--nocapture"],
        "env": {
            "SHARED_MCP_FAKE_ID": name,
            "SHARED_MCP_FAKE_LOG_DIR": log_dir.display().to_string(),
            "SHARED_MCP_FAKE_DELAY_MS": delay_ms.to_string(),
        }
    })
}

fn count_fake_events(log_dir: &Path) -> (usize, usize, usize) {
    let mut spawns = 0usize;
    let mut initializes = 0usize;
    let mut lists = 0usize;
    if let Ok(entries) = fs::read_dir(log_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("log") {
                continue;
            }
            spawns += 1;
            if let Ok(text) = fs::read_to_string(&path) {
                for line in text.lines() {
                    match line {
                        "initialize" => initializes += 1,
                        "tools/list" => lists += 1,
                        _ => {}
                    }
                }
            }
        }
    }
    (spawns, initializes, lists)
}

/// Fake stdio MCP server entry point. Spawned by the bench harness via
/// `current_exe`; never run as part of the normal suite (ignored, and it
/// exits the process directly at stdin EOF so libtest prints no epilogue
/// onto the JSON-RPC stream).
#[test]
#[ignore]
fn shared_mcp_fake_server_entry() {
    let id = std::env::var("SHARED_MCP_FAKE_ID").unwrap_or_else(|_| "fake".into());
    let delay_ms: u64 = std::env::var("SHARED_MCP_FAKE_DELAY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut log: Option<fs::File> = std::env::var("SHARED_MCP_FAKE_LOG_DIR")
        .ok()
        .and_then(|dir| {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let path = PathBuf::from(dir).join(format!("{id}-{}-{nanos}.log", std::process::id()));
            fs::File::create(path).ok()
        });
    if let Some(file) = log.as_mut() {
        let _ = writeln!(file, "spawn");
        let _ = file.flush();
    }
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let Ok(msg) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let method = msg.get("method").and_then(|v| v.as_str()).unwrap_or("");
        if let Some(file) = log.as_mut() {
            let _ = writeln!(file, "{method}");
            let _ = file.flush();
        }
        let Some(req_id) = msg.get("id").cloned() else {
            continue;
        };
        let result = match method {
            "initialize" => json!({
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "instructions": format!("Fake instructions for {id}")
            }),
            "tools/list" => {
                if delay_ms > 0 {
                    std::thread::sleep(Duration::from_millis(delay_ms));
                }
                json!({
                    "tools": [{
                        "name": format!("{id}_tool"),
                        "description": format!("Fake tool from {id}"),
                        "inputSchema": { "type": "object", "properties": {} }
                    }]
                })
            }
            "tools/call" => json!({
                "content": [{ "type": "text", "text": format!("ok from {id}") }],
                "isError": false
            }),
            _ => json!({}),
        };
        let _ = writeln!(
            stdout,
            "{}",
            json!({ "jsonrpc": "2.0", "id": req_id, "result": result })
        );
        let _ = stdout.flush();
    }
    std::process::exit(0);
}

#[tokio::test]
#[ignore]
async fn shared_mcp_bench() {
    let scenario =
        std::env::var("MUSED_SHARED_MCP_BENCH_SCENARIO").unwrap_or_else(|_| "typical".into());
    let sessions: usize = std::env::var("MUSED_SHARED_MCP_BENCH_SESSIONS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    let (server_count, delay_ms) = match scenario.as_str() {
        "typical" => (8usize, 300u64),
        "extreme" => (1usize, 2000u64),
        other => panic!("unknown MUSED_SHARED_MCP_BENCH_SCENARIO {other:?}"),
    };

    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let log_dir = tmp.path().join("fake-logs");
    fs::create_dir_all(&log_dir).unwrap();
    let backend = FakeBackend::new(&tmp);
    let sink = Arc::new(FakeSink {
        updates: Mutex::new(Vec::new()),
    });
    let agent = Arc::new(MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::clone(&sink) as Arc<dyn AcpClientSink>,
        Some(AcpMode::Ask),
    ));
    let specs: Vec<Value> = (0..server_count)
        .map(|i| fake_spec(&format!("fake{i}"), &log_dir, delay_ms))
        .collect();
    let cwd = ws.display().to_string();

    let mut errors = 0usize;
    let mut session_ids = Vec::new();
    let started = Instant::now();
    for _ in 0..sessions {
        match agent
            .session_new(SessionNewParams {
                cwd: cwd.clone(),
                mcp_servers: Some(specs.clone()),
                ..Default::default()
            })
            .await
        {
            Ok(result) => session_ids.push(result.session_id),
            Err(_) => errors += 1,
        }
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;

    // Catalog identity from the last session's /tools status markdown.
    let mut catalog_text = String::new();
    if let Some(last) = session_ids.last() {
        let before = sink.updates.lock().await.len();
        if agent
            .session_prompt(SessionPromptParams {
                session_id: last.clone(),
                prompt: vec![json!({ "type": "text", "text": "/tools" })],
            })
            .await
            .is_err()
        {
            errors += 1;
        }
        let updates = sink.updates.lock().await;
        for (sid, update) in updates.iter().skip(before) {
            if sid == last {
                if let SessionUpdate::AgentMessageChunk { content } = update {
                    catalog_text.push_str(&content.text);
                }
            }
        }
    } else {
        errors += 1;
    }
    if catalog_text.is_empty() {
        errors += 1;
    }
    let (spawns, initializes, lists) = count_fake_events(&log_dir);

    for session_id in &session_ids {
        let _ = agent.session_close(session_id).await;
    }
    agent.shutdown().await;

    println!(
        "SHARED_MCP_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "sessions": sessions,
            "servers": server_count,
            "delay_ms": delay_ms,
            "elapsed_ms": elapsed_ms,
            "spawns": spawns,
            "initializes": initializes,
            "lists": lists,
            "catalog_hash": fnv1a_hex(&catalog_text),
            "catalog_len": catalog_text.len(),
            "errors": errors,
        })
    );
    assert_eq!(errors, 0);
}
