//! Shared external MCP client pool tests.
//!
//! Fake servers only: stdio fakes are this same test binary re-invoked
//! as the server (cross-platform, no `python3`/`sh`), HTTP fakes are a
//! local axum server, and agent tests use a fake backend. No live or
//! installed backend, account, network beyond loopback, or real
//! config/data is touched.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use mused_acp::agent::MuseACPAgent;
use mused_acp::desktop::BuiltInDesktop;
use mused_acp::local_fs::{ClientFsCaps, ClientFsRequester, ConfinedWorkspaceFS};
use mused_acp::mcp_bridge::{McpClientPool, McpPoolConfig, SessionMcpBridge};
use mused_acp::permissions::{PermissionGate, PermissionRequester};
use mused_acp::protocol::{
    SessionListParams, SessionLoadParams, SessionNewParams, SessionPromptParams, SessionUpdate,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

// ---------------------------------------------------------------------------
// Fake stdio MCP server (self-exe entry) and helpers
// ---------------------------------------------------------------------------

/// Fake stdio MCP server entry point. Spawned via `current_exe`; ignored
/// in the normal suite and exits directly at stdin EOF so libtest prints
/// no epilogue onto the JSON-RPC stream.
///
/// Env: `SHARED_MCP_POOL_FAKE_ID`, `SHARED_MCP_POOL_FAKE_LOG_DIR`,
/// `SHARED_MCP_POOL_FAKE_DELAY_MS`, `SHARED_MCP_POOL_FAKE_GENERATION_FILE`,
/// `SHARED_MCP_POOL_FAKE_DIE_AFTER_LIST`, `SHARED_MCP_POOL_FAKE_FAIL_INIT`.
#[test]
#[ignore]
fn shared_mcp_pool_fake_server_entry() {
    let id = std::env::var("SHARED_MCP_POOL_FAKE_ID").unwrap_or_else(|_| "fake".into());
    let delay_ms: u64 = std::env::var("SHARED_MCP_POOL_FAKE_DELAY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let generation_file = std::env::var("SHARED_MCP_POOL_FAKE_GENERATION_FILE").ok();
    let die_after_list = std::env::var("SHARED_MCP_POOL_FAKE_DIE_AFTER_LIST")
        .map(|v| v == "1")
        .unwrap_or(false);
    let fail_init = std::env::var("SHARED_MCP_POOL_FAKE_FAIL_INIT")
        .map(|v| v == "1")
        .unwrap_or(false);
    let generation = |file: &Option<String>| -> String {
        file.as_ref()
            .and_then(|path| fs::read_to_string(path).ok())
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty())
            .unwrap_or_else(|| "v1".to_string())
    };
    let mut log: Option<fs::File> =
        std::env::var("SHARED_MCP_POOL_FAKE_LOG_DIR")
            .ok()
            .and_then(|dir| {
                let nanos = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                let path =
                    PathBuf::from(dir).join(format!("{id}-{}-{nanos}.log", std::process::id()));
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
        if method == "initialize" && fail_init {
            let _ = writeln!(
                stdout,
                "{}",
                json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": { "code": -32000, "message": "fake initialize failure" }
                })
            );
            let _ = stdout.flush();
            continue;
        }
        let gen = generation(&generation_file);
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
                        "name": format!("{id}_tool_{gen}"),
                        "description": format!("Fake tool from {id} {gen}"),
                        "inputSchema": { "type": "object", "properties": {} }
                    }]
                })
            }
            "tools/call" => {
                let cwd = std::env::current_dir()
                    .map(|p| p.display().to_string())
                    .unwrap_or_default();
                json!({
                    "content": [{
                        "type": "text",
                        "text": format!("ok from {id} {gen} cwd={cwd}")
                    }],
                    "isError": false
                })
            }
            _ => json!({}),
        };
        let _ = writeln!(
            stdout,
            "{}",
            json!({ "jsonrpc": "2.0", "id": req_id, "result": result })
        );
        let _ = stdout.flush();
        if method == "tools/list" && die_after_list {
            std::process::exit(0);
        }
    }
    std::process::exit(0);
}

fn fake_spec(name: &str, id: &str, log_dir: &Path, extra_env: &[(&str, String)]) -> Value {
    let exe = std::env::current_exe().expect("resolve current test binary");
    let mut env = BTreeMap::new();
    env.insert("SHARED_MCP_POOL_FAKE_ID".to_string(), id.to_string());
    env.insert(
        "SHARED_MCP_POOL_FAKE_LOG_DIR".to_string(),
        log_dir.display().to_string(),
    );
    for (key, value) in extra_env {
        env.insert(key.to_string(), value.clone());
    }
    json!({
        "name": name,
        "type": "stdio",
        "command": exe.display().to_string(),
        "args": ["--ignored", "--exact", "shared_mcp_pool_fake_server_entry", "--quiet", "--nocapture"],
        "env": env,
    })
}

fn log_files(log_dir: &Path, id: &str) -> Vec<PathBuf> {
    let mut files = Vec::new();
    if let Ok(entries) = fs::read_dir(log_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if file_name.starts_with(&format!("{id}-")) && file_name.ends_with(".log") {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn spawn_count(log_dir: &Path, id: &str) -> usize {
    log_files(log_dir, id).len()
}

fn total_spawns(log_dir: &Path) -> usize {
    fs::read_dir(log_dir)
        .map(|entries| {
            entries
                .flatten()
                .filter(|entry| entry.path().extension().and_then(|e| e.to_str()) == Some("log"))
                .count()
        })
        .unwrap_or(0)
}

fn event_count(log_dir: &Path, id: &str, method: &str) -> usize {
    log_files(log_dir, id)
        .iter()
        .filter_map(|path| fs::read_to_string(path).ok())
        .map(|text| text.lines().filter(|line| *line == method).count())
        .sum()
}

fn bridge_env(tmp: &TempDir) -> EnvMap {
    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
    env.insert("MUSED_MCP_INHERIT_DESKTOP_ENV".into(), "0".into());
    env
}

fn make_pool(idle_ttl: Duration, max_entries: usize, failure_ttl: Duration) -> Arc<McpClientPool> {
    Arc::new(McpClientPool::new(McpPoolConfig {
        idle_ttl,
        max_entries,
        failure_ttl,
    }))
}

fn default_pool() -> Arc<McpClientPool> {
    make_pool(Duration::from_secs(300), 64, Duration::from_secs(5))
}

fn local_fs(tmp: &TempDir, sub: &str, env: &EnvMap) -> Arc<ConfinedWorkspaceFS> {
    let ws = tmp.path().join(sub);
    fs::create_dir_all(&ws).unwrap();
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(env)));
    Arc::new(
        ConfinedWorkspaceFS::new(
            format!("session-{sub}"),
            ws,
            Some(env),
            ClientFsCaps::default(),
            None,
            None,
            gate,
            None,
        )
        .unwrap(),
    )
}

async fn call(bridge: &SessionMcpBridge, dotted_tool: &str) -> (String, bool) {
    let result = bridge
        .call_tool("", dotted_tool, &json!({}), None, CancellationToken::new())
        .await;
    (result.text, result.is_error)
}

struct Fixture {
    tmp: TempDir,
    log_dir: PathBuf,
    env: EnvMap,
}

impl Fixture {
    fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let log_dir = tmp.path().join("fake-logs");
        fs::create_dir_all(&log_dir).unwrap();
        let env = bridge_env(&tmp);
        Self { tmp, log_dir, env }
    }

    fn bridge(&self, specs: &[Value], pool: &Arc<McpClientPool>) -> SessionMcpBridge {
        SessionMcpBridge::new_pooled(specs, None, Some(&self.env), Arc::clone(pool))
    }
}

// ---------------------------------------------------------------------------
// Bridge-level pool behavior
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pooled_bridges_share_one_spawn_catalog_and_lease_close() {
    let fx = Fixture::new();
    let pool = default_pool();
    let specs = vec![fake_spec("fake", "fake", &fx.log_dir, &[])];

    let first = fx.bridge(&specs, &pool);
    let first_tools = first.discover().await;
    assert_eq!(first_tools["fake"].len(), 1);
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 1);
    assert_eq!(event_count(&fx.log_dir, "fake", "tools/list"), 1);

    let second = fx.bridge(&specs, &pool);
    let second_tools = second.discover().await;
    assert_eq!(second_tools, first_tools);
    assert_eq!(
        spawn_count(&fx.log_dir, "fake"),
        1,
        "second session must reuse"
    );
    assert_eq!(event_count(&fx.log_dir, "fake", "tools/list"), 1);
    assert_eq!(
        second.build_tools_catalog_only().await,
        first.build_tools_catalog_only().await
    );
    assert_eq!(
        second.format_status_markdown().await,
        first.format_status_markdown().await
    );
    assert_eq!(second.diagnostics(), first.diagnostics());

    // Closing one lease must not kill the client the other still holds.
    first.close().await;
    let (text, is_error) = call(&second, "fake.fake_tool_v1").await;
    assert!(!is_error, "call after peer close failed: {text}");
    assert!(text.contains("ok from fake"), "{text}");
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 1);

    // Last lease released: warm idle entry serves the next session.
    second.close().await;
    assert_eq!(pool.idle_entry_count(), 1);
    let third = fx.bridge(&specs, &pool);
    third.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 1, "idle warm reuse");
    third.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn concurrent_discovery_is_singleflight() {
    let fx = Fixture::new();
    let pool = default_pool();
    let specs = vec![fake_spec(
        "fake",
        "fake",
        &fx.log_dir,
        &[("SHARED_MCP_POOL_FAKE_DELAY_MS", "250".to_string())],
    )];
    let bridges: Vec<SessionMcpBridge> = (0..6).map(|_| fx.bridge(&specs, &pool)).collect();
    let results =
        futures_util::future::join_all(bridges.iter().map(|bridge| bridge.discover())).await;
    for tools in &results {
        assert_eq!(tools, &results[0]);
    }
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 1);
    assert_eq!(event_count(&fx.log_dir, "fake", "initialize"), 1);
    assert_eq!(event_count(&fx.log_dir, "fake", "tools/list"), 1);
    for bridge in &bridges {
        bridge.close().await;
    }
    pool.close_all().await;
}

#[tokio::test]
async fn different_cwd_separates_pool_entries() {
    let fx = Fixture::new();
    let pool = default_pool();
    let specs = vec![fake_spec("fake", "fake", &fx.log_dir, &[])];

    let bridge_a = SessionMcpBridge::new_pooled(
        &specs,
        Some(local_fs(&fx.tmp, "project-a", &fx.env)),
        Some(&fx.env),
        Arc::clone(&pool),
    );
    bridge_a.discover().await;
    let bridge_b = SessionMcpBridge::new_pooled(
        &specs,
        Some(local_fs(&fx.tmp, "project-b", &fx.env)),
        Some(&fx.env),
        Arc::clone(&pool),
    );
    bridge_b.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 2, "cwd must separate");

    let (text_a, err_a) = call(&bridge_a, "fake.fake_tool_v1").await;
    let (text_b, err_b) = call(&bridge_b, "fake.fake_tool_v1").await;
    assert!(!err_a && !err_b, "{text_a} / {text_b}");
    assert!(text_a.contains("project-a"), "{text_a}");
    assert!(text_b.contains("project-b"), "{text_b}");

    let bridge_a2 = SessionMcpBridge::new_pooled(
        &specs,
        Some(local_fs(&fx.tmp, "project-a", &fx.env)),
        Some(&fx.env),
        Arc::clone(&pool),
    );
    bridge_a2.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 2, "same cwd must reuse");
    bridge_a.close().await;
    bridge_b.close().await;
    bridge_a2.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn different_stdio_env_separates_pool_entries() {
    let fx = Fixture::new();
    let pool = default_pool();
    let alpha = vec![fake_spec("fake", "alpha", &fx.log_dir, &[])];
    let beta = vec![fake_spec("fake", "beta", &fx.log_dir, &[])];

    let bridge_alpha = fx.bridge(&alpha, &pool);
    let tools_alpha = bridge_alpha.discover().await;
    let bridge_beta = fx.bridge(&beta, &pool);
    let tools_beta = bridge_beta.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "alpha"), 1);
    assert_eq!(spawn_count(&fx.log_dir, "beta"), 1);
    assert_eq!(tools_alpha["fake"][0]["name"], "alpha_tool_v1");
    assert_eq!(tools_beta["fake"][0]["name"], "beta_tool_v1");

    let bridge_alpha2 = fx.bridge(&alpha, &pool);
    bridge_alpha2.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "alpha"), 1, "identical env reuses");
    bridge_alpha.close().await;
    bridge_beta.close().await;
    bridge_alpha2.close().await;
    pool.close_all().await;
}

#[derive(Clone, Default)]
struct HttpFakeState {
    initializes: Arc<Mutex<HashMap<String, usize>>>,
    lists: Arc<Mutex<HashMap<String, usize>>>,
    fail_lists: Arc<AtomicBool>,
}

#[tokio::test]
async fn different_http_headers_separate_pool_entries() {
    let fx = Fixture::new();
    let pool = default_pool();
    let state = HttpFakeState::default();

    async fn handler(
        State(state): State<HttpFakeState>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        let id = headers
            .get("x-fake-id")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("none")
            .to_string();
        let req_id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let result = match method {
            "initialize" => {
                *state
                    .initializes
                    .lock()
                    .await
                    .entry(id.clone())
                    .or_default() += 1;
                json!({
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "instructions": format!("Fake instructions for {id}")
                })
            }
            "tools/list" if state.fail_lists.load(Ordering::SeqCst) => {
                *state.lists.lock().await.entry(id.clone()).or_default() += 1;
                return Json(json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": { "code": -32000, "message": "fake list failure" }
                }));
            }
            "tools/list" => {
                *state.lists.lock().await.entry(id.clone()).or_default() += 1;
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
        Json(json!({ "jsonrpc": "2.0", "id": req_id, "result": result }))
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(handler))
        .with_state(state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let spec = |id: &str| {
        json!({
            "name": "remote",
            "type": "http",
            "url": format!("http://{addr}/mcp"),
            "headers": { "x-fake-id": id }
        })
    };
    let alpha = fx.bridge(&[spec("alpha")], &pool);
    let tools_alpha = alpha.discover().await;
    let beta = fx.bridge(&[spec("beta")], &pool);
    let tools_beta = beta.discover().await;
    assert_eq!(tools_alpha["remote"][0]["name"], "alpha_tool");
    assert_eq!(tools_beta["remote"][0]["name"], "beta_tool");
    assert_eq!(state.initializes.lock().await.get("alpha"), Some(&1));
    assert_eq!(state.initializes.lock().await.get("beta"), Some(&1));

    let alpha2 = fx.bridge(&[spec("alpha")], &pool);
    alpha2.discover().await;
    assert_eq!(
        state.initializes.lock().await.get("alpha"),
        Some(&1),
        "identical headers reuse"
    );
    assert_eq!(state.lists.lock().await.get("alpha"), Some(&1));
    alpha.close().await;
    beta.close().await;
    alpha2.close().await;
    pool.close_all().await;
    server.abort();
}

#[tokio::test]
async fn rediscover_invalidates_cached_catalog() {
    let fx = Fixture::new();
    let pool = default_pool();
    let generation_file = fx.tmp.path().join("generation.txt");
    fs::write(&generation_file, "v1").unwrap();
    let specs = vec![fake_spec(
        "fake",
        "fake",
        &fx.log_dir,
        &[(
            "SHARED_MCP_POOL_FAKE_GENERATION_FILE",
            generation_file.display().to_string(),
        )],
    )];

    let first = fx.bridge(&specs, &pool);
    let tools = first.discover().await;
    assert_eq!(tools["fake"][0]["name"], "fake_tool_v1");

    fs::write(&generation_file, "v2").unwrap();
    let second = fx.bridge(&specs, &pool);
    let tools = second.discover().await;
    assert_eq!(
        tools["fake"][0]["name"], "fake_tool_v1",
        "cached catalog until reload"
    );
    assert_eq!(event_count(&fx.log_dir, "fake", "tools/list"), 1);

    let tools = first.rediscover().await;
    assert_eq!(tools["fake"][0]["name"], "fake_tool_v2");
    assert_eq!(
        spawn_count(&fx.log_dir, "fake"),
        1,
        "reload keeps warm process"
    );
    assert_eq!(event_count(&fx.log_dir, "fake", "tools/list"), 2);

    let third = fx.bridge(&specs, &pool);
    let tools = third.discover().await;
    assert_eq!(tools["fake"][0]["name"], "fake_tool_v2");
    first.close().await;
    second.close().await;
    third.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn dead_server_respawns_on_next_discover_and_call() {
    let fx = Fixture::new();
    let pool = default_pool();
    let specs = vec![fake_spec(
        "fake",
        "fake",
        &fx.log_dir,
        &[("SHARED_MCP_POOL_FAKE_DIE_AFTER_LIST", "1".to_string())],
    )];

    let first = fx.bridge(&specs, &pool);
    let tools = first.discover().await;
    assert_eq!(tools["fake"].len(), 1);
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 1);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let second = fx.bridge(&specs, &pool);
    let tools = second.discover().await;
    assert_eq!(tools["fake"].len(), 1, "dead catalog must rediscover");
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 2, "dead server respawns");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (text, is_error) = call(&second, "fake.fake_tool_v1").await;
    assert!(!is_error, "call must respawn dead server: {text}");
    assert!(text.contains("ok from fake"), "{text}");
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 3);
    first.close().await;
    second.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn discovery_failure_uses_short_negative_ttl() {
    let fx = Fixture::new();
    let pool = make_pool(Duration::from_secs(300), 64, Duration::from_millis(250));
    let specs = vec![fake_spec(
        "fake",
        "fake",
        &fx.log_dir,
        &[("SHARED_MCP_POOL_FAKE_FAIL_INIT", "1".to_string())],
    )];

    let first = fx.bridge(&specs, &pool);
    first.discover().await;
    let first_status = first.format_status_markdown().await;
    assert!(
        first_status.contains("fake initialize failure"),
        "{first_status}"
    );
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 1);

    let second = fx.bridge(&specs, &pool);
    second.discover().await;
    assert_eq!(second.format_status_markdown().await, first_status);
    assert_eq!(
        spawn_count(&fx.log_dir, "fake"),
        1,
        "negative TTL must suppress respawn storm"
    );

    tokio::time::sleep(Duration::from_millis(350)).await;
    let third = fx.bridge(&specs, &pool);
    third.discover().await;
    assert_eq!(
        spawn_count(&fx.log_dir, "fake"),
        2,
        "retry after negative TTL"
    );
    first.close().await;
    second.close().await;
    third.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn idle_ttl_expiry_closes_entry_and_respawns() {
    let fx = Fixture::new();
    let pool = make_pool(Duration::from_millis(80), 64, Duration::from_secs(5));
    let specs = vec![fake_spec("fake", "fake", &fx.log_dir, &[])];

    let first = fx.bridge(&specs, &pool);
    first.discover().await;
    first.close().await;
    assert_eq!(pool.entry_count(), 1);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while pool.entry_count() != 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "idle entry never expired"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let second = fx.bridge(&specs, &pool);
    second.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 2);
    second.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn lru_cap_evicts_least_recently_used_idle_entry() {
    let fx = Fixture::new();
    let pool = make_pool(Duration::from_secs(300), 2, Duration::from_secs(5));
    for id in ["aaa", "bbb", "ccc"] {
        let bridge = fx.bridge(&[fake_spec(id, id, &fx.log_dir, &[])], &pool);
        bridge.discover().await;
        bridge.close().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(pool.entry_count(), 2, "cap retains two idle entries");

    let bridge_b = fx.bridge(&[fake_spec("bbb", "bbb", &fx.log_dir, &[])], &pool);
    bridge_b.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "bbb"), 1, "bbb retained");
    bridge_b.close().await;

    let bridge_a = fx.bridge(&[fake_spec("aaa", "aaa", &fx.log_dir, &[])], &pool);
    bridge_a.discover().await;
    assert_eq!(spawn_count(&fx.log_dir, "aaa"), 2, "aaa was LRU-evicted");
    bridge_a.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn diagnostics_catalog_and_status_identical_across_shared_sessions() {
    let fx = Fixture::new();
    let pool = default_pool();
    let specs = vec![
        json!({ "name": "broken" }),
        fake_spec("fake", "fake", &fx.log_dir, &[]),
        fake_spec("fake", "fake", &fx.log_dir, &[]),
    ];

    let first = fx.bridge(&specs, &pool);
    first.discover().await;
    let second = fx.bridge(&specs, &pool);
    second.discover().await;

    assert_eq!(second.diagnostics(), first.diagnostics());
    assert!(!first.diagnostics().is_empty());
    assert_eq!(
        second.build_tools_catalog_only().await,
        first.build_tools_catalog_only().await
    );
    assert_eq!(
        second.format_status_markdown().await,
        first.format_status_markdown().await
    );
    // Duplicate final names (fake, fake-2) are distinct pool entries,
    // shared identically by the second session.
    assert_eq!(total_spawns(&fx.log_dir), 2);
    assert_eq!(pool.entry_count(), 2);
    first.close().await;
    second.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn http_failure_reconnects_with_fresh_initialize_after_negative_ttl() {
    let fx = Fixture::new();
    let pool = make_pool(Duration::from_secs(300), 64, Duration::from_millis(150));
    let state = HttpFakeState::default();
    async fn handler(
        State(state): State<HttpFakeState>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        let id = headers
            .get("x-fake-id")
            .and_then(|value| value.to_str().ok())
            .unwrap_or("none")
            .to_string();
        let req_id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        if method == "tools/list" && state.fail_lists.load(Ordering::SeqCst) {
            return Json(json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": { "code": -32000, "message": "fake list failure" }
            }));
        }
        let result = match method {
            "initialize" => {
                *state
                    .initializes
                    .lock()
                    .await
                    .entry(id.clone())
                    .or_default() += 1;
                json!({ "protocolVersion": "2025-03-26", "capabilities": {} })
            }
            "tools/list" => json!({
                "tools": [{
                    "name": format!("{id}_tool"),
                    "description": "Fake HTTP tool",
                    "inputSchema": { "type": "object", "properties": {} }
                }]
            }),
            _ => json!({}),
        };
        Json(json!({ "jsonrpc": "2.0", "id": req_id, "result": result }))
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(handler))
        .with_state(state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let specs = vec![json!({
        "name": "remote",
        "type": "http",
        "url": format!("http://{addr}/mcp"),
        "headers": { "x-fake-id": "alpha" }
    })];

    let first = fx.bridge(&specs, &pool);
    first.discover().await;
    assert_eq!(state.initializes.lock().await.get("alpha"), Some(&1));

    state.fail_lists.store(true, Ordering::SeqCst);
    first.rediscover().await;
    let status = first.format_status_markdown().await;
    assert!(status.contains("fake list failure"), "{status}");

    state.fail_lists.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(250)).await;
    let second = fx.bridge(&specs, &pool);
    let tools = second.discover().await;
    assert_eq!(tools["remote"][0]["name"], "alpha_tool");
    assert_eq!(
        state.initializes.lock().await.get("alpha"),
        Some(&2),
        "dead HTTP session must reconnect with fresh initialize"
    );
    first.close().await;
    second.close().await;
    pool.close_all().await;
    server.abort();
}

// ---------------------------------------------------------------------------
// Agent-level behavior with a fake backend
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

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    next_session: AtomicUsize,
    list_payload: std::sync::Mutex<Value>,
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
            list_payload: std::sync::Mutex::new(json!({ "ok": true })),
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
            "sessions.list" => Ok(self.list_payload.lock().unwrap().clone()),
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

fn make_agent(tmp: &TempDir) -> (Arc<MuseACPAgent>, Arc<FakeSink>) {
    make_agent_with_backend(tmp).0
}

fn make_agent_with_backend(
    tmp: &TempDir,
) -> ((Arc<MuseACPAgent>, Arc<FakeSink>), Arc<FakeBackend>) {
    let backend = FakeBackend::new(tmp);
    let sink = Arc::new(FakeSink {
        updates: Mutex::new(Vec::new()),
    });
    let agent = Arc::new(MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::clone(&sink) as Arc<dyn AcpClientSink>,
        Some(AcpMode::Ask),
    ));
    ((agent, sink), backend)
}

async fn prompt_text(
    agent: &MuseACPAgent,
    sink: &FakeSink,
    session_id: &str,
    text: &str,
) -> String {
    let before = sink.updates.lock().await.len();
    agent
        .session_prompt(SessionPromptParams {
            session_id: session_id.to_string(),
            prompt: vec![json!({ "type": "text", "text": text })],
        })
        .await
        .unwrap();
    let updates = sink.updates.lock().await;
    let mut out = String::new();
    for (sid, update) in updates.iter().skip(before) {
        if sid == session_id {
            if let SessionUpdate::AgentMessageChunk { content } = update {
                out.push_str(&content.text);
            }
        }
    }
    out
}

#[tokio::test]
async fn agent_eight_servers_ten_sessions_spawn_eight_and_reattach_reuses() {
    let fx = Fixture::new();
    let ws = fx.tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let (agent, sink) = make_agent(&fx.tmp);
    let specs: Vec<Value> = (0..8)
        .map(|i| fake_spec(&format!("fake{i}"), &format!("fake{i}"), &fx.log_dir, &[]))
        .collect();
    let cwd = ws.display().to_string();

    let mut session_ids = Vec::new();
    for _ in 0..10 {
        let result = agent
            .session_new(SessionNewParams {
                cwd: cwd.clone(),
                mcp_servers: Some(specs.clone()),
                ..Default::default()
            })
            .await
            .unwrap();
        session_ids.push(result.session_id);
    }
    assert_eq!(
        total_spawns(&fx.log_dir),
        8,
        "8 servers x 10 sessions = 8 spawns"
    );
    for i in 0..8 {
        assert_eq!(spawn_count(&fx.log_dir, &format!("fake{i}")), 1);
        assert_eq!(
            event_count(&fx.log_dir, &format!("fake{i}"), "tools/list"),
            1
        );
    }

    let tools_first = prompt_text(&agent, &sink, &session_ids[0], "/tools").await;
    let tools_last = prompt_text(&agent, &sink, &session_ids[9], "/tools").await;
    assert_eq!(tools_first, tools_last);
    assert!(tools_first.contains("fake0"), "{tools_first}");

    // Closing one session must not kill shared clients.
    agent.session_close(&session_ids[0]).await.unwrap();
    let tools_after_close = prompt_text(&agent, &sink, &session_ids[1], "/tools").await;
    assert_eq!(tools_after_close, tools_first);
    assert_eq!(total_spawns(&fx.log_dir), 8);

    // Reattach (session/load of a live session) reuses the warm pool
    // instead of killing and cold-spawning every server.
    agent
        .session_load(SessionLoadParams {
            session_id: session_ids[1].clone(),
            cwd: cwd.clone(),
            mcp_servers: Some(specs.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        total_spawns(&fx.log_dir),
        8,
        "reattach must reuse warm clients"
    );
    let tools_reattached = prompt_text(&agent, &sink, &session_ids[1], "/tools").await;
    assert_eq!(tools_reattached, tools_first);

    agent.shutdown().await;
}

#[tokio::test]
async fn agent_reload_invalidates_shared_catalog() {
    let fx = Fixture::new();
    let ws = fx.tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let generation_file = fx.tmp.path().join("generation.txt");
    fs::write(&generation_file, "v1").unwrap();
    let (agent, sink) = make_agent(&fx.tmp);
    let specs = vec![fake_spec(
        "fake",
        "fake",
        &fx.log_dir,
        &[(
            "SHARED_MCP_POOL_FAKE_GENERATION_FILE",
            generation_file.display().to_string(),
        )],
    )];
    let cwd = ws.display().to_string();
    let first = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            mcp_servers: Some(specs.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    let tools = prompt_text(&agent, &sink, &first.session_id, "/tools").await;
    assert!(tools.contains("fake_tool_v1"), "{tools}");

    fs::write(&generation_file, "v2").unwrap();
    let second = agent
        .session_new(SessionNewParams {
            cwd,
            mcp_servers: Some(specs),
            ..Default::default()
        })
        .await
        .unwrap();
    let tools = prompt_text(&agent, &sink, &second.session_id, "/tools").await;
    assert!(
        tools.contains("fake_tool_v1"),
        "cached until reload: {tools}"
    );

    let reloaded = prompt_text(&agent, &sink, &first.session_id, "/reload").await;
    assert!(reloaded.contains("Reloaded"), "{reloaded}");
    let tools = prompt_text(&agent, &sink, &first.session_id, "/tools").await;
    assert!(
        tools.contains("fake_tool_v2"),
        "reload must rediscover: {tools}"
    );
    assert_eq!(spawn_count(&fx.log_dir, "fake"), 1);
    assert_eq!(event_count(&fx.log_dir, "fake", "tools/list"), 2);

    agent.shutdown().await;
}

#[tokio::test]
async fn catalog_arc_shared_counts_and_builtins_identical() {
    // Builtin catalogs are process-wide shared Arcs; the Vec wrapper
    // returns identical contents.
    let desktop_a = BuiltInDesktop::tool_descriptors_arc();
    let desktop_b = BuiltInDesktop::tool_descriptors_arc();
    assert!(Arc::ptr_eq(&desktop_a, &desktop_b));
    assert_eq!(BuiltInDesktop::tool_descriptors(), desktop_a.to_vec());
    let ws_a = ConfinedWorkspaceFS::tool_descriptors_arc();
    assert!(Arc::ptr_eq(
        &ws_a,
        &ConfinedWorkspaceFS::tool_descriptors_arc()
    ));
    assert_eq!(ConfinedWorkspaceFS::tool_descriptors(), ws_a.to_vec());

    let fx = Fixture::new();
    let pool = default_pool();
    let specs = vec![fake_spec("fake", "fake", &fx.log_dir, &[])];
    // Same workspace: pool identity includes cwd, so both sessions
    // share the pooled catalog (different cwd would separate them).
    let shared_fs = local_fs(&fx.tmp, "ws-a", &fx.env);
    let first = SessionMcpBridge::new_pooled(
        &specs,
        Some(Arc::clone(&shared_fs)),
        Some(&fx.env),
        Arc::clone(&pool),
    );
    let second =
        SessionMcpBridge::new_pooled(&specs, Some(shared_fs), Some(&fx.env), Arc::clone(&pool));
    let first_tools = first.discover().await;
    let second_tools = second.discover().await;
    assert_eq!(second_tools, first_tools);
    // Shared, not cloned: pooled external list and builtin workspace
    // list are the same allocation across bridges.
    assert!(Arc::ptr_eq(&first_tools["fake"], &second_tools["fake"]));
    assert!(Arc::ptr_eq(
        &first_tools["workspace"],
        &second_tools["workspace"]
    ));
    // Repeat discover with an unchanged catalog keeps the snapshot.
    let again = first.discover().await;
    assert!(Arc::ptr_eq(&again, &first_tools));
    assert!(Arc::ptr_eq(&first.get_tools().await, &first_tools));
    // Counts match the catalog exactly, in server order.
    let counts = first.tool_counts().await;
    assert_eq!(counts, second.tool_counts().await);
    assert_eq!(counts.len(), first_tools.len());
    for (srv, list) in first_tools.iter() {
        assert_eq!(counts[srv], list.len(), "count for {srv}");
    }
    assert_eq!(counts["fake"], 1);
    assert!(counts["workspace"] > 0);
    assert_eq!(
        second.build_tools_catalog_only().await,
        first.build_tools_catalog_only().await
    );
    assert_eq!(
        second.format_status_markdown().await,
        first.format_status_markdown().await
    );
    first.close().await;
    second.close().await;
    pool.close_all().await;
}

#[tokio::test]
async fn session_list_identical_with_repeated_and_missing_cwd() {
    let fx = Fixture::new();
    let ws = fx.tmp.path().join("project");
    let other = fx.tmp.path().join("other");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&other).unwrap();
    let ws_str = ws.display().to_string();
    let other_str = other.display().to_string();
    let ((agent, _sink), backend) = make_agent_with_backend(&fx.tmp);
    *backend.list_payload.lock().unwrap() = json!({
        "sessions": [
            {"session_id": "s1", "cwd": ws_str, "title": "One", "updated_at": "2027-01-01T00:00:00Z"},
            {"session_id": "s2", "cwd": ws_str, "title": "Two"},
            {"session_id": "s3", "cwd": other_str, "title": "Three"},
            {"session_id": "s4", "title": "No cwd"},
            {"session_id": "s5", "cwd": ws_str, "title": "Archived", "archived": true},
            {"session_id": "", "cwd": ws_str, "title": "Blank id"}
        ]
    });
    let all = agent
        .session_list(SessionListParams::default())
        .await
        .unwrap();
    let ids: Vec<&str> = all.sessions.iter().map(|s| s.session_id.as_str()).collect();
    assert_eq!(ids, ["s1", "s2", "s3", "s4"]);
    assert_eq!(all.sessions[0].cwd, ws_str);
    assert_eq!(all.sessions[1].cwd, ws_str);
    assert_eq!(all.sessions[0].title.as_deref(), Some("One"));
    assert!(!all.sessions[3].cwd.is_empty(), "missing cwd falls back");
    // Cwd-filtered list (canonicalized, memoized per distinct cwd)
    // keeps only the repeated-cwd sessions, order preserved; a
    // trailing-slash spelling of the same cwd matches identically.
    for spelling in [ws_str.clone(), format!("{ws_str}/.")] {
        let filtered = agent
            .session_list(SessionListParams {
                cwd: Some(spelling),
                ..Default::default()
            })
            .await
            .unwrap();
        let ids: Vec<&str> = filtered
            .sessions
            .iter()
            .map(|s| s.session_id.as_str())
            .collect();
        assert_eq!(ids, ["s1", "s2"]);
    }
    let archived = agent
        .session_list(SessionListParams {
            archived: Some("only".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(archived.sessions.len(), 1);
    assert_eq!(archived.sessions[0].session_id, "s5");
    assert!(archived.sessions[0].archived);
    // Bare-array and items-key payloads list identically.
    let sessions = backend.list_payload.lock().unwrap()["sessions"].clone();
    for payload in [sessions.clone(), json!({ "items": sessions })] {
        *backend.list_payload.lock().unwrap() = payload;
        let listed = agent
            .session_list(SessionListParams::default())
            .await
            .unwrap();
        let ids: Vec<&str> = listed
            .sessions
            .iter()
            .map(|s| s.session_id.as_str())
            .collect();
        assert_eq!(ids, ["s1", "s2", "s3", "s4"]);
    }
    agent.shutdown().await;
}
