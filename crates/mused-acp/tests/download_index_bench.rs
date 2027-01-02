//! Ignored bench harness for the per-replay download index and the
//! Arc-shared MCP tool catalog, driven by
//! `scripts/10wh/download-index.py`.
//!
//! Uses only public API present at the base commit
//! (`VmImageStreamFilter::for_replay`/`feed`, pooled
//! `SessionMcpBridge::discover`/`get_tools`/catalog rendering), so the
//! identical harness compiles before and after: before, every replay
//! link rescans all day buckets and every attach clones the whole
//! catalog; after, one index snapshot + memo serves the replay and
//! catalogs are shared by `Arc`. Fake/temp fixtures only: download
//! buckets and a fake stdio MCP server (this binary re-invoked) in a
//! temp tree; no account, network, or real config/data.
//!
//! Scenarios (env `MUSED_DOWNLOAD_INDEX_BENCH_SCENARIO`):
//!   typical-30d-x20          30 day buckets, 20 replay resources
//!                            (recorded hits, older-copy hits, one
//!                            legacy plain leaf, one recorded-gone).
//!   extreme-1095d-x50-missing 1095 day buckets, 50 missing resources.
//!   catalog-200-tools        pooled fake server with 200 tools plus
//!                            builtin workspace/desktop catalogs;
//!                            repeat fresh-bridge attach + discover +
//!                            get_tools (the discarded-clone path).
//!
//! Identity: FNV-1a checksum of the rendered replay text (temp root
//! normalized out) or of catalog+status+counts; errors counted and
//! asserted zero.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;

use mused_acp::local_fs::{ClientFsCaps, ConfinedWorkspaceFS};
use mused_acp::mcp_bridge::{McpClientPool, McpPoolConfig, SessionMcpBridge};
use mused_acp::permissions::PermissionGate;
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{MuseBackend, MuseEventStream, VmImageStreamFilter};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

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
        env.insert("MUSED_DESKTOP_TOOLS".into(), "1".into());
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

const SESSION: &str = "muse-sess-1"; // bucket leaf truncates to muse-ses

/// Day string `offset` days before 2027-01-02 (civil-from-days).
fn day_string(offset: i64) -> String {
    // Days since civil 1970-01-01 for 2027-01-02 is 20820.
    let z = 20820 - offset + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

fn bucket(root: &Path, offset: i64) -> PathBuf {
    let dir = root.join(day_string(offset)).join("muse-ses");
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn record(dir: &Path, pairs: &[(String, String)]) {
    let map: serde_json::Map<String, Value> = pairs
        .iter()
        .map(|(remote, leaf)| (remote.clone(), json!(leaf)))
        .collect();
    fs::write(
        dir.join(".mused-downloads.json"),
        Value::Object(map).to_string(),
    )
    .unwrap();
}

/// 30 buckets; every bucket records resources 0..18 and 19 (gone).
/// Newest bucket holds files 0..16, offset-5 holds 16/17, offset-3
/// holds legacy plain file 18 (no index entry anywhere).
fn typical_fixture(root: &Path) -> Vec<String> {
    let mut pairs: Vec<(String, String)> = (0..18)
        .map(|i| {
            (
                format!("workspace/dir{i}/file{i}.png"),
                format!("file{i}.png"),
            )
        })
        .collect();
    pairs.push(("workspace/dir19/file19.png".into(), "gone.png".into()));
    for offset in 0..30 {
        let dir = bucket(root, offset);
        record(&dir, &pairs);
        for i in 0..3 {
            fs::write(dir.join(format!("unrelated-{offset}-{i}.bin")), b"x").unwrap();
        }
    }
    let newest = bucket(root, 0);
    for i in 0..16 {
        fs::write(newest.join(format!("file{i}.png")), b"png").unwrap();
    }
    let older = bucket(root, 5);
    for i in 16..18 {
        fs::write(older.join(format!("file{i}.png")), b"png").unwrap();
    }
    fs::write(bucket(root, 3).join("file18.png"), b"png").unwrap();
    (0..20)
        .map(|i| format!("![f{i}](sandbox://workspace/dir{i}/file{i}.png)\n"))
        .collect()
}

/// 1095 buckets with a small recorded index each; all 50 resources
/// missing (negative lookups).
fn extreme_fixture(root: &Path) -> Vec<String> {
    let pairs: Vec<(String, String)> = (0..3)
        .map(|i| {
            (
                format!("workspace/old{i}/old{i}.png"),
                format!("old{i}.png"),
            )
        })
        .collect();
    for offset in 0..1095 {
        let dir = bucket(root, offset);
        record(&dir, &pairs);
        for i in 0..3 {
            fs::write(dir.join(format!("old{i}.png")), b"png").unwrap();
        }
    }
    (0..50)
        .map(|i| format!("![m{i}](sandbox://workspace/miss{i}/miss{i}.png)\n"))
        .collect()
}

async fn replay_bench(scenario: &str, days: i64, resources: usize, iters: usize) {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("downloads");
    fs::create_dir_all(&root).unwrap();
    let links = if scenario.starts_with("typical") {
        typical_fixture(&root)
    } else {
        extreme_fixture(&root)
    };
    assert_eq!(links.len(), resources);
    let backend = FakeBackend::new(&tmp) as Arc<dyn MuseBackend>;
    let root_str = root.display().to_string();
    let canon_root = root
        .canonicalize()
        .unwrap_or_else(|_| root.clone())
        .display()
        .to_string();
    let expected_misses = if scenario.starts_with("typical") {
        1
    } else {
        50
    };
    let mut errors = 0usize;
    let mut rendered = String::new();
    let started = Instant::now();
    for _ in 0..iters {
        let mut filter = VmImageStreamFilter::for_replay(root.clone(), SESSION);
        rendered.clear();
        for link in &links {
            rendered.push_str(&filter.feed(link, &backend).await);
        }
        if rendered.matches("not cached locally").count() != expected_misses {
            errors += 1;
        }
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let normalized = rendered
        .replace(&canon_root, "<root>")
        .replace(&root_str, "<root>");
    println!(
        "BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "days": days,
            "resources": resources,
            "iters": iters,
            "elapsed_ms": elapsed_ms,
            "ms_per_op": elapsed_ms / iters as f64,
            "checksum": fnv1a_hex(&normalized),
            "output_bytes": normalized.len(),
            "errors": errors,
        })
    );
    assert_eq!(errors, 0);
}

/// Fake stdio MCP server with 200 tools (self-exe entry, ignored).
#[test]
#[ignore]
fn download_index_fake_server_entry() {
    let tools: Vec<Value> = (0..200)
        .map(|i| {
            json!({
                "name": format!("bench_tool_{i}"),
                "description": format!("Benchmark tool {i}: performs operation {i} on the workspace with validated inputs and structured outputs for catalog clone measurement."),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "Workspace-relative path" },
                        "mode": { "type": "string", "enum": ["read", "write", "append"] },
                        "options": { "type": "object", "properties": {
                            "recursive": { "type": "boolean" },
                            "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                        }}
                    },
                    "required": ["path"]
                },
                "annotations": { "readOnlyHint": i % 2 == 0, "destructiveHint": false, "idempotentHint": true }
            })
        })
        .collect();
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let Ok(msg) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let method = msg.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let Some(req_id) = msg.get("id").cloned() else {
            continue;
        };
        let result = match method {
            "initialize" => json!({
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "instructions": "Fake 200-tool bench server"
            }),
            "tools/list" => json!({ "tools": tools }),
            "tools/call" => json!({
                "content": [{ "type": "text", "text": "ok" }],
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

async fn catalog_bench(iters: usize) {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let backend = FakeBackend::new(&tmp);
    let env = backend.env.clone();
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let local_fs = Arc::new(
        ConfinedWorkspaceFS::new(
            "bench-session".to_string(),
            ws,
            Some(&env),
            ClientFsCaps::default(),
            None,
            None,
            gate,
            None,
        )
        .unwrap(),
    );
    let exe = std::env::current_exe().expect("resolve current test binary");
    let specs = vec![json!({
        "name": "bench",
        "type": "stdio",
        "command": exe.display().to_string(),
        "args": ["--ignored", "--exact", "download_index_fake_server_entry", "--quiet", "--nocapture"],
        "env": {},
    })];
    let pool = Arc::new(McpClientPool::new(McpPoolConfig {
        idle_ttl: Duration::from_secs(300),
        max_entries: 64,
        failure_ttl: Duration::from_secs(5),
    }));
    let make_bridge = || {
        SessionMcpBridge::new_pooled(
            &specs,
            Some(Arc::clone(&local_fs)),
            Some(&env),
            Arc::clone(&pool),
        )
    };
    // Warm the pool (spawn + first discovery) outside the measurement.
    let warm = make_bridge();
    let warm_tools = warm.discover().await;
    assert_eq!(warm_tools["bench"].len(), 200);
    warm.close().await;

    let mut errors = 0usize;
    let mut total_tools = 0usize;
    let started = Instant::now();
    for _ in 0..iters {
        // Session-attach shape: fresh bridge, discover (result was
        // discarded at attach), then a catalog snapshot read.
        let bridge = make_bridge();
        let discovered = bridge.discover().await;
        let snapshot = bridge.get_tools().await;
        if discovered["bench"].len() != 200 || snapshot["bench"].len() != 200 {
            errors += 1;
        }
        total_tools = snapshot.values().map(|list| list.len()).sum();
        bridge.close().await;
    }
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    // Identity from rendered catalog + status + counts.
    let bridge = make_bridge();
    bridge.discover().await;
    let catalog = bridge.build_tools_catalog_only().await;
    let status = bridge.format_status_markdown().await;
    let counts: Vec<String> = bridge
        .get_tools()
        .await
        .iter()
        .map(|(srv, list)| format!("{srv}={}", list.len()))
        .collect();
    bridge.close().await;
    pool.close_all().await;
    let identity = format!("{catalog}\n{status}\n{}", counts.join(","));
    println!(
        "BENCH_JSON {}",
        json!({
            "scenario": "catalog-200-tools",
            "tools": total_tools,
            "iters": iters,
            "elapsed_ms": elapsed_ms,
            "ms_per_op": elapsed_ms / iters as f64,
            "checksum": fnv1a_hex(&identity),
            "output_bytes": identity.len(),
            "errors": errors,
        })
    );
    assert_eq!(errors, 0);
}

#[tokio::test]
#[ignore]
async fn download_index_bench() {
    let scenario = std::env::var("MUSED_DOWNLOAD_INDEX_BENCH_SCENARIO")
        .unwrap_or_else(|_| "typical-30d-x20".into());
    let iters: usize = std::env::var("MUSED_DOWNLOAD_INDEX_BENCH_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(match scenario.as_str() {
            "typical-30d-x20" => 50,
            "extreme-1095d-x50-missing" => 20,
            "catalog-200-tools" => 200,
            _ => 1,
        });
    match scenario.as_str() {
        "typical-30d-x20" => replay_bench(&scenario, 30, 20, iters).await,
        "extreme-1095d-x50-missing" => replay_bench(&scenario, 1095, 50, iters).await,
        "catalog-200-tools" => catalog_bench(iters).await,
        other => panic!("unknown MUSED_DOWNLOAD_INDEX_BENCH_SCENARIO {other:?}"),
    }
}
