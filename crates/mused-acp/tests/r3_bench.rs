//! Ignored bench harness restoring the deleted R3 bench companions
//! for the fuzzy (dc1ed47), desktop screenshot-cache (bf4f687),
//! sessions slash-join (006a622), and egress (3f0acb0) wins, driven
//! by `scripts/10wh/r3.py`. The history/gateway/sessions-list/
//! discovery/redact halves live in `crates/mused-core/tests/r3_bench.rs`.
//!
//! Uses only public API present at base 33a0dab (the parent of the
//! six R3 commits) so the same file builds the "before" binary in a
//! base checkout and the "after" binary here. In particular the
//! fake backend does not implement `health_probe_wont_wake` (added
//! in R3 with a default), and no R3-added API is referenced.
//!
//! Scenarios (`MUSED_R3_BENCH_SCENARIO`):
//!   fuzzy-typical   failed edit, 5000-line file, 10-line old_text
//!   fuzzy-extreme   failed edit, 50000-line file, 10-line old_text
//!   fuzzy-success   whitespace-normalized edit, 5000-line file
//!   desktop-typical 10x unchanged 1920x1080 frame, max_width 1280
//!   desktop-extreme 5x unchanged 3840x2160 frame, max_width 1280
//!   slash-status    /status, fake health+usage 100ms each
//!   egress-typical  watcher, 50 foreign approvals, 100 polls
//!   egress-extreme  watcher, 500 foreign approvals, 100 polls
//!   held-bracket    ~1MiB held image-alt token fed in 1KiB chunks
//!
//! Faked: temp workspace files, generated gradient PNG frames (no
//! live desktop/compositor/input), in-process fake backend (no live
//! account/network), temp HOME/config/data dirs. The desktop
//! standby fetch-once, wait-decay, and typing-pace halves of
//! bf4f687 are policy/JS changes with no pre-R3 public API surface
//! to time; the screenshot processed-frame cache is the measurable
//! mechanism and is what desktop-* covers. Prints one
//! `R3_BENCH_JSON {...}` line; checksum covers the exact observable
//! output (error text / media bytes / slash text / prompt+decide
//! counts / flushed held text), timings excluded.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use mused_acp::desktop::{BuiltInDesktop, CapturedFrame, EncodeOptions};
use mused_acp::local_fs::{ClientFsCaps, ClientFsRequester, ConfinedWorkspaceFS};
use mused_acp::permissions::{PermissionGate, PermissionRequester};
use mused_acp::protocol::SessionUpdate;
use mused_acp::sessions::AcpMode;
use mused_acp::slash::{handle_slash_command, SlashContext, SlashOutcome};
use mused_acp::streaming::{
    AcpClientSink, EgressApprovalWatcher, MuseBackend, MuseEventStream, VmImageStreamFilter,
};
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::{resolve_paths, EnvMap, MusedError, MusedPaths, WorkspaceStateStore};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

fn fnv1a(data: &[u8]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in data {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

struct Outcome {
    ms: f64,
    errors: usize,
    checksum: String,
    counts: Value,
}

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    health_delay_ms: u64,
    usage_delay_ms: u64,
    approvals: Value,
    health_calls: AtomicUsize,
    usage_calls: AtomicUsize,
    approval_polls: AtomicUsize,
    decide_calls: AtomicUsize,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl FakeBackend {
    fn enter(&self) {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
    }
    fn leave(&self) {
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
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
            "vm.health" => {
                self.health_calls.fetch_add(1, Ordering::SeqCst);
                self.enter();
                tokio::time::sleep(Duration::from_millis(self.health_delay_ms)).await;
                self.leave();
                Ok(json!({
                    "status": "online",
                    "resources": {
                        "disk_total_bytes": 4_294_967_296u64,
                        "disk_used_bytes": 1_073_741_824u64,
                        "disk_available_bytes": 3_221_225_472u64
                    }
                }))
            }
            "egress.approvals" => {
                self.approval_polls.fetch_add(1, Ordering::SeqCst);
                Ok(self.approvals.clone())
            }
            "egress.approval.decide" => {
                self.decide_calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"ok": true}))
            }
            _ => Ok(json!({"ok": true})),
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
        Err(MusedError::Validation("no subscription in bench".into()))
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
        _remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }

    async fn upload_bytes(
        &self,
        _raw: &[u8],
        _filename: &str,
        _remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError> {
        self.usage_calls.fetch_add(1, Ordering::SeqCst);
        self.enter();
        tokio::time::sleep(Duration::from_millis(self.usage_delay_ms)).await;
        self.leave();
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
            usage_row_value_label: Some(json!("0% used (31B tokens left)")),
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
        (true, None)
    }

    async fn wake_vm(&self) -> Result<Value, MusedError> {
        Ok(json!({"status": "ready"}))
    }

    async fn vm_id(&self) -> Option<String> {
        Some("vm-bench-1".into())
    }

    async fn push_cwd(
        &self,
        _cwd: &Path,
        _store: &WorkspaceStateStore,
        _force: bool,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }

    async fn sync_skills(
        &self,
        _cwd: Option<&Path>,
        _names: Option<&[String]>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }

    fn paths(&self) -> &MusedPaths {
        &self.paths
    }

    fn env(&self) -> Option<&EnvMap> {
        Some(&self.env)
    }
}

#[derive(Default)]
struct FakeSink {
    texts: Mutex<Vec<String>>,
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        if let SessionUpdate::AgentMessageChunk { content } = update {
            self.texts.lock().await.push(content.text);
        }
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
    backend: Arc<FakeBackend>,
    sink: Arc<FakeSink>,
    permissions: Arc<PermissionGate>,
    store: WorkspaceStateStore,
    cwd: PathBuf,
}

fn fixture(health_delay_ms: u64, usage_delay_ms: u64, approvals: Value) -> Fixture {
    let tmp = TempDir::new().unwrap();
    let mut env: EnvMap = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        tmp.path().join("cfg").display().to_string(),
    );
    env.insert(
        "MUSED_DATA_DIR".into(),
        tmp.path().join("data").display().to_string(),
    );
    let backend = Arc::new(FakeBackend {
        paths: resolve_paths(Some(&env)),
        env,
        health_delay_ms,
        usage_delay_ms,
        approvals,
        health_calls: AtomicUsize::new(0),
        usage_calls: AtomicUsize::new(0),
        approval_polls: AtomicUsize::new(0),
        decide_calls: AtomicUsize::new(0),
        in_flight: AtomicUsize::new(0),
        max_in_flight: AtomicUsize::new(0),
    });
    Fixture {
        store: WorkspaceStateStore::new(tmp.path().join("workspaces.json")),
        _tmp: tmp,
        backend,
        sink: Arc::new(FakeSink::default()),
        permissions: Arc::new(PermissionGate::new(None, None)),
        cwd: PathBuf::from("/bench/project"),
    }
}

fn fuzzy_file(lines: usize) -> String {
    let mut out = String::with_capacity(lines * 48);
    for i in 0..lines {
        out.push_str(&format!(
            "let value_{i} = compute_{} (alpha_{i}, beta_{}, gamma);\n",
            i % 97,
            i % 89
        ));
    }
    out
}

async fn fuzzy_scenario(lines: usize, success: bool) -> Outcome {
    let tmp = TempDir::new().unwrap();
    fs::write(tmp.path().join("bench.rs"), fuzzy_file(lines)).unwrap();
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), None));
    let wfs = ConfinedWorkspaceFS::new(
        "bench",
        tmp.path().to_path_buf(),
        None,
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();
    // 10-line old_text (the dc1ed47 fixture shape). Failed: tokens are
    // near-misses of real lines, so exact and whitespace-normalized
    // search miss and closest-region scoring runs over every window.
    // Success: real lines with collapsed spacing, so only the
    // whitespace-normalized anchor search can match.
    let old_text: String = if success {
        (2500..2510)
            .map(|i| {
                format!(
                    "let value_{i} = compute_{} (alpha_{i}, beta_{}, gamma);",
                    i % 97,
                    i % 89
                )
                .replace(" = ", "   =   ")
                .replace(", ", ",   ")
            })
            .collect::<Vec<_>>()
            .join("\n")
    } else {
        (0..10)
            .map(|i| {
                format!(
                    "let missing_{i} = compute_{} (alpha_{}, beta_{}, delta);",
                    i % 97,
                    i + 500_000,
                    i % 89
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    let start = Instant::now();
    let result = wfs
        .edit_file(
            "bench.rs",
            &old_text,
            "let replaced = true;",
            false,
            None,
            None,
            CancellationToken::new(),
        )
        .await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (errors, checksum) = match (&result, success) {
        (Ok((text, _)), true) => {
            let after = fs::read_to_string(tmp.path().join("bench.rs")).unwrap();
            (0, fnv1a(format!("{text}\n{after}").as_bytes()))
        }
        (Err(err), false) => (0, fnv1a(err.to_string().as_bytes())),
        _ => (1, fnv1a(format!("{result:?}").as_bytes())),
    };
    Outcome {
        ms,
        errors,
        checksum,
        counts: json!({"lines": lines, "old_lines": 10, "attempts": 1}),
    }
}

fn gradient_png(width: u32, height: u32) -> Vec<u8> {
    let img = image::RgbImage::from_fn(width, height, |x, y| {
        image::Rgb([(x % 256) as u8, (y % 256) as u8, ((x + y) % 256) as u8])
    });
    let mut buf = std::io::Cursor::new(Vec::new());
    img.write_to(&mut buf, image::ImageFormat::Png)
        .expect("encode png fixture");
    buf.into_inner()
}

async fn desktop_scenario(width: u32, height: u32, frames: usize) -> Outcome {
    let mut env: EnvMap = BTreeMap::new();
    env.insert(
        "DBUS_SESSION_BUS_ADDRESS".into(),
        "unix:path=/nonexistent/mused-desktop-test-bus".into(),
    );
    env.insert("MUSED_MCP_INHERIT_DESKTOP_ENV".into(), "0".into());
    let desktop = BuiltInDesktop::new(Some(&env));
    let frame = CapturedFrame {
        raw: gradient_png(width, height),
        backend: "bench",
        region: None,
        crop: false,
        layout: Some((0, 0, width, height)),
        capture_ms: 7,
    };
    let opts = EncodeOptions {
        region: None,
        crop: false,
        max_width: 1280,
        quality: 70,
    };
    let start = Instant::now();
    let mut errors = 0usize;
    let mut media_hash = String::new();
    for _ in 0..frames {
        match desktop
            .process_captured_frame(frame.clone(), opts, None)
            .await
        {
            Ok(out) if !out.is_error && out.media.len() == 1 => {
                let hash = fnv1a(out.media[0].data_base64.as_bytes());
                if media_hash.is_empty() {
                    media_hash = hash;
                } else if media_hash != hash {
                    errors += 1;
                }
            }
            _ => errors += 1,
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    Outcome {
        ms,
        errors,
        checksum: media_hash,
        counts: json!({"width": width, "height": height, "frames": frames}),
    }
}

async fn slash_status_scenario() -> Outcome {
    let fx = fixture(100, 100, json!({"approvals": []}));
    let start = Instant::now();
    let outcome = handle_slash_command(
        SlashContext {
            session_id: "acp-bench-1",
            muse_session_id: "muse-bench-1",
            cwd: Some(&fx.cwd),
            mcp_bridge: None,
            backend: Arc::clone(&fx.backend) as Arc<dyn MuseBackend>,
            sink: Arc::clone(&fx.sink) as Arc<dyn AcpClientSink>,
            permissions: Arc::clone(&fx.permissions),
            workspace_store: &fx.store,
            cancel: CancellationToken::new(),
            context_snapshot: None,
            live_browser: None,
            last_browser_task_id: None,
            append_prompt: None,
            active_subagents: BTreeMap::new(),
        },
        "status",
        "",
    )
    .await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let text = fx
        .sink
        .texts
        .lock()
        .await
        .last()
        .cloned()
        .unwrap_or_default();
    let errors = usize::from(!matches!(outcome, SlashOutcome::Handled { .. }));
    Outcome {
        ms,
        errors,
        checksum: fnv1a(text.as_bytes()),
        counts: json!({
            "health_calls": fx.backend.health_calls.load(Ordering::SeqCst),
            "usage_calls": fx.backend.usage_calls.load(Ordering::SeqCst),
            "max_in_flight": fx.backend.max_in_flight.load(Ordering::SeqCst),
        }),
    }
}

async fn egress_scenario(foreign: usize, polls: usize) -> Outcome {
    let approvals: Vec<Value> = (0..foreign)
        .map(|i| {
            json!({
                "approval_id": format!("apr-foreign-{i}"),
                "status": "pending",
                "url": format!("https://foreign-{i}.example/path"),
                "runtime_request_trace": {
                    "session_id": format!("other-session-{i}"),
                    "root_agent_id": format!("root-{i}"),
                    "trace_id": format!("trace-{i:08}"),
                    "metadata": {"thread_id": format!("thread-{i}")}
                },
                "metadata": {"thread_id": format!("thread-{i}")}
            })
        })
        .collect();
    let fx = fixture(0, 0, json!({"approvals": approvals}));
    let cancel = CancellationToken::new();
    let start = Instant::now();
    let watcher = EgressApprovalWatcher::start(
        Arc::clone(&fx.backend) as Arc<dyn MuseBackend>,
        Arc::clone(&fx.sink) as Arc<dyn AcpClientSink>,
        Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), None)),
        "acp-bench-1".into(),
        "my-session".into(),
        cancel.clone(),
        Duration::from_micros(100),
        None,
    );
    while fx.backend.approval_polls.load(Ordering::SeqCst) < polls {
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    cancel.cancel();
    watcher.stop().await;
    let prompts = fx.sink.texts.lock().await.len();
    let decides = fx.backend.decide_calls.load(Ordering::SeqCst);
    Outcome {
        ms,
        errors: prompts + decides,
        checksum: fnv1a(format!("prompts={prompts} decides={decides}").as_bytes()),
        counts: json!({
            "foreign": foreign,
            "polls": fx.backend.approval_polls.load(Ordering::SeqCst),
            "prompts": prompts,
            "decides": decides,
        }),
    }
}

async fn held_bracket_scenario() -> Outcome {
    let fx = fixture(0, 0, json!({"approvals": []}));
    let backend = Arc::clone(&fx.backend) as Arc<dyn MuseBackend>;
    let tmp = TempDir::new().unwrap();
    let mut filter = VmImageStreamFilter::new(tmp.path().to_path_buf());
    // One held image-alt token: "![" plus ~1MiB of alt text with no
    // terminator, fed in 1KiB chunks. The pre-R3 filter rescanned
    // the whole held token per chunk; the resumable scan only
    // searches bytes past its watermark.
    let first = format!("![{}", "a".repeat(1022));
    let chunk = "a".repeat(1024);
    let start = Instant::now();
    let mut visible = String::new();
    visible.push_str(&filter.feed(&first, &backend).await);
    for _ in 1..1024 {
        visible.push_str(&filter.feed(&chunk, &backend).await);
    }
    visible.push_str(&filter.flush());
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    Outcome {
        ms,
        errors: usize::from(visible.len() != 1024 * 1024),
        checksum: fnv1a(visible.as_bytes()),
        counts: json!({"bytes": 1024 * 1024, "chunk_bytes": 1024, "out_len": visible.len()}),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "bench harness driven by scripts/10wh/r3.py"]
async fn r3_bench() {
    let scenario =
        std::env::var("MUSED_R3_BENCH_SCENARIO").unwrap_or_else(|_| "fuzzy-typical".to_string());
    let out = match scenario.as_str() {
        "fuzzy-typical" => fuzzy_scenario(5_000, false).await,
        "fuzzy-extreme" => fuzzy_scenario(50_000, false).await,
        "fuzzy-success" => fuzzy_scenario(5_000, true).await,
        "desktop-typical" => desktop_scenario(1920, 1080, 10).await,
        "desktop-extreme" => desktop_scenario(3840, 2160, 5).await,
        "slash-status" => slash_status_scenario().await,
        "egress-typical" => egress_scenario(50, 100).await,
        "egress-extreme" => egress_scenario(500, 100).await,
        "held-bracket" => held_bracket_scenario().await,
        other => panic!("unknown scenario {other}"),
    };
    println!(
        "R3_BENCH_JSON {}",
        json!({"scenario": scenario, "ms": out.ms, "errors": out.errors,
               "checksum": out.checksum, "counts": out.counts})
    );
}
