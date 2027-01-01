//! Ignored release bench harness for the bounded-parallel media win.
//!
//! Driven by `scripts/10wh/parallel-media.py`, which builds this test
//! binary before and after the change and interleaves runs of both. This
//! file only uses public API that exists on the base commit
//! (`VmImageStreamFilter::feed`, `auto_download_resources`, and a full
//! `MuseACPAgent::session_prompt` with resource attachments), so the
//! before binary measures the production sequential paths.
//!
//! Fake backend model (no account, network, or real files):
//! - `download_raw` sleeps a fixed per-download delay, then writes the
//!   remote path as the file content.
//! - `upload_bytes` sleeps `ceil(len / 48KiB) * 20ms`, modelling the
//!   production 48KiB chunked upload with a 20ms chunk RTT as one
//!   aggregate sleep per file (chunks of one file stay sequential in
//!   production; only distinct files may overlap).
//! - Both record start timestamps and a max-concurrency counter.
//!
//! Scenarios (`MUSED_PARALLEL_MEDIA_SCENARIO`):
//! - `inline`: 8 VM image links in one streamed chunk, 1.5s/download.
//! - `inline2`: typical reply, 2 VM image links, 1.5s/download.
//! - `attachments`: 5 prompt resource attachments of 2MiB each.
//! - `attachments2`: typical prompt, 2 resource attachments of 2MiB.
//! - `structured`: 20 structured resources, 300ms/download, including a
//!   same-leaf collision pair (`a/report.png`, `b/report.png`).
//!
//! Each run prints one `BENCH_JSON {...}` line with wall ms, max
//! concurrency, per-transfer start offsets, and a checksum over the
//! normalized emitted output (temp dirs and random upload prefixes
//! stripped), so before/after output must match exactly except for the
//! structured collision entries, which the script checks separately.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::sync::Mutex;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::PermissionRequester;
use mused_acp::protocol::{SessionNewParams, SessionPromptParams, SessionUpdate};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{
    auto_download_resources, AcpClientSink, MuseBackend, MuseEventStream, VmImageStreamFilter,
};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

const UPLOAD_CHUNK_BYTES: usize = 48 * 1024;
const UPLOAD_CHUNK_RTT: Duration = Duration::from_millis(20);

#[derive(Default)]
struct Counters {
    current: AtomicUsize,
    max: AtomicUsize,
    starts: StdMutex<Vec<(String, u128)>>,
    epoch: StdMutex<Option<Instant>>,
}

impl Counters {
    fn reset_epoch(&self) {
        *self.epoch.lock().unwrap() = Some(Instant::now());
        self.starts.lock().unwrap().clear();
        self.max.store(0, Ordering::SeqCst);
        self.current.store(0, Ordering::SeqCst);
    }
    fn enter(&self, label: &str) {
        let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.max.fetch_max(now, Ordering::SeqCst);
        let offset = self
            .epoch
            .lock()
            .unwrap()
            .map(|t| t.elapsed().as_millis())
            .unwrap_or(0);
        self.starts
            .lock()
            .unwrap()
            .push((label.to_string(), offset));
    }
    fn exit(&self) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
    fn max(&self) -> usize {
        self.max.load(Ordering::SeqCst)
    }
    fn starts_json(&self) -> Value {
        Value::Array(
            self.starts
                .lock()
                .unwrap()
                .iter()
                .map(|(label, ms)| json!([label, ms]))
                .collect(),
        )
    }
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

struct BenchSink;

#[async_trait]
impl AcpClientSink for BenchSink {
    async fn session_update(&self, _session_id: &str, _update: SessionUpdate) {}
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

struct BenchBackend {
    paths: MusedPaths,
    env: EnvMap,
    download_delay: Duration,
    downloads: Counters,
    uploads: Counters,
    stream_events: Mutex<VecDeque<Value>>,
    stream_bodies: Mutex<Vec<Value>>,
}

impl BenchBackend {
    fn new(root: &Path, download_delay: Duration) -> Arc<Self> {
        let mut env = EnvMap::new();
        env.insert(
            "MUSED_CONFIG_DIR".into(),
            root.join("cfg").display().to_string(),
        );
        env.insert(
            "MUSED_DATA_DIR".into(),
            root.join("data").display().to_string(),
        );
        env.insert("HOME".into(), root.join("home").display().to_string());
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            download_delay,
            downloads: Counters::default(),
            uploads: Counters::default(),
            stream_events: Mutex::new(VecDeque::new()),
            stream_bodies: Mutex::new(Vec::new()),
        })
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
        let events = std::mem::take(&mut *self.stream_events.lock().await);
        Ok(Box::new(BenchEventStream { events }))
    }

    async fn download_raw(
        &self,
        remote_path: &str,
        dest: &Path,
        max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        self.downloads.enter(remote_path);
        tokio::time::sleep(self.download_delay).await;
        let data = remote_path.as_bytes();
        let result = (|| -> Result<u64, MusedError> {
            if let Some(cap) = max_bytes.filter(|cap| data.len() as u64 > *cap) {
                return Err(MusedError::Validation(format!(
                    "remote file exceeds max_bytes ({cap})"
                )));
            }
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(dest, data)?;
            Ok(data.len() as u64)
        })();
        self.downloads.exit();
        result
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
        self.uploads.enter(filename);
        let chunks = raw.len().div_ceil(UPLOAD_CHUNK_BYTES).max(1) as u32;
        tokio::time::sleep(UPLOAD_CHUNK_RTT * chunks).await;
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

fn checksum(text: &str) -> String {
    // FNV-1a 64 over the normalized output; deterministic across runs.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

fn bench_root() -> PathBuf {
    let root = std::env::var("MUSED_PARALLEL_MEDIA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("mused-parallel-media-bench"));
    std::fs::create_dir_all(&root).unwrap();
    root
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

async fn scenario_inline(root: &Path, count: usize, name: &str) -> Value {
    let backend = BenchBackend::new(root, Duration::from_millis(1500));
    let dl_dir = root.join("inline-dl");
    let mut filter = VmImageStreamFilter::new(dl_dir.clone());
    let mut chunk = String::from("start\n");
    for i in 0..count {
        chunk.push_str(&format!(
            "![img{i}](sandbox://workspace/shots/img{i}.png)\n"
        ));
        chunk.push_str(&format!("text{i}\n"));
    }
    chunk.push_str("end\n");
    backend.downloads.reset_epoch();
    let started = Instant::now();
    let out = filter
        .feed(&chunk, &(Arc::clone(&backend) as Arc<dyn MuseBackend>))
        .await;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let normalized = out.replace(&dl_dir.display().to_string(), "<DL>");
    let mut contents = String::new();
    for i in 0..count {
        let path = dl_dir.join(format!("img{i}.png"));
        contents.push_str(&std::fs::read_to_string(&path).unwrap_or_default());
        contents.push('\n');
    }
    json!({
        "scenario": name,
        "ms": ms,
        "max_concurrency": backend.downloads.max(),
        "starts": backend.downloads.starts_json(),
        "checksum": checksum(&format!("{normalized}|{contents}")),
        "output": normalized,
    })
}

async fn scenario_attachments(root: &Path, count: usize, name: &str) -> Value {
    let backend = BenchBackend::new(root, Duration::from_millis(1));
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
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1, "delta": "done" }
        }));
        q.push_back(json!({
            "seq": 3,
            "event_name": "delta.turn_done",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "message_seq": 1 }
        }));
    }
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(BenchSink),
        Some(AcpMode::FullAuto),
    );
    let ws = root.join("project");
    std::fs::create_dir_all(&ws).unwrap();
    let new_res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let payload = vec![0x5au8; 2 * 1024 * 1024];
    let blob = base64_encode(&payload);
    let mut prompt = vec![json!({ "type": "text", "text": "see attached" })];
    for i in 0..count {
        prompt.push(json!({
            "type": "resource",
            "resource": {
                "uri": format!("file:///bench/attach{i}.bin"),
                "blob": blob,
            }
        }));
    }
    backend.uploads.reset_epoch();
    let started = Instant::now();
    let res = agent
        .session_prompt(SessionPromptParams {
            session_id: new_res.session_id.clone(),
            prompt,
        })
        .await
        .unwrap();
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(res.stop_reason, "end_turn");
    // Outbound message order: extract the attachment file names in the
    // order they appear in the chat.stream body (random prefixes stripped).
    let bodies = backend.stream_bodies.lock().await;
    let body_text = bodies
        .iter()
        .map(|b| b.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    let mut order: Vec<String> = Vec::new();
    for i in 0..count {
        let needle = format!("attach{i}.bin");
        let pos = body_text.find(&needle).unwrap_or(usize::MAX);
        order.push(format!("{pos:020}:{needle}"));
    }
    order.sort();
    let order: Vec<String> = order
        .iter()
        .map(|s| s.split(':').nth(1).unwrap().to_string())
        .collect();
    json!({
        "scenario": name,
        "ms": ms,
        "max_concurrency": backend.uploads.max(),
        "starts": backend.uploads.starts_json(),
        "checksum": checksum(&order.join(",")),
        "output": order.join(","),
    })
}

async fn scenario_structured(root: &Path) -> Value {
    let backend = BenchBackend::new(root, Duration::from_millis(300));
    let dl_dir = root.join("structured-dl");
    let mut resources: Vec<Value> = Vec::new();
    resources.push(json!({ "remote_path": "workspace/a/report.png", "name": "report.png" }));
    for i in 0..18 {
        resources.push(json!({
            "remote_path": format!("workspace/dir{i}/file{i}.png"),
            "name": format!("file{i}.png"),
        }));
    }
    resources.push(json!({ "remote_path": "workspace/b/report.png", "name": "report.png" }));
    backend.downloads.reset_epoch();
    let started = Instant::now();
    let entries = auto_download_resources(
        &(Arc::clone(&backend) as Arc<dyn MuseBackend>),
        &resources,
        &dl_dir,
        &HashSet::new(),
    )
    .await;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut lines: Vec<String> = Vec::new();
    for entry in &entries {
        let remote = entry
            .get("remote_path")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let downloaded = entry
            .get("downloaded")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let local = entry
            .get("local_path")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let leaf = Path::new(local)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("");
        let content = if local.is_empty() {
            String::new()
        } else {
            std::fs::read_to_string(local).unwrap_or_default()
        };
        lines.push(format!("{remote}|{downloaded}|{leaf}|{content}"));
    }
    json!({
        "scenario": "structured",
        "ms": ms,
        "max_concurrency": backend.downloads.max(),
        "starts": backend.downloads.starts_json(),
        "checksum": checksum(&lines.join("\n")),
        "output": lines.join("\n"),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark; run scripts/10wh/parallel-media.py"]
async fn parallel_media_bench() {
    let scenario =
        std::env::var("MUSED_PARALLEL_MEDIA_SCENARIO").unwrap_or_else(|_| "inline".to_string());
    let root = bench_root();
    let result = match scenario.as_str() {
        "inline" => scenario_inline(&root, 8, "inline").await,
        "inline2" => scenario_inline(&root, 2, "inline2").await,
        "attachments" => scenario_attachments(&root, 5, "attachments").await,
        "attachments2" => scenario_attachments(&root, 2, "attachments2").await,
        "structured" => scenario_structured(&root).await,
        other => panic!("unknown scenario {other}"),
    };
    println!("BENCH_JSON {}", serde_json::to_string(&result).unwrap());
}
