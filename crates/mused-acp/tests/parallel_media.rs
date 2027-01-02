//! Bounded-parallel media transfer tests: inline VM-link downloads,
//! structured auto-downloads, prompt attachments, and the shared upload
//! helper. Fake backend only; no account, network, or real files outside
//! temp dirs.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::{Mutex, Semaphore};

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::PermissionRequester;
use mused_acp::protocol::{SessionNewParams, SessionPromptParams, SessionUpdate};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{
    auto_download_resources, upload_media_bounded, AcpClientSink, MediaUpload, MuseBackend,
    MuseEventStream, VmImageStreamFilter,
};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::media::find_downloaded_file_for_remote;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

#[derive(Default)]
struct Counters {
    current: AtomicUsize,
    max: AtomicUsize,
    calls: StdMutex<Vec<String>>,
}

impl Counters {
    fn enter(&self, label: &str) {
        let now = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.max.fetch_max(now, Ordering::SeqCst);
        self.calls.lock().unwrap().push(label.to_string());
    }
    fn exit(&self) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
    fn max(&self) -> usize {
        self.max.load(Ordering::SeqCst)
    }
    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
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
        Ok(match self.events.pop_front() {
            Some(ev) => SubscriptionNext::Item(ev),
            None => SubscriptionNext::Eof,
        })
    }
    async fn close(&mut self) {}
}

struct FakeSink;

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, _session_id: &str, _update: SessionUpdate) {}
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

#[derive(Default)]
struct FakeConfig {
    download_delay: Duration,
    download_delays: HashMap<String, Duration>,
    fail_downloads: HashSet<String>,
    upload_delay: Duration,
    upload_delays: HashMap<String, Duration>,
    fail_uploads: HashSet<String>,
}

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    config: StdMutex<FakeConfig>,
    downloads: Counters,
    uploads: Counters,
    stream_events: Mutex<VecDeque<Value>>,
    stream_bodies: Mutex<Vec<Value>>,
}

impl FakeBackend {
    fn new(root: &Path) -> Arc<Self> {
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
            config: StdMutex::new(FakeConfig::default()),
            downloads: Counters::default(),
            uploads: Counters::default(),
            stream_events: Mutex::new(VecDeque::new()),
            stream_bodies: Mutex::new(Vec::new()),
        })
    }

    fn configure(&self, f: impl FnOnce(&mut FakeConfig)) {
        f(&mut self.config.lock().unwrap());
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
        Ok(match method {
            "session.start" => json!({
                "session": { "session_id": "muse-sess-1", "title": "Test" }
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
        Ok(Box::new(FakeEventStream { events }))
    }

    async fn download_raw(
        &self,
        remote_path: &str,
        dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        self.downloads.enter(remote_path);
        let (delay, fail) = {
            let cfg = self.config.lock().unwrap();
            (
                cfg.download_delays
                    .get(remote_path)
                    .copied()
                    .unwrap_or(cfg.download_delay),
                cfg.fail_downloads.contains(remote_path),
            )
        };
        tokio::time::sleep(delay).await;
        let result = if fail {
            Err(MusedError::Validation(format!("boom:{remote_path}")))
        } else {
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(dest, remote_path)?;
            Ok(remote_path.len() as u64)
        };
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
        let (delay, fail) = {
            let cfg = self.config.lock().unwrap();
            (
                cfg.upload_delays
                    .get(filename)
                    .copied()
                    .unwrap_or(cfg.upload_delay),
                cfg.fail_uploads.contains(filename),
            )
        };
        tokio::time::sleep(delay).await;
        self.uploads.exit();
        if fail {
            return Err(MusedError::Validation(format!("boom:{filename}")));
        }
        Ok(json!({
            "remote_path": remote_path.unwrap_or(filename),
            "size_bytes": raw.len(),
        }))
    }

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError> {
        Ok(UsageInfo {
            plan_name: Some("Test".into()),
            subscription_type: None,
            tier: json!("test"),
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
        Some("vm-test".into())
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

fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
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

async fn make_agent(backend: &Arc<FakeBackend>, root: &Path) -> (MuseACPAgent, String) {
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
        Arc::clone(backend) as Arc<dyn MuseBackend>,
        Arc::new(FakeSink),
        Some(AcpMode::FullAuto),
    );
    let ws = root.join("project");
    std::fs::create_dir_all(&ws).unwrap();
    let res = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    (agent, res.session_id)
}

fn attachment_prompt(count: usize) -> Vec<Value> {
    let mut prompt = vec![json!({ "type": "text", "text": "see attached" })];
    for i in 0..count {
        prompt.push(json!({
            "type": "resource",
            "resource": {
                "uri": format!("file:///test/attach{i}.bin"),
                "blob": base64_encode(format!("payload-{i}").as_bytes()),
            }
        }));
    }
    prompt
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_dedupes_duplicate_links_and_preserves_order() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| c.download_delay = Duration::from_millis(50));
    let dl = tmp.path().join("dl");
    let mut filter = VmImageStreamFilter::new(dl.clone());
    let out = filter
        .feed(
            "a ![one](sandbox://workspace/shots/x.png) b ![two](sandbox://workspace/shots/y.png) c ![one-again](sandbox://workspace/shots/x.png) d",
            &(Arc::clone(&backend) as Arc<dyn MuseBackend>),
        )
        .await;
    let calls = backend.downloads.calls();
    assert_eq!(calls.len(), 2, "duplicate remote downloads once: {calls:?}");
    let x = dl.join("x.png").canonicalize().unwrap();
    let y = dl.join("y.png").canonicalize().unwrap();
    assert_eq!(
        out,
        format!(
            "a ![one]({}) b ![two]({}) c ![one-again]({}) d",
            x.display(),
            y.display(),
            x.display()
        )
    );
    assert_eq!(backend.downloads.max(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_failure_note_keeps_position_and_text() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| {
        c.download_delay = Duration::from_millis(30);
        c.fail_downloads.insert("workspace/shots/bad.png".into());
    });
    let dl = tmp.path().join("dl");
    let mut filter = VmImageStreamFilter::new(dl.clone());
    let out = filter
        .feed(
            "before ![bad](sandbox://workspace/shots/bad.png) middle ![ok](sandbox://workspace/shots/ok.png) after",
            &(Arc::clone(&backend) as Arc<dyn MuseBackend>),
        )
        .await;
    let ok = dl.join("ok.png").canonicalize().unwrap();
    assert_eq!(
        out,
        format!(
            "before `bad` (`workspace/shots/bad.png` \u{2014} not downloaded: boom:workspace/shots/bad.png) middle ![ok]({}) after",
            ok.display()
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_split_link_joins_completing_chunk_batch() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| c.download_delay = Duration::from_millis(60));
    let dl = tmp.path().join("dl");
    let mut filter = VmImageStreamFilter::new(dl.clone());
    let dyn_backend = Arc::clone(&backend) as Arc<dyn MuseBackend>;
    let first = filter
        .feed("![a](sandbox://workspace/sh", &dyn_backend)
        .await;
    assert_eq!(first, "");
    assert!(
        backend.downloads.calls().is_empty(),
        "no premature download"
    );
    let out = filter
        .feed(
            "ots/a.png) mid ![b](sandbox://workspace/shots/b.png) end",
            &dyn_backend,
        )
        .await;
    let a = dl.join("a.png").canonicalize().unwrap();
    let b = dl.join("b.png").canonicalize().unwrap();
    assert_eq!(
        out,
        format!("![a]({}) mid ![b]({}) end", a.display(), b.display())
    );
    assert_eq!(
        backend.downloads.max(),
        2,
        "split link overlaps its sibling"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_order_survives_completion_order() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| {
        c.download_delays
            .insert("workspace/slow.png".into(), Duration::from_millis(150));
        c.download_delays
            .insert("workspace/fast.png".into(), Duration::from_millis(10));
    });
    let dl = tmp.path().join("dl");
    let mut filter = VmImageStreamFilter::new(dl.clone());
    let out = filter
        .feed(
            "![slow](sandbox://workspace/slow.png) then ![fast](sandbox://workspace/fast.png)",
            &(Arc::clone(&backend) as Arc<dyn MuseBackend>),
        )
        .await;
    assert!(
        out.find("slow.png").unwrap() < out.find("fast.png").unwrap(),
        "{out}"
    );
    assert_eq!(backend.downloads.max(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_downloads_bounded_at_thirty_two() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| c.download_delay = Duration::from_millis(60));
    let dl = tmp.path().join("dl");
    let mut filter = VmImageStreamFilter::new(dl);
    let chunk: String = (0..40)
        .map(|i| format!("![i{i}](sandbox://workspace/img{i}.png) "))
        .collect();
    let out = filter
        .feed(&chunk, &(Arc::clone(&backend) as Arc<dyn MuseBackend>))
        .await;
    assert_eq!(backend.downloads.calls().len(), 40);
    assert!(
        backend.downloads.max() <= 32,
        "max {}",
        backend.downloads.max()
    );
    assert!(
        backend.downloads.max() > 8,
        "max {}",
        backend.downloads.max()
    );
    for i in 0..40 {
        assert!(out.contains(&format!("img{i}.png")), "{out}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn structured_single_wave_with_deterministic_collision_leaves() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| c.download_delay = Duration::from_millis(40));
    let dl: PathBuf = tmp.path().join("dl");
    let mut resources = vec![
        json!({ "remote_path": "workspace/a/report.png" }),
        json!({ "remote_path": "workspace/b/report.png" }),
        json!({ "remote_path": "workspace/c/report-2.png" }),
        // Over-limit skip must not consume a leaf name.
        json!({ "remote_path": "workspace/d/report.png", "size_bytes": u64::MAX }),
        json!({ "remote_path": "workspace/e/report.png" }),
    ];
    for i in 0..15 {
        resources.push(json!({ "remote_path": format!("workspace/dir{i}/file{i}.png") }));
    }
    let entries = auto_download_resources(
        &(Arc::clone(&backend) as Arc<dyn MuseBackend>),
        &resources,
        &dl,
        &HashSet::new(),
    )
    .await;
    assert_eq!(entries.len(), 20);
    // 19 attempted downloads (one over-limit skip) must overlap in a
    // single wave: the old bound of 8 forced three waves and tripled
    // wall time for a 20-file reply. Bound is 32, so all 19 start
    // before any 40ms download finishes.
    assert_eq!(
        backend.downloads.max(),
        19,
        "max {}",
        backend.downloads.max()
    );
    // Entry order preserved.
    for (entry, res) in entries.iter().zip(&resources) {
        assert_eq!(entry["remote_path"], res["remote_path"]);
    }
    let leaf = |idx: usize| {
        Path::new(entries[idx]["local_path"].as_str().unwrap())
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string()
    };
    assert_eq!(leaf(0), "report.png");
    assert_eq!(leaf(1), "report-2.png");
    assert_eq!(leaf(2), "report-2-2.png");
    assert_eq!(entries[3]["downloaded"], json!(false));
    assert!(entries[3].get("skipped").is_some());
    assert_eq!(leaf(4), "report-3.png");
    // Collision contents intact, each file holds its own remote path.
    for idx in [0usize, 1, 2, 4] {
        let local = entries[idx]["local_path"].as_str().unwrap();
        assert_eq!(
            std::fs::read_to_string(local).unwrap(),
            entries[idx]["remote_path"].as_str().unwrap()
        );
    }
    // Non-colliding names unchanged.
    assert_eq!(leaf(5), "file0.png");
    assert_eq!(leaf(19), "file14.png");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn structured_collision_replay_lookup_by_remote() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    let root = tmp.path().join("downloads");
    let bucket = root.join("2027-01-02").join("muse-ses");
    let backend_dyn = Arc::clone(&backend) as Arc<dyn MuseBackend>;
    let lookup =
        |remote: &str| find_downloaded_file_for_remote(&root, "muse-sess-1", remote, "report.png");

    // Two same-leaf resources in one structured batch.
    let entries = auto_download_resources(
        &backend_dyn,
        &[
            json!({ "remote_path": "workspace/a/report.png" }),
            json!({ "remote_path": "workspace/b/report.png" }),
        ],
        &bucket,
        &HashSet::new(),
    )
    .await;
    assert_eq!(entries[0]["downloaded"], json!(true));
    assert_eq!(entries[1]["downloaded"], json!(true));

    // Reopen/replay lookup by remote: report-2.png links its own
    // resource and does not steal (or get stolen by) report.png.
    let a = lookup("workspace/a/report.png").expect("a copy");
    let b = lookup("workspace/b/report.png").expect("b copy");
    assert_eq!(a, bucket.join("report.png"));
    assert_eq!(b, bucket.join("report-2.png"));
    assert_eq!(
        std::fs::read_to_string(&a).unwrap(),
        "workspace/a/report.png"
    );
    assert_eq!(
        std::fs::read_to_string(&b).unwrap(),
        "workspace/b/report.png"
    );

    // A later batch in the same bucket: a new same-leaf remote gets
    // the next suffix instead of overwriting a sibling, and
    // re-downloading a recorded remote reuses its own leaf.
    let entries = auto_download_resources(
        &backend_dyn,
        &[
            json!({ "remote_path": "workspace/c/report.png" }),
            json!({ "remote_path": "workspace/a/report.png" }),
        ],
        &bucket,
        &HashSet::new(),
    )
    .await;
    let leaf = |idx: usize| {
        Path::new(entries[idx]["local_path"].as_str().unwrap())
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .to_string()
    };
    assert_eq!(leaf(0), "report-3.png");
    assert_eq!(leaf(1), "report.png");
    for (remote, name) in [
        ("workspace/a/report.png", "report.png"),
        ("workspace/b/report.png", "report-2.png"),
        ("workspace/c/report.png", "report-3.png"),
    ] {
        let copy = lookup(remote).expect("recorded copy");
        assert_eq!(copy, bucket.join(name));
        assert_eq!(std::fs::read_to_string(&copy).unwrap(), remote);
    }

    // Recorded copy deleted: lookup must not steal the plain-leaf
    // sibling, while the sibling still resolves.
    std::fs::remove_file(bucket.join("report-2.png")).unwrap();
    assert_eq!(lookup("workspace/b/report.png"), None);
    assert_eq!(
        lookup("workspace/a/report.png"),
        Some(bucket.join("report.png"))
    );

    // Legacy download with no index entry still resolves by leaf.
    let legacy_bucket = root.join("2027-01-01").join("other-se");
    std::fs::create_dir_all(&legacy_bucket).unwrap();
    std::fs::write(legacy_bucket.join("legacy.png"), "legacy").unwrap();
    assert_eq!(
        find_downloaded_file_for_remote(
            &root,
            "other-sess",
            "workspace/x/legacy.png",
            "legacy.png",
        ),
        Some(legacy_bucket.join("legacy.png"))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prompt_attachments_ordered_bounded_and_uploaded_once() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| {
        // Later attachments finish first; outbound order must not follow.
        for i in 0..6 {
            c.upload_delays.insert(
                format!("attach{i}.bin"),
                Duration::from_millis(120 - i as u64 * 15),
            );
        }
    });
    let (agent, session_id) = make_agent(&backend, tmp.path()).await;
    let res = agent
        .session_prompt(SessionPromptParams {
            session_id,
            prompt: attachment_prompt(6),
        })
        .await
        .unwrap();
    assert_eq!(res.stop_reason, "end_turn");
    assert!(backend.uploads.max() <= 8, "max {}", backend.uploads.max());
    assert!(backend.uploads.max() > 4, "max {}", backend.uploads.max());
    let mut calls = backend.uploads.calls();
    calls.sort();
    assert_eq!(
        calls,
        (0..6).map(|i| format!("attach{i}.bin")).collect::<Vec<_>>(),
        "each file uploaded exactly once at this layer"
    );
    let bodies = backend.stream_bodies.lock().await;
    let body_text = bodies
        .iter()
        .map(|b| b.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    let positions: Vec<usize> = (0..6)
        .map(|i| body_text.find(&format!("attach{i}.bin")).unwrap())
        .collect();
    assert!(
        positions.windows(2).all(|w| w[0] < w[1]),
        "outbound attachment order preserved: {positions:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prompt_attachment_failure_skips_queued_uploads() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| {
        c.fail_uploads.insert("attach0.bin".into());
        c.upload_delays
            .insert("attach0.bin".into(), Duration::from_millis(10));
        for i in 1..8 {
            c.upload_delays
                .insert(format!("attach{i}.bin"), Duration::from_millis(200));
        }
        for i in 8..12 {
            c.upload_delays
                .insert(format!("attach{i}.bin"), Duration::from_millis(10));
        }
    });
    let (agent, session_id) = make_agent(&backend, tmp.path()).await;
    let err = agent
        .session_prompt(SessionPromptParams {
            session_id,
            prompt: attachment_prompt(12),
        })
        .await
        .expect_err("failing attachment must fail the prompt");
    assert!(
        format!("{err:?}").contains("boom:attach0.bin"),
        "first error in attachment order: {err:?}"
    );
    let mut calls = backend.uploads.calls();
    calls.sort();
    assert_eq!(
        calls,
        (0..8).map(|i| format!("attach{i}.bin")).collect::<Vec<_>>(),
        "in-flight uploads complete, queued attach8..attach11 never start"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_helper_attempts_each_file_once_without_fail_fast() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| {
        c.upload_delay = Duration::from_millis(30);
        c.fail_uploads.insert("b.bin".into());
    });
    let uploads = ["a.bin", "b.bin", "c.bin"]
        .into_iter()
        .map(|name| MediaUpload {
            raw: vec![1, 2, 3],
            filename: name.to_string(),
            remote_path: format!("workspace/uploads/{name}"),
        })
        .collect();
    let results = upload_media_bounded(
        &(Arc::clone(&backend) as Arc<dyn MuseBackend>),
        uploads,
        Arc::new(Semaphore::new(4)),
        false,
    )
    .await;
    assert_eq!(results.len(), 3);
    assert!(matches!(&results[0], Some(Ok(_))));
    assert!(matches!(&results[1], Some(Err(_))));
    assert!(matches!(&results[2], Some(Ok(_))));
    let mut calls = backend.uploads.calls();
    calls.sort();
    assert_eq!(calls, vec!["a.bin", "b.bin", "c.bin"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prompt_attachment_invalid_later_base64_uploads_nothing() {
    // Preflight: every attachment is decoded before any upload starts,
    // so a malformed later block cannot leave earlier files uploaded.
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    let (agent, session_id) = make_agent(&backend, tmp.path()).await;
    let prompt = vec![
        json!({ "type": "text", "text": "see attached" }),
        json!({
            "type": "resource",
            "resource": {
                "uri": "file:///test/attach0.bin",
                "blob": base64_encode(b"payload-0"),
            }
        }),
        json!({
            "type": "resource",
            "resource": {
                "uri": "file:///test/attach1.bin",
                "blob": "!!!not-base64!!!",
            }
        }),
    ];
    let err = agent
        .session_prompt(SessionPromptParams { session_id, prompt })
        .await
        .expect_err("invalid base64 must fail the prompt");
    assert!(
        format!("{err:?}").contains("invalid base64"),
        "decode error surfaces: {err:?}"
    );
    assert_eq!(
        backend.uploads.calls(),
        Vec::<String>::new(),
        "preflight decode failure must precede every upload"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prompt_attachment_error_is_first_in_order_and_orphans_bounded() {
    // attach1 fails first in time (10ms), attach0 fails later (150ms).
    // The reported error must still be attach0's (first in attachment
    // order, deterministic), queued uploads must never start after the
    // first recorded failure, and total started uploads (the orphan
    // bound, since the backend trait has no remote delete) must stay
    // within the upload semaphore bound of 8 out of 16 attachments.
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    backend.configure(|c| {
        c.fail_uploads.insert("attach0.bin".into());
        c.fail_uploads.insert("attach1.bin".into());
        c.upload_delays
            .insert("attach0.bin".into(), Duration::from_millis(150));
        c.upload_delays
            .insert("attach1.bin".into(), Duration::from_millis(10));
        for i in 2..16 {
            c.upload_delays
                .insert(format!("attach{i}.bin"), Duration::from_millis(200));
        }
    });
    let (agent, session_id) = make_agent(&backend, tmp.path()).await;
    let err = agent
        .session_prompt(SessionPromptParams {
            session_id,
            prompt: attachment_prompt(16),
        })
        .await
        .expect_err("failing attachments must fail the prompt");
    assert!(
        format!("{err:?}").contains("boom:attach0.bin"),
        "first error in attachment order, not first in time: {err:?}"
    );
    let calls = backend.uploads.calls();
    assert!(
        calls.len() <= 8,
        "started uploads {calls:?} exceed the in-flight bound of 8"
    );
    for queued in 8..16 {
        assert!(
            !calls.contains(&format!("attach{queued}.bin")),
            "queued attach{queued} started after a recorded failure: {calls:?}"
        );
    }
}

/// Feed `chunks` through a fresh filter in a fresh download dir and
/// return the concatenated output (including flush) with the download
/// dir normalized away, so split and whole runs compare byte-for-byte.
async fn run_image_filter(
    backend: &Arc<FakeBackend>,
    root: &Path,
    run: usize,
    chunks: &[&str],
) -> String {
    let dl = root.join(format!("dl-{run}"));
    let mut filter = VmImageStreamFilter::new(dl.clone());
    let dyn_backend = Arc::clone(backend) as Arc<dyn MuseBackend>;
    let mut out = String::new();
    for chunk in chunks {
        out.push_str(&filter.feed(chunk, &dyn_backend).await);
    }
    out.push_str(&filter.flush());
    let canonical = dl.canonicalize().unwrap_or_else(|_| dl.clone());
    out.replace(&canonical.display().to_string(), "<DL>")
        .replace(&dl.display().to_string(), "<DL>")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_split_links_identical_at_every_split() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    let texts = [
        "hello ![alt](https://example.com/x.png) world",
        "[note: ![img](sandbox://workspace/a/b.png)] end",
        "a [b\nc](sandbox://workspace/x.png) d",
        "![a](sandbox://workspace/shots/x.png) mid [b](workspace/y.txt) end",
        "trailing !",
        "trailing [alt]",
        "trailing [alt](",
        "trailing ![alt](sandbox://workspace/unfinished",
        "nested [[inner](https://example.com) outer",
        "bang!not image ![x](sandbox://workspace/i.png)! done",
        "[a](target\n[b](sandbox://workspace/z.png) tail",
        "h\u{e9}llo ![\u{fc}](sandbox://workspace/u.png) w\u{f6}rld [x](<sandbox://workspace/angle.png>)",
        "no links at all, just prose! Really [yes] (maybe).",
        "![a](sandbox://workspace/dup.png) ![b](sandbox://workspace/dup.png)",
    ];
    let mut run = 0usize;
    for text in texts {
        let whole = run_image_filter(&backend, tmp.path(), run, &[text]).await;
        run += 1;
        // Char-by-char deltas.
        let chars: Vec<String> = text.chars().map(|c| c.to_string()).collect();
        let char_refs: Vec<&str> = chars.iter().map(|s| s.as_str()).collect();
        let by_char = run_image_filter(&backend, tmp.path(), run, &char_refs).await;
        run += 1;
        assert_eq!(by_char, whole, "char-by-char differs for {text:?}");
        // Every two-chunk split at a char boundary.
        for (idx, _) in text.char_indices().skip(1) {
            let split =
                run_image_filter(&backend, tmp.path(), run, &[&text[..idx], &text[idx..]]).await;
            run += 1;
            assert_eq!(split, whole, "split at {idx} differs for {text:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_long_held_token_identical_when_chunked() {
    let tmp = TempDir::new().unwrap();
    let backend = FakeBackend::new(tmp.path());
    // Long held alt, long held target, and a wall of brackets: no cap on
    // the held token, and chunked output must match the whole feed.
    let long_alt = format!("pre [{}](https://example.com) post", "a".repeat(100_000));
    let long_target = format!(
        "pre [x](sandbox://workspace/{}.png) post",
        "b".repeat(100_000)
    );
    let brackets = "[".repeat(50_000);
    let mut run = 0usize;
    for text in [&long_alt, &long_target, &brackets] {
        let whole = run_image_filter(&backend, tmp.path(), run, &[text]).await;
        run += 1;
        let chunks: Vec<&str> = text
            .as_bytes()
            .chunks(1024)
            .map(|c| std::str::from_utf8(c).unwrap())
            .collect();
        let chunked = run_image_filter(&backend, tmp.path(), run, &chunks).await;
        run += 1;
        assert_eq!(
            chunked,
            whole,
            "chunked long token differs ({} bytes)",
            text.len()
        );
    }
}
