//! Ignored release bench harness for queued-prompt prep overlap,
//! driven by `scripts/10wh/queued-prep-r7.py`.
//!
//! Uses only the public agent API present at base ec917cb, so the same
//! file builds the before binary (base + harness) and the after binary
//! (fix + harness). Fake backend/sink only, fresh temp tree per run:
//! no live account, network, or real config/data is touched.
//!
//! Scenario shape (both): an active turn holds the session turn gate
//! for `MUSED_QUEUED_PREP_BENCH_ACTIVE_MS` (default 1000ms) while a
//! second prompt queues behind it. The metric is gate->dispatch: from
//! the active turn's completion event being delivered to the queued
//! prompt's `chat.stream` dispatch. Before the fix all queued prep
//! (base64 decode + attachment upload, `$skill` expansion, preamble
//! assembly) runs after the gate opens; after the fix the pure prep
//! overlaps the active turn.
//!
//! - `typical_text`: queued prompt is one text block mentioning a
//!   workspace `$skill` (dollar expansion, no attachments).
//! - `extreme_attachments`: queued prompt interleaves text with 3
//!   image attachments; each fake upload sleeps
//!   `MUSED_QUEUED_PREP_BENCH_UPLOAD_MS` (default 200ms/file).
//!
//! The fake upload returns a deterministic remote path derived from
//! the uploaded bytes, and dispatched messages are normalized for the
//! temp workspace path before hashing, so message hashes and call
//! counts must be identical before/after and across reps.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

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
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

#[derive(Clone)]
struct CallRec {
    method: String,
    start: Instant,
    message: Option<String>,
}

fn fnv1a_hex(input: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in input {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

struct FakeEventStream {
    events: VecDeque<Value>,
    completed_at: Arc<Mutex<Option<Instant>>>,
}

#[async_trait]
impl MuseEventStream for FakeEventStream {
    async fn next_event(
        &mut self,
        timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        loop {
            match self.events.pop_front() {
                Some(ev) => {
                    if let Some(ms) = ev.get("_hold_ms").and_then(|v| v.as_u64()) {
                        let wait = Duration::from_millis(ms);
                        if wait > timeout {
                            let rem = (wait - timeout).as_millis() as u64;
                            self.events.push_front(json!({ "_hold_ms": rem }));
                            tokio::time::sleep(timeout).await;
                            return Ok(SubscriptionNext::Timeout);
                        }
                        tokio::time::sleep(wait).await;
                        continue;
                    }
                    if ev.get("event_name").and_then(|v| v.as_str()) == Some("task.status") {
                        let mut slot = self.completed_at.lock().await;
                        if slot.is_none() {
                            *slot = Some(Instant::now());
                        }
                    }
                    return Ok(SubscriptionNext::Item(ev));
                }
                None => return Ok(SubscriptionNext::Eof),
            }
        }
    }

    async fn close(&mut self) {}
}

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    calls: Mutex<Vec<CallRec>>,
    turn_streams: Mutex<VecDeque<VecDeque<Value>>>,
    upload_delay_ms: AtomicU64,
    completed_at: Arc<Mutex<Option<Instant>>>,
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
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            calls: Mutex::new(Vec::new()),
            turn_streams: Mutex::new(VecDeque::new()),
            upload_delay_ms: AtomicU64::new(0),
            completed_at: Arc::new(Mutex::new(None)),
        })
    }

    async fn record(&self, method: &str, message: Option<String>) {
        self.calls.lock().await.push(CallRec {
            method: method.to_string(),
            start: Instant::now(),
            message,
        });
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
        self.record(method, None).await;
        Ok(match method {
            "session.start" => json!({
                "session": { "session_id": "muse-sess-1", "title": "New Chat" }
            }),
            "model.get" => json!({
                "selected_model": "muse-pro",
                "display_name": "Muse Pro",
                "context_window_tokens": 200000,
                "available_models": [
                    { "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 }
                ]
            }),
            "config.get" => {
                json!({ "llm": { "reasoning": { "root_agent": { "effort": "medium" } } } })
            }
            "chat.history" => json!({ "chat_events": [] }),
            "egress.approvals" => json!({ "approvals": [] }),
            "sessions.get" => json!({ "title": "New Chat" }),
            _ => json!({ "ok": true }),
        })
    }

    async fn open_stream(
        &self,
        method: &str,
        body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        let message = body
            .and_then(|b| b.get("message"))
            .and_then(|v| v.as_str())
            .map(str::to_string);
        self.record(method, message).await;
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
        Ok(Box::new(FakeEventStream {
            events,
            completed_at: Arc::clone(&self.completed_at),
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
        self.record("upload_file", None).await;
        Ok(json!({ "remote_path": remote_path.unwrap_or("workspace/uploads/file.txt") }))
    }

    async fn upload_bytes(
        &self,
        raw: &[u8],
        filename: &str,
        _remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        self.record("upload_bytes", None).await;
        let delay_ms = self.upload_delay_ms.load(Ordering::SeqCst);
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        // Deterministic remote path (the requested path carries a random
        // suffix) so rendered messages hash identically across runs.
        Ok(json!({
            "remote_path": format!("workspace/uploads/{filename}-{}", fnv1a_hex(raw)),
            "size_bytes": raw.len(),
        }))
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

fn turn_events(seq: i64, text: &str, hold_ms: u64) -> VecDeque<Value> {
    let mut events = VecDeque::new();
    events.push_back(json!({
        "seq": seq,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-sess-1", "message_id": format!("m{seq}"), "delta": text }
    }));
    if hold_ms > 0 {
        events.push_back(json!({ "_hold_ms": hold_ms }));
    }
    events.push_back(json!({
        "seq": seq + 1,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    }));
    events
}

#[tokio::test]
#[ignore]
async fn queued_prep_bench() {
    let scenario = std::env::var("MUSED_QUEUED_PREP_BENCH_SCENARIO")
        .unwrap_or_else(|_| "extreme_attachments".into());
    let active_ms: u64 = std::env::var("MUSED_QUEUED_PREP_BENCH_ACTIVE_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let upload_ms: u64 = std::env::var("MUSED_QUEUED_PREP_BENCH_UPLOAD_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);

    let tmp = TempDir::new().unwrap();
    let workspace = tmp.path().join("project");
    let skill_dir = workspace.join(".agents").join("skills").join("repo-guide");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: repo-guide\ndescription: Project architecture rules.\n---\nAlways run cargo test.\n",
    )
    .unwrap();
    fs::write(workspace.join("AGENTS.md"), "Bench workspace rules.\n").unwrap();

    let backend = FakeBackend::new(&tmp);
    backend.upload_delay_ms.store(upload_ms, Ordering::SeqCst);
    {
        let mut streams = backend.turn_streams.lock().await;
        streams.push_back(turn_events(1, "active working", active_ms));
        streams.push_back(turn_events(3, "queued done", 0));
    }
    let mut agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(FakeSink) as Arc<dyn AcpClientSink>,
        Some(AcpMode::FullAuto),
    );
    agent.egress_poll_interval = Duration::from_secs(5);
    agent.history_poll_interval = Duration::from_secs(5);
    agent.turn_timeout = Duration::from_secs(30);
    let agent = Arc::new(agent);

    let sess = agent
        .session_new(SessionNewParams {
            cwd: workspace.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let session_id = sess.session_id.clone();

    let queued_prompt: Vec<Value> = match scenario.as_str() {
        "typical_text" => vec![json!({
            "type": "text",
            "text": "queued text $repo-guide please"
        })],
        "extreme_attachments" => vec![
            json!({ "type": "text", "text": "queued attachments $repo-guide" }),
            json!({ "type": "image", "mimeType": "image/png", "data": "aGVsbG8x" }),
            json!({ "type": "text", "text": "middle text" }),
            json!({ "type": "image", "mimeType": "image/png", "data": "aGVsbG8y" }),
            json!({ "type": "image", "mimeType": "image/png", "data": "aGVsbG8z" }),
        ],
        other => panic!("unknown MUSED_QUEUED_PREP_BENCH_SCENARIO {other:?}"),
    };

    let active_agent = Arc::clone(&agent);
    let active_sid = session_id.clone();
    let active = tokio::spawn(async move {
        active_agent
            .session_prompt(SessionPromptParams {
                session_id: active_sid,
                prompt: vec![json!({ "type": "text", "text": "active prompt" })],
            })
            .await
    });

    // Queue the second prompt only once the active turn has dispatched
    // and is holding the gate.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let dispatched = backend
            .calls
            .lock()
            .await
            .iter()
            .any(|c| c.method == "chat.stream");
        if dispatched {
            break;
        }
        assert!(Instant::now() < deadline, "active turn never dispatched");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }

    let queued_started = Instant::now();
    let queued_agent = Arc::clone(&agent);
    let queued = tokio::spawn(async move {
        queued_agent
            .session_prompt(SessionPromptParams {
                session_id,
                prompt: queued_prompt,
            })
            .await
    });

    let mut errors = 0usize;
    match active.await {
        Ok(Ok(res)) if res.stop_reason == "end_turn" => {}
        _ => errors += 1,
    }
    match queued.await {
        Ok(Ok(res)) if res.stop_reason == "end_turn" => {}
        _ => errors += 1,
    }
    let queued_total_ms = queued_started.elapsed().as_secs_f64() * 1000.0;

    let calls = backend.calls.lock().await.clone();
    let streams: Vec<&CallRec> = calls.iter().filter(|c| c.method == "chat.stream").collect();
    let uploads: Vec<&CallRec> = calls
        .iter()
        .filter(|c| c.method == "upload_bytes")
        .collect();
    let completed_at = backend
        .completed_at
        .lock()
        .await
        .expect("active completion event delivered");
    assert_eq!(streams.len(), 2, "expected active + queued dispatch");
    let gate_to_dispatch_ms = streams[1].start.duration_since(completed_at).as_secs_f64() * 1000.0;
    let first_upload_rel_ms = uploads.first().map(|u| {
        if u.start >= completed_at {
            u.start.duration_since(completed_at).as_secs_f64() * 1000.0
        } else {
            -(completed_at.duration_since(u.start).as_secs_f64() * 1000.0)
        }
    });

    let tmp_str = tmp.path().display().to_string();
    let tmp_name = tmp
        .path()
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut counts = BTreeMap::new();
    for method in ["chat.stream", "upload_bytes", "chat.history"] {
        counts.insert(method, calls.iter().filter(|c| c.method == method).count());
    }
    let messages: Vec<String> = streams
        .iter()
        .map(|c| {
            c.message
                .clone()
                .unwrap_or_default()
                .replace(&tmp_str, "<TMP>")
                .replace(&tmp_name, "<TMPNAME>")
        })
        .collect();
    let message_hash = fnv1a_hex(messages.join("\n--turn--\n").as_bytes());
    let queued_hash = fnv1a_hex(messages[1].as_bytes());

    println!(
        "QUEUED_PREP_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "active_ms": active_ms,
            "upload_ms": upload_ms,
            "gate_to_dispatch_ms": gate_to_dispatch_ms,
            "queued_total_ms": queued_total_ms,
            "first_upload_rel_ms": first_upload_rel_ms,
            "message_hash": message_hash,
            "queued_hash": queued_hash,
            "counts": counts,
            "errors": errors,
        })
    );
    agent.shutdown().await;
    assert_eq!(errors, 0);
}
