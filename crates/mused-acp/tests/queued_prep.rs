//! Queued-prompt prep overlap: pure prep (attachment decode/upload,
//! dollar expansion, preamble assembly) runs pre-gate behind the
//! active turn; slash execution, pending skill/fork consumption, and
//! preamble-hash mutation stay post-gate. Fake backend/sink only.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::PermissionRequester;
use mused_acp::protocol::{
    SessionNewParams, SessionPromptParams, SessionSteeringParams, SessionUpdate,
};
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
    upload_fail: AtomicBool,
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
            upload_fail: AtomicBool::new(false),
            completed_at: Arc::new(Mutex::new(None)),
        })
    }

    async fn record(&self, method: &str, message: Option<String>) {
        self.calls.lock().await.push(CallRec {
            method: method.to_string(),
            message,
        });
    }

    async fn count(&self, method: &str) -> usize {
        self.calls
            .lock()
            .await
            .iter()
            .filter(|c| c.method == method)
            .count()
    }

    async fn stream_messages(&self) -> Vec<String> {
        self.calls
            .lock()
            .await
            .iter()
            .filter(|c| c.method == "chat.stream")
            .filter_map(|c| c.message.clone())
            .collect()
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
        if self.upload_fail.load(Ordering::SeqCst) {
            return Err(MusedError::Validation("upload boom".into()));
        }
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

#[derive(Default)]
struct FakeSink {
    updates: Mutex<Vec<String>>,
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        self.updates.lock().await.push(format!("{update:?}"));
    }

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

struct Fixture {
    agent: Arc<MuseACPAgent>,
    backend: Arc<FakeBackend>,
    sink: Arc<FakeSink>,
    session_id: String,
}

async fn fixture(tmp: &TempDir, streams: Vec<VecDeque<Value>>) -> Fixture {
    let workspace = tmp.path().join("project");
    let skill_dir = workspace.join(".agents").join("skills").join("repo-guide");
    fs::create_dir_all(&skill_dir).unwrap();
    fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: repo-guide\ndescription: Project architecture rules.\n---\nAlways run $repo-guide checks before shipping.\n",
    )
    .unwrap();
    fs::write(workspace.join("AGENTS.md"), "Queued prep rules.\n").unwrap();

    let backend = FakeBackend::new(tmp);
    {
        let mut queue = backend.turn_streams.lock().await;
        for stream in streams {
            queue.push_back(stream);
        }
    }
    let sink = Arc::new(FakeSink::default());
    let mut agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::clone(&sink) as Arc<dyn AcpClientSink>,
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
    Fixture {
        agent,
        backend,
        sink,
        session_id: sess.session_id,
    }
}

fn spawn_prompt(
    fx: &Fixture,
    prompt: Vec<Value>,
) -> tokio::task::JoinHandle<
    Result<mused_acp::protocol::SessionPromptResult, mused_acp::protocol::JsonRpcError>,
> {
    let agent = Arc::clone(&fx.agent);
    let session_id = fx.session_id.clone();
    tokio::spawn(async move {
        agent
            .session_prompt(SessionPromptParams { session_id, prompt })
            .await
    })
}

async fn wait_for_stream(backend: &FakeBackend) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while backend.count("chat.stream").await == 0 {
        assert!(Instant::now() < deadline, "active turn never dispatched");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn wait_for_upload(backend: &FakeBackend) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while backend.count("upload_bytes").await == 0 {
        assert!(Instant::now() < deadline, "queued upload never started");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn attachment_prompt() -> Vec<Value> {
    vec![
        json!({ "type": "text", "text": "first" }),
        json!({ "type": "image", "mimeType": "image/png", "data": "aGVsbG8x" }),
        json!({ "type": "text", "text": "middle" }),
        json!({ "type": "image", "mimeType": "image/png", "data": "aGVsbG8y" }),
        json!({ "type": "text", "text": "last" }),
    ]
}

#[tokio::test]
async fn queued_attachment_prep_overlaps_active_turn_and_preserves_part_order() {
    let tmp = TempDir::new().unwrap();
    let fx = fixture(
        &tmp,
        vec![
            turn_events(1, "active working", 600),
            turn_events(3, "queued done", 0),
        ],
    )
    .await;
    fx.backend.upload_delay_ms.store(150, Ordering::SeqCst);

    let active = spawn_prompt(
        &fx,
        vec![json!({ "type": "text", "text": "active prompt" })],
    );
    wait_for_stream(&fx.backend).await;
    let queued = spawn_prompt(&fx, attachment_prompt());

    // Upload starts while the active turn still holds the gate.
    wait_for_upload(&fx.backend).await;
    assert!(
        fx.backend.completed_at.lock().await.is_none(),
        "upload must start pre-gate, before the active turn completes"
    );

    assert_eq!(active.await.unwrap().unwrap().stop_reason, "end_turn");
    assert_eq!(queued.await.unwrap().unwrap().stop_reason, "end_turn");

    let messages = fx.backend.stream_messages().await;
    assert_eq!(messages.len(), 2);
    // Identical rendered bytes/part order, and no preamble resend:
    // the active turn sent it, hash state mutated post-gate only.
    assert_eq!(
        messages[1],
        format!(
            "first\n\n[Attached image: workspace/uploads/image.png-{}]\n\nmiddle\n\n[Attached image: workspace/uploads/image.png-{}]\n\nlast",
            fnv1a_hex(b"hello1"),
            fnv1a_hex(b"hello2")
        )
    );
    fx.agent.shutdown().await;
}

#[tokio::test]
async fn steering_cancel_wins_over_completed_queued_upload_error() {
    let tmp = TempDir::new().unwrap();
    let fx = fixture(
        &tmp,
        vec![
            turn_events(1, "active working", 900),
            turn_events(3, "steering done", 0),
        ],
    )
    .await;
    fx.backend.upload_delay_ms.store(50, Ordering::SeqCst);
    fx.backend.upload_fail.store(true, Ordering::SeqCst);

    let active = spawn_prompt(
        &fx,
        vec![json!({ "type": "text", "text": "active prompt" })],
    );
    wait_for_stream(&fx.backend).await;
    let queued = spawn_prompt(&fx, attachment_prompt());
    // Prep error completes while the gate is still held.
    wait_for_upload(&fx.backend).await;
    tokio::time::sleep(Duration::from_millis(250)).await;

    let agent = Arc::clone(&fx.agent);
    let session_id = fx.session_id.clone();
    let steering = tokio::spawn(async move {
        agent
            .session_steering(SessionSteeringParams {
                session_id,
                prompt: vec![json!({ "type": "text", "text": "redirect now" })],
                message: None,
            })
            .await
    });

    // Cancellation, not the upload error, is the queued outcome.
    assert_eq!(queued.await.unwrap().unwrap().stop_reason, "cancelled");
    assert_eq!(active.await.unwrap().unwrap().stop_reason, "cancelled");
    assert_eq!(steering.await.unwrap().unwrap().stop_reason, "end_turn");
    let messages = fx.backend.stream_messages().await;
    assert_eq!(messages.len(), 2, "queued prompt must never dispatch");
    assert!(messages[1].contains("[Steering Redirect]"));
    assert!(messages[1].contains("redirect now"));
    fx.agent.shutdown().await;
}

#[tokio::test]
async fn steering_cancel_aborts_inflight_queued_upload() {
    let tmp = TempDir::new().unwrap();
    let fx = fixture(
        &tmp,
        vec![
            turn_events(1, "active working", 900),
            turn_events(3, "steering done", 0),
        ],
    )
    .await;
    fx.backend.upload_delay_ms.store(600, Ordering::SeqCst);

    let active = spawn_prompt(
        &fx,
        vec![json!({ "type": "text", "text": "active prompt" })],
    );
    wait_for_stream(&fx.backend).await;
    let queued = spawn_prompt(&fx, attachment_prompt());
    wait_for_upload(&fx.backend).await;

    let started = Instant::now();
    let agent = Arc::clone(&fx.agent);
    let session_id = fx.session_id.clone();
    let steering = tokio::spawn(async move {
        agent
            .session_steering(SessionSteeringParams {
                session_id,
                prompt: vec![json!({ "type": "text", "text": "redirect now" })],
                message: None,
            })
            .await
    });

    assert_eq!(queued.await.unwrap().unwrap().stop_reason, "cancelled");
    assert_eq!(active.await.unwrap().unwrap().stop_reason, "cancelled");
    assert_eq!(steering.await.unwrap().unwrap().stop_reason, "end_turn");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "cancel must abort in-flight prep, not wait out the upload: {:?}",
        started.elapsed()
    );
    assert_eq!(fx.backend.stream_messages().await.len(), 2);
    fx.agent.shutdown().await;
}

#[tokio::test]
async fn queued_slash_has_no_side_effect_until_gate_opens_and_pending_skill_applies_next() {
    let tmp = TempDir::new().unwrap();
    let fx = fixture(
        &tmp,
        vec![
            turn_events(1, "active working", 700),
            turn_events(3, "queued done", 0),
        ],
    )
    .await;

    let active = spawn_prompt(
        &fx,
        vec![json!({ "type": "text", "text": "active prompt" })],
    );
    wait_for_stream(&fx.backend).await;
    let slash = spawn_prompt(
        &fx,
        vec![json!({ "type": "text", "text": "/skill repo-guide" })],
    );
    let queued = spawn_prompt(&fx, vec![json!({ "type": "text", "text": "plain hi" })]);

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fx.backend.count("chat.stream").await, 1);
    assert!(
        !fx.sink
            .updates
            .lock()
            .await
            .iter()
            .any(|u| u.contains("Loaded local skill")),
        "slash side effect must not happen pre-gate"
    );

    assert_eq!(active.await.unwrap().unwrap().stop_reason, "end_turn");
    assert_eq!(slash.await.unwrap().unwrap().stop_reason, "end_turn");
    assert_eq!(queued.await.unwrap().unwrap().stop_reason, "end_turn");
    assert!(fx
        .sink
        .updates
        .lock()
        .await
        .iter()
        .any(|u| u.contains("Loaded local skill")));

    let messages = fx.backend.stream_messages().await;
    assert_eq!(messages.len(), 2, "slash turn dispatches nothing");
    let queued_message = &messages[1];
    // Pending skill was set by the queued slash turn after this
    // prompt's prep snapshot, so dollar expansion must be recomputed
    // post-gate against it: the skill body mentions $repo-guide.
    let dollar_idx = queued_message
        .find("[Skill: repo-guide (workspace)]")
        .expect("dollar expansion against actual pending skill");
    let pending_idx = queued_message
        .find("[Skill: repo-guide]\n")
        .expect("pending skill prepended");
    assert!(dollar_idx < pending_idx, "{queued_message}");
    assert!(queued_message.ends_with("plain hi"), "{queued_message}");
    fx.agent.shutdown().await;
}

#[tokio::test]
async fn queued_upload_error_surfaces_post_gate_without_cancel() {
    let tmp = TempDir::new().unwrap();
    let fx = fixture(&tmp, vec![turn_events(1, "active working", 400)]).await;
    fx.backend.upload_delay_ms.store(50, Ordering::SeqCst);
    fx.backend.upload_fail.store(true, Ordering::SeqCst);

    let active = spawn_prompt(
        &fx,
        vec![json!({ "type": "text", "text": "active prompt" })],
    );
    wait_for_stream(&fx.backend).await;
    let queued = spawn_prompt(&fx, attachment_prompt());

    assert_eq!(active.await.unwrap().unwrap().stop_reason, "end_turn");
    let err = queued.await.unwrap().unwrap_err();
    assert!(format!("{err:?}").contains("upload boom"), "{err:?}");
    assert_eq!(fx.backend.stream_messages().await.len(), 1);
    fx.agent.shutdown().await;
}
