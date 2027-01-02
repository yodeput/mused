//! TTFT history-call tests and bench harness.
//!
//! Every turn used to serialize proactive `chat.history` (limit 25),
//! baseline `chat.history` (limit 10), `chat.subscribe`, then
//! `chat.stream`. The fix reuses the tracked `last_chat_event_seq` /
//! proactive result as the baseline (fetching only when unknown) and
//! overlaps the proactive catch-up with subscribe, joining both before
//! dispatch.
//!
//! This file deliberately uses only the public agent API that already
//! existed before the fix, so the ignored bench harness can be copied
//! onto the base commit to build the before binary. The non-ignored
//! tests assert the new call counts and fail on the base.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::{PermissionRequestError, PermissionRequester};
use mused_acp::protocol::{
    RequestPermissionParams, RequestPermissionResult, SessionNewParams, SessionPromptParams,
    SessionUpdate,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

#[derive(Debug, Clone)]
struct CallRecord {
    method: String,
    limit: Option<String>,
    body: Option<Value>,
    start: Instant,
    end: Option<Instant>,
}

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
struct SinkState {
    chunks: Vec<String>,
    first_chunk_at: Option<Instant>,
}

struct MockSink {
    state: Mutex<SinkState>,
}

impl MockSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SinkState::default()),
        })
    }

    async fn reset(&self) {
        *self.state.lock().await = SinkState::default();
    }

    async fn chunks(&self) -> Vec<String> {
        self.state.lock().await.chunks.clone()
    }

    async fn joined(&self) -> String {
        self.chunks().await.concat()
    }
}

#[async_trait]
impl PermissionRequester for MockSink {
    async fn request_permission(
        &self,
        _params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        Ok(RequestPermissionResult::selected("allow_once"))
    }
}

struct SinkHandle(Arc<MockSink>);

#[async_trait]
impl AcpClientSink for SinkHandle {
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        if let SessionUpdate::AgentMessageChunk { content } = update {
            let mut state = self.0.state.lock().await;
            if state.first_chunk_at.is_none() {
                state.first_chunk_at = Some(Instant::now());
            }
            state.chunks.push(content.text);
        }
    }

    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn PermissionRequester>)
    }

    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    calls: Mutex<Vec<CallRecord>>,
    /// Delay applied to chat.history / chat.subscribe / chat.stream only.
    delay_ms: AtomicU64,
    history: Mutex<Vec<Value>>,
    fail_history: AtomicUsize,
    turn_streams: Mutex<VecDeque<VecDeque<Value>>>,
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
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            calls: Mutex::new(Vec::new()),
            delay_ms: AtomicU64::new(0),
            history: Mutex::new(Vec::new()),
            fail_history: AtomicUsize::new(0),
            turn_streams: Mutex::new(VecDeque::new()),
        })
    }

    async fn record_start(
        &self,
        method: &str,
        limit: Option<String>,
        body: Option<Value>,
    ) -> usize {
        let mut calls = self.calls.lock().await;
        calls.push(CallRecord {
            method: method.to_string(),
            limit,
            body,
            start: Instant::now(),
            end: None,
        });
        calls.len() - 1
    }

    async fn record_end(&self, idx: usize) {
        if let Some(call) = self.calls.lock().await.get_mut(idx) {
            call.end = Some(Instant::now());
        }
    }

    async fn delay(&self) {
        let ms = self.delay_ms.load(Ordering::SeqCst);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
    }

    async fn calls_since(&self, mark: usize) -> Vec<CallRecord> {
        self.calls.lock().await[mark..].to_vec()
    }

    async fn mark(&self) -> usize {
        self.calls.lock().await.len()
    }
}

#[async_trait]
impl MuseBackend for FakeBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        let limit =
            query.and_then(|q| q.iter().find(|(k, _)| k == "limit").map(|(_, v)| v.clone()));
        let idx = self
            .record_start(method, limit.clone(), body.cloned())
            .await;
        let result = match method {
            "chat.history" => {
                self.delay().await;
                let should_fail = loop {
                    let remaining = self.fail_history.load(Ordering::SeqCst);
                    if remaining == 0 {
                        break false;
                    }
                    if self
                        .fail_history
                        .compare_exchange(
                            remaining,
                            remaining - 1,
                            Ordering::SeqCst,
                            Ordering::SeqCst,
                        )
                        .is_ok()
                    {
                        break true;
                    }
                };
                if should_fail {
                    Err(MusedError::Validation("fake history failure".into()))
                } else {
                    let limit: usize = limit.and_then(|v| v.parse().ok()).unwrap_or(usize::MAX);
                    let history = self.history.lock().await;
                    let start = history.len().saturating_sub(limit);
                    Ok(json!({ "chat_events": history[start..].to_vec() }))
                }
            }
            "session.start" => Ok(json!({
                "session": { "session_id": "muse-sess-1", "title": "New Chat" }
            })),
            "model.get" => Ok(json!({
                "selected_model": "muse-pro",
                "display_name": "Muse Pro",
                "context_window_tokens": 200000,
                "available_models": [{ "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 }]
            })),
            "config.get" => Ok(json!({
                "llm": { "reasoning": { "root_agent": { "effort": "medium" } } }
            })),
            "egress.approvals" => Ok(json!({ "approvals": [] })),
            _ => Ok(json!({ "ok": true })),
        };
        self.record_end(idx).await;
        result
    }

    async fn open_stream(
        &self,
        method: &str,
        body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        let idx = self.record_start(method, None, body.cloned()).await;
        self.delay().await;
        self.record_end(idx).await;
        Ok(())
    }

    async fn open_subscription(
        &self,
        method: &str,
        body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        let idx = self.record_start(method, None, body.cloned()).await;
        self.delay().await;
        self.record_end(idx).await;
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
        dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(dest, b"fake")?;
        Ok(4)
    }

    async fn upload_file(
        &self,
        local_path: &Path,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({
            "local_path": local_path.display().to_string(),
            "remote_path": remote_path.unwrap_or("workspace/uploads/file.txt"),
            "size_bytes": 10
        }))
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
        Some("vm-fake-1".into())
    }

    async fn push_cwd(
        &self,
        _cwd: &Path,
        _store: &WorkspaceStateStore,
        _force: bool,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "ok": true, "uploaded": [], "unchanged": 0 }))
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

fn assistant_event(seq: i64, text: &str) -> Value {
    json!({
        "seq": seq,
        "event_name": "message.assistant",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": format!("m{seq}"),
            "role": "assistant",
            "seq": seq,
            "chat_event_seq": seq,
            "message_seq": seq,
            "content": text
        }
    })
}

fn delta_event(seq: i64, message_seq: i64, text: &str) -> Value {
    json!({
        "seq": seq,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": format!("m{message_seq}"),
            "message_seq": message_seq,
            "delta": text
        }
    })
}

fn completed_event(seq: i64) -> Value {
    json!({
        "seq": seq,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed" }
    })
}

fn make_agent(tmp: &TempDir) -> (MuseACPAgent, Arc<FakeBackend>, Arc<MockSink>, String) {
    let project = tmp.path().join("proj");
    fs::create_dir_all(&project).unwrap();
    let backend = FakeBackend::new(tmp);
    let sink = MockSink::new();
    let mut agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );
    agent.egress_poll_interval = Duration::from_secs(3600);
    agent.history_poll_interval = Duration::from_millis(20);
    agent.turn_timeout = Duration::from_secs(30);
    (agent, backend, sink, project.display().to_string())
}

async fn prompt(agent: &MuseACPAgent, session_id: &str, text: &str) {
    agent
        .session_prompt(SessionPromptParams {
            session_id: session_id.to_string(),
            prompt: vec![json!({ "type": "text", "text": text })],
        })
        .await
        .unwrap();
}

/// Fresh session + turn 1 ending at chat seq 100 / stream seq 101.
async fn session_after_turn1(agent: &MuseACPAgent, backend: &FakeBackend, cwd: &str) -> String {
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        delta_event(100, 100, "Turn 1 reply."),
        completed_event(101),
    ]));
    let sess = agent
        .session_new(SessionNewParams {
            cwd: cwd.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    prompt(agent, &sess.session_id, "hello").await;
    sess.session_id
}

fn history_limits(calls: &[CallRecord]) -> Vec<String> {
    calls
        .iter()
        .filter(|c| c.method == "chat.history")
        .filter_map(|c| c.limit.clone())
        .collect()
}

fn find_call<'a>(calls: &'a [CallRecord], method: &str) -> &'a CallRecord {
    calls
        .iter()
        .find(|c| c.method == method)
        .unwrap_or_else(|| panic!("missing {method} in {calls:?}"))
}

fn occurrences(haystack: &str, needle: &str) -> usize {
    haystack.matches(needle).count()
}

#[tokio::test]
async fn turn2_zero_baseline_history_proactive_overlaps_subscribe_no_replay_dup_or_missed() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    let sid = session_after_turn1(&agent, &backend, &cwd).await;

    // Background update at seq 105 while idle; subscription replays both
    // the turn-1 delta and the proactive message before the live reply.
    *backend.history.lock().await = vec![
        assistant_event(100, "Turn 1 reply."),
        assistant_event(105, "Background update."),
    ];
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        delta_event(100, 100, "Turn 1 reply."),
        assistant_event(105, "Background update."),
        delta_event(108, 108, "Turn 2 reply."),
        completed_event(109),
    ]));
    backend.delay_ms.store(30, Ordering::SeqCst);
    sink.reset().await;
    let mark = backend.mark().await;
    prompt(&agent, &sid, "status?").await;

    let calls = backend.calls_since(mark).await;
    assert_eq!(
        history_limits(&calls),
        vec!["25".to_string()],
        "turn 2 must pay zero baseline (limit 10) history fetches: {calls:?}"
    );
    let history = find_call(&calls, "chat.history");
    let subscribe = find_call(&calls, "chat.subscribe");
    let stream = find_call(&calls, "chat.stream");
    assert_eq!(
        subscribe.body.as_ref().unwrap()["after_chat_event_seq"],
        json!(100),
        "subscribe must start from the tracked chat seq"
    );
    assert_eq!(
        subscribe.body.as_ref().unwrap()["after_stream_seq"],
        json!(101)
    );
    // Overlap: proactive history and subscribe run concurrently...
    assert!(
        history.start < subscribe.end.unwrap() && subscribe.start < history.end.unwrap(),
        "proactive and subscribe must overlap: history {history:?} subscribe {subscribe:?}"
    );
    // ...and both join before dispatch; subscribe-before-stream preserved.
    assert!(
        stream.start >= history.end.unwrap(),
        "dispatch after proactive join"
    );
    assert!(
        stream.start >= subscribe.end.unwrap(),
        "dispatch after subscribe"
    );
    assert!(subscribe.start < stream.start);

    let chunks = sink.chunks().await;
    assert_eq!(
        chunks.first().map(String::as_str),
        Some(
            "> *Background update from Muse while ACP was idle:*\n\nBackground update.\n\n---\n\n"
        ),
        "proactive rendering must be identical: {chunks:?}"
    );
    let joined = sink.joined().await;
    assert_eq!(
        occurrences(&joined, "Background update."),
        1,
        "no dup: {joined}"
    );
    assert_eq!(
        occurrences(&joined, "Turn 2 reply."),
        1,
        "reply once: {joined}"
    );
    assert_eq!(
        occurrences(&joined, "Turn 1 reply."),
        0,
        "no replay: {joined}"
    );
    agent.shutdown().await;
}

#[tokio::test]
async fn baseline_unknown_zero_fetches_history10_before_subscribe() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    *backend.history.lock().await = vec![assistant_event(50, "Old reply.")];
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        assistant_event(50, "Old reply."),
        delta_event(52, 52, "Fresh reply."),
        completed_event(53),
    ]));
    let sess = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    sink.reset().await;
    let mark = backend.mark().await;
    prompt(&agent, &sess.session_id, "hello").await;

    let calls = backend.calls_since(mark).await;
    assert_eq!(history_limits(&calls), vec!["10".to_string()], "{calls:?}");
    let history = find_call(&calls, "chat.history");
    let subscribe = find_call(&calls, "chat.subscribe");
    assert_eq!(
        subscribe.body.as_ref().unwrap()["after_chat_event_seq"],
        json!(50),
        "unknown baseline is fetched, then used for subscribe"
    );
    assert!(history.end.unwrap() <= subscribe.start);
    let joined = sink.joined().await;
    assert_eq!(occurrences(&joined, "Old reply."), 0, "no replay: {joined}");
    assert_eq!(occurrences(&joined, "Fresh reply."), 1, "{joined}");
    agent.shutdown().await;
}

#[tokio::test]
async fn seq_gap_full_proactive_window_fetches_wider_and_misses_nothing() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    let sid = session_after_turn1(&agent, &backend, &cwd).await;

    // 30 missed updates: the limit-25 window (106..=130) truncates
    // 101..=105, a seq gap the wider fallback fetch must close.
    *backend.history.lock().await = (101..=130)
        .map(|seq| assistant_event(seq, &format!("Missed {seq}.")))
        .collect();
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        delta_event(133, 133, "Turn 2 reply."),
        completed_event(134),
    ]));
    sink.reset().await;
    let mark = backend.mark().await;
    prompt(&agent, &sid, "status?").await;

    let calls = backend.calls_since(mark).await;
    assert_eq!(
        history_limits(&calls),
        vec!["25".to_string(), "200".to_string()],
        "{calls:?}"
    );
    let joined = sink.joined().await;
    for seq in 101..=130 {
        assert_eq!(
            occurrences(&joined, &format!("Missed {seq}.")),
            1,
            "missed {seq} exactly once"
        );
    }
    assert_eq!(occurrences(&joined, "Turn 2 reply."), 1);
    agent.shutdown().await;
}

#[tokio::test]
async fn transient_proactive_history_failure_retries_and_delivers_identically() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    let sid = session_after_turn1(&agent, &backend, &cwd).await;

    *backend.history.lock().await = vec![
        assistant_event(100, "Turn 1 reply."),
        assistant_event(105, "Background update."),
    ];
    backend.fail_history.store(1, Ordering::SeqCst);
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        assistant_event(105, "Background update."),
        delta_event(108, 108, "Turn 2 reply."),
        completed_event(109),
    ]));
    sink.reset().await;
    let mark = backend.mark().await;
    prompt(&agent, &sid, "status?").await;

    let calls = backend.calls_since(mark).await;
    assert_eq!(
        history_limits(&calls),
        vec!["25".to_string(), "25".to_string()],
        "one retry, still zero baseline fetches: {calls:?}"
    );
    let joined = sink.joined().await;
    assert_eq!(occurrences(&joined, "Background update."), 1, "{joined}");
    assert_eq!(occurrences(&joined, "Turn 2 reply."), 1, "{joined}");
    agent.shutdown().await;
}

#[tokio::test]
async fn legacy_stream_seq_only_reuses_proactive_history_max_as_baseline() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    // Turn 1 events carry no chat_event_seq, so only the stream seq (101)
    // is tracked and the chat baseline stays unknown.
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        json!({
            "seq": 100,
            "event_name": "delta.text",
            "payload": { "session_id": "muse-sess-1", "message_id": "m1", "delta": "Turn 1 reply." }
        }),
        completed_event(101),
    ]));
    let sess = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    prompt(&agent, &sess.session_id, "hello").await;

    *backend.history.lock().await = vec![assistant_event(105, "Background update.")];
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        assistant_event(105, "Background update."),
        delta_event(108, 108, "Turn 2 reply."),
        completed_event(109),
    ]));
    sink.reset().await;
    let mark = backend.mark().await;
    prompt(&agent, &sess.session_id, "status?").await;

    let calls = backend.calls_since(mark).await;
    assert_eq!(
        history_limits(&calls),
        vec!["25".to_string()],
        "proactive window max is reused; no baseline fetch: {calls:?}"
    );
    let joined = sink.joined().await;
    assert_eq!(occurrences(&joined, "Background update."), 1, "{joined}");
    assert_eq!(occurrences(&joined, "Turn 2 reply."), 1, "{joined}");
    agent.shutdown().await;
}

#[tokio::test]
async fn stale_tracked_baseline_resets_from_empty_history_window() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    let sid = session_after_turn1(&agent, &backend, &cwd).await;

    // Chat was reset/recreated: history is empty and live seqs restart
    // below the tracked seq (100). Keeping the stale baseline would
    // filter every live event and hang the turn in history polling.
    *backend.history.lock().await = Vec::new();
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        delta_event(2, 2, "Reset reply."),
        completed_event(3),
    ]));
    sink.reset().await;
    let mark = backend.mark().await;
    prompt(&agent, &sid, "status?").await;

    let calls = backend.calls_since(mark).await;
    assert_eq!(history_limits(&calls), vec!["25".to_string()], "{calls:?}");
    let subscribes: Vec<&CallRecord> = calls
        .iter()
        .filter(|c| c.method == "chat.subscribe")
        .collect();
    assert_eq!(subscribes.len(), 1, "{calls:?}");
    assert_eq!(
        subscribes[0].body.as_ref().unwrap()["after_chat_event_seq"],
        json!(100)
    );
    let joined = sink.joined().await;
    assert_eq!(occurrences(&joined, "Reset reply."), 1, "{joined}");
    agent.shutdown().await;
}

/// Ignored bench harness driven by scripts/10wh/ttft-history.py.
///
/// Scenario from MUSED_TTFT_BENCH_SCENARIO (`typical_turn2` |
/// `extreme_large_history`); fake per-call delay from
/// MUSED_TTFT_BENCH_DELAY_MS (default 50) applied to chat.history,
/// chat.subscribe and chat.stream. Measures turn-2 prompt -> first
/// agent message chunk with no proactive update pending, so the first
/// chunk is the live reply delta.
#[tokio::test]
#[ignore]
async fn ttft_history_bench() {
    let scenario =
        std::env::var("MUSED_TTFT_BENCH_SCENARIO").unwrap_or_else(|_| "typical_turn2".into());
    let delay_ms: u64 = std::env::var("MUSED_TTFT_BENCH_DELAY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50);

    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    let sid = session_after_turn1(&agent, &backend, &cwd).await;

    match scenario.as_str() {
        "typical_turn2" => {
            *backend.history.lock().await = vec![assistant_event(100, "Turn 1 reply.")];
        }
        "extreme_large_history" => {
            // 25 history events (seq 76..=100, all at/below the tracked
            // seq) with 128 KiB bodies: the window the proactive fetch
            // returns is ~3.2 MiB, the baseline window ~1.3 MiB.
            let body = "x".repeat(128 * 1024);
            *backend.history.lock().await =
                (76..=100).map(|seq| assistant_event(seq, &body)).collect();
        }
        other => panic!("unknown MUSED_TTFT_BENCH_SCENARIO {other:?}"),
    }
    backend.turn_streams.lock().await.push_back(VecDeque::from([
        delta_event(108, 108, "Turn 2 reply."),
        completed_event(109),
    ]));
    backend.delay_ms.store(delay_ms, Ordering::SeqCst);
    sink.reset().await;
    let mark = backend.mark().await;

    let started = Instant::now();
    prompt(&agent, &sid, "status?").await;
    let total_ms = started.elapsed().as_secs_f64() * 1000.0;

    let first_chunk_at = sink.state.lock().await.first_chunk_at;
    let joined = sink.joined().await;
    let mut errors = 0usize;
    if first_chunk_at.is_none() || occurrences(&joined, "Turn 2 reply.") != 1 {
        errors += 1;
    }
    let elapsed_ms = first_chunk_at
        .map(|at| at.duration_since(started).as_secs_f64() * 1000.0)
        .unwrap_or(total_ms);

    let calls = backend.calls_since(mark).await;
    let count = |method: &str, limit: Option<&str>| {
        calls
            .iter()
            .filter(|c| c.method == method && limit.is_none_or(|l| c.limit.as_deref() == Some(l)))
            .count()
    };
    // FNV-1a over the visible turn-2 text; must match across sides.
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in joined.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    println!(
        "TTFT_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "delay_ms": delay_ms,
            "elapsed_ms": elapsed_ms,
            "total_ms": total_ms,
            "history25": count("chat.history", Some("25")),
            "history10": count("chat.history", Some("10")),
            "history_other": calls.iter().filter(|c| c.method == "chat.history" && !matches!(c.limit.as_deref(), Some("25") | Some("10"))).count(),
            "subscribe": count("chat.subscribe", None),
            "stream": count("chat.stream", None),
            "other_calls": calls.iter().filter(|c| !matches!(c.method.as_str(), "chat.history" | "chat.subscribe" | "chat.stream")).count(),
            "text_hash": format!("{hash:016x}"),
            "errors": errors,
        })
    );
    assert_eq!(errors, 0);
    agent.shutdown().await;
}
