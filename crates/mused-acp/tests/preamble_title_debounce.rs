//! Preamble/title/debounce tests + ignored bench harness.
//!
//! Driven by `scripts/10wh/preamble-title-debounce.py`. Uses only public
//! API present at base 8a51418 so the same file builds the before binary.
//! Fake stream/backend only; no live backend, account, or network.
//!
//! Scenarios (`MUSED_PREAMBLE_BENCH_SCENARIO`):
//!   spaced_typical_100    100 spaced main-text deltas (each flushes alone)
//!   spaced_extreme_10000  10,000 spaced main-text deltas
//!   burst_control_10000   10,000 drain-available deltas (coalescing control)
//!   title_200ms           agent prompt, `sessions.get` delayed 200ms,
//!                         placeholder title; elapsed = prompt-return latency,
//!                         then waits for the title update before hashing
//!   debounce_trickle      complete tool call + trailing text every 100ms,
//!                         400ms dispatch debounce, no message_done;
//!                         hash covers the dispatched call only (trailing
//!                         text consumed differs by design)

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::{PermissionGate, PermissionRequester};
use mused_acp::protocol::{SessionNewParams, SessionPromptParams, SessionUpdate};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{
    run_muse_turn, AcpClientSink, MuseBackend, MuseEventStream, TurnParams, TurnResult,
};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

const SESSION: &str = "muse-sess-1";
const WIDGET: &str = "[[hatch_widget:widget-11111111-2222-3333-4444-555555555555]]";

fn fnv_hex(input: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in input.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

// ---------------------------------------------------------------------------
// Recording sink
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
struct SinkState {
    messages: Vec<String>,
    thoughts: Vec<String>,
    plans: Vec<String>,
    titles: Vec<String>,
    total: usize,
}

struct FakeSink {
    state: Mutex<SinkState>,
}

impl FakeSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(SinkState::default()),
        })
    }
    async fn snapshot(&self) -> SinkState {
        self.state.lock().await.clone()
    }
    async fn clear(&self) {
        *self.state.lock().await = SinkState::default();
    }
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        let mut state = self.state.lock().await;
        state.total += 1;
        match update {
            SessionUpdate::AgentMessageChunk { content } => state.messages.push(content.text),
            SessionUpdate::AgentThoughtChunk { content } => state.thoughts.push(content.text),
            SessionUpdate::Plan { entries, .. } => {
                for entry in entries.iter() {
                    state
                        .plans
                        .push(format!("{}:{}", entry.content, entry.status));
                }
            }
            SessionUpdate::SessionInfoUpdate { title: Some(title) } => {
                state.titles.push(title);
            }
            _ => {}
        }
    }
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

// ---------------------------------------------------------------------------
// Fake stream: spaced (zero-timeout drain finds nothing) vs burst, with
// optional per-event arrival delays for the debounce trickle.
// ---------------------------------------------------------------------------

struct FakeStream {
    events: VecDeque<(Duration, Value)>,
    spaced: bool,
    hold_after: bool,
}

#[async_trait]
impl MuseEventStream for FakeStream {
    async fn next_event(
        &mut self,
        timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        if self.spaced && timeout == Duration::ZERO {
            return Ok(SubscriptionNext::Timeout);
        }
        match self.events.front_mut() {
            Some((delay, _)) if !delay.is_zero() => {
                if *delay > timeout {
                    *delay -= timeout;
                    tokio::time::sleep(timeout).await;
                    return Ok(SubscriptionNext::Timeout);
                }
                let wait = *delay;
                tokio::time::sleep(wait).await;
                let (_, ev) = self.events.pop_front().expect("front checked");
                Ok(SubscriptionNext::Item(ev))
            }
            Some(_) => {
                let (_, ev) = self.events.pop_front().expect("front checked");
                Ok(SubscriptionNext::Item(ev))
            }
            None if self.hold_after => {
                tokio::time::sleep(timeout).await;
                Ok(SubscriptionNext::Timeout)
            }
            None => Ok(SubscriptionNext::Eof),
        }
    }
    async fn close(&mut self) {}
}

// ---------------------------------------------------------------------------
// Fake backend
// ---------------------------------------------------------------------------

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    streams: Mutex<VecDeque<FakeStream>>,
    delays_ms: Mutex<BTreeMap<String, u64>>,
    calls: Mutex<Vec<String>>,
    downloads: AtomicUsize,
}

impl FakeBackend {
    fn new(tmp: &TempDir, debounce_ms: u64) -> Arc<Self> {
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
        env.insert(
            "MUSED_TOOL_CALL_DISPATCH_DEBOUNCE_MS".into(),
            debounce_ms.to_string(),
        );
        env.insert("MUSED_POST_SUBAGENT_GRACE_MS".into(), "200".into());
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            streams: Mutex::new(VecDeque::new()),
            delays_ms: Mutex::new(BTreeMap::new()),
            calls: Mutex::new(Vec::new()),
            downloads: AtomicUsize::new(0),
        })
    }

    async fn queue(&self, events: Vec<(u64, Value)>, spaced: bool, hold_after: bool) {
        self.streams.lock().await.push_back(FakeStream {
            events: events
                .into_iter()
                .map(|(ms, ev)| (Duration::from_millis(ms), ev))
                .collect(),
            spaced,
            hold_after,
        });
    }

    async fn set_delay(&self, method: &str, ms: u64) {
        self.delays_ms.lock().await.insert(method.to_string(), ms);
    }

    async fn count(&self, method: &str) -> usize {
        self.calls
            .lock()
            .await
            .iter()
            .filter(|m| m.as_str() == method)
            .count()
    }

    async fn delay(&self, method: &str) {
        let ms = self
            .delays_ms
            .lock()
            .await
            .get(method)
            .copied()
            .unwrap_or(0);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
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
        self.delay(method).await;
        self.calls.lock().await.push(method.to_string());
        Ok(match method {
            "session.start" => json!({
                "session": { "session_id": SESSION, "title": "New Chat" }
            }),
            "model.get" => json!({
                "selected_model": "muse-pro",
                "display_name": "Muse Pro",
                "context_window_tokens": 200000,
                "available_models": [
                    { "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 }
                ]
            }),
            "config.get" => json!({
                "llm": { "reasoning": { "root_agent": { "effort": "medium" } } }
            }),
            "chat.history" => json!({ "chat_events": [] }),
            "sessions.get" => json!({ "title": "Fetched Title" }),
            "egress.approvals" => json!({ "approvals": [] }),
            _ => json!({ "ok": true }),
        })
    }

    async fn open_stream(
        &self,
        method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        self.delay(method).await;
        self.calls.lock().await.push(method.to_string());
        Ok(())
    }

    async fn open_subscription(
        &self,
        method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        self.calls.lock().await.push(method.to_string());
        let stream = self.streams.lock().await.pop_front().unwrap_or(FakeStream {
            events: VecDeque::new(),
            spaced: false,
            hold_after: false,
        });
        Ok(Box::new(stream))
    }

    async fn download_raw(
        &self,
        _remote_path: &str,
        _dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        self.downloads.fetch_add(1, Ordering::SeqCst);
        Ok(10)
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
            plan_name: None,
            subscription_type: None,
            tier: json!(null),
            usage: UsageMetrics {
                state: None,
                percent_used: None,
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
            raw: json!(null),
        })
    }

    async fn check_auth(&self) -> (bool, Option<String>) {
        (true, None)
    }

    async fn wake_vm(&self) -> Result<Value, MusedError> {
        Ok(json!({ "ok": true }))
    }

    async fn vm_id(&self) -> Option<String> {
        None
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
        Ok(json!({ "ok": true }))
    }

    fn paths(&self) -> &MusedPaths {
        &self.paths
    }

    fn env(&self) -> Option<&EnvMap> {
        Some(&self.env)
    }
}

// ---------------------------------------------------------------------------
// Turn runner + event builders
// ---------------------------------------------------------------------------

struct Outcome {
    result: TurnResult,
    sink: SinkState,
    elapsed: Duration,
    downloads: usize,
}

async fn run_turn(
    tmp: &TempDir,
    events: Vec<(u64, Value)>,
    spaced: bool,
    hold_after: bool,
    debounce_ms: u64,
) -> Outcome {
    let backend = FakeBackend::new(tmp, debounce_ms);
    backend.queue(events, spaced, hold_after).await;
    let sink = FakeSink::new();
    let params = TurnParams {
        acp_session_id: "acp-sess-1".into(),
        muse_session_id: SESSION.into(),
        message: "hello".into(),
        client_supports_prompt_suggestions: true,
        client_supports_form_elicitation: false,
        client_supports_subagents: false,
        download_dir: Some(tmp.path().join("downloads")),
        egress_poll_interval: Duration::from_secs(60),
        history_poll_interval: Duration::from_secs(60),
        turn_timeout: Duration::from_secs(30),
        root_agent_id: None,
        after_stream_seq: 0,
        after_chat_event_seq: 1,
        proactive: None,
        steering_cancels: Vec::new(),
        cwd: None,
        live_browser: None,
        mcp_bridge: None,
    };
    let started = Instant::now();
    let result = run_muse_turn(
        backend.clone() as Arc<dyn MuseBackend>,
        sink.clone() as Arc<dyn AcpClientSink>,
        Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), None)),
        params,
        CancellationToken::new(),
        None,
    )
    .await
    .expect("fake turn should succeed");
    Outcome {
        result,
        sink: sink.snapshot().await,
        elapsed: started.elapsed(),
        downloads: backend.downloads.load(Ordering::SeqCst),
    }
}

fn delta(seq: i64, text: &str) -> Value {
    delta_x(seq, text, json!({}))
}

fn delta_x(seq: i64, text: &str, extra: Value) -> Value {
    let mut payload = json!({
        "session_id": SESSION,
        "message_id": "m1",
        "message_seq": 100,
        "delta": text,
    });
    if let (Some(dst), Some(src)) = (payload.as_object_mut(), extra.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    json!({ "seq": seq, "event_name": "delta.text_append", "payload": payload })
}

fn completed(seq: i64) -> Value {
    json!({
        "seq": seq,
        "event_name": "task.status",
        "payload": { "session_id": SESSION, "status": "completed" }
    })
}

fn now(events: Vec<Value>) -> Vec<(u64, Value)> {
    events.into_iter().map(|ev| (0, ev)).collect()
}

fn resource_keys(result: &TurnResult) -> Vec<String> {
    result
        .resources
        .iter()
        .filter_map(|r| {
            r.get("remote_path")
                .or_else(|| r.get("uri"))
                .or_else(|| r.get("name"))
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Fixture tests: every harvest kind riding on delta.* names
// ---------------------------------------------------------------------------

#[tokio::test]
async fn delta_riding_harvests_top_level() {
    let tmp = TempDir::new().unwrap();
    let events = now(vec![
        delta_x(
            2,
            "hello ",
            json!({ "usage": { "input_tokens": 111, "output_tokens": 22, "total_tokens": 133 } }),
        ),
        delta_x(
            3,
            "plan ",
            json!({
                "tool_name": "update_plan",
                "entries": [{ "content": "Step A", "status": "in_progress" }]
            }),
        ),
        delta_x(
            4,
            &format!("Pick:\n{WIDGET}\n"),
            json!({
                "widgets": [{
                    "id": "widget-11111111-2222-3333-4444-555555555555",
                    "type": "choice",
                    "options": [{ "label": "Continue" }, { "label": "Explain more" }]
                }]
            }),
        ),
        delta_x(
            5,
            "file ",
            json!({ "resources": [{ "path": "workspace/a.txt", "name": "a.txt" }] }),
        ),
        delta_x(6, "sub ", json!({ "active_subagent_count": 2 })),
        completed(7),
        delta_x(8, "after ", json!({ "active_subagent_count": 0 })),
        delta_x(
            9,
            "SHOULD_NOT_EMIT",
            json!({
                "compaction": { "boundary": true },
                "display_text": "compact summary"
            }),
        ),
        completed(10),
    ]);
    let outcome = run_turn(&tmp, events, true, false, 30).await;
    assert_eq!(outcome.result.upstream_input_tokens, Some(111));
    assert_eq!(outcome.result.upstream_output_tokens, Some(22));
    assert_eq!(outcome.result.upstream_context_tokens, Some(133));
    assert_eq!(outcome.sink.plans, vec!["Step A:in_progress".to_string()]);
    assert!(
        outcome.result.suggestions.iter().any(|x| x == "Continue"),
        "{}",
        outcome.result.text
    );
    assert!(
        outcome
            .result
            .suggestions
            .iter()
            .any(|x| x == "Explain more"),
        "{}",
        outcome.result.text
    );
    assert!(
        !outcome.result.text.contains("hatch_widget"),
        "{}",
        outcome.result.text
    );
    assert_eq!(
        resource_keys(&outcome.result),
        vec!["workspace/a.txt".to_string()]
    );
    assert_eq!(outcome.downloads, 1);
    assert!(
        outcome.result.text.contains("after"),
        "{}",
        outcome.result.text
    );
    assert!(outcome.result.compacted);
    assert_eq!(
        outcome.result.compaction_summary.as_deref(),
        Some("compact summary")
    );
    assert!(!outcome.result.text.contains("SHOULD_NOT_EMIT"));
}

#[tokio::test]
async fn delta_riding_harvests_nested() {
    let tmp = TempDir::new().unwrap();
    let mut ev_resources = delta(6, "r ");
    ev_resources["resources"] = json!([{ "path": "workspace/b.txt", "name": "b.txt" }]);
    let events = now(vec![
        delta_x(
            2,
            "u ",
            json!({ "metadata": { "usage": { "input_tokens": 7, "output_tokens": 8 } } }),
        ),
        delta_x(
            3,
            "p ",
            json!({
                "name": "TodoWrite",
                "data": { "entries": [{ "content": "Nested step", "status": "completed" }] }
            }),
        ),
        delta_x(
            4,
            &format!("Pick:\n{WIDGET}\n"),
            json!({
                "data": {
                    "type": "choice",
                    "options": [{ "label": "Alpha" }, { "label": "Beta" }]
                }
            }),
        ),
        delta_x(
            5,
            "s ",
            json!({ "session": { "active_subagent_count": 0 } }),
        ),
        ev_resources,
        delta_x(
            7,
            "NOPE",
            json!({
                "metadata": { "compaction": true },
                "display_text": "nested summary"
            }),
        ),
        completed(8),
    ]);
    let outcome = run_turn(&tmp, events, true, false, 30).await;
    assert_eq!(outcome.result.upstream_input_tokens, Some(7));
    assert_eq!(outcome.result.upstream_output_tokens, Some(8));
    assert_eq!(
        outcome.sink.plans,
        vec!["Nested step:completed".to_string()]
    );
    assert!(
        outcome.result.suggestions.iter().any(|x| x == "Alpha"),
        "{}",
        outcome.result.text
    );
    assert!(
        outcome.result.suggestions.iter().any(|x| x == "Beta"),
        "{}",
        outcome.result.text
    );
    assert_eq!(
        resource_keys(&outcome.result),
        vec!["workspace/b.txt".to_string()]
    );
    assert!(outcome.result.compacted);
    assert_eq!(
        outcome.result.compaction_summary.as_deref(),
        Some("nested summary")
    );
    assert!(!outcome.result.text.contains("NOPE"));
}

#[tokio::test]
async fn spaced_plain_deltas_flush_alone() {
    let tmp = TempDir::new().unwrap();
    let mut events: Vec<Value> = (0..20).map(|i| delta(i + 2, "x ")).collect();
    events.push(completed(30));
    let outcome = run_turn(&tmp, now(events), true, false, 30).await;
    assert_eq!(outcome.sink.messages.len(), 20);
    assert_eq!(outcome.result.text, "x ".repeat(20));
}

// ---------------------------------------------------------------------------
// Title scenario (agent prompt; sessions.get delayed 200ms)
// ---------------------------------------------------------------------------

struct TitleOutcome {
    elapsed_ms: f64,
    hash_src: String,
    message_updates: usize,
    total_updates: usize,
    text_len: usize,
    titles: usize,
    errors: usize,
}

async fn run_title() -> TitleOutcome {
    let tmp = TempDir::new().unwrap();
    let workspace = tmp.path().join("project");
    fs::create_dir_all(&workspace).unwrap();
    fs::write(workspace.join("note.txt"), "bench-note\n").unwrap();
    let backend = FakeBackend::new(&tmp, 0);
    let sink = FakeSink::new();
    let mut agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::clone(&sink) as Arc<dyn AcpClientSink>,
        Some(AcpMode::FullAuto),
    );
    agent.egress_poll_interval = Duration::from_secs(60);
    agent.history_poll_interval = Duration::from_secs(60);
    agent.turn_timeout = Duration::from_secs(30);
    let agent = Arc::new(agent);
    let sess = agent
        .session_new(SessionNewParams {
            cwd: workspace.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    backend
        .queue(
            now(vec![delta(2, "title-turn-ok"), completed(3)]),
            true,
            false,
        )
        .await;
    backend.set_delay("sessions.get", 200).await;
    sink.clear().await;
    let gets_before = backend.count("sessions.get").await;
    let started = Instant::now();
    let result = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "hello" })],
        })
        .await
        .unwrap();
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    // Title update must still be emitted, before or after prompt return.
    let mut titles = Vec::new();
    for _ in 0..300 {
        titles = sink.snapshot().await.titles;
        if titles.iter().any(|t| t == "Fetched Title") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let snap = sink.snapshot().await;
    let gets = backend.count("sessions.get").await - gets_before;
    let errors = usize::from(!titles.iter().any(|t| t == "Fetched Title"));
    let hash_src = format!(
        "stop={} texts={:?} titles={:?} sessions_get={}",
        result.stop_reason, snap.messages, snap.titles, gets
    );
    agent.shutdown().await;
    TitleOutcome {
        elapsed_ms,
        hash_src,
        message_updates: snap.messages.len(),
        total_updates: snap.total,
        text_len: snap.messages.iter().map(|m| m.len()).sum(),
        titles: snap.titles.len(),
        errors,
    }
}

// ---------------------------------------------------------------------------
// Bench harness (ignored; driven by scripts/10wh/preamble-title-debounce.py)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "bench harness; run via scripts/10wh/preamble-title-debounce.py"]
async fn preamble_bench() {
    let scenario = std::env::var("MUSED_PREAMBLE_BENCH_SCENARIO")
        .unwrap_or_else(|_| "spaced_typical_100".into());
    let tmp = TempDir::new().unwrap();
    let line = match scenario.as_str() {
        "spaced_typical_100" | "spaced_extreme_10000" | "burst_control_10000" => {
            let n: i64 = if scenario == "spaced_typical_100" {
                100
            } else {
                10_000
            };
            let spaced = scenario != "burst_control_10000";
            let mut events: Vec<Value> = (0..n)
                .map(|i| delta(i + 2, "the quick brown fox jumps over the lazy dog "))
                .collect();
            events.push(completed(n + 2));
            let outcome = run_turn(&tmp, now(events), spaced, false, 30).await;
            let hash_src = format!(
                "text={} plans={:?} usage={:?}/{:?}/{:?} resources={:?}",
                outcome.result.text,
                outcome.sink.plans,
                outcome.result.upstream_input_tokens,
                outcome.result.upstream_output_tokens,
                outcome.result.upstream_context_tokens,
                resource_keys(&outcome.result)
            );
            json!({
                "scenario": scenario,
                "elapsed_ms": outcome.elapsed.as_secs_f64() * 1000.0,
                "message_updates": outcome.sink.messages.len(),
                "total_updates": outcome.sink.total,
                "text_len": outcome.result.text.len(),
                "tool_calls": outcome.result.tool_calls.len(),
                "resources": outcome.result.resources.len(),
                "titles": outcome.sink.titles.len(),
                "output_hash": fnv_hex(&hash_src),
                "errors": outcome.result.tool_call_parse_errors.len(),
            })
        }
        "title_200ms" => {
            let outcome = run_title().await;
            json!({
                "scenario": scenario,
                "elapsed_ms": outcome.elapsed_ms,
                "message_updates": outcome.message_updates,
                "total_updates": outcome.total_updates,
                "text_len": outcome.text_len,
                "tool_calls": 0,
                "resources": 0,
                "titles": outcome.titles,
                "output_hash": fnv_hex(&outcome.hash_src),
                "errors": outcome.errors,
            })
        }
        "debounce_trickle" => {
            let mut events: Vec<(u64, Value)> = vec![(
                0,
                delta(
                    2,
                    "```mused-tool-call\n{\"tool\":\"workspace.run_command\",\"arguments\":{\"command\":\"ls\"}}\n```\n",
                ),
            )];
            for i in 0..10 {
                events.push((100, delta(3 + i, &format!(" trailing{i}"))));
            }
            let outcome = run_turn(&tmp, events, true, true, 400).await;
            let hash_src = outcome
                .result
                .tool_calls
                .iter()
                .map(|c| format!("{}/{}/{}", c.server, c.tool, c.arguments))
                .collect::<Vec<_>>()
                .join("|");
            json!({
                "scenario": scenario,
                "elapsed_ms": outcome.elapsed.as_secs_f64() * 1000.0,
                "message_updates": outcome.sink.messages.len(),
                "total_updates": outcome.sink.total,
                "text_len": outcome.result.text.len(),
                "tool_calls": outcome.result.tool_calls.len(),
                "resources": outcome.result.resources.len(),
                "titles": outcome.sink.titles.len(),
                "output_hash": fnv_hex(&hash_src),
                "errors": outcome.result.tool_call_parse_errors.len(),
            })
        }
        other => panic!("unknown scenario {other}"),
    };
    println!("PREAMBLE_BENCH_JSON {line}");
}

// ---------------------------------------------------------------------------
// Implementation tests: anchored debounce + async title sync
// ---------------------------------------------------------------------------

const TOOL_CALL_FENCE: &str =
    "```mused-tool-call\n{\"tool\":\"workspace.run_command\",\"arguments\":{\"command\":\"ls\"}}\n```\n";

#[tokio::test]
async fn debounce_anchored_to_first_complete_call_despite_trickle() {
    let tmp = TempDir::new().unwrap();
    let mut events: Vec<(u64, Value)> = vec![(0, delta(2, TOOL_CALL_FENCE))];
    for i in 0..10 {
        events.push((100, delta(3 + i, &format!(" trailing{i}"))));
    }
    let outcome = run_turn(&tmp, events, true, true, 400).await;
    assert_eq!(
        outcome.result.tool_calls.len(),
        1,
        "{:?}",
        outcome.result.tool_call_parse_errors
    );
    // Anchored at first complete call (~400ms), not extended by each
    // trailing delta (which would take ~1400ms). Generous bound for load.
    assert!(
        outcome.elapsed < Duration::from_millis(900),
        "elapsed {:?}",
        outcome.elapsed
    );
}

#[tokio::test]
async fn debounce_split_call_reanchors_at_completion() {
    let tmp = TempDir::new().unwrap();
    // Gaps below the 400ms debounce while the fence is still open must not
    // dispatch early or lose the call; deadline anchors at completion.
    let events = vec![
        (
            0,
            delta(
                2,
                "```mused-tool-call\n{\"tool\":\"workspace.run_command\",",
            ),
        ),
        (100, delta(3, "\"arguments\":{\"command\":\"ls\"}}\n")),
        (100, delta(4, "```\n")),
    ];
    let outcome = run_turn(&tmp, events, true, true, 400).await;
    assert_eq!(
        outcome.result.tool_calls.len(),
        1,
        "{:?}",
        outcome.result.tool_call_parse_errors
    );
    assert_eq!(outcome.result.tool_calls[0].server, "workspace");
    assert_eq!(outcome.result.tool_calls[0].tool, "run_command");
    assert!(
        outcome.elapsed >= Duration::from_millis(350),
        "dispatched before completion+debounce: {:?}",
        outcome.elapsed
    );
}

#[tokio::test]
async fn message_done_bypasses_debounce() {
    let tmp = TempDir::new().unwrap();
    let events = now(vec![
        delta(2, TOOL_CALL_FENCE),
        json!({
            "seq": 3,
            "event_name": "delta.message_done",
            "payload": { "session_id": SESSION }
        }),
    ]);
    let outcome = run_turn(&tmp, events, true, true, 400).await;
    assert_eq!(outcome.result.tool_calls.len(), 1);
    assert!(
        outcome.elapsed < Duration::from_millis(350),
        "message_done should bypass the 400ms debounce: {:?}",
        outcome.elapsed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn title_fetch_off_prompt_critical_path_but_still_emitted() {
    let outcome = run_title().await;
    assert_eq!(outcome.errors, 0, "title update must still be emitted");
    assert!(outcome.titles >= 1);
    // sessions.get takes 200ms; prompt must return well before that.
    assert!(
        outcome.elapsed_ms < 150.0,
        "prompt gated on title fetch: {}ms",
        outcome.elapsed_ms
    );
}
