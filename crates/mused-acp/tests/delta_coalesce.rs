//! Delta-coalesce tests and bench harness.
//!
//! The streaming loop used to pay, for every tiny text delta: a deep
//! widget-choice walk, a resource parse plus an O(collected) seen-set
//! rebuild in the merge, several filter passes, and one ACP message
//! update. The fix coalesces drain-available consecutive pure text
//! deltas (zero-timeout polls; flush on non-text/tool/end/deadline,
//! marker text, message/class change, or batch caps), keeps a
//! persistent resource seen set, and gates widget/resource harvest by
//! kind/key/token presence.
//!
//! Equivalence oracle: the same fixture events run in `burst` mode (all
//! events already available, so coalescing engages) and `spaced` mode
//! (zero-timeout polls find nothing, so every delta flushes alone, as
//! before). Joined visible text, thought text, merged update ordering,
//! tool calls, resources, and suggestions must be identical.
//!
//! This file deliberately uses only the public API that already existed
//! before the fix, so the ignored bench harness can be copied onto the
//! base commit to build the before binary. The non-ignored update-count
//! assertions fail on the base. Fake stream/backend only: no live
//! backend, account, or network is touched.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::{PermissionGate, PermissionRequester};
use mused_acp::protocol::SessionUpdate;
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

// ---------------------------------------------------------------------------
// Fake stream: burst (all available) vs spaced (zero-timeout finds nothing)
// ---------------------------------------------------------------------------

struct FakeStream {
    events: VecDeque<Value>,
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
        match self.events.pop_front() {
            Some(ev) => Ok(SubscriptionNext::Item(ev)),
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
// Recording sink
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum Rec {
    Message(String),
    Thought(String),
    ToolStart(String),
    ToolProgress(String),
    Other(&'static str),
}

#[derive(Default)]
struct SinkState {
    updates: Vec<Rec>,
    message_updates: usize,
    thought_updates: usize,
    total_updates: usize,
    text_hash: u64,
    text_len: usize,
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
}

fn fnv(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        let mut state = self.state.lock().await;
        state.total_updates += 1;
        match update {
            SessionUpdate::AgentMessageChunk { content } => {
                state.message_updates += 1;
                state.text_hash = fnv(state.text_hash, content.text.as_bytes());
                state.text_len += content.text.len();
                state.updates.push(Rec::Message(content.text));
            }
            SessionUpdate::AgentThoughtChunk { content } => {
                state.thought_updates += 1;
                state.updates.push(Rec::Thought(content.text));
            }
            SessionUpdate::ToolCallStart { tool_call_id, .. } => {
                state.updates.push(Rec::ToolStart(tool_call_id));
            }
            SessionUpdate::ToolCallProgress { tool_call_id, .. } => {
                state.updates.push(Rec::ToolProgress(tool_call_id));
            }
            SessionUpdate::Plan { .. } => state.updates.push(Rec::Other("plan")),
            SessionUpdate::PromptSuggestionsUpdate { .. } => {
                state.updates.push(Rec::Other("suggestions"))
            }
            _ => state.updates.push(Rec::Other("other")),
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
// Fake backend
// ---------------------------------------------------------------------------

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    streams: Mutex<VecDeque<(VecDeque<Value>, bool, bool)>>,
    downloads: AtomicUsize,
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
        env.insert("MUSED_TOOL_CALL_DISPATCH_DEBOUNCE_MS".into(), "30".into());
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            streams: Mutex::new(VecDeque::new()),
            downloads: AtomicUsize::new(0),
        })
    }

    async fn queue(&self, events: Vec<Value>, spaced: bool, hold_after: bool) {
        self.streams
            .lock()
            .await
            .push_back((events.into(), spaced, hold_after));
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
            "chat.history" => Ok(json!({ "chat_events": [] })),
            "egress.approvals" => Ok(json!({ "approvals": [] })),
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
        let (events, spaced, hold_after) =
            self.streams.lock().await.pop_front().unwrap_or_default();
        Ok(Box::new(FakeStream {
            events,
            spaced,
            hold_after,
        }))
    }

    async fn download_raw(
        &self,
        _remote_path: &str,
        dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        // Counted no-op: bench measures streaming/harvest, not disk IO.
        let _ = dest;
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

struct RunOutcome {
    result: TurnResult,
    updates: Vec<Rec>,
    message_updates: usize,
    thought_updates: usize,
    total_updates: usize,
    text_hash: u64,
    text_len: usize,
    downloads: usize,
    elapsed: Duration,
}

async fn run_turn(
    tmp: &TempDir,
    events: Vec<Value>,
    spaced: bool,
    hold_after: bool,
    turn_timeout: Duration,
) -> RunOutcome {
    let backend = FakeBackend::new(tmp);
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
        turn_timeout,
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
    let elapsed = started.elapsed();
    let state = sink.state.lock().await;
    RunOutcome {
        result,
        updates: state.updates.clone(),
        message_updates: state.message_updates,
        thought_updates: state.thought_updates,
        total_updates: state.total_updates,
        text_hash: state.text_hash,
        text_len: state.text_len,
        downloads: backend.downloads.load(Ordering::SeqCst),
        elapsed,
    }
}

fn delta(seq: i64, msg: &str, text: &str) -> Value {
    json!({
        "seq": seq,
        "event_name": "delta.text_append",
        "payload": {
            "session_id": SESSION,
            "message_id": msg,
            "message_seq": 100,
            "delta": text,
        }
    })
}

fn commentary_delta(seq: i64, msg: &str, text: &str) -> Value {
    json!({
        "seq": seq,
        "event_name": "delta.text_append",
        "payload": {
            "session_id": SESSION,
            "message_id": msg,
            "message_seq": 100,
            "message_kind": "commentary",
            "delta": text,
        }
    })
}

fn completed(seq: i64) -> Value {
    json!({
        "seq": seq,
        "event_name": "task.status",
        "payload": { "session_id": SESSION, "status": "completed" }
    })
}

/// Merge consecutive same-kind text updates so burst (coalesced) and
/// spaced (per-delta) runs compare on ordering + joined text.
fn merged(updates: &[Rec]) -> Vec<Rec> {
    let mut out: Vec<Rec> = Vec::new();
    for update in updates {
        match (out.last_mut(), update) {
            (Some(Rec::Message(prev)), Rec::Message(next)) => prev.push_str(next),
            (Some(Rec::Thought(prev)), Rec::Thought(next)) => prev.push_str(next),
            _ => out.push(update.clone()),
        }
    }
    out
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

/// Run one fixture both ways and assert identical visible output.
async fn assert_burst_matches_spaced(events: Vec<Value>) -> (RunOutcome, RunOutcome) {
    let tmp = TempDir::new().unwrap();
    let burst = run_turn(&tmp, events.clone(), false, false, Duration::from_secs(10)).await;
    let spaced = run_turn(&tmp, events, true, false, Duration::from_secs(10)).await;
    assert_eq!(
        merged(&burst.updates),
        merged(&spaced.updates),
        "merged update ordering/text must be identical"
    );
    assert_eq!(burst.result.text, spaced.result.text);
    assert_eq!(burst.result.thought_text, spaced.result.thought_text);
    assert_eq!(
        burst.result.tool_calls.len(),
        spaced.result.tool_calls.len()
    );
    assert_eq!(
        burst.result.tool_call_parse_errors,
        spaced.result.tool_call_parse_errors
    );
    assert_eq!(resource_keys(&burst.result), resource_keys(&spaced.result));
    assert_eq!(burst.result.suggestions, spaced.result.suggestions);
    assert_eq!(burst.text_hash, spaced.text_hash);
    assert_eq!(burst.text_len, spaced.text_len);
    (burst, spaced)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn hundred_burst_deltas_coalesce_to_one_update() {
    let mut events: Vec<Value> = (0..100)
        .map(|i| delta(i + 2, "m1", &format!("word{i} ")))
        .collect();
    events.push(completed(200));
    let (burst, spaced) = assert_burst_matches_spaced(events).await;
    assert_eq!(spaced.message_updates, 100);
    assert_eq!(burst.message_updates, 1, "burst deltas must coalesce");
    assert!(burst.result.text.starts_with("word0 word1"));
}

#[tokio::test]
async fn split_markers_and_boundaries_match_spaced() {
    // Fixture sweep: every shape runs burst vs spaced and must produce
    // identical joined text / ordering / tool extraction.
    let fixtures: Vec<(&str, Vec<Value>)> = vec![
        (
            "tool fence split",
            vec![
                delta(2, "m1", "prose ```mused-tool-ca"),
                delta(3, "m1", "ll\n{\"tool\":\"workspace.run_command\",\"arguments\":{\"command\":\"ls\"}}\n"),
                delta(4, "m1", "```\n"),
                delta(5, "m1", "after"),
                completed(6),
            ],
        ),
        (
            "prose spaces before fence",
            vec![
                delta(2, "m1", "prose   "),
                delta(3, "m1", "```mused-tool-call\n{\"tool\":\"workspace.run_command\",\"arguments\":{}}\n```\n"),
                delta(4, "m1", "tail"),
                completed(5),
            ],
        ),
        (
            "single-line tool call split",
            vec![
                delta(2, "m1", "```mused-tool-call {\"tool\":\"workspace.run_"),
                delta(3, "m1", "command\",\"arguments\":{}}\n```\n"),
                completed(4),
            ],
        ),
        (
            "widget token split",
            vec![
                json!({
                    "seq": 2, "event_name": "delta.text_append",
                    "payload": {
                        "session_id": SESSION, "message_id": "m1", "message_seq": 100,
                        "delta": "Pick one:\n[[hatch_wid",
                        "widgets": [{"id": "widget-11111111-2222-3333-4444-555555555555", "type": "choice", "options": [{"label": "Continue"}, {"label": "Explain more"}]}]
                    }
                }),
                delta(3, "m1", "get:widget-11111111-2222-3333-4444-555555555555]]\n"),
                completed(4),
            ],
        ),
        (
            "sandbox image link split",
            vec![
                delta(2, "m1", "see ![chart](sandbox://workspace/cha"),
                delta(3, "m1", "rt.png) done"),
                completed(4),
            ],
        ),
        (
            "plain link split",
            vec![
                delta(2, "m1", "see [the docs](https://example.com/do"),
                delta(3, "m1", "cs) and [note] here"),
                completed(4),
            ],
        ),
        (
            "inline code then plain",
            vec![
                delta(2, "m1", "use `cargo test` now "),
                delta(3, "m1", "and then "),
                delta(4, "m1", "ship it"),
                completed(5),
            ],
        ),
        (
            "commentary then main",
            vec![
                commentary_delta(2, "c1", "thinking "),
                commentary_delta(3, "c1", "out loud"),
                delta(4, "m1", "answer "),
                delta(5, "m1", "here"),
                completed(6),
            ],
        ),
        (
            "message id change",
            vec![
                delta(2, "m1", "first part"),
                delta(3, "m2", "\nsecond part"),
                delta(4, "m2", " continues"),
                completed(5),
            ],
        ),
        (
            "duplicate delta seq",
            vec![
                delta(2, "m1", "once "),
                delta(2, "m1", "once "),
                delta(3, "m1", "only"),
                completed(4),
            ],
        ),
        (
            "tool start done boundaries",
            vec![
                delta(2, "m1", "before "),
                delta(3, "m1", "tool"),
                json!({"seq": 4, "event_name": "delta.tool_start", "payload": {"session_id": SESSION, "tool_call_id": "tc1", "tool_name": "run_command"}}),
                delta(5, "m1", "during"),
                json!({"seq": 6, "event_name": "delta.tool_done", "payload": {"session_id": SESSION, "tool_call_id": "tc1", "tool_name": "run_command", "status": "completed", "output": "ok"}}),
                delta(7, "m1", "after"),
                completed(8),
            ],
        ),
        (
            "resource delta flushes and dedupes",
            vec![
                delta(2, "m1", "text before "),
                json!({
                    "seq": 3, "event_name": "delta.text_append",
                    "payload": {
                        "session_id": SESSION, "message_id": "m1", "message_seq": 100,
                        "delta": "with file ",
                        "resources": [{"path": "workspace/a.txt", "name": "a.txt"}]
                    }
                }),
                json!({
                    "seq": 4, "event_name": "delta.text_append",
                    "payload": {
                        "session_id": SESSION, "message_id": "m1", "message_seq": 100,
                        "delta": "again ",
                        "resources": [{"path": "workspace/a.txt", "name": "a.txt"}, {"path": "workspace/b.txt", "name": "b.txt"}]
                    }
                }),
                delta(5, "m1", "end"),
                completed(6),
            ],
        ),
        (
            "turn done after deltas",
            vec![
                delta(2, "m1", "final "),
                delta(3, "m1", "words"),
                json!({"seq": 4, "event_name": "delta.turn_done", "payload": {"session_id": SESSION}}),
            ],
        ),
    ];
    for (name, events) in fixtures {
        let (burst, _spaced) = assert_burst_matches_spaced(events).await;
        assert!(
            !burst.result.text.is_empty() || !burst.result.tool_calls.is_empty(),
            "fixture {name} produced nothing"
        );
        if name == "resource delta flushes and dedupes" {
            assert_eq!(
                resource_keys(&burst.result),
                vec!["workspace/a.txt".to_string(), "workspace/b.txt".to_string()]
            );
            assert_eq!(burst.downloads, 2);
        }
    }
}

#[tokio::test]
async fn tool_call_flush_deadline_still_fires() {
    // A complete local tool call followed by silence must flush at the
    // dispatch debounce, not wait for the turn timeout.
    let tmp = TempDir::new().unwrap();
    let events = vec![delta(
        2,
        "m1",
        "```mused-tool-call\n{\"tool\":\"workspace.run_command\",\"arguments\":{\"command\":\"ls\"}}\n```\n",
    )];
    let outcome = run_turn(&tmp, events, false, true, Duration::from_secs(30)).await;
    assert_eq!(outcome.result.tool_calls.len(), 1);
    assert!(
        outcome.elapsed < Duration::from_secs(5),
        "tool flush deadline took {:?}",
        outcome.elapsed
    );
}

#[tokio::test]
async fn spaced_deltas_are_not_delayed_or_merged() {
    let tmp = TempDir::new().unwrap();
    let mut events: Vec<Value> = (0..10).map(|i| delta(i + 2, "m1", "x ")).collect();
    events.push(completed(20));
    let outcome = run_turn(&tmp, events, true, false, Duration::from_secs(10)).await;
    assert_eq!(outcome.message_updates, 10);
    assert_eq!(outcome.result.text, "x ".repeat(10));
}

// ---------------------------------------------------------------------------
// Bench harness (ignored; driven by scripts/10wh/delta-coalesce.py)
// ---------------------------------------------------------------------------

fn bench_events(scenario: &str) -> Vec<Value> {
    match scenario {
        "typical_100" => {
            let mut events: Vec<Value> = (0..100)
                .map(|i| delta(i + 2, "m1", "the quick brown fox jumps over the lazy dog "))
                .collect();
            events.push(completed(200));
            events
        }
        "extreme_10000_200_resources" => {
            let mut events = Vec::with_capacity(10_201);
            let mut seq = 2i64;
            for i in 0..10_000 {
                if i % 50 == 49 {
                    let n = i / 50;
                    events.push(json!({
                        "seq": seq,
                        "event_name": "delta.text_append",
                        "payload": {
                            "session_id": SESSION,
                            "message_id": "m1",
                            "message_seq": 100,
                            "delta": "x",
                            "resources": [{
                                "path": format!("workspace/file-{n}.txt"),
                                "name": format!("file-{n}.txt"),
                            }]
                        }
                    }));
                } else {
                    events.push(delta(seq, "m1", "x"));
                }
                seq += 1;
            }
            events.push(completed(seq));
            events
        }
        other => panic!("unknown scenario {other}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "bench harness; run via scripts/10wh/delta-coalesce.py"]
async fn delta_coalesce_bench() {
    let scenario =
        std::env::var("MUSED_DELTA_BENCH_SCENARIO").unwrap_or_else(|_| "typical_100".into());
    let tmp = TempDir::new().unwrap();
    let events = bench_events(&scenario);
    let outcome = run_turn(&tmp, events, false, false, Duration::from_secs(60)).await;
    let keys = resource_keys(&outcome.result);
    let mut resource_hash = 0u64;
    for key in &keys {
        resource_hash = fnv(resource_hash, key.as_bytes());
        resource_hash = fnv(resource_hash, b"\n");
    }
    println!(
        "DELTA_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "elapsed_ms": outcome.elapsed.as_secs_f64() * 1000.0,
            "message_updates": outcome.message_updates,
            "thought_updates": outcome.thought_updates,
            "total_updates": outcome.total_updates,
            "text_hash": format!("{:016x}", outcome.text_hash),
            "text_len": outcome.text_len,
            "resources": keys.len(),
            "resource_hash": format!("{resource_hash:016x}"),
            "downloads": outcome.downloads,
            "tool_calls": outcome.result.tool_calls.len(),
            "errors": outcome.result.tool_call_parse_errors.len(),
        })
    );
}
