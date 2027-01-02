//! Ignored release bench harness for steering-cancel overlap +
//! session-seq store coalescing, driven by
//! `scripts/10wh/steering-seq.py`.
//!
//! Uses only the public agent API present at base 3f0acb0, so the same
//! file builds the "before" binary in a base checkout and the "after"
//! binary here. Fake backend only: scripted per-method delays
//! (`chat.cancel`, `chat.history` prep), scripted event streams, and a
//! deterministic `sessions.json` fixture (100 or 10k records) in a fresh
//! temp tree. No live backend, account, network, or real config.
//!
//! Scenarios (`MUSED_STEERING_SEQ_BENCH_SCENARIO`):
//!   typical_steering  cancel 100ms, prep (proactive history) 100ms,
//!                     store 100 records. Before: cancel serial, then
//!                     prep. After: prep overlaps cancel.
//!   typical_store     20 tool rounds, store 100 records. Before: one
//!                     seq upsert per round (+ preamble). After: one
//!                     coalesced upsert per turn.
//!   extreme_steering  cancel 1000ms, prep 100ms, store 10k records.
//!   extreme_store     20 tool rounds, store 10k records.
//!
//! Prints one `STEERING_SEQ_BENCH_JSON {...}` line: elapsed ms, error
//! count, backend call counts, and a deterministic-output hash (stop
//! reasons, sink update kinds + agent texts, final stored seqs/record
//! count; never timestamps or temp paths), so before/after must match
//! exactly.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Map, Value};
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

struct FakeEventStream {
    events: VecDeque<Value>,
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
    delays_ms: Mutex<BTreeMap<String, u64>>,
    calls: Mutex<Vec<(String, Instant, Instant)>>,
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
        env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
        env.insert("MUSED_TOOL_CALL_DISPATCH_DEBOUNCE_MS".into(), "0".into());
        let paths = resolve_paths(Some(&env));
        Arc::new(Self {
            paths,
            env,
            delays_ms: Mutex::new(BTreeMap::new()),
            calls: Mutex::new(Vec::new()),
            turn_streams: Mutex::new(VecDeque::new()),
        })
    }

    async fn set_delay(&self, method: &str, ms: u64) {
        self.delays_ms.lock().await.insert(method.to_string(), ms);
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

    async fn count(&self, method: &str) -> usize {
        self.calls
            .lock()
            .await
            .iter()
            .filter(|(m, _, _)| m == method)
            .count()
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
        let start = Instant::now();
        self.delay(method).await;
        self.calls
            .lock()
            .await
            .push((method.to_string(), start, Instant::now()));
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
            "config.get" => json!({
                "llm": { "reasoning": { "root_agent": { "effort": "medium" } } }
            }),
            // One already-delivered event: history max = 11, nothing missed.
            "chat.history" => json!({ "chat_events": [
                { "seq": 11, "event_name": "message.assistant",
                  "payload": { "role": "assistant", "content": "old" } }
            ] }),
            "sessions.get" => json!({ "title": "Existing Chat" }),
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
        let start = Instant::now();
        self.delay(method).await;
        self.calls
            .lock()
            .await
            .push((method.to_string(), start, Instant::now()));
        Ok(())
    }

    async fn open_subscription(
        &self,
        method: &str,
        _body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Box<dyn MuseEventStream>, MusedError> {
        let now = Instant::now();
        self.calls.lock().await.push((method.to_string(), now, now));
        let events = self
            .turn_streams
            .lock()
            .await
            .pop_front()
            .unwrap_or_default();
        Ok(Box::new(FakeEventStream { events }))
    }

    async fn download_raw(&self, _r: &str, _d: &Path, _m: Option<u64>) -> Result<u64, MusedError> {
        Ok(0)
    }

    async fn upload_file(&self, _l: &Path, _r: Option<&str>) -> Result<Value, MusedError> {
        Ok(json!({ "ok": true }))
    }

    async fn upload_bytes(
        &self,
        raw: &[u8],
        _f: &str,
        _r: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({ "size_bytes": raw.len() }))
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
        Some("vm-bench-1".into())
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
        _n: Option<&[String]>,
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

struct FakeSink {
    updates: Mutex<Vec<SessionUpdate>>,
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, _session_id: &str, update: SessionUpdate) {
        self.updates.lock().await.push(update);
    }
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

fn hex64(n: u64) -> String {
    format!("{n:064x}")
}

/// Seed `sessions.json` with `n` records; `session/new` adds one more,
/// so callers seed `total - 1` for an exact record count.
fn seed_store(path: &Path, n: usize) {
    let mut sessions = BTreeMap::new();
    for i in 0..n {
        let sid = format!("acp-session-{i:05}");
        let mut blocks = Map::new();
        for b in 0..2 {
            blocks.insert(format!("block-{b}"), json!(hex64(i as u64 * 10 + b)));
        }
        sessions.insert(
            sid.clone(),
            json!({
                "session_id": sid,
                "muse_session_id": format!("muse-thread-{i:05}"),
                "cwd": format!("/bench/project-{}", i % 37),
                "mode": "auto_edits",
                "title": format!("Bench session {i}"),
                "archived": false,
                "preamble_hash": hex64(i as u64 + 7),
                "preamble_block_hashes": blocks,
                "last_delivered_seq": 1000 + i as i64,
                "last_chat_event_seq": 2000 + i as i64,
                "created_at": 1_700_000_000.0 + i as f64,
                "updated_at": 1_700_100_000.0 + i as f64,
                "bench_extra": {"keep": i},
            }),
        );
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    let mut content = serde_json::to_string(&json!({"version": 1, "sessions": sessions})).unwrap();
    content.push('\n');
    fs::write(path, content).unwrap();
}

fn delta(seq: i64, msg: &str, text: &str) -> Value {
    json!({
        "seq": seq,
        "event_name": "delta.text",
        "payload": {
            "session_id": "muse-sess-1",
            "message_id": msg,
            "delta": text,
            "chat_event_seq": seq,
        }
    })
}

fn done(seq: i64) -> Value {
    json!({
        "seq": seq,
        "event_name": "task.status",
        "payload": { "session_id": "muse-sess-1", "status": "completed", "chat_event_seq": seq }
    })
}

fn fnv1a_hex(input: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in input.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

struct Fixture {
    _tmp: TempDir,
    agent: Arc<MuseACPAgent>,
    backend: Arc<FakeBackend>,
    sink: Arc<FakeSink>,
    cwd: String,
    session_id: String,
}

impl Fixture {
    async fn new(store_records: usize) -> Self {
        let tmp = TempDir::new().unwrap();
        let workspace = tmp.path().join("project");
        fs::create_dir_all(&workspace).unwrap();
        fs::write(workspace.join("note.txt"), "bench-note\n").unwrap();
        let backend = FakeBackend::new(&tmp);
        seed_store(&backend.paths.sessions_file, store_records - 1);
        let sink = Arc::new(FakeSink {
            updates: Mutex::new(Vec::new()),
        });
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
        Self {
            cwd: workspace.display().to_string(),
            session_id: sess.session_id,
            _tmp: tmp,
            agent,
            backend,
            sink,
        }
    }

    async fn queue(&self, streams: Vec<VecDeque<Value>>) {
        let mut ts = self.backend.turn_streams.lock().await;
        for s in streams {
            ts.push_back(s);
        }
    }

    async fn prompt(&self, text: &str) -> String {
        self.agent
            .session_prompt(SessionPromptParams {
                session_id: self.session_id.clone(),
                prompt: vec![json!({ "type": "text", "text": text })],
            })
            .await
            .unwrap()
            .stop_reason
    }

    async fn report(&self, scenario: &str, elapsed_ms: f64, stops: &[String]) {
        let mut counts = BTreeMap::new();
        for (m, _, _) in self.backend.calls.lock().await.iter() {
            *counts.entry(m.clone()).or_insert(0usize) += 1;
        }
        let mut kinds = Vec::new();
        let mut texts = Vec::new();
        for update in self.sink.updates.lock().await.iter() {
            let v = serde_json::to_value(update).unwrap();
            kinds.push(v["sessionUpdate"].as_str().unwrap_or("").to_string());
            if let SessionUpdate::AgentMessageChunk { content } = update {
                texts.push(content.text.clone());
            }
        }
        let record = self
            .agent
            .session_store
            .get(&self.session_id)
            .unwrap()
            .expect("stored session");
        let total = self.agent.session_store.all().unwrap().len();
        let digest_src = format!(
            "stops={stops:?} kinds={kinds:?} texts={texts:?} \
             delivered={:?} chat={:?} preamble={} title={:?} total={total}",
            record.last_delivered_seq,
            record.last_chat_event_seq,
            record.preamble_hash.is_some(),
            record.title,
        );
        let line = json!({
            "scenario": scenario,
            "elapsed_ms": elapsed_ms,
            "errors": 0,
            "counts": counts,
            "output_hash": fnv1a_hex(&digest_src),
            "cwd_present": !self.cwd.is_empty(),
        });
        println!("STEERING_SEQ_BENCH_JSON {line}");
    }
}

async fn steering_scenario(
    scenario: &str,
    cancel_ms: u64,
    prep_ms: u64,
    store_records: usize,
) -> (f64, Fixture) {
    let fx = Fixture::new(store_records).await;
    // Setup turn: establishes preamble + tracked seq 13. Seqs must be
    // past the fake history max (11): events at/below the baseline are
    // replay-filtered, so a setup done at seq 11 never completes the
    // turn and it burns the whole turn_timeout instead.
    fx.queue(vec![VecDeque::from(vec![
        delta(12, "m1", "setup-ok"),
        done(13),
    ])])
    .await;
    let setup_start = Instant::now();
    assert_eq!(fx.prompt("setup").await, "end_turn");
    assert!(
        setup_start.elapsed() < Duration::from_secs(5),
        "setup turn must complete on its done event, not the turn deadline"
    );

    // Active turn stalls; steering preempts it.
    fx.queue(vec![
        VecDeque::from(vec![
            delta(14, "m2", "working"),
            json!({ "_hold_ms": 15000 }),
        ]),
        VecDeque::from(vec![delta(20, "m3", "steered-ok"), done(21)]),
    ])
    .await;
    let agent = Arc::clone(&fx.agent);
    let sid = fx.session_id.clone();
    let active = tokio::spawn(async move {
        agent
            .session_prompt(SessionPromptParams {
                session_id: sid,
                prompt: vec![json!({ "type": "text", "text": "long task" })],
            })
            .await
            .unwrap()
            .stop_reason
    });
    // Wait until the active turn dispatched, then arm the fake phases:
    // chat.cancel = cancel phase, chat.history = dispatch prep phase
    // (proactive catch-up joined before dispatch).
    while fx.backend.count("chat.stream").await < 2 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    fx.backend.set_delay("chat.cancel", cancel_ms).await;
    fx.backend.set_delay("chat.history", prep_ms).await;

    let start = Instant::now();
    let steered = fx
        .agent
        .session_steering(SessionSteeringParams {
            session_id: fx.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "redirect now" })],
            message: None,
        })
        .await
        .unwrap()
        .stop_reason;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let active_stop = active.await.unwrap();
    assert_eq!(active_stop, "cancelled");
    assert_eq!(steered, "end_turn");
    fx.report(scenario, elapsed_ms, &[active_stop, steered])
        .await;
    (elapsed_ms, fx)
}

async fn store_scenario(scenario: &str, store_records: usize) {
    const ROUNDS: i64 = 20;
    let fx = Fixture::new(store_records).await;
    let mut streams = Vec::new();
    for round in 0..ROUNDS - 1 {
        let seq = 100 + round;
        streams.push(VecDeque::from(vec![
            delta(
                seq,
                &format!("m{round}"),
                "```mused-tool-call\n{\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"note.txt\"}}\n```\n",
            ),
            json!({
                "seq": seq,
                "event_name": "delta.message_done",
                "payload": { "session_id": "muse-sess-1", "message_id": format!("m{round}"), "chat_event_seq": seq }
            }),
        ]));
    }
    streams.push(VecDeque::from(vec![
        delta(100 + ROUNDS - 1, "m-final", "store-done"),
        done(100 + ROUNDS),
    ]));
    fx.queue(streams).await;

    let start = Instant::now();
    let stop = fx.prompt("read the note repeatedly").await;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(stop, "end_turn");
    assert_eq!(fx.backend.count("chat.stream").await, ROUNDS as usize);
    fx.report(scenario, elapsed_ms, &[stop]).await;
    fx.agent.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release bench harness; run via scripts/10wh/steering-seq.py"]
async fn steering_seq_bench() {
    let scenario = std::env::var("MUSED_STEERING_SEQ_BENCH_SCENARIO")
        .unwrap_or_else(|_| "typical_steering".into());
    match scenario.as_str() {
        "typical_steering" => {
            let (_, fx) = steering_scenario(&scenario, 100, 100, 100).await;
            fx.agent.shutdown().await;
        }
        "typical_store" => store_scenario(&scenario, 100).await,
        "extreme_steering" => {
            let (_, fx) = steering_scenario(&scenario, 1000, 100, 10_000).await;
            fx.agent.shutdown().await;
        }
        "extreme_store" => store_scenario(&scenario, 10_000).await,
        other => panic!("unknown scenario {other}"),
    }
}

/// Regression: steering prep (300ms proactive history) overlaps the
/// preempted turn's `chat.cancel` (300ms) instead of serializing after
/// it, dispatch still waits for the cancel, and the coalesced seq
/// flush is durable by the time the steering prompt returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steering_cancel_overlaps_prep_and_seq_flushes() {
    let (elapsed_ms, fx) = steering_scenario("regression", 300, 300, 10).await;
    assert!(
        elapsed_ms < 520.0,
        "prep must overlap cancel (serial would be >=600ms), took {elapsed_ms:.0}ms"
    );
    let calls = fx.backend.calls.lock().await.clone();
    let cancel_end = calls
        .iter()
        .find(|(m, _, _)| m == "chat.cancel")
        .map(|(_, _, end)| *end)
        .expect("chat.cancel called");
    let dispatch_start = calls
        .iter()
        .rfind(|(m, _, _)| m == "chat.stream")
        .map(|(_, start, _)| *start)
        .expect("steering chat.stream dispatched");
    assert!(
        dispatch_start >= cancel_end,
        "steering dispatch must wait for the preempted turn's cancel"
    );
    let record = fx
        .agent
        .session_store
        .get(&fx.session_id)
        .unwrap()
        .expect("stored session");
    assert_eq!(record.last_delivered_seq, Some(21));
    assert_eq!(record.last_chat_event_seq, Some(21));
    fx.agent.shutdown().await;
}
