//! Ignored release bench harness for R7 history-replay prefetch +
//! plan-harvest dedupe + steering-cancel join registry, driven by
//! `scripts/10wh/history-plan-cancel-r7.py`.
//!
//! Uses only the public agent API present at base ec917cb, so the same
//! file builds the before binary (base + harness) and the after binary
//! (fix + harness). Fake backend/sink only; fresh temp tree per run;
//! no live backend, account, network, or real config/data.
//!
//! What is faked, exactly:
//!   * history: replay `feed` never downloads (disk index only), so a
//!     300ms download phase cannot occur in replay. The per-message
//!     lookup cost is faked with execute-only (unlistable) download
//!     buckets: every plain-leaf lookup stats the leaf in each such
//!     bucket before reaching the oldest bucket holding the images.
//!     20 assistant messages with distinct image links; typical 4k
//!     unlistable buckets, extreme 20k. Emitted chunk sequence must be
//!     identical before/after (hash over kinds + normalized texts).
//!   * plan: 500 main `plan.updated` + 500 `subagent.plan` updates,
//!     90% exact duplicates (a change every 10th), 100 entries typical
//!     / 1000 extreme. Final plan state per session must be identical;
//!     emitted plan count is reported (dedupe lowers it).
//!   * cancel: steering slash (`/status`) preempts a stalled turn;
//!     fake `chat.cancel` sleeps 500ms typical / 2000ms extreme.
//!     Timed phase is the slash response. The harness then proves the
//!     next dispatch starts only after the cancel completed, the
//!     cancel was delivered exactly once, and `shutdown` drains a
//!     second pending cancel (violations count as errors).
//!
//! Prints one `HISTORY_PLAN_CANCEL_R7_JSON {...}` line per run.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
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
    ClientCapabilities, InitializeParams, SessionLoadParams, SessionNewParams, SessionPromptParams,
    SessionSteeringParams, SessionUpdate,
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
    history: Mutex<Value>,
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
        env.insert(
            "MUSED_DOWNLOAD_DIR".into(),
            tmp.path().join("downloads").display().to_string(),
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
            history: Mutex::new(json!({ "chat_events": [] })),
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
            "session.start" => {
                json!({ "session": { "session_id": "muse-sess-1", "title": "New Chat" } })
            }
            "model.get" => json!({
                "selected_model": "muse-pro",
                "display_name": "Muse Pro",
                "context_window_tokens": 200000,
                "available_models": [{ "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 }]
            }),
            "config.get" => {
                json!({ "llm": { "reasoning": { "root_agent": { "effort": "medium" } } } })
            }
            "chat.history" => self.history.lock().await.clone(),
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
    updates: Mutex<Vec<(String, SessionUpdate)>>,
}

#[async_trait]
impl AcpClientSink for FakeSink {
    async fn session_update(&self, session_id: &str, update: SessionUpdate) {
        self.updates
            .lock()
            .await
            .push((session_id.to_string(), update));
    }
    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        None
    }
    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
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
    tmp: TempDir,
    agent: Arc<MuseACPAgent>,
    backend: Arc<FakeBackend>,
    sink: Arc<FakeSink>,
    cwd: String,
    session_id: String,
}

impl Fixture {
    async fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let workspace = tmp.path().join("project");
        fs::create_dir_all(&workspace).unwrap();
        let backend = FakeBackend::new(&tmp);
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
        let caps: ClientCapabilities = serde_json::from_value(json!({
            "session": { "subagents": true }
        }))
        .unwrap();
        let _ = agent
            .initialize(InitializeParams {
                client_capabilities: Some(caps),
                ..Default::default()
            })
            .await;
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
            tmp,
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
    async fn report(
        &self,
        scenario: &str,
        elapsed_ms: f64,
        errors: usize,
        digest_src: String,
        extra_counts: BTreeMap<String, usize>,
    ) {
        let mut counts = extra_counts;
        for (m, _, _) in self.backend.calls.lock().await.iter() {
            *counts.entry(m.clone()).or_insert(0) += 1;
        }
        counts.remove("egress.approvals");
        let line = json!({
            "scenario": scenario,
            "elapsed_ms": elapsed_ms,
            "errors": errors,
            "counts": counts,
            "output_hash": fnv1a_hex(&digest_src),
        });
        println!("HISTORY_PLAN_CANCEL_R7_JSON {line}");
    }
}

fn delta(seq: i64, msg: &str, text: &str) -> Value {
    json!({ "seq": seq, "event_name": "delta.text", "payload": { "session_id": "muse-sess-1", "message_id": msg, "delta": text, "chat_event_seq": seq } })
}
fn done(seq: i64) -> Value {
    json!({ "seq": seq, "event_name": "task.status", "payload": { "session_id": "muse-sess-1", "status": "completed", "chat_event_seq": seq } })
}

async fn history_scenario(scenario: &str, unlisted_buckets: usize) {
    let fx = Fixture::new().await;
    // Muse session id is "muse-sess-1"; bucket leaf = first 8 chars.
    let bucket_leaf = "muse-ses";
    let dl = fx.backend.paths.download_dir.clone();
    // Oldest bucket (sorts last) holds the 20 images.
    let real_bucket = dl.join("d000000").join(bucket_leaf);
    fs::create_dir_all(&real_bucket).unwrap();
    for i in 0..20 {
        fs::write(real_bucket.join(format!("img-{i}.png")), b"png").unwrap();
    }
    // Unlistable buckets: execute-only, so plain-leaf lookups stat
    // through every one before reaching the real bucket.
    for b in 1..=unlisted_buckets {
        let bucket = dl.join(format!("d{b:06}")).join(bucket_leaf);
        fs::create_dir_all(&bucket).unwrap();
        fs::set_permissions(&bucket, fs::Permissions::from_mode(0o111)).unwrap();
    }
    let mut events = Vec::new();
    let mut seq = 1i64;
    for i in 0..20 {
        if i == 10 {
            events.push(json!({ "seq": seq, "event_name": "message.user", "payload": { "role": "user", "content": "again please" } }));
            seq += 1;
        }
        let img = if i == 10 { 0 } else { i };
        events.push(json!({
            "seq": seq, "event_name": "message.assistant",
            "payload": { "role": "assistant", "content": format!("msg {i} ![img{img}](sandbox://workspace/your_files/img-{img}.png) tail {i}") }
        }));
        seq += 1;
        if i == 0 || i == 10 {
            // Structured duplicate of the inline image: dedupe via
            // rendered_inline_paths must skip it (both halves).
            events.push(json!({
                "seq": seq, "event_name": "delta.presentation",
                "payload": { "kind": "image", "data": { "images": [{
                    "label": "img0", "mime": "image/png", "byte_len": 3, "missing": false,
                    "path": "sandbox://workspace/your_files/img-0.png"
                }] } }
            }));
            seq += 1;
        }
    }
    *fx.backend.history.lock().await = json!({ "chat_events": events });
    let start = Instant::now();
    fx.agent
        .session_load(SessionLoadParams {
            session_id: fx.session_id.clone(),
            cwd: fx.cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let tmp_prefix = fx.tmp.path().display().to_string();
    let mut digest = String::new();
    let mut chunks = 0usize;
    for (sid, update) in fx.sink.updates.lock().await.iter() {
        let v = serde_json::to_value(update).unwrap();
        let kind = v["sessionUpdate"].as_str().unwrap_or("");
        if kind == "available_commands_update" || kind == "usage_update" {
            continue;
        }
        chunks += 1;
        digest.push_str(sid);
        digest.push('|');
        digest.push_str(
            &serde_json::to_string(&v)
                .unwrap()
                .replace(&tmp_prefix, "TMP"),
        );
        digest.push('\n');
    }
    // Restore permissions so TempDir cleanup is fast/reliable.
    for b in 1..=unlisted_buckets {
        let bucket = dl.join(format!("d{b:06}")).join(bucket_leaf);
        let _ = fs::set_permissions(&bucket, fs::Permissions::from_mode(0o755));
    }
    let mut extra = BTreeMap::new();
    extra.insert("replay_chunks".to_string(), chunks);
    fx.report(scenario, elapsed_ms, 0, digest, extra).await;
}

fn plan_entries(n: usize, version: usize) -> Value {
    Value::Array(
        (0..n)
            .map(|i| {
                json!({
                    "content": format!("step {i} v{version} {}", "x".repeat(40)),
                    "priority": "medium",
                    "status": if i == 0 && version % 2 == 1 { "in_progress" } else { "pending" },
                })
            })
            .collect(),
    )
}

async fn plan_scenario(scenario: &str, entries: usize) {
    let fx = Fixture::new().await;
    fx.queue(vec![VecDeque::from(vec![
        delta(12, "m1", "setup-ok"),
        done(13),
    ])])
    .await;
    assert_eq!(fx.prompt("setup").await, "end_turn");
    fx.sink.updates.lock().await.clear();
    let mut events: Vec<Value> = Vec::new();
    let mut seq = 100i64;
    events.push(json!({ "seq": seq, "event_name": "subagent.started", "payload": { "session_id": "muse-sess-1", "subagent_id": "qa-1", "title": "QA", "chat_event_seq": seq } }));
    seq += 1;
    for i in 0..500usize {
        let version = i / 10; // 90% exact duplicates
        events.push(json!({ "seq": seq, "event_name": "plan.updated", "payload": {
            "session_id": "muse-sess-1", "plan_id": "main-plan", "entries": plan_entries(entries, version), "chat_event_seq": seq } }));
        seq += 1;
        events.push(json!({ "seq": seq, "event_name": "subagent.plan", "payload": {
            "session_id": "muse-sess-1", "subagent_id": "qa-1", "plan_id": "sub-plan", "entries": plan_entries(entries, version), "chat_event_seq": seq } }));
        seq += 1;
    }
    events.push(json!({ "seq": seq, "event_name": "subagent.completed", "payload": { "session_id": "muse-sess-1", "subagent_id": "qa-1", "chat_event_seq": seq } }));
    seq += 1;
    events.push(delta(seq, "m2", "plan-done"));
    events.push(done(seq + 1));
    fx.queue(vec![VecDeque::from(events)]).await;
    let start = Instant::now();
    let stop = fx.prompt("plan please").await;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    // Final plan state per session + non-plan sequence; plan emit
    // count reported separately (dedupe legitimately lowers it).
    let mut final_plans: BTreeMap<String, String> = BTreeMap::new();
    let mut digest = format!("stop={stop}\n");
    let mut plan_emits = 0usize;
    for (sid, update) in fx.sink.updates.lock().await.iter() {
        let v = serde_json::to_value(update).unwrap();
        let kind = v["sessionUpdate"].as_str().unwrap_or("").to_string();
        if kind == "plan" {
            plan_emits += 1;
            final_plans.insert(sid.clone(), serde_json::to_string(&v).unwrap());
        } else if kind != "usage_update" {
            digest.push_str(&format!("{sid}|{}\n", serde_json::to_string(&v).unwrap()));
        }
    }
    for (sid, plan) in &final_plans {
        digest.push_str(&format!("final-plan {sid} {plan}\n"));
    }
    let mut extra = BTreeMap::new();
    extra.insert("plan_emits".to_string(), plan_emits);
    fx.report(scenario, elapsed_ms, 0, digest, extra).await;
}

async fn cancel_scenario(scenario: &str, cancel_ms: u64) {
    let fx = Fixture::new().await;
    let mut errors = 0usize;
    fx.queue(vec![VecDeque::from(vec![
        delta(12, "m1", "setup-ok"),
        done(13),
    ])])
    .await;
    assert_eq!(fx.prompt("setup").await, "end_turn");
    // Stalled active turn, preempted by a steering slash command.
    fx.queue(vec![
        VecDeque::from(vec![
            delta(14, "m2", "working"),
            json!({ "_hold_ms": 15000 }),
        ]),
        VecDeque::from(vec![delta(20, "m3", "next-ok"), done(21)]),
        VecDeque::from(vec![
            delta(22, "m4", "working2"),
            json!({ "_hold_ms": 15000 }),
        ]),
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
    while fx.backend.count("chat.stream").await < 2 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    fx.backend.set_delay("chat.cancel", cancel_ms).await;
    let streams_before = fx.backend.count("chat.stream").await;
    let start = Instant::now();
    let slash_stop = fx
        .agent
        .session_steering(SessionSteeringParams {
            session_id: fx.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/status" })],
            message: None,
        })
        .await
        .unwrap()
        .stop_reason;
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let active_stop = active.await.unwrap();
    // Next dispatch must join the pending cancel first, exactly once.
    let next_stop = fx.prompt("next").await;
    {
        let calls = fx.backend.calls.lock().await;
        let cancels: Vec<_> = calls
            .iter()
            .filter(|(m, _, _)| m == "chat.cancel")
            .collect();
        if cancels.len() != 1 {
            errors += 1;
            eprintln!("cancel count {} != 1", cancels.len());
        }
        let streams: Vec<_> = calls
            .iter()
            .filter(|(m, _, _)| m == "chat.stream")
            .collect();
        if streams.len() != streams_before + 1 {
            errors += 1;
            eprintln!("stream count {} != {}", streams.len(), streams_before + 1);
        }
        if let (Some(cancel), Some(stream)) = (cancels.first(), streams.last()) {
            if stream.1 + Duration::from_millis(2) < cancel.2 {
                errors += 1;
                eprintln!("dispatch started before pending cancel completed");
            }
        }
    }
    // Second pending cancel must be drained by shutdown.
    let agent = Arc::clone(&fx.agent);
    let sid = fx.session_id.clone();
    let active2 = tokio::spawn(async move {
        agent
            .session_prompt(SessionPromptParams {
                session_id: sid,
                prompt: vec![json!({ "type": "text", "text": "long task 2" })],
            })
            .await
            .unwrap()
            .stop_reason
    });
    while fx.backend.count("chat.stream").await < streams_before + 2 {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    let slash2_stop = fx
        .agent
        .session_steering(SessionSteeringParams {
            session_id: fx.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "/status" })],
            message: None,
        })
        .await
        .unwrap()
        .stop_reason;
    let _ = active2.await.unwrap();
    fx.agent.shutdown().await;
    let cancel_total = fx.backend.count("chat.cancel").await;
    if cancel_total != 2 {
        errors += 1;
        eprintln!("cancel total {cancel_total} != 2 after shutdown");
    }
    let mut kinds = Vec::new();
    for (_, update) in fx.sink.updates.lock().await.iter() {
        let v = serde_json::to_value(update).unwrap();
        kinds.push(v["sessionUpdate"].as_str().unwrap_or("").to_string());
    }
    let digest =
        format!("stops={slash_stop},{active_stop},{next_stop},{slash2_stop} kinds={kinds:?}");
    fx.report(scenario, elapsed_ms, errors, digest, BTreeMap::new())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "bench harness driven by scripts/10wh/history-plan-cancel-r7.py"]
async fn history_plan_cancel_r7_bench() {
    let scenario = std::env::var("MUSED_HISTORY_PLAN_CANCEL_R7_SCENARIO")
        .unwrap_or_else(|_| "typical_history".into());
    match scenario.as_str() {
        "typical_history" => history_scenario(&scenario, 4_000).await,
        "extreme_history" => history_scenario(&scenario, 20_000).await,
        "typical_plan" => plan_scenario(&scenario, 100).await,
        "extreme_plan" => plan_scenario(&scenario, 1_000).await,
        "typical_cancel" => cancel_scenario(&scenario, 500).await,
        "extreme_cancel" => cancel_scenario(&scenario, 2_000).await,
        other => panic!("unknown scenario {other}"),
    }
}
