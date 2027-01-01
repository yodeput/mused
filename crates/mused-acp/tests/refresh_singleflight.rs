//! Model/config refresh single-flight, negative-cache, and reload tests.
//!
//! The ignored `refresh_singleflight_bench` test is driven by
//! `scripts/10wh/refresh-singleflight.py`. It uses only the public agent
//! API and a local counting fake backend, so the same harness compiles and
//! runs against the code before and after the refresh change. No live or
//! installed backend, account, network, or real config/data is touched:
//! every run uses a fresh temp config/data/home tree.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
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
    SessionConfigOptionSelect, SessionLoadParams, SessionNewParams, SessionPromptParams,
    SessionUpdate,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::MusedError;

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

struct FakeBackend {
    paths: MusedPaths,
    env: EnvMap,
    delay_ms: AtomicU64,
    fail_model: AtomicBool,
    fail_config: AtomicBool,
    model_rpc: AtomicUsize,
    config_rpc: AtomicUsize,
    session_start_rpc: AtomicUsize,
    next_session: AtomicUsize,
    effort: Mutex<String>,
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
            delay_ms: AtomicU64::new(0),
            fail_model: AtomicBool::new(false),
            fail_config: AtomicBool::new(false),
            model_rpc: AtomicUsize::new(0),
            config_rpc: AtomicUsize::new(0),
            session_start_rpc: AtomicUsize::new(0),
            next_session: AtomicUsize::new(0),
            effort: Mutex::new("medium".into()),
        })
    }

    fn set_delay_ms(&self, delay_ms: u64) {
        self.delay_ms.store(delay_ms, Ordering::SeqCst);
    }

    fn set_failures(&self, fail_model: bool, fail_config: bool) {
        self.fail_model.store(fail_model, Ordering::SeqCst);
        self.fail_config.store(fail_config, Ordering::SeqCst);
    }

    fn refresh_rpc(&self) -> usize {
        self.model_rpc.load(Ordering::SeqCst) + self.config_rpc.load(Ordering::SeqCst)
    }

    async fn refresh_delay(&self) {
        let delay_ms = self.delay_ms.load(Ordering::SeqCst);
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }
}

#[async_trait]
impl MuseBackend for FakeBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        _query: Option<&[(String, String)]>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        match method {
            "model.get" => {
                self.model_rpc.fetch_add(1, Ordering::SeqCst);
                self.refresh_delay().await;
                if self.fail_model.load(Ordering::SeqCst) {
                    Err(MusedError::Validation("fake model.get failure".into()))
                } else {
                    Ok(json!({
                        "selected_model": "muse-pro",
                        "display_name": "Muse Pro",
                        "context_window_tokens": 200000,
                        "available_models": [
                            { "id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 200000 },
                            { "id": "auto/auto", "display_name": "Auto", "context_window_tokens": 200000 }
                        ]
                    }))
                }
            }
            "config.get" => {
                self.config_rpc.fetch_add(1, Ordering::SeqCst);
                self.refresh_delay().await;
                if self.fail_config.load(Ordering::SeqCst) {
                    Err(MusedError::Validation("fake config.get failure".into()))
                } else {
                    let effort = self.effort.lock().await.clone();
                    Ok(json!({
                        "llm": { "reasoning": { "root_agent": { "effort": effort } } }
                    }))
                }
            }
            "session.start" => {
                self.session_start_rpc.fetch_add(1, Ordering::SeqCst);
                let n = self.next_session.fetch_add(1, Ordering::SeqCst) + 1;
                Ok(json!({
                    "session": { "session_id": format!("muse-sess-{n}"), "title": "New Chat" }
                }))
            }
            "config.update" => {
                if let Some(effort) = body
                    .and_then(|b| b.pointer("/llm/reasoning/root_agent/effort"))
                    .and_then(|v| v.as_str())
                {
                    *self.effort.lock().await = effort.to_string();
                }
                Ok(json!({ "ok": true }))
            }
            "chat.history" => Ok(json!({ "chat_events": [] })),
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
        Err(MusedError::Validation("fake backend has no stream".into()))
    }

    async fn download_raw(
        &self,
        _remote_path: &str,
        _dest: &Path,
        _max_bytes: Option<u64>,
    ) -> Result<u64, MusedError> {
        Err(MusedError::Validation(
            "fake backend has no downloads".into(),
        ))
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
        Some("vm-fake".into())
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
        Ok(json!({ "synced": [] }))
    }

    fn paths(&self) -> &MusedPaths {
        &self.paths
    }

    fn env(&self) -> Option<&EnvMap> {
        Some(&self.env)
    }
}

fn make_agent(tmp: &TempDir) -> (Arc<MuseACPAgent>, Arc<FakeBackend>, Arc<FakeSink>, String) {
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let backend = FakeBackend::new(tmp);
    let sink = Arc::new(FakeSink {
        updates: Mutex::new(Vec::new()),
    });
    let agent = Arc::new(MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::clone(&sink) as Arc<dyn AcpClientSink>,
        Some(AcpMode::Ask),
    ));
    (agent, backend, sink, ws.display().to_string())
}

fn current_value<'a>(options: &'a [SessionConfigOptionSelect], id: &str) -> &'a str {
    options
        .iter()
        .find(|option| option.id == id)
        .map(|option| option.current_value.as_str())
        .unwrap_or("")
}

fn options_hash(options: &[SessionConfigOptionSelect]) -> String {
    // FNV-1a over the Debug form: deterministic across processes and sides.
    let text = format!("{options:?}");
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

async fn config_notifications(sink: &FakeSink) -> Vec<Vec<SessionConfigOptionSelect>> {
    sink.updates
        .lock()
        .await
        .iter()
        .filter_map(|(_, update)| match update {
            SessionUpdate::ConfigOptionUpdate { config_options } => Some(config_options.clone()),
            _ => None,
        })
        .collect()
}

fn initial_two_options() -> Option<Vec<Value>> {
    Some(vec![
        json!({ "id": "model", "value": "muse-pro" }),
        json!({ "id": "thought_level", "value": "high" }),
    ])
}

async fn reload(agent: &MuseACPAgent, session_id: &str) {
    agent
        .session_prompt(SessionPromptParams {
            session_id: session_id.to_string(),
            prompt: vec![json!({ "type": "text", "text": "/reload" })],
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn concurrent_session_new_joins_one_refresh_round() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(150);

    let mut handles = Vec::new();
    for _ in 0..32 {
        let agent = Arc::clone(&agent);
        let cwd = cwd.clone();
        handles.push(tokio::spawn(async move {
            agent
                .session_new(SessionNewParams {
                    cwd,
                    ..Default::default()
                })
                .await
                .unwrap()
        }));
    }
    let mut hashes = Vec::new();
    for handle in handles {
        let result = handle.await.unwrap();
        assert_eq!(current_value(&result.config_options, "model"), "muse-pro");
        assert_eq!(
            current_value(&result.config_options, "thought_level"),
            "medium"
        );
        hashes.push(options_hash(&result.config_options));
    }
    assert!(hashes.iter().all(|hash| hash == &hashes[0]));
    assert_eq!(backend.model_rpc.load(Ordering::SeqCst), 1);
    assert_eq!(backend.config_rpc.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn total_failure_negative_cache_stale_defaults_and_expiry() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);
    backend.set_failures(true, true);

    let first = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&first.config_options, "model"), "auto/auto");
    assert_eq!(
        current_value(&first.config_options, "thought_level"),
        "medium"
    );
    assert_eq!(backend.refresh_rpc(), 2);

    let second = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        options_hash(&second.config_options),
        options_hash(&first.config_options)
    );
    assert_eq!(
        backend.refresh_rpc(),
        2,
        "total failure must be negative-cached instead of retrying every build"
    );

    // The negative cache is about five seconds; after it expires the next
    // build retries exactly one more round and still serves stale defaults.
    tokio::time::sleep(Duration::from_millis(5_200)).await;
    let third = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        options_hash(&third.config_options),
        options_hash(&first.config_options)
    );
    assert_eq!(backend.refresh_rpc(), 4);
}

#[tokio::test]
async fn partial_failure_preserves_success_and_success_ttl() {
    // model.get succeeds, config.get fails: model applies, effort stays at
    // the stale default, and the partial success still starts the 60s TTL.
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);
    backend.set_failures(false, true);
    let first = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&first.config_options, "model"), "muse-pro");
    assert_eq!(
        current_value(&first.config_options, "thought_level"),
        "medium"
    );
    assert_eq!(backend.refresh_rpc(), 2);
    let second = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        options_hash(&second.config_options),
        options_hash(&first.config_options)
    );
    assert_eq!(backend.refresh_rpc(), 2);

    // config.get succeeds, model.get fails: effort applies, model stays at
    // the stale default, and the partial success still starts the 60s TTL.
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);
    backend.set_failures(true, false);
    *backend.effort.lock().await = "high".into();
    let first = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&first.config_options, "model"), "auto/auto");
    assert_eq!(
        current_value(&first.config_options, "thought_level"),
        "high"
    );
    assert_eq!(backend.refresh_rpc(), 2);
    let second = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        options_hash(&second.config_options),
        options_hash(&first.config_options)
    );
    assert_eq!(backend.refresh_rpc(), 2);
}

#[tokio::test]
async fn reload_forces_bypass_of_ttl_and_negative_cache() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);

    let session = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(backend.refresh_rpc(), 2);

    // Healthy TTL is fresh, but /reload forces one new round.
    reload(&agent, &session.session_id).await;
    assert_eq!(backend.refresh_rpc(), 4);

    // A forced round that totally fails starts the negative cache; the next
    // ordinary build does not retry, but /reload forces past it again.
    backend.set_failures(true, true);
    reload(&agent, &session.session_id).await;
    assert_eq!(backend.refresh_rpc(), 6);
    let _ = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(backend.refresh_rpc(), 6);
    reload(&agent, &session.session_id).await;
    assert_eq!(backend.refresh_rpc(), 8);
}

#[tokio::test]
async fn reload_joins_in_flight_refresh() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);
    let existing = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let other = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(backend.refresh_rpc(), 2);

    // Start a slow forced refresh through /reload in one session, then
    // /reload from the other session while that round is still in flight.
    // The second reload must join the same round: no extra RPCs, and it
    // returns only after the joined round lands.
    backend.set_delay_ms(400);
    let spawn_agent = Arc::clone(&agent);
    let spawn_session = existing.session_id.clone();
    let first_reload = tokio::spawn(async move {
        reload(&spawn_agent, &spawn_session).await;
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while backend.model_rpc.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < deadline, "refresh round never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let reload_started = Instant::now();
    reload(&agent, &other.session_id).await;
    let reload_elapsed = reload_started.elapsed();
    first_reload.await.unwrap();
    let created = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&created.config_options, "model"), "muse-pro");
    assert_eq!(backend.model_rpc.load(Ordering::SeqCst), 2);
    assert_eq!(backend.config_rpc.load(Ordering::SeqCst), 2);
    assert!(
        reload_elapsed >= Duration::from_millis(200),
        "reload returned in {reload_elapsed:?} instead of joining the in-flight round"
    );
}

#[tokio::test]
async fn dead_new_initial_options_one_round_and_emits_preserved() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);
    backend.set_failures(true, true);

    let result = agent
        .session_new(SessionNewParams {
            cwd,
            config_options: initial_two_options(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&result.config_options, "model"), "muse-pro");
    assert_eq!(
        current_value(&result.config_options, "thought_level"),
        "high"
    );
    assert_eq!(
        backend.refresh_rpc(),
        2,
        "two initial options plus the final build must share one refresh round"
    );
    let notifications = config_notifications(&sink).await;
    assert_eq!(
        notifications.len(),
        2,
        "intermediate config-option emits are observable and must be kept"
    );
    assert_eq!(
        format!("{:?}", notifications.last().unwrap()),
        format!("{:?}", result.config_options),
        "final notification state must match the session/new result"
    );
}

#[tokio::test]
async fn dead_load_one_refresh_round_and_stale_defaults() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, _sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);
    backend.set_failures(true, true);

    let result = agent
        .session_load(SessionLoadParams {
            session_id: "load-1".into(),
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&result.config_options, "model"), "auto/auto");
    assert_eq!(
        current_value(&result.config_options, "thought_level"),
        "medium"
    );
    assert_eq!(
        backend.refresh_rpc(),
        2,
        "load replay refresh plus the options build must share one round"
    );
}

/// Ignored bench harness driven by scripts/10wh/refresh-singleflight.py.
///
/// Scenario comes from MUSED_REFRESH_BENCH_SCENARIO; the fake refresh RPC
/// delay/failure latency comes from MUSED_REFRESH_BENCH_DELAY_MS
/// (default 500). That delay stands in for the production 30s backend
/// timeout: model.get and config.get run joined in parallel, so one
/// refresh round costs one delay here and up to 30s in production.
#[tokio::test]
#[ignore]
async fn refresh_singleflight_bench() {
    let scenario = std::env::var("MUSED_REFRESH_BENCH_SCENARIO")
        .unwrap_or_else(|_| "concurrent32_healthy".into());
    let delay_ms: u64 = std::env::var("MUSED_REFRESH_BENCH_DELAY_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(500);

    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(delay_ms);

    let started = Instant::now();
    let mut errors = 0usize;
    let options = match scenario.as_str() {
        "concurrent32_healthy" => {
            let mut handles = Vec::new();
            for _ in 0..32 {
                let agent = Arc::clone(&agent);
                let cwd = cwd.clone();
                handles.push(tokio::spawn(async move {
                    agent
                        .session_new(SessionNewParams {
                            cwd,
                            ..Default::default()
                        })
                        .await
                }));
            }
            let mut first: Option<Vec<SessionConfigOptionSelect>> = None;
            for handle in handles {
                match handle.await {
                    Ok(Ok(result)) => match &first {
                        None => first = Some(result.config_options),
                        Some(expected) => {
                            if options_hash(expected) != options_hash(&result.config_options) {
                                errors += 1;
                            }
                        }
                    },
                    _ => errors += 1,
                }
            }
            first.unwrap_or_default()
        }
        "healthy_new" => agent
            .session_new(SessionNewParams {
                cwd,
                ..Default::default()
            })
            .await
            .map(|result| result.config_options)
            .unwrap_or_else(|_| {
                errors += 1;
                Vec::new()
            }),
        "healthy_new_initial2" => agent
            .session_new(SessionNewParams {
                cwd,
                config_options: initial_two_options(),
                ..Default::default()
            })
            .await
            .map(|result| result.config_options)
            .unwrap_or_else(|_| {
                errors += 1;
                Vec::new()
            }),
        "dead_load" => {
            backend.set_failures(true, true);
            agent
                .session_load(SessionLoadParams {
                    session_id: "load-1".into(),
                    cwd,
                    ..Default::default()
                })
                .await
                .map(|result| result.config_options)
                .unwrap_or_else(|_| {
                    errors += 1;
                    Vec::new()
                })
        }
        "dead_new_initial2" => {
            backend.set_failures(true, true);
            agent
                .session_new(SessionNewParams {
                    cwd,
                    config_options: initial_two_options(),
                    ..Default::default()
                })
                .await
                .map(|result| result.config_options)
                .unwrap_or_else(|_| {
                    errors += 1;
                    Vec::new()
                })
        }
        other => panic!("unknown MUSED_REFRESH_BENCH_SCENARIO {other:?}"),
    };
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let notifications = config_notifications(&sink).await;
    let final_notification_hash = notifications
        .last()
        .map(|options| options_hash(options))
        .unwrap_or_default();
    let model_rpc = backend.model_rpc.load(Ordering::SeqCst);
    let config_rpc = backend.config_rpc.load(Ordering::SeqCst);
    println!(
        "REFRESH_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "delay_ms": delay_ms,
            "elapsed_ms": elapsed_ms,
            "model_rpc": model_rpc,
            "config_rpc": config_rpc,
            "refresh_rpc": model_rpc + config_rpc,
            "rounds": (model_rpc + config_rpc) as f64 / 2.0,
            "session_start_rpc": backend.session_start_rpc.load(Ordering::SeqCst),
            "options_hash": options_hash(&options),
            "notification_count": notifications.len(),
            "final_notification_hash": final_notification_hash,
            "errors": errors,
        })
    );
    assert_eq!(errors, 0);
}
