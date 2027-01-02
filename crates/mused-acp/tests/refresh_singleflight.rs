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
    make_agent_with_failure_ttl(tmp, None)
}

fn make_agent_with_failure_ttl(
    tmp: &TempDir,
    failure_ttl: Option<Duration>,
) -> (Arc<MuseACPAgent>, Arc<FakeBackend>, Arc<FakeSink>, String) {
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let backend = FakeBackend::new(tmp);
    let sink = Arc::new(FakeSink {
        updates: Mutex::new(Vec::new()),
    });
    let mut agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::clone(&sink) as Arc<dyn AcpClientSink>,
        Some(AcpMode::Ask),
    );
    // Production default stays 5s unless a test injects a shorter TTL.
    assert_eq!(agent.model_refresh_failure_ttl, Duration::from_secs(5));
    if let Some(ttl) = failure_ttl {
        agent.model_refresh_failure_ttl = ttl;
    }
    (Arc::new(agent), backend, sink, ws.display().to_string())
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

/// `/reload` refresh is deferred: wait until the forced round has started
/// (RPCs counted) and landed (config-option update emitted).
async fn wait_for_reload_round(
    backend: &FakeBackend,
    sink: &FakeSink,
    expected_rpc: usize,
    expected_notifications: usize,
) -> Vec<Vec<SessionConfigOptionSelect>> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let notifications = config_notifications(sink).await;
        if backend.refresh_rpc() >= expected_rpc && notifications.len() >= expected_notifications {
            assert_eq!(backend.refresh_rpc(), expected_rpc);
            return notifications;
        }
        assert!(
            Instant::now() < deadline,
            "forced reload round never landed: rpc={} notifications={}",
            backend.refresh_rpc(),
            notifications.len()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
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
    // Short injected negative-cache TTL: same expiry semantics as the
    // 5s production default without sleeping 5.2s of real time.
    let (agent, backend, _sink, cwd) =
        make_agent_with_failure_ttl(&tmp, Some(Duration::from_millis(750)));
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

    // After the injected negative-cache TTL expires the next build
    // retries exactly one more round and still serves stale defaults.
    tokio::time::sleep(Duration::from_millis(950)).await;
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
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(20);

    let session = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(backend.refresh_rpc(), 2);

    // Healthy TTL is fresh, but /reload forces one new round (deferred:
    // it lands in the background and emits a config-option update).
    reload(&agent, &session.session_id).await;
    let notifications = wait_for_reload_round(&backend, &sink, 4, 1).await;
    assert_eq!(
        current_value(notifications.last().unwrap(), "model"),
        "muse-pro"
    );

    // A forced round that totally fails starts the negative cache; the next
    // ordinary build does not retry and serves stale values, but /reload
    // forces past the negative cache again.
    backend.set_failures(true, true);
    reload(&agent, &session.session_id).await;
    let notifications = wait_for_reload_round(&backend, &sink, 6, 2).await;
    assert_eq!(
        current_value(notifications.last().unwrap(), "model"),
        "muse-pro",
        "total failure must emit stale values, not defaults or an error"
    );
    let stale = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&stale.config_options, "model"), "muse-pro");
    assert_eq!(backend.refresh_rpc(), 6);
    reload(&agent, &session.session_id).await;
    wait_for_reload_round(&backend, &sink, 8, 3).await;
}

#[tokio::test]
async fn reload_joins_in_flight_refresh() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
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

    // /reload from two sessions while a slow forced round is in flight:
    // both prompts return fast (deferred), the second forced round joins
    // the first instead of issuing its own RPCs, and each session gets a
    // config-option update when the shared round lands.
    backend.set_delay_ms(400);
    let first_started = Instant::now();
    reload(&agent, &existing.session_id).await;
    let first_elapsed = first_started.elapsed();
    let deadline = Instant::now() + Duration::from_secs(2);
    while backend.model_rpc.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < deadline, "refresh round never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let second_started = Instant::now();
    reload(&agent, &other.session_id).await;
    let second_elapsed = second_started.elapsed();
    assert!(
        first_elapsed < Duration::from_millis(200),
        "first reload blocked for {first_elapsed:?} on the forced round"
    );
    assert!(
        second_elapsed < Duration::from_millis(200),
        "second reload blocked for {second_elapsed:?} instead of joining deferred"
    );
    let notifications = wait_for_reload_round(&backend, &sink, 4, 2).await;
    assert_eq!(notifications.len(), 2);
    assert_eq!(backend.model_rpc.load(Ordering::SeqCst), 2);
    assert_eq!(backend.config_rpc.load(Ordering::SeqCst), 2);
    let created = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&created.config_options, "model"), "muse-pro");
    assert_eq!(backend.refresh_rpc(), 4);
}

#[tokio::test]
async fn reload_returns_fast_dead_forced_round_and_stale_served() {
    let tmp = TempDir::new().unwrap();
    let (agent, backend, sink, cwd) = make_agent(&tmp);
    backend.set_delay_ms(400);
    backend.set_failures(true, true);

    // Dead gateway from the start: stale defaults, negative cache fresh.
    let session = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&session.config_options, "model"), "auto/auto");
    assert_eq!(backend.refresh_rpc(), 2);

    // /reload must return fast instead of blocking on the dead round
    // (400ms fake here, up to the backend timeout in production), while
    // still forcing a round past the negative cache.
    let reload_started = Instant::now();
    reload(&agent, &session.session_id).await;
    let reload_elapsed = reload_started.elapsed();
    assert!(
        reload_elapsed < Duration::from_millis(200),
        "dead reload blocked for {reload_elapsed:?}"
    );

    // Wait until the forced round is actually in flight, then an ordinary
    // build joins it (no extra RPCs) and is served the stale defaults
    // when it lands.
    let deadline = Instant::now() + Duration::from_secs(2);
    while backend.model_rpc.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < deadline, "forced round never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let joined = agent
        .session_new(SessionNewParams {
            cwd: cwd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&joined.config_options, "model"), "auto/auto");
    assert_eq!(
        current_value(&joined.config_options, "thought_level"),
        "medium"
    );
    assert_eq!(
        backend.refresh_rpc(),
        4,
        "forced round must happen exactly once"
    );

    // The reloading session gets a config-option update with stale values
    // when the forced round lands.
    let notifications = wait_for_reload_round(&backend, &sink, 4, 1).await;
    assert_eq!(
        current_value(notifications.last().unwrap(), "model"),
        "auto/auto"
    );

    // Negative cache is fresh again after the forced total failure:
    // ordinary builds serve stale without another round.
    let stale = agent
        .session_new(SessionNewParams {
            cwd,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(current_value(&stale.config_options, "model"), "auto/auto");
    assert_eq!(backend.refresh_rpc(), 4);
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
    // dead_reload measures only the /reload prompt, excluding setup and the
    // wait for the forced round to land.
    let mut measured_ms: Option<f64> = None;
    let options = match scenario.as_str() {
        "concurrent32_healthy" | "concurrent4_healthy" => {
            let callers = if scenario == "concurrent4_healthy" {
                4
            } else {
                32
            };
            let mut handles = Vec::new();
            for _ in 0..callers {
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
        "dead_reload" => {
            backend.set_failures(true, true);
            // Setup (unmeasured): one dead session/new round serving stale
            // defaults, leaving the total-failure negative cache fresh.
            let setup = agent
                .session_new(SessionNewParams {
                    cwd: cwd.clone(),
                    ..Default::default()
                })
                .await
                .expect("dead_reload setup session/new");
            let reload_started = Instant::now();
            reload(&agent, &setup.session_id).await;
            measured_ms = Some(reload_started.elapsed().as_secs_f64() * 1000.0);
            // Wait for the forced round to land. Deferred semantics emit a
            // config-option update when it lands; blocking semantics emit
            // none, so this wait times out on that side (unmeasured).
            let deadline = Instant::now() + Duration::from_millis(delay_ms * 2 + 1000);
            while config_notifications(&sink).await.is_empty() && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // Stale defaults from the negative cache, with no extra round:
            // total refresh RPCs stay at setup round + forced round = 4.
            agent
                .session_new(SessionNewParams {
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
        other => panic!("unknown MUSED_REFRESH_BENCH_SCENARIO {other:?}"),
    };
    let elapsed_ms = measured_ms.unwrap_or_else(|| started.elapsed().as_secs_f64() * 1000.0);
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
