use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::Mutex;

use mused_acp::agent::MuseACPAgent;
use mused_acp::local_fs::ClientFsRequester;
use mused_acp::permissions::{PermissionRequestError, PermissionRequester};
use mused_acp::protocol::{
    error_codes, InitializeParams, JsonRpcRequest, RequestPermissionParams,
    RequestPermissionResult, SessionLoadParams, SessionNewParams, SessionPromptParams,
    SessionUpdate,
};
use mused_acp::sessions::AcpMode;
use mused_acp::streaming::{AcpClientSink, MuseBackend, MuseEventStream};
use mused_acp::AcpServerConfig;
use mused_core::config::{resolve_paths, EnvMap, MusedPaths};
use mused_core::gateway::SubscriptionNext;
use mused_core::usage::{TopupInfo, UsageInfo, UsageMetrics};
use mused_core::workspace::WorkspaceStateStore;
use mused_core::{MuseClient, MusedError};

struct MockEventStream {
    events: VecDeque<Value>,
}

#[async_trait]
impl MuseEventStream for MockEventStream {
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

struct MockSink {
    updates: Mutex<Vec<(String, SessionUpdate)>>,
}

impl MockSink {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            updates: Mutex::new(Vec::new()),
        })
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
    async fn session_update(&self, session_id: &str, update: SessionUpdate) {
        self.0
            .updates
            .lock()
            .await
            .push((session_id.to_string(), update));
    }

    fn permission_requester(&self) -> Option<Arc<dyn PermissionRequester>> {
        Some(Arc::clone(&self.0) as Arc<dyn PermissionRequester>)
    }

    fn fs_requester(&self) -> Option<Arc<dyn ClientFsRequester>> {
        None
    }
}

struct MockBackend {
    paths: MusedPaths,
    env: EnvMap,
    calls: Mutex<Vec<(String, Option<Value>)>>,
    turn_streams: Mutex<VecDeque<VecDeque<Value>>>,
    history_events: Mutex<Value>,
}

impl MockBackend {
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
            turn_streams: Mutex::new(VecDeque::new()),
            history_events: Mutex::new(json!({ "chat_events": [] })),
        })
    }
}

#[async_trait]
impl MuseBackend for MockBackend {
    async fn call_json(
        &self,
        method: &str,
        _path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        _query: Option<&[(String, String)]>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<Value, MusedError> {
        self.calls
            .lock()
            .await
            .push((method.to_string(), body.cloned()));
        match method {
            "session.start" => Ok(json!({
                "session": { "session_id": "muse-conf-1", "title": "Conformance" }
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
            "chat.history" => Ok(self.history_events.lock().await.clone()),
            "egress.approvals" => Ok(json!({ "approvals": [] })),
            _ => Ok(json!({ "ok": true })),
        }
    }

    async fn open_stream(
        &self,
        method: &str,
        body: Option<&Value>,
        _on_waking: Option<&(dyn Fn() + Send + Sync)>,
    ) -> Result<(), MusedError> {
        self.calls
            .lock()
            .await
            .push((method.to_string(), body.cloned()));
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
        Ok(Box::new(MockEventStream { events }))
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
        local_path: &Path,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({
            "local_path": local_path.display().to_string(),
            "remote_path": remote_path.unwrap_or("workspace/uploads/file.txt"),
            "size_bytes": 0
        }))
    }

    async fn upload_bytes(
        &self,
        raw: &[u8],
        filename: &str,
        remote_path: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({
            "remote_path": remote_path.unwrap_or(filename),
            "size_bytes": raw.len()
        }))
    }

    async fn fetch_usage(&self) -> Result<UsageInfo, MusedError> {
        Ok(UsageInfo {
            plan_name: Some("Pro".into()),
            subscription_type: None,
            tier: json!("pro"),
            usage: UsageMetrics {
                state: Some(json!("ok")),
                percent_used: Some(json!(5)),
                resets_at: None,
                resets_in: Some("2h".into()),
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
        Some("vm-conf-1".into())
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

/// 1. Real OS stdin/stdout stdio process JSON-RPC 2.0 purity conformance test.
#[tokio::test]
async fn stdout_jsonrpc_purity_real_stdio_process() {
    if std::env::var("MUSED_CONFORMANCE_RUN_STDIO_CHILD").as_deref() == Ok("1") {
        // Emit diagnostic traffic to stderr only; stdout must remain strictly JSON-RPC 2.0.
        eprintln!("[conformance-child] starting run_acp_stdio");
        let client = Arc::new(MuseClient::new(None, false, Duration::from_secs(5)));
        let _ = mused_acp::run_acp_stdio(AcpServerConfig::default(), client).await;
        // Exit directly so libtest does not append a test-result epilogue to stdout.
        std::process::exit(0);
    }

    let tmp = TempDir::new().unwrap();
    let exe = std::env::current_exe().expect("resolve current test binary");
    let mut child = Command::new(exe)
        .args([
            "--exact",
            "stdout_jsonrpc_purity_real_stdio_process",
            "--quiet",
            "--nocapture",
        ])
        .env("MUSED_CONFORMANCE_RUN_STDIO_CHILD", "1")
        .env("MUSED_CONFIG_DIR", tmp.path().join("cfg"))
        .env("MUSED_DATA_DIR", tmp.path().join("data"))
        .env("HOME", tmp.path().join("home"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn stdio child");

    let mut stdin = child.stdin.take().expect("child stdin");
    let stdout = child.stdout.take().expect("child stdout");
    writeln!(
        stdin,
        "{}",
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        })
    )
    .unwrap();
    writeln!(
        stdin,
        "{}",
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "unknown/method",
            "params": {}
        })
    )
    .unwrap();
    writeln!(stdin, "{{not valid json").unwrap();
    writeln!(
        stdin,
        "{}",
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/list",
            "params": {}
        })
    )
    .unwrap();
    stdin.flush().unwrap();

    // Read all 4 expected JSON-RPC responses before closing stdin so in-flight handlers finish.
    let mut reader = BufReader::new(stdout);
    let mut non_empty_lines = Vec::new();
    while non_empty_lines.len() < 4 {
        let mut line = String::new();
        let n = reader.read_line(&mut line).expect("read child stdout line");
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if !trimmed.is_empty() && trimmed != "running 1 test" {
            non_empty_lines.push(trimmed.to_string());
        }
    }
    drop(stdin);
    // Drain any trailing lines after EOF so we catch any late non-JSON leaks too.
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).expect("drain child stdout");
        if n == 0 {
            break;
        }
        let trimmed = line.trim();
        if !trimmed.is_empty() && trimmed != "running 1 test" {
            non_empty_lines.push(trimmed.to_string());
        }
    }

    let status = child.wait().expect("wait for stdio child");
    assert!(status.success(), "stdio child exited with {status}");

    assert!(
        non_empty_lines.len() >= 4,
        "expected at least 4 JSON-RPC responses on stdout, got: {non_empty_lines:?}"
    );

    let mut saw_init_ok = false;
    let mut saw_method_not_found = false;
    let mut saw_parse_error = false;
    let mut saw_list_ok = false;

    for line in &non_empty_lines {
        let parsed: Value = serde_json::from_str(line).unwrap_or_else(|e| {
            panic!("non-JSON-RPC line leaked to stdout: {line:?} ({e})");
        });
        assert_eq!(
            parsed.get("jsonrpc").and_then(|v| v.as_str()),
            Some("2.0"),
            "every stdout frame must be JSON-RPC 2.0: {parsed}"
        );
        match parsed.get("id") {
            Some(v) if v == &json!(1) => {
                assert!(
                    parsed.get("result").is_some(),
                    "init must succeed: {parsed}"
                );
                saw_init_ok = true;
            }
            Some(v) if v == &json!(2) => {
                assert_eq!(
                    parsed.pointer("/error/code").and_then(|c| c.as_i64()),
                    Some(error_codes::METHOD_NOT_FOUND as i64)
                );
                saw_method_not_found = true;
            }
            Some(v) if v.is_null() => {
                assert_eq!(
                    parsed.pointer("/error/code").and_then(|c| c.as_i64()),
                    Some(error_codes::PARSE_ERROR as i64)
                );
                saw_parse_error = true;
            }
            Some(v) if v == &json!(3) => {
                assert!(
                    parsed.pointer("/result/sessions").is_some(),
                    "session/list must return sessions array: {parsed}"
                );
                saw_list_ok = true;
            }
            _ => {}
        }
    }

    assert!(saw_init_ok, "missing initialize response");
    assert!(saw_method_not_found, "missing method_not_found response");
    assert!(saw_parse_error, "missing parse_error response");
    assert!(saw_list_ok, "missing session/list response");
}

/// 2. Golden capability contract for `initialize`.
#[tokio::test]
async fn initialize_capability_golden_contract() {
    let tmp = TempDir::new().unwrap();
    let backend = MockBackend::new(&tmp);
    let sink = MockSink::new();
    let agent = MuseACPAgent::new(backend, Arc::new(SinkHandle(sink)), None);

    let init = agent
        .initialize(InitializeParams {
            protocol_version: Some(1),
            client_capabilities: None,
            client_info: None,
        })
        .await
        .unwrap();

    let val = serde_json::to_value(&init).unwrap();
    assert_eq!(val["protocolVersion"], json!(1));
    assert_eq!(val["agentInfo"]["name"], json!("mused"));
    assert_eq!(val["agentInfo"]["title"], json!("Muse ACP Agent"));
    assert!(val["agentInfo"]["version"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));

    let caps = &val["agentCapabilities"];
    assert_eq!(caps["loadSession"], json!(true));
    assert_eq!(
        caps["promptCapabilities"],
        json!({ "image": true, "audio": true, "embeddedContext": true })
    );
    assert_eq!(
        caps["mcpCapabilities"],
        json!({ "http": true, "sse": true })
    );
    for cap_key in [
        "list", "fork", "resume", "close", "delete", "archive", "title",
    ] {
        assert!(
            caps["sessionCapabilities"].get(cap_key).is_some(),
            "missing sessionCapabilities.{cap_key}"
        );
    }
    assert!(caps["auth"].get("status").is_some());
    assert_eq!(val["_meta"]["steering"]["supported"], json!(true));

    let auth_methods = val["authMethods"].as_array().expect("authMethods array");
    assert_eq!(auth_methods.len(), 2);
    assert_eq!(auth_methods[0]["id"], json!("mused-login"));
    assert_eq!(auth_methods[0]["type"], json!("terminal"));
    assert_eq!(
        auth_methods[0]["_meta"]["terminal-auth"]["command"],
        json!("mused")
    );
    assert_eq!(auth_methods[1]["id"], json!("mused-browser-login"));
    assert_eq!(auth_methods[1]["type"], json!("agent"));
}

/// 3. `session/close` mid-prompt cancels both active and queued turns cleanly without hanging.
#[tokio::test]
async fn session_close_mid_prompt_cancels_active_and_queued_turns_cleanly() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m1", "delta": "running..." }
    }));
    turn1.push_back(json!({ "_hold_ms": 15000 }));
    backend.turn_streams.lock().await.push_back(turn1);

    let sink = MockSink::new();
    let agent = Arc::new(MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(sink)),
        Some(AcpMode::FullAuto),
    ));
    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let a1 = Arc::clone(&agent);
    let s1 = sess.session_id.clone();
    let active_handle = tokio::spawn(async move {
        a1.session_prompt(SessionPromptParams {
            session_id: s1,
            prompt: vec![json!({ "type": "text", "text": "active prompt" })],
        })
        .await
        .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(60)).await;

    let a2 = Arc::clone(&agent);
    let s2 = sess.session_id.clone();
    let queued_handle = tokio::spawn(async move {
        a2.session_prompt(SessionPromptParams {
            session_id: s2,
            prompt: vec![json!({ "type": "text", "text": "queued followUp" })],
        })
        .await
        .unwrap()
    });

    tokio::time::sleep(Duration::from_millis(60)).await;

    agent.session_close(&sess.session_id).await.unwrap();

    let (r1, r2) = tokio::time::timeout(Duration::from_secs(3), async {
        (active_handle.await.unwrap(), queued_handle.await.unwrap())
    })
    .await
    .expect("both active and queued turns must cancel promptly on session/close");

    assert_eq!(r1.stop_reason, "cancelled");
    assert_eq!(r2.stop_reason, "cancelled");
}

/// 4. Prompt queue FIFO ordering, `session/cancel` without lock leak, and steering preemption.
#[tokio::test]
async fn prompt_queue_fifo_ordering_cancel_and_steering_preemption() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    // Part A: FIFO followUp ordering (Turn 1 finishes after 120ms, Turn 2 runs after Turn 1).
    let mut t1 = VecDeque::new();
    t1.push_back(json!({ "_hold_ms": 120 }));
    t1.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m1", "delta": "first-ok" }
    }));
    t1.push_back(json!({
        "seq": 2,
        "event_name": "task.status",
        "payload": { "session_id": "muse-conf-1", "status": "completed" }
    }));

    let mut t2 = VecDeque::new();
    t2.push_back(json!({
        "seq": 3,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m2", "delta": "second-ok" }
    }));
    t2.push_back(json!({
        "seq": 4,
        "event_name": "task.status",
        "payload": { "session_id": "muse-conf-1", "status": "completed" }
    }));

    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(t1);
        ts.push_back(t2);
    }

    let sink = MockSink::new();
    let agent = Arc::new(MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(sink)),
        Some(AcpMode::FullAuto),
    ));
    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    let a1 = Arc::clone(&agent);
    let s1 = sess.session_id.clone();
    let h1 = tokio::spawn(async move {
        a1.session_prompt(SessionPromptParams {
            session_id: s1,
            prompt: vec![json!({ "type": "text", "text": "FIFO-1" })],
        })
        .await
        .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let a2 = Arc::clone(&agent);
    let s2 = sess.session_id.clone();
    let h2 = tokio::spawn(async move {
        a2.session_prompt(SessionPromptParams {
            session_id: s2,
            prompt: vec![json!({ "type": "text", "text": "FIFO-2" })],
        })
        .await
        .unwrap()
    });

    let (res1, res2) = tokio::time::timeout(Duration::from_secs(3), async {
        (h1.await.unwrap(), h2.await.unwrap())
    })
    .await
    .expect("FIFO prompts must complete");
    assert_eq!(res1.stop_reason, "end_turn");
    assert_eq!(res2.stop_reason, "end_turn");

    {
        let calls = backend.calls.lock().await;
        let stream_msgs: Vec<&str> = calls
            .iter()
            .filter(|(m, _)| m == "chat.stream")
            .filter_map(|(_, b)| b.as_ref()?.get("message")?.as_str())
            .collect();
        assert_eq!(stream_msgs.len(), 2);
        assert!(stream_msgs[0].contains("FIFO-1"));
        assert!(stream_msgs[0].contains("[Local Tool Calling Protocol]"));
        assert!(stream_msgs[1].contains("FIFO-2"));
        assert!(
            !stream_msgs[1].contains("[Local Tool Calling Protocol]"),
            "FIFO Turn 2 must NOT duplicate Turn-1 preamble"
        );
    }

    // Part B: session/cancel cancels both active and queued turns, and a subsequent prompt succeeds.
    let mut stalled = VecDeque::new();
    stalled.push_back(json!({ "_hold_ms": 15000 }));
    let mut after_cancel = VecDeque::new();
    after_cancel.push_back(json!({
        "seq": 10,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m10", "delta": "recovered" }
    }));
    after_cancel.push_back(json!({
        "seq": 11,
        "event_name": "task.status",
        "payload": { "session_id": "muse-conf-1", "status": "completed" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(stalled);
        ts.push_back(after_cancel);
    }

    let a_act = Arc::clone(&agent);
    let s_act = sess.session_id.clone();
    let h_act = tokio::spawn(async move {
        a_act
            .session_prompt(SessionPromptParams {
                session_id: s_act,
                prompt: vec![json!({ "type": "text", "text": "to-be-cancelled-1" })],
            })
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let a_q = Arc::clone(&agent);
    let s_q = sess.session_id.clone();
    let h_q = tokio::spawn(async move {
        a_q.session_prompt(SessionPromptParams {
            session_id: s_q,
            prompt: vec![json!({ "type": "text", "text": "to-be-cancelled-2" })],
        })
        .await
        .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    agent.cancel(&sess.session_id).await;

    let (rc1, rc2) = tokio::time::timeout(Duration::from_secs(3), async {
        (h_act.await.unwrap(), h_q.await.unwrap())
    })
    .await
    .expect("cancel must resolve active and queued turns");
    assert_eq!(rc1.stop_reason, "cancelled");
    assert_eq!(rc2.stop_reason, "cancelled");

    let recovered = agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "after-cancel" })],
        })
        .await
        .unwrap();
    assert_eq!(recovered.stop_reason, "end_turn");

    // Part C: `_session/steering` and `session/prompt` with `mode: "steering"` preempt active turn.
    let mut stalled_steer = VecDeque::new();
    stalled_steer.push_back(json!({ "_hold_ms": 15000 }));
    let mut steered_reply = VecDeque::new();
    steered_reply.push_back(json!({
        "seq": 20,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m20", "delta": "steered-ok" }
    }));
    steered_reply.push_back(json!({
        "seq": 21,
        "event_name": "task.status",
        "payload": { "session_id": "muse-conf-1", "status": "completed" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(stalled_steer);
        ts.push_back(steered_reply);
    }

    let a_pre = Arc::clone(&agent);
    let s_pre = sess.session_id.clone();
    let h_pre = tokio::spawn(async move {
        a_pre
            .session_prompt(SessionPromptParams {
                session_id: s_pre,
                prompt: vec![json!({ "type": "text", "text": "slow-work" })],
            })
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    let steer_resp = agent
        .handle_rpc(JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(json!(77)),
            method: "_session/steering".into(),
            params: Some(json!({
                "sessionId": sess.session_id,
                "message": "switch direction now"
            })),
        })
        .await
        .expect("rpc response");
    assert!(steer_resp.error.is_none());
    assert_eq!(
        steer_resp.result.as_ref().unwrap()["stopReason"],
        json!("end_turn")
    );
    let pre_res = h_pre.await.unwrap();
    assert_eq!(pre_res.stop_reason, "cancelled");

    // Also verify `session/prompt` with `mode: "steering"` via handle_rpc
    let mut stalled_steer2 = VecDeque::new();
    stalled_steer2.push_back(json!({ "_hold_ms": 15000 }));
    let mut steered_reply2 = VecDeque::new();
    steered_reply2.push_back(json!({
        "seq": 29,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m29", "delta": "mode-steered-ok" }
    }));
    steered_reply2.push_back(json!({
        "seq": 30,
        "event_name": "task.status",
        "payload": { "session_id": "muse-conf-1", "status": "completed" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(stalled_steer2);
        ts.push_back(steered_reply2);
    }
    let a_pre2 = Arc::clone(&agent);
    let s_pre2 = sess.session_id.clone();
    let h_pre2 = tokio::spawn(async move {
        a_pre2
            .session_prompt(SessionPromptParams {
                session_id: s_pre2,
                prompt: vec![json!({ "type": "text", "text": "slow-work-2" })],
            })
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    let mode_steer_resp = agent
        .handle_rpc(JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(json!(78)),
            method: "session/prompt".into(),
            params: Some(json!({
                "sessionId": sess.session_id,
                "mode": "steering",
                "prompt": [{ "type": "text", "text": "mode steering redirect" }]
            })),
        })
        .await
        .expect("rpc response");
    assert!(mode_steer_resp.error.is_none());
    assert_eq!(
        mode_steer_resp.result.as_ref().unwrap()["stopReason"],
        json!("end_turn")
    );
    assert_eq!(h_pre2.await.unwrap().stop_reason, "cancelled");

    // Verify `[Steering Redirect]` prefix was injected on the steered prompt
    let calls = backend.calls.lock().await;
    assert!(calls.iter().any(|(m, b)| {
        m == "chat.stream"
            && b.as_ref()
                .and_then(|v| v.get("message"))
                .and_then(|v| v.as_str())
                .is_some_and(|s| {
                    s.contains("[Steering Redirect]") && s.contains("switch direction now")
                })
    }));
}

/// 5. `session/close` -> `session/load` replay hygiene: zero duplicate preamble or chunk corruption.
#[tokio::test]
async fn session_load_replay_hygiene_no_duplicate_preamble_or_chunks() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let backend = MockBackend::new(&tmp);
    let mut turn1 = VecDeque::new();
    turn1.push_back(json!({
        "seq": 1,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m1", "delta": "First reply." }
    }));
    turn1.push_back(json!({
        "seq": 2,
        "event_name": "task.status",
        "payload": { "session_id": "muse-conf-1", "status": "completed" }
    }));
    let mut turn2 = VecDeque::new();
    turn2.push_back(json!({
        "seq": 3,
        "event_name": "delta.text",
        "payload": { "session_id": "muse-conf-1", "message_id": "m2", "delta": "Second reply." }
    }));
    turn2.push_back(json!({
        "seq": 4,
        "event_name": "task.status",
        "payload": { "session_id": "muse-conf-1", "status": "completed" }
    }));
    {
        let mut ts = backend.turn_streams.lock().await;
        ts.push_back(turn1);
        ts.push_back(turn2);
    }

    *backend.history_events.lock().await = json!({
        "chat_events": [
            {
                "seq": 1,
                "event_name": "message.user",
                "payload": { "content": "Hello 1" }
            },
            {
                "seq": 2,
                "event_name": "message.assistant",
                "payload": { "content": "First reply." }
            }
        ]
    });

    let sink = MockSink::new();
    let agent = MuseACPAgent::new(
        Arc::clone(&backend) as Arc<dyn MuseBackend>,
        Arc::new(SinkHandle(Arc::clone(&sink))),
        Some(AcpMode::FullAuto),
    );

    let sess = agent
        .session_new(SessionNewParams {
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Hello 1" })],
        })
        .await
        .unwrap();

    // Close and reload the session
    agent.session_close(&sess.session_id).await.unwrap();
    sink.updates.lock().await.clear();

    agent
        .session_load(SessionLoadParams {
            session_id: sess.session_id.clone(),
            cwd: ws.display().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();

    // Verify replay emitted each user & assistant message exactly once without duplication
    {
        let updates = sink.updates.lock().await;
        let user_chunks: Vec<&str> = updates
            .iter()
            .filter_map(|(_, u)| match u {
                SessionUpdate::UserMessageChunk { content } => Some(content.text.as_str()),
                _ => None,
            })
            .collect();
        let assistant_chunks: Vec<&str> = updates
            .iter()
            .filter_map(|(_, u)| match u {
                SessionUpdate::AgentMessageChunk { content } => Some(content.text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(user_chunks, vec!["Hello 1"]);
        assert_eq!(assistant_chunks, vec!["First reply."]);
    }

    // Send Turn 2 after reload: preamble hash matches persisted hash -> NO duplicate preamble!
    agent
        .session_prompt(SessionPromptParams {
            session_id: sess.session_id.clone(),
            prompt: vec![json!({ "type": "text", "text": "Hello 2" })],
        })
        .await
        .unwrap();

    let calls = backend.calls.lock().await;
    let stream_msgs: Vec<&str> = calls
        .iter()
        .filter(|(m, _)| m == "chat.stream")
        .filter_map(|(_, b)| b.as_ref()?.get("message")?.as_str())
        .collect();
    assert_eq!(stream_msgs.len(), 2);
    assert!(stream_msgs[0].contains("[Local Tool Calling Protocol]"));
    assert!(
        !stream_msgs[1].contains("[Local Tool Calling Protocol]"),
        "reloaded session must not re-send duplicate preamble: {}",
        stream_msgs[1]
    );
    assert!(stream_msgs[1].contains("Hello 2"));
}
