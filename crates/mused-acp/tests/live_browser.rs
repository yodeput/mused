//! Integration tests for the loopback Live VM Browser Viewer (`LiveBrowserServer`),
//! security guards, control APIs (`present`/`takeover`/`heartbeat`/`release`/`stop`),
//! WebSocket <-> RFB binary bridging, and `/browser` ACP integration.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::{mpsc, Mutex};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use mused_acp::live_browser::{
    AttachedBrowserStream, LiveBrowserBackend, LiveBrowserServer, LiveStreamRead, LiveStreamWrite,
};
use mused_acp::streaming::extract_vm_tool_locations_with_cwd;
use mused_core::MusedError;

struct MockStreamRead {
    rx: mpsc::UnboundedReceiver<Vec<u8>>,
}

#[async_trait]
impl LiveStreamRead for MockStreamRead {
    async fn recv_chunk(&mut self) -> Result<Option<Vec<u8>>, MusedError> {
        Ok(self.rx.recv().await)
    }
}

struct MockStreamWrite {
    tx: mpsc::UnboundedSender<Vec<u8>>,
    closed: Arc<AtomicBool>,
}

impl LiveStreamWrite for MockStreamWrite {
    fn send_chunk(&self, data: Vec<u8>) -> Result<(), MusedError> {
        self.tx
            .send(data)
            .map_err(|_| MusedError::gateway_text(-1, "mock writer closed"))
    }

    fn close_stream(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

struct MockLiveBrowserBackend {
    calls: Mutex<Vec<(String, String, Value)>>,
    vm_to_client_init: Vec<Vec<u8>>,
    client_to_vm_rx: Mutex<Option<mpsc::UnboundedReceiver<Vec<u8>>>>,
    client_to_vm_tx: mpsc::UnboundedSender<Vec<u8>>,
    stream_closed: Arc<AtomicBool>,
}

impl MockLiveBrowserBackend {
    fn new(initial_rfb: Vec<Vec<u8>>) -> Arc<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            calls: Mutex::new(Vec::new()),
            vm_to_client_init: initial_rfb,
            client_to_vm_rx: Mutex::new(Some(rx)),
            client_to_vm_tx: tx,
            stream_closed: Arc::new(AtomicBool::new(false)),
        })
    }
}

#[async_trait]
impl LiveBrowserBackend for MockLiveBrowserBackend {
    async fn browser_task_get(&self, task_id: &str) -> Result<Value, MusedError> {
        self.calls
            .lock()
            .await
            .push(("get".into(), task_id.into(), json!({})));
        Ok(json!({
            "task_id": task_id,
            "status": "running",
            "active_tab": { "url": "https://example.com/dashboard" },
            "current_site": { "domain": "example.com", "url": "https://example.com/dashboard" },
            "lease": { "control_owner": "agent" }
        }))
    }

    async fn browser_task_present(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        self.calls.lock().await.push((
            "present".into(),
            task_id.into(),
            viewer.cloned().unwrap_or(Value::Null),
        ));
        Ok(json!({
            "presented_task_id": task_id,
            "status": "running"
        }))
    }

    async fn browser_task_takeover(
        &self,
        task_id: &str,
        viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        self.calls.lock().await.push((
            "takeover".into(),
            task_id.into(),
            viewer.cloned().unwrap_or(Value::Null),
        ));
        Ok(json!({
            "task_id": task_id,
            "lease": {
                "control_owner": "user",
                "takeover_id": "tk-live-42",
                "control_expires_at_ms": 1_900_000_000_000i64
            }
        }))
    }

    async fn browser_task_heartbeat(&self, task_id: &str) -> Result<Value, MusedError> {
        self.calls
            .lock()
            .await
            .push(("heartbeat".into(), task_id.into(), json!({})));
        Ok(json!({
            "ok": true,
            "lease": {
                "control_owner": "user",
                "takeover_id": "tk-live-42",
                "control_expires_at_ms": 1_900_000_060_000i64
            }
        }))
    }

    async fn browser_task_release(
        &self,
        task_id: &str,
        takeover_id: Option<&str>,
    ) -> Result<Value, MusedError> {
        self.calls.lock().await.push((
            "release".into(),
            task_id.into(),
            json!({ "takeover_id": takeover_id }),
        ));
        Ok(json!({
            "ok": true,
            "lease": { "control_owner": "agent" }
        }))
    }

    async fn browser_task_stop(&self, task_id: &str) -> Result<Value, MusedError> {
        self.calls
            .lock()
            .await
            .push(("stop".into(), task_id.into(), json!({})));
        Ok(json!({ "ok": true, "status": "stopped" }))
    }

    async fn browser_task_close(&self, task_id: &str) -> Result<Value, MusedError> {
        self.calls
            .lock()
            .await
            .push(("close".into(), task_id.into(), json!({})));
        Ok(json!({ "ok": true }))
    }

    async fn browser_task_viewer(
        &self,
        task_id: &str,
        viewer: &Value,
    ) -> Result<Value, MusedError> {
        self.calls
            .lock()
            .await
            .push(("viewer".into(), task_id.into(), viewer.clone()));
        Ok(json!({ "ok": true }))
    }

    async fn browser_stream_attach(
        &self,
        task_id: &str,
    ) -> Result<AttachedBrowserStream, MusedError> {
        self.calls
            .lock()
            .await
            .push(("attach".into(), task_id.into(), json!({})));
        let (vm_tx, vm_rx) = mpsc::unbounded_channel();
        for chunk in &self.vm_to_client_init {
            let _ = vm_tx.send(chunk.clone());
        }
        // Keep sender alive in a spawned task until stream closes so reader doesn't EOF early.
        let closed_flag = Arc::clone(&self.stream_closed);
        tokio::spawn(async move {
            while !closed_flag.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
            drop(vm_tx);
        });
        Ok(AttachedBrowserStream {
            reader: Box::new(MockStreamRead { rx: vm_rx }),
            writer: Box::new(MockStreamWrite {
                tx: self.client_to_vm_tx.clone(),
                closed: Arc::clone(&self.stream_closed),
            }),
        })
    }
}

#[tokio::test]
async fn live_browser_server_security_controls_and_rfb_websocket_bridge() {
    let backend = MockLiveBrowserBackend::new(vec![b"RFB 003.008\n".to_vec()]);
    let server = LiveBrowserServer::start(Arc::clone(&backend) as Arc<dyn LiveBrowserBackend>)
        .await
        .expect("server starts on 127.0.0.1:0");

    let port = server.addr().port();
    let token = server.token().to_string();
    let http = reqwest::Client::new();

    // 1. Invalid token -> 401
    let bad_tok = http
        .get(format!("http://127.0.0.1:{port}/v/wrong-token/task/bt-1"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tok.status(), reqwest::StatusCode::UNAUTHORIZED);

    // 2. Non-loopback Origin -> 403
    let bad_origin = http
        .post(format!(
            "http://127.0.0.1:{port}/api/{token}/task/bt-1/takeover"
        ))
        .header("Origin", "https://evil.example")
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_origin.status(), reqwest::StatusCode::FORBIDDEN);

    // 3. Valid HTML viewer & bundled noVNC asset
    let viewer_url = server.viewer_url("bt-1");
    let page = http.get(&viewer_url).send().await.unwrap();
    assert_eq!(page.status(), reqwest::StatusCode::OK);
    assert!(page.headers().contains_key("content-security-policy"));
    let html = page.text().await.unwrap();
    assert!(html.contains("Take Control"));
    assert!(html.contains("Give Back Control"));
    assert!(html.contains("novnc-rfb.min.js"));
    // Standby frames are fetched once into a blob object URL (probe + display share
    // it), never loaded twice from the screenshot URL.
    assert!(html.contains("URL.createObjectURL(blob)"));
    assert!(html.contains("URL.revokeObjectURL"));
    assert!(html.contains("standbyFetchInFlight"));
    assert!(!html.contains("standbyImgEl.src = url"));

    let js = http
        .get(format!(
            "http://127.0.0.1:{port}/v/{token}/assets/novnc-rfb.min.js"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(js.status(), reqwest::StatusCode::OK);
    let js_body = js.text().await.unwrap();
    assert!(
        js_body.len() > 10_000,
        "bundled noVNC asset must be embedded"
    );

    // 4. Control lifecycle: get -> present -> takeover -> heartbeat -> release (sendBeacon text/plain) -> stop
    let get_res: Value = http
        .get(format!("http://127.0.0.1:{port}/api/{token}/task/bt-1"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(get_res["status"], "running");

    let pres_res: Value = http
        .post(format!(
            "http://127.0.0.1:{port}/api/{token}/task/bt-1/present"
        ))
        .json(&json!({ "viewer": { "width": 1280, "height": 800 } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(pres_res["presented_task_id"], "bt-1");

    let take_res: Value = http
        .post(format!(
            "http://127.0.0.1:{port}/api/{token}/task/bt-1/takeover"
        ))
        .json(&json!({ "viewer": { "width": 1280, "height": 800 } }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(take_res["lease"]["takeover_id"], "tk-live-42");

    let hb_res: Value = http
        .post(format!(
            "http://127.0.0.1:{port}/api/{token}/task/bt-1/heartbeat"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(hb_res["ok"], true);

    // Test text/plain body (matches navigator.sendBeacon fallback on unload)
    let rel_res: Value = http
        .post(format!(
            "http://127.0.0.1:{port}/api/{token}/task/bt-1/release"
        ))
        .header("Content-Type", "text/plain")
        .body(r#"{"takeover_id":"tk-live-42"}"#)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(rel_res["lease"]["control_owner"], "agent");

    let stop_res: Value = http
        .post(format!(
            "http://127.0.0.1:{port}/api/{token}/task/bt-1/stop"
        ))
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stop_res["status"], "stopped");

    // 5. Registered screenshot fallback endpoint
    let tmp = tempfile::tempdir().unwrap();
    let shot_path = tmp.path().join("shot.jpg");
    std::fs::write(&shot_path, b"\xff\xd8\xff\xe0MOCKJPEG").unwrap();
    server.register_screenshot("bt-1", shot_path).await;
    let shot_resp = http
        .get(format!(
            "http://127.0.0.1:{port}/api/{token}/task/bt-1/screenshot"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(shot_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        shot_resp.headers().get("content-type").unwrap(),
        "image/jpeg"
    );
    assert_eq!(
        shot_resp.bytes().await.unwrap().as_ref(),
        b"\xff\xd8\xff\xe0MOCKJPEG"
    );

    // 6. Full-duplex binary WebSocket <-> VM RFB stream relay
    let mut ws_req = format!("ws://127.0.0.1:{port}/ws/{token}/task/bt-1")
        .into_client_request()
        .unwrap();
    ws_req
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "binary".parse().unwrap());
    let (mut ws, resp) = tokio_tungstenite::connect_async(ws_req)
        .await
        .expect("WS upgrade succeeds");
    assert_eq!(
        resp.headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("binary")
    );

    // Receive initial RFB banner from VM
    let first = ws.next().await.unwrap().unwrap();
    assert_eq!(first, WsMessage::Binary(b"RFB 003.008\n".to_vec().into()));

    // Send client RFB reply + synthetic mouse pointer event to VM
    ws.send(WsMessage::Binary(b"RFB 003.008\n".to_vec().into()))
        .await
        .unwrap();
    ws.send(WsMessage::Binary(vec![5, 1, 0, 100, 0, 200].into()))
        .await
        .unwrap();

    let mut c2v = backend.client_to_vm_rx.lock().await.take().unwrap();
    assert_eq!(c2v.recv().await.unwrap(), b"RFB 003.008\n");
    assert_eq!(c2v.recv().await.unwrap(), vec![5, 1, 0, 100, 0, 200]);

    ws.close(None).await.unwrap();
    // Wait briefly for bridge teardown to close VM stream
    for _ in 0..40 {
        if backend.stream_closed.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
    assert!(
        backend.stream_closed.load(Ordering::SeqCst),
        "closing WS must close underlying VM RFB stream"
    );

    // Verify takeover_id was forwarded properly on release
    let calls = backend.calls.lock().await;
    let release_call = calls
        .iter()
        .find(|(op, _, _)| op == "release")
        .expect("release recorded");
    assert_eq!(release_call.2["takeover_id"], "tk-live-42");

    drop(calls);
    server.shutdown().await;
}

#[test]
fn vm_tool_locations_map_workspace_paths_to_local_cwd_safely() {
    let tmp = tempfile::tempdir().unwrap();
    let src_dir = tmp.path().join("src");
    std::fs::create_dir_all(&src_dir).unwrap();
    let local_file = src_dir.join("app.rs");
    std::fs::write(&local_file, "fn main() {}\n").unwrap();
    let canon_local = local_file.canonicalize().unwrap();

    // VM path inside workspace maps to real local file
    let payload = json!({
        "arguments": {
            "path": "/home/hatch/workspace/src/app.rs",
            "line": 7
        }
    });
    let locs = extract_vm_tool_locations_with_cwd(&payload, Some(tmp.path())).unwrap();
    assert_eq!(locs.len(), 1);
    assert_eq!(locs[0].path, canon_local.display().to_string());
    assert_eq!(locs[0].line, Some(7));

    // Traversal attempt must NOT escape cwd
    let escape_payload = json!({
        "arguments": { "path": "/home/hatch/workspace/../../etc/passwd" }
    });
    let escape_locs =
        extract_vm_tool_locations_with_cwd(&escape_payload, Some(tmp.path())).unwrap();
    assert_eq!(
        escape_locs[0].path,
        "/home/hatch/workspace/../../etc/passwd"
    );

    // Non-existent remote-only file stays as-is
    let remote_only = json!({
        "arguments": { "path": "workspace/only-in-vm.txt" }
    });
    let remote_locs = extract_vm_tool_locations_with_cwd(&remote_only, Some(tmp.path())).unwrap();
    assert_eq!(remote_locs[0].path, "workspace/only-in-vm.txt");
}

#[test]
fn browser_task_routes_exist_in_embedded_route_table() {
    let routes = mused_core::routes();
    let required = [
        "browser_stream.attach",
        "browser_task.get",
        "browser_task.present",
        "browser_task.takeover",
        "browser_task.heartbeat",
        "browser_task.release",
        "browser_task.stop",
        "browser_task.close",
        "browser_task.viewer",
    ];
    for r in required {
        assert!(routes.contains_key(r), "missing route {r}");
    }
    let _unused: HashMap<String, String> = HashMap::new();
}

#[tokio::test]
async fn live_browser_tracks_multiple_concurrent_tasks_and_auto_follow_target() {
    use mused_acp::live_browser::TrackedBrowserTask;

    let backend = MockLiveBrowserBackend::new(Vec::new());
    let server = LiveBrowserServer::start(backend).await.unwrap();
    let port = server.addr().port();
    let token = server.token().to_string();

    assert!(server.try_claim_session_auto_open());
    assert!(!server.try_claim_session_auto_open());

    server
        .upsert_task(TrackedBrowserTask {
            task_id: "bt-admin".into(),
            session_id: Some("sess-proj-a".into()),
            domain: Some("admin.ujiaja.sbs".into()),
            url: Some("https://admin.ujiaja.sbs/login".into()),
            title: Some("Ujiaja Admin".into()),
            activity: Some("Opening admin login".into()),
            status: "working".into(),
            active: true,
            updated_at_ms: 1000,
        })
        .await;
    server
        .upsert_task(TrackedBrowserTask {
            task_id: "bt-midtrans".into(),
            session_id: Some("sess-proj-a".into()),
            domain: Some("simulator.sandbox.midtrans.com".into()),
            url: Some("https://simulator.sandbox.midtrans.com/bca/va/payment".into()),
            title: Some("Midtrans".into()),
            activity: Some("Paying VA".into()),
            status: "working".into(),
            active: true,
            updated_at_ms: 2000,
        })
        .await;
    server
        .upsert_task(TrackedBrowserTask {
            task_id: "bt-other-project".into(),
            session_id: Some("sess-proj-b".into()),
            domain: Some("other.example.com".into()),
            url: Some("https://other.example.com".into()),
            title: Some("Other Project".into()),
            activity: Some("Browsing other project".into()),
            status: "working".into(),
            active: true,
            updated_at_ms: 2500,
        })
        .await;

    let http = reqwest::Client::new();
    // Session-filtered /tasks MUST isolate Project A from Project B!
    let resp: Value = http
        .get(format!(
            "http://127.0.0.1:{port}/api/{token}/tasks?session_id=sess-proj-a"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["latest_active_task_id"], "bt-midtrans");
    let tasks = resp["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0]["task_id"], "bt-midtrans");
    assert_eq!(tasks[1]["task_id"], "bt-admin");

    // Completing bt-midtrans automatically falls back latest_active_task_id to bt-admin.
    server
        .upsert_task(TrackedBrowserTask {
            task_id: "bt-midtrans".into(),
            session_id: Some("sess-proj-a".into()),
            domain: None,
            url: None,
            title: None,
            activity: None,
            status: "completed".into(),
            active: false,
            updated_at_ms: 3000,
        })
        .await;
    let resp2: Value = http
        .get(format!(
            "http://127.0.0.1:{port}/api/{token}/tasks?session_id=sess-proj-a"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp2["latest_active_task_id"], "bt-admin");
    assert!(resp2["server_now_ms"].as_u64().unwrap_or(0) > 0);

    // Session-scoped `/v/{token}/session/sess-proj-a/live` route auto-resolves ONLY to Project A's active task (`bt-admin`).
    let live_url = server.session_live_url("sess-proj-a");
    assert!(live_url.ends_with(&format!("/v/{token}/session/sess-proj-a/live")));
    let live_page = http.get(&live_url).send().await.unwrap();
    assert_eq!(live_page.status(), reqwest::StatusCode::OK);
    let live_html = live_page.text().await.unwrap();
    assert!(
        live_html.contains("\"bt-admin\"") && !live_html.contains("\"bt-other-project\""),
        "session-scoped /live page must only resolve tasks from sess-proj-a"
    );

    server.shutdown().await;
}

#[tokio::test]
async fn parked_409_websocket_closes_with_4009_without_stealing_present_display() {
    struct ParkedBackend {
        present_calls: Arc<Mutex<usize>>,
    }

    #[async_trait]
    impl LiveBrowserBackend for ParkedBackend {
        async fn browser_task_get(&self, _task_id: &str) -> Result<Value, MusedError> {
            Ok(json!({ "presented_task_id": "other-task" }))
        }
        async fn browser_task_present(
            &self,
            _task_id: &str,
            _viewer: Option<&Value>,
        ) -> Result<Value, MusedError> {
            *self.present_calls.lock().await += 1;
            Ok(json!({ "ok": true }))
        }
        async fn browser_task_takeover(
            &self,
            _task_id: &str,
            _viewer: Option<&Value>,
        ) -> Result<Value, MusedError> {
            Ok(json!({ "ok": true }))
        }
        async fn browser_task_heartbeat(&self, _task_id: &str) -> Result<Value, MusedError> {
            Ok(json!({ "ok": true }))
        }
        async fn browser_task_release(
            &self,
            _task_id: &str,
            _takeover_id: Option<&str>,
        ) -> Result<Value, MusedError> {
            Ok(json!({ "ok": true }))
        }
        async fn browser_task_stop(&self, _task_id: &str) -> Result<Value, MusedError> {
            Ok(json!({ "ok": true }))
        }
        async fn browser_task_close(&self, _task_id: &str) -> Result<Value, MusedError> {
            Ok(json!({ "ok": true }))
        }
        async fn browser_task_viewer(
            &self,
            _task_id: &str,
            _viewer: &Value,
        ) -> Result<Value, MusedError> {
            Ok(json!({ "ok": true }))
        }
        async fn browser_stream_attach(
            &self,
            _task_id: &str,
        ) -> Result<AttachedBrowserStream, MusedError> {
            Err(MusedError::gateway_text(409, "browser task is parked"))
        }
    }

    let present_calls = Arc::new(Mutex::new(0usize));
    let backend = Arc::new(ParkedBackend {
        present_calls: Arc::clone(&present_calls),
    });
    let server = LiveBrowserServer::start(backend).await.unwrap();
    let port = server.addr().port();
    let token = server.token().to_string();

    let ws_url = format!("ws://127.0.0.1:{port}/ws/{token}/task/bt-parked");
    let mut req = ws_url.into_client_request().unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        tokio_tungstenite::tungstenite::http::HeaderValue::from_static("binary"),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    let frame = ws.next().await.unwrap().unwrap();
    match frame {
        WsMessage::Close(Some(cf)) => {
            assert_eq!(u16::from(cf.code), 4009);
        }
        other => panic!("expected Close(4009) on parked 409 stream, got {other:?}"),
    }
    assert_eq!(
        *present_calls.lock().await,
        0,
        "409 on websockify must NEVER auto-call browser_task_present and steal :98"
    );

    server.shutdown().await;
}

struct CountingFetchBackend {
    fetches: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl LiveBrowserBackend for CountingFetchBackend {
    async fn browser_task_get(&self, task_id: &str) -> Result<Value, MusedError> {
        Ok(json!({"task_id": task_id, "status": "running"}))
    }
    async fn browser_task_present(
        &self,
        task_id: &str,
        _viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"presented_task_id": task_id}))
    }
    async fn browser_task_takeover(
        &self,
        task_id: &str,
        _viewer: Option<&Value>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"task_id": task_id}))
    }
    async fn browser_task_heartbeat(&self, _task_id: &str) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_release(
        &self,
        _task_id: &str,
        _takeover_id: Option<&str>,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_stop(&self, _task_id: &str) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_close(&self, _task_id: &str) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_viewer(
        &self,
        _task_id: &str,
        _viewer: &Value,
    ) -> Result<Value, MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_stream_attach(
        &self,
        _task_id: &str,
    ) -> Result<AttachedBrowserStream, MusedError> {
        Err(MusedError::Validation("no stream".into()))
    }
    async fn fetch_remote_bytes(&self, _remote_path: &str) -> Result<Vec<u8>, MusedError> {
        self.fetches.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        Ok(b"\x89PNG-FAKE-SHOT".to_vec())
    }
}

#[tokio::test]
async fn live_screenshot_etag_cache_singleflight_and_unsafe_path() {
    let backend = Arc::new(CountingFetchBackend {
        fetches: std::sync::atomic::AtomicUsize::new(0),
    });
    let server = LiveBrowserServer::start(Arc::clone(&backend) as Arc<dyn LiveBrowserBackend>)
        .await
        .expect("server starts");
    let http = reqwest::Client::new();
    let url = |task: &str| {
        format!(
            "http://127.0.0.1:{}/api/{}/task/{task}/screenshot",
            server.addr().port(),
            server.token()
        )
    };

    // Safe (unique timestamped) remote path: retained + ETag revalidation.
    server
        .register_remote_screenshot(
            "safe",
            "screenshots/bt-12345678/frame-20270102083000123.png".to_string(),
        )
        .await;
    let first = http.get(url("safe")).send().await.unwrap();
    assert_eq!(first.status(), reqwest::StatusCode::OK);
    assert_eq!(first.headers()["content-type"], "image/png");
    let etag = first.headers()["etag"].to_str().unwrap().to_string();
    assert!(etag.starts_with('"') && etag.ends_with('"'));
    assert_eq!(first.bytes().await.unwrap().as_ref(), b"\x89PNG-FAKE-SHOT");
    for _ in 0..3 {
        let resp = http.get(url("safe")).send().await.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(resp.bytes().await.unwrap().as_ref(), b"\x89PNG-FAKE-SHOT");
    }
    assert_eq!(
        backend.fetches.load(Ordering::SeqCst),
        1,
        "safe path cached"
    );
    let reval = http
        .get(url("safe"))
        .header(reqwest::header::IF_NONE_MATCH, &etag)
        .send()
        .await
        .unwrap();
    assert_eq!(reval.status(), reqwest::StatusCode::NOT_MODIFIED);
    assert_eq!(reval.headers()["etag"], etag.as_str());
    assert!(reval.bytes().await.unwrap().is_empty());
    assert_eq!(backend.fetches.load(Ordering::SeqCst), 1);

    // Unsafe generic path: concurrent loads singleflight, but sequential
    // loads are never retained (could be overwritten remotely).
    server
        .register_remote_screenshot("generic", "screenshots/shot.png".to_string())
        .await;
    let outs =
        futures_util::future::join_all((0..6).map(|_| http.get(url("generic")).send())).await;
    for resp in outs {
        let resp = resp.unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(resp.bytes().await.unwrap().as_ref(), b"\x89PNG-FAKE-SHOT");
    }
    assert_eq!(
        backend.fetches.load(Ordering::SeqCst),
        2,
        "concurrent generic loads share one fetch"
    );
    let again = http.get(url("generic")).send().await.unwrap();
    assert_eq!(again.status(), reqwest::StatusCode::OK);
    assert_eq!(
        backend.fetches.load(Ordering::SeqCst),
        3,
        "generic path not retained"
    );

    // Local file: cached by path+mtime+len; changed file reloads.
    let tmp = tempfile::tempdir().unwrap();
    let shot = tmp.path().join("local.jpg");
    std::fs::write(&shot, b"JPEG-ONE").unwrap();
    server.register_screenshot("local", shot.clone()).await;
    let a = http.get(url("local")).send().await.unwrap();
    assert_eq!(a.headers()["content-type"], "image/jpeg");
    let etag_a = a.headers()["etag"].to_str().unwrap().to_string();
    assert_eq!(a.bytes().await.unwrap().as_ref(), b"JPEG-ONE");
    std::fs::write(&shot, b"JPEG-TWO-LONGER").unwrap();
    let b = http.get(url("local")).send().await.unwrap();
    assert_ne!(b.headers()["etag"].to_str().unwrap(), etag_a);
    assert_eq!(b.bytes().await.unwrap().as_ref(), b"JPEG-TWO-LONGER");

    server.shutdown().await;
}

#[test]
fn standby_poll_revalidates_with_etag_and_resets_on_task_switch() {
    let html = include_str!("../assets/live_browser.html");
    let fetch_start = html.find("async function fetchStandbySnapshot").unwrap();
    let fetch_end = html[fetch_start..].find("function enterStandby").unwrap() + fetch_start;
    let fetch_fn = &html[fetch_start..fetch_end];
    assert!(
        fetch_fn.contains("If-None-Match"),
        "standby poll sends validator"
    );
    assert!(
        fetch_fn.contains("resp.status === 304"),
        "304 keeps current frame"
    );
    assert!(
        !fetch_fn.contains("?t=${Date.now()}"),
        "no cache-buster defeating the ETag"
    );
    assert!(fetch_fn.contains("standbyEtagTaskId === taskId"));
    let switch_start = html.find("async function switchToTask").unwrap();
    let switch_fn = &html[switch_start..switch_start + 1200];
    assert!(
        switch_fn.contains("standbyEtag = null"),
        "etag reset on task switch"
    );
    assert!(switch_fn.contains("standbyEtagTaskId = null"));
}
