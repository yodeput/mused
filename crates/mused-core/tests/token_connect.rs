//! Fake-gateway tests for connect-token caching, lane singleflight,
//! parallel media prewarm, and wake token threading/backoff.
//!
//! Everything runs against a local fake (axum HTTP + Noise-XX WebSocket on
//! 127.0.0.1): no live account, no network beyond loopback, no real config.
//! This file deliberately uses only the public API that exists in the
//! behavior-preserving endpoints-seam commit, so `scripts/10wh/token-connect.py`
//! can copy it onto that commit to build the "before" bench binary.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use serde_json::{json, Value};
use tokio::net::TcpListener;

use mused_core::proto::{
    service_frame, ApplicationResponse, NoiseTransportFrame, ServiceFrame, ServiceRequest,
    ServiceResponse,
};
use mused_core::{save_auth_file, CookieRecord, EnvMap, GatewayEndpoints, MuseClient};

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
struct Counts {
    auth: usize,
    session: usize,
    hatch: usize,
    wake: usize,
    ws_attempts: usize,
    ws_ok: usize,
    rpc: usize,
}

#[derive(Clone, Debug)]
struct Recorded {
    endpoint: &'static str,
    cookie: String,
    authorization: String,
}

struct FakeConfig {
    delay: Duration,
    /// Token returned by the nth auth/check (last entry repeats).
    auth_tokens: Vec<String>,
    reject_hatch_tokens: HashSet<String>,
    reject_wake_tokens: HashSet<String>,
    /// Rotate `hatch_sess` to this value on the first auth/check.
    rotate_cookie: Option<String>,
    /// Refuse this many initial WebSocket upgrades with HTTP 502 (VM asleep).
    ws_refuse_first: usize,
}

impl Default for FakeConfig {
    fn default() -> Self {
        Self {
            delay: Duration::ZERO,
            auth_tokens: vec!["access-1".to_string()],
            reject_hatch_tokens: HashSet::new(),
            reject_wake_tokens: HashSet::new(),
            rotate_cookie: None,
            ws_refuse_first: 0,
        }
    }
}

struct Fake {
    config: FakeConfig,
    counts: Mutex<Counts>,
    recorded: Mutex<Vec<Recorded>>,
    endpoints: GatewayEndpoints,
}

impl Fake {
    fn counts(&self) -> Counts {
        *self.counts.lock().unwrap()
    }

    fn recorded(&self, endpoint: &str) -> Vec<Recorded> {
        self.recorded
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.endpoint == endpoint)
            .cloned()
            .collect()
    }

    async fn nap(&self) {
        if !self.config.delay.is_zero() {
            tokio::time::sleep(self.config.delay).await;
        }
    }

    fn record(&self, endpoint: &'static str, headers: &HeaderMap) {
        let get = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string()
        };
        self.recorded.lock().unwrap().push(Recorded {
            endpoint,
            cookie: get("cookie"),
            authorization: get("authorization"),
        });
    }
}

fn bearer(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim_start_matches("Bearer ")
        .to_string()
}

async fn auth_check(State(fake): State<Arc<Fake>>, headers: HeaderMap) -> impl IntoResponse {
    fake.nap().await;
    fake.record("auth", &headers);
    let n = {
        let mut counts = fake.counts.lock().unwrap();
        counts.auth += 1;
        counts.auth
    };
    let token = fake
        .config
        .auth_tokens
        .get(n - 1)
        .or_else(|| fake.config.auth_tokens.last())
        .cloned()
        .unwrap_or_else(|| "access-1".to_string());
    let mut response_headers = HeaderMap::new();
    if n == 1 {
        if let Some(rotated) = &fake.config.rotate_cookie {
            response_headers.insert(
                "set-cookie",
                format!("hatch_sess={rotated}; Domain=.muse.ai; Path=/; HttpOnly")
                    .parse()
                    .unwrap(),
            );
        }
    }
    (
        response_headers,
        Json(json!({ "ok": true, "access_token": token })),
    )
}

async fn session(State(fake): State<Arc<Fake>>, headers: HeaderMap) -> impl IntoResponse {
    fake.nap().await;
    fake.record("session", &headers);
    fake.counts.lock().unwrap().session += 1;
    Json(json!({ "vm_id": "vm-fake-1" }))
}

async fn hatch_token(State(fake): State<Arc<Fake>>, headers: HeaderMap) -> impl IntoResponse {
    fake.nap().await;
    fake.record("hatch", &headers);
    fake.counts.lock().unwrap().hatch += 1;
    if fake.config.reject_hatch_tokens.contains(&bearer(&headers)) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "stale token" })),
        )
            .into_response();
    }
    Json(json!({ "token": "hatch-1" })).into_response()
}

async fn wake(State(fake): State<Arc<Fake>>, headers: HeaderMap) -> impl IntoResponse {
    fake.nap().await;
    fake.record("wake", &headers);
    fake.counts.lock().unwrap().wake += 1;
    if fake.config.reject_wake_tokens.contains(&bearer(&headers)) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "stale token" })),
        )
            .into_response();
    }
    Json(json!({ "ok": true, "state": "waking" })).into_response()
}

async fn serve_ws_connection(fake: Arc<Fake>, stream: tokio::net::TcpStream) {
    let attempt = {
        let mut counts = fake.counts.lock().unwrap();
        counts.ws_attempts += 1;
        counts.ws_attempts
    };
    fake.nap().await;
    if attempt <= fake.config.ws_refuse_first {
        // VM asleep: refuse the upgrade the way the real edge does.
        let _ = tokio_tungstenite::accept_hdr_async(
            stream,
            |_req: &tokio_tungstenite::tungstenite::handshake::server::Request,
             _resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                Err(tokio_tungstenite::tungstenite::http::Response::builder()
                    .status(502)
                    .body(Some("vm unavailable".to_string()))
                    .unwrap())
            },
        )
        .await;
        return;
    }
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    fake.counts.lock().unwrap().ws_ok += 1;

    let builder = snow::Builder::new("Noise_XX_25519_AESGCM_SHA256".parse().unwrap());
    let Ok(keypair) = builder.generate_keypair() else {
        return;
    };
    let Ok(mut handshake) = builder
        .local_private_key(&keypair.private)
        .build_responder()
    else {
        return;
    };
    let mut buf = vec![0u8; 65535];
    // msg1: e
    let Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(msg1))) = ws.next().await else {
        return;
    };
    if handshake.read_message(&msg1, &mut buf).is_err() {
        return;
    }
    // msg2: e, ee, s, es
    let Ok(len) = handshake.write_message(&[], &mut buf) else {
        return;
    };
    if ws
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            buf[..len].to_vec().into(),
        ))
        .await
        .is_err()
    {
        return;
    }
    // msg3: s, se
    let Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(msg3))) = ws.next().await else {
        return;
    };
    if handshake.read_message(&msg3, &mut buf).is_err() {
        return;
    }
    let Ok(mut transport) = handshake.into_transport_mode() else {
        return;
    };

    while let Some(Ok(message)) = ws.next().await {
        let tokio_tungstenite::tungstenite::Message::Binary(ciphertext) = message else {
            continue;
        };
        let Ok(len) = transport.read_message(&ciphertext, &mut buf) else {
            break;
        };
        let Ok(frame) = NoiseTransportFrame::decode(&buf[..len]) else {
            break;
        };
        let Some(payload) = frame.payload else {
            continue;
        };
        let Ok(service_req) = ServiceRequest::decode(payload.as_slice()) else {
            continue;
        };
        let Ok(service_frame) = ServiceFrame::decode(service_req.payload.as_slice()) else {
            continue;
        };
        if !matches!(service_frame.kind, Some(service_frame::Kind::Request(_))) {
            continue;
        }
        fake.nap().await;
        fake.counts.lock().unwrap().rpc += 1;
        let resp_frame = ServiceFrame {
            stream_id: service_frame.stream_id,
            kind: Some(service_frame::Kind::Response(ApplicationResponse {
                status: 200,
                headers: vec![],
                body: json!({ "ok": true, "result": { "status": "online", "vm_id": "vm-fake-1" } })
                    .to_string()
                    .into_bytes(),
                end_body: true,
            })),
        };
        let outer = ServiceResponse {
            payload: resp_frame.encode_to_vec(),
        }
        .encode_to_vec();
        let resp_transport = NoiseTransportFrame {
            payload: Some(outer),
            total_chunks: Some(1),
            chunk_id: Some(service_frame.stream_id),
            chunk_index: Some(0),
        };
        let Ok(len) = transport.write_message(&resp_transport.encode_to_vec(), &mut buf) else {
            break;
        };
        if ws
            .send(tokio_tungstenite::tungstenite::Message::Binary(
                buf[..len].to_vec().into(),
            ))
            .await
            .is_err()
        {
            break;
        }
    }
}

async fn start_fake(config: FakeConfig) -> Arc<Fake> {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_port = http_listener.local_addr().unwrap().port();
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();

    let fake = Arc::new(Fake {
        config,
        counts: Mutex::new(Counts::default()),
        recorded: Mutex::new(Vec::new()),
        endpoints: GatewayEndpoints::new(
            format!("http://127.0.0.1:{http_port}"),
            format!("ws://127.0.0.1:{ws_port}/v1/noise"),
        ),
    });

    let app = Router::new()
        .route("/api/auth/check", post(auth_check))
        .route("/api/session", get(session))
        .route("/api/hatch/token", post(hatch_token))
        .route("/api/hatch/vm/wake", post(wake))
        .with_state(Arc::clone(&fake));
    tokio::spawn(async move {
        let _ = axum::serve(http_listener, app).await;
    });
    let ws_fake = Arc::clone(&fake);
    tokio::spawn(async move {
        while let Ok((stream, _)) = ws_listener.accept().await {
            tokio::spawn(serve_ws_connection(Arc::clone(&ws_fake), stream));
        }
    });
    fake
}

struct TestClient {
    client: MuseClient,
    _tmp: tempfile::TempDir,
    config_dir: std::path::PathBuf,
}

fn test_client(fake: &Fake, auto_wake: bool) -> TestClient {
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("config");
    let mut env: EnvMap = BTreeMap::new();
    env.insert(
        "MUSED_CONFIG_DIR".to_string(),
        config_dir.to_string_lossy().to_string(),
    );
    env.insert(
        "MUSED_DATA_DIR".to_string(),
        tmp.path().join("data").to_string_lossy().to_string(),
    );
    save_auth_file(
        &[CookieRecord {
            name: "hatch_sess".to_string(),
            value: "old-cookie".to_string(),
            domain: ".muse.ai".to_string(),
            path: "/".to_string(),
            expires: None,
            http_only: true,
            secure: true,
            same_site: None,
        }],
        Some("vm-fake-1"),
        Some(&env),
    )
    .unwrap();
    let client = MuseClient::new(Some(env), auto_wake, Duration::from_secs(30))
        .with_gateway_endpoints(fake.endpoints.clone());
    TestClient {
        client,
        _tmp: tmp,
        config_dir,
    }
}

async fn health(gw: &Arc<mused_core::Gateway>) -> Value {
    gw.request("vm.health", None, None, None, Duration::from_secs(10))
        .await
        .unwrap()
}

#[tokio::test]
async fn cold_connect_caches_token_for_media_lane() {
    let fake = start_fake(FakeConfig::default()).await;
    let tc = test_client(&fake, false);

    let main = tc.client.gateway(Some(false), None).await.unwrap();
    let main_health = health(&main).await;
    let media = tc.client.media_gateway(Some(false), None).await.unwrap();
    let media_health = health(&media).await;

    assert_eq!(main_health, media_health);
    assert_eq!(main_health["status"], "online");
    assert!(!Arc::ptr_eq(&main, &media));
    let counts = fake.counts();
    assert_eq!(counts.auth, 1, "media lane must reuse the cached token");
    assert_eq!(counts.hatch, 2, "one hatch per lane");
    assert_eq!(counts.ws_ok, 2);

    // Cached lane: no new RPCs at all.
    let again = tc.client.gateway(Some(false), None).await.unwrap();
    assert!(Arc::ptr_eq(&main, &again));
    assert_eq!(fake.counts(), counts);
    tc.client.close().await;
}

#[tokio::test]
async fn parallel_prewarm_shares_one_auth_and_warms_media() {
    let fake = start_fake(FakeConfig {
        delay: Duration::from_millis(30),
        ..Default::default()
    })
    .await;
    let tc = test_client(&fake, false);

    tc.client.prewarm().await;
    let counts = fake.counts();
    assert_eq!(counts.auth, 1, "parallel lanes share one auth/check");
    assert_eq!(counts.hatch, 2);
    assert_eq!(counts.ws_ok, 2);

    // First media use is already warm: no cold connect chain.
    let media = tc.client.media_gateway(Some(false), None).await.unwrap();
    let _ = health(&media).await;
    let after = fake.counts();
    assert_eq!(after.auth, counts.auth);
    assert_eq!(after.hatch, counts.hatch);
    assert_eq!(after.ws_ok, counts.ws_ok);
    tc.client.close().await;
}

#[tokio::test]
async fn concurrent_same_lane_singleflight_no_duplicate_hatch() {
    let fake = start_fake(FakeConfig {
        delay: Duration::from_millis(30),
        ..Default::default()
    })
    .await;
    let tc = Arc::new(test_client(&fake, false));

    let mut handles = Vec::new();
    for _ in 0..16 {
        let tc = Arc::clone(&tc);
        handles.push(tokio::spawn(async move {
            tc.client.gateway(Some(false), None).await
        }));
    }
    let mut gateways = Vec::new();
    for handle in handles {
        gateways.push(handle.await.unwrap().unwrap());
    }
    assert!(gateways.iter().all(|gw| Arc::ptr_eq(gw, &gateways[0])));
    let counts = fake.counts();
    assert_eq!(counts.auth, 1);
    assert_eq!(counts.hatch, 1, "no duplicate hatch under concurrency");
    assert_eq!(counts.ws_ok, 1);
    tc.client.close().await;
}

#[tokio::test]
async fn stale_token_refreshed_inside_connect_and_cached() {
    let fake = start_fake(FakeConfig {
        auth_tokens: vec!["stale-token".to_string(), "fresh-token".to_string()],
        reject_hatch_tokens: ["stale-token".to_string()].into_iter().collect(),
        ..Default::default()
    })
    .await;
    let tc = test_client(&fake, false);

    let main = tc.client.gateway(Some(false), None).await.unwrap();
    let _ = health(&main).await;
    let counts = fake.counts();
    assert_eq!(counts.auth, 2, "stale hatch 401 triggers one refresh");
    assert_eq!(counts.hatch, 2);

    // The refreshed token is what got cached for the media lane.
    let media = tc.client.media_gateway(Some(false), None).await.unwrap();
    let _ = health(&media).await;
    let counts = fake.counts();
    assert_eq!(counts.auth, 2, "no third auth/check");
    assert_eq!(counts.hatch, 3);
    let hatch_auth: Vec<String> = fake
        .recorded("hatch")
        .iter()
        .map(|r| r.authorization.clone())
        .collect();
    assert_eq!(
        hatch_auth,
        vec![
            "Bearer stale-token",
            "Bearer fresh-token",
            "Bearer fresh-token"
        ]
    );
    tc.client.close().await;
}

#[tokio::test]
async fn stale_cached_token_outer_retry_preserved() {
    // Cache token-a via check_auth; hatch rejects token-a and the internally
    // refreshed token-b, so the outer stale-token retry must revalidate
    // (token-c) and connect.
    let fake = start_fake(FakeConfig {
        auth_tokens: vec![
            "token-a".to_string(),
            "token-b".to_string(),
            "token-c".to_string(),
        ],
        reject_hatch_tokens: ["token-a".to_string(), "token-b".to_string()]
            .into_iter()
            .collect(),
        ..Default::default()
    })
    .await;
    let tc = test_client(&fake, false);

    let (ok, err) = tc.client.check_auth().await;
    assert!(ok, "check_auth failed: {err:?}");
    let main = tc.client.gateway(Some(false), None).await.unwrap();
    let _ = health(&main).await;
    let counts = fake.counts();
    assert_eq!(counts.auth, 3);
    assert_eq!(counts.hatch, 3);
    let hatch_auth: Vec<String> = fake
        .recorded("hatch")
        .iter()
        .map(|r| r.authorization.clone())
        .collect();
    assert_eq!(
        hatch_auth,
        vec!["Bearer token-a", "Bearer token-b", "Bearer token-c"]
    );
    tc.client.close().await;
}

#[tokio::test]
async fn cookie_rotation_threaded_to_both_lanes_and_persisted_once() {
    let fake = start_fake(FakeConfig {
        rotate_cookie: Some("rotated-cookie".to_string()),
        ..Default::default()
    })
    .await;
    let tc = test_client(&fake, false);

    let main = tc.client.gateway(Some(false), None).await.unwrap();
    let _ = health(&main).await;
    let media = tc.client.media_gateway(Some(false), None).await.unwrap();
    let _ = health(&media).await;

    assert_eq!(fake.counts().auth, 1);
    for recorded in fake.recorded("hatch") {
        assert_eq!(
            recorded.cookie.matches("hatch_sess=").count(),
            1,
            "exactly one hatch_sess in cookie header: {}",
            recorded.cookie
        );
        assert!(
            recorded.cookie.contains("hatch_sess=rotated-cookie"),
            "rotated cookie threaded to hatch: {}",
            recorded.cookie
        );
        assert!(!recorded.cookie.contains("old-cookie"));
    }
    let auth_json = std::fs::read_to_string(
        tc.config_dir
            .join("accounts")
            .join("default")
            .join("auth.json"),
    )
    .unwrap();
    let parsed: Value = serde_json::from_str(&auth_json).unwrap();
    let sess: Vec<&Value> = parsed["cookies"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["name"] == "hatch_sess")
        .collect();
    assert_eq!(sess.len(), 1, "rotation persisted exactly once");
    assert_eq!(sess[0]["value"], "rotated-cookie");
    tc.client.close().await;
}

#[tokio::test]
async fn wake_json_identical_and_token_threaded_through_polls() {
    let fake = start_fake(FakeConfig {
        ws_refuse_first: 2,
        ..Default::default()
    })
    .await;
    let tc = test_client(&fake, false);

    let started = Instant::now();
    let value = tc
        .client
        .wake(true, Some(Duration::from_secs(30)))
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(
        value,
        json!({
            "ok": true,
            "vm_id": "vm-fake-1",
            "wake_requested": true,
            "http_status": 200,
            "ready": true,
            "body": { "ok": true, "state": "waking" }
        }),
        "wake JSON shape must be identical"
    );
    let counts = fake.counts();
    assert_eq!(
        counts.auth, 1,
        "wake + readiness polls share one auth/check"
    );
    assert_eq!(counts.wake, 1);
    assert_eq!(counts.hatch, 3, "one hatch per readiness attempt");
    assert_eq!(counts.ws_attempts, 3);
    assert_eq!(counts.ws_ok, 1);
    assert!(
        elapsed < Duration::from_millis(1500),
        "backoff polls (250+500ms) beat the old flat 3s poll: {elapsed:?}"
    );

    // Token cached from the wake: next connect skips auth/check.
    let main = tc.client.gateway(Some(false), None).await.unwrap();
    let _ = health(&main).await;
    assert_eq!(fake.counts().auth, 1);
    tc.client.close().await;
}

#[tokio::test]
async fn wake_stale_cached_token_refreshes_once() {
    let fake = start_fake(FakeConfig {
        auth_tokens: vec!["stale-token".to_string(), "fresh-token".to_string()],
        reject_wake_tokens: ["stale-token".to_string()].into_iter().collect(),
        ..Default::default()
    })
    .await;
    let tc = test_client(&fake, false);

    let (ok, err) = tc.client.check_auth().await;
    assert!(ok, "check_auth failed: {err:?}");
    let value = tc
        .client
        .wake(false, Some(Duration::from_secs(30)))
        .await
        .unwrap();
    assert_eq!(value["ok"], true);
    assert_eq!(value["ready"], false);
    let counts = fake.counts();
    assert_eq!(counts.auth, 2, "one refresh after wake 401");
    assert_eq!(counts.wake, 2);
    let wake_auth: Vec<String> = fake
        .recorded("wake")
        .iter()
        .map(|r| r.authorization.clone())
        .collect();
    assert_eq!(wake_auth, vec!["Bearer stale-token", "Bearer fresh-token"]);

    // Fresh token cached: connect does not re-authenticate.
    let main = tc.client.gateway(Some(false), None).await.unwrap();
    let _ = health(&main).await;
    assert_eq!(fake.counts().auth, 2);
    tc.client.close().await;
}

#[tokio::test]
async fn auto_wake_connect_threads_token_and_backs_off() {
    let fake = start_fake(FakeConfig {
        ws_refuse_first: 3,
        ..Default::default()
    })
    .await;
    let tc = test_client(&fake, true);

    let started = Instant::now();
    let main = tc.client.gateway(None, None).await.unwrap();
    let value = health(&main).await;
    let elapsed = started.elapsed();
    assert_eq!(value["status"], "online");
    let counts = fake.counts();
    assert_eq!(
        counts.auth, 1,
        "connect + wake + polls share one auth/check"
    );
    assert_eq!(counts.wake, 1);
    assert_eq!(counts.hatch, 4);
    assert_eq!(counts.ws_attempts, 4);
    assert!(
        elapsed < Duration::from_millis(2500),
        "250+500+1000ms backoff beats 2x flat 3s polls: {elapsed:?}"
    );
    tc.client.close().await;
}

// -- bench harness (scripts/10wh/token-connect.py) ---------------------------
//
// One scenario per process, fresh fake + fresh config, 50ms per RPC unit
// (HTTP auth/session/hatch/wake, WS attempt, VM RPC). Prints one
// TOKEN_CONNECT_BENCH_JSON line with elapsed ms, RPC counts, errors, and a
// normalized-output checksum that must match before/after.

fn checksum(text: &str) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    text.hash(&mut hasher);
    hasher.finish()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "bench harness driven by scripts/10wh/token-connect.py"]
async fn token_connect_bench() {
    let scenario = std::env::var("MUSED_TOKEN_CONNECT_SCENARIO")
        .unwrap_or_else(|_| "cold_command_media".to_string());
    let delay_ms: u64 = std::env::var("MUSED_TOKEN_CONNECT_DELAY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50);
    let delay = Duration::from_millis(delay_ms);

    let (config, auto_wake) = match scenario.as_str() {
        "wake_typical" => (
            FakeConfig {
                delay,
                ws_refuse_first: 1,
                ..Default::default()
            },
            true,
        ),
        "wake_extreme" => (
            FakeConfig {
                delay,
                ws_refuse_first: 4,
                ..Default::default()
            },
            true,
        ),
        _ => (
            FakeConfig {
                delay,
                ..Default::default()
            },
            false,
        ),
    };
    let fake = start_fake(config).await;
    let tc = Arc::new(test_client(&fake, auto_wake));

    let started = Instant::now();
    let mut first_use_ms: Option<f64> = None;
    let outcome: Result<String, String> = async {
        match scenario.as_str() {
            "cold_command_media" => {
                let main = tc
                    .client
                    .gateway(Some(false), None)
                    .await
                    .map_err(|e| e.to_string())?;
                let a = health(&main).await;
                let media = tc
                    .client
                    .media_gateway(Some(false), None)
                    .await
                    .map_err(|e| e.to_string())?;
                let b = health(&media).await;
                Ok(format!("{a}|{b}"))
            }
            "prewarm_media_first_use" => {
                tc.client.prewarm().await;
                let first = Instant::now();
                let media = tc
                    .client
                    .media_gateway(Some(false), None)
                    .await
                    .map_err(|e| e.to_string())?;
                let b = health(&media).await;
                first_use_ms = Some(first.elapsed().as_secs_f64() * 1000.0);
                let main = tc
                    .client
                    .gateway(Some(false), None)
                    .await
                    .map_err(|e| e.to_string())?;
                let a = health(&main).await;
                Ok(format!("{a}|{b}"))
            }
            "concurrent16_cold" => {
                let mut handles = Vec::new();
                for _ in 0..16 {
                    let tc = Arc::clone(&tc);
                    handles.push(tokio::spawn(async move {
                        tc.client.gateway(Some(false), None).await
                    }));
                }
                let mut gateways = Vec::new();
                for handle in handles {
                    gateways.push(
                        handle
                            .await
                            .map_err(|e| e.to_string())?
                            .map_err(|e| e.to_string())?,
                    );
                }
                let same = gateways.iter().all(|gw| Arc::ptr_eq(gw, &gateways[0]));
                let a = health(&gateways[0]).await;
                Ok(format!("{a}|same={same}"))
            }
            "wake_typical" | "wake_extreme" => {
                let main = tc
                    .client
                    .gateway(None, None)
                    .await
                    .map_err(|e| e.to_string())?;
                let a = health(&main).await;
                Ok(format!("{a}"))
            }
            other => Err(format!("unknown scenario {other}")),
        }
    }
    .await;
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let counts = fake.counts();
    let (errors, output) = match outcome {
        Ok(output) => (0, output),
        Err(e) => (1, format!("error: {e}")),
    };
    println!(
        "TOKEN_CONNECT_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": elapsed_ms,
            "first_use_ms": first_use_ms,
            "auth": counts.auth,
            "session": counts.session,
            "hatch": counts.hatch,
            "wake": counts.wake,
            "ws_attempts": counts.ws_attempts,
            "ws_ok": counts.ws_ok,
            "rpc": counts.rpc,
            "errors": errors,
            "checksum": checksum(&output),
            "output": output,
        })
    );
    tc.client.close().await;
}
