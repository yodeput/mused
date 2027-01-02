//! Ignored bench harness restoring the deleted R3 bench companions
//! for the history (3078393), gateway (2cc0a3b), sessions/discovery
//! (006a622), and redact (3f0acb0) wins, driven by
//! `scripts/10wh/r3.py`. The fuzzy/desktop/slash/egress halves live
//! in `crates/mused-acp/tests/r3_bench.rs`.
//!
//! Uses only public API present at base 33a0dab (the parent of the
//! six R3 commits) so the same file builds the "before" binary in a
//! base checkout and the "after" binary here. No R3-added API is
//! referenced (no owned extract, borrowed text, summary collect,
//! in-place redact, or sessions-list accessor): every scenario
//! drives the pre-R3 entry point whose internals R3 optimized.
//!
//! Scenarios (`MUSED_R3_BENCH_SCENARIO`):
//!   history-typical   50 events x 2KiB text, 20 snapshots
//!   history-extreme   25 events x 128KiB text, 200 snapshots,
//!                     256KiB final-text reconcile per snapshot
//!   gateway-typical   3000 sequential small RPCs
//!   gateway-extreme   64 concurrent 256KiB fs.write RPCs (16MiB)
//!   sessions-typical  5 sequential sessions.list, 50ms fake RPC
//!   sessions-extreme  50 sequential sessions.list, 20ms fake RPC
//!   discovery-extreme action ID at head of a 2MiB chunk + 7 throttled
//!                     2MiB sibling chunks (early exit / sibling abort)
//!   redact-typical    nested payload, ~500 keys, 200 passes
//!   redact-extreme    10k keys, 20 passes
//!
//! Faked: in-memory history/redact fixtures, fake Noise gateway on
//! 127.0.0.1 (echo/hash responses, fixed per-RPC delay for the
//! sessions scenarios, RPC + received-frame counters), fake axum
//! chunk server on 127.0.0.1 with throttled bodies and written-byte
//! counters, temp HOME/config/data dirs. No live account, network,
//! or config is touched. The gateway extreme replaces the original
//! 1ms/chunk throttle + ping p95 probe with the same 16MiB bulk
//! total as concurrent writers, which is what exercises writer
//! batching; frame counts are reported as the mechanism metric.
//! Prints one `R3_BENCH_JSON {...}` line; checksum covers the exact
//! observable output, timings excluded.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use axum::routing::get;
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use mused_core::gateway::{build_no_redirect_http_client, Gateway, NOISE_CHUNK_SIZE};
use mused_core::media::{collect_turn_reply, extract_history_events, StreamTextDeduper};
use mused_core::proto::{
    service_frame, ApplicationResponse, NoiseTransportFrame, ServiceFrame, ServiceRequest,
};
use mused_core::usage::discover_subscription_action_id;
use mused_core::{redact_sensitive, EnvMap, MuseClient};
use prost::Message as _;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";

fn fnv1a(data: &[u8]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in data {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

struct Outcome {
    ms: f64,
    errors: usize,
    checksum: String,
    counts: Value,
}

#[derive(Default)]
struct FakeState {
    rpc: usize,
    ws_frames: usize,
    delay_ms: u64,
    sessions_payload: Value,
}

type Shared = Arc<Mutex<FakeState>>;

fn fake_process(state: &FakeState, verb: &str, path: &str, body: &[u8]) -> (i32, Vec<u8>) {
    if verb == "GET" && path.starts_with("/api/session/list") {
        return (200, serde_json::to_vec(&state.sessions_payload).unwrap());
    }
    // Echo a deterministic digest of the request so the client-side
    // checksum verifies every response body byte-for-byte.
    let reply = json!({
        "ok": true,
        "verb": verb,
        "path": path,
        "body_len": body.len(),
        "body_hash": fnv1a(body),
    });
    (200, serde_json::to_vec(&reply).unwrap())
}

async fn spawn_fake_gateway(state: Shared) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let builder = snow::Builder::new(NOISE_PATTERN.parse().unwrap());
        let kp = builder.generate_keypair().unwrap();
        let mut noise = builder
            .local_private_key(&kp.private)
            .build_responder()
            .unwrap();
        let mut buf = vec![0u8; 65535];
        let Some(Ok(WsMessage::Binary(m1))) = ws.next().await else {
            return;
        };
        noise.read_message(&m1, &mut buf).unwrap();
        let n2 = noise.write_message(&[], &mut buf).unwrap();
        ws.send(WsMessage::Binary(buf[..n2].to_vec().into()))
            .await
            .unwrap();
        let Some(Ok(WsMessage::Binary(m3))) = ws.next().await else {
            return;
        };
        noise.read_message(&m3, &mut buf).unwrap();
        let transport = Arc::new(tokio::sync::Mutex::new(
            noise.into_transport_mode().unwrap(),
        ));
        let (sink, mut rx) = ws.split();
        let sink = Arc::new(tokio::sync::Mutex::new(sink));
        let mut chunks_map: HashMap<i64, HashMap<u32, Vec<u8>>> = HashMap::new();
        while let Some(Ok(msg)) = rx.next().await {
            let WsMessage::Binary(ct) = msg else { continue };
            state.lock().unwrap().ws_frames += 1;
            let pt = {
                let mut t = transport.lock().await;
                let n = t.read_message(&ct, &mut buf).unwrap();
                buf[..n].to_vec()
            };
            let ntf = NoiseTransportFrame::decode(pt.as_slice()).unwrap();
            let total = ntf.total_chunks.unwrap_or(1).max(1);
            let chunk_id = ntf.chunk_id.unwrap_or(0);
            let chunk_index = ntf.chunk_index.unwrap_or(0);
            let part = ntf.payload.unwrap_or_default();
            let outer = if total <= 1 {
                part
            } else {
                let bucket = chunks_map.entry(chunk_id).or_default();
                bucket.insert(chunk_index, part);
                if (bucket.len() as u32) < total {
                    continue;
                }
                let done = chunks_map.remove(&chunk_id).unwrap();
                let mut combined = Vec::with_capacity(total as usize * NOISE_CHUNK_SIZE);
                for i in 0..total {
                    combined.extend_from_slice(&done[&i]);
                }
                combined
            };
            let sreq = ServiceRequest::decode(outer.as_slice()).unwrap();
            let sf = ServiceFrame::decode(sreq.payload.as_slice()).unwrap();
            let state = Arc::clone(&state);
            let transport = Arc::clone(&transport);
            let sink = Arc::clone(&sink);
            tokio::spawn(async move {
                let Some(service_frame::Kind::Request(req)) = sf.kind else {
                    return;
                };
                let delay_ms = {
                    let mut st = state.lock().unwrap();
                    st.rpc += 1;
                    st.delay_ms
                };
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let (status, body) = {
                    let st = state.lock().unwrap();
                    fake_process(&st, &req.verb, &req.path, &req.body)
                };
                let reply = ServiceFrame {
                    stream_id: sf.stream_id,
                    kind: Some(service_frame::Kind::Response(ApplicationResponse {
                        status,
                        headers: vec![],
                        body,
                        end_body: true,
                    })),
                };
                let outer = mused_core::proto::ServiceResponse {
                    payload: reply.encode_to_vec(),
                }
                .encode_to_vec();
                let parts: Vec<&[u8]> = if outer.is_empty() {
                    vec![&[]]
                } else {
                    outer.chunks(NOISE_CHUNK_SIZE).collect()
                };
                let total = parts.len() as u32;
                let mut enc_buf = vec![0u8; 65535];
                let mut sink_guard = sink.lock().await;
                for (idx, part) in parts.into_iter().enumerate() {
                    let ntf = NoiseTransportFrame {
                        chunk_id: Some(sf.stream_id),
                        chunk_index: Some(idx as u32),
                        total_chunks: Some(total),
                        payload: Some(part.to_vec()),
                    }
                    .encode_to_vec();
                    let ct = {
                        let mut t = transport.lock().await;
                        let n = t.write_message(&ntf, &mut enc_buf).unwrap();
                        enc_buf[..n].to_vec()
                    };
                    let _ = sink_guard.send(WsMessage::Binary(ct.into())).await;
                }
            });
        }
    });
    format!("ws://127.0.0.1:{}", addr.port())
}

fn bench_env(tmp: &TempDir) -> EnvMap {
    let mut env = EnvMap::new();
    env.insert("HOME".into(), tmp.path().display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        tmp.path().join("cfg").display().to_string(),
    );
    env.insert(
        "MUSED_DATA_DIR".into(),
        tmp.path().join("data").display().to_string(),
    );
    env
}

fn history_scenario(
    events: usize,
    text_bytes: usize,
    snapshots: usize,
    final_bytes: usize,
) -> Outcome {
    let text = "word ".repeat(text_bytes / 5);
    let payload = json!({
        "chat_events": (0..events).map(|i| json!({
            "seq": i as i64 + 1,
            "event_name": "message.assistant",
            "payload": {"display_text": text}
        })).collect::<Vec<_>>()
    });
    let final_text = "final ".repeat(final_bytes / 6);
    let streamed_prefix = &final_text[..final_text.len() / 2];
    let start = Instant::now();
    let mut errors = 0usize;
    let mut acc = String::new();
    for _ in 0..snapshots {
        let baseline = (events / 2) as i64;
        let (extracted, max_seq) = extract_history_events(&payload, Some(baseline));
        match collect_turn_reply(&extracted, baseline) {
            Some(reply) => {
                acc.push_str(&format!(
                    "seq={} max={} text_len={} turn={} res={} choices={};",
                    reply["seq"],
                    max_seq,
                    reply["text"].as_str().map_or(0, str::len),
                    reply["turn_events"].as_array().map_or(0, Vec::len),
                    reply["resources"].as_array().map_or(0, Vec::len),
                    reply["choices"].as_array().map_or(0, Vec::len),
                ));
            }
            None => errors += 1,
        }
        let mut deduper = StreamTextDeduper::new();
        deduper.record_delta(streamed_prefix);
        let remainder = deduper.reconcile_final(&final_text);
        acc.push_str(&format!(
            "rem_len={} streamed_len={};",
            remainder.len(),
            deduper.streamed_text().len()
        ));
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    Outcome {
        ms,
        errors,
        checksum: fnv1a(acc.as_bytes()),
        counts: json!({
            "events": events,
            "text_bytes": text_bytes,
            "snapshots": snapshots,
            "final_bytes": final_bytes,
        }),
    }
}

async fn gateway_typical_scenario() -> Outcome {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let url = spawn_fake_gateway(Arc::clone(&state)).await;
    let gw = Gateway::connect_ws_url(&url, "vm-bench", None)
        .await
        .unwrap();
    let body = json!({"path": "workspace/bench.txt", "data": "x".repeat(256)});
    let start = Instant::now();
    let mut errors = 0usize;
    let mut acc = String::new();
    for _ in 0..3000 {
        match gw
            .request("fs.write", None, Some(&body), None, Duration::from_secs(30))
            .await
        {
            Ok(reply) => acc.push_str(&reply.to_string()),
            Err(_) => errors += 1,
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (rpc, ws_frames) = {
        let st = state.lock().unwrap();
        (st.rpc, st.ws_frames)
    };
    gw.close().await;
    Outcome {
        ms,
        errors,
        checksum: fnv1a(acc.as_bytes()),
        counts: json!({"rpc": rpc, "ws_frames": ws_frames, "requests": 3000}),
    }
}

async fn gateway_extreme_scenario() -> Outcome {
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let url = spawn_fake_gateway(Arc::clone(&state)).await;
    let gw = Arc::new(
        Gateway::connect_ws_url(&url, "vm-bench", None)
            .await
            .unwrap(),
    );
    let start = Instant::now();
    let mut handles = Vec::new();
    for i in 0..64usize {
        let gw = Arc::clone(&gw);
        handles.push(tokio::spawn(async move {
            let body = json!({
                "path": format!("workspace/bench-{i}.bin"),
                "data": format!("{i:02}").repeat(128 * 1024),
            });
            gw.request("fs.write", None, Some(&body), None, Duration::from_secs(60))
                .await
        }));
    }
    let mut errors = 0usize;
    let mut acc = String::new();
    for handle in handles {
        match handle.await {
            Ok(Ok(reply)) => acc.push_str(&reply.to_string()),
            _ => errors += 1,
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (rpc, ws_frames) = {
        let st = state.lock().unwrap();
        (st.rpc, st.ws_frames)
    };
    gw.close().await;
    Outcome {
        ms,
        errors,
        checksum: fnv1a(acc.as_bytes()),
        counts: json!({"rpc": rpc, "ws_frames": ws_frames, "requests": 64, "bulk_mib": 16}),
    }
}

async fn sessions_scenario(calls: usize, delay_ms: u64) -> Outcome {
    let tmp = TempDir::new().unwrap();
    let sessions: Vec<Value> = (0..50)
        .map(|i| {
            json!({
                "id": format!("session-{i}"),
                "title": format!("Bench session {i}"),
                "updated_at": 1_700_000_000 + i,
                "status": "idle"
            })
        })
        .collect();
    let state: Shared = Arc::new(Mutex::new(FakeState {
        delay_ms,
        sessions_payload: json!({"sessions": sessions}),
        ..FakeState::default()
    }));
    let url = spawn_fake_gateway(Arc::clone(&state)).await;
    let gw = Arc::new(
        Gateway::connect_ws_url(&url, "vm-bench", None)
            .await
            .unwrap(),
    );
    let client = MuseClient::with_gateway(Some(bench_env(&tmp)), gw);
    let start = Instant::now();
    let mut errors = 0usize;
    let mut acc = String::new();
    for _ in 0..calls {
        match client
            .raw(
                "sessions.list",
                None,
                None,
                None,
                Duration::from_secs(30),
                false,
            )
            .await
        {
            Ok(reply) => acc.push_str(&reply.to_string()),
            Err(_) => errors += 1,
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let rpc = state.lock().unwrap().rpc;
    client.close().await;
    Outcome {
        ms,
        errors,
        checksum: fnv1a(acc.as_bytes()),
        counts: json!({"rpc": rpc, "calls": calls, "delay_ms": delay_ms}),
    }
}

fn throttled_body(
    body: Vec<u8>,
    slice: usize,
    delay: Duration,
    written: Arc<AtomicUsize>,
) -> axum::body::Body {
    let state = (0usize, Arc::new(body), written);
    axum::body::Body::from_stream(futures_util::stream::unfold(
        state,
        move |(offset, body, written)| async move {
            if offset >= body.len() {
                return None;
            }
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let end = (offset + slice).min(body.len());
            written.fetch_add(end - offset, Ordering::SeqCst);
            Some((
                Ok::<Vec<u8>, std::io::Error>(body[offset..end].to_vec()),
                (end, body, written),
            ))
        },
    ))
}

async fn discovery_scenario() -> Outcome {
    let id = "bench_action_id_0123456789abcdef";
    let snippet = format!(
        "createServerReference(\"{id}\", callServer, void 0, \"fetchSubscriptionAction\");"
    );
    let mut main = snippet.into_bytes();
    main.resize(2 * 1024 * 1024, b'x');
    let main_written = Arc::new(AtomicUsize::new(0));
    let sibling_written = Arc::new(AtomicUsize::new(0));
    let sibling_names: Vec<String> = (1..=7).map(|i| format!("chunk-{i}.js")).collect();
    let mut names = vec!["subscription-main.js".to_string()];
    names.extend(sibling_names.iter().cloned());
    let html: String = names
        .iter()
        .map(|n| format!("<script src=\"/_next/static/chunks/{n}\"></script>"))
        .collect();
    let mw = Arc::clone(&main_written);
    let mut app = Router::new()
        .route(
            "/",
            get(move || {
                let html = html.clone();
                async move { (StatusCode::OK, html) }
            }),
        )
        .route(
            "/_next/static/chunks/subscription-main.js",
            get(move || {
                let body = main.clone();
                let written = Arc::clone(&mw);
                async move { throttled_body(body, 16 * 1024, Duration::from_millis(2), written) }
            }),
        );
    for name in &sibling_names {
        let sw = Arc::clone(&sibling_written);
        app = app.route(
            &format!("/_next/static/chunks/{name}"),
            get(move || {
                let written = Arc::clone(&sw);
                async move {
                    throttled_body(
                        vec![b'y'; 2 * 1024 * 1024],
                        16 * 1024,
                        Duration::from_millis(2),
                        written,
                    )
                }
            }),
        );
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let http = build_no_redirect_http_client().unwrap();
    let start = Instant::now();
    let found = discover_subscription_action_id(&http, &base, "session=bench").await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    // Let aborted sibling streams settle before reading wire counters.
    tokio::time::sleep(Duration::from_millis(60)).await;
    let (errors, checksum) = match &found {
        Ok(found_id) if found_id == id => (0, fnv1a(found_id.as_bytes())),
        _ => (1, fnv1a(format!("{found:?}").as_bytes())),
    };
    Outcome {
        ms,
        errors,
        checksum,
        counts: json!({
            "main_written": main_written.load(Ordering::SeqCst),
            "sibling_written": sibling_written.load(Ordering::SeqCst),
            "wire_bytes": main_written.load(Ordering::SeqCst)
                + sibling_written.load(Ordering::SeqCst),
        }),
    }
}

fn redact_fixture(keys: usize) -> Value {
    let sensitive = [
        "access_token",
        "apiKey",
        "password",
        "authorization",
        "client_secret",
        "refreshToken",
        "cookie",
        "session_id",
    ];
    let ordinary = [
        "display_name",
        "token_count",
        "author",
        "created_at",
        "status",
        "message_count",
        "workspace_id",
        "title",
    ];
    let mut map = serde_json::Map::new();
    for i in 0..keys {
        if i % 8 == 0 {
            map.insert(
                format!("{}_{i}", sensitive[(i / 8) % sensitive.len()]),
                json!(format!("secret-value-{i}")),
            );
        } else {
            map.insert(
                format!("{}_{i}", ordinary[i % ordinary.len()]),
                json!({"nested": [i, format!("value-{i}"), {"deep_key": i}]}),
            );
        }
    }
    json!({"payload": Value::Object(map), "ok": true})
}

fn redact_scenario(keys: usize, passes: usize) -> Outcome {
    let fixture = redact_fixture(keys);
    let start = Instant::now();
    let mut redacted = Value::Null;
    let mut redacted_values = 0usize;
    for _ in 0..passes {
        redacted = redact_sensitive(&fixture);
        redacted_values += redacted["payload"]
            .as_object()
            .map(|map| {
                map.values()
                    .filter(|v| v.as_str() == Some("[REDACTED]"))
                    .count()
            })
            .unwrap_or(0);
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    Outcome {
        ms,
        errors: 0,
        checksum: fnv1a(format!("{redacted_values}:{redacted}").as_bytes()),
        counts: json!({"keys": keys, "passes": passes}),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "bench harness driven by scripts/10wh/r3.py"]
async fn r3_bench() {
    let scenario =
        std::env::var("MUSED_R3_BENCH_SCENARIO").unwrap_or_else(|_| "history-typical".to_string());
    let out = match scenario.as_str() {
        "history-typical" => history_scenario(50, 2 * 1024, 20, 2 * 1024),
        "history-extreme" => history_scenario(25, 128 * 1024, 200, 256 * 1024),
        "gateway-typical" => gateway_typical_scenario().await,
        "gateway-extreme" => gateway_extreme_scenario().await,
        "sessions-typical" => sessions_scenario(5, 50).await,
        "sessions-extreme" => sessions_scenario(50, 20).await,
        "discovery-extreme" => discovery_scenario().await,
        "redact-typical" => redact_scenario(500, 200),
        "redact-extreme" => redact_scenario(10_000, 20),
        other => panic!("unknown scenario {other}"),
    };
    println!(
        "R3_BENCH_JSON {}",
        json!({"scenario": scenario, "ms": out.ms, "errors": out.errors,
               "checksum": out.checksum, "counts": out.counts})
    );
}
