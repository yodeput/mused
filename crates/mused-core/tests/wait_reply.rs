//! Fake-gateway tests + ignored bench harness for `MuseClient::wait_reply`.
//!
//! The fake is a local Noise-XX WebSocket server (same shape as
//! `tests/gateway.rs`): it counts `chat.history` / `chat.subscribe`
//! requests, makes a scripted reply available after a delay, and either
//! wakes the subscription, fails it, EOFs it, or stays silent. No live
//! backend, account, or network beyond loopback is touched.
//!
//! The ignored `wait_reply_bench` test is driven by
//! `scripts/10wh/wait-reply.py` (`MUSED_WAIT_REPLY_BENCH_SCENARIO` =
//! `typical` | `large_history`, reply completes at t=3s, poll 1.5s).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use mused_core::gateway::{Gateway, NOISE_CHUNK_SIZE};
use mused_core::proto::{
    service_frame, ApplicationResponse, BodyChunk, NoiseTransportFrame, ServiceFrame,
    ServiceRequest, ServiceResponse,
};
use mused_core::{EnvMap, MuseClient};
use prost::Message as ProstMessage;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";
const BASELINE: i64 = 10;
const WIDGET_ID: &str = "widget-123e4567-e89b-12d3-a456-426614174000";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Subscribe succeeds; spurious events first, then a done wake.
    Wake,
    /// Subscribe is rejected; caller must fall back to polling.
    SubscribeFail,
    /// Subscribe succeeds then EOFs immediately; caller must poll.
    SubscribeEof,
    /// Subscribe succeeds but never sends; safety poll must catch up.
    NoWake,
    /// Reply never completes; commentary + streaming partial only.
    Timeout,
}

struct FakeInner {
    mode: Mode,
    delay: Duration,
    large_history: bool,
    history_count: AtomicUsize,
    subscribe_count: AtomicUsize,
    started: tokio::sync::Mutex<Option<Instant>>,
}

#[derive(Clone)]
struct Fake(Arc<FakeInner>);

impl Fake {
    fn new(mode: Mode, delay_ms: u64, large_history: bool) -> Self {
        Self(Arc::new(FakeInner {
            mode,
            delay: Duration::from_millis(delay_ms),
            large_history,
            history_count: AtomicUsize::new(0),
            subscribe_count: AtomicUsize::new(0),
            started: tokio::sync::Mutex::new(None),
        }))
    }

    async fn mark_started(&self) -> Instant {
        let mut guard = self.0.started.lock().await;
        *guard.get_or_insert_with(Instant::now)
    }

    async fn reply_available(&self) -> bool {
        if self.0.mode == Mode::Timeout {
            return false;
        }
        let started = self.mark_started().await;
        started.elapsed() >= self.0.delay
    }

    fn history_events(&self, available: bool) -> Vec<Value> {
        let filler_len = if self.0.large_history { 200_000 } else { 200 };
        let filler = "x".repeat(filler_len);
        let mut events: Vec<Value> = (-40..=5)
            .map(|seq| {
                json!({
                    "seq": seq,
                    "event_name": "message.assistant",
                    "payload": { "session_id": "sess-1", "display_text": filler },
                })
            })
            .collect();
        events.push(json!({
            "seq": BASELINE + 1,
            "event_name": "message.user",
            "payload": { "session_id": "sess-1", "display_text": "question" },
        }));
        events.push(json!({
            "seq": BASELINE + 2,
            "event_name": "message.assistant",
            "payload": {
                "session_id": "sess-1",
                "display_text": "Working on it",
                "metadata": { "message_kind": "commentary" },
            },
        }));
        if available {
            events.push(json!({
                "seq": BASELINE + 3,
                "event_name": "delta.presentation",
                "payload": {
                    "session_id": "sess-1",
                    "data": { "files": [{
                        "path": "sandbox://workspace/your_files/report.txt",
                        "label": "Report",
                        "mime": "text/plain",
                        "byte_len": 123,
                    }] },
                },
            }));
            events.push(json!({
                "seq": BASELINE + 4,
                "event_name": "message.assistant",
                "payload": {
                    "session_id": "sess-1",
                    "display_text": format!("Final answer\n[[hatch_widget:{WIDGET_ID}]]"),
                    "widget_id": WIDGET_ID,
                    "options": ["Alpha", "Beta"],
                },
            }));
        } else {
            events.push(json!({
                "seq": BASELINE + 3,
                "event_name": "message.assistant",
                "payload": {
                    "session_id": "sess-1",
                    "display_text": "Partial ans",
                    "status": "streaming",
                    "metadata": { "streaming": true },
                },
            }));
        }
        events
    }
}

type NoiseTransport = Arc<tokio::sync::Mutex<snow::TransportState>>;
type WsSink = Arc<
    tokio::sync::Mutex<
        futures_util::stream::SplitSink<
            tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
            WsMessage,
        >,
    >,
>;

async fn send_noise_frame(transport: &NoiseTransport, sink: &WsSink, sf: ServiceFrame) {
    let outer = ServiceResponse {
        payload: sf.encode_to_vec(),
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
            chunk_id: Some(42),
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
}

fn response(stream_id: i64, status: i32, body: Vec<u8>, end_body: bool) -> ServiceFrame {
    ServiceFrame {
        stream_id,
        kind: Some(service_frame::Kind::Response(ApplicationResponse {
            status,
            headers: vec![],
            body,
            end_body,
        })),
    }
}

async fn spawn_fake_gateway(fake: Fake) -> String {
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
        let transport: NoiseTransport = Arc::new(tokio::sync::Mutex::new(
            noise.into_transport_mode().unwrap(),
        ));
        let (sink, mut rx) = ws.split();
        let sink: WsSink = Arc::new(tokio::sync::Mutex::new(sink));
        let mut chunks_map: HashMap<i64, HashMap<u32, Vec<u8>>> = HashMap::new();
        while let Some(Ok(msg)) = rx.next().await {
            let WsMessage::Binary(ct) = msg else {
                continue;
            };
            let pt = {
                let mut t = transport.lock().await;
                let n = t.read_message(&ct, &mut buf).unwrap();
                buf[..n].to_vec()
            };
            let ntf = NoiseTransportFrame::decode(pt.as_slice()).unwrap();
            let total = ntf.total_chunks.unwrap_or(1).max(1);
            let chunk_id = ntf.chunk_id.unwrap_or(0);
            let chunk_index = ntf.chunk_index.unwrap_or(0);
            let part_payload = ntf.payload.unwrap_or_default();
            let outer = if total <= 1 {
                part_payload
            } else {
                let bucket = chunks_map.entry(chunk_id).or_default();
                bucket.insert(chunk_index, part_payload);
                if (bucket.len() as u32) < total {
                    continue;
                }
                let done = chunks_map.remove(&chunk_id).unwrap();
                let mut combined = Vec::new();
                for i in 0..total {
                    combined.extend_from_slice(&done[&i]);
                }
                combined
            };
            let sreq = ServiceRequest::decode(outer.as_slice()).unwrap();
            let sf = ServiceFrame::decode(sreq.payload.as_slice()).unwrap();
            let fake = fake.clone();
            let transport = Arc::clone(&transport);
            let sink = Arc::clone(&sink);
            tokio::spawn(async move {
                handle_frame(fake, transport, sink, sf).await;
            });
        }
    });
    format!("ws://127.0.0.1:{}", addr.port())
}

async fn handle_frame(fake: Fake, transport: NoiseTransport, sink: WsSink, sf: ServiceFrame) {
    let Some(service_frame::Kind::Request(req)) = sf.kind else {
        return;
    };
    let path = req.path.split('?').next().unwrap_or("").to_string();
    match path.as_str() {
        "/chat/history" => {
            fake.0.history_count.fetch_add(1, Ordering::SeqCst);
            let available = fake.reply_available().await;
            let body = serde_json::to_vec(&json!({
                "ok": true,
                "result": { "chat_events": fake.history_events(available) },
            }))
            .unwrap();
            send_noise_frame(&transport, &sink, response(sf.stream_id, 200, body, true)).await;
        }
        "/chat/subscribe" => {
            fake.0.subscribe_count.fetch_add(1, Ordering::SeqCst);
            let started = fake.mark_started().await;
            match fake.0.mode {
                Mode::SubscribeFail => {
                    send_noise_frame(
                        &transport,
                        &sink,
                        response(sf.stream_id, 500, b"subscribe unavailable".to_vec(), true),
                    )
                    .await;
                }
                Mode::SubscribeEof => {
                    send_noise_frame(
                        &transport,
                        &sink,
                        response(sf.stream_id, 200, Vec::new(), true),
                    )
                    .await;
                }
                Mode::Wake | Mode::NoWake | Mode::Timeout => {
                    // Spurious wakes that must be filtered: another session
                    // and a pre-baseline done for this session.
                    let spurious = concat!(
                        "{\"event_name\":\"message.assistant\",\"seq\":900,\"payload\":{\"session_id\":\"other\",\"chat_event_seq\":99}}",
                        "\n",
                        "{\"event_name\":\"delta.turn_done\",\"seq\":901,\"payload\":{\"session_id\":\"sess-1\",\"chat_event_seq\":5}}",
                        "\n"
                    );
                    send_noise_frame(
                        &transport,
                        &sink,
                        response(sf.stream_id, 200, spurious.as_bytes().to_vec(), false),
                    )
                    .await;
                    if fake.0.mode == Mode::NoWake {
                        return;
                    }
                    let wait = if fake.0.mode == Mode::Timeout {
                        Duration::from_millis(50)
                    } else {
                        fake.0.delay.saturating_sub(started.elapsed())
                    };
                    tokio::time::sleep(wait).await;
                    let event = if fake.0.mode == Mode::Timeout {
                        json!({
                            "event_name": "message.assistant",
                            "seq": 902,
                            "payload": {
                                "session_id": "sess-1",
                                "chat_event_seq": BASELINE + 2,
                                "display_text": "Working on it",
                                "metadata": { "message_kind": "commentary" },
                            },
                        })
                    } else {
                        json!({
                            "event_name": "delta.turn_done",
                            "seq": 902,
                            "payload": {
                                "session_id": "sess-1",
                                "chat_event_seq": BASELINE + 4,
                            },
                        })
                    };
                    let chunk = ServiceFrame {
                        stream_id: sf.stream_id,
                        kind: Some(service_frame::Kind::BodyChunk(BodyChunk {
                            data: format!("{event}\n").into_bytes(),
                            end_body: false,
                        })),
                    };
                    send_noise_frame(&transport, &sink, chunk).await;
                }
            }
        }
        _ => {
            send_noise_frame(
                &transport,
                &sink,
                response(sf.stream_id, 404, b"not found".to_vec(), true),
            )
            .await;
        }
    }
}

async fn client_for(fake: &Fake, tmp: &TempDir) -> MuseClient {
    let url = spawn_fake_gateway(fake.clone()).await;
    let gw = Gateway::connect_ws_url(&url, "vm-test", None)
        .await
        .unwrap();
    let mut env: EnvMap = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        tmp.path().join("cfg").display().to_string(),
    );
    env.insert(
        "MUSED_DATA_DIR".into(),
        tmp.path().join("data").display().to_string(),
    );
    // with_gateway uses blocking_lock; construct it off the async worker.
    tokio::task::block_in_place(|| MuseClient::with_gateway(Some(env), Arc::new(gw)))
}

async fn run_wait(
    mode: Mode,
    delay_ms: u64,
    timeout: Duration,
    poll: Duration,
) -> (Value, usize, usize, Duration) {
    let tmp = TempDir::new().unwrap();
    let fake = Fake::new(mode, delay_ms, false);
    let client = client_for(&fake, &tmp).await;
    let start = Instant::now();
    let result = client
        .wait_reply(Some("sess-1"), BASELINE, timeout, poll, false, None)
        .await
        .unwrap();
    let elapsed = start.elapsed();
    client.close().await;
    (
        result,
        fake.0.history_count.load(Ordering::SeqCst),
        fake.0.subscribe_count.load(Ordering::SeqCst),
        elapsed,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_reply_wakes_on_done_and_collects_history_once() {
    let (result, history, subscribe, elapsed) = run_wait(
        Mode::Wake,
        250,
        Duration::from_secs(5),
        Duration::from_millis(50),
    )
    .await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(subscribe, 1, "exactly one subscription");
    assert_eq!(history, 1, "one final authoritative history collect");
    assert!(elapsed < Duration::from_secs(2), "elapsed {elapsed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_reply_subscribe_failure_and_eof_fall_back_to_polling_identically() {
    let (wake, wake_history, _, _) = run_wait(
        Mode::Wake,
        250,
        Duration::from_secs(5),
        Duration::from_millis(50),
    )
    .await;
    assert_eq!(wake_history, 1);
    for mode in [Mode::SubscribeFail, Mode::SubscribeEof] {
        let (result, history, subscribe, _) =
            run_wait(mode, 250, Duration::from_secs(5), Duration::from_millis(50)).await;
        assert_eq!(subscribe, 1);
        assert!(history >= 3, "poll fallback history count {history}");
        assert_eq!(result, wake, "reply/resources/choices must be identical");
    }
    // Identical means the full rendered contract, not just status.
    assert!(wake["text"].as_str().unwrap().contains("Final answer"));
    assert!(wake["text"].as_str().unwrap().contains("Alpha"));
    assert_eq!(wake["choices"][WIDGET_ID], json!(["Alpha", "Beta"]));
    assert_eq!(wake["resources"][0]["name"], "report.txt");
    assert_eq!(wake["resources"][0]["label"], "Report");
    assert_eq!(wake["seq"], BASELINE + 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_reply_safety_poll_catches_reply_when_subscription_is_silent() {
    let (result, history, subscribe, elapsed) = run_wait(
        Mode::NoWake,
        300,
        Duration::from_secs(5),
        Duration::from_millis(50),
    )
    .await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(subscribe, 1);
    assert!((1..=4).contains(&history), "safety history count {history}");
    assert!(elapsed < Duration::from_secs(3), "elapsed {elapsed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wait_reply_timeout_preserves_still_running_partial_and_commentary() {
    let (result, history, subscribe, elapsed) = run_wait(
        Mode::Timeout,
        60_000,
        Duration::from_millis(400),
        Duration::from_millis(50),
    )
    .await;
    assert_eq!(result["status"], "still_running", "{result}");
    assert_eq!(result["session_id"], "sess-1");
    assert_eq!(result["baseline"], BASELINE);
    assert_eq!(result["partial_text"], "Partial ans");
    assert_eq!(result["last_commentary"], "Working on it");
    assert!(result["elapsed_seconds"].as_f64().unwrap() >= 0.4);
    assert_eq!(subscribe, 1);
    assert!(history >= 1, "final history collect on timeout");
    assert!(elapsed < Duration::from_secs(2), "elapsed {elapsed:?}");
}

fn fnv1a_hex(data: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in data {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release benchmark; run scripts/10wh/wait-reply.py"]
async fn wait_reply_bench() {
    let Ok(scenario) = std::env::var("MUSED_WAIT_REPLY_BENCH_SCENARIO") else {
        return;
    };
    let large = match scenario.as_str() {
        "typical" => false,
        "large_history" => true,
        other => panic!("unknown bench scenario {other}"),
    };
    let tmp = TempDir::new().unwrap();
    let fake = Fake::new(Mode::Wake, 3_000, large);
    let client = client_for(&fake, &tmp).await;
    let start = Instant::now();
    let outcome = client
        .wait_reply(
            Some("sess-1"),
            BASELINE,
            Duration::from_secs(30),
            Duration::from_millis(1500),
            false,
            None,
        )
        .await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let (result, errors) = match outcome {
        Ok(v) if v["status"] == "completed" => (v, 0),
        Ok(v) => (v, 1),
        Err(e) => (json!({ "status": "error", "error": e.to_string() }), 1),
    };
    client.close().await;
    let hash = fnv1a_hex(
        format!(
            "{}|{}|{}|{}",
            result["seq"], result["text"], result["choices"], result["resources"]
        )
        .as_bytes(),
    );
    println!(
        "WAIT_REPLY_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": ms,
            "history": fake.0.history_count.load(Ordering::SeqCst),
            "subscribe": fake.0.subscribe_count.load(Ordering::SeqCst),
            "errors": errors,
            "hash": hash,
        })
    );
}
