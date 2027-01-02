//! Ignored bench harness for gateway encrypt/reassembly + SSE parsing,
//! driven by `scripts/10wh/gateway-sse.py`.
//!
//! Uses only public API present at base 0d933c1 (`Gateway::connect_ws_url`,
//! `Gateway::request_raw`, `HttpMcpClient`, `SseMcpClient`) so the same
//! file builds the "before" binary (base + this harness) and the "after"
//! binary. Fakes only, loopback only: a Noise-XX WebSocket gateway echo
//! server and local HTTP/SSE MCP servers. No live account or network.
//!
//! Scenarios (env `MUSED_GATEWAY_SSE_SCENARIO`):
//! - `rpc_typical`: 20 rounds x 16 concurrent small (~256B) gateway RPCs.
//! - `rpc_extreme_10mib_interleaved`: 4 concurrent RPCs, 2.5MiB up +
//!   2.5MiB down each (10MiB each way total); the fake gateway sends the
//!   four replies' Noise chunks round-robin interleaved.
//! - `sse_typical`: 20 rounds x 16 concurrent small HTTP MCP calls whose
//!   replies arrive as `text/event-stream` bodies.
//! - `sse_extreme_1mib`: 8 sequential legacy-SSE MCP calls, each reply a
//!   1MiB JSON event preceded by 512 heartbeat comment lines, streamed
//!   in 8KiB writes.
//!
//! Setup (connect/initialize/list) is outside the measured phase. Each
//! run prints one `GATEWAY_SSE_BENCH_JSON {...}` line with elapsed ms,
//! a checksum of every reply byte/text, byte count, and error count.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use mused_acp::mcp_bridge::{HttpMcpClient, McpClient, SseMcpClient};
use mused_core::gateway::{Gateway, NOISE_CHUNK_SIZE};
use mused_core::proto::{
    service_frame, ApplicationResponse, NoiseTransportFrame, ServiceFrame, ServiceRequest,
    ServiceResponse,
};
use prost::Message as ProstMessage;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";

fn fnv(mut hash: u64, data: &[u8]) -> u64 {
    for &b in data {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i as u32).wrapping_mul(31).wrapping_add(u32::from(seed))) as u8)
        .collect()
}

struct Outcome {
    ms: f64,
    checksum: u64,
    bytes: u64,
    errors: u64,
}

fn report(scenario: &str, out: Outcome) {
    println!(
        "GATEWAY_SSE_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": out.ms,
            "checksum": format!("{:016x}", out.checksum),
            "bytes": out.bytes,
            "errors": out.errors,
        })
    );
}

type WsSink =
    futures_util::stream::SplitSink<tokio_tungstenite::WebSocketStream<TcpStream>, WsMessage>;

async fn send_outer_chunks(
    transport: &mut snow::TransportState,
    sink: &mut WsSink,
    chunk_id: i64,
    outer: &[u8],
    only_index: Option<usize>,
) {
    let parts: Vec<&[u8]> = if outer.is_empty() {
        vec![&[]]
    } else {
        outer.chunks(NOISE_CHUNK_SIZE).collect()
    };
    let total = parts.len() as u32;
    let mut enc_buf = vec![0u8; 65535];
    for (idx, part) in parts.into_iter().enumerate() {
        if only_index.is_some_and(|want| want != idx) {
            continue;
        }
        let ntf = NoiseTransportFrame {
            chunk_id: Some(chunk_id),
            chunk_index: Some(idx as u32),
            total_chunks: Some(total),
            payload: Some(part.to_vec()),
        }
        .encode_to_vec();
        let n = transport.write_message(&ntf, &mut enc_buf).unwrap();
        sink.send(WsMessage::Binary(enc_buf[..n].to_vec().into()))
            .await
            .unwrap();
    }
}

fn reply_outer(stream_id: i64, body: Vec<u8>) -> Vec<u8> {
    let sf = ServiceFrame {
        stream_id,
        kind: Some(service_frame::Kind::Response(ApplicationResponse {
            status: 200,
            headers: vec![],
            body,
            end_body: true,
        })),
    };
    ServiceResponse {
        payload: sf.encode_to_vec(),
    }
    .encode_to_vec()
}

/// Fake Noise gateway. `interleave` = collect 4 requests, then send the
/// four replies' chunks round-robin; otherwise echo each request at once.
/// Reply body length = request body length, pattern seeded by the first
/// data byte of the JSON request body, so replies are deterministic
/// regardless of arrival order.
async fn spawn_fake_gateway(interleave: bool) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let _ = stream.set_nodelay(true);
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
        let mut transport = noise.into_transport_mode().unwrap();
        let (mut sink, mut rx) = ws.split();
        // chunk_id -> (total, next_index, assembled outer bytes)
        let mut assemblies: HashMap<i64, (u32, u32, Vec<u8>)> = HashMap::new();
        let mut pending_replies: Vec<(i64, Vec<u8>)> = Vec::new();
        while let Some(Ok(msg)) = rx.next().await {
            let WsMessage::Binary(ct) = msg else { continue };
            let pt = {
                let n = transport.read_message(&ct, &mut buf).unwrap();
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
                let entry = assemblies.entry(chunk_id).or_insert_with(|| {
                    (
                        total,
                        0,
                        Vec::with_capacity(total as usize * NOISE_CHUNK_SIZE),
                    )
                });
                assert_eq!(entry.1, chunk_index, "fake expects in-order chunks");
                entry.1 += 1;
                entry.2.extend_from_slice(&part);
                if entry.1 < entry.0 {
                    continue;
                }
                assemblies.remove(&chunk_id).unwrap().2
            };
            let sreq = ServiceRequest::decode(outer.as_slice()).unwrap();
            let sf = ServiceFrame::decode(sreq.payload.as_slice()).unwrap();
            let Some(service_frame::Kind::Request(req)) = sf.kind else {
                continue;
            };
            // JSON body is {"data":"<seed char>..."}; seed at offset 9.
            let seed = req.body.get(9).copied().unwrap_or(b'x');
            let outer_reply = reply_outer(sf.stream_id, pattern(req.body.len(), seed));
            if !interleave {
                send_outer_chunks(&mut transport, &mut sink, 42, &outer_reply, None).await;
                continue;
            }
            pending_replies.push((sf.stream_id, outer_reply));
            if pending_replies.len() < 4 {
                continue;
            }
            let replies = std::mem::take(&mut pending_replies);
            let max_parts = replies
                .iter()
                .map(|(_, outer)| outer.len().div_ceil(NOISE_CHUNK_SIZE))
                .max()
                .unwrap_or(0);
            for idx in 0..max_parts {
                for (slot, (_, outer)) in replies.iter().enumerate() {
                    send_outer_chunks(
                        &mut transport,
                        &mut sink,
                        1000 + slot as i64,
                        outer,
                        Some(idx),
                    )
                    .await;
                }
            }
        }
    });
    format!("ws://127.0.0.1:{}", addr.port())
}

async fn rpc_typical() -> Outcome {
    let ws_url = spawn_fake_gateway(false).await;
    let gw = Gateway::connect_ws_url(&ws_url, "vm-bench", None)
        .await
        .unwrap();
    let bodies: Vec<Value> = (0..16u8)
        .map(|i| json!({ "data": String::from_utf8(vec![b'a' + i; 256]).unwrap() }))
        .collect();
    let mut checksum = 0xcbf29ce484222325u64;
    let mut bytes = 0u64;
    let mut errors = 0u64;
    let start = Instant::now();
    for _ in 0..20 {
        let futs = bodies.iter().map(|body| {
            gw.request_raw("fs.write", None, Some(body), None, Duration::from_secs(30))
        });
        for res in futures_util::future::join_all(futs).await {
            match res {
                Ok(reply) => {
                    bytes += reply.len() as u64;
                    checksum = fnv(checksum, &reply);
                }
                Err(_) => errors += 1,
            }
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    gw.close().await;
    Outcome {
        ms,
        checksum,
        bytes,
        errors,
    }
}

async fn rpc_extreme_10mib_interleaved() -> Outcome {
    let ws_url = spawn_fake_gateway(true).await;
    let gw = Gateway::connect_ws_url(&ws_url, "vm-bench", None)
        .await
        .unwrap();
    // 4 x 2.5MiB = 10MiB up, 10MiB down.
    let bodies: Vec<Value> = (0..4u8)
        .map(|i| json!({ "data": String::from_utf8(vec![b'a' + i; 2_621_440]).unwrap() }))
        .collect();
    let start = Instant::now();
    let futs = bodies
        .iter()
        .map(|body| gw.request_raw("fs.write", None, Some(body), None, Duration::from_secs(60)));
    let results = futures_util::future::join_all(futs).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let mut checksum = 0xcbf29ce484222325u64;
    let mut bytes = 0u64;
    let mut errors = 0u64;
    for res in results {
        match res {
            Ok(reply) => {
                bytes += reply.len() as u64;
                checksum = fnv(checksum, &reply);
            }
            Err(_) => errors += 1,
        }
    }
    gw.close().await;
    Outcome {
        ms,
        checksum,
        bytes,
        errors,
    }
}

fn mcp_reply(method: &str, id: Value, text: &str) -> Value {
    match method {
        "initialize" => json!({
            "jsonrpc": "2.0", "id": id,
            "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
        }),
        "tools/list" => json!({
            "jsonrpc": "2.0", "id": id,
            "result": { "tools": [{ "name": "ping", "description": "Ping" }] }
        }),
        _ => json!({
            "jsonrpc": "2.0", "id": id,
            "result": {
                "content": [{ "type": "text", "text": text }],
                "isError": false
            }
        }),
    }
}

async fn sse_typical() -> Outcome {
    #[derive(Clone)]
    struct SseHttpState {
        text: Arc<String>,
    }
    async fn handler(State(st): State<SseHttpState>, Json(body): Json<Value>) -> impl IntoResponse {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let reply = mcp_reply(method, id, &st.text);
        (
            [(CONTENT_TYPE, "text/event-stream")],
            format!("event: message\ndata: {reply}\n\n"),
        )
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = SseHttpState {
        text: Arc::new("p".repeat(256)),
    };
    let app = Router::new().route("/mcp", post(handler)).with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = HttpMcpClient::new(
        "bench-sse-http",
        format!("http://{addr}/mcp"),
        BTreeMap::new(),
    );
    client.list_tools(Duration::from_secs(10)).await.unwrap();
    let args = json!({});
    let mut checksum = 0xcbf29ce484222325u64;
    let mut bytes = 0u64;
    let mut errors = 0u64;
    let start = Instant::now();
    for _ in 0..20 {
        let futs = (0..16).map(|_| client.call_tool("ping", &args, Duration::from_secs(30)));
        for res in futures_util::future::join_all(futs).await {
            match res {
                Ok((text, is_err)) => {
                    if is_err {
                        errors += 1;
                    }
                    bytes += text.len() as u64;
                    checksum = fnv(checksum, text.as_bytes());
                }
                Err(_) => errors += 1,
            }
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    client.close().await;
    server.abort();
    Outcome {
        ms,
        checksum,
        bytes,
        errors,
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    };
    let headers = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_len = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.trim().eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let mut body = buf.split_off(header_end);
    while body.len() < content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_len);
    let first_line = headers.lines().next().unwrap_or("").to_string();
    Some((first_line, body))
}

async fn sse_extreme_1mib() -> Outcome {
    // Prebuilt extreme event split around the id: 512 heartbeat comment
    // lines, then one data line carrying a 1MiB JSON text payload.
    let mut head = String::from("event: message\n");
    for _ in 0..512 {
        head.push_str(": heartbeat\n");
    }
    head.push_str("data: {\"jsonrpc\":\"2.0\",\"id\":");
    let head = Arc::new(head.into_bytes());
    let tail = Arc::new(
        format!(
            ",\"result\":{{\"content\":[{{\"type\":\"text\",\"text\":\"{}\"}}],\"isError\":false}}}}\n\n",
            "x".repeat(1024 * 1024)
        )
        .into_bytes(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let sse_writer: Arc<tokio::sync::Mutex<Option<tokio::net::tcp::OwnedWriteHalf>>> =
        Arc::new(tokio::sync::Mutex::new(None));
    let server_writer = Arc::clone(&sse_writer);
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let writer_slot = Arc::clone(&server_writer);
            let head = Arc::clone(&head);
            let tail = Arc::clone(&tail);
            tokio::spawn(async move {
                let _ = stream.set_nodelay(true);
                let Some((first_line, body)) = read_http_request(&mut stream).await else {
                    return;
                };
                if first_line.starts_with("GET /sse") {
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    let (read_half, mut write_half) = stream.into_split();
                    drop(read_half);
                    let _ = write_half
                        .write_all(b"event: endpoint\ndata: /messages\n\n")
                        .await;
                    let _ = write_half.flush().await;
                    *writer_slot.lock().await = Some(write_half);
                    return;
                }
                // POST /messages
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
                if let Some(id) = parsed.get("id").cloned() {
                    let method = parsed
                        .get("method")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let mut guard = writer_slot.lock().await;
                    if let Some(writer) = guard.as_mut() {
                        if method == "tools/call" {
                            for chunk in head.chunks(8192) {
                                let _ = writer.write_all(chunk).await;
                            }
                            let _ = writer.write_all(id.to_string().as_bytes()).await;
                            for chunk in tail.chunks(8192) {
                                let _ = writer.write_all(chunk).await;
                            }
                        } else {
                            let reply = mcp_reply(&method, id, "sse-ok");
                            let _ = writer
                                .write_all(format!("event: message\ndata: {reply}\n\n").as_bytes())
                                .await;
                        }
                        let _ = writer.flush().await;
                    }
                }
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
            });
        }
    });
    let client = SseMcpClient::new(
        "bench-sse-legacy",
        format!("http://{addr}/sse"),
        BTreeMap::new(),
    );
    client.list_tools(Duration::from_secs(10)).await.unwrap();
    let args = json!({});
    let mut checksum = 0xcbf29ce484222325u64;
    let mut bytes = 0u64;
    let mut errors = 0u64;
    let start = Instant::now();
    for _ in 0..8 {
        match client
            .call_tool("ping", &args, Duration::from_secs(30))
            .await
        {
            Ok((text, is_err)) => {
                if is_err {
                    errors += 1;
                }
                bytes += text.len() as u64;
                checksum = fnv(checksum, text.as_bytes());
            }
            Err(_) => errors += 1,
        }
    }
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    client.close().await;
    server.abort();
    Outcome {
        ms,
        checksum,
        bytes,
        errors,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "bench harness driven by scripts/10wh/gateway-sse.py"]
async fn gateway_sse_bench() {
    let scenario =
        std::env::var("MUSED_GATEWAY_SSE_SCENARIO").unwrap_or_else(|_| "rpc_typical".into());
    let out = match scenario.as_str() {
        "rpc_typical" => rpc_typical().await,
        "rpc_extreme_10mib_interleaved" => rpc_extreme_10mib_interleaved().await,
        "sse_typical" => sse_typical().await,
        "sse_extreme_1mib" => sse_extreme_1mib().await,
        other => panic!("unknown scenario {other}"),
    };
    assert_eq!(out.errors, 0, "{scenario} errors");
    report(&scenario, out);
}
