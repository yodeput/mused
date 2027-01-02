//! Ignored release bench harness for the R6 ACP writer / preamble
//! catalog / sessions.list wins, driven by
//! `scripts/10wh/writer-catalog-sessions.py`.
//!
//! Uses only public API present at base 8a51418 so the same file
//! builds the "before" binary in a base checkout and the "after"
//! binary here:
//! - writer: the real ACP stdio server (`run_acp_stdio`) re-invoked
//!   as a child process; invalid-request frames produce exactly
//!   200-byte error responses through the production stdout writer.
//! - catalog: a fake stdio MCP server (this binary re-invoked)
//!   discovered once, then `build_tools_catalog_only` repeated on the
//!   same bridge (the preamble repeat-assemble shape).
//! - sessions: production `MuseClientBackend` + `MuseACPAgent`
//!   against a fake Noise gateway on 127.0.0.1; first list warms the
//!   core TTL cache, timed repeats are cache hits merged with a
//!   seeded temp local session store.
//!
//! Fake/temp only: temp HOME/config/data, loopback fake gateway,
//! fake MCP server. No live account, network, or real config.
//! Prints one `R6_WRITER_JSON {...}` line; checksum covers the exact
//! observable output, timings excluded.
//!
//! Scenarios (`MUSED_R6_WRITER_SCENARIO`):
//!   writer-typical-200b   2000 x 200-byte frames, pipelined
//!   writer-extreme-10k    10000 x 200-byte frames, pipelined
//!   writer-idle-flush     200 sequential single frames (latency)
//!   catalog-typical-150   150 tools, 200 repeat renders
//!   catalog-extreme-600   600 tools, 50 repeat renders
//!   sessions-100          100 sessions, 200 cache-hit lists
//!   sessions-1000         1000 sessions, 50 cache-hit lists
//!   sessions-5000         5000 sessions, 20 cache-hit lists

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use mused_acp::agent::{MuseACPAgent, MuseClientBackend};
use mused_acp::mcp_bridge::SessionMcpBridge;
use mused_acp::protocol::{SessionListParams, SessionUpdate};
use mused_acp::streaming::AcpClientSink;
use mused_acp::{run_acp_stdio, AcpServerConfig};
use mused_core::gateway::{Gateway, NOISE_CHUNK_SIZE};
use mused_core::proto::{
    service_frame, ApplicationResponse, NoiseTransportFrame, ServiceFrame, ServiceRequest,
};
use mused_core::{EnvMap, MuseClient};
use prost::Message as _;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";
/// 61 payload chars make the invalid-request error frame exactly
/// 200 bytes including the newline (verified in the harness).
const FRAME_PAYLOAD_CHARS: usize = 61;
const FRAME_BYTES: usize = 200;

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
    env.insert("MUSED_COOKIE_REFRESH_HOURS".into(), "0".into());
    env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
    env
}

// ---------------------------------------------------------------------------
// Writer: real ACP stdio child, invalid-request error frames
// ---------------------------------------------------------------------------

/// Child entry: run the production ACP stdio server on temp env.
/// Exits the process so libtest prints nothing to the ACP stdout.
#[tokio::test]
#[ignore]
async fn r6_acp_stdio_child() {
    let tmp = TempDir::new().unwrap();
    let env = bench_env(&tmp);
    let client = Arc::new(MuseClient::new(Some(env), false, Duration::from_secs(60)));
    let _ = run_acp_stdio(AcpServerConfig::default(), client).await;
    std::process::exit(0);
}

fn writer_request_line() -> String {
    format!("\"{}\"\n", "x".repeat(FRAME_PAYLOAD_CHARS))
}

async fn spawn_acp_child(tmp: &TempDir) -> tokio::process::Child {
    let exe = std::env::current_exe().expect("resolve current test binary");
    let env = bench_env(tmp);
    let mut cmd = tokio::process::Command::new(exe);
    cmd.args([
        "--ignored",
        "--exact",
        "r6_acp_stdio_child",
        "--quiet",
        "--nocapture",
    ])
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::inherit());
    for (k, v) in &env {
        cmd.env(k, v);
    }
    cmd.spawn().expect("spawn ACP child")
}

async fn writer_pipelined(frames: usize) -> Outcome {
    let tmp = TempDir::new().unwrap();
    let mut child = spawn_acp_child(&tmp).await;
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::with_capacity(64 * 1024, stdout);
    // Warmup frame (child startup excluded), also pins frame size.
    let req = writer_request_line();
    stdin.write_all(req.as_bytes()).await.unwrap();
    stdin.flush().await.unwrap();
    // Skip libtest header lines on the child's stdout.
    let mut line = String::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        if line.starts_with('{') {
            break;
        }
    }
    assert_eq!(line.len(), FRAME_BYTES, "warmup frame: {line:?}");

    let payload = req.repeat(frames);
    let started = Instant::now();
    let writer = tokio::spawn(async move {
        stdin.write_all(payload.as_bytes()).await.unwrap();
        stdin.flush().await.unwrap();
        stdin
    });
    let mut received = Vec::with_capacity(frames * FRAME_BYTES);
    let mut errors = 0usize;
    let mut buf = String::new();
    for _ in 0..frames {
        buf.clear();
        match reader.read_line(&mut buf).await {
            Ok(n) if n == FRAME_BYTES => received.extend_from_slice(buf.as_bytes()),
            _ => errors += 1,
        }
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let mut stdin = writer.await.unwrap();
    let _ = stdin.shutdown().await;
    drop(stdin);
    let _ = child.wait().await;
    Outcome {
        ms,
        errors,
        checksum: fnv1a(&received),
        counts: json!({"frames": frames, "frame_bytes": FRAME_BYTES, "bytes": received.len()}),
    }
}

async fn writer_idle_flush(frames: usize) -> Outcome {
    let tmp = TempDir::new().unwrap();
    let mut child = spawn_acp_child(&tmp).await;
    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::with_capacity(64 * 1024, stdout);
    let req = writer_request_line();
    // Warmup.
    stdin.write_all(req.as_bytes()).await.unwrap();
    stdin.flush().await.unwrap();
    let mut line = String::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        if line.starts_with('{') {
            break;
        }
    }
    assert_eq!(line.len(), FRAME_BYTES, "warmup frame: {line:?}");

    let mut received = Vec::with_capacity(frames * FRAME_BYTES);
    let mut errors = 0usize;
    let started = Instant::now();
    for _ in 0..frames {
        // One frame from idle, wait for its flushed response before
        // sending the next: any batching delay shows up here.
        stdin.write_all(req.as_bytes()).await.unwrap();
        stdin.flush().await.unwrap();
        line.clear();
        match tokio::time::timeout(Duration::from_secs(10), reader.read_line(&mut line)).await {
            Ok(Ok(n)) if n == FRAME_BYTES => received.extend_from_slice(line.as_bytes()),
            _ => errors += 1,
        }
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let _ = stdin.shutdown().await;
    drop(stdin);
    let _ = child.wait().await;
    Outcome {
        ms,
        errors,
        checksum: fnv1a(&received),
        counts: json!({"frames": frames, "frame_bytes": FRAME_BYTES, "bytes": received.len()}),
    }
}

// ---------------------------------------------------------------------------
// Catalog: fake stdio MCP server, repeat render on one bridge
// ---------------------------------------------------------------------------

/// Fake stdio MCP server entry (self-exe, ignored). Tool count from
/// `MUSED_R6_TOOL_COUNT`; fixed instructions.
#[test]
#[ignore]
fn r6_fake_mcp_server_entry() {
    let tools: usize = std::env::var("MUSED_R6_TOOL_COUNT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(150);
    let tools: Vec<Value> = (0..tools)
        .map(|i| {
            json!({
                "name": format!("bench_tool_{i}"),
                "description": format!("Benchmark tool {i}: performs operation {i} on the workspace with validated inputs and structured outputs for catalog render measurement."),
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "Workspace-relative path" },
                        "mode": { "type": "string", "enum": ["read", "write", "append"] },
                        "options": { "type": "object", "properties": {
                            "recursive": { "type": "boolean" },
                            "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                        }}
                    },
                    "required": ["path"]
                },
                "annotations": { "readOnlyHint": i % 2 == 0, "destructiveHint": false, "idempotentHint": true }
            })
        })
        .collect();
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let Ok(msg) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let method = msg.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let Some(req_id) = msg.get("id").cloned() else {
            continue;
        };
        let result = match method {
            "initialize" => json!({
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "instructions": "Fake bench server instructions: prefer bench tools for workspace operations and validate inputs before calling."
            }),
            "tools/list" => json!({ "tools": tools }),
            "tools/call" => json!({
                "content": [{ "type": "text", "text": "ok" }],
                "isError": false
            }),
            _ => json!({}),
        };
        let _ = writeln!(
            stdout,
            "{}",
            json!({ "jsonrpc": "2.0", "id": req_id, "result": result })
        );
        let _ = stdout.flush();
    }
    std::process::exit(0);
}

async fn catalog_scenario(tools: usize, iters: usize) -> Outcome {
    let tmp = TempDir::new().unwrap();
    let env = bench_env(&tmp);
    let exe = std::env::current_exe().expect("resolve current test binary");
    let specs = vec![json!({
        "name": "bench",
        "type": "stdio",
        "command": exe.display().to_string(),
        "args": ["--ignored", "--exact", "r6_fake_mcp_server_entry", "--quiet", "--nocapture"],
        "env": {"MUSED_R6_TOOL_COUNT": tools.to_string()},
    })];
    let bridge = SessionMcpBridge::new(&specs, None, Some(&env));
    let discovered = bridge.discover().await;
    assert_eq!(discovered["bench"].len(), tools);
    let first = bridge.build_tools_catalog_only().await;
    let checksum = fnv1a(first.as_bytes());
    let output_bytes = first.len();

    let mut errors = 0usize;
    let mut total_len = 0usize;
    let started = Instant::now();
    for _ in 0..iters {
        let catalog = bridge.build_tools_catalog_only().await;
        if catalog.len() != output_bytes {
            errors += 1;
        }
        total_len += catalog.len();
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let last = bridge.build_tools_catalog_only().await;
    if fnv1a(last.as_bytes()) != checksum {
        errors += 1;
    }
    bridge.close().await;
    Outcome {
        ms,
        errors,
        checksum,
        counts: json!({"tools": tools, "output_bytes": output_bytes, "total_len": total_len}),
    }
}

// ---------------------------------------------------------------------------
// Sessions: production backend/agent, fake Noise gateway, cache hits
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FakeState {
    rpc: usize,
    sessions_payload: Value,
}

type Shared = Arc<Mutex<FakeState>>;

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
                let (status, body) = {
                    let mut st = state.lock().unwrap();
                    st.rpc += 1;
                    if req.verb == "GET" && req.path.starts_with("/api/session/list") {
                        (200, serde_json::to_vec(&st.sessions_payload).unwrap())
                    } else {
                        (200, serde_json::to_vec(&json!({"ok": true})).unwrap())
                    }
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

struct NoopSink;

#[async_trait]
impl AcpClientSink for NoopSink {
    async fn session_update(&self, _session_id: &str, _update: SessionUpdate) {}
    fn permission_requester(&self) -> Option<Arc<dyn mused_acp::permissions::PermissionRequester>> {
        None
    }
    fn fs_requester(&self) -> Option<Arc<dyn mused_acp::local_fs::ClientFsRequester>> {
        None
    }
}

async fn sessions_scenario(n: usize, iters: usize) -> Outcome {
    let tmp = TempDir::new().unwrap();
    let env = bench_env(&tmp);
    // Seed the temp local session store: same ids as remote, with
    // preamble hashes + extra fields a full decode must clone.
    let account_dir = tmp.path().join("cfg/accounts/default");
    std::fs::create_dir_all(&account_dir).unwrap();
    let mut local = serde_json::Map::new();
    for i in 0..n {
        local.insert(
            format!("session-{i}"),
            json!({
                "session_id": format!("session-{i}"),
                "muse_session_id": format!("muse-{i}"),
                "cwd": "/tmp/bench-workspace",
                "mode": "ask",
                "title": format!("Local title {i}"),
                "archived": false,
                "preamble_hash": "0123456789abcdef",
                "preamble_block_hashes": {
                    "tool_rules": "aaaaaaaaaaaaaaaa", "no_widget": "bbbbbbbbbbbbbbbb",
                    "session_isolation": "cccccccccccccccc", "mcp_tools": "dddddddddddddddd",
                    "context_files": "eeeeeeeeeeeeeeee", "skills_catalog": "ffffffffffffffff",
                    "custom_instructions": "1111111111111111"
                },
                "last_delivered_seq": 100 + i,
                "last_chat_event_seq": 200 + i,
                "created_at": 1_700_000_000.0 + i as f64,
                "updated_at": 1_700_100_000.0 + i as f64,
                "notes": "local extra field carried through a full record decode",
                "tags": ["bench", "sessions", "cache"]
            }),
        );
    }
    std::fs::write(
        account_dir.join("sessions.json"),
        serde_json::to_string(&json!({"version": 1, "sessions": local})).unwrap(),
    )
    .unwrap();

    let remote: Vec<Value> = (0..n)
        .map(|i| {
            json!({
                "id": format!("session-{i}"),
                "title": format!("Bench session {i}"),
                "cwd": "/tmp/bench-workspace",
                "updated_at": 1_700_100_000 + i,
                "archived": false,
                "status": "idle",
                "preview": "Last message preview text for the bench session, long enough to make a deep clone of the cached payload measurable."
            })
        })
        .collect();
    let state: Shared = Arc::new(Mutex::new(FakeState {
        rpc: 0,
        sessions_payload: json!({"sessions": remote}),
    }));
    let url = spawn_fake_gateway(Arc::clone(&state)).await;
    let gw = Arc::new(
        Gateway::connect_ws_url(&url, "vm-bench", None)
            .await
            .unwrap(),
    );
    let client = Arc::new(MuseClient::with_gateway(Some(env), gw));
    let backend: Arc<dyn mused_acp::streaming::MuseBackend> =
        Arc::new(MuseClientBackend::new(Arc::clone(&client), true));
    let agent = MuseACPAgent::new(backend, Arc::new(NoopSink), None);
    let params = || SessionListParams {
        cwd: None,
        cursor: None,
        archived: None,
    };
    // Warm the core sessions.list TTL cache (one RPC).
    let warm = agent.session_list(params()).await.unwrap();
    assert_eq!(warm.sessions.len(), n);
    let checksum = fnv1a(serde_json::to_string(&warm).unwrap().as_bytes());

    let mut errors = 0usize;
    let mut total = 0usize;
    let started = Instant::now();
    for _ in 0..iters {
        match agent.session_list(params()).await {
            Ok(result) => {
                if result.sessions.len() != n {
                    errors += 1;
                }
                total += result.sessions.len();
            }
            Err(_) => errors += 1,
        }
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let last = agent.session_list(params()).await.unwrap();
    if fnv1a(serde_json::to_string(&last).unwrap().as_bytes()) != checksum {
        errors += 1;
    }
    let rpc = state.lock().unwrap().rpc;
    if rpc != 1 {
        // Timed repeats must be cache hits; a refetch means the TTL
        // expired mid-measurement and the numbers are not comparable.
        errors += 1;
    }
    client.close().await;
    Outcome {
        ms,
        errors,
        checksum,
        counts: json!({"sessions": n, "rpc": rpc, "total": total}),
    }
}

#[tokio::test]
#[ignore]
async fn writer_catalog_sessions_bench() {
    let scenario =
        std::env::var("MUSED_R6_WRITER_SCENARIO").unwrap_or_else(|_| "writer-typical-200b".into());
    let (iters, outcome) = match scenario.as_str() {
        "writer-typical-200b" => (2000, writer_pipelined(2000).await),
        "writer-extreme-10k" => (10000, writer_pipelined(10000).await),
        "writer-idle-flush" => (200, writer_idle_flush(200).await),
        "catalog-typical-150" => (200, catalog_scenario(150, 200).await),
        "catalog-extreme-600" => (50, catalog_scenario(600, 50).await),
        "sessions-100" => (200, sessions_scenario(100, 200).await),
        "sessions-1000" => (50, sessions_scenario(1000, 50).await),
        "sessions-5000" => (20, sessions_scenario(5000, 20).await),
        other => panic!("unknown MUSED_R6_WRITER_SCENARIO {other:?}"),
    };
    println!(
        "R6_WRITER_JSON {}",
        json!({
            "scenario": scenario,
            "iters": iters,
            "ms": outcome.ms,
            "ms_per_op": outcome.ms / iters as f64,
            "ops_per_sec": iters as f64 / (outcome.ms / 1000.0),
            "checksum": outcome.checksum,
            "errors": outcome.errors,
            "counts": outcome.counts,
        })
    );
    assert_eq!(outcome.errors, 0);
}
