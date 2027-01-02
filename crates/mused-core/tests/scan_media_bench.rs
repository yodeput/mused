//! Ignored bench harness for scan/hash/media wins, driven by
//! `scripts/10wh/scan-media.py`.
//!
//! Uses only public API present at base 3f0acb0 (`push_cwd_to_vm`,
//! `download_reply_resources`) so the same file builds the "before"
//! binary in a base checkout and the "after" binary here. Fake Noise
//! gateway only: in-memory remote tree, fixed delay per RPC during
//! the measured media phase, RPC + max-concurrency counters.
//!
//! Scenarios (`MUSED_SCAN_MEDIA_BENCH_SCENARIO`):
//!   typical-push-unchanged (40x256KiB, second push, hash-only)
//!   typical-media2         (2 same-name downloads, 50ms/RPC)
//!   extreme-near-cap       (99x256KiB ~= 25MiB cap, second push)
//!   extreme-media8         (8 same-name downloads, 50ms/RPC)
//! Setup runs unmeasured; prints one `BENCH_JSON {...}` line with a
//! checksum of the observable result (tree / leaves / contents).

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::{SinkExt, StreamExt};
use mused_core::gateway::{Gateway, NOISE_CHUNK_SIZE};
use mused_core::proto::{
    service_frame, ApplicationResponse, NoiseTransportFrame, ServiceFrame, ServiceRequest,
};
use mused_core::{download_reply_resources, push_cwd_to_vm, EnvMap, WorkspaceStateStore};
use prost::Message as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";

#[derive(Default)]
struct FakeState {
    files: BTreeMap<String, Vec<u8>>,
    rpc: usize,
    in_flight: usize,
    max_in_flight: usize,
    delay_ms: u64,
}

type Shared = Arc<Mutex<FakeState>>;

fn process(state: &mut FakeState, verb: &str, path: &str, body: &[u8]) -> (i32, Vec<u8>) {
    let ok = (
        200,
        serde_json::to_vec(&json!({"ok": true, "result": {}})).unwrap(),
    );
    match (verb, path) {
        ("POST", "/fs/write") => {
            let req: Value = serde_json::from_slice(body).unwrap_or_default();
            let remote = req["path"].as_str().unwrap_or_default().to_string();
            let data = STANDARD
                .decode(req["data_base64"].as_str().unwrap_or_default())
                .unwrap_or_default();
            if req["append"].as_bool() == Some(true) {
                state.files.entry(remote).or_default().extend(data);
            } else {
                state.files.insert(remote, data);
            }
            ok
        }
        ("POST", "/fs/delete") => {
            let req: Value = serde_json::from_slice(body).unwrap_or_default();
            let remote = req["path"].as_str().unwrap_or_default();
            if state.files.remove(remote).is_some() {
                ok
            } else {
                (404, b"{\"ok\":false,\"error\":\"not found\"}".to_vec())
            }
        }
        ("GET", p) if p.starts_with("/media/raw/") => {
            match state.files.get(p.trim_start_matches("/media/raw/")) {
                Some(bytes) => (200, bytes.clone()),
                None => (404, b"not found".to_vec()),
            }
        }
        _ => (404, b"unknown route".to_vec()),
    }
}

async fn spawn_fake(state: Shared) -> String {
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
                let mut combined = Vec::new();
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
                    st.in_flight += 1;
                    st.max_in_flight = st.max_in_flight.max(st.in_flight);
                    st.delay_ms
                };
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let (status, body) = {
                    let mut st = state.lock().unwrap();
                    let out = process(&mut st, &req.verb, &req.path, &req.body);
                    st.in_flight -= 1;
                    out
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

fn pattern(seed: u32, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(2654435761).max(1);
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            (state >> 24) as u8
        })
        .collect()
}

fn checksum(parts: &[&[u8]]) -> String {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p);
        h.update([0u8]);
    }
    hex::encode(h.finalize())
}

#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/scan-media.py"]
async fn scan_media_bench() {
    let scenario = std::env::var("MUSED_SCAN_MEDIA_BENCH_SCENARIO")
        .unwrap_or_else(|_| "typical-push-unchanged".to_string());
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let proj = tmp.path().join("project");
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(proj.join("src")).unwrap();
    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        home.join(".config").join("mused").display().to_string(),
    );
    let state: Shared = Arc::new(Mutex::new(FakeState::default()));
    let url = spawn_fake(Arc::clone(&state)).await;
    let gw = Gateway::connect_ws_url(&url, "vm-bench", None)
        .await
        .unwrap();

    let (ms, errors, sum) = match scenario.as_str() {
        "typical-push-unchanged" | "extreme-near-cap" => {
            let count = if scenario == "extreme-near-cap" {
                99
            } else {
                40
            };
            for i in 0..count {
                fs::write(
                    proj.join("src").join(format!("f{i:03}.bin")),
                    pattern(i as u32 + 1, 256 * 1024),
                )
                .unwrap();
            }
            let store = WorkspaceStateStore::new(home.join("workspaces.json"));
            macro_rules! push {
                () => {
                    push_cwd_to_vm(
                        &gw,
                        &proj,
                        Some(&store),
                        Some("workspace/projects/bench"),
                        None,
                        false,
                        Some(&env),
                    )
                    .await
                    .unwrap()
                };
            }
            let setup = push!();
            assert_eq!(setup["errors"].as_array().map(Vec::len), Some(0), "{setup}");
            // Warm page cache with one unmeasured unchanged push.
            let warm = push!();
            assert_eq!(warm["unchanged"].as_u64(), Some(count as u64), "{warm}");
            let start = Instant::now();
            let result = push!();
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let errors = result["errors"]
                .as_array()
                .map(Vec::len)
                .unwrap_or(usize::MAX);
            let tree = {
                let st = state.lock().unwrap();
                let mut parts: Vec<Vec<u8>> = Vec::new();
                for (path, bytes) in &st.files {
                    parts.push(path.as_bytes().to_vec());
                    parts.push(bytes.clone());
                }
                checksum(&parts.iter().map(|p| p.as_slice()).collect::<Vec<_>>())
            };
            let summary = format!(
                "unchanged={} uploaded={} deleted={} tree={tree}",
                result["unchanged"],
                result["uploaded"].as_array().map(Vec::len).unwrap_or(0),
                result["deleted"].as_array().map(Vec::len).unwrap_or(0),
            );
            (ms, errors, checksum(&[summary.as_bytes()]))
        }
        "typical-media2" | "extreme-media8" => {
            let count = if scenario == "extreme-media8" { 8 } else { 2 };
            {
                let mut st = state.lock().unwrap();
                for i in 0..count {
                    st.files.insert(
                        format!("workspace/media/m{i}.bin"),
                        pattern(i as u32 + 7, 64 * 1024),
                    );
                }
                st.delay_ms = 50;
            }
            let resources: Vec<Value> = (0..count)
                .map(|i| json!({"remote_path": format!("workspace/media/m{i}.bin"), "name": "x.bin"}))
                .collect();
            let dest = tmp.path().join("dl");
            let start = Instant::now();
            let results =
                download_reply_resources(&gw, &resources, None, Some(&dest), None, Some(&env))
                    .await;
            let ms = start.elapsed().as_secs_f64() * 1000.0;
            let errors = results
                .iter()
                .filter(|r| r["downloaded"].as_bool() != Some(true))
                .count();
            let mut parts: Vec<Vec<u8>> = Vec::new();
            for r in &results {
                let local = r["local_path"].as_str().unwrap_or_default();
                let leaf = PathBuf::from(local)
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                parts.push(leaf.into_bytes());
                parts.push(fs::read(local).unwrap_or_default());
            }
            (
                ms,
                errors,
                checksum(&parts.iter().map(|p| p.as_slice()).collect::<Vec<_>>()),
            )
        }
        other => panic!("unknown scenario {other}"),
    };
    let (rpc, max_in_flight) = {
        let st = state.lock().unwrap();
        (st.rpc, st.max_in_flight)
    };
    println!(
        "BENCH_JSON {}",
        json!({"scenario": scenario, "ms": ms, "errors": errors,
               "checksum": sum, "rpc": rpc, "max_in_flight": max_in_flight})
    );
    gw.close().await;
}
