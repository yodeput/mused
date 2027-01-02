//! Ignored release bench harness for the R6 concurrency-bound changes
//! (core half), driven by `scripts/10wh/bounds-r6.py`.
//!
//! Only public API present at base 8a51418 is used, so the same file
//! builds the before binary (reply-resource downloads and distinct-file
//! uploads both bounded by the shared `MEDIA_CONCURRENCY` = 4,
//! skills/push transfers 12) and the after binary (reply downloads 32,
//! uploads 8, skills/push 12 or 24 depending on this measurement).
//!
//! Fake Noise gateway only: in-memory remote tree, fixed delay per
//! measured RPC (`/fs/write`, `/fs/delete`, `/media/raw/*`), RPC +
//! max-in-flight counters. No account or external network.
//!
//! Scenarios (`MUSED_BOUNDS_R6_SCENARIO`), typical = at/below the old
//! bound (expect ~1.0x), extreme = 32-48 files:
//! - `reply-typical` (4) / `reply-extreme` (32): `download_reply_resources`,
//!   50 ms per download RPC.
//! - `core-upload-typical` (4) / `core-upload-extreme` (32):
//!   `MuseClient::send` with file attachments (1 KiB each, one 48 KiB
//!   chunk per file; chunk size itself is untouched), 50 ms per write.
//! - `skills-typical` (12 changed) / `skills-extreme` (48 changed):
//!   `sync_skills_to_vm`, 20 ms per RPC, setup sync unmeasured.
//! - `push-typical` (12 changed) / `push-extreme` (48 changed):
//!   `push_cwd_to_vm`, 20 ms per RPC, setup push unmeasured.
//!
//! Prints one `BENCH_JSON {...}` line: wall ms, RPC count, max
//! in-flight, error count, and a checksum of the observable result
//! (entries / uploaded order / final remote tree), which must match
//! before/after.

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
use mused_core::{
    download_reply_resources, push_cwd_to_vm, sync_skills_to_vm, EnvMap, MuseClient, SendOptions,
    WorkspaceStateStore,
};
use prost::Message as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";
const MANIFEST_PATH: &str = "workspace/custom-skills/.mused-manifest.json";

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
    let path = path.split('?').next().unwrap_or(path);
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
        ("GET", "/chat/history") => (
            200,
            serde_json::to_vec(&json!({"ok": true, "result": {"chat_events": []}})).unwrap(),
        ),
        ("POST", "/chat/stream") => ok,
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
                // Fixed latency only on transfer RPCs; history/stream
                // setup calls stay at zero delay on both sides.
                let measured_path = req.path.starts_with("/fs/write")
                    || req.path.starts_with("/fs/delete")
                    || req.path.starts_with("/media/raw/");
                let delay_ms = {
                    let mut st = state.lock().unwrap();
                    st.rpc += 1;
                    st.in_flight += 1;
                    st.max_in_flight = st.max_in_flight.max(st.in_flight);
                    if measured_path {
                        st.delay_ms
                    } else {
                        0
                    }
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

struct Fixture {
    _tmp: TempDir,
    home: PathBuf,
    proj: PathBuf,
    env: EnvMap,
    state: Shared,
    gw: Arc<Gateway>,
}

impl Fixture {
    async fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let proj = tmp.path().join("project");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&proj).unwrap();
        let mut env = EnvMap::new();
        env.insert("HOME".into(), home.display().to_string());
        env.insert(
            "MUSED_CONFIG_DIR".into(),
            home.join(".config").join("mused").display().to_string(),
        );
        env.insert(
            "MUSED_DATA_DIR".into(),
            home.join(".local")
                .join("share")
                .join("mused")
                .display()
                .to_string(),
        );
        let state: Shared = Arc::new(Mutex::new(FakeState::default()));
        let url = spawn_fake(Arc::clone(&state)).await;
        let gw = Arc::new(
            Gateway::connect_ws_url(&url, "vm-bench", None)
                .await
                .unwrap(),
        );
        Self {
            _tmp: tmp,
            home,
            proj,
            env,
            state,
            gw,
        }
    }

    fn begin_measured(&self, delay_ms: u64) {
        let mut st = self.state.lock().unwrap();
        st.rpc = 0;
        st.max_in_flight = 0;
        st.delay_ms = delay_ms;
    }

    fn counters(&self) -> (usize, usize) {
        let st = self.state.lock().unwrap();
        (st.rpc, st.max_in_flight)
    }

    fn tree_hash(&self) -> String {
        let st = self.state.lock().unwrap();
        let mut hasher = Sha256::new();
        for (path, bytes) in &st.files {
            if path == MANIFEST_PATH {
                continue;
            }
            hasher.update(path.as_bytes());
            hasher.update([0u8]);
            hasher.update(bytes);
            hasher.update([0u8]);
        }
        hex::encode(hasher.finalize())
    }

    fn write_skill_files(&self, count: usize, version: u32) {
        let dir = self.proj.join(".agents").join("skills").join("bench");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("SKILL.md"), format!("# bench v{version}\n")).unwrap();
        for i in 1..count {
            fs::write(
                dir.join(format!("f{i:03}.md")),
                format!("skill file {i} version {version}\n"),
            )
            .unwrap();
        }
    }

    fn write_project_files(&self, count: usize, version: u32) {
        let dir = self.proj.join("src");
        fs::create_dir_all(&dir).unwrap();
        for i in 0..count {
            fs::write(
                dir.join(format!("f{i:03}.txt")),
                format!("project file {i} version {version}\n"),
            )
            .unwrap();
        }
    }
}

fn checksum(text: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark; run scripts/10wh/bounds-r6.py"]
async fn bounds_r6_bench() {
    let scenario =
        std::env::var("MUSED_BOUNDS_R6_SCENARIO").unwrap_or_else(|_| "reply-typical".to_string());
    let fx = Fixture::new().await;
    let (ms, errors, sum) = match scenario.as_str() {
        "reply-typical" | "reply-extreme" => {
            let count = if scenario == "reply-extreme" { 32 } else { 4 };
            let mut resources = Vec::new();
            {
                let mut st = fx.state.lock().unwrap();
                for i in 0..count {
                    let remote = format!("workspace/reply/file{i}.bin");
                    st.files
                        .insert(remote.clone(), format!("reply-content-{i}").into_bytes());
                    resources.push(json!({
                        "remote_path": remote,
                        "name": format!("file{i}.bin"),
                    }));
                }
            }
            let dest = fx.proj.join("downloads");
            fx.begin_measured(50);
            let started = Instant::now();
            let entries = download_reply_resources(
                &fx.gw,
                &resources,
                None,
                Some(&dest),
                None,
                Some(&fx.env),
            )
            .await;
            let ms = started.elapsed().as_secs_f64() * 1000.0;
            let mut lines = Vec::new();
            let mut errors = 0usize;
            for entry in &entries {
                let remote = entry["remote_path"].as_str().unwrap_or("");
                let downloaded = entry["downloaded"].as_bool().unwrap_or(false);
                if !downloaded {
                    errors += 1;
                }
                let local = entry["local_path"].as_str().unwrap_or("");
                let leaf = std::path::Path::new(local)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("");
                let content = if local.is_empty() {
                    String::new()
                } else {
                    fs::read_to_string(local).unwrap_or_default()
                };
                lines.push(format!("{remote}|{downloaded}|{leaf}|{content}"));
            }
            (ms, errors, checksum(&lines.join("\n")))
        }
        "core-upload-typical" | "core-upload-extreme" => {
            let count = if scenario == "core-upload-extreme" {
                32
            } else {
                4
            };
            let dir = fx.proj.join("attach");
            fs::create_dir_all(&dir).unwrap();
            let mut files = Vec::new();
            for i in 0..count {
                let path = dir.join(format!("attach{i}.bin"));
                fs::write(&path, vec![0x5au8; 1024]).unwrap();
                files.push(path);
            }
            let client = MuseClient::with_gateway(Some(fx.env.clone()), Arc::clone(&fx.gw));
            fx.begin_measured(50);
            let started = Instant::now();
            let result = client
                .send(
                    "see attached",
                    SendOptions {
                        files,
                        wait: false,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let ms = started.elapsed().as_secs_f64() * 1000.0;
            let uploaded = result["uploaded"].as_array().cloned().unwrap_or_default();
            let errors = count - uploaded.len().min(count);
            // Remote paths carry a timestamp+uuid prefix; checksum the
            // ordered attachment leaf names only.
            let leaves: Vec<String> = uploaded
                .iter()
                .map(|info| {
                    let rp = info["remote_path"].as_str().unwrap_or("");
                    (0..count)
                        .map(|i| format!("attach{i}.bin"))
                        .find(|leaf| rp.ends_with(leaf))
                        .unwrap_or_else(|| rp.to_string())
                })
                .collect();
            (ms, errors, checksum(&leaves.join(",")))
        }
        "skills-typical" | "skills-extreme" => {
            let count = if scenario == "skills-extreme" { 48 } else { 12 };
            fx.write_skill_files(count, 1);
            let setup = sync_skills_to_vm(&fx.gw, Some(&fx.proj), None, Some(&fx.env))
                .await
                .unwrap();
            assert_eq!(setup["errors"].as_array().map(Vec::len), Some(0), "{setup}");
            fx.write_skill_files(count, 2);
            fx.begin_measured(20);
            let started = Instant::now();
            let result = sync_skills_to_vm(&fx.gw, Some(&fx.proj), None, Some(&fx.env))
                .await
                .unwrap();
            let ms = started.elapsed().as_secs_f64() * 1000.0;
            let errors = result["errors"]
                .as_array()
                .map(Vec::len)
                .unwrap_or(usize::MAX);
            (ms, errors, fx.tree_hash())
        }
        "push-typical" | "push-extreme" => {
            let count = if scenario == "push-extreme" { 48 } else { 12 };
            let store = WorkspaceStateStore::new(fx.home.join("workspaces.json"));
            fx.write_project_files(count, 1);
            let setup = push_cwd_to_vm(
                &fx.gw,
                &fx.proj,
                Some(&store),
                Some("workspace/projects/bench"),
                None,
                false,
                Some(&fx.env),
            )
            .await
            .unwrap();
            assert_eq!(setup["errors"].as_array().map(Vec::len), Some(0), "{setup}");
            fx.write_project_files(count, 2);
            fx.begin_measured(20);
            let started = Instant::now();
            let result = push_cwd_to_vm(
                &fx.gw,
                &fx.proj,
                Some(&store),
                Some("workspace/projects/bench"),
                None,
                false,
                Some(&fx.env),
            )
            .await
            .unwrap();
            let ms = started.elapsed().as_secs_f64() * 1000.0;
            let errors = result["errors"]
                .as_array()
                .map(Vec::len)
                .unwrap_or(usize::MAX);
            (ms, errors, fx.tree_hash())
        }
        other => panic!("unknown scenario {other}"),
    };
    let (rpc, max_in_flight) = fx.counters();
    println!(
        "BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": ms,
            "rpc": rpc,
            "max_in_flight": max_in_flight,
            "errors": errors,
            "checksum": sum,
        })
    );
    fx.gw.close().await;
}
