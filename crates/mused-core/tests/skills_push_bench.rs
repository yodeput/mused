//! Ignored bench harness for skills sync / push-cwd RPC latency.
//!
//! Uses only public API present at base 7beace0 so the same file builds
//! the "before" binary in a base checkout and the "after" binary here.
//! Fake Noise gateway only: in-memory remote tree, fixed 20 ms delay per
//! RPC during the measured phase, RPC + max-concurrency counters.
//!
//! Driven by `scripts/10wh/skills-push.py` via
//! `MUSED_SKILLS_PUSH_BENCH_SCENARIO`:
//!   skills-typical-unchanged | skills-typical-changed |
//!   push-typical-unchanged   | push-typical-changed   |
//!   skills-extreme-200       | push-extreme-200       |
//!   skills-typical-unchanged-500 | push-typical-unchanged-500 |
//!   skills-extreme-unchanged-25mb | push-extreme-unchanged-25mb |
//!   skills-collect-typical-unchanged | skills-collect-extreme-unchanged
//!
//! The collect scenarios (driven by `scripts/10wh/skills-collect.py`)
//! measure repeat unchanged syncs end to end at zero RPC delay, so the
//! overlapped manifest fetch cannot mask the local collect walk: the
//! identity-reuse path reads no file content, leaving discovery +
//! collect/stat as the remaining cost. Typical = 40 skills x 8 files
//! (30 measured repeats averaged), extreme = 500 skills x 20 files
//! (10 repeats). `ms` is per repeat sync; `rpc` is per repeat.
//! Setup (first sync/push) runs at zero delay; only the measured
//! sync/push is timed. The unchanged-500 / unchanged-25mb scenarios
//! additionally run one unmeasured repeat sync after a >1s sleep, so
//! the measured repeat is the steady state (files older than the last
//! hash tick), not the racily-clean same-tick revalidation. Prints one
//! `BENCH_JSON {...}` line. The tree hash
//! excludes the skills manifest so before/after trees compare equal.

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
use mused_core::{push_cwd_to_vm, sync_skills_to_vm, EnvMap, WorkspaceStateStore};
use prost::Message as _;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";
const MANIFEST_PATH: &str = "workspace/custom-skills/.mused-manifest.json";
const RPC_DELAY_MS: u64 = 20;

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

struct Fixture {
    _tmp: TempDir,
    home: PathBuf,
    proj: PathBuf,
    env: EnvMap,
    state: Shared,
    gw: Gateway,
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
        let gw = Gateway::connect_ws_url(&url, "vm-bench", None)
            .await
            .unwrap();
        Self {
            _tmp: tmp,
            home,
            proj,
            env,
            state,
            gw,
        }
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

    fn write_many_skills(&self, skills: usize, files_per_skill: usize) {
        let root = self.proj.join(".agents").join("skills");
        for s in 0..skills {
            let dir = root.join(format!("skill-{s:03}"));
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("SKILL.md"), format!("# skill {s}\n")).unwrap();
            for i in 1..files_per_skill {
                let sub = ["refs", "scripts", "assets", "examples"][(i - 1) % 4];
                let sub_dir = dir.join(sub);
                fs::create_dir_all(&sub_dir).unwrap();
                fs::write(
                    sub_dir.join(format!("f{i:02}.md")),
                    format!("skill {s} file {i}\n"),
                )
                .unwrap();
            }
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

    fn write_skill_unchanged_500(&self) {
        let dir = self.proj.join(".agents").join("skills").join("bench");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("SKILL.md"), "# bench\n").unwrap();
        for i in 1..500 {
            fs::write(
                dir.join(format!("f{i:03}.md")),
                bench_bytes(i as u64, 8 * 1024),
            )
            .unwrap();
        }
    }

    fn write_project_unchanged_500(&self) {
        let dir = self.proj.join("src");
        fs::create_dir_all(&dir).unwrap();
        for i in 0..500 {
            fs::write(
                dir.join(format!("f{i:03}.txt")),
                bench_bytes(i as u64, 8 * 1024),
            )
            .unwrap();
        }
    }

    fn write_skill_extreme_25mb(&self) {
        let dir = self.proj.join(".agents").join("skills").join("bench");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("SKILL.md"), "# bench\n").unwrap();
        for i in 0..5 {
            fs::write(
                dir.join(format!("big{i}.bin")),
                bench_bytes(1000 + i as u64, 5 * 1024 * 1024),
            )
            .unwrap();
        }
    }

    fn write_project_extreme_25mb(&self) {
        let dir = self.proj.join("src");
        fs::create_dir_all(&dir).unwrap();
        for i in 0..5 {
            fs::write(
                dir.join(format!("big{i}.bin")),
                bench_bytes(1000 + i as u64, 5 * 1024 * 1024),
            )
            .unwrap();
        }
    }

    async fn sync_skills(&self) -> Value {
        sync_skills_to_vm(&self.gw, Some(&self.proj), None, Some(&self.env))
            .await
            .unwrap()
    }

    async fn push(&self, store: &WorkspaceStateStore) -> Value {
        push_cwd_to_vm(
            &self.gw,
            &self.proj,
            Some(store),
            Some("workspace/projects/bench"),
            None,
            false,
            Some(&self.env),
        )
        .await
        .unwrap()
    }

    fn begin_measured(&self) {
        self.begin_measured_delay(RPC_DELAY_MS);
    }

    fn begin_measured_delay(&self, delay_ms: u64) {
        let mut st = self.state.lock().unwrap();
        st.rpc = 0;
        st.max_in_flight = 0;
        st.delay_ms = delay_ms;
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
}

/// Deterministic incompressible-ish bytes (xorshift64), so hashing and
/// upload costs match real content instead of a repeated pattern.
fn bench_bytes(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

/// Sleep past one timestamp tick; the caller then runs one unmeasured
/// repeat sync/push so the measured repeat sees files older than the
/// last hash tick (steady state, not racily-clean revalidation).
async fn age_out() {
    tokio::time::sleep(Duration::from_millis(1100)).await;
}

#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/skills-push.py"]
async fn skills_push_bench() {
    let scenario = std::env::var("MUSED_SKILLS_PUSH_BENCH_SCENARIO")
        .unwrap_or_else(|_| "skills-typical-unchanged".to_string());
    let fx = Fixture::new().await;
    let (result, elapsed_ms) = match scenario.as_str() {
        "skills-collect-typical-unchanged" | "skills-collect-extreme-unchanged" => {
            let (skills, files_per_skill, repeats) =
                if scenario == "skills-collect-typical-unchanged" {
                    (40usize, 8usize, 30usize)
                } else {
                    (500usize, 20usize, 10usize)
                };
            fx.write_many_skills(skills, files_per_skill);
            let setup = fx.sync_skills().await;
            assert_eq!(setup["errors"].as_array().map(Vec::len), Some(0), "{setup}");
            age_out().await;
            let aged = fx.sync_skills().await;
            assert_eq!(aged["errors"].as_array().map(Vec::len), Some(0), "{aged}");
            assert_eq!(aged["files_uploaded"], 0, "{aged}");
            fx.begin_measured_delay(0);
            let start = Instant::now();
            let mut result = Value::Null;
            for _ in 0..repeats {
                result = fx.sync_skills().await;
                assert_eq!(
                    result["errors"].as_array().map(Vec::len),
                    Some(0),
                    "{result}"
                );
                assert_eq!(result["files_uploaded"], 0, "{result}");
                assert_eq!(
                    result["files_unchanged"],
                    (skills * files_per_skill) as u64,
                    "{result}"
                );
            }
            let per_repeat = start.elapsed().as_secs_f64() * 1000.0 / repeats as f64;
            // Normalize the shared rpc counter to per-repeat below.
            fx.state.lock().unwrap().rpc /= repeats;
            (result, per_repeat)
        }
        "skills-typical-unchanged"
        | "skills-typical-changed"
        | "skills-extreme-200"
        | "skills-typical-unchanged-500"
        | "skills-extreme-unchanged-25mb" => {
            let count = if scenario == "skills-extreme-200" {
                200
            } else {
                40
            };
            match scenario.as_str() {
                "skills-typical-unchanged-500" => fx.write_skill_unchanged_500(),
                "skills-extreme-unchanged-25mb" => fx.write_skill_extreme_25mb(),
                _ => fx.write_skill_files(count, 1),
            }
            let setup = fx.sync_skills().await;
            assert_eq!(setup["errors"].as_array().map(Vec::len), Some(0), "{setup}");
            if scenario.ends_with("-500") || scenario.ends_with("-25mb") {
                age_out().await;
                let aged = fx.sync_skills().await;
                assert_eq!(aged["errors"].as_array().map(Vec::len), Some(0), "{aged}");
                assert_eq!(aged["files_uploaded"], 0, "{aged}");
            } else if scenario != "skills-typical-unchanged" {
                fx.write_skill_files(count, 2);
            }
            fx.begin_measured();
            let start = Instant::now();
            let result = fx.sync_skills().await;
            (result, start.elapsed().as_secs_f64() * 1000.0)
        }
        "push-typical-unchanged"
        | "push-typical-changed"
        | "push-extreme-200"
        | "push-typical-unchanged-500"
        | "push-extreme-unchanged-25mb" => {
            let count = if scenario == "push-extreme-200" {
                200
            } else {
                40
            };
            let store = WorkspaceStateStore::new(fx.home.join("workspaces.json"));
            match scenario.as_str() {
                "push-typical-unchanged-500" => fx.write_project_unchanged_500(),
                "push-extreme-unchanged-25mb" => fx.write_project_extreme_25mb(),
                _ => fx.write_project_files(count, 1),
            }
            let setup = fx.push(&store).await;
            assert_eq!(setup["errors"].as_array().map(Vec::len), Some(0), "{setup}");
            if scenario.ends_with("-500") || scenario.ends_with("-25mb") {
                age_out().await;
                let aged = fx.push(&store).await;
                assert_eq!(aged["errors"].as_array().map(Vec::len), Some(0), "{aged}");
                assert_eq!(aged["uploaded"].as_array().map(Vec::len), Some(0), "{aged}");
            } else if scenario != "push-typical-unchanged" {
                fx.write_project_files(count, 2);
            }
            fx.begin_measured();
            let start = Instant::now();
            let result = fx.push(&store).await;
            (result, start.elapsed().as_secs_f64() * 1000.0)
        }
        other => panic!("unknown scenario {other}"),
    };
    let (rpc, max_in_flight) = {
        let st = fx.state.lock().unwrap();
        (st.rpc, st.max_in_flight)
    };
    let errors = result["errors"]
        .as_array()
        .map(Vec::len)
        .unwrap_or(usize::MAX);
    let uploaded = result["files_uploaded"]
        .as_u64()
        .or_else(|| result["uploaded"].as_array().map(|a| a.len() as u64))
        .unwrap_or(0);
    println!(
        "BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": elapsed_ms,
            "rpc": rpc,
            "errors": errors,
            "uploaded": uploaded,
            "max_in_flight": max_in_flight,
            "tree_hash": fx.tree_hash(),
            "output_hash": hex::encode(Sha256::digest(
                serde_json::to_string(&result).unwrap().as_bytes(),
            )),
        })
    );
    fx.gw.close().await;
}
