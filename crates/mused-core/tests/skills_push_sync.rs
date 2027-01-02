//! Fake-gateway tests for skills delta sync and push-cwd.
//!
//! The fake is a local Noise-XX WebSocket server (same handshake as
//! `tests/gateway.rs`) holding an in-memory remote file tree. It counts
//! RPCs, tracks max in-flight concurrency, can inject per-path failures,
//! and adds a fixed per-RPC delay. No account or network is touched.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::{SinkExt, StreamExt};
use mused_core::gateway::{Gateway, NOISE_CHUNK_SIZE};
use mused_core::proto::{
    service_frame, ApplicationResponse, NoiseTransportFrame, ServiceFrame, ServiceRequest,
};
use mused_core::{sync_skills_to_vm, EnvMap, REMOTE_SKILLS_MANIFEST, SKILLS_SYNC_CONCURRENCY};
use prost::Message as _;
use serde_json::{json, Value};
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
    fail_paths: HashSet<String>,
}

type Shared = Arc<Mutex<FakeState>>;
type NoiseSink = Arc<
    tokio::sync::Mutex<
        futures_util::stream::SplitSink<
            tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
            WsMessage,
        >,
    >,
>;

fn process(state: &mut FakeState, verb: &str, path: &str, body: &[u8]) -> (i32, Vec<u8>) {
    let ok = |result: Value| {
        (
            200,
            serde_json::to_vec(&json!({"ok": true, "result": result})).unwrap(),
        )
    };
    let err = |status: i32, msg: &str| {
        (
            status,
            serde_json::to_vec(&json!({"ok": false, "error": msg})).unwrap(),
        )
    };
    match (verb, path) {
        ("POST", "/fs/write") => {
            let req: Value = serde_json::from_slice(body).unwrap_or_default();
            let remote = req["path"].as_str().unwrap_or_default().to_string();
            if state.fail_paths.contains(&remote) {
                return err(500, "injected failure");
            }
            let data = STANDARD
                .decode(req["data_base64"].as_str().unwrap_or_default())
                .unwrap_or_default();
            if req["append"].as_bool() == Some(true) {
                state.files.entry(remote).or_default().extend(data);
            } else {
                state.files.insert(remote, data);
            }
            ok(json!({}))
        }
        ("POST", "/fs/delete") => {
            let req: Value = serde_json::from_slice(body).unwrap_or_default();
            let remote = req["path"].as_str().unwrap_or_default().to_string();
            if state.fail_paths.contains(&remote) {
                return err(500, "injected failure");
            }
            if state.files.remove(&remote).is_some() {
                ok(json!({}))
            } else {
                err(404, "not found")
            }
        }
        ("GET", p) if p.starts_with("/media/raw/") => {
            let remote = p.trim_start_matches("/media/raw/");
            match state.files.get(remote) {
                Some(bytes) => (200, bytes.clone()),
                None => (404, b"not found".to_vec()),
            }
        }
        _ => err(404, "unknown route"),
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
        let sink: NoiseSink = Arc::new(tokio::sync::Mutex::new(sink));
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
    async fn new(delay_ms: u64) -> Self {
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
        let state: Shared = Arc::new(Mutex::new(FakeState {
            delay_ms,
            ..Default::default()
        }));
        let url = spawn_fake(Arc::clone(&state)).await;
        let gw = Gateway::connect_ws_url(&url, "vm-test", None)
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

    fn skill_dir(&self, scope: &str, name: &str) -> PathBuf {
        let base = if scope == "workspace" {
            self.proj.join(".agents").join("skills")
        } else {
            self.home.join(".agents").join("skills")
        };
        base.join(name)
    }

    fn write_skill(&self, scope: &str, name: &str, files: &[(&str, &str)]) -> PathBuf {
        let dir = self.skill_dir(scope, name);
        for (rel, content) in files {
            let path = dir.join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, content).unwrap();
        }
        dir
    }

    async fn sync(&self, names: Option<&[String]>) -> Value {
        sync_skills_to_vm(&self.gw, Some(&self.proj), names, Some(&self.env))
            .await
            .unwrap()
    }

    fn remote_tree(&self) -> BTreeMap<String, Vec<u8>> {
        self.state
            .lock()
            .unwrap()
            .files
            .iter()
            .filter(|(path, _)| path.as_str() != REMOTE_SKILLS_MANIFEST)
            .map(|(path, bytes)| (path.clone(), bytes.clone()))
            .collect()
    }

    fn reset_rpc(&self) {
        let mut st = self.state.lock().unwrap();
        st.rpc = 0;
        st.max_in_flight = 0;
    }

    fn rpc(&self) -> usize {
        self.state.lock().unwrap().rpc
    }

    fn max_in_flight(&self) -> usize {
        self.state.lock().unwrap().max_in_flight
    }
}

fn expected_tree(skills: &[(&str, &[(&str, &str)])]) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for (name, files) in skills {
        for (rel, content) in *files {
            out.insert(
                format!("workspace/custom-skills/{name}/{rel}"),
                content.as_bytes().to_vec(),
            );
        }
    }
    out
}

#[tokio::test]
async fn skills_second_sync_unchanged_costs_one_rpc_and_tree_is_identical() {
    let fx = Fixture::new(5).await;
    let mut alpha: Vec<(String, String)> = vec![("SKILL.md".into(), "# alpha\n".into())];
    let mut beta: Vec<(String, String)> = vec![("SKILL.md".into(), "# beta\n".into())];
    for i in 0..14 {
        alpha.push((format!("references/a{i:02}.md"), format!("alpha {i}\n")));
        beta.push((format!("references/b{i:02}.md"), format!("beta {i}\n")));
    }
    let alpha_refs: Vec<(&str, &str)> = alpha
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    let beta_refs: Vec<(&str, &str)> = beta.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
    fx.write_skill("workspace", "alpha", &alpha_refs);
    fx.write_skill("user", "beta", &beta_refs);
    let expected = expected_tree(&[("alpha", &alpha_refs), ("beta", &beta_refs)]);

    let first = fx.sync(None).await;
    assert_eq!(first["ok"], true, "{first}");
    assert_eq!(first["files_uploaded"], 30);
    assert_eq!(first["manifest_status"], "missing");
    // 1 manifest fetch + 30 uploads + 1 manifest write.
    assert_eq!(fx.rpc(), 32);
    assert!(
        fx.max_in_flight() > 1 && fx.max_in_flight() <= SKILLS_SYNC_CONCURRENCY,
        "max_in_flight={}",
        fx.max_in_flight()
    );
    assert_eq!(fx.remote_tree(), expected);

    fx.reset_rpc();
    let second = fx.sync(None).await;
    assert_eq!(second["ok"], true, "{second}");
    assert_eq!(second["files_uploaded"], 0);
    assert_eq!(second["files_unchanged"], 30);
    assert_eq!(second["manifest_validated"], true);
    assert!(fx.rpc() <= 2, "repeat sync rpc={}", fx.rpc());
    assert_eq!(fx.remote_tree(), expected);
    fx.gw.close().await;
}

#[tokio::test]
async fn skills_delta_uploads_changed_and_deletes_removed_only() {
    let fx = Fixture::new(2).await;
    let dir = fx.write_skill(
        "workspace",
        "alpha",
        &[
            ("SKILL.md", "# alpha\n"),
            ("keep.md", "keep\n"),
            ("change.md", "before\n"),
            ("remove.md", "gone\n"),
        ],
    );
    fx.write_skill("user", "beta", &[("SKILL.md", "# beta\n")]);
    let first = fx.sync(None).await;
    assert_eq!(first["ok"], true, "{first}");

    fs::write(dir.join("change.md"), "after\n").unwrap();
    fs::write(dir.join("new.md"), "new\n").unwrap();
    fs::remove_file(dir.join("remove.md")).unwrap();

    fx.reset_rpc();
    let second = fx.sync(None).await;
    assert_eq!(second["ok"], true, "{second}");
    assert_eq!(second["files_uploaded"], 2);
    assert_eq!(
        second["deleted"],
        json!(["workspace/custom-skills/alpha/remove.md"])
    );
    // 1 manifest fetch + 2 uploads + 1 delete + 1 manifest write.
    assert_eq!(fx.rpc(), 5);
    assert_eq!(
        fx.remote_tree(),
        expected_tree(&[
            (
                "alpha",
                &[
                    ("SKILL.md", "# alpha\n"),
                    ("keep.md", "keep\n"),
                    ("change.md", "after\n"),
                    ("new.md", "new\n"),
                ][..]
            ),
            ("beta", &[("SKILL.md", "# beta\n")][..]),
        ])
    );
    fx.gw.close().await;
}

#[tokio::test]
async fn skills_manifest_mismatch_forces_full_reupload_and_restores_tree() {
    let fx = Fixture::new(2).await;
    let files: Vec<(String, String)> = (0..6)
        .map(|i| {
            if i == 0 {
                ("SKILL.md".to_string(), "# alpha\n".to_string())
            } else {
                (format!("f{i}.md"), format!("content {i}\n"))
            }
        })
        .collect();
    let refs: Vec<(&str, &str)> = files
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    fx.write_skill("workspace", "alpha", &refs);
    let expected = expected_tree(&[("alpha", &refs)]);
    assert_eq!(fx.sync(None).await["ok"], true);

    // Remote drift: corrupt one file and tamper the manifest hash of another.
    {
        let mut st = fx.state.lock().unwrap();
        st.files.insert(
            "workspace/custom-skills/alpha/f1.md".into(),
            b"corrupted".to_vec(),
        );
        let mut manifest: Value =
            serde_json::from_slice(&st.files[REMOTE_SKILLS_MANIFEST]).unwrap();
        manifest["files"]["workspace/custom-skills/alpha/f2.md"]["sha256"] = json!("0".repeat(64));
        let bytes = serde_json::to_vec(&manifest).unwrap();
        st.files.insert(REMOTE_SKILLS_MANIFEST.into(), bytes);
    }

    fx.reset_rpc();
    let resync = fx.sync(None).await;
    assert_eq!(resync["ok"], true, "{resync}");
    assert_eq!(resync["manifest_status"], "mismatch");
    assert_eq!(resync["files_uploaded"], 6, "mismatch must re-upload all");
    assert_eq!(fx.remote_tree(), expected);

    // And the following sync validates again at 1 RPC.
    fx.reset_rpc();
    let third = fx.sync(None).await;
    assert_eq!(third["files_uploaded"], 0);
    assert_eq!(fx.rpc(), 1);
    fx.gw.close().await;
}

#[tokio::test]
async fn skills_errors_are_deterministic_and_state_advances_only_on_success() {
    let fx = Fixture::new(2).await;
    fx.write_skill(
        "workspace",
        "alpha",
        &[
            ("SKILL.md", "# alpha\n"),
            ("bad1.md", "bad one\n"),
            ("bad2.md", "bad two\n"),
            ("good.md", "good\n"),
        ],
    );
    fx.write_skill(
        "user",
        "beta",
        &[("SKILL.md", "# beta\n"), ("good.md", "beta good\n")],
    );
    {
        let mut st = fx.state.lock().unwrap();
        st.fail_paths
            .insert("workspace/custom-skills/alpha/bad1.md".into());
        st.fail_paths
            .insert("workspace/custom-skills/alpha/bad2.md".into());
    }
    let first = fx.sync(None).await;
    assert_eq!(first["ok"], false, "{first}");
    assert_eq!(first["files_uploaded"], 4);
    let error_files: Vec<&str> = first["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["file"].as_str().unwrap())
        .collect();
    assert_eq!(error_files, ["bad1.md", "bad2.md"]);
    let synced: Vec<&str> = first["synced"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap())
        .collect();
    assert_eq!(synced, ["beta"]);
    assert!(!fx
        .remote_tree()
        .contains_key("workspace/custom-skills/alpha/bad1.md"));

    // Retry after the failure clears: only the failed files re-upload,
    // because manifest/state recorded exactly the successes.
    fx.state.lock().unwrap().fail_paths.clear();
    fx.reset_rpc();
    let retry = fx.sync(None).await;
    assert_eq!(retry["ok"], true, "{retry}");
    assert_eq!(retry["files_uploaded"], 2);
    // 1 manifest fetch + 2 uploads + 1 manifest write.
    assert_eq!(fx.rpc(), 4);
    assert_eq!(
        fx.remote_tree(),
        expected_tree(&[
            (
                "alpha",
                &[
                    ("SKILL.md", "# alpha\n"),
                    ("bad1.md", "bad one\n"),
                    ("bad2.md", "bad two\n"),
                    ("good.md", "good\n"),
                ][..]
            ),
            (
                "beta",
                &[("SKILL.md", "# beta\n"), ("good.md", "beta good\n")][..]
            ),
        ])
    );
    fx.gw.close().await;
}

#[tokio::test]
async fn skills_removed_user_skill_deletes_but_other_project_workspace_skill_is_kept() {
    let fx = Fixture::new(0).await;
    fx.write_skill("workspace", "alpha", &[("SKILL.md", "# alpha\n")]);
    let gone = fx.write_skill("user", "gone", &[("SKILL.md", "# gone\n"), ("x.md", "x\n")]);
    fx.write_skill("user", "stays", &[("SKILL.md", "# stays\n")]);
    assert_eq!(fx.sync(None).await["ok"], true);

    fs::remove_dir_all(&gone).unwrap();
    let other_proj = fx._tmp.path().join("other-project");
    fs::create_dir_all(&other_proj).unwrap();
    let resync = sync_skills_to_vm(&fx.gw, Some(&other_proj), None, Some(&fx.env))
        .await
        .unwrap();
    assert_eq!(resync["ok"], true, "{resync}");
    assert_eq!(resync["files_uploaded"], 0);
    let deleted: Vec<&str> = resync["deleted"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d.as_str().unwrap())
        .collect();
    assert_eq!(
        deleted,
        [
            "workspace/custom-skills/gone/SKILL.md",
            "workspace/custom-skills/gone/x.md"
        ]
    );
    // alpha belongs to the first project; syncing from another cwd keeps it.
    assert!(fx
        .remote_tree()
        .contains_key("workspace/custom-skills/alpha/SKILL.md"));

    fx.reset_rpc();
    let back = fx.sync(None).await;
    assert_eq!(back["ok"], true, "{back}");
    assert_eq!(back["files_uploaded"], 0);
    assert_eq!(fx.rpc(), 1);
    fx.gw.close().await;
}

#[tokio::test]
async fn skills_subset_sync_preserves_other_skills_and_repeat_is_one_rpc() {
    let fx = Fixture::new(0).await;
    fx.write_skill(
        "workspace",
        "alpha",
        &[("SKILL.md", "# alpha\n"), ("a.md", "a\n")],
    );
    fx.write_skill(
        "workspace",
        "beta",
        &[("SKILL.md", "# beta\n"), ("b.md", "b\n")],
    );
    let alpha = vec!["alpha".to_string()];
    let beta = vec!["beta".to_string()];
    assert_eq!(fx.sync(Some(&alpha)).await["files_uploaded"], 2);
    assert_eq!(fx.sync(Some(&beta)).await["files_uploaded"], 2);
    assert_eq!(fx.remote_tree().len(), 4);

    fx.reset_rpc();
    let repeat = fx.sync(Some(&alpha)).await;
    assert_eq!(repeat["ok"], true, "{repeat}");
    assert_eq!(repeat["files_uploaded"], 0);
    assert_eq!(fx.rpc(), 1);

    fx.reset_rpc();
    let missing = fx.sync(Some(&["nope".to_string()])).await;
    assert_eq!(missing["missing"], json!(["nope"]));
    assert_eq!(fx.rpc(), 0, "named subset matching nothing must not RPC");
    fx.gw.close().await;
}

// -- push-cwd -------------------------------------------------------------

use mused_core::{push_cwd_to_vm, WorkspaceStateStore, PUSH_CWD_CONCURRENCY};

impl Fixture {
    fn write_project(&self, files: &[(&str, &str)]) {
        for (rel, content) in files {
            let path = self.proj.join(rel);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, content).unwrap();
        }
    }

    async fn push(&self, store: &WorkspaceStateStore) -> Value {
        push_cwd_to_vm(
            &self.gw,
            &self.proj,
            Some(store),
            Some("workspace/projects/test"),
            None,
            false,
            Some(&self.env),
        )
        .await
        .unwrap()
    }

    fn store(&self) -> WorkspaceStateStore {
        WorkspaceStateStore::new(self.home.join("workspaces.json"))
    }
}

fn expected_push_tree(files: &[(&str, &str)]) -> BTreeMap<String, Vec<u8>> {
    files
        .iter()
        .map(|(rel, content)| {
            (
                format!("workspace/projects/test/{rel}"),
                content.as_bytes().to_vec(),
            )
        })
        .collect()
}

#[tokio::test]
async fn push_cwd_parallel_tree_identical_and_second_push_is_zero_rpc() {
    let fx = Fixture::new(5).await;
    let files: Vec<(String, String)> = (0..40)
        .map(|i| (format!("src/f{i:02}.txt"), format!("content {i}\n")))
        .collect();
    let refs: Vec<(&str, &str)> = files
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    fx.write_project(&refs);
    let store = fx.store();

    let first = fx.push(&store).await;
    assert_eq!(first["ok"], true, "{first}");
    assert_eq!(first["uploaded"].as_array().unwrap().len(), 40);
    assert_eq!(fx.rpc(), 40);
    assert!(
        fx.max_in_flight() > 1 && fx.max_in_flight() <= PUSH_CWD_CONCURRENCY,
        "max_in_flight={}",
        fx.max_in_flight()
    );
    assert_eq!(fx.remote_tree(), expected_push_tree(&refs));
    // Uploaded list stays in scan (sorted path) order.
    let uploaded: Vec<&str> = first["uploaded"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u.as_str().unwrap())
        .collect();
    let mut sorted = uploaded.clone();
    sorted.sort_unstable();
    assert_eq!(uploaded, sorted);

    fx.reset_rpc();
    let second = fx.push(&store).await;
    assert_eq!(second["ok"], true, "{second}");
    assert_eq!(second["uploaded"].as_array().unwrap().len(), 0);
    assert_eq!(second["unchanged"], 40);
    assert_eq!(fx.rpc(), 0);
    assert_eq!(fx.remote_tree(), expected_push_tree(&refs));
    fx.gw.close().await;
}

#[tokio::test]
async fn push_cwd_changed_deleted_errors_deterministic_and_state_after_success() {
    let fx = Fixture::new(2).await;
    fx.write_project(&[
        ("keep.txt", "keep\n"),
        ("change1.txt", "before1\n"),
        ("change2.txt", "before2\n"),
        ("delete1.txt", "gone1\n"),
        ("delete2.txt", "gone2\n"),
    ]);
    let store = fx.store();
    assert_eq!(fx.push(&store).await["ok"], true);

    fx.write_project(&[("change1.txt", "after1\n"), ("change2.txt", "after2\n")]);
    fs::remove_file(fx.proj.join("delete1.txt")).unwrap();
    fs::remove_file(fx.proj.join("delete2.txt")).unwrap();
    {
        let mut st = fx.state.lock().unwrap();
        st.fail_paths
            .insert("workspace/projects/test/change2.txt".into());
        st.fail_paths
            .insert("workspace/projects/test/delete2.txt".into());
    }
    let resync = fx.push(&store).await;
    assert_eq!(resync["ok"], false, "{resync}");
    assert_eq!(resync["uploaded"], json!(["change1.txt"]));
    assert_eq!(resync["deleted"], json!(["delete1.txt"]));
    let errors: Vec<(&str, &str)> = resync["errors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["op"].as_str().unwrap(), e["path"].as_str().unwrap()))
        .collect();
    assert_eq!(
        errors,
        [("upload", "change2.txt"), ("delete", "delete2.txt")]
    );

    // Retry: state advanced only for successes, so exactly the failed
    // upload and failed delete are redone.
    fx.state.lock().unwrap().fail_paths.clear();
    fx.reset_rpc();
    let retry = fx.push(&store).await;
    assert_eq!(retry["ok"], true, "{retry}");
    assert_eq!(retry["uploaded"], json!(["change2.txt"]));
    assert_eq!(retry["deleted"], json!(["delete2.txt"]));
    assert_eq!(fx.rpc(), 2);
    assert_eq!(
        fx.remote_tree(),
        expected_push_tree(&[
            ("keep.txt", "keep\n"),
            ("change1.txt", "after1\n"),
            ("change2.txt", "after2\n"),
        ])
    );
    fx.gw.close().await;
}

// -- racily-clean identity: forged mtime, inode replacement, upgrades ---

fn set_mtime(path: &std::path::Path, when: std::time::SystemTime) {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(when)
        .unwrap();
}

fn strip_identities(value: &mut Value) {
    match value {
        Value::Object(map) => {
            map.remove("identity");
            for v in map.values_mut() {
                strip_identities(v);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(strip_identities),
        _ => {}
    }
}

fn state_has_identity(path: &std::path::Path) -> bool {
    fs::read_to_string(path)
        .map(|text| text.contains("\"identity\""))
        .unwrap_or(false)
}

/// Sleep past one timestamp tick so the next sync's revalidation
/// persists a non-racily-clean identity (steady state).
async fn age_out_tick() {
    tokio::time::sleep(Duration::from_millis(1100)).await;
}

#[tokio::test]
async fn skills_forged_mtime_and_inode_replacement_are_rehashed_and_uploaded() {
    let fx = Fixture::new(0).await;
    let dir = fx.write_skill(
        "workspace",
        "alpha",
        &[("SKILL.md", "# alpha\n"), ("f.md", "aaaa\n")],
    );
    let target = dir.join("f.md");
    let state_path = fx.home.join(".config/mused/accounts/default/skills.json");
    assert_eq!(fx.sync(None).await["files_uploaded"], 2);
    age_out_tick().await;
    fx.reset_rpc();
    let aged = fx.sync(None).await;
    assert_eq!(aged["files_uploaded"], 0, "{aged}");
    assert_eq!(fx.rpc(), 1, "unchanged repeat is manifest fetch only");
    #[cfg(unix)]
    assert!(state_has_identity(&state_path), "identity persisted");

    // Persist upgrade: identity-less state (older format) hashes once,
    // uploads nothing, and writes the identity back.
    let mut state: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    strip_identities(&mut state);
    fs::write(&state_path, serde_json::to_string(&state).unwrap()).unwrap();
    fx.reset_rpc();
    let upgraded = fx.sync(None).await;
    assert_eq!(upgraded["files_uploaded"], 0, "{upgraded}");
    assert_eq!(fx.rpc(), 1);
    #[cfg(unix)]
    assert!(
        state_has_identity(&state_path),
        "identity upgrade persisted"
    );

    // Forged mtime: same-size rewrite, mtime forced back exactly.
    // ctime cannot be forged, so identity must miss and re-hash.
    let mtime = fs::metadata(&target).unwrap().modified().unwrap();
    fs::write(&target, "bbbb\n").unwrap();
    set_mtime(&target, mtime);
    let forged = fx.sync(None).await;
    assert_eq!(forged["files_uploaded"], 1, "{forged}");
    assert_eq!(
        fx.remote_tree()["workspace/custom-skills/alpha/f.md"],
        b"bbbb\n".to_vec()
    );

    // Inode replacement: new file renamed over, size and mtime forged
    // equal. dev/ino must miss and re-hash.
    #[cfg(unix)]
    let ino_before = {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(&target).unwrap().ino()
    };
    let replacement = fx.proj.join("replacement.md");
    fs::write(&replacement, "cccc\n").unwrap();
    set_mtime(
        &replacement,
        fs::metadata(&target).unwrap().modified().unwrap(),
    );
    fs::rename(&replacement, &target).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_ne!(fs::metadata(&target).unwrap().ino(), ino_before);
    }
    let replaced = fx.sync(None).await;
    assert_eq!(replaced["files_uploaded"], 1, "{replaced}");
    assert_eq!(
        fx.remote_tree()["workspace/custom-skills/alpha/f.md"],
        b"cccc\n".to_vec()
    );
    fx.gw.close().await;
}

#[tokio::test]
async fn push_forged_mtime_and_inode_replacement_are_rehashed_and_uploaded() {
    let fx = Fixture::new(0).await;
    fx.write_project(&[("f.txt", "aaaa\n"), ("keep.txt", "keep\n")]);
    let target = fx.proj.join("f.txt");
    let store = fx.store();
    let state_path = fx.home.join("workspaces.json");
    assert_eq!(
        fx.push(&store).await["uploaded"].as_array().unwrap().len(),
        2
    );
    age_out_tick().await;
    fx.reset_rpc();
    let aged = fx.push(&store).await;
    assert_eq!(aged["unchanged"], 2, "{aged}");
    assert_eq!(fx.rpc(), 0, "unchanged repeat push is zero RPC");
    #[cfg(unix)]
    assert!(state_has_identity(&state_path), "identity persisted");

    // Persist upgrade from identity-less state.
    let mut state: Value = serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    strip_identities(&mut state);
    fs::write(&state_path, serde_json::to_string(&state).unwrap()).unwrap();
    fx.reset_rpc();
    let upgraded = fx.push(&store).await;
    assert_eq!(upgraded["unchanged"], 2, "{upgraded}");
    assert_eq!(fx.rpc(), 0);
    #[cfg(unix)]
    assert!(
        state_has_identity(&state_path),
        "identity upgrade persisted"
    );

    // Forged mtime, same size.
    let mtime = fs::metadata(&target).unwrap().modified().unwrap();
    fs::write(&target, "bbbb\n").unwrap();
    set_mtime(&target, mtime);
    let forged = fx.push(&store).await;
    assert_eq!(forged["uploaded"], json!(["f.txt"]), "{forged}");
    assert_eq!(
        fx.remote_tree()["workspace/projects/test/f.txt"],
        b"bbbb\n".to_vec()
    );

    // Inode replacement with forged size+mtime.
    #[cfg(unix)]
    let ino_before = {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(&target).unwrap().ino()
    };
    let replacement = fx.proj.join("replacement.tmp");
    fs::write(&replacement, "cccc\n").unwrap();
    set_mtime(
        &replacement,
        fs::metadata(&target).unwrap().modified().unwrap(),
    );
    fs::rename(&replacement, &target).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_ne!(fs::metadata(&target).unwrap().ino(), ino_before);
    }
    let replaced = fx.push(&store).await;
    assert_eq!(replaced["uploaded"], json!(["f.txt"]), "{replaced}");
    assert_eq!(
        fx.remote_tree()["workspace/projects/test/f.txt"],
        b"cccc\n".to_vec()
    );
    fx.gw.close().await;
}
