//! Ignored release bench harness for the JSON state-store cache win.
//!
//! Driven by `scripts/10wh/store-cache.py`, which builds this test binary
//! before and after the change and interleaves runs of both. Each run
//! builds a deterministic fixture store in `MUSED_STORE_BENCH_DIR`, warms
//! up, times one scenario from `MUSED_STORE_BENCH_SCENARIO`
//! (`sessions:<op>:<records>` or `workspace:<op>:<files>`), and prints one
//! `STORE_BENCH_JSON {...}` line. Checksums cover only deterministic
//! outputs (never timestamps), so before/after must match exactly.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use mused_acp::sessions::SessionStore;
use mused_core::workspace::WorkspaceStateStore;
use serde_json::{json, Map, Value};

fn hex64(n: u64) -> String {
    format!("{n:064x}")
}

fn write_bytes_counter() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/io").ok()?;
    text.lines()
        .find_map(|l| l.strip_prefix("write_bytes: "))
        .and_then(|v| v.trim().parse().ok())
}

fn session_fixture(path: &Path, n: usize) {
    let mut sessions = BTreeMap::new();
    for i in 0..n {
        let sid = format!("acp-session-{i:05}");
        let mut blocks = Map::new();
        for b in 0..2 {
            blocks.insert(format!("block-{b}"), json!(hex64(i as u64 * 10 + b)));
        }
        sessions.insert(
            sid.clone(),
            json!({
                "session_id": sid,
                "muse_session_id": format!("muse-thread-{i:05}"),
                "cwd": format!("/bench/project-{}", i % 37),
                "mode": "auto_edits",
                "title": format!("Bench session {i}"),
                "archived": false,
                "preamble_hash": hex64(i as u64 + 7),
                "preamble_block_hashes": blocks,
                "last_delivered_seq": 1000 + i as i64,
                "last_chat_event_seq": 2000 + i as i64,
                "created_at": 1_700_000_000.0 + i as f64,
                "updated_at": 1_700_100_000.0 + i as f64,
                "bench_extra": {"keep": i},
            }),
        );
    }
    let payload = json!({"version": 1, "sessions": sessions});
    let mut content = serde_json::to_string(&payload).unwrap();
    content.push('\n');
    std::fs::write(path, content).unwrap();
}

fn workspace_fixture(path: &Path, cwd: &Path, files: usize) {
    let mut fmap = Map::new();
    for i in 0..files {
        fmap.insert(
            format!("src/module_{:03}/file_{i:05}.rs", i % 50),
            json!({"sha256": hex64(i as u64 + 1), "size": 1000 + i as u64}),
        );
    }
    let key = cwd.canonicalize().unwrap().display().to_string();
    let mut workspaces = Map::new();
    workspaces.insert(
        key,
        json!({
            "cwd": cwd.display().to_string(),
            "updated_at": 1_700_100_000.0,
            "files": fmap,
            "bench_extra": "keep-me",
        }),
    );
    let payload = json!({"version": 1, "workspaces": workspaces});
    // Pretty JSON: the on-disk format before the cache change.
    let mut content = serde_json::to_string_pretty(&payload).unwrap();
    content.push('\n');
    std::fs::write(path, content).unwrap();
}

fn report(
    scenario: &str,
    iters: usize,
    elapsed_ms: f64,
    fixture_bytes: u64,
    steady_bytes: u64,
    checksum: i64,
    write_bytes: Option<u64>,
) {
    let line = json!({
        "scenario": scenario,
        "iters": iters,
        "elapsed_ms": elapsed_ms,
        "ms_per_op": elapsed_ms / iters as f64,
        "fixture_bytes": fixture_bytes,
        "steady_bytes": steady_bytes,
        "checksum": checksum,
        "write_bytes": write_bytes,
        "errors": 0,
    });
    println!("STORE_BENCH_JSON {line}");
}

#[test]
#[ignore = "release bench harness; run via scripts/10wh/store-cache.py"]
fn store_cache_bench() {
    let Ok(scenario) = std::env::var("MUSED_STORE_BENCH_SCENARIO") else {
        return;
    };
    let dir = PathBuf::from(std::env::var("MUSED_STORE_BENCH_DIR").expect("bench dir"));
    std::fs::create_dir_all(&dir).unwrap();
    let parts: Vec<&str> = scenario.split(':').collect();
    assert_eq!(parts.len(), 3, "scenario shape");
    let (kind, op) = (parts[0], parts[1]);
    let n: usize = parts[2].parse().unwrap();

    if kind == "sessions" {
        let path = dir.join("sessions.json");
        session_fixture(&path, n);
        let fixture_bytes = std::fs::metadata(&path).unwrap().len();
        let store = SessionStore::new(path.clone());
        let target = format!("acp-session-{:05}", n / 2);
        let base_seq = 1000 + (n / 2) as i64;
        let iters = match (op, n) {
            ("get" | "noop", 100) => 500,
            ("get" | "noop", 1000) => 200,
            ("get" | "noop", _) => 30,
            ("all", 100) => 200,
            ("all", 1000) => 50,
            ("all", _) => 15,
            (_, 100) => 100,
            (_, 1000) => 50,
            _ => 15,
        };
        let mut seq = base_seq;
        let mut run_op = |store: &SessionStore| -> i64 {
            match op {
                "get" => store
                    .get(&target)
                    .unwrap()
                    .expect("target")
                    .last_delivered_seq
                    .unwrap(),
                "noop" => {
                    let mut fields = Map::new();
                    fields.insert("last_delivered_seq".into(), json!(seq));
                    store
                        .upsert(&target, fields)
                        .unwrap()
                        .last_delivered_seq
                        .unwrap()
                }
                "changed" => {
                    seq += 1;
                    let mut fields = Map::new();
                    fields.insert("last_delivered_seq".into(), json!(seq));
                    store
                        .upsert(&target, fields)
                        .unwrap()
                        .last_delivered_seq
                        .unwrap()
                }
                "all" => {
                    let all = store.all().unwrap();
                    assert_eq!(all.len(), n);
                    all.values()
                        .map(|r| r.last_delivered_seq.unwrap())
                        .sum::<i64>()
                        % 1_000_003
                }
                "load_seq" => {
                    let a = store.get(&target).unwrap().expect("target");
                    let b = store.get(&target).unwrap().expect("target");
                    assert_eq!(a.last_delivered_seq, b.last_delivered_seq);
                    seq += 1;
                    let mut fields = Map::new();
                    fields.insert("last_delivered_seq".into(), json!(seq));
                    store
                        .upsert(&target, fields)
                        .unwrap()
                        .last_delivered_seq
                        .unwrap()
                }
                other => panic!("unknown sessions op {other}"),
            }
        };
        for _ in 0..3 {
            run_op(&store);
        }
        let steady_bytes = std::fs::metadata(&path).unwrap().len();
        let wb0 = write_bytes_counter();
        let start = Instant::now();
        let mut checksum: i64 = 0;
        for _ in 0..iters {
            checksum = checksum.wrapping_add(run_op(&store));
        }
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        let wb = match (wb0, write_bytes_counter()) {
            (Some(a), Some(b)) => Some(b.saturating_sub(a)),
            _ => None,
        };
        // Final state must be the deterministic end of the sequence.
        let fin = store.get(&target).unwrap().expect("target");
        assert_eq!(fin.last_delivered_seq, Some(seq));
        assert_eq!(fin.extra.get("bench_extra"), Some(&json!({"keep": n / 2})));
        report(
            &scenario,
            iters,
            elapsed,
            fixture_bytes,
            steady_bytes,
            checksum,
            wb,
        );
    } else if kind == "workspace" {
        let cwd = dir.join("ws");
        std::fs::create_dir_all(&cwd).unwrap();
        let path = dir.join("workspaces.json");
        workspace_fixture(&path, &cwd, n);
        let fixture_bytes = std::fs::metadata(&path).unwrap().len();
        let store = WorkspaceStateStore::new(path.clone());
        let iters = match op {
            "edits100" => 100,
            _ if n <= 1000 => 50,
            _ => 15,
        };
        let mut counter: u64 = 0;
        let mut run_op = |store: &WorkspaceStateStore| {
            counter += 1;
            store
                .update_file_hash(&cwd, "src/module_000/file_00000.rs", &hex64(counter), 4242)
                .unwrap();
        };
        for _ in 0..3 {
            run_op(&store);
        }
        let steady_bytes = std::fs::metadata(&path).unwrap().len();
        let wb0 = write_bytes_counter();
        let start = Instant::now();
        for _ in 0..iters {
            run_op(&store);
        }
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        let wb = match (wb0, write_bytes_counter()) {
            (Some(a), Some(b)) => Some(b.saturating_sub(a)),
            _ => None,
        };
        let state = store.get(&cwd).unwrap();
        let hash = state["files"]["src/module_000/file_00000.rs"]["sha256"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(hash, hex64(counter));
        assert_eq!(state["bench_extra"], json!("keep-me"));
        assert_eq!(state["files"].as_object().unwrap().len(), n);
        let _ = Value::Null;
        report(
            &scenario,
            iters,
            elapsed,
            fixture_bytes,
            steady_bytes,
            counter as i64,
            wb,
        );
    } else {
        panic!("unknown kind {kind}");
    }
}
