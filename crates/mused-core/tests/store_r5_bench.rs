//! Ignored release bench harness for the R5 store wins (workspace hash
//! coalesce/unchanged-skip/prune, projects cached store, store canonical
//! cache), driven by `scripts/10wh/store-r5.py`.
//!
//! Uses only public API present at base 0d933c1
//! (`WorkspaceStateStore::{get,update_file_hash}`,
//! `ProjectStore::{bind,entry_for,list_projects}`) so the same file
//! builds the "before" binary in a base checkout and the "after" binary
//! here. Each run builds a deterministic fixture in
//! `MUSED_STORE_R5_DIR`, warms up, times one scenario from
//! `MUSED_STORE_R5_SCENARIO`, and prints one `STORE_R5_JSON {...}` line.
//! Edit scenarios include one final `get` inside the timed section so a
//! coalescing implementation cannot hide its flush cost. Checksums cover
//! only deterministic outputs (never timestamps), so before/after must
//! match exactly. Fake/temp stores only; no account or network.

use std::path::{Path, PathBuf};
use std::time::Instant;

use mused_core::projects::ProjectStore;
use mused_core::workspace::WorkspaceStateStore;
use serde_json::{json, Map};

fn hex64(n: u64) -> String {
    format!("{n:064x}")
}

fn write_bytes_counter() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/io").ok()?;
    text.lines()
        .find_map(|l| l.strip_prefix("write_bytes: "))
        .and_then(|v| v.trim().parse().ok())
}

fn file_rel(i: usize) -> String {
    format!("src/module_{:03}/file_{i:05}.rs", i % 50)
}

/// `workspaces` x `files` hash-state fixture in the pretty on-disk format.
fn workspace_fixture(path: &Path, cwds: &[PathBuf], files: usize) {
    let mut workspaces = Map::new();
    for cwd in cwds {
        let mut fmap = Map::new();
        for i in 0..files {
            fmap.insert(
                file_rel(i),
                json!({"sha256": hex64(i as u64 + 1), "size": 1000 + i as u64}),
            );
        }
        let key = cwd.canonicalize().unwrap().display().to_string();
        workspaces.insert(
            key,
            json!({
                "cwd": cwd.display().to_string(),
                "updated_at": 1_700_100_000.0,
                "files": fmap,
                "bench_extra": "keep-me",
            }),
        );
    }
    let payload = json!({"version": 1, "workspaces": workspaces});
    let mut content = serde_json::to_string_pretty(&payload).unwrap();
    content.push('\n');
    std::fs::write(path, content).unwrap();
}

/// `n` project bindings fixture in the pretty on-disk format.
fn projects_fixture(path: &Path, dirs: &[PathBuf]) {
    let mut projects = Map::new();
    for (i, dir) in dirs.iter().enumerate() {
        let key = dir.canonicalize().unwrap().display().to_string();
        projects.insert(
            key.clone(),
            json!({
                "path": key,
                "session_id": format!("muse-thread-{i:05}"),
                "title": format!("Bench project {i}"),
                "created_at": 1_700_000_000.0 + i as f64,
                "updated_at": 1_700_100_000.0 + i as f64,
            }),
        );
    }
    let payload = json!({"version": 1, "projects": projects});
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
    println!("STORE_R5_JSON {line}");
}

struct Timed {
    elapsed_ms: f64,
    write_bytes: Option<u64>,
}

fn time_iters(iters: usize, mut op: impl FnMut(usize) -> i64) -> (Timed, i64) {
    let wb0 = write_bytes_counter();
    let start = Instant::now();
    let mut checksum: i64 = 0;
    for i in 0..iters {
        checksum = checksum.wrapping_add(op(i));
    }
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let write_bytes = match (wb0, write_bytes_counter()) {
        (Some(a), Some(b)) => Some(b.saturating_sub(a)),
        _ => None,
    };
    (
        Timed {
            elapsed_ms,
            write_bytes,
        },
        checksum,
    )
}

#[test]
#[ignore = "release bench harness; run via scripts/10wh/store-r5.py"]
fn store_r5_bench() {
    let Ok(scenario) = std::env::var("MUSED_STORE_R5_SCENARIO") else {
        return;
    };
    let dir = PathBuf::from(std::env::var("MUSED_STORE_R5_DIR").expect("bench dir"));
    std::fs::create_dir_all(&dir).unwrap();

    // (workspaces, files per workspace) for workspace scenarios.
    let ws_shape = match scenario.as_str() {
        "typical-edit-1x100" | "typical-unchanged-1x100" => Some((1usize, 100usize, 200usize)),
        "extreme-edit-100x100" | "extreme-unchanged-100x100" => Some((100, 100, 300)),
        "extreme-store-get-100x100" => Some((100, 100, 300)),
        _ => None,
    };
    if let Some((n_ws, n_files, iters)) = ws_shape {
        let cwds: Vec<PathBuf> = (0..n_ws)
            .map(|w| {
                let cwd = dir.join(format!("ws-{w:03}"));
                std::fs::create_dir_all(&cwd).unwrap();
                cwd
            })
            .collect();
        let path = dir.join("workspaces.json");
        workspace_fixture(&path, &cwds, n_files);
        let fixture_bytes = std::fs::metadata(&path).unwrap().len();
        let store = WorkspaceStateStore::new(path.clone());
        let mut counter: u64 = 0;
        let mut run_op = |store: &WorkspaceStateStore, i: usize| -> i64 {
            match scenario.as_str() {
                "typical-edit-1x100" => {
                    counter += 1;
                    store
                        .update_file_hash(&cwds[0], &file_rel(0), &hex64(1_000_000 + counter), 4242)
                        .unwrap();
                    counter as i64
                }
                "typical-unchanged-1x100" => {
                    // Exactly the fixture hash/size for file 0.
                    store
                        .update_file_hash(&cwds[0], &file_rel(0), &hex64(1), 1000)
                        .unwrap();
                    1
                }
                "extreme-edit-100x100" => {
                    counter += 1;
                    let cwd = &cwds[i % n_ws];
                    store
                        .update_file_hash(
                            cwd,
                            &file_rel(i % n_files),
                            &hex64(2_000_000 + counter),
                            4242,
                        )
                        .unwrap();
                    counter as i64
                }
                "extreme-unchanged-100x100" => {
                    let f = i % n_files;
                    store
                        .update_file_hash(
                            &cwds[i % n_ws],
                            &file_rel(f),
                            &hex64(f as u64 + 1),
                            1000 + f as u64,
                        )
                        .unwrap();
                    1
                }
                "extreme-store-get-100x100" => {
                    let state = store.get(&cwds[i % n_ws]).unwrap();
                    let files = state["files"].as_object().unwrap();
                    assert_eq!(files.len(), n_files);
                    assert_eq!(state["bench_extra"], json!("keep-me"));
                    files.len() as i64
                }
                other => panic!("unknown workspace scenario {other}"),
            }
        };
        for i in 0..3 {
            run_op(&store, i);
        }
        // Flush boundary so steady size reflects the warmed store.
        let _ = store.get(&cwds[0]).unwrap();
        let steady_bytes = std::fs::metadata(&path).unwrap().len();
        let wb0 = write_bytes_counter();
        let (timed, mut checksum) = time_iters(iters, |i| run_op(&store, i));
        // Final read-your-writes check; for edit scenarios this is the
        // flush boundary and its cost is added to the timed section.
        let flush_start = Instant::now();
        let state = store.get(&cwds[0]).unwrap();
        let flush_ms = flush_start.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(state["files"].as_object().unwrap().len(), n_files);
        assert_eq!(state["bench_extra"], json!("keep-me"));
        if scenario == "typical-edit-1x100" {
            assert_eq!(
                state["files"][file_rel(0)]["sha256"],
                json!(hex64(1_000_000 + counter))
            );
        }
        if scenario.contains("unchanged") {
            assert_eq!(state["files"][file_rel(0)]["sha256"], json!(hex64(1)));
        }
        checksum = checksum.wrapping_add(state["files"].as_object().unwrap().len() as i64);
        // write_bytes includes the final flush, like the elapsed time.
        let write_bytes = match (wb0, write_bytes_counter()) {
            (Some(a), Some(b)) => Some(b.saturating_sub(a)),
            _ => timed.write_bytes,
        };
        // Whole-store shape must survive: every workspace, every file.
        let raw: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let workspaces = raw["workspaces"].as_object().unwrap();
        assert_eq!(workspaces.len(), n_ws);
        for entry in workspaces.values() {
            assert_eq!(entry["files"].as_object().unwrap().len(), n_files);
            assert_eq!(entry["bench_extra"], json!("keep-me"));
        }
        report(
            &scenario,
            iters,
            timed.elapsed_ms + flush_ms,
            fixture_bytes,
            steady_bytes,
            checksum,
            write_bytes,
        );
        return;
    }

    // (projects, iters) for project scenarios.
    let proj_shape = match scenario.as_str() {
        "typical-projects-entry-100" => Some((100usize, 1000usize)),
        "typical-projects-list-100" => Some((100, 200)),
        "typical-projects-bind-100" => Some((100, 200)),
        "extreme-projects-entry-10000" => Some((10_000, 1000)),
        "extreme-projects-list-10000" => Some((10_000, 50)),
        _ => None,
    };
    if let Some((n, iters)) = proj_shape {
        let dirs: Vec<PathBuf> = (0..n)
            .map(|i| {
                let d = dir.join(format!("proj-{i:05}"));
                std::fs::create_dir_all(&d).unwrap();
                d
            })
            .collect();
        let path = dir.join("projects.json");
        projects_fixture(&path, &dirs);
        let fixture_bytes = std::fs::metadata(&path).unwrap().len();
        let store = ProjectStore::new(path.clone());
        let run_op = |store: &ProjectStore, i: usize| -> i64 {
            match scenario.as_str() {
                "typical-projects-entry-100" | "extreme-projects-entry-10000" => {
                    let idx = (i * 37) % n;
                    let entry = store
                        .entry_for(&dirs[idx], true)
                        .unwrap()
                        .expect("bound project");
                    assert_eq!(entry.session_id, format!("muse-thread-{idx:05}"));
                    idx as i64
                }
                "typical-projects-list-100" | "extreme-projects-list-10000" => {
                    let all = store.list_projects().unwrap();
                    assert_eq!(all.len(), n);
                    all.len() as i64
                }
                "typical-projects-bind-100" => {
                    // Re-bind the identical session/title for one directory.
                    let entry = store
                        .bind(&dirs[0], "muse-thread-00000", Some("Bench project 0"))
                        .unwrap();
                    assert_eq!(entry.session_id, "muse-thread-00000");
                    assert_eq!(entry.title, "Bench project 0");
                    1
                }
                other => panic!("unknown projects scenario {other}"),
            }
        };
        for i in 0..3 {
            run_op(&store, i);
        }
        let steady_bytes = std::fs::metadata(&path).unwrap().len();
        let (timed, checksum) = time_iters(iters, |i| run_op(&store, i));
        assert_eq!(store.list_projects().unwrap().len(), n);
        report(
            &scenario,
            iters,
            timed.elapsed_ms,
            fixture_bytes,
            steady_bytes,
            checksum,
            timed.write_bytes,
        );
        return;
    }

    panic!("unknown scenario {scenario}");
}
