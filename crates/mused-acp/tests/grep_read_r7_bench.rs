//! Ignored release bench harness for R7 grep regex cache + byte
//! prefilter and read-path wins, driven by
//! scripts/10wh/grep-read-r7.py.
//!
//! Uses only public API present at base ec917cb
//! (`ConfinedWorkspaceFS::grep` / `read_file`) so the same file
//! builds the before binary (base + this harness) and the after
//! binary. Fixtures are generated deterministically in a temp dir
//! (creation excluded); one warmup loop, then one timed loop;
//! prints one `BENCH_JSON {...}` line with ms, errors, and an
//! FNV-1a checksum of every exact output in the loop.
//!
//! Scenarios (`MUSED_GREP_READ_R7_SCENARIO`):
//!   grep_repeat_simple_typical  1k files x ~8KiB, literal absent,
//!                               10 repeat greps (full scan)
//!   grep_repeat_complex_extreme 1k files, complex regex matching
//!                               twice in the first file, cap 1,
//!                               200 repeat greps (compile-bound)
//!   grep_invalid_utf8_extreme   1k files x ~8KiB invalid UTF-8,
//!                               literal absent, 10 repeat greps
//!   read_1kb_typical            1KiB file, 2000 full reads
//!   read_16mb_sliced_extreme    16MiB file, sliced read
//!                               (line 1, limit 10; hash + newline
//!                               drain over the remainder), 10 reads

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use mused_acp::local_fs::{ClientFsCaps, ConfinedWorkspaceFS};
use mused_acp::permissions::PermissionGate;
use mused_acp::sessions::AcpMode;
use serde_json::json;
use tempfile::TempDir;

fn fnv1a_update(mut hash: u64, data: &[u8]) -> u64 {
    for &b in data {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn line64(tag: &str, i: usize) -> String {
    let mut s = format!("{tag} {i:06} alpha beta gamma delta epsilon zeta eta theta");
    s.truncate(63);
    while s.len() < 63 {
        s.push('x');
    }
    s.push('\n');
    s
}

fn make_grep_tree(root: &Path, invalid_utf8: bool, complex_first: bool) {
    // 10 dirs x 100 files = 1000 files, ~8KiB each (128 x 64B lines).
    for d in 0..10 {
        let dir = root.join(format!("d{d:02}"));
        fs::create_dir_all(&dir).unwrap();
        for f in 0..100 {
            let mut content: Vec<u8> = Vec::with_capacity(8192);
            for i in 0..128 {
                if invalid_utf8 {
                    // Invalid sequences (no NUL, so not binary-skipped)
                    // interleaved with ASCII; literal pattern absent.
                    content.extend_from_slice(b"\xff\xfe\x80abc \xc3\x28 def \xe2\x82 ghi ");
                    content.extend_from_slice(line64("row", i).as_bytes());
                } else {
                    content.extend_from_slice(line64("row", i).as_bytes());
                }
            }
            if complex_first && d == 0 && f == 0 {
                content.extend_from_slice(b"Alpha 42-xyz tail\nBeta 1234-abc tail\n");
            }
            fs::write(dir.join(format!("f{f:03}.txt")), content).unwrap();
        }
    }
}

fn make_text_file(path: &Path, bytes: usize) {
    let mut content = String::with_capacity(bytes + 64);
    let mut i = 0usize;
    while content.len() < bytes {
        content.push_str(&line64("row", i));
        i += 1;
    }
    content.truncate(bytes);
    fs::write(path, content).unwrap();
}

#[tokio::test]
#[ignore = "release benchmark; run scripts/10wh/grep-read-r7.py"]
async fn grep_read_r7_bench() {
    let scenario = std::env::var("MUSED_GREP_READ_R7_SCENARIO")
        .unwrap_or_else(|_| "grep_repeat_simple_typical".to_string());
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().to_path_buf();
    match scenario.as_str() {
        "grep_repeat_simple_typical" => make_grep_tree(&root, false, false),
        "grep_repeat_complex_extreme" => make_grep_tree(&root, false, true),
        "grep_invalid_utf8_extreme" => make_grep_tree(&root, true, false),
        "read_1kb_typical" => make_text_file(&root.join("small.txt"), 1024),
        "read_16mb_sliced_extreme" => make_text_file(&root.join("big.txt"), 16 * 1024 * 1024),
        other => panic!("unknown scenario {other}"),
    }
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), None));
    let wfs = ConfinedWorkspaceFS::new(
        "bench",
        root,
        None,
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .expect("bench workspace");

    // One loop = `reps` identical calls; checksum covers every output.
    async fn run_loop(wfs: &ConfinedWorkspaceFS, scenario: &str) -> (u64, usize, usize) {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut errors = 0usize;
        let mut out_len = 0usize;
        let reps = match scenario {
            "grep_repeat_simple_typical" | "grep_invalid_utf8_extreme" => 10,
            "grep_repeat_complex_extreme" => 200,
            "read_1kb_typical" => 2000,
            "read_16mb_sliced_extreme" => 10,
            _ => unreachable!(),
        };
        for _ in 0..reps {
            let out = match scenario {
                "grep_repeat_simple_typical" | "grep_invalid_utf8_extreme" => {
                    wfs.grep("needle_absent_xyz", ".", None, false, true, 0, 100)
                        .await
                }
                "grep_repeat_complex_extreme" => {
                    wfs.grep(
                        r"(?i)(alpha|beta|gamma)\s+\d{2,4}-[a-z]{3,}(\s+\w+)*$",
                        ".",
                        None,
                        true,
                        true,
                        0,
                        1,
                    )
                    .await
                }
                "read_1kb_typical" => wfs.read_file("small.txt", None, None).await,
                "read_16mb_sliced_extreme" => wfs.read_file("big.txt", Some(1), Some(10)).await,
                _ => unreachable!(),
            };
            match out {
                Ok(text) => {
                    hash = fnv1a_update(hash, text.as_bytes());
                    out_len += text.len();
                }
                Err(e) => {
                    errors += 1;
                    hash = fnv1a_update(hash, e.to_string().as_bytes());
                }
            }
        }
        (hash, errors, out_len)
    }

    let warm = run_loop(&wfs, &scenario).await;
    let start = Instant::now();
    let timed = run_loop(&wfs, &scenario).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(warm, timed, "warmup/timed output diverged");
    println!(
        "BENCH_JSON {}",
        json!({"scenario": scenario, "ms": ms, "errors": timed.1,
               "checksum": format!("{:016x}", timed.0), "out_len": timed.2})
    );
}
