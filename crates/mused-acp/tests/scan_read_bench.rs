//! Ignored bench harness for `workspace.read_file` full-file hashing,
//! driven by `scripts/10wh/scan-media.py`.
//!
//! Uses only public API present at base 3f0acb0
//! (`ConfinedWorkspaceFS::read_file`) so the same file builds the
//! "before" binary in a base checkout and the "after" binary here.
//!
//! Scenarios (`MUSED_SCAN_READ_BENCH_SCENARIO`):
//!   typical-read      (2 MiB text file)
//!   extreme-16mib-read (16 MiB text file, at the full-hash cap)
//! One warmup read, then one timed read; prints one
//! `BENCH_JSON {...}` line with a checksum of the exact output.

use std::fs;
use std::sync::Arc;
use std::time::Instant;

use mused_acp::local_fs::{ClientFsCaps, ConfinedWorkspaceFS};
use mused_acp::permissions::PermissionGate;
use mused_acp::sessions::AcpMode;
use serde_json::json;
use tempfile::TempDir;

fn text_fixture(bytes: usize) -> String {
    let line = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abc\n";
    let mut out = String::with_capacity(bytes + line.len());
    while out.len() < bytes {
        out.push_str(line);
    }
    out.truncate(bytes);
    out
}

fn fnv1a(data: &[u8]) -> String {
    let mut hash: u64 = 0xcbf29ce484222325;
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/scan-media.py"]
async fn scan_read_bench() {
    let scenario = std::env::var("MUSED_SCAN_READ_BENCH_SCENARIO")
        .unwrap_or_else(|_| "typical-read".to_string());
    let bytes = match scenario.as_str() {
        "typical-read" => 2 * 1024 * 1024,
        "extreme-16mib-read" => 16 * 1024 * 1024,
        other => panic!("unknown scenario {other}"),
    };
    let tmp = TempDir::new().unwrap();
    fs::write(tmp.path().join("big.txt"), text_fixture(bytes)).unwrap();
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), None));
    let wfs = ConfinedWorkspaceFS::new(
        "bench",
        tmp.path().to_path_buf(),
        None,
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();
    let warm = wfs.read_file("big.txt", None, None).await.unwrap();
    let start = Instant::now();
    let out = wfs.read_file("big.txt", None, None).await.unwrap();
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(warm, out);
    println!(
        "BENCH_JSON {}",
        json!({"scenario": scenario, "ms": ms, "errors": 0,
               "checksum": fnv1a(out.as_bytes()), "out_len": out.len()})
    );
}
