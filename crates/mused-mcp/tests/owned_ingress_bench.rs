//! Ignored release bench harness for owned/single-pass MCP ingress and
//! the stdio writer, driven by scripts/10wh/owned-ingress.py.
//!
//! Uses only public API present at base 3f0acb0 (`serve_stdio_io`,
//! `McpToolRegistry`, `MuseClient::new`) so the same file builds the
//! "before" binary in a base checkout and the "after" binary here.
//! Scenarios (env `MUSED_OWNED_BENCH_SCENARIO`):
//! - `typical_small`: 3000 pipelined `ping` lines.
//! - `typical_tools_list`: 200 pipelined `tools/list` lines.
//! - `extreme_1mb_attachment`: 40 pipelined `tools/call`
//!   `muse_project_list` lines whose `arguments` carry a 1 MiB string
//!   (the local tool ignores it; ingress parse/move is measured).
//! - `extreme_1mb_result`: 40 pipelined `tools/call`
//!   `muse_project_list` lines against a projects file whose single
//!   entry title is 1 MiB, so each result payload is ~1 MiB and the
//!   wire line carries it twice (content text + structuredContent).
//!
//! Every request in a scenario uses the same id, so response lines are
//! byte-identical and concurrent dispatch order cannot change the
//! checksum. One warmup run, then one timed run; prints one
//! `OWNED_BENCH_JSON {...}` line with elapsed ms, an FNV-1a checksum
//! of the exact output bytes, byte/line counts, and an error count.
//! Fixture/input construction is excluded from the timing. No network
//! or real config/data is touched: all paths live in a temp dir.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use mused_core::{EnvMap, MuseClient};
use mused_mcp::{serve_stdio_io, McpToolRegistry};
use tokio::io::{AsyncWrite, BufReader};

const MIB: usize = 1024 * 1024;

#[derive(Default)]
struct SinkState {
    hash: u64,
    bytes: u64,
    lines: u64,
    bad_lines: u64,
    at_line_start: bool,
    line_prefix: Vec<u8>,
}

impl SinkState {
    fn new() -> Self {
        Self {
            hash: 0xcbf2_9ce4_8422_2325,
            at_line_start: true,
            ..Self::default()
        }
    }

    fn ingest(&mut self, data: &[u8]) {
        for &byte in data {
            self.hash ^= u64::from(byte);
            self.hash = self.hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.bytes += data.len() as u64;
        // Validate every line starts with the JSON-RPC envelope prefix.
        let mut rest = data;
        loop {
            if self.at_line_start {
                let take = rest.len().min(11 - self.line_prefix.len().min(11));
                self.line_prefix.extend_from_slice(&rest[..take]);
                rest = &rest[take..];
                if self.line_prefix.len() == 11 {
                    if self.line_prefix != b"{\"jsonrpc\":" {
                        self.bad_lines += 1;
                    }
                    self.line_prefix.clear();
                    self.at_line_start = false;
                }
                if rest.is_empty() {
                    break;
                }
            }
            match rest.iter().position(|&b| b == b'\n') {
                Some(pos) => {
                    self.lines += 1;
                    self.at_line_start = true;
                    rest = &rest[pos + 1..];
                    if rest.is_empty() {
                        break;
                    }
                }
                None => break,
            }
        }
    }
}

struct ChecksumWriter(Arc<Mutex<SinkState>>);

impl AsyncWrite for ChecksumWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.lock().unwrap().ingest(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn scenario_input(scenario: &str) -> (Vec<u8>, u64) {
    let (line, count): (String, u64) = match scenario {
        "typical_small" => ("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}".into(), 3000),
        "typical_tools_list" => (
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\"}".into(),
            200,
        ),
        "extreme_1mb_attachment" => (
            format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{{\"name\":\"muse_project_list\",\"arguments\":{{\"attachment\":\"{}\"}}}}}}",
                "A".repeat(MIB)
            ),
            40,
        ),
        "extreme_1mb_result" => (
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"muse_project_list\",\"arguments\":{}}}"
                .into(),
            40,
        ),
        other => panic!("unknown bench scenario {other}"),
    };
    let mut input = Vec::with_capacity((line.len() + 1) * count as usize);
    for _ in 0..count {
        input.extend_from_slice(line.as_bytes());
        input.push(b'\n');
    }
    (input, count)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark; run scripts/10wh/owned-ingress.py"]
async fn owned_ingress_bench() {
    let Ok(scenario) = std::env::var("MUSED_OWNED_BENCH_SCENARIO") else {
        return;
    };
    let root: PathBuf = std::env::temp_dir().join(format!(
        "mused-owned-bench-{}-{}",
        std::process::id(),
        scenario
    ));
    let _ = fs::remove_dir_all(&root);
    let config = root.join("config");
    let account = config.join("accounts").join("default");
    let cwd = root.join("work");
    let dl = root.join("downloads");
    fs::create_dir_all(&account).unwrap();
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&dl).unwrap();
    if scenario == "extreme_1mb_result" {
        let title = "T".repeat(MIB);
        let projects = format!(
            "{{\"version\":1,\"projects\":{{\"/bench\":{{\"path\":\"/bench\",\"session_id\":\"bench\",\"title\":\"{title}\",\"created_at\":1.0,\"updated_at\":1.0}}}}}}"
        );
        fs::write(account.join("projects.json"), projects).unwrap();
    }

    let mut env: EnvMap = BTreeMap::new();
    env.insert("MUSED_CONFIG_DIR".to_string(), config.display().to_string());
    env.insert("MUSED_DOWNLOAD_DIR".to_string(), dl.display().to_string());
    env.insert("HOME".to_string(), root.display().to_string());
    let client = Arc::new(MuseClient::new(Some(env), false, Duration::from_secs(5)));
    let registry = Arc::new(McpToolRegistry::new(client, cwd, dl, false, false));
    let (input, expected_lines) = scenario_input(&scenario);

    let run = |input: Vec<u8>| {
        let registry = Arc::clone(&registry);
        async move {
            let state = Arc::new(Mutex::new(SinkState::new()));
            let writer = ChecksumWriter(Arc::clone(&state));
            let reader = BufReader::new(io::Cursor::new(input));
            let result = serve_stdio_io(registry, reader, writer).await;
            let state = state.lock().unwrap();
            (
                result,
                state.hash,
                state.bytes,
                state.lines,
                state.bad_lines,
            )
        }
    };

    // Warmup (untimed), then the timed run on identical input.
    let _ = run(input.clone()).await;
    let start = Instant::now();
    let (result, hash, bytes, lines, bad_lines) = run(input).await;
    let ms = start.elapsed().as_secs_f64() * 1000.0;
    let mut errors = bad_lines;
    if result.is_err() || lines != expected_lines {
        errors += 1;
    }
    println!(
        "OWNED_BENCH_JSON {{\"scenario\":\"{scenario}\",\"ms\":{ms:.3},\"checksum\":\"{hash:016x}\",\"bytes\":{bytes},\"lines\":{lines},\"errors\":{errors}}}"
    );
    let _ = fs::remove_dir_all(&root);
}
