#!/usr/bin/env python3
"""Benchmark R7 gateway/auth/upload/reader/download wins, before vs after.

Wins under test:
 (a) cold-connect persist coalescing (one atomic write/fsync per connect
     instead of one per rotation leg + vm_id), config load read-only fast
     path (no file lock when node_id present)
 (b) upload chunk body prebuilt Vec + base64 encode_slice (no json! Value
     tree / String copies), byte-identical fs.write bodies
 (c) reader keepalive pinned sleep_until reset on message (no 15s timer
     recreated per frame)
 (d) download BufWriter 256KiB (sync_all kept), bytes first-chunk
     move + reserve

Build the ignored release bench harness (`gateway_r7_bench` test in
mused-core, public API only so it compiles at base ec917cb) before and
after the change, copy both test binaries aside, verify their sha256
differ, then run under the bench lock:

    export CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r7-gateway
    flock /home/yodeput/.cache/mused-10wh/bench.lock env TMPDIR=/tmp \
        CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
        CARGO_PROFILE_RELEASE_STRIP=false CARGO_INCREMENTAL=false \
        cargo test --release -p mused-core --features bench \
        --test gateway_r7_bench --no-run
    cp "$CARGO_TARGET_DIR/release/deps/gateway_r7_bench-<hash>" /tmp/.../after
    # before: same build at base ec917cb with only the harness commit applied

    gateway-r7.py --before-bin PATH --after-bin PATH [--reps 5] [--only SUB]

Fake gateway on 127.0.0.1 only (axum HTTP rotating hatch_sess on every leg +
Noise-XX WS), fresh temp config per run, no live probing. Scenarios are
typical + extreme, interleaved rep by rep. Asserts errors=0, identical
checksum before vs after, stable counts per side. Cold-connect scenarios
additionally run under strace (when available) and report fsync+fdatasync
syscall counts for the whole process (includes identical per-connect
save_auth_file setup, so the before/after delta is the persist delta) and
the distinct auth.json inodes observed at each HTTP leg.
"""

import argparse
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "cold_connect_rotation_typical",
    "cold_connect_rotation_extreme",
    "config_load_typical",
    "config_load_extreme",
    "upload_chunks_typical",
    "upload_chunks_extreme",
    "reader_frames_typical",
    "reader_frames_extreme",
    "download_file_4k_typical",
    "download_file_4k_extreme",
    "download_bytes_4k_typical",
    "download_bytes_4k_extreme",
]
COUNT_KEYS = ["auth", "session", "hatch", "ws", "fs_write", "frames_sent"]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def run_once(binary, scenario, tmp_root, use_strace):
    run_dir = tempfile.mkdtemp(prefix="gateway-r7-", dir=tmp_root)
    env = {k: v for k, v in os.environ.items() if not k.startswith("MUSED_")}
    env["TMPDIR"] = run_dir
    env["MUSED_GATEWAY_R7_SCENARIO"] = scenario
    cmd = [binary, "gateway_r7_bench", "--exact", "--ignored", "--nocapture"]
    strace_file = os.path.join(run_dir, "strace.log")
    if use_strace:
        cmd = [
            "strace", "-f", "-qq", "-e", "trace=fsync,fdatasync",
            "-o", strace_file,
        ] + cmd
    try:
        proc = subprocess.run(
            cmd, env=env, capture_output=True, text=True, timeout=600
        )
        fsyncs = None
        if use_strace and os.path.exists(strace_file):
            with open(strace_file) as f:
                fsyncs = sum(
                    1 for line in f if "fsync(" in line or "fdatasync(" in line
                )
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)
    for line in proc.stdout.splitlines():
        if line.startswith("GATEWAY_R7_BENCH_JSON "):
            result = json.loads(line[len("GATEWAY_R7_BENCH_JSON "):])
            result["fsyncs"] = fsyncs
            return result
    raise SystemExit(
        f"no bench JSON from {binary} scenario={scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def median_range(values):
    return statistics.median(values), min(values), max(values)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--tmp-root", default=None)
    parser.add_argument("--only", default=None, help="scenario substring filter")
    args = parser.parse_args()
    if args.reps < 5:
        raise SystemExit("--reps must be >= 5")

    before_sha = sha256(args.before_bin)
    after_sha = sha256(args.after_bin)
    print(f"before sha256 {before_sha}")
    print(f"after  sha256 {after_sha}")
    if before_sha == after_sha:
        raise SystemExit("FAIL: before/after binary sha256 identical")

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="gateway-r7-bench-")
    os.makedirs(tmp_root, exist_ok=True)
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    if not scenarios:
        raise SystemExit(f"no scenario matches {args.only!r}")
    have_strace = shutil.which("strace") is not None
    print(
        f"fake gateway 127.0.0.1 only; reps={args.reps} interleaved before/after; "
        f"strace={'yes' if have_strace else 'no'}"
    )
    failures = []
    for scenario in scenarios:
        use_strace = have_strace and scenario.startswith("cold_connect")
        runs = {"before": [], "after": []}
        for rep in range(args.reps):
            order = ["before", "after"] if rep % 2 == 0 else ["after", "before"]
            for side in order:
                binary = args.before_bin if side == "before" else args.after_bin
                runs[side].append(run_once(binary, scenario, tmp_root, use_strace))

        for side in ("before", "after"):
            errors = sum(r["errors"] for r in runs[side])
            if errors:
                failures.append(f"{scenario}/{side}: errors={errors}")
            checksums = {r["checksum"] for r in runs[side]}
            if len(checksums) != 1:
                failures.append(f"{scenario}/{side}: unstable checksum {checksums}")
            for key in COUNT_KEYS:
                values = {r[key] for r in runs[side]}
                if len(values) != 1:
                    failures.append(f"{scenario}/{side}: unstable {key} {values}")
        if runs["before"][0]["checksum"] != runs["after"][0]["checksum"]:
            failures.append(
                f"{scenario}: checksum differs "
                f"before={runs['before'][0]['checksum']} "
                f"after={runs['after'][0]['checksum']}"
            )
        for key in COUNT_KEYS:
            if runs["before"][0][key] != runs["after"][0][key]:
                failures.append(
                    f"{scenario}: {key} differs "
                    f"before={runs['before'][0][key]} after={runs['after'][0][key]}"
                )

        b_med, b_lo, b_hi = median_range([r["ms"] for r in runs["before"]])
        a_med, a_lo, a_hi = median_range([r["ms"] for r in runs["after"]])
        errors = sum(r["errors"] for r in runs["before"] + runs["after"])
        extra = ""
        if scenario.startswith("cold_connect"):
            b_inodes = runs["before"][0]["extra"]["distinct_inodes"]
            a_inodes = runs["after"][0]["extra"]["distinct_inodes"]
            extra = f" distinct_inodes {b_inodes}->{a_inodes}"
            if use_strace:
                b_fsync = {r["fsyncs"] for r in runs["before"]}
                a_fsync = {r["fsyncs"] for r in runs["after"]}
                extra += f" fsyncs {sorted(b_fsync)}->{sorted(a_fsync)}"
                if len(b_fsync) != 1 or len(a_fsync) != 1:
                    failures.append(f"{scenario}: unstable fsync counts")
                elif next(iter(a_fsync)) >= next(iter(b_fsync)):
                    failures.append(
                        f"{scenario}: fsyncs did not drop "
                        f"{b_fsync} -> {a_fsync}"
                    )
        print(
            f"{scenario:32s} before {b_med:9.2f}ms [{b_lo:.2f}..{b_hi:.2f}] "
            f"after {a_med:9.2f}ms [{a_lo:.2f}..{a_hi:.2f}] "
            f"speedup {b_med / a_med:5.2f}x errors={errors}{extra}"
        )

    if failures:
        print("FAIL:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("all scenarios: errors=0, identical checksums/counts, binary sha differ")
    return 0


if __name__ == "__main__":
    sys.exit(main())
