#!/usr/bin/env python3
"""Benchmark R7 grep regex cache + byte prefilter and read-path wins.

Build the ignored release bench harness (`grep_read_r7_bench` test in
mused-acp, public API only so it compiles at base ec917cb) before and
after the change, copy both test binaries aside, verify their sha256
differ, then run:

    grep-read-r7.py --before-bin PATH --after-bin PATH [--reps 5]
                    [--tmp-root DIR] [--only SUBSTRING]

Build (slim, under the bench lock, own target dir):
    flock /home/yodeput/.cache/mused-10wh/bench.lock -c '
      TMPDIR=/tmp CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r7-grepread \
      cargo test --release -p mused-acp --features bench \
        --test grep_read_r7_bench --no-run'

Scenarios (fixtures generated in-harness in a temp dir, creation
excluded, one warmup loop then one timed loop per invocation):
  grep_repeat_simple_typical   1k files x ~8KiB, literal absent,
                               10 repeat greps (full scan)
  grep_repeat_complex_extreme  1k files, complex regex matching
                               twice in first file, cap 1,
                               200 repeat greps (compile-bound)
  grep_invalid_utf8_extreme    1k files x ~8KiB invalid UTF-8,
                               literal absent, 10 repeat greps
  read_1kb_typical             1KiB file, 2000 full reads
  read_16mb_sliced_extreme     16MiB file, sliced read (hash +
                               newline drain), 10 reads

Before/after reps interleave per scenario (order alternates),
median + range reported. Fails if binary sha256 are identical, any
run errors, or checksums differ between sides. Fake/temp only; no
account, network, or real config/data is touched.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "grep_repeat_simple_typical",
    "grep_repeat_complex_extreme",
    "grep_invalid_utf8_extreme",
    "read_1kb_typical",
    "read_16mb_sliced_extreme",
]


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, scenario, tmp_root):
    env = dict(os.environ)
    env["MUSED_GREP_READ_R7_SCENARIO"] = scenario
    if tmp_root:
        env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "grep_read_r7_bench",
         "--nocapture", "--test-threads=1"],
        env=env, capture_output=True, text=True, timeout=600,
    )
    for line in proc.stdout.splitlines():
        idx = line.find("BENCH_JSON ")
        if idx >= 0:
            data = json.loads(line[idx + len("BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"no BENCH_JSON from {binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms"] for r in runs)
    return f"{statistics.median(ms):9.3f} [{ms[0]:.3f}..{ms[-1]:.3f}]"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--tmp-root")
    ap.add_argument("--only", help="substring filter on scenario names")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")
    if args.tmp_root:
        os.makedirs(args.tmp_root, exist_ok=True)

    before_sha = sha256_file(args.before_bin)
    after_sha = sha256_file(args.after_bin)
    print(f"before sha256 {before_sha}")
    print(f"after  sha256 {after_sha}")
    if before_sha == after_sha:
        print("FAIL: before/after binaries are identical")
        return 1
    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass

    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin), ("after", args.after_bin)]
    failures = 0
    print(f"{'scenario':32} {'before ms median [range]':>34} "
          f"{'after ms median [range]':>34} {'speedup':>8} checksum")
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for rep in range(args.reps):
            order = sides if rep % 2 == 0 else sides[::-1]
            for name, binary in order:
                results[name].append(run_once(binary, scenario, args.tmp_root))
        checksums = {r["checksum"] for runs in results.values() for r in runs}
        errors = sum(r["errors"] for runs in results.values() for r in runs)
        before_med = statistics.median(r["ms"] for r in results["before"])
        after_med = statistics.median(r["ms"] for r in results["after"])
        speedup = before_med / after_med if after_med > 0 else float("inf")
        ok = len(checksums) == 1 and errors == 0
        if not ok:
            failures += 1
        print(f"{scenario:32} {fmt_side(results['before']):>34} "
              f"{fmt_side(results['after']):>34} {speedup:7.2f}x "
              f"{sorted(checksums)} errors={errors} {'OK' if ok else 'FAIL'}")
    if failures:
        print(f"FAIL: {failures} scenario(s) with checksum/error mismatch")
        return 1
    print("OK: identical checksums, errors=0, sha differ")
    return 0


if __name__ == "__main__":
    sys.exit(main())
