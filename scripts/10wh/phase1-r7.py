#!/usr/bin/env python3
"""Benchmark the R7 bridged Phase1 safe subset before vs after.

Wins: parallel pre-resolve/precompute of title/kind/locations with
sequential ToolCallStart emit + permission in original order (execution
is never pipelined past pending dialogs), permission peek-before-build
(auto/remembered decisions skip PermissionRequest construction and its
clones), and resolve_call prefix checks without format!, one tool-index
lock snapshot, and Arc annotations instead of a Value clone.

Build the ignored release bench harness (`phase1_r7_bench` test in
mused-acp, `--features bench`; public API only so it compiles at base
ec917cb) before and after the change, copy both test binaries aside,
verify their sha256 differ, then run under the bench lock:

    flock /home/yodeput/.cache/mused-10wh/bench.lock -c \
      'TMPDIR=/tmp python3 scripts/10wh/phase1-r7.py \
         --before-bin PATH --after-bin PATH [--reps 7] [--only SUBSTRING]'

Scenarios: full-auto batches of 20 (typical) and 100 (extreme)
mutating/unknown calls, ask-mode with an allow_once dialog per call
(dialog order + permission params bytes are hashed in arrival order),
and ask-mode remembered allow_always. Phase1 ms/batch is last
ToolCallStart arrival minus batch handoff, median over batches in the
harness; this script interleaves before/after rep by rep (>= 5 reps,
alternating order), reports median + range and speedup, and fails if
any run errors, checksums differ, or binary hashes match.
Fake/temp only; no account, network, or real config is touched.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "fullauto-typical-20",
    "fullauto-extreme-100",
    "ask-dialog-20",
    "ask-remembered-20",
]


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, scenario):
    env = dict(os.environ)
    env["MUSED_PHASE1_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = "/tmp"
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "phase1_r7_bench",
         "--nocapture", "--test-threads=1"],
        env=env, capture_output=True, text=True, timeout=600,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("PHASE1_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("PHASE1_BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms_per_op"] for r in runs)
    return f"{statistics.median(ms):9.4f} [{ms[0]:.4f}..{ms[-1]:.4f}]"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=7)
    ap.add_argument("--only", help="substring filter on scenario names")
    args = ap.parse_args()
    if args.reps < 5:
        print("FAIL: --reps must be >= 5")
        return 1
    before_sha = sha256_of(args.before_bin)
    print(f"before sha256 {before_sha}")
    if args.after_bin:
        after_sha = sha256_of(args.after_bin)
        print(f"after  sha256 {after_sha}")
        if after_sha == before_sha:
            print("FAIL: before/after binary sha256 are identical")
            return 1
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))
    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass
    failures = 0
    print(f"{'scenario':24} {'batches':>7} {'before phase1 ms/batch median [range]':>38} "
          f"{'after phase1 ms/batch median [range]':>38} {'speedup':>8} counts")
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for rep in range(args.reps):
            ordered = sides if rep % 2 == 0 else list(reversed(sides))
            for name, binary in ordered:
                results[name].append(run_once(binary, scenario))
        checksums = {r["checksum"] for runs in results.values() for r in runs}
        errors = sum(r["errors"] for runs in results.values() for r in runs)
        if len(checksums) != 1 or errors:
            failures += 1
            print(f"MISMATCH {scenario}: checksums={checksums} errors={errors}")
        before = results["before"]
        line = f"{scenario:24} {before[0]['iters']:>7} {fmt_side(before):>38}"
        if args.after_bin:
            after = results["after"]
            speedup = (statistics.median([r['ms_per_op'] for r in before]) /
                       statistics.median([r['ms_per_op'] for r in after]))
            line += f" {fmt_side(after):>38} {speedup:7.2f}x"
        line += f" {json.dumps(before[0]['counts'], sort_keys=True)}"
        print(line, flush=True)
    if failures:
        print(f"FAIL: {failures} scenario(s) with checksum/error mismatch")
        return 1
    print("OK: identical checksums, 0 errors, sha256 differ" if args.after_bin
          else "OK: identical checksums, 0 errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())
