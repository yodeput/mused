#!/usr/bin/env python3
"""Benchmark parallel skills collect walk, before vs after.

The collect walk (`collect_skill_files` / `scan_current_skill_files`)
stat-walked every selected skill sequentially; after racily-clean
identity reuse it is the remaining local cost of an unchanged repeat
sync. The fix walks bounded-parallel (<= 8 workers, never nested):
across skills when many are selected, across directory frontiers
inside one skill otherwise, merging in exact serial order.

Harness: the ignored `skills_push_bench` test in mused-core, extended
with collect scenarios that use only public API present at base
8a51418, so the before binary is base + this bench commit and the
after binary adds the implementation. Fake Noise gateway only
(in-memory tree, zero RPC delay in the measured phase so the
concurrent manifest fetch cannot mask the local walk), temp skills
only. Setup sync + one aged repeat run unmeasured, so measured
repeats are steady-state identity reuse (no file reads, 1 manifest
RPC each). Typical = 40 skills x 8 files, 30 repeats averaged per
run (expect a negligible absolute change; reported honestly).
Extreme = 500 skills x 20 files, 10 repeats averaged.

Build both slim release test binaries and copy them aside:

    export CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r6-skillscollect
    export TMPDIR=/tmp
    export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_LTO=false
    export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 CARGO_INCREMENTAL=false
    flock /home/yodeput/.cache/mused-10wh/bench.lock \
        cargo test --release -p mused-core --features bench \
        --test skills_push_bench --no-run
    cp "$CARGO_TARGET_DIR/release/deps/skills_push_bench-<hash>" /tmp/after
    # repeat at the bench commit (before the fix) -> /tmp/before

Then run (reps >= 5, interleaved before/after per scenario):

    skills-collect.py --before-bin PATH --after-bin PATH [--reps 5]

Asserts: before/after binary sha256 differ, errors == 0,
uploaded == 0, rpc == 1 per repeat, and identical tree hash +
output hash before/after and across reps. Reports median [range]
ms per repeat sync and the speedup. Exits nonzero on failure.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "skills-collect-typical-unchanged",
    "skills-collect-extreme-unchanged",
]


def run_once(binary, scenario, tmp_root):
    env = dict(os.environ)
    env["MUSED_SKILLS_PUSH_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "skills_push_bench", "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=600,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("BENCH_JSON "):
            return json.loads(line[len("BENCH_JSON "):])
    raise RuntimeError(
        f"no BENCH_JSON from {binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def summarize(runs):
    ms = [r["ms"] for r in runs]
    return statistics.median(ms), min(ms), max(ms)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--only", choices=SCENARIOS, action="append")
    ap.add_argument("--tmp-root")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5 (interleaved median/range)")

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="skills-collect-bench-")
    os.makedirs(tmp_root, exist_ok=True)
    scenarios = args.only if args.only else SCENARIOS
    failures = []
    before_sha = sha256_of(args.before_bin)
    after_sha = sha256_of(args.after_bin)
    print(f"before sha256={before_sha}")
    print(f"after  sha256={after_sha}")
    print(f"loadavg {os.getloadavg()}")
    if before_sha == after_sha:
        print("FAILURES: before/after binary sha256 identical", file=sys.stderr)
        return 1

    print(f"reps={args.reps} interleaved before/after, fake gateway 0ms/RPC, unchanged repeat sync")
    print(
        f"{'scenario':<38} {'before med [range] ms':<34} {'after med [range] ms':<34} {'speedup':>8}"
    )
    for scenario in scenarios:
        before, after = [], []
        for _ in range(args.reps):
            before.append(run_once(args.before_bin, scenario, tmp_root))
            after.append(run_once(args.after_bin, scenario, tmp_root))
        for label, runs in (("before", before), ("after", after)):
            if any(r["errors"] != 0 for r in runs):
                failures.append(f"{scenario} {label}: errors != 0: {runs}")
            if any(r["uploaded"] != 0 for r in runs):
                failures.append(f"{scenario} {label}: uploaded != 0: {runs}")
            if any(r["rpc"] != 1 for r in runs):
                failures.append(f"{scenario} {label}: rpc != 1 per repeat: {runs}")
            if len({r["tree_hash"] for r in runs}) != 1:
                failures.append(f"{scenario} {label}: tree hash not stable")
            if len({r["output_hash"] for r in runs}) != 1:
                failures.append(f"{scenario} {label}: output hash not stable")
        if before[0]["tree_hash"] != after[0]["tree_hash"]:
            failures.append(f"{scenario}: final tree differs before/after")
        if before[0]["output_hash"] != after[0]["output_hash"]:
            failures.append(f"{scenario}: sync output differs before/after")
        b_med, b_lo, b_hi = summarize(before)
        a_med, a_lo, a_hi = summarize(after)
        speedup = b_med / a_med if a_med > 0 else float("inf")
        print(
            f"{scenario:<38} {b_med:8.2f} [{b_lo:.2f}..{b_hi:.2f}]{'':<12} "
            f"{a_med:8.2f} [{a_lo:.2f}..{a_hi:.2f}]{'':<12} {speedup:7.2f}x"
        )

    if failures:
        print("\nFAILURES:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("all bench assertions passed (errors=0, trees+outputs identical)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
