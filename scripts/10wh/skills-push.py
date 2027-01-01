#!/usr/bin/env python3
"""Benchmark skills sync / push-cwd RPC latency, before vs after.

Build the ignored release bench harness (`skills_push_bench` test in
mused-core) before and after the change, copy both test binaries aside
(the harness uses only base-7beace0 public API, so the before binary is
built by copying `crates/mused-core/tests/skills_push_bench.rs` into a
base checkout), then run:

    skills-push.py --before-bin PATH --after-bin PATH [--reps 5]

Each scenario runs against a fake Noise gateway with a fixed 20 ms delay
per RPC during the measured phase; setup sync/push runs at zero delay.
Before/after reps interleave per scenario. Typical = 40 files
(unchanged and changed), extreme = 200 changed files.

Asserts: errors == 0, identical final tree hash before/after, stable RPC
counts across reps, after max in-flight <= 12, and unchanged skills
repeat sync <= 2 RPC after. Exits nonzero on any assertion failure.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "skills-typical-unchanged",
    "skills-typical-changed",
    "push-typical-unchanged",
    "push-typical-changed",
    "skills-extreme-200",
    "push-extreme-200",
]
MAX_CONCURRENCY = 12


def run_once(binary, scenario, tmp_root):
    env = dict(os.environ)
    env["MUSED_SKILLS_PUSH_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "skills_push_bench", "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("BENCH_JSON "):
            return json.loads(line[len("BENCH_JSON "):])
    raise RuntimeError(
        f"no BENCH_JSON from {binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def summarize(runs):
    ms = [r["ms"] for r in runs]
    return statistics.median(ms), min(ms), max(ms)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--only", choices=SCENARIOS)
    ap.add_argument("--tmp-root")
    args = ap.parse_args()
    if args.reps < 1:
        ap.error("--reps must be >= 1")

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="skills-push-bench-")
    os.makedirs(tmp_root, exist_ok=True)
    scenarios = [args.only] if args.only else SCENARIOS
    failures = []

    print(f"reps={args.reps} interleaved before/after, fake gateway 20ms/RPC")
    print(
        f"{'scenario':<26} {'before med [range] ms':<34} {'after med [range] ms':<34} "
        f"{'speedup':>8} {'rpc b->a':>10} {'maxconc a':>9}"
    )
    for scenario in scenarios:
        before, after = [], []
        for _ in range(args.reps):
            before.append(run_once(args.before_bin, scenario, tmp_root))
            after.append(run_once(args.after_bin, scenario, tmp_root))
        for label, runs in (("before", before), ("after", after)):
            if any(r["errors"] != 0 for r in runs):
                failures.append(f"{scenario} {label}: errors != 0: {runs}")
            if len({r["rpc"] for r in runs}) != 1:
                failures.append(f"{scenario} {label}: rpc not stable: {runs}")
            if len({r["tree_hash"] for r in runs}) != 1:
                failures.append(f"{scenario} {label}: tree hash not stable")
        if before[0]["tree_hash"] != after[0]["tree_hash"]:
            failures.append(f"{scenario}: final tree differs before/after")
        if max(r["max_in_flight"] for r in after) > MAX_CONCURRENCY:
            failures.append(f"{scenario}: after max_in_flight > {MAX_CONCURRENCY}")
        if scenario == "skills-typical-unchanged" and after[0]["rpc"] > 2:
            failures.append(
                f"{scenario}: after repeat sync rpc={after[0]['rpc']} > 2"
            )
        b_med, b_lo, b_hi = summarize(before)
        a_med, a_lo, a_hi = summarize(after)
        speedup = b_med / a_med if a_med > 0 else float("inf")
        print(
            f"{scenario:<26} {b_med:8.1f} [{b_lo:.1f}..{b_hi:.1f}]{'':<12} "
            f"{a_med:8.1f} [{a_lo:.1f}..{a_hi:.1f}]{'':<12} "
            f"{speedup:7.2f}x {before[0]['rpc']:>4}->{after[0]['rpc']:<5} "
            f"{max(r['max_in_flight'] for r in after):>9}"
        )

    if failures:
        print("\nFAILURES:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("all bench assertions passed (errors=0, trees identical)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
