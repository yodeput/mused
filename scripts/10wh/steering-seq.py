#!/usr/bin/env python3
"""Benchmark steering-cancel overlap + session-seq store coalescing.

Build the ignored release bench harness (`steering_seq_bench` test in
mused-acp, public agent API only so it compiles at base 3f0acb0) before
and after the change, copy both test binaries aside, verify their
sha256 differ, then run:

    steering-seq.py --before-bin PATH --after-bin PATH [--reps 5]
                    [--tmp-root DIR] [--only SUBSTRING]

What is faked, exactly (in the Rust harness):
  * A fake backend with scripted delays: `chat.cancel` is the steering
    cancel phase (100ms typical / 1000ms extreme), `chat.history` is
    the dispatch-prep phase (100ms proactive catch-up joined before
    dispatch). Event streams are scripted; the sessions store is a
    deterministic fixture (100 records typical / 10k extreme) in a
    fresh temp tree. No live backend, account, network, or real
    config/data is touched.
  * Store scenarios run one 20-tool-round turn: before, every round
    upserts the seq (rewriting + fsyncing the whole store) plus a
    preamble upsert; after, seq/preamble fields coalesce into one
    spawn_blocking upsert awaited before the prompt returns.

Scenarios: typical_steering, typical_store, extreme_steering,
extreme_store. Runs interleave before/after per rep (at least 5 reps).
The report gives median + range latency per side and fails on any
error, on output hashes differing between sides, or on backend call
counts differing between sides or across reps.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "typical_steering",
    "typical_store",
    "extreme_steering",
    "extreme_store",
]
TEST_NAME = "steering_seq_bench"
MARKER = "STEERING_SEQ_BENCH_JSON "


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario, tmp_root):
    env = dict(os.environ)
    env["MUSED_STEERING_SEQ_BENCH_SCENARIO"] = scenario
    if tmp_root:
        env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", TEST_NAME, "--nocapture",
         "--test-threads=1"],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        marker = line.find(MARKER)
        if marker >= 0:
            data = json.loads(line[marker + len(MARKER):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_ms(runs):
    values = sorted(run["elapsed_ms"] for run in runs)
    return f"{statistics.median(values):9.1f} [{values[0]:.1f}..{values[-1]:.1f}]"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--tmp-root")
    parser.add_argument("--only", help="substring filter on scenario names")
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be at least 5")
    if args.tmp_root:
        os.makedirs(args.tmp_root, exist_ok=True)
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))

    shas = {name: sha256_of(path) for name, path in sides}
    for name, sha in shas.items():
        print(f"{name} sha256 {sha}")
    if len(set(shas.values())) != len(shas):
        print("FAIL: before/after binary sha256 identical")
        return 1
    try:
        print(f"loadavg {' '.join(f'{v:.2f}' for v in os.getloadavg())}")
    except OSError:
        pass
    print(
        "fake phases: typical cancel 100ms + prep 100ms, store 100; "
        "extreme cancel 1000ms + prep 100ms, store 10k; "
        f"store turns 20 rounds; reps={args.reps} interleaved"
    )
    print(
        f"{'scenario':18} {'before ms median [range]':>28} "
        f"{'after ms median [range]':>28} {'speedup':>8} output"
    )

    failures = 0
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(run_once(binary, scenario, args.tmp_root))

        errors = sum(run["errors"] for runs in results.values() for run in runs)
        hashes = {run["output_hash"] for runs in results.values() for run in runs}
        # egress.approvals is a 1s-interval watcher poll; its count is
        # timing noise, not turn output, so it is excluded here.
        count_sets = {
            json.dumps(
                {k: v for k, v in run["counts"].items() if k != "egress.approvals"},
                sort_keys=True,
            )
            for runs in results.values()
            for run in runs
        }
        problems = []
        if errors:
            problems.append(f"errors={errors}")
        if len(hashes) != 1:
            problems.append(f"output hashes differ: {sorted(hashes)}")
        if len(count_sets) != 1:
            problems.append(f"call counts differ: {sorted(count_sets)}")
        if problems:
            failures += 1

        before = results["before"]
        before_median = statistics.median(run["elapsed_ms"] for run in before)
        if args.after_bin:
            after = results["after"]
            after_median = statistics.median(run["elapsed_ms"] for run in after)
            speedup = before_median / after_median if after_median else float("inf")
            line = (
                f"{scenario:18} {fmt_ms(before):>28} {fmt_ms(after):>28} "
                f"{speedup:7.2f}x {before[0]['output_hash']}"
            )
        else:
            line = (
                f"{scenario:18} {fmt_ms(before):>28} {'':>28} {'':>8} "
                f"{before[0]['output_hash']}"
            )
        print(line, flush=True)
        for problem in problems:
            print(f"  MISMATCH {scenario}: {problem}")

    if failures:
        print(f"FAIL: {failures} scenario(s) with mismatches")
        return 1
    print("OK: errors=0, output hashes and call counts identical across sides")
    return 0


if __name__ == "__main__":
    sys.exit(main())
