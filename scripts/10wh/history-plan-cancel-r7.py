#!/usr/bin/env python3
"""Benchmark R7 history-replay prefetch + plan dedupe + cancel registry.

Build the ignored release bench harness
(`history_plan_cancel_r7_bench` test in mused-acp, public agent API
only so it compiles at base ec917cb) before and after the change,
copy both test binaries aside, verify their sha256 differ, then run:

    history-plan-cancel-r7.py --before-bin PATH --after-bin PATH
                              [--reps 5] [--only SUBSTRING]

What is faked, exactly (in the Rust harness):
  * history: replay feed never downloads (disk index only), so the
    per-message lookup cost is faked with execute-only (unlistable)
    download buckets that every plain-leaf lookup stats through.
    20 assistant messages with distinct image links; typical 4k
    buckets, extreme 20k. Emitted chunk sequence hash must match.
  * plan: 500 main + 500 subagent plan updates, 90% exact duplicates,
    100 entries typical / 1000 extreme. Final plan state hash must
    match; emitted plan count is reported (dedupe lowers it).
  * cancel: steering slash preempts a stalled turn; fake chat.cancel
    sleeps 500ms typical / 2000ms extreme. Timed phase is the slash
    response; the harness proves next dispatch joins the pending
    cancel, delivery is exactly once, and shutdown drains a second.

Runs interleave before/after per rep (>= 5 reps), median + range.
Fails on any error, differing output hashes, differing backend call
counts (plan_emits excluded: dedupe changes it by design), or
identical before/after binary sha256.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "typical_history",
    "typical_plan",
    "typical_cancel",
    "extreme_history",
    "extreme_plan",
    "extreme_cancel",
]
TEST_NAME = "history_plan_cancel_r7_bench"
MARKER = "HISTORY_PLAN_CANCEL_R7_JSON "


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario):
    env = dict(os.environ)
    env["MUSED_HISTORY_PLAN_CANCEL_R7_SCENARIO"] = scenario
    env.setdefault("TMPDIR", "/tmp")
    proc = subprocess.run(
        [binary, "--ignored", "--exact", TEST_NAME, "--nocapture", "--test-threads=1"],
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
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
    parser.add_argument("--only", help="substring filter on scenario names")
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be at least 5")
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
        "fake phases: history 20 msgs x unlistable buckets 4k/20k; "
        "plan 500+500 updates 90% dup x 100/1000 entries; "
        f"cancel 500/2000ms; reps={args.reps} interleaved"
    )
    print(f"{'scenario':18} {'before ms median [range]':>28} {'after ms median [range]':>28} {'speedup':>8} output")

    failures = 0
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(run_once(binary, scenario))
        errors = sum(run["errors"] for runs in results.values() for run in runs)
        hashes = {run["output_hash"] for runs in results.values() for run in runs}
        count_sets = {
            json.dumps({k: v for k, v in run["counts"].items() if k != "plan_emits"}, sort_keys=True)
            for runs in results.values() for run in runs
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
            line = f"{scenario:18} {fmt_ms(before):>28} {fmt_ms(after):>28} {speedup:7.2f}x {before[0]['output_hash']}"
            plan_note = ""
            if "plan" in scenario:
                plan_note = f" plan_emits {before[0]['counts'].get('plan_emits')}->{after[0]['counts'].get('plan_emits')}"
            print(line + plan_note, flush=True)
        else:
            print(f"{scenario:18} {fmt_ms(before):>28} {'':>28} {'':>8} {before[0]['output_hash']}", flush=True)
        for problem in problems:
            print(f"  MISMATCH {scenario}: {problem}")
    if failures:
        print(f"FAIL: {failures} scenario(s) with mismatches")
        return 1
    print("OK: errors=0, output hashes and call counts identical across sides")
    return 0


if __name__ == "__main__":
    sys.exit(main())
