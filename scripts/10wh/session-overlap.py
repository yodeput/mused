#!/usr/bin/env python3
"""Benchmark session lifecycle phase overlap (new/load).

Build the ignored release bench harness (`session_overlap_bench` test in
mused-acp) before and after the change, copy both test binaries aside,
verify their sha256 differ, then run:

    session-overlap.py --before-bin PATH --after-bin PATH [--reps 5]
                       [--tmp-root DIR] [--phase-ms 100]
                       [--extreme-discovery-ms 1000] [--only SUBSTRING]

What is faked, exactly:
  * A local fake backend and a local fake HTTP MCP server in the Rust
    harness. Each independent phase sleeps `--phase-ms` (default 100ms):
    `session.start`, MCP `tools/list` discovery, the model/config
    refresh round (`model.get` joined with `config.get`, so one phase),
    and `chat.history`. The skill-catalog scan runs against a one-skill
    temp workspace. No live or installed backend, account, network, or
    real config/data is touched; each run uses a fresh temp tree.
  * Serial phase sums are the model: typical new pays
    start+discovery+refresh, typical load pays
    discovery+max(history,refresh). Overlapped, both are bounded by
    the slowest single phase.

Scenarios:
  typical_new   session/new, every phase 100ms. Before ~300ms, after ~100ms.
  typical_load  session/load with replay, every phase 100ms.
                Before ~200ms, after ~100ms.
  extreme_new   session/new, discovery 1000ms, other phases 100ms.
                Before ~1200ms, after ~1000ms (bounded by discovery).
  extreme_load  session/load, discovery 1000ms, other phases 100ms.
                Before ~1100ms, after ~1000ms.

Runs interleave before/after per rep (at least 5 reps). The report gives
median + range latency per side and fails on any error, on config-options
or sink-update hashes differing between sides, or on per-method call
counts differing between sides or across reps.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = ["typical_new", "typical_load", "extreme_new", "extreme_load"]
TEST_NAME = "session_overlap_bench"


def run_once(binary, scenario, phase_ms, extreme_discovery_ms, tmp_root):
    env = dict(os.environ)
    env["MUSED_SESSION_OVERLAP_BENCH_SCENARIO"] = scenario
    env["MUSED_SESSION_OVERLAP_BENCH_PHASE_MS"] = str(phase_ms)
    env["MUSED_SESSION_OVERLAP_BENCH_EXTREME_DISCOVERY_MS"] = str(
        extreme_discovery_ms
    )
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
        marker = line.find("SESSION_OVERLAP_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("SESSION_OVERLAP_BENCH_JSON "):])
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
    parser.add_argument("--phase-ms", type=int, default=100)
    parser.add_argument("--extreme-discovery-ms", type=int, default=1000)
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

    try:
        print(f"loadavg {' '.join(f'{v:.2f}' for v in os.getloadavg())}")
    except OSError:
        pass
    print(
        f"fake phases {args.phase_ms}ms each (start, discovery, refresh "
        f"round, history); extreme discovery {args.extreme_discovery_ms}ms; "
        f"reps={args.reps} interleaved"
    )
    print(
        f"{'scenario':16} {'before ms median [range]':>28} "
        f"{'after ms median [range]':>28} {'speedup':>8} options/updates"
    )

    failures = 0
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(
                    run_once(
                        binary,
                        scenario,
                        args.phase_ms,
                        args.extreme_discovery_ms,
                        args.tmp_root,
                    )
                )

        errors = sum(run["errors"] for runs in results.values() for run in runs)
        option_hashes = {
            run["options_hash"] for runs in results.values() for run in runs
        }
        update_hashes = {
            run["updates_hash"] for runs in results.values() for run in runs
        }
        count_sets = {
            json.dumps(run["counts"], sort_keys=True)
            for runs in results.values()
            for run in runs
        }
        problems = []
        if errors:
            problems.append(f"errors={errors}")
        if len(option_hashes) != 1:
            problems.append(f"options hashes differ: {sorted(option_hashes)}")
        if len(update_hashes) != 1:
            problems.append(f"updates hashes differ: {sorted(update_hashes)}")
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
                f"{scenario:16} {fmt_ms(before):>28} {fmt_ms(after):>28} "
                f"{speedup:7.2f}x "
                f"{before[0]['options_hash']}/{before[0]['updates_hash']}"
            )
        else:
            line = (
                f"{scenario:16} {fmt_ms(before):>28} {'':>28} {'':>8} "
                f"{before[0]['options_hash']}/{before[0]['updates_hash']}"
            )
        print(line)
        for problem in problems:
            print(f"  MISMATCH {scenario}: {problem}")

    if failures:
        print(f"FAIL: {failures} scenario(s) with mismatches")
        return 1
    print(
        "OK: errors=0, options/updates hashes and call counts identical "
        "across sides"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
