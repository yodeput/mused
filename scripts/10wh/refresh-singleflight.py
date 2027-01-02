#!/usr/bin/env python3
"""Benchmark model/config refresh single-flight and negative caching.

Build the ignored release bench harness (`refresh_singleflight_bench` test
in mused-acp) before and after the change, copy both test binaries aside,
then run:

    refresh-singleflight.py --before-bin PATH --after-bin PATH [--reps 5]
                            [--tmp-root DIR] [--delay-ms 500]
                            [--only SUBSTRING]

What is faked, exactly:
  * A local counting fake backend in the Rust harness. `model.get` and
    `config.get` each sleep `--delay-ms` (default 500ms) and then succeed
    (healthy scenarios) or fail (dead scenarios). Every refresh RPC is
    counted exactly. No live or installed backend, account, network, or
    real config/data is touched; each run uses a fresh temp tree.
  * The 500ms fake latency is a scaled stand-in for the production 30s
    backend timeout. `model.get` and `config.get` run joined in parallel,
    so one refresh round costs one delay here and up to 30s in
    production. Round counts are the primary metric; wall latency shows
    the same rounds serialized where the caller waits for each one.

Scenarios:
  concurrent4_healthy   Typical: 4 concurrent session/new, healthy RPCs.
                        Before: 4 rounds (8 RPCs) in parallel, so wall
                        latency is ~one delay on both sides; after: one
                        shared round (2 RPCs). Load win, latency no-win.
  concurrent32_healthy  32 concurrent session/new, healthy 500ms RPCs.
                        Before: every caller starts its own round
                        (64 refresh RPCs). After: one shared round (2).
  healthy_new           One healthy session/new. One round on both sides;
                        the no-regression check.
  healthy_new_initial2  Healthy session/new with two initial config
                        options. One round on both sides (success TTL).
  dead_load             session/load against a dead backend. Before:
                        replay refresh + options-build refresh = 2
                        rounds. After: 1 round, stale defaults.
  dead_new_initial2     Dead session/new with two initial config options.
                        Before: one round per option build plus the
                        final build = 3 rounds. After: 1 round.
  dead_reload           /reload prompt latency only (setup dead session/new
                        excluded) against a dead backend with a fresh
                        negative cache. Blocking semantics pay one round
                        inside /reload; deferred semantics return at once,
                        force the same round in the background, and emit one
                        config-option update when it lands (notification
                        counts differ by design here; options and RPC totals
                        must still match, stale defaults served).

Runs interleave before/after per rep. The report gives median + range
latency per side, exact refresh RPC counts (asserted identical across
reps on each side), and fails on any error, on config-options hashes
differing between sides, or on config-option notification count/final
state differing between sides.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "concurrent32_healthy",
    "concurrent4_healthy",
    "healthy_new",
    "healthy_new_initial2",
    "dead_load",
    "dead_new_initial2",
    "dead_reload",
]
TEST_NAME = "refresh_singleflight_bench"


def run_once(binary, scenario, delay_ms, tmp_root):
    env = dict(os.environ)
    env["MUSED_REFRESH_BENCH_SCENARIO"] = scenario
    env["MUSED_REFRESH_BENCH_DELAY_MS"] = str(delay_ms)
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
        marker = line.find("REFRESH_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("REFRESH_BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_ms(runs):
    values = sorted(run["elapsed_ms"] for run in runs)
    return (
        f"{statistics.median(values):9.1f} "
        f"[{values[0]:.1f}..{values[-1]:.1f}]"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--delay-ms", type=int, default=500)
    parser.add_argument("--tmp-root")
    parser.add_argument("--only", help="substring filter on scenario names")
    args = parser.parse_args()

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
        f"fake refresh RPC delay {args.delay_ms}ms "
        "(scaled stand-in for the 30s production backend timeout; "
        "one round = one delay)"
    )
    header = (
        f"{'scenario':24} {'before ms median [range]':>28} "
        f"{'after ms median [range]':>28} {'rpc before->after':>18} "
        f"{'rounds':>12} options"
    )
    print(header)

    failures = 0
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(
                    run_once(binary, scenario, args.delay_ms, args.tmp_root)
                )

        errors = sum(run["errors"] for runs in results.values() for run in runs)
        option_hashes = {
            run["options_hash"] for runs in results.values() for run in runs
        }
        notification_counts = {
            run["notification_count"] for runs in results.values() for run in runs
        }
        final_notification_hashes = {
            run["final_notification_hash"]
            for runs in results.values()
            for run in runs
        }
        rpc_counts = {
            name: {run["refresh_rpc"] for run in runs}
            for name, runs in results.items()
        }
        problems = []
        if errors:
            problems.append(f"errors={errors}")
        if len(option_hashes) != 1:
            problems.append(f"options hashes differ: {sorted(option_hashes)}")
        if scenario == "dead_reload":
            # Deferred /reload emits one config-option update when the forced
            # round lands; blocking /reload emits none. That difference is
            # the point of the scenario, but the after side must emit it.
            if args.after_bin:
                after_counts = {run["notification_count"] for run in results["after"]}
                if after_counts != {1}:
                    problems.append(
                        f"dead_reload after notification counts {sorted(after_counts)} != [1]"
                    )
        else:
            if len(notification_counts) != 1:
                problems.append(
                    f"notification counts differ: {sorted(notification_counts)}"
                )
            if len(final_notification_hashes) != 1:
                problems.append("final notification hashes differ")
        for name, counts in rpc_counts.items():
            if len(counts) != 1:
                problems.append(f"{name} rpc counts vary across reps: {sorted(counts)}")
        if problems:
            failures += 1

        before = results["before"]
        before_rpc = before[0]["refresh_rpc"]
        if args.after_bin:
            after = results["after"]
            after_rpc = after[0]["refresh_rpc"]
            line = (
                f"{scenario:24} {fmt_ms(before):>28} {fmt_ms(after):>28} "
                f"{before_rpc:>8}->{after_rpc:<8} "
                f"{before_rpc / 2:g}->{after_rpc / 2:g} "
                f"{before[0]['options_hash']}"
            )
        else:
            line = (
                f"{scenario:24} {fmt_ms(before):>28} {'':>28} "
                f"{before_rpc:>8} {'':>9} {before_rpc / 2:g} "
                f"{before[0]['options_hash']}"
            )
        print(line)
        for problem in problems:
            print(f"  MISMATCH {scenario}: {problem}")

    if failures:
        print(f"FAIL: {failures} scenario(s) with mismatches")
        return 1
    print("OK: errors=0, options identical across sides (dead_reload notifications differ by design)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
