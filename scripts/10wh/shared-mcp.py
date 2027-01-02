#!/usr/bin/env python3
"""Benchmark shared external MCP clients/catalogs across sessions.

Build the ignored release bench harness (`shared_mcp_bench` test in
mused-acp) before and after the change, copy both test binaries aside,
then run:

    shared-mcp.py --before-bin PATH --after-bin PATH [--reps 5]
                  [--sessions 10] [--tmp-root DIR] [--only SUBSTRING]

The harness uses only public agent API present before the change, so the
identical file builds the before binary (base + harness) and the after
binary.

What is faked, exactly:
  * A local fake backend in the Rust harness (`session.start`,
    `model.get`, `config.get` answered in-process). No live or installed
    backend, account, network, or real config/data is touched; each run
    uses a fresh temp tree for config/data/home/workspace.
  * Fake stdio MCP servers: the bench test binary re-invoked as the
    server, one tool each, with a fixed `tools/list` delay. Spawn,
    initialize, and tools/list counts come from per-process log files.

Scenarios (sequential `session_new` x `--sessions`, default 10, sessions
kept open; measured interval is the `session_new` loop only):
  typical  8 fake servers, 300ms discovery delay each. Before: every
           session cold-spawns and rediscovers all 8 (80 spawns).
           After: first session pays discovery, the rest reuse the
           shared clients/catalogs (8 spawns).
  extreme  1 fake server, 2000ms discovery delay. Before: 10 spawns and
           ~2s discovery per session. After: 1 spawn, discovery once.

Runs interleave before/after per rep. The report gives median + range
latency per side, exact spawn/initialize/list counts (asserted constant
across reps on each side), and fails on any error or on the `/tools`
catalog hash differing between sides.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = ["typical", "extreme"]
TEST_NAME = "shared_mcp_bench"
MARKER = "SHARED_MCP_BENCH_JSON "


def run_once(binary, scenario, sessions, tmp_root):
    env = dict(os.environ)
    env["MUSED_SHARED_MCP_BENCH_SCENARIO"] = scenario
    env["MUSED_SHARED_MCP_BENCH_SESSIONS"] = str(sessions)
    if tmp_root:
        env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", TEST_NAME, "--nocapture",
         "--test-threads=1"],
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


def constant(runs, key):
    values = {run[key] for run in runs}
    return values.pop() if len(values) == 1 else None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--sessions", type=int, default=10)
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
        f"fake stdio MCP servers + fake backend; {args.sessions} sequential "
        "session_new per run, sessions kept open"
    )
    print(
        f"{'scenario':10} {'before ms median [range]':>28} "
        f"{'after ms median [range]':>28} {'speedup':>8} "
        f"{'spawns b->a':>12} {'lists b->a':>11} catalog"
    )

    failures = 0
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(
                    run_once(binary, scenario, args.sessions, args.tmp_root)
                )

        errors = sum(run["errors"] for runs in results.values() for run in runs)
        catalog_hashes = {
            run["catalog_hash"] for runs in results.values() for run in runs
        }
        counts = {}
        for name, runs in results.items():
            counts[name] = {
                key: constant(runs, key)
                for key in ("spawns", "initializes", "lists")
            }
            if any(value is None for value in counts[name].values()):
                failures += 1
                print(f"FAIL {scenario} {name}: counts vary across reps: {counts[name]}")
        if errors:
            failures += 1
            print(f"FAIL {scenario}: {errors} errors")
        if len(catalog_hashes) != 1:
            failures += 1
            print(f"FAIL {scenario}: catalog hashes differ: {sorted(catalog_hashes)}")

        before_ms = fmt_ms(results["before"])
        if "after" in results:
            after_ms = fmt_ms(results["after"])
            speedup = statistics.median(
                [run["elapsed_ms"] for run in results["before"]]
            ) / statistics.median(
                [run["elapsed_ms"] for run in results["after"]]
            )
            spawns = f"{counts['before']['spawns']}->{counts['after']['spawns']}"
            lists = f"{counts['before']['lists']}->{counts['after']['lists']}"
        else:
            after_ms = "-"
            speedup = float("nan")
            spawns = str(counts["before"]["spawns"])
            lists = str(counts["before"]["lists"])
        catalog = next(iter(catalog_hashes)) if len(catalog_hashes) == 1 else "DIFFER"
        print(
            f"{scenario:10} {before_ms:>28} {after_ms:>28} "
            f"{speedup:7.2f}x {spawns:>12} {lists:>11} {catalog}"
        )

    if failures:
        print(f"{failures} failure(s)")
        return 1
    print("errors 0; catalog identical before/after")
    return 0


if __name__ == "__main__":
    sys.exit(main())
