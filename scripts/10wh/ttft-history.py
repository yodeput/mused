#!/usr/bin/env python3
"""Benchmark turn-2 TTFT history calls (proactive + baseline + subscribe).

Build the ignored release bench harness (`ttft_history_bench` test in
mused-acp) before and after the change, copy both test binaries aside,
then run:

    ttft-history.py --before-bin PATH --after-bin PATH [--reps 5]
                    [--delay-ms 50] [--only SUBSTRING]

The harness file uses only the pre-fix public agent API, so it can be
copied onto the base commit to build the before binary.

What is faked, exactly:
  * A local counting fake backend in the Rust harness. `chat.history`,
    `chat.subscribe` and `chat.stream` each sleep `--delay-ms`
    (default 50ms); every call is counted by method and history limit.
    No live or installed backend, account, network, or real config/data
    is touched; each run uses a fresh temp tree.
  * Turn 1 ends at chat seq 100. Turn 2 has no proactive update pending,
    so prompt -> first agent message chunk is the live reply delta.

Scenarios:
  typical_turn2         History holds only the turn-1 reply.
                        Before: history25 + history10 + subscribe +
                        stream, all serial (4 x delay).
                        After: history25 overlapped with subscribe,
                        joined before stream; zero baseline history
                        (2 x delay).
  extreme_large_history History window is 25 events with 128 KiB bodies
                        (~3.2 MiB proactive window, ~1.3 MiB baseline
                        window), all at/below the tracked seq.

Runs interleave before/after per rep. The report gives median + range
latency per side, exact call counts (asserted identical across reps on
each side), and fails on any error or on the visible turn-2 text hash
differing between sides.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = ["typical_turn2", "extreme_large_history"]
TEST_NAME = "ttft_history_bench"
CALL_KEYS = [
    "history25",
    "history10",
    "history_other",
    "subscribe",
    "stream",
    "other_calls",
]


def run_once(binary, scenario, delay_ms):
    env = dict(os.environ)
    env["MUSED_TTFT_BENCH_SCENARIO"] = scenario
    env["MUSED_TTFT_BENCH_DELAY_MS"] = str(delay_ms)
    env.setdefault("TMPDIR", "/tmp")
    proc = subprocess.run(
        [binary, "--ignored", "--exact", TEST_NAME, "--nocapture",
         "--test-threads=1"],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("TTFT_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("TTFT_BENCH_JSON "):])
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


def fmt_calls(run):
    return " ".join(f"{key}={run[key]}" for key in CALL_KEYS)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--delay-ms", type=int, default=50)
    parser.add_argument("--only", help="substring filter on scenario names")
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be >= 5")

    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))

    failures = 0
    print(
        f"fake backend: {args.delay_ms}ms/call "
        "(chat.history/chat.subscribe/chat.stream), "
        "prompt->first update, turn 2"
    )
    for scenario in scenarios:
        runs = {name: [] for name, _ in sides}
        for _rep in range(args.reps):
            for name, binary in sides:
                runs[name].append(run_once(binary, scenario, args.delay_ms))
        print(f"\n{scenario} (reps={args.reps}, interleaved)")
        hashes = set()
        for name, _binary in sides:
            side_runs = runs[name]
            errors = sum(run["errors"] for run in side_runs)
            failures += errors
            call_sets = {tuple(run[key] for key in CALL_KEYS) for run in side_runs}
            if len(call_sets) != 1:
                failures += 1
                print(f"  {name}: call counts differ across reps: {call_sets}")
            hashes.update(run["text_hash"] for run in side_runs)
            print(
                f"  {name:6s} median [range] ms: {fmt_ms(side_runs)}  "
                f"calls: {fmt_calls(side_runs[0])}  errors={errors}"
            )
        if len(hashes) != 1:
            failures += 1
            print(f"  visible text hash differs: {hashes}")
        if len(sides) == 2:
            before = statistics.median(r["elapsed_ms"] for r in runs["before"])
            after = statistics.median(r["elapsed_ms"] for r in runs["after"])
            print(f"  speedup: {before / after:.2f}x ({before:.1f}ms -> {after:.1f}ms)")
    print(f"\nerrors={failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
