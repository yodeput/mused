#!/usr/bin/env python3
"""Interleaved before/after bench for delta coalescing + harvest gating.

Runs the ignored `delta_coalesce_bench` harness in
crates/mused-acp/tests/delta_coalesce.rs from two release test binaries
(before = base commit + harness, after = fix + harness) and compares:

  typical_100                  100 consecutive main text deltas
  extreme_10000_200_resources  10,000 tiny deltas, 200 resource-bearing
                               deltas interleaved (one every 50)

Fake stream/backend only: the fake stream returns every queued event
immediately, modelling a drain-available burst (events already split
into pending lines). Spaced deltas find nothing on the zero-timeout
poll and flush alone, exactly as before; that path is covered by the
non-ignored tests, not this bench. Downloads are counted no-ops (no disk IO). No live backend, account, or network is touched.

Asserts per scenario: update counts stable across reps on each side,
joined-text hash/length and resource count/hash identical across
sides, errors == 0. Reports median + range elapsed ms and speedup.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = ["typical_100", "extreme_10000_200_resources"]


def run_once(binary: str, scenario: str) -> dict:
    env = dict(os.environ)
    env["MUSED_DELTA_BENCH_SCENARIO"] = scenario
    proc = subprocess.run(
        [binary, "delta_coalesce_bench", "--ignored", "--exact", "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("DELTA_BENCH_JSON "):
            return json.loads(line[len("DELTA_BENCH_JSON "):])
    raise SystemExit(
        f"no DELTA_BENCH_JSON from {binary} {scenario} "
        f"(rc={proc.returncode})\n{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--reps", type=int, default=5)
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be >= 5")

    print(
        "fake stream/backend only; burst = drain-available events; "
        f"reps={args.reps} interleaved"
    )
    header = (
        f"{'scenario':<28} {'before ms median [range]':<34} "
        f"{'after ms median [range]':<34} {'speedup':<8} updates before->after"
    )
    print(header)
    for scenario in SCENARIOS:
        before, after = [], []
        for _ in range(args.reps):
            before.append(run_once(args.before_bin, scenario))
            after.append(run_once(args.after_bin, scenario))
        for side, rows in (("before", before), ("after", after)):
            counts = {(r["message_updates"], r["total_updates"]) for r in rows}
            if len(counts) != 1:
                raise SystemExit(f"{scenario} {side}: update counts unstable {counts}")
            if any(r["errors"] != 0 for r in rows):
                raise SystemExit(f"{scenario} {side}: errors != 0: {rows}")
        for key in ("text_hash", "text_len", "resources", "resource_hash", "tool_calls"):
            if before[0][key] != after[0][key]:
                raise SystemExit(
                    f"{scenario}: {key} differs before={before[0][key]} after={after[0][key]}"
                )
        b_ms = [r["elapsed_ms"] for r in before]
        a_ms = [r["elapsed_ms"] for r in after]
        b_med, a_med = statistics.median(b_ms), statistics.median(a_ms)
        print(
            f"{scenario:<28} "
            f"{b_med:8.2f} [{min(b_ms):.2f}..{max(b_ms):.2f}]{'':<12} "
            f"{a_med:8.2f} [{min(a_ms):.2f}..{max(a_ms):.2f}]{'':<12} "
            f"{b_med / a_med:6.2f}x  "
            f"{before[0]['message_updates']}->{after[0]['message_updates']} msg, "
            f"{before[0]['total_updates']}->{after[0]['total_updates']} total, "
            f"text {before[0]['text_len']}B #{before[0]['text_hash']}, "
            f"resources {before[0]['resources']}, errors 0"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
