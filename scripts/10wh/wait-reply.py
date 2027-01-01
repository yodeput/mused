#!/usr/bin/env python3
"""Benchmark wait_reply subscribe-wake vs 1.5s history polling.

Build the ignored release bench harness (`wait_reply_bench` test in
mused-core) before and after the change, copy both test binaries aside
(the harness uses only base public API, so the before binary builds in a
base checkout with just `crates/mused-core/tests/wait_reply.rs` copied
in), then run:

    wait-reply.py --before-bin PATH --after-bin PATH [--reps 5]

Each scenario runs against a fake Noise gateway (loopback only): the
reply completes at t=3s, poll interval 1.5s. `typical` is a small
history window; `large_history` is 50 events with ~200KB text each
(~9MB per history response). Before/after runs interleave per rep
(alternating order). Fails on any error, differing reply hash, or
unexpected history-call count (before: 3 polls; after: 1 collect).
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = ["typical", "large_history"]
EXPECTED_HISTORY = {"before": 3, "after": 1}


def run_one(binary, scenario, tmp_root):
    env = dict(os.environ)
    env["MUSED_WAIT_REPLY_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "wait_reply_bench", "--nocapture"],
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("WAIT_REPLY_BENCH_JSON "):
            return json.loads(line[len("WAIT_REPLY_BENCH_JSON "):])
    raise RuntimeError(
        f"no bench JSON from {binary} ({scenario}): rc={proc.returncode}\n"
        f"stdout={proc.stdout[-2000:]}\nstderr={proc.stderr[-2000:]}"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--tmp-root", default=None)
    parser.add_argument("--scenario", choices=SCENARIOS, default=None)
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be at least 5")
    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="wait-reply-bench-")
    os.makedirs(tmp_root, exist_ok=True)
    scenarios = [args.scenario] if args.scenario else SCENARIOS
    failures = []
    for scenario in scenarios:
        rows = {"before": [], "after": []}
        for rep in range(args.reps):
            order = ["before", "after"] if rep % 2 == 0 else ["after", "before"]
            for label in order:
                binary = args.before_bin if label == "before" else args.after_bin
                rows[label].append(run_one(binary, scenario, tmp_root))
        hashes = {row["hash"] for label in rows for row in rows[label]}
        if len(hashes) != 1:
            failures.append(f"{scenario}: reply hash differs {hashes}")
        for label in ("before", "after"):
            ms = [row["ms"] for row in rows[label]]
            history = [row["history"] for row in rows[label]]
            subscribe = [row["subscribe"] for row in rows[label]]
            errors = sum(row["errors"] for row in rows[label])
            if errors:
                failures.append(f"{scenario}/{label}: errors={errors}")
            if set(history) != {EXPECTED_HISTORY[label]}:
                failures.append(
                    f"{scenario}/{label}: history counts {history}, "
                    f"expected {EXPECTED_HISTORY[label]}"
                )
            print(
                f"{scenario} {label}: median {statistics.median(ms):.1f} ms "
                f"range {min(ms):.1f}-{max(ms):.1f} ms "
                f"history {history} subscribe {subscribe} errors {errors}"
            )
        before_med = statistics.median(row["ms"] for row in rows["before"])
        after_med = statistics.median(row["ms"] for row in rows["after"])
        print(
            f"{scenario}: speedup {before_med / after_med:.2f}x "
            f"(median {before_med:.1f} -> {after_med:.1f} ms, "
            f"history 3 -> 1)"
        )
    if failures:
        print("FAIL: " + "; ".join(failures), file=sys.stderr)
        return 1
    print("OK: identical reply hash, errors=0")
    return 0


if __name__ == "__main__":
    sys.exit(main())
