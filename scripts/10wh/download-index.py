#!/usr/bin/env python3
"""Benchmark per-replay download index + Arc tool catalog, before vs after.

Build the ignored release bench harness (`download_index_bench` test in
mused-acp) before and after the change, copy both test binaries aside
(the harness uses only base-commit public API, so the before binary is
built by copying `crates/mused-acp/tests/download_index_bench.rs` into a
base checkout), then run:

    download-index.py --before-bin PATH --after-bin PATH [--reps 5]
                      [--only SCENARIO] [--tmp-root DIR]

Scenarios: typical-30d-x20 = history replay of 20 resources over 30
day buckets; extreme-1095d-x50-missing = 50 missing resources over
1095 day buckets; catalog-200-tools = repeat fresh-bridge attach +
discover + get_tools against a pooled fake 200-tool server plus
builtin workspace/desktop catalogs. Before/after reps interleave per
scenario. The report gives median + range ms/op per side and the
speedup, and fails if any run errors or the rendered-output checksums
differ. Fake/temp fixtures only; no account, network, or real data.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "typical-30d-x20",
    "extreme-1095d-x50-missing",
    "catalog-200-tools",
]


def run_once(binary, scenario, tmp_root):
    env = dict(os.environ)
    env["MUSED_DOWNLOAD_INDEX_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "download_index_bench",
         "--nocapture", "--test-threads=1"],
        capture_output=True,
        text=True,
        env=env,
        timeout=600,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"no BENCH_JSON from {binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms_per_op"] for r in runs)
    return f"{statistics.median(ms):9.4f} [{ms[0]:.4f}..{ms[-1]:.4f}]"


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

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="download-index-bench-")
    os.makedirs(tmp_root, exist_ok=True)
    scenarios = [args.only] if args.only else SCENARIOS
    failures = []

    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass
    print(f"reps={args.reps} interleaved before/after")
    print(
        f"{'scenario':<24} {'iters':>6} {'before ms/op median [range]':>34} "
        f"{'after ms/op median [range]':>34} {'speedup':>8} output_bytes"
    )
    for scenario in scenarios:
        before, after = [], []
        for _ in range(args.reps):
            before.append(run_once(args.before_bin, scenario, tmp_root))
            after.append(run_once(args.after_bin, scenario, tmp_root))
        checksums = {r["checksum"] for r in before + after}
        errors = sum(r["errors"] for r in before + after)
        if len(checksums) != 1:
            failures.append(f"{scenario}: checksums differ: {checksums}")
        if errors:
            failures.append(f"{scenario}: errors={errors}")
        if len({r["output_bytes"] for r in before + after}) != 1:
            failures.append(f"{scenario}: output_bytes differ")
        b_med = statistics.median([r["ms_per_op"] for r in before])
        a_med = statistics.median([r["ms_per_op"] for r in after])
        speedup = b_med / a_med if a_med > 0 else float("inf")
        print(
            f"{scenario:<24} {before[0]['iters']:>6} {fmt_side(before):>34} "
            f"{fmt_side(after):>34} {speedup:7.2f}x {before[0]['output_bytes']}",
            flush=True,
        )

    if failures:
        print("\nFAILURES:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("OK: identical checksums, 0 errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())
