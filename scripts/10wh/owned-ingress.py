#!/usr/bin/env python3
"""Benchmark owned/single-pass MCP ingress + stdio writer before vs after.

Build the ignored release bench harness (`owned_ingress_bench` test in
mused-mcp, which uses only public API present at base 3f0acb0) before
and after the change
(`cargo test --release -p mused-mcp --features bench --test owned_ingress_bench --no-run`;
the before checkout predates the bench feature, so build it without
`--features bench` or copy the Cargo.toml gating too), copy both test
binaries aside, verify their sha256 differ, then run:

    owned-ingress.py --before-bin PATH --after-bin PATH [--reps 5]
                     [--only SUBSTRING]

Scenarios (see the harness for exact shapes): typical_small (3000
pipelined ping), typical_tools_list (200 tools/list),
extreme_1mb_attachment (40 tools/call carrying a 1 MiB arguments
string), extreme_1mb_result (40 tools/call whose result payload is
~1 MiB, carried twice on the wire). Before/after invocations
interleave rep by rep (order alternates); each invocation warms up
once inside the harness. The report gives median + range per side
and the speedup, and fails if any run errors, the output checksums
differ between sides, or the two binaries are identical. No account,
network, or real config/data is touched.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "typical_small",
    "typical_tools_list",
    "extreme_1mb_attachment",
    "extreme_1mb_result",
]


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario):
    env = dict(os.environ)
    env["MUSED_OWNED_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = "/tmp"
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "owned_ingress_bench",
         "--nocapture", "--test-threads=1"],
        env=env, capture_output=True, text=True, timeout=300,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("OWNED_BENCH_JSON ")
        if marker >= 0:
            return json.loads(line[marker + len("OWNED_BENCH_JSON "):])
    raise RuntimeError(
        f"no OWNED_BENCH_JSON from {binary} {scenario} "
        f"(exit {proc.returncode}):\n{proc.stdout[-4000:]}\n{proc.stderr[-2000:]}"
    )


def fmt(values):
    return f"{statistics.median(values):.3f} ({min(values):.3f}-{max(values):.3f})"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--only", default="")
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be at least 5")

    before_sha = sha256_of(args.before_bin)
    after_sha = sha256_of(args.after_bin)
    print(f"before sha256 {before_sha}")
    print(f"after  sha256 {after_sha}")
    if before_sha == after_sha:
        print("binaries are identical; refusing to benchmark", file=sys.stderr)
        return 1
    try:
        print("load average:", " ".join(f"{v:.2f}" for v in os.getloadavg()))
    except (AttributeError, OSError):
        pass

    scenarios = [s for s in SCENARIOS if args.only in s]
    failures = 0
    print(f"{'scenario':26} {'before median ms (range)':>30} "
          f"{'after median ms (range)':>30} {'speedup':>8} errors identical")
    for scenario in scenarios:
        sides = {"before": [], "after": []}
        checksums = {"before": set(), "after": set()}
        errors = 0
        for rep in range(args.reps):
            order = ["before", "after"] if rep % 2 == 0 else ["after", "before"]
            for side in order:
                binary = args.before_bin if side == "before" else args.after_bin
                row = run_once(binary, scenario)
                sides[side].append(row["ms"])
                checksums[side].add((row["checksum"], row["bytes"], row["lines"]))
                errors += row["errors"]
        identical = checksums["before"] == checksums["after"] and len(checksums["before"]) == 1
        if errors or not identical:
            failures += 1
        speedup = statistics.median(sides["before"]) / statistics.median(sides["after"])
        print(f"{scenario:26} {fmt(sides['before']):>30} {fmt(sides['after']):>30} "
              f"{speedup:7.2f}x {errors} {identical}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
