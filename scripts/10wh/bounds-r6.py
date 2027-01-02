#!/usr/bin/env python3
"""Benchmark the R6 concurrency-bound changes, before vs after.

Build the ignored release bench harnesses (`bounds_r6_bench` in both
mused-acp and mused-core; public API only, so they compile at base
8a51418) before and after the change, copy all four test binaries
aside, then run:

    bounds-r6.py --acp-before PATH --acp-after PATH
                 --core-before PATH --core-after PATH
                 [--reps 5] [--only SUBSTRING]
                 [--skills-push-bound 24]

Bounds under test (before -> after):
  inline VM-link downloads        8 -> 32
  core reply-resource downloads   4 -> 32 (split from uploads)
  distinct-file media uploads     4 -> 8  (ACP prompt + core send)
  workspace read-only lane        8 -> 16 (built-in reads only)
  external MCP read-only lane     8 -> 8  (control, unchanged)
  skills sync / push-cwd         12 -> --skills-push-bound
     (24 only if this measurement shows a win without queue blowup:
      max in-flight stays within the bound, RPC count and checksum
      identical, errors == 0; otherwise rerun with 12 and leave it)

Fake fixed-latency backends only (see harness docs). Typical counts
are at/below the old bound, so ~1.0x is expected and disclosed;
extreme counts are 32-48 files/calls. Reps interleave before/after
per scenario, alternating which side runs first.

Asserts: before/after binary sha256 differ (both pairs), errors == 0,
identical checksums across sides and reps, identical RPC counts where
reported, max in-flight within the bound on each side. Reports
median [range] ms, speedup, and max in-flight per side. Exits
nonzero on any assertion failure.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

# (scenario, binary kind, before bound, after bound or None for skills/push)
SCENARIOS = [
    ("inline-typical", "acp", 8, 32),
    ("inline-extreme", "acp", 8, 32),
    ("acp-upload-typical", "acp", 4, 8),
    ("acp-upload-extreme", "acp", 4, 8),
    ("workspace-lane-typical", "acp", 8, 16),
    ("workspace-lane-extreme", "acp", 8, 16),
    ("external-lane-typical", "acp", 8, 8),
    ("external-lane-extreme", "acp", 8, 8),
    ("reply-typical", "core", 4, 32),
    ("reply-extreme", "core", 4, 32),
    ("core-upload-typical", "core", 4, 8),
    ("core-upload-extreme", "core", 4, 8),
    ("skills-typical", "core", 12, None),
    ("skills-extreme", "core", 12, None),
    ("push-typical", "core", 12, None),
    ("push-extreme", "core", 12, None),
]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, scenario, tmp_root):
    env = {k: v for k, v in os.environ.items() if not k.startswith("MUSED_")}
    env["MUSED_BOUNDS_R6_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "bounds_r6_bench",
         "--nocapture", "--test-threads=1"],
        capture_output=True, text=True, env=env, timeout=300,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("BENCH_JSON ")
        if marker >= 0 and proc.returncode == 0:
            return json.loads(line[marker + len("BENCH_JSON "):])
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt(runs):
    ms = sorted(r["ms"] for r in runs)
    return f"{statistics.median(ms):8.1f} [{ms[0]:.1f}..{ms[-1]:.1f}]"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--acp-before", required=True)
    ap.add_argument("--acp-after", required=True)
    ap.add_argument("--core-before", required=True)
    ap.add_argument("--core-after", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--only", default="")
    ap.add_argument("--skills-push-bound", type=int, default=24)
    ap.add_argument("--tmp-root", default=tempfile.gettempdir())
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")

    binaries = {
        ("acp", "before"): args.acp_before,
        ("acp", "after"): args.acp_after,
        ("core", "before"): args.core_before,
        ("core", "after"): args.core_after,
    }
    problems = []
    for kind in ("acp", "core"):
        before_sha = sha256(binaries[(kind, "before")])
        after_sha = sha256(binaries[(kind, "after")])
        print(f"{kind} before sha256 {before_sha}")
        print(f"{kind} after  sha256 {after_sha}")
        if before_sha == after_sha:
            problems.append(f"{kind}: before/after binary sha256 identical")

    print(f"{'scenario':26} {'before ms median [range]':28} "
          f"{'after ms median [range]':28} {'speedup':>8} "
          f"{'max-in-flight b->a':>18} rpc")
    for scenario, kind, before_bound, after_bound in SCENARIOS:
        if args.only and args.only not in scenario:
            continue
        if after_bound is None:
            after_bound = args.skills_push_bound
        runs = {"before": [], "after": []}
        for rep in range(args.reps):
            order = ["before", "after"] if rep % 2 == 0 else ["after", "before"]
            for side in order:
                runs[side].append(
                    run_once(binaries[(kind, side)], scenario, args.tmp_root))
        for side, bound in (("before", before_bound), ("after", after_bound)):
            for run in runs[side]:
                if run["errors"] != 0:
                    problems.append(f"{scenario} {side}: errors={run['errors']}")
                if run["max_in_flight"] > bound:
                    problems.append(
                        f"{scenario} {side}: max_in_flight "
                        f"{run['max_in_flight']} > bound {bound}")
        checksums = {r["checksum"] for side in runs.values() for r in side}
        if len(checksums) != 1:
            problems.append(f"{scenario}: checksums differ {sorted(checksums)}")
        rpcs = {r["rpc"] for side in runs.values() for r in side if "rpc" in r}
        if len(rpcs) > 1:
            problems.append(f"{scenario}: rpc counts differ {sorted(rpcs)}")
        before_ms = statistics.median(r["ms"] for r in runs["before"])
        after_ms = statistics.median(r["ms"] for r in runs["after"])
        max_before = max(r["max_in_flight"] for r in runs["before"])
        max_after = max(r["max_in_flight"] for r in runs["after"])
        rpc = next(iter(rpcs)) if rpcs else "-"
        print(f"{scenario:26} {fmt(runs['before']):28} {fmt(runs['after']):28} "
              f"{before_ms / after_ms:7.2f}x {max_before:>8} -> {max_after:<7} {rpc}")

    if problems:
        print("\nFAIL:", file=sys.stderr)
        for problem in problems:
            print(f"  {problem}", file=sys.stderr)
        return 1
    print("\nAll checks passed: sha256 differ, errors=0, checksums and "
          "RPC counts identical, max in-flight within bounds.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
