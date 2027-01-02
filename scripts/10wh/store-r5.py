#!/usr/bin/env python3
"""Benchmark the R5 store wins before vs after.

Wins: workspace hash updates coalesce (bounded write-behind, flush on
read/write boundary), unchanged hash/bind writes are skipped, stale
pending/duplicate workspace keys are pruned; the projects store moves
onto the identity-validated cached JSON store; the cached-store
canonical-path key is memoized (identity revalidation on the actual
path keeps it safe).

Build the ignored release bench harness (`store_r5_bench` test in
mused-core, `--features bench`) before and after the change, copy both
test binaries aside, verify their sha256 differ, then run:

    store-r5.py --before-bin PATH --after-bin PATH [--reps 7]
                [--tmp-root DIR] [--only SUBSTRING]

Typical scenarios are one workspace x 100 files / 100 projects;
extreme is 100 workspaces x 100 files (10k hash entries) and 10k
projects. Each scenario runs in a fresh temp store dir; before/after
runs interleave rep by rep (>= 5 reps). Edit scenarios include one
final `get` in the timed section so coalescing cannot hide its flush.
The report gives median + range per side and the speedup, and fails if
any run errors, the checksums differ, or the binary hashes match.
Fake/temp stores only; no account, network, or real config is touched.
"""

import argparse
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "typical-edit-1x100",
    "typical-unchanged-1x100",
    "typical-projects-entry-100",
    "typical-projects-list-100",
    "typical-projects-bind-100",
    "extreme-edit-100x100",
    "extreme-unchanged-100x100",
    "extreme-store-get-100x100",
    "extreme-projects-entry-10000",
    "extreme-projects-list-10000",
]


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, scenario, tmp_root):
    workdir = tempfile.mkdtemp(prefix="store-r5-", dir=tmp_root)
    env = dict(os.environ)
    env["MUSED_STORE_R5_SCENARIO"] = scenario
    env["MUSED_STORE_R5_DIR"] = workdir
    try:
        proc = subprocess.run(
            [binary, "--ignored", "--exact", "store_r5_bench",
             "--nocapture", "--test-threads=1"],
            env=env, capture_output=True, text=True, timeout=600,
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    for line in proc.stdout.splitlines():
        marker = line.find("STORE_R5_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("STORE_R5_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms_per_op"] for r in runs)
    return f"{statistics.median(ms):9.4f} [{ms[0]:.4f}..{ms[-1]:.4f}]"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=7)
    ap.add_argument("--tmp-root")
    ap.add_argument("--only", help="substring filter on scenario names")
    args = ap.parse_args()
    if args.reps < 5:
        print("FAIL: --reps must be >= 5")
        return 1
    before_sha = sha256_of(args.before_bin)
    print(f"before sha256 {before_sha}")
    if args.after_bin:
        after_sha = sha256_of(args.after_bin)
        print(f"after  sha256 {after_sha}")
        if after_sha == before_sha:
            print("FAIL: before/after binary sha256 are identical")
            return 1
    if args.tmp_root:
        os.makedirs(args.tmp_root, exist_ok=True)
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))
    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass
    failures = 0
    print(f"{'scenario':34} {'iters':>6} {'before ms/op median [range]':>34} "
          f"{'after ms/op median [range]':>34} {'speedup':>8} sizes fixture->steady")
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(run_once(binary, scenario, args.tmp_root))
        checksums = {r["checksum"] for runs in results.values() for r in runs}
        errors = sum(r["errors"] for runs in results.values() for r in runs)
        if len(checksums) != 1 or errors:
            failures += 1
            print(f"MISMATCH {scenario}: checksums={checksums} errors={errors}")
        before = results["before"]
        line = f"{scenario:34} {before[0]['iters']:>6} {fmt_side(before):>34}"
        if args.after_bin:
            after = results["after"]
            speedup = (statistics.median([r['ms_per_op'] for r in before]) /
                       statistics.median([r['ms_per_op'] for r in after]))
            line += f" {fmt_side(after):>34} {speedup:7.2f}x"
            line += (f" {before[0]['fixture_bytes']}->{before[0]['steady_bytes']}"
                     f" / {after[0]['fixture_bytes']}->{after[0]['steady_bytes']}")
            wb_b = [r["write_bytes"] for r in before if r["write_bytes"] is not None]
            wb_a = [r["write_bytes"] for r in after if r["write_bytes"] is not None]
            if wb_b and wb_a:
                line += (f" write_bytes median {int(statistics.median(wb_b))}"
                         f"->{int(statistics.median(wb_a))}")
        else:
            line += f" {before[0]['fixture_bytes']}->{before[0]['steady_bytes']}"
        print(line, flush=True)
    if failures:
        print(f"FAIL: {failures} scenario(s) with checksum/error mismatch")
        return 1
    print("OK: identical checksums, 0 errors, sha256 differ" if args.after_bin
          else "OK: identical checksums, 0 errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())
