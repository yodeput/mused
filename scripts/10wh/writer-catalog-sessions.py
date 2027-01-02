#!/usr/bin/env python3
"""Benchmark the R6 ACP writer / catalog render / sessions.list wins.

Wins: ACP stdout writer batches drain-available frames behind a
bounded queue with reserved client-request slots and flushes when
the queue empties; the preamble tool catalog renders once per
catalog/diagnostics/instructions version and is shared as Arc<str>;
sessions.list cache hits return the shared Arc payload and merge a
lightweight local projection instead of deep-cloning + full decode.

Build the ignored release bench harness
(`writer_catalog_sessions_bench` test in mused-acp, `--features
bench`; public API only so it compiles at base 8a51418) before and
after the change, copy both test binaries aside, verify their
sha256 differ, then run:

    writer-catalog-sessions.py --before-bin PATH --after-bin PATH
                               [--reps 7] [--only SUBSTRING]

Writer scenarios drive the real ACP stdio server as a child process
with exactly-200-byte error frames (2000 typical, 10000 extreme,
200 sequential idle-flush latency probes). Catalog scenarios repeat
`build_tools_catalog_only` on one discovered bridge (150 typical,
600 extreme tools). Sessions scenarios repeat production
`session_list` cache hits (100/1000/5000 sessions, rpc count must
stay 1). Before/after runs interleave rep by rep (>= 5 reps); the
report gives median + range ms/op, ops/sec, and speedup, and fails
if any run errors, checksums differ, or binary hashes match.
Fake/temp only; no account, network, or real config is touched.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "writer-typical-200b",
    "writer-extreme-10k",
    "writer-idle-flush",
    "catalog-typical-150",
    "catalog-extreme-600",
    "sessions-100",
    "sessions-1000",
    "sessions-5000",
]


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, scenario):
    env = dict(os.environ)
    env["MUSED_R6_WRITER_SCENARIO"] = scenario
    env["TMPDIR"] = "/tmp"
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "writer_catalog_sessions_bench",
         "--nocapture", "--test-threads=1"],
        env=env, capture_output=True, text=True, timeout=600,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("R6_WRITER_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("R6_WRITER_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms_per_op"] for r in runs)
    ops = statistics.median([r["ops_per_sec"] for r in runs])
    return f"{statistics.median(ms):9.4f} [{ms[0]:.4f}..{ms[-1]:.4f}] {ops:10.0f}/s"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=7)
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
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))
    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass
    failures = 0
    print(f"{'scenario':24} {'iters':>6} {'before ms/op median [range] ops/s':>42} "
          f"{'after ms/op median [range] ops/s':>42} {'speedup':>8} counts")
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(run_once(binary, scenario))
        checksums = {r["checksum"] for runs in results.values() for r in runs}
        errors = sum(r["errors"] for runs in results.values() for r in runs)
        if len(checksums) != 1 or errors:
            failures += 1
            print(f"MISMATCH {scenario}: checksums={checksums} errors={errors}")
        before = results["before"]
        line = f"{scenario:24} {before[0]['iters']:>6} {fmt_side(before):>42}"
        if args.after_bin:
            after = results["after"]
            speedup = (statistics.median([r['ms_per_op'] for r in before]) /
                       statistics.median([r['ms_per_op'] for r in after]))
            line += f" {fmt_side(after):>42} {speedup:7.2f}x"
        line += f" {json.dumps(before[0]['counts'], sort_keys=True)}"
        print(line, flush=True)
    if failures:
        print(f"FAIL: {failures} scenario(s) with checksum/error mismatch")
        return 1
    print("OK: identical checksums, 0 errors, sha256 differ" if args.after_bin
          else "OK: identical checksums, 0 errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())
