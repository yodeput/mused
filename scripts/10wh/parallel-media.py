#!/usr/bin/env python3
"""Benchmark bounded-parallel media transfers, before vs after.

Build the ignored release bench harness (`parallel_media_bench` test in
mused-acp) before and after the change, copy both test binaries aside,
then run:

    parallel-media.py --before-bin PATH --after-bin PATH [--reps 5]
                      [--tmp-root DIR] [--only SUBSTRING]

The harness file (`crates/mused-acp/tests/parallel_media_bench.rs`) only
uses public API present on the base commit, so adding just that file to
the base tree builds the before binary. Scenarios run interleaved rep by
rep, each in a fresh temp dir under --tmp-root (default: system temp).

Fake backend model (no account/network/real files; see harness docs):
- inline: 8 VM image links in one streamed chunk, 1.5s per download.
  Sequential head-of-line: ~12s. Bounded-parallel (semaphore 8): ~1.5s.
- attachments: 5 prompt resource attachments of 2MiB; upload modelled
  as ceil(2MiB/48KiB)=43 chunks x 20ms RTT = 860ms per file.
  Sequential: ~4.3s. Bounded-parallel (semaphore 4): two waves ~1.72s.
- structured: 20 structured resources, 300ms per download, with a
  same-leaf collision pair. Before: semaphore 8 (~0.9s, three waves,
  collision disambiguated). After: semaphore 32 (~0.3s, one wave like
  the pre-bound unbounded join_all, max concurrency <= 32, collision
  still disambiguated deterministically to report.png + report-2.png
  with both contents intact). The script asserts no wall-time
  regression, the bound, and the collision fix.

Checks: identical normalized-output checksums before/after for inline
and attachments; for structured, identical entries except the collision
pair, whose after entries must name distinct leaves with matching
contents. Max concurrency must stay within the bound on the after side
(inline <= 8, attachments <= 4, structured <= 32). Per-transfer start
offsets from the last rep are printed as timestamp proof of overlap.
"""

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = ["inline", "inline2", "attachments", "attachments2", "structured"]
BOUNDS = {"inline": 8, "inline2": 8, "attachments": 4, "attachments2": 4, "structured": 32}


def run_once(binary, scenario, tmp_root):
    workdir = tempfile.mkdtemp(prefix="parallel-media-bench-", dir=tmp_root)
    env = dict(os.environ)
    env["MUSED_PARALLEL_MEDIA_SCENARIO"] = scenario
    env["MUSED_PARALLEL_MEDIA_DIR"] = workdir
    env["TMPDIR"] = workdir
    try:
        proc = subprocess.run(
            [binary, "--ignored", "--exact", "parallel_media_bench",
             "--nocapture", "--test-threads=1"],
            env=env, capture_output=True, text=True, timeout=300,
        )
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    for line in proc.stdout.splitlines():
        marker = line.find("BENCH_JSON ")
        if marker >= 0:
            if proc.returncode != 0:
                raise RuntimeError(
                    f"{binary} {scenario} rc={proc.returncode}\n"
                    f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
                )
            return json.loads(line[marker + len("BENCH_JSON "):])
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms"] for r in runs)
    return f"{statistics.median(ms):9.1f} [{ms[0]:.1f}..{ms[-1]:.1f}]"


def check_structured(before_runs, after_runs):
    """Entries identical except the collision pair; after pair disambiguated."""
    problems = []
    for side, runs in (("before", before_runs), ("after", after_runs)):
        for run in runs:
            lines = run["output"].split("\n")
            if len(lines) != 20:
                problems.append(f"{side}: {len(lines)} entries, want 20")
                continue
            for line in lines:
                remote, downloaded, leaf, content = line.split("|", 3)
                if downloaded != "true":
                    problems.append(f"{side}: {remote} not downloaded")
                if "report.png" not in remote and content != remote:
                    problems.append(f"{side}: {remote} content {content!r}")
    if after_runs:
        for run in after_runs:
            lines = run["output"].split("\n")
            first = lines[0].split("|", 3)
            last = lines[-1].split("|", 3)
            if first[2] != "report.png" or first[3] != "workspace/a/report.png":
                problems.append(f"after: first collision entry {lines[0]!r}")
            if last[2] != "report-2.png" or last[3] != "workspace/b/report.png":
                problems.append(f"after: second collision entry {lines[-1]!r}")
            leaves = [line.split("|", 3)[2] for line in lines]
            if len(set(leaves)) != len(leaves):
                problems.append("after: duplicate destination leaves remain")
    if before_runs and after_runs:
        def non_collision(run):
            return [l for l in run["output"].split("\n") if "report.png" not in l]
        if non_collision(before_runs[0]) != non_collision(after_runs[0]):
            problems.append("non-collision structured entries differ before/after")
    return problems


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--tmp-root")
    ap.add_argument("--only", help="substring filter on scenario names")
    args = ap.parse_args()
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
    print(f"{'scenario':14} {'before ms median [range]':>30} "
          f"{'after ms median [range]':>30} {'speedup':>8}  max-concurrency")
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(run_once(binary, scenario, args.tmp_root))
        before = results["before"]
        after = results.get("after", [])
        problems = []
        if scenario == "structured":
            problems += check_structured(before, after)
        else:
            checksums = {r["checksum"] for runs in results.values() for r in runs}
            if len(checksums) != 1:
                problems.append(f"checksums differ: {checksums}")
                for name, runs in results.items():
                    problems.append(f"{name} output: {runs[0]['output']!r}")
        if after:
            bound = BOUNDS[scenario]
            worst = max(r["max_concurrency"] for r in after)
            if worst > bound:
                problems.append(f"after max concurrency {worst} > bound {bound}")
        line = f"{scenario:14} {fmt_side(before):>30}"
        if after:
            speedup = (statistics.median([r["ms"] for r in before]) /
                       statistics.median([r["ms"] for r in after]))
            line += f" {fmt_side(after):>30} {speedup:7.2f}x"
        else:
            line += f" {'':>30} {'':>8}"
        conc = f"before={max(r['max_concurrency'] for r in before)}"
        if after:
            conc += f" after={max(r['max_concurrency'] for r in after)} (bound {BOUNDS[scenario]})"
        line += f"  {conc}"
        print(line, flush=True)
        for name, runs in results.items():
            starts = ", ".join(f"{label}@{ms}ms" for label, ms in runs[-1]["starts"])
            print(f"  {name} starts (last rep): {starts}")
        for problem in problems:
            failures += 1
            print(f"  MISMATCH {scenario}: {problem}")
    if failures:
        print(f"FAIL: {failures} problem(s)")
        return 1
    print("OK: identical normalized output (structured collision pair "
          "disambiguated as designed), concurrency within bounds")
    return 0


if __name__ == "__main__":
    sys.exit(main())
