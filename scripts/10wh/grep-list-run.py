#!/usr/bin/env python3
"""Benchmark workspace grep/list + run_command before vs after.

Build the ignored release bench harness (`grep_list_bench` test in
mused-acp, which uses only public API present at base 3f0acb0) before
and after the change, copy both test binaries aside, then run:

    grep-list-run.py --before-bin PATH --after-bin PATH [--reps 5]
                     [--tmp-root DIR] [--only SUBSTRING] [--keep]

Fixtures (generated under --tmp-root, creation excluded from timings,
deleted afterwards unless --keep): a typical 2,048-file tree ("2k",
4^5 leaf dirs, 2 files each) and an extreme 101,088-file tree
("100k", 6^5 leaf dirs, 13 files each) at depth 6, every file
containing one `needle` line, the first file in path order containing
150 `EARLY_NEEDLE` lines; plus an empty workspace for run_command.
Scenarios: per tree grep cap reached inside the first file, grep with
no matches (full scan), grep cap reached after ~100 files, list
`**/*.rs` limited to 200; run_command small output, nonzero exit,
exactly-at-cap output, lossy-UTF8 output past the cap, 1 GiB stdout
capped at 64 KiB, and 256 MiB stderr capped behind a small stdout.

Before/after invocations interleave rep by rep (order alternates),
at least 5 reps. Each invocation warms up once inside the harness
except the huge-output scenarios, so timings are page-cache warm.
The report gives median + range per side and the speedup, verifies
the two binaries' sha256 differ, and fails if any run errors or the
output checksums differ between sides. No account, network, or real
config/data is touched.
"""

import argparse
import hashlib
import itertools
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

CONTENT = "alpha needle beta\ngamma delta\nepsilon zeta\n"
EARLY_CONTENT = "EARLY_NEEDLE\n" * 150 + CONTENT
# label, branch factor (branch^5 leaf dirs), files per leaf dir
TREES = [("2k", 4, 2), ("100k", 6, 13)]
TREE_SCENARIOS = ["grep_cap_early", "grep_no_match", "grep_many_cap", "list_glob_rs"]
RUN_SCENARIOS = [
    "run_small",
    "run_exit",
    "run_exact_cap",
    "run_lossy_cap",
    "run_huge_stdout",
    "run_huge_stderr",
]
NO_WARMUP = {"run_huge_stdout", "run_huge_stderr"}


def make_tree(root, branch, files_per_leaf):
    count = 0
    first = True
    for parts in itertools.product(range(branch), repeat=5):
        leaf = os.path.join(root, *[f"d{p}" for p in parts])
        os.makedirs(leaf)
        for i in range(files_per_leaf):
            path = os.path.join(leaf, f"f{i:03d}.rs")
            with open(path, "w") as fh:
                fh.write(EARLY_CONTENT if first else CONTENT)
            first = False
            count += 1
    return count


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario, fixture, timeout):
    env = dict(os.environ)
    env["MUSED_GREP_LIST_BENCH_SCENARIO"] = scenario
    env["MUSED_GREP_LIST_BENCH_DIR"] = fixture
    if scenario in NO_WARMUP:
        env["MUSED_GREP_LIST_BENCH_WARMUP"] = "0"
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "grep_list_bench",
         "--nocapture", "--test-threads=1"],
        env=env, capture_output=True, text=True, timeout=timeout,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("GREP_LIST_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("GREP_LIST_BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms"] for r in runs)
    return f"{statistics.median(ms):9.3f} [{ms[0]:.3f}..{ms[-1]:.3f}]"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--tmp-root")
    ap.add_argument("--only", help="substring filter on scenario labels")
    ap.add_argument("--keep", action="store_true", help="keep fixture trees")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5 (interleaved median/range)")
    if args.tmp_root:
        os.makedirs(args.tmp_root, exist_ok=True)
    sides = [("before", args.before_bin), ("after", args.after_bin)]
    shas = {name: sha256_of(path) for name, path in sides}
    for name, path in sides:
        print(f"{name} bin {path} sha256={shas[name]}")
    if shas["before"] == shas["after"]:
        print("FAIL: before/after binary sha256 identical")
        return 1
    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass

    base = tempfile.mkdtemp(prefix="grep-list-run-bench-", dir=args.tmp_root)
    failures = 0
    try:
        jobs = []  # (label, scenario, fixture, timeout)
        for label, branch, per_leaf in TREES:
            if args.only and not any(
                    args.only in f"{label}:{scenario}" for scenario in TREE_SCENARIOS):
                continue
            root = os.path.join(base, f"tree-{label}")
            start = time.time()
            count = make_tree(root, branch, per_leaf)
            print(f"fixture {label}: {count} files depth 6 "
                  f"(created in {time.time() - start:.1f}s, excluded)")
            for scenario in TREE_SCENARIOS:
                jobs.append((f"{label}:{scenario}", scenario, root, 300.0))
        run_root = os.path.join(base, "run-ws")
        os.makedirs(run_root)
        for scenario in RUN_SCENARIOS:
            jobs.append((f"run:{scenario}", scenario, run_root, 300.0))
        if args.only:
            jobs = [j for j in jobs if args.only in j[0]]

        print(f"{'scenario':28} {'before ms median [range]':>34} "
              f"{'after ms median [range]':>34} {'speedup':>8} checksum")
        for label, scenario, fixture, timeout in jobs:
            results = {name: [] for name, _ in sides}
            for rep in range(args.reps):
                order = sides if rep % 2 == 0 else sides[::-1]
                for name, binary in order:
                    results[name].append(
                        run_once(binary, scenario, fixture, timeout))
            checksums = {r["checksum"] for runs in results.values() for r in runs}
            errors = sum(r["errors"] for runs in results.values() for r in runs)
            if len(checksums) > 1 or errors:
                failures += 1
                print(f"MISMATCH {label}: checksums={checksums} errors={errors}")
            before, after = results["before"], results["after"]
            speedup = (statistics.median([r["ms"] for r in before]) /
                       statistics.median([r["ms"] for r in after]))
            print(f"{label:28} {fmt_side(before):>34} {fmt_side(after):>34} "
                  f"{speedup:7.2f}x {sorted(checksums)[0]} errors={errors}")
    finally:
        if args.keep:
            print(f"fixtures kept at {base}")
        else:
            shutil.rmtree(base, ignore_errors=True)
    if failures:
        print(f"FAIL: {failures} scenario(s) with checksum/error mismatch")
        return 1
    print("OK: checksums identical, errors=0, binary sha256 differ")
    return 0


if __name__ == "__main__":
    sys.exit(main())
