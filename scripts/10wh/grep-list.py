#!/usr/bin/env python3
"""Benchmark workspace grep/list before vs after the streaming-walk fix.

Build the ignored release bench harness (`grep_list_bench` test in
mused-acp) before and after the change, copy both test binaries aside,
then run:

    grep-list.py --before-bin PATH [--after-bin PATH] [--reps 5]
                 [--tmp-root DIR] [--only SUBSTRING] [--adv-timeout 5]

Fixtures (generated under --tmp-root, creation excluded from timings,
deleted afterwards unless --keep): three trees of 2,048 ("2k", 4^5 leaf
dirs, 2 files each), 23,328 ("20k") and 101,088 ("100k") small .rs files
at depth 6 (6^5 leaf dirs for 20k/100k), every file containing
one `needle` line, the first file in path order containing
150 `EARLY_NEEDLE` lines; plus an adversarial tree with one ~193-char
file name of `a`s. Scenarios per tree: grep cap reached inside the first
file, grep with no matches (full scan), grep cap reached after ~100
files, list `**/*.rs` limited to 200; and list `**a**a**a**b` on the
adversarial tree (exponential backtracking in the old glob matcher;
each invocation is timeout-capped at --adv-timeout seconds and a capped
run is reported as `>cap`, with no checksum to compare).

Before/after invocations interleave rep by rep (order alternates). Each
invocation warms up once inside the harness (except adversarial), so
timings are page-cache warm. The report gives median + range per side,
the speedup, and fails if any run errors or the output checksums differ
between sides (capped adversarial runs excluded from the checksum
check). No account, network, or real config/data is touched.
"""

import argparse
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
TREES = [("2k", 4, 2), ("20k", 6, 3), ("100k", 6, 13)]
SCENARIOS = ["grep_cap_early", "grep_no_match", "grep_many_cap", "list_glob_rs"]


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


def make_adversarial(root):
    os.makedirs(root)
    with open(os.path.join(root, "a" * 190 + ".rs"), "w") as fh:
        fh.write(CONTENT)
    return 1


def run_once(binary, scenario, fixture, timeout):
    env = dict(os.environ)
    env["MUSED_GREP_LIST_BENCH_SCENARIO"] = scenario
    env["MUSED_GREP_LIST_BENCH_DIR"] = fixture
    if scenario == "adversarial_glob":
        env["MUSED_GREP_LIST_BENCH_WARMUP"] = "0"
    try:
        proc = subprocess.run(
            [binary, "--ignored", "--exact", "grep_list_bench",
             "--nocapture", "--test-threads=1"],
            env=env, capture_output=True, text=True, timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return {"ms": timeout * 1000.0, "checksum": None, "errors": 0,
                "capped": True}
    for line in proc.stdout.splitlines():
        marker = line.find("GREP_LIST_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("GREP_LIST_BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            data["capped"] = False
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms"] for r in runs)
    capped = " (capped)" if any(r["capped"] for r in runs) else ""
    return f"{statistics.median(ms):9.3f} [{ms[0]:.3f}..{ms[-1]:.3f}]{capped}"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--tmp-root")
    ap.add_argument("--only", help="substring filter on scenario labels")
    ap.add_argument("--adv-timeout", type=float, default=5.0,
                    help="per-invocation timeout cap (s) for adversarial_glob")
    ap.add_argument("--keep", action="store_true", help="keep fixture trees")
    args = ap.parse_args()
    if args.tmp_root:
        os.makedirs(args.tmp_root, exist_ok=True)
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))
    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass

    base = tempfile.mkdtemp(prefix="grep-list-bench-", dir=args.tmp_root)
    failures = 0
    try:
        jobs = []  # (label, scenario, fixture, timeout)
        for label, branch, per_leaf in TREES:
            if args.only and not any(
                    args.only in f"{label}:{scenario}" for scenario in SCENARIOS):
                continue
            root = os.path.join(base, f"tree-{label}")
            start = time.time()
            count = make_tree(root, branch, per_leaf)
            print(f"fixture {label}: {count} files depth 6 "
                  f"(created in {time.time() - start:.1f}s, excluded)")
            for scenario in SCENARIOS:
                jobs.append((f"{label}:{scenario}", scenario, root, 300.0))
        if not args.only or args.only in "adv:adversarial_glob":
            adv_root = os.path.join(base, "tree-adv")
            make_adversarial(adv_root)
            jobs.append(("adv:adversarial_glob", "adversarial_glob", adv_root,
                         args.adv_timeout))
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
            checksums = {r["checksum"] for runs in results.values()
                         for r in runs if r["checksum"] is not None}
            errors = sum(r["errors"] for runs in results.values() for r in runs)
            if len(checksums) > 1 or errors:
                failures += 1
                print(f"MISMATCH {label}: checksums={checksums} errors={errors}")
            before = results["before"]
            line = f"{label:28} {fmt_side(before):>34}"
            if args.after_bin:
                after = results["after"]
                speedup = (statistics.median([r["ms"] for r in before]) /
                           statistics.median([r["ms"] for r in after]))
                capped = ">" if any(r["capped"] for r in before) else ""
                line += f" {fmt_side(after):>34} {capped}{speedup:7.2f}x"
            line += f" {sorted(checksums)[0] if checksums else 'capped'} errors={errors}"
            print(line, flush=True)
    finally:
        if args.keep:
            print(f"fixtures kept at {base}")
        else:
            shutil.rmtree(base, ignore_errors=True)
    if failures:
        print(f"FAIL: {failures} scenario(s) with checksum/error mismatch")
        return 1
    print("OK: checksums identical, errors=0 (capped adversarial excluded)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
