#!/usr/bin/env python3
"""Benchmark exact-edit ambiguous-match error formatting, old vs new.

The edit path is internal, so this drives the ignored release bench test
`exact_edit_many_matches_bench` in crates/mused-acp/src/local_fs.rs. That
harness contains a verbatim copy of the pre-fix algorithm (recounting
newlines in text[..pos] for every match) and times it interleaved against
the production one-linear-pass helper on identical generated text,
asserting the error strings are byte-identical for every size.

Sizes:
  typical_few: ~50 KB, 3 matches of 'repeat' (200 calls/sample)
  typical_many: ~50 KB, 2,000 matches of ';' (20 calls/sample)
  (--typical-only skips the extreme sizes below)
  old_text=';' for the extreme sizes, 10 matches per long line:
  small: 20,000 matches in ~1.0 MB, old algorithm 7 reps by default
  large: 200,000 matches in ~5.0 MB, old algorithm 1 rep by default
         (one old rep scans ~500 GB of prefixes; raise --old-reps-large
         only if you are willing to wait)
  unique: normal unique-match edit segment on the ~5 MB text (unchanged
          code path), needle at end of file

Usage:
  python3 scripts/10wh/exact-edit-many-matches.py [--lock PATH]
      [--target-dir PATH] [--tmp-dir PATH]
      [--old-reps-small N] [--old-reps-large N] [--new-reps N]
"""

import argparse
import json
import os
import shlex
import statistics
import subprocess
import sys


def loadavg():
    try:
        return " ".join(f"{v:.2f}" for v in os.getloadavg())
    except (AttributeError, OSError):
        return "unavailable"


def fmt_ms(samples):
    if not samples:
        return "n/a"
    return (
        f"median {statistics.median(samples):.3f} ms "
        f"(range {min(samples):.3f}-{max(samples):.3f} ms, n={len(samples)})"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-reps-small", type=int, default=7)
    parser.add_argument("--old-reps-large", type=int, default=1)
    parser.add_argument("--new-reps", type=int, default=9)
    parser.add_argument("--unique-reps", type=int, default=9)
    parser.add_argument("--typical-reps", type=int, default=9)
    parser.add_argument("--typical-only", action="store_true",
                        help="only the 50 KB typical_few/typical_many cases")
    parser.add_argument("--lock", help="flock file to serialize the cargo run")
    parser.add_argument("--target-dir", help="CARGO_TARGET_DIR for the build")
    parser.add_argument("--tmp-dir", help="TMPDIR (and temp config/data dirs)")
    args = parser.parse_args()

    env = dict(os.environ)
    env["EXACT_EDIT_BENCH_OLD_REPS_SMALL"] = str(args.old_reps_small)
    env["EXACT_EDIT_BENCH_OLD_REPS_LARGE"] = str(args.old_reps_large)
    env["EXACT_EDIT_BENCH_NEW_REPS"] = str(args.new_reps)
    env["EXACT_EDIT_BENCH_UNIQUE_REPS"] = str(args.unique_reps)
    env["EXACT_EDIT_BENCH_TYPICAL_REPS"] = str(args.typical_reps)
    if args.typical_only:
        env["EXACT_EDIT_BENCH_SKIP_EXTREME"] = "1"
    env["CARGO_INCREMENTAL"] = "0"
    if args.target_dir:
        env["CARGO_TARGET_DIR"] = args.target_dir
    if args.tmp_dir:
        os.makedirs(args.tmp_dir, exist_ok=True)
        env["TMPDIR"] = args.tmp_dir
        env["MUSED_CONFIG_DIR"] = os.path.join(args.tmp_dir, "mused-config")
        env["MUSED_DATA_DIR"] = os.path.join(args.tmp_dir, "mused-data")

    cmd = [
        "cargo",
        "test",
        "--release",
        "-p",
        "mused-acp",
        "--lib",
        "local_fs::tests::exact_edit_many_matches_bench",
        "--",
        "--ignored",
        "--nocapture",
        "--exact",
    ]
    if args.lock:
        cmd = ["flock", args.lock, "-c", shlex.join(cmd)]

    print(f"load average before: {loadavg()}")
    print(f"running: {shlex.join(cmd)}")
    proc = subprocess.run(cmd, env=env, text=True, capture_output=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    print(f"load average after: {loadavg()}")
    if proc.returncode != 0:
        print("benchmark cargo run FAILED", file=sys.stderr)
        return proc.returncode

    results = []
    for line in proc.stdout.splitlines():
        marker = "BENCH_JSON "
        if marker in line:
            results.append(json.loads(line.split(marker, 1)[1]))
    expected = 2 if args.typical_only else 5
    if len(results) != expected:
        print(f"expected {expected} BENCH_JSON lines, got {len(results)}", file=sys.stderr)
        return 1

    print()
    print("exact-edit many-matches benchmark (old = verbatim pre-fix algorithm)")
    for r in results:
        print(
            f"{r['label']}: {r['bytes']} bytes, {r['matches']} matches, "
            f"error_len={r.get('error_len', 'n/a')}, identical={r['identical']}"
        )
        print(f"  old: {fmt_ms(r['old_ms'])}")
        print(f"  new: {fmt_ms(r['new_ms'])}")
        if r["old_ms"] and r["new_ms"]:
            speedup = statistics.median(r["old_ms"]) / statistics.median(r["new_ms"])
            print(f"  speedup (median): {speedup:.1f}x")
        if not r["identical"]:
            print("  ERROR STRINGS DIFFER", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
