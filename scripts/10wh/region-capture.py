#!/usr/bin/env python3
"""Benchmark Linux native region capture (grim -g / scrot -a) vs
full capture + in-process crop, before vs after.

Build the ignored release bench harness (`region_capture_bench` test
in mused-acp, `--features bench`; public API only so it compiles at
base 8a51418) before and after the change, copy both test binaries
aside, verify their sha256 differ, then run:

    region-capture.py --before-bin PATH --after-bin PATH [--reps 5]
                      [--tmp-root DIR] [--only SUBSTRING]

Slim build (only this test target; same flags both sides):
  flock /home/yodeput/.cache/mused-10wh/bench.lock -c 'TMPDIR=/tmp \
    CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r6-region \
    cargo test --release -p mused-acp --features bench \
      --test region_capture_bench --no-run'

Typical is a ref-zoom region 250x100 on 1080p (grim/Wayland and
scrot/X11); extreme is a small 120x60 region on 4K; plus a
full-frame control and two fallback scenarios (region argv fails /
returns 2x-scaled dims) where the after side must fall back to full
capture once and then stop retrying region capture (argv counts are
printed per side). Stub grim/scrot/xrandr only; no live desktop.
Before/after runs interleave rep by rep (>= 5 reps); the report gives
median + range per side and the speedup, and fails if any run errors,
the output checksums differ, or the binary hashes match.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "typical-grim-1080p",
    "typical-scrot-1080p",
    "extreme-grim-4k",
    "full-frame-control",
    "failure-fallback",
    "scale-mismatch-fallback",
]


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, scenario):
    env = dict(os.environ)
    # The harness stubs the desktop session through BuiltInDesktop env;
    # a real WAYLAND_DISPLAY in the process env would leak into the
    # capture backend selection.
    for key in ("WAYLAND_DISPLAY", "AT_SPI_BUS_ADDRESS"):
        env.pop(key, None)
    env["MUSED_REGION_CAPTURE_SCENARIO"] = scenario
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "region_capture_bench",
         "--nocapture", "--test-threads=1"],
        env=env, capture_output=True, text=True, timeout=600,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("REGION_CAPTURE_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("REGION_CAPTURE_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms_per_op"] for r in runs)
    return f"{statistics.median(ms):9.3f} [{ms[0]:.3f}..{ms[-1]:.3f}]"


def fmt_counts(runs):
    seen = {(r["counts"]["region_calls"], r["counts"]["full_calls"]) for r in runs}
    return "/".join(f"region={a},full={b}" for a, b in sorted(seen))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=5)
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
    print(f"{'scenario':26} {'shots':>5} {'before ms/op median [range]':>32} "
          f"{'after ms/op median [range]':>32} {'speedup':>8} counts before -> after")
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
        line = f"{scenario:26} {before[0]['iters']:>5} {fmt_side(before):>32}"
        if args.after_bin:
            after = results["after"]
            speedup = (statistics.median([r['ms_per_op'] for r in before]) /
                       statistics.median([r['ms_per_op'] for r in after]))
            line += f" {fmt_side(after):>32} {speedup:7.2f}x"
            line += f" {fmt_counts(before)} -> {fmt_counts(after)}"
            line += (f" fixture {before[0]['fixture_bytes']}B"
                     f" region {before[0]['region_fixture_bytes']}B"
                     f" argv {after[0]['counts']['argv']}")
        else:
            line += f" {fmt_counts(before)}"
        print(line, flush=True)
    if failures:
        print(f"FAIL: {failures} scenario(s) with checksum/error mismatch")
        return 1
    print("OK: identical checksums, 0 errors, sha256 differ" if args.after_bin
          else "OK: identical checksums, 0 errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())
