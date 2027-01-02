#!/usr/bin/env python3
"""Measure CI/test wall-clock wins (build/test time, NOT runtime perf).

Two modes, both interleaved rep-by-rep with alternating order and
median+range reporting, fake/temp only:

  exec  Run one test filter in a before/after pair of already-built
        test binaries and time whole-process wall (this is what CI
        pays per binary, including post-scenario shutdown/runtime
        drop). Asserts exit 0, identical passed/failed/ignored
        counts, and differing binary sha256.

          ci-test-perf.py exec --before-bin PATH --after-bin PATH \
              --filter steering_cancel_overlaps_prep_and_seq_flushes \
              [--reps 5] [--ignored]

        Either side may be omitted for a single-side smoke.

  cmd   Time a shell command in a before/after checkout pair (e.g.
        compile/clippy wall). The caller is responsible for making
        each rep comparable (e.g. `cargo clean -p <pkgs>` inside the
        command); this script only interleaves and reports.

          ci-test-perf.py cmd --before-dir DIR --after-dir DIR \
              --command 'cargo clippy --workspace --all-targets' \
              [--reps 3]

Build the test binaries slim, under the bench lock, e.g.:

    export CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r6-ci
    export TMPDIR=/tmp CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
    export CARGO_INCREMENTAL=false
    flock /home/yodeput/.cache/mused-10wh/bench.lock \
        cargo test -p mused-acp --test steering_seq_bench --no-run
"""

import argparse
import hashlib
import os
import re
import statistics
import subprocess
import sys
import time

RESULT_RE = re.compile(
    r"test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored"
)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def report(label, samples_s):
    med = statistics.median(samples_s)
    print(
        f"{label}: median {med:.3f}s range [{min(samples_s):.3f}..{max(samples_s):.3f}]s "
        f"samples={[round(s, 3) for s in samples_s]}"
    )
    return med


def run_exec(binary, filt, ignored):
    env = dict(os.environ, TMPDIR="/tmp")
    args = [binary, filt, "--exact", "--nocapture", "--test-threads=1"]
    if ignored:
        args.insert(2, "--ignored")
    start = time.perf_counter()
    proc = subprocess.run(args, env=env, capture_output=True, text=True, timeout=300)
    wall = time.perf_counter() - start
    m = RESULT_RE.search(proc.stdout)
    counts = tuple(int(g) for g in m.groups()) if m else None
    if proc.returncode != 0 or counts is None or counts[1] != 0:
        print(proc.stdout[-3000:], proc.stderr[-3000:], file=sys.stderr)
        raise SystemExit(f"FAIL {binary} rc={proc.returncode} counts={counts}")
    return wall, counts


def run_cmd(directory, command):
    env = dict(os.environ, TMPDIR="/tmp")
    start = time.perf_counter()
    proc = subprocess.run(
        command, shell=True, cwd=directory, env=env,
        capture_output=True, text=True, timeout=3600,
    )
    wall = time.perf_counter() - start
    if proc.returncode != 0:
        print(proc.stdout[-3000:], proc.stderr[-3000:], file=sys.stderr)
        raise SystemExit(f"FAIL cmd in {directory} rc={proc.returncode}")
    return wall


def interleaved(reps, sides):
    """sides: list of (label, callable()->wall). Returns {label: [walls]}."""
    samples = {label: [] for label, _ in sides}
    for rep in range(reps):
        order = sides if rep % 2 == 0 else list(reversed(sides))
        for label, fn in order:
            wall = fn()
            samples[label].append(wall)
            print(f"rep {rep + 1}/{reps} {label}: {wall:.3f}s", flush=True)
    return samples


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="mode", required=True)
    e = sub.add_parser("exec")
    e.add_argument("--before-bin")
    e.add_argument("--after-bin")
    e.add_argument("--filter", required=True)
    e.add_argument("--ignored", action="store_true")
    e.add_argument("--reps", type=int, default=5)
    c = sub.add_parser("cmd")
    c.add_argument("--before-dir", required=True)
    c.add_argument("--after-dir", required=True)
    c.add_argument("--command", required=True)
    c.add_argument("--reps", type=int, default=3)
    args = ap.parse_args()
    print(f"loadavg {os.getloadavg()}")

    if args.mode == "exec":
        sides = []
        counts = {}
        shas = {}
        for label, binary in (("before", args.before_bin), ("after", args.after_bin)):
            if not binary:
                continue
            shas[label] = sha256_file(binary)
            print(f"{label} sha256 {shas[label]} bin={binary}")
            def fn(binary=binary, label=label):
                wall, cnt = run_exec(binary, args.filter, args.ignored)
                counts.setdefault(label, cnt)
                assert counts[label] == cnt, (label, counts[label], cnt)
                return wall
            sides.append((label, fn))
        if len(shas) == 2:
            assert shas["before"] != shas["after"], "binaries identical"
        samples = interleaved(args.reps, sides)
        meds = {label: report(label, s) for label, s in samples.items()}
        print(f"counts (passed,failed,ignored): {counts}")
        if len(meds) == 2:
            assert counts["before"] == counts["after"], counts
            print(f"speedup {meds['before'] / meds['after']:.2f}x "
                  f"saved {meds['before'] - meds['after']:.3f}s/binary-exec")
    else:
        sides = [
            ("before", lambda: run_cmd(args.before_dir, args.command)),
            ("after", lambda: run_cmd(args.after_dir, args.command)),
        ]
        samples = interleaved(args.reps, sides)
        meds = {label: report(label, s) for label, s in samples.items()}
        print(f"speedup {meds['before'] / meds['after']:.2f}x "
              f"saved {meds['before'] - meds['after']:.3f}s")


if __name__ == "__main__":
    main()
