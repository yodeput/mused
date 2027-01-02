#!/usr/bin/env python3
"""Benchmark R7 workspace path resolve-once + edit/write clone/hash.

Build the ignored release bench harness (`localfs_resolve_r7_bench`
test in mused-acp, public API only so it compiles at base ec917cb)
before and after the change, copy both test binaries aside, verify
their sha256 differ, then run under the bench lock:

    flock /home/yodeput/.cache/mused-10wh/bench.lock -c \
      'TMPDIR=/tmp python3 scripts/10wh/localfs-resolve-r7.py \
         --before-bin PATH --after-bin PATH [--reps 5] [--only SUB]'

Scenarios (dispatch via call_tool_rich, so locations extraction +
tool resolution are both in the timed path; fixture resets untimed):
typical: read/list/move at depth 7, edit/write 20KB;
extreme: edit/write 5MB. Before/after invocations interleave rep by
rep with alternating order; report is median + range per side and the
speedup. Fails if any run errors, checksums (result text + serialized
diffs + locations) differ between sides, or binary sha256s match.
Fake/temp only: generated fixture tree, deleted afterwards unless
--keep; no account, network, or real config/data is touched.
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

# scenario -> timed iterations per invocation
SCENARIOS = {
    "read_depth7": 3000,
    "list_depth7": 3000,
    "move_depth7": 2000,
    "edit_20kb": 300,
    "write_20kb": 300,
    "edit_5mb": 40,
    "write_5mb": 40,
}
DEPTH7 = os.path.join("a", "b", "c", "d", "e", "f", "g")


def make_content(target_bytes):
    line = "alpha beta gamma delta epsilon zeta eta theta iota kappa\n"
    lines = []
    total = 0
    i = 0
    while total < target_bytes:
        text = f"{i:06d} {line}"
        lines.append(text)
        total += len(text)
        i += 1
    # Unique needle near the middle so edit search/replace is realistic.
    mid = len(lines) // 2
    lines[mid] = "NEEDLE_OLD unique line\n"
    return "".join(lines)


def make_fixture(root):
    deep = os.path.join(root, DEPTH7)
    os.makedirs(deep)
    os.makedirs(os.path.join(root, "bench-home"), exist_ok=True)
    with open(os.path.join(deep, "small.txt"), "w") as fh:
        fh.write("hello depth seven\nsecond line\n")
    for name in ("sibling-a.txt", "sibling-b.txt", "sibling-c.txt"):
        with open(os.path.join(deep, name), "w") as fh:
            fh.write("sibling\n")
    with open(os.path.join(deep, "move-src.txt"), "w") as fh:
        fh.write("move me\n")
    content_20kb = make_content(20 * 1024)
    content_5mb = make_content(5 * 1024 * 1024)
    for name, content in (
        ("edit-20kb.txt", content_20kb),
        ("write-20kb.txt", content_20kb),
        ("edit-5mb.txt", content_5mb),
        ("write-5mb.txt", content_5mb),
    ):
        with open(os.path.join(deep, name), "w") as fh:
            fh.write(content)


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario, fixture):
    env = dict(os.environ)
    env["MUSED_LOCALFS_R7_BENCH_SCENARIO"] = scenario
    env["MUSED_LOCALFS_R7_BENCH_DIR"] = fixture
    env["MUSED_LOCALFS_R7_BENCH_ITERS"] = str(SCENARIOS[scenario])
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "localfs_resolve_r7_bench",
         "--nocapture", "--test-threads=1"],
        env=env, capture_output=True, text=True, timeout=300,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("LOCALFS_R7_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("LOCALFS_R7_BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms"] for r in runs)
    return f"{statistics.median(ms):10.3f} [{ms[0]:.3f}..{ms[-1]:.3f}]"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--tmp-root")
    ap.add_argument("--only", help="substring filter on scenario names")
    ap.add_argument("--keep", action="store_true", help="keep fixture tree")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))
        before_sha = sha256_of(args.before_bin)
        after_sha = sha256_of(args.after_bin)
        print(f"before sha256 {before_sha}")
        print(f"after  sha256 {after_sha}")
        if before_sha == after_sha:
            print("FAIL: before/after binary sha256 identical")
            return 1
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="localfs-r7-")
    os.makedirs(tmp_root, exist_ok=True)
    fixture = os.path.join(tmp_root, "ws")
    if os.path.exists(fixture):
        shutil.rmtree(fixture)
    make_fixture(fixture)
    failures = 0
    try:
        for scenario in scenarios:
            runs = {name: [] for name, _ in sides}
            for rep in range(args.reps):
                order = sides if rep % 2 == 0 else list(reversed(sides))
                for name, binary in order:
                    runs[name].append(run_once(binary, scenario, fixture))
            checksums = {r["checksum"] for side in runs.values() for r in side}
            errors = sum(r["errors"] for side in runs.values() for r in side)
            line = f"{scenario:14s} iters={SCENARIOS[scenario]:5d}"
            for name, _ in sides:
                line += f"  {name} {fmt_side(runs[name])} ms"
            if len(sides) == 2:
                before_med = statistics.median(r["ms"] for r in runs["before"])
                after_med = statistics.median(r["ms"] for r in runs["after"])
                line += f"  speedup {before_med / after_med:.2f}x"
            line += f"  checksum {next(iter(checksums))} errors={errors}"
            print(line, flush=True)
            if errors or len(checksums) != 1:
                failures += 1
                print(f"  FAIL: errors={errors} checksums={sorted(checksums)}")
    finally:
        if not args.keep and not args.tmp_root:
            shutil.rmtree(tmp_root, ignore_errors=True)
    if failures:
        print(f"FAIL: {failures} scenario(s)")
        return 1
    print("OK: checksums identical, errors=0")
    return 0


if __name__ == "__main__":
    sys.exit(main())
