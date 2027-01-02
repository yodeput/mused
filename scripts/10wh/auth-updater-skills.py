#!/usr/bin/env python3
"""Benchmark auth/CDP/updater/skills wins before vs after.

Wins: auth verify joins auth/check + session; CDP discovery probes
candidates in parallel (candidate priority preserved) and the login
cookie poll ticks faster; the updater overlaps SHA256SUMS + asset
download and hashes while streaming instead of re-reading the archive;
skills cached-hit key resolution is cheaper and miss-rescan / fresh
listing probe + read descriptions in parallel.

The harness is the ignored `auth_updater_skills_bench` test in
mused-core (fake loopback servers + temp fixtures only; no live
account, browser, GitHub, or real skills). It uses only public API
present at base 0d933c1, so the before binary is that base with this
harness file and its `[[test]]` Cargo entry copied in.

Build both slim release test binaries and copy them aside:

    export CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r5-auth
    export TMPDIR=/tmp
    export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_LTO=false
    export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 CARGO_INCREMENTAL=false
    flock /home/yodeput/.cache/mused-10wh/bench.lock \
        cargo test --release -p mused-core --features bench \
        --test auth_updater_skills_bench --no-run
    cp "$CARGO_TARGET_DIR/release/deps/auth_updater_skills_bench-<hash>" /tmp/after
    # repeat in a base-0d933c1 checkout with the harness copied in -> /tmp/before

Then run (reps >= 5, interleaved before/after per scenario):

    auth-updater-skills.py --before-bin PATH --after-bin PATH [--reps 5]
                           [--only SUBSTRING] [--tmp-root DIR]

Asserts the two binaries' sha256 differ, every scenario's normalized
checksum is identical before vs after, and errors = 0 everywhere.
Reports median + range ms/op per side and the speedup.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "auth_verify_typical",
    "auth_verify_extreme",
    "cdp_discovery_typical",
    "cdp_discovery_extreme",
    "cdp_poll_typical",
    "cdp_poll_extreme",
    "updater_typical",
    "updater_extreme",
    "skills_hit_typical",
    "skills_hit_extreme",
    "skills_miss_typical",
    "skills_miss_extreme",
    "skills_listing_typical",
    "skills_listing_extreme",
]


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario, tmp_root):
    env = {k: v for k, v in os.environ.items() if not k.startswith("MUSED_")}
    env["MUSED_AUTH_UPDATER_SKILLS_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "auth_updater_skills_bench",
         "--nocapture", "--test-threads=1"],
        capture_output=True,
        text=True,
        env=env,
        timeout=600,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"no BENCH_JSON from {binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_side(runs):
    ms = sorted(r["ms_per_op"] for r in runs)
    return f"{statistics.median(ms):9.4f} [{ms[0]:.4f}..{ms[-1]:.4f}]"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--only", help="substring filter over scenario names")
    ap.add_argument("--tmp-root")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")
    before_sha = sha256_file(args.before_bin)
    after_sha = sha256_file(args.after_bin)
    print(f"before sha256 {before_sha}")
    print(f"after  sha256 {after_sha}")
    if before_sha == after_sha:
        print("FAILURE: before/after binaries are identical", file=sys.stderr)
        return 1

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="auth-updater-skills-bench-")
    os.makedirs(tmp_root, exist_ok=True)
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    if not scenarios:
        ap.error(f"no scenario matches {args.only!r}")
    failures = []

    try:
        print(f"loadavg {os.getloadavg()}")
    except OSError:
        pass
    print(f"reps={args.reps} interleaved before/after")
    print(
        f"{'scenario':<26} {'ops':>5} {'before ms/op median [range]':>34} "
        f"{'after ms/op median [range]':>34} {'speedup':>8}"
    )
    for scenario in scenarios:
        before, after = [], []
        for _ in range(args.reps):
            before.append(run_once(args.before_bin, scenario, tmp_root))
            after.append(run_once(args.after_bin, scenario, tmp_root))
        checksums = {r["checksum"] for r in before + after}
        errors = sum(r["errors"] for r in before + after)
        if len(checksums) != 1:
            failures.append(f"{scenario}: checksums differ: {checksums}")
        if errors:
            failures.append(f"{scenario}: errors={errors}")
        if len({r["ops"] for r in before + after}) != 1:
            failures.append(f"{scenario}: ops differ")
        b_med = statistics.median([r["ms_per_op"] for r in before])
        a_med = statistics.median([r["ms_per_op"] for r in after])
        speedup = b_med / a_med if a_med > 0 else float("inf")
        print(
            f"{scenario:<26} {before[0]['ops']:>5} {fmt_side(before):>34} "
            f"{fmt_side(after):>34} {speedup:7.2f}x",
            flush=True,
        )

    if failures:
        print("\nFAILURES:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("OK: identical checksums, 0 errors, binary sha256 differ")
    return 0


if __name__ == "__main__":
    sys.exit(main())
