#!/usr/bin/env python3
"""Benchmark scan/hash/media wins before vs after.

Build the ignored release bench harnesses before and after the change
(they use only public API present at base 3f0acb0, so the before
binaries are built by copying the harness files into a base checkout),
copy both pairs of test binaries aside, verify their sha256 differ,
then run. After-side builds need the bench feature:
`cargo test --release -p mused-core --features bench --test scan_media_bench --no-run`
and `cargo test --release -p mused-acp --features bench --test scan_read_bench --no-run`
(the before checkout predates the feature; build it without the flag
or copy the Cargo.toml gating too):

    scan-media.py --before-bin PATH --after-bin PATH \
        --before-read-bin PATH --after-read-bin PATH \
        [--before-cli PATH --after-cli PATH] [--reps 5]

--before-bin/--after-bin are the `scan_media_bench` test binaries
(mused-core); --before-read-bin/--after-read-bin are the
`scan_read_bench` test binaries (mused-acp). The optional CLI pair
adds the near-cap `push-cwd --dry-run` scenario (no-hash preview)
against a fixture this script generates.

Scenarios: typical = unchanged push (40x256KiB), read (2MiB),
media2 (2 downloads @50ms RPC); extreme = near-cap unchanged push
(99x256KiB ~= 25MiB cap), 16MiB read, media8 (8 downloads).
Before/after reps interleave per scenario (>=5 by default).

Asserts: binary sha256 differ, errors == 0, identical result checksum
before/after, after media max in-flight <= 4. Prints median and range
per scenario. Exits nonzero on any assertion failure.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time

CORE_SCENARIOS = [
    "typical-push-unchanged",
    "typical-media2",
    "extreme-near-cap",
    "extreme-media8",
]
READ_SCENARIOS = ["typical-read", "extreme-16mib-read"]


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_bench(binary, test_name, env_key, scenario, tmp_root):
    env = dict(os.environ)
    env[env_key] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", test_name, "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=600,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("BENCH_JSON "):
            return json.loads(line[len("BENCH_JSON "):])
    raise RuntimeError(
        f"no BENCH_JSON from {binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def run_dry_run(cli, fixture):
    start = time.perf_counter()
    proc = subprocess.run(
        [cli, "--json", "push-cwd", fixture, "--dry-run"],
        capture_output=True,
        text=True,
        timeout=600,
    )
    ms = (time.perf_counter() - start) * 1000.0
    if proc.returncode != 0:
        raise RuntimeError(f"dry-run failed rc={proc.returncode}: {proc.stderr[-1000:]}")
    payload = json.loads(proc.stdout)
    # cwd differs by fixture path only; compare the file listing.
    listing = json.dumps(
        {k: payload[k] for k in ("ok", "dry_run", "total_files", "total_bytes", "files")},
        sort_keys=True,
    )
    return {
        "ms": ms,
        "errors": 0 if payload.get("ok") else 1,
        "checksum": hashlib.sha256(listing.encode()).hexdigest(),
    }


def summarize(runs):
    ms = [r["ms"] for r in runs]
    return statistics.median(ms), min(ms), max(ms)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--before-read-bin", required=True)
    ap.add_argument("--after-read-bin", required=True)
    ap.add_argument("--before-cli")
    ap.add_argument("--after-cli")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--only")
    ap.add_argument("--tmp-root")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")
    if bool(args.before_cli) != bool(args.after_cli):
        ap.error("--before-cli and --after-cli must be given together")

    failures = []
    for label, before, after in [
        ("core", args.before_bin, args.after_bin),
        ("read", args.before_read_bin, args.after_read_bin),
        ("cli", args.before_cli, args.after_cli),
    ]:
        if before and sha256_file(before) == sha256_file(after):
            failures.append(f"{label} before/after sha256 identical")

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="scan-media-bench-")
    os.makedirs(tmp_root, exist_ok=True)

    jobs = []  # (scenario, runner)
    for scenario in CORE_SCENARIOS:
        jobs.append((scenario, lambda b, s=scenario: run_bench(
            b, "scan_media_bench", "MUSED_SCAN_MEDIA_BENCH_SCENARIO", s, tmp_root)))
    for scenario in READ_SCENARIOS:
        jobs.append((scenario, lambda b, s=scenario: run_bench(
            b, "scan_read_bench", "MUSED_SCAN_READ_BENCH_SCENARIO", s, tmp_root)))
    # Map scenario -> (before, after) binaries.
    bins = {}
    for scenario in CORE_SCENARIOS:
        bins[scenario] = (args.before_bin, args.after_bin)
    for scenario in READ_SCENARIOS:
        bins[scenario] = (args.before_read_bin, args.after_read_bin)

    fixture = None
    if args.before_cli:
        fixture = os.path.join(tmp_root, "dryrun-fixture")
        os.makedirs(os.path.join(fixture, "src"), exist_ok=True)
        block = bytes(range(256)) * 1024  # 256 KiB
        for i in range(99):
            with open(os.path.join(fixture, "src", f"f{i:03}.bin"), "wb") as f:
                f.write(block)
        jobs.append(("extreme-dry-run", lambda b: run_dry_run(b, fixture)))
        bins["extreme-dry-run"] = (args.before_cli, args.after_cli)

    if args.only:
        jobs = [j for j in jobs if j[0] == args.only]
        if not jobs:
            ap.error(f"unknown scenario {args.only}")

    print(f"{'scenario':<26} {'before med (range) ms':<34} {'after med (range) ms':<34} speedup")
    for scenario, runner in jobs:
        before_bin, after_bin = bins[scenario]
        before_runs, after_runs = [], []
        for _ in range(args.reps):  # interleaved
            before_runs.append(runner(before_bin))
            after_runs.append(runner(after_bin))
        for label, runs in [("before", before_runs), ("after", after_runs)]:
            if any(r["errors"] != 0 for r in runs):
                failures.append(f"{scenario} {label} errors != 0: {runs}")
            if len({r["checksum"] for r in runs}) != 1:
                failures.append(f"{scenario} {label} checksum unstable")
        if before_runs[0]["checksum"] != after_runs[0]["checksum"]:
            failures.append(
                f"{scenario} checksum differs before={before_runs[0]['checksum']} "
                f"after={after_runs[0]['checksum']}"
            )
        if "media" in scenario and any(
            r.get("max_in_flight", 0) > 4 for r in after_runs
        ):
            failures.append(f"{scenario} after max_in_flight > 4")
        b_med, b_lo, b_hi = summarize(before_runs)
        a_med, a_lo, a_hi = summarize(after_runs)
        print(
            f"{scenario:<26} {b_med:>9.2f} ({b_lo:.2f}-{b_hi:.2f}){'':<8} "
            f"{a_med:>9.2f} ({a_lo:.2f}-{a_hi:.2f}){'':<8} {b_med / a_med:.2f}x"
        )

    if failures:
        print("\nFAILURES:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("\nall assertions passed (errors=0, identical checksums, sha differ)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
