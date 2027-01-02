#!/usr/bin/env python3
"""Benchmark the R3 wins before vs after (restored bench companions).

The six R3 commits deleted their bench harnesses before committing:
  dc1ed47 fuzzy closest-region      bf4f687 desktop screenshot cache
  3078393 history extract/reconcile 2cc0a3b gateway writer/reader
  006a622 sessions.list/slash/discovery
  3f0acb0 egress filter/redact/held scan
Equivalent ignored harnesses now live in
crates/mused-acp/tests/r3_bench.rs and
crates/mused-core/tests/r3_bench.rs. They use only public API
present at base 33a0dab (parent of the six R3 commits), so build
the before binaries by copying both harness files into a 33a0dab
checkout, build the after binaries here
(`cargo test --release -p mused-acp --features bench --test r3_bench --no-run`
and `cargo test --release -p mused-core --features bench --test r3_bench --no-run`;
the before checkout predates the bench feature, so build it without
`--features bench` or copy the Cargo.toml gating too), copy all four test
binaries aside, then run:

    r3.py --before-acp-bin PATH --after-acp-bin PATH \
          --before-core-bin PATH --after-core-bin PATH [--reps 5]

Either pair may be omitted to smoke one side only (no speedup or
checksum comparison then). Scenarios, typical + extreme per area:
  acp:  fuzzy-typical/extreme/success, desktop-typical/extreme,
        slash-status, egress-typical/extreme, held-bracket
  core: history-typical/extreme, gateway-typical/extreme,
        sessions-typical/extreme, discovery-extreme,
        redact-typical/extreme
Before/after reps interleave per scenario (>=5).

Faked: temp workspace files, generated gradient PNG frames (no live
desktop), in-process fake backend, fake Noise gateway and fake
chunk HTTP server on 127.0.0.1, temp HOME/config/data. No live
account, network, desktop, or config is touched. Desktop standby
fetch-once / wait-decay / typing-pace have no pre-R3 public API to
time and are not covered; gateway-extreme uses the original 16MiB
bulk total as 64 concurrent writers instead of the 1ms/chunk
throttle + ping probe.

Asserts: before/after binary sha256 differ (per pair), errors == 0,
checksum stable across reps and identical before/after. Mechanism
counts (rpc, ws_frames, polls, wire_bytes, max_in_flight) are
reported as before->after medians, not asserted equal: several are
the win itself (sessions rpc 5->1, discovery wire bytes, slash
max_in_flight 1->2). Prints median and range per scenario. Exits
nonzero on any assertion failure.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

ACP_SCENARIOS = [
    "fuzzy-typical",
    "fuzzy-extreme",
    "fuzzy-success",
    "desktop-typical",
    "desktop-extreme",
    "slash-status",
    "egress-typical",
    "egress-extreme",
    "held-bracket",
]
CORE_SCENARIOS = [
    "history-typical",
    "history-extreme",
    "gateway-typical",
    "gateway-extreme",
    "sessions-typical",
    "sessions-extreme",
    "discovery-extreme",
    "redact-typical",
    "redact-extreme",
]
COUNT_KEYS = ["rpc", "ws_frames", "polls", "wire_bytes", "max_in_flight", "prompts", "decides"]


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_bench(binary, scenario, tmp_root):
    env = dict(os.environ)
    env["MUSED_R3_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    # Keep desktop/session state out of the bench process.
    for key in ("WAYLAND_DISPLAY", "DISPLAY", "AT_SPI_BUS_ADDRESS",
                "DBUS_SESSION_BUS_ADDRESS", "XDG_SESSION_TYPE"):
        env.pop(key, None)
    proc = subprocess.run(
        [binary, "--ignored", "--exact", "r3_bench", "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=600,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("R3_BENCH_JSON "):
            return json.loads(line[len("R3_BENCH_JSON "):])
    raise RuntimeError(
        f"no R3_BENCH_JSON from {binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def summarize(runs):
    ms = [r["ms"] for r in runs]
    return statistics.median(ms), min(ms), max(ms)


def counts_summary(before_runs, after_runs):
    parts = []
    for key in COUNT_KEYS:
        before = [r.get("counts", {}).get(key) for r in before_runs]
        after = [r.get("counts", {}).get(key) for r in after_runs]
        if any(v is not None for v in before + after):
            b = statistics.median([v for v in before if v is not None]) if any(
                v is not None for v in before) else "-"
            a = statistics.median([v for v in after if v is not None]) if any(
                v is not None for v in after) else "-"
            if isinstance(b, float) and b.is_integer():
                b = int(b)
            if isinstance(a, float) and a.is_integer():
                a = int(a)
            parts.append(f"{key} {b}->{a}")
    return ", ".join(parts)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-acp-bin")
    ap.add_argument("--after-acp-bin")
    ap.add_argument("--before-core-bin")
    ap.add_argument("--after-core-bin")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--only", help="substring filter on scenario name")
    ap.add_argument("--tmp-root")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")
    if not any([args.before_acp_bin, args.after_acp_bin,
                args.before_core_bin, args.after_core_bin]):
        ap.error("give at least one bench binary")

    failures = []
    for label, before, after in [
        ("acp", args.before_acp_bin, args.after_acp_bin),
        ("core", args.before_core_bin, args.after_core_bin),
    ]:
        if before and after and sha256_file(before) == sha256_file(after):
            failures.append(f"{label} before/after sha256 identical")

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="r3-bench-")
    os.makedirs(tmp_root, exist_ok=True)

    jobs = []  # (scenario, before_bin, after_bin)
    for scenario in ACP_SCENARIOS:
        jobs.append((scenario, args.before_acp_bin, args.after_acp_bin))
    for scenario in CORE_SCENARIOS:
        jobs.append((scenario, args.before_core_bin, args.after_core_bin))
    jobs = [j for j in jobs if j[1] or j[2]]
    if args.only:
        jobs = [j for j in jobs if args.only in j[0]]
        if not jobs:
            ap.error(f"no scenario matches --only {args.only}")

    print(f"{'scenario':<20} {'before med (range) ms':<34} "
          f"{'after med (range) ms':<34} speedup  counts")
    for scenario, before_bin, after_bin in jobs:
        before_runs, after_runs = [], []
        for _ in range(args.reps):  # interleaved
            if before_bin:
                before_runs.append(run_bench(before_bin, scenario, tmp_root))
            if after_bin:
                after_runs.append(run_bench(after_bin, scenario, tmp_root))
        for label, runs in [("before", before_runs), ("after", after_runs)]:
            if not runs:
                continue
            if any(r["errors"] != 0 for r in runs):
                failures.append(f"{scenario} {label} errors != 0: {runs}")
            if len({r["checksum"] for r in runs}) != 1:
                failures.append(f"{scenario} {label} checksum unstable")
        if before_runs and after_runs and \
                before_runs[0]["checksum"] != after_runs[0]["checksum"]:
            failures.append(
                f"{scenario} checksum differs "
                f"before={before_runs[0]['checksum']} "
                f"after={after_runs[0]['checksum']}"
            )
        def cell(runs):
            if not runs:
                return f"{'-':<34}"
            med, lo, hi = summarize(runs)
            return f"{med:>9.2f} ({lo:.2f}-{hi:.2f}){'':<8}"
        speedup = "-"
        if before_runs and after_runs:
            speedup = f"{summarize(before_runs)[0] / summarize(after_runs)[0]:.2f}x"
        print(f"{scenario:<20} {cell(before_runs)} {cell(after_runs)} "
              f"{speedup:<8} {counts_summary(before_runs, after_runs)}")

    if failures:
        print("\nFAILURES:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("all assertions passed (errors=0, identical checksums, sha differ)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
