#!/usr/bin/env python3
"""Benchmark gateway encrypt/reassembly + SSE parsing, before vs after.

Harness: ignored `gateway_sse_bench` test in
`crates/mused-acp/tests/gateway_sse_bench.rs` (public API present at
base 0d933c1, so the before binary is base + harness commit and the
after binary is the optimization commit; same harness file both
sides). Fakes only, loopback only: a Noise-XX WebSocket gateway echo
server and local HTTP/SSE MCP servers. No live account, no network
beyond 127.0.0.1.

Build the slim release test binaries (only this test target), copy
them aside, verify their sha256 differ (this script asserts it), then
run interleaved reps:

    export CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r5-gateway
    export TMPDIR=/tmp
    export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
    export CARGO_INCREMENTAL=false
    flock /home/yodeput/.cache/mused-10wh/bench.lock \
        cargo test --release -p mused-acp --features bench \
            --test gateway_sse_bench --no-run
    cp "$CARGO_TARGET_DIR/release/deps/gateway_sse_bench-<hash>" /tmp/.../after
    # check out the harness commit (base + harness), repeat, copy to before
    flock /home/yodeput/.cache/mused-10wh/bench.lock \
        python3 scripts/10wh/gateway-sse.py \
            --before-bin /tmp/.../before --after-bin /tmp/.../after --reps 7
    rm -rf "$CARGO_TARGET_DIR"

Scenarios (typical + extreme, interleaved rep by rep, order flips):
  rpc_typical                    20x16 concurrent ~256B gateway RPCs
  rpc_extreme_10mib_interleaved  4 concurrent RPCs, 10MiB up + 10MiB
                                 down, reply Noise chunks interleaved
  sse_typical                    20x16 concurrent small HTTP MCP calls,
                                 replies as text/event-stream
  sse_extreme_1mib               8 legacy-SSE calls, 1MiB JSON event
                                 + 512 heartbeat comment lines each

Asserts reps >= 5, binary sha256 differ, errors=0, and identical
checksum/bytes before vs after. Reports median + range per side.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "rpc_typical",
    "rpc_extreme_10mib_interleaved",
    "sse_typical",
    "sse_extreme_1mib",
]


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario):
    env = {k: v for k, v in os.environ.items() if not k.startswith("MUSED_")}
    env["TMPDIR"] = "/tmp"
    env["MUSED_GATEWAY_SSE_SCENARIO"] = scenario
    proc = subprocess.run(
        [binary, "gateway_sse_bench", "--exact", "--ignored", "--nocapture"],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("GATEWAY_SSE_BENCH_JSON "):
            return json.loads(line[len("GATEWAY_SSE_BENCH_JSON "):])
    raise SystemExit(
        f"no bench JSON from {binary} scenario={scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def median_range(values):
    return statistics.median(values), min(values), max(values)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--reps", type=int, default=7)
    parser.add_argument("--only", default=None, help="scenario substring filter")
    args = parser.parse_args()
    if args.reps < 5:
        raise SystemExit("--reps must be >= 5")
    for path in (args.before_bin, args.after_bin):
        if not os.access(path, os.X_OK):
            print(f"error: not executable: {path}", file=sys.stderr)
            return 2
    before_sha = sha256_of(args.before_bin)
    after_sha = sha256_of(args.after_bin)
    print(f"before sha256 {before_sha}")
    print(f"after  sha256 {after_sha}")
    if before_sha == after_sha:
        print("FAIL: before/after binary sha256 identical", file=sys.stderr)
        return 1
    try:
        load = " ".join("%.2f" % v for v in os.getloadavg())
    except OSError:
        load = "unknown"
    print(f"loadavg at start: {load}; reps={args.reps} interleaved before/after")
    print("fake: Noise gateway echo + local HTTP/SSE MCP servers, 127.0.0.1 only")

    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    failures = []
    for scenario in scenarios:
        runs = {"before": [], "after": []}
        for rep in range(args.reps):
            order = ["before", "after"] if rep % 2 == 0 else ["after", "before"]
            for side in order:
                binary = args.before_bin if side == "before" else args.after_bin
                runs[side].append(run_once(binary, scenario))
        for side in ("before", "after"):
            errors = sum(r["errors"] for r in runs[side])
            if errors:
                failures.append(f"{scenario}/{side}: errors={errors}")
            for key in ("checksum", "bytes"):
                values = {r[key] for r in runs[side]}
                if len(values) != 1:
                    failures.append(f"{scenario}/{side}: unstable {key} {values}")
        if runs["before"][0]["checksum"] != runs["after"][0]["checksum"]:
            failures.append(
                f"{scenario}: checksum differs "
                f"before={runs['before'][0]['checksum']} after={runs['after'][0]['checksum']}"
            )
        if runs["before"][0]["bytes"] != runs["after"][0]["bytes"]:
            failures.append(
                f"{scenario}: bytes differ "
                f"before={runs['before'][0]['bytes']} after={runs['after'][0]['bytes']}"
            )
        b_med, b_lo, b_hi = median_range([r["ms"] for r in runs["before"]])
        a_med, a_lo, a_hi = median_range([r["ms"] for r in runs["after"]])
        errors = sum(r["errors"] for r in runs["before"] + runs["after"])
        print(
            f"{scenario:32s} before {b_med:9.2f}ms [{b_lo:.2f}..{b_hi:.2f}] "
            f"after {a_med:9.2f}ms [{a_lo:.2f}..{a_hi:.2f}] "
            f"speedup {b_med / a_med:5.2f}x bytes={runs['after'][0]['bytes']} "
            f"checksum={runs['after'][0]['checksum']} errors={errors}"
        )
    if failures:
        print("FAIL:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("all scenarios: errors=0, identical checksum/bytes, sha256 differ")
    return 0


if __name__ == "__main__":
    sys.exit(main())
