#!/usr/bin/env python3
"""Benchmark connect-token caching / lane singleflight / parallel media
prewarm / wake backoff, before vs after, against a local fake gateway.

The harness is the ignored `token_connect_bench` test in
`crates/mused-core/tests/token_connect.rs`: an axum HTTP fake
(auth/check, session, hatch/token, hatch/vm/wake) plus a Noise-XX
WebSocket fake, both on 127.0.0.1. No live account, no network beyond
loopback, no real config (fresh temp config per run). Each RPC unit
(HTTP call, WS attempt, VM RPC) sleeps 50ms, so elapsed time tracks the
connect-chain shape: auth/check + hatch + WS per cold lane before, one
shared auth/check + hatch + WS per lane after; wake polls sleep a flat
3s before vs 250ms doubling to a 3s cap after.

Build the slim release test binaries (only this test target) and copy
them aside. The "before" binary is the behavior-preserving
endpoints-seam commit with this harness file copied in (the harness uses
only public API present in that commit); the "after" binary is the
optimization commit:

    export CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r2f-token
    export TMPDIR=/tmp/mused-r2f-token/tmp
    flock /home/yodeput/.cache/mused-10wh/bench.lock \
        cargo test --release -p mused-core --test token_connect --no-run
    cp "$CARGO_TARGET_DIR/release/deps/token_connect-<hash>" /tmp/.../after
    # in a separate checkout of the seam commit, copy token_connect.rs in,
    # repeat the build, copy the binary to /tmp/.../before

Then run:

    token-connect.py --before-bin PATH --after-bin PATH [--reps 5]
                     [--tmp-root DIR] [--only SUBSTRING] [--delay-ms 50]

Scenarios (typical + extreme, interleaved rep by rep):
  cold_command_media      cold main command, then first media use
  prewarm_media_first_use prewarm, then media first use (first_use_ms)
  concurrent16_cold       16 concurrent cold same-lane connects
  wake_typical            auto-wake, VM refuses 1 WS attempt then ready
  wake_extreme            auto-wake, VM refuses 4 WS attempts then ready

Asserts errors=0, identical normalized output/checksum before vs after,
stable RPC counts per side, and exactly one auth/check after.
"""

import argparse
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "cold_command_media",
    "prewarm_media_first_use",
    "concurrent16_cold",
    "wake_typical",
    "wake_extreme",
]
COUNT_KEYS = ["auth", "session", "hatch", "wake", "ws_attempts", "ws_ok", "rpc"]


def run_once(binary, scenario, delay_ms, tmp_root):
    run_dir = tempfile.mkdtemp(prefix="token-connect-", dir=tmp_root)
    env = {k: v for k, v in os.environ.items() if not k.startswith("MUSED_")}
    env["TMPDIR"] = run_dir
    env["MUSED_TOKEN_CONNECT_SCENARIO"] = scenario
    env["MUSED_TOKEN_CONNECT_DELAY_MS"] = str(delay_ms)
    try:
        proc = subprocess.run(
            [binary, "token_connect_bench", "--exact", "--ignored", "--nocapture"],
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
        )
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)
    for line in proc.stdout.splitlines():
        if line.startswith("TOKEN_CONNECT_BENCH_JSON "):
            return json.loads(line[len("TOKEN_CONNECT_BENCH_JSON "):])
    raise SystemExit(
        f"no bench JSON from {binary} scenario={scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def median_range(values):
    return statistics.median(values), min(values), max(values)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--tmp-root", default=None)
    parser.add_argument("--only", default=None, help="scenario substring filter")
    parser.add_argument("--delay-ms", type=int, default=50)
    args = parser.parse_args()
    if args.reps < 1:
        raise SystemExit("--reps must be >= 1")

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="token-connect-bench-")
    os.makedirs(tmp_root, exist_ok=True)
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    if not scenarios:
        raise SystemExit(f"no scenario matches {args.only!r}")

    print(
        f"fake gateway 127.0.0.1 only; {args.delay_ms}ms per RPC unit; "
        f"reps={args.reps} interleaved before/after"
    )
    failures = []
    for scenario in scenarios:
        runs = {"before": [], "after": []}
        for rep in range(args.reps):
            order = ["before", "after"] if rep % 2 == 0 else ["after", "before"]
            for side in order:
                binary = args.before_bin if side == "before" else args.after_bin
                runs[side].append(run_once(binary, scenario, args.delay_ms, tmp_root))

        for side in ("before", "after"):
            errors = sum(r["errors"] for r in runs[side])
            if errors:
                failures.append(f"{scenario}/{side}: errors={errors}")
            checksums = {r["checksum"] for r in runs[side]}
            if len(checksums) != 1:
                failures.append(f"{scenario}/{side}: unstable checksum {checksums}")
            for key in COUNT_KEYS:
                values = {r[key] for r in runs[side]}
                if len(values) != 1:
                    failures.append(f"{scenario}/{side}: unstable {key} {values}")
        if runs["before"][0]["checksum"] != runs["after"][0]["checksum"]:
            failures.append(
                f"{scenario}: output differs before={runs['before'][0]['output']!r} "
                f"after={runs['after'][0]['output']!r}"
            )
        if runs["after"][0]["auth"] != 1:
            failures.append(
                f"{scenario}/after: auth={runs['after'][0]['auth']}, expected exactly 1"
            )
        if scenario == "concurrent16_cold":
            for side in ("before", "after"):
                if runs[side][0]["hatch"] != 1:
                    failures.append(
                        f"{scenario}/{side}: hatch={runs[side][0]['hatch']}, expected 1"
                    )

        b_med, b_lo, b_hi = median_range([r["ms"] for r in runs["before"]])
        a_med, a_lo, a_hi = median_range([r["ms"] for r in runs["after"]])
        counts = " ".join(
            f"{key} {runs['before'][0][key]}->{runs['after'][0][key]}"
            for key in COUNT_KEYS
        )
        errors = sum(r["errors"] for r in runs["before"] + runs["after"])
        print(
            f"{scenario:24s} before {b_med:8.1f}ms [{b_lo:.1f}..{b_hi:.1f}] "
            f"after {a_med:8.1f}ms [{a_lo:.1f}..{a_hi:.1f}] "
            f"speedup {b_med / a_med:5.2f}x  {counts} errors={errors}"
        )
        if runs["before"][0]["first_use_ms"] is not None:
            fb_med, fb_lo, fb_hi = median_range(
                [r["first_use_ms"] for r in runs["before"]]
            )
            fa_med, fa_lo, fa_hi = median_range(
                [r["first_use_ms"] for r in runs["after"]]
            )
            print(
                f"{'  media first use':24s} before {fb_med:8.1f}ms [{fb_lo:.1f}..{fb_hi:.1f}] "
                f"after {fa_med:8.1f}ms [{fa_lo:.1f}..{fa_hi:.1f}] "
                f"speedup {fb_med / fa_med:5.2f}x"
            )

    if failures:
        print("FAIL:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print("all scenarios: errors=0, identical output, stable RPC counts")
    return 0


if __name__ == "__main__":
    sys.exit(main())
