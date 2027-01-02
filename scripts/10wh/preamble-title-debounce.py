#!/usr/bin/env python3
"""Interleaved before/after bench for streaming preamble + title + debounce.

Runs the ignored `preamble_bench` harness in
crates/mused-acp/tests/preamble_title_debounce.rs from two release test
binaries (before = base + harness, after = fix + harness):

  spaced_typical_100    100 spaced main-text deltas
  spaced_extreme_10000  10,000 spaced main-text deltas
  burst_control_10000   10,000 drain-available deltas (control)
  title_200ms           prompt-return latency, sessions.get delayed 200ms
  debounce_trickle      complete tool call + trailing text every 100ms,
                        400ms dispatch debounce, no message_done

Fake stream/backend only. Asserts per scenario: binary sha256 differ,
output hash / tool calls / resources identical across sides, errors == 0;
update counts and text length identical except debounce_trickle, where
trailing text consumed differs by design (hash covers the dispatched
call). Reports median + range elapsed ms and speedup.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = [
    "spaced_typical_100",
    "spaced_extreme_10000",
    "burst_control_10000",
    "title_200ms",
    "debounce_trickle",
]


def sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary: str, scenario: str) -> dict:
    env = dict(os.environ)
    env["MUSED_PREAMBLE_BENCH_SCENARIO"] = scenario
    proc = subprocess.run(
        [binary, "preamble_bench", "--ignored", "--exact", "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("PREAMBLE_BENCH_JSON "):
            return json.loads(line[len("PREAMBLE_BENCH_JSON "):])
    raise SystemExit(
        f"no PREAMBLE_BENCH_JSON from {binary} {scenario} "
        f"(rc={proc.returncode})\n{proc.stdout[-2000:]}\n{proc.stderr[-2000:]}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin", required=True)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--only", default="", help="substring filter on scenario")
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be >= 5")
    before_sha = sha256(args.before_bin)
    after_sha = sha256(args.after_bin)
    if before_sha == after_sha:
        raise SystemExit("before/after binary sha256 identical; refusing to bench")
    scenarios = [s for s in SCENARIOS if args.only in s]
    print(
        "fake stream/backend only; "
        f"reps={args.reps} interleaved; sha before={before_sha[:12]} after={after_sha[:12]}"
    )
    print(
        f"{'scenario':<22} {'before ms median [range]':<32} "
        f"{'after ms median [range]':<32} {'speedup':<8} detail"
    )
    for scenario in scenarios:
        before, after = [], []
        for _ in range(args.reps):
            before.append(run_once(args.before_bin, scenario))
            after.append(run_once(args.after_bin, scenario))
        for side, rows in (("before", before), ("after", after)):
            if any(r["errors"] != 0 for r in rows):
                raise SystemExit(f"{scenario} {side}: errors != 0: {rows}")
            hashes = {r["output_hash"] for r in rows}
            if len(hashes) != 1:
                raise SystemExit(f"{scenario} {side}: output hash unstable {hashes}")
        for key in ("output_hash", "tool_calls", "resources"):
            if before[0][key] != after[0][key]:
                raise SystemExit(
                    f"{scenario}: {key} differs before={before[0][key]} after={after[0][key]}"
                )
        if scenario != "debounce_trickle":
            for key in ("message_updates", "total_updates", "text_len", "titles"):
                if before[0][key] != after[0][key]:
                    raise SystemExit(
                        f"{scenario}: {key} differs before={before[0][key]} after={after[0][key]}"
                    )
        b_ms = [r["elapsed_ms"] for r in before]
        a_ms = [r["elapsed_ms"] for r in after]
        b_med, a_med = statistics.median(b_ms), statistics.median(a_ms)
        print(
            f"{scenario:<22} "
            f"{b_med:8.2f} [{min(b_ms):.2f}..{max(b_ms):.2f}]{'':<10} "
            f"{a_med:8.2f} [{min(a_ms):.2f}..{max(a_ms):.2f}]{'':<10} "
            f"{b_med / a_med:6.2f}x  "
            f"msg {before[0]['message_updates']}->{after[0]['message_updates']}, "
            f"total {before[0]['total_updates']}->{after[0]['total_updates']}, "
            f"text {before[0]['text_len']}->{after[0]['text_len']}B, "
            f"hash #{before[0]['output_hash']}, errors 0"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
