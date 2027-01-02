#!/usr/bin/env python3
"""Benchmark tool-result / tool-argument copy-chain removal.

Build the ignored release bench harness (`tool_copy_bench` test in
mused-acp, `--features bench`; public API only so it compiles at base
8a51418) before and after the change, copy both test binaries aside,
then run:

    tool-copy.py --before-bin PATH --after-bin PATH [--reps 7]
                 [--tmp-root DIR] [--only SUBSTRING]

Build discipline (own empty target dir, deleted after use; slim
release profile; bench lock so parallel seats do not skew timings):

    flock /home/yodeput/.cache/mused-10wh/bench.lock env TMPDIR=/tmp \
      CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r6-toolcopy \
      CARGO_PROFILE_RELEASE_LTO=false \
      CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
      CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=false \
      cargo test --release -p mused-acp --features bench \
        --test tool_copy_bench --no-run

Each invocation runs one scenario through the real agent dispatch
(parse -> permission planning -> lane execution -> emit) against a
fake HTTP MCP server on 127.0.0.1 and a mock backend/sink. No
account, external network, or real config/data are touched (temp
HOME/config/data/workspace inside the harness). Production default
result cap (16_000 chars) applies, so result text truncates.

Scenarios:
  typical  200 fake echo calls, 200B serialized arguments each,
           16KiB result text each
  extreme  32 workspace.write_file calls with 256KiB content
           arguments interleaved with 32 fake echo calls returning
           256KiB result text (200B arguments)

Before/after invocations interleave rep by rep (order alternates).
The report gives median + range per side and the speedup, and fails
if any run errors, asks for permission under full-auto, the combined
checksum (serialized tool-call updates + tool-results message +
written files) differs between any runs, or the two binaries have
identical SHA-256.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = ["typical", "extreme"]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, scenario, tmp_root):
    env = dict(os.environ)
    for key in list(env):
        if key.startswith("MUSED_"):
            del env[key]
    env["MUSED_TOOL_COPY_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "tool_copy_bench", "--ignored", "--exact", "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("TOOL_COPY_BENCH_JSON "):
            return json.loads(line[len("TOOL_COPY_BENCH_JSON "):])
    raise RuntimeError(
        f"{binary} scenario={scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin")
    parser.add_argument("--reps", type=int, default=7)
    parser.add_argument("--tmp-root")
    parser.add_argument("--only", help="substring filter on scenario names")
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be >= 5")

    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))

    failures = []
    hashes = {name: sha256(path) for name, path in sides}
    for name, digest in hashes.items():
        print(f"{name} sha256 {digest}")
    if len(sides) == 2 and hashes["before"] == hashes["after"]:
        failures.append("before/after binary SHA-256 identical")

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="tool-copy-bench-")
    os.makedirs(tmp_root, exist_ok=True)

    print(f"loadavg {os.getloadavg()} reps {args.reps}")
    print("scenario before ms median [range] after ms median [range] speedup checksum")
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for rep in range(args.reps):
            order = sides if rep % 2 == 0 else list(reversed(sides))
            for name, binary in order:
                results[name].append(run_once(binary, scenario, tmp_root))
        cells = []
        medians = {}
        for name, _ in sides:
            runs = results[name]
            ms = [r["ms"] for r in runs]
            medians[name] = statistics.median(ms)
            cells.append(f"{medians[name]:.1f} [{min(ms):.1f}..{max(ms):.1f}]")
            for r in runs:
                if r["errors"]:
                    failures.append(f"{scenario}/{name}: {r['errors']} errors {r}")
                if r["perm_requests"]:
                    failures.append(
                        f"{scenario}/{name}: {r['perm_requests']} permission requests"
                    )
        checksums = {r["checksum"] for runs in results.values() for r in runs}
        if len(checksums) != 1:
            failures.append(f"{scenario}: checksum mismatch {checksums}")
        speedup = ""
        if len(sides) == 2:
            speedup = f"{medians['before'] / medians['after']:.2f}x"
        sample = results[sides[0][0]][0]
        print(
            f"{scenario} {' '.join(cells)} {speedup} "
            f"{next(iter(checksums)) if checksums else '-'} "
            f"calls={sample['calls']} sink_bytes={sample['sink_bytes']} "
            f"results_bytes={sample['results_bytes']} "
            f"files_bytes={sample['files_bytes']}"
        )
    if failures:
        print("FAILURES:")
        for f in failures:
            print(f"  {f}")
        return 1
    print("all checks passed: identical checksum, errors=0, perm_requests=0")
    return 0


if __name__ == "__main__":
    sys.exit(main())
