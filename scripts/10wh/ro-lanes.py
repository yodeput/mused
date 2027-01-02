#!/usr/bin/env python3
"""Benchmark same-server/workspace read-only lane parallelism.

Build the ignored release bench harness (`ro_lanes_bench` test in
mused-acp) before and after the change, copy both test binaries aside,
then run:

    ro-lanes.py --before-bin PATH [--after-bin PATH] [--reps 5]
                [--tmp-root DIR] [--only SUBSTRING]

Each invocation runs one scenario through the real agent dispatch
(phase-1 permission planning + phase-2 lane execution) against a fake
HTTP MCP server on 127.0.0.1 with scripted per-call delay, a concurrency
counter, and a start/end order log. No account, external network, or real
config/data are touched (temp HOME/config/data inside the harness).

Scenarios:
  ro20             20 readOnlyHint=true calls x 100ms, same server
  mixed            ro ro | mut | ro ro | unknown | ro, 50ms each
                   (mutating/unknown must stay ordered barriers)
  unknown10        10 unknown-annotation calls x 50ms (must stay serial)
  workspace_reads  20 workspace.read_file calls (64KiB files)

Before/after invocations interleave rep by rep (order alternates). The
report gives median + range per side, the speedup, max observed fake
server concurrency, and fails if any run errors, the exact results text
checksum differs between sides, or the mixed order log violates barrier
ordering on either side.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = ["ro20", "ro4", "mixed", "unknown10", "workspace_reads"]


def run_once(binary, scenario, tmp_root):
    env = dict(os.environ)
    for key in list(env):
        if key.startswith("MUSED_"):
            del env[key]
    env["MUSED_RO_LANES_BENCH_SCENARIO"] = scenario
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "ro_lanes_bench", "--ignored", "--exact", "--nocapture"],
        capture_output=True,
        text=True,
        env=env,
        timeout=120,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("RO_LANES_BENCH_JSON "):
            return json.loads(line[len("RO_LANES_BENCH_JSON "):])
    raise RuntimeError(
        f"{binary} scenario={scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def check_mixed_order(events):
    pos = {e: i for i, e in enumerate(events)}
    required = [
        ("end:ro:0", "start:mut:2"),
        ("end:ro:1", "start:mut:2"),
        ("end:mut:2", "start:ro:3"),
        ("end:mut:2", "start:ro:4"),
        ("end:ro:3", "start:unknown:5"),
        ("end:ro:4", "start:unknown:5"),
        ("end:unknown:5", "start:ro:6"),
    ]
    return all(pos[a] < pos[b] for a, b in required if a in pos and b in pos) and all(
        a in pos and b in pos for a, b in required
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--tmp-root")
    parser.add_argument("--only", help="substring filter on scenario names")
    args = parser.parse_args()

    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="ro-lanes-bench-")
    os.makedirs(tmp_root, exist_ok=True)

    failures = []
    print(f"loadavg {os.getloadavg()}")
    print("scenario before ms median [range] after ms median [range] speedup max-concurrency")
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
                    failures.append(f"{scenario}/{name}: {r['errors']} errors")
                if scenario == "mixed" and not check_mixed_order(r["events"]):
                    failures.append(f"{scenario}/{name}: barrier order violated {r['events']}")
                if scenario == "unknown10" and r["max_concurrency"] != 1:
                    failures.append(
                        f"{scenario}/{name}: unknown calls overlapped "
                        f"max_concurrency={r['max_concurrency']}"
                    )
        checksums = {
            name: {r["checksum"] for r in results[name]} for name, _ in sides
        }
        all_checksums = set().union(*checksums.values())
        if len(all_checksums) != 1:
            failures.append(f"{scenario}: checksum mismatch {checksums}")
        speedup = ""
        if len(sides) == 2:
            speedup = f"{medians['before'] / medians['after']:.2f}x"
        conc = " ".join(
            f"{name}={max(r['max_concurrency'] for r in results[name])}"
            for name, _ in sides
        )
        print(f"{scenario} {' '.join(cells)} {speedup} {conc}")
        if scenario == "mixed":
            for name, _ in sides:
                print(f"  {name} events (last rep): {results[name][-1]['events']}")
    if failures:
        print("FAILURES:")
        for f in failures:
            print(f"  {f}")
        return 1
    print("all checks passed: identical results checksum/order, errors=0")
    return 0


if __name__ == "__main__":
    sys.exit(main())
