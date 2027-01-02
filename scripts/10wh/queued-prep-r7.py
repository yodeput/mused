#!/usr/bin/env python3
"""Benchmark queued-prompt prep overlap (gate->dispatch), before vs after.

Build the ignored release bench harness (`queued_prep_bench` test in
mused-acp, public agent API only so it compiles at base ec917cb)
before and after the change, copy both test binaries aside, then run
under the bench lock:

    queued-prep-r7.py --before-bin PATH --after-bin PATH [--reps 5]
                      [--active-ms 1000] [--upload-ms 200]
                      [--tmp-root DIR] [--only SUBSTRING]

What is faked, exactly (in the Rust harness): a fake backend/sink and
a fresh temp workspace with one `$skill` and an AGENTS.md. An active
turn holds the session turn gate for `--active-ms` (default 1000ms)
while a second prompt queues behind it. Each attachment upload sleeps
`--upload-ms` (default 200ms/file). No live account, network, or real
config/data is touched.

Scenarios:
  typical_text        queued single text block with a `$skill`
                      mention (dollar expansion + preamble assembly).
  extreme_attachments queued text interleaved with 3 image
                      attachments (base64 decode + 3 uploads).

Metric: gate->dispatch, from the active turn's completion event being
delivered to the queued prompt's `chat.stream` dispatch. Before, all
queued prep runs after the gate opens (extreme pays the upload);
after, pure prep overlaps the active turn.

Runs interleave before/after per rep (at least 5 reps). The report
gives median + range per side and fails on any error, on dispatched
message hashes differing between sides or across reps, on call counts
differing, or on the two binaries having identical sha256.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys

SCENARIOS = ["typical_text", "extreme_attachments"]
TEST_NAME = "queued_prep_bench"


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_once(binary, scenario, active_ms, upload_ms, tmp_root):
    env = dict(os.environ)
    env["MUSED_QUEUED_PREP_BENCH_SCENARIO"] = scenario
    env["MUSED_QUEUED_PREP_BENCH_ACTIVE_MS"] = str(active_ms)
    env["MUSED_QUEUED_PREP_BENCH_UPLOAD_MS"] = str(upload_ms)
    if tmp_root:
        env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, "--ignored", "--exact", TEST_NAME, "--nocapture",
         "--test-threads=1"],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    for line in proc.stdout.splitlines():
        marker = line.find("QUEUED_PREP_BENCH_JSON ")
        if marker >= 0:
            data = json.loads(line[marker + len("QUEUED_PREP_BENCH_JSON "):])
            if proc.returncode != 0:
                data["errors"] = data.get("errors", 0) + 1
            return data
    raise RuntimeError(
        f"{binary} {scenario} rc={proc.returncode}\n"
        f"stdout:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}"
    )


def fmt_ms(runs, key):
    values = sorted(run[key] for run in runs)
    return f"{statistics.median(values):9.1f} [{values[0]:.1f}..{values[-1]:.1f}]"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before-bin", required=True)
    parser.add_argument("--after-bin")
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--active-ms", type=int, default=1000)
    parser.add_argument("--upload-ms", type=int, default=200)
    parser.add_argument("--tmp-root")
    parser.add_argument("--only", help="substring filter on scenario names")
    args = parser.parse_args()
    if args.reps < 5:
        parser.error("--reps must be at least 5")
    if args.tmp_root:
        os.makedirs(args.tmp_root, exist_ok=True)
    scenarios = [s for s in SCENARIOS if not args.only or args.only in s]
    sides = [("before", args.before_bin)]
    if args.after_bin:
        sides.append(("after", args.after_bin))
        before_sha = sha256_of(args.before_bin)
        after_sha = sha256_of(args.after_bin)
        print(f"before sha256 {before_sha}")
        print(f"after  sha256 {after_sha}")
        if before_sha == after_sha:
            print("FAIL: before/after binaries are identical")
            return 1

    try:
        print(f"loadavg {' '.join(f'{v:.2f}' for v in os.getloadavg())}")
    except OSError:
        pass
    print(
        f"active turn {args.active_ms}ms, fake upload {args.upload_ms}ms/file, "
        f"reps={args.reps} interleaved; metric gate->dispatch ms"
    )
    print(
        f"{'scenario':20} {'before ms median [range]':>28} "
        f"{'after ms median [range]':>28} {'speedup':>8} message hash"
    )

    failures = 0
    for scenario in scenarios:
        results = {name: [] for name, _ in sides}
        for _ in range(args.reps):
            for name, binary in sides:
                results[name].append(
                    run_once(
                        binary,
                        scenario,
                        args.active_ms,
                        args.upload_ms,
                        args.tmp_root,
                    )
                )

        errors = sum(run["errors"] for runs in results.values() for run in runs)
        message_hashes = {
            run["message_hash"] for runs in results.values() for run in runs
        }
        queued_hashes = {
            run["queued_hash"] for runs in results.values() for run in runs
        }
        count_sets = {
            json.dumps(run["counts"], sort_keys=True)
            for runs in results.values()
            for run in runs
        }
        problems = []
        if errors:
            problems.append(f"errors={errors}")
        if len(message_hashes) != 1:
            problems.append(f"message hashes differ: {sorted(message_hashes)}")
        if len(queued_hashes) != 1:
            problems.append(f"queued hashes differ: {sorted(queued_hashes)}")
        if len(count_sets) != 1:
            problems.append(f"call counts differ: {sorted(count_sets)}")
        if problems:
            failures += 1

        before = results["before"]
        before_median = statistics.median(
            run["gate_to_dispatch_ms"] for run in before
        )
        if args.after_bin:
            after = results["after"]
            after_median = statistics.median(
                run["gate_to_dispatch_ms"] for run in after
            )
            speedup = (
                before_median / after_median if after_median > 0 else float("inf")
            )
            line = (
                f"{scenario:20} {fmt_ms(before, 'gate_to_dispatch_ms'):>28} "
                f"{fmt_ms(after, 'gate_to_dispatch_ms'):>28} "
                f"{speedup:7.2f}x {before[0]['message_hash']}"
            )
        else:
            line = (
                f"{scenario:20} {fmt_ms(before, 'gate_to_dispatch_ms'):>28} "
                f"{'':>28} {'':>8} {before[0]['message_hash']}"
            )
        print(line)
        for name, _ in sides:
            runs = results[name]
            print(
                f"  {name:6} queued_total {fmt_ms(runs, 'queued_total_ms')} ms, "
                f"first_upload_rel "
                f"{fmt_ms(runs, 'first_upload_rel_ms') if runs[0]['first_upload_rel_ms'] is not None else 'n/a'} ms"
            )
        for problem in problems:
            print(f"  MISMATCH {scenario}: {problem}")

    if failures:
        print(f"FAIL: {failures} scenario(s) with mismatches")
        return 1
    print(
        "OK: errors=0, message hashes and call counts identical across sides"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
