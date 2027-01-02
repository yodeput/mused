#!/usr/bin/env python3
"""Benchmark subscription NDJSON line extraction, old algorithm vs new.

The Rust harness in crates/mused-core/src/gateway.rs contains a verbatim
copy of the pre-fix extraction algorithm and times it interleaved against
the current implementation on identical buffers, verifying identical
output lines and tail on every run. This script runs that ignored
release test and prints the median and range per case.

Usage: python3 scripts/10wh/extract-lines.py [--runs 15]

Cases include typical 64 KiB totals (256 x 256 B lines, as one chunk
and as 8 KiB chunks) beside the 256 KiB-4 MiB extremes.

The limiter in the old algorithm is memmove: draining each line from the
front of the buffer shifts every remaining byte, so a chunk holding many
lines moves O(bytes * lines) memory, and each line is copied twice. The
new extraction scans once with a cursor, drains the consumed prefix once,
and copies each queued line once. End-to-end gateway impact depends on
the chunk sizes that actually arrive; a stream delivered one line per
chunk never paid the quadratic term.
"""

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

BENCH_RE = re.compile(r"^BENCH (?P<fields>.*)$", re.MULTILINE)
TEST_NAME = "gateway::tests::bench_extract_lines_old_vs_new"


def load_average():
    try:
        return " ".join(f"{value:.2f}" for value in os.getloadavg())
    except (AttributeError, OSError):
        return "unavailable"


def parse_fields(text):
    fields = {}
    for token in text.split():
        key, sep, value = token.partition("=")
        if sep:
            fields[key] = value
    return fields


def ms(ns):
    return f"{int(ns) / 1e6:.3f}"


def main():
    parser = argparse.ArgumentParser(
        description="Old vs new NDJSON extract_lines benchmark."
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=15,
        help="timed runs per case and side (minimum 15, default 15)",
    )
    args = parser.parse_args()
    if args.runs < 15:
        parser.error("--runs must be at least 15")

    root = Path(__file__).resolve().parents[2]
    env = dict(os.environ)
    env["MUSED_EXTRACT_LINES_BENCH_RUNS"] = str(args.runs)
    env.setdefault("CARGO_TERM_COLOR", "never")
    cmd = [
        "cargo",
        "test",
        "-p",
        "mused-core",
        "--release",
        "--lib",
        "--",
        "--ignored",
        "--nocapture",
        "--exact",
        TEST_NAME,
    ]
    print(f"load average before: {load_average()}")
    print("running:", " ".join(cmd))
    proc = subprocess.run(
        cmd,
        cwd=root,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    print(f"load average after: {load_average()}")
    rows = [parse_fields(match.group("fields")) for match in BENCH_RE.finditer(proc.stdout)]
    if proc.returncode != 0 or not rows:
        print(proc.stdout[-8000:])
        print(
            f"benchmark failed: cargo exit {proc.returncode}, {len(rows)} BENCH lines",
            file=sys.stderr,
        )
        return 1

    print(
        f"{'case':36} {'bytes':>9} {'lines':>6} {'chunk':>7} "
        f"{'old median ms (range)':>28} {'new median ms (range)':>28} "
        f"{'speedup':>8} errors"
    )
    for row in rows:
        chunk = "single" if int(row["chunk_bytes"]) == 0 else row["chunk_bytes"]
        old = f"{ms(row['old_median_ns'])} ({ms(row['old_min_ns'])}-{ms(row['old_max_ns'])})"
        new = f"{ms(row['new_median_ns'])} ({ms(row['new_min_ns'])}-{ms(row['new_max_ns'])})"
        print(
            f"{row['case']:36} {int(row['bytes']):9d} {int(row['lines']):6d} "
            f"{chunk:>7} {old:>28} {new:>28} {float(row['speedup']):7.2f}x {row['errors']}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
