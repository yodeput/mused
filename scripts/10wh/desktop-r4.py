#!/usr/bin/env python3
"""Benchmark desktop root/display/backend caches + annotate burst.

Build the ignored release bench harness (`linux_desktop_r4_bench` test in
mused-acp, public API only so it compiles at base 3f0acb0) before and
after the change, copy both test binaries aside, verify sha256 differ,
then run:

  desktop-r4.py --before-bin PATH [--after-bin PATH] [--reps 5]

What is faked, exactly: mock AT-SPI registry+app on a private D-Bus bus
(3ms registry delay; stub hyprctl `[]`/xdotool log-only for settle), and
stub xrandr (5ms), cosmic-screenshot (fails after 20ms), grim (copies a
generated PNG fixture) as the ONLY PATH entries for screenshot/annotate.
No live desktop/compositor/input. UI/frame unchanged per scenario; the
harness hashes output text with digit runs normalized (timings/epochs)
plus exact media bytes, and this script asserts identical hashes and
errors=0 before/after. Counts (registry walks, stub spawns) are the
deterministic mechanism metric beside wall ms.

Scenarios: settle_typical3, observe_many_windows (64 windows x12),
screenshot_burst_1080 (x10), annotate_burst_1080 (x10, +screenshot),
screenshot_burst_4k (x5), annotate_burst_4k (x5, 50 items, +screenshot).
Runs interleaved before/after per rep; median + range reported.
"""

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

TEST_NAME = "linux_desktop_r4_bench"
SCENARIOS = [
    "settle_typical3",
    "observe_many_windows",
    "screenshot_burst_1080",
    "annotate_burst_1080",
    "screenshot_burst_4k",
    "annotate_burst_4k",
]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def run_once(binary, tmp_root):
    env = dict(os.environ)
    for key in ("WAYLAND_DISPLAY", "AT_SPI_BUS_ADDRESS", "DBUS_SESSION_BUS_ADDRESS"):
        env.pop(key, None)
    env["XDG_SESSION_TYPE"] = "x11"
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, TEST_NAME, "--ignored", "--nocapture", "--exact", "--test-threads=1"],
        capture_output=True, text=True, env=env, timeout=600,
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout[-4000:])
        sys.stderr.write(proc.stderr[-4000:])
        raise SystemExit(f"harness failed ({binary}): exit {proc.returncode}")
    for line in proc.stdout.splitlines():
        idx = line.find("DESKTOP_R4_JSON ")
        if idx >= 0:
            return json.loads(line[idx + len("DESKTOP_R4_JSON "):])["scenarios"]
    sys.stderr.write(proc.stdout[-4000:])
    raise SystemExit(f"no DESKTOP_R4_JSON line from {binary}")


def fmt(values, digits=1):
    med = statistics.median(values)
    return f"{med:.{digits}f} [{min(values):.{digits}f}..{max(values):.{digits}f}]"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--tmp-root", default=None)
    args = ap.parse_args()
    if args.reps < 5:
        raise SystemExit("--reps must be >= 5")
    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="desktop-r4-")
    os.makedirs(tmp_root, exist_ok=True)
    bins = [("before", args.before_bin)]
    if args.after_bin:
        bins.append(("after", args.after_bin))
    shas = {label: sha256(path) for label, path in bins}
    print(f"loadavg {os.getloadavg()} reps={args.reps} tmp={tmp_root}")
    for label, _ in bins:
        print(f"{label} sha256 {shas[label]}")
    errors = 0
    if len(bins) == 2 and shas["before"] == shas["after"]:
        print("ERROR before/after sha256 identical")
        errors += 1
    print("fake: mock AT-SPI private bus 3ms/walk; stub xrandr 5ms, cosmic fail 20ms, grim fixture copy")
    collected = {label: {name: [] for name in SCENARIOS} for label, _ in bins}
    hashes = {label: {} for label, _ in bins}
    for rep in range(1, args.reps + 1):
        for label, binary in bins:
            scenarios = run_once(binary, tmp_root)
            for name in SCENARIOS:
                row = scenarios[name]
                errors += row["errors"]
                collected[label][name].append(row)
                prev = hashes[label].setdefault(name, row["hash"])
                if prev != row["hash"]:
                    errors += 1
                    print(f"ERROR hash unstable {label} {name}: {prev} vs {row['hash']}")
            print(f"{label} rep {rep}/{args.reps}: " + " ".join(
                f"{name}={scenarios[name]['ms']:.0f}ms{scenarios[name]['counts']}"
                for name in SCENARIOS))
    print()
    print(f"{'scenario':<24} {'before ms med [range]':<28} {'after ms med [range]':<28} speedup counts(before->after) output")
    for name in SCENARIOS:
        cells = [fmt([r["ms"] for r in collected[label][name]], 0) for label, _ in bins]
        while len(cells) < 2:
            cells.append("-")
        if len(bins) == 2:
            b = statistics.median([r["ms"] for r in collected["before"][name]])
            a = statistics.median([r["ms"] for r in collected["after"][name]])
            speedup = f"{b / a:.2f}x" if a > 0 else "-"
            counts = f"{collected['before'][name][0]['counts']}->{collected['after'][name][0]['counts']}"
            same = hashes["before"][name] == hashes["after"][name]
            if not same:
                errors += 1
            output = "identical" if same else "MISMATCH"
        else:
            speedup, output = "-", hashes["before"][name][:12]
            counts = str(collected["before"][name][0]["counts"])
        print(f"{name:<24} {cells[0]:<28} {cells[1]:<28} {speedup:<8} {counts} {output}")
    print(f"errors={errors}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
