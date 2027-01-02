#!/usr/bin/env python3
"""Benchmark desktop R5 wins: parallel lite list_windows + shared query
flight, live-viewer screenshot ETag/cache/singleflight, screenshot
LRU/base64.

Build the ignored release bench harness (`linux_desktop_r5_bench` test in
mused-acp, public API only so it compiles at base 0d933c1) before and
after the change, copy both test binaries aside, verify sha256 differ,
then run:

  desktop-r5.py --before-bin PATH [--after-bin PATH] [--reps 5]

Slim build (only this test target; same flags both sides):
  flock /home/yodeput/.cache/mused-10wh/bench.lock -c 'TMPDIR=/tmp \
    CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r5-desktop \
    CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
    CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=false \
    cargo test --release -p mused-acp --test acp_desktop --no-run'

What is faked, exactly: mock AT-SPI registry+app on a private D-Bus bus
(2ms per app/window call, empty PATH so query_windows falls through to
AT-SPI), stub grim (alternating generated 4K PNG fixtures A/B) + xrandr
as the ONLY PATH entries, fake live-browser backend (15ms remote fetch,
1920x1080 PNG, safe timestamped remote path). No live desktop/compositor/
input, no AT-SPI GetAll, no network beyond loopback. The harness asserts
window order/bounds and exact viewer/screenshot bytes; this script
asserts identical output hashes and errors=0 before/after. Counts
(AT-SPI calls by kind, remote fetches, stub spawns) are the deterministic
mechanism metric beside wall ms.

Scenarios: windows_w10_typical (10 windows, list x5 seq + x8 concurrent),
viewer_typical (screenshot GET x10 seq + x8 concurrent + ETag probe),
windows_w50_extreme (50 windows, list x5 + x8), screenshot_4k_extreme
(alternating A/B 3840x2160 frames x10, max_width 1920). Runs interleaved
before/after per rep; median + range reported.
"""
import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

TEST_NAME = "linux_desktop_r5_bench"
SCENARIOS = [
    "windows_w10_typical",
    "viewer_typical",
    "windows_w50_extreme",
    "screenshot_4k_extreme",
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
        idx = line.find("DESKTOP_R5_JSON ")
        if idx >= 0:
            return json.loads(line[idx + len("DESKTOP_R5_JSON "):])["scenarios"]
    sys.stderr.write(proc.stdout[-4000:])
    raise SystemExit(f"no DESKTOP_R5_JSON line from {binary}")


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
    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="desktop-r5-")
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
    print("fake: mock AT-SPI private bus 2ms/call; stub grim alternating 4K fixtures + xrandr; fake viewer backend 15ms/fetch")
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
