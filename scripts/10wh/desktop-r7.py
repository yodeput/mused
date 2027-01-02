#!/usr/bin/env python3
"""Benchmark the R7 desktop-linux changes, before vs after.

(a) AT-SPI app-needle two-stage preselect, (b) viewer standby ETag
revalidation (old vs new client behaviour modelled at HTTP level
against the real loopback screenshot endpoint; the JS change itself
is unit-tested), (c) screenshot process/base64 micro.

Build the ignored release bench harness (`linux_desktop_r7_bench` in
mused-acp tests, public API only so it compiles at base ec917cb)
before and after the change, copy both test binaries aside, verify
their sha256 differ, then run this script with
--before-bin/--after-bin. Runs are interleaved; call counts / body
bytes are the primary metric, wall time is median + range over
>= 5 reps. Output hashes must match before/after (and old vs new
viewer), errors must be 0.

Slim build (only this test target; same flags both sides):
  flock /home/yodeput/.cache/mused-10wh/bench.lock -c 'TMPDIR=/tmp \
    CARGO_TARGET_DIR=/home/yodeput/.cache/mused-10wh/target-r7-desktoplinux \
    CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
    CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_INCREMENTAL=false \
    cargo test --release -p mused-acp --test acp_desktop --no-run'

Fake only: mock AT-SPI registry/apps on a private D-Bus session
(1ms/call), stub hyprctl/xdotool, loopback viewer server with a
local frame file, synthetic gradient PNGs. No live desktop, no
Properties.GetAll anywhere.
"""
import argparse
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile

SCENARIOS = [
    "pick_app_typical",
    "pick_app_extreme",
    "pick_title_fallback",
    "pick_sensitive_fallthrough",
    "shot_1080_jpeg",
    "shot_1080_png",
    "shot_4k_jpeg",
    "viewer_unchanged_old",
    "viewer_unchanged_new",
]
COUNT_KEYS = [
    "total", "registry", "name", "child_count", "accessible_id", "role",
    "state", "state_set", "interfaces", "children", "extents", "actions",
    "text", "text_full", "text_chars", "text_bytes", "value",
    "b64", "width", "fetches", "not_modified",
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
        [binary, "--ignored", "--exact", "linux_desktop_r7_bench", "--nocapture"],
        capture_output=True, text=True, env=env, timeout=600,
    )
    for line in proc.stdout.splitlines():
        idx = line.find("DESKTOP_R7_JSON ")
        if idx >= 0:
            return json.loads(line[idx + len("DESKTOP_R7_JSON "):])["scenarios"]
    sys.stderr.write(proc.stdout[-4000:])
    sys.stderr.write(proc.stderr[-4000:])
    raise SystemExit(f"no DESKTOP_R7_JSON line from {binary}")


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
    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="desktop-r7-")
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
    print("fake: mock AT-SPI private bus, multi-app, 1ms/call typical, stub hyprctl/xdotool")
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
                # Call counts must be deterministic across reps.
                first = collected[label][name][0]["counts"]
                if row["counts"] != first:
                    errors += 1
                    print(f"ERROR counts unstable {label} {name}: {first} vs {row['counts']}")
            print(f"{label} rep {rep}/{args.reps}: " + " ".join(
                f"{name}={scenarios[name]['ms']:.0f}ms/total={scenarios[name]['counts']['total']}"
                for name in SCENARIOS))
    print()
    for name in SCENARIOS:
        cells = [fmt([r["ms"] for r in collected[label][name]], 0) for label, _ in bins]
        while len(cells) < 2:
            cells.append("-")
        if len(bins) == 2:
            b = statistics.median([r["ms"] for r in collected["before"][name]])
            a = statistics.median([r["ms"] for r in collected["after"][name]])
            speedup = f"{b / a:.2f}x" if a > 0 else "-"
            same = hashes["before"][name] == hashes["after"][name]
            if not same:
                errors += 1
            output = "identical" if same else "MISMATCH"
        else:
            speedup, output = "-", hashes["before"][name][:12]
        print(f"{name:<28} before {cells[0]:<22} after {cells[1]:<22} {speedup:<8} output={output}")
        bc = collected["before"][name][0]["counts"]
        if len(bins) == 2:
            ac = collected["after"][name][0]["counts"]
            parts = []
            for k in COUNT_KEYS:
                if bc.get(k, 0) or ac.get(k, 0):
                    parts.append(f"{k} {bc.get(k, 0)}->{ac.get(k, 0)}")
            print("    counts " + ", ".join(parts))
        else:
            print("    counts " + ", ".join(f"{k} {bc.get(k, 0)}" for k in COUNT_KEYS if bc.get(k, 0)))
    print(f"errors={errors}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
