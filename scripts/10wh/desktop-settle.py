#!/usr/bin/env python3
"""Benchmark desktop settle tree-walk deduplication (run_steps / act).

What is faked, exactly:
  * A mock AT-SPI registry + application on a private D-Bus session bus
    (the `atspi_mock` in crates/mused-acp/tests/acp_desktop.rs). The mock
    registry counts `GetChildren` calls and sleeps 3ms per call. With a stub
    `hyprctl` returning `[]`, `query_windows` never falls back to AT-SPI
    enumeration, so each registry call is exactly one `observe_tree` walk
    (`pick_root`). Walk counts are the primary, deterministic metric.
  * Stub `hyprctl` (prints `[]`) and stub `xdotool` (logs argv, exits 0) in a
    temp bin dir that is the ONLY entry on the desktop env PATH, with
    XDG_SESSION_TYPE=x11 and WAYLAND_DISPLAY/AT_SPI_BUS_ADDRESS cleared from
    the harness process env, so click steps resolve to the stub and never
    touch the real desktop, session, windows, or input.
  * The UI never changes during a scenario (native click on a mock button,
    stub xdotool clicks), so every diff is `+0 -0 ~0 (no visible changes)`;
    the harness hashes the diff section with digit runs normalized (epoch
    numbers legitimately shrink when walks are removed) and this script
    asserts the hash is identical before/after.

Scenarios (setup observe excluded via counter reset):
  act30_diff       30 act steps, return_state=diff
  click30_diff     30 click steps, return_state=diff
  typical3_diff    click + type + click, return_state=diff (typical form fill)
  act1_diff        single desktop.act with return_state=diff
  act_expect_diff  1 act step with expect {text: OK}, return_state=diff
                   (includes one wait_for poll walk)

Usage: build the release test binary on each code version, copy it aside, then:
  desktop-settle.py --before-bin <test-bin> [--after-bin <test-bin>] [--reps 5]
Runs are interleaved before/after per rep. Reports median + range for walks
and wall ms per scenario; exits nonzero on any error or diff-hash mismatch.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import tempfile

TEST_NAME = "linux_desktop_settle_bench"
SCENARIOS = ["act30_diff", "click30_diff", "typical3_diff", "act1_diff", "act_expect_diff"]


def run_once(binary, tmp_root):
    env = dict(os.environ)
    # Safety: the harness asserts these are unset so click steps can only
    # reach the xdotool stub and AT-SPI can only reach the private mock bus.
    for key in ("WAYLAND_DISPLAY", "AT_SPI_BUS_ADDRESS", "DBUS_SESSION_BUS_ADDRESS"):
        env.pop(key, None)
    env["XDG_SESSION_TYPE"] = "x11"
    env["TMPDIR"] = tmp_root
    proc = subprocess.run(
        [binary, TEST_NAME, "--ignored", "--nocapture", "--exact", "--test-threads=1"],
        capture_output=True,
        text=True,
        env=env,
        timeout=600,
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout[-4000:])
        sys.stderr.write(proc.stderr[-4000:])
        raise SystemExit(f"harness failed ({binary}): exit {proc.returncode}")
    for line in proc.stdout.splitlines():
        idx = line.find("DESKTOP_SETTLE_JSON ")
        if idx >= 0:
            return json.loads(line[idx + len("DESKTOP_SETTLE_JSON "):])["scenarios"]
    sys.stderr.write(proc.stdout[-4000:])
    raise SystemExit(f"no DESKTOP_SETTLE_JSON line from {binary}")


def fmt(values, digits=1):
    med = statistics.median(values)
    return f"{med:.{digits}f} [{min(values):.{digits}f}..{max(values):.{digits}f}]"


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--before-bin", required=True, help="release acp_desktop test binary, before code")
    ap.add_argument("--after-bin", help="release acp_desktop test binary, after code")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--tmp-root", default=None, help="temp dir for stub bins (default: system temp)")
    args = ap.parse_args()

    tmp_root = args.tmp_root or tempfile.mkdtemp(prefix="desktop-settle-")
    os.makedirs(tmp_root, exist_ok=True)
    print(f"loadavg {os.getloadavg()} reps={args.reps} tmp={tmp_root}")
    print("fake: mock AT-SPI on private bus, 3ms/walk registry delay, stub hyprctl/xdotool; UI unchanged")

    bins = [("before", args.before_bin)]
    if args.after_bin:
        bins.append(("after", args.after_bin))
    collected = {label: {name: [] for name in SCENARIOS} for label, _ in bins}
    hashes = {label: {} for label, _ in bins}
    errors = 0

    for rep in range(1, args.reps + 1):
        for label, binary in bins:
            scenarios = run_once(binary, tmp_root)
            for name in SCENARIOS:
                row = scenarios[name]
                errors += row["errors"]
                collected[label][name].append(row)
                prev = hashes[label].setdefault(name, row["diff_hash"])
                if prev != row["diff_hash"]:
                    errors += 1
                    print(f"ERROR diff hash unstable {label} {name}: {prev} vs {row['diff_hash']}")
            summary = " ".join(
                f"{name}={scenarios[name]['walks']}w/{scenarios[name]['ms']:.0f}ms"
                for name in SCENARIOS
            )
            print(f"{label} rep {rep}/{args.reps}: {summary}")

    print()
    print(f"{'scenario':<16} {'before walks med [range]':<28} {'after walks med [range]':<28} "
          f"{'before ms med [range]':<26} {'after ms med [range]':<26} diff")
    for name in SCENARIOS:
        cells = []
        for label, _ in bins:
            rows = collected[label][name]
            cells.append(fmt([r["walks"] for r in rows], 0))
        while len(cells) < 2:
            cells.append("-")
        for label, _ in bins:
            rows = collected[label][name]
            cells.append(fmt([r["ms"] for r in rows], 0))
        while len(cells) < 4:
            cells.append("-")
        if len(bins) == 2:
            same = hashes["before"][name] == hashes["after"][name]
            if not same:
                errors += 1
            diff = "identical" if same else "MISMATCH"
        else:
            diff = hashes["before"][name][:12]
        print(f"{name:<16} {cells[0]:<28} {cells[1]:<28} {cells[2]:<26} {cells[3]:<26} {diff}")

    print(f"errors={errors}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
