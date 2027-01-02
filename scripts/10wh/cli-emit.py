#!/usr/bin/env python3
"""Benchmark CLI startup/emit before vs after the sync-bypass + lazy-emit win.

Build the release `mused` binary before and after the change, copy both
aside, verify their sha256 differ, then run:

  cli-emit.py --before-bin PATH --after-bin PATH [--reps 7] [--tmp-root DIR]
              [--extreme-skills 6000] [--only SUBSTRING]

Scenarios (all local, isolated HOME/config, no account, no network):
  typical-logout-json / typical-logout-plain   sync bypass target
  typical-skills-json / typical-skills-plain   sync bypass, 12 skills
  typical-doctor-json                          status emit, unauthenticated
                                               (exit 2 is the expected code)
  extreme-skills-json / extreme-skills-plain   large JSON payload emit
                                               (default 6000 skills)

Runs are interleaved before/after (order alternates per rep) with one
warmup each. Every run's stdout sha256 must be identical across both
binaries and all reps, exit codes must match the expected code, and
stderr must be empty; any violation counts as an error and fails the
script. Reports median and range (min-max) wall ms per scenario.
Fixture creation is excluded from timings.
"""

import argparse
import hashlib
import os
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def sha256_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write_skill(root, name):
    d = root / name
    d.mkdir(parents=True, exist_ok=True)
    (d / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: bench skill {name}.\n---\n# {name}\n"
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--reps", type=int, default=7)
    ap.add_argument("--tmp-root")
    ap.add_argument("--extreme-skills", type=int, default=6000)
    ap.add_argument("--only")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")
    before, after = str(Path(args.before_bin).resolve()), str(Path(args.after_bin).resolve())
    if sha256_file(before) == sha256_file(after):
        print("ERROR: before/after binaries are identical (stale copy?)")
        return 1

    tmp = Path(args.tmp_root) if args.tmp_root else Path(tempfile.mkdtemp(prefix="mused-cli-emit-"))
    home, config, cwd = tmp / "home", tmp / "config", tmp / "cwd"
    typical_skills, extreme_skills = tmp / "skills-typical", tmp / "skills-extreme"
    for d in (home, config, cwd):
        d.mkdir(parents=True, exist_ok=True)
    for i in range(12):
        write_skill(typical_skills, f"skill-{i:02d}")
    for i in range(args.extreme_skills):
        write_skill(extreme_skills, f"skill-{i:05d}-aaaaaaaaaaaaaaaaaaaaaaaa")

    env = dict(os.environ)
    env.update(HOME=str(home), MUSED_CONFIG_DIR=str(config),
               MUSED_STATE_DIR=str(tmp / "state"), MUSED_CACHE_DIR=str(tmp / "cache"))
    for k in ("MUSED_AUTH_FILE", "MUSED_COOKIES_FILE"):
        env.pop(k, None)

    scenarios = [
        ("typical-logout-json", ["--json", "logout"], 0),
        ("typical-logout-plain", ["logout"], 0),
        ("typical-skills-json", ["--json", "skills", "list", "--dir", str(typical_skills)], 0),
        ("typical-skills-plain", ["skills", "list", "--dir", str(typical_skills)], 0),
        ("typical-doctor-json", ["--json", "doctor"], 2),
        ("extreme-skills-json", ["--json", "skills", "list", "--dir", str(extreme_skills)], 0),
        ("extreme-skills-plain", ["skills", "list", "--dir", str(extreme_skills)], 0),
    ]
    if args.only:
        scenarios = [s for s in scenarios if args.only in s[0]]

    errors = 0
    print(f"reps={args.reps} interleaved, extreme_skills={args.extreme_skills}")
    for name, argv, want_code in scenarios:
        times = {"before": [], "after": []}
        shas = set()
        for rep in range(-1, args.reps):  # rep -1 = warmup
            order = [("before", before), ("after", after)]
            if rep % 2 == 1:
                order.reverse()
            for label, binary in order:
                t0 = time.perf_counter()
                proc = subprocess.run([binary, *argv], cwd=cwd, env=env,
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                ms = (time.perf_counter() - t0) * 1000
                shas.add(hashlib.sha256(proc.stdout).hexdigest())
                if proc.returncode != want_code or proc.stderr:
                    errors += 1
                    print(f"  ERROR {name} {label} rep={rep} code={proc.returncode} "
                          f"stderr={proc.stderr[:200]!r}")
                if rep >= 0:
                    times[label].append(ms)
        if len(shas) != 1:
            errors += 1
            print(f"  ERROR {name}: stdout sha differs across runs/binaries: {sorted(shas)}")
        b, a = times["before"], times["after"]
        bm, am = statistics.median(b), statistics.median(a)
        print(f"{name:24s} before median {bm:8.2f}ms range {min(b):.2f}-{max(b):.2f}  "
              f"after median {am:8.2f}ms range {min(a):.2f}-{max(a):.2f}  "
              f"ratio {bm / am if am else float('inf'):.2f}x  sha {next(iter(shas))[:12]}")
    print(f"errors={errors}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
