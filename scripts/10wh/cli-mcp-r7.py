#!/usr/bin/env python3
"""Benchmark R7 CLI skills metadata + JSON BufWriter + MCP tools/list cache.

Build the release `mused` binary before and after the change, copy both
aside, verify their sha256 differ, then run under the bench lock:

  flock /home/yodeput/.cache/mused-10wh/bench.lock -c \
    'TMPDIR=/tmp python3 scripts/10wh/cli-mcp-r7.py \
       --before-bin PATH --after-bin PATH [--reps 7]'

Scenarios (all local, isolated HOME/config, no account, no network):
  skills-100-json    typical: 100 skills, realistic ~3KB SKILL.md bodies
  skills-500-json    extreme: 500 skills (description reads discarded)
  emit-100kb-json    ~100KB pretty-JSON payload to a pipe (long names)
  emit-10mb-json     ~10MB pretty-JSON payload to a pipe (long names)
  tools-list-10k     10,000 pipelined MCP stdio tools/list requests
                     (spawn + 1 warmup request excluded from timing)

Runs are interleaved before/after (order alternates per rep) with one
warmup each. Every run's stdout sha256 must be identical across both
binaries and all reps, exit codes must be 0, and stderr must be empty;
any violation counts as an error and fails the script. Reports median
and range (min-max) wall ms per scenario plus payload bytes.
Fixture creation is excluded from timings.
"""

import argparse
import hashlib
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

BODY = ("Instruction line for the bench skill, realistic prose padding.\n" * 48)


def sha256_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write_skill(root, name):
    d = root / name
    d.mkdir(parents=True, exist_ok=True)
    (d / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: Bench skill {name} does a realistic "
        f"thing when the user asks for it, with triggers and caveats.\n---\n"
        f"# {name}\n\n{BODY}"
    )


def run_cli(binary, argv, cwd, env):
    t0 = time.perf_counter()
    proc = subprocess.run([binary, *argv], cwd=cwd, env=env,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    ms = (time.perf_counter() - t0) * 1000
    return ms, proc.returncode, proc.stdout, proc.stderr


def run_tools_list(binary, cwd, env, count):
    proc = subprocess.Popen([binary, "mcp"], cwd=cwd, env=env,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE)
    try:
        # Warmup (also fills any tools/list cache); excluded from timing.
        proc.stdin.write(b'{"jsonrpc":"2.0","id":0,"method":"tools/list"}\n')
        proc.stdin.flush()
        warm = proc.stdout.readline()
        if not warm:
            return 0.0, 1, b"", proc.stderr.read()
        # One shared id: stdio dispatch is concurrent, so responses may
        # arrive out of order; identical lines keep the digest
        # order-invariant while still covering every response byte.
        payload = b'{"jsonrpc":"2.0","id":1,"method":"tools/list"}\n' * count

        def writer():
            try:
                proc.stdin.write(payload)
                proc.stdin.flush()
            except BrokenPipeError:
                pass

        t0 = time.perf_counter()
        th = threading.Thread(target=writer, daemon=True)
        th.start()
        digest = hashlib.sha256()
        total = 0
        for _ in range(count):
            line = proc.stdout.readline()
            if not line:
                break
            digest.update(line)
            total += len(line)
        ms = (time.perf_counter() - t0) * 1000
        th.join(timeout=10)
        proc.stdin.close()
        code = proc.wait(timeout=30)
        err = proc.stderr.read()
        # Encode digest+total as the compared "stdout" identity.
        ident = digest.hexdigest().encode() + b":" + str(total).encode()
        return ms, code, ident, err
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before-bin", required=True)
    ap.add_argument("--after-bin", required=True)
    ap.add_argument("--reps", type=int, default=7)
    ap.add_argument("--tmp-root")
    ap.add_argument("--only")
    args = ap.parse_args()
    if args.reps < 5:
        ap.error("--reps must be >= 5")
    before, after = str(Path(args.before_bin).resolve()), str(Path(args.after_bin).resolve())
    if sha256_file(before) == sha256_file(after):
        print("ERROR: before/after binaries are identical (stale copy?)")
        return 1

    tmp = Path(args.tmp_root) if args.tmp_root else Path(tempfile.mkdtemp(prefix="mused-cli-mcp-r7-"))
    home, config, cwd = tmp / "home", tmp / "config", tmp / "cwd"
    for d in (home, config, cwd):
        d.mkdir(parents=True, exist_ok=True)
    roots = {}
    for label, count, long_names in (("skills-100", 100, False),
                                     ("skills-500", 500, False),
                                     ("emit-100kb", 250, True),
                                     ("emit-10mb", 23000, True)):
        root = tmp / label
        pad = "-" + "a" * 170 if long_names else ""
        for i in range(count):
            write_skill(root, f"skill-{i:05d}{pad}")
        roots[label] = root

    env = dict(os.environ)
    env.update(HOME=str(home), MUSED_CONFIG_DIR=str(config),
               MUSED_STATE_DIR=str(tmp / "state"), MUSED_CACHE_DIR=str(tmp / "cache"))
    for k in ("MUSED_AUTH_FILE", "MUSED_COOKIES_FILE"):
        env.pop(k, None)

    scenarios = [
        ("skills-100-json", lambda b: run_cli(b, ["--json", "skills", "list", "--dir", str(roots["skills-100"])], cwd, env)),
        ("skills-500-json", lambda b: run_cli(b, ["--json", "skills", "list", "--dir", str(roots["skills-500"])], cwd, env)),
        ("emit-100kb-json", lambda b: run_cli(b, ["--json", "skills", "list", "--dir", str(roots["emit-100kb"])], cwd, env)),
        ("emit-10mb-json", lambda b: run_cli(b, ["--json", "skills", "list", "--dir", str(roots["emit-10mb"])], cwd, env)),
        ("tools-list-10k", lambda b: run_tools_list(b, cwd, env, 10000)),
    ]
    if args.only:
        scenarios = [s for s in scenarios if args.only in s[0]]

    errors = 0
    print(f"reps={args.reps} interleaved")
    for name, run in scenarios:
        times = {"before": [], "after": []}
        shas = set()
        sizes = set()
        for rep in range(-1, args.reps):  # rep -1 = warmup
            order = [("before", before), ("after", after)]
            if rep % 2 == 1:
                order.reverse()
            for label, binary in order:
                ms, code, out, err = run(binary)
                shas.add(hashlib.sha256(out).hexdigest())
                sizes.add(len(out))
                if code != 0 or err:
                    errors += 1
                    print(f"  ERROR {name} {label} rep={rep} code={code} stderr={err[:200]!r}")
                if rep >= 0:
                    times[label].append(ms)
        if len(shas) != 1:
            errors += 1
            print(f"  ERROR {name}: stdout sha differs across runs/binaries: {sorted(shas)}")
        b, a = times["before"], times["after"]
        bm, am = statistics.median(b), statistics.median(a)
        print(f"{name:18s} bytes={sorted(sizes)} before median {bm:9.2f}ms range {min(b):.2f}-{max(b):.2f}  "
              f"after median {am:9.2f}ms range {min(a):.2f}-{max(a):.2f}  "
              f"ratio {bm / am if am else float('inf'):.2f}x  sha {next(iter(shas))[:12]}")
    print(f"errors={errors}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
