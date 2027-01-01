#!/usr/bin/env python3
"""Benchmark mused-mcp stdio dispatch concurrency at the binary level.

Scenario: after an initialize handshake, pipeline (in one write, without
waiting) one slow tools/call followed by several fast ping/tools/list
requests plus one notification, then measure when each response arrives.
A strictly sequential stdio loop delays every fast response until the slow
call finishes; concurrent dispatch answers the fast requests immediately.

What is faked, exactly: the slow call is the real local-only
`muse_project_list` tool, but its projects file
(<config>/accounts/default/projects.json) is a FIFO inside a fresh temp
config dir. Reading it blocks until this script writes a valid empty
projects document after --slow-secs. No network, no account, and no real
config/data are touched: HOME, MUSED_CONFIG_DIR, MUSED_DATA_DIR and the
XDG dirs all point into the per-run temp dir, and the cookie keepalive is
disabled. ping/tools/list/initialize are also purely local.

Requires a POSIX FIFO (os.mkfifo); on platforms without one it exits with
an error instead of measuring something else.

Usage:
  mcp-stdio-concurrency.py --before PATH [--after PATH] [--runs 5]
                           [--slow-secs 2.0] [--fast 4] [--tmp-root DIR]

With both binaries, runs interleave before/after/before/after... and the
report gives median + range per side. Every stdout line must be valid
JSON with an expected id; anything else counts as an error.
"""

import argparse
import errno
import json
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time


def isolated_env(root):
    env = dict(os.environ)
    for key in list(env):
        if key.startswith("MUSED_") or key.startswith("XDG_"):
            del env[key]
    env["HOME"] = os.path.join(root, "home")
    env["MUSED_CONFIG_DIR"] = os.path.join(root, "config")
    env["MUSED_DATA_DIR"] = os.path.join(root, "data")
    env["MUSED_DOWNLOAD_DIR"] = os.path.join(root, "downloads")
    env["MUSED_COOKIE_REFRESH_HOURS"] = "0"
    for name in ("XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME"):
        env[name] = os.path.join(root, name.lower())
    return env


class LineReader(threading.Thread):
    """Collect (arrival_time, raw_line) for every stdout line."""

    def __init__(self, stream):
        super().__init__(daemon=True)
        self.stream = stream
        self.lines = []
        self.lock = threading.Lock()

    def run(self):
        for raw in self.stream:
            with self.lock:
                self.lines.append((time.monotonic(), raw))

    def snapshot(self):
        with self.lock:
            return list(self.lines)


def release_fifo(path, delay, stop):
    """After delay, write a valid empty projects document into the FIFO."""
    if stop.wait(delay):
        return
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline and not stop.is_set():
        try:
            fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
        except OSError as exc:
            if exc.errno == errno.ENXIO:  # no reader yet
                time.sleep(0.01)
                continue
            return
        try:
            os.write(fd, b'{"version": 1, "projects": {}}\n')
        finally:
            os.close(fd)
        return


def run_once(binary, slow_secs, fast_count, tmp_root):
    errors = []
    with tempfile.TemporaryDirectory(prefix="mcp-stdio-bench-", dir=tmp_root) as root:
        account_dir = os.path.join(root, "config", "accounts", "default")
        os.makedirs(account_dir)
        os.makedirs(os.path.join(root, "home"))
        fifo_path = os.path.join(account_dir, "projects.json")
        os.mkfifo(fifo_path)

        proc = subprocess.Popen(
            [binary, "mcp", "--transport", "stdio"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=root,
            env=isolated_env(root),
        )
        reader = LineReader(proc.stdout)
        reader.start()
        stderr_chunks = []

        def drain_stderr():
            for chunk in proc.stderr:
                stderr_chunks.append(chunk)

        threading.Thread(target=drain_stderr, daemon=True).start()
        stop_release = threading.Event()
        try:
            init = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "bench", "version": "1.0"},
                },
            }
            proc.stdin.write((json.dumps(init) + "\n").encode())
            proc.stdin.flush()
            deadline = time.monotonic() + 15.0
            while not reader.snapshot():
                if time.monotonic() > deadline or proc.poll() is not None:
                    raise RuntimeError("no initialize response")
                time.sleep(0.002)
            init_line = reader.snapshot()[0][1]
            if json.loads(init_line).get("id") != 1:
                raise RuntimeError("initialize response has wrong id")

            slow_id = 100
            fast_ids = list(range(101, 101 + fast_count))
            requests = [
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {
                    "jsonrpc": "2.0",
                    "id": slow_id,
                    "method": "tools/call",
                    "params": {"name": "muse_project_list", "arguments": {}},
                },
            ]
            for i, rid in enumerate(fast_ids):
                method = "ping" if i % 2 == 0 else "tools/list"
                requests.append({"jsonrpc": "2.0", "id": rid, "method": method})
            payload = "".join(json.dumps(r) + "\n" for r in requests).encode()

            releaser = threading.Thread(
                target=release_fifo, args=(fifo_path, slow_secs, stop_release), daemon=True
            )
            t0 = time.monotonic()
            releaser.start()
            proc.stdin.write(payload)
            proc.stdin.flush()

            expected = {slow_id, *fast_ids}
            arrivals = {}
            sizes = {}
            deadline = t0 + slow_secs + 20.0
            while len(arrivals) < len(expected) and time.monotonic() < deadline:
                for arrived, raw in reader.snapshot()[1:]:
                    try:
                        msg = json.loads(raw)
                    except ValueError:
                        errors.append("non-JSON stdout line: %r" % raw[:120])
                        continue
                    rid = msg.get("id")
                    if rid not in expected:
                        errors.append("unexpected response id: %r" % (rid,))
                    elif rid not in arrivals:
                        arrivals[rid] = arrived - t0
                        sizes[rid] = len(raw)
                        if "error" in msg:
                            errors.append("id %s returned error" % rid)
                if len(arrivals) < len(expected):
                    time.sleep(0.002)
            missing = expected - set(arrivals)
            if missing:
                errors.append("missing responses for ids %s" % sorted(missing))

            # Verify payload shapes, not just ids.
            for _, raw in reader.snapshot()[1:]:
                msg = json.loads(raw)
                rid = msg.get("id")
                if rid == slow_id:
                    structured = msg.get("result", {}).get("structuredContent", {})
                    if structured.get("ok") is not True or structured.get("count") != 0:
                        errors.append("slow call payload wrong: %r" % (structured,))
                elif rid in fast_ids and (rid - 101) % 2 == 1:
                    tools = msg.get("result", {}).get("tools", [])
                    if len(tools) != 25:
                        errors.append("tools/list returned %d tools" % len(tools))

            proc.stdin.close()
            try:
                exit_code = proc.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                exit_code = proc.wait()
                errors.append("server did not exit on stdin EOF")
            extra = len(reader.snapshot()) - 1 - len(expected)
            if extra != 0:
                errors.append("%d unexpected extra stdout lines" % extra)
            if exit_code != 0:
                errors.append("server exit code %d" % exit_code)
        except Exception as exc:  # noqa: BLE001 - report as a bench error
            errors.append(str(exc))
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            arrivals, sizes, payload = {}, {}, b""
        finally:
            stop_release.set()

        fast_times = [arrivals[i] for i in fast_ids if i in arrivals]
        return {
            "errors": errors,
            "stderr_tail": b"".join(stderr_chunks)[-500:].decode(errors="replace"),
            "request_bytes": len(payload),
            "response_bytes": sizes,
            "last_fast_secs": max(fast_times) if fast_times else None,
            "slow_secs_measured": arrivals.get(slow_id),
            "total_secs": max(arrivals.values()) if arrivals else None,
            "arrival_order": [rid for rid, _ in sorted(arrivals.items(), key=lambda kv: kv[1])],
        }


def summarize(label, results):
    def stats(key):
        values = [r[key] for r in results if r[key] is not None]
        if not values:
            return "n/a"
        return "median %.4fs range %.4f-%.4fs" % (
            statistics.median(values),
            min(values),
            max(values),
        )

    error_count = sum(len(r["errors"]) for r in results)
    print("%s: runs=%d errors=%d" % (label, len(results), error_count))
    print("  time-to-last-fast-response: %s" % stats("last_fast_secs"))
    print("  slow-call response:         %s" % stats("slow_secs_measured"))
    print("  total (all responses):      %s" % stats("total_secs"))
    for i, r in enumerate(results):
        print(
            "  run %d: last_fast=%s slow=%s total=%s order=%s req_bytes=%d resp_bytes=%s"
            % (
                i + 1,
                "%.4f" % r["last_fast_secs"] if r["last_fast_secs"] is not None else "n/a",
                "%.4f" % r["slow_secs_measured"] if r["slow_secs_measured"] is not None else "n/a",
                "%.4f" % r["total_secs"] if r["total_secs"] is not None else "n/a",
                r["arrival_order"],
                r["request_bytes"],
                r["response_bytes"],
            )
        )
        for err in r["errors"]:
            print("    error: %s" % err)
        if r["errors"] and r["stderr_tail"]:
            print("    stderr tail: %s" % r["stderr_tail"])
    return error_count


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--before", required=True, help="path to the before mused binary")
    parser.add_argument("--after", help="path to the after mused binary")
    parser.add_argument("--runs", type=int, default=5, help="runs per binary (default 5)")
    parser.add_argument("--slow-secs", type=float, default=2.0, help="FIFO block time")
    parser.add_argument("--fast", type=int, default=4, help="fast requests pipelined")
    parser.add_argument("--tmp-root", help="directory for per-run temp dirs")
    args = parser.parse_args()

    if not hasattr(os, "mkfifo"):
        print("error: os.mkfifo unavailable on this platform", file=sys.stderr)
        return 2
    for path in (args.before, args.after):
        if path and not os.access(path, os.X_OK):
            print("error: not executable: %s" % path, file=sys.stderr)
            return 2

    try:
        load = " ".join("%.2f" % v for v in os.getloadavg())
    except OSError:
        load = "unknown"
    print(
        "loadavg at start: %s; slow=%.2fs fast=%d runs=%d per binary"
        % (load, args.slow_secs, args.fast, args.runs)
    )
    print("fake: muse_project_list blocked on a FIFO projects file in a temp config dir")

    sides = [("before", args.before)]
    if args.after:
        sides.append(("after", args.after))
    results = {label: [] for label, _ in sides}
    for run in range(args.runs):
        for label, binary in sides:  # interleave A/B runs
            result = run_once(binary, args.slow_secs, args.fast, args.tmp_root)
            results[label].append(result)
            print(
                "%s run %d/%d done: last_fast=%s errors=%d"
                % (
                    label,
                    run + 1,
                    args.runs,
                    "%.4fs" % result["last_fast_secs"]
                    if result["last_fast_secs"] is not None
                    else "n/a",
                    len(result["errors"]),
                )
            )

    total_errors = 0
    for label, _ in sides:
        total_errors += summarize(label, results[label])
    if args.after:
        before_fast = [r["last_fast_secs"] for r in results["before"] if r["last_fast_secs"]]
        after_fast = [r["last_fast_secs"] for r in results["after"] if r["last_fast_secs"]]
        if before_fast and after_fast:
            print(
                "fast-response speedup (median): %.1fx (%.4fs -> %.4fs)"
                % (
                    statistics.median(before_fast) / statistics.median(after_fast),
                    statistics.median(before_fast),
                    statistics.median(after_fast),
                )
            )
    return 1 if total_errors else 0


if __name__ == "__main__":
    sys.exit(main())
