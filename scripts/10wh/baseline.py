#!/usr/bin/env python3
"""Local baseline for mused user flows that need no account or network.

Measures fresh-process CLI startup, ACP initialize, MCP initialize+tools/list,
and repeated in-process ACP session/list and MCP tools/list calls. Every child
runs with a temporary HOME, MUSED_CONFIG_DIR and MUSED_DATA_DIR, so it cannot
read or write the installed mused configuration.

Example:
  flock /home/yodeput/.cache/mused-10wh/bench.lock \
    python3 scripts/10wh/baseline.py --binary /path/to/mused-<commit> --runs 15
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def percentile(values: list[float], pct: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(round((pct / 100) * (len(ordered) - 1)))))
    return ordered[index]


def summarize(name: str, samples_ms: list[float], payload_bytes: list[int], errors: int) -> dict:
    return {
        "flow": name,
        "runs": len(samples_ms),
        "errors": errors,
        "p50_ms": round(statistics.median(samples_ms), 3),
        "p95_ms": round(percentile(samples_ms, 95), 3),
        "min_ms": round(min(samples_ms), 3),
        "max_ms": round(max(samples_ms), 3),
        "payload_bytes_p50": int(statistics.median(payload_bytes)) if payload_bytes else 0,
    }


class Harness:
    def __init__(self, binary: Path):
        self.binary = str(binary)
        self.tmp = tempfile.TemporaryDirectory(prefix="mused-10wh-baseline-")
        root = Path(self.tmp.name)
        self.cwd = root / "work"
        self.cwd.mkdir()
        self.env = {
            **os.environ,
            "HOME": str(root / "home"),
            "MUSED_CONFIG_DIR": str(root / "config"),
            "MUSED_DATA_DIR": str(root / "data"),
            "MUSED_COOKIE_REFRESH_HOURS": "0",
            "NO_COLOR": "1",
        }
        for key in list(self.env):
            if key.startswith("MUSED_") and key not in {
                "MUSED_CONFIG_DIR",
                "MUSED_DATA_DIR",
                "MUSED_COOKIE_REFRESH_HOURS",
            }:
                del self.env[key]

    def close(self) -> None:
        self.tmp.cleanup()

    def cli(self, args: list[str]) -> tuple[float, int, int]:
        start = time.perf_counter()
        proc = subprocess.run(
            [self.binary, *args],
            cwd=self.cwd,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=30,
            check=False,
        )
        elapsed = (time.perf_counter() - start) * 1000
        errors = 0 if proc.returncode == 0 and proc.stdout else 1
        return elapsed, len(proc.stdout), errors

    def stdio_session(self, args: list[str], requests: list[dict]) -> tuple[list[float], list[int], int]:
        proc = subprocess.Popen(
            [self.binary, *args],
            cwd=self.cwd,
            env=self.env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        assert proc.stdin is not None and proc.stdout is not None
        samples: list[float] = []
        payloads: list[int] = []
        errors = 0
        try:
            for request in requests:
                start = time.perf_counter()
                proc.stdin.write(json.dumps(request) + "\n")
                proc.stdin.flush()
                if "id" not in request:
                    continue
                line = proc.stdout.readline()
                elapsed = (time.perf_counter() - start) * 1000
                samples.append(elapsed)
                payloads.append(len(line.encode()))
                try:
                    parsed = json.loads(line)
                    if parsed.get("id") != request["id"] or "result" not in parsed:
                        errors += 1
                except Exception:
                    errors += 1
        finally:
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
                errors += 1
        return samples, payloads, errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--runs", type=int, default=15)
    parser.add_argument("--repeat", type=int, default=100, help="in-process repeated calls")
    args = parser.parse_args()
    if not args.binary.is_file():
        parser.error(f"binary not found: {args.binary}")

    harness = Harness(args.binary.resolve())
    results = []
    try:
        for name, cli_args in [("cli --version", ["--version"]), ("cli --help", ["--help"])]:
            samples, payloads, errors = [], [], 0
            for _ in range(args.runs):
                sample, payload, error = harness.cli(cli_args)
                samples.append(sample)
                payloads.append(payload)
                errors += error
            results.append(summarize(name, samples, payloads, errors))

        acp_init = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": 1, "clientCapabilities": {}},
        }
        samples, payloads, errors = [], [], 0
        for _ in range(args.runs):
            got, sizes, error = harness.stdio_session(["acp", "--mode", "full_auto"], [acp_init])
            samples.extend(got)
            payloads.extend(sizes)
            errors += error
        results.append(summarize("acp initialize (fresh process)", samples, payloads, errors))

        mcp_requests = [
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "10wh-baseline", "version": "1"},
                },
            },
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
        ]
        samples, payloads, errors = [], [], 0
        for _ in range(args.runs):
            got, sizes, error = harness.stdio_session(["mcp"], mcp_requests)
            if len(got) == 2:
                samples.append(sum(got))
                payloads.append(sum(sizes))
            errors += error
        results.append(summarize("mcp initialize+tools/list (fresh process)", samples, payloads, errors))

        acp_repeat = [acp_init] + [
            {"jsonrpc": "2.0", "id": i + 2, "method": "session/list", "params": {}}
            for i in range(args.repeat)
        ]
        got, sizes, errors = harness.stdio_session(["acp", "--mode", "full_auto"], acp_repeat)
        results.append(summarize("acp session/list (in-process)", got[1:], sizes[1:], errors))

        mcp_repeat = mcp_requests[:2] + [
            {"jsonrpc": "2.0", "id": i + 2, "method": "tools/list"}
            for i in range(args.repeat)
        ]
        got, sizes, errors = harness.stdio_session(["mcp"], mcp_repeat)
        results.append(summarize("mcp tools/list (in-process)", got[1:], sizes[1:], errors))
    finally:
        harness.close()

    peak_child_rss_kb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    print(json.dumps({
        "binary": str(args.binary),
        "binary_bytes": args.binary.stat().st_size,
        "peak_child_rss_kb": peak_child_rss_kb,
        "loadavg": [round(v, 2) for v in os.getloadavg()],
        "results": results,
    }, indent=2))
    return 1 if any(r["errors"] for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
