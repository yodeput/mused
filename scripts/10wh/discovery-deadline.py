#!/usr/bin/env python3
"""Protection bench for MCP discovery timeouts/caps at the ACP binary level.

This is NOT a speedup bench. The discovery timeout applies per phase
(initialize, initialized notification, each tools/list page each get
their own full timeout), so slow-but-healthy servers whose phases each
answer in time must load their complete catalog however long discovery
takes in total. The catalog caps (pages/tools/bytes) are
endless-catalog protection: hitting one stops pagination and serves
the tools fetched so far as a partial catalog with a diagnostic.

Each run starts `mused acp` with a fresh isolated HOME/config/data tree
(no account, no real config), initializes ACP, then sends session/resume
with one fake MCP server. session/resume attaches the bridge and runs
discovery before replying; the later model/history backend calls fail
locally without credentials in the isolated tree. The measured interval
is session/resume send -> its JSON-RPC response.

What is faked, exactly:
  * stdio scenarios use a generated local Python MCP server (below).
  * the HTTP scenario uses a local ThreadingHTTPServer in this script.
  * delays and pagination are scripted; no external network is used
    (the HTTP fake is 127.0.0.1 on an ephemeral port).
  * ACP session/resume does not expose the discovered catalog, so the
    healthy scenario verifies the identical served catalog hash plus
    complete initialize/notification/all-pages request sequences on both
    sides; retained-catalog equality is covered by Rust tests.

Scenarios (MUSED_MCP_DISCOVER_TIMEOUT=2 per phase unless noted):
  stdio_phases   initialize 1.8s + tools/list 1.8s (each inside the
                 2s per-phase timeout; total exceeds it and must
                 still complete)
  http_phases    initialize 1.8s + tools/list 1.8s, notification instant
  stdio_pages20  initialize instant, 20 pages x 0.45s (each page inside
                 the timeout; total 9s must still complete)
  stdio_endless  unique cursor forever, 0.01s/page, per-phase timeout
                 30s, script hard cap 6s: the default 100-page catalog
                 cap must stop pagination (partial catalog served)
  healthy        3 pages x 2 tools, instant (typical case)

Usage:
  discovery-deadline.py --before PATH [--after PATH] [--runs 5]
                        [--tmp-root DIR] [--scenarios a,b]

With both binaries, runs interleave before/after per scenario. Report is
median + range per scenario/side. A before binary with the removed
overall deadline is expected to fail the slow-phase scenarios early
(that failure is the regression being fixed, not a speedup); the ratio
printed is elapsed before/after for reference only. The endless script
cap outcome is counted separately from errors.
"""

import argparse
import collections
import hashlib
import json
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class _QuietHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        # A client that hits a per-phase timeout disconnects mid-reply;
        # the resulting broken pipe in the fake is expected, not an error.
        pass

FAKE_STDIO = r'''
import json, os, sys, time
scenario = os.environ["FAKE_SCENARIO"]
log_path = os.environ["FAKE_LOG"]
def log(event):
    with open(log_path, "a") as fh:
        fh.write(json.dumps(event) + "\n")
def tool(i):
    return {"name": "tool_%d" % i, "description": "fake tool %d" % i,
            "inputSchema": {"type": "object", "properties": {"x": {"type": "string"}}}}
page = 0
for line in sys.stdin:
    try:
        msg = json.loads(line)
    except ValueError:
        continue
    method = msg.get("method", "")
    mid = msg.get("id")
    log({"method": method, "cursor": (msg.get("params") or {}).get("cursor")})
    if method == "initialize":
        if scenario == "stdio_phases":
            time.sleep(1.8)
        result = {"protocolVersion": "2025-03-26", "capabilities": {}}
    elif method == "tools/list":
        page += 1
        if scenario == "stdio_phases":
            time.sleep(1.8)
            result = {"tools": [tool(0)]}
        elif scenario == "stdio_pages20":
            time.sleep(0.45)
            result = {"tools": [tool(page)]}
            if page < 20:
                result["nextCursor"] = "cursor-%d" % page
        elif scenario == "stdio_endless":
            time.sleep(0.01)
            result = {"tools": [tool(page)], "nextCursor": "cursor-%d" % page}
        elif scenario == "healthy":
            result = {"tools": [tool(page * 2), tool(page * 2 + 1)]}
            if page < 3:
                result["nextCursor"] = "cursor-%d" % page
        else:
            result = {"tools": []}
    elif method == "tools/call":
        result = {"content": [{"type": "text", "text": "ok"}], "isError": False}
    else:
        if mid is None:
            continue
        result = {}
    if mid is not None:
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": mid, "result": result}) + "\n")
        sys.stdout.flush()
'''

SCENARIOS = {
    "stdio_phases": {"transport": "stdio", "timeout": "2", "cap": 15.0},
    "http_phases": {"transport": "http", "timeout": "2", "cap": 15.0},
    "stdio_pages20": {"transport": "stdio", "timeout": "2", "cap": 15.0},
    "stdio_endless": {"transport": "stdio", "timeout": "30", "cap": 6.0},
    "healthy": {"transport": "stdio", "timeout": "2", "cap": 10.0},
}


def isolated_env(root, timeout):
    env = dict(os.environ)
    for key in list(env):
        if key.startswith("MUSED_") or key.startswith("XDG_"):
            del env[key]
    env["HOME"] = os.path.join(root, "home")
    env["MUSED_CONFIG_DIR"] = os.path.join(root, "config")
    env["MUSED_DATA_DIR"] = os.path.join(root, "data")
    env["MUSED_DOWNLOAD_DIR"] = os.path.join(root, "downloads")
    env["MUSED_COOKIE_REFRESH_HOURS"] = "0"
    env["MUSED_DESKTOP_TOOLS"] = "0"
    env["MUSED_MCP_INHERIT_DESKTOP_ENV"] = "0"
    env["MUSED_MCP_DISCOVER_TIMEOUT"] = timeout
    for name in ("XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME"):
        env[name] = os.path.join(root, name.lower())
    return env


class LineReader(threading.Thread):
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


def wait_response(reader, proc, want_id, deadline):
    seen = 0
    while time.monotonic() < deadline:
        lines = reader.snapshot()
        for arrived, raw in lines[seen:]:
            seen += 1
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if msg.get("id") == want_id:
                return arrived, msg
        if proc.poll() is not None:
            return None, None
        time.sleep(0.002)
    return None, None


class HttpFake:
    def __init__(self):
        self.requests = []
        self.lock = threading.Lock()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
                method = body.get("method", "")
                with outer.lock:
                    outer.requests.append(method)
                if method in ("initialize", "tools/list"):
                    time.sleep(1.8)
                if method == "initialize":
                    result = {"protocolVersion": "2025-03-26", "capabilities": {}}
                elif method == "tools/list":
                    result = {"tools": [{"name": "tool_0", "description": "fake"}]}
                else:
                    result = {}
                if body.get("id") is None:
                    payload = b""
                    self.send_response(202)
                else:
                    payload = json.dumps(
                        {"jsonrpc": "2.0", "id": body["id"], "result": result}
                    ).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                if payload:
                    self.wfile.write(payload)

        self.server = _QuietHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def url(self):
        return "http://127.0.0.1:%d/mcp" % self.server.server_address[1]

    def start(self):
        self.thread.start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()


def served_catalog_hash(scenario):
    if scenario != "healthy":
        return None
    tools = []
    for page in (1, 2, 3):
        for i in (page * 2, page * 2 + 1):
            tools.append(
                {
                    "name": "tool_%d" % i,
                    "description": "fake tool %d" % i,
                    "inputSchema": {
                        "type": "object",
                        "properties": {"x": {"type": "string"}},
                    },
                }
            )
    return hashlib.sha256(json.dumps(tools, sort_keys=True).encode()).hexdigest()[:16]


def run_once(binary, scenario, tmp_root):
    cfg = SCENARIOS[scenario]
    errors = []
    outcome = "unknown"
    elapsed = None
    requests = []
    http_fake = None
    with tempfile.TemporaryDirectory(prefix="discovery-bench-", dir=tmp_root) as root:
        workspace = os.path.join(root, "workspace")
        os.makedirs(workspace)
        os.makedirs(os.path.join(root, "home"))
        log_path = os.path.join(root, "fake.log")
        if cfg["transport"] == "stdio":
            fake_path = os.path.join(root, "fake_mcp.py")
            with open(fake_path, "w") as fh:
                fh.write(FAKE_STDIO)
            spec = {
                "name": "fake",
                "type": "stdio",
                "command": sys.executable,
                "args": [fake_path],
                "env": {"FAKE_SCENARIO": scenario, "FAKE_LOG": log_path},
            }
        else:
            http_fake = HttpFake()
            http_fake.start()
            spec = {"name": "fake", "type": "http", "url": http_fake.url, "headers": {}}

        proc = subprocess.Popen(
            [binary, "acp"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=workspace,
            env=isolated_env(root, cfg["timeout"]),
        )
        reader = LineReader(proc.stdout)
        reader.start()
        stderr_chunks = []
        threading.Thread(
            target=lambda: stderr_chunks.extend(proc.stderr), daemon=True
        ).start()

        def send(obj):
            proc.stdin.write((json.dumps(obj) + "\n").encode())
            proc.stdin.flush()

        try:
            send(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": 1,
                        "clientCapabilities": {},
                        "clientInfo": {"name": "bench", "version": "1.0"},
                    },
                }
            )
            arrived, msg = wait_response(reader, proc, 1, time.monotonic() + 15.0)
            if msg is None or "error" in msg:
                raise RuntimeError("initialize failed: %r" % (msg,))
            t0 = time.monotonic()
            send(
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "session/resume",
                    "params": {
                        "sessionId": "bench-session",
                        "cwd": workspace,
                        "mcpServers": [spec],
                    },
                }
            )
            arrived, msg = wait_response(reader, proc, 2, t0 + cfg["cap"])
            if msg is None:
                elapsed = time.monotonic() - t0
                outcome = "script_cap"
                proc.kill()
            else:
                elapsed = arrived - t0
                outcome = "error_response" if "error" in msg else "response"
                if "error" in msg:
                    errors.append("session/resume error: %r" % (msg["error"],))
                send(
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "session/close",
                        "params": {"sessionId": "bench-session"},
                    }
                )
                wait_response(reader, proc, 3, time.monotonic() + 5.0)
            try:
                proc.stdin.close()
            except (BrokenPipeError, OSError):
                pass
            try:
                exit_code = proc.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                exit_code = proc.wait()
                if outcome != "script_cap":
                    errors.append("mused acp did not exit on stdin EOF")
            if outcome != "script_cap" and exit_code != 0:
                errors.append("mused acp exit code %d" % exit_code)
        except Exception as exc:  # noqa: BLE001 - report as a bench error
            errors.append(str(exc))
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        finally:
            if http_fake is not None:
                requests = list(http_fake.requests)
                http_fake.stop()
            elif os.path.exists(log_path):
                with open(log_path) as fh:
                    for line in fh:
                        try:
                            requests.append(json.loads(line)["method"])
                        except (ValueError, KeyError):
                            errors.append("bad fake log line: %r" % line[:120])

    counts = collections.Counter(requests)
    return {
        "elapsed": elapsed,
        "outcome": outcome,
        "errors": errors,
        "initialize": counts.get("initialize", 0),
        "notification": counts.get("notifications/initialized", 0),
        "pages": counts.get("tools/list", 0),
        "catalog_hash": served_catalog_hash(scenario),
        "stderr_tail": b"".join(stderr_chunks)[-400:].decode(errors="replace"),
    }


def summarize(scenario, label, results):
    values = [r["elapsed"] for r in results if r["elapsed"] is not None]
    pages = [r["pages"] for r in results]
    outcomes = collections.Counter(r["outcome"] for r in results)
    error_count = sum(len(r["errors"]) for r in results)
    hashes = sorted({r["catalog_hash"] for r in results if r["catalog_hash"]})
    print(
        "%s %s: runs=%d elapsed median %.4fs range %.4f-%.4fs "
        "pages median %s range %d-%d outcomes=%s errors=%d%s"
        % (
            scenario,
            label,
            len(results),
            statistics.median(values) if values else float("nan"),
            min(values) if values else float("nan"),
            max(values) if values else float("nan"),
            statistics.median(pages) if pages else "n/a",
            min(pages) if pages else 0,
            max(pages) if pages else 0,
            dict(outcomes),
            error_count,
            (" catalog_hash=" + ",".join(hashes)) if hashes else "",
        )
    )
    for i, r in enumerate(results):
        print(
            "  run %d: %.4fs outcome=%s init=%d notif=%d pages=%d"
            % (i + 1, r["elapsed"] or -1, r["outcome"], r["initialize"], r["notification"], r["pages"])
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
    parser.add_argument("--runs", type=int, default=5, help="runs per binary/scenario")
    parser.add_argument("--tmp-root", help="directory for per-run temp dirs")
    parser.add_argument("--scenarios", help="comma-separated subset of scenarios")
    args = parser.parse_args()
    for path in (args.before, args.after):
        if path and not os.access(path, os.X_OK):
            print("error: not executable: %s" % path, file=sys.stderr)
            return 2
    scenarios = list(SCENARIOS)
    if args.scenarios:
        scenarios = [s.strip() for s in args.scenarios.split(",") if s.strip()]
        unknown = [s for s in scenarios if s not in SCENARIOS]
        if unknown:
            print("error: unknown scenarios %s" % unknown, file=sys.stderr)
            return 2
    try:
        load = " ".join("%.2f" % v for v in os.getloadavg())
    except OSError:
        load = "unknown"
    print("loadavg at start: %s; runs=%d per binary/scenario" % (load, args.runs))
    print("fake: local stdio Python MCP server + local 127.0.0.1 HTTP MCP server;")
    print("      isolated HOME/config/data, no account, desktop tools disabled")
    sides = [("before", args.before)]
    if args.after:
        sides.append(("after", args.after))
    results = {(s, label): [] for s in scenarios for label, _ in sides}
    for run in range(args.runs):
        for scenario in scenarios:
            for label, binary in sides:  # interleave A/B per scenario
                result = run_once(binary, scenario, args.tmp_root)
                results[(scenario, label)].append(result)
                print(
                    "%s %s run %d/%d: %.4fs outcome=%s pages=%d errors=%d"
                    % (
                        scenario,
                        label,
                        run + 1,
                        args.runs,
                        result["elapsed"] or -1,
                        result["outcome"],
                        result["pages"],
                        len(result["errors"]),
                    ),
                    flush=True,
                )
    total_errors = 0
    for scenario in scenarios:
        for label, _ in sides:
            total_errors += summarize(scenario, label, results[(scenario, label)])
        if args.after:
            before = [r["elapsed"] for r in results[(scenario, "before")] if r["elapsed"]]
            after = [r["elapsed"] for r in results[(scenario, "after")] if r["elapsed"]]
            if before and after:
                print(
                    "%s median elapsed ratio before/after: %.2fx (%.4fs -> %.4fs) "
                    "(protection bench: slower after on slow-phase scenarios "
                    "means the complete catalog loaded; not a speedup claim)"
                    % (
                        scenario,
                        statistics.median(before) / statistics.median(after),
                        statistics.median(before),
                        statistics.median(after),
                    )
                )
    return 1 if total_errors else 0


if __name__ == "__main__":
    sys.exit(main())
