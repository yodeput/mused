#!/usr/bin/env python3
"""Benchmark mused MCP HTTP/SSE huge-result handling at the binary level.

Scenarios (all loopback, fresh server process per run):
  post-10kb / post-1mb / post-50mb
      POST /mcp tools/call returning a ~10KB / 1MB / 50MB payload;
      completion = full response body read.
  sse-1mb / sse-50mb
      GET /sse, then POST /messages?session_id=...; completion = HTTP
      body read AND the SSE message frame received (the same encoded
      response travels both paths, as before).
  sse-slow-10mb
      GET /sse, read only the endpoint frame, then POST 8 huge
      /messages calls without ever reading the SSE socket again;
      completion = all 8 callers answered. A server that queues
      unboundedly or blocks on the slow consumer shows it in RSS
      and/or completion time.

What is faked, exactly: the tool is the real local-only
`muse_project_list`, but its projects file
(<config>/accounts/default/projects.json) is generated in a temp dir
with entries whose titles pad the result payload to the target size.
No network beyond 127.0.0.1, no account, no real config/data: HOME,
MUSED_CONFIG_DIR, MUSED_DATA_DIR, MUSED_DOWNLOAD_DIR and the XDG dirs
all point into the per-run temp dir and cookie keepalive is disabled.
The payload appears twice on the wire per response (content text +
structuredContent), so wire bytes are ~2x the payload target; that
shape is unchanged by the optimization.

Usage:
  flock "$BENCH_LOCK" python3 scripts/10wh/mcp-http.py \
      --before PATH [--after PATH] [--runs 5] [--tmp-root DIR]

With both binaries, runs interleave before/after/before/after... and
the report gives median + range per side for completion time, wire
bytes, and server peak RSS (VmHWM), plus total errors.
"""

import argparse
import json
import os
import re
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time

CALL = {
    "jsonrpc": "2.0",
    "id": 7,
    "method": "tools/call",
    "params": {"name": "muse_project_list", "arguments": {}},
}
PING = {"jsonrpc": "2.0", "id": 1, "method": "ping"}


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


def write_projects_fixture(path, target_bytes):
    """projects.json whose list result payload is ~target_bytes."""
    entry_title = 100_000
    count = max(1, round(target_bytes / entry_title))
    title_len = max(1, target_bytes // count)
    projects = {}
    for i in range(count):
        key = "/bench/project-%05d" % i
        projects[key] = {
            "path": key,
            "session_id": "bench-session-%05d" % i,
            "title": "x" * title_len,
            "created_at": 1.0,
            "updated_at": 1.0,
        }
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"version": 1, "projects": projects}, fh)


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class HttpReader:
    """Minimal HTTP/1.1 response reader counting wire bytes."""

    def __init__(self, sock):
        self.sock = sock
        self.buf = b""
        self.wire = 0

    def _fill(self):
        chunk = self.sock.recv(1 << 20)
        if not chunk:
            raise ConnectionError("socket closed early")
        self.wire += len(chunk)
        self.buf += chunk

    def read_until(self, marker):
        while marker not in self.buf:
            self._fill()
        idx = self.buf.index(marker) + len(marker)
        out, self.buf = self.buf[:idx], self.buf[idx:]
        return out

    def read_exact(self, n, keep_head=256, keep_tail=256):
        """Consume n body bytes; return (head, tail) samples."""
        head = b""
        tail = b""
        remaining = n
        while remaining > 0:
            if not self.buf:
                self._fill()
            take = min(remaining, len(self.buf))
            piece, self.buf = self.buf[:take], self.buf[take:]
            if len(head) < keep_head:
                head += piece[: keep_head - len(head)]
            tail = (tail + piece)[-keep_tail:]
            remaining -= take
        return head, tail

    def read_chunked_body(self):
        head = b""
        tail = b""
        total = 0
        while True:
            line = self.read_until(b"\r\n")[:-2].decode("ascii", "replace")
            size = int(line.split(";")[0].strip() or "0", 16)
            if size == 0:
                self.read_until(b"\r\n")  # trailer terminator
                return total, head, tail
            h, t = self.read_exact(size)
            if not head:
                head = h
            tail = t
            total += size
            self.read_exact(2)  # CRLF after chunk


def http_post(port, path, payload, timeout=120.0):
    body = json.dumps(payload).encode()
    req = (
        "POST %s HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        "Content-Type: application/json\r\nContent-Length: %d\r\n"
        "Connection: close\r\n\r\n" % (path, len(body))
    ).encode() + body
    started = time.monotonic()
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall(req)
        reader = HttpReader(sock)
        header_block = reader.read_until(b"\r\n\r\n")
        status = int(header_block.split(b" ", 2)[1])
        headers = header_block.lower()
        if b"transfer-encoding: chunked" in headers:
            body_len, head, tail = reader.read_chunked_body()
        else:
            match = re.search(rb"content-length: (\d+)", headers)
            body_len = int(match.group(1)) if match else 0
            head, tail = reader.read_exact(body_len)
        elapsed = time.monotonic() - started
    return {
        "status": status,
        "body_bytes": body_len,
        "wire_bytes": reader.wire,
        "head": head,
        "tail": tail,
        "secs": elapsed,
    }


def sse_connect(port, timeout=30.0, rcvbuf=None):
    sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    if rcvbuf:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
    sock.settimeout(timeout)
    sock.sendall(
        b"GET /sse HTTP/1.1\r\nHost: 127.0.0.1\r\n"
        b"Accept: text/event-stream\r\nConnection: close\r\n\r\n"
    )
    reader = HttpReader(sock)
    header_block = reader.read_until(b"\r\n\r\n")
    status = int(header_block.split(b" ", 2)[1])
    if status != 200:
        raise RuntimeError("GET /sse status %d" % status)
    # Endpoint frame (inside chunked encoding); read until session id
    # and the frame's blank line have both arrived.
    data = reader.buf
    reader.buf = b""
    while b"session_id=" not in data or b"\n\n" not in data:
        chunk = sock.recv(65536)
        if not chunk:
            raise ConnectionError("SSE closed before endpoint frame")
        reader.wire += len(chunk)
        data += chunk
    match = re.search(rb"session_id=([0-9a-f-]{36})", data)
    if not match:
        raise RuntimeError("no session_id in endpoint frame: %r" % data[:200])
    session_id = match.group(1).decode()
    leftover = data.split(b"\n\n", 1)[1]
    return sock, session_id, leftover, reader.wire


def rss_peak_mb(pid):
    try:
        with open("/proc/%d/status" % pid, encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return None


class Server:
    def __init__(self, binary, fixture, tmp_root):
        self.tmp = tempfile.TemporaryDirectory(prefix="mcp-http-bench-", dir=tmp_root)
        root = self.tmp.name
        account_dir = os.path.join(root, "config", "accounts", "default")
        os.makedirs(account_dir)
        os.makedirs(os.path.join(root, "home"))
        os.symlink(fixture, os.path.join(account_dir, "projects.json"))
        self.port = free_port()
        self.proc = subprocess.Popen(
            [
                binary,
                "mcp",
                "--transport",
                "streamable-http",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
            ],
            cwd=root,
            env=isolated_env(root),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        self.stderr_chunks = []
        threading.Thread(target=self._drain, daemon=True).start()
        deadline = time.monotonic() + 20.0
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    "server exited early: %s" % self.stderr_tail()
                )
            try:
                resp = http_post(self.port, "/mcp", PING, timeout=2.0)
                if resp["status"] == 200:
                    break
            except OSError:
                pass
            if time.monotonic() > deadline:
                raise RuntimeError("server did not become ready")
            time.sleep(0.02)

    def _drain(self):
        for chunk in self.proc.stderr:
            self.stderr_chunks.append(chunk)

    def stderr_tail(self):
        return b"".join(self.stderr_chunks)[-400:].decode(errors="replace")

    def close(self):
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait()
        self.tmp.cleanup()


def check_call_body(resp, target, errors, label):
    if resp["status"] not in (200, 202):
        errors.append("%s status %d" % (label, resp["status"]))
    if resp["body_bytes"] < target:
        errors.append(
            "%s body %d bytes < payload target %d"
            % (label, resp["body_bytes"], target)
        )
    if b'"id":7' not in resp["head"]:
        errors.append("%s head missing id: %r" % (label, resp["head"][:80]))
    if not resp["tail"].rstrip().endswith(b"}}}"):
        errors.append("%s tail malformed: %r" % (label, resp["tail"][-80:]))


def run_post(binary, fixture, target, tmp_root):
    errors = []
    server = Server(binary, fixture, tmp_root)
    try:
        resp = http_post(server.port, "/mcp", CALL)
        check_call_body(resp, target, errors, "post")
        return {
            "secs": resp["secs"],
            "wire": resp["wire_bytes"],
            "rss_mb": rss_peak_mb(server.proc.pid),
            "errors": errors,
        }
    finally:
        server.close()


def run_sse(binary, fixture, target, tmp_root):
    errors = []
    server = Server(binary, fixture, tmp_root)
    sock = None
    try:
        sock, session_id, leftover, _ = sse_connect(server.port)
        received = {"bytes": len(leftover), "done_at": None, "error": None}
        started = time.monotonic()

        def read_frame():
            tail = leftover
            try:
                while b"\n\n" not in tail:
                    chunk = sock.recv(1 << 20)
                    if not chunk:
                        received["error"] = "SSE closed before message frame"
                        return
                    received["bytes"] += len(chunk)
                    tail = (tail + chunk)[-4:]
                received["done_at"] = time.monotonic()
            except OSError as exc:
                received["error"] = str(exc)

        reader = threading.Thread(target=read_frame, daemon=True)
        reader.start()
        resp = http_post(server.port, "/messages?session_id=" + session_id, CALL)
        check_call_body(resp, target, errors, "sse-post")
        reader.join(timeout=60.0)
        if received["error"]:
            errors.append(received["error"])
        if received["done_at"] is None:
            errors.append("SSE message frame not received")
            secs = resp["secs"]
        else:
            secs = max(resp["secs"], received["done_at"] - started)
        if received["bytes"] < target:
            errors.append(
                "SSE frame %d bytes < payload target %d"
                % (received["bytes"], target)
            )
        return {
            "secs": secs,
            "wire": resp["wire_bytes"] + received["bytes"],
            "rss_mb": rss_peak_mb(server.proc.pid),
            "errors": errors,
        }
    finally:
        if sock is not None:
            sock.close()
        server.close()


def run_slow(binary, fixture, target, tmp_root, posts=8):
    errors = []
    server = Server(binary, fixture, tmp_root)
    sock = None
    try:
        sock, session_id, _leftover, _ = sse_connect(server.port, rcvbuf=4096)
        # Never read the SSE socket again.
        started = time.monotonic()
        wire = 0
        for i in range(posts):
            resp = http_post(
                server.port, "/messages?session_id=" + session_id, CALL
            )
            check_call_body(resp, target, errors, "slow-post-%d" % i)
            wire += resp["wire_bytes"]
        secs = time.monotonic() - started
        return {
            "secs": secs,
            "wire": wire,
            "rss_mb": rss_peak_mb(server.proc.pid),
            "errors": errors,
        }
    finally:
        if sock is not None:
            sock.close()
        server.close()


SCENARIOS = [
    ("post-10kb", 10_000, run_post),
    ("post-1mb", 1_000_000, run_post),
    ("post-50mb", 50_000_000, run_post),
    ("sse-1mb", 1_000_000, run_sse),
    ("sse-50mb", 50_000_000, run_sse),
    ("sse-slow-10mb-x8", 10_000_000, run_slow),
]


def summarize(label, scenario, results):
    def stats(key, fmt):
        values = [r[key] for r in results if r[key] is not None]
        if not values:
            return "n/a"
        return ("median " + fmt + " range " + fmt + "-" + fmt) % (
            statistics.median(values),
            min(values),
            max(values),
        )

    error_count = sum(len(r["errors"]) for r in results)
    print(
        "%s %s: runs=%d errors=%d completion %s wire %s rss_peak %s"
        % (
            label,
            scenario,
            len(results),
            error_count,
            stats("secs", "%.3fs"),
            stats("wire", "%.0fB"),
            stats("rss_mb", "%.1fMB"),
        )
    )
    for r in results:
        for err in r["errors"]:
            print("    error: %s" % err)
    return error_count


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--before", required=True, help="path to the before mused binary")
    parser.add_argument("--after", help="path to the after mused binary")
    parser.add_argument("--runs", type=int, default=5, help="runs per binary (default 5)")
    parser.add_argument("--tmp-root", help="directory for per-run temp dirs")
    args = parser.parse_args()
    for path in (args.before, args.after):
        if path and not os.access(path, os.X_OK):
            print("error: not executable: %s" % path, file=sys.stderr)
            return 2
    try:
        load = " ".join("%.2f" % v for v in os.getloadavg())
    except OSError:
        load = "unknown"
    print("loadavg at start: %s; runs=%d per binary, interleaved" % (load, args.runs))
    print("fake: muse_project_list over generated projects.json; loopback only")

    sides = [("before", args.before)]
    if args.after:
        sides.append(("after", args.after))
    results = {(label, name): [] for label, _ in sides for name, _, _ in SCENARIOS}
    with tempfile.TemporaryDirectory(prefix="mcp-http-fixtures-", dir=args.tmp_root) as fix_root:
        fixtures = {}
        for _name, target, _fn in SCENARIOS:
            if target not in fixtures:
                path = os.path.join(fix_root, "projects-%d.json" % target)
                write_projects_fixture(path, target)
                fixtures[target] = path
        for run in range(args.runs):
            for label, binary in sides:  # interleave A/B runs
                for name, target, fn in SCENARIOS:
                    try:
                        result = fn(binary, fixtures[target], target, args.tmp_root)
                    except Exception as exc:  # noqa: BLE001 - bench error
                        result = {
                            "secs": None,
                            "wire": None,
                            "rss_mb": None,
                            "errors": [str(exc)],
                        }
                    results[(label, name)].append(result)
                    print(
                        "%s %s run %d/%d: secs=%s wire=%s rss=%s errors=%d"
                        % (
                            label,
                            name,
                            run + 1,
                            args.runs,
                            "%.3f" % result["secs"] if result["secs"] else "n/a",
                            result["wire"],
                            "%.1fMB" % result["rss_mb"] if result["rss_mb"] else "n/a",
                            len(result["errors"]),
                        ),
                        flush=True,
                    )
    total_errors = 0
    for name, _target, _fn in SCENARIOS:
        for label, _binary in sides:
            total_errors += summarize(label, name, results[(label, name)])
    return 1 if total_errors else 0


if __name__ == "__main__":
    sys.exit(main())
