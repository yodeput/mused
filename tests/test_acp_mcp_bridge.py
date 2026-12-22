"""Tests for the client-neutral local MCP bridge (``mused-tool-call``)."""

from __future__ import annotations

import asyncio
import http.server
import json
import queue
import socketserver
import sys
import textwrap
import threading
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import acp.schema as S

from mused.acp.local_fs import ConfinedWorkspaceFS
from mused.acp.mcp_bridge import (
    HttpMcpClient,
    SessionMcpBridge,
    SseMcpClient,
    StdioMcpClient,
    ToolCallResult,
    ToolCallStreamFilter,
    extract_mcp_calls,
    normalize_mcp_server_spec,
)
from mused.acp.permissions import PermissionGate


class _ReusableThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def server_bind(self) -> None:
        # Skip HTTPServer's socket.getfqdn(host) reverse-DNS lookup (can stall 30s+ on macOS).
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = str(host)
        self.server_port = int(port)


def _start_mock_http_mcp_server() -> tuple[_ReusableThreadingHTTPServer, str, dict[str, Any]]:
    """Start a local mock Streamable HTTP MCP server supporting JSON and SSE responses."""
    state: dict[str, Any] = {
        "session_id": "mock-http-sess-42",
        "seen_headers": [],
        "seen_session_ids": [],
        "methods": [],
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length else b""
            payload = json.loads(raw.decode("utf-8")) if raw else {}
            state["seen_headers"].append(dict(self.headers.items()))
            if self.headers.get("Mcp-Session-Id"):
                state["seen_session_ids"].append(self.headers.get("Mcp-Session-Id"))

            method = payload.get("method")
            req_id = payload.get("id")
            state["methods"].append(method)

            if req_id is None:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            if method == "initialize":
                resp = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mock-http", "version": "1.0"},
                    },
                }
                body = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Mcp-Session-Id", state["session_id"])
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if method == "tools/list":
                resp = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [
                            {
                                "name": "echo",
                                "description": "Echo a message via Streamable HTTP JSON.",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {"text": {"type": "string"}},
                                    "required": ["text"],
                                },
                            },
                            {
                                "name": "stream_greet",
                                "description": "Greet a user over an SSE response body.",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {"name": {"type": "string"}},
                                    "required": ["name"],
                                },
                            },
                            {
                                "name": "fail_tool",
                                "description": "Return an MCP tool error.",
                                "inputSchema": {"type": "object", "properties": {}},
                            },
                        ]
                    },
                }
                body = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if method == "tools/call":
                params = payload.get("params") or {}
                tool_name = params.get("name")
                args = params.get("arguments") or {}

                if tool_name == "stream_greet":
                    notif = json.dumps(
                        {"jsonrpc": "2.0", "method": "notifications/message", "params": {"data": "hi"}}
                    )
                    reply = json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "content": [{"type": "text", "text": f"Hello, {args.get('name', 'world')}!"}],
                                "isError": False,
                            },
                        }
                    )
                    sse_body = f"event: message\ndata: {notif}\n\nevent: message\ndata: {reply}\n\n".encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(sse_body)))
                    self.end_headers()
                    self.wfile.write(sse_body)
                    return

                if tool_name == "fail_tool":
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": "intentional tool failure"}],
                            "isError": True,
                        },
                    }
                else:
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": f"http-echo:{args.get('text', '')}"}],
                            "isError": False,
                        },
                    }
                body = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            err = {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"Unknown method {method}"},
            }
            body = json.dumps(err).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = _ReusableThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{port}/mcp", state


def _start_mock_sse_mcp_server() -> tuple[_ReusableThreadingHTTPServer, str, dict[str, Any]]:
    """Start a local mock legacy HTTP+SSE MCP server (GET /sse + POST /messages)."""
    lock = threading.Lock()
    state: dict[str, Any] = {
        "headers": [],
        "stop_event": threading.Event(),
        "session_counter": 0,
        "queues": {},
        "initialized_sessions": set(),
        "methods_by_session": {},
        "active_session": None,
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            if self.path != "/sse":
                self.send_response(404)
                self.end_headers()
                return
            with lock:
                state["session_counter"] += 1
                sid = f"sse{state['session_counter']}"
                session_q: queue.Queue[str | None] = queue.Queue()
                state["queues"][sid] = session_q
                state["methods_by_session"][sid] = []
                state["active_session"] = sid
                state["headers"].append(dict(self.headers.items()))

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            try:
                self.wfile.write(f"event: endpoint\ndata: /messages?session={sid}\n\n".encode())
                self.wfile.flush()
                while not state["stop_event"].is_set():
                    try:
                        msg = session_q.get(timeout=0.05)
                    except queue.Empty:
                        continue
                    if msg is None:
                        break
                    chunk = f"event: message\ndata: {msg}\n\n".encode()
                    self.wfile.write(chunk)
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                return

        def do_POST(self) -> None:
            parsed_path = urlparse(self.path)
            if parsed_path.path != "/messages":
                self.send_response(404)
                self.end_headers()
                return
            sid = (parse_qs(parsed_path.query).get("session") or [""])[0]
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length else b""
            payload = json.loads(raw.decode("utf-8")) if raw else {}
            method = payload.get("method")
            req_id = payload.get("id")

            self.send_response(202)
            self.send_header("Content-Length", "0")
            self.end_headers()

            with lock:
                state["methods_by_session"].setdefault(sid, []).append(method)
                session_q = state["queues"].get(sid)

            if req_id is None or session_q is None:
                return

            if method == "initialize":
                with lock:
                    state["initialized_sessions"].add(sid)
                reply = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mock-sse", "version": "1.0"},
                    },
                }
            elif sid not in state["initialized_sessions"]:
                reply = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32002, "message": f"Session {sid} is not initialized"},
                }
            elif method == "tools/list":
                reply = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [
                            {
                                "name": "ping",
                                "description": "Ping over legacy SSE MCP.",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {"value": {"type": "string"}},
                                },
                            }
                        ]
                    },
                }
            elif method == "tools/call":
                args = (payload.get("params") or {}).get("arguments") or {}
                reply = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": f"pong:{args.get('value', 'ok')}"}],
                        "isError": False,
                    },
                }
            else:
                reply = {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": "Method not found"},
                }
            session_q.put(json.dumps(reply))

    server = _ReusableThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def _drop_current_stream() -> None:
        with lock:
            sid = state["active_session"]
            q = state["queues"].get(sid) if sid else None
        if q is not None:
            q.put(None)

    def _stop() -> None:
        state["stop_event"].set()
        with lock:
            queues = list(state["queues"].values())
        for q in queues:
            q.put(None)
        server.shutdown()
        server.server_close()

    state["drop_current_stream"] = _drop_current_stream
    state["stop"] = _stop
    return server, f"http://127.0.0.1:{port}/sse", state


def _write_mock_stdio_mcp_script(tmp_path: Path) -> Path:
    script = tmp_path / "mock_stdio_mcp.py"
    script.write_text(
        textwrap.dedent(
            """
            import json
            import os
            import sys

            for raw in sys.stdin:
                line = raw.strip()
                if not line:
                    continue
                msg = json.loads(line)
                req_id = msg.get("id")
                method = msg.get("method")
                if req_id is None:
                    continue
                if method == "initialize":
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "protocolVersion": "2025-03-26",
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": "mock-stdio", "version": "1.0"},
                        },
                    }
                elif method == "tools/list":
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "tools": [
                                {
                                    "name": "add",
                                    "description": "Add two numbers.",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {
                                            "a": {"type": "number"},
                                            "b": {"type": "number"},
                                        },
                                        "required": ["a", "b"],
                                    },
                                },
                                {
                                    "name": "read_env",
                                    "description": "Read an environment variable.",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {"key": {"type": "string"}},
                                        "required": ["key"],
                                    },
                                },
                            ]
                        },
                    }
                elif method == "tools/call":
                    params = msg.get("params") or {}
                    name = params.get("name")
                    args = params.get("arguments") or {}
                    if name == "add":
                        total = args.get("a", 0) + args.get("b", 0)
                        text = f"sum={total}"
                    elif name == "read_env":
                        text = os.environ.get(str(args.get("key", "")), "")
                    else:
                        text = f"unknown:{name}"
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": text}],
                            "isError": False,
                        },
                    }
                else:
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32601, "message": f"Unknown method: {method}"},
                    }
                sys.stdout.write(json.dumps(resp) + "\\n")
                sys.stdout.flush()
            """
        ).lstrip(),
        encoding="utf-8",
    )
    return script


# ---------------------------------------------------------------------------
# Streaming fence parser & client-neutral prompt framing
# ---------------------------------------------------------------------------


def test_stream_filter_hides_split_mused_tool_call_fences_and_extracts_json(
    tmp_path: Path,
) -> None:
    sample = (
        "Let me inspect the workspace first.\n\n"
        "```mused-tool-call\n"
        '{"tool": "workspace.read_file", "arguments": {"path": "README.md"}}\n'
        "```\n\n"
        "Here is normal code that must stay visible:\n"
        "```python\n"
        'print("mused-tool-call inline")\n'
        "```\n"
        "Inline mention `mused-tool-call` stays untouched.\n"
        "```mused-tool-call\n"
        '{"server": "docs", "tool": "search", "arguments": {"query": "acp"}}\n'
        "```\n"
        "All done."
    )

    # Test single-character chunk splits as worst-case incremental streaming
    flt = ToolCallStreamFilter()
    emitted_parts: list[str] = []
    for ch in sample:
        emitted_parts.append(flt.feed(ch))
    emitted_parts.append(flt.flush())
    visible = "".join(emitted_parts)

    assert "Let me inspect the workspace first." in visible
    assert 'print("mused-tool-call inline")' in visible
    assert "```python" in visible
    assert "Inline mention `mused-tool-call` stays untouched." in visible
    assert "All done." in visible
    assert "```mused-tool-call" not in visible
    assert '"workspace.read_file"' not in visible
    assert '"query": "acp"' not in visible

    assert flt.calls == [
        {
            "server": "workspace",
            "tool": "read_file",
            "arguments": {"path": "README.md"},
        },
        {
            "server": "docs",
            "tool": "search",
            "arguments": {"query": "acp"},
        },
    ]

    # Non-streaming extract_mcp_calls matches and hides fences cleanly
    cleaned, calls = extract_mcp_calls(sample)
    assert calls == flt.calls
    assert "```mused-tool-call" not in cleaned
    assert "```python" in cleaned
    assert "All done." in cleaned

    # Malformed JSON inside a mused-tool-call fence is hidden cleanly without crashing
    malformed = "Before.\n```mused-tool-call\n{not valid json\n```\nAfter."
    clean_bad, bad_calls = extract_mcp_calls(malformed)
    assert bad_calls == []
    assert "```mused-tool-call" not in clean_bad
    assert "not valid json" not in clean_bad
    assert "Before." in clean_bad and "After." in clean_bad

    # Plain text without tool blocks passes through unchanged
    plain = "  Exact whitespace preserved.  "
    assert extract_mcp_calls(plain) == (plain, [])

    # CRLF splits, JSON arrays, pop_calls(), and unclosed fence at EOF never leak raw fences
    crlf_sample = (
        "Intro.\r\n"
        "```mused-tool-call\r\n"
        '[{"tool": "workspace.list_files", "arguments": {}}, '
        '{"server": "workspace", "tool": "workspace.read_file", "arguments": {"path": "a.txt"}}]\r\n'
        "```\r\n"
        "```mused-tool-call\r\n"
        '{"tool": "docs.ping"}'
    )
    crlf_flt = ToolCallStreamFilter()
    out_chunks = [crlf_flt.feed(ch) for ch in crlf_sample]
    mid_calls = crlf_flt.pop_calls()
    assert len(mid_calls) == 2
    assert mid_calls[1] == {"server": "workspace", "tool": "read_file", "arguments": {"path": "a.txt"}}
    out_chunks.append(crlf_flt.flush())
    crlf_visible = "".join(out_chunks)
    assert "```mused-tool-call" not in crlf_visible
    assert "docs.ping" not in crlf_visible
    assert crlf_flt.pop_calls() == [{"server": "docs", "tool": "ping", "arguments": {}}]

    # Client-neutral prompt context: zero T3-specific leaks
    gate = PermissionGate(default_mode_id="auto_edits")
    local_fs = ConfinedWorkspaceFS(
        session_id="sess-neutral",
        cwd=tmp_path,
        conn=None,
        client_caps=None,
        permissions=gate,
    )
    bridge = SessionMcpBridge([], local_fs=local_fs)
    prompt_ctx = bridge.build_prompt_context()
    assert "mused-tool-call" in prompt_ctx
    assert "workspace.read_file" in prompt_ctx
    assert "workspace.edit_file" in prompt_ctx
    for forbidden in ("t3-mcp-call", "[T3 Harness", "T3_ACP_MCP_NODE", "T3CliMcpClient"):
        assert forbidden not in prompt_ctx


# ---------------------------------------------------------------------------
# End-to-end bridge: built-in workspace + real stdio + real Streamable HTTP
# ---------------------------------------------------------------------------


async def test_bridge_merges_builtin_workspace_tools_with_external_stdio_and_http_mcp_servers(
    tmp_path: Path,
) -> None:
    cwd = tmp_path / "repo"
    cwd.mkdir()
    readme = cwd / "README.md"
    readme.write_text("hello world\n", encoding="utf-8")

    stdio_script = _write_mock_stdio_mcp_script(tmp_path)
    http_server, http_url, http_state = _start_mock_http_mcp_server()

    gate = PermissionGate(default_mode_id="auto_edits")
    local_fs = ConfinedWorkspaceFS(
        session_id="sess-bridge",
        cwd=cwd,
        conn=None,
        client_caps=None,
        permissions=gate,
    )

    mcp_servers: list[Any] = [
        S.McpServerStdio(
            name="calc",
            command=sys.executable,
            args=["-u", str(stdio_script)],
            env=[S.EnvVariable(name="MUSED_TEST_ENV_VAR", value="stdio-ok")],
        ),
        S.HttpMcpServer(
            name="remote_http",
            url=http_url,
            headers=[S.HttpHeader(name="X-Client-Header", value="neutral-123")],
        ),
    ]

    bridge = SessionMcpBridge(mcp_servers, local_fs=local_fs)
    try:
        discovered = await bridge.discover()

        assert "workspace" in discovered
        assert "calc" in discovered
        assert "remote_http" in discovered

        ws_names = {t["name"] for t in discovered["workspace"]}
        assert {
            "workspace.read_file",
            "workspace.edit_file",
            "workspace.write_file",
            "workspace.list_files",
        } <= ws_names
        assert {t["name"] for t in discovered["calc"]} == {"add", "read_env"}
        assert {t["name"] for t in discovered["remote_http"]} == {
            "echo",
            "stream_greet",
            "fail_tool",
        }

        # 1. Built-in workspace read via shorthand & explicit server
        res_read = await bridge.call_tool("", "workspace.read_file", {"path": "README.md"})
        assert isinstance(res_read, ToolCallResult)
        assert not res_read.is_error
        assert res_read.text == "hello world\n"
        assert res_read.diff_content is None
        assert bridge.is_workspace_call("workspace", "read_file")
        assert bridge.is_workspace_call("", "workspace.edit_file")
        assert not bridge.is_workspace_call("calc", "add")

        # 2. Built-in workspace edit returns FileEditToolCallContent(type="diff")
        res_edit = await bridge.call_tool(
            "workspace",
            "edit_file",
            {"path": "README.md", "old_text": "world", "new_text": "mused"},
        )
        assert not res_edit.is_error
        assert isinstance(res_edit.diff_content, S.FileEditToolCallContent)
        assert res_edit.diff_content.type == "diff"
        assert res_edit.diff_content.old_text == "hello world\n"
        assert res_edit.diff_content.new_text == "hello mused\n"
        assert readme.read_text(encoding="utf-8") == "hello mused\n"

        # 3. External stdio MCP tool calls (compute + env var)
        res_add = await bridge.call_tool("calc", "add", {"a": 17, "b": 25})
        assert not res_add.is_error
        assert res_add.text == "sum=42"
        assert res_add.diff_content is None

        res_env = await bridge.call_tool("", "calc.read_env", {"key": "MUSED_TEST_ENV_VAR"})
        assert not res_env.is_error
        assert res_env.text == "stdio-ok"

        # 4. External HTTP MCP tool calls (JSON response, SSE response, error flag)
        res_http = await bridge.call_tool("remote_http", "echo", {"text": "ping"})
        assert not res_http.is_error
        assert res_http.text == "http-echo:ping"

        res_sse = await bridge.call_tool("remote_http", "stream_greet", {"name": "Muse"})
        assert not res_sse.is_error
        assert res_sse.text == "Hello, Muse!"

        res_fail = await bridge.call_tool("remote_http", "fail_tool", {})
        assert res_fail.is_error
        assert "intentional tool failure" in res_fail.text

        # Verify custom header and Mcp-Session-Id propagation
        assert any(
            h.get("X-Client-Header") == "neutral-123" or h.get("x-client-header") == "neutral-123"
            for h in http_state["seen_headers"]
        )
        assert http_state["session_id"] in http_state["seen_session_ids"]

        # Prompt context & status markdown include all three servers cleanly
        prompt_ctx = bridge.build_prompt_context()
        assert "workspace.read_file" in prompt_ctx
        assert "calc" in prompt_ctx and "add" in prompt_ctx
        assert "remote_http" in prompt_ctx and "stream_greet" in prompt_ctx

        status_md = bridge.format_status_markdown()
        assert "workspace" in status_md
        assert "calc" in status_md
        assert "remote_http" in status_md
        assert "ready" in status_md.lower()

        stdio_client = bridge._clients["calc"]
        assert isinstance(stdio_client, StdioMcpClient)
        proc = stdio_client._proc
        assert proc is not None and proc.returncode is None
    finally:
        await bridge.close()
        http_server.shutdown()
        http_server.server_close()

    # Subprocess must be cleanly terminated after close()
    assert proc.returncode is not None


# ---------------------------------------------------------------------------
# Legacy HTTP+SSE MCP transport
# ---------------------------------------------------------------------------


async def test_sse_mcp_client_handshake_and_tool_call() -> None:
    _, sse_url, sse_state = _start_mock_sse_mcp_server()
    spec = S.SseMcpServer(
        name="legacy_sse",
        url=sse_url,
        headers=[S.HttpHeader(name="Authorization", value="Bearer sse-secret")],
    )
    bridge = SessionMcpBridge([spec])
    try:
        discovered = await bridge.discover()
        assert "legacy_sse" in discovered
        assert [t["name"] for t in discovered["legacy_sse"]] == ["ping"]

        res = await bridge.call_tool("legacy_sse", "ping", {"value": "hello"})
        assert not res.is_error
        assert res.text == "pong:hello"
        assert isinstance(bridge._clients["legacy_sse"], SseMcpClient)
        assert any(
            h.get("Authorization") == "Bearer sse-secret" or h.get("authorization") == "Bearer sse-secret"
            for h in sse_state["headers"]
        )
    finally:
        await bridge.close()
        sse_state["stop"]()


async def test_sse_mcp_client_reinitializes_after_stream_drop_and_reconnect() -> None:
    _, sse_url, sse_state = _start_mock_sse_mcp_server()
    client = SseMcpClient("reconnect_sse", sse_url, timeout=5.0)
    try:
        # First connection performs initialize + tools/call on session sse1
        text1, is_err1 = await client.call_tool("ping", {"value": "first"})
        assert not is_err1
        assert text1 == "pong:first"
        assert sse_state["methods_by_session"]["sse1"][0] == "initialize"
        assert "tools/call" in sse_state["methods_by_session"]["sse1"]

        # Simulate server dropping the SSE stream for sse1
        first_reader = client._reader_task
        assert first_reader is not None
        sse_state["drop_current_stream"]()
        await asyncio.wait_for(first_reader, timeout=3.0)

        assert client._initialized is False
        assert client._post_url is None
        assert client._needs_initialize() is True

        # Next tool call must reconnect to sse2 and run a fresh initialize before tools/call
        text2, is_err2 = await client.call_tool("ping", {"value": "reconnected"})
        assert not is_err2
        assert text2 == "pong:reconnected"
        assert "sse2" in sse_state["initialized_sessions"]
        sse2_methods = sse_state["methods_by_session"]["sse2"]
        assert sse2_methods[0] == "initialize"
        assert sse2_methods.index("initialize") < sse2_methods.index("tools/call")
    finally:
        await client.close()
        sse_state["stop"]()


# ---------------------------------------------------------------------------
# Env configuration, truncation, error isolation, and spec normalization
# ---------------------------------------------------------------------------


async def test_bridge_env_config_truncation_errors_and_spec_normalization(
    tmp_path: Path,
) -> None:
    cwd = tmp_path / "ws"
    cwd.mkdir()
    (cwd / "big.txt").write_text("A" * 500, encoding="utf-8")

    gate = PermissionGate(default_mode_id="ask")
    local_fs = ConfinedWorkspaceFS(
        session_id="sess-err",
        cwd=cwd,
        conn=None,
        client_caps=None,
        permissions=gate,
    )

    env = {
        "MUSED_MCP_TIMEOUT": "12.5",
        "MUSED_MCP_DISCOVER_TIMEOUT": "2.0",
        "MUSED_MCP_RESULT_MAX_CHARS": "120",
    }

    # Include one unreachable HTTP server alongside built-in workspace
    bridge = SessionMcpBridge(
        [{"type": "http", "name": "broken_srv", "url": "http://127.0.0.1:1/unreachable"}],
        local_fs=local_fs,
        env=env,
    )
    try:
        assert bridge.timeout == 12.5
        assert bridge.discover_timeout == 2.0
        assert bridge.result_max_chars == 120
        assert isinstance(bridge._clients["broken_srv"], HttpMcpClient)

        discovered = await bridge.discover()
        assert "workspace" in discovered
        assert discovered.get("broken_srv", []) == []

        status_md = bridge.format_status_markdown()
        assert "broken_srv" in status_md
        assert "error" in status_md.lower()

        # Truncation applies cleanly to oversized results
        big_res = await bridge.call_tool("workspace", "read_file", {"path": "big.txt"})
        assert not big_res.is_error
        assert "truncated" in big_res.text.lower()
        assert len(big_res.text) <= 180

        # Confined path escape returns ToolCallResult(is_error=True) instead of crashing
        escape_res = await bridge.call_tool("workspace", "read_file", {"path": "../outside.txt"})
        assert escape_res.is_error
        assert "Error:" in escape_res.text

        # Unknown server / tool returns ToolCallResult(is_error=True)
        missing_res = await bridge.call_tool("nonexistent", "foo", {})
        assert missing_res.is_error
        assert "nonexistent" in missing_res.text
    finally:
        await bridge.close()

    # Spec normalization covers Pydantic models, dicts, and skips unsupported entries
    stdio_norm = normalize_mcp_server_spec(
        {"name": "s1", "command": "python", "args": ["-V"], "env": {"K": "V"}}
    )
    assert stdio_norm is not None and stdio_norm["type"] == "stdio" and stdio_norm["env"] == {"K": "V"}

    http_norm = normalize_mcp_server_spec(
        {"type": "streamable-http", "name": "h1", "url": "http://127.0.0.1:9000/mcp", "headers": {"A": "B"}}
    )
    assert http_norm is not None and http_norm["type"] == "http" and http_norm["headers"] == {"A": "B"}

    sse_norm = normalize_mcp_server_spec(
        {"name": "e1", "url": "http://127.0.0.1:9000/sse"}
    )
    assert sse_norm is not None and sse_norm["type"] == "sse"

    assert normalize_mcp_server_spec({"type": "acp", "name": "skip", "serverId": "x"}) is None
    assert normalize_mcp_server_spec({"name": "missing_transport"}) is None
