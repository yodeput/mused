"""Tests for the harness-agnostic 25-tool FastMCP server (`mused/mcp/server.py`)."""

from __future__ import annotations

import json
import logging
import sys
import threading
from pathlib import Path
from typing import Any

import httpx
import pytest

from mused.cli.main import main as cli_main
from mused.core.client import MuseClient
from mused.core.config import MusedPaths
from mused.core.gateway import AuthError, GatewayError, VMUnavailableError
from mused.mcp.server import (
    BearerTokenMiddleware,
    build_http_app,
    create_mcp_server,
    serve_mcp,
    validate_http_binding,
)

EXPECTED_25_TOOLS = {
    "muse_status",
    "muse_usage",
    "muse_wake",
    "muse_threads",
    "muse_thread_create",
    "muse_thread_rename",
    "muse_thread_archive",
    "muse_thread_pin",
    "muse_thread_delete",
    "muse_send",
    "muse_wait_reply",
    "muse_history",
    "muse_feed",
    "muse_memory_search",
    "muse_memory_get",
    "muse_tasks",
    "muse_task_runs",
    "muse_task_delete",
    "muse_files",
    "muse_upload",
    "muse_download",
    "muse_raw",
    "muse_project_init",
    "muse_project_resolve",
    "muse_project_list",
}

FORBIDDEN_LEGACY_TOOLS = {
    "batch_search",
    "apply_edits",
    "read_slices",
    "quick_outline",
    "run_checks",
    "muse_thread_sync",
    "muse_thread_unsync",
    "muse_watches",
}


class _FakeContext:
    """Minimal async Context stand-in that records MCP progress notifications."""

    def __init__(self) -> None:
        self.progress_events: list[tuple[float, float | None, str | None]] = []

    async def report_progress(
        self,
        progress: float,
        total: float | None = None,
        message: str | None = None,
    ) -> None:
        self.progress_events.append((progress, total, message))


class _FakeGateway:
    """In-memory Muse gateway double for MuseClient roundtrip tests."""

    def __init__(self) -> None:
        self.vm_id = "vm-test-1"
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.next_session_num = 1
        self.raw_response: dict[str, Any] = {
            "ok": True,
            "user": "alice",
            "access_token": "tok-super-secret",
            "cookie": "hatch_sess=secret-cookie",
            "api_key": "sk-secret",
            "nested": {
                "password": "hunter2",
                "client_secret": "cs-xyz",
                "token_count": 42,
            },
        }

    def is_alive(self) -> bool:
        return True

    def close(self) -> None:
        return None

    def call_json(
        self,
        method: str,
        *,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> Any:
        self.calls.append(
            (method, {"path_params": path_params, "body": body, "query": query, "timeout": timeout})
        )
        if method == "session.start":
            sid = f"sess-proj-{self.next_session_num}"
            self.next_session_num += 1
            title = (body or {}).get("params", {}).get("title", "Untitled")
            return {"session_id": sid, "title": title}
        if method == "memory.search":
            return {"results": [{"path": "memory/prefs.md", "snippet": "Prefers concise output"}]}
        if method == "memory.get":
            return {"path": (body or {}).get("path"), "content": "Line 1\nLine 2\n"}
        if method == "tasks.list":
            return {"tasks": [{"job_id": "job-1", "name": "Daily Summary", "enabled": True}]}
        if method == "tasks.runs":
            return {
                "runs": [
                    {"run_id": "run-1", "job_id": (query or {}).get("job_id") or "job-1", "status": "ok"}
                ]
            }
        if method == "tasks.delete":
            return {"ok": True, "deleted": (path_params or {}).get("job_id")}
        if method == "identity":
            return self.raw_response
        return {"ok": True, "method": method}


class _StubMuseClient:
    """In-memory MuseClient double recording calls and simulating progress/errors."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.send_thread_ids: list[int] = []
        self.wait_thread_ids: list[int] = []
        self.error_for: dict[str, Exception] = {}

    def close(self) -> None:
        return None

    def _check(self, name: str, *args: Any, **kwargs: Any) -> None:
        self.calls.append((name, args, kwargs))
        if name in self.error_for:
            raise self.error_for[name]

    def status(self, *, check_vm: bool = True, include_usage: bool = False) -> dict[str, Any]:
        self._check("status", check_vm=check_vm, include_usage=include_usage)
        return {
            "ok": True,
            "authenticated": True,
            "vm_id": "vm-1",
            "vm_status": "online",
            "thread_count": 2,
        }

    def usage(self) -> dict[str, Any]:
        self._check("usage")
        return {
            "plan_name": "Muse Free",
            "subscription_type": "FREE",
            "usage": {"percent_used": 12, "quota_status": "SUFFICIENT"},
        }

    def wake(self, *, wait_ready: bool = True, timeout: float | None = None) -> dict[str, Any]:
        self._check("wake", wait_ready=wait_ready, timeout=timeout)
        return {"ok": True, "vm_id": "vm-1", "ready": wait_ready}

    def threads(
        self,
        *,
        include_archived: bool = False,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        self._check("threads", include_archived=include_archived, limit=limit)
        return [{"session_id": "sess-1", "title": "Main Project"}]

    def thread_create(
        self,
        title: str | None = None,
        *,
        origin: str = "fresh",
        lifecycle: str = "persistent",
    ) -> dict[str, Any]:
        self._check("thread_create", title=title, origin=origin, lifecycle=lifecycle)
        return {"session_id": "sess-new", "title": title or "Untitled"}

    def thread_rename(self, session_id: str, title: str) -> dict[str, Any]:
        self._check("thread_rename", session_id, title)
        return {"ok": True, "session_id": session_id, "title": title}

    def thread_archive(self, session_id: str, *, archived: bool = True) -> dict[str, Any]:
        self._check("thread_archive", session_id, archived=archived)
        return {"ok": True, "session_id": session_id, "archived": archived}

    def thread_pin(self, session_id: str, *, pinned: bool = True) -> dict[str, Any]:
        self._check("thread_pin", session_id, pinned=pinned)
        return {"ok": True, "session_id": session_id, "pinned": pinned}

    def thread_delete(self, session_id: str) -> dict[str, Any]:
        self._check("thread_delete", session_id)
        return {"ok": True, "session_id": session_id, "deleted": True}

    def send(
        self,
        message: str,
        *,
        session_id: str | None = None,
        files: Any = None,
        images: Any = None,
        timeout: float = 120.0,
        wait: bool = True,
        download_media: bool = True,
        download_dir: Any = None,
        progress_cb: Any = None,
    ) -> dict[str, Any]:
        self.send_thread_ids.append(threading.get_ident())
        self._check(
            "send",
            message,
            session_id=session_id,
            files=files,
            images=images,
            timeout=timeout,
            wait=wait,
            download_media=download_media,
            download_dir=download_dir,
        )
        if progress_cb is not None:
            progress_cb("Inspecting workspace...", 0.4, timeout)
            progress_cb("Drafting response...", 0.9, timeout)
        return {
            "status": "still_running",
            "session_id": session_id,
            "baseline": 5,
            "partial_text": "Working on it",
            "last_commentary": "Drafting response...",
            "elapsed_seconds": 1.0,
            "uploaded": [],
        }

    def wait_reply(
        self,
        *,
        session_id: str | None = None,
        baseline: int = 0,
        timeout: float = 120.0,
        download_media: bool = True,
        download_dir: Any = None,
        progress_cb: Any = None,
    ) -> dict[str, Any]:
        self.wait_thread_ids.append(threading.get_ident())
        self._check(
            "wait_reply",
            session_id=session_id,
            baseline=baseline,
            timeout=timeout,
            download_media=download_media,
            download_dir=download_dir,
        )
        if progress_cb is not None:
            progress_cb("Streaming reply...", 1.2, timeout)
        return {
            "status": "completed",
            "session_id": session_id,
            "seq": baseline + 2,
            "baseline": baseline,
            "text": "Final answer from Muse.",
            "choices": {},
            "resources": [],
        }

    def history(self, session_id: str | None = None, *, limit: int = 20) -> list[dict[str, Any]]:
        self._check("history", session_id=session_id, limit=limit)
        return [{"seq": 1, "role": "user", "text": "Hi"}]

    def feed(self, *, limit: int | None = None, query: Any = None) -> dict[str, Any]:
        self._check("feed", limit=limit, query=query)
        return {"items": [{"id": "feed-1", "title": "Goal updated"}]}

    def memory_search(self, query: str, *, limit: int | None = None) -> dict[str, Any]:
        self._check("memory_search", query, limit=limit)
        return {"results": [{"path": "memory/note.md", "snippet": query}]}

    def memory_get(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> dict[str, Any]:
        self._check("memory_get", path, start_line=start_line, end_line=end_line)
        return {"path": path, "content": "Stored memory text"}

    def tasks_list(self) -> dict[str, Any]:
        self._check("tasks_list")
        return {"tasks": [{"job_id": "job-9", "name": "Nightly"}]}

    def tasks_runs(self, *, job_id: str | None = None, limit: int | None = None) -> dict[str, Any]:
        self._check("tasks_runs", job_id=job_id, limit=limit)
        return {"runs": [{"run_id": "r-1", "job_id": job_id or "job-9", "status": "succeeded"}]}

    def tasks_delete(self, job_id: str) -> dict[str, Any]:
        self._check("tasks_delete", job_id)
        return {"ok": True, "job_id": job_id}

    def files_list(self, path: str = "workspace") -> dict[str, Any]:
        self._check("files_list", path)
        return {"path": path, "entries": [{"name": "README.md", "type": "file"}]}

    def upload(
        self,
        local_path: str,
        *,
        remote_path: str | None = None,
        overwrite: bool = True,
    ) -> dict[str, Any]:
        self._check("upload", local_path, remote_path=remote_path, overwrite=overwrite)
        return {"ok": True, "remote_path": remote_path or "workspace/file.txt", "size_bytes": 10}

    def download(self, remote_path: str, *, dest_path: str | None = None) -> dict[str, Any]:
        self._check("download", remote_path, dest_path=dest_path)
        return {
            "ok": True,
            "remote_path": remote_path,
            "local_path": dest_path or "/tmp/out.txt",
            "size_bytes": 24,
        }

    def raw(
        self,
        method: str,
        *,
        path_params: Any = None,
        body: Any = None,
        query: Any = None,
        timeout: float = 30.0,
        redact: bool = True,
    ) -> Any:
        self._check(
            "raw",
            method,
            path_params=path_params,
            body=body,
            query=query,
            timeout=timeout,
            redact=redact,
        )
        return {"method": method, "redact": redact}

    def project_init(
        self,
        directory: str,
        *,
        title: str | None = None,
        session_id: str | None = None,
        force_new: bool = False,
    ) -> dict[str, Any]:
        self._check(
            "project_init",
            directory,
            title=title,
            session_id=session_id,
            force_new=force_new,
        )
        return {"created": True, "path": directory, "session_id": session_id or "sess-p1"}

    def project_resolve(self, directory: str) -> dict[str, Any]:
        self._check("project_resolve", directory)
        return {"found": True, "path": directory, "session_id": "sess-p1"}

    def project_list(self) -> list[dict[str, Any]]:
        self._check("project_list")
        return [{"path": "/tmp/demo", "session_id": "sess-p1", "title": "demo"}]


def _extract_payload(call_result: Any) -> dict[str, Any]:
    """Extract JSON dict from FastMCP call_tool return value."""
    if isinstance(call_result, tuple) and len(call_result) == 2:
        content, structured = call_result
        if isinstance(structured, dict):
            # Also verify TextContent holds valid JSON matching structured output.
            assert content, "expected at least one TextContent block"
            parsed = json.loads(content[0].text)
            assert parsed == structured
            return structured
        return json.loads(content[0].text)
    if isinstance(call_result, list):
        return json.loads(call_result[0].text)
    if isinstance(call_result, dict):
        return call_result
    return json.loads(str(call_result))


async def test_server_registers_exact_25_general_tools_no_t3_or_code_edit_tools() -> None:
    stub = _StubMuseClient()
    server = create_mcp_server(stub)  # type: ignore[arg-type]

    tools = await server.list_tools()
    names = {tool.name for tool in tools}

    assert len(tools) == 25
    assert names == EXPECTED_25_TOOLS
    assert names.isdisjoint(FORBIDDEN_LEGACY_TOOLS)


async def test_muse_raw_disabled_by_default_and_redacts_when_enabled(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_gw = _FakeGateway()
    real_client = MuseClient(paths=mused_paths, gateway_factory=lambda **_kw: fake_gw)
    real_client._gw = fake_gw

    # 1. Disabled by default -> returns structured JSON error explaining opt-in flags, never calls gateway.
    server_default = create_mcp_server(real_client)
    disabled = _extract_payload(await server_default.call_tool("muse_raw", {"method": "identity"}))
    assert disabled["ok"] is False
    assert disabled["code"] == "raw_disabled"
    assert "--enable-raw" in disabled["error"]
    assert "MUSED_MCP_ENABLE_RAW=1" in disabled["error"]
    assert fake_gw.calls == []

    # 2. Explicitly enabled -> delegates to MuseClient.raw(..., redact=True) and redacts credentials.
    server_enabled = create_mcp_server(real_client, enable_raw=True)
    enabled = _extract_payload(await server_enabled.call_tool("muse_raw", {"method": "identity"}))
    assert enabled["ok"] is True
    data = enabled["result"]
    assert data["user"] == "alice"
    assert data["access_token"] == "[REDACTED]"
    assert data["cookie"] == "[REDACTED]"
    assert data["api_key"] == "[REDACTED]"
    assert data["nested"]["password"] == "[REDACTED]"
    assert data["nested"]["client_secret"] == "[REDACTED]"
    assert data["nested"]["token_count"] == 42

    # 3. Enabled via MUSED_MCP_ENABLE_RAW env var ("1", "true", "yes", "on") and disabled for "0"/"false".
    for truthy in ("1", "true", "YES", "on"):
        monkeypatch.setenv("MUSED_MCP_ENABLE_RAW", truthy)
        srv = create_mcp_server(real_client)
        res = _extract_payload(await srv.call_tool("muse_raw", {"method": "identity"}))
        assert res["ok"] is True
        assert res["result"]["access_token"] == "[REDACTED]"

    for falsy in ("0", "false", ""):
        monkeypatch.setenv("MUSED_MCP_ENABLE_RAW", falsy)
        srv = create_mcp_server(real_client)
        res = _extract_payload(await srv.call_tool("muse_raw", {"method": "identity"}))
        assert res["ok"] is False
        assert res["code"] == "raw_disabled"


def test_http_transport_refuses_non_loopback_without_token(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Review Focus #1: non-loopback hosts must be rejected unless token or allow_unauthenticated is set.
    for non_loopback in ("0.0.0.0", "::", "192.168.1.10", "example.com", ""):
        with pytest.raises(ValueError, match="non-loopback|loopback"):
            validate_http_binding(non_loopback, None, False)

    # Loopback hosts are allowed without a token.
    for loopback in ("127.0.0.1", "localhost", "::1", "[::1]", "127.0.0.2"):
        validate_http_binding(loopback, None, False)

    # Non-loopback allowed when explicit token, env token, or allow_unauthenticated=True.
    validate_http_binding("0.0.0.0", "secret-token", False)
    validate_http_binding("0.0.0.0", None, True)

    monkeypatch.setenv("MUSED_MCP_TOKEN", "env-secret-token")
    validate_http_binding("0.0.0.0", None, False)
    monkeypatch.delenv("MUSED_MCP_TOKEN")

    # serve_mcp must fail BEFORE binding any socket or starting uvicorn.
    import uvicorn

    def _forbid_uvicorn(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("uvicorn must not start when HTTP binding validation fails")

    monkeypatch.setattr(uvicorn, "Server", _forbid_uvicorn)

    for transport in ("streamable-http", "sse"):
        with pytest.raises(ValueError):
            serve_mcp(transport=transport, host="0.0.0.0", port=8765)  # type: ignore[arg-type]

    # End-to-end CLI check: non-zero exit code (1) before binding socket.
    rc = cli_main(["mcp", "--transport", "streamable-http", "--host", "0.0.0.0"])
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.out == ""
    assert "token" in captured.err.lower() or "loopback" in captured.err.lower()


async def test_bearer_token_middleware_enforces_authorization_header() -> None:
    stub = _StubMuseClient()
    server = create_mcp_server(stub, host="127.0.0.1", port=8765)  # type: ignore[arg-type]

    # 1. Real FastMCP streamable-http ASGI app wrapped with BearerTokenMiddleware.
    http_app = build_http_app(server, transport="streamable-http", token="top-secret-123")
    assert isinstance(http_app, BearerTokenMiddleware)

    init_payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "pytest", "version": "1.0"},
        },
    }
    base_headers = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
    }

    async with server.session_manager.run():
        transport = httpx.ASGITransport(app=http_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8765") as client:
            # Missing Authorization header -> 401
            r_missing = await client.post("/mcp", json=init_payload, headers=base_headers)
            assert r_missing.status_code == 401
            assert r_missing.headers.get("www-authenticate", "").startswith("Bearer")
            assert r_missing.json()["code"] == "unauthorized"

            # Wrong Bearer token -> 401
            r_wrong = await client.post(
                "/mcp",
                json=init_payload,
                headers={**base_headers, "Authorization": "Bearer wrong-token"},
            )
            assert r_wrong.status_code == 401

            # Wrong scheme -> 401
            r_scheme = await client.post(
                "/mcp",
                json=init_payload,
                headers={**base_headers, "Authorization": "Basic dXNlcjpwYXNz"},
            )
            assert r_scheme.status_code == 401

            # Valid Bearer token -> reaches FastMCP and returns 200 initialize response
            r_ok = await client.post(
                "/mcp",
                json=init_payload,
                headers={**base_headers, "Authorization": "Bearer top-secret-123"},
            )
            assert r_ok.status_code == 200
            assert "mused" in r_ok.text

    # 2. Real FastMCP SSE ASGI app wrapped with BearerTokenMiddleware also enforces 401.
    sse_app = build_http_app(server, transport="sse", token="top-secret-123")
    assert isinstance(sse_app, BearerTokenMiddleware)
    sse_transport = httpx.ASGITransport(app=sse_app)
    async with httpx.AsyncClient(transport=sse_transport, base_url="http://127.0.0.1:8765") as client:
        r_sse_unauth = await client.get("/sse")
        assert r_sse_unauth.status_code == 401

    # 3. Lifespan passthrough + raw ASGI edge cases (non-ASCII bytes & duplicate Authorization headers).
    lifespan_seen: list[str] = []

    async def _dummy_asgi(scope: dict[str, Any], receive: Any, send: Any) -> None:
        lifespan_seen.append(scope["type"])
        if scope["type"] == "lifespan":
            await send({"type": "lifespan.startup.complete"})

    wrapped_dummy = BearerTokenMiddleware(_dummy_asgi, token="secret")
    sent_events: list[dict[str, Any]] = []

    async def _receive() -> dict[str, Any]:
        return {"type": "lifespan.startup"}

    async def _send(event: dict[str, Any]) -> None:
        sent_events.append(event)

    await wrapped_dummy({"type": "lifespan"}, _receive, _send)
    assert lifespan_seen == ["lifespan"]
    assert sent_events == [{"type": "lifespan.startup.complete"}]

    for bad_headers in (
        [(b"authorization", b"Bearer \xffbad")],
        [(b"authorization", b"Bearer secret"), (b"authorization", b"Bearer secret")],
    ):
        resp_events: list[dict[str, Any]] = []

        async def _capture_send(event: dict[str, Any], bucket: list[dict[str, Any]] = resp_events) -> None:
            bucket.append(event)

        await wrapped_dummy(
            {"type": "http", "headers": bad_headers},
            _receive,
            _capture_send,
        )
        assert resp_events[0]["status"] == 401


async def test_muse_send_reports_mcp_progress_and_returns_still_running_on_timeout() -> None:
    stub = _StubMuseClient()
    server = create_mcp_server(stub)  # type: ignore[arg-type]
    ctx = _FakeContext()
    main_thread_id = threading.get_ident()

    # Invoke tool manager with explicit FakeContext to assert progress bridging.
    send_res = await server._tool_manager.call_tool(
        "muse_send",
        {"message": "Generate a release checklist", "session_id": "sess-1", "timeout": 10.0},
        context=ctx,  # type: ignore[arg-type]
        convert_result=False,
    )
    assert send_res["status"] == "still_running"
    assert send_res["session_id"] == "sess-1"
    assert send_res["baseline"] == 5
    # Must have executed off the asyncio event loop thread.
    assert stub.send_thread_ids and stub.send_thread_ids[-1] != main_thread_id
    assert ctx.progress_events == [
        (0.4, 10.0, "Inspecting workspace..."),
        (0.9, 10.0, "Drafting response..."),
    ]

    # Follow up with muse_wait_reply using returned baseline cursor.
    ctx_wait = _FakeContext()
    wait_res = await server._tool_manager.call_tool(
        "muse_wait_reply",
        {"session_id": "sess-1", "baseline": send_res["baseline"], "timeout": 30.0},
        context=ctx_wait,  # type: ignore[arg-type]
        convert_result=False,
    )
    assert wait_res["status"] == "completed"
    assert wait_res["text"] == "Final answer from Muse."
    assert stub.wait_thread_ids and stub.wait_thread_ids[-1] != main_thread_id
    assert ctx_wait.progress_events == [(1.2, 30.0, "Streaming reply...")]

    # Empty message without files/images returns structured invalid_arguments error.
    empty_res = _extract_payload(await server.call_tool("muse_send", {"message": "   "}))
    assert empty_res["ok"] is False
    assert empty_res["code"] == "invalid_arguments"


async def test_usage_memory_tasks_and_project_tools_roundtrip(
    mused_paths: MusedPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_gw = _FakeGateway()
    real_client = MuseClient(paths=mused_paths, gateway_factory=lambda **_kw: fake_gw)
    real_client._gw = fake_gw

    usage_payload = {
        "plan_name": "Muse Pro",
        "subscription_type": "PRO",
        "usage": {"percent_used": 25, "quota_status": "SUFFICIENT", "resets_in": "3d 2h"},
        "topup": {"value_label": "0% used (50B tokens left)"},
    }
    monkeypatch.setattr(real_client, "usage", lambda **_kw: usage_payload)

    server = create_mcp_server(real_client)

    # Usage
    got_usage = _extract_payload(await server.call_tool("muse_usage", {}))
    assert got_usage["plan_name"] == "Muse Pro"
    assert got_usage["usage"]["percent_used"] == 25

    # Memory search & get
    mem_search = _extract_payload(
        await server.call_tool("muse_memory_search", {"query": "concise", "limit": 5})
    )
    assert mem_search["results"][0]["path"] == "memory/prefs.md"

    mem_get = _extract_payload(
        await server.call_tool(
            "muse_memory_get",
            {"path": "memory/prefs.md", "start_line": 1, "end_line": 2},
        )
    )
    assert mem_get["path"] == "memory/prefs.md"
    assert "Line 1" in mem_get["content"]

    # Tasks list, runs, delete
    tasks = _extract_payload(await server.call_tool("muse_tasks", {}))
    assert tasks["tasks"][0]["job_id"] == "job-1"

    runs = _extract_payload(
        await server.call_tool("muse_task_runs", {"job_id": "job-1", "limit": 3})
    )
    assert runs["runs"][0]["job_id"] == "job-1"

    deleted = _extract_payload(await server.call_tool("muse_task_delete", {"job_id": "job-1"}))
    assert deleted["ok"] is True
    assert deleted["deleted"] == "job-1"

    # Project init, resolve (exact + subdirectory), and list
    proj_dir = tmp_path / "workspace-repo"
    sub_dir = proj_dir / "src" / "pkg"
    sub_dir.mkdir(parents=True)

    init_res = _extract_payload(
        await server.call_tool("muse_project_init", {"directory": str(proj_dir), "title": "My Repo"})
    )
    assert init_res["created"] is True
    assert init_res["session_id"] == "sess-proj-1"

    resolved_sub = _extract_payload(
        await server.call_tool("muse_project_resolve", {"directory": str(sub_dir)})
    )
    assert resolved_sub["found"] is True
    assert resolved_sub["session_id"] == "sess-proj-1"

    listed = _extract_payload(await server.call_tool("muse_project_list", {}))
    assert listed["count"] == 1
    assert listed["projects"][0]["session_id"] == "sess-proj-1"


async def test_remaining_tools_and_structured_error_mapping() -> None:
    stub = _StubMuseClient()
    server = create_mcp_server(stub)  # type: ignore[arg-type]

    assert _extract_payload(await server.call_tool("muse_status", {}))["vm_status"] == "online"
    assert _extract_payload(await server.call_tool("muse_wake", {"wait_ready": False}))["ok"] is True
    assert _extract_payload(await server.call_tool("muse_threads", {}))["count"] == 1
    assert (
        _extract_payload(await server.call_tool("muse_thread_create", {"title": "Sprint"}))["title"]
        == "Sprint"
    )
    assert (
        _extract_payload(
            await server.call_tool("muse_thread_rename", {"session_id": "s1", "title": "Renamed"})
        )["title"]
        == "Renamed"
    )
    assert (
        _extract_payload(
            await server.call_tool("muse_thread_archive", {"session_id": "s1", "archived": False})
        )["archived"]
        is False
    )
    assert (
        _extract_payload(
            await server.call_tool("muse_thread_pin", {"session_id": "s1", "pinned": True})
        )["pinned"]
        is True
    )
    assert (
        _extract_payload(await server.call_tool("muse_thread_delete", {"session_id": "s1"}))["deleted"]
        is True
    )
    assert (
        _extract_payload(await server.call_tool("muse_history", {"session_id": "s1", "limit": 10}))[
            "count"
        ]
        == 1
    )
    assert _extract_payload(await server.call_tool("muse_feed", {"limit": 5}))["items"][0]["id"] == "feed-1"
    assert _extract_payload(await server.call_tool("muse_files", {"path": "workspace"}))["path"] == "workspace"
    assert (
        _extract_payload(
            await server.call_tool("muse_upload", {"local_path": "a.txt", "remote_path": "workspace/a.txt"})
        )["ok"]
        is True
    )
    assert (
        _extract_payload(await server.call_tool("muse_download", {"remote_path": "workspace/a.txt"}))["ok"]
        is True
    )

    # Error mapping: AuthError, VMUnavailableError, GatewayError, ValueError
    stub.error_for["usage"] = AuthError("cookies expired")
    auth_err = _extract_payload(await server.call_tool("muse_usage", {}))
    assert auth_err["ok"] is False
    assert auth_err["code"] == "auth_error"

    stub.error_for["threads"] = VMUnavailableError(502, "VM sleeping")
    vm_err = _extract_payload(await server.call_tool("muse_threads", {}))
    assert vm_err["ok"] is False
    assert vm_err["code"] == "vm_unavailable"

    stub.error_for["feed"] = GatewayError(500, "gateway boom")
    gw_err = _extract_payload(await server.call_tool("muse_feed", {}))
    assert gw_err["ok"] is False
    assert gw_err["code"] == "gateway_error"
    assert gw_err["status_code"] == 500

    stub.error_for["download"] = ValueError("invalid remote path")
    val_err = _extract_payload(await server.call_tool("muse_download", {"remote_path": "../bad"}))
    assert val_err["ok"] is False
    assert val_err["code"] == "invalid_arguments"


def test_serve_mcp_stderr_logging_and_transport_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ran: list[dict[str, Any]] = []

    from mcp.server.fastmcp import FastMCP

    def _fake_stdio_run(self: FastMCP, transport: str = "stdio", **_kwargs: Any) -> None:
        ran.append({"mode": "fastmcp.run", "transport": transport})
        # All root logging stream handlers must point to stderr, never stdout.
        for handler in logging.getLogger().handlers:
            stream = getattr(handler, "stream", None)
            if stream is not None:
                assert stream is not sys.stdout

    monkeypatch.setattr(FastMCP, "run", _fake_stdio_run)
    serve_mcp(transport="stdio", client=_StubMuseClient())  # type: ignore[arg-type]
    assert ran[-1] == {"mode": "fastmcp.run", "transport": "stdio"}

    # HTTP transport with MUSED_MCP_TOKEN wraps ASGI app and configures uvicorn logging to stderr.
    uvicorn_calls: list[Any] = []
    import uvicorn

    class _FakeUvicornServer:
        def __init__(self, config: Any) -> None:
            uvicorn_calls.append(config)

        async def serve(self) -> None:
            return None

    monkeypatch.setattr(uvicorn, "Server", _FakeUvicornServer)
    monkeypatch.setenv("MUSED_MCP_TOKEN", "env-tok-123")
    serve_mcp(
        transport="streamable-http",
        host="0.0.0.0",
        port=9001,
        client=_StubMuseClient(),  # type: ignore[arg-type]
    )
    assert len(uvicorn_calls) == 1
    cfg = uvicorn_calls[0]
    assert cfg.host == "0.0.0.0"
    assert cfg.port == 9001
    assert isinstance(cfg.app, BearerTokenMiddleware)
    assert cfg.log_config["handlers"]["access"]["stream"] == "ext://sys.stderr"
    assert cfg.log_config["handlers"]["default"]["stream"] == "ext://sys.stderr"

    with pytest.raises(ValueError, match="Unsupported MCP transport"):
        serve_mcp(transport="websocket")  # type: ignore[arg-type]


def test_serve_mcp_verbose_debug_logging_and_auto_wake_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import uvicorn
    from mcp.server.fastmcp import FastMCP

    import mused.mcp.server as mcp_server_mod

    created_clients: list[dict[str, Any]] = []

    class _TrackingClient(_StubMuseClient):
        def __init__(self, *, auto_wake: bool = True, **_kw: Any) -> None:
            super().__init__()
            self.auto_wake = auto_wake
            self.closed = False
            created_clients.append({"auto_wake": auto_wake, "inst": self})

        def close(self) -> None:
            self.closed = True

    observed_levels: list[int] = []

    def _fake_stdio_run(self: FastMCP, transport: str = "stdio", **_kwargs: Any) -> None:
        observed_levels.append(logging.getLogger().level)
        for handler in logging.getLogger().handlers:
            stream = getattr(handler, "stream", None)
            if stream is not None:
                assert stream is sys.stderr

    uvicorn_configs: list[Any] = []

    class _FakeUvicornServer:
        def __init__(self, config: Any) -> None:
            uvicorn_configs.append(config)

        async def serve(self) -> None:
            return None

    monkeypatch.setattr(mcp_server_mod, "MuseClient", _TrackingClient)
    monkeypatch.setattr(FastMCP, "run", _fake_stdio_run)
    monkeypatch.setattr(uvicorn, "Server", _FakeUvicornServer)

    # verbose=True preserves DEBUG logging on stderr and passes auto_wake=False to MuseClient
    serve_mcp(transport="stdio", verbose=True, auto_wake=False)
    assert observed_levels[-1] == logging.DEBUG
    assert created_clients[-1]["auto_wake"] is False
    assert created_clients[-1]["inst"].closed is True

    # verbose=True on HTTP sets uvicorn log_level to "debug"
    serve_mcp(transport="streamable-http", host="127.0.0.1", port=9002, verbose=True, auto_wake=True)
    assert uvicorn_configs[-1].log_level == "debug"
    assert created_clients[-1]["auto_wake"] is True

    # verbose=False restores WARNING logging
    serve_mcp(transport="stdio", verbose=False)
    assert observed_levels[-1] == logging.WARNING
