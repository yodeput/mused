"""Client-neutral local MCP bridge and incremental ``mused-tool-call`` filter.

Bridges ACP client-supplied local MCP servers (``stdio``, ``http``, ``sse``) and
optional built-in confined workspace tools (:class:`ConfinedWorkspaceFS`) into a
unified, client-neutral session interface.

Muse invokes bridged tools using fenced ```` ```mused-tool-call ```` JSON blocks:

.. code-block:: json

    {"server": "docs", "tool": "search", "arguments": {"query": "acp"}}

or shorthand dotted names:

.. code-block:: json

    {"tool": "workspace.read_file", "arguments": {"path": "README.md"}}
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import copy
import json
import logging
import os
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import acp.schema as S
import httpx

from mused import __version__
from mused.acp.local_fs import ConfinedWorkspaceFS, is_workspace_tool
from mused.core.config import env_float, env_int

log = logging.getLogger("mused.acp.mcp_bridge")

WORKSPACE_SERVER_NAME = "workspace"
TOOL_CALL_FENCE_TAG = "mused-tool-call"
MCP_PROTOCOL_VERSION = "2025-03-26"

DEFAULT_MCP_TIMEOUT = 30.0
DEFAULT_MCP_DISCOVER_TIMEOUT = 15.0
DEFAULT_MCP_RESULT_MAX_CHARS = 16000

_STDIO_STREAM_LIMIT = 4 * 1024 * 1024  # 4 MiB per JSON-RPC line

_OPEN_FENCE_RE = re.compile(r"^[ \t]*```[ \t]*mused-tool-call[ \t]*\r?$")
_CLOSE_FENCE_RE = re.compile(r"^[ \t]*```[ \t]*\r?$")


class McpClientError(RuntimeError):
    """Raised when an external MCP transport or JSON-RPC call fails."""


@dataclass(frozen=True)
class ToolCallResult:
    """Structured outcome from executing a bridged local MCP or workspace tool."""

    server: str
    tool: str
    text: str
    is_error: bool = False
    diff_content: S.FileEditToolCallContent | None = None

    @property
    def qualified_name(self) -> str:
        """Return ``<server>.<tool>`` without duplicating a ``workspace.`` prefix."""
        if not self.server:
            return self.tool
        prefix = f"{self.server}."
        if self.tool.startswith(prefix):
            return self.tool
        return f"{self.server}.{self.tool}"


# ---------------------------------------------------------------------------
# Tool-call JSON normalization & incremental ``mused-tool-call`` parser
# ---------------------------------------------------------------------------


def normalize_tool_call(payload: Mapping[str, Any]) -> dict[str, Any] | None:
    """Normalize a parsed tool-call object into ``{server, tool, arguments}``."""
    if not isinstance(payload, Mapping):
        return None

    raw_server = payload.get("server")
    server = str(raw_server).strip() if isinstance(raw_server, str) else ""

    raw_tool = payload.get("tool")
    if not isinstance(raw_tool, str) or not raw_tool.strip():
        alt_name = payload.get("name")
        raw_tool = alt_name if isinstance(alt_name, str) else ""
    tool = raw_tool.strip()
    if not tool:
        return None

    if not server and "." in tool:
        srv_part, tool_part = tool.split(".", 1)
        srv_part = srv_part.strip()
        tool_part = tool_part.strip()
        if srv_part and tool_part:
            server, tool = srv_part, tool_part

    if server == WORKSPACE_SERVER_NAME and tool.startswith(f"{WORKSPACE_SERVER_NAME}."):
        tool = tool[len(WORKSPACE_SERVER_NAME) + 1 :]
        if not tool:
            return None

    raw_args = payload.get("arguments")
    if raw_args is None and "args" in payload:
        raw_args = payload.get("args")
    arguments = dict(raw_args) if isinstance(raw_args, Mapping) else {}

    return {
        "server": server,
        "tool": tool,
        "arguments": arguments,
    }


def _parse_tool_call_block(body: str) -> list[dict[str, Any]]:
    """Parse one or more JSON tool-call objects from a ``mused-tool-call`` fence body."""
    stripped = body.strip()
    if not stripped:
        return []

    calls: list[dict[str, Any]] = []

    def _collect(item: Any) -> None:
        if isinstance(item, Mapping):
            norm = normalize_tool_call(item)
            if norm is not None:
                calls.append(norm)
        elif isinstance(item, list):
            for elem in item:
                if isinstance(elem, Mapping):
                    norm = normalize_tool_call(elem)
                    if norm is not None:
                        calls.append(norm)

    try:
        parsed = json.loads(stripped)
        _collect(parsed)
        return calls
    except ValueError:
        pass

    # Fallback: decode sequential JSON objects (e.g. JSONL inside one fence).
    decoder = json.JSONDecoder()
    idx = 0
    length = len(stripped)
    while idx < length:
        while idx < length and stripped[idx].isspace():
            idx += 1
        if idx >= length:
            break
        try:
            obj, next_idx = decoder.raw_decode(stripped, idx)
        except ValueError:
            break
        _collect(obj)
        idx = next_idx
    return calls


def _is_open_fence(line: str) -> bool:
    return bool(_OPEN_FENCE_RE.match(line.lower()))


def _is_close_fence(line: str) -> bool:
    return bool(_CLOSE_FENCE_RE.match(line))


def _could_be_open_fence(partial_line: str) -> bool:
    """Return True if an incomplete trailing line could still become ```` ```mused-tool-call ````."""
    if not partial_line:
        return False
    stripped = partial_line.lstrip(" \t")
    if not stripped:
        return True
    if "```".startswith(stripped):
        return True
    if not stripped.startswith("```"):
        return False

    after = stripped[3:].lstrip(" \t").removesuffix("\r")
    if not after:
        return True

    lowered = after.lower()
    if TOOL_CALL_FENCE_TAG.startswith(lowered):
        return True
    if lowered.startswith(TOOL_CALL_FENCE_TAG):
        remainder = lowered[len(TOOL_CALL_FENCE_TAG) :]
        return remainder.strip(" \t") == ""
    return False


class ToolCallStreamFilter:
    """Incremental streaming filter that hides ```` ```mused-tool-call ```` blocks cleanly.

    Regular prose and non-tool code fences (such as ```` ```python ```` or
    ```` ```json ````) stream immediately without waiting for full lines unless a
    trailing partial line could still complete a ```` ```mused-tool-call ````
    opening fence. Extracted tool calls are appended to :attr:`calls` in order.
    """

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.extracted_blocks: int = 0
        self._in_block: bool = False
        self._block_lines: list[str] = []
        self._pending: str = ""
        self._pop_cursor: int = 0

    def pop_calls(self) -> list[dict[str, Any]]:
        """Return newly extracted tool calls since the last :meth:`pop_calls`."""
        new_calls = self.calls[self._pop_cursor :]
        self._pop_cursor = len(self.calls)
        return [copy.deepcopy(c) for c in new_calls]

    def _finish_block(self) -> None:
        body = "".join(self._block_lines)
        self.extracted_blocks += 1
        self.calls.extend(_parse_tool_call_block(body))
        self._in_block = False
        self._block_lines = []

    def feed(self, chunk: str) -> str:
        """Process one streamed text chunk and return safe visible prose."""
        if not chunk:
            return ""
        buf = self._pending + chunk
        self._pending = ""
        emitted: list[str] = []

        while "\n" in buf:
            raw_line, buf = buf.split("\n", 1)
            if self._in_block:
                if _is_close_fence(raw_line):
                    self._finish_block()
                else:
                    self._block_lines.append(raw_line + "\n")
            else:
                if _is_open_fence(raw_line):
                    self._in_block = True
                    self._block_lines = []
                else:
                    emitted.append(raw_line + "\n")

        if buf:
            if self._in_block or _could_be_open_fence(buf):
                self._pending = buf
            else:
                emitted.append(buf)

        return "".join(emitted)

    def flush(self) -> str:
        """Flush any buffered trailing fragment at the end of a stream."""
        if self._in_block:
            if self._pending:
                if not _is_close_fence(self._pending):
                    self._block_lines.append(self._pending)
                self._pending = ""
            self._finish_block()
            return ""

        if not self._pending:
            return ""

        tail = self._pending
        self._pending = ""
        if _is_open_fence(tail):
            self.extracted_blocks += 1
            return ""
        return tail


def extract_mcp_calls(text: str) -> tuple[str, list[dict[str, Any]]]:
    """Extract all ```` ```mused-tool-call ```` blocks from complete text.

    Returns ``(clean_text, tool_calls)``. Text containing no tool-call blocks is
    returned verbatim.
    """
    if not text:
        return ("", [])
    flt = ToolCallStreamFilter()
    visible = flt.feed(text) + flt.flush()
    if flt.extracted_blocks == 0:
        return (text, [])
    cleaned = re.sub(r"\n{3,}", "\n\n", visible).strip()
    return (cleaned, flt.calls)


# ---------------------------------------------------------------------------
# ACP MCP server spec normalization
# ---------------------------------------------------------------------------


def _extract_kv_pairs(raw: Any) -> dict[str, str]:
    """Normalize ACP ``EnvVariable`` / ``HttpHeader`` lists or dicts into ``dict[str, str]``."""
    if raw is None:
        return {}
    if isinstance(raw, Mapping):
        return {str(k): str(v) for k, v in raw.items() if str(k).strip()}
    result: dict[str, str] = {}
    if isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
        for item in raw:
            if isinstance(item, Mapping):
                key = item.get("name")
                val = item.get("value")
            else:
                key = getattr(item, "name", None)
                val = getattr(item, "value", None)
            if isinstance(key, str) and key.strip():
                result[key.strip()] = "" if val is None else str(val)
    return result


def normalize_mcp_server_spec(spec: Any) -> dict[str, Any] | None:
    """Normalize an ACP ``mcp_servers`` entry (Pydantic model or dict) into a plain spec dict.

    Supports ``stdio``, ``http`` (including ``streamable-http``), and ``sse``.
    Returns ``None`` for unsupported or malformed entries.
    """
    if spec is None:
        return None

    if isinstance(spec, Mapping):
        data: dict[str, Any] = dict(spec)
    elif hasattr(spec, "model_dump"):
        data = dict(spec.model_dump())
    else:
        data = {
            key: getattr(spec, key)
            for key in ("type", "name", "command", "args", "env", "url", "headers")
            if hasattr(spec, key)
        }

    name = str(data.get("name") or "").strip()
    if not name:
        return None

    raw_type = str(data.get("type") or "").strip().lower()
    if raw_type in ("streamable-http", "streamable_http"):
        raw_type = "http"

    if not raw_type:
        if isinstance(spec, (S.SseMcpServer, S.McpServerSse)):
            raw_type = "sse"
        elif isinstance(spec, (S.HttpMcpServer, S.McpServerHttp)):
            raw_type = "http"
        elif isinstance(spec, S.McpServerStdio) or data.get("command"):
            raw_type = "stdio"
        elif data.get("url"):
            parsed_url = urlparse(str(data["url"]))
            raw_type = "sse" if parsed_url.path.rstrip("/").endswith("/sse") else "http"

    if raw_type == "stdio":
        command = str(data.get("command") or "").strip()
        if not command:
            return None
        raw_args = data.get("args") or []
        args = [str(a) for a in raw_args] if isinstance(raw_args, Sequence) and not isinstance(raw_args, (str, bytes)) else []
        env = _extract_kv_pairs(data.get("env"))
        return {
            "type": "stdio",
            "name": name,
            "command": command,
            "args": args,
            "env": env,
        }

    if raw_type in ("http", "sse"):
        url = str(data.get("url") or "").strip()
        if not url:
            return None
        headers = _extract_kv_pairs(data.get("headers"))
        return {
            "type": raw_type,
            "name": name,
            "url": url,
            "headers": headers,
        }

    return None


# ---------------------------------------------------------------------------
# MCP tool result rendering & SSE helpers
# ---------------------------------------------------------------------------


def _format_mcp_tool_result(result: Any) -> tuple[str, bool]:
    """Render an MCP ``tools/call`` result payload into ``(text, is_error)``."""
    if not isinstance(result, Mapping):
        return ("" if result is None else str(result), False)

    is_error = bool(result.get("isError", False))
    content = result.get("content")
    parts: list[str] = []

    if isinstance(content, list):
        for block in content:
            if not isinstance(block, Mapping):
                parts.append(str(block))
                continue
            btype = str(block.get("type") or "").lower()
            if btype == "text":
                parts.append(str(block.get("text") or ""))
            elif btype == "image":
                mime = block.get("mimeType") or "image/*"
                data_len = len(str(block.get("data") or ""))
                parts.append(f"[image: {mime}, {data_len} base64 chars]")
            elif btype == "audio":
                mime = block.get("mimeType") or "audio/*"
                parts.append(f"[audio: {mime}]")
            elif btype == "resource":
                res = block.get("resource") if isinstance(block.get("resource"), Mapping) else {}
                if isinstance(res.get("text"), str):
                    parts.append(res["text"])
                else:
                    uri = res.get("uri") or "resource"
                    parts.append(f"[resource: {uri}]")
            else:
                parts.append(json.dumps(block, ensure_ascii=False))
    elif isinstance(content, str):
        parts.append(content)

    if not parts and "structuredContent" in result and result["structuredContent"] is not None:
        parts.append(json.dumps(result["structuredContent"], indent=2, ensure_ascii=False))

    return ("\n".join(parts), is_error)


def _parse_sse_json_messages(body: str) -> list[dict[str, Any]]:
    """Extract JSON-RPC dict messages from an SSE response body."""
    messages: list[dict[str, Any]] = []
    data_lines: list[str] = []

    def _flush_event() -> None:
        nonlocal data_lines
        if not data_lines:
            return
        raw = "\n".join(data_lines).strip()
        data_lines = []
        if not raw:
            return
        try:
            parsed = json.loads(raw)
        except ValueError:
            return
        if isinstance(parsed, dict):
            messages.append(parsed)
        elif isinstance(parsed, list):
            messages.extend(item for item in parsed if isinstance(item, dict))

    for line in body.splitlines():
        if line == "":
            _flush_event()
            continue
        if line.startswith(":"):
            continue
        if line.startswith("data:"):
            val = line[5:].removeprefix(" ")
            data_lines.append(val)
    _flush_event()
    return messages


def _extract_jsonrpc_result(msg: Mapping[str, Any]) -> Any:
    if "error" in msg and msg["error"] is not None:
        err = msg["error"]
        if isinstance(err, Mapping):
            code = err.get("code", "unknown")
            message = err.get("message", "Unknown MCP error")
            raise McpClientError(f"MCP error {code}: {message}")
        raise McpClientError(f"MCP error: {err}")
    return msg.get("result")


# ---------------------------------------------------------------------------
# External MCP client transports (Stdio, Streamable HTTP, Legacy SSE)
# ---------------------------------------------------------------------------


class BaseMcpClient:
    """Common async MCP JSON-RPC 2.0 client interface across transports."""

    transport: str = "base"

    def __init__(self, name: str, *, timeout: float = DEFAULT_MCP_TIMEOUT) -> None:
        self.name = name
        self.timeout = float(timeout)
        self._next_id = 0
        self._initialized = False
        self._init_lock = asyncio.Lock()
        self._protocol_version: str | None = None

    def _alloc_id(self) -> int:
        self._next_id += 1
        return self._next_id

    async def _send_request(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        raise NotImplementedError

    async def _send_notification(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> None:
        raise NotImplementedError

    def _needs_initialize(self) -> bool:
        return not self._initialized

    async def initialize(self, *, timeout: float | None = None) -> dict[str, Any]:
        """Perform the MCP ``initialize`` handshake if not already initialized."""
        if not self._needs_initialize():
            return {}
        async with self._init_lock:
            if not self._needs_initialize():
                return {}
            eff_timeout = self.timeout if timeout is None else float(timeout)
            result = await self._send_request(
                "initialize",
                {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "mused", "version": __version__},
                },
                timeout=eff_timeout,
            )
            if isinstance(result, Mapping) and isinstance(result.get("protocolVersion"), str):
                self._protocol_version = result["protocolVersion"]
            with contextlib.suppress(Exception):
                await self._send_notification("notifications/initialized", {}, timeout=eff_timeout)
            self._initialized = True
            return dict(result) if isinstance(result, Mapping) else {}

    async def list_tools(self, *, timeout: float | None = None) -> list[dict[str, Any]]:
        """Discover all tools exposed by this MCP server (following cursor pagination)."""
        eff_timeout = self.timeout if timeout is None else float(timeout)
        await self.initialize(timeout=eff_timeout)
        tools: list[dict[str, Any]] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()

        while True:
            params: dict[str, Any] = {"cursor": cursor} if cursor else {}
            res = await self._send_request("tools/list", params, timeout=eff_timeout)
            if not isinstance(res, Mapping):
                break
            batch = res.get("tools")
            if isinstance(batch, list):
                for item in batch:
                    if isinstance(item, Mapping) and item.get("name"):
                        tools.append(dict(item))
            next_cursor = res.get("nextCursor")
            if not isinstance(next_cursor, str) or not next_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        return tools

    async def call_tool(
        self,
        tool_name: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> tuple[str, bool]:
        """Invoke an MCP tool and return ``(rendered_text, is_error)``."""
        eff_timeout = self.timeout if timeout is None else float(timeout)
        await self.initialize(timeout=eff_timeout)
        res = await self._send_request(
            "tools/call",
            {
                "name": tool_name,
                "arguments": dict(arguments) if isinstance(arguments, Mapping) else {},
            },
            timeout=eff_timeout,
        )
        return _format_mcp_tool_result(res)

    async def close(self) -> None:
        """Close the transport and release any sockets, tasks, or subprocesses."""
        self._initialized = False


class StdioMcpClient(BaseMcpClient):
    """MCP JSON-RPC client over a spawned local subprocess's stdin/stdout."""

    transport = "stdio"

    def __init__(
        self,
        name: str,
        command: str,
        args: Sequence[str] = (),
        env: Mapping[str, str] | None = None,
        *,
        cwd: str | Path | None = None,
        timeout: float = DEFAULT_MCP_TIMEOUT,
    ) -> None:
        super().__init__(name, timeout=timeout)
        self.command = str(command)
        self.args = [str(a) for a in args]
        self.env = dict(env or {})
        self.cwd = str(cwd) if cwd is not None else None
        self._proc: asyncio.subprocess.Process | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stderr_tail: collections.deque[str] = collections.deque(maxlen=20)
        self._lock = asyncio.Lock()

    def _needs_initialize(self) -> bool:
        return not self._initialized or self._proc is None or self._proc.returncode is not None

    async def _ensure_process(self) -> asyncio.subprocess.Process:
        if self._proc is not None and self._proc.returncode is None:
            return self._proc

        merged_env = os.environ.copy()
        merged_env.update(self.env)
        self._stderr_tail.clear()
        try:
            proc = await asyncio.create_subprocess_exec(
                self.command,
                *self.args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=merged_env,
                cwd=self.cwd,
                limit=_STDIO_STREAM_LIMIT,
            )
        except OSError as exc:
            raise McpClientError(f"Failed to start stdio MCP server '{self.name}': {exc}") from exc

        self._proc = proc
        self._initialized = False
        self._stderr_task = asyncio.create_task(self._drain_stderr(proc))
        return proc

    async def _drain_stderr(self, proc: asyncio.subprocess.Process) -> None:
        if proc.stderr is None:
            return
        try:
            while True:
                line = await proc.stderr.readline()
                if not line:
                    break
                text = line.decode("utf-8", errors="replace").rstrip()
                if text:
                    self._stderr_tail.append(text)
        except asyncio.CancelledError:
            raise
        except (OSError, RuntimeError, ValueError):
            return

    async def _write_message(self, proc: asyncio.subprocess.Process, payload: Mapping[str, Any]) -> None:
        if proc.stdin is None:
            raise McpClientError(f"Stdio MCP server '{self.name}' stdin is unavailable")
        encoded = (json.dumps(payload, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
        try:
            proc.stdin.write(encoded)
            await proc.stdin.drain()
        except (BrokenPipeError, ConnectionResetError, OSError) as exc:
            raise McpClientError(f"Failed writing to stdio MCP server '{self.name}': {exc}") from exc

    async def _send_request(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        eff_timeout = self.timeout if timeout is None else float(timeout)
        async with self._lock:
            proc = await self._ensure_process()
            if proc.stdout is None:
                raise McpClientError(f"Stdio MCP server '{self.name}' stdout is unavailable")

            req_id = self._alloc_id()
            message: dict[str, Any] = {
                "jsonrpc": "2.0",
                "id": req_id,
                "method": method,
            }
            if params is not None:
                message["params"] = dict(params)

            await self._write_message(proc, message)

            deadline = time.monotonic() + eff_timeout
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise McpClientError(
                        f"Timed out waiting for '{method}' from stdio MCP server '{self.name}'"
                    )
                try:
                    raw_line = await asyncio.wait_for(proc.stdout.readline(), timeout=remaining)
                except asyncio.TimeoutError as exc:
                    raise McpClientError(
                        f"Timed out waiting for '{method}' from stdio MCP server '{self.name}'"
                    ) from exc

                if not raw_line:
                    detail = "; ".join(self._stderr_tail)
                    suffix = f" ({detail})" if detail else ""
                    raise McpClientError(
                        f"Stdio MCP server '{self.name}' exited before replying to '{method}'{suffix}"
                    )

                text = raw_line.decode("utf-8", errors="replace").strip()
                if not text:
                    continue
                try:
                    parsed = json.loads(text)
                except ValueError:
                    continue
                if isinstance(parsed, Mapping) and parsed.get("id") == req_id:
                    return _extract_jsonrpc_result(parsed)

    async def _send_notification(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> None:
        del timeout
        async with self._lock:
            if self._proc is None or self._proc.returncode is not None:
                return
            message: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
            if params is not None:
                message["params"] = dict(params)
            await self._write_message(self._proc, message)

    async def close(self) -> None:
        """Cleanly terminate the stdio subprocess and drain tasks on POSIX and Windows."""
        self._initialized = False
        proc = self._proc
        self._proc = None

        stderr_task = self._stderr_task
        self._stderr_task = None

        if proc is not None:
            if proc.stdin is not None:
                with contextlib.suppress(Exception):
                    proc.stdin.close()
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(proc.stdin.wait_closed(), timeout=0.5)

            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError, OSError):
                    proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    with contextlib.suppress(ProcessLookupError, OSError):
                        proc.kill()
                    with contextlib.suppress(asyncio.TimeoutError, OSError):
                        await asyncio.wait_for(proc.wait(), timeout=2.0)

        if stderr_task is not None:
            if not stderr_task.done():
                stderr_task.cancel()
            await asyncio.gather(stderr_task, return_exceptions=True)


class HttpMcpClient(BaseMcpClient):
    """Streamable HTTP MCP client supporting JSON and SSE response bodies."""

    transport = "http"

    def __init__(
        self,
        name: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        *,
        timeout: float = DEFAULT_MCP_TIMEOUT,
    ) -> None:
        super().__init__(name, timeout=timeout)
        self.url = str(url)
        self.headers = dict(headers or {})
        self._session_id: str | None = None
        self._client: httpx.AsyncClient | None = None

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(follow_redirects=True)
        return self._client

    def _build_headers(self) -> dict[str, str]:
        hdrs = dict(self.headers)
        hdrs.setdefault("Content-Type", "application/json")
        hdrs.setdefault("Accept", "application/json, text/event-stream")
        if self._session_id:
            hdrs["Mcp-Session-Id"] = self._session_id
        if self._protocol_version:
            hdrs["MCP-Protocol-Version"] = self._protocol_version
        return hdrs

    async def _post_jsonrpc(
        self,
        payload: Mapping[str, Any],
        *,
        expect_id: int | None,
        timeout: float,
    ) -> Any:
        client = self._get_client()
        try:
            resp = await client.post(
                self.url,
                headers=self._build_headers(),
                json=dict(payload),
                timeout=timeout,
            )
        except httpx.HTTPError as exc:
            raise McpClientError(f"HTTP MCP request to '{self.name}' failed: {exc}") from exc

        sid = resp.headers.get("mcp-session-id")
        if sid:
            self._session_id = sid

        if resp.status_code >= 400:
            snippet = resp.text.strip()[:300]
            raise McpClientError(
                f"HTTP MCP server '{self.name}' returned {resp.status_code}: {snippet}"
            )

        if expect_id is None or resp.status_code == 202 or not resp.content:
            return None

        content_type = (resp.headers.get("content-type") or "").lower()
        if "text/event-stream" in content_type:
            messages = _parse_sse_json_messages(resp.text)
            for msg in messages:
                if msg.get("id") == expect_id:
                    return _extract_jsonrpc_result(msg)
            raise McpClientError(
                f"HTTP MCP server '{self.name}' SSE response did not contain reply for id {expect_id}"
            )

        try:
            parsed = resp.json()
        except ValueError as exc:
            raise McpClientError(f"Invalid JSON from HTTP MCP server '{self.name}': {exc}") from exc

        if isinstance(parsed, list):
            for item in parsed:
                if isinstance(item, Mapping) and item.get("id") == expect_id:
                    return _extract_jsonrpc_result(item)
            raise McpClientError(
                f"HTTP MCP server '{self.name}' batch response missing reply for id {expect_id}"
            )
        if isinstance(parsed, Mapping):
            return _extract_jsonrpc_result(parsed)
        raise McpClientError(f"Unexpected JSON payload from HTTP MCP server '{self.name}'")

    async def _send_request(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        eff_timeout = self.timeout if timeout is None else float(timeout)
        req_id = self._alloc_id()
        payload: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
        }
        if params is not None:
            payload["params"] = dict(params)
        return await self._post_jsonrpc(payload, expect_id=req_id, timeout=eff_timeout)

    async def _send_notification(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> None:
        eff_timeout = self.timeout if timeout is None else float(timeout)
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = dict(params)
        await self._post_jsonrpc(payload, expect_id=None, timeout=eff_timeout)

    async def close(self) -> None:
        self._initialized = False
        self._session_id = None
        client = self._client
        self._client = None
        if client is not None:
            await client.aclose()


class SseMcpClient(BaseMcpClient):
    """Legacy HTTP+SSE MCP client (``GET /sse`` event stream + ``POST`` message endpoint)."""

    transport = "sse"

    def __init__(
        self,
        name: str,
        url: str,
        headers: Mapping[str, str] | None = None,
        *,
        timeout: float = DEFAULT_MCP_TIMEOUT,
    ) -> None:
        super().__init__(name, timeout=timeout)
        self.url = str(url)
        self.headers = dict(headers or {})
        self._client: httpx.AsyncClient | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._endpoint_ready = asyncio.Event()
        self._post_url: str | None = None
        self._stream_error: Exception | None = None
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._closed = False

    def _needs_initialize(self) -> bool:
        return (
            not self._initialized
            or self._reader_task is None
            or self._reader_task.done()
            or not self._post_url
        )

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(follow_redirects=True)
        return self._client

    def _fail_all_pending(self, exc: Exception) -> None:
        self._initialized = False
        self._post_url = None
        self._stream_error = exc
        self._endpoint_ready.set()
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(exc)
        self._pending.clear()

    async def _ensure_stream(self, timeout: float) -> str:
        if self._reader_task is None or self._reader_task.done():
            self._closed = False
            self._stream_error = None
            self._post_url = None
            self._endpoint_ready = asyncio.Event()
            self._reader_task = asyncio.create_task(self._run_sse_reader(timeout))

        try:
            await asyncio.wait_for(self._endpoint_ready.wait(), timeout=timeout)
        except asyncio.TimeoutError as exc:
            raise McpClientError(
                f"Timed out waiting for endpoint event from SSE MCP server '{self.name}'"
            ) from exc

        if self._stream_error is not None:
            raise self._stream_error
        if not self._post_url:
            raise McpClientError(f"SSE MCP server '{self.name}' closed before providing endpoint URL")
        return self._post_url

    def _handle_sse_event(self, event_name: str, data: str) -> None:
        clean_event = (event_name or "message").strip().lower()
        payload_text = data.strip()
        if not payload_text:
            return

        if clean_event == "endpoint":
            self._post_url = urljoin(self.url, payload_text)
            self._endpoint_ready.set()
            return

        if clean_event == "message" or payload_text.startswith(("{", "[")):
            try:
                parsed = json.loads(payload_text)
            except ValueError:
                return
            items = parsed if isinstance(parsed, list) else [parsed]
            for msg in items:
                if not isinstance(msg, Mapping):
                    continue
                msg_id = msg.get("id")
                if isinstance(msg_id, int) and msg_id in self._pending:
                    fut = self._pending.pop(msg_id)
                    if not fut.done():
                        fut.set_result(msg)

    async def _run_sse_reader(self, connect_timeout: float) -> None:
        client = self._get_client()
        hdrs = dict(self.headers)
        hdrs.setdefault("Accept", "text/event-stream")
        stream_timeout = httpx.Timeout(
            connect=connect_timeout,
            read=None,
            write=connect_timeout,
            pool=connect_timeout,
        )
        try:
            async with client.stream("GET", self.url, headers=hdrs, timeout=stream_timeout) as resp:
                if resp.status_code >= 400:
                    body = (await resp.aread()).decode("utf-8", errors="replace")[:300]
                    raise McpClientError(
                        f"SSE MCP server '{self.name}' returned {resp.status_code}: {body}"
                    )

                event_name = ""
                data_lines: list[str] = []
                async for line in resp.aiter_lines():
                    if line == "":
                        if data_lines:
                            self._handle_sse_event(event_name, "\n".join(data_lines))
                        event_name = ""
                        data_lines = []
                        continue
                    if line.startswith(":"):
                        continue
                    if line.startswith("event:"):
                        event_name = line[6:].strip()
                    elif line.startswith("data:"):
                        val = line[5:].removeprefix(" ")
                        data_lines.append(val)
                if data_lines:
                    self._handle_sse_event(event_name, "\n".join(data_lines))

            if not self._closed:
                self._fail_all_pending(McpClientError(f"SSE MCP server '{self.name}' stream closed"))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            if not self._closed:
                err = exc if isinstance(exc, McpClientError) else McpClientError(
                    f"SSE MCP server '{self.name}' stream error: {exc}"
                )
                self._fail_all_pending(err)

    async def _send_request(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        eff_timeout = self.timeout if timeout is None else float(timeout)
        post_url = await self._ensure_stream(eff_timeout)
        req_id = self._alloc_id()
        payload: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
        }
        if params is not None:
            payload["params"] = dict(params)

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending[req_id] = fut

        hdrs = dict(self.headers)
        hdrs.setdefault("Content-Type", "application/json")
        hdrs.setdefault("Accept", "application/json, text/event-stream")

        try:
            resp = await self._get_client().post(
                post_url,
                headers=hdrs,
                json=payload,
                timeout=eff_timeout,
            )
            if resp.status_code >= 400:
                self._pending.pop(req_id, None)
                raise McpClientError(
                    f"SSE MCP server '{self.name}' POST returned {resp.status_code}: {resp.text[:300]}"
                )

            # Some servers reply directly in the POST body instead of via SSE.
            if resp.status_code == 200 and resp.content:
                content_type = (resp.headers.get("content-type") or "").lower()
                if "application/json" in content_type:
                    try:
                        direct = resp.json()
                    except ValueError:
                        direct = None
                    if isinstance(direct, Mapping) and ("result" in direct or "error" in direct):
                        self._pending.pop(req_id, None)
                        return _extract_jsonrpc_result(direct)

            msg = await asyncio.wait_for(fut, timeout=eff_timeout)
            return _extract_jsonrpc_result(msg)
        except asyncio.TimeoutError as exc:
            raise McpClientError(
                f"Timed out waiting for '{method}' from SSE MCP server '{self.name}'"
            ) from exc
        except httpx.HTTPError as exc:
            raise McpClientError(f"SSE MCP POST to '{self.name}' failed: {exc}") from exc
        finally:
            self._pending.pop(req_id, None)

    async def _send_notification(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> None:
        eff_timeout = self.timeout if timeout is None else float(timeout)
        if not self._post_url:
            return
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = dict(params)
        hdrs = dict(self.headers)
        hdrs.setdefault("Content-Type", "application/json")
        await self._get_client().post(self._post_url, headers=hdrs, json=payload, timeout=eff_timeout)

    async def close(self) -> None:
        self._closed = True
        self._initialized = False
        self._post_url = None
        task = self._reader_task
        self._reader_task = None
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        for fut in list(self._pending.values()):
            if not fut.done():
                fut.cancel()
        self._pending.clear()

        client = self._client
        self._client = None
        if client is not None:
            await client.aclose()


# ---------------------------------------------------------------------------
# Unified per-session MCP bridge
# ---------------------------------------------------------------------------


def _truncate_text(text: str, max_chars: int) -> str:
    if max_chars <= 0 or len(text) <= max_chars:
        return text
    total = len(text)
    suffix = f"\n... [truncated, {total} chars total]"
    keep = max(1, max_chars - len(suffix))
    return text[:keep] + suffix


def _summarize_schema_params(schema: Any) -> str:
    if not isinstance(schema, Mapping):
        return ""
    props = schema.get("properties")
    if not isinstance(props, Mapping) or not props:
        return ""
    required = set(schema.get("required") or []) if isinstance(schema.get("required"), list) else set()
    parts: list[str] = []
    for pname, pspec in props.items():
        ptype = pspec.get("type", "any") if isinstance(pspec, Mapping) else "any"
        req_mark = "" if pname in required else "?"
        parts.append(f"{pname}{req_mark}: {ptype}")
    return ", ".join(parts)


class SessionMcpBridge:
    """Session-scoped bridge merging built-in ``workspace`` tools with external MCP servers."""

    def __init__(
        self,
        mcp_servers: Sequence[Any] = (),
        *,
        local_fs: ConfinedWorkspaceFS | None = None,
        timeout: float | None = None,
        discover_timeout: float | None = None,
        result_max_chars: int | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self.local_fs = local_fs
        self.timeout = (
            float(timeout)
            if timeout is not None
            else env_float("MUSED_MCP_TIMEOUT", DEFAULT_MCP_TIMEOUT, env=env)
        )
        self.discover_timeout = (
            float(discover_timeout)
            if discover_timeout is not None
            else env_float("MUSED_MCP_DISCOVER_TIMEOUT", DEFAULT_MCP_DISCOVER_TIMEOUT, env=env)
        )
        self.result_max_chars = (
            int(result_max_chars)
            if result_max_chars is not None
            else env_int("MUSED_MCP_RESULT_MAX_CHARS", DEFAULT_MCP_RESULT_MAX_CHARS, env=env)
        )

        self._clients: dict[str, BaseMcpClient] = {}
        self._tools: dict[str, list[dict[str, Any]]] = {}
        self._status: dict[str, dict[str, Any]] = {}

        if self.local_fs is not None:
            ws_tools = self.local_fs.list_tools()
            self._tools[WORKSPACE_SERVER_NAME] = ws_tools
            self._status[WORKSPACE_SERVER_NAME] = {
                "transport": "builtin",
                "status": "ready",
                "tools": len(ws_tools),
                "error": None,
            }

        for raw_spec in mcp_servers or ():
            norm = normalize_mcp_server_spec(raw_spec)
            if norm is None:
                continue
            srv_name = norm["name"]
            if srv_name == WORKSPACE_SERVER_NAME and self.local_fs is not None:
                log.warning(
                    "Ignoring external MCP server named '%s' because built-in workspace tools are active",
                    srv_name,
                )
                continue

            transport = norm["type"]
            if transport == "stdio":
                client: BaseMcpClient = StdioMcpClient(
                    srv_name,
                    norm["command"],
                    norm["args"],
                    norm["env"],
                    cwd=self.local_fs.cwd if self.local_fs is not None else None,
                    timeout=self.timeout,
                )
            elif transport == "http":
                client = HttpMcpClient(
                    srv_name,
                    norm["url"],
                    norm["headers"],
                    timeout=self.timeout,
                )
            elif transport == "sse":
                client = SseMcpClient(
                    srv_name,
                    norm["url"],
                    norm["headers"],
                    timeout=self.timeout,
                )
            else:
                continue

            self._clients[srv_name] = client
            self._tools.setdefault(srv_name, [])
            self._status[srv_name] = {
                "transport": transport,
                "status": "pending",
                "tools": 0,
                "error": None,
            }

    @property
    def server_names(self) -> list[str]:
        """Return all configured server names (built-in workspace first, then external)."""
        return list(self._status.keys())

    @property
    def has_tools(self) -> bool:
        """Return True if at least one tool is currently registered across any server."""
        return any(bool(tlist) for tlist in self._tools.values())

    def get_tools(self) -> dict[str, list[dict[str, Any]]]:
        """Return a deep copy of discovered tools grouped by server name."""
        return {srv: copy.deepcopy(tlist) for srv, tlist in self._tools.items()}

    async def discover(self) -> dict[str, list[dict[str, Any]]]:
        """Discover tools from all attached external MCP servers and merge built-in workspace tools."""
        if self.local_fs is not None:
            ws_tools = self.local_fs.list_tools()
            self._tools[WORKSPACE_SERVER_NAME] = ws_tools
            self._status[WORKSPACE_SERVER_NAME] = {
                "transport": "builtin",
                "status": "ready",
                "tools": len(ws_tools),
                "error": None,
            }

        async def _discover_one(name: str, client: BaseMcpClient) -> None:
            try:
                tools = await asyncio.wait_for(
                    client.list_tools(timeout=self.discover_timeout),
                    timeout=self.discover_timeout + 0.5,
                )
                self._tools[name] = tools
                self._status[name] = {
                    "transport": client.transport,
                    "status": "ready",
                    "tools": len(tools),
                    "error": None,
                }
            except Exception as exc:  # noqa: BLE001
                self._tools[name] = []
                self._status[name] = {
                    "transport": client.transport,
                    "status": "error",
                    "tools": 0,
                    "error": str(exc) or exc.__class__.__name__,
                }

        if self._clients:
            await asyncio.gather(
                *(_discover_one(name, client) for name, client in self._clients.items()),
                return_exceptions=True,
            )

        return self.get_tools()

    def resolve_call_target(self, server: str, tool: str) -> tuple[str, str]:
        """Resolve ``(server, tool)`` including shorthand dotted names and unique tool lookup."""
        srv = str(server or "").strip()
        name = str(tool or "").strip()

        if not srv and "." in name:
            # Prefer longest matching configured server name (supports dotted server names).
            matched_known = False
            for known in sorted(self.server_names, key=len, reverse=True):
                prefix = f"{known}."
                if name.startswith(prefix) and len(name) > len(prefix):
                    srv = known
                    name = name[len(prefix) :].strip()
                    matched_known = True
                    break
            if not matched_known:
                cand_srv, cand_tool = name.split(".", 1)
                cand_srv = cand_srv.strip()
                cand_tool = cand_tool.strip()
                if cand_srv and cand_tool:
                    srv, name = cand_srv, cand_tool
        elif srv and srv not in self._status and name:
            combined = f"{srv}.{name}"
            for known in sorted(self.server_names, key=len, reverse=True):
                prefix = f"{known}."
                if combined.startswith(prefix) and len(combined) > len(prefix):
                    srv = known
                    name = combined[len(prefix) :].strip()
                    break

        if srv == WORKSPACE_SERVER_NAME and name.startswith(f"{WORKSPACE_SERVER_NAME}."):
            name = name[len(WORKSPACE_SERVER_NAME) + 1 :]

        if not srv and name:
            matches: list[str] = []
            for sname, tlist in self._tools.items():
                for desc in tlist:
                    dname = str(desc.get("name") or "")
                    if dname == name or (sname == WORKSPACE_SERVER_NAME and dname == f"workspace.{name}"):
                        matches.append(sname)
                        break
            if len(matches) == 1:
                srv = matches[0]

        return (srv, name)

    def is_workspace_call(self, server: str, tool: str) -> bool:
        """Return True if ``(server, tool)`` targets the built-in confined workspace tools."""
        if self.local_fs is None:
            return False
        srv, name = self.resolve_call_target(server, tool)
        if srv != WORKSPACE_SERVER_NAME:
            return False
        full_name = name if name.startswith(f"{WORKSPACE_SERVER_NAME}.") else f"{WORKSPACE_SERVER_NAME}.{name}"
        return is_workspace_tool(full_name)

    async def call_tool(
        self,
        server: str,
        tool: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        tool_call_id: str | None = None,
        cancel_ev: asyncio.Event | None = None,
    ) -> ToolCallResult:
        """Execute a built-in workspace tool or external MCP server tool."""
        srv, short_tool = self.resolve_call_target(server, tool)
        args = dict(arguments) if isinstance(arguments, Mapping) else {}

        if srv == WORKSPACE_SERVER_NAME and self.local_fs is not None:
            full_ws_tool = (
                short_tool
                if short_tool.startswith(f"{WORKSPACE_SERVER_NAME}.")
                else f"{WORKSPACE_SERVER_NAME}.{short_tool}"
            )
            try:
                text, diff_content = await self.local_fs.call_tool(
                    full_ws_tool,
                    args,
                    tool_call_id=tool_call_id,
                    cancel_ev=cancel_ev,
                )
                return ToolCallResult(
                    server=WORKSPACE_SERVER_NAME,
                    tool=short_tool,
                    text=_truncate_text(text, self.result_max_chars),
                    is_error=False,
                    diff_content=diff_content,
                )
            except Exception as exc:  # noqa: BLE001
                return ToolCallResult(
                    server=WORKSPACE_SERVER_NAME,
                    tool=short_tool,
                    text=f"Error: {exc}",
                    is_error=True,
                    diff_content=None,
                )

        if not srv:
            return ToolCallResult(
                server="",
                tool=short_tool,
                text=f"Error: Unable to resolve MCP server for tool '{tool}'.",
                is_error=True,
                diff_content=None,
            )

        client = self._clients.get(srv)
        if client is None:
            return ToolCallResult(
                server=srv,
                tool=short_tool,
                text=f"Error: Unknown MCP server '{srv}'.",
                is_error=True,
                diff_content=None,
            )

        try:
            text, is_error = await client.call_tool(short_tool, args, timeout=self.timeout)
            return ToolCallResult(
                server=srv,
                tool=short_tool,
                text=_truncate_text(text, self.result_max_chars),
                is_error=is_error,
                diff_content=None,
            )
        except Exception as exc:  # noqa: BLE001
            return ToolCallResult(
                server=srv,
                tool=short_tool,
                text=f"Error: {exc}",
                is_error=True,
                diff_content=None,
            )

    def build_prompt_context(self) -> str:
        """Build a concise, client-neutral prompt block describing available local tools."""
        sections: list[str] = []
        for srv in self.server_names:
            tlist = self._tools.get(srv) or []
            if not tlist:
                continue
            lines = [f"### Server `{srv}`"]
            for desc in tlist:
                raw_name = str(desc.get("name") or "")
                display_name = (
                    raw_name
                    if srv == WORKSPACE_SERVER_NAME and raw_name.startswith(f"{WORKSPACE_SERVER_NAME}.")
                    else f"{srv}.{raw_name}"
                )
                params = _summarize_schema_params(desc.get("inputSchema"))
                sig = f"`{display_name}({params})`" if params else f"`{display_name}()`"
                summary = str(desc.get("description") or "").strip().splitlines()[0] if desc.get("description") else ""
                lines.append(f"- {sig}: {summary}" if summary else f"- {sig}")
            sections.append("\n".join(lines))

        if not sections:
            return ""

        header = (
            "[Local MCP Tools]\n"
            "Local tools are available in this session. To invoke a tool, emit a fenced "
            f"`{TOOL_CALL_FENCE_TAG}` JSON block and stop to wait for the result:\n\n"
            f"```{TOOL_CALL_FENCE_TAG}\n"
            '{"server": "<server>", "tool": "<tool>", "arguments": {}}\n'
            "```\n\n"
            "For built-in workspace tools you may also use the shorthand form:\n\n"
            f"```{TOOL_CALL_FENCE_TAG}\n"
            '{"tool": "workspace.read_file", "arguments": {"path": "README.md"}}\n'
            "```\n"
        )
        return header + "\n" + "\n\n".join(sections)

    def format_status_markdown(self) -> str:
        """Format a human-readable Markdown summary of attached servers and tools (for ``/tools``)."""
        if not self._status:
            return "No local MCP servers or workspace tools are attached to this session."

        lines = ["## Local MCP Tools", ""]
        for srv in self.server_names:
            info = self._status[srv]
            transport = info.get("transport", "unknown")
            status = info.get("status", "unknown")
            error = info.get("error")
            tlist = self._tools.get(srv) or []
            header = f"- **{srv}** (`{transport}`) — {status} ({len(tlist)} tools)"
            if error:
                header += f": {error}"
            lines.append(header)
            if tlist:
                names = ", ".join(f"`{t.get('name', '')}`" for t in tlist[:20])
                if len(tlist) > 20:
                    names += f", ... (+{len(tlist) - 20} more)"
                lines.append(f"  - Tools: {names}")
        return "\n".join(lines)

    async def close(self) -> None:
        """Close all attached external MCP clients cleanly."""
        if not self._clients:
            return
        await asyncio.gather(
            *(client.close() for client in self._clients.values()),
            return_exceptions=True,
        )


__all__ = [
    "DEFAULT_MCP_DISCOVER_TIMEOUT",
    "DEFAULT_MCP_RESULT_MAX_CHARS",
    "DEFAULT_MCP_TIMEOUT",
    "MCP_PROTOCOL_VERSION",
    "TOOL_CALL_FENCE_TAG",
    "WORKSPACE_SERVER_NAME",
    "BaseMcpClient",
    "HttpMcpClient",
    "McpClientError",
    "SessionMcpBridge",
    "SseMcpClient",
    "StdioMcpClient",
    "ToolCallResult",
    "ToolCallStreamFilter",
    "extract_mcp_calls",
    "normalize_mcp_server_spec",
    "normalize_tool_call",
]
