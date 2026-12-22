"""Harness-agnostic 25-tool FastMCP server with HTTP/SSE Bearer-token auth guard."""

from __future__ import annotations

import asyncio
import contextlib
import copy
import hmac
import ipaddress
import json
import logging
import os
import sys
from collections.abc import Callable, Coroutine, Mapping, Sequence
from pathlib import Path
from typing import Any, Literal

from mcp.server.fastmcp import Context, FastMCP

from mused.core.client import MuseClient
from mused.core.gateway import AuthError, GatewayError, VMUnavailableError

_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})
_SUPPORTED_TRANSPORTS = frozenset({"stdio", "streamable-http", "sse"})


def _resolve_token(token: str | None) -> str | None:
    """Resolve explicit token or ``MUSED_MCP_TOKEN`` environment variable."""
    raw = token if token is not None else os.environ.get("MUSED_MCP_TOKEN")
    if raw is None:
        return None
    cleaned = raw.strip()
    return cleaned or None


def _is_raw_enabled(enable_raw: bool | None) -> bool:
    """Return True if ``muse_raw`` is explicitly enabled via flag or ``MUSED_MCP_ENABLE_RAW``."""
    if enable_raw is not None:
        return bool(enable_raw)
    raw_env = os.environ.get("MUSED_MCP_ENABLE_RAW", "").strip().lower()
    return raw_env in _TRUTHY_ENV_VALUES


def _is_any_path_allowed(allow_any_path: bool) -> bool:
    """Return True if local path confinement is lifted via flag or ``MUSED_MCP_ALLOW_ANY_PATH``."""
    if allow_any_path:
        return True
    raw_env = os.environ.get("MUSED_MCP_ALLOW_ANY_PATH", "").strip().lower()
    return raw_env in _TRUTHY_ENV_VALUES


def _is_within(path: Path, root: Path) -> bool:
    if path.is_relative_to(root):
        return True
    try:
        path_key = os.path.normcase(str(path))
        root_key = os.path.normcase(str(root))
        return os.path.commonpath([path_key, root_key]) == root_key
    except ValueError:
        return False


class LocalPathGuard:
    """Confine MCP local file paths to the server working directory and download directory."""

    def __init__(self, roots: Sequence[Path], *, allow_any_path: bool = False) -> None:
        resolved: list[Path] = []
        for root in roots:
            try:
                resolved.append(Path(os.path.expanduser(str(root))).resolve())
            except (OSError, RuntimeError, ValueError):
                continue
        self.roots: tuple[Path, ...] = tuple(resolved)
        self.allow_any_path = bool(allow_any_path)

    def rejection(self, raw: Any, *, label: str) -> dict[str, Any] | None:
        """Return a structured error if ``raw`` resolves outside the allowed roots, else None."""
        if self.allow_any_path or raw is None:
            return None
        try:
            text = os.fspath(raw)
            if not isinstance(text, str) or "\x00" in text or not text.strip():
                raise ValueError("invalid path")
            resolved = Path(os.path.expanduser(text)).resolve(strict=False)
        except (OSError, RuntimeError, TypeError, ValueError):
            resolved = None
        if resolved is not None and any(_is_within(resolved, root) for root in self.roots):
            return None
        allowed = ", ".join(str(root) for root in self.roots) or "(none)"
        return {
            "ok": False,
            "code": "path_not_allowed",
            "error": (
                f"{label} {raw!r} resolves outside the allowed directories ({allowed}). "
                "Local paths are confined to the MCP server working directory and the mused "
                "download directory."
            ),
            "hint": (
                "Restart the server with `mused mcp --allow-any-path` or set "
                "MUSED_MCP_ALLOW_ANY_PATH=1 to allow any local path."
            ),
        }

    def first_rejection(self, values: Any, *, label: str) -> dict[str, Any] | None:
        """Check a list of paths and return the first rejection, if any."""
        if not values:
            return None
        items = [values] if isinstance(values, (str, os.PathLike)) else list(values)
        for item in items:
            err = self.rejection(item, label=label)
            if err is not None:
                return err
        return None


def _is_loopback_host(host: str) -> bool:
    """Return True only when ``host`` is ``localhost`` or a valid loopback IP address."""
    cleaned = (host or "").strip()
    if not cleaned:
        return False
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1].strip()
    if cleaned.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(cleaned).is_loopback
    except ValueError:
        return False


def validate_http_binding(
    host: str,
    token: str | None,
    allow_unauthenticated: bool,
) -> None:
    """Refuse non-loopback HTTP/SSE bindings unless a token or explicit override is provided."""
    if _is_loopback_host(host):
        return
    if _resolve_token(token) is not None:
        return
    if allow_unauthenticated:
        return
    raise ValueError(
        f"Refusing to bind MCP HTTP/SSE server to non-loopback host {host!r} without authentication. "
        "Provide --token or set MUSED_MCP_TOKEN, bind to a loopback host (127.0.0.1, localhost, ::1), "
        "or pass --allow-unauthenticated to override."
    )


class BearerTokenMiddleware:
    """ASGI middleware enforcing ``Authorization: Bearer <token>`` via constant-time comparison."""

    def __init__(self, app: Any, *, token: str) -> None:
        cleaned = (token or "").strip()
        if not cleaned:
            raise ValueError("Bearer token must be a non-empty string")
        self.app = app
        self._expected_token_bytes = cleaned.encode("utf-8")

    def _is_authorized(self, scope: Mapping[str, Any]) -> bool:
        headers = scope.get("headers") or ()
        auth_values = [
            raw_val.decode("latin-1")
            for raw_name, raw_val in headers
            if raw_name.lower() == b"authorization"
        ]
        if len(auth_values) != 1:
            return False
        parts = auth_values[0].strip().split(" ", 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            return False
        return hmac.compare_digest(parts[1].encode("utf-8"), self._expected_token_bytes)

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Coroutine[Any, Any, dict[str, Any]]],
        send: Callable[[dict[str, Any]], Coroutine[Any, Any, None]],
    ) -> None:
        scope_type = scope.get("type")
        if scope_type not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return

        if self._is_authorized(scope):
            await self.app(scope, receive, send)
            return

        if scope_type == "websocket":
            await send({"type": "websocket.close", "code": 1008})
            return

        body = json.dumps(
            {
                "ok": False,
                "code": "unauthorized",
                "error": "Missing or invalid Bearer token.",
            }
        ).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": 401,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"www-authenticate", b'Bearer realm="mused-mcp"'),
                    (b"content-length", str(len(body)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})


def _configure_stderr_logging(*, verbose: bool = False) -> None:
    """Route all server and library logging strictly to stderr to keep stdio stdout clean."""
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.WARNING,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        force=True,
    )


def _stderr_uvicorn_log_config() -> dict[str, Any]:
    """Build a uvicorn logging config whose handlers write exclusively to stderr."""
    import uvicorn.config

    log_config = copy.deepcopy(uvicorn.config.LOGGING_CONFIG)
    handlers = log_config.get("handlers")
    if isinstance(handlers, dict):
        for handler_cfg in handlers.values():
            if isinstance(handler_cfg, dict) and "stream" in handler_cfg:
                handler_cfg["stream"] = "ext://sys.stderr"
    return log_config


def _normalize_dict_result(result: Any) -> dict[str, Any]:
    if isinstance(result, Mapping):
        return dict(result)
    return {"ok": True, "result": result}


def _error_response(exc: Exception) -> dict[str, Any]:
    if isinstance(exc, AuthError):
        return {
            "ok": False,
            "code": "auth_error",
            "error": str(exc),
            "hint": "Run `mused login` to authenticate with Muse.",
        }
    if isinstance(exc, VMUnavailableError):
        return {
            "ok": False,
            "code": "vm_unavailable",
            "error": str(exc),
            "hint": "Call `muse_wake` or run `mused wake` to wake the Muse VM.",
        }
    if isinstance(exc, GatewayError):
        return {
            "ok": False,
            "code": "gateway_error",
            "status_code": exc.status,
            "error": str(exc),
        }
    if isinstance(exc, ValueError):
        return {
            "ok": False,
            "code": "invalid_arguments",
            "error": str(exc),
        }
    return {
        "ok": False,
        "code": "io_error",
        "error": str(exc),
    }


async def _run_sync(func: Callable[..., Any], *args: Any, **kwargs: Any) -> dict[str, Any]:
    """Execute a blocking MuseClient method off the event loop and map errors cleanly."""
    try:
        res = await asyncio.to_thread(func, *args, **kwargs)
    except (AuthError, VMUnavailableError, GatewayError, ValueError, OSError) as exc:
        return _error_response(exc)
    return _normalize_dict_result(res)


def _make_progress_bridge(
    ctx: Context | None,
) -> tuple[Callable[[str, float, float], None] | None, Callable[[], Coroutine[Any, Any, None]]]:
    """Create a thread-safe progress callback bridging sync MuseClient waits to ``ctx.report_progress``."""
    if ctx is None:

        async def _noop_drain() -> None:
            return None

        return None, _noop_drain

    loop = asyncio.get_running_loop()
    pending_tasks: set[asyncio.Task[Any]] = set()
    emit_lock = asyncio.Lock()

    def _on_progress(message: str, elapsed: float = 0.0, total: float = 0.0) -> None:
        progress_val = max(0.0, float(elapsed))
        total_val = float(total) if total and total > 0 else None
        msg_text = str(message)

        def _schedule() -> None:
            async def _emit() -> None:
                async with emit_lock:
                    with contextlib.suppress(Exception):
                        await ctx.report_progress(
                            progress=progress_val,
                            total=total_val,
                            message=msg_text,
                        )

            task = loop.create_task(_emit())
            pending_tasks.add(task)
            task.add_done_callback(pending_tasks.discard)

        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(_schedule)

    async def _drain() -> None:
        # Allow any queued call_soon_threadsafe callbacks to register their tasks first.
        await asyncio.sleep(0)
        while pending_tasks:
            batch = list(pending_tasks)
            await asyncio.gather(*batch, return_exceptions=True)

    return _on_progress, _drain


def create_mcp_server(
    client: MuseClient | None = None,
    *,
    enable_raw: bool | None = None,
    host: str = "127.0.0.1",
    port: int = 8765,
    verbose: bool = False,
    allow_any_path: bool = False,
    workspace_root: str | Path | None = None,
) -> FastMCP:
    """Create a harness-agnostic FastMCP server exposing the 25 general Muse tools.

    Local paths accepted by ``muse_upload``, ``muse_send`` and ``muse_download`` are
    confined to ``workspace_root`` (default: the current working directory) and the
    mused download directory unless ``allow_any_path`` or ``MUSED_MCP_ALLOW_ANY_PATH=1``
    is set.
    """
    active_client = client if client is not None else MuseClient()
    guard_roots: list[Path] = [Path(workspace_root) if workspace_root is not None else Path.cwd()]
    client_paths = getattr(active_client, "paths", None)
    client_download_dir = getattr(client_paths, "download_dir", None)
    if client_download_dir:
        guard_roots.append(Path(client_download_dir))
    path_guard = LocalPathGuard(guard_roots, allow_any_path=_is_any_path_allowed(allow_any_path))
    server = FastMCP(
        "mused",
        instructions=(
            "Personal Muse (muse.ai) cloud agent bridge. Use these tools to inspect Muse status "
            "and quota usage, manage threads, send messages with files/images, query memory and "
            "scheduled tasks, transfer VM files, and bind local project directories to threads."
        ),
        host=host,
        port=port,
        log_level="DEBUG" if verbose else "WARNING",
    )

    @server.tool()
    async def muse_status(check_vm: bool = True, include_usage: bool = False) -> dict[str, Any]:
        """Check Muse authentication status, cloud VM health, identity, and active thread count."""
        return await _run_sync(
            active_client.status,
            check_vm=check_vm,
            include_usage=include_usage,
        )

    @server.tool()
    async def muse_usage() -> dict[str, Any]:
        """Fetch live Muse plan tier, quota percentage used, reset countdown, and top-up balance."""
        return await _run_sync(active_client.usage)

    @server.tool()
    async def muse_wake(wait_ready: bool = True, timeout: float = 60.0) -> dict[str, Any]:
        """Wake a sleeping personal Muse cloud VM and optionally wait until it is online."""
        return await _run_sync(active_client.wake, wait_ready=wait_ready, timeout=timeout)

    @server.tool()
    async def muse_threads(
        include_archived: bool = False,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """List Muse conversation threads (active only by default)."""
        try:
            items = await asyncio.to_thread(
                active_client.threads,
                include_archived=include_archived,
                limit=limit,
            )
        except (AuthError, VMUnavailableError, GatewayError, ValueError, OSError) as exc:
            return _error_response(exc)
        return {"ok": True, "threads": items, "count": len(items)}

    @server.tool()
    async def muse_thread_create(
        title: str | None = None,
        origin: str = "fresh",
        lifecycle: str = "persistent",
    ) -> dict[str, Any]:
        """Create a new persistent Muse conversation thread."""
        return await _run_sync(
            active_client.thread_create,
            title=title,
            origin=origin,
            lifecycle=lifecycle,
        )

    @server.tool()
    async def muse_thread_rename(session_id: str, title: str) -> dict[str, Any]:
        """Rename an existing Muse thread."""
        return await _run_sync(active_client.thread_rename, session_id, title)

    @server.tool()
    async def muse_thread_archive(session_id: str, archived: bool = True) -> dict[str, Any]:
        """Archive or unarchive a Muse thread."""
        return await _run_sync(active_client.thread_archive, session_id, archived=archived)

    @server.tool()
    async def muse_thread_pin(session_id: str, pinned: bool = True) -> dict[str, Any]:
        """Pin or unpin a Muse thread."""
        return await _run_sync(active_client.thread_pin, session_id, pinned=pinned)

    @server.tool()
    async def muse_thread_delete(session_id: str) -> dict[str, Any]:
        """Delete a Muse thread and clean up any local project bindings pointing to it."""
        return await _run_sync(active_client.thread_delete, session_id)

    @server.tool()
    async def muse_send(
        message: str = "",
        session_id: str | None = None,
        files: list[str] | None = None,
        images: list[str] | None = None,
        timeout: float = 120.0,
        wait: bool = True,
        download_media: bool = True,
        download_dir: str | None = None,
        ctx: Context | None = None,
    ) -> dict[str, Any]:
        """Send a prompt (and optional local files/images) to a Muse thread and wait for the reply."""
        if not message.strip() and not files and not images:
            return {
                "ok": False,
                "code": "invalid_arguments",
                "error": "Provide a non-empty message or at least one file/image path.",
            }

        path_error = (
            path_guard.first_rejection(files, label="File")
            or path_guard.first_rejection(images, label="Image")
            or path_guard.rejection(download_dir, label="Download directory")
        )
        if path_error is not None:
            return path_error

        progress_cb, drain = _make_progress_bridge(ctx)
        try:
            res = await asyncio.to_thread(
                active_client.send,
                message,
                session_id=session_id,
                files=files,
                images=images,
                timeout=timeout,
                wait=wait,
                download_media=download_media,
                download_dir=download_dir,
                progress_cb=progress_cb,
            )
            return _normalize_dict_result(res)
        except (AuthError, VMUnavailableError, GatewayError, ValueError, OSError) as exc:
            return _error_response(exc)
        finally:
            await drain()

    @server.tool()
    async def muse_wait_reply(
        session_id: str | None = None,
        baseline: int = 0,
        timeout: float = 120.0,
        download_media: bool = True,
        download_dir: str | None = None,
        ctx: Context | None = None,
    ) -> dict[str, Any]:
        """Continue waiting for an in-progress Muse turn using the thread ID and baseline cursor."""
        path_error = path_guard.rejection(download_dir, label="Download directory")
        if path_error is not None:
            return path_error
        progress_cb, drain = _make_progress_bridge(ctx)
        try:
            res = await asyncio.to_thread(
                active_client.wait_reply,
                session_id=session_id,
                baseline=baseline,
                timeout=timeout,
                download_media=download_media,
                download_dir=download_dir,
                progress_cb=progress_cb,
            )
            return _normalize_dict_result(res)
        except (AuthError, VMUnavailableError, GatewayError, ValueError, OSError) as exc:
            return _error_response(exc)
        finally:
            await drain()

    @server.tool()
    async def muse_history(
        session_id: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Fetch recent message history events from a Muse thread."""
        try:
            events = await asyncio.to_thread(
                active_client.history,
                session_id=session_id,
                limit=limit,
            )
        except (AuthError, VMUnavailableError, GatewayError, ValueError, OSError) as exc:
            return _error_response(exc)
        return {
            "ok": True,
            "session_id": session_id,
            "events": events,
            "count": len(events),
        }

    @server.tool()
    async def muse_feed(
        limit: int | None = None,
        query: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Fetch Muse feed items (goals, ideas, and updates)."""
        return await _run_sync(active_client.feed, limit=limit, query=query)

    @server.tool()
    async def muse_memory_search(
        query: str,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Search Muse's long-term personal memory."""
        return await _run_sync(active_client.memory_search, query, limit=limit)

    @server.tool()
    async def muse_memory_get(
        path: str,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> dict[str, Any]:
        """Read a specific Muse long-term memory entry."""
        return await _run_sync(
            active_client.memory_get,
            path,
            start_line=start_line,
            end_line=end_line,
        )

    @server.tool()
    async def muse_tasks() -> dict[str, Any]:
        """List scheduled Muse tasks."""
        return await _run_sync(active_client.tasks_list)

    @server.tool()
    async def muse_task_runs(
        job_id: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Inspect recent scheduled task runs."""
        return await _run_sync(active_client.tasks_runs, job_id=job_id, limit=limit)

    @server.tool()
    async def muse_task_delete(job_id: str) -> dict[str, Any]:
        """Delete a scheduled Muse task by job ID."""
        return await _run_sync(active_client.tasks_delete, job_id)

    @server.tool()
    async def muse_files(path: str = "workspace") -> dict[str, Any]:
        """List files inside the Muse VM workspace."""
        return await _run_sync(active_client.files_list, path)

    @server.tool()
    async def muse_upload(
        local_path: str,
        remote_path: str | None = None,
        overwrite: bool = True,
    ) -> dict[str, Any]:
        """Upload a local file to the Muse VM."""
        path_error = path_guard.rejection(local_path, label="Local path")
        if path_error is not None:
            return path_error
        return await _run_sync(
            active_client.upload,
            local_path,
            remote_path=remote_path,
            overwrite=overwrite,
        )

    @server.tool()
    async def muse_download(
        remote_path: str,
        dest_path: str | None = None,
    ) -> dict[str, Any]:
        """Download a remote file or media artifact from the Muse VM to local disk."""
        path_error = path_guard.rejection(dest_path, label="Destination path")
        if path_error is not None:
            return path_error
        return await _run_sync(active_client.download, remote_path, dest_path=dest_path)

    @server.tool()
    async def muse_raw(
        method: str,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        """Invoke a named Muse gateway route (opt-in via --enable-raw or MUSED_MCP_ENABLE_RAW=1)."""
        if not _is_raw_enabled(enable_raw):
            return {
                "ok": False,
                "code": "raw_disabled",
                "error": (
                    "muse_raw is disabled by default. Start the server with "
                    "`mused mcp --enable-raw` or set MUSED_MCP_ENABLE_RAW=1 to enable it."
                ),
            }
        try:
            res = await asyncio.to_thread(
                active_client.raw,
                method,
                path_params=path_params,
                body=body,
                query=query,
                timeout=timeout,
                redact=True,
            )
        except (AuthError, VMUnavailableError, GatewayError, ValueError, OSError) as exc:
            return _error_response(exc)
        return {"ok": True, "method": method, "result": res}

    @server.tool()
    async def muse_project_init(
        directory: str,
        title: str | None = None,
        session_id: str | None = None,
        force_new: bool = False,
    ) -> dict[str, Any]:
        """Bind a local project directory to a Muse thread, creating a thread if needed."""
        return await _run_sync(
            active_client.project_init,
            directory,
            title=title,
            session_id=session_id,
            force_new=force_new,
        )

    @server.tool()
    async def muse_project_resolve(directory: str) -> dict[str, Any]:
        """Resolve the bound Muse thread for a local directory (walking parent directories)."""
        return await _run_sync(active_client.project_resolve, directory)

    @server.tool()
    async def muse_project_list() -> dict[str, Any]:
        """List all local directory-to-Muse-thread bindings."""
        try:
            items = await asyncio.to_thread(active_client.project_list)
        except (AuthError, VMUnavailableError, GatewayError, ValueError, OSError) as exc:
            return _error_response(exc)
        return {"ok": True, "projects": items, "count": len(items)}

    return server


def build_http_app(
    server: FastMCP,
    *,
    transport: Literal["streamable-http", "sse"] = "streamable-http",
    token: str | None = None,
) -> Any:
    """Build the FastMCP ASGI app for HTTP/SSE transport, wrapping with Bearer auth when configured."""
    if transport == "streamable-http":
        app: Any = server.streamable_http_app()
    elif transport == "sse":
        app = server.sse_app()
    else:
        raise ValueError(f"Unsupported HTTP MCP transport: {transport!r}")

    effective_token = _resolve_token(token)
    if effective_token is not None:
        return BearerTokenMiddleware(app, token=effective_token)
    return app


def serve_mcp(
    *,
    transport: Literal["stdio", "streamable-http", "sse"] = "stdio",
    host: str = "127.0.0.1",
    port: int = 8765,
    token: str | None = None,
    allow_unauthenticated: bool = False,
    enable_raw: bool | None = None,
    verbose: bool = False,
    auto_wake: bool = True,
    client: MuseClient | None = None,
    allow_any_path: bool = False,
) -> None:
    """Run the 25-tool Muse MCP server over stdio, streamable-http, or sse."""
    if transport not in _SUPPORTED_TRANSPORTS:
        raise ValueError(
            f"Unsupported MCP transport: {transport!r}. Choose from stdio, streamable-http, or sse."
        )

    effective_token = _resolve_token(token)
    if transport in {"streamable-http", "sse"}:
        validate_http_binding(host, effective_token, allow_unauthenticated)

    owns_client = client is None
    active_client = client if client is not None else MuseClient(auto_wake=auto_wake)
    try:
        server = create_mcp_server(
            client=active_client,
            enable_raw=enable_raw,
            host=host,
            port=port,
            verbose=verbose,
            allow_any_path=allow_any_path,
        )
        # Re-assert stderr-only logging after FastMCP initialization so stdout stays clean JSON-RPC.
        _configure_stderr_logging(verbose=verbose)

        if transport == "stdio":
            server.run(transport="stdio")
            return

        import uvicorn

        asgi_app = build_http_app(server, transport=transport, token=effective_token)
        config = uvicorn.Config(
            asgi_app,
            host=host,
            port=port,
            log_level="debug" if verbose else "warning",
            log_config=_stderr_uvicorn_log_config(),
        )
        uvicorn_server = uvicorn.Server(config)
        asyncio.run(uvicorn_server.serve())
    finally:
        if owns_client:
            active_client.close()


__all__ = [
    "BearerTokenMiddleware",
    "LocalPathGuard",
    "build_http_app",
    "create_mcp_server",
    "serve_mcp",
    "validate_http_binding",
]
