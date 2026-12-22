"""Unified high-level MuseClient facade shared by CLI, MCP, and ACP layers."""

from __future__ import annotations

import contextlib
import inspect
import os
import posixpath
import re
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from mused.core.auth import check_cookies_valid, connect_gateway, wake_vm
from mused.core.config import MusedPaths, load_config, resolve_cookies_path, resolve_paths
from mused.core.gateway import ROUTES, Gateway, GatewayError, VMUnavailableError
from mused.core.media import (
    collect_turn_reply,
    download_dir_for,
    download_reply_resources,
    latest_commentary_after,
    latest_streaming_reply,
    normalize_remote_path,
    replace_widget_tokens,
    upload_file,
)
from mused.core.projects import ProjectRegistry
from mused.core.usage import fetch_usage

if TYPE_CHECKING:
    from typing_extensions import Self

_SENSITIVE_KEY_RE = re.compile(
    r"(?:^|[_\-.])("
    r"token|secret|cookie|cookies|password|passwd|authorization|"
    r"api[_-]?key|private[_-]?key|client[_-]?secret|session[_-]?key|bearer|"
    r"credential|credentials|jwt|signature|otp"
    r")(?:$|[_\-.])",
    re.IGNORECASE,
)


_CAMEL_SPLIT_RE = re.compile(r"([a-z0-9])([A-Z])")
_NON_CREDENTIAL_TOKEN_KEYS = frozenset(
    {
        "token_count",
        "token_limit",
        "token_usage",
        "page_token",
        "next_page_token",
        "continuation_token",
        # Local metadata about the cookie jar, never the cookie values themselves.
        "cookies_path",
        "cookie_path",
        "cookies_file",
        "cookie_file",
        "cookie_count",
        "cookies_count",
        # Authentication status fields (booleans / error messages), not credentials.
        "auth_error",
        "auth_ok",
        "auth_required",
        "auth_status",
    }
)


def _is_sensitive_key(key: str) -> bool:
    normalized = _CAMEL_SPLIT_RE.sub(r"\1_\2", key.strip()).lower()
    if not normalized or normalized in _NON_CREDENTIAL_TOKEN_KEYS:
        return False
    if normalized in {
        "token",
        "secret",
        "cookie",
        "cookies",
        "set-cookie",
        "password",
        "passwd",
        "authorization",
        "auth",
        "credential",
        "credentials",
        "jwt",
        "signature",
        "otp",
        "api_key",
        "apikey",
        "x-api-key",
        "private_key",
        "secret_key",
        "access_token",
        "refresh_token",
        "client_secret",
    }:
        return True
    if "secret" in normalized or "cookie" in normalized or "password" in normalized or "passwd" in normalized:
        return True
    if (
        "authorization" in normalized
        or "api_key" in normalized
        or "apikey" in normalized
        or "private_key" in normalized
    ):
        return True
    if normalized.endswith(("_token", "-token")) or normalized.startswith("token_"):
        return True
    return bool(_SENSITIVE_KEY_RE.search(normalized))


def redact_sensitive(value: Any) -> Any:
    """Recursively redact credential-like keys in nested dicts and lists."""
    if isinstance(value, Mapping):
        redacted: dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if _is_sensitive_key(key_str):
                redacted[key_str] = "[REDACTED]"
            else:
                redacted[key_str] = redact_sensitive(v)
        return redacted
    if isinstance(value, list):
        return [redact_sensitive(item) for item in value]
    if isinstance(value, tuple):
        return [redact_sensitive(item) for item in value]
    return value


def _invoke_progress(
    progress_cb: Callable[..., None] | None,
    message: str,
    elapsed: float,
    total: float,
) -> None:
    if progress_cb is None:
        return
    with contextlib.suppress(Exception):
        sig = inspect.signature(progress_cb)
        params = [
            p
            for p in sig.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values())
        if has_varargs or len(params) >= 3:
            progress_cb(message, elapsed, total)
        elif len(params) == 2:
            progress_cb(message, elapsed)
        else:
            progress_cb(message)


def _unwrap_list(payload: Any, *keys: str) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, Mapping):
        for key in keys:
            val = payload.get(key)
            if isinstance(val, list):
                return [item for item in val if isinstance(item, dict)]
    return []


def _is_archived_session(session: Mapping[str, Any]) -> bool:
    if session.get("archived") is True or session.get("is_archived") is True:
        return True
    status = str(session.get("status") or "").strip().lower()
    return status == "archived"


class MuseClient:
    """Unified high-level Muse API facade shared by CLI, MCP, and ACP."""

    def __init__(
        self,
        paths: MusedPaths | None = None,
        gateway_factory: Any = Gateway,
        *,
        auto_wake: bool = True,
        wake_timeout: float = 60.0,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self.env = env
        self.paths: MusedPaths = paths if paths is not None else resolve_paths(env)
        self.gateway_factory: Any = gateway_factory
        self.auto_wake: bool = bool(auto_wake)
        self.wake_timeout: float = float(wake_timeout)
        self.projects = ProjectRegistry(self.paths.projects_file)
        self._gw: Any = None
        self._gw_lock = threading.Lock()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Close any cached gateway connection."""
        with self._gw_lock:
            gw = self._gw
            self._gw = None
        if gw is not None:
            with contextlib.suppress(Exception):
                gw.close()

    def _effective_config(self) -> dict[str, Any]:
        cfg = load_config(self.paths, env=self.env)
        cookies_path = resolve_cookies_path(self.paths, env=self.env)
        if cookies_path.exists():
            cfg["cookies_file"] = str(cookies_path)
        return cfg

    def _get_gateway(
        self,
        *,
        auto_wake: bool | None = None,
        on_waking: Callable[[], None] | None = None,
    ) -> Any:
        with self._gw_lock:
            if self._gw is not None:
                is_alive = getattr(self._gw, "is_alive", None)
                if not callable(is_alive) or is_alive():
                    return self._gw
                stale = self._gw
                self._gw = None
                with contextlib.suppress(Exception):
                    stale.close()

            cfg = self._effective_config()
            should_wake = self.auto_wake if auto_wake is None else bool(auto_wake)
            gw = connect_gateway(
                cfg,
                auto_wake=should_wake,
                wake_timeout=self.wake_timeout,
                on_waking=on_waking,
                gateway_factory=self.gateway_factory,
            )
            self._gw = gw
            return gw

    # -- status, usage & wake ----------------------------------------------

    def status(
        self,
        *,
        check_vm: bool = True,
        include_usage: bool = False,
    ) -> dict[str, Any]:
        """Inspect local auth state, Muse VM health, identity, threads, and optional usage."""
        cfg = self._effective_config()
        cookies_path = resolve_cookies_path(self.paths, env=self.env)
        authenticated, auth_error = check_cookies_valid(cfg, paths=self.paths)

        vm_status = "unknown"
        vm_id: str | None = str(cfg.get("vm_id")) if cfg.get("vm_id") else None
        health: Any = None
        identity: Any = None
        thread_count: int | None = None
        vm_error: str | None = None

        if authenticated and check_vm:
            try:
                gw = self._get_gateway(auto_wake=False)
                gw_vm_id = getattr(gw, "vm_id", None)
                if gw_vm_id:
                    vm_id = str(gw_vm_id)
                health = gw.call_json("vm.health")
                vm_status = "online"
                with contextlib.suppress(Exception):
                    identity = gw.call_json("identity")
                with contextlib.suppress(Exception):
                    sessions = _unwrap_list(gw.call_json("sessions.list"), "sessions", "items")
                    thread_count = sum(1 for s in sessions if not _is_archived_session(s))
            except VMUnavailableError as exc:
                vm_status = "sleeping"
                vm_error = str(exc)
            except Exception as exc:  # noqa: BLE001
                vm_status = "error"
                vm_error = str(exc)

        usage_info: dict[str, Any] | None = None
        usage_error: str | None = None
        if authenticated and include_usage:
            try:
                usage_info = self.usage()
            except Exception as exc:  # noqa: BLE001
                usage_error = str(exc)

        result: dict[str, Any] = {
            "ok": authenticated and (not check_vm or vm_status == "online"),
            "authenticated": authenticated,
            "auth_error": auth_error,
            "cookies_path": str(cookies_path),
            "vm_id": vm_id,
            "vm_status": vm_status,
            "vm_error": vm_error,
            "health": health,
            "identity": identity,
            "thread_count": thread_count,
        }
        if include_usage:
            result["usage"] = usage_info
            if usage_error is not None:
                result["usage_error"] = usage_error
        return redact_sensitive(result)

    def usage(
        self,
        *,
        http_post: Any = None,
        http_get: Any = None,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Fetch live Muse plan, quota usage, and top-up balance without waking the VM."""
        cfg = self._effective_config()
        return fetch_usage(
            cfg,
            paths=self.paths,
            env=self.env,
            http_post=http_post,
            http_get=http_get,
            now=now,
        )

    def wake(
        self,
        *,
        wait_ready: bool = True,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Wake the user's personal Muse VM and optionally wait until ready."""
        cfg = self._effective_config()
        return wake_vm(
            cfg,
            wait_ready=wait_ready,
            timeout=self.wake_timeout if timeout is None else float(timeout),
            gateway_factory=self.gateway_factory,
        )

    # -- threads -----------------------------------------------------------

    def threads(
        self,
        *,
        include_archived: bool = False,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        """List Muse threads (active only by default)."""
        gw = self._get_gateway()
        raw = gw.call_json("sessions.list")
        items = _unwrap_list(raw, "sessions", "items", "threads")
        if not include_archived:
            items = [s for s in items if not _is_archived_session(s)]
        if limit is not None and limit >= 0:
            items = items[:limit]
        return items

    def thread_get(self, session_id: str) -> Any:
        """Fetch metadata for a single Muse thread via ``sessions.get``."""
        gw = self._get_gateway()
        return gw.call_json("sessions.get", path_params={"id": session_id})

    def thread_create(
        self,
        title: str | None = None,
        *,
        origin: str = "fresh",
        lifecycle: str = "persistent",
        params: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Create a new persistent Muse thread."""
        gw = self._get_gateway()
        start_params: dict[str, Any] = {
            "origin": origin,
            "lifecycle": lifecycle,
        }
        if params:
            start_params.update(params)
        if title is not None:
            start_params["title"] = title
        res = gw.call_json(
            "session.start",
            body={"method": "/api/session/start", "params": start_params},
        )
        if isinstance(res, Mapping):
            nested = res.get("session")
            if isinstance(nested, Mapping):
                merged = dict(res)
                merged.update(nested)
                return merged
            return dict(res)
        return {"result": res}

    def thread_rename(self, session_id: str, title: str) -> Any:
        """Rename a Muse thread (flat payload, no ``method`` field)."""
        gw = self._get_gateway()
        return gw.call_json(
            "session.rename",
            body={"session_id": session_id, "title": title},
        )

    def thread_archive(self, session_id: str, *, archived: bool = True) -> Any:
        """Archive or unarchive a Muse thread."""
        gw = self._get_gateway()
        if archived:
            return gw.call_json(
                "session.archive",
                body={"method": "/api/session/archive", "session_id": session_id},
            )
        return gw.call_json(
            "session.unarchive",
            body={"method": "/api/session/unarchive", "session_id": session_id},
        )

    def thread_pin(self, session_id: str, *, pinned: bool = True) -> Any:
        """Pin or unpin a Muse thread."""
        gw = self._get_gateway()
        if pinned:
            return gw.call_json(
                "session.pin",
                body={"method": "/api/session/pin", "session_id": session_id},
            )
        return gw.call_json(
            "session.unpin",
            body={"method": "/api/session/unpin", "session_id": session_id},
        )

    def thread_delete(self, session_id: str) -> Any:
        """Delete a Muse thread and clean up local project bindings referencing it."""
        gw = self._get_gateway()
        res = gw.call_json(
            "session.delete",
            body={"method": "/api/session/delete", "session_id": session_id},
        )
        self.projects.unbind_by_session(session_id)
        return res

    # -- chat, history & feed ----------------------------------------------

    def history(
        self,
        session_id: str | None = None,
        *,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Fetch recent chat history events for the main chat or a specific thread."""
        gw = self._get_gateway()
        query: dict[str, Any] = {"limit": int(limit)}
        if session_id:
            query["session_id"] = session_id
        raw = gw.call_json("chat.history", query=query)
        return _unwrap_list(raw, "chat_events", "events", "messages", "items")

    def wait_reply(
        self,
        *,
        session_id: str | None = None,
        baseline: int = 0,
        timeout: float = 120.0,
        poll_interval: float = 1.5,
        download_media: bool = True,
        download_dir: str | Path | None = None,
        progress_cb: Callable[..., None] | None = None,
    ) -> dict[str, Any]:
        """Poll a Muse thread until the assistant finishes replying or ``timeout`` expires."""
        gw = self._get_gateway()
        start_ts = time.monotonic()
        total_timeout = max(0.0, float(timeout))
        deadline = start_ts + total_timeout
        interval = max(0.005, float(poll_interval))

        last_commentary_seq = int(baseline)
        last_commentary: str | None = None
        partial_text = ""

        while True:
            events = self.history(session_id=session_id, limit=50)
            reply = collect_turn_reply(events, baseline)
            if reply is not None:
                rendered_text = replace_widget_tokens(
                    reply.get("text") or "",
                    reply.get("choices"),
                )
                resources = reply.get("resources") or []
                if download_media and resources:
                    resources = download_reply_resources(
                        gw,
                        resources,
                        session_id=session_id,
                        download_dir=download_dir or self.paths.download_dir,
                        env=self.env,
                    )
                return {
                    "status": "completed",
                    "session_id": session_id,
                    "seq": reply["seq"],
                    "baseline": int(baseline),
                    "text": rendered_text,
                    "choices": reply.get("choices") or {},
                    "resources": resources,
                }

            elapsed = time.monotonic() - start_ts
            commentary = latest_commentary_after(events, last_commentary_seq)
            if commentary is not None:
                last_commentary_seq, last_commentary = commentary
                _invoke_progress(progress_cb, last_commentary, elapsed, total_timeout)
            else:
                streaming = latest_streaming_reply(events, baseline)
                if streaming is not None:
                    partial_text = streaming[1]
                    _invoke_progress(progress_cb, "Streaming reply...", elapsed, total_timeout)
                else:
                    _invoke_progress(progress_cb, "Waiting for Muse reply...", elapsed, total_timeout)

            now = time.monotonic()
            if now >= deadline:
                return {
                    "status": "still_running",
                    "session_id": session_id,
                    "baseline": int(baseline),
                    "partial_text": partial_text,
                    "last_commentary": last_commentary,
                    "elapsed_seconds": round(now - start_ts, 3),
                }

            time.sleep(min(interval, max(0.001, deadline - now)))

    def send(
        self,
        message: str,
        *,
        session_id: str | None = None,
        files: Sequence[str | Path] | None = None,
        images: Sequence[str | Path] | None = None,
        timeout: float = 120.0,
        poll_interval: float = 1.5,
        wait: bool = True,
        download_media: bool = True,
        download_dir: str | Path | None = None,
        progress_cb: Callable[..., None] | None = None,
    ) -> dict[str, Any]:
        """Send a prompt (with optional local files/images) to Muse and wait for the reply."""
        gw = self._get_gateway()
        prior = self.history(session_id=session_id, limit=10)
        baseline = max((int(ev.get("seq") or 0) for ev in prior), default=0)

        uploaded: list[dict[str, Any]] = []
        attachment_notes: list[str] = []
        for path in files or ():
            info = upload_file(gw, path)
            info["attachment_kind"] = "file"
            uploaded.append(info)
            attachment_notes.append(f"[Attached file: {info['remote_path']}]")
        for path in images or ():
            info = upload_file(gw, path)
            info["attachment_kind"] = "image"
            uploaded.append(info)
            attachment_notes.append(f"[Attached image: {info['remote_path']}]")

        prompt_text = message
        if attachment_notes:
            prompt_text = (
                f"{message}\n\n" + "\n".join(attachment_notes)
                if message
                else "\n".join(attachment_notes)
            )

        body: dict[str, Any] = {"message": prompt_text}
        if session_id:
            body["session_id"] = session_id

        if hasattr(gw, "open_stream"):
            gw.open_stream("chat.stream", body=body)
        else:
            gw.call_json("chat.stream", body=body)

        if not wait or timeout <= 0:
            return {
                "status": "still_running",
                "session_id": session_id,
                "baseline": baseline,
                "uploaded": uploaded,
            }

        result = self.wait_reply(
            session_id=session_id,
            baseline=baseline,
            timeout=timeout,
            poll_interval=poll_interval,
            download_media=download_media,
            download_dir=download_dir,
            progress_cb=progress_cb,
        )
        result["uploaded"] = uploaded
        return result

    def feed(
        self,
        *,
        limit: int | None = None,
        query: Mapping[str, Any] | None = None,
    ) -> Any:
        """Fetch Muse feed items."""
        gw = self._get_gateway()
        q: dict[str, Any] = dict(query) if query else {}
        if limit is not None:
            q["limit"] = int(limit)
        return gw.call_json("feed.list", query=q or None)

    # -- memory ------------------------------------------------------------

    def memory_search(self, query: str, *, limit: int | None = None) -> Any:
        """Search Muse's long-term personal memory."""
        gw = self._get_gateway()
        body: dict[str, Any] = {"query": query}
        if limit is not None:
            body["limit"] = int(limit)
        return gw.call_json("memory.search", body=body)

    def memory_get(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> Any:
        """Read a specific Muse memory entry."""
        gw = self._get_gateway()
        body: dict[str, Any] = {"path": path}
        if start_line is not None:
            body["start_line"] = int(start_line)
        if end_line is not None:
            body["end_line"] = int(end_line)
        return gw.call_json("memory.get", body=body)

    # -- scheduled tasks ---------------------------------------------------

    def tasks_list(self) -> Any:
        """List scheduled Muse tasks."""
        gw = self._get_gateway()
        return gw.call_json("tasks.list")

    def tasks_runs(
        self,
        *,
        job_id: str | None = None,
        limit: int | None = None,
    ) -> Any:
        """Inspect recent scheduled task runs."""
        gw = self._get_gateway()
        query: dict[str, Any] = {}
        if job_id:
            query["job_id"] = job_id
        if limit is not None:
            query["limit"] = int(limit)
        return gw.call_json("tasks.runs", query=query or None)

    def tasks_delete(self, job_id: str) -> Any:
        """Delete a scheduled Muse task by ``job_id``."""
        gw = self._get_gateway()
        return gw.call_json("tasks.delete", path_params={"job_id": job_id})

    # -- Sentinel egress permissions & approvals ---------------------------

    def permissions_list(self) -> Any:
        """List active Muse Sentinel egress permission rules."""
        gw = self._get_gateway()
        return gw.call_json("egress.permissions")

    def approvals_list(self, *, include_history: bool = False) -> Any:
        """List pending Sentinel egress approvals (or historical decisions)."""
        gw = self._get_gateway()
        route = "egress.approval.history" if include_history else "egress.approvals"
        return gw.call_json(route)

    def approval_decide(
        self,
        approval_id: str,
        decision: str,
        *,
        scope: str | None = None,
        note: str | None = None,
    ) -> Any:
        """Approve or reject a pending Sentinel egress approval."""
        gw = self._get_gateway()
        body: dict[str, Any] = {"decision": decision}
        if scope is not None:
            body["scope"] = scope
        if note is not None:
            body["note"] = note
        return gw.call_json(
            "egress.approval.decide",
            path_params={"approval_id": approval_id},
            body=body,
        )

    def permissions_revoke(
        self,
        *,
        rule_id: str | None = None,
        domain: str | None = None,
        payload: Mapping[str, Any] | None = None,
    ) -> Any:
        """Revoke a Muse Sentinel egress permission rule."""
        gw = self._get_gateway()
        body: dict[str, Any] = dict(payload) if payload else {}
        if rule_id is not None:
            body["rule_id"] = rule_id
        if domain is not None:
            body["domain"] = domain
        return gw.call_json("egress.permissions.revoke", body=body)

    def permissions_reset(self, *, payload: Mapping[str, Any] | None = None) -> Any:
        """Reset Muse Sentinel egress permissions."""
        gw = self._get_gateway()
        return gw.call_json("egress.permissions.reset", body=dict(payload) if payload else {})

    # -- files, upload & download ------------------------------------------

    def files_list(self, path: str = "workspace") -> Any:
        """List files inside the Muse VM via ``POST /fs/list``."""
        gw = self._get_gateway()
        return gw.call_json("fs.list", body={"path": path})

    def upload(
        self,
        local_path: str | Path,
        *,
        remote_path: str | None = None,
        overwrite: bool = True,
    ) -> dict[str, Any]:
        """Upload a local file to the Muse VM."""
        gw = self._get_gateway()
        return upload_file(gw, local_path, remote_path=remote_path, overwrite=overwrite)

    def download(
        self,
        remote_path: str,
        *,
        dest_path: str | Path | None = None,
        max_bytes: int | None = None,
    ) -> dict[str, Any]:
        """Download a remote file from the Muse VM to local disk."""
        norm = normalize_remote_path(remote_path)
        if not norm:
            raise ValueError(f"invalid remote path: {remote_path!r}")
        if dest_path is not None:
            target = Path(os.path.expanduser(str(dest_path)))
        else:
            dl_dir = download_dir_for(self.paths.download_dir, env=self.env)
            dl_dir.mkdir(parents=True, exist_ok=True)
            filename = posixpath.basename(norm) or "download.bin"
            target = dl_dir / filename
            if target.exists():
                stem, suffix = target.stem, target.suffix
                for idx in range(1, 1000):
                    alt = dl_dir / f"{stem}-{idx}{suffix}"
                    if not alt.exists():
                        target = alt
                        break

        gw = self._get_gateway()
        written = gw.download_raw(norm, dest_path=str(target), max_bytes=max_bytes)
        return {
            "ok": True,
            "remote_path": norm,
            "local_path": str(target),
            "size_bytes": int(written),
        }

    # -- config & model ----------------------------------------------------

    def config_get(self) -> dict[str, Any]:
        """Fetch current Muse model settings (``model.get``) and daemon config (``config.get``)."""
        gw = self._get_gateway()
        model_cfg: Any = None
        daemon_cfg: Any = None
        errors: list[Exception] = []

        try:
            model_cfg = gw.call_json("model.get")
        except GatewayError as exc:
            errors.append(exc)

        try:
            daemon_cfg = gw.call_json("config.get")
        except GatewayError as exc:
            errors.append(exc)

        if model_cfg is None and daemon_cfg is None and errors:
            raise errors[0]

        return {"model": model_cfg, "config": daemon_cfg}

    def config_set(
        self,
        *,
        model: str | None = None,
        thought_level: str | None = None,
        config_patch: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Update Muse model/reasoning settings (``model.set``) and/or daemon config (``config.update``)."""
        if model is None and thought_level is None and not config_patch:
            raise ValueError("provide at least one of model, thought_level, or config_patch")
        gw = self._get_gateway()
        model_res: Any = None
        config_res: Any = None

        if model is not None or thought_level is not None:
            model_body: dict[str, Any] = {}
            if model is not None:
                model_body["model"] = model
            if thought_level is not None:
                model_body["thought_level"] = thought_level
            model_res = gw.call_json("model.set", body=model_body)

        if config_patch:
            config_res = gw.call_json("config.update", body=dict(config_patch))

        return {"ok": True, "model": model_res, "config": config_res}

    # -- raw route ---------------------------------------------------------

    def raw(
        self,
        method: str,
        *,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
        timeout: float = 30.0,
        redact: bool = True,
    ) -> Any:
        """Invoke a named Muse gateway route, recursively redacting credential keys by default."""
        if method not in ROUTES:
            raise ValueError(f"Unknown Muse route: {method!r}")
        gw = self._get_gateway()
        result = gw.call_json(
            method,
            path_params=path_params,
            body=body,
            query=query,
            timeout=timeout,
        )
        return redact_sensitive(result) if redact else result

    # -- local project bindings --------------------------------------------

    def project_init(
        self,
        directory: str | Path,
        *,
        title: str | None = None,
        session_id: str | None = None,
        force_new: bool = False,
    ) -> dict[str, Any]:
        """Bind a local directory to a Muse thread, creating a new thread when needed."""
        resolved_dir = Path(os.path.expanduser(str(directory))).resolve()
        if not force_new and session_id is None:
            existing = self.projects.entry_for(resolved_dir, exact=True)
            if existing is not None:
                return {"created": False, **existing}

        resolved_title = title or resolved_dir.name
        created = False
        sid = session_id
        if not sid:
            thread = self.thread_create(title=resolved_title)
            raw_sid = thread.get("session_id") or thread.get("id")
            if not raw_sid:
                raise GatewayError(-1, f"session.start did not return session_id: {thread!r}")
            sid = str(raw_sid)
            created = True

        entry = self.projects.bind(resolved_dir, sid, title=resolved_title)
        return {"created": created, **entry}

    def project_resolve(self, directory: str | Path) -> dict[str, Any]:
        """Resolve the bound Muse thread for a local directory (walking parent directories)."""
        resolved_dir = Path(os.path.expanduser(str(directory))).resolve()
        entry = self.projects.entry_for(resolved_dir, exact=False)
        if entry is None:
            return {
                "found": False,
                "path": str(resolved_dir),
                "session_id": None,
            }
        return {"found": True, **entry}

    def project_list(self) -> list[dict[str, Any]]:
        """List all local directory-to-Muse-thread bindings."""
        return self.projects.list()


__all__ = [
    "MuseClient",
    "redact_sensitive",
]
