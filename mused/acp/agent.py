"""Modular permission-gated ACP v1 agent for personal Muse cloud agents."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import inspect
import logging
import mimetypes
import os
import sys
import threading
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import acp
import acp.schema as S

from mused import __version__
from mused.acp.local_fs import ConfinedWorkspaceFS
from mused.acp.mcp_bridge import SessionMcpBridge, ToolCallResult
from mused.acp.permissions import PermissionGate, mcp_scope
from mused.acp.sessions import SessionStore
from mused.acp.slash import (
    apply_validated_patch_with_permission,
    build_available_commands_update,
    handle_slash_command,
    parse_slash_command,
)
from mused.acp.streaming import run_muse_turn
from mused.core.auth import check_cookies_valid, connect_gateway, wake_vm
from mused.core.config import (
    MusedPaths,
    env_int,
    load_config,
    resolve_cookies_path,
    resolve_paths,
)
from mused.core.gateway import AuthError, Gateway, VMUnavailableError
from mused.core.media import (
    NO_WIDGET_INSTRUCTIONS,
    event_text,
    extract_widget_choices,
    format_size,
    is_commentary_payload,
    replace_widget_tokens,
    upload_bytes,
)
from mused.core.usage import fetch_usage
from mused.core.workspace import WorkspaceStateStore, is_patch_filename, is_sensitive_root_dir

log = logging.getLogger("mused.acp.agent")

THOUGHT_LEVELS: tuple[str, ...] = ("minimal", "low", "medium", "high", "xhigh", "max")
_THOUGHT_LEVEL_LABELS: dict[str, str] = {
    "minimal": "Minimal",
    "low": "Low",
    "medium": "Medium",
    "high": "High",
    "xhigh": "Extra High",
    "max": "Max",
}
DEFAULT_MAX_MCP_ROUNDS = 8


def _normalize_thought_level(value: Any) -> str:
    low = str(value or "").strip().lower()
    if low in ("extra-high", "extra_high", "x-high", "x_high"):
        return "xhigh"
    return low


@dataclass
class _SessionState:
    """In-memory runtime state for an attached ACP session."""

    session_id: str
    muse_session_id: str
    cwd: str
    title: str | None = None
    archived: bool = False
    local_fs: ConfinedWorkspaceFS | None = None
    mcp_bridge: SessionMcpBridge | None = None
    sent_context_preamble: bool = False
    pending_skill: tuple[str, str] | None = None
    active_cancel_ev: asyncio.Event | None = None
    last_stream_seq: int = 0


def _iso_timestamp(ts: Any) -> str | None:
    if isinstance(ts, str) and ts.strip():
        return ts.strip()
    if isinstance(ts, (int, float)) and not isinstance(ts, bool):
        try:
            val = float(ts)
            if val > 1e12:
                val /= 1000.0
            return datetime.fromtimestamp(val, tz=timezone.utc).isoformat()
        except (OSError, OverflowError, ValueError):
            return None
    return None


def _detect_prompt_suggestions_capability(client_capabilities: Any) -> bool:
    if client_capabilities is None:
        return False
    session_caps = (
        client_capabilities.get("session")
        if isinstance(client_capabilities, Mapping)
        else getattr(client_capabilities, "session", None)
    )
    if session_caps is None:
        return False
    if isinstance(session_caps, Mapping):
        ps = session_caps.get("prompt_suggestions")
        if ps is None:
            ps = session_caps.get("promptSuggestions")
    else:
        ps = getattr(session_caps, "prompt_suggestions", None)
        if ps is None:
            ps = getattr(session_caps, "promptSuggestions", None)
    return ps is not None and ps is not False


def _is_archived_record(record: Mapping[str, Any]) -> bool:
    if record.get("archived") is True or record.get("is_archived") is True:
        return True
    status = str(record.get("status") or "").strip().lower()
    return status == "archived"


class MuseACPAgent(acp.Agent):
    """Full ACP v1 agent bridging Muse cloud sessions, local FS diffs, and local MCP tools."""

    def __init__(
        self,
        *,
        paths: MusedPaths | None = None,
        gateway_factory: Any = None,
        session_store: SessionStore | None = None,
        workspace_store: WorkspaceStateStore | None = None,
        permissions: PermissionGate | None = None,
        default_mode_id: str | None = None,
        egress_poll_interval: float = 1.0,
        history_poll_interval: float = 0.5,
        turn_timeout: float = 600.0,
        usage_fetcher: Callable[..., dict[str, Any]] | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self.env = env
        self.paths: MusedPaths = paths if paths is not None else resolve_paths(env)
        self.gateway_factory: Any = gateway_factory if gateway_factory is not None else Gateway
        self.session_store: SessionStore = (
            session_store if session_store is not None else SessionStore(self.paths.sessions_file)
        )
        self.workspace_store: WorkspaceStateStore = (
            workspace_store
            if workspace_store is not None
            else WorkspaceStateStore(self.paths.workspaces_file)
        )
        self.permissions: PermissionGate = (
            permissions
            if permissions is not None
            else PermissionGate(default_mode_id=default_mode_id, env=env)
        )
        self.egress_poll_interval = float(egress_poll_interval)
        self.history_poll_interval = float(history_poll_interval)
        self.turn_timeout = float(turn_timeout)
        self._usage_fetcher = usage_fetcher if usage_fetcher is not None else fetch_usage

        self._conn: Any = None
        self._gw: Any = None
        self._gw_lock = threading.Lock()
        self._bg_tasks: set[asyncio.Task[Any]] = set()
        self._sessions: dict[str, _SessionState] = {}
        self.client_capabilities: S.ClientCapabilities | None = None
        self.client_info: S.Implementation | None = None
        self.client_supports_prompt_suggestions: bool = False

        self._cached_model: str = "auto/auto"
        self._cached_available_models: list[str] = ["auto/auto"]
        self._cached_model_meta: dict[str, tuple[str, str | None]] = {
            "auto/auto": ("Auto", "Personal muse.ai cloud agent")
        }
        self._cached_thought_level: str = "medium"

    @property
    def conn(self) -> Any:
        """Return the attached ACP client connection (if connected)."""
        return self._conn

    def on_connect(self, conn: acp.Client) -> None:
        """Store the ACP client RPC handle once connected."""
        self._conn = conn

    def get_session_state(self, session_id: str) -> _SessionState | None:
        """Return active runtime state for ``session_id``."""
        return self._sessions.get(session_id)

    async def emit_text(self, session_id: str, text: str) -> None:
        """Send an ``agent_message_chunk`` text update to the ACP client."""
        if not text or self._conn is None or not hasattr(self._conn, "session_update"):
            return
        await self._conn.session_update(
            session_id=session_id,
            update=S.AgentMessageChunk(
                session_update="agent_message_chunk",
                content=S.TextContentBlock(type="text", text=text),
            ),
        )

    async def emit_thought(self, session_id: str, text: str) -> None:
        """Send an ``agent_thought_chunk`` update to the ACP client."""
        if not text or self._conn is None or not hasattr(self._conn, "session_update"):
            return
        await self._conn.session_update(
            session_id=session_id,
            update=S.AgentThoughtChunk(
                session_update="agent_thought_chunk",
                content=S.TextContentBlock(type="text", text=text),
            ),
        )

    def _schedule_thought(self, session_id: str, text: str, name: str) -> None:
        async def _runner() -> None:
            with contextlib.suppress(Exception):
                await self.emit_thought(session_id, text)

        task = asyncio.create_task(_runner(), name=name)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _emit_available_commands(self, session_id: str) -> None:
        if self._conn is None or not hasattr(self._conn, "session_update"):
            return
        await self._conn.session_update(
            session_id=session_id,
            update=build_available_commands_update(),
        )

    def _schedule_available_commands(self, session_id: str) -> None:
        if self._conn is None or not hasattr(self._conn, "session_update"):
            return

        async def _emit() -> None:
            with contextlib.suppress(Exception):
                await self._emit_available_commands(session_id)

        task = asyncio.create_task(
            _emit(),
            name=f"mused-avail-cmds-{session_id[:8]}",
        )
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    def _effective_config(self) -> dict[str, Any]:
        cfg = load_config(self.paths, env=self.env)
        cookies_path = resolve_cookies_path(self.paths, env=self.env)
        if cookies_path.exists():
            cfg["cookies_file"] = str(cookies_path)
        return cfg

    def ensure_gateway(self, *, on_waking: Callable[[], None] | None = None) -> Any:
        """Return a live Muse gateway connection, connecting (and waking if needed) on demand."""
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
            try:
                self._gw = connect_gateway(
                    cfg,
                    auto_wake=True,
                    on_waking=on_waking,
                    gateway_factory=self.gateway_factory,
                )
            except AuthError as exc:
                raise acp.RequestError.auth_required(
                    {"message": str(exc) or "Not authenticated. Run 'mused login' in your terminal."}
                ) from exc
            except VMUnavailableError as exc:
                raise acp.RequestError.internal_error(
                    {"code": "VM_UNAVAILABLE", "message": str(exc)}
                ) from exc
            return self._gw

    async def acquire_gateway(self, session_id: str | None = None) -> Any:
        """Async wrapper around ``ensure_gateway`` that notifies the session if the VM is waking."""
        loop = asyncio.get_running_loop()

        def _on_waking() -> None:
            if session_id and self._conn is not None and not loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(
                        self._schedule_thought,
                        session_id,
                        "Muse fall asleep, waking it up now\n",
                        f"mused-wake-notice-{session_id[:8]}",
                    )

        return await asyncio.to_thread(self.ensure_gateway, on_waking=_on_waking)

    def close_gateway(self) -> None:
        """Thread-safely detach and close any cached Muse gateway connection."""
        with self._gw_lock:
            gw = self._gw
            self._gw = None
        if gw is not None:
            with contextlib.suppress(Exception):
                gw.close()

    def fetch_usage_data(self) -> dict[str, Any]:
        """Fetch live Muse subscription/quota usage without waking the VM."""
        cfg = self._effective_config()
        return self._usage_fetcher(cfg, paths=self.paths)

    def wake_muse_vm(self) -> dict[str, Any]:
        """Wake the user's Muse VM and wait until ready."""
        cfg = self._effective_config()
        return wake_vm(cfg, wait_ready=True, gateway_factory=self.gateway_factory)

    async def aclose(self) -> None:
        """Cancel active turns, close all MCP bridges, and close the Muse gateway cleanly."""
        bg_tasks = list(self._bg_tasks)
        self._bg_tasks.clear()
        for task in bg_tasks:
            if not task.done():
                task.cancel()
        if bg_tasks:
            await asyncio.gather(*bg_tasks, return_exceptions=True)

        for sess in list(self._sessions.values()):
            if sess.active_cancel_ev is not None:
                sess.active_cancel_ev.set()
            if sess.mcp_bridge is not None:
                with contextlib.suppress(Exception):
                    await sess.mcp_bridge.close()
        self._sessions.clear()
        self.close_gateway()

    # ------------------------------------------------------------------
    # ACP v1 Initialize & Auth
    # ------------------------------------------------------------------

    async def initialize(
        self,
        protocol_version: int,
        client_capabilities: S.ClientCapabilities | None = None,
        client_info: S.Implementation | None = None,
        **kwargs: Any,
    ) -> S.InitializeResponse:
        del kwargs
        self.client_capabilities = client_capabilities
        self.client_info = client_info
        self.client_supports_prompt_suggestions = _detect_prompt_suggestions_capability(
            client_capabilities
        )

        return S.InitializeResponse(
            protocol_version=min(int(protocol_version), acp.PROTOCOL_VERSION)
            if protocol_version
            else acp.PROTOCOL_VERSION,
            agent_info=S.Implementation(
                name="mused",
                title="Muse ACP Agent",
                version=__version__,
            ),
            agent_capabilities=S.AgentCapabilities(
                load_session=True,
                prompt_capabilities=S.PromptCapabilities(
                    image=True,
                    audio=True,
                    embedded_context=True,
                ),
                mcp_capabilities=S.McpCapabilities(http=True, sse=True),
                session_capabilities=S.SessionCapabilities(
                    list=S.SessionListCapabilities(),
                    resume=S.SessionResumeCapabilities(),
                    close=S.SessionCloseCapabilities(),
                    delete=S.SessionDeleteCapabilities(),
                    archive=S.SessionArchiveCapabilities(),
                    title=S.SessionTitleCapabilities(),
                ),
                auth=S.AgentAuthCapabilities(status=S.AuthStatusCapabilities()),
            ),
            auth_methods=[
                S.TerminalAuthMethod(
                    id="mused-login",
                    name="mused login",
                    description="Run mused login to sign in to Muse",
                    args=["--login"],
                    type="terminal",
                )
            ],
        )

    async def authenticate(
        self,
        method_id: str,
        **kwargs: Any,
    ) -> S.AuthenticateResponse:
        del method_id, kwargs
        cfg = self._effective_config()
        ok, err = await asyncio.to_thread(check_cookies_valid, cfg, paths=self.paths)
        if not ok:
            raise acp.RequestError.auth_required(
                {"message": err or "Not authenticated. Run 'mused login' in your terminal."}
            )
        return S.AuthenticateResponse()

    async def auth_status(self, **kwargs: Any) -> S.AuthStatusResponse:
        del kwargs
        cfg = self._effective_config()
        ok, _err = await asyncio.to_thread(check_cookies_valid, cfg, paths=self.paths)
        if ok:
            vm_id = str(cfg.get("vm_id") or "")
            label = f"Muse ({vm_id})" if vm_id else "Muse"
            return S.AuthStatusResponse(
                state="authenticated",
                accounts=[S.AuthAccount(label=label, active=True)],
            )
        return S.AuthStatusResponse(state="unauthenticated")

    # ------------------------------------------------------------------
    # Dynamic configOptions (Model + Reasoning Effort)
    # ------------------------------------------------------------------

    async def _refresh_model_config(self) -> None:
        try:
            gw = await asyncio.to_thread(self.ensure_gateway)
        except Exception:  # noqa: BLE001
            return

        # 1. Fetch available/selected models from GET /model (`model.get`).
        try:
            raw = await asyncio.to_thread(gw.call_json, "model.get")
        except Exception:  # noqa: BLE001
            raw = None

        if isinstance(raw, Mapping):
            model = raw.get("selected_model") or raw.get("model") or raw.get("default_model")
            if isinstance(model, str) and model.strip():
                self._cached_model = model.strip()

            thought_fallback = raw.get("thought_level") or raw.get("reasoning_effort")
            if isinstance(thought_fallback, str) and thought_fallback.strip():
                norm_fb = _normalize_thought_level(thought_fallback)
                if norm_fb in THOUGHT_LEVELS:
                    self._cached_thought_level = norm_fb

            raw_models = raw.get("available_models") or raw.get("models")
            models: list[str] = []
            meta: dict[str, tuple[str, str | None]] = {}
            if isinstance(raw_models, list):
                for item in raw_models:
                    if isinstance(item, str) and item.strip():
                        mid = item.strip()
                        models.append(mid)
                        meta[mid] = (mid, None)
                    elif isinstance(item, Mapping):
                        mid = item.get("id") or item.get("value") or item.get("name")
                        if isinstance(mid, str) and mid.strip():
                            mid_s = mid.strip()
                            models.append(mid_s)
                            dname = str(item.get("display_name") or item.get("model") or item.get("name") or mid_s)
                            ctx = item.get("context_window_tokens")
                            desc = (
                                f"Context window: {int(ctx):,} tokens"
                                if isinstance(ctx, (int, float)) and not isinstance(ctx, bool) and ctx > 0
                                else "Personal muse.ai model"
                            )
                            meta[mid_s] = (dname, desc)
            if self._cached_model and self._cached_model not in models:
                models.insert(0, self._cached_model)
                disp = raw.get("display_name")
                meta.setdefault(
                    self._cached_model,
                    (
                        str(disp).strip() if isinstance(disp, str) and disp.strip() else self._cached_model,
                        "Personal muse.ai cloud agent",
                    ),
                )
            if models:
                self._cached_available_models = models
                self._cached_model_meta.update(meta)

        # 2. Fetch live reasoning effort from GET /config (`config.get`).
        try:
            cfg_data = await asyncio.to_thread(gw.call_json, "config.get")
        except Exception:  # noqa: BLE001
            cfg_data = None

        if isinstance(cfg_data, Mapping):
            llm = cfg_data.get("llm")
            reasoning = llm.get("reasoning") if isinstance(llm, Mapping) else None
            root_agent = reasoning.get("root_agent") if isinstance(reasoning, Mapping) else None
            raw_eff = root_agent.get("effort") if isinstance(root_agent, Mapping) else None
            if isinstance(raw_eff, str) and raw_eff.strip():
                norm_eff = _normalize_thought_level(raw_eff)
                if norm_eff in THOUGHT_LEVELS:
                    self._cached_thought_level = norm_eff

    async def _build_config_options(self) -> list[S.SessionConfigOptionSelect]:
        await self._refresh_model_config()
        model_opts = []
        for m in self._cached_available_models:
            name, desc = self._cached_model_meta.get(m, (m, None))
            model_opts.append(S.SessionConfigSelectOption(value=m, name=name, description=desc))
        thought_levels = list(THOUGHT_LEVELS)
        if self._cached_thought_level not in thought_levels:
            thought_levels.append(self._cached_thought_level)
        thought_opts = [
            S.SessionConfigSelectOption(
                value=lvl,
                name=_THOUGHT_LEVEL_LABELS.get(lvl, lvl.capitalize()),
            )
            for lvl in thought_levels
        ]
        return [
            S.SessionConfigOptionSelect(
                id="model",
                name="Model",
                description="Active Muse language model",
                category="model",
                type="select",
                current_value=self._cached_model,
                options=model_opts,
            ),
            S.SessionConfigOptionSelect(
                id="thought_level",
                name="Reasoning Effort",
                description="Muse reasoning / thought level",
                category="thought_level",
                type="select",
                current_value=self._cached_thought_level,
                options=thought_opts,
            ),
        ]

    async def set_config_option(
        self,
        config_id: str,
        session_id: str,
        value: str | bool,
        **kwargs: Any,
    ) -> S.SetSessionConfigOptionResponse:
        del kwargs
        cid = str(config_id or "").strip()
        val_str = str(value).strip()

        if cid == "mode":
            await self.set_session_mode(session_id=session_id, mode_id=val_str)
            opts = await self._build_config_options()
            return S.SetSessionConfigOptionResponse(config_options=opts)

        if cid == "model":
            if not val_str:
                raise acp.RequestError.invalid_params({"message": "model value must be non-empty"})
            gw = await asyncio.to_thread(self.ensure_gateway)
            await asyncio.to_thread(gw.call_json, "model.set", None, {"model": val_str})
            self._cached_model = val_str
            if val_str not in self._cached_available_models:
                self._cached_available_models.append(val_str)
        elif cid == "thought_level":
            low = _normalize_thought_level(val_str)
            if low not in THOUGHT_LEVELS:
                raise acp.RequestError.invalid_params(
                    {"message": f"Invalid thought_level {value!r}; expected one of {', '.join(THOUGHT_LEVELS)}"}
                )
            gw = await asyncio.to_thread(self.ensure_gateway)
            await asyncio.to_thread(
                gw.call_json,
                "config.update",
                None,
                {"llm": {"reasoning": {"root_agent": {"effort": low}, "subagent": {"effort": low}}}},
            )
            self._cached_thought_level = low
        else:
            raise acp.RequestError.invalid_params({"message": f"Unknown config option: {config_id!r}"})

        opts = await self._build_config_options()
        if self._conn is not None and hasattr(self._conn, "session_update"):
            await self._conn.session_update(
                session_id=session_id,
                update=S.ConfigOptionUpdate(
                    session_update="config_option_update",
                    config_options=opts,
                ),
            )
        return S.SetSessionConfigOptionResponse(config_options=opts)

    # ------------------------------------------------------------------
    # Session Lifecycle
    # ------------------------------------------------------------------

    async def _attach_session(
        self,
        *,
        session_id: str,
        muse_session_id: str,
        cwd: str,
        mcp_servers: Sequence[Any] | None = None,
        title: str | None = None,
        archived: bool = False,
    ) -> _SessionState:
        prev = self._sessions.get(session_id)
        if prev is not None and prev.mcp_bridge is not None:
            with contextlib.suppress(Exception):
                await prev.mcp_bridge.close()

        resolved_cwd = str(Path(os.path.expanduser(cwd)).resolve()) if cwd else os.getcwd()
        local_fs: ConfinedWorkspaceFS | None = None
        if Path(resolved_cwd).is_dir():
            if is_sensitive_root_dir(resolved_cwd):
                log.warning(
                    "Session cwd %s is a filesystem root, the home directory, or a sensitive "
                    "home subdirectory; local workspace tools are disabled for this session.",
                    resolved_cwd,
                )
            else:
                local_fs = ConfinedWorkspaceFS(
                    session_id=session_id,
                    cwd=resolved_cwd,
                    conn=self._conn,
                    client_caps=self.client_capabilities,
                    permissions=self.permissions,
                    workspace_store=self.workspace_store,
                )

        bridge = SessionMcpBridge(
            mcp_servers or (),
            local_fs=local_fs,
            env=self.env,
        )
        await bridge.discover()

        state = _SessionState(
            session_id=session_id,
            muse_session_id=muse_session_id,
            cwd=resolved_cwd,
            title=title,
            archived=archived,
            local_fs=local_fs,
            mcp_bridge=bridge,
        )
        self._sessions[session_id] = state
        self.session_store.upsert(
            session_id,
            muse_session_id=muse_session_id,
            cwd=resolved_cwd,
            title=title,
            archived=archived,
            mode=self.permissions.get_mode(session_id),
        )
        return state

    async def _apply_initial_config_options(
        self,
        session_id: str,
        config_options: Sequence[Any] | None,
    ) -> None:
        if not config_options:
            return
        for item in config_options:
            cid = item.get("id") if isinstance(item, Mapping) else getattr(item, "id", None)
            val = item.get("value") if isinstance(item, Mapping) else getattr(item, "value", None)
            if cid and val is not None:
                with contextlib.suppress(Exception):
                    await self.set_config_option(config_id=str(cid), session_id=session_id, value=val)

    async def new_session(
        self,
        cwd: str,
        additional_directories: list[str] | None = None,
        mcp_servers: list[Any] | None = None,
        system_prompt: Any = None,
        config_options: list[Any] | None = None,
        **kwargs: Any,
    ) -> S.NewSessionResponse:
        del additional_directories, system_prompt, kwargs
        gw = await asyncio.to_thread(self.ensure_gateway)
        res = await asyncio.to_thread(
            gw.call_json,
            "session.start",
            None,
            {"method": "/api/session/start", "params": {"origin": "fresh", "lifecycle": "persistent"}},
        )
        nested = res.get("session") if isinstance(res, Mapping) and isinstance(res.get("session"), Mapping) else {}
        muse_sid = str(
            nested.get("session_id")
            or (res.get("session_id") if isinstance(res, Mapping) else "")
            or uuid.uuid4().hex
        )
        title = nested.get("title") or (res.get("title") if isinstance(res, Mapping) else None)

        await self._attach_session(
            session_id=muse_sid,
            muse_session_id=muse_sid,
            cwd=cwd,
            mcp_servers=mcp_servers,
            title=str(title) if isinstance(title, str) else None,
        )
        await self._apply_initial_config_options(muse_sid, config_options)
        opts = await self._build_config_options()
        self._schedule_available_commands(muse_sid)

        return S.NewSessionResponse(
            session_id=muse_sid,
            modes=self.permissions.mode_state(muse_sid),
            config_options=opts,
        )

    async def list_sessions(
        self,
        cwd: str | None = None,
        cursor: str | None = None,
        archived: str | None = None,
        **kwargs: Any,
    ) -> S.ListSessionsResponse:
        del cursor, kwargs
        archived_filter = (archived or "exclude").strip().lower()
        stored = self.session_store.all()
        remote_items: list[dict[str, Any]] = []
        try:
            gw = await asyncio.to_thread(self.ensure_gateway)
            raw = await asyncio.to_thread(gw.call_json, "sessions.list")
            if isinstance(raw, list):
                remote_items = [x for x in raw if isinstance(x, dict)]
            elif isinstance(raw, Mapping):
                for key in ("sessions", "items", "threads"):
                    val = raw.get(key)
                    if isinstance(val, list):
                        remote_items = [x for x in val if isinstance(x, dict)]
                        break
        except Exception:  # noqa: BLE001
            remote_items = list(stored.values())

        target_cwd = os.path.normcase(str(Path(os.path.expanduser(cwd)).resolve())) if cwd else None
        results: list[S.SessionInfo] = []
        for item in remote_items:
            sid = str(item.get("session_id") or item.get("id") or "").strip()
            if not sid:
                continue
            local_meta = stored.get(sid) or self.session_store.find_by_muse_session(sid) or {}
            is_arch = _is_archived_record(item)
            if archived_filter == "exclude" and is_arch:
                continue
            if archived_filter == "only" and not is_arch:
                continue

            item_cwd = str(local_meta.get("cwd") or item.get("cwd") or os.getcwd())
            if target_cwd is not None:
                norm_item_cwd = os.path.normcase(str(Path(os.path.expanduser(item_cwd)).resolve()))
                if norm_item_cwd != target_cwd:
                    continue

            title = item.get("title") or local_meta.get("title")
            updated_at = _iso_timestamp(item.get("updated_at") or local_meta.get("updated_at"))
            results.append(
                S.SessionInfo(
                    session_id=sid,
                    cwd=item_cwd,
                    title=str(title) if isinstance(title, str) else None,
                    updated_at=updated_at,
                    archived=is_arch,
                )
            )
        return S.ListSessionsResponse(sessions=results)

    async def _replay_history(self, session_id: str, muse_session_id: str) -> None:
        if self._conn is None or not hasattr(self._conn, "session_update"):
            return
        try:
            gw = await asyncio.to_thread(self.ensure_gateway)
            raw = await asyncio.to_thread(
                gw.call_json,
                "chat.history",
                None,
                None,
                {"session_id": muse_session_id, "limit": 50},
            )
        except Exception:  # noqa: BLE001
            return

        events = (
            raw.get("chat_events") or raw.get("events") or []
            if isinstance(raw, Mapping)
            else (raw if isinstance(raw, list) else [])
        )
        ordered = sorted(
            (e for e in events if isinstance(e, Mapping)),
            key=lambda item: item.get("seq", 0) or 0,
        )
        choices_map: dict[str, list[str]] = {}
        for ev in ordered:
            choices_map.update(extract_widget_choices(ev.get("payload")))

        for ev in ordered:
            ev_name = str(ev.get("event_name") or "")
            payload = ev.get("payload") if isinstance(ev.get("payload"), Mapping) else {}
            txt = event_text(dict(ev))
            if not txt:
                continue
            if ev_name == "message.user":
                await self._conn.session_update(
                    session_id=session_id,
                    update=S.UserMessageChunk(
                        session_update="user_message_chunk",
                        content=S.TextContentBlock(type="text", text=txt),
                    ),
                )
            elif ev_name == "message.assistant":
                if is_commentary_payload(dict(payload)):
                    await self._conn.session_update(
                        session_id=session_id,
                        update=S.AgentThoughtChunk(
                            session_update="agent_thought_chunk",
                            content=S.TextContentBlock(type="text", text=txt),
                        ),
                    )
                else:
                    rendered = replace_widget_tokens(
                        txt,
                        choices_map,
                        strip_when_native=self.client_supports_prompt_suggestions,
                    )
                    if rendered:
                        await self._conn.session_update(
                            session_id=session_id,
                            update=S.AgentMessageChunk(
                                session_update="agent_message_chunk",
                                content=S.TextContentBlock(type="text", text=rendered),
                            ),
                        )

    async def load_session(
        self,
        cwd: str,
        session_id: str,
        mcp_servers: list[Any] | None = None,
        additional_directories: list[str] | None = None,
        system_prompt: Any = None,
        config_options: list[Any] | None = None,
        **kwargs: Any,
    ) -> S.LoadSessionResponse:
        del additional_directories, system_prompt, kwargs
        stored = self.session_store.get(session_id) or {}
        muse_sid = str(stored.get("muse_session_id") or session_id)
        if stored.get("mode"):
            with contextlib.suppress(ValueError):
                self.permissions.set_mode(session_id, str(stored["mode"]))

        await self._attach_session(
            session_id=session_id,
            muse_session_id=muse_sid,
            cwd=cwd,
            mcp_servers=mcp_servers,
            title=stored.get("title"),
            archived=bool(stored.get("archived", False)),
        )
        await self._apply_initial_config_options(session_id, config_options)
        await self._replay_history(session_id, muse_sid)
        await self._emit_available_commands(session_id)
        opts = await self._build_config_options()

        return S.LoadSessionResponse(
            modes=self.permissions.mode_state(session_id),
            config_options=opts,
        )

    async def resume_session(
        self,
        session_id: str,
        cwd: str,
        additional_directories: list[str] | None = None,
        mcp_servers: list[Any] | None = None,
        system_prompt: Any = None,
        config_options: list[Any] | None = None,
        **kwargs: Any,
    ) -> S.ResumeSessionResponse:
        del additional_directories, system_prompt, kwargs
        stored = self.session_store.get(session_id) or {}
        muse_sid = str(stored.get("muse_session_id") or session_id)
        if stored.get("mode"):
            with contextlib.suppress(ValueError):
                self.permissions.set_mode(session_id, str(stored["mode"]))

        await self._attach_session(
            session_id=session_id,
            muse_session_id=muse_sid,
            cwd=cwd,
            mcp_servers=mcp_servers,
            title=stored.get("title"),
            archived=bool(stored.get("archived", False)),
        )
        await self._apply_initial_config_options(session_id, config_options)
        await self._emit_available_commands(session_id)
        opts = await self._build_config_options()

        return S.ResumeSessionResponse(
            modes=self.permissions.mode_state(session_id),
            config_options=opts,
        )

    async def close_session(
        self,
        session_id: str,
        **kwargs: Any,
    ) -> S.CloseSessionResponse:
        del kwargs
        sess = self._sessions.pop(session_id, None)
        if sess is not None:
            if sess.active_cancel_ev is not None:
                sess.active_cancel_ev.set()
            if sess.mcp_bridge is not None:
                with contextlib.suppress(Exception):
                    await sess.mcp_bridge.close()
        self.permissions.clear_session(session_id)
        return S.CloseSessionResponse()

    async def delete_session(
        self,
        session_id: str,
        **kwargs: Any,
    ) -> S.DeleteSessionResponse:
        del kwargs
        stored = self.session_store.get(session_id) or {}
        sess = self._sessions.get(session_id)
        muse_sid = sess.muse_session_id if sess is not None else str(stored.get("muse_session_id") or session_id)

        gw = await asyncio.to_thread(self.ensure_gateway)
        await asyncio.to_thread(
            gw.call_json,
            "session.delete",
            None,
            {"method": "/api/session/delete", "session_id": muse_sid},
        )
        await self.close_session(session_id)
        self.session_store.remove(session_id)
        return S.DeleteSessionResponse()

    async def archive_session(
        self,
        session_id: str,
        **kwargs: Any,
    ) -> S.ArchiveSessionResponse:
        del kwargs
        stored = self.session_store.get(session_id) or {}
        sess = self._sessions.get(session_id)
        muse_sid = sess.muse_session_id if sess is not None else str(stored.get("muse_session_id") or session_id)

        gw = await asyncio.to_thread(self.ensure_gateway)
        await asyncio.to_thread(
            gw.call_json,
            "session.archive",
            None,
            {"method": "/api/session/archive", "session_id": muse_sid},
        )
        if sess is not None:
            sess.archived = True
        self.session_store.upsert(session_id, muse_session_id=muse_sid, archived=True)
        return S.ArchiveSessionResponse()

    async def unarchive_session(
        self,
        session_id: str,
        **kwargs: Any,
    ) -> S.UnarchiveSessionResponse:
        del kwargs
        stored = self.session_store.get(session_id) or {}
        sess = self._sessions.get(session_id)
        muse_sid = sess.muse_session_id if sess is not None else str(stored.get("muse_session_id") or session_id)

        gw = await asyncio.to_thread(self.ensure_gateway)
        await asyncio.to_thread(
            gw.call_json,
            "session.unarchive",
            None,
            {"method": "/api/session/unarchive", "session_id": muse_sid},
        )
        if sess is not None:
            sess.archived = False
        self.session_store.upsert(session_id, muse_session_id=muse_sid, archived=False)
        return S.UnarchiveSessionResponse()

    async def set_session_title(
        self,
        session_id: str,
        title: str,
        **kwargs: Any,
    ) -> S.SetSessionTitleResponse:
        del kwargs
        clean_title = str(title or "").strip()
        if not clean_title:
            raise acp.RequestError.invalid_params({"message": "title must be non-empty"})

        stored = self.session_store.get(session_id) or {}
        sess = self._sessions.get(session_id)
        muse_sid = sess.muse_session_id if sess is not None else str(stored.get("muse_session_id") or session_id)

        gw = await asyncio.to_thread(self.ensure_gateway)
        await asyncio.to_thread(
            gw.call_json,
            "session.rename",
            None,
            {"session_id": muse_sid, "title": clean_title},
        )
        if sess is not None:
            sess.title = clean_title
        self.session_store.upsert(session_id, muse_session_id=muse_sid, title=clean_title)
        if self._conn is not None and hasattr(self._conn, "session_update"):
            await self._conn.session_update(
                session_id=session_id,
                update=S.SessionInfoUpdate(
                    session_update="session_info_update",
                    title=clean_title,
                ),
            )
        return S.SetSessionTitleResponse(title=clean_title)

    async def set_session_mode(
        self,
        session_id: str,
        mode_id: str,
        **kwargs: Any,
    ) -> S.SetSessionModeResponse:
        del kwargs
        try:
            self.permissions.set_mode(session_id, mode_id)
        except ValueError as exc:
            raise acp.RequestError.invalid_params({"message": str(exc)}) from exc

        stored = self.session_store.get(session_id)
        if stored is not None or session_id in self._sessions:
            self.session_store.upsert(session_id, mode=mode_id)

        if self._conn is not None and hasattr(self._conn, "session_update"):
            await self._conn.session_update(
                session_id=session_id,
                update=S.CurrentModeUpdate(
                    session_update="current_mode_update",
                    current_mode_id=mode_id,
                ),
            )
        return S.SetSessionModeResponse()

    # ------------------------------------------------------------------
    # Prompt Content Extraction & Tool Execution Loop
    # ------------------------------------------------------------------

    async def _extract_prompt_message(
        self,
        gw: Any,
        prompt: Sequence[Any],
    ) -> str:
        parts: list[str] = []
        for block in prompt:
            if isinstance(block, S.TextContentBlock):
                if block.text:
                    parts.append(block.text)
            elif isinstance(block, S.ImageContentBlock):
                raw = base64.b64decode(block.data)
                ext = mimetypes.guess_extension(block.mime_type) or ".png"
                info = await asyncio.to_thread(upload_bytes, gw, raw, f"image{ext}")
                parts.append(f"[Attached image: {info['remote_path']}]")
            elif isinstance(block, S.AudioContentBlock):
                raw = base64.b64decode(block.data)
                ext = mimetypes.guess_extension(block.mime_type) or ".wav"
                info = await asyncio.to_thread(upload_bytes, gw, raw, f"audio{ext}")
                parts.append(f"[Attached audio: {info['remote_path']}]")
            elif isinstance(block, S.EmbeddedResourceContentBlock):
                res = block.resource
                if isinstance(res, S.TextResourceContents):
                    parts.append(f"[Resource: {res.uri}]\n{res.text}")
                elif isinstance(res, S.BlobResourceContents):
                    raw = base64.b64decode(res.blob)
                    name = Path(res.uri).name or "resource.bin"
                    info = await asyncio.to_thread(upload_bytes, gw, raw, name)
                    parts.append(f"[Attached file: {info['remote_path']}]")
            elif isinstance(block, S.ResourceContentBlock):
                parts.append(f"[Resource link: {block.name} ({block.uri})]")
        return "\n\n".join(p for p in parts if p)

    async def _execute_bridged_tool_calls(
        self,
        sess: _SessionState,
        tool_calls: Sequence[Mapping[str, Any]],
        *,
        cancel_ev: asyncio.Event,
    ) -> str:
        bridge = sess.mcp_bridge
        assert bridge is not None
        rendered_results: list[str] = []

        for call in tool_calls:
            if cancel_ev.is_set():
                break
            raw_srv = str(call.get("server") or "")
            raw_tool = str(call.get("tool") or "")
            args = call.get("arguments") if isinstance(call.get("arguments"), Mapping) else {}
            srv, short_tool = bridge.resolve_call_target(raw_srv, raw_tool)
            tc_id = f"mcp-{uuid.uuid4().hex[:10]}"
            is_ws = bridge.is_workspace_call(srv, short_tool)

            if is_ws:
                is_edit = short_tool in ("edit_file", "write_file", "workspace.edit_file", "workspace.write_file")
                kind: S.ToolKind = "edit" if is_edit else "read"
                title = f"workspace.{short_tool}"
                if self._conn is not None and hasattr(self._conn, "session_update"):
                    await self._conn.session_update(
                        session_id=sess.session_id,
                        update=S.ToolCallStart(
                            session_update="tool_call",
                            tool_call_id=tc_id,
                            title=title,
                            kind=kind,
                            status="in_progress",
                            raw_input=dict(args),
                        ),
                    )
                result = await bridge.call_tool(
                    srv,
                    short_tool,
                    args,
                    tool_call_id=tc_id,
                    cancel_ev=cancel_ev,
                )
            else:
                qualified = f"{srv}.{short_tool}" if srv else short_tool
                title = f"Run MCP tool {qualified}"
                if self._conn is not None and hasattr(self._conn, "session_update"):
                    await self._conn.session_update(
                        session_id=sess.session_id,
                        update=S.ToolCallStart(
                            session_update="tool_call",
                            tool_call_id=tc_id,
                            title=title,
                            kind="execute",
                            status="in_progress",
                            raw_input=dict(args),
                        ),
                    )
                decision = await self.permissions.check(
                    sess.session_id,
                    "mcp_tool",
                    conn=self._conn,
                    title=title,
                    scope=mcp_scope(srv, short_tool) if srv else None,
                    kind="execute",
                    tool_call_id=tc_id,
                    raw_input=dict(args),
                    cancel_ev=cancel_ev,
                )
                if not decision.allowed:
                    reason = "cancelled" if decision.cancelled else "denied"
                    result = ToolCallResult(
                        server=srv,
                        tool=short_tool,
                        text=f"Permission {reason} for MCP tool {qualified}.",
                        is_error=True,
                    )
                else:
                    result = await bridge.call_tool(
                        srv,
                        short_tool,
                        args,
                        tool_call_id=tc_id,
                        cancel_ev=cancel_ev,
                    )

            content_items: list[Any] = []
            if result.diff_content is not None:
                content_items.append(result.diff_content)
            elif result.text:
                content_items.append(
                    S.ContentToolCallContent(
                        type="content",
                        content=S.TextContentBlock(type="text", text=result.text),
                    )
                )

            if self._conn is not None and hasattr(self._conn, "session_update"):
                await self._conn.session_update(
                    session_id=sess.session_id,
                    update=S.ToolCallProgress(
                        session_update="tool_call_update",
                        tool_call_id=tc_id,
                        status="failed" if result.is_error else "completed",
                        content=content_items or None,
                        raw_output=result.text,
                    ),
                )

            status_tag = "ERROR" if result.is_error else "OK"
            rendered_results.append(
                f"### `{result.qualified_name}` ({status_tag})\n{result.text}"
            )

        return "[Local MCP Tool Results]\n\n" + "\n\n".join(rendered_results)

    async def _handle_returned_resources(
        self,
        sess: _SessionState,
        resources: Sequence[Mapping[str, Any]],
        *,
        cancel_ev: asyncio.Event,
    ) -> None:
        cwd_path = Path(sess.cwd) if sess.cwd and not is_sensitive_root_dir(sess.cwd) else None
        attachment_lines: list[str] = []
        for res in resources:
            if cancel_ev.is_set():
                return
            if not res.get("downloaded") or not res.get("local_path"):
                remote_path = res.get("remote_path")
                if remote_path:
                    name = str(res.get("name") or Path(str(remote_path)).name)
                    reason = str(res.get("skipped") or res.get("error") or "not downloaded")
                    attachment_lines.append(f"- `{name}` (`{remote_path}`) — {reason}")
                continue

            local_path = Path(str(res["local_path"])).resolve()
            name = str(res.get("name") or local_path.name)
            if is_patch_filename(name) and cwd_path is not None:
                try:
                    patch_text = local_path.read_text(encoding="utf-8", errors="replace")
                except OSError:
                    continue
                _ok, msg = await apply_validated_patch_with_permission(
                    self,
                    sess.session_id,
                    cwd_path,
                    patch_text,
                    label=name,
                    local_patch_path=local_path,
                    cancel_ev=cancel_ev,
                )
                await self.emit_text(sess.session_id, f"\n\n{msg}")
                continue

            mime = str(res.get("mime_type") or "").strip().lower()
            kind = str(res.get("kind") or "file").strip().lower()
            width = res.get("width")
            height = res.get("height")
            size_val = res.get("size_bytes")
            meta_parts: list[str] = []
            if mime:
                meta_parts.append(mime)
            if isinstance(width, int) and isinstance(height, int) and width > 0 and height > 0:
                meta_parts.append(f"{width}x{height}")
            if isinstance(size_val, int) and size_val >= 0:
                meta_parts.append(format_size(size_val))
            meta_suffix = f" ({', '.join(meta_parts)})" if meta_parts else ""
            path_str = local_path.as_posix() if os.name == "nt" else str(local_path)
            if kind in ("image", "video", "audio") or mime.startswith(("image/", "video/", "audio/")):
                attachment_lines.append(f"\n![{name}]({path_str})")
            attachment_lines.append(f"- [{name}]({path_str}){meta_suffix}")

        if attachment_lines:
            await self.emit_text(
                sess.session_id,
                "\n\n**Attachments:**\n" + "\n".join(attachment_lines),
            )

    async def prompt(
        self,
        session_id: str,
        prompt: list[Any],
        **kwargs: Any,
    ) -> S.PromptResponse:
        del kwargs
        sess = self._sessions.get(session_id)
        if sess is None:
            stored = self.session_store.get(session_id) or {}
            sess = await self._attach_session(
                session_id=session_id,
                muse_session_id=str(stored.get("muse_session_id") or session_id),
                cwd=str(stored.get("cwd") or os.getcwd()),
                title=stored.get("title"),
            )

        cancel_ev = asyncio.Event()
        sess.active_cancel_ev = cancel_ev

        try:
            # Fast-path text extraction for slash commands before touching media uploads.
            plain_text_only = (
                len(prompt) == 1 and isinstance(prompt[0], S.TextContentBlock)
            )
            if plain_text_only:
                parsed_cmd = parse_slash_command(prompt[0].text)
                if parsed_cmd is not None:
                    cmd_name, cmd_args = parsed_cmd
                    handled, rewritten = await handle_slash_command(
                        self,
                        session_id,
                        cmd_name,
                        cmd_args,
                        cancel_ev=cancel_ev,
                    )
                    if handled:
                        return S.PromptResponse(
                            stop_reason="cancelled" if cancel_ev.is_set() else "end_turn"
                        )
                    user_message = rewritten or ""
                else:
                    user_message = prompt[0].text
            else:
                gw_for_upload = await self.acquire_gateway(session_id=session_id)
                user_message = await self._extract_prompt_message(gw_for_upload, prompt)

            if sess.pending_skill is not None:
                sk_name, sk_text = sess.pending_skill
                sess.pending_skill = None
                user_message = f"[Skill: {sk_name}]\n{sk_text.strip()}\n\n{user_message}"

            # Build first-turn context preamble (local MCP tools + plain-text choice prevention when needed).
            if not sess.sent_context_preamble:
                preamble_parts: list[str] = []
                if sess.mcp_bridge is not None and sess.mcp_bridge.has_tools:
                    ctx_block = sess.mcp_bridge.build_prompt_context()
                    if ctx_block:
                        preamble_parts.append(ctx_block)
                if not self.client_supports_prompt_suggestions:
                    preamble_parts.append(NO_WIDGET_INSTRUCTIONS)
                if preamble_parts:
                    user_message = "\n\n".join(preamble_parts) + "\n\n" + user_message
                sess.sent_context_preamble = True

            gw = await self.acquire_gateway(session_id=session_id)
            max_rounds = max(0, env_int("MUSED_MAX_MCP_ROUNDS", DEFAULT_MAX_MCP_ROUNDS, env=self.env))
            outbound = user_message

            for round_idx in range(max_rounds + 1):
                if cancel_ev.is_set():
                    return S.PromptResponse(stop_reason="cancelled")

                turn = await run_muse_turn(
                    gw=gw,
                    conn=self._conn,
                    acp_session_id=session_id,
                    muse_session_id=sess.muse_session_id,
                    message=outbound,
                    permissions=self.permissions,
                    cancel_ev=cancel_ev,
                    client_supports_prompt_suggestions=self.client_supports_prompt_suggestions,
                    download_dir=self.paths.download_dir,
                    egress_poll_interval=self.egress_poll_interval,
                    history_poll_interval=self.history_poll_interval,
                    turn_timeout=self.turn_timeout,
                    after_stream_seq=sess.last_stream_seq,
                )
                sess.last_stream_seq = max(sess.last_stream_seq, turn.last_stream_seq)

                if turn.cancelled or cancel_ev.is_set():
                    return S.PromptResponse(stop_reason="cancelled")

                if turn.resources:
                    await self._handle_returned_resources(sess, turn.resources, cancel_ev=cancel_ev)

                if not turn.tool_calls or sess.mcp_bridge is None:
                    break

                if round_idx >= max_rounds:
                    await self.emit_text(
                        session_id,
                        f"\n\n[Reached maximum local MCP tool rounds ({max_rounds}).]",
                    )
                    break

                outbound = await self._execute_bridged_tool_calls(
                    sess,
                    turn.tool_calls,
                    cancel_ev=cancel_ev,
                )

            return S.PromptResponse(
                stop_reason="cancelled" if cancel_ev.is_set() else "end_turn"
            )
        finally:
            if sess.active_cancel_ev is cancel_ev:
                sess.active_cancel_ev = None

    async def cancel(self, session_id: str, **kwargs: Any) -> None:
        del kwargs
        sess = self._sessions.get(session_id)
        muse_sid = session_id
        if sess is not None:
            muse_sid = sess.muse_session_id
            if sess.active_cancel_ev is not None:
                sess.active_cancel_ev.set()
        else:
            stored = self.session_store.get(session_id)
            if stored and stored.get("muse_session_id"):
                muse_sid = str(stored["muse_session_id"])

        with self._gw_lock:
            gw = self._gw
        if gw is not None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    gw.call_json,
                    "chat.cancel",
                    None,
                    {"session_id": muse_sid},
                )


def run_acp_stdio(
    verbose: bool = False,
    *,
    default_mode: str | None = None,
) -> None:
    """Run the ``mused`` ACP v1 server over stdio with all logging routed to ``stderr``."""
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.WARNING,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        force=True,
    )

    agent = MuseACPAgent(default_mode_id=default_mode)

    async def _serve() -> None:
        run_kwargs: dict[str, Any] = {}
        try:
            params = inspect.signature(acp.run_agent).parameters
            if "use_unstable_protocol" in params or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
            ):
                run_kwargs["use_unstable_protocol"] = True
        except (TypeError, ValueError):
            run_kwargs["use_unstable_protocol"] = True
        try:
            await acp.run_agent(agent, **run_kwargs)
        finally:
            await agent.aclose()

    asyncio.run(_serve())


__all__ = [
    "DEFAULT_MAX_MCP_ROUNDS",
    "THOUGHT_LEVELS",
    "MuseACPAgent",
    "run_acp_stdio",
]
