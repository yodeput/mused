"""Native ACP session modes and unified ``session/request_permission`` gate."""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import acp
import acp.schema as S

ModeId = Literal["ask", "auto_edits", "full_auto"]
ActionType = Literal[
    "workspace_sync",
    "local_edit",
    "patch_apply",
    "mcp_tool",
    "muse_egress",
]
RememberState = Literal["none", "allow", "deny"]

MODES: tuple[str, ...] = ("ask", "auto_edits", "full_auto")

SCOPE_LOCAL_EDIT = "local_edit"
SCOPE_PATCH = "patch"

_MODE_SPECS: dict[str, tuple[str, str]] = {
    "ask": (
        "Ask before actions",
        (
            "Prompt before syncing workspace files, editing or patching local files, "
            "running local MCP tools, or approving Muse network egress."
        ),
    ),
    "auto_edits": (
        "Auto-sync & apply",
        (
            "Auto-approve workspace sync, confined local file edits, and validated git "
            "patches; still prompt for local MCP tools and Muse egress approvals."
        ),
    ),
    "full_auto": (
        "Full auto",
        (
            "Auto-approve workspace sync, local file edits, validated patches, and local "
            "MCP tool calls; still prompt for Muse cloud Sentinel egress approvals."
        ),
    ),
}

_AUTO_APPROVED_BY_MODE: dict[str, frozenset[str]] = {
    "ask": frozenset(),
    "auto_edits": frozenset({"workspace_sync", "local_edit", "patch_apply"}),
    "full_auto": frozenset({"workspace_sync", "local_edit", "patch_apply", "mcp_tool"}),
}

_DEFAULT_TOOL_KINDS: dict[str, S.ToolKind] = {
    "workspace_sync": "read",
    "local_edit": "edit",
    "patch_apply": "edit",
    "mcp_tool": "execute",
    "muse_egress": "fetch",
}

_DEFAULT_SCOPES: dict[str, str] = {
    "local_edit": SCOPE_LOCAL_EDIT,
    "patch_apply": SCOPE_PATCH,
}


def normalize_mode(mode: str | None, *, fallback: str = "ask") -> str:
    """Normalize a mode identifier to one of :data:`MODES`, falling back safely."""
    safe_fallback = fallback if fallback in MODES else "ask"
    if mode is None:
        return safe_fallback
    cleaned = str(mode).strip().lower()
    return cleaned if cleaned in MODES else safe_fallback


def default_mode(env: Mapping[str, str] | None = None) -> str:
    """Return the default ACP permission mode from ``MUSED_DEFAULT_MODE`` (default ``ask``)."""
    env_map = os.environ if env is None else env
    return normalize_mode(env_map.get("MUSED_DEFAULT_MODE"), fallback="ask")


def build_mode_state(current_mode: str = "ask") -> S.SessionModeState:
    """Build an ACP ``SessionModeState`` for Zed, T3 Code, and other ACP mode pickers."""
    resolved = normalize_mode(current_mode, fallback="ask")
    return S.SessionModeState(
        current_mode_id=resolved,
        available_modes=[
            S.SessionMode(id=mode_id, name=name, description=description)
            for mode_id, (name, description) in _MODE_SPECS.items()
        ],
    )


def workspace_scope(root: str | Path) -> str:
    """Return a canonical per-workspace permission cache key (``workspace:<root>``)."""
    resolved = Path(os.path.expanduser(str(root))).resolve()
    return f"workspace:{os.path.normcase(str(resolved))}"


def mcp_scope(server: str, tool: str | None = None) -> str:
    """Return a canonical per-MCP-tool or per-server permission cache key."""
    srv = str(server).strip()
    if tool is None or not str(tool).strip():
        return f"mcp:{srv}"
    return f"mcp:{srv}.{str(tool).strip()}"


_GIT_DIR_NAMES: frozenset[str] = frozenset({".git", "git~1"})


def _path_parts(path: str | Path) -> tuple[str, ...]:
    raw = str(path).replace("\\", "/")
    return tuple(part for part in raw.split("/") if part)


def touches_git_dir(path: str | Path, root: str | Path | None = None) -> bool:
    """Return True if ``path`` (optionally relative to ``root``) has a ``.git`` path segment.

    Segments are compared case-insensitively, with trailing dots/spaces stripped, so
    ``.GIT``, ``.git.`` and the Windows 8.3 short name ``GIT~1`` are also treated as
    git metadata. When ``root`` is given and ``path`` lies inside it, only the components
    below ``root`` are inspected.
    """
    target: str | Path = path
    if root is not None:
        try:
            target = Path(path).relative_to(Path(root))
        except ValueError:
            target = path
    for part in _path_parts(target):
        cleaned = part.rstrip(" .").casefold() if part not in (".", "..") else part
        if cleaned in _GIT_DIR_NAMES:
            return True
    return False


GIT_METADATA_WARNING = (
    "WARNING: this change modifies .git metadata or hooks. Git hooks and config can run "
    "arbitrary commands on your machine. Review carefully before approving."
)


def forced_permission_options() -> list[S.PermissionOption]:
    """Return one-shot permission options for forced prompts (never cached for the session)."""
    return [
        S.PermissionOption(option_id="allow_once", name="Allow once", kind="allow_once"),
        S.PermissionOption(option_id="reject_once", name="Reject", kind="reject_once"),
    ]


def standard_permission_options() -> list[S.PermissionOption]:
    """Return standard ACP permission options for local actions."""
    return [
        S.PermissionOption(option_id="allow_once", name="Allow once", kind="allow_once"),
        S.PermissionOption(option_id="allow_always", name="Allow for session", kind="allow_always"),
        S.PermissionOption(option_id="reject_once", name="Reject once", kind="reject_once"),
        S.PermissionOption(option_id="reject_always", name="Reject for session", kind="reject_always"),
    ]


def egress_permission_options() -> list[S.PermissionOption]:
    """Return ACP permission options for Muse Sentinel network egress approvals."""
    return [
        S.PermissionOption(option_id="allow_once", name="Allow once", kind="allow_once"),
        S.PermissionOption(option_id="allow_session", name="Allow for session", kind="allow_once"),
        S.PermissionOption(option_id="allow_always", name="Always allow domain", kind="allow_always"),
        S.PermissionOption(option_id="reject_once", name="Reject once", kind="reject_once"),
        S.PermissionOption(option_id="reject_always", name="Always reject domain", kind="reject_always"),
    ]


@dataclass(frozen=True)
class PermissionDecision:
    """Result of evaluating or prompting for an ACP permission check."""

    allowed: bool
    option_id: str
    remember: RememberState = "none"
    cancelled: bool = False
    auto_approved: bool = False
    from_cache: bool = False


def _interpret_response(
    response: S.RequestPermissionResponse | Any,
    options: Sequence[S.PermissionOption],
) -> PermissionDecision:
    """Translate an ACP ``RequestPermissionResponse`` into a ``PermissionDecision``."""
    outcome = getattr(response, "outcome", None)
    if outcome is None or getattr(outcome, "outcome", None) == "cancelled":
        return PermissionDecision(
            allowed=False,
            option_id="cancelled",
            remember="none",
            cancelled=True,
        )

    option_id = str(getattr(outcome, "option_id", "") or "").strip()
    if not option_id:
        return PermissionDecision(
            allowed=False,
            option_id="cancelled",
            remember="none",
            cancelled=True,
        )

    by_id = {opt.option_id: opt for opt in options}
    matched = by_id.get(option_id)
    if matched is not None:
        if matched.kind == "allow_once":
            return PermissionDecision(allowed=True, option_id=option_id, remember="none")
        if matched.kind == "allow_always":
            return PermissionDecision(allowed=True, option_id=option_id, remember="allow")
        if matched.kind == "reject_once":
            return PermissionDecision(allowed=False, option_id=option_id, remember="none")
        if matched.kind == "reject_always":
            return PermissionDecision(allowed=False, option_id=option_id, remember="deny")

    # Fail closed: an option_id that was not offered never grants permission,
    # even if it looks like an allow option.
    lowered = option_id.lower()
    if lowered in {"reject_always", "deny_always"}:
        return PermissionDecision(allowed=False, option_id=option_id, remember="deny")
    return PermissionDecision(allowed=False, option_id=option_id, remember="none")


class PermissionGate:
    """Per-session permission policy evaluator and ``session/request_permission`` broker."""

    def __init__(
        self,
        *,
        default_mode_id: str | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self._default_mode: str = (
            normalize_mode(default_mode_id, fallback="ask")
            if default_mode_id is not None
            else default_mode(env)
        )
        self._modes: dict[str, str] = {}
        self._remembered: dict[str, dict[str, Literal["allow", "deny"]]] = {}

    def get_mode(self, session_id: str) -> str:
        """Return the active permission mode ID for ``session_id``."""
        return self._modes.get(session_id, self._default_mode)

    def set_mode(self, session_id: str, mode_id: str) -> S.SessionModeState:
        """Validate and set the permission mode for ``session_id``."""
        cleaned = str(mode_id or "").strip()
        if cleaned not in MODES:
            raise ValueError(f"Unsupported mode: {mode_id!r}; expected one of {', '.join(MODES)}")
        self._modes[session_id] = cleaned
        return build_mode_state(cleaned)

    def mode_state(self, session_id: str) -> S.SessionModeState:
        """Return the current ``SessionModeState`` for ``session_id``."""
        return build_mode_state(self.get_mode(session_id))

    def is_auto_approved(self, session_id: str, action: str) -> bool:
        """Return True if ``action`` is auto-approved under the session's active mode."""
        if action == "muse_egress":
            return False
        mode = self.get_mode(session_id)
        return action in _AUTO_APPROVED_BY_MODE.get(mode, frozenset())

    def get_remembered(
        self,
        session_id: str,
        scope: str,
    ) -> Literal["allow", "deny"] | None:
        """Look up a remembered session-scoped decision (checking MCP server fallback too)."""
        session_cache = self._remembered.get(session_id)
        if not session_cache:
            return None
        direct = session_cache.get(scope)
        if direct is not None:
            return direct
        if scope.startswith("mcp:") and "." in scope:
            # Tool names never contain dots, but server names may (e.g. com.example.srv),
            # so the server scope is everything before the LAST dot.
            server_scope = scope.rsplit(".", 1)[0]
            return session_cache.get(server_scope)
        return None

    def remember(
        self,
        session_id: str,
        scope: str,
        decision: Literal["allow", "deny"],
    ) -> None:
        """Store a session-scoped ``allow`` or ``deny`` decision for ``scope``."""
        if decision not in ("allow", "deny"):
            raise ValueError(f"Invalid remembered decision: {decision!r}")
        self._remembered.setdefault(session_id, {})[scope] = decision

    def clear_remembered(self, session_id: str, scope: str | None = None) -> None:
        """Clear one or all remembered permission decisions for ``session_id``."""
        if scope is None:
            self._remembered.pop(session_id, None)
            return
        session_cache = self._remembered.get(session_id)
        if session_cache is not None:
            session_cache.pop(scope, None)

    def clear_session(self, session_id: str) -> None:
        """Remove all mode and remembered-decision state for a closed session."""
        self._modes.pop(session_id, None)
        self._remembered.pop(session_id, None)

    async def check(
        self,
        session_id: str,
        action: ActionType,
        *,
        conn: Any,
        title: str,
        scope: str | None = None,
        kind: S.ToolKind | None = None,
        tool_call_id: str | None = None,
        diff_content: S.FileEditToolCallContent | Sequence[S.FileEditToolCallContent] | None = None,
        content: Sequence[Any] | None = None,
        locations: Sequence[S.ToolCallLocation] | None = None,
        raw_input: Any | None = None,
        options: Sequence[S.PermissionOption] | None = None,
        cancel_ev: asyncio.Event | None = None,
        force_prompt: bool = False,
    ) -> PermissionDecision:
        """Evaluate mode policy, remembered decisions, or prompt via ``conn.request_permission``.

        With ``force_prompt=True`` the mode auto-approval and remembered session decisions
        are bypassed, only one-shot options are offered by default, and the outcome is never
        cached. Without a client that supports prompting, forced checks fail closed.
        """
        if cancel_ev is not None and cancel_ev.is_set():
            return PermissionDecision(
                allowed=False,
                option_id="cancelled",
                remember="none",
                cancelled=True,
            )

        if not force_prompt and self.is_auto_approved(session_id, action):
            return PermissionDecision(
                allowed=True,
                option_id="auto_approved",
                remember="none",
                auto_approved=True,
            )

        effective_scope = scope if scope is not None else _DEFAULT_SCOPES.get(action)
        cacheable = not force_prompt and action != "muse_egress" and bool(effective_scope)
        if cacheable and effective_scope is not None:
            cached = self.get_remembered(session_id, effective_scope)
            if cached == "allow":
                return PermissionDecision(
                    allowed=True,
                    option_id="allow_always",
                    remember="allow",
                    from_cache=True,
                )
            if cached == "deny":
                return PermissionDecision(
                    allowed=False,
                    option_id="reject_always",
                    remember="deny",
                    from_cache=True,
                )

        if conn is None or not hasattr(conn, "request_permission"):
            return PermissionDecision(
                allowed=False,
                option_id="unsupported",
                remember="none",
            )

        merged_content: list[Any] = []
        if diff_content is not None:
            if isinstance(diff_content, S.FileEditToolCallContent):
                merged_content.append(diff_content)
            else:
                merged_content.extend(diff_content)
        if content is not None:
            merged_content.extend(content)

        resolved_kind: S.ToolKind = kind if kind is not None else _DEFAULT_TOOL_KINDS.get(action, "other")
        if options is not None:
            resolved_options = list(options)
        elif force_prompt:
            resolved_options = forced_permission_options()
        elif action == "muse_egress":
            resolved_options = egress_permission_options()
        else:
            resolved_options = standard_permission_options()
        tool_call = S.ToolCallUpdate(
            tool_call_id=tool_call_id or f"perm-{uuid.uuid4().hex[:12]}",
            kind=resolved_kind,
            status="pending",
            title=title,
            content=merged_content or None,
            locations=list(locations) if locations is not None else None,
            raw_input=raw_input,
        )

        decision = await self._request_with_cancel(
            conn=conn,
            session_id=session_id,
            tool_call=tool_call,
            options=resolved_options,
            cancel_ev=cancel_ev,
        )

        if cacheable and effective_scope is not None and decision.remember in ("allow", "deny"):
            self.remember(session_id, effective_scope, decision.remember)

        return decision

    async def _request_with_cancel(
        self,
        *,
        conn: Any,
        session_id: str,
        tool_call: S.ToolCallUpdate,
        options: list[S.PermissionOption],
        cancel_ev: asyncio.Event | None,
    ) -> PermissionDecision:
        if cancel_ev is None:
            try:
                response = await conn.request_permission(
                    session_id=session_id,
                    tool_call=tool_call,
                    options=options,
                )
            except NotImplementedError:
                return PermissionDecision(allowed=False, option_id="unsupported", remember="none")
            except acp.RequestError as exc:
                if getattr(exc, "code", None) == -32601:
                    return PermissionDecision(allowed=False, option_id="unsupported", remember="none")
                raise
            return _interpret_response(response, options)

        perm_task: asyncio.Task[Any] = asyncio.create_task(
            conn.request_permission(
                session_id=session_id,
                tool_call=tool_call,
                options=options,
            )
        )
        cancel_task: asyncio.Task[bool] = asyncio.create_task(cancel_ev.wait())
        try:
            done, pending = await asyncio.wait(
                {perm_task, cancel_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            for task in (perm_task, cancel_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(perm_task, cancel_task, return_exceptions=True)
            raise

        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        if cancel_task in done and cancel_ev.is_set():
            if perm_task in done and not perm_task.cancelled():
                # Retrieve any exception from perm_task to avoid unretrieved-exception warnings.
                _ = perm_task.exception()
            return PermissionDecision(
                allowed=False,
                option_id="cancelled",
                remember="none",
                cancelled=True,
            )

        try:
            response = perm_task.result()
        except NotImplementedError:
            return PermissionDecision(allowed=False, option_id="unsupported", remember="none")
        except acp.RequestError as exc:
            if getattr(exc, "code", None) == -32601:
                return PermissionDecision(allowed=False, option_id="unsupported", remember="none")
            raise
        return _interpret_response(response, options)


__all__ = [
    "GIT_METADATA_WARNING",
    "MODES",
    "SCOPE_LOCAL_EDIT",
    "SCOPE_PATCH",
    "ActionType",
    "ModeId",
    "PermissionDecision",
    "PermissionGate",
    "build_mode_state",
    "default_mode",
    "egress_permission_options",
    "forced_permission_options",
    "mcp_scope",
    "normalize_mode",
    "standard_permission_options",
    "touches_git_dir",
    "workspace_scope",
]
