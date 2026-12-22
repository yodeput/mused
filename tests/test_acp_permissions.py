"""Tests for ACP session persistence, native modes, and unified PermissionGate."""

from __future__ import annotations

import asyncio
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import acp
import acp.schema as S
import pytest

from mused.acp.permissions import (
    MODES,
    SCOPE_LOCAL_EDIT,
    SCOPE_PATCH,
    PermissionDecision,
    PermissionGate,
    build_mode_state,
    default_mode,
    mcp_scope,
    workspace_scope,
)
from mused.acp.sessions import SessionStore


class FakeACPConn:
    """Mock ACP client connection recording request_permission calls."""

    def __init__(self, responses: list[S.RequestPermissionResponse] | None = None) -> None:
        self.responses = list(responses or [])
        self.calls: list[dict[str, Any]] = []

    async def request_permission(
        self,
        *,
        session_id: str,
        tool_call: S.ToolCallUpdate,
        options: list[S.PermissionOption],
    ) -> S.RequestPermissionResponse:
        self.calls.append(
            {
                "session_id": session_id,
                "tool_call": tool_call,
                "options": options,
            }
        )
        if not self.responses:
            return S.RequestPermissionResponse(outcome=S.DeniedOutcome())
        return self.responses.pop(0)


def _allow(option_id: str = "allow_once") -> S.RequestPermissionResponse:
    return S.RequestPermissionResponse(outcome=S.AllowedOutcome(option_id=option_id))


def _cancel() -> S.RequestPermissionResponse:
    return S.RequestPermissionResponse(outcome=S.DeniedOutcome())


# ---------------------------------------------------------------------------
# SessionStore tests
# ---------------------------------------------------------------------------


def test_session_store_crud_merge_and_permissions(tmp_path: Path) -> None:
    store_path = tmp_path / "sessions.json"
    store = SessionStore(store_path)

    assert store.get("missing") is None
    assert store.all() == {}
    assert store.remove("missing") is False

    created = store.upsert(
        "acp-1",
        muse_session_id="muse-thread-1",
        cwd="/tmp/project",
        title="Initial",
        mode="ask",
    )
    assert created["session_id"] == "acp-1"
    assert created["muse_session_id"] == "muse-thread-1"
    assert created["cwd"] == "/tmp/project"
    assert created["title"] == "Initial"
    assert created["mode"] == "ask"
    assert isinstance(created["created_at"], float)
    assert isinstance(created["updated_at"], float)

    if os.name != "nt":
        assert (store_path.stat().st_mode & 0o777) == 0o600

    # Upsert merges fields and preserves created_at
    updated = store.upsert("acp-1", title="Renamed", mode="auto_edits")
    assert updated["muse_session_id"] == "muse-thread-1"
    assert updated["cwd"] == "/tmp/project"
    assert updated["title"] == "Renamed"
    assert updated["mode"] == "auto_edits"
    assert updated["created_at"] == created["created_at"]
    assert updated["updated_at"] >= created["updated_at"]

    # Defensive copies: mutating returned dict does not affect stored state
    fetched = store.get("acp-1")
    assert fetched is not None
    fetched["title"] = "Mutated"
    assert store.get("acp-1")["title"] == "Renamed"  # type: ignore[index]

    # Lookup by Muse thread ID
    by_muse = store.find_by_muse_session("muse-thread-1")
    assert by_muse is not None
    assert by_muse["session_id"] == "acp-1"
    assert store.find_by_muse_session("unknown") is None

    # Multiple sessions & remove
    store.upsert("acp-2", {"muse_session_id": "muse-thread-2", "cwd": "/tmp/other"})
    all_sessions = store.all()
    assert set(all_sessions) == {"acp-1", "acp-2"}
    assert store.remove("acp-1") is True
    assert store.get("acp-1") is None
    assert set(store.all()) == {"acp-2"}

    # Empty session_id rejected
    with pytest.raises(ValueError):
        store.upsert("   ", title="Bad")


def test_session_store_handles_corrupt_json_and_concurrency(tmp_path: Path) -> None:
    store_path = tmp_path / "sessions.json"
    store_path.write_text("{not-valid-json", encoding="utf-8")
    store = SessionStore(store_path)
    assert store.all() == {}

    def _worker(idx: int) -> None:
        store.upsert(f"sess-{idx}", muse_session_id=f"muse-{idx}", index=idx)

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(_worker, range(18)))

    records = store.all()
    assert len(records) == 18
    for idx in range(18):
        assert records[f"sess-{idx}"]["muse_session_id"] == f"muse-{idx}"


# ---------------------------------------------------------------------------
# Modes & build_mode_state tests
# ---------------------------------------------------------------------------


def test_modes_default_mode_and_build_mode_state(monkeypatch: pytest.MonkeyPatch) -> None:
    assert MODES == ("ask", "auto_edits", "full_auto")
    assert default_mode({}) == "ask"
    assert default_mode({"MUSED_DEFAULT_MODE": "auto_edits"}) == "auto_edits"
    assert default_mode({"MUSED_DEFAULT_MODE": "FULL_AUTO"}) == "full_auto"
    assert default_mode({"MUSED_DEFAULT_MODE": "nonexistent"}) == "ask"

    monkeypatch.setenv("MUSED_DEFAULT_MODE", "auto_edits")
    assert default_mode() == "auto_edits"

    state = build_mode_state("auto_edits")
    assert isinstance(state, S.SessionModeState)
    assert state.current_mode_id == "auto_edits"
    assert [m.id for m in state.available_modes] == ["ask", "auto_edits", "full_auto"]
    for mode in state.available_modes:
        assert mode.name and mode.description

    # Invalid mode passed to build_mode_state falls back cleanly to "ask"
    fallback_state = build_mode_state("bogus")
    assert fallback_state.current_mode_id == "ask"

    # PermissionGate set_mode validates mode ID strictly
    gate = PermissionGate(default_mode_id="ask")
    assert gate.get_mode("s1") == "ask"
    new_state = gate.set_mode("s1", "full_auto")
    assert new_state.current_mode_id == "full_auto"
    assert gate.get_mode("s1") == "full_auto"
    assert gate.get_mode("s2") == "ask"

    with pytest.raises(ValueError, match="Unsupported mode"):
        gate.set_mode("s1", "yolo")


# ---------------------------------------------------------------------------
# PermissionGate policy & remembering tests
# ---------------------------------------------------------------------------


async def test_ask_mode_prompts_and_remembers_allow_always_and_reject_always(tmp_path: Path) -> None:
    gate = PermissionGate(default_mode_id="ask")
    conn = FakeACPConn(
        [
            _allow("allow_once"),
            _allow("allow_always"),
            _allow("reject_once"),
            _allow("reject_always"),
            _allow("allow_always"),
            _allow("reject_always"),
            _allow("allow_once"),
        ]
    )

    ws_scope = workspace_scope(tmp_path)

    # 1. workspace_sync: allow_once does NOT persist, so second call prompts again
    d1 = await gate.check(
        "s1",
        "workspace_sync",
        conn=conn,
        title="Sync workspace repo (5 files, 12 KB)",
        scope=ws_scope,
    )
    assert d1 == PermissionDecision(allowed=True, option_id="allow_once", remember="none")
    assert len(conn.calls) == 1
    assert conn.calls[0]["tool_call"].kind == "read"

    # 2. workspace_sync: allow_always persists for session s1
    d2 = await gate.check(
        "s1",
        "workspace_sync",
        conn=conn,
        title="Sync workspace repo (5 files, 12 KB)",
        scope=ws_scope,
    )
    assert d2.allowed is True
    assert d2.remember == "allow"
    assert len(conn.calls) == 2

    # Third workspace_sync on s1 skips prompt completely
    d3 = await gate.check(
        "s1",
        "workspace_sync",
        conn=conn,
        title="Sync workspace repo (6 files, 14 KB)",
        scope=ws_scope,
    )
    assert d3.allowed is True
    assert d3.remember == "allow"
    assert d3.from_cache is True
    assert len(conn.calls) == 2

    # 3. local_edit: reject_once does NOT persist; reject_always DOES persist
    d4 = await gate.check(
        "s1",
        "local_edit",
        conn=conn,
        title="Edit app.py",
        scope=SCOPE_LOCAL_EDIT,
    )
    assert d4.allowed is False
    assert d4.remember == "none"
    assert len(conn.calls) == 3
    assert conn.calls[2]["tool_call"].kind == "edit"

    d5 = await gate.check(
        "s1",
        "local_edit",
        conn=conn,
        title="Edit app.py",
        scope=SCOPE_LOCAL_EDIT,
    )
    assert d5.allowed is False
    assert d5.remember == "deny"
    assert len(conn.calls) == 4

    # Subsequent local_edit on s1 is denied without prompting
    d6 = await gate.check(
        "s1",
        "local_edit",
        conn=conn,
        title="Edit other.py",
        scope=SCOPE_LOCAL_EDIT,
    )
    assert d6.allowed is False
    assert d6.remember == "deny"
    assert d6.from_cache is True
    assert len(conn.calls) == 4

    # 4. patch_apply: allow_always remembers SCOPE_PATCH
    d7 = await gate.check(
        "s1",
        "patch_apply",
        conn=conn,
        title="Apply patch fix.patch",
        scope=SCOPE_PATCH,
    )
    assert d7.allowed is True
    assert d7.remember == "allow"
    assert len(conn.calls) == 5
    assert conn.calls[4]["tool_call"].kind == "edit"

    d8 = await gate.check(
        "s1",
        "patch_apply",
        conn=conn,
        title="Apply patch fix2.patch",
        scope=SCOPE_PATCH,
    )
    assert d8.allowed is True
    assert d8.from_cache is True
    assert len(conn.calls) == 5

    # 5. mcp_tool: reject_always remembers mcp:<server>.<tool>
    tool_scope = mcp_scope("git", "push")
    assert tool_scope == "mcp:git.push"
    d9 = await gate.check(
        "s1",
        "mcp_tool",
        conn=conn,
        title="Run MCP tool git.push",
        scope=tool_scope,
        raw_input={"remote": "origin"},
    )
    assert d9.allowed is False
    assert d9.remember == "deny"
    assert len(conn.calls) == 6
    assert conn.calls[5]["tool_call"].kind == "execute"
    assert conn.calls[5]["tool_call"].raw_input == {"remote": "origin"}

    d10 = await gate.check(
        "s1",
        "mcp_tool",
        conn=conn,
        title="Run MCP tool git.push",
        scope=tool_scope,
    )
    assert d10.allowed is False
    assert d10.from_cache is True
    assert len(conn.calls) == 6

    # 6. Isolation: another session s2 is unaffected by s1's remembered decisions
    d11 = await gate.check(
        "s2",
        "workspace_sync",
        conn=conn,
        title="Sync workspace repo",
        scope=ws_scope,
    )
    assert d11.allowed is True
    assert d11.from_cache is False
    assert len(conn.calls) == 7

    # clear_session wipes mode and remembered state for s1
    gate.clear_session("s1")
    assert gate.get_remembered("s1", ws_scope) is None


async def test_auto_edits_auto_approves_sync_and_edits_but_prompts_for_mcp_and_egress(
    tmp_path: Path,
) -> None:
    gate = PermissionGate(default_mode_id="ask")
    gate.set_mode("s1", "auto_edits")
    conn = FakeACPConn([_allow("allow_once"), _allow("allow_session")])

    ws_dec = await gate.check(
        "s1",
        "workspace_sync",
        conn=conn,
        title="Sync workspace",
        scope=workspace_scope(tmp_path),
    )
    edit_dec = await gate.check(
        "s1",
        "local_edit",
        conn=conn,
        title="Edit main.py",
    )
    patch_dec = await gate.check(
        "s1",
        "patch_apply",
        conn=conn,
        title="Apply patch",
    )

    assert ws_dec.allowed is True and ws_dec.auto_approved is True
    assert edit_dec.allowed is True and edit_dec.auto_approved is True
    assert patch_dec.allowed is True and patch_dec.auto_approved is True
    assert len(conn.calls) == 0

    mcp_dec = await gate.check(
        "s1",
        "mcp_tool",
        conn=conn,
        title="Run MCP tool fs.search",
        scope=mcp_scope("fs", "search"),
    )
    assert mcp_dec.allowed is True
    assert mcp_dec.auto_approved is False
    assert len(conn.calls) == 1
    assert conn.calls[0]["tool_call"].kind == "execute"

    egress_dec = await gate.check(
        "s1",
        "muse_egress",
        conn=conn,
        title="Allow egress to api.github.com",
    )
    assert egress_dec.allowed is True
    assert egress_dec.option_id == "allow_session"
    assert egress_dec.auto_approved is False
    assert len(conn.calls) == 2
    assert conn.calls[1]["tool_call"].kind == "fetch"
    egress_option_ids = [opt.option_id for opt in conn.calls[1]["options"]]
    assert egress_option_ids == [
        "allow_once",
        "allow_session",
        "allow_always",
        "reject_once",
        "reject_always",
    ]


async def test_full_auto_auto_approves_local_actions_but_still_surfaces_muse_egress(
    tmp_path: Path,
) -> None:
    gate = PermissionGate(default_mode_id="full_auto")
    conn = FakeACPConn([_allow("allow_always"), _allow("reject_once")])

    for action in ("workspace_sync", "local_edit", "patch_apply", "mcp_tool"):
        dec = await gate.check(
            "s1",
            action,
            conn=conn,
            title=f"Action {action}",
            scope=workspace_scope(tmp_path) if action == "workspace_sync" else None,
        )
        assert dec.allowed is True
        assert dec.auto_approved is True

    assert len(conn.calls) == 0

    # Muse Sentinel egress approvals MUST still prompt even in full_auto
    eg1 = await gate.check(
        "s1",
        "muse_egress",
        conn=conn,
        title="Allow outbound request to pypi.org",
    )
    assert eg1.allowed is True
    assert eg1.option_id == "allow_always"
    assert eg1.remember == "allow"
    assert len(conn.calls) == 1

    # Egress is NOT cached locally by PermissionGate (Muse Sentinel manages domain rules)
    eg2 = await gate.check(
        "s1",
        "muse_egress",
        conn=conn,
        title="Allow outbound request to example.com",
    )
    assert eg2.allowed is False
    assert eg2.option_id == "reject_once"
    assert len(conn.calls) == 2


async def test_permission_prompt_includes_inline_diff_locations_and_cancelled_outcome() -> None:
    gate = PermissionGate(default_mode_id="ask")
    conn = FakeACPConn([_allow("allow_once"), _cancel()])

    diff = S.FileEditToolCallContent(
        path="/repo/src/app.py",
        old_text="print('old')\n",
        new_text="print('new')\n",
    )
    loc = S.ToolCallLocation(path="/repo/src/app.py", line=1)

    d1 = await gate.check(
        "s1",
        "local_edit",
        conn=conn,
        title="Edit src/app.py",
        tool_call_id="tc-edit-1",
        diff_content=diff,
        locations=[loc],
        raw_input={"path": "src/app.py"},
    )
    assert d1.allowed is True
    assert len(conn.calls) == 1
    tc: S.ToolCallUpdate = conn.calls[0]["tool_call"]
    assert tc.tool_call_id == "tc-edit-1"
    assert tc.kind == "edit"
    assert tc.status == "pending"
    assert tc.title == "Edit src/app.py"
    assert tc.content == [diff]
    assert tc.locations == [loc]
    assert tc.raw_input == {"path": "src/app.py"}

    # DeniedOutcome (cancelled) returns denied & cancelled without remembering
    d2 = await gate.check(
        "s1",
        "local_edit",
        conn=conn,
        title="Edit src/app.py again",
    )
    assert d2.allowed is False
    assert d2.cancelled is True
    assert d2.remember == "none"
    assert gate.get_remembered("s1", SCOPE_LOCAL_EDIT) is None


async def test_missing_or_unsupported_conn_denies_safely() -> None:
    gate = PermissionGate(default_mode_id="ask")

    d_none = await gate.check("s1", "local_edit", conn=None, title="Edit")
    assert d_none.allowed is False

    class UnsupportedConn:
        async def request_permission(self, **_kwargs: Any) -> Any:
            raise NotImplementedError("Client does not implement request_permission")

    d_unsup = await gate.check("s1", "local_edit", conn=UnsupportedConn(), title="Edit")
    assert d_unsup.allowed is False

    class MethodNotFoundConn:
        async def request_permission(self, **_kwargs: Any) -> Any:
            raise acp.RequestError(-32601, "Method not found")

    d_mnf = await gate.check(
        "s1",
        "local_edit",
        conn=MethodNotFoundConn(),
        title="Edit",
        cancel_ev=asyncio.Event(),
    )
    assert d_mnf.allowed is False
    assert d_mnf.option_id == "unsupported"

    # Server-level MCP remembered scope applies to individual tools on that server
    gate.remember("s1", mcp_scope("github"), "allow")
    d_srv = await gate.check(
        "s1",
        "mcp_tool",
        conn=None,
        title="Run MCP tool github.create_issue",
        scope=mcp_scope("github", "create_issue"),
    )
    assert d_srv.allowed is True
    assert d_srv.from_cache is True


async def test_cancel_event_cancels_pending_permission_prompt_cleanly() -> None:
    gate = PermissionGate(default_mode_id="ask")

    # 1. Pre-set cancel event exits immediately without calling conn.request_permission
    preset_ev = asyncio.Event()
    preset_ev.set()
    unused_conn = FakeACPConn([_allow("allow_once")])
    d_pre = await gate.check(
        "s1",
        "local_edit",
        conn=unused_conn,
        title="Should not prompt",
        cancel_ev=preset_ev,
    )
    assert d_pre.allowed is False
    assert d_pre.cancelled is True
    assert len(unused_conn.calls) == 0

    # 2. Pending request_permission is cancelled cleanly with zero leaked tasks
    started = asyncio.Event()
    inner_cancelled = False

    class HangingConn:
        async def request_permission(self, **_kwargs: Any) -> S.RequestPermissionResponse:
            nonlocal inner_cancelled
            started.set()
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                inner_cancelled = True
                raise
            return _cancel()  # pragma: no cover

    cancel_ev = asyncio.Event()
    baseline_tasks = set(asyncio.all_tasks())

    async def _trigger_cancel() -> None:
        await started.wait()
        cancel_ev.set()

    trigger = asyncio.create_task(_trigger_cancel())
    try:
        decision = await asyncio.wait_for(
            gate.check(
                "s1",
                "mcp_tool",
                conn=HangingConn(),
                title="Run slow MCP tool",
                scope=mcp_scope("srv", "slow"),
                cancel_ev=cancel_ev,
            ),
            timeout=2.0,
        )
    finally:
        await trigger

    assert decision.allowed is False
    assert decision.cancelled is True
    assert inner_cancelled is True

    # Allow one event-loop turn and assert zero leaked background tasks
    await asyncio.sleep(0)
    leaked = set(asyncio.all_tasks()) - baseline_tasks
    assert leaked == set()

    # 3. Normal completion with an unset cancel_ev also leaves zero leaked tasks
    unset_ev = asyncio.Event()
    fast_conn = FakeACPConn([_allow("allow_once")])
    baseline_after = set(asyncio.all_tasks())
    d_ok = await gate.check(
        "s1",
        "local_edit",
        conn=fast_conn,
        title="Fast edit",
        cancel_ev=unset_ev,
    )
    assert d_ok.allowed is True
    await asyncio.sleep(0)
    assert (set(asyncio.all_tasks()) - baseline_after) == set()

    # 4. Outer task cancellation while waiting also cleans up all inner tasks
    outer_started = asyncio.Event()

    class HangingConn2:
        async def request_permission(self, **_kwargs: Any) -> S.RequestPermissionResponse:
            outer_started.set()
            await asyncio.Future()
            return _cancel()  # pragma: no cover

    baseline_outer = set(asyncio.all_tasks())
    outer_task = asyncio.create_task(
        gate.check(
            "s1",
            "local_edit",
            conn=HangingConn2(),
            title="Outer cancelled",
            cancel_ev=asyncio.Event(),
        )
    )
    await outer_started.wait()
    outer_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await outer_task
    await asyncio.sleep(0)
    assert (set(asyncio.all_tasks()) - baseline_outer) == set()
