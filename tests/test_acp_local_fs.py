"""Tests for confined local workspace FS tools with native ACP fs/* and inline diffs."""

from __future__ import annotations

import asyncio
import hashlib
import os
from pathlib import Path
from typing import Any

import acp
import acp.schema as S
import pytest

from mused.acp.local_fs import WORKSPACE_TOOL_NAMES, ConfinedWorkspaceFS
from mused.acp.permissions import PermissionGate
from mused.core.workspace import WorkspaceStateStore


class FakeFSConn:
    """Mock ACP client connection supporting fs/* RPCs and request_permission."""

    def __init__(
        self,
        *,
        files: dict[str, str] | None = None,
        perm_responses: list[S.RequestPermissionResponse] | None = None,
        read_error: Exception | None = None,
        write_error: Exception | None = None,
    ) -> None:
        self.files: dict[str, str] = dict(files or {})
        self.perm_responses = list(perm_responses or [])
        self.read_error = read_error
        self.write_error = write_error
        self.read_calls: list[dict[str, Any]] = []
        self.write_calls: list[dict[str, Any]] = []
        self.perm_calls: list[dict[str, Any]] = []

    async def read_text_file(
        self,
        *,
        session_id: str,
        path: str,
        line: int | None = None,
        limit: int | None = None,
        **kwargs: Any,
    ) -> S.ReadTextFileResponse:
        self.read_calls.append(
            {
                "session_id": session_id,
                "path": path,
                "line": line,
                "limit": limit,
                "kwargs": kwargs,
            }
        )
        if self.read_error is not None:
            raise self.read_error
        if path not in self.files:
            raise FileNotFoundError(path)
        content = self.files[path]
        if line is not None or limit is not None:
            lines = content.splitlines(keepends=True)
            start = (line - 1) if line is not None else 0
            end = (start + limit) if limit is not None else None
            content = "".join(lines[start:end])
        return S.ReadTextFileResponse(content=content)

    async def write_text_file(
        self,
        *,
        session_id: str,
        path: str,
        content: str,
        **kwargs: Any,
    ) -> S.WriteTextFileResponse:
        self.write_calls.append(
            {
                "session_id": session_id,
                "path": path,
                "content": content,
                "kwargs": kwargs,
            }
        )
        if self.write_error is not None:
            raise self.write_error
        self.files[path] = content
        return S.WriteTextFileResponse()

    async def request_permission(
        self,
        *,
        session_id: str,
        tool_call: S.ToolCallUpdate,
        options: list[S.PermissionOption],
    ) -> S.RequestPermissionResponse:
        self.perm_calls.append(
            {
                "session_id": session_id,
                "tool_call": tool_call,
                "options": options,
            }
        )
        if not self.perm_responses:
            return S.RequestPermissionResponse(outcome=S.DeniedOutcome())
        return self.perm_responses.pop(0)


def _allow(option_id: str = "allow_once") -> S.RequestPermissionResponse:
    return S.RequestPermissionResponse(outcome=S.AllowedOutcome(option_id=option_id))


def _reject(option_id: str = "reject_once") -> S.RequestPermissionResponse:
    return S.RequestPermissionResponse(outcome=S.AllowedOutcome(option_id=option_id))


def _cancel() -> S.RequestPermissionResponse:
    return S.RequestPermissionResponse(outcome=S.DeniedOutcome())


def _full_fs_caps() -> S.ClientCapabilities:
    return S.ClientCapabilities(
        fs=S.FileSystemCapabilities(read_text_file=True, write_text_file=True),
    )


# ---------------------------------------------------------------------------
# Review Focus #3: Path traversal & symlink escape confinement
# ---------------------------------------------------------------------------


async def test_rejects_path_traversal_and_symlink_escape_outside_cwd(tmp_path: Path) -> None:
    outside_secret = tmp_path / "secret.txt"
    outside_secret.write_text("TOP_SECRET=1\n", encoding="utf-8")
    outside_dir = tmp_path / "outside_dir"
    outside_dir.mkdir()
    (outside_dir / "hidden.txt").write_text("hidden\n", encoding="utf-8")

    cwd = tmp_path / "workspace"
    cwd.mkdir()
    (cwd / "sub").mkdir()
    (cwd / "ok.txt").write_text("inside\n", encoding="utf-8")

    # Symlinks inside cwd pointing outside cwd (file, dangling file, directory)
    file_symlink = cwd / "escape_file.txt"
    dangling_symlink = cwd / "escape_dangling.txt"
    dir_symlink = cwd / "escape_dir"
    symlinks_created = False
    try:
        file_symlink.symlink_to(outside_secret)
        dangling_symlink.symlink_to(tmp_path / "nonexistent_outside.txt")
        dir_symlink.symlink_to(outside_dir, target_is_directory=True)
        symlinks_created = True
    except OSError:
        # Windows without developer mode / symlink privileges
        symlinks_created = False

    gate = PermissionGate(default_mode_id="full_auto")
    conn = FakeFSConn(
        files={str(outside_secret.resolve()): "TOP_SECRET=1\n"},
        perm_responses=[_allow("allow_once")],
    )
    fs = ConfinedWorkspaceFS(
        session_id="sess-1",
        cwd=cwd,
        conn=conn,
        client_caps=_full_fs_caps(),
        permissions=gate,
    )

    bad_paths: list[str] = [
        "../secret.txt",
        "sub/../../secret.txt",
        str(outside_secret.resolve()),
        "/etc/passwd" if os.name != "nt" else r"C:\Windows\System32\drivers\etc\hosts",
        "bad\x00name.txt",
        "",
        "   ",
    ]
    if symlinks_created:
        bad_paths.extend(
            [
                "escape_file.txt",
                "escape_dangling.txt",
                "escape_dir",
                "escape_dir/hidden.txt",
                "escape_dir/brand_new.txt",
            ]
        )

    for bad in bad_paths:
        with pytest.raises((PermissionError, ValueError)):
            fs.resolve_confined_path(bad)

        with pytest.raises((PermissionError, ValueError)):
            await fs.call_tool("workspace.read_file", {"path": bad})

        with pytest.raises((PermissionError, ValueError)):
            await fs.call_tool(
                "workspace.edit_file",
                {"path": bad, "old_text": "TOP_SECRET=1", "new_text": "HACKED=1"},
            )

        with pytest.raises((PermissionError, ValueError)):
            await fs.call_tool(
                "workspace.write_file",
                {"path": bad, "content": "HACKED=1\n"},
            )

    # list_files must also reject traversal and symlinked directories escaping cwd
    for bad_dir in ["..", str(outside_dir.resolve())] + (["escape_dir"] if symlinks_created else []):
        with pytest.raises((PermissionError, ValueError)):
            await fs.call_tool("workspace.list_files", {"path": bad_dir})

    # list_files on cwd itself must omit escaping symlinks while keeping safe files
    listing, _ = await fs.call_tool("workspace.list_files", {})
    assert "ok.txt" in listing.splitlines()
    assert "escape_file.txt" not in listing
    assert "escape_dangling.txt" not in listing
    assert "escape_dir" not in listing
    assert "hidden.txt" not in listing

    # Zero RPCs or permission prompts were invoked, and outside files remain untouched
    assert conn.read_calls == []
    assert conn.write_calls == []
    assert conn.perm_calls == []
    assert outside_secret.read_text(encoding="utf-8") == "TOP_SECRET=1\n"
    assert not (tmp_path / "nonexistent_outside.txt").exists()
    assert not (outside_dir / "brand_new.txt").exists()


# ---------------------------------------------------------------------------
# Global constraint: No filename secret denylist
# ---------------------------------------------------------------------------


async def test_allows_dotfiles_like_env_inside_cwd_without_denylist(tmp_path: Path) -> None:
    cwd = tmp_path / "repo"
    cwd.mkdir()
    env_file = cwd / ".env"
    env_file.write_text("API_KEY=old_value\nDEBUG=0\n", encoding="utf-8")
    (cwd / ".npmrc").write_text("//registry.npmjs.org/:_authToken=abc\n", encoding="utf-8")

    gate = PermissionGate(default_mode_id="auto_edits")
    fs = ConfinedWorkspaceFS(
        session_id="sess-env",
        cwd=cwd,
        conn=None,
        client_caps=None,
        permissions=gate,
    )

    # Read .env cleanly
    read_text, read_diff = await fs.call_tool("workspace.read_file", {"path": ".env"})
    assert read_diff is None
    assert "API_KEY=old_value" in read_text

    # Edit .env cleanly
    edit_res, edit_diff = await fs.call_tool(
        "workspace.edit_file",
        {"path": ".env", "old_text": "API_KEY=old_value", "new_text": "API_KEY=new_value"},
    )
    assert ".env" in edit_res
    assert isinstance(edit_diff, S.FileEditToolCallContent)
    assert edit_diff.type == "diff"
    assert edit_diff.path == str(env_file.resolve())
    assert edit_diff.old_text == "API_KEY=old_value\nDEBUG=0\n"
    assert edit_diff.new_text == "API_KEY=new_value\nDEBUG=0\n"
    assert env_file.read_text(encoding="utf-8") == "API_KEY=new_value\nDEBUG=0\n"

    # Write .env.local cleanly
    write_res, write_diff = await fs.call_tool(
        "workspace.write_file",
        {"path": ".env.local", "content": "LOCAL_SECRET=123\n"},
    )
    assert ".env.local" in write_res
    assert isinstance(write_diff, S.FileEditToolCallContent)
    assert write_diff.old_text is None
    assert write_diff.new_text == "LOCAL_SECRET=123\n"
    assert (cwd / ".env.local").read_text(encoding="utf-8") == "LOCAL_SECRET=123\n"

    # list_files includes dotfiles without filtering them out
    listing, list_diff = await fs.call_tool("workspace.list_files", {})
    assert list_diff is None
    assert ".env" in listing
    assert ".env.local" in listing
    assert ".npmrc" in listing


# ---------------------------------------------------------------------------
# Native ACP fs/* routing, inline diff preview, and WorkspaceStateStore update
# ---------------------------------------------------------------------------


async def test_routes_through_acp_client_fs_rpc_when_supported_and_emits_diff(
    tmp_path: Path,
) -> None:
    cwd = tmp_path / "project"
    cwd.mkdir()
    app_path = (cwd / "src" / "app.py").resolve()
    app_path.parent.mkdir(parents=True)
    app_path.write_text("line1\nvalue = 1\nline3\n", encoding="utf-8")

    ws_store = WorkspaceStateStore(tmp_path / "workspaces.json")
    ws_store.set(
        cwd,
        {
            "cwd": str(cwd.resolve()),
            "slug": "project-12345678",
            "remote_root": "workspace/projects/project-12345678",
            "files": {
                "src/app.py": {
                    "sha256": "0" * 64,
                    "size": 1,
                    "mtime_ns": 1,
                }
            },
        },
    )

    gate = PermissionGate(default_mode_id="ask")
    conn = FakeFSConn(
        files={str(app_path): "line1\nvalue = 1\nline3\n"},
        perm_responses=[_allow("allow_once"), _allow("allow_once")],
    )
    fs = ConfinedWorkspaceFS(
        session_id="sess-rpc",
        cwd=cwd,
        conn=conn,
        client_caps=_full_fs_caps(),
        permissions=gate,
        workspace_store=ws_store,
    )

    # 1. workspace.read_file routes through conn.read_text_file with line & limit
    text, diff_none = await fs.call_tool(
        "workspace.read_file",
        {"path": "src/app.py", "line": 2, "limit": 1},
    )
    assert diff_none is None
    assert text == "value = 1\n"
    assert len(conn.read_calls) == 1
    assert conn.read_calls[0]["session_id"] == "sess-rpc"
    assert conn.read_calls[0]["path"] == str(app_path)
    assert conn.read_calls[0]["line"] == 2
    assert conn.read_calls[0]["limit"] == 1

    # 2. workspace.edit_file reads via RPC, prompts with FileEditToolCallContent + ToolCallLocation, writes via RPC
    result_text, diff = await fs.call_tool(
        "workspace.edit_file",
        {
            "path": "src/app.py",
            "old_text": "value = 1",
            "new_text": "value = 42",
        },
    )
    assert "src/app.py" in result_text
    assert isinstance(diff, S.FileEditToolCallContent)
    assert diff.type == "diff"
    assert diff.path == str(app_path)
    assert diff.old_text == "line1\nvalue = 1\nline3\n"
    assert diff.new_text == "line1\nvalue = 42\nline3\n"

    # Permission prompt received exact diff and location
    assert len(conn.perm_calls) == 1
    tc: S.ToolCallUpdate = conn.perm_calls[0]["tool_call"]
    assert tc.kind == "edit"
    assert tc.content == [diff]
    assert tc.locations == [S.ToolCallLocation(path=str(app_path), line=2)]

    # Client write_text_file was invoked with exact session_id, path, content
    assert len(conn.write_calls) == 1
    assert conn.write_calls[0]["session_id"] == "sess-rpc"
    assert conn.write_calls[0]["path"] == str(app_path)
    assert conn.write_calls[0]["content"] == "line1\nvalue = 42\nline3\n"

    # WorkspaceStateStore hash updated with exact sha256, size, mtime_ns
    updated_state = ws_store.get(cwd)
    entry = updated_state["files"]["src/app.py"]
    expected_bytes = b"line1\nvalue = 42\nline3\n"
    assert entry["sha256"] == hashlib.sha256(expected_bytes).hexdigest()
    assert entry["size"] == len(expected_bytes)
    assert isinstance(entry["mtime_ns"], int) and entry["mtime_ns"] > 0

    # 3. workspace.write_file creating a new file via RPC passes old_text=None
    new_file_path = (cwd / "src" / "new_mod.py").resolve()
    w_text, w_diff = await fs.call_tool(
        "workspace.write_file",
        {"path": "src/new_mod.py", "content": "x = 99\n"},
    )
    assert "src/new_mod.py" in w_text
    assert isinstance(w_diff, S.FileEditToolCallContent)
    assert w_diff.type == "diff"
    assert w_diff.path == str(new_file_path)
    assert w_diff.old_text is None
    assert w_diff.new_text == "x = 99\n"
    assert len(conn.perm_calls) == 2
    assert conn.perm_calls[1]["tool_call"].content == [w_diff]
    assert len(conn.write_calls) == 2
    assert conn.write_calls[1]["path"] == str(new_file_path)
    assert conn.write_calls[1]["content"] == "x = 99\n"
    assert ws_store.get(cwd)["files"]["src/new_mod.py"]["sha256"] == hashlib.sha256(b"x = 99\n").hexdigest()


# ---------------------------------------------------------------------------
# Local disk fallback & permission denial handling
# ---------------------------------------------------------------------------


async def test_falls_back_to_local_disk_when_client_fs_absent_and_respects_denial(
    tmp_path: Path,
) -> None:
    cwd = tmp_path / "local_repo"
    cwd.mkdir()
    target = cwd / "hello.txt"
    target.write_text("alpha\nbeta\ngamma\n", encoding="utf-8")

    ws_store = WorkspaceStateStore(tmp_path / "workspaces.json")
    ws_store.set(
        cwd,
        {
            "cwd": str(cwd.resolve()),
            "slug": "local-repo-abcdef12",
            "remote_root": "workspace/projects/local-repo-abcdef12",
            "files": {
                "hello.txt": {
                    "sha256": hashlib.sha256(b"alpha\nbeta\ngamma\n").hexdigest(),
                    "size": len(b"alpha\nbeta\ngamma\n"),
                    "mtime_ns": 1,
                }
            },
        },
    )

    gate = PermissionGate(default_mode_id="ask")
    conn = FakeFSConn(
        perm_responses=[
            _reject("reject_once"),
            _cancel(),
            _allow("allow_once"),
            _allow("allow_once"),
        ]
    )
    # Client advertises fs capabilities as False
    no_fs_caps = S.ClientCapabilities(
        fs=S.FileSystemCapabilities(read_text_file=False, write_text_file=False),
    )
    fs = ConfinedWorkspaceFS(
        session_id="sess-disk",
        cwd=cwd,
        conn=conn,
        client_caps=no_fs_caps,
        permissions=gate,
        workspace_store=ws_store,
    )

    # Read from disk with line & limit
    sliced, diff_none = await fs.call_tool(
        "workspace.read_file",
        {"path": "hello.txt", "line": 2, "limit": 2},
    )
    assert diff_none is None
    assert sliced == "beta\ngamma\n"
    assert conn.read_calls == []

    # 1. Denied edit must NOT modify disk or workspace store
    with pytest.raises(PermissionError, match="denied"):
        await fs.call_tool(
            "workspace.edit_file",
            {"path": "hello.txt", "old_text": "beta", "new_text": "BETA"},
        )
    assert target.read_text(encoding="utf-8") == "alpha\nbeta\ngamma\n"
    assert conn.write_calls == []
    assert ws_store.get(cwd)["files"]["hello.txt"]["sha256"] == hashlib.sha256(b"alpha\nbeta\ngamma\n").hexdigest()

    # 2. Cancelled write must NOT create file on disk
    with pytest.raises(PermissionError, match="cancelled"):
        await fs.call_tool(
            "workspace.write_file",
            {"path": "nested/created.txt", "content": "nope\n"},
        )
    assert not (cwd / "nested" / "created.txt").exists()

    # 3. Pre-set cancel_ev aborts before prompting or touching disk
    cancel_ev = asyncio.Event()
    cancel_ev.set()
    perm_before = len(conn.perm_calls)
    with pytest.raises(PermissionError, match="cancelled"):
        await fs.call_tool(
            "workspace.edit_file",
            {"path": "hello.txt", "old_text": "beta", "new_text": "BETA"},
            cancel_ev=cancel_ev,
        )
    assert len(conn.perm_calls) == perm_before
    assert target.read_text(encoding="utf-8") == "alpha\nbeta\ngamma\n"

    # 4. Allowed edit mutates disk and updates WorkspaceStateStore
    msg, edit_diff = await fs.call_tool(
        "workspace.edit_file",
        {"path": "hello.txt", "old_text": "beta", "new_text": "BETA"},
    )
    assert "hello.txt" in msg
    assert isinstance(edit_diff, S.FileEditToolCallContent)
    assert target.read_text(encoding="utf-8") == "alpha\nBETA\ngamma\n"
    assert conn.write_calls == []
    assert ws_store.get(cwd)["files"]["hello.txt"]["sha256"] == hashlib.sha256(b"alpha\nBETA\ngamma\n").hexdigest()

    # 5. Allowed write creates missing parent directories on disk
    w_msg, w_diff = await fs.call_tool(
        "workspace.write_file",
        {"path": "nested/dir/new.txt", "content": "fresh\n"},
    )
    assert "nested/dir/new.txt" in w_msg
    assert isinstance(w_diff, S.FileEditToolCallContent)
    assert w_diff.old_text is None
    assert (cwd / "nested" / "dir" / "new.txt").read_text(encoding="utf-8") == "fresh\n"
    assert ws_store.get(cwd)["files"]["nested/dir/new.txt"]["sha256"] == hashlib.sha256(b"fresh\n").hexdigest()

    # 6. Overwriting an existing file populates old_text in FileEditToolCallContent
    conn.perm_responses.append(_allow("allow_once"))
    ow_msg, ow_diff = await fs.call_tool(
        "workspace.write_file",
        {"path": "hello.txt", "content": "replaced\n"},
    )
    assert "Wrote hello.txt" in ow_msg
    assert isinstance(ow_diff, S.FileEditToolCallContent)
    assert ow_diff.old_text == "alpha\nBETA\ngamma\n"
    assert ow_diff.new_text == "replaced\n"
    assert target.read_text(encoding="utf-8") == "replaced\n"


# ---------------------------------------------------------------------------
# Tool descriptors, list_files, edit edge cases, RPC -32601 fallback
# ---------------------------------------------------------------------------


async def test_descriptors_list_files_edit_validation_and_rpc_method_not_found_fallback(
    tmp_path: Path,
) -> None:
    cwd = tmp_path / "repo"
    cwd.mkdir()
    (cwd / "a.py").write_text("foo\nfoo\n", encoding="utf-8")
    (cwd / "b.txt").write_text("hello\n", encoding="utf-8")
    (cwd / "sub").mkdir()
    (cwd / "sub" / "c.py").write_text("bar\n", encoding="utf-8")
    (cwd / ".git").mkdir()
    (cwd / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")

    # Workspace store has NO entry for cwd -> should remain empty after writes
    ws_store = WorkspaceStateStore(tmp_path / "empty_ws.json")
    gate = PermissionGate(default_mode_id="auto_edits")
    conn = FakeFSConn(
        read_error=acp.RequestError(-32601, "Method not found"),
        write_error=acp.RequestError(-32601, "Method not found"),
    )
    fs = ConfinedWorkspaceFS(
        session_id="sess-misc",
        cwd=cwd,
        conn=conn,
        client_caps=_full_fs_caps(),
        permissions=gate,
        workspace_store=ws_store,
    )

    # Tool descriptors
    tools = fs.list_tools()
    tool_names = [t["name"] for t in tools]
    assert set(tool_names) == set(WORKSPACE_TOOL_NAMES)
    assert set(tool_names) == {
        "workspace.read_file",
        "workspace.edit_file",
        "workspace.write_file",
        "workspace.list_files",
    }
    for descriptor in tools:
        assert descriptor["description"]
        assert descriptor["inputSchema"]["type"] == "object"

    # RPC -32601 falls back cleanly to local disk for both read and edit
    content, _ = await fs.call_tool("workspace.read_file", {"path": "a.py"})
    assert content == "foo\nfoo\n"

    # Ambiguous edit without replace_all raises ValueError
    with pytest.raises(ValueError, match="matched 2 times"):
        await fs.call_tool(
            "workspace.edit_file",
            {"path": "a.py", "old_text": "foo", "new_text": "baz"},
        )

    # Missing old_text raises ValueError
    with pytest.raises(ValueError, match="not found"):
        await fs.call_tool(
            "workspace.edit_file",
            {"path": "a.py", "old_text": "does_not_exist", "new_text": "baz"},
        )

    # replace_all=True succeeds via fallback disk write
    msg, diff = await fs.call_tool(
        "workspace.edit_file",
        {"path": "a.py", "old_text": "foo", "new_text": "baz", "replace_all": True},
    )
    assert "2 replacements" in msg
    assert diff is not None and diff.new_text == "baz\nbaz\n"
    assert (cwd / "a.py").read_text(encoding="utf-8") == "baz\nbaz\n"

    # WorkspaceStateStore stayed untouched because cwd had no prior entry
    assert ws_store.get(cwd) == {}

    # list_files recursive + pattern + non-recursive + truncation
    py_only, _ = await fs.call_tool("workspace.list_files", {"pattern": "*.py"})
    assert py_only.splitlines() == ["a.py", "sub/c.py"]

    top_only, _ = await fs.call_tool("workspace.list_files", {"recursive": False})
    assert "a.py" in top_only.splitlines()
    assert "b.txt" in top_only.splitlines()
    assert "sub/" in top_only.splitlines()
    assert "sub/c.py" not in top_only.splitlines()

    capped, _ = await fs.call_tool("workspace.list_files", {"max_entries": 1})
    assert "... (+2 more entries)" in capped

    # Unknown tool raises ValueError
    with pytest.raises(ValueError, match="Unknown workspace tool"):
        await fs.call_tool("workspace.delete_file", {"path": "a.py"})


async def test_strict_bool_validation_and_threaded_list_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading

    cwd = tmp_path / "strict-repo"
    cwd.mkdir()
    (cwd / "dup.txt").write_text("x\nx\n", encoding="utf-8")
    (cwd / "sub").mkdir()
    (cwd / "sub" / "nested.txt").write_text("hi\n", encoding="utf-8")

    gate = PermissionGate(default_mode_id="auto_edits")
    fs = ConfinedWorkspaceFS(
        session_id="sess-strict",
        cwd=cwd,
        conn=None,
        client_caps=None,
        permissions=gate,
    )

    # Non-boolean replace_all (including string "false") must raise ValueError.
    for bad_bool in ("false", "true", 1, 0, None):
        with pytest.raises(ValueError, match="replace_all must be a boolean"):
            await fs.call_tool(
                "workspace.edit_file",
                {"path": "dup.txt", "old_text": "x", "new_text": "y", "replace_all": bad_bool},
            )
        with pytest.raises(ValueError, match="replace_all must be a boolean"):
            await fs.edit_file("dup.txt", "x", "y", replace_all=bad_bool)  # type: ignore[arg-type]

    # File remains untouched after rejected edits.
    assert (cwd / "dup.txt").read_text(encoding="utf-8") == "x\nx\n"

    # Non-boolean recursive (including string "false") must raise ValueError.
    for bad_bool in ("false", "true", 1, 0, None):
        with pytest.raises(ValueError, match="recursive must be a boolean"):
            await fs.call_tool("workspace.list_files", {"recursive": bad_bool})
        with pytest.raises(ValueError, match="recursive must be a boolean"):
            await fs.list_files(".", recursive=bad_bool)  # type: ignore[arg-type]

    # list_files offloads its directory walk to a worker thread via asyncio.to_thread.
    loop_thread_id = threading.get_ident()
    walk_thread_ids: list[int] = []
    real_walk = os.walk

    def _spy_walk(*args: Any, **kwargs: Any) -> Any:
        walk_thread_ids.append(threading.get_ident())
        return real_walk(*args, **kwargs)

    monkeypatch.setattr(os, "walk", _spy_walk)
    listing, _ = await fs.call_tool("workspace.list_files", {"recursive": True})
    assert "dup.txt" in listing
    assert "sub/nested.txt" in listing
    assert walk_thread_ids
    assert all(tid != loop_thread_id for tid in walk_thread_ids)
