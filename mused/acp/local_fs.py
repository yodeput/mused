"""Confined local workspace FS tools with native ACP ``fs/*`` routing and inline diffs.

All operations strictly confine paths to the active session's resolved ``cwd``
(rejecting path traversal, outside absolute paths, NUL bytes, and symlinks
whose targets resolve outside ``cwd``). By design, this module intentionally
never enforces any filename secret denylist so dotfiles such as ``.env`` inside
``cwd`` remain readable and editable.
"""

from __future__ import annotations

import asyncio
import copy
import fnmatch
import hashlib
import os
import stat
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import acp
import acp.schema as S

from mused.acp.permissions import GIT_METADATA_WARNING, PermissionGate, touches_git_dir
from mused.core.workspace import DEFAULT_EXCLUDED_DIRS, WorkspaceStateStore

WORKSPACE_TOOL_NAMES: tuple[str, ...] = (
    "workspace.read_file",
    "workspace.edit_file",
    "workspace.write_file",
    "workspace.list_files",
)
_WORKSPACE_TOOL_SET: frozenset[str] = frozenset(WORKSPACE_TOOL_NAMES)

DEFAULT_LIST_MAX_ENTRIES = 200

_TOOL_DESCRIPTORS: tuple[dict[str, Any], ...] = (
    {
        "name": "workspace.read_file",
        "description": (
            "Read a UTF-8 text file inside the active session workspace directory (cwd), "
            "optionally slicing by 1-based starting line and line limit."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Relative or absolute file path inside the session workspace.",
                },
                "line": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Optional 1-based starting line number.",
                },
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Optional maximum number of lines to return.",
                },
            },
            "required": ["path"],
        },
    },
    {
        "name": "workspace.edit_file",
        "description": (
            "Replace exact text in an existing file inside the active session workspace "
            "directory (cwd), emitting an inline ACP diff and checking edit permission first."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Relative or absolute file path inside the session workspace.",
                },
                "old_text": {
                    "type": "string",
                    "description": "Exact existing text to replace.",
                },
                "new_text": {
                    "type": "string",
                    "description": "Replacement text.",
                },
                "replace_all": {
                    "type": "boolean",
                    "description": (
                        "If true, replace every occurrence of old_text instead of requiring "
                        "a unique match."
                    ),
                    "default": False,
                },
            },
            "required": ["path", "old_text", "new_text"],
        },
    },
    {
        "name": "workspace.write_file",
        "description": (
            "Create or overwrite a UTF-8 text file inside the active session workspace "
            "directory (cwd), emitting an inline ACP diff and checking edit permission first."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Relative or absolute file path inside the session workspace.",
                },
                "content": {
                    "type": "string",
                    "description": "Full UTF-8 text content to write to the file.",
                },
            },
            "required": ["path", "content"],
        },
    },
    {
        "name": "workspace.list_files",
        "description": (
            "List files and directories inside the active session workspace directory (cwd), "
            "optionally filtered by subdirectory or glob pattern."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "description": (
                        "Optional relative or absolute directory path inside the session "
                        "workspace (defaults to '.')."
                    ),
                    "default": ".",
                },
                "pattern": {
                    "type": "string",
                    "description": "Optional glob pattern to filter entries (e.g. '*.py').",
                },
                "recursive": {
                    "type": "boolean",
                    "description": "Walk subdirectories recursively (default: true).",
                    "default": True,
                },
                "max_entries": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Maximum number of entries to return (default: 200).",
                    "default": DEFAULT_LIST_MAX_ENTRIES,
                },
            },
            "required": [],
        },
    },
)


def is_workspace_tool(tool_name: str) -> bool:
    """Return True if ``tool_name`` is one of the built-in confined workspace tools."""
    return tool_name in _WORKSPACE_TOOL_SET


def _validate_positive_int(value: Any, name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be an integer >= 1")
    return value


def _validate_bool(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a boolean")  # noqa: TRY004
    return value


def _extract_read_content(response: Any) -> str:
    if isinstance(response, str):
        return response
    if isinstance(response, Mapping):
        val = response.get("content")
        return "" if val is None else str(val)
    val = getattr(response, "content", None)
    return "" if val is None else str(val)


def _is_method_not_found(exc: BaseException) -> bool:
    return isinstance(exc, NotImplementedError) or (
        isinstance(exc, acp.RequestError) and getattr(exc, "code", None) == -32601
    )


def _slice_lines(text: str, *, line: int | None, limit: int | None) -> str:
    if line is None and limit is None:
        return text
    lines = text.splitlines(keepends=True)
    start_idx = (line - 1) if line is not None else 0
    end_idx = (start_idx + limit) if limit is not None else None
    return "".join(lines[start_idx:end_idx])


def _atomic_write_text(path: Path, content: str) -> None:
    """Atomically write UTF-8 text to ``path`` while preserving existing POSIX mode."""
    path.parent.mkdir(parents=True, exist_ok=True)
    existing_mode: int | None = None
    if os.name != "nt" and path.exists():
        try:
            existing_mode = stat.S_IMODE(path.stat().st_mode)
        except OSError:
            existing_mode = None

    raw_bytes = content.encode("utf-8")
    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=str(path.parent),
            prefix=".mused-fs-",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = fh.name
            fh.write(raw_bytes)
            fh.flush()
        if existing_mode is not None and tmp_path is not None:
            try:
                os.chmod(tmp_path, existing_mode)
            except OSError:
                pass
        assert tmp_path is not None
        os.replace(tmp_path, path)
    except BaseException:
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def _is_excluded_walk_dir(name: str) -> bool:
    return name in DEFAULT_EXCLUDED_DIRS or name.endswith(".egg-info")


def _git_warning_content() -> list[S.ContentToolCallContent]:
    return [
        S.ContentToolCallContent(
            type="content",
            content=S.TextContentBlock(type="text", text=GIT_METADATA_WARNING),
        )
    ]


class ConfinedWorkspaceFS:
    """Session-scoped, ``cwd``-confined local file tools using native ACP ``fs/*`` & diffs."""

    def __init__(
        self,
        session_id: str,
        cwd: Path | str,
        conn: Any,
        client_caps: Any,
        permissions: PermissionGate,
        workspace_store: WorkspaceStateStore | None = None,
    ) -> None:
        self.session_id = session_id
        self.cwd = Path(os.path.expanduser(str(cwd))).resolve()
        self.conn = conn
        self.client_caps = client_caps
        self.permissions = permissions
        self.workspace_store = workspace_store

    # ------------------------------------------------------------------
    # Capabilities & confinement
    # ------------------------------------------------------------------

    def _fs_capability(self, snake_name: str, camel_name: str) -> bool:
        if self.conn is None or self.client_caps is None:
            return False
        fs = (
            self.client_caps.get("fs")
            if isinstance(self.client_caps, Mapping)
            else getattr(self.client_caps, "fs", None)
        )
        if fs is None:
            return False
        if isinstance(fs, Mapping):
            val = fs.get(snake_name) if snake_name in fs else fs.get(camel_name)
        else:
            val = getattr(fs, snake_name, None)
            if val is None:
                val = getattr(fs, camel_name, None)
        return bool(val)

    def supports_client_read(self) -> bool:
        """Return True if the ACP client advertises and exposes ``fs/read_text_file``."""
        return self._fs_capability("read_text_file", "readTextFile") and callable(
            getattr(self.conn, "read_text_file", None)
        )

    def supports_client_write(self) -> bool:
        """Return True if the ACP client advertises and exposes ``fs/write_text_file``."""
        return self._fs_capability("write_text_file", "writeTextFile") and callable(
            getattr(self.conn, "write_text_file", None)
        )

    def resolve_confined_path(self, rel_or_abs: str | Path) -> Path:
        """Resolve ``rel_or_abs`` and verify it stays strictly within ``self.cwd``.

        Rejects empty paths, NUL bytes, ``..`` escapes, outside absolute paths,
        and symlinks whose resolved target escapes ``self.cwd``. Intentionally
        imposes no filename secret denylist.
        """
        if isinstance(rel_or_abs, Path):
            raw = str(rel_or_abs)
        elif isinstance(rel_or_abs, str):
            raw = rel_or_abs
        else:
            raise TypeError("path must be a string")

        if "\x00" in raw:
            raise ValueError("path must not contain NUL bytes")
        if not raw or not raw.strip():
            raise ValueError("path must not be empty")

        expanded = os.path.expanduser(raw) if raw == "~" or raw.startswith(("~/", "~\\")) else raw
        path_obj = Path(expanded)

        # Reject Windows drive-relative paths (e.g. "C:foo") that are neither pure relative nor absolute.
        if path_obj.drive and not path_obj.is_absolute():
            raise PermissionError(f"Drive-relative path is not permitted: {rel_or_abs!r}")

        candidate = path_obj if path_obj.is_absolute() else (self.cwd / path_obj)
        try:
            resolved = candidate.resolve(strict=False)
        except (OSError, RuntimeError) as exc:
            raise PermissionError(f"Unable to resolve path safely inside workspace: {rel_or_abs!r}") from exc

        if not resolved.is_relative_to(self.cwd):
            raise PermissionError(f"Path escapes session workspace root: {rel_or_abs!r}")
        return resolved

    def _display_path(self, resolved: Path) -> str:
        rel = resolved.relative_to(self.cwd).as_posix()
        return rel if rel and rel != "." else "."

    # ------------------------------------------------------------------
    # Tool registry & dispatch
    # ------------------------------------------------------------------

    @staticmethod
    def list_tools() -> list[dict[str, Any]]:
        """Return MCP-compatible descriptors for all confined workspace tools."""
        return [copy.deepcopy(spec) for spec in _TOOL_DESCRIPTORS]

    async def call_tool(
        self,
        tool_name: str,
        arguments: Mapping[str, Any] | None = None,
        *,
        tool_call_id: str | None = None,
        cancel_ev: asyncio.Event | None = None,
    ) -> tuple[str, S.FileEditToolCallContent | None]:
        """Dispatch a confined workspace tool call and return ``(result_text, diff_content)``."""
        args = dict(arguments) if isinstance(arguments, Mapping) else {}
        if tool_name == "workspace.read_file":
            if "path" not in args:
                raise ValueError("workspace.read_file requires 'path'")
            return await self.read_file(
                args["path"],
                line=args.get("line"),
                limit=args.get("limit"),
            )
        if tool_name == "workspace.edit_file":
            for req in ("path", "old_text", "new_text"):
                if req not in args:
                    raise ValueError(f"workspace.edit_file requires '{req}'")
            return await self.edit_file(
                args["path"],
                args["old_text"],
                args["new_text"],
                replace_all=_validate_bool(args.get("replace_all", False), "replace_all"),
                tool_call_id=tool_call_id,
                cancel_ev=cancel_ev,
            )
        if tool_name == "workspace.write_file":
            for req in ("path", "content"):
                if req not in args:
                    raise ValueError(f"workspace.write_file requires '{req}'")
            return await self.write_file(
                args["path"],
                args["content"],
                tool_call_id=tool_call_id,
                cancel_ev=cancel_ev,
            )
        if tool_name == "workspace.list_files":
            return await self.list_files(
                path=args.get("path", "."),
                pattern=args.get("pattern"),
                recursive=_validate_bool(args.get("recursive", True), "recursive"),
                max_entries=args.get("max_entries", DEFAULT_LIST_MAX_ENTRIES),
            )
        raise ValueError(f"Unknown workspace tool: {tool_name!r}")

    # ------------------------------------------------------------------
    # Low-level read/write & workspace hash updates
    # ------------------------------------------------------------------

    async def _read_text(
        self,
        resolved: Path,
        *,
        line: int | None = None,
        limit: int | None = None,
    ) -> str:
        if resolved.is_dir():
            raise IsADirectoryError(f"Path is a directory: {self._display_path(resolved)}")

        if self.supports_client_read():
            try:
                resp = await self.conn.read_text_file(
                    session_id=self.session_id,
                    path=str(resolved),
                    line=line,
                    limit=limit,
                )
                return _extract_read_content(resp)
            except (NotImplementedError, acp.RequestError) as exc:
                if not _is_method_not_found(exc):
                    raise

        if not resolved.exists():
            raise FileNotFoundError(f"File not found: {self._display_path(resolved)}")
        text = resolved.read_text(encoding="utf-8", errors="replace")
        return _slice_lines(text, line=line, limit=limit)

    async def _read_optional_existing_text(self, resolved: Path) -> str | None:
        if resolved.exists() and resolved.is_dir():
            raise IsADirectoryError(f"Path is a directory: {self._display_path(resolved)}")

        if self.supports_client_read():
            try:
                resp = await self.conn.read_text_file(
                    session_id=self.session_id,
                    path=str(resolved),
                )
                return _extract_read_content(resp)
            except FileNotFoundError:
                return None
            except (NotImplementedError, acp.RequestError) as exc:
                if _is_method_not_found(exc):
                    pass
                elif not resolved.exists():
                    return None
                else:
                    raise

        if not resolved.exists():
            return None
        return resolved.read_text(encoding="utf-8", errors="replace")

    async def _write_text(self, resolved: Path, content: str) -> None:
        if resolved.exists() and resolved.is_dir():
            raise IsADirectoryError(f"Path is a directory: {self._display_path(resolved)}")

        if self.supports_client_write():
            try:
                await self.conn.write_text_file(
                    session_id=self.session_id,
                    path=str(resolved),
                    content=content,
                )
                return
            except (NotImplementedError, acp.RequestError) as exc:
                if not _is_method_not_found(exc):
                    raise

        # Re-verify parent confinement before creating missing directories on disk.
        parent_resolved = resolved.parent.resolve(strict=False)
        if not parent_resolved.is_relative_to(self.cwd):
            raise PermissionError(f"Parent directory escapes session workspace root: {resolved}")
        _atomic_write_text(resolved, content)

    def _update_workspace_hash(self, resolved: Path, content: str) -> None:
        if self.workspace_store is None:
            return
        state = self.workspace_store.get(self.cwd)
        if not state:
            return

        rel_posix = resolved.relative_to(self.cwd).as_posix()
        raw_bytes = content.encode("utf-8")
        digest = hashlib.sha256(raw_bytes).hexdigest()
        size = len(raw_bytes)
        mtime_ns = time.time_ns()
        if resolved.is_file():
            try:
                st = resolved.stat()
                if int(st.st_size) == size:
                    mtime_ns = int(st.st_mtime_ns)
            except OSError:
                pass

        prev_files = state.get("files") if isinstance(state.get("files"), Mapping) else {}
        files = {str(k): dict(v) for k, v in prev_files.items() if isinstance(v, Mapping)}
        files[rel_posix] = {
            "sha256": digest,
            "size": size,
            "mtime_ns": mtime_ns,
        }
        updated_state = dict(state)
        updated_state["files"] = files
        updated_state["updated_at"] = time.time()
        self.workspace_store.set(self.cwd, updated_state)

    # ------------------------------------------------------------------
    # Built-in workspace tools
    # ------------------------------------------------------------------

    async def read_file(
        self,
        path: str,
        *,
        line: int | None = None,
        limit: int | None = None,
    ) -> tuple[str, None]:
        """Read a confined workspace file via ACP ``fs/read_text_file`` or local disk."""
        resolved = self.resolve_confined_path(path)
        valid_line = _validate_positive_int(line, "line")
        valid_limit = _validate_positive_int(limit, "limit")
        text = await self._read_text(resolved, line=valid_line, limit=valid_limit)
        return (text, None)

    async def edit_file(
        self,
        path: str,
        old_text: str,
        new_text: str,
        *,
        replace_all: bool = False,
        tool_call_id: str | None = None,
        cancel_ev: asyncio.Event | None = None,
    ) -> tuple[str, S.FileEditToolCallContent]:
        """Edit an existing confined workspace file after permission check with inline diff."""
        resolved = self.resolve_confined_path(path)
        replace_all = _validate_bool(replace_all, "replace_all")
        if not isinstance(old_text, str):
            raise TypeError("old_text must be a string")
        if not old_text:
            raise ValueError("old_text must be a non-empty string")
        if not isinstance(new_text, str):
            raise TypeError("new_text must be a string")

        current_text = await self._read_text(resolved)
        occurrences = current_text.count(old_text)
        rel_display = self._display_path(resolved)
        if occurrences == 0:
            raise ValueError(f"old_text not found in {rel_display}")
        if occurrences > 1 and not replace_all:
            raise ValueError(
                f"old_text matched {occurrences} times in {rel_display}; "
                "set replace_all=true or provide more surrounding context"
            )

        updated_text = (
            current_text.replace(old_text, new_text)
            if replace_all
            else current_text.replace(old_text, new_text, 1)
        )
        match_idx = current_text.find(old_text)
        first_line = current_text.count("\n", 0, match_idx) + 1

        diff = S.FileEditToolCallContent(
            type="diff",
            path=str(resolved),
            old_text=current_text,
            new_text=updated_text,
        )
        location = S.ToolCallLocation(path=str(resolved), line=first_line)

        git_meta = touches_git_dir(resolved, self.cwd)
        edit_raw_input: dict[str, Any] = {
            "path": rel_display,
            "old_text": old_text,
            "new_text": new_text,
            "replace_all": bool(replace_all),
        }
        if git_meta:
            edit_raw_input["warning"] = GIT_METADATA_WARNING

        decision = await self.permissions.check(
            self.session_id,
            "local_edit",
            conn=self.conn,
            title=(
                f"WARNING (.git metadata): Edit {rel_display}" if git_meta else f"Edit {rel_display}"
            ),
            tool_call_id=tool_call_id,
            diff_content=diff,
            content=_git_warning_content() if git_meta else None,
            locations=[location],
            raw_input=edit_raw_input,
            cancel_ev=cancel_ev,
            force_prompt=git_meta,
        )
        if not decision.allowed:
            reason = "cancelled" if decision.cancelled else "denied"
            raise PermissionError(f"Local edit {reason} by user for {rel_display}")

        await self._write_text(resolved, updated_text)
        self._update_workspace_hash(resolved, updated_text)

        replaced_count = occurrences if replace_all else 1
        noun = "replacement" if replaced_count == 1 else "replacements"
        return (f"Edited {rel_display} ({replaced_count} {noun}).", diff)

    async def write_file(
        self,
        path: str,
        content: str,
        *,
        tool_call_id: str | None = None,
        cancel_ev: asyncio.Event | None = None,
    ) -> tuple[str, S.FileEditToolCallContent]:
        """Create or overwrite a confined workspace file after permission check with inline diff."""
        resolved = self.resolve_confined_path(path)
        if not isinstance(content, str):
            raise TypeError("content must be a string")

        old_text = await self._read_optional_existing_text(resolved)
        rel_display = self._display_path(resolved)

        diff = S.FileEditToolCallContent(
            type="diff",
            path=str(resolved),
            old_text=old_text,
            new_text=content,
        )
        location = S.ToolCallLocation(path=str(resolved), line=1)

        verb = "Create" if old_text is None else "Write"
        byte_len = len(content.encode("utf-8"))
        git_meta = touches_git_dir(resolved, self.cwd)
        write_raw_input: dict[str, Any] = {"path": rel_display, "bytes": byte_len}
        if git_meta:
            write_raw_input["warning"] = GIT_METADATA_WARNING
        decision = await self.permissions.check(
            self.session_id,
            "local_edit",
            conn=self.conn,
            title=(
                f"WARNING (.git metadata): {verb} {rel_display}" if git_meta else f"{verb} {rel_display}"
            ),
            tool_call_id=tool_call_id,
            diff_content=diff,
            content=_git_warning_content() if git_meta else None,
            locations=[location],
            raw_input=write_raw_input,
            cancel_ev=cancel_ev,
            force_prompt=git_meta,
        )
        if not decision.allowed:
            reason = "cancelled" if decision.cancelled else "denied"
            raise PermissionError(f"Local write {reason} by user for {rel_display}")

        await self._write_text(resolved, content)
        self._update_workspace_hash(resolved, content)

        past = "Created" if old_text is None else "Wrote"
        return (f"{past} {rel_display} ({byte_len} bytes).", diff)

    async def list_files(
        self,
        path: str | None = ".",
        *,
        pattern: str | None = None,
        recursive: bool = True,
        max_entries: int = DEFAULT_LIST_MAX_ENTRIES,
    ) -> tuple[str, None]:
        """List confined files/directories inside ``self.cwd`` without any secret denylist."""
        raw_target = "." if (path is None or (isinstance(path, str) and not path.strip())) else path
        resolved = self.resolve_confined_path(raw_target)
        recursive = _validate_bool(recursive, "recursive")
        valid_max = _validate_positive_int(max_entries, "max_entries")
        assert valid_max is not None

        if pattern is not None and not isinstance(pattern, str):
            raise TypeError("pattern must be a string")

        def _walk_entries() -> list[str]:
            if not resolved.exists():
                raise FileNotFoundError(f"Directory not found: {self._display_path(resolved)}")
            if not resolved.is_dir():
                raise NotADirectoryError(f"Path is not a directory: {self._display_path(resolved)}")

            entries: list[str] = []

            def _confined_entry(entry: Path) -> bool:
                try:
                    return entry.resolve(strict=False).is_relative_to(self.cwd)
                except (OSError, RuntimeError):
                    return False

            def _matches_pattern(rel_posix: str, name: str) -> bool:
                if not pattern:
                    return True
                clean_rel = rel_posix.rstrip("/")
                return fnmatch.fnmatchcase(clean_rel, pattern) or fnmatch.fnmatchcase(name, pattern)

            if not recursive:
                for child in sorted(resolved.iterdir(), key=lambda p: p.name):
                    if not _confined_entry(child):
                        continue
                    is_dir = child.is_dir()
                    rel_posix = child.relative_to(self.cwd).as_posix()
                    display = f"{rel_posix}/" if is_dir else rel_posix
                    if _matches_pattern(rel_posix, child.name):
                        entries.append(display)
            else:
                for dirpath, dirnames, filenames in os.walk(resolved):
                    cur_dir = Path(dirpath)
                    kept_dirs: list[str] = []
                    for dname in sorted(dirnames):
                        if _is_excluded_walk_dir(dname):
                            continue
                        dpath = cur_dir / dname
                        if not _confined_entry(dpath):
                            continue
                        kept_dirs.append(dname)
                    dirnames[:] = kept_dirs

                    for fname in sorted(filenames):
                        fpath = cur_dir / fname
                        if not _confined_entry(fpath):
                            continue
                        rel_posix = fpath.relative_to(self.cwd).as_posix()
                        if _matches_pattern(rel_posix, fname):
                            entries.append(rel_posix)

            entries.sort()
            return entries

        entries = await asyncio.to_thread(_walk_entries)
        if not entries:
            return ("(empty)", None)

        shown = entries[:valid_max]
        remaining = len(entries) - len(shown)
        if remaining > 0:
            shown.append(f"... (+{remaining} more entries)")
        return ("\n".join(shown), None)


__all__ = [
    "DEFAULT_LIST_MAX_ENTRIES",
    "WORKSPACE_TOOL_NAMES",
    "ConfinedWorkspaceFS",
    "is_workspace_tool",
]
