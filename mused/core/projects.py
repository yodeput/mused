"""Cross-platform directory-to-Muse-thread binding registry."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

from mused.core.config import atomic_write_json, file_lock, read_json_file, resolve_paths

_SCHEMA_VERSION = 1


def _normalize_dir(directory: str | Path) -> tuple[str, str]:
    """Return ``(lookup_key, resolved_path_str)`` for a local directory."""
    resolved = Path(os.path.expanduser(str(directory))).resolve()
    display = str(resolved)
    return (os.path.normcase(display), display)


class ProjectRegistry:
    """Persistent mapping between local project directories and Muse thread IDs."""

    def __init__(self, path: Path | str | None = None) -> None:
        self.path: Path = Path(path) if path is not None else resolve_paths().projects_file
        self._lock_path: Path = self.path.parent / f".{self.path.name}.lock"

    def _load_entries_unlocked(self) -> dict[str, dict[str, Any]]:
        raw = read_json_file(self.path, default=None)
        if not isinstance(raw, dict):
            return {}
        raw_projects = raw.get("projects") if isinstance(raw.get("projects"), dict) else raw
        entries: dict[str, dict[str, Any]] = {}
        for raw_key, value in raw_projects.items():
            if not isinstance(value, dict):
                continue
            sid = value.get("session_id")
            if not isinstance(sid, str) or not sid.strip():
                continue
            path_str = str(value.get("path") or raw_key)
            norm_key = os.path.normcase(path_str)
            entry = dict(value)
            entry["path"] = path_str
            entry["session_id"] = sid.strip()
            entries[norm_key] = entry
        return entries

    def _save_entries_unlocked(self, entries: dict[str, dict[str, Any]]) -> None:
        payload = {
            "version": _SCHEMA_VERSION,
            "projects": entries,
        }
        atomic_write_json(self.path, payload, mode=0o600)

    def bind(
        self,
        directory: str | Path,
        session_id: str,
        *,
        title: str | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        """Bind a local directory to a Muse thread ``session_id``."""
        sid = str(session_id or "").strip()
        if not sid:
            raise ValueError("session_id must be a non-empty string")
        key, display = _normalize_dir(directory)
        now = time.time()

        with file_lock(self._lock_path):
            entries = self._load_entries_unlocked()
            existing = entries.get(key)
            entry: dict[str, Any] = {
                "path": display,
                "session_id": sid,
                "title": title if title is not None else (existing.get("title") if existing else Path(display).name),
                "created_at": existing.get("created_at", now) if existing else now,
                "updated_at": now,
            }
            for k, v in extra.items():
                if v is not None:
                    entry[k] = v
            entries[key] = entry
            self._save_entries_unlocked(entries)
            return dict(entry)

    def unbind(self, directory: str | Path) -> bool:
        """Remove an exact directory binding. Return True if an entry was removed."""
        key, _display = _normalize_dir(directory)
        with file_lock(self._lock_path):
            entries = self._load_entries_unlocked()
            if key not in entries:
                return False
            del entries[key]
            self._save_entries_unlocked(entries)
            return True

    def unbind_by_session(self, session_id: str) -> list[str]:
        """Remove every directory binding referencing ``session_id`` and return removed paths."""
        sid = str(session_id or "").strip()
        if not sid:
            return []
        with file_lock(self._lock_path):
            entries = self._load_entries_unlocked()
            removed_keys = [k for k, v in entries.items() if v.get("session_id") == sid]
            if not removed_keys:
                return []
            removed_paths = [str(entries[k].get("path") or k) for k in removed_keys]
            for k in removed_keys:
                del entries[k]
            self._save_entries_unlocked(entries)
            return sorted(removed_paths)

    def entry_for(
        self,
        directory: str | Path,
        *,
        exact: bool = False,
    ) -> dict[str, Any] | None:
        """Return the binding entry for ``directory`` (walking parent directories unless ``exact=True``)."""
        target = Path(os.path.expanduser(str(directory))).resolve()
        with file_lock(self._lock_path):
            entries = self._load_entries_unlocked()
        if not entries:
            return None

        candidates = [target] if exact else [target, *target.parents]
        for candidate in candidates:
            key = os.path.normcase(str(candidate))
            entry = entries.get(key)
            if entry is not None:
                return dict(entry)
        return None

    def resolve(self, directory: str | Path) -> str | None:
        """Resolve the bound Muse ``session_id`` for ``directory`` (walking parent directories)."""
        entry = self.entry_for(directory, exact=False)
        if entry is None:
            return None
        return str(entry["session_id"])

    def list(self) -> list[dict[str, Any]]:
        """Return all bound project entries sorted deterministically by path."""
        with file_lock(self._lock_path):
            entries = self._load_entries_unlocked()
        return [dict(entries[k]) for k in sorted(entries, key=lambda key: entries[key]["path"])]


__all__ = ["ProjectRegistry"]
