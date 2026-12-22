"""Persistent ACP session metadata store."""

from __future__ import annotations

import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from mused.core.config import atomic_write_json, file_lock, read_json_file, resolve_paths

_SCHEMA_VERSION = 1


class SessionStore:
    """Persistent mapping from ACP session IDs to Muse thread metadata."""

    def __init__(self, path: Path | str | None = None) -> None:
        self.path: Path = Path(path) if path is not None else resolve_paths().sessions_file
        self._lock_path: Path = self.path.parent / f".{self.path.name}.lock"

    def _load_unlocked(self) -> dict[str, dict[str, Any]]:
        raw = read_json_file(self.path, default=None)
        if not isinstance(raw, dict):
            return {}
        raw_sessions = raw.get("sessions") if isinstance(raw.get("sessions"), dict) else raw
        sessions: dict[str, dict[str, Any]] = {}
        for key, value in raw_sessions.items():
            if not isinstance(value, dict):
                continue
            sid = str(value.get("session_id") or key).strip()
            if not sid:
                continue
            entry = dict(value)
            entry["session_id"] = sid
            sessions[sid] = entry
        return sessions

    def _save_unlocked(self, sessions: dict[str, dict[str, Any]]) -> None:
        atomic_write_json(
            self.path,
            {"version": _SCHEMA_VERSION, "sessions": sessions},
            mode=0o600,
        )

    def upsert(
        self,
        session_id: str,
        metadata: Mapping[str, Any] | None = None,
        **fields: Any,
    ) -> dict[str, Any]:
        """Create or merge session metadata for ``session_id`` atomically."""
        sid = str(session_id or "").strip()
        if not sid:
            raise ValueError("session_id must be a non-empty string")
        now = time.time()

        with file_lock(self._lock_path):
            sessions = self._load_unlocked()
            existing = sessions.get(sid)
            record: dict[str, Any] = dict(existing) if existing is not None else {}
            if metadata is not None:
                for key, value in metadata.items():
                    record[str(key)] = value
            for key, value in fields.items():
                record[key] = value
            record["session_id"] = sid
            record.setdefault("created_at", now)
            record["updated_at"] = now
            sessions[sid] = record
            self._save_unlocked(sessions)
            return dict(record)

    def get(self, session_id: str) -> dict[str, Any] | None:
        """Return stored metadata for ``session_id`` or ``None`` if absent."""
        sid = str(session_id or "").strip()
        if not sid:
            return None
        with file_lock(self._lock_path):
            sessions = self._load_unlocked()
        entry = sessions.get(sid)
        return dict(entry) if entry is not None else None

    def all(self) -> dict[str, dict[str, Any]]:
        """Return defensive copies of all stored ACP session records."""
        with file_lock(self._lock_path):
            sessions = self._load_unlocked()
        return {sid: dict(entry) for sid, entry in sessions.items()}

    def remove(self, session_id: str) -> bool:
        """Remove the stored record for ``session_id``. Return True if removed."""
        sid = str(session_id or "").strip()
        if not sid:
            return False
        with file_lock(self._lock_path):
            sessions = self._load_unlocked()
            if sid not in sessions:
                return False
            del sessions[sid]
            self._save_unlocked(sessions)
            return True

    def find_by_muse_session(self, muse_session_id: str) -> dict[str, Any] | None:
        """Return the most recently updated ACP session bound to ``muse_session_id``."""
        target = str(muse_session_id or "").strip()
        if not target:
            return None
        with file_lock(self._lock_path):
            sessions = self._load_unlocked()
        matches = [
            entry
            for entry in sessions.values()
            if str(entry.get("muse_session_id") or "").strip() == target
        ]
        if not matches:
            return None
        matches.sort(key=lambda item: float(item.get("updated_at") or 0.0), reverse=True)
        return dict(matches[0])


__all__ = ["SessionStore"]
