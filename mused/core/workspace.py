"""Workspace scanning, delta synchronization to Muse VM, and validated git patch apply.

Workspace scanning respects ``.gitignore`` rules plus standard VCS/cache/build
directories and size caps only. It intentionally never applies any filename
secret denylist.
"""

from __future__ import annotations

import fnmatch
import hashlib
import os
import re
import shutil
import subprocess
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mused.core.config import (
    atomic_write_json,
    env_float,
    env_int,
    file_lock,
    read_json_file,
    resolve_paths,
)
from mused.core.gateway import GatewayError
from mused.core.media import download_dir_for, format_size, normalize_remote_path, upload_bytes

DEFAULT_AUTO_PUSH_MAX_MB = 25.0
DEFAULT_DIRECT_SYNC_LIMIT = 25

DEFAULT_EXCLUDED_DIRS: frozenset[str] = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        ".venv",
        "venv",
        "node_modules",
        "__pycache__",
        ".pytest_cache",
        ".ruff_cache",
        ".mypy_cache",
        "dist",
        "build",
    }
)
_EXCLUDED_FILENAMES: frozenset[str] = frozenset({".DS_Store"})

_SLUG_CLEAN_RE = re.compile(r"[^a-z0-9]+")
_PATCH_EXTS = (".patch", ".diff")
_DIFF_GIT_RE = re.compile(r"^diff --git a/(.+?) b/(.+)$", re.MULTILINE)
_DIFF_HEADER_PLUS_RE = re.compile(r"^\+\+\+ (?:b/)?([^\t\r\n]+)", re.MULTILINE)
_DIFF_HEADER_MINUS_RE = re.compile(r"^--- (?:a/)?([^\t\r\n]+)", re.MULTILINE)
_HUNK_HEADER_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+\d+(?:,\d+)? @@", re.MULTILINE)
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_MENTION_TOKEN_RE = re.compile(r"""[`'"(\[]?([A-Za-z0-9_./\\-]+\.[A-Za-z0-9_+-]+)(?::\d+(?:-\d+)?)?[`'")\],.:;!?]?""")

_NON_SYNCABLE_POSIX_ROOTS = frozenset(
    {
        "/",
        "/bin",
        "/boot",
        "/dev",
        "/etc",
        "/lib",
        "/lib64",
        "/opt",
        "/proc",
        "/root",
        "/run",
        "/sbin",
        "/srv",
        "/sys",
        "/tmp",
        "/usr",
        "/var",
        "/System",
        "/Applications",
        "/Library",
    }
)


def _normalize_cwd_key(cwd: str | Path) -> tuple[str, Path]:
    resolved = Path(os.path.expanduser(str(cwd))).resolve()
    return (os.path.normcase(str(resolved)), resolved)


def project_slug(cwd: str | Path) -> str:
    """Build a deterministic, VM-safe project slug for a local working directory."""
    _key, resolved = _normalize_cwd_key(cwd)
    base = _SLUG_CLEAN_RE.sub("-", resolved.name.lower()).strip("-") or "workspace"
    digest = hashlib.sha256(str(resolved).encode("utf-8")).hexdigest()[:8]
    return f"{base[:48]}-{digest}"


SENSITIVE_HOME_SUBDIRS: tuple[str, ...] = (".ssh", ".aws", ".gnupg", ".config")
# Credential stores whose whole subtree is refused (``~/.config`` is refused only
# directly, because ``~/.config/<app>`` is a common dotfiles project location).
_SENSITIVE_HOME_TREES: tuple[str, ...] = (".ssh", ".aws", ".gnupg")


def _norm_path_key(path: Path) -> str:
    return os.path.normcase(str(path))


def is_sensitive_root_dir(path: str | Path) -> bool:
    """Return True for a filesystem root, ``$HOME``, or a well-known sensitive home subdirectory.

    Such directories must never be used as a sync root or as a confined ACP workspace,
    because that would expose SSH keys, cloud credentials, or the whole home directory.
    """
    try:
        resolved = Path(os.path.expanduser(str(path))).resolve()
    except (OSError, RuntimeError, ValueError):
        return True
    if resolved == resolved.parent:
        return True

    try:
        home = Path.home().resolve()
    except (OSError, RuntimeError, KeyError):
        return False

    key = _norm_path_key(resolved)
    if key == _norm_path_key(home):
        return True
    for name in SENSITIVE_HOME_SUBDIRS:
        if key == _norm_path_key(home / name):
            return True
    for name in _SENSITIVE_HOME_TREES:
        tree_key = _norm_path_key(home / name)
        if key.startswith(tree_key + os.sep):
            return True
    return False


def is_syncable_project_dir(cwd: str | Path) -> bool:
    """Return True if ``cwd`` is a normal local project directory safe to sync."""
    try:
        resolved = Path(os.path.expanduser(str(cwd))).resolve()
    except OSError:
        return False
    if not resolved.exists() or not resolved.is_dir():
        return False

    # Refuse filesystem roots (e.g. / or C:\), $HOME, and sensitive home subdirectories
    # such as ~/.ssh, ~/.aws, ~/.gnupg, and ~/.config.
    if is_sensitive_root_dir(resolved):
        return False

    if os.name == "nt":
        norm_upper = str(resolved).rstrip("\\/").upper()
        win_root = (os.environ.get("SystemRoot") or r"C:\Windows").rstrip("\\/").upper()
        prog_files = (os.environ.get("ProgramFiles") or r"C:\Program Files").rstrip("\\/").upper()
        if norm_upper in {win_root, prog_files}:
            return False
    else:
        if str(resolved) in _NON_SYNCABLE_POSIX_ROOTS:
            return False

    return True


def get_auto_push_max_bytes(env: Mapping[str, str] | None = None) -> int:
    """Return the configured maximum total workspace push size in bytes."""
    mb = env_float("MUSED_AUTO_PUSH_MAX_MB", DEFAULT_AUTO_PUSH_MAX_MB, env=env)
    return max(0, int(mb * 1024 * 1024))


def get_direct_sync_limit(env: Mapping[str, str] | None = None) -> int:
    """Return the configured direct workspace sync file-count threshold."""
    return max(1, env_int("MUSED_DIRECT_SYNC_LIMIT", DEFAULT_DIRECT_SYNC_LIMIT, env=env))


class WorkspaceStateStore:
    """Persistent hash store for delta-syncing local workspaces to the Muse VM."""

    def __init__(self, path: Path | str | None = None) -> None:
        self.path: Path = Path(path) if path is not None else resolve_paths().workspaces_file
        self._lock_path: Path = self.path.parent / f".{self.path.name}.lock"

    def _load_unlocked(self) -> dict[str, dict[str, Any]]:
        raw = read_json_file(self.path, default=None)
        if not isinstance(raw, dict):
            return {}
        workspaces = raw.get("workspaces") if isinstance(raw.get("workspaces"), dict) else raw
        return {
            str(k): dict(v)
            for k, v in workspaces.items()
            if isinstance(v, dict)
        }

    def _save_unlocked(self, workspaces: dict[str, dict[str, Any]]) -> None:
        atomic_write_json(
            self.path,
            {"version": 1, "workspaces": workspaces},
            mode=0o600,
        )

    def get(self, cwd_or_key: str | Path) -> dict[str, Any]:
        """Return stored sync state for ``cwd_or_key`` (or an empty dict)."""
        raw_str = str(cwd_or_key)
        norm_key, _ = _normalize_cwd_key(raw_str)
        with file_lock(self._lock_path):
            workspaces = self._load_unlocked()
        if norm_key in workspaces:
            return dict(workspaces[norm_key])
        if raw_str in workspaces:
            return dict(workspaces[raw_str])
        return {}

    def set(self, cwd_or_key: str | Path, state: Mapping[str, Any]) -> None:
        """Persist sync state for ``cwd_or_key`` atomically."""
        norm_key, _ = _normalize_cwd_key(cwd_or_key)
        with file_lock(self._lock_path):
            workspaces = self._load_unlocked()
            workspaces[norm_key] = dict(state)
            self._save_unlocked(workspaces)

    def delete(self, cwd_or_key: str | Path) -> bool:
        """Delete stored sync state for ``cwd_or_key``."""
        raw_str = str(cwd_or_key)
        norm_key, _ = _normalize_cwd_key(raw_str)
        with file_lock(self._lock_path):
            workspaces = self._load_unlocked()
            removed = False
            for candidate in (norm_key, raw_str):
                if candidate in workspaces:
                    del workspaces[candidate]
                    removed = True
            if removed:
                self._save_unlocked(workspaces)
            return removed

    def list(self) -> dict[str, dict[str, Any]]:
        """Return all stored workspace sync records."""
        with file_lock(self._lock_path):
            return self._load_unlocked()


# ---------------------------------------------------------------------------
# .gitignore handling (git check-ignore + pure-Python fallback)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _GitignoreRule:
    base_rel: str  # "" for root, or "sub/dir"
    pattern: str
    negated: bool
    dir_only: bool
    anchored: bool


def _parse_gitignore_lines(base_rel: str, text: str) -> list[_GitignoreRule]:
    rules: list[_GitignoreRule] = []
    for raw_line in text.splitlines():
        line = raw_line.rstrip("\r\n")
        if not line or line.lstrip().startswith("#"):
            continue
        if line.startswith((r"\#", r"\!")):
            line = line[1:]
            negated = False
        elif line.startswith("!"):
            negated = True
            line = line[1:]
        else:
            negated = False

        line = line.rstrip(" \t")
        if not line:
            continue

        dir_only = line.endswith("/")
        if dir_only:
            line = line.rstrip("/")
            if not line:
                continue

        anchored = line.startswith("/") or ("/" in line)
        pattern = line.lstrip("/")
        rules.append(
            _GitignoreRule(
                base_rel=base_rel,
                pattern=pattern,
                negated=negated,
                dir_only=dir_only,
                anchored=anchored,
            )
        )
    return rules


def _glob_to_regex(pattern: str) -> re.Pattern[str]:
    """Translate a gitignore glob pattern (including ``**``) into a fullmatch regex."""
    i = 0
    n = len(pattern)
    out: list[str] = ["^"]
    while i < n:
        ch = pattern[i]
        if ch == "*":
            if i + 1 < n and pattern[i + 1] == "*":
                if i + 2 < n and pattern[i + 2] == "/":
                    out.append("(?:.*/)?")
                    i += 3
                else:
                    out.append(".*")
                    i += 2
            else:
                out.append("[^/]*")
                i += 1
        elif ch == "?":
            out.append("[^/]")
            i += 1
        elif ch == "[":
            end = pattern.find("]", i + 1)
            if end == -1:
                out.append(re.escape(ch))
                i += 1
            else:
                cls = pattern[i + 1 : end]
                if cls.startswith("!"):
                    cls = "^" + cls[1:]
                out.append(f"[{cls}]")
                i = end + 1
        else:
            out.append(re.escape(ch))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def _rule_matches(rule: _GitignoreRule, rel_posix: str, *, is_dir: bool) -> bool:
    if rule.base_rel:
        prefix = rule.base_rel + "/"
        if not rel_posix.startswith(prefix):
            return False
        local_rel = rel_posix[len(prefix) :]
    else:
        local_rel = rel_posix

    if not local_rel:
        return False

    parts = local_rel.split("/")
    rx = _glob_to_regex(rule.pattern)

    if rule.dir_only:
        # Matches the directory itself or any file nested inside a matching directory
        if is_dir:
            if rule.anchored:
                return bool(rx.match(local_rel))
            return any(rx.match(seg) for seg in parts)
        # For a file path, check every ancestor directory segment
        ancestors = parts[:-1]
        if not ancestors:
            return False
        if rule.anchored:
            for idx in range(1, len(ancestors) + 1):
                if rx.match("/".join(ancestors[:idx])):
                    return True
            return False
        return any(rx.match(seg) for seg in ancestors)

    if rule.anchored:
        if rx.match(local_rel):
            return True
        # Anchored directory pattern without trailing slash also ignores descendants
        for idx in range(1, len(parts)):
            if rx.match("/".join(parts[:idx])):
                return True
        return False

    # Unanchored pattern matches basename or any parent directory name
    name = parts[-1]
    if fnmatch.fnmatchcase(name, rule.pattern) or rx.match(name):
        return True
    return any(rx.match(seg) for seg in parts[:-1])


def _is_ignored_by_rules(rules: Sequence[_GitignoreRule], rel_posix: str, *, is_dir: bool) -> bool:
    ignored = False
    for rule in rules:
        if _rule_matches(rule, rel_posix, is_dir=is_dir):
            ignored = not rule.negated
    return ignored


def _is_inside_git_repo(root: Path) -> bool:
    for candidate in (root, *root.parents):
        if (candidate / ".git").exists():
            return True
    return False


def _git_check_ignored(root: Path, rel_paths: Sequence[str]) -> set[str] | None:
    """Return ignored relative POSIX paths via ``git check-ignore``, or ``None`` if unavailable."""
    if not rel_paths:
        return set()
    if not _is_inside_git_repo(root) or shutil.which("git") is None:
        return None

    payload = ("\0".join(rel_paths) + "\0").encode("utf-8", errors="surrogateescape")
    try:
        proc = subprocess.run(
            ["git", "check-ignore", "--stdin", "-z"],
            cwd=str(root),
            input=payload,
            capture_output=True,
            check=False,
            timeout=15,
        )
    except (OSError, subprocess.SubprocessError):
        return None

    # git check-ignore exits 0 when >=1 path is ignored, 1 when none are ignored, 128 on error
    if proc.returncode not in (0, 1):
        return None
    if not proc.stdout:
        return set()

    ignored: set[str] = set()
    for raw_entry in proc.stdout.split(b"\0"):
        if not raw_entry:
            continue
        decoded = raw_entry.decode("utf-8", errors="replace").replace("\\", "/")
        while decoded.startswith("./"):
            decoded = decoded[2:]
        if decoded:
            ignored.add(decoded)
    return ignored


def _is_excluded_dir(name: str) -> bool:
    return name in DEFAULT_EXCLUDED_DIRS or name.endswith(".egg-info")


def _sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def scan_workspace_files(
    cwd: str | Path,
    *,
    max_bytes: int | None = None,
    max_file_bytes: int | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Scan a workspace respecting ``.gitignore``, VCS/build dir skips, and size caps.

    Never applies any filename secret denylist.
    """
    root = Path(os.path.expanduser(str(cwd))).resolve()
    if not root.exists() or not root.is_dir():
        raise ValueError(f"workspace directory not found: {root}")

    total_cap = get_auto_push_max_bytes(env) if max_bytes is None else max(0, int(max_bytes))
    file_cap = total_cap if max_file_bytes is None else max(0, int(max_file_bytes))

    use_git = _is_inside_git_repo(root) and shutil.which("git") is not None
    fallback_rules: list[_GitignoreRule] = []
    candidates: list[tuple[str, Path]] = []

    for dirpath, dirnames, filenames in os.walk(root):
        cur_dir = Path(dirpath)
        rel_dir = "" if cur_dir == root else cur_dir.relative_to(root).as_posix()

        if not use_git:
            gi_path = cur_dir / ".gitignore"
            if gi_path.is_file():
                try:
                    fallback_rules.extend(
                        _parse_gitignore_lines(rel_dir, gi_path.read_text(encoding="utf-8", errors="replace"))
                    )
                except OSError:
                    pass

        kept_dirs: list[str] = []
        for dname in sorted(dirnames):
            if _is_excluded_dir(dname):
                continue
            dpath = cur_dir / dname
            if dpath.is_symlink():
                try:
                    dpath.resolve(strict=True).relative_to(root)
                except (OSError, ValueError):
                    continue
            drel = f"{rel_dir}/{dname}" if rel_dir else dname
            if not use_git and _is_ignored_by_rules(fallback_rules, drel, is_dir=True):
                continue
            kept_dirs.append(dname)
        dirnames[:] = kept_dirs

        for fname in sorted(filenames):
            if fname in _EXCLUDED_FILENAMES:
                continue
            fpath = cur_dir / fname
            if fpath.is_symlink():
                try:
                    fpath.resolve(strict=True).relative_to(root)
                except (OSError, ValueError):
                    continue
            if not fpath.is_file():
                continue
            frel = f"{rel_dir}/{fname}" if rel_dir else fname
            if not use_git and _is_ignored_by_rules(fallback_rules, frel, is_dir=False):
                continue
            candidates.append((frel, fpath))

    if use_git and candidates:
        ignored_set = _git_check_ignored(root, [rel for rel, _ in candidates])
        if ignored_set is not None:
            candidates = [(rel, fp) for rel, fp in candidates if rel not in ignored_set]
        else:
            # Git failed unexpectedly; apply pure-Python .gitignore fallback
            all_rules: list[_GitignoreRule] = []
            for gi in sorted(root.rglob(".gitignore")):
                try:
                    rel_parent = gi.parent.relative_to(root).as_posix()
                    base = "" if rel_parent == "." else rel_parent
                    all_rules.extend(
                        _parse_gitignore_lines(base, gi.read_text(encoding="utf-8", errors="replace"))
                    )
                except OSError:
                    continue
            candidates = [
                (rel, fp)
                for rel, fp in candidates
                if not _is_ignored_by_rules(all_rules, rel, is_dir=False)
            ]

    scanned: dict[str, dict[str, Any]] = {}
    cumulative_bytes = 0
    for rel_posix, fpath in sorted(candidates, key=lambda item: item[0]):
        try:
            st = fpath.stat()
        except OSError:
            continue
        size = int(st.st_size)
        if size > file_cap:
            continue
        if cumulative_bytes + size > total_cap:
            continue
        try:
            digest = _sha256_file(fpath)
        except OSError:
            continue
        cumulative_bytes += size
        scanned[rel_posix] = {
            "path": rel_posix,
            "abs_path": str(fpath),
            "size": size,
            "mtime_ns": int(st.st_mtime_ns),
            "sha256": digest,
        }

    return scanned


def build_repo_map(
    files: Mapping[str, Mapping[str, Any]] | str | Path,
    *,
    max_entries: int = 200,
    max_chars: int = 12000,
) -> str:
    """Build a concise plain-text file inventory of a workspace."""
    file_map = scan_workspace_files(files) if isinstance(files, (str, Path)) else files
    sorted_paths = sorted(file_map)
    if not sorted_paths:
        return "(empty workspace)"

    lines: list[str] = []
    used_chars = 0
    shown = 0
    for rel in sorted_paths:
        if shown >= max_entries:
            break
        meta = file_map[rel]
        size_label = format_size(meta.get("size")) if isinstance(meta, Mapping) else ""
        line = f"- {rel} ({size_label})" if size_label else f"- {rel}"
        if used_chars + len(line) + 1 > max_chars and lines:
            break
        lines.append(line)
        used_chars += len(line) + 1
        shown += 1

    remaining = len(sorted_paths) - shown
    if remaining > 0:
        lines.append(f"... (+{remaining} more files)")
    return "\n".join(lines)


def detect_mentioned_files(
    prompt: str,
    files: Mapping[str, Any] | Sequence[str],
) -> list[str]:
    """Identify workspace file paths referenced in a prompt string."""
    if not prompt:
        return []
    known = sorted(files.keys() if isinstance(files, Mapping) else list(files))
    if not known:
        return []

    known_set = set(known)
    by_lower = {p.lower(): p for p in known}
    by_basename: dict[str, list[str]] = {}
    for rel in known:
        base = rel.rsplit("/", 1)[-1].lower()
        by_basename.setdefault(base, []).append(rel)

    matched: list[str] = []
    seen: set[str] = set()

    def _add(rel: str) -> None:
        if rel not in seen:
            seen.add(rel)
            matched.append(rel)

    for token_match in _MENTION_TOKEN_RE.finditer(prompt):
        raw_tok = token_match.group(1).replace("\\", "/")
        while raw_tok.startswith("./"):
            raw_tok = raw_tok[2:]
        if not raw_tok:
            continue
        if raw_tok in known_set:
            _add(raw_tok)
            continue
        low = raw_tok.lower()
        if low in by_lower:
            _add(by_lower[low])
            continue
        # Suffix path match (e.g. "pkg/app.py" matching "src/pkg/app.py")
        suffix_hits = [p for p in known if p.lower().endswith("/" + low)]
        if len(suffix_hits) == 1:
            _add(suffix_hits[0])
            continue
        # Unambiguous basename match
        base_hits = by_basename.get(low)
        if base_hits and len(base_hits) == 1:
            _add(base_hits[0])

    return matched


def sync_workspace_to_vm(
    gw: Any,
    cwd: str | Path,
    *,
    store: WorkspaceStateStore | None = None,
    remote_root: str | None = None,
    max_bytes: int | None = None,
    direct_limit: int | None = None,
    include_paths: Sequence[str] | None = None,
    force: bool = False,
    delete_removed: bool = True,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Delta-sync local workspace files to the Muse VM, uploading only changed files."""
    _key, resolved_cwd = _normalize_cwd_key(cwd)
    slug = project_slug(resolved_cwd)
    target_root = (
        normalize_remote_path(remote_root) if remote_root is not None else f"workspace/projects/{slug}"
    )
    if not target_root:
        raise ValueError(f"invalid remote_root: {remote_root!r}")

    state_store = store if store is not None else WorkspaceStateStore()
    prev_state = state_store.get(resolved_cwd)
    prev_files_raw = prev_state.get("files") if isinstance(prev_state.get("files"), dict) else {}
    prev_files: dict[str, dict[str, Any]] = {
        str(k): dict(v) for k, v in prev_files_raw.items() if isinstance(v, dict)
    }

    current_all = scan_workspace_files(resolved_cwd, max_bytes=max_bytes, env=env)
    if include_paths is not None:
        wanted = {
            re.sub(r"^(?:\./)+", "", str(p).replace("\\", "/"))
            for p in include_paths
        }
        current = {k: v for k, v in current_all.items() if k in wanted}
    else:
        current = current_all

    to_upload: list[tuple[str, dict[str, Any]]] = []
    unchanged: list[str] = []
    for rel_posix, meta in sorted(current.items()):
        prev_meta = prev_files.get(rel_posix)
        if not force and prev_meta and prev_meta.get("sha256") == meta["sha256"]:
            unchanged.append(rel_posix)
        else:
            to_upload.append((rel_posix, meta))

    truncated = False
    if direct_limit is not None and direct_limit > 0 and len(to_upload) > direct_limit:
        to_upload = to_upload[:direct_limit]
        truncated = True

    to_delete: list[str] = []
    if delete_removed and include_paths is None:
        for rel_posix in sorted(prev_files):
            if rel_posix not in current_all:
                to_delete.append(rel_posix)

    uploaded: list[str] = []
    deleted: list[str] = []
    errors: list[dict[str, str]] = []
    bytes_uploaded = 0

    next_files = dict(prev_files)
    for rel_posix, meta in to_upload:
        remote_path = f"{target_root}/{rel_posix}"
        try:
            raw = Path(meta["abs_path"]).read_bytes()
            upload_bytes(gw, raw, Path(rel_posix).name, remote_path=remote_path, overwrite=True)
            uploaded.append(rel_posix)
            bytes_uploaded += len(raw)
            next_files[rel_posix] = {
                "sha256": meta["sha256"],
                "size": meta["size"],
                "mtime_ns": meta["mtime_ns"],
            }
        except Exception as exc:  # noqa: BLE001
            errors.append({"op": "upload", "path": rel_posix, "error": str(exc)})

    for rel_posix in to_delete:
        remote_path = f"{target_root}/{rel_posix}"
        try:
            gw.call_json("fs.delete", body={"path": remote_path})
            deleted.append(rel_posix)
            next_files.pop(rel_posix, None)
        except GatewayError as exc:
            if exc.status == 404:
                deleted.append(rel_posix)
                next_files.pop(rel_posix, None)
            else:
                errors.append({"op": "delete", "path": rel_posix, "error": str(exc)})
        except Exception as exc:  # noqa: BLE001
            errors.append({"op": "delete", "path": rel_posix, "error": str(exc)})

    if uploaded or deleted or not prev_state:
        state_store.set(
            resolved_cwd,
            {
                "cwd": str(resolved_cwd),
                "slug": slug,
                "remote_root": target_root,
                "updated_at": time.time(),
                "files": next_files,
            },
        )

    return {
        "ok": len(errors) == 0,
        "cwd": str(resolved_cwd),
        "slug": slug,
        "remote_root": target_root,
        "total_files": len(current_all),
        "uploaded": uploaded,
        "deleted": deleted,
        "unchanged": len(unchanged),
        "bytes_uploaded": bytes_uploaded,
        "truncated": truncated,
        "errors": errors,
    }


def push_cwd_to_vm(
    gw: Any,
    cwd: str | Path,
    *,
    store: WorkspaceStateStore | None = None,
    remote_root: str | None = None,
    max_bytes: int | None = None,
    force: bool = False,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Validate ``cwd``, delta-sync it to the Muse VM, and attach a plain-text repo map."""
    if not is_syncable_project_dir(cwd):
        raise ValueError(f"directory is not a syncable project workspace: {cwd}")
    result = sync_workspace_to_vm(
        gw,
        cwd,
        store=store,
        remote_root=remote_root,
        max_bytes=max_bytes,
        force=force,
        env=env,
    )
    result["repo_map"] = build_repo_map(cwd)
    return result


# ---------------------------------------------------------------------------
# Unified diff / patch inspection and validated git apply
# ---------------------------------------------------------------------------


def is_patch_filename(name: str) -> bool:
    """Return True if ``name`` ends with ``.patch`` or ``.diff``."""
    if not isinstance(name, str):
        return False
    return name.strip().lower().endswith(_PATCH_EXTS)


def looks_like_unified_diff(text: str) -> bool:
    """Return True if ``text`` resembles a unified diff / git patch."""
    if not isinstance(text, str) or not text.strip():
        return False
    has_diff_git = bool(_DIFF_GIT_RE.search(text))
    has_headers = bool(_DIFF_HEADER_MINUS_RE.search(text) and _DIFF_HEADER_PLUS_RE.search(text))
    has_hunk = bool(_HUNK_HEADER_RE.search(text))
    return (has_headers and has_hunk) or (has_diff_git and (has_hunk or has_headers))


def _clean_diff_path(raw: str) -> str | None:
    cleaned = raw.strip().strip('"')
    if not cleaned or cleaned == "/dev/null":
        return None
    if cleaned.startswith(("a/", "b/")):
        cleaned = cleaned[2:]
    return cleaned


def parse_unified_diff_paths(diff_text: str) -> list[str]:
    """Extract all source and target file paths touched by a unified diff."""
    paths: list[str] = []
    seen: set[str] = set()

    def _add(raw: str) -> None:
        cleaned = _clean_diff_path(raw)
        if cleaned and cleaned not in seen:
            seen.add(cleaned)
            paths.append(cleaned)

    for match in _DIFF_GIT_RE.finditer(diff_text):
        _add(match.group(1))
        _add(match.group(2))
    for match in _DIFF_HEADER_MINUS_RE.finditer(diff_text):
        _add(match.group(1))
    for match in _DIFF_HEADER_PLUS_RE.finditer(diff_text):
        _add(match.group(1))
    return paths


def _validate_patch_paths_confined(root: Path, rel_paths: Sequence[str]) -> str | None:
    if not rel_paths:
        return "patch does not specify any target file paths"
    for raw in rel_paths:
        if "\x00" in raw or "\\" in raw:
            return f"invalid path in patch: {raw!r}"
        if raw.startswith("/") or _WINDOWS_DRIVE_RE.match(raw):
            return f"absolute path rejected in patch: {raw!r}"
        parts = [p for p in raw.split("/") if p and p != "."]
        if not parts or any(p == ".." for p in parts):
            return f"path traversal rejected in patch: {raw!r}"
        candidate = root.joinpath(*parts)
        try:
            candidate.resolve().relative_to(root)
        except ValueError:
            return f"patch path escapes workspace root: {raw!r}"
    return None


def apply_local_patch(
    cwd: str | Path,
    patch_text_or_path: str | Path,
    *,
    check_only: bool = False,
    strip: int = 1,
) -> dict[str, Any]:
    """Validate a unified diff with ``git apply --check`` and optionally apply it to ``cwd``."""
    root = Path(os.path.expanduser(str(cwd))).resolve()
    if not root.exists() or not root.is_dir():
        return {"ok": False, "checked": False, "applied": False, "files": [], "error": f"workspace not found: {root}"}

    if isinstance(patch_text_or_path, Path):
        try:
            diff_text = patch_text_or_path.read_text(encoding="utf-8")
        except OSError as exc:
            return {"ok": False, "checked": False, "applied": False, "files": [], "error": str(exc)}
    elif isinstance(patch_text_or_path, str):
        if (
            looks_like_unified_diff(patch_text_or_path)
            or "\n" in patch_text_or_path
            or "\r" in patch_text_or_path
            or "\x00" in patch_text_or_path
        ):
            diff_text = patch_text_or_path
        else:
            try:
                maybe_file = Path(os.path.expanduser(patch_text_or_path))
                diff_text = (
                    maybe_file.read_text(encoding="utf-8")
                    if maybe_file.is_file()
                    else patch_text_or_path
                )
            except (OSError, ValueError):
                diff_text = patch_text_or_path
    else:
        return {"ok": False, "checked": False, "applied": False, "files": [], "error": "invalid patch input"}

    if not looks_like_unified_diff(diff_text):
        return {"ok": False, "checked": False, "applied": False, "files": [], "error": "input is not a valid unified diff"}

    files = parse_unified_diff_paths(diff_text)
    path_error = _validate_patch_paths_confined(root, files)
    if path_error is not None:
        return {"ok": False, "checked": False, "applied": False, "files": files, "error": path_error}

    git_bin = shutil.which("git")
    if git_bin is None:
        return {"ok": False, "checked": False, "applied": False, "files": files, "error": "git executable not found on PATH"}

    patch_bytes = diff_text.encode("utf-8")
    check_cmd = [git_bin, "apply", "--check", f"-p{int(strip)}"]
    check_proc = subprocess.run(
        check_cmd,
        cwd=str(root),
        input=patch_bytes,
        capture_output=True,
        check=False,
        timeout=30,
    )
    if check_proc.returncode != 0:
        err = (check_proc.stderr or check_proc.stdout).decode("utf-8", "replace").strip()
        return {
            "ok": False,
            "checked": False,
            "applied": False,
            "files": files,
            "error": err or f"git apply --check exited with code {check_proc.returncode}",
        }

    if check_only:
        return {
            "ok": True,
            "checked": True,
            "applied": False,
            "files": files,
        }

    apply_cmd = [git_bin, "apply", f"-p{int(strip)}"]
    apply_proc = subprocess.run(
        apply_cmd,
        cwd=str(root),
        input=patch_bytes,
        capture_output=True,
        check=False,
        timeout=30,
    )
    if apply_proc.returncode != 0:
        err = (apply_proc.stderr or apply_proc.stdout).decode("utf-8", "replace").strip()
        return {
            "ok": False,
            "checked": True,
            "applied": False,
            "files": files,
            "error": err or f"git apply exited with code {apply_proc.returncode}",
        }

    return {
        "ok": True,
        "checked": True,
        "applied": True,
        "files": files,
    }


def pull_and_apply_patch(
    gw: Any,
    remote_path: str,
    cwd: str | Path,
    *,
    check_only: bool = False,
    download_dir: str | Path | None = None,
    max_bytes: int | None = None,
) -> dict[str, Any]:
    """Download a remote patch from the Muse VM and validate/apply it locally."""
    norm_remote = normalize_remote_path(remote_path)
    if not norm_remote:
        raise ValueError(f"invalid remote patch path: {remote_path!r}")

    local_patch_path: str | None = None
    if download_dir is not None:
        target_dir = download_dir_for(download_dir)
        target_dir.mkdir(parents=True, exist_ok=True)
        dest = target_dir / Path(norm_remote).name
        gw.download_raw(norm_remote, dest_path=str(dest), max_bytes=max_bytes)
        patch_text = dest.read_text(encoding="utf-8", errors="replace")
        local_patch_path = str(dest)
    else:
        raw_bytes = gw.download_raw(norm_remote, max_bytes=max_bytes)
        patch_text = bytes(raw_bytes).decode("utf-8", errors="replace")

    result = apply_local_patch(cwd, patch_text, check_only=check_only)
    result["remote_path"] = norm_remote
    if local_patch_path is not None:
        result["local_patch_path"] = local_patch_path
    return result


__all__ = [
    "DEFAULT_AUTO_PUSH_MAX_MB",
    "DEFAULT_DIRECT_SYNC_LIMIT",
    "DEFAULT_EXCLUDED_DIRS",
    "SENSITIVE_HOME_SUBDIRS",
    "WorkspaceStateStore",
    "apply_local_patch",
    "build_repo_map",
    "detect_mentioned_files",
    "get_auto_push_max_bytes",
    "get_direct_sync_limit",
    "is_patch_filename",
    "is_sensitive_root_dir",
    "is_syncable_project_dir",
    "looks_like_unified_diff",
    "parse_unified_diff_paths",
    "project_slug",
    "pull_and_apply_patch",
    "push_cwd_to_vm",
    "scan_workspace_files",
    "sync_workspace_to_vm",
]
