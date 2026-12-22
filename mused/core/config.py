"""Cross-platform paths, environment variables, locking, and atomic state storage."""

from __future__ import annotations

import contextlib
import json
import os
import secrets
import tempfile
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_IS_WINDOWS = os.name == "nt"

if _IS_WINDOWS:  # pragma: no cover - Windows-only import branch
    import msvcrt

    fcntl: Any = None
else:
    import fcntl

    msvcrt: Any = None


DEFAULT_ACCOUNT = "default"


@dataclass(frozen=True)
class MusedPaths:
    """Resolved filesystem paths for mused configuration, state, and downloads."""

    config_dir: Path
    data_dir: Path
    download_dir: Path
    config_file: Path
    accounts_dir: Path
    account_dir: Path
    auth_file: Path
    cookies_file: Path
    sessions_file: Path
    workspaces_file: Path
    projects_file: Path


def _get_env(env: Mapping[str, str], name: str) -> str | None:
    raw = env.get(name)
    if raw is None:
        return None
    stripped = raw.strip()
    return stripped or None


def _home_from_env(env: Mapping[str, str] | None) -> Path:
    if env is None:
        return Path.home()
    home_val = _get_env(env, "HOME") or _get_env(env, "USERPROFILE")
    if home_val:
        return Path(home_val)
    return Path.home()


def _expand_path(raw: str, home: Path, *, use_explicit_home: bool) -> Path:
    if use_explicit_home and (raw == "~" or raw.startswith(("~/", "~\\"))):
        suffix = raw[2:] if len(raw) > 2 else ""
        return home / suffix if suffix else home
    return Path(raw).expanduser()


def resolve_paths(env: Mapping[str, str] | None = None) -> MusedPaths:
    """Resolve all mused paths using MUSED_* -> XDG_* -> home defaults."""
    env_map = os.environ if env is None else env
    use_explicit_home = env is not None and bool(
        _get_env(env_map, "HOME") or _get_env(env_map, "USERPROFILE")
    )
    home = _home_from_env(env)

    mused_cfg = _get_env(env_map, "MUSED_CONFIG_DIR")
    xdg_cfg = _get_env(env_map, "XDG_CONFIG_HOME")
    if mused_cfg:
        config_dir = _expand_path(mused_cfg, home, use_explicit_home=use_explicit_home)
    elif xdg_cfg:
        config_dir = _expand_path(xdg_cfg, home, use_explicit_home=use_explicit_home) / "mused"
    else:
        config_dir = home / ".config" / "mused"

    mused_data = _get_env(env_map, "MUSED_DATA_DIR")
    xdg_data = _get_env(env_map, "XDG_DATA_HOME")
    if mused_data:
        data_dir = _expand_path(mused_data, home, use_explicit_home=use_explicit_home)
    elif xdg_data:
        data_dir = _expand_path(xdg_data, home, use_explicit_home=use_explicit_home) / "mused"
    else:
        data_dir = home / ".local" / "share" / "mused"

    mused_dl = _get_env(env_map, "MUSED_DOWNLOAD_DIR")
    if mused_dl:
        download_dir = _expand_path(mused_dl, home, use_explicit_home=use_explicit_home)
    else:
        download_dir = data_dir / "downloads"

    accounts_dir = config_dir / "accounts"
    account_dir = accounts_dir / DEFAULT_ACCOUNT

    mused_auth = _get_env(env_map, "MUSED_AUTH_FILE") or _get_env(env_map, "MUSED_COOKIES_FILE")
    if mused_auth:
        auth_file = _expand_path(mused_auth, home, use_explicit_home=use_explicit_home)
    else:
        auth_file = account_dir / "auth.json"

    return MusedPaths(
        config_dir=config_dir,
        data_dir=data_dir,
        download_dir=download_dir,
        config_file=config_dir / "config.json",
        accounts_dir=accounts_dir,
        account_dir=account_dir,
        auth_file=auth_file,
        cookies_file=auth_file,
        sessions_file=account_dir / "sessions.json",
        workspaces_file=account_dir / "workspaces.json",
        projects_file=account_dir / "projects.json",
    )


def resolve_cookies_path(
    paths: MusedPaths | None = None,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Return the active auth/cookies path (defaulting to ``accounts/default/auth.json``).

    If no explicit ``MUSED_AUTH_FILE`` / ``MUSED_COOKIES_FILE`` override is set and
    ``accounts/default/auth.json`` does not exist yet, falls back read-only to a
    pre-layout ``<config_dir>/cookies.txt`` if present.
    """
    env_map = os.environ if env is None else env
    resolved = paths if paths is not None else resolve_paths(env_map)
    explicit = bool(_get_env(env_map, "MUSED_AUTH_FILE") or _get_env(env_map, "MUSED_COOKIES_FILE"))
    if (
        not explicit
        and resolved.auth_file == resolved.account_dir / "auth.json"
        and not resolved.auth_file.exists()
    ):
        legacy = resolved.config_dir / "cookies.txt"
        if legacy.exists():
            return legacy
    return resolved.auth_file


def _acquire_windows_lock(fd: int, *, timeout: float = 30.0) -> None:
    if os.fstat(fd).st_size == 0:
        try:
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, b"\0")
        except OSError:
            # Another concurrent process may already have extended and locked byte 0.
            pass
    deadline = time.monotonic() + timeout
    while True:
        os.lseek(fd, 0, os.SEEK_SET)
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.02)


def _release_windows_lock(fd: int) -> None:
    os.lseek(fd, 0, os.SEEK_SET)
    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)


@contextlib.contextmanager
def file_lock(lock_path: Path) -> Iterator[None]:
    """Cross-platform advisory file lock using fcntl on POSIX and msvcrt on Windows."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_CREAT | os.O_RDWR
    fd = os.open(str(lock_path), flags, 0o600)
    try:
        if _IS_WINDOWS:
            _acquire_windows_lock(fd)
        else:
            fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            yield
        finally:
            if _IS_WINDOWS:
                _release_windows_lock(fd)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def atomic_write_text(path: Path, text: str, *, mode: int = 0o600) -> None:
    """Write UTF-8 text atomically via a same-directory temp file and os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    tmp_path = Path(tmp_name)
    fd_owned = True
    try:
        if not _IS_WINDOWS:
            os.chmod(tmp_path, mode)
        fd_owned = False
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        if not _IS_WINDOWS:
            os.chmod(path, mode)
    except BaseException:
        if fd_owned:
            with contextlib.suppress(OSError):
                os.close(fd)
        with contextlib.suppress(OSError):
            tmp_path.unlink()
        raise


def atomic_write_json(path: Path, data: Any, *, mode: int = 0o600) -> None:
    """Serialize data as formatted JSON and write it atomically."""
    content = json.dumps(data, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    atomic_write_text(path, content, mode=mode)


def read_json_file(path: Path, default: Any = None) -> Any:
    """Read and parse a JSON file, returning default if missing or malformed."""
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, ValueError):
        return default


def load_config(
    paths: MusedPaths | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Load config.json, initializing a persistent 16-hex node_id on first run."""
    env_map = os.environ if env is None else env
    resolved = paths if paths is not None else resolve_paths(env_map)
    lock_path = resolved.config_dir / ".config.lock"

    with file_lock(lock_path):
        raw_data = read_json_file(resolved.config_file, default=None)
        cfg: dict[str, Any] = dict(raw_data) if isinstance(raw_data, dict) else {}
        dirty = not resolved.config_file.exists() or not isinstance(raw_data, dict)

        node_id = cfg.get("node_id")
        if not isinstance(node_id, str) or not node_id.strip():
            cfg["node_id"] = secrets.token_hex(8)
            dirty = True

        if dirty:
            atomic_write_json(resolved.config_file, cfg, mode=0o600)

    env_node_id = _get_env(env_map, "MUSED_NODE_ID")
    if env_node_id:
        cfg["node_id"] = env_node_id

    env_vm_id = _get_env(env_map, "MUSED_VM_ID")
    if env_vm_id:
        cfg["vm_id"] = env_vm_id

    return cfg


def save_config(cfg: dict[str, Any], paths: MusedPaths | None = None) -> None:
    """Persist config.json atomically under the config file lock with 0600 mode."""
    resolved = paths if paths is not None else resolve_paths()
    lock_path = resolved.config_dir / ".config.lock"
    with file_lock(lock_path):
        atomic_write_json(resolved.config_file, cfg, mode=0o600)


def env_bool(
    name: str,
    default: bool = False,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Parse a boolean environment variable."""
    env_map = os.environ if env is None else env
    raw = _get_env(env_map, name)
    if raw is None:
        return default
    lowered = raw.lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    return default


def env_int(
    name: str,
    default: int,
    env: Mapping[str, str] | None = None,
) -> int:
    """Parse an integer environment variable, falling back to default on error."""
    env_map = os.environ if env is None else env
    raw = _get_env(env_map, name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def env_float(
    name: str,
    default: float,
    env: Mapping[str, str] | None = None,
) -> float:
    """Parse a float environment variable, falling back to default on error."""
    env_map = os.environ if env is None else env
    raw = _get_env(env_map, name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def ensure_private_dir(path: Path) -> None:
    """Create ``path`` (and missing parents) and apply ``0o700`` on POSIX."""
    path.mkdir(parents=True, exist_ok=True)
    if not _IS_WINDOWS:
        with contextlib.suppress(OSError):
            os.chmod(path, 0o700)


__all__ = [
    "DEFAULT_ACCOUNT",
    "MusedPaths",
    "atomic_write_json",
    "atomic_write_text",
    "ensure_private_dir",
    "env_bool",
    "env_float",
    "env_int",
    "file_lock",
    "load_config",
    "read_json_file",
    "resolve_cookies_path",
    "resolve_paths",
    "save_config",
]
