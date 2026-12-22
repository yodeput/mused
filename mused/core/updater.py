"""Explicit-only self-updater for mused with SHA256 verification and installer detection."""

from __future__ import annotations

import contextlib
import hashlib
import hmac
import importlib.metadata
import inspect
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import mused
from mused import __version__
from mused.core.config import MusedPaths, load_config, resolve_paths, save_config

try:
    from curl_cffi import requests as rq

    _CURL_IMPORT_ERROR: BaseException | None = None
except (ImportError, OSError) as _curl_error:  # pragma: no cover - broken native dep fallback
    rq = None  # type: ignore[assignment]
    _CURL_IMPORT_ERROR = _curl_error

InstallMethod = Literal["uv_tool", "pipx", "editable_git", "pip_venv", "system"]

GITHUB_REPO = "yodeput/mused"
GITHUB_API_BASE = f"https://api.github.com/repos/{GITHUB_REPO}"
GITHUB_REPO_URL = f"https://github.com/{GITHUB_REPO}"
CANARY_GIT_SPEC = f"git+{GITHUB_REPO_URL}@main"
VALID_CHANNELS = ("stable", "canary")

_DEFAULT_HTTP_TIMEOUT = 20.0
_DOWNLOAD_CHUNK_SIZE = 16384
_HASH_CHUNK_SIZE = 65536
_PROGRESS_BAR_WIDTH = 24
_SHA256_LINE_RE = re.compile(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$")
_VERSION_RE = re.compile(
    r"^[vV]?(?P<release>\d+(?:\.\d+)*)"
    r"(?:(?P<pre_kind>a|alpha|b|beta|rc)(?P<pre_num>\d+))?"
    r"(?:\.post(?P<post_num>\d+))?"
    r"(?:\.dev(?P<dev_num>\d+))?$",
    re.IGNORECASE,
)


def _require_http() -> Any:
    if rq is None:
        detail = f" ({_CURL_IMPORT_ERROR})" if _CURL_IMPORT_ERROR is not None else ""
        raise RuntimeError(f"curl_cffi is unavailable{detail}; reinstall project dependencies")
    return rq


def _accepts_kwarg(fn: Any, name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return True
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            return True
        if param.name == name and param.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            return True
    return False


def _default_http_get(
    url: str,
    *,
    headers: dict[str, str],
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> Any:
    return _require_http().get(
        url,
        headers=headers,
        timeout=timeout,
        allow_redirects=True,
    )


def _invoke_http_get(
    http_get: Any,
    url: str,
    *,
    headers: dict[str, str],
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> Any:
    getter = _default_http_get if http_get is None else http_get
    kwargs: dict[str, Any] = {}
    if _accepts_kwarg(getter, "headers"):
        kwargs["headers"] = headers
    if _accepts_kwarg(getter, "timeout"):
        kwargs["timeout"] = timeout
    return getter(url, **kwargs)


def _response_status(resp: Any) -> int:
    return int(getattr(resp, "status_code", getattr(resp, "status", 0)))


def _response_text(resp: Any) -> str:
    text = getattr(resp, "text", None)
    if isinstance(text, str):
        return text
    content = getattr(resp, "content", b"")
    if isinstance(content, (bytes, bytearray)):
        return bytes(content).decode("utf-8", errors="replace")
    return ""


def _response_bytes(resp: Any) -> bytes:
    content = getattr(resp, "content", None)
    if isinstance(content, (bytes, bytearray)):
        return bytes(content)
    text = getattr(resp, "text", None)
    if isinstance(text, str):
        return text.encode("utf-8")
    return b""


def _response_json(resp: Any) -> Any:
    json_fn = getattr(resp, "json", None)
    if callable(json_fn):
        try:
            return json_fn()
        except ValueError as exc:
            raise RuntimeError(f"Invalid JSON response from GitHub: {exc}") from exc
    text = _response_text(resp)
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Invalid JSON response from GitHub: {exc}") from exc


def _response_json_object(resp: Any, *, label: str) -> dict[str, Any]:
    payload = _response_json(resp)
    if isinstance(payload, dict):
        return payload
    raise RuntimeError(f"Unexpected GitHub {label} response payload.")


def _raise_for_http_error(resp: Any, url: str) -> None:
    status = _response_status(resp)
    if 200 <= status < 300:
        return
    if status in (403, 429):
        raise RuntimeError(
            f"GitHub request failed with HTTP {status} for {url}. "
            "You may have hit the GitHub API rate limit; set GITHUB_TOKEN and retry."
        )
    if status == 404:
        raise RuntimeError(f"GitHub resource not found (HTTP 404): {url}")
    raise RuntimeError(f"GitHub request failed with HTTP {status} for {url}")


def _resolve_github_token(github_token: str | None) -> str | None:
    if github_token is not None:
        stripped = github_token.strip()
        return stripped or None
    env_token = os.environ.get("GITHUB_TOKEN")
    if env_token is None:
        return None
    stripped = env_token.strip()
    return stripped or None


def _github_api_headers(token: str | None) -> dict[str, str]:
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": f"mused/{__version__}",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _download_headers() -> dict[str, str]:
    return {
        "User-Agent": f"mused/{__version__}",
    }


def _normalize_version(raw: str) -> str:
    return raw.strip().lstrip("vV")


def _parse_version_key(raw: str) -> tuple[Any, ...] | None:
    match = _VERSION_RE.match(raw.strip())
    if not match:
        return None
    release = tuple(int(part) for part in match.group("release").split("."))
    while len(release) < 3:
        release = (*release, 0)

    pre_kind = (match.group("pre_kind") or "").lower()
    pre_num = int(match.group("pre_num")) if match.group("pre_num") is not None else 0
    post_num = int(match.group("post_num")) if match.group("post_num") is not None else 0
    dev_num = int(match.group("dev_num")) if match.group("dev_num") is not None else 0

    pre_ranks = {"a": 1, "alpha": 1, "b": 2, "beta": 2, "rc": 3}
    if match.group("dev_num") is not None and not pre_kind:
        stage = (0, 0, dev_num)
    elif pre_kind:
        dev_rank = (0, dev_num) if match.group("dev_num") is not None else (1, 0)
        stage = (1, pre_ranks[pre_kind], pre_num, dev_rank)
    elif match.group("post_num") is not None:
        stage = (3, post_num, 0)
    else:
        stage = (2, 0, 0)

    return (release, stage)


def _is_newer_version(latest: str, current: str) -> bool:
    latest_key = _parse_version_key(latest)
    current_key = _parse_version_key(current)
    if latest_key is not None and current_key is not None:
        return latest_key > current_key
    return _normalize_version(latest) != _normalize_version(current)


def _split_cross_platform_parts(path: Path) -> list[str]:
    normalized = str(path).replace("\\", "/")
    parts = [part for part in normalized.split("/") if part]
    return parts


def _join_cross_platform_prefix(raw_path: Path, count: int) -> Path:
    raw_str = str(raw_path).replace("\\", "/")
    leading_slash = raw_str.startswith("/")
    parts = [part for part in raw_str.split("/") if part][:count]
    joined = "/".join(parts)
    if leading_slash:
        return Path("/" + joined)
    return Path(joined)


def _match_consecutive_segments(
    path: Path, first: str, second: str
) -> Path | None:
    parts = _split_cross_platform_parts(path)
    lowered = [part.lower() for part in parts]
    for idx in range(len(lowered) - 2):
        if lowered[idx] == first and lowered[idx + 1] == second:
            return _join_cross_platform_prefix(path, idx + 3)
    return None


def _match_env_var_root(path: Path, env_var: str, *, include_child: bool = True) -> Path | None:
    raw = os.environ.get(env_var, "").strip()
    if not raw:
        return None
    base = Path(raw).expanduser()
    base_parts = [p.lower() for p in _split_cross_platform_parts(base)]
    path_parts = [p.lower() for p in _split_cross_platform_parts(path)]
    if not base_parts or len(path_parts) <= len(base_parts):
        return None
    if path_parts[: len(base_parts)] != base_parts:
        return None
    take = len(base_parts) + (1 if include_child else 0)
    return _join_cross_platform_prefix(path, min(take, len(path_parts)))


def _match_pipx_home_root(path: Path) -> Path | None:
    raw = os.environ.get("PIPX_HOME", "").strip()
    if not raw:
        return None
    base = Path(raw).expanduser() / "venvs"
    base_parts = [p.lower() for p in _split_cross_platform_parts(base)]
    path_parts = [p.lower() for p in _split_cross_platform_parts(path)]
    if not base_parts or len(path_parts) <= len(base_parts):
        return None
    if path_parts[: len(base_parts)] != base_parts:
        return None
    return _join_cross_platform_prefix(path, len(base_parts) + 1)


def _env_prefix_for_executable(exe: Path) -> Path:
    parent = exe.parent
    if parent.name.lower() in {"bin", "scripts"}:
        return parent.parent
    return parent


def _file_url_to_path(url: str) -> Path | None:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme.lower() != "file":
        return None
    raw_path = urllib.request.url2pathname(parsed.path)
    if parsed.netloc and parsed.netloc.lower() != "localhost":
        raw_path = f"//{parsed.netloc}{raw_path}"
    if not raw_path:
        return None
    return Path(raw_path)


def _find_git_root(start: Path) -> Path | None:
    candidate = start.resolve() if start.exists() else start
    if candidate.is_file():
        candidate = candidate.parent
    for current in (candidate, *candidate.parents):
        if (current / ".git").exists():
            return current
    return None


def _editable_git_root_from_direct_url(raw_json: str) -> Path | None:
    try:
        data = json.loads(raw_json)
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    dir_info = data.get("dir_info")
    if not isinstance(dir_info, dict) or dir_info.get("editable") is not True:
        return None
    url = data.get("url")
    if not isinstance(url, str):
        return None
    source_path = _file_url_to_path(url)
    if source_path is None:
        return None
    return _find_git_root(source_path)


def _find_editable_git_in_env(env_prefix: Path) -> Path | None:
    if not env_prefix.exists():
        return None
    site_dirs: list[Path] = []
    for candidate in (
        env_prefix / "Lib" / "site-packages",
        env_prefix / "lib" / "site-packages",
    ):
        if candidate.is_dir():
            site_dirs.append(candidate)
    for lib_name in ("lib", "lib64"):
        lib_dir = env_prefix / lib_name
        if lib_dir.is_dir():
            for sp in sorted(lib_dir.glob("python*/site-packages")):
                if sp.is_dir() and sp not in site_dirs:
                    site_dirs.append(sp)

    for sp in site_dirs:
        for dist_dir in sorted(sp.glob("mused-*.dist-info")):
            direct_url_file = dist_dir / "direct_url.json"
            if direct_url_file.is_file():
                try:
                    raw = direct_url_file.read_text(encoding="utf-8")
                except OSError:
                    continue
                git_root = _editable_git_root_from_direct_url(raw)
                if git_root is not None:
                    return git_root
    return None


def _find_editable_git_from_current_runtime() -> Path | None:
    with contextlib.suppress(OSError, ValueError):
        for dist in importlib.metadata.distributions():
            name = (dist.metadata.get("Name") or "").strip().lower()
            if name != "mused":
                continue
            raw = dist.read_text("direct_url.json")
            if raw:
                git_root = _editable_git_root_from_direct_url(raw)
                if git_root is not None:
                    return git_root

    mused_file = getattr(mused, "__file__", None)
    if isinstance(mused_file, str) and mused_file:
        pkg_path = Path(mused_file).resolve()
        lowered_parts = {p.lower() for p in pkg_path.parts}
        if "site-packages" not in lowered_parts and "dist-packages" not in lowered_parts:
            return _find_git_root(pkg_path.parent)
    return None


def detect_install_method(executable: Path | None = None) -> tuple[InstallMethod, Path | None]:
    """Detect how mused was installed for the given (or current) Python executable."""
    inspect_live_runtime = executable is None
    raw_exe = Path(sys.executable) if executable is None else Path(executable)
    exe = raw_exe.expanduser() if str(raw_exe).startswith("~") else raw_exe

    # 1. uv tool environment
    uv_root = _match_consecutive_segments(exe, "uv", "tools") or _match_env_var_root(
        exe, "UV_TOOL_DIR", include_child=True
    )
    if uv_root is not None:
        return ("uv_tool", uv_root)

    # 2. pipx environment
    pipx_root = (
        _match_consecutive_segments(exe, "pipx", "venvs")
        or _match_env_var_root(exe, "PIPX_LOCAL_VENVS", include_child=True)
        or _match_pipx_home_root(exe)
    )
    if pipx_root is not None:
        return ("pipx", pipx_root)

    # 3. Editable git checkout (direct_url.json editable metadata + .git)
    env_prefix = _env_prefix_for_executable(exe)
    editable_root = _find_editable_git_in_env(env_prefix)
    if editable_root is None and inspect_live_runtime:
        editable_root = _find_editable_git_from_current_runtime()
    if editable_root is not None:
        return ("editable_git", editable_root)

    # 4. Standard virtualenv (pip)
    if (env_prefix / "pyvenv.cfg").is_file():
        return ("pip_venv", env_prefix)
    if inspect_live_runtime and (
        sys.prefix != sys.base_prefix or getattr(sys, "real_prefix", None) is not None
    ):
        return ("pip_venv", Path(sys.prefix))

    # 5. Externally/system-managed Python
    return ("system", None)


def _validate_channel(channel: str) -> str:
    normalized = channel.strip().lower()
    if normalized not in VALID_CHANNELS:
        raise ValueError(
            f"Unsupported update channel: {channel!r}. Expected one of: {', '.join(VALID_CHANNELS)}."
        )
    return normalized


def _extract_release_assets(payload: dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    assets = payload.get("assets")
    if not isinstance(assets, list):
        return (None, None, None)

    wheel_name: str | None = None
    wheel_url: str | None = None
    fallback_wheel: tuple[str, str] | None = None
    checksums_url: str | None = None

    for asset in assets:
        if not isinstance(asset, dict):
            continue
        name = str(asset.get("name") or "").strip()
        download_url = str(asset.get("browser_download_url") or "").strip()
        if not name or not download_url:
            continue
        if name == "SHA256SUMS.txt":
            checksums_url = download_url
        elif name.endswith(".whl"):
            if "mused" in name.lower() and wheel_name is None:
                wheel_name = name
                wheel_url = download_url
            elif fallback_wheel is None:
                fallback_wheel = (name, download_url)

    if wheel_name is None and fallback_wheel is not None:
        wheel_name, wheel_url = fallback_wheel

    return (wheel_name, wheel_url, checksums_url)


def check_for_update(
    *,
    channel: str = "stable",
    target_version: str | None = None,
    http_get: Any = None,
    github_token: str | None = None,
) -> dict[str, Any]:
    """Query GitHub for the latest mused release, specific tag, or canary commit."""
    effective_channel = _validate_channel(channel)
    token = _resolve_github_token(github_token)
    headers = _github_api_headers(token)
    current_version = __version__

    if target_version is not None:
        tag = target_version.strip()
        if not tag:
            raise ValueError("target_version must be a non-empty GitHub release tag (e.g. 'v0.1.0').")
        url = f"{GITHUB_API_BASE}/releases/tags/{urllib.parse.quote(tag, safe='')}"
        resp = _invoke_http_get(http_get, url, headers=headers)
        if _response_status(resp) == 404 and not tag.startswith(("v", "V")):
            alt_tag = f"v{tag}"
            alt_url = f"{GITHUB_API_BASE}/releases/tags/{urllib.parse.quote(alt_tag, safe='')}"
            alt_resp = _invoke_http_get(http_get, alt_url, headers=headers)
            if 200 <= _response_status(alt_resp) < 300:
                resp = alt_resp
                url = alt_url
                tag = alt_tag
        _raise_for_http_error(resp, url)
        payload = _response_json_object(resp, label="release")
        tag_name = str(payload.get("tag_name") or tag).strip()
        latest_version = _normalize_version(tag_name)
        release_url = str(
            payload.get("html_url") or f"{GITHUB_REPO_URL}/releases/tag/{tag_name}"
        )
        wheel_name, wheel_url, checksums_url = _extract_release_assets(payload)
        update_available = _normalize_version(latest_version) != _normalize_version(current_version)
        return {
            "current_version": current_version,
            "latest_version": latest_version,
            "tag": tag_name,
            "channel": effective_channel,
            "update_available": update_available,
            "release_url": release_url,
            "wheel_name": wheel_name,
            "wheel_url": wheel_url,
            "checksums_url": checksums_url,
            "commit_sha": None,
            "git_url": None,
        }

    if effective_channel == "canary":
        url = f"{GITHUB_API_BASE}/commits/main"
        resp = _invoke_http_get(http_get, url, headers=headers)
        _raise_for_http_error(resp, url)
        payload = _response_json_object(resp, label="commit")
        sha = str(payload.get("sha") or "").strip()
        if not sha:
            raise RuntimeError("GitHub commit response is missing 'sha'.")
        short_sha = sha[:7]
        release_url = str(payload.get("html_url") or f"{GITHUB_REPO_URL}/commit/{sha}")
        return {
            "current_version": current_version,
            "latest_version": f"canary-{short_sha}",
            "tag": short_sha,
            "channel": "canary",
            "update_available": True,
            "release_url": release_url,
            "wheel_name": None,
            "wheel_url": None,
            "checksums_url": None,
            "commit_sha": sha,
            "git_url": CANARY_GIT_SPEC,
        }

    # Stable channel: latest GitHub release
    url = f"{GITHUB_API_BASE}/releases/latest"
    resp = _invoke_http_get(http_get, url, headers=headers)
    _raise_for_http_error(resp, url)
    payload = _response_json_object(resp, label="release")
    tag_name = str(payload.get("tag_name") or "").strip()
    if not tag_name:
        raise RuntimeError("GitHub release response is missing 'tag_name'.")
    latest_version = _normalize_version(tag_name)
    release_url = str(
        payload.get("html_url") or f"{GITHUB_REPO_URL}/releases/tag/{tag_name}"
    )
    wheel_name, wheel_url, checksums_url = _extract_release_assets(payload)
    update_available = _is_newer_version(latest_version, current_version)
    return {
        "current_version": current_version,
        "latest_version": latest_version,
        "tag": tag_name,
        "channel": "stable",
        "update_available": update_available,
        "release_url": release_url,
        "wheel_name": wheel_name,
        "wheel_url": wheel_url,
        "checksums_url": checksums_url,
        "commit_sha": None,
        "git_url": None,
    }


def _parse_sha256_sums(sums_text: str, filename: str) -> str | None:
    exact_match: str | None = None
    basename_matches: list[str] = []

    for line in sums_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        match = _SHA256_LINE_RE.match(line)
        if not match:
            continue
        digest = match.group(1).lower()
        entry_name = match.group(2).strip()
        if entry_name == filename:
            exact_match = digest
            break
        normalized_entry = entry_name.replace("\\", "/")
        if normalized_entry.rsplit("/", 1)[-1] == filename:
            basename_matches.append(digest)

    if exact_match is not None:
        return exact_match
    if len(basename_matches) == 1:
        return basename_matches[0]
    return None


def _unlink_quietly(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


def verify_sha256(file_path: Path, sums_text: str, filename: str) -> None:
    """Verify file_path against SHA256SUMS.txt; delete file_path and raise RuntimeError on failure."""
    expected = _parse_sha256_sums(sums_text, filename)
    if expected is None:
        _unlink_quietly(file_path)
        raise RuntimeError(
            f"Checksum entry for {filename!r} not found in SHA256SUMS.txt; "
            "deleted unverified file."
        )

    if not file_path.is_file():
        raise RuntimeError(f"Downloaded file not found for SHA256 verification: {file_path}")

    hasher = hashlib.sha256()
    with file_path.open("rb") as handle:
        while True:
            chunk = handle.read(_HASH_CHUNK_SIZE)
            if not chunk:
                break
            hasher.update(chunk)
    actual = hasher.hexdigest().lower()

    if not hmac.compare_digest(actual, expected):
        _unlink_quietly(file_path)
        raise RuntimeError(
            f"SHA256 mismatch for {filename}: expected {expected}, got {actual}. "
            "Deleted tampered file before installation."
        )


def _run_subprocess(
    runner: Any,
    cmd: list[str],
    *,
    cwd: Path | None = None,
) -> tuple[int, str, str]:
    if runner is None:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd) if cwd is not None else None,
            capture_output=True,
            text=True,
            check=False,
        )
    else:
        kwargs: dict[str, Any] = {}
        if cwd is not None and _accepts_kwarg(runner, "cwd"):
            kwargs["cwd"] = cwd
        if _accepts_kwarg(runner, "capture_output"):
            kwargs["capture_output"] = True
        if _accepts_kwarg(runner, "text"):
            kwargs["text"] = True
        if _accepts_kwarg(runner, "check"):
            kwargs["check"] = False
        proc = runner(cmd, **kwargs)

    if isinstance(proc, dict):
        returncode = int(proc.get("returncode", 0))
        stdout = str(proc.get("stdout", "") or "")
        stderr = str(proc.get("stderr", "") or "")
    else:
        returncode = int(getattr(proc, "returncode", 0))
        stdout = str(getattr(proc, "stdout", "") or "")
        stderr = str(getattr(proc, "stderr", "") or "")
    return (returncode, stdout, stderr)


def _run_checked(
    runner: Any,
    cmd: list[str],
    *,
    cwd: Path | None = None,
) -> tuple[str, str]:
    returncode, stdout, stderr = _run_subprocess(runner, cmd, cwd=cwd)
    if returncode != 0:
        detail = (stderr or stdout).strip()
        suffix = f": {detail}" if detail else ""
        raise RuntimeError(f"Command failed (exit {returncode}): {' '.join(cmd)}{suffix}")
    return (stdout, stderr)


def _validate_asset_filename(wheel_name: str) -> str:
    cleaned = wheel_name.strip()
    if (
        not cleaned
        or "/" in cleaned
        or "\\" in cleaned
        or cleaned in {".", ".."}
        or Path(cleaned).name != cleaned
    ):
        raise RuntimeError(f"Refusing unsafe release asset filename: {wheel_name!r}")
    return cleaned


def _system_upgrade_command(info: dict[str, Any], *, effective_channel: str, target_version: str | None) -> str:
    if effective_channel == "canary" and target_version is None:
        return f"uv tool install --force {CANARY_GIT_SPEC}"
    if info.get("wheel_url"):
        return f"uv tool install --force {info['wheel_url']}"
    if target_version:
        return f"uv tool install --force git+{GITHUB_REPO_URL}@{info['tag']}"
    return f"uv tool install --force {GITHUB_REPO_URL}"


def _build_installer_command(
    install_method: InstallMethod,
    target: str,
    *,
    executable: Path,
    force: bool,
) -> list[str]:
    if install_method == "uv_tool":
        return ["uv", "tool", "install", "--force", target]
    if install_method == "pipx":
        return ["pipx", "install", "--force", target]
    if install_method == "pip_venv":
        cmd = [str(executable), "-m", "pip", "install", "--upgrade"]
        if force:
            cmd.append("--force-reinstall")
        cmd.append(target)
        return cmd
    raise RuntimeError(f"Unsupported installer target for install method: {install_method}")


def format_progress_bar(
    percent: int,
    *,
    width: int = _PROGRESS_BAR_WIDTH,
    label: str = "",
) -> str:
    """Render a plain-ASCII progress bar from 0% to 100% with no ANSI escapes."""
    pct = max(0, min(100, int(percent)))
    bar_width = max(1, int(width))
    filled = round((pct / 100.0) * bar_width)
    bar = "#" * filled + "-" * (bar_width - filled)
    if label:
        return f"{label}: [{bar}] {pct:3d}%"
    return f"[{bar}] {pct:3d}%"


def _extract_content_length(resp: Any) -> int | None:
    headers = getattr(resp, "headers", None)
    if not headers:
        return None
    raw: Any = None
    if hasattr(headers, "get"):
        raw = headers.get("content-length") or headers.get("Content-Length")
    if raw is None:
        return None
    try:
        val = int(str(raw).strip())
        return val if val > 0 else None
    except ValueError:
        return None


def _download_to_file(
    url: str,
    dest_path: Path,
    *,
    headers: dict[str, str],
    http_get: Any = None,
    progress_cb: Callable[[str, int, int | None], None] | None = None,
    label: str = "",
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> int:
    """Download ``url`` to ``dest_path`` with optional 0%..100% progress callbacks."""
    if http_get is None:
        resp = _require_http().get(
            url,
            headers=headers,
            timeout=timeout,
            allow_redirects=True,
            stream=True,
        )
    else:
        resp = _invoke_http_get(http_get, url, headers=headers, timeout=timeout)

    try:
        _raise_for_http_error(resp, url)
        total = _extract_content_length(resp)
        iter_fn = getattr(resp, "iter_content", None)

        if callable(iter_fn):
            if progress_cb is not None:
                progress_cb(label, 0, total)
            downloaded = 0
            with dest_path.open("wb") as handle:
                for chunk in iter_fn(chunk_size=_DOWNLOAD_CHUNK_SIZE):
                    if not chunk:
                        continue
                    data = bytes(chunk)
                    handle.write(data)
                    downloaded += len(data)
                    if progress_cb is not None:
                        progress_cb(label, downloaded, total)
            final_total = total if (total is not None and total >= downloaded) else downloaded
            if progress_cb is not None:
                progress_cb(label, final_total, final_total)
            return downloaded

        raw_bytes = _response_bytes(resp)
        total_len = len(raw_bytes)
        if progress_cb is not None:
            progress_cb(label, 0, total_len)
        dest_path.write_bytes(raw_bytes)
        if progress_cb is not None:
            progress_cb(label, total_len, total_len)
        return total_len
    finally:
        close_fn = getattr(resp, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()


def run_update(
    *,
    check_only: bool = False,
    force: bool = False,
    channel: str | None = None,
    target_version: str | None = None,
    paths: MusedPaths | None = None,
    http_get: Any = None,
    runner: Any = None,
    executable: Path | None = None,
    github_token: str | None = None,
    progress_cb: Callable[[str, int, int | None], None] | None = None,
) -> dict[str, Any]:
    """Check for and optionally install mused updates (explicitly invoked only)."""
    resolved_paths = paths if paths is not None else resolve_paths()
    cfg = load_config(resolved_paths)

    if channel is not None:
        effective_channel = _validate_channel(channel)
        if cfg.get("update_channel") != effective_channel:
            cfg["update_channel"] = effective_channel
            save_config(cfg, resolved_paths)
    else:
        stored = cfg.get("update_channel")
        effective_channel = stored if isinstance(stored, str) and stored in VALID_CHANNELS else "stable"

    install_method, install_path = (
        detect_install_method() if executable is None else detect_install_method(executable)
    )
    exe_path = Path(sys.executable) if executable is None else Path(executable)

    info = check_for_update(
        channel=effective_channel,
        target_version=target_version,
        http_get=http_get,
        github_token=github_token,
    )

    if effective_channel == "canary" and target_version is None and info.get("commit_sha"):
        recorded_sha = cfg.get("canary_sha")
        if isinstance(recorded_sha, str) and recorded_sha == info["commit_sha"]:
            info["update_available"] = False

    result: dict[str, Any] = {
        "current_version": info["current_version"],
        "latest_version": info["latest_version"],
        "tag": info["tag"],
        "channel": effective_channel,
        "update_available": bool(info["update_available"]),
        "install_method": install_method,
        "install_path": str(install_path) if install_path is not None else None,
        "release_url": info["release_url"],
        "updated": False,
        "status": "checked",
        "command": None,
        "message": "",
    }

    if check_only:
        if result["update_available"]:
            result["message"] = (
                f"Update available: {result['current_version']} -> {result['latest_version']} "
                f"({result['release_url']})"
            )
        else:
            result["message"] = (
                f"mused {result['current_version']} is up to date ({effective_channel} channel)."
            )
        return result

    if not force and not result["update_available"]:
        result["status"] = "up_to_date"
        result["message"] = (
            f"mused {result['current_version']} is already up to date ({effective_channel} channel)."
        )
        return result

    if install_method == "system":
        guidance_cmd = _system_upgrade_command(
            info,
            effective_channel=effective_channel,
            target_version=target_version,
        )
        result["status"] = "manual_required"
        result["command"] = guidance_cmd
        result["message"] = (
            "mused is installed in a system-managed Python environment and will not be modified "
            f"automatically. Run: {guidance_cmd}"
        )
        return result

    if install_method == "editable_git":
        if install_path is None:
            raise RuntimeError("Could not determine git repository root for editable installation.")
        stdout, _ = _run_checked(runner, ["git", "status", "--porcelain"], cwd=install_path)
        if stdout.strip():
            raise RuntimeError(
                f"Refusing to update editable git checkout at {install_path}: "
                "working tree has uncommitted changes. Commit, stash, or discard your changes "
                "before running 'mused update'."
            )

        if target_version is not None:
            _run_checked(runner, ["git", "fetch", "--tags"], cwd=install_path)
            _run_checked(runner, ["git", "checkout", info["tag"]], cwd=install_path)
        else:
            _run_checked(runner, ["git", "pull", "--ff-only"], cwd=install_path)

        if shutil.which("uv") is not None:
            reinstall_cmd = ["uv", "pip", "install", "--python", str(exe_path), "-e", "."]
        else:
            reinstall_cmd = [str(exe_path), "-m", "pip", "install", "-e", "."]
        _run_checked(runner, reinstall_cmd, cwd=install_path)

        if effective_channel == "canary" and target_version is None and info.get("commit_sha"):
            cfg["canary_sha"] = info["commit_sha"]
            save_config(cfg, resolved_paths)
        elif effective_channel == "stable" and "canary_sha" in cfg:
            cfg.pop("canary_sha", None)
            save_config(cfg, resolved_paths)

        result["updated"] = True
        result["status"] = "updated"
        result["command"] = " ".join(reinstall_cmd)
        result["message"] = (
            f"Updated editable git checkout at {install_path} to {result['latest_version']}."
        )
        return result

    # uv_tool, pipx, pip_venv
    if effective_channel == "canary" and target_version is None:
        install_cmd = _build_installer_command(
            install_method,
            CANARY_GIT_SPEC,
            executable=exe_path,
            force=force,
        )
        _run_checked(runner, install_cmd)
        if info.get("commit_sha"):
            cfg["canary_sha"] = info["commit_sha"]
            save_config(cfg, resolved_paths)
        result["updated"] = True
        result["status"] = "updated"
        result["command"] = " ".join(install_cmd)
        result["message"] = (
            f"Updated mused to {result['latest_version']} via {install_method}."
        )
        return result

    wheel_name_raw = info.get("wheel_name")
    wheel_url = info.get("wheel_url")
    checksums_url = info.get("checksums_url")
    if not wheel_name_raw or not wheel_url or not checksums_url:
        raise RuntimeError(
            f"Release {info['tag']} is missing a wheel (.whl) or SHA256SUMS.txt asset; "
            "refusing unverified update."
        )

    wheel_name = _validate_asset_filename(str(wheel_name_raw))
    dl_headers = _download_headers()

    with tempfile.TemporaryDirectory(prefix="mused-update-") as tmp_dir:
        sums_resp = _invoke_http_get(http_get, str(checksums_url), headers=dl_headers)
        _raise_for_http_error(sums_resp, str(checksums_url))
        sums_text = _response_text(sums_resp)

        wheel_path = Path(tmp_dir) / wheel_name
        _download_to_file(
            str(wheel_url),
            wheel_path,
            headers=dl_headers,
            http_get=http_get,
            progress_cb=progress_cb,
            label=f"Downloading {wheel_name}",
        )

        # Strictly verify SHA256 before invoking any installer; deletes wheel_path on mismatch.
        verify_sha256(wheel_path, sums_text, wheel_name)

        install_cmd = _build_installer_command(
            install_method,
            str(wheel_path),
            executable=exe_path,
            force=force,
        )
        _run_checked(runner, install_cmd)

    if "canary_sha" in cfg:
        cfg.pop("canary_sha", None)
        save_config(cfg, resolved_paths)

    result["updated"] = True
    result["status"] = "updated"
    result["command"] = " ".join(install_cmd)
    result["message"] = (
        f"Updated mused from {result['current_version']} to {result['latest_version']} "
        f"via {install_method}."
    )
    return result


__all__ = [
    "CANARY_GIT_SPEC",
    "GITHUB_API_BASE",
    "GITHUB_REPO",
    "GITHUB_REPO_URL",
    "VALID_CHANNELS",
    "InstallMethod",
    "check_for_update",
    "detect_install_method",
    "format_progress_bar",
    "run_update",
    "verify_sha256",
]
