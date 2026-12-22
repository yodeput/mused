"""Zero-Node Chromium CDP login, manual cookie import, logout, and Muse VM wake helpers."""

from __future__ import annotations

import contextlib
import inspect
import json
import os
import re
import shlex
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mused.core.config import (
    DEFAULT_ACCOUNT,
    MusedPaths,
    atomic_write_text,
    ensure_private_dir,
    file_lock,
    load_config,
    resolve_cookies_path,
    resolve_paths,
)
from mused.core.gateway import (
    AuthError,
    Gateway,
    GatewayError,
    VMUnavailableError,
    fetch_access_token,
    fetch_session_info,
    hatch_headers,
    load_cookies,
)

try:
    from curl_cffi import CurlError
    from curl_cffi import requests as rq
    from curl_cffi.requests import WebSocket, WebSocketTimeout

    _CURL_IMPORT_ERROR: BaseException | None = None
except (ImportError, OSError) as _curl_error:  # pragma: no cover - broken native dep fallback
    CurlError = OSError  # type: ignore[assignment,misc]
    rq = None  # type: ignore[assignment]
    WebSocket = None  # type: ignore[assignment]
    WebSocketTimeout = TimeoutError  # type: ignore[assignment]
    _CURL_IMPORT_ERROR = _curl_error

MUSE_LOGIN_URL = "https://muse.ai/"
MUSE_WAKE_URL = "https://muse.ai/api/hatch/vm/wake"
_CDP_POLL_INTERVAL = 1.5
_CDP_DISCOVERY_TIMEOUT = 20.0
_DEFAULT_CDP_PORTS: tuple[int, ...] = (9222,)
_CDP_PROBE_TIMEOUT = 0.4

_COOKIE_HEADER_PREFIX_RE = re.compile(r"^cookie\s*:\s*", re.IGNORECASE)
_CURL_CMD_RE = re.compile(r"(?im)^\s*curl(?:\.exe)?\b")
_PS_NET_COOKIE_RE = re.compile(
    r"""System\.Net\.Cookie\s*\(\s*(['"])(.*?)\1\s*,\s*(['"])(.*?)\3"""
    r"""(?:\s*,\s*(['"])(.*?)\5(?:\s*,\s*(['"])(.*?)\7)?)?\s*\)""",
    re.IGNORECASE,
)
_PS_HEADER_COOKIE_RE = re.compile(
    r"""(['"])cookie\1\s*=\s*(['"])(.*?)\2""",
    re.IGNORECASE,
)
_CURL_FLAG_COOKIE_HEADER_RE = re.compile(
    r"""(?i)(?:^|\s)(?:-H|--header)(?:=|\s+)(?:\$)?(['"])\s*cookie\s*:\s*(.*?)\1"""
)
_CURL_FLAG_B_RE = re.compile(
    r"""(?i)(?:^|\s)(?:-b|--cookie)(?:=|\s+)(?:\$)?(['"])(.*?)\1"""
)


class BrowserNotFoundError(AuthError):
    """Raised when no supported Chromium-based browser executable can be located."""


class HeadlessEnvironmentError(AuthError):
    """Raised when interactive browser login is attempted without a graphical display."""


def _require_http() -> tuple[Any, Any]:
    if rq is None or WebSocket is None:
        detail = f" ({_CURL_IMPORT_ERROR})" if _CURL_IMPORT_ERROR is not None else ""
        raise AuthError(f"curl_cffi is unavailable{detail}; reinstall project dependencies")
    return rq, WebSocket


def is_headless_environment(
    env: Mapping[str, str] | None = None,
    *,
    platform: str | None = None,
) -> bool:
    """Return True on Linux when neither DISPLAY nor WAYLAND_DISPLAY is configured."""
    plat = sys.platform if platform is None else platform
    if not plat.startswith("linux"):
        return False
    env_map = os.environ if env is None else env
    display = (env_map.get("DISPLAY") or "").strip()
    wayland = (env_map.get("WAYLAND_DISPLAY") or "").strip()
    return not display and not wayland


def _macos_app_roots() -> tuple[Path, ...]:
    return (Path("/Applications"), Path.home() / "Applications")


def discover_chromium_browser(preferred: str | None = None) -> Path | None:
    """Locate an installed Chromium-based browser across Linux, macOS, and Windows."""
    if preferred is not None and preferred.strip():
        raw = preferred.strip()
        candidate = Path(raw).expanduser()
        if candidate.is_file():
            return candidate.resolve()
        found = shutil.which(raw)
        return Path(found) if found else None

    if sys.platform == "darwin":
        app_suffixes = [
            "Google Chrome.app/Contents/MacOS/Google Chrome",
            "Brave Browser.app/Contents/MacOS/Brave Browser",
            "Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
            "Chromium.app/Contents/MacOS/Chromium",
            "Arc.app/Contents/MacOS/Arc",
            "Vivaldi.app/Contents/MacOS/Vivaldi",
        ]
        for root in _macos_app_roots():
            for suffix in app_suffixes:
                path = root / suffix
                if path.is_file():
                    return path
        for cmd_name in ("google-chrome", "chromium", "brave-browser", "microsoft-edge"):
            found = shutil.which(cmd_name)
            if found:
                return Path(found)
        return None

    if sys.platform == "win32":
        for cmd_name in (
            "chrome.exe",
            "chrome",
            "msedge.exe",
            "msedge",
            "brave.exe",
            "brave",
            "chromium.exe",
            "chromium",
        ):
            found = shutil.which(cmd_name)
            if found:
                return Path(found)

        roots: list[Path] = []
        for env_key, fallback in (
            ("PROGRAMFILES", r"C:\Program Files"),
            ("PROGRAMFILES(X86)", r"C:\Program Files (x86)"),
            ("LOCALAPPDATA", None),
        ):
            val = (os.environ.get(env_key) or "").strip()
            if val:
                roots.append(Path(val))
            elif fallback:
                roots.append(Path(fallback))

        rel_paths = [
            Path("Google") / "Chrome" / "Application" / "chrome.exe",
            Path("BraveSoftware") / "Brave-Browser" / "Application" / "brave.exe",
            Path("Microsoft") / "Edge" / "Application" / "msedge.exe",
            Path("Chromium") / "Application" / "chrome.exe",
        ]
        for root in roots:
            for rel in rel_paths:
                candidate = root / rel
                if candidate.is_file():
                    return candidate
        return None

    # Linux and other POSIX platforms
    for cmd_name in (
        "google-chrome",
        "google-chrome-stable",
        "chromium",
        "chromium-browser",
        "brave-browser",
        "brave-browser-stable",
        "microsoft-edge",
        "microsoft-edge-stable",
        "vivaldi",
    ):
        found = shutil.which(cmd_name)
        if found:
            return Path(found)

    for abs_path in (
        "/usr/bin/google-chrome",
        "/usr/bin/google-chrome-stable",
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
        "/usr/bin/brave-browser",
        "/usr/bin/microsoft-edge",
        "/snap/bin/chromium",
        "/var/lib/flatpak/exports/bin/com.google.Chrome",
        "/var/lib/flatpak/exports/bin/org.chromium.Chromium",
        "/var/lib/flatpak/exports/bin/com.brave.Browser",
    ):
        path = Path(abs_path)
        if path.is_file():
            return path

    return None


def _is_muse_domain(domain: str) -> bool:
    cleaned = domain.strip().lstrip(".").lower()
    if not cleaned:
        return True
    return cleaned in {"muse.ai", "metaaivm.com"} or cleaned.endswith(
        (".muse.ai", ".metaaivm.com")
    )


def _clean_field(value: Any) -> str:
    return str(value).replace("\r", "").replace("\n", "").replace("\t", " ")


def _coerce_expires(raw: Any) -> int:
    if raw is None or isinstance(raw, bool):
        return 0
    try:
        numeric = float(raw)
    except (TypeError, ValueError):
        return 0
    return int(numeric) if numeric > 0 else 0


def _normalize_cookie(
    item: Mapping[str, Any],
    *,
    default_domain: str = ".muse.ai",
) -> dict[str, Any] | None:
    raw_name = item.get("name")
    if raw_name is None:
        return None
    name = _clean_field(raw_name).strip()
    if not name or any(ch.isspace() for ch in name):
        return None
    raw_value = item.get("value")
    if raw_value is None:
        return None
    value = _clean_field(raw_value).strip()

    raw_domain = item.get("domain")
    domain = _clean_field(raw_domain).strip() if raw_domain else default_domain
    if not domain:
        domain = default_domain

    raw_path = item.get("path")
    path = _clean_field(raw_path).strip() if raw_path else "/"
    if not path:
        path = "/"

    expires = _coerce_expires(item.get("expires", item.get("expirationDate")))
    http_only = bool(item.get("httpOnly", item.get("http_only", False)))
    secure = bool(item.get("secure", True))

    return {
        "name": name,
        "value": value,
        "domain": domain,
        "path": path,
        "expires": expires,
        "httpOnly": http_only,
        "secure": secure,
    }


def _dedupe_cookies(cookies: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    ordered_keys: list[tuple[str, str, str]] = []
    by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    for cookie in cookies:
        key = (cookie["name"], cookie["domain"].lower(), cookie["path"])
        if key not in by_key:
            ordered_keys.append(key)
        by_key[key] = cookie
    return [by_key[key] for key in ordered_keys]


def _parse_cookie_pair_string(header_value: str) -> list[dict[str, Any]]:
    cleaned = _COOKIE_HEADER_PREFIX_RE.sub("", header_value.strip())
    out: list[dict[str, Any]] = []
    for segment in cleaned.split(";"):
        part = segment.strip()
        if not part or "=" not in part:
            continue
        name, value = part.split("=", 1)
        normalized = _normalize_cookie({"name": name.strip(), "value": value.strip()})
        if normalized is not None:
            out.append(normalized)
    return out


def _parse_json_cookie_jar(raw: str) -> list[dict[str, Any]] | None:
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None

    items: list[dict[str, Any]] = []
    if isinstance(parsed, dict):
        nested = parsed.get("cookies")
        if isinstance(nested, list):
            for entry in nested:
                if isinstance(entry, Mapping):
                    domain = str(entry.get("domain") or "")
                    if domain and not _is_muse_domain(domain):
                        continue
                    norm = _normalize_cookie(entry)
                    if norm is not None:
                        items.append(norm)
            return _dedupe_cookies(items)
        mapping: Mapping[Any, Any] = nested if isinstance(nested, Mapping) else parsed
        for key, value in mapping.items():
            if isinstance(key, str) and value is not None and not isinstance(value, (dict, list)):
                norm = _normalize_cookie({"name": key, "value": value})
                if norm is not None:
                    items.append(norm)
        return _dedupe_cookies(items)

    if isinstance(parsed, list):
        for entry in parsed:
            if not isinstance(entry, Mapping):
                continue
            domain = str(entry.get("domain") or "")
            if domain and not _is_muse_domain(domain):
                continue
            norm = _normalize_cookie(entry)
            if norm is not None:
                items.append(norm)
        return _dedupe_cookies(items)

    return None


def _parse_netscape_cookie_jar(raw: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for line in raw.splitlines():
        stripped_end = line.rstrip("\r\n")
        if not stripped_end.strip():
            continue
        leading = stripped_end.lstrip()
        http_only = False
        if leading[:10].lower() == "#httponly_":
            http_only = True
            entry = leading[10:]
        elif leading.startswith("#"):
            continue
        else:
            entry = leading

        cols = entry.split("\t")
        if len(cols) < 7:
            continue
        domain = cols[0].strip()
        path = cols[2].strip() or "/"
        secure = cols[3].strip().upper() == "TRUE"
        expires = _coerce_expires(cols[4].strip())
        name = cols[5].strip()
        value = cols[6].strip()
        if not domain or not name:
            continue
        if not _is_muse_domain(domain):
            continue
        norm = _normalize_cookie(
            {
                "name": name,
                "value": value,
                "domain": domain,
                "path": path,
                "secure": secure,
                "expires": expires,
                "httpOnly": http_only,
            }
        )
        if norm is not None:
            items.append(norm)
    return _dedupe_cookies(items)


def _parse_powershell_cookies(raw: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for match in _PS_NET_COOKIE_RE.finditer(raw):
        name = match.group(2)
        value = match.group(4)
        path = match.group(6) or "/"
        domain = match.group(8) or ".muse.ai"
        if not _is_muse_domain(domain):
            continue
        norm = _normalize_cookie(
            {"name": name, "value": value, "path": path, "domain": domain}
        )
        if norm is not None:
            items.append(norm)

    for match in _PS_HEADER_COOKIE_RE.finditer(raw):
        items.extend(_parse_cookie_pair_string(match.group(3)))

    return _dedupe_cookies(items)


def _unescape_cmd_curl(raw: str) -> str:
    # Collapse Windows cmd.exe caret line continuations and escaped punctuation.
    text = re.sub(r"\^\r?\n", " ", raw)
    text = re.sub(r'\^([&|<>^"%])', r"\1", text)
    return text


def _parse_curl_cookies(raw: str) -> list[dict[str, Any]]:
    text = raw
    if '^"' in text or "^\n" in text or "^\r\n" in text:
        text = _unescape_cmd_curl(text)
    # Collapse POSIX backslash and PowerShell backtick line continuations.
    text = re.sub(r"\\\r?\n", " ", text)
    text = re.sub(r"`\r?\n", " ", text)
    # Normalize bash ANSI-C quoting ($'...') so shlex.split does not keep a leading '$'.
    text = re.sub(r"(?<!\\)\$'([^']*)'", r"'\1'", text)

    cookie_strings: list[str] = []
    tokens: list[str] | None = None
    try:
        tokens = shlex.split(text, posix=True)
    except ValueError:
        tokens = None

    if tokens:
        idx = 0
        while idx < len(tokens):
            tok = tokens[idx]
            if tok in {"-H", "--header"} and idx + 1 < len(tokens):
                header_val = tokens[idx + 1]
                if _COOKIE_HEADER_PREFIX_RE.match(header_val):
                    cookie_strings.append(header_val)
                idx += 2
                continue
            if tok.lower().startswith("--header="):
                header_val = tok.split("=", 1)[1]
                if _COOKIE_HEADER_PREFIX_RE.match(header_val):
                    cookie_strings.append(header_val)
                idx += 1
                continue
            if tok in {"-b", "--cookie"} and idx + 1 < len(tokens):
                arg = tokens[idx + 1]
                if "=" in arg:
                    cookie_strings.append(arg)
                idx += 2
                continue
            if tok.lower().startswith("--cookie="):
                arg = tok.split("=", 1)[1]
                if "=" in arg:
                    cookie_strings.append(arg)
                idx += 1
                continue
            idx += 1

    if not cookie_strings:
        for match in _CURL_FLAG_COOKIE_HEADER_RE.finditer(text):
            cookie_strings.append(match.group(2))
        for match in _CURL_FLAG_B_RE.finditer(text):
            if "=" in match.group(2):
                cookie_strings.append(match.group(2))

    items: list[dict[str, Any]] = []
    for cookie_str in cookie_strings:
        items.extend(_parse_cookie_pair_string(cookie_str))
    return _dedupe_cookies(items)


def parse_manual_cookies(raw: str) -> list[dict[str, Any]]:
    """Parse Muse cookies from Cookie headers, cURL, PowerShell, Netscape, or JSON exports."""
    stripped = raw.strip()
    if not stripped:
        return []

    # 1. JSON array or object
    if stripped.startswith(("{", "[")):
        parsed_json = _parse_json_cookie_jar(stripped)
        if parsed_json is not None:
            return parsed_json

    # 2. Netscape cookies.txt (including #HttpOnly_ rows)
    netscape_items = _parse_netscape_cookie_jar(stripped)
    if netscape_items:
        return netscape_items

    # 3. Copy as cURL (bash, cmd.exe, PowerShell curl.exe)
    if _CURL_CMD_RE.search(stripped):
        curl_items = _parse_curl_cookies(stripped)
        if curl_items:
            return curl_items

    # 4. Copy as PowerShell (Invoke-WebRequest / System.Net.Cookie / -Headers)
    if (
        "system.net.cookie" in stripped.lower()
        or "invoke-webrequest" in stripped.lower()
        or _PS_HEADER_COOKIE_RE.search(stripped)
    ):
        ps_items = _parse_powershell_cookies(stripped)
        if ps_items:
            return ps_items

    # 5. Raw HTTP header block containing Cookie: line(s)
    cookie_header_lines = [
        line.strip()
        for line in stripped.splitlines()
        if _COOKIE_HEADER_PREFIX_RE.match(line.strip())
    ]
    if cookie_header_lines:
        items: list[dict[str, Any]] = []
        for header_line in cookie_header_lines:
            items.extend(_parse_cookie_pair_string(header_line))
        return _dedupe_cookies(items)

    # 6. Bare "name=value; name2=value2" pairs
    bare_items: list[dict[str, Any]] = []
    for line in stripped.splitlines():
        candidate = line.strip()
        if not candidate or candidate.startswith("#"):
            continue
        if len(candidate) >= 2 and candidate[0] == candidate[-1] and candidate[0] in {'"', "'"}:
            candidate = candidate[1:-1]
        bare_items.extend(_parse_cookie_pair_string(candidate))
    return _dedupe_cookies(bare_items)


def format_netscape_cookies(jar: Sequence[Mapping[str, Any]]) -> str:
    """Serialize a cookie jar sequence into Netscape HTTP Cookie File format."""
    lines = [
        "# Netscape HTTP Cookie File",
        "# https://curl.se/docs/http-cookies.html",
        "# This file was generated by mused. Do not edit.",
        "",
    ]
    for raw_cookie in jar:
        cookie = _normalize_cookie(raw_cookie)
        if cookie is None:
            continue
        domain = cookie["domain"]
        prefix = "#HttpOnly_" if cookie["httpOnly"] else ""
        include_subdomains = "TRUE" if domain.startswith(".") else "FALSE"
        secure = "TRUE" if cookie["secure"] else "FALSE"
        row = "\t".join(
            [
                f"{prefix}{domain}",
                include_subdomains,
                cookie["path"],
                secure,
                str(cookie["expires"]),
                cookie["name"],
                cookie["value"],
            ]
        )
        lines.append(row)
    return "\n".join(lines) + "\n"


def _jar_to_cookie_header(jar: Sequence[Mapping[str, Any]]) -> str:
    parts: list[str] = []
    for raw_cookie in jar:
        cookie = _normalize_cookie(raw_cookie)
        if cookie is not None:
            parts.append(f"{cookie['name']}={cookie['value']}")
    return "; ".join(parts)


def _extract_hatch_sess(jar: Sequence[Mapping[str, Any]]) -> str | None:
    for cookie in jar:
        if str(cookie.get("name") or "").strip() == "hatch_sess":
            val = str(cookie.get("value") or "").strip()
            if val:
                return val
    return None


def format_auth_json(
    jar: Sequence[Mapping[str, Any]],
    *,
    account: str = DEFAULT_ACCOUNT,
    vm_id: str | None = None,
) -> str:
    """Format normalized Muse cookies as a versioned ``auth.json`` credential document."""
    payload: dict[str, Any] = {
        "version": 1,
        "account": account,
        "updated_at": datetime.now(tz=timezone.utc).isoformat(),
        "cookies": [dict(c) for c in jar],
    }
    if vm_id:
        payload["vm_id"] = str(vm_id)
    return json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def save_cookies_jar(
    jar: Sequence[Mapping[str, Any]],
    cookies_path: Path,
    *,
    account: str = DEFAULT_ACCOUNT,
    vm_id: str | None = None,
) -> int:
    """Validate hatch_sess presence, back up existing credentials to .bak (0600), and save 0600.

    Writes structured versioned JSON when ``cookies_path`` ends with ``.json`` (default
    ``accounts/default/auth.json``), or Netscape jar format for explicit ``.txt`` paths.
    """
    normalized: list[dict[str, Any]] = []
    for raw_cookie in jar:
        cookie = _normalize_cookie(raw_cookie)
        if cookie is not None:
            normalized.append(cookie)
    normalized = _dedupe_cookies(normalized)

    if not _extract_hatch_sess(normalized):
        raise AuthError(
            "Missing required 'hatch_sess' cookie; existing credentials file was not modified."
        )

    if cookies_path.suffix.lower() == ".json":
        formatted = format_auth_json(normalized, account=account, vm_id=vm_id)
    else:
        formatted = format_netscape_cookies(normalized)

    ensure_private_dir(cookies_path.parent)
    if cookies_path.parent.parent.name == "accounts":
        ensure_private_dir(cookies_path.parent.parent)

    lock_path = cookies_path.parent / f".{cookies_path.name}.lock"
    with file_lock(lock_path):
        if cookies_path.exists():
            bak_path = Path(f"{cookies_path}.bak")
            existing = cookies_path.read_text(encoding="utf-8", errors="replace")
            atomic_write_text(bak_path, existing, mode=0o600)
        atomic_write_text(cookies_path, formatted, mode=0o600)
    return len(normalized)


def _remove_stale_cookie_backup(cookies_path: Path) -> bool:
    """Delete ``cookies.txt.bak`` once a new jar has been written and verified."""
    bak_path = Path(f"{cookies_path}.bak")
    try:
        bak_path.unlink()
    except FileNotFoundError:
        return False
    except OSError:
        return False
    return True


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        return int(sock.getsockname()[1])


def _is_loopback_host(host: str) -> bool:
    return host.strip().lower() in {"127.0.0.1", "localhost", "::1"}


def validate_cdp_ws_url(ws_url: str, port: int | None = None) -> str:
    """Accept only loopback ``ws://127.0.0.1:<port>/...`` or ``ws://localhost:<port>/...`` DevTools URLs."""
    try:
        parsed = urllib.parse.urlparse(ws_url)
        parsed_port = parsed.port
    except ValueError as exc:
        raise AuthError(f"Refusing malformed DevTools WebSocket URL: {ws_url!r}") from exc
    host = (parsed.hostname or "").lower()
    if (
        parsed.scheme != "ws"
        or not _is_loopback_host(host)
        or parsed_port is None
        or (port is not None and parsed_port != int(port))
    ):
        expected = f"ws://127.0.0.1:{port}/..." if port is not None else "ws://127.0.0.1:<port>/..."
        raise AuthError(
            f"Refusing unexpected DevTools WebSocket URL (expected {expected}): {ws_url!r}"
        )
    return ws_url


def _devtools_active_port_candidates(
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
) -> list[Path]:
    """Return standard Chromium ``DevToolsActivePort`` paths across macOS, Linux, and Windows."""
    plat = sys.platform if platform is None else platform
    env_map = os.environ if env is None else env
    home_raw = (env_map.get("HOME") or env_map.get("USERPROFILE") or "").strip()
    home = Path(home_raw) if home_raw else Path.home()

    candidates: list[Path] = []
    if plat == "darwin":
        base = home / "Library" / "Application Support"
        for rel in (
            ("Google", "Chrome"),
            ("Google", "Chrome Beta"),
            ("Google", "Chrome Canary"),
            ("BraveSoftware", "Brave-Browser"),
            ("Microsoft Edge",),
            ("Chromium",),
            ("Arc", "User Data"),
        ):
            candidates.append(base.joinpath(*rel) / "DevToolsActivePort")
    elif plat.startswith("win"):
        local_raw = (env_map.get("LOCALAPPDATA") or "").strip()
        base = Path(local_raw) if local_raw else (home / "AppData" / "Local")
        for rel in (
            ("Google", "Chrome", "User Data"),
            ("BraveSoftware", "Brave-Browser", "User Data"),
            ("Microsoft", "Edge", "User Data"),
            ("Chromium", "User Data"),
        ):
            candidates.append(base.joinpath(*rel) / "DevToolsActivePort")
    else:
        xdg_raw = (env_map.get("XDG_CONFIG_HOME") or "").strip()
        base = Path(xdg_raw) if xdg_raw else (home / ".config")
        for rel in (
            ("google-chrome",),
            ("chromium",),
            ("BraveSoftware", "Brave-Browser"),
            ("microsoft-edge",),
        ):
            candidates.append(base.joinpath(*rel) / "DevToolsActivePort")
    return candidates


def _tcp_port_open(host: str, port: int, *, timeout: float = 0.25) -> bool:
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


def _resolve_cdp_ws_from_http(
    rq_mod: Any,
    host: str,
    port: int,
    *,
    timeout: float = _CDP_PROBE_TIMEOUT,
) -> str | None:
    if not _is_loopback_host(host):
        raise AuthError(f"Refusing non-loopback CDP endpoint host: {host!r}")
    url_host = f"[{host}]" if ":" in host else host
    url = f"http://{url_host}:{int(port)}/json/version"
    try:
        resp = rq_mod.get(url, timeout=timeout, allow_redirects=False)
    except (OSError, CurlError, ValueError, RuntimeError):
        return None
    if int(getattr(resp, "status_code", 0) or 0) != 200:
        return None
    try:
        payload = resp.json()
    except (ValueError, TypeError):
        return None
    ws_url = payload.get("webSocketDebuggerUrl") if isinstance(payload, dict) else None
    if not isinstance(ws_url, str) or not ws_url.strip():
        return None
    return validate_cdp_ws_url(ws_url.strip(), int(port))


def resolve_explicit_cdp_url(rq_mod: Any, raw_url: str) -> str:
    """Resolve an explicit ``--cdp-url`` (``http://`` or ``ws://``) into a validated loopback WS URL."""
    cleaned = raw_url.strip()
    if not cleaned:
        raise AuthError("CDP URL must be non-empty.")
    if "://" not in cleaned:
        cleaned = f"http://{cleaned}"
    try:
        parsed = urllib.parse.urlparse(cleaned)
        port = parsed.port
    except ValueError as exc:
        raise AuthError(f"Malformed CDP URL: {raw_url!r}") from exc

    host = (parsed.hostname or "").lower()
    if not _is_loopback_host(host):
        raise AuthError(f"Refusing non-loopback CDP URL (must use 127.0.0.1 or localhost): {raw_url!r}")

    if parsed.scheme == "ws":
        return validate_cdp_ws_url(cleaned, port)
    if parsed.scheme == "http":
        target_port = int(port) if port is not None else 9222
        ws_url = _resolve_cdp_ws_from_http(rq_mod, host, target_port, timeout=2.0)
        if not ws_url:
            raise AuthError(
                f"Could not reach a running browser DevTools endpoint at {cleaned}. "
                "Enable remote debugging in Chrome (chrome://inspect/#remote-debugging or "
                "--remote-debugging-port=9222) and retry."
            )
        return ws_url
    raise AuthError(f"Unsupported CDP URL scheme (expected http:// or ws://): {raw_url!r}")


def discover_running_cdp(
    rq_mod: Any,
    *,
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
) -> str | None:
    """Detect an already-running local Chromium browser with remote debugging enabled."""
    seen_ports: set[int] = set()
    candidates: list[tuple[int, str | None]] = []

    for active_port_file in _devtools_active_port_candidates(env=env, platform=platform):
        if not active_port_file.is_file():
            continue
        try:
            lines = [ln.strip() for ln in active_port_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
        except OSError:
            continue
        if not lines:
            continue
        try:
            port = int(lines[0])
        except ValueError:
            continue
        if port <= 0 or port > 65535 or port in seen_ports:
            continue
        seen_ports.add(port)
        ws_path = lines[1] if len(lines) >= 2 and lines[1].startswith("/") else None
        candidates.append((port, ws_path))

    for port in _DEFAULT_CDP_PORTS:
        if port not in seen_ports:
            seen_ports.add(port)
            candidates.append((port, None))

    for port, ws_path in candidates:
        if not _tcp_port_open("127.0.0.1", port):
            continue
        ws_url = _resolve_cdp_ws_from_http(rq_mod, "127.0.0.1", port, timeout=_CDP_PROBE_TIMEOUT)
        if ws_url:
            return ws_url
        if ws_path:
            # Chrome 136+ chrome://inspect/#remote-debugging may serve WS directly via DevToolsActivePort.
            candidate_ws = f"ws://127.0.0.1:{port}{ws_path}"
            return validate_cdp_ws_url(candidate_ws, port)
    return None


def _wait_for_cdp_ws_url(
    rq_mod: Any,
    port: int,
    proc: subprocess.Popen[Any],
    deadline: float,
) -> str:
    url = f"http://127.0.0.1:{port}/json/version"
    discovery_deadline = min(deadline, time.monotonic() + _CDP_DISCOVERY_TIMEOUT)
    last_error: str | None = None
    while time.monotonic() < discovery_deadline:
        if proc.poll() is not None:
            raise AuthError("Browser exited before DevTools debugging endpoint became ready.")
        candidate: str | None = None
        try:
            resp = rq_mod.get(url, timeout=2)
            if resp.status_code == 200:
                payload = resp.json()
                ws_url = payload.get("webSocketDebuggerUrl") if isinstance(payload, dict) else None
                if isinstance(ws_url, str) and ws_url.strip():
                    candidate = ws_url.strip()
        except (OSError, CurlError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            last_error = str(exc)
        if candidate is not None:
            return validate_cdp_ws_url(candidate, port)
        time.sleep(min(0.25, max(0.01, discovery_deadline - time.monotonic())))
    detail = f" ({last_error})" if last_error else ""
    raise AuthError(f"Timed out waiting for browser DevTools endpoint on port {port}{detail}.")


def _is_ws_timeout(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, WebSocketTimeout)):
        return True
    if getattr(exc, "code", None) == 28:
        return True
    return "timed out" in str(exc).lower()


def _cdp_call(
    ws: Any,
    req_id: int,
    method: str,
    params: dict[str, Any] | None = None,
    *,
    timeout: float = 5.0,
) -> dict[str, Any]:
    payload = json.dumps({"id": req_id, "method": method, "params": params or {}})
    ws.send_str(payload)
    deadline = time.monotonic() + max(0.1, timeout)
    while time.monotonic() < deadline:
        remaining = max(0.05, deadline - time.monotonic())
        try:
            raw_msg = ws.recv_str(timeout=remaining)
        except Exception as exc:
            if _is_ws_timeout(exc):
                raise TimeoutError(f"CDP {method} timed out") from exc
            raise
        if isinstance(raw_msg, bytes):
            raw_msg = raw_msg.decode("utf-8", "replace")
        try:
            decoded = json.loads(raw_msg)
        except (TypeError, ValueError):
            continue
        if isinstance(decoded, dict) and decoded.get("id") == req_id:
            return decoded
    raise TimeoutError(f"CDP {method} timed out waiting for response id={req_id}")


def _terminate_browser_process(proc: subprocess.Popen[Any]) -> None:
    if proc.poll() is not None:
        return
    with contextlib.suppress(OSError):
        proc.terminate()
    try:
        proc.wait(timeout=5)
        return
    except subprocess.TimeoutExpired:
        pass
    with contextlib.suppress(OSError):
        proc.kill()
    with contextlib.suppress(Exception):
        proc.wait(timeout=5)


def _verify_cookie_header(cookie_header: str) -> tuple[str | None, dict[str, Any] | None]:
    fetch_access_token(cookie_header)
    try:
        session_info = fetch_session_info(cookie_header)
    except VMUnavailableError:
        return None, None
    vm_id_raw = session_info.get("vm_id")
    vm_id = str(vm_id_raw) if vm_id_raw is not None else None
    return vm_id, session_info


def _read_stderr_tail(stderr_path: Path | None) -> str:
    if stderr_path is None or not stderr_path.is_file():
        return ""
    try:
        lines = [ln.strip() for ln in stderr_path.read_text(encoding="utf-8", errors="replace").splitlines() if ln.strip()]
    except OSError:
        return ""
    if not lines:
        return ""
    return " | ".join(lines[-3:])[:300]


def login_via_cdp(
    *,
    browser_path: str | None = None,
    cdp_url: str | None = None,
    attach_existing: bool = True,
    timeout: float = 300.0,
    verify: bool = True,
    paths: MusedPaths | None = None,
    on_status: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Sign in to Muse via CDP: attach to a running debug browser first, else launch Chromium."""
    resolved = paths if paths is not None else resolve_paths()

    def _emit(message: str) -> None:
        if on_status is not None:
            on_status(message)

    rq_mod, ws_cls = _require_http()

    explicit_cdp = (cdp_url or os.environ.get("MUSED_CDP_URL") or "").strip() or None
    attached_ws_url: str | None = None
    if explicit_cdp is not None:
        attached_ws_url = resolve_explicit_cdp_url(rq_mod, explicit_cdp)
    elif attach_existing and browser_path is None:
        attached_ws_url = discover_running_cdp(rq_mod)

    proc: subprocess.Popen[Any] | None = None
    ws: Any = None
    user_data_dir: Path | None = None
    stderr_handle: Any = None
    stderr_log_path: Path | None = None
    browser: Path | None = None
    target_id: str | None = None
    attached_existing = attached_ws_url is not None

    try:
        deadline = time.monotonic() + max(0.05, float(timeout))
        req_id = 0

        if attached_existing:
            assert attached_ws_url is not None
            ws = ws_cls()
            ws.connect(attached_ws_url, timeout=10)
            req_id += 1
            try:
                create_resp = _cdp_call(
                    ws,
                    req_id,
                    "Target.createTarget",
                    {"url": MUSE_LOGIN_URL},
                    timeout=5.0,
                )
                create_res = create_resp.get("result") if isinstance(create_resp, dict) else None
                if isinstance(create_res, dict) and create_res.get("targetId"):
                    target_id = str(create_res["targetId"])
                    req_id += 1
                    with contextlib.suppress(Exception):
                        _cdp_call(
                            ws,
                            req_id,
                            "Target.activateTarget",
                            {"targetId": target_id},
                            timeout=2.0,
                        )
            except (TimeoutError, OSError, CurlError, RuntimeError):
                # Best-effort tab creation; still poll cookies in case user already has muse.ai open.
                pass
            _emit(f"Attached to running browser and opened {MUSE_LOGIN_URL} in a new tab. Waiting for Muse sign-in...")
        else:
            if is_headless_environment():
                raise HeadlessEnvironmentError(
                    "No graphical display detected (DISPLAY and WAYLAND_DISPLAY are unset). "
                    "Use 'mused login --manual' to paste cookies or pass --cdp-url for a tunneled browser."
                )

            browser = discover_chromium_browser(browser_path)
            if browser is None:
                if browser_path:
                    raise BrowserNotFoundError(
                        f"Specified Chromium browser not found: {browser_path}. "
                        "Check --browser or use 'mused login --manual'."
                    )
                raise BrowserNotFoundError(
                    "No Chromium-based browser (Chrome, Chromium, Brave, Edge) was found. "
                    "Pass --browser <path>, --cdp-url <url>, or use 'mused login --manual'."
                )

            port = _find_free_port()
            user_data_dir = Path(tempfile.mkdtemp(prefix="mused-cdp-profile-"))
            if os.name != "nt":
                os.chmod(user_data_dir, 0o700)
            stderr_log_path = user_data_dir / "browser-stderr.log"
            stderr_handle = stderr_log_path.open("w", encoding="utf-8")

            cmd = [
                str(browser),
                f"--remote-debugging-port={port}",
                f"--user-data-dir={user_data_dir}",
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-default-apps",
                "--disable-sync",
            ]
            if sys.platform == "darwin":
                cmd.append("--use-mock-keychain")
            elif sys.platform.startswith("linux"):
                cmd.append("--password-store=basic")
            cmd.extend(["--new-window", MUSE_LOGIN_URL])

            if attach_existing and browser_path is None:
                _emit(
                    f"No running browser with remote debugging detected; launching {browser.name} for Muse sign-in..."
                )
            else:
                _emit(f"Launching {browser.name} for Muse sign-in...")

            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=stderr_handle,
            )

            try:
                ws_url = _wait_for_cdp_ws_url(rq_mod, port, proc, deadline)
            except AuthError as exc:
                tail = _read_stderr_tail(stderr_log_path)
                if tail:
                    raise AuthError(f"{exc} (browser stderr: {tail})") from exc
                raise

            ws = ws_cls()
            ws.connect(ws_url, timeout=10)
            _emit("Waiting for Muse sign-in in browser window...")

        use_network_fallback = False
        last_failed_header: str | None = None
        last_auth_error: AuthError | None = None

        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                tail = _read_stderr_tail(stderr_log_path)
                suffix = f" ({tail})" if tail else ""
                raise AuthError(f"Browser was closed before Muse sign-in completed.{suffix}")

            req_id += 1
            method = "Network.getAllCookies" if use_network_fallback else "Storage.getCookies"
            try:
                resp = _cdp_call(ws, req_id, method, timeout=5.0)
            except TimeoutError:
                time.sleep(min(_CDP_POLL_INTERVAL, max(0.01, deadline - time.monotonic())))
                continue
            except (OSError, CurlError, RuntimeError) as exc:
                if proc is not None and proc.poll() is not None:
                    raise AuthError("Browser was closed before Muse sign-in completed.") from exc
                raise AuthError(f"Lost DevTools connection to browser: {exc}") from exc

            if "error" in resp and not use_network_fallback:
                use_network_fallback = True
                req_id += 1
                try:
                    resp = _cdp_call(ws, req_id, "Network.getAllCookies", timeout=5.0)
                except TimeoutError:
                    time.sleep(min(_CDP_POLL_INTERVAL, max(0.01, deadline - time.monotonic())))
                    continue
                except (OSError, CurlError, RuntimeError) as exc:
                    if proc is not None and proc.poll() is not None:
                        raise AuthError("Browser was closed before Muse sign-in completed.") from exc
                    raise AuthError(f"Lost DevTools connection to browser: {exc}") from exc

            raw_cookies = (
                resp.get("result", {}).get("cookies", [])
                if isinstance(resp.get("result"), Mapping)
                else []
            )
            muse_cookies: list[dict[str, Any]] = []
            for entry in raw_cookies:
                if not isinstance(entry, Mapping):
                    continue
                domain = str(entry.get("domain") or "")
                if not _is_muse_domain(domain):
                    continue
                norm = _normalize_cookie(entry)
                if norm is not None:
                    muse_cookies.append(norm)
            muse_cookies = _dedupe_cookies(muse_cookies)

            hatch_sess = _extract_hatch_sess(muse_cookies)
            cookie_header = _jar_to_cookie_header(muse_cookies) if hatch_sess else ""
            if hatch_sess and cookie_header != last_failed_header:
                vm_id: str | None = None
                session_info: dict[str, Any] | None = None
                if verify:
                    _emit("Detected Muse session cookie; verifying...")
                    try:
                        vm_id, session_info = _verify_cookie_header(cookie_header)
                    except AuthError as exc:
                        last_failed_header = cookie_header
                        last_auth_error = exc
                        time.sleep(min(_CDP_POLL_INTERVAL, max(0.01, deadline - time.monotonic())))
                        continue

                count = save_cookies_jar(muse_cookies, resolved.auth_file, vm_id=vm_id)
                if verify:
                    _remove_stale_cookie_backup(resolved.auth_file)
                if not attached_existing:
                    with contextlib.suppress(Exception):
                        req_id += 1
                        _cdp_call(ws, req_id, "Browser.close", timeout=1.0)
                result_payload: dict[str, Any] = {
                    "ok": True,
                    "method": "cdp_attach" if attached_existing else "cdp",
                    "cookies_path": str(resolved.auth_file),
                    "cookie_count": count,
                    "verified": verify,
                    "vm_id": vm_id,
                    "session": session_info,
                }
                if attached_existing:
                    result_payload["cdp_url"] = attached_ws_url
                    if target_id:
                        result_payload["target_id"] = target_id
                elif browser is not None:
                    result_payload["browser"] = str(browser)
                return result_payload

            time.sleep(min(_CDP_POLL_INTERVAL, max(0.01, deadline - time.monotonic())))

        if last_auth_error is not None:
            raise last_auth_error
        raise AuthError(f"Timed out after {timeout:.0f}s waiting for Muse sign-in.")
    finally:
        if ws is not None:
            with contextlib.suppress(Exception):
                ws.close()
        if proc is not None:
            _terminate_browser_process(proc)
        if stderr_handle is not None:
            with contextlib.suppress(Exception):
                stderr_handle.close()
        if user_data_dir is not None:
            shutil.rmtree(user_data_dir, ignore_errors=True)


def login_manual(
    raw_input: str,
    *,
    verify: bool = True,
    paths: MusedPaths | None = None,
) -> dict[str, Any]:
    """Import Muse cookies from manual input, verify them, and persist 0600 Netscape cookies."""
    resolved = paths if paths is not None else resolve_paths()
    jar = parse_manual_cookies(raw_input)
    if not _extract_hatch_sess(jar):
        raise AuthError(
            "No 'hatch_sess' cookie found in input. Paste a Cookie header, Copy as cURL, "
            "Netscape cookies.txt, or JSON cookie export from muse.ai."
        )

    vm_id: str | None = None
    session_info: dict[str, Any] | None = None
    if verify:
        vm_id, session_info = _verify_cookie_header(_jar_to_cookie_header(jar))

    count = save_cookies_jar(jar, resolved.auth_file, vm_id=vm_id)
    if verify:
        _remove_stale_cookie_backup(resolved.auth_file)
    return {
        "ok": True,
        "method": "manual",
        "cookies_path": str(resolved.auth_file),
        "cookie_count": count,
        "verified": verify,
        "vm_id": vm_id,
        "session": session_info,
    }


def logout(paths: MusedPaths | None = None) -> dict[str, Any]:
    """Delete mused's saved auth credentials file (and .bak)."""
    resolved = paths if paths is not None else resolve_paths()
    primary = resolved.auth_file
    bak_path = Path(f"{primary}.bak")

    removed = False
    removed_backup = False
    if primary.exists():
        primary.unlink()
        removed = True
    if bak_path.exists():
        bak_path.unlink()
        removed_backup = True
    # Also clean up a pre-layout top-level cookies.txt when using the default account path.
    if primary == resolved.account_dir / "auth.json":
        legacy = resolved.config_dir / "cookies.txt"
        legacy_bak = Path(f"{legacy}.bak")
        if legacy.exists():
            legacy.unlink()
            removed = True
        if legacy_bak.exists():
            legacy_bak.unlink()
            removed_backup = True

    return {
        "ok": True,
        "removed": removed,
        "removed_backup": removed_backup,
        "cookies_path": str(primary),
    }


def _resolve_cookies_string(
    cfg: Mapping[str, Any] | None = None,
    paths: MusedPaths | None = None,
) -> str:
    if cfg is not None:
        raw_cookies = cfg.get("cookies")
        if isinstance(raw_cookies, str) and raw_cookies.strip():
            return raw_cookies.strip()
        cfg_file = cfg.get("cookies_file")
        if cfg_file:
            cookie_path = Path(str(cfg_file))
            if not cookie_path.exists():
                raise AuthError(f"Cookies file not found: {cookie_path}")
            try:
                return load_cookies(cookie_path)
            except OSError as exc:
                raise AuthError(f"Could not read cookies file {cookie_path}: {exc}") from exc

    cookie_path = resolve_cookies_path(paths)
    if not cookie_path.exists():
        raise AuthError(f"Cookies file not found: {cookie_path}. Run 'mused login' first.")
    try:
        return load_cookies(cookie_path)
    except OSError as exc:
        raise AuthError(f"Could not read cookies file {cookie_path}: {exc}") from exc


def check_cookies_valid(
    cfg: dict[str, Any] | None = None,
    paths: MusedPaths | None = None,
) -> tuple[bool, str | None]:
    """Validate saved Muse cookies against /api/auth/check without raising."""
    try:
        cookies = _resolve_cookies_string(cfg, paths=paths)
        fetch_access_token(cookies)
        return (True, None)
    except (AuthError, GatewayError, OSError, CurlError, ValueError, RuntimeError) as exc:
        return (False, str(exc))


def _open_gateway(
    gateway_factory: Any,
    cookies: str,
    *,
    vm_id: str | None = None,
    access_token: str | None = None,
) -> Any:
    kwargs: dict[str, Any] = {}
    if vm_id is not None:
        kwargs["vm_id"] = vm_id
    if access_token is not None:
        accepts_at = gateway_factory is Gateway
        if not accepts_at:
            with contextlib.suppress(TypeError, ValueError):
                sig = inspect.signature(gateway_factory)
                accepts_at = "access_token" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                )
        if accepts_at:
            kwargs["access_token"] = access_token
    return gateway_factory(cookies, **kwargs)


def wake_vm(
    cfg: dict[str, Any] | None = None,
    *,
    wait_ready: bool = True,
    timeout: float = 60.0,
    gateway_factory: Any = Gateway,
) -> dict[str, Any]:
    """Send an HTTPS wake request for the user's Muse VM and optionally wait until ready."""
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0:
        raise ValueError("timeout must be a non-negative number")

    resolved_cfg = dict(cfg) if cfg is not None else load_config()
    cookies = _resolve_cookies_string(resolved_cfg)
    access_token = fetch_access_token(cookies)

    vm_id_val = resolved_cfg.get("vm_id")
    vm_id = str(vm_id_val).strip() if vm_id_val else ""
    if not vm_id:
        vm_id = str(fetch_session_info(cookies)["vm_id"])

    rq_mod, _ws_cls = _require_http()
    resp = rq_mod.post(
        MUSE_WAKE_URL,
        headers=hatch_headers(cookies, access_token),
        json={"vm_id": vm_id, "retry_count": 0},
        impersonate="chrome",
        timeout=20,
        allow_redirects=False,
    )
    if 300 <= int(resp.status_code) < 400:
        raise AuthError(
            f"wake request -> unexpected redirect (HTTP {resp.status_code}); refusing to follow "
            "it with Muse session cookies (cookies expired? re-login)"
        )
    body: Any = None
    if getattr(resp, "text", ""):
        try:
            body = resp.json()
        except ValueError:
            body = str(resp.text)[:300]
    if resp.status_code < 200 or resp.status_code >= 300:
        raise GatewayError(resp.status_code, str(body or "wake request failed"))

    ready = False
    if wait_ready:
        deadline = time.monotonic() + float(timeout)
        while True:
            try:
                gw = _open_gateway(
                    gateway_factory,
                    cookies,
                    vm_id=vm_id,
                    access_token=access_token,
                )
                with gw:
                    ready = True
                    break
            except VMUnavailableError:
                if time.monotonic() >= deadline:
                    break
                time.sleep(min(3.0, max(0.2, deadline - time.monotonic())))

    return {
        "ok": True,
        "vm_id": vm_id,
        "wake_requested": True,
        "http_status": resp.status_code,
        "ready": ready,
        "body": body,
    }


def connect_gateway(
    cfg: dict[str, Any] | None = None,
    *,
    auto_wake: bool = False,
    wake_timeout: float = 60.0,
    on_waking: Callable[[], None] | None = None,
    gateway_factory: Any = Gateway,
) -> Any:
    """Open an authenticated Muse gateway connection, optionally waking a sleeping VM on 502."""
    resolved_cfg = dict(cfg) if cfg is not None else load_config()
    cookies = _resolve_cookies_string(resolved_cfg)
    vm_id_val = resolved_cfg.get("vm_id")
    vm_id = str(vm_id_val).strip() if vm_id_val else None

    try:
        return _open_gateway(gateway_factory, cookies, vm_id=vm_id)
    except VMUnavailableError:
        if not auto_wake:
            raise

    if on_waking is not None:
        on_waking()

    wake_result = wake_vm(
        resolved_cfg,
        wait_ready=False,
        timeout=wake_timeout,
        gateway_factory=gateway_factory,
    )
    if not vm_id and isinstance(wake_result, Mapping) and wake_result.get("vm_id"):
        vm_id = str(wake_result["vm_id"])

    deadline = time.monotonic() + max(0.0, float(wake_timeout))
    while True:
        try:
            return _open_gateway(gateway_factory, cookies, vm_id=vm_id)
        except VMUnavailableError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(min(3.0, max(0.2, deadline - time.monotonic())))


__all__ = [
    "MUSE_LOGIN_URL",
    "MUSE_WAKE_URL",
    "BrowserNotFoundError",
    "HeadlessEnvironmentError",
    "check_cookies_valid",
    "connect_gateway",
    "discover_chromium_browser",
    "discover_running_cdp",
    "format_auth_json",
    "format_netscape_cookies",
    "is_headless_environment",
    "login_manual",
    "login_via_cdp",
    "logout",
    "parse_manual_cookies",
    "resolve_explicit_cdp_url",
    "save_cookies_jar",
    "validate_cdp_ws_url",
    "wake_vm",
]
