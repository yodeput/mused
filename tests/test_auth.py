"""Tests for zero-Node Chromium CDP login, manual cookie import, logout, and VM wake helpers."""

from __future__ import annotations

import json
import os
import stat
import types
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest

if TYPE_CHECKING:
    from typing_extensions import Self

from mused.core import auth as auth_mod
from mused.core.auth import (
    BrowserNotFoundError,
    HeadlessEnvironmentError,
    check_cookies_valid,
    connect_gateway,
    discover_chromium_browser,
    format_netscape_cookies,
    is_headless_environment,
    login_manual,
    login_via_cdp,
    logout,
    parse_manual_cookies,
    save_cookies_jar,
    wake_vm,
)
from mused.core.config import MusedPaths, resolve_paths
from mused.core.gateway import AuthError, GatewayError, VMUnavailableError, load_cookies


def _by_name(jar: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {c["name"]: c for c in jar}


# ---------------------------------------------------------------------------
# Manual cookie parsing (all required formats)
# ---------------------------------------------------------------------------


def test_parse_manual_cookies_curl_bash_powershell_header_netscape_json() -> None:
    # 1. Bash Copy as cURL with -H 'cookie: ...'
    bash_header = (
        "curl 'https://muse.ai/api/session' \\\n"
        "  -H 'accept: application/json' \\\n"
        "  -H 'cookie: hatch_sess=s1; datr=d1=extra==' \\\n"
        "  --compressed"
    )
    parsed = _by_name(parse_manual_cookies(bash_header))
    assert parsed["hatch_sess"]["value"] == "s1"
    assert parsed["datr"]["value"] == "d1=extra=="

    # 2. Bash Copy as cURL with -b '...'
    bash_b = "curl 'https://muse.ai/' -b 'hatch_sess=s2; sb=b2'"
    parsed_b = _by_name(parse_manual_cookies(bash_b))
    assert parsed_b["hatch_sess"]["value"] == "s2"
    assert parsed_b["sb"]["value"] == "b2"

    # 2b. Bash ANSI-C quoting ($'...')
    bash_ansi = "curl 'https://muse.ai/' -H $'cookie: hatch_sess=s2_ansi; datr=d2_ansi'"
    parsed_ansi = _by_name(parse_manual_cookies(bash_ansi))
    assert parsed_ansi["hatch_sess"]["value"] == "s2_ansi"
    assert parsed_ansi["datr"]["value"] == "d2_ansi"

    # 3. Windows cmd.exe Copy as cURL with ^ escapes
    cmd_curl = (
        'curl ^"https://muse.ai/^" ^\r\n'
        '  -H ^"cookie: hatch_sess=s_cmd; datr=d_cmd^" ^\r\n'
        '  -H ^"user-agent: Mozilla/5.0^"'
    )
    parsed_cmd = _by_name(parse_manual_cookies(cmd_curl))
    assert parsed_cmd["hatch_sess"]["value"] == "s_cmd"
    assert parsed_cmd["datr"]["value"] == "d_cmd"

    # 4a. PowerShell curl.exe -H "Cookie: ..."
    ps_curl = 'curl.exe "https://muse.ai/" `\n  -H "Cookie: hatch_sess=s3; datr=d3"'
    parsed_ps_curl = _by_name(parse_manual_cookies(ps_curl))
    assert parsed_ps_curl["hatch_sess"]["value"] == "s3"
    assert parsed_ps_curl["datr"]["value"] == "d3"

    # 4b. PowerShell Invoke-WebRequest with System.Net.Cookie and -Headers
    ps_iwr = (
        "$session = New-Object Microsoft.PowerShell.Commands.WebRequestSession\n"
        '$session.Cookies.Add((New-Object System.Net.Cookie("hatch_sess", "s3_iwr", "/", ".muse.ai")))\n'
        '$session.Cookies.Add((New-Object System.Net.Cookie("datr", "d3_iwr", "/", ".muse.ai")))\n'
        'Invoke-WebRequest -UseBasicParsing -Uri "https://muse.ai/" `\n'
        "-WebSession $session `\n"
        "-Headers @{\n"
        '  "accept"="application/json"\n'
        "}"
    )
    parsed_ps_iwr = _by_name(parse_manual_cookies(ps_iwr))
    assert parsed_ps_iwr["hatch_sess"]["value"] == "s3_iwr"
    assert parsed_ps_iwr["hatch_sess"]["domain"] == ".muse.ai"
    assert parsed_ps_iwr["datr"]["value"] == "d3_iwr"

    # 4c. PowerShell Invoke-WebRequest with Cookie in -Headers hash table
    ps_iwr_headers = (
        'Invoke-WebRequest -Uri "https://muse.ai/" -Headers @{\n'
        '  "Cookie"="hatch_sess=s3_hdr; c_user=u3"\n'
        "}"
    )
    parsed_ps_hdr = _by_name(parse_manual_cookies(ps_iwr_headers))
    assert parsed_ps_hdr["hatch_sess"]["value"] == "s3_hdr"
    assert parsed_ps_hdr["c_user"]["value"] == "u3"

    # 5. Raw Cookie: header and multi-header HTTP request block
    raw_hdr = "Cookie: hatch_sess=s4; datr=d4"
    parsed_hdr = _by_name(parse_manual_cookies(raw_hdr))
    assert parsed_hdr["hatch_sess"]["value"] == "s4"
    assert parsed_hdr["datr"]["value"] == "d4"

    raw_http_block = (
        "GET /api/session HTTP/2\n"
        "Host: muse.ai\n"
        "User-Agent: Mozilla/5.0\n"
        "Cookie: hatch_sess=s4_blk; datr=d4_blk\n"
    )
    parsed_blk = _by_name(parse_manual_cookies(raw_http_block))
    assert parsed_blk["hatch_sess"]["value"] == "s4_blk"
    assert parsed_blk["datr"]["value"] == "d4_blk"
    assert set(parsed_blk) == {"hatch_sess", "datr"}

    # 6. Netscape cookies.txt with #HttpOnly_ rows and unrelated domain filtering
    netscape = (
        "# Netscape HTTP Cookie File\n"
        "# Comment line\n"
        "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t1893456000\thatch_sess\ts5\n"
        ".muse.ai\tTRUE\t/\tTRUE\t0\tdatr\td5\n"
        ".example.com\tTRUE\t/\tTRUE\t0\tunrelated\tignoreme\n"
    )
    parsed_ns = _by_name(parse_manual_cookies(netscape))
    assert parsed_ns["hatch_sess"]["value"] == "s5"
    assert parsed_ns["hatch_sess"]["httpOnly"] is True
    assert parsed_ns["hatch_sess"]["expires"] == 1893456000
    assert parsed_ns["datr"]["value"] == "d5"
    assert parsed_ns["datr"]["httpOnly"] is False
    assert "unrelated" not in parsed_ns

    # 7. Cookie-Editor JSON array and JSON dict forms
    json_array = json.dumps(
        [
            {
                "name": "hatch_sess",
                "value": "s6",
                "domain": ".muse.ai",
                "path": "/",
                "httpOnly": True,
                "secure": True,
                "expirationDate": 1893456789.5,
            },
            {
                "name": "datr",
                "value": "d6",
                "domain": ".muse.ai",
                "path": "/",
                "httpOnly": False,
                "secure": True,
            },
            {
                "name": "other_site",
                "value": "x",
                "domain": ".github.com",
            },
        ]
    )
    parsed_json = _by_name(parse_manual_cookies(json_array))
    assert parsed_json["hatch_sess"]["value"] == "s6"
    assert parsed_json["hatch_sess"]["httpOnly"] is True
    assert parsed_json["hatch_sess"]["expires"] == 1893456789
    assert parsed_json["datr"]["value"] == "d6"
    assert "other_site" not in parsed_json

    json_dict = json.dumps({"cookies": {"hatch_sess": "s7", "datr": "d7"}})
    parsed_dict = _by_name(parse_manual_cookies(json_dict))
    assert parsed_dict["hatch_sess"]["value"] == "s7"
    assert parsed_dict["datr"]["value"] == "d7"


def test_format_netscape_cookies_roundtrips_with_gateway_load_cookies(tmp_path: Path) -> None:
    jar = [
        {
            "name": "hatch_sess",
            "value": "secret-token",
            "domain": ".muse.ai",
            "path": "/",
            "expires": 1893456000,
            "httpOnly": True,
            "secure": True,
        },
        {
            "name": "datr",
            "value": "abc123",
            "domain": "muse.ai",
            "path": "/",
            "expires": -1,
            "httpOnly": False,
            "secure": False,
        },
    ]
    text = format_netscape_cookies(jar)
    assert "# Netscape HTTP Cookie File" in text
    assert "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t1893456000\thatch_sess\tsecret-token" in text
    assert "muse.ai\tFALSE\t/\tFALSE\t0\tdatr\tabc123" in text

    cookie_file = tmp_path / "cookies.txt"
    cookie_file.write_text(text, encoding="utf-8")
    loaded = load_cookies(cookie_file)
    assert loaded == "hatch_sess=secret-token; datr=abc123"


# ---------------------------------------------------------------------------
# Cookie saving, backup, permissions, and manual login
# ---------------------------------------------------------------------------


def test_save_cookies_jar_refuses_missing_hatch_sess_and_preserves_existing(tmp_path: Path) -> None:
    cookies_path = tmp_path / "cookies.txt"
    original_content = format_netscape_cookies(
        [{"name": "hatch_sess", "value": "existing-valid", "httpOnly": True}]
    )
    cookies_path.write_text(original_content, encoding="utf-8")

    # Missing hatch_sess -> raises AuthError and leaves original untouched (no .bak written)
    with pytest.raises(AuthError, match="hatch_sess"):
        save_cookies_jar([{"name": "datr", "value": "only-datr"}], cookies_path)

    assert cookies_path.read_text(encoding="utf-8") == original_content
    assert not Path(f"{cookies_path}.bak").exists()

    # Empty hatch_sess value -> also rejected
    with pytest.raises(AuthError, match="hatch_sess"):
        save_cookies_jar([{"name": "hatch_sess", "value": "   "}], cookies_path)

    assert cookies_path.read_text(encoding="utf-8") == original_content

    # Valid update -> backs up original to .bak (0600) and writes new (0600)
    count = save_cookies_jar(
        [
            {"name": "hatch_sess", "value": "new-valid", "httpOnly": True},
            {"name": "datr", "value": "new-datr"},
        ],
        cookies_path,
    )
    assert count == 2
    assert "new-valid" in cookies_path.read_text(encoding="utf-8")
    bak_path = Path(f"{cookies_path}.bak")
    assert bak_path.exists()
    assert bak_path.read_text(encoding="utf-8") == original_content
    if os.name != "nt":
        assert stat.S_IMODE(cookies_path.stat().st_mode) == 0o600
        assert stat.S_IMODE(bak_path.stat().st_mode) == 0o600


def test_save_cookies_jar_writes_versioned_auth_json_with_0700_account_dirs(mused_paths: MusedPaths) -> None:
    auth_path = mused_paths.auth_file
    assert auth_path == mused_paths.config_dir / "accounts" / "default" / "auth.json"

    count = save_cookies_jar(
        [
            {"name": "hatch_sess", "value": "json-token-1", "httpOnly": True, "secure": True},
            {"name": "datr", "value": "datr-1"},
        ],
        auth_path,
        vm_id="vm-xyz",
    )
    assert count == 2
    assert auth_path.exists()

    payload = json.loads(auth_path.read_text(encoding="utf-8"))
    assert payload["version"] == 1
    assert payload["account"] == "default"
    assert payload["vm_id"] == "vm-xyz"
    assert payload["updated_at"]
    assert len(payload["cookies"]) == 2
    assert load_cookies(auth_path) == "hatch_sess=json-token-1; datr=datr-1"

    if os.name != "nt":
        assert stat.S_IMODE(auth_path.stat().st_mode) == 0o600
        assert stat.S_IMODE(mused_paths.account_dir.stat().st_mode) == 0o700
        assert stat.S_IMODE(mused_paths.accounts_dir.stat().st_mode) == 0o700


def test_login_manual_verifies_before_writing_and_preserves_existing_on_failure(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Seed existing working jar
    save_cookies_jar([{"name": "hatch_sess", "value": "working"}], mused_paths.cookies_file)
    before = mused_paths.cookies_file.read_text(encoding="utf-8")

    # Rejecting auth/check must NOT overwrite existing cookies
    monkeypatch.setattr(
        auth_mod,
        "fetch_access_token",
        mock.Mock(side_effect=AuthError("auth/check -> 401")),
    )
    with pytest.raises(AuthError, match="401"):
        login_manual("Cookie: hatch_sess=expired", verify=True, paths=mused_paths)

    assert mused_paths.cookies_file.read_text(encoding="utf-8") == before

    # Valid auth/check + session saves new jar and returns vm_id
    monkeypatch.setattr(auth_mod, "fetch_access_token", mock.Mock(return_value="at-ok"))
    monkeypatch.setattr(
        auth_mod,
        "fetch_session_info",
        mock.Mock(return_value={"vm_id": "vm-manual-1", "status": "ok"}),
    )
    result = login_manual("Cookie: hatch_sess=fresh; datr=d1", verify=True, paths=mused_paths)
    assert result["ok"] is True
    assert result["method"] == "manual"
    assert result["verified"] is True
    assert result["vm_id"] == "vm-manual-1"
    assert result["cookie_count"] == 2
    assert load_cookies(mused_paths.cookies_file) == "hatch_sess=fresh; datr=d1"

    # Offline --no-verify saves without calling network
    net_spy = mock.Mock(side_effect=AssertionError("should not call network"))
    monkeypatch.setattr(auth_mod, "fetch_access_token", net_spy)
    monkeypatch.setattr(auth_mod, "fetch_session_info", net_spy)
    offline = login_manual("Cookie: hatch_sess=offline-token", verify=False, paths=mused_paths)
    assert offline["ok"] is True
    assert offline["verified"] is False
    assert offline["vm_id"] is None
    assert load_cookies(mused_paths.cookies_file) == "hatch_sess=offline-token"


# ---------------------------------------------------------------------------
# Browser discovery & headless detection
# ---------------------------------------------------------------------------


def test_discover_chromium_browser_override_and_cross_platform(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    custom_bin = tmp_path / "my-chrome"
    custom_bin.write_text("#!/bin/sh\n", encoding="utf-8")

    # Explicit path override works
    assert discover_chromium_browser(str(custom_bin)) == custom_bin.resolve()
    # Non-existent explicit override returns None (does not silently launch another browser)
    assert discover_chromium_browser(str(tmp_path / "does-not-exist")) is None

    # Linux discovery via shutil.which
    monkeypatch.setattr(auth_mod.sys, "platform", "linux")
    monkeypatch.setattr(
        auth_mod.shutil,
        "which",
        lambda name: "/usr/bin/chromium" if name == "chromium" else None,
    )
    assert discover_chromium_browser() == Path("/usr/bin/chromium")

    # macOS discovery via ~/Applications .app bundle (isolated from host /Applications & Windows USERPROFILE)
    fake_sys_apps = tmp_path / "mac_sys_apps"
    fake_sys_apps.mkdir()
    fake_home = tmp_path / "mac_home"
    mac_chrome = (
        fake_home / "Applications" / "Google Chrome.app" / "Contents" / "MacOS" / "Google Chrome"
    )
    mac_chrome.parent.mkdir(parents=True)
    mac_chrome.write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setattr(auth_mod.sys, "platform", "darwin")
    monkeypatch.setattr(auth_mod.shutil, "which", lambda _name: None)
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setenv("USERPROFILE", str(fake_home))
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))
    monkeypatch.setattr(
        auth_mod,
        "_macos_app_roots",
        lambda: (fake_sys_apps, Path.home() / "Applications"),
    )
    assert discover_chromium_browser() == mac_chrome

    # Windows discovery via LOCALAPPDATA path
    local_app = tmp_path / "LocalAppData"
    edge_exe = local_app / "Microsoft" / "Edge" / "Application" / "msedge.exe"
    edge_exe.parent.mkdir(parents=True)
    edge_exe.write_bytes(b"MZ")
    monkeypatch.setattr(auth_mod.sys, "platform", "win32")
    monkeypatch.setattr(auth_mod.shutil, "which", lambda _name: None)
    monkeypatch.setenv("LOCALAPPDATA", str(local_app))
    monkeypatch.setenv("PROGRAMFILES", str(tmp_path / "NoPF"))
    monkeypatch.setenv("PROGRAMFILES(X86)", str(tmp_path / "NoPF86"))
    assert discover_chromium_browser() == edge_exe


def test_is_headless_environment_linux_vs_macos_windows() -> None:
    assert is_headless_environment({}, platform="linux") is True
    assert is_headless_environment({"DISPLAY": ""}, platform="linux") is True
    assert is_headless_environment({"DISPLAY": ":0"}, platform="linux") is False
    assert is_headless_environment({"WAYLAND_DISPLAY": "wayland-0"}, platform="linux") is False
    assert is_headless_environment({}, platform="darwin") is False
    assert is_headless_environment({}, platform="win32") is False


# ---------------------------------------------------------------------------
# Zero-Node CDP login flow
# ---------------------------------------------------------------------------


def test_login_via_cdp_captures_verifies_saves_and_terminates_browser(
    tmp_path: Path,
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_browser = tmp_path / "chrome"
    fake_browser.write_text("#!/bin/sh\n", encoding="utf-8")

    monkeypatch.setenv("DISPLAY", ":0")
    monkeypatch.setattr(auth_mod, "_CDP_POLL_INTERVAL", 0.01)

    captured_cmd: list[str] = []
    captured_profile_dir: list[Path] = []
    terminated = {"called": False, "waited": False}

    class FakeProc:
        def __init__(self, cmd: list[str], **_kwargs: Any) -> None:
            captured_cmd.extend(cmd)
            for arg in cmd:
                if arg.startswith("--user-data-dir="):
                    captured_profile_dir.append(Path(arg.split("=", 1)[1]))
            self._returncode: int | None = None

        def poll(self) -> int | None:
            return self._returncode

        def terminate(self) -> None:
            terminated["called"] = True
            self._returncode = 0

        def wait(self, timeout: float | None = None) -> int:
            terminated["waited"] = True
            self._returncode = 0
            return 0

        def kill(self) -> None:
            self._returncode = -9

    class FakeHttpResp:
        status_code = 200
        text = '{"webSocketDebuggerUrl":"ws://127.0.0.1:9222/devtools/browser/abc"}'

        def json(self) -> dict[str, Any]:
            return {"webSocketDebuggerUrl": "ws://127.0.0.1:9222/devtools/browser/abc"}

    class FakeCDPWebSocket:
        def __init__(self) -> None:
            self.connected_url: str | None = None
            self.closed = False
            self._poll_count = 0
            self._pending: list[str] = []

        def connect(self, url: str, **_kwargs: Any) -> None:
            self.connected_url = url

        def send_str(self, payload: str, **_kwargs: Any) -> int:
            msg = json.loads(payload)
            req_id = msg["id"]
            method = msg["method"]
            if method == "Storage.getCookies":
                self._poll_count += 1
                # Emit an unsolicited event first to verify event-skipping logic
                self._pending.append(json.dumps({"method": "Target.targetCreated", "params": {}}))
                if self._poll_count == 1:
                    cookies = [{"name": "datr", "value": "prelogin", "domain": ".muse.ai"}]
                else:
                    cookies = [
                        {
                            "name": "hatch_sess",
                            "value": "cdp-sess-token",
                            "domain": ".muse.ai",
                            "path": "/",
                            "expires": 1893456000,
                            "httpOnly": True,
                            "secure": True,
                        },
                        {
                            "name": "datr",
                            "value": "cdp-datr",
                            "domain": ".muse.ai",
                            "path": "/",
                            "expires": 0,
                            "httpOnly": False,
                            "secure": True,
                        },
                        {
                            "name": "other",
                            "value": "skip-me",
                            "domain": ".google.com",
                        },
                    ]
                self._pending.append(json.dumps({"id": req_id, "result": {"cookies": cookies}}))
            elif method == "Browser.close":
                self._pending.append(json.dumps({"id": req_id, "result": {}}))
            return len(payload)

        def recv_str(self, **_kwargs: Any) -> str:
            return self._pending.pop(0)

        def close(self) -> None:
            self.closed = True

    fake_ws = FakeCDPWebSocket()
    fake_rq = types.SimpleNamespace(get=mock.Mock(return_value=FakeHttpResp()))

    monkeypatch.setattr(auth_mod.subprocess, "Popen", FakeProc)
    monkeypatch.setattr(auth_mod, "_find_free_port", lambda: 9222)
    monkeypatch.setattr(auth_mod, "_require_http", lambda: (fake_rq, lambda: fake_ws))
    monkeypatch.setattr(auth_mod, "fetch_access_token", mock.Mock(return_value="at-cdp"))
    monkeypatch.setattr(
        auth_mod,
        "fetch_session_info",
        mock.Mock(return_value={"vm_id": "vm-cdp-42", "status": "ok"}),
    )

    statuses: list[str] = []
    result = login_via_cdp(
        browser_path=str(fake_browser),
        timeout=10.0,
        verify=True,
        paths=mused_paths,
        on_status=statuses.append,
    )

    # Verify browser args: omits --enable-automation, uses isolated user-data-dir, targets muse.ai
    assert "--enable-automation" not in captured_cmd
    assert "https://muse.ai/" in captured_cmd
    assert any(arg.startswith("--remote-debugging-port=") for arg in captured_cmd)
    assert len(captured_profile_dir) == 1

    # Verify temp user-data-dir was deleted and browser was terminated + WS closed
    assert not captured_profile_dir[0].exists()
    assert terminated["called"] is True
    assert terminated["waited"] is True
    assert fake_ws.closed is True

    # Verify cookies saved 0600 with hatch_sess and without unrelated domains
    assert mused_paths.cookies_file.exists()
    if os.name != "nt":
        assert stat.S_IMODE(mused_paths.cookies_file.stat().st_mode) == 0o600
    cookie_header = load_cookies(mused_paths.cookies_file)
    assert "hatch_sess=cdp-sess-token" in cookie_header
    assert "datr=cdp-datr" in cookie_header
    assert "skip-me" not in cookie_header

    # Verify result payload and status updates
    assert result["ok"] is True
    assert result["method"] == "cdp"
    assert result["vm_id"] == "vm-cdp-42"
    assert result["cookie_count"] == 2
    assert statuses


def test_login_via_cdp_falls_back_to_network_get_all_cookies_and_handles_headless_missing_browser(
    tmp_path: Path,
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Headless Linux raises HeadlessEnvironmentError
    monkeypatch.setattr(auth_mod.sys, "platform", "linux")
    monkeypatch.delenv("DISPLAY", raising=False)
    monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)
    with pytest.raises(HeadlessEnvironmentError, match="--manual"):
        login_via_cdp(paths=mused_paths)

    # Missing browser raises BrowserNotFoundError
    monkeypatch.setenv("DISPLAY", ":0")
    monkeypatch.setattr(auth_mod, "discover_chromium_browser", lambda _preferred=None: None)
    with pytest.raises(BrowserNotFoundError, match="--manual"):
        login_via_cdp(paths=mused_paths)

    # Fallback from Storage.getCookies error -> Network.getAllCookies
    fake_browser = tmp_path / "chrome"
    fake_browser.write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setattr(auth_mod, "discover_chromium_browser", lambda _preferred=None: fake_browser)
    monkeypatch.setattr(auth_mod, "_CDP_POLL_INTERVAL", 0.01)

    class FakeProc:
        def __init__(self, _cmd: list[str], **_kwargs: Any) -> None:
            self._rc: int | None = None

        def poll(self) -> int | None:
            return self._rc

        def terminate(self) -> None:
            self._rc = 0

        def wait(self, timeout: float | None = None) -> int:
            self._rc = 0
            return 0

        def kill(self) -> None:
            self._rc = -9

    class FakeHttpResp:
        status_code = 200
        text = '{"webSocketDebuggerUrl":"ws://127.0.0.1:9223/devtools/browser/xyz"}'

        def json(self) -> dict[str, Any]:
            return {"webSocketDebuggerUrl": "ws://127.0.0.1:9223/devtools/browser/xyz"}

    methods_called: list[str] = []

    class FallbackWS:
        def __init__(self) -> None:
            self._pending: list[str] = []

        def connect(self, _url: str, **_kwargs: Any) -> None:
            return None

        def send_str(self, payload: str, **_kwargs: Any) -> int:
            msg = json.loads(payload)
            req_id = msg["id"]
            method = msg["method"]
            methods_called.append(method)
            if method == "Storage.getCookies":
                self._pending.append(
                    json.dumps({"id": req_id, "error": {"code": -32601, "message": "not found"}})
                )
            elif method == "Network.getAllCookies":
                self._pending.append(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "cookies": [
                                    {
                                        "name": "hatch_sess",
                                        "value": "fallback-sess",
                                        "domain": ".muse.ai",
                                        "httpOnly": True,
                                        "secure": True,
                                    }
                                ]
                            },
                        }
                    )
                )
            else:
                self._pending.append(json.dumps({"id": req_id, "result": {}}))
            return len(payload)

        def recv_str(self, **_kwargs: Any) -> str:
            return self._pending.pop(0)

        def close(self) -> None:
            return None

    fake_rq = types.SimpleNamespace(get=mock.Mock(return_value=FakeHttpResp()))
    monkeypatch.setattr(auth_mod.subprocess, "Popen", FakeProc)
    monkeypatch.setattr(auth_mod, "_find_free_port", lambda: 9223)
    monkeypatch.setattr(auth_mod, "_require_http", lambda: (fake_rq, FallbackWS))
    monkeypatch.setattr(auth_mod, "fetch_access_token", mock.Mock(return_value="at-fb"))
    monkeypatch.setattr(auth_mod, "fetch_session_info", mock.Mock(return_value={"vm_id": "vm-fb"}))

    result = login_via_cdp(timeout=5.0, verify=True, paths=mused_paths)
    assert "Storage.getCookies" in methods_called
    assert "Network.getAllCookies" in methods_called
    assert result["vm_id"] == "vm-fb"
    assert load_cookies(mused_paths.cookies_file) == "hatch_sess=fallback-sess"


def test_login_via_cdp_cleans_up_temp_dir_and_process_on_early_close(
    tmp_path: Path,
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_browser = tmp_path / "chrome"
    fake_browser.write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setenv("DISPLAY", ":0")
    monkeypatch.setattr(auth_mod, "_CDP_POLL_INTERVAL", 0.01)

    profile_dirs: list[Path] = []

    class ClosingProc:
        def __init__(self, cmd: list[str], **_kwargs: Any) -> None:
            for arg in cmd:
                if arg.startswith("--user-data-dir="):
                    profile_dirs.append(Path(arg.split("=", 1)[1]))
            self._polls = 0

        def poll(self) -> int | None:
            self._polls += 1
            # Still running during CDP discovery, then closed by user on first poll loop
            return None if self._polls <= 1 else 0

        def terminate(self) -> None:
            return None

        def wait(self, timeout: float | None = None) -> int:
            return 0

        def kill(self) -> None:
            return None

    class FakeHttpResp:
        status_code = 200
        text = '{"webSocketDebuggerUrl":"ws://127.0.0.1:9224/devtools/browser/closed"}'

        def json(self) -> dict[str, Any]:
            return {"webSocketDebuggerUrl": "ws://127.0.0.1:9224/devtools/browser/closed"}

    class DummyWS:
        def __init__(self) -> None:
            self.closed = False

        def connect(self, _url: str, **_kwargs: Any) -> None:
            return None

        def close(self) -> None:
            self.closed = True

    ws = DummyWS()
    fake_rq = types.SimpleNamespace(get=mock.Mock(return_value=FakeHttpResp()))
    monkeypatch.setattr(auth_mod.subprocess, "Popen", ClosingProc)
    monkeypatch.setattr(auth_mod, "_find_free_port", lambda: 9224)
    monkeypatch.setattr(auth_mod, "_require_http", lambda: (fake_rq, lambda: ws))

    with pytest.raises(AuthError, match="closed"):
        login_via_cdp(browser_path=str(fake_browser), timeout=5.0, paths=mused_paths)

    assert len(profile_dirs) == 1
    assert not profile_dirs[0].exists()
    assert ws.closed is True


# ---------------------------------------------------------------------------
# Logout
# ---------------------------------------------------------------------------


def test_logout_deletes_cookies_and_backup() -> None:
    paths = resolve_paths()
    save_cookies_jar([{"name": "hatch_sess", "value": "v1"}], paths.cookies_file)
    save_cookies_jar([{"name": "hatch_sess", "value": "v2"}], paths.cookies_file)
    bak_file = Path(f"{paths.cookies_file}.bak")
    assert paths.cookies_file.exists()
    assert bak_file.exists()

    result = logout(paths=paths)
    assert result["ok"] is True
    assert result["removed"] is True
    assert result["removed_backup"] is True
    assert result["cookies_path"] == str(paths.cookies_file)

    assert not paths.cookies_file.exists()
    assert not bak_file.exists()

    # Running logout again when cookies are already gone reports removed=False
    second = logout(paths=paths)
    assert second["removed"] is False
    assert second["removed_backup"] is False


# ---------------------------------------------------------------------------
# Cookie validity check, wake_vm, and connect_gateway
# ---------------------------------------------------------------------------


def test_check_cookies_valid_missing_expired_and_valid(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ok, reason = check_cookies_valid(paths=mused_paths)
    assert ok is False
    assert reason is not None

    save_cookies_jar([{"name": "hatch_sess", "value": "tok"}], mused_paths.cookies_file)

    monkeypatch.setattr(auth_mod, "fetch_access_token", mock.Mock(side_effect=AuthError("expired")))
    ok_exp, reason_exp = check_cookies_valid(paths=mused_paths)
    assert ok_exp is False
    assert reason_exp is not None and "expired" in reason_exp

    monkeypatch.setattr(auth_mod, "fetch_access_token", mock.Mock(return_value="at-valid"))
    ok_good, reason_good = check_cookies_valid(paths=mused_paths)
    assert ok_good is True
    assert reason_good is None


def test_wake_vm_posts_wake_and_waits_for_gateway(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    save_cookies_jar([{"name": "hatch_sess", "value": "wake-sess"}], mused_paths.cookies_file)
    monkeypatch.setattr(auth_mod, "fetch_access_token", mock.Mock(return_value="at-wake"))
    monkeypatch.setattr(auth_mod, "fetch_session_info", mock.Mock(return_value={"vm_id": "vm-99"}))
    monkeypatch.setattr(auth_mod.time, "sleep", lambda _s: None)

    class FakeResp:
        status_code = 200
        text = '{"status":"waking"}'

        def json(self) -> dict[str, Any]:
            return {"status": "waking"}

    post_mock = mock.Mock(return_value=FakeResp())
    fake_rq = types.SimpleNamespace(post=post_mock)
    monkeypatch.setattr(auth_mod, "_require_http", lambda: (fake_rq, mock.Mock()))

    attempts = {"count": 0, "closed": False}

    class FakeGW:
        def __enter__(self) -> Self:
            return self

        def __exit__(self, *_exc: object) -> None:
            attempts["closed"] = True

    def factory(cookies: str, vm_id: str | None = None, **_kwargs: Any) -> FakeGW:
        assert "hatch_sess=wake-sess" in cookies
        assert vm_id == "vm-99"
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise VMUnavailableError(502, "still booting")
        return FakeGW()

    res = wake_vm(wait_ready=True, timeout=10.0, gateway_factory=factory)
    assert res["ok"] is True
    assert res["vm_id"] == "vm-99"
    assert res["wake_requested"] is True
    assert res["http_status"] == 200
    assert res["ready"] is True
    assert attempts["count"] == 2
    assert attempts["closed"] is True
    assert post_mock.call_args.args[0] == "https://muse.ai/api/hatch/vm/wake"
    assert post_mock.call_args.kwargs["json"] == {"vm_id": "vm-99", "retry_count": 0}

    # Non-2xx wake response raises GatewayError
    class BadResp:
        status_code = 500
        text = "internal error"

        def json(self) -> dict[str, Any]:
            raise ValueError("not json")

    monkeypatch.setattr(
        auth_mod,
        "_require_http",
        lambda: (types.SimpleNamespace(post=mock.Mock(return_value=BadResp())), mock.Mock()),
    )
    with pytest.raises(GatewayError) as exc_info:
        wake_vm(wait_ready=False)
    assert exc_info.value.status == 500


def test_connect_gateway_auto_wakes_on_vm_unavailable(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    save_cookies_jar([{"name": "hatch_sess", "value": "gw-sess"}], mused_paths.cookies_file)
    monkeypatch.setattr(auth_mod.time, "sleep", lambda _s: None)

    # Without auto_wake, VMUnavailableError propagates immediately without waking
    wake_spy = mock.Mock()
    monkeypatch.setattr(auth_mod, "wake_vm", wake_spy)

    def always_502(*_args: Any, **_kwargs: Any) -> Any:
        raise VMUnavailableError(502, "VM asleep")

    with pytest.raises(VMUnavailableError):
        connect_gateway({"vm_id": "vm-sleep"}, auto_wake=False, gateway_factory=always_502)
    wake_spy.assert_not_called()

    # With auto_wake=True, 502 calls on_waking + wake_vm and retries gateway connection
    sentinel_gw = object()
    state = {"calls": 0, "waking_notified": False}

    def flaky_factory(cookies: str, vm_id: str | None = None, **_kwargs: Any) -> Any:
        assert "hatch_sess=gw-sess" in cookies
        assert vm_id == "vm-sleep"
        state["calls"] += 1
        if state["calls"] == 1:
            raise VMUnavailableError(502, "VM asleep")
        return sentinel_gw

    wake_mock = mock.Mock(return_value={"ok": True, "vm_id": "vm-sleep", "wake_requested": True, "ready": False})
    monkeypatch.setattr(auth_mod, "wake_vm", wake_mock)

    gw = connect_gateway(
        {"vm_id": "vm-sleep"},
        auto_wake=True,
        wake_timeout=15.0,
        on_waking=lambda: state.__setitem__("waking_notified", True),
        gateway_factory=flaky_factory,
    )
    assert gw is sentinel_gw
    assert state["calls"] == 2
    assert state["waking_notified"] is True
    wake_mock.assert_called_once()


def test_login_via_cdp_attaches_to_running_browser_opens_tab_and_does_not_close_browser(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default login attaches to a running CDP browser, opens muse.ai in a new tab, and leaves browser open."""
    monkeypatch.setattr(auth_mod, "_CDP_POLL_INTERVAL", 0.01)
    monkeypatch.setattr(
        auth_mod,
        "discover_running_cdp",
        lambda _rq: "ws://127.0.0.1:9222/devtools/browser/live-1",
    )

    popen_spy = mock.Mock(side_effect=AssertionError("must not launch a new browser when attaching"))
    monkeypatch.setattr(auth_mod.subprocess, "Popen", popen_spy)

    methods_called: list[tuple[str, dict[str, Any]]] = []

    class AttachedWS:
        def __init__(self) -> None:
            self.connected_url: str | None = None
            self.closed = False
            self._pending: list[str] = []

        def connect(self, url: str, **_kwargs: Any) -> None:
            self.connected_url = url

        def send_str(self, payload: str, **_kwargs: Any) -> int:
            msg = json.loads(payload)
            req_id = msg["id"]
            method = msg["method"]
            params = msg.get("params") or {}
            methods_called.append((method, params))
            if method == "Target.createTarget":
                self._pending.append(json.dumps({"id": req_id, "result": {"targetId": "tab-muse-1"}}))
            elif method == "Target.activateTarget":
                self._pending.append(json.dumps({"id": req_id, "result": {}}))
            elif method == "Storage.getCookies":
                self._pending.append(
                    json.dumps(
                        {
                            "id": req_id,
                            "result": {
                                "cookies": [
                                    {
                                        "name": "hatch_sess",
                                        "value": "attached-browser-token",
                                        "domain": ".muse.ai",
                                        "httpOnly": True,
                                        "secure": True,
                                    }
                                ]
                            },
                        }
                    )
                )
            else:
                self._pending.append(json.dumps({"id": req_id, "result": {}}))
            return len(payload)

        def recv_str(self, **_kwargs: Any) -> str:
            return self._pending.pop(0)

        def close(self) -> None:
            self.closed = True

    ws_instances: list[AttachedWS] = []

    def _ws_factory() -> AttachedWS:
        inst = AttachedWS()
        ws_instances.append(inst)
        return inst

    fake_rq = types.SimpleNamespace(get=mock.Mock())
    monkeypatch.setattr(auth_mod, "_require_http", lambda: (fake_rq, _ws_factory))
    monkeypatch.setattr(auth_mod, "fetch_access_token", mock.Mock(return_value="at-attached"))
    monkeypatch.setattr(auth_mod, "fetch_session_info", mock.Mock(return_value={"vm_id": "vm-attached"}))

    # Works even without DISPLAY because it attaches to an existing browser.
    monkeypatch.setattr(auth_mod.sys, "platform", "linux")
    monkeypatch.delenv("DISPLAY", raising=False)
    monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)

    result = login_via_cdp(timeout=5.0, verify=True, paths=mused_paths)
    assert result["ok"] is True
    assert result["method"] == "cdp_attach"
    assert result["cdp_url"] == "ws://127.0.0.1:9222/devtools/browser/live-1"
    assert result["target_id"] == "tab-muse-1"
    assert result["vm_id"] == "vm-attached"
    assert ("Target.createTarget", {"url": "https://muse.ai/"}) in methods_called
    assert ("Target.activateTarget", {"targetId": "tab-muse-1"}) in methods_called
    assert not any(m == "Browser.close" for m, _ in methods_called)
    assert ws_instances[0].closed is True
    assert load_cookies(mused_paths.auth_file) == "hatch_sess=attached-browser-token"


def test_discover_running_cdp_reads_devtools_active_port_and_rejects_non_loopback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DevToolsActivePort auto-discovery finds active port; explicit non-loopback --cdp-url is rejected."""
    fake_home = tmp_path / "mac-home"
    active_port = fake_home / "Library" / "Application Support" / "Google" / "Chrome" / "DevToolsActivePort"
    active_port.parent.mkdir(parents=True)
    active_port.write_text("9333\n/devtools/browser/chrome-136\n", encoding="utf-8")

    monkeypatch.setattr(auth_mod, "_tcp_port_open", lambda host, port, **_kw: host == "127.0.0.1" and port == 9333)
    fake_rq = types.SimpleNamespace(get=mock.Mock(side_effect=OSError("no /json/version")))

    found = auth_mod.discover_running_cdp(
        fake_rq,
        env={"HOME": str(fake_home)},
        platform="darwin",
    )
    assert found == "ws://127.0.0.1:9333/devtools/browser/chrome-136"

    # Non-loopback explicit --cdp-url must be rejected (L1).
    with pytest.raises(AuthError, match="non-loopback"):
        auth_mod.resolve_explicit_cdp_url(fake_rq, "http://evil.example:9222")
    with pytest.raises(AuthError, match="non-loopback"):
        auth_mod.resolve_explicit_cdp_url(fake_rq, "ws://192.168.1.5:9222/devtools/browser/abc")
