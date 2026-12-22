"""Tests for explicit self-updater (mused.core.updater)."""

from __future__ import annotations

import hashlib
import json
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from mused import __version__
from mused.core import updater as updater_mod
from mused.core.config import MusedPaths, load_config
from mused.core.updater import (
    CANARY_GIT_SPEC,
    GITHUB_API_BASE,
    check_for_update,
    detect_install_method,
    run_update,
    verify_sha256,
)


@dataclass
class _FakeResponse:
    status_code: int
    content: bytes = b""
    text: str = ""
    headers: dict[str, str] | None = None

    def __post_init__(self) -> None:
        if self.text and not self.content:
            self.content = self.text.encode("utf-8")
        elif self.content and not self.text:
            self.text = self.content.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)


def _json_response(payload: Any, status_code: int = 200) -> _FakeResponse:
    return _FakeResponse(status_code=status_code, text=json.dumps(payload))


def _release_payload(
    *,
    tag: str = "v0.2.0",
    wheel_name: str = "mused-0.2.0-py3-none-any.whl",
    wheel_url: str = "https://github.com/yodeput/mused/releases/download/v0.2.0/mused-0.2.0-py3-none-any.whl",
    sums_url: str = "https://github.com/yodeput/mused/releases/download/v0.2.0/SHA256SUMS.txt",
) -> dict[str, Any]:
    return {
        "tag_name": tag,
        "html_url": f"https://github.com/yodeput/mused/releases/tag/{tag}",
        "assets": [
            {"name": wheel_name, "browser_download_url": wheel_url},
            {"name": "SHA256SUMS.txt", "browser_download_url": sums_url},
        ],
    }


def test_detect_install_method_uv_pipx_editable_venv_system(tmp_path: Path) -> None:
    # 1. uv tool (POSIX and Windows layouts)
    uv_posix = Path("/home/dev/.local/share/uv/tools/mused/bin/python")
    method, root = detect_install_method(uv_posix)
    assert method == "uv_tool"
    assert root == Path("/home/dev/.local/share/uv/tools/mused")

    uv_win = Path("C:/Users/dev/AppData/Roaming/uv/tools/mused/Scripts/python.exe")
    method_w, root_w = detect_install_method(uv_win)
    assert method_w == "uv_tool"
    assert root_w is not None
    assert root_w.as_posix().endswith("uv/tools/mused")

    # 2. pipx (POSIX and Windows layouts)
    pipx_posix = Path("/home/dev/.local/pipx/venvs/mused/bin/python")
    method, root = detect_install_method(pipx_posix)
    assert method == "pipx"
    assert root == Path("/home/dev/.local/pipx/venvs/mused")

    pipx_win = Path("C:/Users/dev/pipx/venvs/mused/Scripts/python.exe")
    method_pw, root_pw = detect_install_method(pipx_win)
    assert method_pw == "pipx"
    assert root_pw is not None
    assert root_pw.as_posix().endswith("pipx/venvs/mused")

    # 3. Editable git checkout via direct_url.json + .git directory
    repo = tmp_path / "mused-repo"
    (repo / ".git").mkdir(parents=True)
    edit_venv = repo / ".venv"
    edit_py = edit_venv / "bin" / "python"
    edit_py.parent.mkdir(parents=True)
    edit_py.write_text("", encoding="utf-8")
    (edit_venv / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")
    dist_info = edit_venv / "lib" / "python3.12" / "site-packages" / "mused-0.1.0.dist-info"
    dist_info.mkdir(parents=True)
    (dist_info / "direct_url.json").write_text(
        json.dumps({"url": repo.as_uri(), "dir_info": {"editable": True}}),
        encoding="utf-8",
    )
    method, root = detect_install_method(edit_py)
    assert method == "editable_git"
    assert root == repo.resolve()

    # Editable git worktree (.git as a file) with Windows Lib/site-packages layout
    wt_repo = tmp_path / "mused-worktree"
    wt_repo.mkdir(parents=True)
    (wt_repo / ".git").write_text("gitdir: /tmp/main/.git/worktrees/wt\n", encoding="utf-8")
    win_venv = tmp_path / "win-venv"
    win_py = win_venv / "Scripts" / "python.exe"
    win_py.parent.mkdir(parents=True)
    win_py.write_text("", encoding="utf-8")
    (win_venv / "pyvenv.cfg").write_text("home = C:\\Python312\n", encoding="utf-8")
    win_dist = win_venv / "Lib" / "site-packages" / "mused-0.1.0.dist-info"
    win_dist.mkdir(parents=True)
    (win_dist / "direct_url.json").write_text(
        json.dumps({"url": wt_repo.as_uri(), "dir_info": {"editable": True}}),
        encoding="utf-8",
    )
    method, root = detect_install_method(win_py)
    assert method == "editable_git"
    assert root == wt_repo.resolve()

    # 4. Regular virtualenv (pyvenv.cfg present, no editable git checkout)
    plain_venv = tmp_path / "plain-venv"
    plain_py = plain_venv / "bin" / "python"
    plain_py.parent.mkdir(parents=True)
    plain_py.write_text("", encoding="utf-8")
    (plain_venv / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")
    method, root = detect_install_method(plain_py)
    assert method == "pip_venv"
    assert root == plain_venv

    # 5. System-managed Python
    method, root = detect_install_method(Path("/usr/bin/python3"))
    assert method == "system"
    assert root is None


def test_check_for_update_stable_and_canary_with_optional_github_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    calls: list[tuple[str, dict[str, str]]] = []

    def fake_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        calls.append((url, dict(headers)))
        if url == f"{GITHUB_API_BASE}/releases/latest":
            return _json_response(_release_payload(tag="v0.2.0"))
        if url == f"{GITHUB_API_BASE}/releases/tags/v0.1.5":
            return _json_response(
                _release_payload(
                    tag="v0.1.5",
                    wheel_name="mused-0.1.5-py3-none-any.whl",
                    wheel_url="https://github.com/yodeput/mused/releases/download/v0.1.5/mused-0.1.5-py3-none-any.whl",
                    sums_url="https://github.com/yodeput/mused/releases/download/v0.1.5/SHA256SUMS.txt",
                )
            )
        if url == f"{GITHUB_API_BASE}/commits/main":
            return _json_response(
                {
                    "sha": "abcdef1234567890abcdef1234567890abcdef12",
                    "html_url": "https://github.com/yodeput/mused/commit/abcdef1234567890abcdef1234567890abcdef12",
                }
            )
        return _FakeResponse(status_code=404, text="Not Found")

    # Stable check without token
    stable_info = check_for_update(channel="stable", http_get=fake_get)
    assert stable_info["current_version"] == __version__
    assert stable_info["latest_version"] == "0.2.0"
    assert stable_info["tag"] == "v0.2.0"
    assert stable_info["channel"] == "stable"
    assert stable_info["update_available"] is True
    assert stable_info["wheel_name"] == "mused-0.2.0-py3-none-any.whl"
    assert stable_info["checksums_url"].endswith("SHA256SUMS.txt")
    assert "Authorization" not in calls[-1][1]

    # Explicit github_token forwarded as Bearer header
    tag_info = check_for_update(
        channel="stable",
        target_version="v0.1.5",
        http_get=fake_get,
        github_token="ghp_explicit_token",
    )
    assert tag_info["latest_version"] == "0.1.5"
    assert tag_info["tag"] == "v0.1.5"
    assert tag_info["update_available"] is True
    assert calls[-1][0] == f"{GITHUB_API_BASE}/releases/tags/v0.1.5"
    assert calls[-1][1]["Authorization"] == "Bearer ghp_explicit_token"

    # Canary check picks up GITHUB_TOKEN from environment
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_env_token")
    canary_info = check_for_update(channel="canary", http_get=fake_get)
    assert canary_info["channel"] == "canary"
    assert canary_info["latest_version"] == "canary-abcdef1"
    assert canary_info["commit_sha"] == "abcdef1234567890abcdef1234567890abcdef12"
    assert canary_info["git_url"] == CANARY_GIT_SPEC
    assert canary_info["update_available"] is True
    assert calls[-1][0] == f"{GITHUB_API_BASE}/commits/main"
    assert calls[-1][1]["Authorization"] == "Bearer ghp_env_token"

    # Unsupported channel raises ValueError
    with pytest.raises(ValueError, match="channel"):
        check_for_update(channel="nightly", http_get=fake_get)


def test_verify_sha256_passes_and_rejects_mismatch_deleting_file(
    tmp_path: Path,
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wheel_name = "mused-0.2.0-py3-none-any.whl"
    good_bytes = b"valid-wheel-binary-content"
    good_hash = hashlib.sha256(good_bytes).hexdigest()
    sums_text = f"{good_hash}  {wheel_name}\n"

    # 1. Valid wheel passes and stays intact
    valid_file = tmp_path / wheel_name
    valid_file.write_bytes(good_bytes)
    verify_sha256(valid_file, sums_text, wheel_name)
    assert valid_file.exists()

    # 2. Tampered wheel raises RuntimeError and deletes the file immediately
    tampered_file = tmp_path / "tampered.whl"
    tampered_file.write_bytes(b"tampered-wheel-bytes")
    with pytest.raises(RuntimeError, match="SHA256"):
        verify_sha256(tampered_file, sums_text, wheel_name)
    assert not tampered_file.exists()

    # 3. Missing entry in SHA256SUMS.txt raises RuntimeError and deletes the file
    orphan_file = tmp_path / "orphan.whl"
    orphan_file.write_bytes(good_bytes)
    with pytest.raises(RuntimeError, match="SHA256SUMS"):
        verify_sha256(orphan_file, sums_text, "mused-9.9.9-py3-none-any.whl")
    assert not orphan_file.exists()

    # 4. End-to-end run_update aborts BEFORE invoking any installer and leaves no temp wheel
    runner_calls: list[list[str]] = []

    def fake_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        runner_calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    release = _release_payload(tag="v0.2.0", wheel_name=wheel_name)
    wheel_url = release["assets"][0]["browser_download_url"]
    sums_url = release["assets"][1]["browser_download_url"]

    def fake_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        if url == f"{GITHUB_API_BASE}/releases/latest":
            return _json_response(release)
        if url == sums_url:
            return _FakeResponse(status_code=200, text=sums_text)
        if url == wheel_url:
            return _FakeResponse(status_code=200, content=b"corrupted-or-tampered-payload")
        return _FakeResponse(status_code=404, text="Not Found")

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("uv_tool", Path("/home/dev/.local/share/uv/tools/mused")),
    )

    with pytest.raises(RuntimeError, match="SHA256"):
        run_update(paths=mused_paths, http_get=fake_get, runner=fake_runner)

    assert runner_calls == []


def test_editable_git_update_refuses_dirty_tree(
    tmp_path: Path,
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "dirty-repo"
    (repo / ".git").mkdir(parents=True)

    release = _release_payload(tag="v0.2.0")

    def fake_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        if url == f"{GITHUB_API_BASE}/releases/latest":
            return _json_response(release)
        return _FakeResponse(status_code=404, text="Not Found")

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("editable_git", repo),
    )

    commands_dirty: list[tuple[list[str], Path | None]] = []

    def dirty_runner(
        cmd: list[str], *, cwd: Path | None = None, **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        commands_dirty.append((list(cmd), cwd))
        if cmd[:2] == ["git", "status"]:
            return subprocess.CompletedProcess(cmd, 0, stdout=" M mused/core/updater.py\n", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    with pytest.raises(RuntimeError, match="uncommitted changes"):
        run_update(paths=mused_paths, http_get=fake_get, runner=dirty_runner)

    assert len(commands_dirty) == 1
    assert commands_dirty[0][0] == ["git", "status", "--porcelain"]
    assert commands_dirty[0][1] == repo
    assert not any("pull" in cmd for cmd, _ in commands_dirty)

    # Clean tree succeeds with git pull --ff-only and editable reinstall
    commands_clean: list[tuple[list[str], Path | None]] = []

    def clean_runner(
        cmd: list[str], *, cwd: Path | None = None, **kwargs: Any
    ) -> subprocess.CompletedProcess[str]:
        commands_clean.append((list(cmd), cwd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    result = run_update(paths=mused_paths, http_get=fake_get, runner=clean_runner)
    assert result["updated"] is True
    assert result["status"] == "updated"
    assert result["install_method"] == "editable_git"
    assert commands_clean[0][0] == ["git", "status", "--porcelain"]
    assert commands_clean[1][0] == ["git", "pull", "--ff-only"]
    assert commands_clean[1][1] == repo
    assert len(commands_clean) == 3
    assert "-e" in commands_clean[2][0] and "." in commands_clean[2][0]


def test_channel_switch_persists_stable_and_canary_in_config(mused_paths: MusedPaths) -> None:
    seen_urls: list[str] = []

    def fake_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        seen_urls.append(url)
        if url.endswith("/commits/main"):
            return _json_response(
                {
                    "sha": "1234567890abcdef1234567890abcdef12345678",
                    "html_url": "https://github.com/yodeput/mused/commit/1234567890abcdef1234567890abcdef12345678",
                }
            )
        return _json_response(_release_payload(tag="v0.2.0"))

    # Switch to canary
    res_canary = run_update(check_only=True, channel="canary", paths=mused_paths, http_get=fake_get)
    assert res_canary["channel"] == "canary"
    assert res_canary["updated"] is False
    assert load_config(mused_paths)["update_channel"] == "canary"
    assert seen_urls[-1] == f"{GITHUB_API_BASE}/commits/main"

    # Subsequent call with channel=None honors persisted canary channel
    res_persisted = run_update(check_only=True, paths=mused_paths, http_get=fake_get)
    assert res_persisted["channel"] == "canary"
    assert seen_urls[-1] == f"{GITHUB_API_BASE}/commits/main"

    # Switch back to stable
    res_stable = run_update(check_only=True, channel="stable", paths=mused_paths, http_get=fake_get)
    assert res_stable["channel"] == "stable"
    assert load_config(mused_paths)["update_channel"] == "stable"
    assert seen_urls[-1] == f"{GITHUB_API_BASE}/releases/latest"


def test_system_install_prints_guidance_without_mutating(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner_calls: list[list[str]] = []

    def fake_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        runner_calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    def fake_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        if url == f"{GITHUB_API_BASE}/releases/latest":
            return _json_response(_release_payload(tag="v0.2.0"))
        return _FakeResponse(status_code=404, text="Not Found")

    monkeypatch.setattr(updater_mod, "detect_install_method", lambda executable=None: ("system", None))

    result = run_update(paths=mused_paths, http_get=fake_get, runner=fake_runner)

    assert runner_calls == []
    assert result["updated"] is False
    assert result["status"] == "manual_required"
    assert result["install_method"] == "system"
    assert result["command"]
    assert "system" in result["message"].lower()
    assert result["command"] in result["message"]


def test_run_update_verified_wheel_installs_and_force_and_cleanup(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    wheel_name = "mused-0.2.0-py3-none-any.whl"
    wheel_bytes = b"verified-wheel-bytes-0.2.0"
    wheel_hash = hashlib.sha256(wheel_bytes).hexdigest()
    sums_text = f"{wheel_hash}  {wheel_name}\n"

    release_newer = _release_payload(tag="v0.2.0", wheel_name=wheel_name)
    release_same = _release_payload(
        tag=f"v{__version__}",
        wheel_name=f"mused-{__version__}-py3-none-any.whl",
        wheel_url=f"https://github.com/yodeput/mused/releases/download/v{__version__}/mused-{__version__}-py3-none-any.whl",
        sums_url=f"https://github.com/yodeput/mused/releases/download/v{__version__}/SHA256SUMS.txt",
    )
    same_sums = f"{wheel_hash}  mused-{__version__}-py3-none-any.whl\n"

    def fake_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        if url == f"{GITHUB_API_BASE}/releases/latest":
            return _json_response(release_newer)
        if url == release_newer["assets"][1]["browser_download_url"]:
            return _FakeResponse(status_code=200, text=sums_text)
        if url == release_newer["assets"][0]["browser_download_url"]:
            return _FakeResponse(status_code=200, content=wheel_bytes)
        if url == f"{GITHUB_API_BASE}/releases/tags/v{__version__}":
            return _json_response(release_same)
        if url == release_same["assets"][1]["browser_download_url"]:
            return _FakeResponse(status_code=200, text=same_sums)
        if url == release_same["assets"][0]["browser_download_url"]:
            return _FakeResponse(status_code=200, content=wheel_bytes)
        if url == f"{GITHUB_API_BASE}/commits/main":
            return _json_response(
                {
                    "sha": "deadbeef1234567890abcdef1234567890abcdef",
                    "html_url": "https://github.com/yodeput/mused/commit/deadbeef1234567890abcdef1234567890abcdef",
                }
            )
        return _FakeResponse(status_code=404, text="Not Found")

    # 1. uv_tool installs verified wheel and removes temp wheel afterward
    seen_wheel_paths: list[Path] = []
    uv_cmds: list[list[str]] = []

    def uv_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        uv_cmds.append(list(cmd))
        wheel_arg = Path(cmd[-1])
        assert wheel_arg.exists()
        assert wheel_arg.read_bytes() == wheel_bytes
        seen_wheel_paths.append(wheel_arg)
        return subprocess.CompletedProcess(cmd, 0, stdout="Installed mused", stderr="")

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("uv_tool", Path("/home/dev/.local/share/uv/tools/mused")),
    )
    res_uv = run_update(paths=mused_paths, http_get=fake_get, runner=uv_runner)
    assert res_uv["updated"] is True
    assert uv_cmds[0][:4] == ["uv", "tool", "install", "--force"]
    assert not seen_wheel_paths[0].exists()

    # 2. pipx installs verified wheel
    pipx_cmds: list[list[str]] = []

    def pipx_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        pipx_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("pipx", Path("/home/dev/.local/pipx/venvs/mused")),
    )
    res_pipx = run_update(paths=mused_paths, http_get=fake_get, runner=pipx_runner)
    assert res_pipx["updated"] is True
    assert pipx_cmds[0][:3] == ["pipx", "install", "--force"]

    # 3. Already up-to-date skips without --force, reinstalls with --force
    venv_cmds: list[list[str]] = []

    def venv_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        venv_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("pip_venv", Path("/tmp/venv")),
    )
    res_skip = run_update(
        target_version=f"v{__version__}",
        force=False,
        paths=mused_paths,
        http_get=fake_get,
        runner=venv_runner,
    )
    assert res_skip["updated"] is False
    assert res_skip["status"] == "up_to_date"
    assert venv_cmds == []

    res_force = run_update(
        target_version=f"v{__version__}",
        force=True,
        paths=mused_paths,
        http_get=fake_get,
        runner=venv_runner,
    )
    assert res_force["updated"] is True
    assert "-m" in venv_cmds[0] and "pip" in venv_cmds[0]
    assert "--force-reinstall" in venv_cmds[0]

    # 4. Canary install via uv_tool uses git URL and records canary_sha in config
    canary_cmds: list[list[str]] = []

    def canary_runner(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        canary_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("uv_tool", Path("/home/dev/.local/share/uv/tools/mused")),
    )
    res_canary = run_update(
        channel="canary",
        paths=mused_paths,
        http_get=fake_get,
        runner=canary_runner,
    )
    assert res_canary["updated"] is True
    assert canary_cmds[0] == ["uv", "tool", "install", "--force", CANARY_GIT_SPEC]
    assert load_config(mused_paths)["canary_sha"] == "deadbeef1234567890abcdef1234567890abcdef"

    # Re-checking canary now reports up-to-date
    res_canary_check = run_update(check_only=True, paths=mused_paths, http_get=fake_get)
    assert res_canary_check["update_available"] is False


def test_version_comparison_and_error_handling(
    mused_paths: MusedPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Semver / PEP 440 numeric ordering & prerelease precedence
    assert updater_mod._is_newer_version("0.10.0", "0.2.0") is True
    assert updater_mod._is_newer_version("0.2.0", "0.10.0") is False
    assert updater_mod._is_newer_version("0.2.0", "0.2.0rc1") is True
    assert updater_mod._is_newer_version("0.2.0rc1", "0.2.0b1") is True
    assert updater_mod._is_newer_version("0.2.0b1", "0.2.0a1") is True
    assert updater_mod._is_newer_version("0.2.0a1", "0.2.0.dev1") is True
    assert updater_mod._is_newer_version("0.1.0.post1", "0.1.0") is True
    assert updater_mod._is_newer_version("v0.1.0", "0.1.0") is False

    # Bare version tag falls back to v-prefixed tag when bare tag returns 404
    seen_urls: list[str] = []

    def tag_fallback_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        seen_urls.append(url)
        if url == f"{GITHUB_API_BASE}/releases/tags/v0.1.9":
            return _json_response(_release_payload(tag="v0.1.9"))
        return _FakeResponse(status_code=404, text="Not Found")

    info = check_for_update(target_version="0.1.9", http_get=tag_fallback_get)
    assert info["tag"] == "v0.1.9"
    assert seen_urls == [
        f"{GITHUB_API_BASE}/releases/tags/0.1.9",
        f"{GITHUB_API_BASE}/releases/tags/v0.1.9",
    ]

    # Rate-limit error surfaces GITHUB_TOKEN guidance
    def rate_limited_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        return _FakeResponse(status_code=403, text="API rate limit exceeded")

    with pytest.raises(RuntimeError, match="GITHUB_TOKEN"):
        check_for_update(http_get=rate_limited_get)

    # Missing SHA256SUMS.txt asset refuses unverified install
    def missing_sums_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> _FakeResponse:
        return _json_response(
            {
                "tag_name": "v0.2.0",
                "html_url": "https://github.com/yodeput/mused/releases/tag/v0.2.0",
                "assets": [
                    {
                        "name": "mused-0.2.0-py3-none-any.whl",
                        "browser_download_url": "https://example.test/mused-0.2.0-py3-none-any.whl",
                    }
                ],
            }
        )

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("uv_tool", Path("/home/dev/.local/share/uv/tools/mused")),
    )
    with pytest.raises(RuntimeError, match="SHA256SUMS.txt"):
        run_update(paths=mused_paths, http_get=missing_sums_get)

    # Isolated editable repo detection + narrowed mused-*.dist-info glob
    monkeypatch.undo()
    iso_repo = tmp_path / "isolated-repo"
    (iso_repo / ".git").mkdir(parents=True)
    iso_venv = tmp_path / "isolated-venv"
    iso_py = iso_venv / "bin" / "python"
    iso_py.parent.mkdir(parents=True)
    iso_py.write_text("", encoding="utf-8")
    (iso_venv / "pyvenv.cfg").write_text("home = /usr/bin\n", encoding="utf-8")
    site_packages = iso_venv / "lib" / "python3.12" / "site-packages"

    # Unrelated dist-info sharing "mused" prefix must NOT match "mused-*.dist-info".
    unrelated_dist = site_packages / "mused_plugin-1.0.0.dist-info"
    unrelated_dist.mkdir(parents=True)
    (unrelated_dist / "direct_url.json").write_text(
        json.dumps({"url": iso_repo.as_uri(), "dir_info": {"editable": True}}),
        encoding="utf-8",
    )
    assert detect_install_method(iso_py) == ("pip_venv", iso_venv)

    # Exact "mused-*.dist-info" matches editable git checkout.
    mused_dist = site_packages / "mused-0.1.0.dist-info"
    mused_dist.mkdir(parents=True)
    (mused_dist / "direct_url.json").write_text(
        json.dumps({"url": iso_repo.as_uri(), "dir_info": {"editable": True}}),
        encoding="utf-8",
    )
    iso_method, iso_root = detect_install_method(iso_py)
    assert iso_method == "editable_git"
    assert iso_root == iso_repo.resolve()


def test_updater_download_progress_bar_0_to_100(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Download stage reports 0%..100% progress via format_progress_bar without ANSI escapes."""
    from mused.core.updater import format_progress_bar

    assert format_progress_bar(0, label="Downloading pkg.whl") == "Downloading pkg.whl: [------------------------]   0%"
    assert format_progress_bar(50, label="Downloading pkg.whl") == "Downloading pkg.whl: [############------------]  50%"
    assert format_progress_bar(100, label="Downloading pkg.whl") == "Downloading pkg.whl: [########################] 100%"
    assert "\x1b[" not in format_progress_bar(50, label="Downloading pkg.whl")

    wheel_name = "mused-0.2.0-py3-none-any.whl"
    chunks = [b"A" * 100, b"B" * 150, b"C" * 150]
    wheel_bytes = b"".join(chunks)
    wheel_sha = hashlib.sha256(wheel_bytes).hexdigest()
    wheel_url = f"https://example.test/{wheel_name}"
    sums_url = "https://example.test/SHA256SUMS.txt"

    class _StreamingResponse:
        def __init__(self) -> None:
            self.status_code = 200
            self.headers = {"Content-Length": str(len(wheel_bytes))}

        def iter_content(self, chunk_size: int = 16384):
            del chunk_size
            yield from chunks

    def fake_get(url: str, *, headers: dict[str, str], timeout: float = 20.0) -> Any:
        del headers, timeout
        if url.endswith("/releases/latest"):
            return _json_response(_release_payload(tag="v0.2.0", wheel_name=wheel_name, wheel_url=wheel_url, sums_url=sums_url))
        if url == sums_url:
            return _FakeResponse(status_code=200, text=f"{wheel_sha}  {wheel_name}\n")
        if url == wheel_url:
            return _StreamingResponse()
        return _FakeResponse(status_code=404, text="Not Found")

    monkeypatch.setattr(
        updater_mod,
        "detect_install_method",
        lambda executable=None: ("uv_tool", Path("/home/dev/.local/share/uv/tools/mused")),
    )

    events: list[tuple[str, int, int | None]] = []
    result = run_update(
        paths=mused_paths,
        http_get=fake_get,
        runner=lambda cmd, **kw: {"returncode": 0, "stdout": "ok", "stderr": ""},
        progress_cb=lambda label, dl, total: events.append((label, dl, total)),
    )
    assert result["updated"] is True
    assert events[0] == (f"Downloading {wheel_name}", 0, 400)
    assert events[-1] == (f"Downloading {wheel_name}", 400, 400)
    percents = [int((dl * 100) / (tot or 1)) for _, dl, tot in events]
    assert percents[0] == 0
    assert percents[-1] == 100
    assert any(0 < p < 100 for p in percents)

