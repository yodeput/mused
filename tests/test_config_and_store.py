"""Tests for cross-platform config, path resolution, locking, and atomic storage."""

from __future__ import annotations

import json
import os
import re
import types
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

import pytest

from mused.core import config as config_mod
from mused.core.config import (
    MusedPaths,
    atomic_write_json,
    atomic_write_text,
    env_bool,
    env_float,
    env_int,
    file_lock,
    load_config,
    resolve_cookies_path,
    resolve_paths,
    save_config,
)


def test_resolve_paths_respects_mused_and_xdg_env(tmp_path: Path) -> None:
    home = tmp_path / "home"
    home.mkdir()

    # Default paths under HOME when no MUSED_* or XDG_* vars are set
    default_paths = resolve_paths({"HOME": str(home)})
    assert isinstance(default_paths, MusedPaths)
    assert default_paths.config_dir == home / ".config" / "mused"
    assert default_paths.data_dir == home / ".local" / "share" / "mused"
    assert default_paths.download_dir == home / ".local" / "share" / "mused" / "downloads"
    assert default_paths.config_file == default_paths.config_dir / "config.json"
    assert default_paths.accounts_dir == default_paths.config_dir / "accounts"
    assert default_paths.account_dir == default_paths.config_dir / "accounts" / "default"
    assert default_paths.auth_file == default_paths.account_dir / "auth.json"
    assert default_paths.cookies_file == default_paths.account_dir / "auth.json"
    assert default_paths.sessions_file == default_paths.account_dir / "sessions.json"
    assert default_paths.workspaces_file == default_paths.account_dir / "workspaces.json"
    assert default_paths.projects_file == default_paths.account_dir / "projects.json"

    # XDG_CONFIG_HOME and XDG_DATA_HOME precedence over HOME defaults
    xdg_cfg = tmp_path / "xdg-cfg"
    xdg_data = tmp_path / "xdg-data"
    xdg_paths = resolve_paths(
        {
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(xdg_cfg),
            "XDG_DATA_HOME": str(xdg_data),
        }
    )
    assert xdg_paths.config_dir == xdg_cfg / "mused"
    assert xdg_paths.data_dir == xdg_data / "mused"
    assert xdg_paths.download_dir == xdg_data / "mused" / "downloads"

    # MUSED_* overrides XDG_*
    mused_cfg = tmp_path / "mused-cfg"
    mused_data = tmp_path / "mused-data"
    mused_dl = tmp_path / "custom-downloads"
    mused_cookies = tmp_path / "explicit-cookies.txt"
    mused_only_data = resolve_paths(
        {
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(xdg_cfg),
            "XDG_DATA_HOME": str(xdg_data),
            "MUSED_CONFIG_DIR": str(mused_cfg),
            "MUSED_DATA_DIR": str(mused_data),
        }
    )
    assert mused_only_data.config_dir == mused_cfg
    assert mused_only_data.data_dir == mused_data
    assert mused_only_data.download_dir == mused_data / "downloads"

    full_override = resolve_paths(
        {
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(xdg_cfg),
            "XDG_DATA_HOME": str(xdg_data),
            "MUSED_CONFIG_DIR": str(mused_cfg),
            "MUSED_DATA_DIR": str(mused_data),
            "MUSED_DOWNLOAD_DIR": str(mused_dl),
            "MUSED_COOKIES_FILE": str(mused_cookies),
        }
    )
    assert full_override.config_dir == mused_cfg
    assert full_override.data_dir == mused_data
    assert full_override.download_dir == mused_dl
    assert full_override.cookies_file == mused_cookies


def test_resolve_cookies_path_uses_mused_config_and_override(tmp_path: Path) -> None:
    home = tmp_path / "home"
    env = {"HOME": str(home)}
    paths = resolve_paths(env)

    default_auth = home / ".config" / "mused" / "accounts" / "default" / "auth.json"
    assert resolve_cookies_path(paths, env=env) == default_auth

    # Legacy pre-layout cookies.txt fallback when auth.json does not yet exist
    legacy_cookies = home / ".config" / "mused" / "cookies.txt"
    legacy_cookies.parent.mkdir(parents=True, exist_ok=True)
    legacy_cookies.write_text("hatch_sess=legacy\n", encoding="utf-8")
    assert resolve_cookies_path(paths, env=env) == legacy_cookies

    # Once accounts/default/auth.json exists, it takes precedence over legacy cookies.txt
    default_auth.parent.mkdir(parents=True, exist_ok=True)
    default_auth.write_text('{"version": 1, "cookies": []}\n', encoding="utf-8")
    assert resolve_cookies_path(paths, env=env) == default_auth

    explicit_cookie = tmp_path / "custom-cookies.txt"
    env_explicit = {"HOME": str(home), "MUSED_COOKIES_FILE": str(explicit_cookie)}
    assert resolve_cookies_path(env=env_explicit) == explicit_cookie

    explicit_auth = tmp_path / "custom-auth.json"
    env_auth = {
        "HOME": str(home),
        "MUSED_COOKIES_FILE": str(explicit_cookie),
        "MUSED_AUTH_FILE": str(explicit_auth),
    }
    assert resolve_cookies_path(env=env_auth) == explicit_auth


def test_load_config_generates_persistent_node_id_and_0600_mode(tmp_path: Path) -> None:
    cfg_dir = tmp_path / "cfg"
    env = {"MUSED_CONFIG_DIR": str(cfg_dir), "MUSED_VM_ID": "vm-test-123"}
    paths = resolve_paths(env)

    cfg1 = load_config(paths, env=env)
    assert paths.config_file.exists()
    assert re.fullmatch(r"[0-9a-f]{16}", cfg1["node_id"])
    assert cfg1["vm_id"] == "vm-test-123"

    if os.name != "nt":
        assert (paths.config_file.stat().st_mode & 0o777) == 0o600

    # Reloading with the same env yields the exact same config
    cfg2 = load_config(paths, env=env)
    assert cfg2 == cfg1

    # Persisted file preserves node_id across calls without env override
    cfg3 = load_config(paths, env={"MUSED_CONFIG_DIR": str(cfg_dir)})
    assert cfg3["node_id"] == cfg1["node_id"]
    assert "vm_id" not in cfg3

    # Explicit save_config persists custom fields and maintains 0o600 mode
    cfg3["vm_id"] = "vm-pinned-999"
    cfg3["channel"] = "stable"
    save_config(cfg3, paths)
    if os.name != "nt":
        assert (paths.config_file.stat().st_mode & 0o777) == 0o600

    cfg4 = load_config(paths, env={"MUSED_CONFIG_DIR": str(cfg_dir)})
    assert cfg4["node_id"] == cfg1["node_id"]
    assert cfg4["vm_id"] == "vm-pinned-999"
    assert cfg4["channel"] == "stable"

    # MUSED_NODE_ID env override takes precedence in returned config
    cfg5 = load_config(
        paths,
        env={"MUSED_CONFIG_DIR": str(cfg_dir), "MUSED_NODE_ID": "deadbeefcafebabe"},
    )
    assert cfg5["node_id"] == "deadbeefcafebabe"


def test_load_config_recovers_from_corrupt_json(tmp_path: Path) -> None:
    paths = resolve_paths({"MUSED_CONFIG_DIR": str(tmp_path / "cfg")})
    paths.config_dir.mkdir(parents=True, exist_ok=True)
    paths.config_file.write_text("{not valid json", encoding="utf-8")

    cfg = load_config(paths, env={})
    assert re.fullmatch(r"[0-9a-f]{16}", cfg["node_id"])
    reloaded = json.loads(paths.config_file.read_text(encoding="utf-8"))
    assert reloaded["node_id"] == cfg["node_id"]


def test_file_lock_and_atomic_write_json(tmp_path: Path) -> None:
    target = tmp_path / "state" / "data.json"
    lock_file = tmp_path / "state" / "data.lock"

    with file_lock(lock_file):
        atomic_write_json(target, {"count": 1, "items": ["a", "b"]})

    assert target.exists()
    assert json.loads(target.read_text(encoding="utf-8")) == {"count": 1, "items": ["a", "b"]}
    if os.name != "nt":
        assert (target.stat().st_mode & 0o777) == 0o600

    # No leftover .tmp files
    tmp_leftovers = [p for p in target.parent.iterdir() if p.name.endswith(".tmp")]
    assert tmp_leftovers == []

    # Failed replace cleans up temp file and preserves original content
    with (
        mock.patch("os.replace", side_effect=OSError("simulated replace failure")),
        pytest.raises(OSError, match="simulated replace failure"),
    ):
        atomic_write_text(target, "corrupted")

    assert json.loads(target.read_text(encoding="utf-8")) == {"count": 1, "items": ["a", "b"]}
    tmp_leftovers = [p for p in target.parent.iterdir() if p.name.endswith(".tmp")]
    assert tmp_leftovers == []

    # Concurrent threads under file_lock do not lose updates
    counter_file = tmp_path / "state" / "counter.json"
    atomic_write_json(counter_file, {"n": 0})

    def worker() -> None:
        for _ in range(10):
            with file_lock(lock_file):
                data = json.loads(counter_file.read_text(encoding="utf-8"))
                data["n"] += 1
                atomic_write_json(counter_file, data)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(worker) for _ in range(4)]
        for fut in futures:
            fut.result(timeout=10)

    assert json.loads(counter_file.read_text(encoding="utf-8")) == {"n": 40}


def test_windows_locking_branch_uses_msvcrt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[int, int, int]] = []

    fake_msvcrt = types.SimpleNamespace(
        LK_NBLCK=2,
        LK_UNLCK=0,
        locking=lambda fd, mode, nbytes: calls.append((fd, mode, nbytes)),
    )
    monkeypatch.setattr(config_mod, "_IS_WINDOWS", True)
    monkeypatch.setattr(config_mod, "msvcrt", fake_msvcrt, raising=False)

    lock_file = tmp_path / "win.lock"
    with file_lock(lock_file):
        assert len(calls) == 1
        assert calls[0][1] == fake_msvcrt.LK_NBLCK
        assert calls[0][2] == 1

    assert len(calls) == 2
    assert calls[1][1] == fake_msvcrt.LK_UNLCK
    assert calls[1][2] == 1


def test_windows_lock_survives_initial_write_oserror_and_retries_locking(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lock_attempts = {"n": 0}
    write_attempts = {"n": 0}

    def _flaky_locking(fd: int, mode: int, nbytes: int) -> None:
        if mode == 2:  # LK_NBLCK
            lock_attempts["n"] += 1
            if lock_attempts["n"] < 3:
                raise OSError("resource locked by peer")

    def _failing_write(fd: int, data: bytes) -> int:
        write_attempts["n"] += 1
        raise OSError("byte 0 already locked by concurrent process")

    fake_msvcrt = types.SimpleNamespace(
        LK_NBLCK=2,
        LK_UNLCK=0,
        locking=_flaky_locking,
    )
    monkeypatch.setattr(config_mod, "_IS_WINDOWS", True)
    monkeypatch.setattr(config_mod, "msvcrt", fake_msvcrt, raising=False)
    monkeypatch.setattr(config_mod.os, "write", _failing_write)
    monkeypatch.setattr(config_mod.time, "sleep", lambda _s: None)

    lock_file = tmp_path / "race.lock"
    with file_lock(lock_file):
        assert write_attempts["n"] == 1
        assert lock_attempts["n"] == 3


def test_env_helpers_and_fixtures(
    mused_env: dict[str, str],
    mused_paths: MusedPaths,
) -> None:
    assert mused_paths.config_dir == Path(mused_env["MUSED_CONFIG_DIR"])
    assert mused_paths.data_dir == Path(mused_env["MUSED_DATA_DIR"])
    assert mused_paths.download_dir == Path(mused_env["MUSED_DOWNLOAD_DIR"])

    assert env_bool("FLAG", default=False, env={"FLAG": "1"}) is True
    assert env_bool("FLAG", default=False, env={"FLAG": "true"}) is True
    assert env_bool("FLAG", default=True, env={"FLAG": "0"}) is False
    assert env_bool("FLAG", default=True, env={"FLAG": "false"}) is False
    assert env_bool("FLAG", default=True, env={}) is True

    assert env_int("NUM", default=25, env={"NUM": "42"}) == 42
    assert env_int("NUM", default=25, env={"NUM": "bad"}) == 25
    assert env_int("NUM", default=25, env={}) == 25

    assert env_float("RATE", default=1.5, env={"RATE": "2.25"}) == 2.25
    assert env_float("RATE", default=1.5, env={"RATE": "bad"}) == 1.5
    assert env_float("RATE", default=1.5, env={}) == 1.5
