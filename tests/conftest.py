"""Shared pytest configuration and fixtures for mused tests."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from mused.core.config import MusedPaths, resolve_paths


@pytest.fixture(autouse=True)
def _isolate_mused_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate every test from the host home directory and user MUSED_* env vars."""
    isolated_home = tmp_path / "_isolated_home"
    isolated_home.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("HOME", str(isolated_home))
    monkeypatch.setenv("USERPROFILE", str(isolated_home))

    for key in list(os.environ):
        if key.startswith("MUSED_") or key in {
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
        }:
            monkeypatch.delenv(key, raising=False)


@pytest.fixture
def mused_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """Configure isolated MUSED_* temp directories in os.environ and return them."""
    config_dir = tmp_path / "_mused_config"
    data_dir = tmp_path / "_mused_data"
    download_dir = data_dir / "downloads"
    env = {
        "HOME": os.environ["HOME"],
        "MUSED_CONFIG_DIR": str(config_dir),
        "MUSED_DATA_DIR": str(data_dir),
        "MUSED_DOWNLOAD_DIR": str(download_dir),
    }
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return env


@pytest.fixture
def mused_paths(mused_env: dict[str, str]) -> MusedPaths:
    """Return resolved MusedPaths backed by the isolated temporary directories."""
    return resolve_paths(mused_env)
