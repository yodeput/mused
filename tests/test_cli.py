"""Tests for mused plain-text formatters and complete CLI."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import types
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from typing_extensions import Self

import pytest

from mused import __version__
from mused.cli import main as cli_main
from mused.cli.formatters import format_doctor_text, format_usage_text
from mused.cli.main import main
from mused.core import auth as auth_mod
from mused.core import client as client_mod
from mused.core import skills as skills_mod
from mused.core import updater as updater_mod
from mused.core import workspace as workspace_mod
from mused.core.gateway import AuthError, GatewayError, VMUnavailableError

_FORBIDDEN_TUI_MARKERS = ("\x1b[", "█", "░", "▓", "▒")


def _assert_plain_text(text: str) -> None:
    for marker in _FORBIDDEN_TUI_MARKERS:
        assert marker not in text, f"unexpected TUI/ANSI marker {marker!r} in output: {text!r}"


def _sample_usage() -> dict[str, Any]:
    return {
        "plan_name": "Muse Free",
        "subscription_type": "FREE",
        "tier": {
            "tierId": "hatch_free",
            "name": "Muse Free",
            "tierCode": "HATCH_FREE",
            "isPaid": False,
            "rank": 0,
        },
        "usage": {
            "state": "METERED",
            "percent_used": 10,
            "resets_at": 1798446942,
            "resets_in": "6d 14h",
            "quota_status": "SUFFICIENT",
        },
        "status_subtitle": "Weekly limit resets on Dec 28",
        "usage_row_label": "Free plan",
        "usage_row_value_label": "10% used",
        "topup": {
            "label": "Additional tokens",
            "value_label": "0% used (31B tokens left)",
            "balance": 1240000000,
            "total": 1240000000,
            "eligible": True,
        },
        "agreement": None,
        "raw": {"subscriptionType": "FREE"},
    }


class _FakeMuseClient:
    """In-memory stub for MuseClient tracking all dispatched calls."""

    def __init__(self, *, status_payload: dict[str, Any] | None = None) -> None:
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.status_payload = status_payload
        self.usage_payload: dict[str, Any] = _sample_usage()
        self.usage_error: Exception | None = None
        self.threads_error: Exception | None = None
        self.auto_wake: bool = True
        self.gw: Any = object()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        return None

    def _get_gateway(self, **_kwargs: Any) -> Any:
        return self.gw

    def _record(self, name: str, *args: Any, **kwargs: Any) -> None:
        self.calls.append((name, args, kwargs))

    def status(self, *, check_vm: bool = True, include_usage: bool = False) -> dict[str, Any]:
        self._record("status", check_vm=check_vm, include_usage=include_usage)
        if self.status_payload is not None:
            return dict(self.status_payload)
        payload: dict[str, Any] = {
            "ok": True,
            "authenticated": True,
            "auth_error": None,
            "cookies_path": "/tmp/mused/cookies.txt",
            "vm_id": "vm-123",
            "vm_status": "online",
            "vm_error": None,
            "health": {"ok": True},
            "identity": {"name": "Muse User", "email": "user@example.com"},
            "thread_count": 3,
        }
        if include_usage:
            if self.usage_error is not None:
                payload["usage"] = None
                payload["usage_error"] = str(self.usage_error)
            else:
                payload["usage"] = self.usage_payload
        return payload

    def usage(self, **kwargs: Any) -> dict[str, Any]:
        self._record("usage", **kwargs)
        if self.usage_error is not None:
            raise self.usage_error
        return self.usage_payload

    def wake(self, *, wait_ready: bool = True, timeout: float | None = None) -> dict[str, Any]:
        self._record("wake", wait_ready=wait_ready, timeout=timeout)
        return {
            "ok": True,
            "vm_id": "vm-123",
            "wake_requested": True,
            "http_status": 200,
            "ready": wait_ready,
            "body": {"status": "waking"},
        }

    def threads(
        self,
        *,
        include_archived: bool = False,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        self._record("threads", include_archived=include_archived, limit=limit)
        if self.threads_error is not None:
            raise self.threads_error
        return [
            {
                "session_id": "sess-1",
                "title": "Project Alpha",
                "pinned": True,
                "archived": False,
            },
            {
                "session_id": "sess-2",
                "title": "Daily Notes",
                "pinned": False,
                "archived": include_archived,
            },
        ]

    def thread_create(self, title: str | None = None, **_kwargs: Any) -> dict[str, Any]:
        self._record("thread_create", title=title)
        return {"session_id": "sess-new", "title": title or "Untitled"}

    def thread_rename(self, session_id: str, title: str) -> dict[str, Any]:
        self._record("thread_rename", session_id, title)
        return {"ok": True, "session_id": session_id, "title": title}

    def thread_pin(self, session_id: str, *, pinned: bool = True) -> dict[str, Any]:
        self._record("thread_pin", session_id, pinned=pinned)
        return {"ok": True, "session_id": session_id, "pinned": pinned}

    def thread_archive(self, session_id: str, *, archived: bool = True) -> dict[str, Any]:
        self._record("thread_archive", session_id, archived=archived)
        return {"ok": True, "session_id": session_id, "archived": archived}

    def thread_delete(self, session_id: str) -> dict[str, Any]:
        self._record("thread_delete", session_id)
        return {"ok": True, "session_id": session_id, "deleted": True}

    def send(self, message: str, **kwargs: Any) -> dict[str, Any]:
        self._record("send", message, **kwargs)
        if not kwargs.get("wait", True):
            return {
                "status": "still_running",
                "session_id": kwargs.get("session_id"),
                "baseline": 4,
                "uploaded": [],
            }
        return {
            "status": "completed",
            "session_id": kwargs.get("session_id"),
            "seq": 5,
            "baseline": 4,
            "text": f"Echo: {message}",
            "choices": {},
            "resources": [],
            "uploaded": [],
        }

    def history(self, session_id: str | None = None, *, limit: int = 20) -> list[dict[str, Any]]:
        self._record("history", session_id=session_id, limit=limit)
        return [
            {"seq": 1, "role": "user", "text": "Hello Muse"},
            {"seq": 2, "role": "assistant", "text": "Hi! How can I help?"},
        ]

    def memory_search(self, query: str, *, limit: int | None = None) -> dict[str, Any]:
        self._record("memory_search", query, limit=limit)
        return {
            "results": [
                {"path": "memory/prefs.md", "score": 0.92, "snippet": "Prefers plain text CLI"}
            ]
        }

    def memory_get(
        self,
        path: str,
        *,
        start_line: int | None = None,
        end_line: int | None = None,
    ) -> dict[str, Any]:
        self._record("memory_get", path, start_line=start_line, end_line=end_line)
        return {"path": path, "content": "Line 1\nLine 2\n"}

    def tasks_list(self) -> dict[str, Any]:
        self._record("tasks_list")
        return {
            "tasks": [
                {
                    "job_id": "job-1",
                    "name": "Morning Digest",
                    "schedule": "0 8 * * *",
                    "enabled": True,
                }
            ]
        }

    def tasks_runs(
        self,
        *,
        job_id: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        self._record("tasks_runs", job_id=job_id, limit=limit)
        return {
            "runs": [
                {
                    "run_id": "run-1",
                    "job_id": job_id or "job-1",
                    "status": "succeeded",
                }
            ]
        }

    def tasks_delete(self, job_id: str) -> dict[str, Any]:
        self._record("tasks_delete", job_id)
        return {"ok": True, "job_id": job_id, "deleted": True}

    def permissions_list(self) -> dict[str, Any]:
        self._record("permissions_list")
        return {
            "permissions": [
                {
                    "rule_id": "rule-1",
                    "domain": "api.github.com",
                    "action": "allow",
                    "scope": "always",
                }
            ]
        }

    def approvals_list(self, *, include_history: bool = False) -> dict[str, Any]:
        self._record("approvals_list", include_history=include_history)
        return {
            "approvals": [
                {
                    "approval_id": "apr-1",
                    "domain": "pypi.org",
                    "status": "approved" if include_history else "pending",
                }
            ]
        }

    def approval_decide(
        self,
        approval_id: str,
        decision: str,
        *,
        scope: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        self._record("approval_decide", approval_id, decision, scope=scope, note=note)
        return {"ok": True, "approval_id": approval_id, "decision": decision}

    def permissions_revoke(
        self,
        *,
        rule_id: str | None = None,
        domain: str | None = None,
        payload: Any = None,
    ) -> dict[str, Any]:
        self._record("permissions_revoke", rule_id=rule_id, domain=domain, payload=payload)
        return {"ok": True, "revoked": rule_id or domain}

    def permissions_reset(self, *, payload: Any = None) -> dict[str, Any]:
        self._record("permissions_reset", payload=payload)
        return {"ok": True, "reset": True}

    def files_list(self, path: str = "workspace") -> dict[str, Any]:
        self._record("files_list", path)
        return {
            "path": path,
            "entries": [
                {"name": "src", "type": "dir", "size": 0},
                {"name": "README.md", "type": "file", "size": 1024},
            ],
        }

    def upload(
        self,
        local_path: str | Path,
        *,
        remote_path: str | None = None,
        overwrite: bool = True,
    ) -> dict[str, Any]:
        self._record("upload", str(local_path), remote_path=remote_path, overwrite=overwrite)
        return {
            "ok": True,
            "local_path": str(local_path),
            "remote_path": remote_path or f"workspace/{Path(local_path).name}",
            "size_bytes": 12,
        }

    def download(
        self,
        remote_path: str,
        *,
        dest_path: str | Path | None = None,
        max_bytes: int | None = None,
    ) -> dict[str, Any]:
        self._record("download", remote_path, dest_path=str(dest_path) if dest_path else None)
        return {
            "ok": True,
            "remote_path": remote_path,
            "local_path": str(dest_path or "/tmp/mused/out.txt"),
            "size_bytes": 42,
        }

    def config_get(self) -> dict[str, Any]:
        self._record("config_get")
        return {
            "model": {"model": "muse-pro", "thought_level": "high"},
            "config": {"locale": "en-US"},
        }

    def config_set(
        self,
        *,
        model: str | None = None,
        thought_level: str | None = None,
        config_patch: Any = None,
    ) -> dict[str, Any]:
        self._record(
            "config_set",
            model=model,
            thought_level=thought_level,
            config_patch=config_patch,
        )
        return {
            "ok": True,
            "model": {"model": model, "thought_level": thought_level},
            "config": config_patch,
        }


def _patch_client(monkeypatch: pytest.MonkeyPatch, fake: _FakeMuseClient) -> None:
    def _factory(*_args: Any, auto_wake: bool = True, **_kwargs: Any) -> _FakeMuseClient:
        fake.auto_wake = auto_wake
        return fake

    monkeypatch.setattr(client_mod, "MuseClient", _factory)
    from mused.cli import main as cli_main

    monkeypatch.setattr(cli_main, "MuseClient", _factory)


def test_no_args_prints_help_and_exits_zero(capsys: pytest.CaptureFixture[str]) -> None:
    rc = main([])
    captured = capsys.readouterr()

    assert rc == 0
    _assert_plain_text(captured.out)
    assert f"mused {__version__}" in captured.out
    for cmd in (
        "login",
        "logout",
        "doctor",
        "usage",
        "wake",
        "update",
        "acp",
        "mcp",
        "threads",
        "send",
        "history",
        "memory",
        "tasks",
        "permissions",
        "files",
        "upload",
        "download",
        "config",
        "skills",
        "push-cwd",
    ):
        assert cmd in captured.out, f"missing command {cmd!r} in help output"

    rc_ver = main(["--version"])
    ver_out = capsys.readouterr().out
    assert rc_ver == 0
    assert __version__ in ver_out

    # Invalid arguments must exit 1 (never 2, which is reserved for AuthError).
    rc_bad = main(["--not-a-valid-flag"])
    _ = capsys.readouterr()
    assert rc_bad == 1


def test_usage_plain_text_has_no_tui_bars_and_json_mode_works(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sample = _sample_usage()
    formatted = format_usage_text(sample)
    _assert_plain_text(formatted)
    assert formatted == (
        "Plan:              Muse Free (FREE)\n"
        "Free plan:         10% used (SUFFICIENT) - resets in 6d 14h (Dec 28)\n"
        "Additional tokens: 0% used (31B tokens left)"
    )

    fake = _FakeMuseClient()
    _patch_client(monkeypatch, fake)

    # Plain-text CLI run
    assert main(["usage"]) == 0
    out_plain = capsys.readouterr().out
    _assert_plain_text(out_plain)
    assert "Plan:" in out_plain
    assert "10% used (SUFFICIENT)" in out_plain
    assert "Additional tokens:" in out_plain

    # --json BEFORE subcommand
    assert main(["--json", "usage"]) == 0
    out_before = capsys.readouterr().out
    parsed_before = json.loads(out_before)
    assert parsed_before["plan_name"] == "Muse Free"
    assert parsed_before["usage"]["percent_used"] == 10

    # --json AFTER subcommand
    assert main(["usage", "--json"]) == 0
    out_after = capsys.readouterr().out
    parsed_after = json.loads(out_after)
    assert parsed_after == parsed_before


def test_doctor_includes_usage_summary_and_survives_usage_failure(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # 1. Healthy auth + VM online + usage available -> exit 0 with 1-line usage summary
    fake_ok = _FakeMuseClient()
    _patch_client(monkeypatch, fake_ok)
    assert main(["doctor"]) == 0
    out_ok = capsys.readouterr().out
    _assert_plain_text(out_ok)
    assert "Muse Free" in out_ok
    assert "10% used" in out_ok
    assert "online" in out_ok.lower()

    # 2. Healthy auth + VM online + usage raises network error -> still exits 0!
    fake_soft = _FakeMuseClient()
    fake_soft.usage_error = RuntimeError("network timeout")
    _patch_client(monkeypatch, fake_soft)
    assert main(["doctor"]) == 0
    out_soft = capsys.readouterr().out
    _assert_plain_text(out_soft)
    assert "online" in out_soft.lower()
    assert "unavailable" in out_soft.lower()

    # Direct formatter unit check for soft-degradation
    formatted_soft = format_doctor_text(fake_soft.status(check_vm=True, include_usage=True))
    _assert_plain_text(formatted_soft)
    assert "network timeout" in formatted_soft

    # 3. Unauthenticated -> exit 2
    fake_unauth = _FakeMuseClient(
        status_payload={
            "ok": False,
            "authenticated": False,
            "auth_error": "cookies expired",
            "cookies_path": "/tmp/mused/cookies.txt",
            "vm_id": None,
            "vm_status": "unknown",
            "vm_error": None,
            "health": None,
            "identity": None,
            "thread_count": None,
            "usage": None,
        }
    )
    _patch_client(monkeypatch, fake_unauth)
    assert main(["doctor", "--json"]) == 2
    unauth_json = json.loads(capsys.readouterr().out)
    assert unauth_json["authenticated"] is False

    # 4. VM sleeping -> exit 5
    fake_sleep = _FakeMuseClient(
        status_payload={
            "ok": False,
            "authenticated": True,
            "auth_error": None,
            "cookies_path": "/tmp/mused/cookies.txt",
            "vm_id": "vm-123",
            "vm_status": "sleeping",
            "vm_error": "502 Bad Gateway",
            "health": None,
            "identity": None,
            "thread_count": None,
            "usage": _sample_usage(),
        }
    )
    _patch_client(monkeypatch, fake_sleep)
    assert main(["doctor"]) == 5
    sleep_out = capsys.readouterr().out
    _assert_plain_text(sleep_out)
    assert "sleeping" in sleep_out.lower()


def test_login_cdp_manual_and_headless_fallback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from mused.cli import main as cli_main

    # 1. Default CDP login with flags
    cdp_calls: list[dict[str, Any]] = []

    def _fake_cdp(**kwargs: Any) -> dict[str, Any]:
        cdp_calls.append(kwargs)
        return {
            "ok": True,
            "method": "cdp",
            "browser": "/usr/bin/chromium",
            "cookies_path": str(tmp_path / "cookies.txt"),
            "cookie_count": 3,
            "verified": kwargs.get("verify", True),
            "vm_id": "vm-cdp",
        }

    monkeypatch.setattr(cli_main, "login_via_cdp", _fake_cdp)
    assert main(["login", "--browser", "/usr/bin/chromium", "--timeout", "45", "--no-verify"]) == 0
    out = capsys.readouterr().out
    _assert_plain_text(out)
    assert "vm-cdp" in out
    assert cdp_calls[-1]["browser_path"] == "/usr/bin/chromium"
    assert cdp_calls[-1]["timeout"] == 45.0
    assert cdp_calls[-1]["verify"] is False

    # 2. Manual login via --from-file and --json
    cookie_file = tmp_path / "paste.txt"
    cookie_file.write_text("Cookie: hatch_sess=abc123\n", encoding="utf-8")
    manual_calls: list[tuple[str, bool]] = []

    def _fake_manual(raw: str, *, verify: bool = True, paths: Any = None) -> dict[str, Any]:
        manual_calls.append((raw, verify))
        return {
            "ok": True,
            "method": "manual",
            "cookies_path": str(tmp_path / "cookies.txt"),
            "cookie_count": 1,
            "verified": verify,
            "vm_id": "vm-man",
        }

    monkeypatch.setattr(cli_main, "login_manual", _fake_manual)
    assert main(["login", "--from-file", str(cookie_file), "--json"]) == 0
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["method"] == "manual"
    assert "hatch_sess=abc123" in manual_calls[-1][0]

    # 3. Headless fallback when non-interactive exits 2 with guidance
    def _headless_fail(**_kwargs: Any) -> dict[str, Any]:
        raise auth_mod.HeadlessEnvironmentError("No graphical display detected.")

    monkeypatch.setattr(cli_main, "login_via_cdp", _headless_fail)
    monkeypatch.setattr(sys, "stdin", io.StringIO(""))
    assert main(["login"]) == 2
    err = capsys.readouterr().err
    assert "--manual" in err

    # 4. Headless fallback when interactive TTY prompts and succeeds via manual paste
    class _FakeTTY(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr(sys, "stdin", _FakeTTY("Cookie: hatch_sess=tty-cookie\n"))
    assert main(["login"]) == 0
    tty_out = capsys.readouterr()
    _assert_plain_text(tty_out.out)
    assert "vm-man" in tty_out.out
    assert "hatch_sess=tty-cookie" in manual_calls[-1][0]

    # 5. Explicit --stdin
    monkeypatch.setattr(sys, "stdin", io.StringIO("hatch_sess=stdin-cookie\n"))
    assert main(["login", "--stdin", "--no-verify"]) == 0
    _ = capsys.readouterr()
    assert manual_calls[-1] == ("hatch_sess=stdin-cookie\n", False)


def test_all_subcommands_dispatch_and_support_json(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from mused.cli import main as cli_main

    fake = _FakeMuseClient()
    _patch_client(monkeypatch, fake)

    # Stub auth.logout, auth.login_manual, updater.run_update, skills, workspace
    monkeypatch.setattr(
        cli_main,
        "login_manual",
        lambda raw, *, verify=True, paths=None: {
            "ok": True,
            "method": "manual",
            "cookies_path": str(tmp_path / "cookies.txt"),
            "cookie_count": 1,
            "verified": verify,
            "vm_id": "vm-123",
        },
    )
    monkeypatch.setattr(
        cli_main,
        "logout",
        lambda paths=None: {
            "ok": True,
            "removed": True,
            "removed_backup": False,
            "cookies_path": str(tmp_path / "cookies.txt"),
        },
    )
    monkeypatch.setattr(
        updater_mod,
        "run_update",
        lambda **kwargs: {
            "current_version": __version__,
            "latest_version": "0.2.0",
            "tag": "v0.2.0",
            "channel": kwargs.get("channel") or "stable",
            "update_available": True,
            "install_method": "uv_tool",
            "install_path": "/tmp/uv/tools/mused",
            "release_url": "https://github.com/yodeput/mused/releases/tag/v0.2.0",
            "updated": False,
            "status": "checked",
            "command": None,
            "message": "Update available: 0.1.0 -> 0.2.0",
        },
    )

    skill_file = tmp_path / "skills" / "demo-skill" / "SKILL.md"
    skill_file.parent.mkdir(parents=True, exist_ok=True)
    skill_file.write_text("# Demo Skill\n", encoding="utf-8")
    monkeypatch.setattr(
        skills_mod,
        "discover_local_skills",
        lambda extra_dirs=None, env=None: {"demo-skill": skill_file},
    )
    monkeypatch.setattr(
        skills_mod,
        "sync_skills_to_vm",
        lambda gw, names=None, extra_dirs=None, env=None: {
            "ok": True,
            "synced": ["demo-skill"],
            "missing": [],
            "files_uploaded": 1,
            "bytes_uploaded": 13,
            "errors": [],
            "remote_root": "workspace/custom-skills",
        },
    )

    proj_dir = tmp_path / "my-proj"
    proj_dir.mkdir()
    (proj_dir / "app.py").write_text("print('hi')\n", encoding="utf-8")
    monkeypatch.setattr(
        workspace_mod,
        "push_cwd_to_vm",
        lambda gw, cwd, **kwargs: {
            "ok": True,
            "cwd": str(cwd),
            "slug": "my-proj-12345678",
            "remote_root": "workspace/projects/my-proj-12345678",
            "total_files": 1,
            "uploaded": ["app.py"],
            "deleted": [],
            "unchanged": 0,
            "bytes_uploaded": 12,
            "truncated": False,
            "errors": [],
            "repo_map": "- app.py (12 B)",
        },
    )

    local_upload = tmp_path / "hello.txt"
    local_upload.write_text("hello world\n", encoding="utf-8")

    commands: list[list[str]] = [
        ["logout"],
        ["wake"],
        ["update", "--check"],
        ["threads"],
        ["threads", "list", "--archived", "--limit", "5"],
        ["threads", "create", "Sprint Planning"],
        ["threads", "rename", "sess-1", "Renamed"],
        ["threads", "pin", "sess-1"],
        ["threads", "unpin", "sess-1"],
        ["threads", "archive", "sess-1"],
        ["threads", "unarchive", "sess-1"],
        ["threads", "delete", "sess-1"],
        ["send", "Hello Muse", "--thread", "sess-1", "--file", str(local_upload)],
        ["history", "sess-1", "--limit", "10"],
        ["memory", "search", "plain text", "--limit", "5"],
        ["memory", "get", "memory/prefs.md", "--start-line", "1", "--end-line", "10"],
        ["tasks"],
        ["tasks", "list"],
        ["tasks", "runs", "job-1", "--limit", "5"],
        ["tasks", "delete", "job-1"],
        ["permissions"],
        ["permissions", "list"],
        ["permissions", "approvals"],
        ["permissions", "approvals", "--history"],
        ["permissions", "approve", "apr-1", "allow_once", "--scope", "session"],
        ["permissions", "revoke", "--domain", "api.github.com"],
        ["permissions", "reset"],
        ["files"],
        ["files", "workspace/src"],
        ["upload", str(local_upload), "--remote", "workspace/hello.txt"],
        ["download", "workspace/hello.txt", str(tmp_path / "dl.txt")],
        ["config"],
        ["config", "--model", "muse-pro", "--thought-level", "high"],
        ["skills"],
        ["skills", "list"],
        ["skills", "sync", "demo-skill"],
        ["push-cwd", str(proj_dir), "--force"],
    ]

    for argv in commands:
        # Plain text mode
        rc = main(argv)
        out = capsys.readouterr().out
        assert rc == 0, f"plain command failed: {argv}"
        assert out.strip(), f"empty plain output for: {argv}"
        _assert_plain_text(out)

        # --json after command
        rc_json_after = main([*argv, "--json"])
        out_after = capsys.readouterr().out
        assert rc_json_after == 0, f"--json after failed: {argv}"
        parsed_after = json.loads(out_after)

        # --json before command
        rc_json_before = main(["--json", *argv])
        out_before = capsys.readouterr().out
        assert rc_json_before == 0, f"--json before failed: {argv}"
        parsed_before = json.loads(out_before)
        assert parsed_before == parsed_after

    # Also verify login --manual via stdin
    monkeypatch.setattr(sys, "stdin", io.StringIO("hatch_sess=manual-token\n"))
    assert main(["login", "--manual", "--json"]) == 0
    login_json = json.loads(capsys.readouterr().out)
    assert login_json["ok"] is True

    # Conflicting update channel flags and missing required arguments must return exit 1
    assert main(["update", "--canary", "--stable"]) == 1
    assert main(["memory"]) == 1
    assert main(["send"]) == 1
    assert main(["permissions", "revoke"]) == 1
    assert main(["threads", "--help"]) == 0
    _ = capsys.readouterr()


def test_exit_codes_for_auth_and_vm_unavailable(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = _FakeMuseClient()
    _patch_client(monkeypatch, fake)

    fake.usage_error = AuthError("session expired")
    assert main(["usage"]) == 2
    assert "session expired" in capsys.readouterr().err

    fake.threads_error = VMUnavailableError(502, "VM sleeping")
    assert main(["--no-wake", "threads"]) == 5
    assert fake.auto_wake is False
    assert "sleeping" in capsys.readouterr().err.lower()

    fake.threads_error = GatewayError(500, "internal error")
    assert main(["threads", "--json"]) == 1
    err_json = json.loads(capsys.readouterr().out)
    assert err_json["ok"] is False


def test_mcp_and_acp_lazy_imports_and_flags(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    mcp_calls: list[dict[str, Any]] = []
    acp_calls: list[dict[str, Any]] = []

    fake_mcp_pkg = types.ModuleType("mused.mcp")
    fake_mcp_server = types.ModuleType("mused.mcp.server")

    def _serve_mcp(**kwargs: Any) -> None:
        mcp_calls.append(kwargs)

    fake_mcp_server.serve_mcp = _serve_mcp  # type: ignore[attr-defined]
    fake_mcp_pkg.server = fake_mcp_server  # type: ignore[attr-defined]

    fake_acp_pkg = types.ModuleType("mused.acp")
    fake_acp_agent = types.ModuleType("mused.acp.agent")

    def _run_acp_stdio(verbose: bool = False) -> None:
        acp_calls.append(
            {
                "verbose": verbose,
                "env_mode": os.environ.get("MUSED_DEFAULT_MODE"),
            }
        )

    fake_acp_agent.run_acp_stdio = _run_acp_stdio  # type: ignore[attr-defined]
    fake_acp_pkg.agent = fake_acp_agent  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "mused.mcp", fake_mcp_pkg)
    monkeypatch.setitem(sys.modules, "mused.mcp.server", fake_mcp_server)
    monkeypatch.setitem(sys.modules, "mused.acp", fake_acp_pkg)
    monkeypatch.setitem(sys.modules, "mused.acp.agent", fake_acp_agent)

    rc_mcp = main(
        [
            "mcp",
            "--transport",
            "streamable-http",
            "--host",
            "0.0.0.0",
            "--port",
            "9123",
            "--token",
            "secret-tok",
            "--allow-unauthenticated",
            "--enable-raw",
            "--verbose",
            "--no-wake",
        ]
    )
    assert rc_mcp == 0
    assert capsys.readouterr().out == ""
    assert mcp_calls == [
        {
            "transport": "streamable-http",
            "host": "0.0.0.0",
            "port": 9123,
            "token": "secret-tok",
            "allow_unauthenticated": True,
            "enable_raw": True,
            "verbose": True,
            "auto_wake": False,
            "allow_any_path": False,
        }
    ]

    rc_mcp_default = main(["mcp"])
    assert rc_mcp_default == 0
    assert capsys.readouterr().out == ""
    assert mcp_calls[-1] == {
        "transport": "stdio",
        "host": "127.0.0.1",
        "port": 8765,
        "token": None,
        "allow_unauthenticated": False,
        "enable_raw": None,
        "verbose": False,
        "auto_wake": True,
        "allow_any_path": False,
    }

    rc_acp = main(["acp", "--mode", "full_auto", "--verbose"])
    assert rc_acp == 0
    assert capsys.readouterr().out == ""
    assert acp_calls == [{"verbose": True, "env_mode": "full_auto"}]

    # `mused acp --login` delegates cleanly to `_cmd_login` (ACP terminal auth).
    login_calls: list[dict[str, Any]] = []

    def _fake_login_cdp(**kwargs: Any) -> dict[str, Any]:
        login_calls.append(dict(kwargs))
        return {
            "ok": True,
            "method": "cdp",
            "vm_id": "vm-acp-login",
            "cookies_path": "/tmp/cookies.txt",
            "cookie_count": 3,
            "verified": True,
        }

    monkeypatch.setattr(cli_main, "login_via_cdp", _fake_login_cdp)
    rc_acp_login = main(["acp", "--login"])
    assert rc_acp_login == 0
    out_login = capsys.readouterr().out
    assert "vm-acp-login" in out_login
    assert len(login_calls) == 1
    # Must NOT have invoked run_acp_stdio again.
    assert len(acp_calls) == 1


def test_no_passive_update_network_call_on_cli_commands(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def _forbid(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("passive update check must never run on non-update commands")

    monkeypatch.setattr(updater_mod, "check_for_update", _forbid)
    monkeypatch.setattr(updater_mod, "run_update", _forbid)

    fake = _FakeMuseClient()
    _patch_client(monkeypatch, fake)

    # Clear any server modules already imported during pytest collection so we
    # verify that non-server CLI commands never import them lazily.
    monkeypatch.delitem(sys.modules, "mused.mcp.server", raising=False)
    monkeypatch.delitem(sys.modules, "mused.acp.agent", raising=False)

    for argv in ([], ["doctor"], ["usage"], ["threads"]):
        assert main(argv) == 0
        _ = capsys.readouterr()

    # Non-server CLI commands must never eagerly import server packages.
    assert "mused.mcp.server" not in sys.modules
    assert "mused.acp.agent" not in sys.modules


def test_python_m_mused_entrypoint() -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "mused"],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert proc.returncode == 0
    assert f"mused {__version__}" in proc.stdout
    _assert_plain_text(proc.stdout)
