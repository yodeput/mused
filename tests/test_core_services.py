"""Tests for projects, skills, workspace sync, patches, and unified MuseClient."""

from __future__ import annotations

import base64
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest

if TYPE_CHECKING:
    from typing_extensions import Self

from mused.core.auth import save_cookies_jar
from mused.core.client import MuseClient, redact_sensitive
from mused.core.config import MusedPaths
from mused.core.gateway import GatewayError, VMUnavailableError
from mused.core.projects import ProjectRegistry
from mused.core.skills import discover_local_skills, load_local_skill_text, sync_skills_to_vm
from mused.core.workspace import (
    WorkspaceStateStore,
    apply_local_patch,
    build_repo_map,
    detect_mentioned_files,
    is_patch_filename,
    is_syncable_project_dir,
    looks_like_unified_diff,
    parse_unified_diff_paths,
    project_slug,
    pull_and_apply_patch,
    push_cwd_to_vm,
    scan_workspace_files,
    sync_workspace_to_vm,
)


class FakeGateway:
    """In-memory programmable Muse gateway double for unit tests."""

    def __init__(self, cookies: str = "", vm_id: str | None = None, **_kwargs: Any) -> None:
        self.cookies = cookies
        self.vm_id = vm_id or "vm-fake-01"
        self.calls: list[dict[str, Any]] = []
        self.files: dict[str, bytes] = {}
        self.responses: dict[str, Any] = {}
        self.closed = False

    def is_alive(self) -> bool:
        return not self.closed

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        self.closed = True

    def open_stream(
        self,
        method: str,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 15.0,
    ) -> int:
        self.calls.append(
            {
                "kind": "open_stream",
                "method": method,
                "path_params": dict(path_params) if path_params else None,
                "body": body,
                "query": dict(query) if query else None,
                "timeout": timeout,
            }
        )
        handler = self.responses.get(method)
        if callable(handler):
            handler(path_params=path_params, body=body, query=query)
        return len(self.calls)

    def call_json(
        self,
        method: str,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> Any:
        self.calls.append(
            {
                "kind": "call_json",
                "method": method,
                "path_params": dict(path_params) if path_params else None,
                "body": body,
                "query": dict(query) if query else None,
                "timeout": timeout,
            }
        )
        if method == "fs.write" and isinstance(body, dict):
            path = str(body["path"])
            chunk = base64.b64decode(body.get("data_base64") or "")
            if body.get("append"):
                self.files[path] = self.files.get(path, b"") + chunk
            else:
                self.files[path] = chunk
            return {"ok": True, "path": path, "bytes": len(self.files[path])}

        if method == "fs.delete" and isinstance(body, dict):
            path = str(body["path"])
            if path in self.files:
                del self.files[path]
                return {"ok": True, "deleted": path}
            raise GatewayError(404, f"not found: {path}")

        handler = self.responses.get(method)
        if callable(handler):
            return handler(path_params=path_params, body=body, query=query)
        if handler is not None:
            return handler
        return {"ok": True}

    def download_raw(
        self,
        rel_path: str,
        dest_path: str | Path | None = None,
        timeout: float = 120.0,
        max_bytes: int | None = None,
    ) -> bytes | int:
        self.calls.append(
            {
                "kind": "download_raw",
                "rel_path": rel_path,
                "dest_path": str(dest_path) if dest_path is not None else None,
                "timeout": timeout,
                "max_bytes": max_bytes,
            }
        )
        cleaned = rel_path.strip().removeprefix("sandbox://").lstrip("/")
        if cleaned not in self.files:
            raise GatewayError(404, f"missing remote file: {cleaned}")
        data = self.files[cleaned]
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError(f"remote file exceeds max_bytes ({max_bytes})")
        if dest_path is not None:
            out = Path(dest_path)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(data)
            return len(data)
        return data


# ---------------------------------------------------------------------------
# ProjectRegistry
# ---------------------------------------------------------------------------


def test_project_registry_binds_resolves_parent_dir_and_unbinds(tmp_path: Path) -> None:
    reg_path = tmp_path / "projects.json"
    registry = ProjectRegistry(reg_path)

    repo_root = tmp_path / "work" / "alpha"
    nested = repo_root / "src" / "pkg"
    nested.mkdir(parents=True)
    sibling = tmp_path / "work" / "beta"
    sibling.mkdir(parents=True)

    entry = registry.bind(repo_root, "sess-alpha-1", title="Alpha Project")
    assert entry["session_id"] == "sess-alpha-1"
    assert entry["title"] == "Alpha Project"
    assert Path(entry["path"]) == repo_root.resolve()

    # Exact and nested resolution walk up to closest bound parent
    assert registry.resolve(repo_root) == "sess-alpha-1"
    assert registry.resolve(nested) == "sess-alpha-1"
    found = registry.entry_for(nested)
    assert found is not None
    assert found["session_id"] == "sess-alpha-1"
    assert registry.entry_for(nested, exact=True) is None
    assert registry.resolve(sibling) is None

    # Child binding takes precedence over parent binding
    registry.bind(nested, "sess-nested-2", title="Nested Subpkg")
    assert registry.resolve(nested) == "sess-nested-2"
    assert registry.resolve(repo_root) == "sess-alpha-1"
    assert len(registry.list()) == 2

    # Unbind by directory
    assert registry.unbind(nested) is True
    assert registry.unbind(nested) is False
    assert registry.resolve(nested) == "sess-alpha-1"

    # Unbind by session_id removes all bindings for that session
    registry.bind(sibling, "sess-alpha-1", title="Sibling Sharing Session")
    removed = registry.unbind_by_session("sess-alpha-1")
    assert len(removed) == 2
    assert registry.list() == []
    assert registry.resolve(repo_root) is None


# ---------------------------------------------------------------------------
# Skills
# ---------------------------------------------------------------------------


def test_skills_discovery_loading_and_sync_to_vm(tmp_path: Path) -> None:
    skills_dir = tmp_path / "my-skills"
    alpha_dir = skills_dir / "code-review"
    alpha_dir.mkdir(parents=True)
    (alpha_dir / "SKILL.md").write_text("# Code Review\nCheck edge cases.\n", encoding="utf-8")
    (alpha_dir / "checklist.txt").write_text("- tests\n- types\n", encoding="utf-8")
    (alpha_dir / "__pycache__").mkdir()
    (alpha_dir / "__pycache__" / "junk.pyc").write_bytes(b"\x00\x01")

    beta_dir = skills_dir / "deploy"
    beta_dir.mkdir(parents=True)
    (beta_dir / "SKILL.md").write_text("# Deploy\nVerify before shipping.\n", encoding="utf-8")

    env = {"MUSED_SKILLS_DIRS": str(skills_dir)}
    discovered = discover_local_skills(env=env)
    assert set(discovered) == {"code-review", "deploy"}
    assert discovered["code-review"] == (alpha_dir / "SKILL.md").resolve()

    text = load_local_skill_text("code-review", env=env)
    assert text is not None and "Check edge cases." in text
    assert load_local_skill_text("nonexistent-skill", env=env) is None

    gw = FakeGateway()
    result = sync_skills_to_vm(gw, names=["code-review", "missing-one"], env=env)
    assert result["ok"] is True
    assert result["synced"] == ["code-review"]
    assert result["missing"] == ["missing-one"]
    assert "workspace/custom-skills/code-review/SKILL.md" in gw.files
    assert "workspace/custom-skills/code-review/checklist.txt" in gw.files
    assert not any("__pycache__" in k for k in gw.files)


# ---------------------------------------------------------------------------
# Workspace scan, repo map, delta sync, and patches
# ---------------------------------------------------------------------------


def test_scan_workspace_respects_gitignore_without_secret_denylist(tmp_path: Path) -> None:
    project = tmp_path / "proj"
    project.mkdir()

    # Create files that MUST NOT be blocked by any filename secret denylist
    (project / ".env").write_text("API_URL=http://localhost:8000\n", encoding="utf-8")
    (project / "cert.pem").write_text("PUBLIC-CERT-DATA\n", encoding="utf-8")
    (project / "app.key").write_text("LOCAL-DEV-KEY\n", encoding="utf-8")
    (project / ".runs").mkdir()
    (project / ".runs" / "data.json").write_text('{"run": 1}\n', encoding="utf-8")

    # Normal source file and ignored file
    (project / "src").mkdir()
    (project / "src" / "app.py").write_text("print('hello')\n", encoding="utf-8")
    (project / "ignored.log").write_text("noisy log\n", encoding="utf-8")
    (project / "nested").mkdir()
    (project / "nested" / "debug.log").write_text("also ignored\n", encoding="utf-8")
    (project / ".gitignore").write_text("*.log\n", encoding="utf-8")

    # Standard VCS/cache/build dirs must be skipped
    (project / ".venv" / "lib").mkdir(parents=True)
    (project / ".venv" / "lib" / "site.py").write_text("x = 1\n", encoding="utf-8")
    (project / "node_modules" / "pkg").mkdir(parents=True)
    (project / "node_modules" / "pkg" / "index.js").write_text("module.exports = {}\n", encoding="utf-8")
    (project / "__pycache__").mkdir()
    (project / "__pycache__" / "app.cpython-312.pyc").write_bytes(b"pyc")

    # 1. Non-git directory fallback .gitignore parsing
    scanned = scan_workspace_files(project)
    assert "src/app.py" in scanned
    assert ".env" in scanned
    assert "cert.pem" in scanned
    assert "app.key" in scanned
    assert ".runs/data.json" in scanned
    assert "ignored.log" not in scanned
    assert "nested/debug.log" not in scanned
    assert not any(p.startswith((".venv/", "node_modules/", "__pycache__/")) for p in scanned)

    # 2. Inside a real git repo (exercises `git check-ignore`), .env and .runs/data.json are STILL included
    # unless explicitly listed in .gitignore
    subprocess.run(["git", "init"], cwd=str(project), check=True, capture_output=True)
    scanned_git = scan_workspace_files(project)
    assert "src/app.py" in scanned_git
    assert ".env" in scanned_git
    assert ".runs/data.json" in scanned_git
    assert "ignored.log" not in scanned_git
    assert "nested/debug.log" not in scanned_git
    assert not any(p.startswith(".git/") for p in scanned_git)

    # 3. When the user explicitly adds `.env` to `.gitignore`, it IS skipped via `.gitignore`
    (project / ".gitignore").write_text("*.log\n.env\n", encoding="utf-8")
    scanned_after = scan_workspace_files(project)
    assert ".env" not in scanned_after
    assert ".runs/data.json" in scanned_after


def test_workspace_helpers_repo_map_and_mentioned_files(tmp_path: Path) -> None:
    proj = tmp_path / "demo-app"
    (proj / "src").mkdir(parents=True)
    (proj / "src" / "main.py").write_text("def main():\n    return 0\n", encoding="utf-8")
    (proj / "README.md").write_text("# Demo\n", encoding="utf-8")

    assert is_syncable_project_dir(proj) is True
    assert is_syncable_project_dir(Path("/")) is False
    assert is_syncable_project_dir(tmp_path / "does-not-exist") is False

    slug = project_slug(proj)
    assert slug.startswith("demo-app-")
    assert slug == project_slug(proj)

    files = scan_workspace_files(proj)
    repo_map = build_repo_map(files)
    assert "src/main.py" in repo_map
    assert "README.md" in repo_map

    mentioned = detect_mentioned_files(
        "Please update `src/main.py:2` and check README.md for typos.",
        files,
    )
    assert mentioned == ["src/main.py", "README.md"]


def test_workspace_delta_sync_zero_bytes_when_unchanged_and_deletes_removed(tmp_path: Path) -> None:
    proj = tmp_path / "sync-proj"
    (proj / "src").mkdir(parents=True)
    file_a = proj / "src" / "a.py"
    file_b = proj / "src" / "b.py"
    file_a.write_text("a = 1\n", encoding="utf-8", newline="\n")
    file_b.write_text("b = 2\n", encoding="utf-8", newline="\n")

    store = WorkspaceStateStore(tmp_path / "workspaces.json")
    gw = FakeGateway()

    # Initial sync uploads both files
    first = sync_workspace_to_vm(gw, proj, store=store)
    assert first["ok"] is True
    assert sorted(first["uploaded"]) == ["src/a.py", "src/b.py"]
    assert first["deleted"] == []
    assert first["bytes_uploaded"] == len(b"a = 1\n") + len(b"b = 2\n")

    remote_root = first["remote_root"]
    assert gw.files[f"{remote_root}/src/a.py"] == b"a = 1\n"
    assert gw.files[f"{remote_root}/src/b.py"] == b"b = 2\n"

    # Second sync with no changes uploads 0 bytes and makes 0 fs.write/fs.delete calls
    calls_before = len(gw.calls)
    second = sync_workspace_to_vm(gw, proj, store=store)
    assert second["uploaded"] == []
    assert second["deleted"] == []
    assert second["bytes_uploaded"] == 0
    assert second["unchanged"] == 2
    assert len(gw.calls) == calls_before

    # Modify a.py and delete b.py -> uploads only a.py and deletes b.py remotely
    file_a.write_text("a = 100\n", encoding="utf-8", newline="\n")
    file_b.unlink()
    third = sync_workspace_to_vm(gw, proj, store=store)
    assert third["uploaded"] == ["src/a.py"]
    assert third["deleted"] == ["src/b.py"]
    assert third["bytes_uploaded"] == len(b"a = 100\n")
    assert gw.files[f"{remote_root}/src/a.py"] == b"a = 100\n"
    assert f"{remote_root}/src/b.py" not in gw.files

    # push_cwd_to_vm wraps sync and includes repo_map
    pushed = push_cwd_to_vm(gw, proj, store=store)
    assert pushed["ok"] is True
    assert "src/a.py" in pushed["repo_map"]


def test_apply_local_patch_validates_with_git_apply_check(tmp_path: Path) -> None:
    repo = tmp_path / "patch-repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=str(repo), check=True, capture_output=True)
    target = repo / "hello.txt"
    target.write_text("line 1\nline 2\nline 3\n", encoding="utf-8", newline="\n")

    assert is_patch_filename("fix.patch") is True
    assert is_patch_filename("changes.DIFF") is True
    assert is_patch_filename("notes.txt") is False

    valid_diff = (
        "diff --git a/hello.txt b/hello.txt\n"
        "--- a/hello.txt\n"
        "+++ b/hello.txt\n"
        "@@ -1,3 +1,3 @@\n"
        " line 1\n"
        "-line 2\n"
        "+line 2 updated\n"
        " line 3\n"
    )
    assert looks_like_unified_diff(valid_diff) is True
    assert parse_unified_diff_paths(valid_diff) == ["hello.txt"]

    # Check-only does not mutate disk
    check_res = apply_local_patch(repo, valid_diff, check_only=True)
    assert check_res["ok"] is True
    assert check_res["checked"] is True
    assert check_res["applied"] is False
    assert check_res["files"] == ["hello.txt"]
    assert target.read_text(encoding="utf-8") == "line 1\nline 2\nline 3\n"

    # Bad/conflicting patch fails git apply --check and leaves file untouched
    bad_diff = (
        "diff --git a/hello.txt b/hello.txt\n"
        "--- a/hello.txt\n"
        "+++ b/hello.txt\n"
        "@@ -1,3 +1,3 @@\n"
        " line 1\n"
        "-DOES NOT MATCH\n"
        "+something else\n"
        " line 3\n"
    )
    bad_res = apply_local_patch(repo, bad_diff)
    assert bad_res["ok"] is False
    assert bad_res["applied"] is False
    assert target.read_text(encoding="utf-8") == "line 1\nline 2\nline 3\n"

    # Traversal patch is rejected before touching git
    escape_diff = (
        "diff --git a/../outside.txt b/../outside.txt\n"
        "--- a/../outside.txt\n"
        "+++ b/../outside.txt\n"
        "@@ -1 +1 @@\n"
        "-old\n"
        "+new\n"
    )
    escape_res = apply_local_patch(repo, escape_diff)
    assert escape_res["ok"] is False
    assert escape_res["applied"] is False

    # Valid patch applies cleanly via pull_and_apply_patch as well
    gw = FakeGateway()
    gw.files["workspace/fix.patch"] = valid_diff.encode("utf-8")
    pulled = pull_and_apply_patch(gw, "workspace/fix.patch", repo, download_dir=tmp_path / "dl")
    assert pulled["ok"] is True
    assert pulled["applied"] is True
    assert target.read_text(encoding="utf-8") == "line 1\nline 2 updated\nline 3\n"


def test_apply_local_patch_long_or_null_non_diff_and_multi_file_deletions(tmp_path: Path) -> None:
    repo = tmp_path / "multi-patch-repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=str(repo), check=True, capture_output=True)
    file_a = repo / "a.txt"
    file_b = repo / "b.txt"
    outside = tmp_path / "outside.txt"
    file_a.write_text("alpha\n", encoding="utf-8")
    file_b.write_text("remove me\n", encoding="utf-8")
    outside.write_text("keep outside\n", encoding="utf-8")

    # Long (>300 chars) non-diff prose and NUL-containing strings must not raise OSError/ValueError
    long_prose = "not a patch " * 35
    assert len(long_prose) > 300
    long_res = apply_local_patch(repo, long_prose)
    assert long_res["ok"] is False
    assert long_res["applied"] is False
    assert long_res["error"] == "input is not a valid unified diff"

    nul_res = apply_local_patch(repo, "bad\x00input")
    assert nul_res["ok"] is False
    assert nul_res["applied"] is False
    assert nul_res["error"] == "input is not a valid unified diff"

    # Multi-file patch modifying a.txt and deleting b.txt captures both paths
    multi_delete_diff = (
        "--- a/a.txt\n"
        "+++ b/a.txt\n"
        "@@ -1 +1 @@\n"
        "-alpha\n"
        "+alpha updated\n"
        "--- a/b.txt\n"
        "+++ /dev/null\n"
        "@@ -1 +0,0 @@\n"
        "-remove me\n"
    )
    assert parse_unified_diff_paths(multi_delete_diff) == ["a.txt", "b.txt"]
    check_multi = apply_local_patch(repo, multi_delete_diff, check_only=True)
    assert check_multi["ok"] is True
    assert check_multi["checked"] is True
    assert check_multi["applied"] is False
    assert check_multi["files"] == ["a.txt", "b.txt"]

    # Crafted multi-file patch pairing an inside file with an outside deletion is rejected
    crafted_escape_diff = (
        "--- a/a.txt\n"
        "+++ b/a.txt\n"
        "@@ -1 +1 @@\n"
        "-alpha\n"
        "+alpha hijacked\n"
        "--- a/../outside.txt\n"
        "+++ /dev/null\n"
        "@@ -1 +0,0 @@\n"
        "-keep outside\n"
    )
    assert "../outside.txt" in parse_unified_diff_paths(crafted_escape_diff)
    crafted_res = apply_local_patch(repo, crafted_escape_diff)
    assert crafted_res["ok"] is False
    assert crafted_res["applied"] is False
    assert "traversal" in crafted_res["error"]
    assert file_a.read_text(encoding="utf-8") == "alpha\n"
    assert outside.read_text(encoding="utf-8") == "keep outside\n"

    # Applying the legitimate multi-file modification + deletion succeeds
    applied_multi = apply_local_patch(repo, multi_delete_diff)
    assert applied_multi["ok"] is True
    assert applied_multi["applied"] is True
    assert applied_multi["files"] == ["a.txt", "b.txt"]
    assert file_a.read_text(encoding="utf-8") == "alpha updated\n"
    assert not file_b.exists()


# ---------------------------------------------------------------------------
# Unified MuseClient
# ---------------------------------------------------------------------------


def _make_client(mused_paths: MusedPaths, fake_gw: FakeGateway) -> MuseClient:
    save_cookies_jar([{"name": "hatch_sess", "value": "test-cookie-val"}], mused_paths.cookies_file)
    return MuseClient(paths=mused_paths, gateway_factory=lambda *a, **kw: fake_gw)


def test_muse_client_crud_memory_tasks_permissions_and_raw_redaction(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    gw = FakeGateway()
    gw.responses.update(
        {
            "sessions.list": {
                "sessions": [
                    {"session_id": "s1", "title": "Active", "archived": False},
                    {"session_id": "s2", "title": "Old", "archived": True},
                ]
            },
            "sessions.get": {"session_id": "s1", "title": "Active"},
            "session.start": {"session": {"session_id": "s-new", "title": "New Thread"}},
            "session.rename": {"ok": True},
            "session.archive": {"ok": True},
            "session.unarchive": {"ok": True},
            "session.pin": {"ok": True},
            "session.unpin": {"ok": True},
            "session.delete": {"ok": True},
            "chat.history": {"events": [{"seq": 1, "event_name": "message.user"}]},
            "feed.list": {"items": [{"id": "f1", "title": "Goal"}]},
            "memory.search": {"results": [{"path": "MEMORY.md", "snippet": "likes python"}]},
            "memory.get": {"path": "MEMORY.md", "content": "User likes Python."},
            "tasks.list": {"tasks": [{"job_id": "job-1", "name": "Daily digest"}]},
            "tasks.runs": {"runs": [{"run_id": "r-1", "job_id": "job-1", "status": "ok"}]},
            "tasks.delete": {"deleted": True},
            "egress.permissions": {"rules": [{"id": "rule-1", "domain": "api.github.com"}]},
            "egress.approvals": {"approvals": [{"id": "appr-1", "domain": "example.com"}]},
            "egress.approval.decide": {"ok": True, "decision": "allow_once"},
            "egress.permissions.revoke": {"ok": True},
            "egress.permissions.reset": {"ok": True},
            "fs.list": {"entries": [{"name": "notes.md", "is_dir": False}]},
            "model.get": {"model": "muse-pro", "thought_level": "medium"},
            "config.get": {"theme": "dark"},
            "model.set": {"model": "muse-pro", "thought_level": "high"},
            "config.update": {"theme": "light"},
            "identity": {
                "user": "alex",
                "access_token": "tok-super-secret",
                "nested": {
                    "cookie": "hatch_sess=abc",
                    "client_secret": "s3cr3t",
                    "password": "hunter2",
                    "Authorization": "Bearer xyz",
                    "max_tokens": 4096,
                },
                "items": [{"api_key": "k-123", "label": "visible"}],
            },
        }
    )

    with _make_client(mused_paths, gw) as client:
        # Threads CRUD + route quirks
        active = client.threads()
        assert [t["session_id"] for t in active] == ["s1"]
        all_threads = client.threads(include_archived=True)
        assert [t["session_id"] for t in all_threads] == ["s1", "s2"]

        detail = client.thread_get("s1")
        assert detail["session_id"] == "s1"

        created = client.thread_create("New Thread")
        assert created["session_id"] == "s-new"
        client.thread_rename("s-new", "Renamed")
        client.thread_archive("s-new", archived=True)
        client.thread_archive("s-new", archived=False)
        client.thread_pin("s-new", pinned=True)
        client.thread_pin("s-new", pinned=False)
        client.thread_delete("s-new")

        # Verify Muse route payload quirks verbatim
        by_method = {c["method"]: c for c in gw.calls if c["kind"] == "call_json"}
        assert by_method["sessions.get"]["path_params"] == {"id": "s1"}
        assert by_method["session.start"]["body"] == {
            "method": "/api/session/start",
            "params": {"origin": "fresh", "lifecycle": "persistent", "title": "New Thread"},
        }
        assert by_method["session.rename"]["body"] == {"session_id": "s-new", "title": "Renamed"}
        assert by_method["session.archive"]["body"] == {
            "method": "/api/session/archive",
            "session_id": "s-new",
        }
        assert by_method["session.unarchive"]["body"] == {
            "method": "/api/session/unarchive",
            "session_id": "s-new",
        }
        assert by_method["session.pin"]["body"] == {
            "method": "/api/session/pin",
            "session_id": "s-new",
        }
        assert by_method["session.unpin"]["body"] == {
            "method": "/api/session/unpin",
            "session_id": "s-new",
        }
        assert by_method["session.delete"]["body"] == {
            "method": "/api/session/delete",
            "session_id": "s-new",
        }

        # History & Feed
        hist = client.history(session_id="s1", limit=15)
        assert len(hist) == 1
        assert [c for c in gw.calls if c.get("method") == "chat.history"][-1]["query"] == {
            "limit": 15,
            "session_id": "s1",
        }
        assert client.feed()["items"][0]["id"] == "f1"

        # Memory
        assert client.memory_search("python", limit=5)["results"][0]["path"] == "MEMORY.md"
        assert [c for c in gw.calls if c.get("method") == "memory.search"][-1]["body"] == {
            "query": "python",
            "limit": 5,
        }
        assert client.memory_get("MEMORY.md")["content"] == "User likes Python."
        assert [c for c in gw.calls if c.get("method") == "memory.get"][-1]["body"] == {
            "path": "MEMORY.md"
        }

        # Tasks
        assert client.tasks_list()["tasks"][0]["job_id"] == "job-1"
        assert client.tasks_runs(job_id="job-1", limit=5)["runs"][0]["run_id"] == "r-1"
        assert client.tasks_delete("job-1")["deleted"] is True
        del_call = [c for c in gw.calls if c.get("method") == "tasks.delete"][-1]
        assert del_call["path_params"] == {"job_id": "job-1"}
        assert del_call["body"] is None

        # Sentinel egress permissions & approvals
        assert client.permissions_list()["rules"][0]["id"] == "rule-1"
        assert client.approvals_list()["approvals"][0]["id"] == "appr-1"
        assert client.approval_decide("appr-1", "allow_once")["decision"] == "allow_once"
        decide_call = [c for c in gw.calls if c.get("method") == "egress.approval.decide"][-1]
        assert decide_call["path_params"] == {"approval_id": "appr-1"}
        assert decide_call["body"] == {"decision": "allow_once"}
        assert client.permissions_revoke(rule_id="rule-1")["ok"] is True
        assert client.permissions_reset()["ok"] is True

        # Files, upload, download
        assert client.files_list("workspace")["entries"][0]["name"] == "notes.md"
        assert [c for c in gw.calls if c.get("method") == "fs.list"][-1]["body"] == {
            "path": "workspace"
        }
        local_src = tmp_path / "sample.txt"
        local_src.write_text("hello muse", encoding="utf-8")
        up = client.upload(local_src, remote_path="workspace/sample.txt")
        assert up["remote_path"] == "workspace/sample.txt"
        dl = client.download("workspace/sample.txt", dest_path=tmp_path / "downloaded.txt")
        assert dl["ok"] is True
        assert Path(dl["local_path"]).read_text(encoding="utf-8") == "hello muse"

        # Config get / set
        cfg_got = client.config_get()
        assert cfg_got["model"]["model"] == "muse-pro"
        assert cfg_got["config"]["theme"] == "dark"
        cfg_set = client.config_set(thought_level="high", config_patch={"theme": "light"})
        assert cfg_set["ok"] is True

        # Raw route with recursive credential-key redaction
        raw_res = client.raw("identity")
        assert raw_res["user"] == "alex"
        assert raw_res["access_token"] == "[REDACTED]"
        assert raw_res["nested"]["cookie"] == "[REDACTED]"
        assert raw_res["nested"]["client_secret"] == "[REDACTED]"
        assert raw_res["nested"]["password"] == "[REDACTED]"
        assert raw_res["nested"]["Authorization"] == "[REDACTED]"
        assert raw_res["nested"]["max_tokens"] == 4096
        assert raw_res["items"][0]["api_key"] == "[REDACTED]"
        assert raw_res["items"][0]["label"] == "visible"

        with pytest.raises(ValueError, match="Unknown Muse route"):
            client.raw("does.not.exist")

        # Project helpers
        proj_dir = tmp_path / "bound-project"
        proj_dir.mkdir()
        init_res = client.project_init(proj_dir, title="Bound")
        assert init_res["created"] is True
        assert init_res["session_id"] == "s-new"
        resolved = client.project_resolve(proj_dir)
        assert resolved["found"] is True
        assert resolved["session_id"] == "s-new"
        assert len(client.project_list()) == 1

    assert gw.closed is True
    assert redact_sensitive({"secret": "x", "accessToken": "y", "maxTokens": 100, "count": 2}) == {
        "secret": "[REDACTED]",
        "accessToken": "[REDACTED]",
        "maxTokens": 100,
        "count": 2,
    }


def test_muse_client_send_uploads_auto_downloads_and_timeout_returns_still_running(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    gw = FakeGateway()
    gw.files["workspace/out/chart.png"] = b"\x89PNG\r\n\x1a\nchart"

    poll_state = {"count": 0}

    def history_handler(**_kwargs: Any) -> dict[str, Any]:
        poll_state["count"] += 1
        # Call 1: baseline before send
        if poll_state["count"] == 1:
            return {"events": [{"seq": 10, "event_name": "message.user"}]}
        # Call 2: still running with interim commentary
        if poll_state["count"] == 2:
            return {
                "events": [
                    {"seq": 10, "event_name": "message.user"},
                    {
                        "seq": 11,
                        "event_name": "message.assistant",
                        "payload": {
                            "display_text": "Generating chart...",
                            "metadata": {"message_kind": "commentary"},
                        },
                    },
                ]
            }
        # Call 3+: completed turn with downloadable image resource
        return {
            "events": [
                {"seq": 10, "event_name": "message.user"},
                {
                    "seq": 12,
                    "event_name": "message.assistant",
                    "payload": {
                        "display_text": "Here is your chart.",
                        "display_text_ready": True,
                        "resources": [
                            {
                                "kind": "image",
                                "name": "chart.png",
                                "mime_type": "image/png",
                                "path": "workspace/out/chart.png",
                            }
                        ],
                    },
                },
            ]
        }

    gw.responses["chat.history"] = history_handler

    attachment = tmp_path / "notes.txt"
    attachment.write_text("attachment body", encoding="utf-8")
    progress_events: list[tuple[str, float, float]] = []

    with _make_client(mused_paths, gw) as client:
        res = client.send(
            "Make a chart from notes",
            session_id="s-chat",
            files=[attachment],
            timeout=5.0,
            poll_interval=0.01,
            progress_cb=lambda msg, elapsed, total: progress_events.append((msg, elapsed, total)),
        )
        assert res["status"] == "completed"
        assert res["text"] == "Here is your chart."
        assert res["baseline"] == 10
        assert res["seq"] == 12
        assert len(res["uploaded"]) == 1
        assert len(res["resources"]) == 1
        dl_entry = res["resources"][0]
        assert dl_entry["downloaded"] is True
        local_dl = Path(dl_entry["local_path"])
        assert local_dl.exists()
        assert str(mused_paths.download_dir) in str(local_dl)
        assert local_dl.read_bytes() == b"\x89PNG\r\n\x1a\nchart"
        assert any("Generating chart" in msg for msg, _, _ in progress_events)

        # Now test timeout -> still_running + baseline cursor, then resume via wait_reply
        resume_state = {"ready": False}

        def slow_history(**_kwargs: Any) -> dict[str, Any]:
            if not resume_state["ready"]:
                return {"events": [{"seq": 20, "event_name": "message.user"}]}
            return {
                "events": [
                    {"seq": 20, "event_name": "message.user"},
                    {
                        "seq": 21,
                        "event_name": "message.assistant",
                        "payload": {"display_text": "Finished later.", "display_text_ready": True},
                    },
                ]
            }

        gw.responses["chat.history"] = slow_history
        timed_out = client.send(
            "Take your time",
            session_id="s-chat",
            timeout=0.02,
            poll_interval=0.01,
        )
        assert timed_out["status"] == "still_running"
        assert timed_out["baseline"] == 20

        resume_state["ready"] = True
        resumed = client.wait_reply(
            session_id="s-chat",
            baseline=timed_out["baseline"],
            timeout=2.0,
            poll_interval=0.01,
        )
        assert resumed["status"] == "completed"
        assert resumed["text"] == "Finished later."


def test_muse_client_status_usage_and_wake(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mused.core.client as client_mod

    gw = FakeGateway()
    gw.responses["vm.health"] = {"status": "ok"}
    gw.responses["identity"] = {"email": "dev@example.com"}
    gw.responses["sessions.list"] = {"sessions": [{"session_id": "s1"}]}

    monkeypatch.setattr(client_mod, "check_cookies_valid", mock.Mock(return_value=(True, None)))
    monkeypatch.setattr(
        client_mod,
        "fetch_usage",
        mock.Mock(return_value={"plan_name": "Muse Pro", "usage": {"percent_used": 12}}),
    )
    monkeypatch.setattr(
        client_mod,
        "wake_vm",
        mock.Mock(return_value={"ok": True, "vm_id": "vm-fake-01", "ready": True}),
    )

    with _make_client(mused_paths, gw) as client:
        st = client.status(include_usage=True)
        assert st["ok"] is True
        assert st["authenticated"] is True
        assert st["vm_status"] == "online"
        assert st["thread_count"] == 1
        assert st["usage"]["plan_name"] == "Muse Pro"

        us = client.usage()
        assert us["plan_name"] == "Muse Pro"

        wk = client.wake(wait_ready=True, timeout=10.0)
        assert wk["ready"] is True

    # Sleeping VM reported cleanly without raising in status()
    def sleeping_factory(*_a: Any, **_kw: Any) -> Any:
        raise VMUnavailableError(502, "sleeping")

    sleeping_client = MuseClient(paths=mused_paths, gateway_factory=sleeping_factory)
    st_sleep = sleeping_client.status()
    assert st_sleep["authenticated"] is True
    assert st_sleep["vm_status"] == "sleeping"
    assert st_sleep["ok"] is False


def test_muse_client_get_gateway_is_thread_safe_under_concurrent_calls(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor

    import mused.core.client as client_mod

    save_cookies_jar([{"name": "hatch_sess", "value": "concurrent-cookie"}], mused_paths.cookies_file)

    created: list[FakeGateway] = []

    def _slow_connect(*_args: Any, **_kwargs: Any) -> FakeGateway:
        time.sleep(0.03)
        gw = FakeGateway()
        created.append(gw)
        return gw

    monkeypatch.setattr(client_mod, "connect_gateway", _slow_connect)

    client = MuseClient(paths=mused_paths)
    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            futs = [pool.submit(client._get_gateway) for _ in range(8)]
            results = [f.result(timeout=5) for f in futs]

        assert len(created) == 1
        assert all(gw is created[0] for gw in results)
    finally:
        client.close()

    assert created[0].closed is True
