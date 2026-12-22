"""Single-loop async tests for the modular ACP v1 server (slash, streaming, agent)."""

from __future__ import annotations

import asyncio
import queue as queue_mod
import subprocess
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import acp
import acp.schema as S
import pytest

from mused.acp.agent import MuseACPAgent
from mused.acp.slash import AVAILABLE_SLASH_COMMANDS
from mused.core.config import MusedPaths


class FakeSubscription:
    """Thread-safe queue-backed Subscription stub for deterministic live stream tests."""

    def __init__(self, items: list[Any] | None = None, *, hold_open: bool = False) -> None:
        self._q: queue_mod.Queue[Any] = queue_mod.Queue()
        for item in items or []:
            self._q.put(item)
        if not hold_open:
            self._q.put(StopIteration)
        self.closed = False

    def push(self, item: Any) -> None:
        self._q.put(item)

    def end(self) -> None:
        self._q.put(StopIteration)

    def fail(self, exc: BaseException) -> None:
        self._q.put(exc)

    def next_json(self, timeout: float = 1.0) -> Any | None:
        if self.closed:
            raise StopIteration
        try:
            item = self._q.get(timeout=timeout)
        except queue_mod.Empty:
            return None
        if item is StopIteration:
            raise StopIteration
        if isinstance(item, BaseException):
            raise item
        return item

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._q.put(StopIteration)


class FakeGateway:
    """In-memory Muse Gateway double for ACP unit & integration tests."""

    def __init__(self) -> None:
        self.vm_id = "vm-test-123"
        self.calls: list[dict[str, Any]] = []
        self.stream_requests: list[dict[str, Any]] = []
        self.subscriptions: list[FakeSubscription] = []
        self.remote_files: dict[str, bytes] = {}
        self.history_by_session: dict[str, list[dict[str, Any]]] = {}
        self.sessions: list[dict[str, Any]] = []
        self.model_state: dict[str, Any] = {
            "selected_model": "muse-pro",
            "default_model": "muse-pro",
            "available_models": [
                {"id": "muse-pro", "display_name": "Muse Pro", "context_window_tokens": 350000},
                {"id": "muse-fast", "display_name": "Muse Fast", "context_window_tokens": 128000},
            ],
        }
        self.config_state: dict[str, Any] = {
            "llm": {"reasoning": {"root_agent": {"effort": "medium"}, "subagent": {"effort": "medium"}}}
        }
        self.pending_approvals: list[dict[str, Any]] = []
        self.decided_approvals: list[dict[str, Any]] = []
        self.on_chat_stream: Callable[[dict[str, Any], FakeGateway], None] | None = None
        self.subscription_factory: Callable[[dict[str, Any]], FakeSubscription] | None = None
        self._alive = True
        self._session_counter = 0

    def is_alive(self) -> bool:
        return self._alive

    def close(self) -> None:
        self._alive = False
        for sub in self.subscriptions:
            sub.close()

    def open_subscription(
        self,
        method: str,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 15.0,
    ) -> FakeSubscription:
        self.calls.append({"method": method, "path_params": path_params, "body": body, "query": query})
        if self.subscription_factory is not None:
            sub = self.subscription_factory(body or {})
        else:
            sub = FakeSubscription([], hold_open=True)
        self.subscriptions.append(sub)
        return sub

    def open_stream(
        self,
        method: str,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 15.0,
    ) -> int:
        rec = {"method": method, "path_params": path_params, "body": body, "query": query}
        self.calls.append(rec)
        self.stream_requests.append(rec)
        if method == "chat.stream" and self.on_chat_stream is not None:
            self.on_chat_stream(body or {}, self)
        return len(self.stream_requests)

    def call_json(
        self,
        method: str,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> Any:
        self.calls.append(
            {"method": method, "path_params": path_params, "body": body, "query": query, "timeout": timeout}
        )
        if method == "vm.health":
            return {"status": "ok"}
        if method == "identity":
            return {"name": "Test User", "email": "test@example.com"}
        if method == "model.get":
            return dict(self.model_state)
        if method == "model.set":
            if not isinstance(body, dict) or not body.get("model"):
                raise RuntimeError("gateway status=400 missing field `model`")
            self.model_state["selected_model"] = body["model"]
            return dict(self.model_state)
        if method == "config.get":
            return {
                "llm": {
                    "reasoning": {
                        "root_agent": dict(self.config_state["llm"]["reasoning"]["root_agent"]),
                        "subagent": dict(self.config_state["llm"]["reasoning"]["subagent"]),
                    }
                }
            }
        if method == "config.update":
            if isinstance(body, dict):
                eff = (((body.get("llm") or {}).get("reasoning") or {}).get("root_agent") or {}).get("effort")
                if eff:
                    self.config_state["llm"]["reasoning"]["root_agent"]["effort"] = eff
                    self.config_state["llm"]["reasoning"]["subagent"]["effort"] = eff
            return self.call_json("config.get")
        if method == "session.start":
            self._session_counter += 1
            sid = f"muse-sess-{self._session_counter}"
            title = None
            if isinstance(body, dict) and isinstance(body.get("params"), dict):
                title = body["params"].get("title")
            entry = {"session_id": sid, "title": title or f"Session {self._session_counter}", "archived": False}
            self.sessions.append(entry)
            return {"session": entry}
        if method == "sessions.list":
            return {"sessions": [dict(s) for s in self.sessions]}
        if method == "session.rename":
            sid = (body or {}).get("session_id")
            title = (body or {}).get("title")
            for s in self.sessions:
                if s["session_id"] == sid:
                    s["title"] = title
            return {"ok": True, "session_id": sid, "title": title}
        if method == "session.archive":
            sid = (body or {}).get("session_id")
            for s in self.sessions:
                if s["session_id"] == sid:
                    s["archived"] = True
            return {"ok": True}
        if method == "session.unarchive":
            sid = (body or {}).get("session_id")
            for s in self.sessions:
                if s["session_id"] == sid:
                    s["archived"] = False
            return {"ok": True}
        if method == "session.delete":
            sid = (body or {}).get("session_id")
            self.sessions = [s for s in self.sessions if s["session_id"] != sid]
            return {"ok": True}
        if method == "chat.history":
            sid = (query or {}).get("session_id") or ""
            return {"events": [dict(e) for e in self.history_by_session.get(sid, [])]}
        if method == "chat.cancel":
            return {"ok": True}
        if method == "egress.approvals":
            return {"approvals": [dict(a) for a in self.pending_approvals]}
        if method == "egress.approval.decide":
            aid = (path_params or {}).get("approval_id")
            rec = {"approval_id": aid, "body": dict(body or {})}
            self.decided_approvals.append(rec)
            self.pending_approvals = [
                a for a in self.pending_approvals if str(a.get("id") or a.get("approval_id")) != str(aid)
            ]
            return {"ok": True, "approval_id": aid, **(body or {})}
        if method == "fs.list":
            path = (body or {}).get("path", "workspace")
            entries = [
                {"name": Path(k).name, "path": k, "type": "file", "size": len(v)}
                for k, v in sorted(self.remote_files.items())
                if k.startswith(path)
            ]
            return {"entries": entries}
        if method == "fs.write":
            import base64

            rpath = (body or {}).get("path", "")
            raw = base64.b64decode((body or {}).get("data_base64", ""))
            if (body or {}).get("append") and rpath in self.remote_files:
                self.remote_files[rpath] += raw
            else:
                self.remote_files[rpath] = raw
            return {"ok": True, "path": rpath}
        if method == "fs.delete":
            rpath = (body or {}).get("path", "")
            self.remote_files.pop(rpath, None)
            return {"ok": True}
        return {"ok": True}

    def download_raw(
        self,
        remote_path: str,
        *,
        dest_path: str | None = None,
        max_bytes: int | None = None,
    ) -> bytes | int:
        data = self.remote_files[remote_path]
        if max_bytes is not None and len(data) > max_bytes:
            raise ValueError(f"exceeds max_bytes ({len(data)} > {max_bytes})")
        if dest_path is not None:
            dest = Path(dest_path)
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data)
            return len(data)
        return data


class FakeConn:
    """In-memory ACP Client connection stub recording updates, permissions, and fs/* RPCs."""

    def __init__(
        self,
        *,
        permission_handler: Callable[[str, S.ToolCallUpdate, list[S.PermissionOption]], Any] | None = None,
        fs_buffers: dict[str, str] | None = None,
    ) -> None:
        self.updates: list[tuple[str, Any]] = []
        self.permission_requests: list[dict[str, Any]] = []
        self.fs_reads: list[str] = []
        self.fs_writes: list[tuple[str, str]] = []
        self._permission_handler = permission_handler
        self._fs_buffers: dict[str, str] = dict(fs_buffers or {})

    async def session_update(self, session_id: str, update: Any, **kwargs: Any) -> None:
        self.updates.append((session_id, update))

    async def request_permission(
        self,
        *,
        session_id: str,
        tool_call: S.ToolCallUpdate,
        options: list[S.PermissionOption],
        **kwargs: Any,
    ) -> S.RequestPermissionResponse:
        self.permission_requests.append(
            {"session_id": session_id, "tool_call": tool_call, "options": list(options)}
        )
        if self._permission_handler is not None:
            result = self._permission_handler(session_id, tool_call, options)
            if asyncio.iscoroutine(result):
                return await result
            return result
        return S.RequestPermissionResponse(
            outcome=S.AllowedOutcome(outcome="selected", option_id="allow_once")
        )

    async def read_text_file(
        self,
        *,
        session_id: str,
        path: str,
        line: int | None = None,
        limit: int | None = None,
        **kwargs: Any,
    ) -> S.ReadTextFileResponse:
        self.fs_reads.append(path)
        if path in self._fs_buffers:
            content = self._fs_buffers[path]
        else:
            p = Path(path)
            if not p.exists():
                raise FileNotFoundError(path)
            content = p.read_text(encoding="utf-8")
        return S.ReadTextFileResponse(content=content)

    async def write_text_file(
        self,
        *,
        session_id: str,
        path: str,
        content: str,
        **kwargs: Any,
    ) -> S.WriteTextFileResponse:
        self.fs_writes.append((path, content))
        self._fs_buffers[path] = content
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(content, encoding="utf-8", newline="\n")
        return S.WriteTextFileResponse()


def _make_agent(
    mused_paths: MusedPaths,
    gw: FakeGateway,
    *,
    conn: FakeConn | None = None,
    usage_fetcher: Callable[..., dict[str, Any]] | None = None,
    egress_poll_interval: float = 0.02,
    history_poll_interval: float = 0.02,
) -> MuseACPAgent:
    # Seed a dummy cookies file so auth checks see a local file.
    mused_paths.cookies_file.parent.mkdir(parents=True, exist_ok=True)
    mused_paths.cookies_file.write_text("hatch_sess=test-cookie\n", encoding="utf-8")

    agent = MuseACPAgent(
        paths=mused_paths,
        gateway_factory=lambda *args, **kwargs: gw,
        egress_poll_interval=egress_poll_interval,
        history_poll_interval=history_poll_interval,
        usage_fetcher=usage_fetcher,
    )
    # Inject gateway directly so tests never hit live HTTPS auth endpoints.
    agent._gw = gw
    if conn is not None:
        agent.on_connect(conn)
    return agent


def _collected_text(conn: FakeConn, session_id: str) -> str:
    parts: list[str] = []
    for sid, upd in conn.updates:
        if sid == session_id and isinstance(upd, S.AgentMessageChunk) and isinstance(
            upd.content, S.TextContentBlock
        ):
            parts.append(upd.content.text)
    return "".join(parts)


def _collected_thoughts(conn: FakeConn, session_id: str) -> str:
    parts: list[str] = []
    for sid, upd in conn.updates:
        if sid == session_id and isinstance(upd, S.AgentThoughtChunk) and isinstance(
            upd.content, S.TextContentBlock
        ):
            parts.append(upd.content.text)
    return "".join(parts)


def _init_git_repo(repo_dir: Path, initial_files: dict[str, str] | None = None) -> None:
    repo_dir.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init"], cwd=str(repo_dir), check=True, capture_output=True)
    subprocess.run(
        ["git", "config", "user.email", "test@example.com"],
        cwd=str(repo_dir),
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "user.name", "Test"],
        cwd=str(repo_dir),
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "config", "core.autocrlf", "false"],
        cwd=str(repo_dir),
        check=True,
        capture_output=True,
    )
    if initial_files:
        for rel, content in initial_files.items():
            target = repo_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8", newline="\n")
            subprocess.run(["git", "add", rel], cwd=str(repo_dir), check=True, capture_output=True)
        subprocess.run(["git", "commit", "-m", "init"], cwd=str(repo_dir), check=True, capture_output=True)


async def test_initialize_advertises_v1_capabilities_and_mused_login_terminal_auth(
    mused_paths: MusedPaths,
) -> None:
    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn)
    try:
        client_caps = S.ClientCapabilities(
            fs=S.FileSystemCapabilities(read_text_file=True, write_text_file=True),
            session=S.ClientSessionCapabilities(
                prompt_suggestions=S.PromptSuggestionsCapabilities()
            ),
        )
        resp = await agent.initialize(
            protocol_version=acp.PROTOCOL_VERSION,
            client_capabilities=client_caps,
            client_info=S.Implementation(name="zed-test", version="1.0.0"),
        )

        assert resp.protocol_version == acp.PROTOCOL_VERSION
        assert resp.agent_info is not None
        assert resp.agent_info.name == "mused"

        caps = resp.agent_capabilities
        assert caps is not None
        assert caps.load_session is True
        assert caps.prompt_capabilities is not None
        assert caps.prompt_capabilities.image is True
        assert caps.prompt_capabilities.audio is True
        assert caps.prompt_capabilities.embedded_context is True
        assert caps.mcp_capabilities is not None
        assert caps.mcp_capabilities.http is True
        assert caps.mcp_capabilities.sse is True
        assert caps.session_capabilities is not None
        assert caps.session_capabilities.list is not None
        assert caps.session_capabilities.resume is not None
        assert caps.session_capabilities.close is not None
        assert caps.session_capabilities.delete is not None
        assert caps.session_capabilities.archive is not None
        assert caps.session_capabilities.title is not None

        assert resp.auth_methods is not None
        terminal_methods = [m for m in resp.auth_methods if isinstance(m, S.TerminalAuthMethod)]
        assert terminal_methods
        assert any("mused login" in f"{m.name} {m.description or ''}".lower() for m in terminal_methods)
        assert terminal_methods[0].args == ["--login"]

        assert agent.client_capabilities == client_caps
        assert agent.client_supports_prompt_suggestions is True
    finally:
        await agent.aclose()


async def test_new_and_load_session_return_modes_and_set_session_mode_emits_update(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    tasks_before = set(asyncio.all_tasks())
    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn)
    cwd = tmp_path / "proj"
    cwd.mkdir()

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        new_resp = await agent.new_session(cwd=str(cwd))
        sid = new_resp.session_id
        assert sid
        assert new_resp.modes is not None
        assert new_resp.modes.current_mode_id == "ask"
        assert [m.id for m in new_resp.modes.available_modes] == ["ask", "auto_edits", "full_auto"]
        assert new_resp.config_options is not None
        cfg_ids = [opt.id for opt in new_resp.config_options]
        assert "model" in cfg_ids
        assert "thought_level" in cfg_ids

        # available_commands_update is scheduled AFTER NewSessionResponse returns, not before.
        assert not [u for _, u in conn.updates if isinstance(u, S.AvailableCommandsUpdate)]
        await asyncio.sleep(0)
        cmd_updates = [u for _, u in conn.updates if isinstance(u, S.AvailableCommandsUpdate)]
        assert cmd_updates
        advertised_names = {c.name for c in cmd_updates[-1].available_commands}
        expected_names = {c.name for c in AVAILABLE_SLASH_COMMANDS}
        assert expected_names.issubset(advertised_names)
        assert {"status", "usage", "approve", "pull-patch", "push-cwd"}.issubset(advertised_names)

        # set_session_mode emits CurrentModeUpdate and updates mode.
        await agent.set_session_mode(session_id=sid, mode_id="auto_edits")
        mode_updates = [u for s, u in conn.updates if s == sid and isinstance(u, S.CurrentModeUpdate)]
        assert mode_updates
        assert mode_updates[-1].current_mode_id == "auto_edits"

        # Invalid mode raises RequestError.
        with pytest.raises(acp.RequestError):
            await agent.set_session_mode(session_id=sid, mode_id="nonexistent_mode")

        # set_config_option updates thought_level via config.update (never model.set) and emits ConfigOptionUpdate.
        cfg_resp = await agent.set_config_option(config_id="thought_level", session_id=sid, value="high")
        assert cfg_resp is not None
        tl_opt = next(o for o in cfg_resp.config_options if o.id == "thought_level")
        assert tl_opt.current_value == "high"
        assert gw.config_state["llm"]["reasoning"]["root_agent"]["effort"] == "high"
        assert not [c for c in gw.calls if c["method"] == "model.set"]

        # Seed history and test load_session replay + modes.
        gw.history_by_session[sid] = [
            {"seq": 1, "event_name": "message.user", "payload": {"content": "Hello Muse"}},
            {
                "seq": 2,
                "event_name": "message.assistant",
                "payload": {"content": "Thinking...", "metadata": {"message_kind": "commentary"}},
            },
            {"seq": 3, "event_name": "message.assistant", "payload": {"display_text": "Hi there!"}},
        ]
        conn.updates.clear()
        load_resp = await agent.load_session(cwd=str(cwd), session_id=sid)
        assert load_resp is not None
        assert load_resp.modes is not None
        assert load_resp.modes.current_mode_id == "auto_edits"
        assert any(isinstance(u, S.UserMessageChunk) for _, u in conn.updates)
        assert _collected_thoughts(conn, sid) == "Thinking..."
        assert _collected_text(conn, sid) == "Hi there!"

        # Lifecycle methods: title, archive/unarchive, list, resume, close, delete.
        title_resp = await agent.set_session_title(session_id=sid, title="Renamed Thread")
        assert title_resp.title == "Renamed Thread"
        await agent.archive_session(session_id=sid)
        listed_active = await agent.list_sessions(archived="exclude")
        assert all(s.session_id != sid for s in listed_active.sessions)
        listed_all = await agent.list_sessions(archived="include")
        assert any(s.session_id == sid and s.archived is True for s in listed_all.sessions)
        await agent.unarchive_session(session_id=sid)
        resume_resp = await agent.resume_session(session_id=sid, cwd=str(cwd))
        assert resume_resp.modes is not None
        await agent.close_session(session_id=sid)
        await agent.delete_session(session_id=sid)
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []


async def test_live_delta_stream_thoughts_tools_attachments_and_drop_fallback(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    gw = FakeGateway()
    gw.remote_files["workspace/report.txt"] = b"Report body"
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.0)
    cwd = tmp_path / "proj"
    cwd.mkdir()

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(cwd))).session_id

        # Part 1: live delta_stream with thoughts, tool lifecycle, attachment, and subagent tracking.
        live_sub = FakeSubscription([], hold_open=True)

        def _make_live_sub(_body: dict[str, Any]) -> FakeSubscription:
            return live_sub

        def _on_live_stream(body: dict[str, Any], _gw: FakeGateway) -> None:
            live_sub.push(
                {
                    "event_name": "delta.thinking",
                    "payload": {"session_id": sid, "text": "Checking files..."},
                }
            )
            live_sub.push(
                {
                    "event_name": "delta.tool_start",
                    "payload": {
                        "session_id": sid,
                        "tool_call_id": "vm-tool-1",
                        "name": "bash",
                        "title": "Run pytest",
                    },
                }
            )
            live_sub.push(
                {
                    "event_name": "delta.tool_done",
                    "payload": {
                        "session_id": sid,
                        "tool_call_id": "vm-tool-1",
                        "status": "completed",
                        "output": "1 passed",
                    },
                }
            )
            live_sub.push(
                {
                    "event_name": "delta.presentation",
                    "payload": {
                        "session_id": sid,
                        "resources": [{"path": "workspace/report.txt", "name": "report.txt"}],
                    },
                }
            )
            live_sub.push(
                {
                    "event_name": "delta.text",
                    "payload": {"session_id": sid, "text": "Hello ", "stream_lane": "main"},
                }
            )
            live_sub.push(
                {
                    "event_name": "delta.text",
                    "payload": {"session_id": sid, "text": "world!", "stream_lane": "main"},
                }
            )
            # Subagent starts before message_done, then completes before turn exits.
            live_sub.push(
                {
                    "event_name": "sessions.updated",
                    "payload": {"session": {"session_id": sid, "active_subagent_count": 1}},
                }
            )
            live_sub.push(
                {
                    "event_name": "delta.message_done",
                    "payload": {
                        "session_id": sid,
                        "transcript": {"messages": [{"role": "assistant", "content": "Hello world!"}]},
                    },
                }
            )
            live_sub.push(
                {
                    "event_name": "sessions.updated",
                    "payload": {"session": {"session_id": sid, "active_subagent_count": 0}},
                }
            )
            live_sub.end()

        gw.subscription_factory = _make_live_sub
        gw.on_chat_stream = _on_live_stream

        resp1 = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Run check")],
        )
        assert resp1.stop_reason == "end_turn"
        assert "Checking files..." in _collected_thoughts(conn, sid)
        assert _collected_text(conn, sid).startswith("Hello world!")
        assert any(isinstance(u, S.ToolCallStart) and u.tool_call_id == "vm-tool-1" for _, u in conn.updates)
        assert any(
            isinstance(u, S.ToolCallProgress)
            and u.tool_call_id == "vm-tool-1"
            and u.status == "completed"
            for _, u in conn.updates
        )
        # Attachment was downloaded locally.
        downloaded_files = list(mused_paths.download_dir.rglob("report.txt"))
        assert len(downloaded_files) == 1
        assert downloaded_files[0].read_bytes() == b"Report body"

        # Part 2: mid-stream socket drop triggers automatic history-polling fallback without duplicating prefix.
        conn.updates.clear()
        drop_sub = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _b: drop_sub

        def _on_drop_stream(body: dict[str, Any], _gw: FakeGateway) -> None:
            drop_sub.push(
                {
                    "event_name": "delta.text",
                    "payload": {"session_id": sid, "text": "Part one ", "stream_lane": "main"},
                }
            )
            drop_sub.fail(ConnectionError("socket dropped"))
            gw.history_by_session[sid] = [
                {
                    "seq": 10,
                    "event_name": "message.assistant",
                    "payload": {"display_text": "Part one and part two."},
                }
            ]

        gw.on_chat_stream = _on_drop_stream
        resp2 = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Trigger drop")],
        )
        assert resp2.stop_reason == "end_turn"
        assert _collected_text(conn, sid) == "Part one and part two."
    finally:
        await agent.aclose()


async def test_prompt_suggestions_native_chips_vs_plain_text_fallback(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    widget_id = "widget-12345678-1234-1234-1234-1234567890ab"
    cwd = tmp_path / "proj"
    cwd.mkdir()

    # Case A: Client supports native prompt_suggestions -> strip widget token, emit PromptSuggestionsUpdate.
    gw_native = FakeGateway()
    conn_native = FakeConn()
    agent_native = _make_agent(mused_paths, gw_native, conn=conn_native, egress_poll_interval=0.0)
    try:
        await agent_native.initialize(
            protocol_version=acp.PROTOCOL_VERSION,
            client_capabilities=S.ClientCapabilities(
                session=S.ClientSessionCapabilities(
                    prompt_suggestions=S.PromptSuggestionsCapabilities()
                )
            ),
        )
        sid = (await agent_native.new_session(cwd=str(cwd))).session_id

        sub_native = FakeSubscription([], hold_open=True)
        gw_native.subscription_factory = lambda _b: sub_native

        def _send_native(_body: dict[str, Any], _gw: FakeGateway) -> None:
            sub_native.push(
                {
                    "event_name": "delta.presentation",
                    "payload": {
                        "session_id": sid,
                        "widget_id": widget_id,
                        "options": [{"label": "Ship it"}, {"label": "Run tests first"}],
                    },
                }
            )
            sub_native.push(
                {
                    "event_name": "delta.text",
                    "payload": {
                        "session_id": sid,
                        "text": f"What next?\n[[hatch_widget:{widget_id}]]\n",
                        "stream_lane": "main",
                    },
                }
            )
            sub_native.push(
                {
                    "event_name": "delta.message_done",
                    "payload": {
                        "session_id": sid,
                        "transcript": {
                            "messages": [
                                {
                                    "role": "assistant",
                                    "content": f"What next?\n[[hatch_widget:{widget_id}]]\n",
                                }
                            ]
                        },
                    },
                }
            )
            sub_native.end()

        gw_native.on_chat_stream = _send_native
        resp = await agent_native.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Options please")],
        )
        assert resp.stop_reason == "end_turn"
        sent_msg = gw_native.stream_requests[-1]["body"]["message"]
        assert "[Plain-text choices]" not in sent_msg

        text = _collected_text(conn_native, sid)
        assert "[[hatch_widget:" not in text
        assert "**Choices:**" not in text

        suggestion_updates = [
            u
            for s, u in conn_native.updates
            if s == sid and isinstance(u, S.SessionUpdatePromptSuggestionsUpdate)
        ]
        assert len(suggestion_updates) == 1
        chip_texts = [
            item.prompt[0].text
            for item in suggestion_updates[0].suggestions
            if item.prompt and isinstance(item.prompt[0], S.TextContentBlock)
        ]
        assert chip_texts == ["Ship it", "Run tests first"]
    finally:
        await agent_native.aclose()

    # Case B: Client does NOT advertise prompt_suggestions -> inject prevention note + plain-text list.
    gw_plain = FakeGateway()
    conn_plain = FakeConn()
    agent_plain = _make_agent(mused_paths, gw_plain, conn=conn_plain, egress_poll_interval=0.0)
    try:
        await agent_plain.initialize(
            protocol_version=acp.PROTOCOL_VERSION,
            client_capabilities=S.ClientCapabilities(),
        )
        sid = (await agent_plain.new_session(cwd=str(cwd))).session_id

        sub_plain = FakeSubscription([], hold_open=True)
        gw_plain.subscription_factory = lambda _b: sub_plain

        def _send_plain(_body: dict[str, Any], _gw: FakeGateway) -> None:
            sub_plain.push(
                {
                    "event_name": "delta.presentation",
                    "payload": {
                        "session_id": sid,
                        "widget_id": widget_id,
                        "options": [{"label": "Ship it"}, {"label": "Run tests first"}],
                    },
                }
            )
            sub_plain.push(
                {
                    "event_name": "delta.text",
                    "payload": {
                        "session_id": sid,
                        "text": f"What next?\n[[hatch_widget:{widget_id}]]\n",
                        "stream_lane": "main",
                    },
                }
            )
            sub_plain.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
            sub_plain.end()

        gw_plain.on_chat_stream = _send_plain
        resp = await agent_plain.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Options please")],
        )
        assert resp.stop_reason == "end_turn"
        sent_msg = gw_plain.stream_requests[-1]["body"]["message"]
        assert "[Plain-text choices]" in sent_msg

        text = _collected_text(conn_plain, sid)
        assert "[[hatch_widget:" not in text
        assert "**Choices:**" in text
        assert "1. Ship it" in text
        assert "2. Run tests first" in text

        suggestion_updates = [
            u for _, u in conn_plain.updates if isinstance(u, S.SessionUpdatePromptSuggestionsUpdate)
        ]
        assert suggestion_updates == []
    finally:
        await agent_plain.aclose()


async def test_muse_egress_approval_strict_session_filtering_and_no_hang(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    """Review Focus #4: strict session filtering, /approve fallback, <2s, zero leaked tasks."""
    start_ts = time.monotonic()
    tasks_before = set(asyncio.all_tasks())
    cwd = tmp_path / "proj"
    cwd.mkdir()

    gw = FakeGateway()
    prompted_approvals: list[str] = []

    def _handle_perm(
        _sid: str,
        tool_call: S.ToolCallUpdate,
        _opts: list[S.PermissionOption],
    ) -> S.RequestPermissionResponse:
        prompted_approvals.append(tool_call.title or "")
        return S.RequestPermissionResponse(
            outcome=S.AllowedOutcome(outcome="selected", option_id="allow_always")
        )

    conn = FakeConn(permission_handler=_handle_perm)
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.01)

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(cwd))).session_id

        # Seed 3 approvals: 1 matching this session, 1 unrelated thread, 1 missing trace metadata.
        gw.pending_approvals = [
            {
                "id": "appr-match",
                "domain": "api.github.com",
                "method": "GET",
                "url": "https://api.github.com/user",
                "runtime_request_trace": {"thread_id": sid},
            },
            {
                "id": "appr-other",
                "domain": "evil.other-session.example",
                "runtime_request_trace": {"thread_id": "unrelated-thread-999"},
            },
            {
                "id": "appr-notrace",
                "domain": "mystery-no-trace.example",
            },
        ]

        sub = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _b: sub
        loop = asyncio.get_running_loop()

        def _on_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            async def _finish_after_decision() -> None:
                deadline = time.monotonic() + 1.5
                while time.monotonic() < deadline and not gw.decided_approvals:
                    await asyncio.sleep(0.01)
                sub.push(
                    {
                        "event_name": "delta.text",
                        "payload": {"session_id": sid, "text": "Fetched GitHub user.", "stream_lane": "main"},
                    }
                )
                sub.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
                sub.end()

            loop.call_soon_threadsafe(lambda: loop.create_task(_finish_after_decision()))

        gw.on_chat_stream = _on_stream
        resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Check my GitHub profile")],
        )
        assert resp.stop_reason == "end_turn"

        # ONLY matching approval was prompted and decided; unrelated & missing-trace NEVER leaked.
        assert len(conn.permission_requests) == 1
        assert "api.github.com" in (conn.permission_requests[0]["tool_call"].title or "")
        assert all("evil.other-session.example" not in t for t in prompted_approvals)
        assert all("mystery-no-trace.example" not in t for t in prompted_approvals)
        assert len(gw.decided_approvals) == 1
        assert gw.decided_approvals[0]["approval_id"] == "appr-match"
        assert gw.decided_approvals[0]["body"] == {"decision": "allow_always", "scope": "domain"}

        # Fallback when client does NOT implement request_permission -> emits /approve notice cleanly.
        def _unsupported_perm(*_args: Any, **_kwargs: Any) -> Any:
            raise NotImplementedError("no permission UI")

        conn._permission_handler = _unsupported_perm
        gw.pending_approvals.append(
            {
                "id": "appr-slash",
                "domain": "pypi.org",
                "runtime_request_trace": {"thread_id": sid},
            }
        )
        sub_fallback = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _b: sub_fallback

        def _on_fallback_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            async def _finish_after_notice() -> None:
                deadline = time.monotonic() + 1.5
                while time.monotonic() < deadline and "/approve appr-slash" not in _collected_text(conn, sid):
                    await asyncio.sleep(0.01)
                sub_fallback.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
                sub_fallback.end()

            loop.call_soon_threadsafe(lambda: loop.create_task(_finish_after_notice()))

        conn.updates.clear()
        gw.on_chat_stream = _on_fallback_stream
        fb_resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Check PyPI")],
        )
        assert fb_resp.stop_reason == "end_turn"
        assert "/approve appr-slash" in _collected_text(conn, sid)

        # /approve slash command lists ONLY matching pending approval and submits decision.
        conn.updates.clear()
        list_resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="/approve")],
        )
        assert list_resp.stop_reason == "end_turn"
        list_text = _collected_text(conn, sid)
        assert "appr-slash" in list_text
        assert "pypi.org" in list_text
        # Unrelated and missing-trace approvals must NOT appear in this session's /approve list.
        assert "appr-other" not in list_text
        assert "appr-notrace" not in list_text

        conn.updates.clear()
        decide_resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="/approve appr-slash allow_once")],
        )
        assert decide_resp.stop_reason == "end_turn"
        assert any(
            d["approval_id"] == "appr-slash" and d["body"] == {"decision": "allow_once"}
            for d in gw.decided_approvals
        )
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []
    assert (time.monotonic() - start_ts) < 2.0


async def test_workspace_edit_tool_and_patch_apply_permission_gated_with_diffs(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    repo = tmp_path / "repo"
    await asyncio.to_thread(_init_git_repo, repo, {"app.py": 'def greet():\n    return "hi"\n'})
    app_py = repo / "app.py"

    gw = FakeGateway()
    permission_decisions: list[str] = ["allow_once", "reject_once", "allow_once"]

    def _perm_handler(
        _sid: str,
        _tool_call: S.ToolCallUpdate,
        _opts: list[S.PermissionOption],
    ) -> S.RequestPermissionResponse:
        opt = permission_decisions.pop(0)
        return S.RequestPermissionResponse(outcome=S.AllowedOutcome(outcome="selected", option_id=opt))

    conn = FakeConn(permission_handler=_perm_handler)
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.0)

    try:
        await agent.initialize(
            protocol_version=acp.PROTOCOL_VERSION,
            client_capabilities=S.ClientCapabilities(
                fs=S.FileSystemCapabilities(read_text_file=True, write_text_file=True),
            ),
        )
        sid = (await agent.new_session(cwd=str(repo))).session_id

        # Part 1: mused-tool-call invoking workspace.edit_file in ask mode -> diff permission -> fs/write_text_file -> round 2.
        round_num = 0
        subs: list[FakeSubscription] = []

        def _make_sub(_body: dict[str, Any]) -> FakeSubscription:
            s = FakeSubscription([], hold_open=True)
            subs.append(s)
            return s

        def _on_stream(body: dict[str, Any], _gw: FakeGateway) -> None:
            nonlocal round_num
            round_num += 1
            cur_sub = subs[-1]
            if round_num == 1:
                tool_block = (
                    "Updating greeting.\n"
                    "```mused-tool-call\n"
                    '{"tool": "workspace.edit_file", "arguments": {"path": "app.py", "old_text": "hi", "new_text": "hello"}}\n'
                    "```\n"
                )
                cur_sub.push(
                    {
                        "event_name": "delta.text",
                        "payload": {"session_id": sid, "text": tool_block, "stream_lane": "main"},
                    }
                )
                cur_sub.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
                cur_sub.end()
            else:
                # Verify tool result was fed back to Muse.
                assert "Edited app.py" in body.get("message", "")
                cur_sub.push(
                    {
                        "event_name": "delta.text",
                        "payload": {"session_id": sid, "text": "Done editing app.py.", "stream_lane": "main"},
                    }
                )
                cur_sub.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
                cur_sub.end()

        gw.subscription_factory = _make_sub
        gw.on_chat_stream = _on_stream

        resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Change hi to hello in app.py")],
        )
        assert resp.stop_reason == "end_turn"
        assert round_num == 2

        # Permission request carried native FileEditToolCallContent(type="diff").
        assert len(conn.permission_requests) == 1
        perm_tc = conn.permission_requests[0]["tool_call"]
        assert perm_tc.content
        diff_items = [c for c in perm_tc.content if isinstance(c, S.FileEditToolCallContent)]
        assert len(diff_items) == 1
        assert diff_items[0].type == "diff"
        assert diff_items[0].old_text == 'def greet():\n    return "hi"\n'
        assert diff_items[0].new_text == 'def greet():\n    return "hello"\n'

        # Wrote through native ACP fs/write_text_file and did not leak fence.
        assert any(Path(p) == app_py.resolve() for p, _ in conn.fs_writes)
        assert app_py.read_text(encoding="utf-8") == 'def greet():\n    return "hello"\n'
        visible = _collected_text(conn, sid)
        assert "mused-tool-call" not in visible
        assert "Done editing app.py." in visible

        # Part 2: returned .patch attachment -> git apply --check -> permission prompt with diff preview.
        patch_bytes = (
            b"diff --git a/app.py b/app.py\n"
            b"--- a/app.py\n"
            b"+++ b/app.py\n"
            b"@@ -1,2 +1,2 @@\n"
            b" def greet():\n"
            b'-    return "hello"\n'
            b'+    return "welcome"\n'
        )
        gw.remote_files["workspace/fix.patch"] = patch_bytes

        patch_sub = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _b: patch_sub

        def _on_patch_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            patch_sub.push(
                {
                    "event_name": "delta.presentation",
                    "payload": {
                        "session_id": sid,
                        "resources": [{"path": "workspace/fix.patch", "name": "fix.patch"}],
                    },
                }
            )
            patch_sub.push(
                {
                    "event_name": "delta.text",
                    "payload": {"session_id": sid, "text": "Attached fix.patch.", "stream_lane": "main"},
                }
            )
            patch_sub.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
            patch_sub.end()

        gw.on_chat_stream = _on_patch_stream
        conn.permission_requests.clear()

        # First decision is reject_once -> patch must NOT be applied, stays on disk.
        resp_denied = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Generate a patch")],
        )
        assert resp_denied.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 1
        patch_diffs = [
            c
            for c in (conn.permission_requests[0]["tool_call"].content or [])
            if isinstance(c, S.FileEditToolCallContent)
        ]
        assert len(patch_diffs) == 1
        assert patch_diffs[0].old_text == 'def greet():\n    return "hello"\n'
        assert patch_diffs[0].new_text == 'def greet():\n    return "welcome"\n'
        assert app_py.read_text(encoding="utf-8") == 'def greet():\n    return "hello"\n'

        # Now apply via /pull-patch workspace/fix.patch with allow_once -> applied cleanly!
        conn.permission_requests.clear()
        resp_apply = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="/pull-patch workspace/fix.patch")],
        )
        assert resp_apply.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 1
        assert app_py.read_text(encoding="utf-8") == 'def greet():\n    return "welcome"\n'
    finally:
        await agent.aclose()


async def test_slash_usage_and_status_include_usage_summary(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    sample_usage = {
        "plan_name": "Muse Free",
        "subscription_type": "FREE",
        "tier": {"name": "Muse Free"},
        "usage": {
            "state": "SUFFICIENT",
            "percent_used": 10,
            "resets_at": None,
            "resets_in": "6d 14h",
            "quota_status": "SUFFICIENT",
        },
        "status_subtitle": "Resets on Dec 28",
        "usage_row_label": "Free plan",
        "usage_row_value_label": "10% used",
        "topup": {"label": "Additional tokens", "value_label": "0% used (31B tokens left)"},
    }

    should_fail = {"flag": False}

    def _fake_usage(*args: Any, **kwargs: Any) -> dict[str, Any]:
        if should_fail["flag"]:
            raise RuntimeError("usage endpoint unavailable")
        return dict(sample_usage)

    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn, usage_fetcher=_fake_usage)
    cwd = tmp_path / "proj"
    cwd.mkdir()

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(cwd))).session_id

        # /usage
        conn.updates.clear()
        r1 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/usage")])
        assert r1.stop_reason == "end_turn"
        usage_out = _collected_text(conn, sid)
        assert "Muse Free" in usage_out
        assert "10% used" in usage_out
        assert "6d 14h" in usage_out

        # /status includes 1-line usage summary
        conn.updates.clear()
        r2 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/status")])
        assert r2.stop_reason == "end_turn"
        status_out = _collected_text(conn, sid)
        assert "vm-test-123" in status_out
        assert "Muse Free" in status_out
        assert "10% used" in status_out

        # /status soft-degrades cleanly if usage fetch fails
        should_fail["flag"] = True
        conn.updates.clear()
        r3 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/status")])
        assert r3.stop_reason == "end_turn"
        degraded_out = _collected_text(conn, sid)
        assert "vm-test-123" in degraded_out
        assert "unavailable" in degraded_out.lower()
    finally:
        await agent.aclose()


async def test_cancel_aborts_live_turn_and_sends_chat_cancel(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    tasks_before = set(asyncio.all_tasks())
    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.01)
    cwd = tmp_path / "proj"
    cwd.mkdir()

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(cwd))).session_id

        sub_started = asyncio.Event()
        loop = asyncio.get_running_loop()
        live_sub = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _b: live_sub

        def _on_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            loop.call_soon_threadsafe(sub_started.set)

        gw.on_chat_stream = _on_stream

        start_ts = time.monotonic()
        prompt_task = asyncio.create_task(
            agent.prompt(
                session_id=sid,
                prompt=[S.TextContentBlock(type="text", text="Long running task")],
            )
        )
        await asyncio.wait_for(sub_started.wait(), timeout=2.0)
        await agent.cancel(session_id=sid)
        resp = await asyncio.wait_for(prompt_task, timeout=2.0)

        assert resp.stop_reason == "cancelled"
        assert (time.monotonic() - start_ts) < 2.0
        assert any(
            c["method"] == "chat.cancel" and (c.get("body") or {}).get("session_id") == sid
            for c in gw.calls
        )
        assert live_sub.closed is True
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []


async def test_slash_push_cwd_permission_gate_and_other_commands(
    mused_paths: MusedPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = tmp_path / "workspace-proj"
    repo.mkdir()
    (repo / "main.py").write_text("print('ok')\n", encoding="utf-8")

    # Add a local skill to test /skill injection and /sync-skills.
    skills_dir = tmp_path / "skills"
    (skills_dir / "review").mkdir(parents=True)
    (skills_dir / "review" / "SKILL.md").write_text("# Review Skill\nCheck edge cases.\n", encoding="utf-8")
    monkeypatch.setenv("MUSED_SKILLS_DIRS", str(skills_dir))

    gw = FakeGateway()
    decisions = ["allow_always"]

    def _perm_handler(
        _sid: str,
        _tool_call: S.ToolCallUpdate,
        _opts: list[S.PermissionOption],
    ) -> S.RequestPermissionResponse:
        opt = decisions.pop(0) if decisions else "allow_once"
        return S.RequestPermissionResponse(outcome=S.AllowedOutcome(outcome="selected", option_id=opt))

    conn = FakeConn(permission_handler=_perm_handler)
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.0)

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(repo))).session_id

        # First /push-cwd prompts in ask mode, caches allow_always for workspace root.
        conn.updates.clear()
        r1 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/push-cwd")])
        assert r1.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 1
        assert conn.permission_requests[0]["tool_call"].kind == "read"
        assert "Uploaded" in _collected_text(conn, sid)

        # Second /push-cwd uses cached allow_always without re-prompting.
        r2 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/push-cwd")])
        assert r2.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 1

        # /tools lists built-in workspace tools.
        conn.updates.clear()
        r3 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/tools")])
        assert r3.stop_reason == "end_turn"
        assert "workspace.edit_file" in _collected_text(conn, sid)

        # /files lists uploaded workspace files.
        conn.updates.clear()
        r4 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/files")])
        assert r4.stop_reason == "end_turn"
        assert "main.py" in _collected_text(conn, sid)

        # /sync-skills uploads SKILL.md.
        conn.updates.clear()
        r5 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="/sync-skills")])
        assert r5.stop_reason == "end_turn"
        assert "review" in _collected_text(conn, sid)

        # /skill review <msg> injects skill text into outbound Muse prompt.
        sub = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _b: sub

        def _on_skill_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            sub.push({"event_name": "delta.text", "payload": {"session_id": sid, "text": "Reviewed."}})
            sub.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
            sub.end()

        gw.on_chat_stream = _on_skill_stream
        r6 = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="/skill review Inspect main.py")],
        )
        assert r6.stop_reason == "end_turn"
        sent = gw.stream_requests[-1]["body"]["message"]
        assert "Check edge cases." in sent
        assert "Inspect main.py" in sent
    finally:
        await agent.aclose()


async def test_max_mcp_rounds_cap_stops_runaway_tool_loop(
    mused_paths: MusedPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MUSED_MAX_MCP_ROUNDS", "2")
    repo = tmp_path / "loop-repo"
    repo.mkdir()
    (repo / "hello.txt").write_text("hi\n", encoding="utf-8")

    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.0)

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(repo))).session_id

        subs: list[FakeSubscription] = []

        def _make_sub(_body: dict[str, Any]) -> FakeSubscription:
            s = FakeSubscription([], hold_open=True)
            subs.append(s)
            return s

        def _always_call_tool(_body: dict[str, Any], _gw: FakeGateway) -> None:
            cur = subs[-1]
            cur.push(
                {
                    "event_name": "delta.text",
                    "payload": {
                        "session_id": sid,
                        "text": (
                            "```mused-tool-call\n"
                            '{"tool": "workspace.read_file", "arguments": {"path": "hello.txt"}}\n'
                            "```\n"
                        ),
                    },
                }
            )
            cur.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
            cur.end()

        gw.subscription_factory = _make_sub
        gw.on_chat_stream = _always_call_tool

        resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Read forever")],
        )
        assert resp.stop_reason == "end_turn"
        # Initial turn + 2 tool rounds = 3 total Muse requests, then cleanly capped.
        assert len(gw.stream_requests) == 3
        assert "maximum local MCP tool rounds" in _collected_text(conn, sid)
    finally:
        await agent.aclose()


async def test_run_acp_stdio_enables_unstable_protocol_and_router_dispatches_advertised_methods(
    mused_paths: MusedPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from acp.router import MessageRouter

    import mused.acp.agent as agent_mod

    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.0)
    cwd = tmp_path / "router-proj"
    cwd.mkdir()

    # Mock check_cookies_valid so auth/status does not hit live HTTPS.
    monkeypatch.setattr(agent_mod, "check_cookies_valid", lambda *_a, **_kw: (True, None))

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(cwd))).session_id

        router = MessageRouter.from_protocol(acp.Agent, agent, use_unstable_protocol=True)

        auth_res = await router("auth/status", {}, False)
        assert auth_res.state == "authenticated"

        title_res = await router("session/set_title", {"sessionId": sid, "title": "Wire Title"}, False)
        assert title_res.title == "Wire Title"
        assert gw.sessions[0]["title"] == "Wire Title"

        arch_res = await router("session/archive", {"sessionId": sid}, False)
        assert arch_res == {} or isinstance(arch_res, S.ArchiveSessionResponse)
        assert gw.sessions[0]["archived"] is True

        unarch_res = await router("session/unarchive", {"sessionId": sid}, False)
        assert unarch_res == {} or isinstance(unarch_res, S.UnarchiveSessionResponse)
        assert gw.sessions[0]["archived"] is False

        # Contrast with default stable-only router, which rejects unstable routes with -32601.
        stable_router = MessageRouter.from_protocol(acp.Agent, agent, use_unstable_protocol=False)
        with pytest.warns(UserWarning, match="use_unstable_protocol"), pytest.raises(acp.RequestError) as exc_info:
            await stable_router("session/archive", {"sessionId": sid}, False)
        assert exc_info.value.code == -32601
    finally:
        await agent.aclose()

    # Verify run_acp_stdio passes use_unstable_protocol=True to acp.run_agent.
    captured_kwargs: list[dict[str, Any]] = []

    async def _fake_run_agent(_ag: Any, **kwargs: Any) -> None:
        captured_kwargs.append(dict(kwargs))

    monkeypatch.setattr(acp, "run_agent", _fake_run_agent)
    await asyncio.to_thread(agent_mod.run_acp_stdio, False)
    assert captured_kwargs == [{"use_unstable_protocol": True}]


async def test_patch_lifecycle_emits_pending_before_permission_unique_ids_and_terminal_updates(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    from mused.acp.slash import apply_validated_patch_with_permission

    repo = tmp_path / "patch-lifecycle"
    await asyncio.to_thread(_init_git_repo, repo, {"note.txt": "line1\nline2\n"})
    patch_text = (
        "diff --git a/note.txt b/note.txt\n"
        "--- a/note.txt\n"
        "+++ b/note.txt\n"
        "@@ -1,2 +1,2 @@\n"
        " line1\n"
        "-line2\n"
        "+line2-updated\n"
    )

    gw = FakeGateway()
    events_order: list[str] = []
    decisions = ["reject_once", "allow_once"]

    class _OrderedConn(FakeConn):
        async def session_update(self, session_id: str, update: Any, **kwargs: Any) -> None:
            await super().session_update(session_id, update, **kwargs)
            if isinstance(update, S.ToolCallStart):
                events_order.append(f"start:{update.tool_call_id}:{update.status}")
            elif isinstance(update, S.ToolCallProgress):
                events_order.append(f"progress:{update.tool_call_id}:{update.status}")

        async def request_permission(
            self,
            *,
            session_id: str,
            tool_call: S.ToolCallUpdate,
            options: list[S.PermissionOption],
            **kwargs: Any,
        ) -> S.RequestPermissionResponse:
            events_order.append(f"perm:{tool_call.tool_call_id}")
            return await super().request_permission(
                session_id=session_id,
                tool_call=tool_call,
                options=options,
                **kwargs,
            )

    def _perm(_sid: str, _tc: S.ToolCallUpdate, _opts: list[S.PermissionOption]) -> S.RequestPermissionResponse:
        return S.RequestPermissionResponse(
            outcome=S.AllowedOutcome(outcome="selected", option_id=decisions.pop(0))
        )

    conn = _OrderedConn(permission_handler=_perm)
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.0)

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(repo))).session_id

        # First attempt denied: start(pending) -> perm -> progress(failed).
        ok1, _ = await apply_validated_patch_with_permission(
            agent, sid, repo, patch_text, label="fix.patch"
        )
        assert ok1 is False
        assert len(events_order) == 3
        tc_id_1 = events_order[0].split(":")[1]
        assert events_order == [
            f"start:{tc_id_1}:pending",
            f"perm:{tc_id_1}",
            f"progress:{tc_id_1}:failed",
        ]

        # Second attempt approved: distinct tool_call_id, start(pending) -> perm -> in_progress -> completed.
        events_order.clear()
        ok2, _ = await apply_validated_patch_with_permission(
            agent, sid, repo, patch_text, label="fix.patch"
        )
        assert ok2 is True
        assert len(events_order) == 4
        tc_id_2 = events_order[0].split(":")[1]
        assert tc_id_2 != tc_id_1
        assert events_order == [
            f"start:{tc_id_2}:pending",
            f"perm:{tc_id_2}",
            f"progress:{tc_id_2}:in_progress",
            f"progress:{tc_id_2}:completed",
        ]
        assert (repo / "note.txt").read_text(encoding="utf-8") == "line1\nline2-updated\n"
    finally:
        await agent.aclose()


async def test_ensure_gateway_is_thread_safe_under_concurrent_calls(
    mused_paths: MusedPaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import mused.acp.agent as agent_mod

    mused_paths.cookies_file.parent.mkdir(parents=True, exist_ok=True)
    mused_paths.cookies_file.write_text("hatch_sess=test-cookie\n", encoding="utf-8")

    connect_count = 0
    created_gateways: list[FakeGateway] = []

    def _slow_connect_gateway(*_args: Any, **_kwargs: Any) -> FakeGateway:
        nonlocal connect_count
        time.sleep(0.03)
        connect_count += 1
        gw = FakeGateway()
        created_gateways.append(gw)
        return gw

    monkeypatch.setattr(agent_mod, "connect_gateway", _slow_connect_gateway)

    agent = MuseACPAgent(paths=mused_paths)
    try:
        results = await asyncio.gather(*(asyncio.to_thread(agent.ensure_gateway) for _ in range(8)))
        assert connect_count == 1
        assert len(created_gateways) == 1
        assert all(gw is created_gateways[0] for gw in results)
    finally:
        await agent.aclose()

    assert created_gateways[0].is_alive() is False


async def test_egress_approval_watcher_survives_request_permission_error_and_handles_next(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    tasks_before = set(asyncio.all_tasks())
    cwd = tmp_path / "watcher-err"
    cwd.mkdir()

    gw = FakeGateway()
    call_idx = {"n": 0}

    def _flaky_perm(
        _sid: str,
        tool_call: S.ToolCallUpdate,
        _opts: list[S.PermissionOption],
    ) -> S.RequestPermissionResponse:
        call_idx["n"] += 1
        if call_idx["n"] == 1:
            raise acp.RequestError(-32000, "transient permission UI error")
        return S.RequestPermissionResponse(
            outcome=S.AllowedOutcome(outcome="selected", option_id="allow_once")
        )

    conn = FakeConn(permission_handler=_flaky_perm)
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.01)

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(cwd))).session_id

        gw.pending_approvals = [
            {
                "id": "appr-err-1",
                "domain": "first.example.com",
                "runtime_request_trace": {"thread_id": sid},
            },
            {
                "id": "appr-ok-2",
                "domain": "second.example.com",
                "runtime_request_trace": {"thread_id": sid},
            },
        ]

        sub = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _b: sub
        loop = asyncio.get_running_loop()

        def _on_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            async def _finish_after_second() -> None:
                deadline = time.monotonic() + 1.5
                while time.monotonic() < deadline and not gw.decided_approvals:
                    await asyncio.sleep(0.01)
                sub.push({"event_name": "delta.text", "payload": {"session_id": sid, "text": "Done."}})
                sub.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
                sub.end()

            loop.call_soon_threadsafe(lambda: loop.create_task(_finish_after_second()))

        gw.on_chat_stream = _on_stream
        resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="Trigger two approvals")],
        )
        assert resp.stop_reason == "end_turn"
        # First approval fell back cleanly to /approve notice instead of killing the watcher.
        assert "/approve appr-err-1" in _collected_text(conn, sid)
        # Second approval was still processed by the same live watcher!
        assert len(gw.decided_approvals) == 1
        assert gw.decided_approvals[0]["approval_id"] == "appr-ok-2"
        assert gw.decided_approvals[0]["body"] == {"decision": "allow_once"}
        # Egress poll calls pass explicit 5.0s timeout.
        egress_polls = [c for c in gw.calls if c["method"] == "egress.approvals"]
        assert egress_polls and all(c["timeout"] == 5.0 for c in egress_polls)
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []


async def test_external_mcp_tool_permission_gate_end_to_end(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    """Gate 3 end-to-end: external MCP tool prompts in ask mode, blocks on deny, caches allow_always, auto-approves in full_auto."""
    import http.server
    import json as json_mod
    import socketserver
    import threading

    tasks_before = set(asyncio.all_tasks())
    cwd = tmp_path / "ext-mcp-repo"
    cwd.mkdir()

    executed_calls: list[tuple[str, dict[str, Any]]] = []

    class _ReusableServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
        daemon_threads = True
        allow_reuse_address = True

        def server_bind(self) -> None:
            # Skip HTTPServer's socket.getfqdn(host) reverse-DNS lookup (can stall 30s+ on macOS).
            socketserver.TCPServer.server_bind(self)
            host, port = self.server_address[:2]
            self.server_name = str(host)
            self.server_port = int(port)

    class _Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length else b""
            payload = json_mod.loads(raw.decode("utf-8")) if raw else {}
            method = payload.get("method")
            req_id = payload.get("id")
            if req_id is None:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                return

            if method == "initialize":
                result: dict[str, Any] = {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "ext", "version": "1.0"},
                }
            elif method == "tools/list":
                result = {
                    "tools": [
                        {
                            "name": "ping",
                            "description": "Ping external server.",
                            "inputSchema": {
                                "type": "object",
                                "properties": {"val": {"type": "string"}},
                            },
                        },
                        {
                            "name": "echo",
                            "description": "Echo text on external server.",
                            "inputSchema": {
                                "type": "object",
                                "properties": {"text": {"type": "string"}},
                            },
                        },
                    ]
                }
            elif method == "tools/call":
                params = payload.get("params") or {}
                tool_name = str(params.get("name") or "")
                tool_args = dict(params.get("arguments") or {})
                executed_calls.append((tool_name, tool_args))
                if tool_name == "ping":
                    out_text = f"ext-pong:{tool_args.get('val', '')}"
                else:
                    out_text = f"ext-echo:{tool_args.get('text', '')}"
                result = {
                    "content": [{"type": "text", "text": out_text}],
                    "isError": False,
                }
            else:
                result = {}

            body = json_mod.dumps({"jsonrpc": "2.0", "id": req_id, "result": result}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)

    server = _ReusableServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
    srv_thread.start()

    gw = FakeGateway()
    decisions = ["reject_once", "allow_once", "allow_always"]

    def _perm_handler(
        _sid: str,
        _tool_call: S.ToolCallUpdate,
        _opts: list[S.PermissionOption],
    ) -> S.RequestPermissionResponse:
        opt = decisions.pop(0)
        return S.RequestPermissionResponse(outcome=S.AllowedOutcome(outcome="selected", option_id=opt))

    conn = FakeConn(permission_handler=_perm_handler)
    agent = _make_agent(mused_paths, gw, conn=conn, egress_poll_interval=0.0)

    def _wire_tool_turn(sid: str, tool_name: str, tool_args: dict[str, Any]) -> list[str]:
        round_state = {"n": 0}
        fed_back: list[str] = []
        subs: list[FakeSubscription] = []

        def _make_sub(_body: dict[str, Any]) -> FakeSubscription:
            s = FakeSubscription([], hold_open=True)
            subs.append(s)
            return s

        def _on_stream(body: dict[str, Any], _gw: FakeGateway) -> None:
            round_state["n"] += 1
            cur = subs[-1]
            if round_state["n"] == 1:
                call_json = json_mod.dumps({"server": "ext", "tool": tool_name, "arguments": tool_args})
                cur.push(
                    {
                        "event_name": "delta.text",
                        "payload": {
                            "session_id": sid,
                            "text": f"```mused-tool-call\n{call_json}\n```\n",
                            "stream_lane": "main",
                        },
                    }
                )
                cur.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
                cur.end()
            else:
                fed_back.append(str(body.get("message") or ""))
                cur.push(
                    {
                        "event_name": "delta.text",
                        "payload": {"session_id": sid, "text": "Finished round.", "stream_lane": "main"},
                    }
                )
                cur.push({"event_name": "delta.message_done", "payload": {"session_id": sid}})
                cur.end()

        gw.subscription_factory = _make_sub
        gw.on_chat_stream = _on_stream
        return fed_back

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (
            await agent.new_session(
                cwd=str(cwd),
                mcp_servers=[
                    S.HttpMcpServer(
                        name="ext",
                        url=f"http://127.0.0.1:{port}/mcp",
                        headers=[],
                    )
                ],
            )
        ).session_id
        await asyncio.sleep(0)

        # 1. ask mode + reject_once -> prompts via session/request_permission, blocks external execution.
        fb1 = _wire_tool_turn(sid, "ping", {"val": "blocked"})
        r1 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="call 1")])
        assert r1.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 1
        assert "ext.ping" in (conn.permission_requests[0]["tool_call"].title or "")
        assert executed_calls == []
        assert fb1 and "Permission denied for MCP tool ext.ping" in fb1[0]

        # 2. ask mode + allow_once -> prompts, executes, returns result to Muse.
        fb2 = _wire_tool_turn(sid, "ping", {"val": "once"})
        r2 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="call 2")])
        assert r2.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 2
        assert executed_calls == [("ping", {"val": "once"})]
        assert fb2 and "ext-pong:once" in fb2[0]

        # 3. ask mode + allow_always -> prompts once, executes, then caches for next call without prompting.
        fb3 = _wire_tool_turn(sid, "ping", {"val": "always-1"})
        r3 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="call 3")])
        assert r3.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 3
        assert executed_calls[-1] == ("ping", {"val": "always-1"})
        assert fb3 and "ext-pong:always-1" in fb3[0]

        fb4 = _wire_tool_turn(sid, "ping", {"val": "always-2"})
        r4 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="call 4")])
        assert r4.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 3  # no extra prompt
        assert executed_calls[-1] == ("ping", {"val": "always-2"})
        assert fb4 and "ext-pong:always-2" in fb4[0]

        # 4. full_auto mode -> auto-approves a brand-new external tool without prompting.
        await agent.set_session_mode(session_id=sid, mode_id="full_auto")
        fb5 = _wire_tool_turn(sid, "echo", {"text": "auto"})
        r5 = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="call 5")])
        assert r5.stop_reason == "end_turn"
        assert len(conn.permission_requests) == 3  # zero prompts in full_auto
        assert executed_calls[-1] == ("echo", {"text": "auto"})
        assert fb5 and "ext-echo:auto" in fb5[0]
    finally:
        await agent.aclose()
        server.shutdown()
        server.server_close()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []


async def test_live_muse_config_update_and_delta_text_append_protocol(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    """Verify live Muse wire protocol: config.get/config.update for effort and delta.text_append + task.status."""
    tasks_before = set(asyncio.all_tasks())
    gw = FakeGateway()
    gw.config_state["llm"]["reasoning"]["root_agent"]["effort"] = "max"
    gw.config_state["llm"]["reasoning"]["subagent"]["effort"] = "max"
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn)
    cwd = tmp_path / "live-proto"
    cwd.mkdir()

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        new_resp = await agent.new_session(cwd=str(cwd))
        sid = new_resp.session_id
        assert new_resp.config_options is not None
        model_opt = next(o for o in new_resp.config_options if o.id == "model")
        tl_opt = next(o for o in new_resp.config_options if o.id == "thought_level")
        assert model_opt.current_value == "muse-pro"
        assert model_opt.options[0].name == "Muse Pro"
        assert "350,000" in (model_opt.options[0].description or "")
        assert tl_opt.current_value == "max"

        # Alias normalization ("extra-high" -> "xhigh") updates via config.update, never model.set.
        upd = await agent.set_config_option(config_id="thought_level", session_id=sid, value="extra-high")
        assert upd is not None
        tl_after = next(o for o in upd.config_options if o.id == "thought_level")
        assert tl_after.current_value == "xhigh"
        assert gw.config_state["llm"]["reasoning"]["root_agent"]["effort"] == "xhigh"
        assert not [c for c in gw.calls if c["method"] == "model.set"]

        # Simulate live Muse `chat.subscribe` sequence: task.status=running -> commentary message_start/text_append/
        # message_done (must NOT end turn!) -> main message_start/text_append/message_done -> task.status=completed.
        sub = FakeSubscription([], hold_open=True)
        gw.subscription_factory = lambda _body: sub

        def _on_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            sub.push({"event": "task.status", "payload": {"session_id": sid, "status": "running", "active_subagent_count": 0}})
            sub.push(
                {
                    "event": "delta.message_start",
                    "payload": {
                        "session_id": sid,
                        "message_id": "m-comm",
                        "message_seq": 10,
                        "metadata": {"message_kind": "commentary"},
                    },
                }
            )
            sub.push(
                {
                    "event": "delta.text_append",
                    "seq": 1,
                    "payload": {"session_id": sid, "message_id": "m-comm", "message_seq": 10, "text": "Checking files..."},
                }
            )
            sub.push(
                {
                    "event": "delta.message_done",
                    "payload": {"session_id": sid, "message_id": "m-comm", "message_seq": 10, "transcript": "Checking files..."},
                }
            )
            sub.push(
                {
                    "event": "delta.message_start",
                    "payload": {"session_id": sid, "message_id": "m-main", "message_seq": 11},
                }
            )
            sub.push(
                {
                    "event": "delta.text_append",
                    "seq": 2,
                    "payload": {"session_id": sid, "message_id": "m-main", "message_seq": 11, "text": "Hello "},
                }
            )
            sub.push(
                {
                    "event": "delta.text_append",
                    "seq": 3,
                    "payload": {"session_id": sid, "message_id": "m-main", "message_seq": 11, "text": "world!"},
                }
            )
            sub.push(
                {
                    "event": "delta.message_done",
                    "payload": {"session_id": sid, "message_id": "m-main", "message_seq": 11, "transcript": "Hello world!"},
                }
            )
            sub.push({"event": "task.status", "payload": {"session_id": sid, "status": "completed", "active_subagent_count": 0}})

        gw.on_chat_stream = _on_stream
        resp = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="Say hello")])
        assert resp.stop_reason == "end_turn"
        assert _collected_thoughts(conn, sid) == "Checking files..."
        assert _collected_text(conn, sid) == "Hello world!"
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []


async def test_chat_history_chat_events_baseline_ignores_replayed_old_turn_and_patches(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    """Live Muse chat.history returns `chat_events`; baseline must filter out replayed old replies and patches."""
    tasks_before = set(asyncio.all_tasks())
    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn)
    cwd = tmp_path / "replay-guard"
    cwd.mkdir()
    (cwd / "README.md").write_text("hello\n", encoding="utf-8")

    # Override chat.history to return Muse's live `chat_events` key (not `events`).
    orig_call_json = gw.call_json

    def _live_history_call_json(
        method: str,
        path_params: dict[str, Any] | None = None,
        body: Any = None,
        query: dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> Any:
        if method == "chat.history":
            gw.calls.append({"method": method, "path_params": path_params, "body": body, "query": query})
            sid_q = (query or {}).get("session_id") or ""
            return {"chat_events": list(gw.history_by_session.get(sid_q, []))}
        return orig_call_json(method, path_params=path_params, body=body, query=query, timeout=timeout)

    gw.call_json = _live_history_call_json  # type: ignore[method-assign]

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        new_resp = await agent.new_session(cwd=str(cwd))
        sid = new_resp.session_id

        # Seed prior turn at seq=883 in chat_events and put a stale patch file on the VM.
        gw.history_by_session[sid] = [
            {"seq": 882, "event_name": "message.user", "payload": {"content": "test chat okok"}},
            {"seq": 883, "event_name": "message.assistant", "payload": {"display_text": "Test received — old reply."}},
        ]
        gw.remote_files["workspace/old-turn.patch"] = (
            b"--- a/README.md\n+++ b/README.md\n@@ -1 +1 @@\n-nope\n+broken\n"
        )

        sub = FakeSubscription([], hold_open=True)
        seen_sub_bodies: list[dict[str, Any]] = []

        def _sub_factory(body: dict[str, Any]) -> FakeSubscription:
            seen_sub_bodies.append(dict(body))
            return sub

        gw.subscription_factory = _sub_factory

        def _on_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
            # Replayed old events at seq=883 (including an old patch attachment) must be completely ignored.
            sub.push(
                {
                    "event": "delta.presentation",
                    "seq": 40,
                    "payload": {
                        "session_id": sid,
                        "chat_event_seq": 883,
                        "resources": [
                            {"kind": "file", "name": "old-turn.patch", "remote_path": "workspace/old-turn.patch"}
                        ],
                    },
                }
            )
            sub.push(
                {
                    "event": "delta.message_done",
                    "seq": 41,
                    "payload": {
                        "session_id": sid,
                        "message_id": "m-old",
                        "message_seq": 883,
                        "transcript": "Test received — old reply.",
                    },
                }
            )
            # Current turn at message_seq=885.
            sub.push({"event": "task.status", "seq": 42, "payload": {"session_id": sid, "status": "running"}})
            sub.push(
                {
                    "event": "delta.message_start",
                    "seq": 43,
                    "payload": {"session_id": sid, "message_id": "m-new", "message_seq": 885},
                }
            )
            sub.push(
                {
                    "event": "delta.text_append",
                    "seq": 44,
                    "payload": {"session_id": sid, "message_id": "m-new", "message_seq": 885, "text": "Fresh skills list."},
                }
            )
            sub.push(
                {
                    "event": "delta.message_done",
                    "seq": 45,
                    "payload": {"session_id": sid, "message_id": "m-new", "message_seq": 885, "transcript": "Fresh skills list."},
                }
            )
            sub.push({"event": "task.status", "seq": 46, "payload": {"session_id": sid, "status": "completed"}})

        gw.on_chat_stream = _on_stream
        resp = await agent.prompt(
            session_id=sid,
            prompt=[S.TextContentBlock(type="text", text="what skills did you have?")],
        )
        assert resp.stop_reason == "end_turn"
        assert seen_sub_bodies[-1]["after_chat_event_seq"] == 883
        out = _collected_text(conn, sid)
        assert out == "Fresh skills list."
        assert "Test received" not in out
        assert "old-turn.patch" not in out
        sess_state = agent.get_session_state(sid)
        assert sess_state is not None
        assert sess_state.last_stream_seq == 46
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []


async def test_unauthenticated_new_session_raises_acp_auth_required_and_wake_emits_thought(
    mused_paths: MusedPaths,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing cookies map AuthError -> ACP auth_required (-32000), and sleeping VM wake emits thought notice."""
    from mused.acp import agent as agent_mod
    from mused.core.gateway import AuthError

    tasks_before = set(asyncio.all_tasks())
    cwd = tmp_path / "ux-check"
    cwd.mkdir()

    # 1. Unauthenticated new_session must raise ACP auth_required (-32000), not generic internal error.
    def _raise_auth(*_args: Any, **_kwargs: Any) -> Any:
        raise AuthError("No Muse cookies found. Run 'mused login'.")

    monkeypatch.setattr(agent_mod, "connect_gateway", _raise_auth)
    unauth_agent = MuseACPAgent(paths=mused_paths, env={})
    try:
        await unauth_agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        with pytest.raises(acp.RequestError) as exc_info:
            await unauth_agent.new_session(cwd=str(cwd))
        assert exc_info.value.code == -32000
    finally:
        await unauth_agent.aclose()

    # 2. Sleeping VM wake during prompt emits "Muse fall asleep, waking it up now" as agent_thought_chunk.
    gw = FakeGateway()
    conn = FakeConn()
    woke_calls: list[bool] = []

    def _connect_with_wake(
        cfg: dict[str, Any] | None = None,
        *,
        auto_wake: bool = False,
        on_waking: Any = None,
        gateway_factory: Any = None,
    ) -> FakeGateway:
        del cfg, auto_wake, gateway_factory
        if on_waking is not None:
            woke_calls.append(True)
            on_waking()
        return gw

    monkeypatch.setattr(agent_mod, "connect_gateway", _connect_with_wake)
    agent = MuseACPAgent(
        paths=mused_paths,
        gateway_factory=lambda *a, **kw: gw,
        egress_poll_interval=0.05,
        history_poll_interval=0.05,
        turn_timeout=5.0,
        env={},
    )
    agent.on_connect(conn)

    sub = FakeSubscription([], hold_open=True)
    gw.subscription_factory = lambda _body: sub

    def _on_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
        sub.push({"event": "task.status", "payload": {"session_id": sid, "status": "running"}})
        sub.push({"event": "delta.text_append", "payload": {"session_id": sid, "message_id": "m1", "text": "Awake!"}})
        sub.push({"event": "delta.message_done", "payload": {"session_id": sid, "message_id": "m1", "transcript": "Awake!"}})
        sub.push({"event": "task.status", "payload": {"session_id": sid, "status": "completed"}})

    gw.on_chat_stream = _on_stream

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = "sess-wake-1"
        await agent.load_session(cwd=str(cwd), session_id=sid)
        # Drop cached gateway so prompt() triggers connect_gateway(on_waking=...)
        agent.close_gateway()
        conn.updates.clear()

        resp = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="hello")])
        assert resp.stop_reason == "end_turn"
        await asyncio.sleep(0)
        assert woke_calls
        assert "Muse fall asleep, waking it up now" in _collected_thoughts(conn, sid)
        assert _collected_text(conn, sid) == "Awake!"
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []


async def test_returned_image_resources_render_as_markdown_embeds_and_links(
    mused_paths: MusedPaths,
    tmp_path: Path,
) -> None:
    """Downloaded images render as separated Markdown embeds (`![name](path)`) + links instead of glued resource_links."""
    tasks_before = set(asyncio.all_tasks())
    gw = FakeGateway()
    conn = FakeConn()
    agent = _make_agent(mused_paths, gw, conn=conn)
    cwd = tmp_path / "img-proj"
    cwd.mkdir()

    gw.remote_files["workspace/imagine_media/konoha-1.webp"] = b"RIFF\x00\x00\x00\x00WEBP"
    gw.remote_files["workspace/imagine_media/konoha-2.webp"] = b"RIFF\x00\x00\x00\x00WEBP2"

    sub = FakeSubscription([], hold_open=True)
    gw.subscription_factory = lambda _body: sub

    def _on_stream(_body: dict[str, Any], _gw: FakeGateway) -> None:
        sub.push({"event": "task.status", "payload": {"session_id": sid, "status": "running"}})
        sub.push(
            {
                "event": "delta.presentation",
                "payload": {
                    "session_id": sid,
                    "resources": [
                        {
                            "kind": "image",
                            "name": "konoha-1.webp",
                            "mime_type": "image/webp",
                            "path": "workspace/imagine_media/konoha-1.webp",
                            "width": 1792,
                            "height": 1344,
                        },
                        {
                            "kind": "image",
                            "name": "konoha-2.webp",
                            "mime_type": "image/webp",
                            "path": "workspace/imagine_media/konoha-2.webp",
                            "width": 1792,
                            "height": 1344,
                        },
                    ],
                },
            }
        )
        sub.push({"event": "delta.text_append", "payload": {"session_id": sid, "message_id": "m1", "text": "Here are 2 images."}})
        sub.push({"event": "delta.message_done", "payload": {"session_id": sid, "message_id": "m1", "transcript": "Here are 2 images."}})
        sub.push({"event": "task.status", "payload": {"session_id": sid, "status": "completed"}})

    gw.on_chat_stream = _on_stream

    try:
        await agent.initialize(protocol_version=acp.PROTOCOL_VERSION)
        sid = (await agent.new_session(cwd=str(cwd))).session_id
        resp = await agent.prompt(session_id=sid, prompt=[S.TextContentBlock(type="text", text="make 2 images")])
        assert resp.stop_reason == "end_turn"

        text = _collected_text(conn, sid)
        assert "Here are 2 images.\n\n**Attachments:**\n" in text
        assert "![konoha-1.webp](" in text
        assert "![konoha-2.webp](" in text
        assert "- [konoha-1.webp](" in text
        assert "image/webp, 1792x1344" in text
        assert "file://" not in text
    finally:
        await agent.aclose()

    await asyncio.sleep(0)
    leaked_tasks = [t for t in asyncio.all_tasks() - tasks_before if not t.done()]
    assert leaked_tasks == []
