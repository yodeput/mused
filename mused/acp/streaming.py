"""Live Muse delta_stream turn runner, history-polling fallback, and Sentinel approval watcher."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import threading
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import acp.schema as S

from mused.acp.mcp_bridge import ToolCallStreamFilter
from mused.acp.permissions import PermissionGate
from mused.core.media import (
    STREAM_CAPABILITIES,
    PlainTextChoiceStreamFilter,
    collect_turn_reply,
    compute_safe_remainder,
    download_reply_resources,
    event_session_id,
    event_text,
    extract_transcript_text,
    extract_widget_choices,
    is_commentary_payload,
    is_main_stream_surface,
    latest_commentary_after,
    latest_streaming_reply,
    parse_delta_resources,
)

log = logging.getLogger("mused.acp.streaming")

_STREAM_EOF = object()


@dataclass(frozen=True)
class _StreamError:
    exc: BaseException


@dataclass
class TurnResult:
    """Structured outcome of a single Muse streaming/polling turn."""

    text: str = ""
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    resources: list[dict[str, Any]] = field(default_factory=list)
    suggestions: list[str] = field(default_factory=list)
    cancelled: bool = False
    used_fallback: bool = False
    last_stream_seq: int = 0


# ---------------------------------------------------------------------------
# Strict Sentinel egress approval filtering & mapping
# ---------------------------------------------------------------------------


def _parse_trace_dict(raw: Any) -> Mapping[str, Any]:
    if isinstance(raw, Mapping):
        return raw
    if isinstance(raw, str) and raw.strip().startswith("{"):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        if isinstance(parsed, Mapping):
            return parsed
    return {}


def approval_id_of(approval: Mapping[str, Any]) -> str:
    """Return the canonical approval identifier from a Sentinel approval payload."""
    for key in ("approval_id", "id"):
        val = approval.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return ""


def approval_matches_session(
    approval: Mapping[str, Any],
    target_session_id: str,
    *,
    root_agent_id: str | None = None,
) -> bool:
    """Strictly verify an egress approval belongs to ``target_session_id``.

    Approvals with missing trace/session metadata or belonging to another
    session/thread ALWAYS return ``False`` so cross-session approvals never leak.
    """
    if not isinstance(approval, Mapping):
        return False
    target = str(target_session_id or "").strip()
    target_root = str(root_agent_id or "").strip() if root_agent_id else ""
    if not target and not target_root:
        return False

    trace = _parse_trace_dict(approval.get("runtime_request_trace"))
    meta = _parse_trace_dict(approval.get("metadata"))

    session_candidates: list[str] = []
    for container in (trace, approval, meta):
        for key in ("thread_id", "session_id", "chat_id"):
            val = container.get(key)
            if isinstance(val, str) and val.strip():
                session_candidates.append(val.strip())

    root_candidates: list[str] = []
    for container in (trace, approval, meta):
        val = container.get("root_agent_id")
        if isinstance(val, str) and val.strip():
            root_candidates.append(val.strip())

    if session_candidates:
        return bool(target and target in session_candidates)
    return bool(target_root and target_root in root_candidates)


def extract_pending_approvals(payload: Any) -> list[dict[str, Any]]:
    """Extract pending Sentinel approval records from an ``egress.approvals`` response."""
    raw_items: list[Any]
    if isinstance(payload, list):
        raw_items = payload
    elif isinstance(payload, Mapping):
        for key in ("approvals", "pending", "items"):
            val = payload.get(key)
            if isinstance(val, list):
                raw_items = val
                break
        else:
            raw_items = []
    else:
        raw_items = []

    pending: list[dict[str, Any]] = []
    for item in raw_items:
        if not isinstance(item, Mapping):
            continue
        status = str(item.get("status") or "pending").strip().lower()
        if status and status != "pending":
            continue
        if approval_id_of(item):
            pending.append(dict(item))
    return pending


def map_egress_decision(option_id: str) -> dict[str, Any]:
    """Translate an ACP permission option ID into a Muse ``egress.approval.decide`` body."""
    cleaned = str(option_id or "").strip().lower()
    if cleaned in ("allow", "allow_once", "once"):
        return {"decision": "allow_once"}
    if cleaned in ("allow_session", "session"):
        return {"decision": "allow_session", "scope": "session"}
    if cleaned in ("allow_always", "always", "domain"):
        return {"decision": "allow_always", "scope": "domain"}
    if cleaned in ("reject", "deny", "reject_once", "deny_once"):
        return {"decision": "reject_once"}
    if cleaned in ("reject_always", "deny_always"):
        return {"decision": "reject_always", "scope": "domain"}
    return {"decision": cleaned or "reject_once"}


def format_approval_title(approval: Mapping[str, Any]) -> str:
    """Build a human-readable ACP permission title from a Muse Sentinel approval."""
    method = str(approval.get("method") or approval.get("http_method") or "").strip().upper()
    url = str(approval.get("url") or "").strip()
    domain = str(
        approval.get("domain") or approval.get("host") or approval.get("target") or ""
    ).strip()
    target = url or domain or approval_id_of(approval) or "network request"
    if method and url:
        return f"Approve Muse egress: {method} {target}"
    return f"Approve Muse egress: {target}"


class EgressApprovalWatcher:
    """Session-scoped background watcher that bridges Muse Sentinel approvals to ACP."""

    def __init__(
        self,
        *,
        gw: Any,
        acp_session_id: str,
        muse_session_id: str,
        conn: Any,
        permissions: PermissionGate,
        cancel_ev: asyncio.Event,
        emit_text: Callable[[str], Awaitable[None]],
        poll_interval: float = 1.0,
        root_agent_id: str | None = None,
    ) -> None:
        self._gw = gw
        self._acp_session_id = acp_session_id
        self._muse_session_id = muse_session_id
        self._conn = conn
        self._permissions = permissions
        self._cancel_ev = cancel_ev
        self._emit_text = emit_text
        self._poll_interval = float(poll_interval)
        self._root_agent_id = root_agent_id
        self._stop_ev = asyncio.Event()
        self._seen_ids: set[str] = set()
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        """Start the watcher task on the active event loop if polling is enabled."""
        if self._poll_interval <= 0 or self._task is not None:
            return
        self._task = asyncio.create_task(self._run(), name=f"mused-egress-{self._acp_session_id[:8]}")

    async def stop(self) -> None:
        """Cancel and await the watcher task so zero background tasks leak."""
        self._stop_ev.set()
        task = self._task
        self._task = None
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _sleep_or_stop(self, duration: float) -> bool:
        """Return True if stop or cancel fired before ``duration`` elapsed."""
        if self._stop_ev.is_set() or self._cancel_ev.is_set():
            return True
        stop_wait = asyncio.create_task(self._stop_ev.wait())
        cancel_wait = asyncio.create_task(self._cancel_ev.wait())
        try:
            done, pending = await asyncio.wait(
                {stop_wait, cancel_wait},
                timeout=max(0.005, duration),
                return_when=asyncio.FIRST_COMPLETED,
            )
        except BaseException:
            for t in (stop_wait, cancel_wait):
                if not t.done():
                    t.cancel()
            await asyncio.gather(stop_wait, cancel_wait, return_exceptions=True)
            raise
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        return bool(done) or self._stop_ev.is_set() or self._cancel_ev.is_set()

    async def _handle_approval(self, approval: dict[str, Any]) -> None:
        aid = approval_id_of(approval)
        if not aid or aid in self._seen_ids:
            return
        self._seen_ids.add(aid)

        title = format_approval_title(approval)
        decision = await self._permissions.check(
            self._acp_session_id,
            "muse_egress",
            conn=self._conn,
            title=title,
            kind="fetch",
            tool_call_id=f"egress-{aid}",
            raw_input=approval,
            cancel_ev=self._cancel_ev,
        )
        if decision.cancelled or self._stop_ev.is_set() or self._cancel_ev.is_set():
            return

        if decision.option_id == "unsupported":
            await self._emit_text(
                f"\n[Muse Sentinel Approval Required] {title}\n"
                f"Approval ID: `{aid}` — run `/approve {aid} allow_once` or `/approve {aid} reject_once`.\n"
            )
            return

        body = map_egress_decision(decision.option_id)
        try:
            await asyncio.to_thread(
                self._gw.call_json,
                "egress.approval.decide",
                {"approval_id": aid},
                body,
            )
        except Exception as exc:  # noqa: BLE001
            log.warning("Failed to submit egress approval decision for %s: %s", aid, exc)

    async def _run(self) -> None:
        while not self._stop_ev.is_set() and not self._cancel_ev.is_set():
            try:
                raw = await asyncio.to_thread(
                    self._gw.call_json,
                    "egress.approvals",
                    timeout=5.0,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.debug("egress.approvals poll error: %s", exc)
                raw = None

            if raw is not None and not self._stop_ev.is_set() and not self._cancel_ev.is_set():
                for item in extract_pending_approvals(raw):
                    if self._stop_ev.is_set() or self._cancel_ev.is_set():
                        break
                    if not approval_matches_session(
                        item,
                        self._muse_session_id,
                        root_agent_id=self._root_agent_id,
                    ):
                        continue
                    try:
                        await self._handle_approval(item)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:  # noqa: BLE001
                        aid = approval_id_of(item)
                        title = format_approval_title(item)
                        log.warning(
                            "Error handling Sentinel approval %s; falling back to /approve: %s",
                            aid,
                            exc,
                        )
                        with contextlib.suppress(Exception):
                            await self._emit_text(
                                f"\n[Muse Sentinel Approval Required] {title}\n"
                                f"Approval ID: `{aid}` — run `/approve {aid} allow_once` "
                                f"or `/approve {aid} reject_once`.\n"
                            )

            if await self._sleep_or_stop(self._poll_interval):
                break


# ---------------------------------------------------------------------------
# Live streaming helpers
# ---------------------------------------------------------------------------


def _merge_resources(
    existing: list[dict[str, Any]],
    incoming: Sequence[Mapping[str, Any]],
) -> None:
    seen = {
        str(item.get("remote_path") or item.get("uri") or item.get("name") or "")
        for item in existing
    }
    for res in incoming:
        key = str(res.get("remote_path") or res.get("uri") or res.get("name") or "")
        if key and key not in seen:
            seen.add(key)
            existing.append(dict(res))


def _extract_history_events(raw: Any) -> list[Any]:
    if isinstance(raw, list):
        return raw
    if isinstance(raw, Mapping):
        for key in ("chat_events", "events", "messages", "items"):
            val = raw.get(key)
            if isinstance(val, list):
                return val
    return []


def _extract_delta_text(payload: Mapping[str, Any]) -> str:
    for key in ("delta", "text", "content", "chunk", "display_text"):
        val = payload.get(key)
        if isinstance(val, str) and val:
            return val
    return ""


def _extract_subagent_count(ev_name: str, payload: Mapping[str, Any], current: int) -> int:
    for container in (
        payload,
        payload.get("session") if isinstance(payload.get("session"), Mapping) else {},
        payload.get("metadata") if isinstance(payload.get("metadata"), Mapping) else {},
    ):
        val = container.get("active_subagent_count")
        if isinstance(val, int) and not isinstance(val, bool):
            return max(0, val)

    lowered = ev_name.lower()
    if lowered in ("subagent.started", "delta.subagent_start", "subagent.start"):
        return current + 1
    if lowered in (
        "subagent.completed",
        "subagent.failed",
        "subagent.cancelled",
        "delta.subagent_done",
        "delta.subagent_end",
    ):
        return max(0, current - 1)
    return current


def _tool_id_from_payload(payload: Mapping[str, Any]) -> str:
    for key in ("tool_call_id", "call_id", "id", "invocation_id", "message_id"):
        val = payload.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return "muse-tool"


def _tool_title_from_payload(payload: Mapping[str, Any]) -> str:
    for key in ("title", "detail", "name", "tool", "tool_name", "tool_type"):
        val = payload.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return "Muse tool"


async def _queue_get_or_cancel(
    event_queue: asyncio.Queue[Any],
    cancel_ev: asyncio.Event,
    *,
    timeout: float,
) -> tuple[bool, Any]:
    """Wait for an item from ``event_queue`` or ``cancel_ev``.

    Returns ``(cancelled_or_timeout, item)`` where ``item`` is ``None`` on timeout
    or cancellation. Always cancels and awaits pending tasks cleanly.
    """
    if cancel_ev.is_set():
        return (True, None)
    if not event_queue.empty():
        return (False, event_queue.get_nowait())

    get_task = asyncio.create_task(event_queue.get())
    cancel_task = asyncio.create_task(cancel_ev.wait())
    try:
        done, pending = await asyncio.wait(
            {get_task, cancel_task},
            timeout=max(0.01, timeout),
            return_when=asyncio.FIRST_COMPLETED,
        )
    except BaseException:
        for t in (get_task, cancel_task):
            if not t.done():
                t.cancel()
        await asyncio.gather(get_task, cancel_task, return_exceptions=True)
        raise

    for t in pending:
        t.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)

    if cancel_task in done and cancel_ev.is_set():
        if get_task in done and not get_task.cancelled():
            _ = get_task.exception()
        return (True, None)

    if get_task in done and not get_task.cancelled():
        return (False, get_task.result())

    return (False, None)


def _subscription_pump(
    sub: Any,
    loop: asyncio.AbstractEventLoop,
    event_queue: asyncio.Queue[Any],
    stop_thread_ev: threading.Event,
) -> None:
    """Background reader pumping NDJSON events from a blocking ``Subscription`` into asyncio."""

    def _enqueue(item: Any) -> None:
        if loop.is_closed():
            return
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(event_queue.put_nowait, item)

    try:
        while not stop_thread_ev.is_set():
            try:
                ev = sub.next_json(timeout=0.15)
            except StopIteration:
                _enqueue(_STREAM_EOF)
                return
            except BaseException as exc:  # noqa: BLE001
                if not stop_thread_ev.is_set():
                    _enqueue(_StreamError(exc))
                return
            if ev is not None:
                _enqueue(ev)
    finally:
        with contextlib.suppress(Exception):
            sub.close()


async def _poll_history_until_done(
    *,
    gw: Any,
    muse_session_id: str,
    baseline: int,
    streamed_raw: list[str],
    tool_filter: ToolCallStreamFilter,
    choice_filter: PlainTextChoiceStreamFilter,
    collected_resources: list[dict[str, Any]],
    emit_visible: Callable[[str], Awaitable[None]],
    emit_thought: Callable[[str], Awaitable[None]],
    cancel_ev: asyncio.Event,
    poll_interval: float,
    deadline: float,
) -> bool:
    """History-polling fallback after a live stream drop or unavailable subscription.

    Returns True if completed cleanly, False if cancelled or timed out.
    """
    last_commentary_seq = int(baseline)
    interval = max(0.01, float(poll_interval))

    while not cancel_ev.is_set():
        try:
            raw = await asyncio.to_thread(
                gw.call_json,
                "chat.history",
                None,
                None,
                {"session_id": muse_session_id, "limit": 50},
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            log.debug("history fallback poll error: %s", exc)
            raw = {}

        if cancel_ev.is_set():
            return False

        events = _extract_history_events(raw)

        commentary = latest_commentary_after(events, last_commentary_seq)
        if commentary is not None:
            last_commentary_seq, ctext = commentary
            await emit_thought(ctext)

        reply = collect_turn_reply(events, baseline)
        if reply is not None:
            choices = reply.get("choices") or {}
            if choices:
                choice_filter.choices.update(choices)
            _merge_resources(collected_resources, reply.get("resources") or [])

            final_text = str(reply.get("text") or "")
            remainder = compute_safe_remainder("".join(streamed_raw), final_text)
            if remainder:
                streamed_raw.append(remainder)
                vis = choice_filter.feed(tool_filter.feed(remainder))
                if vis:
                    await emit_visible(vis)

            tail_tool = tool_filter.flush()
            tail_choice = (choice_filter.feed(tail_tool) if tail_tool else "") + choice_filter.flush()
            if tail_choice:
                await emit_visible(tail_choice)
            return True

        streaming = latest_streaming_reply(events, baseline)
        if streaming is not None:
            partial = streaming[1]
            rem = compute_safe_remainder("".join(streamed_raw), partial)
            if rem:
                streamed_raw.append(rem)
                vis = choice_filter.feed(tool_filter.feed(rem))
                if vis:
                    await emit_visible(vis)

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            tail_tool = tool_filter.flush()
            tail_choice = (choice_filter.feed(tail_tool) if tail_tool else "") + choice_filter.flush()
            if tail_choice:
                await emit_visible(tail_choice)
            return False

        cancel_wait = asyncio.create_task(cancel_ev.wait())
        try:
            _done, pending = await asyncio.wait(
                {cancel_wait},
                timeout=min(interval, remaining),
            )
        except BaseException:
            if not cancel_wait.done():
                cancel_wait.cancel()
            await asyncio.gather(cancel_wait, return_exceptions=True)
            raise
        if pending:
            cancel_wait.cancel()
            await asyncio.gather(cancel_wait, return_exceptions=True)

    return False


async def run_muse_turn(
    *,
    gw: Any,
    conn: Any,
    acp_session_id: str,
    muse_session_id: str,
    message: str,
    permissions: PermissionGate,
    cancel_ev: asyncio.Event,
    client_supports_prompt_suggestions: bool = False,
    download_dir: Path | str | None = None,
    egress_poll_interval: float = 1.0,
    history_poll_interval: float = 0.5,
    turn_timeout: float = 600.0,
    root_agent_id: str | None = None,
    after_stream_seq: int = 0,
) -> TurnResult:
    """Send a prompt to Muse and stream live delta updates (with automatic polling fallback)."""
    loop = asyncio.get_running_loop()
    deadline = time.monotonic() + max(1.0, float(turn_timeout))

    tool_filter = ToolCallStreamFilter()
    choice_filter = PlainTextChoiceStreamFilter(
        strip_when_native=client_supports_prompt_suggestions
    )
    streamed_raw: list[str] = []
    emitted_visible: list[str] = []
    collected_resources: list[dict[str, Any]] = []
    started_vm_tools: set[str] = set()

    async def _send_update(update: Any) -> None:
        if conn is None or not hasattr(conn, "session_update"):
            return
        await conn.session_update(session_id=acp_session_id, update=update)

    async def _emit_visible(text: str) -> None:
        if not text:
            return
        emitted_visible.append(text)
        await _send_update(
            S.AgentMessageChunk(
                session_update="agent_message_chunk",
                content=S.TextContentBlock(type="text", text=text),
            )
        )

    async def _emit_thought(text: str) -> None:
        if not text:
            return
        await _send_update(
            S.AgentThoughtChunk(
                session_update="agent_thought_chunk",
                content=S.TextContentBlock(type="text", text=text),
            )
        )

    # 1. Establish history baseline before sending the prompt.
    baseline = 0
    try:
        prior = await asyncio.to_thread(
            gw.call_json,
            "chat.history",
            None,
            None,
            {"session_id": muse_session_id, "limit": 10},
        )
        prior_events = _extract_history_events(prior)
        baseline = max((int(ev.get("seq") or 0) for ev in prior_events if isinstance(ev, Mapping)), default=0)
    except Exception:  # noqa: BLE001
        baseline = 0

    if cancel_ev.is_set():
        return TurnResult(cancelled=True, last_stream_seq=int(after_stream_seq))

    # 2. Open live subscription before chat.stream so early deltas are never missed.
    last_stream_seq = max(0, int(after_stream_seq))
    sub: Any = None
    if hasattr(gw, "open_subscription"):
        try:
            sub = await asyncio.to_thread(
                gw.open_subscription,
                "chat.subscribe",
                None,
                {
                    "after_stream_seq": last_stream_seq,
                    "after_chat_event_seq": baseline,
                    "session_id": muse_session_id,
                    "capabilities": list(STREAM_CAPABILITIES),
                },
            )
        except Exception as exc:  # noqa: BLE001
            log.debug("chat.subscribe unavailable, will use history polling: %s", exc)
            sub = None

    # 3. Start egress approval watcher (strictly filtered to muse_session_id).
    watcher = EgressApprovalWatcher(
        gw=gw,
        acp_session_id=acp_session_id,
        muse_session_id=muse_session_id,
        conn=conn,
        permissions=permissions,
        cancel_ev=cancel_ev,
        emit_text=_emit_visible,
        poll_interval=egress_poll_interval,
        root_agent_id=root_agent_id,
    )
    watcher.start()

    stop_thread_ev = threading.Event()
    pump_thread: threading.Thread | None = None
    event_queue: asyncio.Queue[Any] = asyncio.Queue()

    used_fallback = False
    turn_done = False
    done_pending_subagents = False
    active_subagent_count = 0
    saw_task_status = False
    task_running = False
    turn_started = False
    msg_is_commentary: dict[str, bool] = {}
    msg_streamed_thought: dict[str, bool] = {}
    active_messages: set[str] = set()
    seen_delta_seqs: set[tuple[str, int]] = set()
    last_main_msg_id: str | None = None

    async def _emit_main_text(msg_id: str, text: str) -> None:
        nonlocal last_main_msg_id
        if not text:
            return
        if msg_id and last_main_msg_id and msg_id != last_main_msg_id and streamed_raw:
            tail = "".join(streamed_raw[-2:])
            sep = "" if tail.endswith("\n\n") else ("\n" if tail.endswith("\n") else "\n\n")
            if sep:
                streamed_raw.append(sep)
                vis_sep = choice_filter.feed(tool_filter.feed(sep))
                if vis_sep:
                    await _emit_visible(vis_sep)
            text = text.lstrip("\n")
            if not text:
                return
        if msg_id:
            last_main_msg_id = msg_id
        streamed_raw.append(text)
        vis = choice_filter.feed(tool_filter.feed(text))
        if vis:
            await _emit_visible(vis)

    try:
        if sub is not None:
            pump_thread = threading.Thread(
                target=_subscription_pump,
                args=(sub, loop, event_queue, stop_thread_ev),
                name=f"mused-sub-{muse_session_id[:8]}",
                daemon=True,
            )
            pump_thread.start()

        # 4. Dispatch prompt to Muse.
        stream_body: dict[str, Any] = {
            "message": message,
            "capabilities": list(STREAM_CAPABILITIES),
        }
        if muse_session_id:
            stream_body["session_id"] = muse_session_id
        if hasattr(gw, "open_stream"):
            await asyncio.to_thread(gw.open_stream, "chat.stream", None, stream_body)
        else:
            await asyncio.to_thread(gw.call_json, "chat.stream", None, stream_body)

        # 5. Consume live delta_stream events until completion, drop, or cancel.
        if sub is not None:
            while not cancel_ev.is_set() and not turn_done:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break

                cancelled, item = await _queue_get_or_cancel(
                    event_queue,
                    cancel_ev,
                    timeout=min(0.25, remaining),
                )
                if cancelled or cancel_ev.is_set():
                    break
                if item is None:
                    continue

                if item is _STREAM_EOF or isinstance(item, _StreamError):
                    if done_pending_subagents:
                        turn_done = True
                    else:
                        used_fallback = True
                    break

                if not isinstance(item, Mapping):
                    continue

                ev_dict = dict(item)
                ev_name = str(ev_dict.get("event_name") or ev_dict.get("event") or "").strip()
                raw_payload = ev_dict.get("payload")
                payload: dict[str, Any] = dict(raw_payload) if isinstance(raw_payload, Mapping) else ev_dict

                outer_seq = ev_dict.get("seq")
                if isinstance(outer_seq, int) and not isinstance(outer_seq, bool) and outer_seq > last_stream_seq:
                    last_stream_seq = outer_seq

                ev_sid = event_session_id(ev_dict)
                if ev_sid and muse_session_id and ev_sid != muse_session_id:
                    continue

                low_ev = ev_name.lower()

                # Drop historical replayed chat/delta events at or before this turn's baseline
                # BEFORE harvesting widget choices or downloadable attachments (e.g. old .patch files).
                if baseline > 0:
                    chat_seq = int(payload.get("chat_event_seq") or payload.get("message_seq") or 0)
                    if not chat_seq and low_ev in ("message.user", "message.assistant"):
                        chat_seq = int(payload.get("seq") or 0)
                    if chat_seq and chat_seq <= baseline:
                        continue

                # Harvest widget choices & attachments only from current-turn events.
                choices = extract_widget_choices(payload)
                if choices:
                    choice_filter.choices.update(choices)
                _merge_resources(collected_resources, parse_delta_resources(ev_dict))

                # Track active subagent count.
                active_subagent_count = _extract_subagent_count(ev_name, payload, active_subagent_count)
                if done_pending_subagents and active_subagent_count == 0 and not task_running:
                    turn_done = True
                    break

                # Task lifecycle status from Muse VM (`task.status`).
                if low_ev == "task.status":
                    st_val = str(payload.get("status") or "").strip().lower()
                    if st_val == "running":
                        saw_task_status = True
                        task_running = True
                        turn_started = True
                    elif st_val in ("completed", "interrupted", "errored", "shutdown"):
                        saw_task_status = True
                        task_running = False
                        if st_val == "interrupted" and cancel_ev.is_set():
                            break
                        if turn_started:
                            if active_subagent_count > 0:
                                done_pending_subagents = True
                            elif not active_messages:
                                tail_tool = tool_filter.flush()
                                tail_choice = (
                                    (choice_filter.feed(tail_tool) if tail_tool else "")
                                    + choice_filter.flush()
                                )
                                if tail_choice:
                                    await _emit_visible(tail_choice)
                                turn_done = True
                                break
                    continue

                # Track message starts (live Muse sends `delta.message_start` with commentary metadata).
                if low_ev == "delta.message_start":
                    if not is_main_stream_surface(payload):
                        continue
                    msg_seq = int(payload.get("message_seq") or 0)
                    if msg_seq and msg_seq <= baseline:
                        continue
                    turn_started = True
                    msg_id = str(payload.get("message_id") or "")
                    if msg_id:
                        active_messages.add(msg_id)
                        msg_is_commentary[msg_id] = is_commentary_payload(payload)
                    continue

                # Thoughts / interim commentary
                if low_ev in ("delta.thinking", "delta.thought", "delta.reasoning", "delta.commentary"):
                    turn_started = True
                    txt = _extract_delta_text(payload)
                    if txt:
                        await _emit_thought(txt)
                    continue

                # Muse VM internal tool calls
                if low_ev in ("delta.tool_start", "delta.tool_call", "delta.tool_use", "tool.start", "tool_call.started"):
                    if not is_main_stream_surface(payload):
                        continue
                    turn_started = True
                    tc_id = _tool_id_from_payload(payload)
                    started_vm_tools.add(tc_id)
                    await _send_update(
                        S.ToolCallStart(
                            session_update="tool_call",
                            tool_call_id=tc_id,
                            title=_tool_title_from_payload(payload),
                            kind="other",
                            status="in_progress",
                            raw_input=payload.get("input") or payload.get("arguments"),
                        )
                    )
                    continue

                if low_ev in ("delta.tool_done", "delta.tool_result", "delta.tool_end", "tool.result", "tool.end", "tool_call.completed"):
                    if not is_main_stream_surface(payload):
                        continue
                    tc_id = _tool_id_from_payload(payload)
                    if tc_id not in started_vm_tools:
                        started_vm_tools.add(tc_id)
                        await _send_update(
                            S.ToolCallStart(
                                session_update="tool_call",
                                tool_call_id=tc_id,
                                title=_tool_title_from_payload(payload),
                                kind="other",
                                status="in_progress",
                            )
                        )
                    raw_status = str(payload.get("status") or "completed").strip().lower()
                    res_obj = payload.get("result")
                    res_failed = isinstance(res_obj, Mapping) and res_obj.get("success") is False
                    status = (
                        "failed"
                        if raw_status in ("failed", "error") or payload.get("is_error") or res_failed
                        else "completed"
                    )
                    output = payload.get("output") or payload.get("result") or payload.get("text")
                    content_blocks = None
                    if isinstance(output, str) and output:
                        content_blocks = [
                            S.ContentToolCallContent(
                                type="content",
                                content=S.TextContentBlock(type="text", text=output),
                            )
                        ]
                    await _send_update(
                        S.ToolCallProgress(
                            session_update="tool_call_update",
                            tool_call_id=tc_id,
                            status=status,
                            content=content_blocks,
                            raw_output=output,
                        )
                    )
                    continue

                # Main & commentary text deltas (live Muse sends `delta.text_append`).
                if low_ev in ("delta.text_append", "delta.text", "delta.content", "delta.chunk"):
                    msg_seq = int(payload.get("message_seq") or 0)
                    if msg_seq and msg_seq <= baseline:
                        continue
                    msg_id = str(payload.get("message_id") or "")
                    d_seq = int(ev_dict.get("seq") or payload.get("seq") or 0)
                    if msg_id and d_seq:
                        dk = (msg_id, d_seq)
                        if dk in seen_delta_seqs:
                            continue
                        seen_delta_seqs.add(dk)
                    turn_started = True
                    is_comm = msg_is_commentary.get(msg_id, is_commentary_payload(payload))
                    if is_comm:
                        txt = _extract_delta_text(payload)
                        if txt:
                            if msg_id:
                                msg_streamed_thought[msg_id] = True
                            await _emit_thought(txt)
                    elif is_main_stream_surface(payload):
                        txt = _extract_delta_text(payload)
                        if txt:
                            await _emit_main_text(msg_id, txt)
                    continue

                # Canonical persisted assistant message (if not already streamed via deltas).
                if low_ev == "message.assistant":
                    ev_seq = int(payload.get("seq") or ev_dict.get("seq") or 0)
                    if ev_seq and ev_seq <= baseline:
                        continue
                    msg_id = str(payload.get("message_id") or "")
                    is_comm = msg_is_commentary.get(msg_id, is_commentary_payload(payload))
                    txt = event_text({"payload": payload})
                    if is_comm:
                        if txt and not msg_streamed_thought.get(msg_id, False):
                            if msg_id:
                                msg_streamed_thought[msg_id] = True
                            await _emit_thought(txt)
                    elif txt and is_main_stream_surface(payload):
                        turn_started = True
                        rem = compute_safe_remainder("".join(streamed_raw), txt)
                        if rem:
                            await _emit_main_text(msg_id, rem)
                    continue

                # Turn / message completion
                if low_ev in ("delta.message_done", "delta.turn_done", "chat.done", "turn.completed"):
                    done_msg_id = ""
                    if low_ev == "delta.message_done":
                        if not is_main_stream_surface(payload):
                            continue
                        msg_seq = int(payload.get("message_seq") or 0)
                        if msg_seq and msg_seq <= baseline:
                            continue
                        done_msg_id = str(payload.get("message_id") or "")
                        active_messages.discard(done_msg_id)
                        is_comm = msg_is_commentary.get(done_msg_id, is_commentary_payload(payload))
                        canonical = extract_transcript_text(payload) or event_text(ev_dict)
                        if is_comm:
                            if canonical and not msg_streamed_thought.get(done_msg_id, False):
                                if done_msg_id:
                                    msg_streamed_thought[done_msg_id] = True
                                await _emit_thought(canonical)
                            # Commentary completion never ends the turn; wait for the actual reply / task.status.
                            continue
                    else:
                        canonical = extract_transcript_text(payload) or event_text(ev_dict)

                    if canonical:
                        rem = compute_safe_remainder("".join(streamed_raw), canonical)
                        if rem:
                            await _emit_main_text(done_msg_id, rem)

                    if low_ev == "delta.message_done" and saw_task_status and task_running:
                        # Live Muse task is still running (may emit tool calls or another reply part).
                        continue

                    tail_tool = tool_filter.flush()
                    tail_choice = (choice_filter.feed(tail_tool) if tail_tool else "") + choice_filter.flush()
                    if tail_choice:
                        await _emit_visible(tail_choice)

                    if active_subagent_count > 0:
                        done_pending_subagents = True
                    else:
                        turn_done = True
                        break
        else:
            used_fallback = True

        # 6. Automatic history-polling fallback on socket drop or missing subscription.
        if used_fallback and not cancel_ev.is_set() and not turn_done:
            await _poll_history_until_done(
                gw=gw,
                muse_session_id=muse_session_id,
                baseline=baseline,
                streamed_raw=streamed_raw,
                tool_filter=tool_filter,
                choice_filter=choice_filter,
                collected_resources=collected_resources,
                emit_visible=_emit_visible,
                emit_thought=_emit_thought,
                cancel_ev=cancel_ev,
                poll_interval=history_poll_interval,
                deadline=deadline,
            )

        # Flush any buffered tail if turn ended without explicit flush.
        if not cancel_ev.is_set():
            tail_tool = tool_filter.flush()
            tail_choice = (choice_filter.feed(tail_tool) if tail_tool else "") + choice_filter.flush()
            if tail_choice:
                await _emit_visible(tail_choice)

        # 7. Emit native prompt_suggestions_update chips when client advertises support.
        suggestions: list[str] = []
        if not cancel_ev.is_set() and client_supports_prompt_suggestions:
            for label in choice_filter.emitted_choices:
                if label and label not in suggestions:
                    suggestions.append(label)
            if not suggestions and choice_filter.choices:
                for label_list in choice_filter.choices.values():
                    for label in label_list:
                        if label and label not in suggestions:
                            suggestions.append(label)
            if suggestions:
                await _send_update(
                    S.SessionUpdatePromptSuggestionsUpdate(
                        session_update="prompt_suggestions_update",
                        suggestions=[
                            S.PromptSuggestion(
                                prompt=[S.TextContentBlock(type="text", text=label)]
                            )
                            for label in suggestions
                        ],
                    )
                )

        # 8. Auto-download reply attachments.
        downloaded_resources: list[dict[str, Any]] = []
        if not cancel_ev.is_set() and collected_resources:
            downloaded_resources = await asyncio.to_thread(
                download_reply_resources,
                gw,
                collected_resources,
                session_id=muse_session_id,
                download_dir=download_dir,
            )

        return TurnResult(
            text="".join(emitted_visible),
            tool_calls=list(tool_filter.calls),
            resources=downloaded_resources,
            suggestions=suggestions,
            cancelled=cancel_ev.is_set(),
            used_fallback=used_fallback,
            last_stream_seq=last_stream_seq,
        )
    finally:
        # Clean teardown of egress approval watcher & subscription pump thread.
        stop_thread_ev.set()
        if sub is not None:
            with contextlib.suppress(Exception):
                sub.close()
        await watcher.stop()
        if pump_thread is not None and pump_thread.is_alive():
            await asyncio.to_thread(pump_thread.join, 1.0)


__all__ = [
    "EgressApprovalWatcher",
    "TurnResult",
    "approval_id_of",
    "approval_matches_session",
    "extract_pending_approvals",
    "format_approval_title",
    "map_egress_decision",
    "run_muse_turn",
]
