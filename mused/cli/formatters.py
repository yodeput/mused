"""Strictly plain-text formatters and JSON serializer for the mused CLI.

Zero TUI widgets, zero ANSI escape sequences, zero Unicode progress-bar art.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

from mused.core.media import format_size
from mused.core.usage import format_reset_countdown

_RESET_DATE_RE = re.compile(r"\bon\s+([A-Z][a-z]{2,8}\s+\d{1,2}(?:,\s*\d{4})?)\b")


def format_json(data: Any) -> str:
    """Serialize data as indented UTF-8 JSON with credential-like keys redacted."""
    from mused.core.client import redact_sensitive

    return json.dumps(redact_sensitive(data), indent=2, ensure_ascii=False, default=str)


def _format_kv(rows: Sequence[tuple[str, str]]) -> str:
    filtered = [(label, value) for label, value in rows if value != ""]
    if not filtered:
        return ""
    width = max(len(label) + 1 for label, _ in filtered)
    return "\n".join(f"{label + ':':<{width}} {value}" for label, value in filtered)


def _format_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    widths = [len(h) for h in headers]
    for row in rows:
        for idx, cell in enumerate(row):
            if idx < len(widths):
                widths[idx] = max(widths[idx], len(cell))
    lines = ["  ".join(headers[i].ljust(widths[i]) for i in range(len(headers))).rstrip()]
    for row in rows:
        padded = [
            (row[i] if i < len(row) else "").ljust(widths[i])
            for i in range(len(headers))
        ]
        lines.append("  ".join(padded).rstrip())
    return "\n".join(lines)


def _extract_reset_date(status_subtitle: Any, resets_at: Any) -> str | None:
    if isinstance(status_subtitle, str):
        match = _RESET_DATE_RE.search(status_subtitle)
        if match:
            return match.group(1)
    if resets_at is not None and not isinstance(resets_at, bool):
        try:
            ts = float(resets_at)
            if ts > 1e12:
                ts /= 1000.0
            dt = datetime.fromtimestamp(ts, tz=timezone.utc)
            return f"{dt.strftime('%b')} {dt.day}"
        except (TypeError, ValueError, OSError, OverflowError):
            return None
    return None


def _plan_display(data: Mapping[str, Any]) -> str:
    tier = data.get("tier") if isinstance(data.get("tier"), Mapping) else {}
    plan_name = data.get("plan_name") or tier.get("name") or data.get("subscription_type") or "Unknown"
    sub_type = data.get("subscription_type")
    if sub_type and str(sub_type).strip().upper() != str(plan_name).strip().upper():
        return f"{plan_name} ({sub_type})"
    return str(plan_name)


def _usage_detail_display(data: Mapping[str, Any]) -> str:
    usage = data.get("usage") if isinstance(data.get("usage"), Mapping) else {}
    value_label = data.get("usage_row_value_label")
    percent_used = usage.get("percent_used")
    if isinstance(value_label, str) and value_label.strip():
        base = value_label.strip()
    elif percent_used is not None:
        base = f"{percent_used}% used"
    elif usage.get("state"):
        base = str(usage["state"])
    else:
        base = "Unknown"

    quota_status = usage.get("quota_status")
    if isinstance(quota_status, str) and quota_status.strip():
        base = f"{base} ({quota_status.strip()})"

    resets_in = usage.get("resets_in")
    resets_at = usage.get("resets_at")
    if not resets_in and resets_at is not None:
        resets_in = format_reset_countdown(resets_at)

    status_subtitle = data.get("status_subtitle")
    if isinstance(resets_in, str) and resets_in.strip():
        date_hint = _extract_reset_date(status_subtitle, resets_at)
        if date_hint:
            base = f"{base} - resets in {resets_in.strip()} ({date_hint})"
        else:
            base = f"{base} - resets in {resets_in.strip()}"
    elif isinstance(status_subtitle, str) and status_subtitle.strip():
        base = f"{base} - {status_subtitle.strip()}"

    return base


def _topup_display(data: Mapping[str, Any]) -> tuple[str, str] | None:
    topup = data.get("topup") if isinstance(data.get("topup"), Mapping) else {}
    label = str(topup.get("label") or "Additional tokens")
    value_label = topup.get("value_label")
    if isinstance(value_label, str) and value_label.strip():
        return (label, value_label.strip())
    balance = topup.get("balance")
    total = topup.get("total")
    if balance is not None and total is not None:
        return (label, f"{balance} / {total} remaining")
    if balance is not None:
        return (label, f"{balance} remaining")
    return None


def format_usage_text(data: Mapping[str, Any]) -> str:
    """Format normalized Muse usage data as aligned plain text (no TUI or ANSI)."""
    usage_label = str(data.get("usage_row_label") or "Usage")
    rows: list[tuple[str, str]] = [
        ("Plan", _plan_display(data)),
        (usage_label, _usage_detail_display(data)),
    ]
    topup_row = _topup_display(data)
    if topup_row is not None:
        rows.append(topup_row)
    return _format_kv(rows)


def format_usage_summary_line(data: Mapping[str, Any]) -> str:
    """Format a compact single-line usage summary for `mused doctor`."""
    parts = [_plan_display(data), _usage_detail_display(data)]
    topup_row = _topup_display(data)
    if topup_row is not None:
        parts.append(f"{topup_row[0]}: {topup_row[1]}")
    return " | ".join(parts)


def _format_identity(identity: Any) -> str:
    if isinstance(identity, Mapping):
        name = identity.get("name") or identity.get("display_name") or identity.get("username")
        email = identity.get("email")
        if name and email:
            return f"{name} <{email}>"
        if name:
            return str(name)
        if email:
            return str(email)
        user_id = identity.get("id") or identity.get("user_id")
        if user_id:
            return str(user_id)
    elif identity:
        return str(identity)
    return ""


def format_doctor_text(data: Mapping[str, Any]) -> str:
    """Format `mused doctor` diagnostics as plain text, including a 1-line usage summary."""
    authenticated = bool(data.get("authenticated"))
    auth_error = data.get("auth_error")
    auth_text = "OK" if authenticated else f"FAILED ({auth_error or 'not authenticated'})"

    cookies_path = str(data.get("cookies_path") or "")

    vm_status = str(data.get("vm_status") or "unknown")
    vm_error = data.get("vm_error")
    vm_status_text = f"{vm_status} ({vm_error})" if vm_error else vm_status

    rows: list[tuple[str, str]] = [
        ("Auth", auth_text),
        ("Cookies", cookies_path),
    ]
    if data.get("vm_id"):
        rows.append(("VM ID", str(data["vm_id"])))
    rows.append(("VM status", vm_status_text))

    identity_text = _format_identity(data.get("identity"))
    if identity_text:
        rows.append(("Identity", identity_text))

    if data.get("thread_count") is not None:
        rows.append(("Active threads", str(data["thread_count"])))

    usage_data = data.get("usage")
    usage_error = data.get("usage_error")
    if isinstance(usage_data, Mapping):
        rows.append(("Usage", format_usage_summary_line(usage_data)))
    elif usage_error:
        rows.append(("Usage", f"unavailable ({usage_error})"))

    return _format_kv(rows)


def format_login_text(data: Mapping[str, Any]) -> str:
    """Format `mused login` result as plain text."""
    vm_id = data.get("vm_id")
    header = f"Authenticated (vm: {vm_id})" if vm_id else "Authenticated"
    rows: list[tuple[str, str]] = [
        ("Status", header),
        ("Method", str(data.get("method") or "unknown")),
        ("Cookies", str(data.get("cookies_path") or "")),
    ]
    if data.get("cookie_count") is not None:
        rows.append(("Saved cookies", str(data["cookie_count"])))
    if data.get("verified") is False:
        rows.append(("Verification", "skipped (--no-verify)"))
    return _format_kv(rows)


def format_logout_text(data: Mapping[str, Any]) -> str:
    """Format `mused logout` result as plain text."""
    lines: list[str] = []
    cookies_path = str(data.get("cookies_path") or "")
    if data.get("removed"):
        lines.append(f"Removed saved Muse session: {cookies_path}")
    else:
        lines.append(f"No saved Muse session found at: {cookies_path}")
    if data.get("removed_backup"):
        lines.append(f"Removed backup cookies file: {cookies_path}.bak")
    return "\n".join(lines)


def format_wake_text(data: Mapping[str, Any]) -> str:
    """Format `mused wake` result as plain text."""
    ready = bool(data.get("ready"))
    rows = [
        ("VM ID", str(data.get("vm_id") or "unknown")),
        ("Wake requested", "yes" if data.get("wake_requested") else "no"),
        ("Status", "ready" if ready else "waking"),
    ]
    return _format_kv(rows)


def format_update_text(data: Mapping[str, Any]) -> str:
    """Format `mused update` result as plain text."""
    rows: list[tuple[str, str]] = [
        ("Current version", str(data.get("current_version") or "")),
        ("Latest version", str(data.get("latest_version") or "")),
        ("Channel", str(data.get("channel") or "stable")),
        ("Install method", str(data.get("install_method") or "unknown")),
        ("Status", str(data.get("status") or "")),
    ]
    if data.get("release_url"):
        rows.append(("Release", str(data["release_url"])))
    if data.get("command"):
        rows.append(("Command", str(data["command"])))
    if data.get("message"):
        rows.append(("Message", str(data["message"])))
    return _format_kv(rows)


def format_threads_text(threads: Sequence[Mapping[str, Any]]) -> str:
    """Format a list of Muse threads as a plain-text table."""
    if not threads:
        return "No threads found."
    rows: list[list[str]] = []
    for item in threads:
        sid = str(item.get("session_id") or item.get("id") or "")
        title = str(item.get("title") or item.get("name") or "(untitled)").replace("\n", " ")
        flags: list[str] = []
        if item.get("pinned") or item.get("is_pinned"):
            flags.append("pinned")
        if item.get("archived") or item.get("is_archived") or str(item.get("status") or "").lower() == "archived":
            flags.append("archived")
        rows.append([sid, title, ",".join(flags) if flags else "active"])
    return _format_table(["ID", "TITLE", "STATE"], rows)


def format_send_text(data: Mapping[str, Any]) -> str:
    """Format `mused send` output as plain text."""
    status = str(data.get("status") or "")
    if status == "completed":
        lines: list[str] = []
        text = str(data.get("text") or "").strip()
        if text:
            lines.append(text)
        resources = data.get("resources")
        if isinstance(resources, Sequence) and not isinstance(resources, (str, bytes)) and resources:
            if lines:
                lines.append("")
            lines.append("Attachments:")
            for res in resources:
                if isinstance(res, Mapping):
                    local = res.get("local_path") or res.get("path") or res.get("remote_path") or ""
                    lines.append(f"  - {local}")
                else:
                    lines.append(f"  - {res}")
        if not lines:
            lines.append("(empty reply)")
        return "\n".join(lines)

    rows: list[tuple[str, str]] = [
        ("Status", status or "still_running"),
    ]
    if data.get("session_id"):
        rows.append(("Thread", str(data["session_id"])))
    if data.get("baseline") is not None:
        rows.append(("Baseline", str(data["baseline"])))
    if data.get("last_commentary"):
        rows.append(("Last update", str(data["last_commentary"])))
    if data.get("partial_text"):
        rows.append(("Partial text", str(data["partial_text"])))
    return _format_kv(rows)


def _extract_event_role(event: Mapping[str, Any]) -> str:
    for key in ("role", "sender", "author"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    payload = event.get("payload")
    if isinstance(payload, Mapping):
        for key in ("role", "sender", "author"):
            val = payload.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    ev_type = event.get("type")
    if isinstance(ev_type, str) and ev_type.strip():
        return ev_type.strip()
    return "event"


def _extract_event_text(event: Mapping[str, Any]) -> str:
    for key in ("text", "content", "message"):
        val = event.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    payload = event.get("payload")
    if isinstance(payload, Mapping):
        for key in ("text", "content", "message"):
            val = payload.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
        parts = payload.get("parts")
        if isinstance(parts, list):
            chunks: list[str] = []
            for part in parts:
                if isinstance(part, Mapping):
                    txt = part.get("text") or part.get("content")
                    if isinstance(txt, str) and txt.strip():
                        chunks.append(txt.strip())
                elif isinstance(part, str) and part.strip():
                    chunks.append(part.strip())
            if chunks:
                return "\n".join(chunks)
    return ""


def format_history_text(events: Sequence[Mapping[str, Any]]) -> str:
    """Format thread history events as clean plain text."""
    if not events:
        return "No messages found."
    lines: list[str] = []
    for ev in events:
        seq = ev.get("seq")
        role = _extract_event_role(ev)
        text = _extract_event_text(ev)
        prefix = f"[{seq}] {role}" if seq is not None else role
        lines.append(f"{prefix}: {text}" if text else f"{prefix}: (no text)")
    return "\n".join(lines)


def _extract_items(data: Any, keys: Sequence[str]) -> list[Any] | None:
    if isinstance(data, list):
        return data
    if isinstance(data, Mapping):
        for key in keys:
            val = data.get(key)
            if isinstance(val, list):
                return val
    return None


def format_memory_text(data: Any) -> str:
    """Format `memory search` or `memory get` output as plain text."""
    if isinstance(data, str):
        return data
    items = _extract_items(data, ("results", "matches", "items", "entries"))
    if items is not None:
        if not items:
            return "No memory entries found."
        lines: list[str] = []
        for entry in items:
            if isinstance(entry, Mapping):
                path = str(entry.get("path") or entry.get("id") or "(entry)")
                score = entry.get("score")
                snippet = str(entry.get("snippet") or entry.get("content") or entry.get("text") or "").strip()
                header = f"{path} (score: {score:.2f})" if isinstance(score, (int, float)) else path
                lines.append(f"- {header}: {snippet}" if snippet else f"- {header}")
            else:
                lines.append(f"- {entry}")
        return "\n".join(lines)
    if isinstance(data, Mapping):
        content = data.get("content") or data.get("text")
        path = data.get("path")
        if isinstance(content, str):
            return f"Path: {path}\n\n{content.rstrip()}" if path else content.rstrip()
        return format_generic_text(data)
    return str(data)


def format_tasks_text(data: Any) -> str:
    """Format scheduled Muse tasks as a plain-text table."""
    items = _extract_items(data, ("schedules", "tasks", "jobs", "items"))
    if items is None:
        return format_generic_text(data)
    if not items:
        return "No scheduled tasks found."
    rows: list[list[str]] = []
    for item in items:
        if isinstance(item, Mapping):
            job_id = str(item.get("job_id") or item.get("id") or "")
            name = str(item.get("name") or item.get("title") or "(unnamed)")
            sched = str(item.get("schedule") or item.get("cron") or "")
            if "enabled" in item:
                state = "enabled" if item.get("enabled") else "disabled"
            else:
                state = str(item.get("status") or "")
            rows.append([job_id, name, sched, state])
        else:
            rows.append(["", str(item), "", ""])
    return _format_table(["JOB ID", "NAME", "SCHEDULE", "STATE"], rows)


def format_task_runs_text(data: Any) -> str:
    """Format scheduled task run history as a plain-text table."""
    items = _extract_items(data, ("runs", "items"))
    if items is None:
        return format_generic_text(data)
    if not items:
        return "No task runs found."
    rows: list[list[str]] = []
    for item in items:
        if isinstance(item, Mapping):
            run_id = str(item.get("run_id") or item.get("id") or "")
            job_id = str(item.get("job_id") or "")
            status = str(item.get("status") or "")
            started = str(item.get("started_at") or item.get("created_at") or "")
            rows.append([run_id, job_id, status, started])
        else:
            rows.append(["", "", str(item), ""])
    return _format_table(["RUN ID", "JOB ID", "STATUS", "STARTED"], rows)


def format_permissions_text(data: Any, *, mode: str = "rules") -> str:
    """Format Sentinel egress permission rules or approvals as a plain-text table."""
    if mode == "approvals":
        items = _extract_items(data, ("approvals", "history", "items"))
        if items is None:
            return format_generic_text(data)
        if not items:
            return "No egress approvals found."
        rows: list[list[str]] = []
        for item in items:
            if isinstance(item, Mapping):
                aid = str(item.get("approval_id") or item.get("id") or "")
                domain = str(item.get("domain") or item.get("host") or item.get("target") or "")
                status = str(item.get("status") or item.get("decision") or "pending")
                rows.append([aid, domain, status])
            else:
                rows.append(["", str(item), ""])
        return _format_table(["APPROVAL ID", "TARGET", "STATUS"], rows)

    items = _extract_items(data, ("permissions", "rules", "items"))
    if items is None:
        return format_generic_text(data)
    if not items:
        return "No egress permission rules found."
    rows = []
    for item in items:
        if isinstance(item, Mapping):
            rid = str(item.get("rule_id") or item.get("id") or "")
            domain = str(item.get("domain") or item.get("host") or item.get("pattern") or "")
            action = str(item.get("action") or item.get("decision") or "")
            scope = str(item.get("scope") or "")
            rows.append([rid, domain, action, scope])
        else:
            rows.append(["", str(item), "", ""])
    return _format_table(["RULE ID", "DOMAIN", "ACTION", "SCOPE"], rows)


def format_files_text(data: Any) -> str:
    """Format Muse VM workspace file listings as a plain-text table."""
    items = _extract_items(data, ("entries", "files", "items"))
    if items is None:
        return format_generic_text(data)
    if not items:
        return "Directory is empty."
    rows: list[list[str]] = []
    for item in items:
        if isinstance(item, Mapping):
            kind = str(item.get("type") or ("dir" if item.get("is_dir") else "file"))
            size_val = item.get("size")
            size_str = "-" if kind == "dir" else (format_size(size_val) or "-")
            name = str(item.get("path") or item.get("name") or "")
            rows.append([kind, size_str, name])
        else:
            rows.append(["file", "-", str(item)])
    return _format_table(["TYPE", "SIZE", "PATH"], rows)


def format_transfer_text(data: Mapping[str, Any], *, action: str) -> str:
    """Format upload or download transfer results as plain text."""
    size_bytes = data.get("size_bytes")
    size_str = format_size(size_bytes) if size_bytes is not None else ""
    rows: list[tuple[str, str]] = [
        ("Action", action),
        ("Local path", str(data.get("local_path") or "")),
        ("Remote path", str(data.get("remote_path") or "")),
    ]
    if size_str:
        rows.append(("Size", size_str))
    return _format_kv(rows)


def format_config_text(data: Mapping[str, Any]) -> str:
    """Format Muse model and daemon config values as aligned plain text."""
    rows: list[tuple[str, str]] = []
    model = data.get("model")
    if isinstance(model, Mapping):
        for key in ("model", "thought_level", "reasoning_effort", "default_model"):
            if model.get(key) is not None:
                label = key.replace("_", " ").capitalize()
                rows.append((label, str(model[key])))
        for key, val in model.items():
            if key in {"model", "thought_level", "reasoning_effort", "default_model"}:
                continue
            if val is not None and not isinstance(val, (dict, list)):
                rows.append((str(key), str(val)))
    elif model is not None:
        rows.append(("Model", str(model)))

    cfg = data.get("config")
    if isinstance(cfg, Mapping):
        for key, val in sorted(cfg.items()):
            if val is None:
                continue
            rendered = json.dumps(val, ensure_ascii=False) if isinstance(val, (dict, list)) else str(val)
            rows.append((f"config.{key}", rendered))
    elif cfg is not None:
        rows.append(("Config", str(cfg)))

    if not rows:
        return format_generic_text(data)
    return _format_kv(rows)


def format_skills_text(data: Mapping[str, Any]) -> str:
    """Format `skills list` or `skills sync` output as plain text."""
    if "skills" in data and isinstance(data["skills"], list):
        items = data["skills"]
        if not items:
            return "No local skills found."
        rows = [
            [str(item.get("name") or ""), str(item.get("path") or "")]
            for item in items
            if isinstance(item, Mapping)
        ]
        return _format_table(["SKILL", "PATH"], rows)

    synced = data.get("synced") if isinstance(data.get("synced"), list) else []
    missing = data.get("missing") if isinstance(data.get("missing"), list) else []
    errors = data.get("errors") if isinstance(data.get("errors"), list) else []
    rows_kv: list[tuple[str, str]] = [
        ("Remote root", str(data.get("remote_root") or "")),
        ("Synced skills", ", ".join(str(s) for s in synced) if synced else "none"),
        ("Files uploaded", str(data.get("files_uploaded", 0))),
        ("Bytes uploaded", format_size(data.get("bytes_uploaded", 0)) or "0 B"),
    ]
    if missing:
        rows_kv.append(("Missing skills", ", ".join(str(m) for m in missing)))
    if errors:
        rows_kv.append(("Errors", str(len(errors))))
    return _format_kv(rows_kv)


def format_push_cwd_dry_run_text(data: Mapping[str, Any]) -> str:
    """Format a `push-cwd --dry-run` file list as plain text."""
    files = data.get("files") if isinstance(data.get("files"), list) else []
    header = _format_kv(
        [
            ("Workspace", str(data.get("cwd") or "")),
            ("Files", str(data.get("total_files", len(files)))),
            ("Total size", format_size(data.get("total_bytes", 0)) or "0 B"),
        ]
    )
    lines = ["Dry run: no files were uploaded.", header, "", "Files that would be uploaded:"]
    if not files:
        lines.append("  (none)")
    for item in files:
        if not isinstance(item, Mapping):
            continue
        size_text = format_size(item.get("size", 0)) or "0 B"
        lines.append(f"  {item.get('path', '')}  ({size_text})")
    return "\n".join(lines)


def format_push_cwd_text(data: Mapping[str, Any]) -> str:
    """Format `push-cwd` sync summary as plain text."""
    uploaded = data.get("uploaded") if isinstance(data.get("uploaded"), list) else []
    deleted = data.get("deleted") if isinstance(data.get("deleted"), list) else []
    errors = data.get("errors") if isinstance(data.get("errors"), list) else []
    rows: list[tuple[str, str]] = [
        ("Workspace", str(data.get("cwd") or "")),
        ("Remote root", str(data.get("remote_root") or "")),
        ("Total files", str(data.get("total_files", 0))),
        ("Uploaded", str(len(uploaded))),
        ("Deleted", str(len(deleted))),
        ("Unchanged", str(data.get("unchanged", 0))),
        ("Bytes uploaded", format_size(data.get("bytes_uploaded", 0)) or "0 B"),
    ]
    if errors:
        rows.append(("Errors", str(len(errors))))
    return _format_kv(rows)


def format_generic_text(data: Any) -> str:
    """Fallback plain-text formatter for structured payloads."""
    if data is None:
        return "OK"
    if isinstance(data, str):
        return data
    if isinstance(data, Mapping):
        rows: list[tuple[str, str]] = []
        for key, val in data.items():
            if val is None:
                continue
            rendered = (
                json.dumps(val, ensure_ascii=False, default=str)
                if isinstance(val, (dict, list))
                else str(val)
            )
            rows.append((str(key), rendered))
        return _format_kv(rows) if rows else "OK"
    if isinstance(data, Sequence):
        return "\n".join(str(item) for item in data) if data else "(empty)"
    return str(data)


__all__ = [
    "format_config_text",
    "format_doctor_text",
    "format_files_text",
    "format_generic_text",
    "format_history_text",
    "format_json",
    "format_login_text",
    "format_logout_text",
    "format_memory_text",
    "format_permissions_text",
    "format_push_cwd_dry_run_text",
    "format_push_cwd_text",
    "format_send_text",
    "format_skills_text",
    "format_task_runs_text",
    "format_tasks_text",
    "format_threads_text",
    "format_transfer_text",
    "format_update_text",
    "format_usage_summary_line",
    "format_usage_text",
    "format_wake_text",
]
