"""Client-neutral streaming parser, widget/choice filter, and chunked transfers.

Handles:
- Classifying live ``delta.*`` stream events (commentary vs final, main surface vs
  subagent lanes) and extracting session IDs and canonical transcript text.
- Recovering option labels from Muse presentation/widget payloads and either
  rendering plain-text numbered choices or stripping tokens for native clients
  (recording ``emitted_choices`` on ``PlainTextChoiceStreamFilter``).
- Preventing stream/final text duplication via ``compute_safe_remainder``.
- Parsing attachments from live delta events and ``chat.history`` turn records.
- Safe remote path normalization, 48 KB chunked ``fs.write`` uploads, and
  size-capped auto-downloads into ``resolve_paths().download_dir``.
"""

from __future__ import annotations

import base64
import json
import logging
import mimetypes
import os
import posixpath
import re
import time
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from .config import env_float, resolve_paths

log = logging.getLogger("mused.core.media")

DEFAULT_MAX_AUTO_BYTES = 50 * 1024 * 1024
DEFAULT_UPLOAD_CHUNK_BYTES = 48 * 1024

STREAM_CAPABILITIES: list[str] = ["chat_cancel", "delta_stream"]

_EXTRA_MIME_TYPES: dict[str, str] = {
    ".webp": "image/webp",
    ".avif": "image/avif",
    ".heic": "image/heic",
    ".heif": "image/heif",
    ".svg": "image/svg+xml",
    ".md": "text/markdown",
    ".markdown": "text/markdown",
    ".ts": "text/typescript",
    ".tsx": "text/typescript",
    ".jsx": "text/javascript",
    ".mjs": "text/javascript",
    ".cjs": "text/javascript",
    ".yaml": "text/yaml",
    ".yml": "text/yaml",
    ".toml": "application/toml",
    ".json": "application/json",
    ".jsonl": "application/x-ndjson",
    ".csv": "text/csv",
    ".tsv": "text/tab-separated-values",
    ".pdf": "application/pdf",
    ".zip": "application/zip",
    ".gz": "application/gzip",
    ".tar": "application/x-tar",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ".mp4": "video/mp4",
    ".webm": "video/webm",
    ".mp3": "audio/mpeg",
    ".wav": "audio/wav",
    ".ogg": "audio/ogg",
    ".m4a": "audio/mp4",
}

_SAFE_NAME = re.compile(r"[^A-Za-z0-9._-]+")
_WINDOWS_DRIVE_RE = re.compile(r"^[A-Za-z]:")
_NON_WS_RE = re.compile(r"\S+")
_TERMINAL_REPLY_STATUSES = {
    "completed",
    "complete",
    "done",
    "failed",
    "error",
    "cancelled",
    "canceled",
    "interrupted",
}

NO_WIDGET_INSTRUCTIONS = (
    "[Plain-text choices]\n"
    "This client cannot render Muse app widgets. Do NOT call `muse.create_options` "
    "or embed `[[hatch_widget:...]]` tokens in this session. When you want to offer "
    "choices or a follow-up action, present them as a numbered plain-text list at "
    "the end of your reply (e.g. `1. ...` / `2. ...`) and let the user reply with "
    "a number or the choice text."
)

_WIDGET_ID_RE = re.compile(
    r"widget-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
# Embed usage is the token alone on its own line; inline/backticked mentions
# discussing the token are left untouched.
HATCH_WIDGET_TOKEN_RE = re.compile(
    r"(?m)^[ \t]*\[\[hatch_widget:(widget-[0-9a-fA-F-]{36})\]\][ \t]*\r?$"
)
_HATCH_WIDGET_LINE_RE = re.compile(
    r"(?m)^[ \t]*\[\[hatch_widget:(widget-[0-9a-fA-F-]{36})\]\][ \t]*(\r?\n|$)"
)
_WIDGET_PREFIX = "[[hatch_widget:"
_PARTIAL_WIDGET_SUFFIX_RE = re.compile(
    r"^(?:w(?:i(?:d(?:g(?:e(?:t(?:-[0-9a-fA-F-]*)?)?)?)?)?)?)?(?:\]\]?)?$"
)
_FALLBACK_CHOICE_PROMPT = "Reply with your choice in plain text."


def is_commentary_payload(payload: dict[str, Any]) -> bool:
    """Return True when a Muse payload represents interim commentary rather than final reply text."""
    if not isinstance(payload, dict):
        return False
    meta = payload.get("metadata") if isinstance(payload.get("metadata"), dict) else {}
    return bool(
        meta.get("message_kind") == "commentary"
        or meta.get("public_commentary") is True
        or meta.get("recipient") == "commentary"
    )


def is_main_stream_surface(payload: dict[str, Any]) -> bool:
    """Return True when a live ``delta.*`` event belongs to the main chat transcript."""
    if not isinstance(payload, dict):
        return False
    lane = payload.get("stream_lane")
    surf = payload.get("transcript_surface")
    if lane == "subagent" or surf == "subagent":
        return False
    if lane is not None and lane != "main":
        return False
    return not (surf is not None and surf not in ("main", "main_chat"))


def event_session_id(ev: dict[str, Any] | str, payload: Any = None) -> str | None:
    """Extract the target ``session_id`` from a Muse event dict or ``(ev_name, payload)`` pair."""
    top_sid: Any = None
    if isinstance(ev, str):
        ev_name = ev
        body = payload
    elif isinstance(ev, dict):
        ev_name = str(ev.get("event_name") or ev.get("event") or "")
        raw_payload = ev.get("payload")
        body = raw_payload if isinstance(raw_payload, dict) else ev
        top_sid = ev.get("session_id")
    else:
        return None

    if not isinstance(body, dict):
        return str(top_sid) if top_sid else None

    if ev_name == "sessions.updated":
        sess = body.get("session") if isinstance(body.get("session"), dict) else {}
        sid = sess.get("session_id") or body.get("session_id") or top_sid
        return str(sid) if sid else None

    sid = body.get("session_id")
    if not sid:
        ctx = body.get("chat_context") if isinstance(body.get("chat_context"), dict) else {}
        sid = ctx.get("chat_id")
    if not sid and isinstance(body.get("session"), dict):
        sid = body["session"].get("session_id")
    if not sid:
        sid = top_sid
    return str(sid) if sid else None


def extract_transcript_text(payload: dict[str, Any]) -> str:
    """Extract canonical assistant text from a ``delta.message_done`` payload."""
    if not isinstance(payload, dict):
        return ""
    tr = payload.get("transcript") if isinstance(payload.get("transcript"), dict) else {}
    msgs = tr.get("messages") if isinstance(tr.get("messages"), list) else []
    parts: list[str] = []
    for msg in msgs:
        if not isinstance(msg, dict):
            continue
        role = msg.get("role")
        if role and role != "assistant":
            continue
        content = msg.get("content")
        if isinstance(content, str) and content:
            parts.append(content)
        elif isinstance(content, list):
            for blk in content:
                if isinstance(blk, dict) and blk.get("type") == "text" and isinstance(blk.get("text"), str):
                    parts.append(blk["text"])
    if parts:
        return "".join(parts)
    return str(payload.get("display_text") or payload.get("content") or "")


def _choice_label(item: Any) -> str | None:
    if isinstance(item, str):
        label = item.strip()
    elif isinstance(item, dict):
        label = ""
        for key in ("label", "text", "title", "name", "value"):
            val = item.get(key)
            if isinstance(val, str) and val.strip():
                label = val.strip()
                break
    else:
        return None
    return label[:300] if label else None


def _labels_from(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    labels: list[str] = []
    for item in value:
        label = _choice_label(item)
        if label and label not in labels:
            labels.append(label)
    return labels[:20]


def extract_widget_choices(payload: Any) -> dict[str, list[str]]:
    """Recover ``{widget_id: [choice labels]}`` from a Muse event payload.

    Walks nested dicts, lists, and JSON-encoded strings looking for ``options``
    or ``choices`` lists tied to a widget ID. An options/choices container with
    no explicit widget ID is stored under the ``""`` fallback key.
    """
    found: dict[str, list[str]] = {}

    def _walk(node: Any, depth: int) -> None:
        if depth > 8:
            return
        if isinstance(node, str):
            stripped = node.strip()
            if stripped.startswith(("{", "[")) and len(stripped) <= 65536:
                try:
                    _walk(json.loads(stripped), depth + 1)
                except ValueError:
                    pass
            return
        if isinstance(node, list):
            for item in node:
                _walk(item, depth + 1)
            return
        if not isinstance(node, dict):
            return

        labels: list[str] = []
        for key in ("options", "choices"):
            labels = _labels_from(node.get(key))
            if labels:
                break
        if labels:
            widget_id = ""
            for key in ("widget_id", "id", "embed_token", "token"):
                val = node.get(key)
                if isinstance(val, str):
                    match = _WIDGET_ID_RE.search(val)
                    if match:
                        widget_id = match.group(0)
                        break
            kind = str(node.get("type") or node.get("kind") or "").lower()
            if widget_id:
                found.setdefault(widget_id, labels)
            elif "option" in kind or "choice" in kind:
                found.setdefault("", labels)

        for val in node.values():
            _walk(val, depth + 1)

    _walk(payload, 0)
    return found


def render_plain_text_choices(labels: Sequence[str]) -> str:
    """Render choice labels as a numbered plain-text list."""
    lines = ["**Choices:**"]
    lines.extend(f"{i}. {label}" for i, label in enumerate(labels, start=1))
    lines.append("")
    lines.append("Reply with a number or the choice text.")
    return "\n".join(lines)


def _lookup_widget_labels(
    choices: Mapping[str, Sequence[str]] | None,
    widget_id: str,
) -> list[str]:
    if not choices:
        return []
    raw = choices.get(widget_id) or choices.get("")
    if not raw:
        return []
    return [str(label) for label in raw if str(label).strip()]


def replace_widget_tokens(
    text: str,
    choices: Mapping[str, Sequence[str]] | None = None,
    *,
    strip_when_native: bool = False,
) -> str:
    """Replace or strip own-line ``[[hatch_widget:...]]`` tokens.

    When ``strip_when_native`` is ``True`` and choice labels are available for a
    token, the token line is stripped completely so clients with native prompt
    suggestions can render clickable chips without duplicated numbered text.
    """
    if not text or _WIDGET_PREFIX not in text:
        return text

    def _repl(match: re.Match[str]) -> str:
        widget_id = match.group(1)
        trailing = match.group(2)
        labels = _lookup_widget_labels(choices, widget_id)
        if labels:
            if strip_when_native:
                return ""
            return render_plain_text_choices(labels) + trailing
        return _FALLBACK_CHOICE_PROMPT + trailing

    return _HATCH_WIDGET_LINE_RE.sub(_repl, text)


class PlainTextChoiceStreamFilter:
    """Incremental streaming filter for own-line ``[[hatch_widget:...]]`` tokens.

    Holds back only a trailing partial token line split across chunks so regular
    text streams immediately. Tokens whose labels have not yet arrived are
    deferred until :meth:`flush`. When ``strip_when_native=True``, tokens with
    recovered labels are stripped from the text stream and their labels are
    collected in :attr:`emitted_choices` (preserving order without duplicates).
    """

    def __init__(
        self,
        choices: Mapping[str, Sequence[str]] | None = None,
        *,
        strip_when_native: bool = False,
    ) -> None:
        self.choices: dict[str, list[str]] = {
            str(k): list(v) for k, v in (choices or {}).items()
        }
        self.strip_when_native = bool(strip_when_native)
        self.emitted_choices: list[str] = []
        self._held = ""
        self._pending_widget_ids: list[str] = []

    def _record_emitted(self, labels: Sequence[str]) -> None:
        for label in labels:
            if label and label not in self.emitted_choices:
                self.emitted_choices.append(label)

    def _is_partial_token_line(self, line: str) -> bool:
        if not line:
            return False
        stripped = line.lstrip(" \t")
        if not stripped:
            return False
        if _WIDGET_PREFIX.startswith(stripped):
            return True
        if stripped.startswith(_WIDGET_PREFIX):
            rest = stripped[len(_WIDGET_PREFIX) :]
            if rest.rstrip(" \t\r").endswith("]]"):
                rest = rest.rstrip(" \t\r")
            return bool(_PARTIAL_WIDGET_SUFFIX_RE.match(rest))
        return False

    def _replace_in_text(self, text: str, *, allow_defer: bool) -> str:
        if _WIDGET_PREFIX not in text:
            return text

        def _repl(match: re.Match[str]) -> str:
            widget_id = match.group(1)
            trailing = match.group(2)
            labels = _lookup_widget_labels(self.choices, widget_id)
            if labels:
                if self.strip_when_native:
                    self._record_emitted(labels)
                    return ""
                return render_plain_text_choices(labels) + trailing
            if allow_defer:
                self._pending_widget_ids.append(widget_id)
                return ""
            return _FALLBACK_CHOICE_PROMPT + trailing

        return _HATCH_WIDGET_LINE_RE.sub(_repl, text)

    def feed(self, chunk: str) -> str:
        """Process one streamed text chunk and return safe text ready to emit."""
        if not chunk:
            return ""
        buf = self._held + chunk
        self._held = ""

        nl = buf.rfind("\n")
        tail = buf[nl + 1 :] if nl != -1 else buf
        if tail and self._is_partial_token_line(tail):
            self._held = tail
            buf = buf[: len(buf) - len(tail)]

        return self._replace_in_text(buf, allow_defer=True)

    def flush(self) -> str:
        """Flush any held partial line and deferred widget tokens at turn end."""
        out = ""
        if self._held:
            out += self._replace_in_text(self._held, allow_defer=False)
            self._held = ""

        for widget_id in self._pending_widget_ids:
            labels = _lookup_widget_labels(self.choices, widget_id)
            if labels and self.strip_when_native:
                self._record_emitted(labels)
                continue
            rendered = render_plain_text_choices(labels) if labels else _FALLBACK_CHOICE_PROMPT
            out += ("\n\n" if out and not out.endswith("\n") else "") + rendered

        self._pending_widget_ids = []
        return out


def compute_safe_remainder(streamed: str, final_text: str) -> str:
    """Compute any unemitted trailing text from ``final_text`` without duplicating ``streamed``."""
    if not final_text:
        return ""
    if not streamed:
        return final_text
    if final_text.startswith(streamed):
        return final_text[len(streamed) :]
    stripped_right = streamed.rstrip()
    if stripped_right and final_text.startswith(stripped_right):
        return final_text[len(stripped_right) :]

    s_norm = streamed.strip()
    f_norm = final_text.strip()
    if not s_norm:
        return final_text
    if s_norm == f_norm or s_norm.endswith(f_norm):
        return ""
    if f_norm.startswith(s_norm):
        return f_norm[len(s_norm) :]

    # Match whitespace-normalized word prefix (handles collapsed spaces/newlines
    # between streamed deltas and committed final_text without regex backtracking).
    s_words = s_norm.split()
    f_matches = list(_NON_WS_RE.finditer(f_norm))
    if (
        s_words
        and len(f_matches) >= len(s_words)
        and all(f_matches[i].group(0) == w for i, w in enumerate(s_words[:-1]))
    ):
        last_match = f_matches[len(s_words) - 1]
        last_word = s_words[-1]
        if last_match.group(0) == last_word:
            return f_norm[last_match.end() :]
        if last_match.group(0).startswith(last_word):
            return f_norm[last_match.start() + len(last_word) :]

    # If formatting diverged earlier in the message, match the longest trailing
    # anchor (down to 12 chars) to emit only truly new suffix text.
    if len(s_norm) >= 12:
        tried: set[int] = set()
        for target_len in (40, 24, 16, 12):
            anchor_len = min(target_len, len(s_norm))
            if anchor_len < 12 or anchor_len in tried:
                continue
            tried.add(anchor_len)
            anchor = s_norm[-anchor_len:]
            idx = f_norm.rfind(anchor)
            if idx != -1:
                return f_norm[idx + len(anchor) :]
        head_anchor = s_norm[: min(40, len(s_norm))]
        if f_norm.startswith(head_anchor):
            return ""

    return "\n\n" + final_text


def guess_mime_type(path_or_name: Any) -> str:
    """Guess a MIME type from a filename or path, including common modern extensions."""
    raw = str(path_or_name or "")
    ext = Path(raw).suffix.lower()
    if ext in _EXTRA_MIME_TYPES:
        return _EXTRA_MIME_TYPES[ext]
    return mimetypes.guess_type(raw)[0] or "application/octet-stream"


def normalize_remote_path(raw: str) -> str | None:
    """Normalize a Muse VM remote path while rejecting traversal and absolute escapes.

    Accepts relative paths (``workspace/foo.png``), ``sandbox://`` URIs,
    ``/media/raw/...`` paths, and ``http(s)://.../media/raw/...`` URLs. Rejects
    ``..`` traversal segments, backslashes, null bytes, bare POSIX absolute
    paths, and Windows drive-letter paths.
    """
    if not isinstance(raw, str):
        return None
    s = raw.strip()
    if not s or "\x00" in s or "\\" in s:
        return None

    if s.startswith("sandbox://"):
        s = s[len("sandbox://") :]
    elif s.startswith(("http://", "https://")):
        parsed = urlparse(s)
        decoded_path = unquote(parsed.path or "")
        marker = "/media/raw/"
        idx = decoded_path.find(marker)
        if idx == -1:
            return None
        s = decoded_path[idx + len(marker) :]
    elif s.startswith("/media/raw/"):
        s = unquote(s[len("/media/raw/") :])

    if not s or "\x00" in s or "\\" in s:
        return None
    if s.startswith("/") or _WINDOWS_DRIVE_RE.match(s):
        return None

    parts = [part for part in s.split("/") if part and part != "."]
    if not parts or any(part == ".." for part in parts):
        return None
    return "/".join(parts)


def _safe_filename(name: str, fallback: str = "attachment") -> str:
    base = posixpath.basename((name or "").replace("\\", "/")).strip()
    base = _SAFE_NAME.sub("_", base).strip("._")
    return base[:160] or fallback


def _infer_kind(kind: str | None, mime_type: str | None, name: str) -> str:
    if isinstance(kind, str) and kind.strip():
        return kind.strip().lower()
    mt = (mime_type or guess_mime_type(name)).lower()
    if mt.startswith("image/"):
        return "image"
    if mt.startswith("video/"):
        return "video"
    if mt.startswith("audio/"):
        return "audio"
    return "file"


def _is_non_commentary_assistant(ev: Any, baseline: int) -> bool:
    if not isinstance(ev, dict) or ev.get("event_name") != "message.assistant":
        return False
    if (ev.get("seq") or 0) <= baseline:
        return False
    p = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
    if is_commentary_payload(p):
        return False
    meta = p.get("metadata") if isinstance(p.get("metadata"), dict) else {}
    if meta.get("proactive") is True:
        return False
    reply_to = ev.get("reply_to_message_id") or p.get("reply_to_message_id")
    return not (reply_to and not p.get("is_thread"))


def is_streaming_reply(ev: Any, baseline: int) -> bool:
    """Return True while a non-commentary assistant reply in history is still mid-stream."""
    if not _is_non_commentary_assistant(ev, baseline):
        return False
    p = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
    meta = p.get("metadata") if isinstance(p.get("metadata"), dict) else {}
    if meta.get("streaming") is True or p.get("streaming") is True or ev.get("streaming") is True:
        return True
    status = p.get("status")
    return (
        isinstance(status, str)
        and bool(status.strip())
        and status.strip().lower() not in _TERMINAL_REPLY_STATUSES
    )


def is_reply(ev: Any, baseline: int) -> bool:
    """Return True for a committed final assistant reply newer than ``baseline``."""
    if not _is_non_commentary_assistant(ev, baseline):
        return False
    if is_streaming_reply(ev, baseline):
        return False
    p = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
    if not (p.get("display_text") or p.get("content")):
        return False
    return not ("display_text_ready" in p and not p["display_text_ready"])


def event_text(ev: dict[str, Any]) -> str:
    """Extract display/content text from a Muse history event."""
    p = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
    return str(p.get("display_text") or p.get("content") or ev.get("display_text") or ev.get("text") or "")


def latest_streaming_reply(events: Any, baseline: int) -> tuple[int, str] | None:
    """Return ``(seq, combined_text)`` when any non-commentary reply in the current turn is mid-stream."""
    ordered = sorted(
        (e for e in (events or []) if isinstance(e, dict)),
        key=lambda item: item.get("seq", 0) or 0,
    )
    parts: list[str] = []
    streaming_seq: int | None = None
    seen_assistant = False
    for ev in ordered:
        seq = int(ev.get("seq") or 0)
        if seq <= baseline:
            continue
        if ev.get("event_name") == "message.user" and seen_assistant:
            break
        if _is_non_commentary_assistant(ev, baseline):
            seen_assistant = True
        if is_streaming_reply(ev, baseline):
            streaming_seq = seq
            txt = event_text(ev).lstrip()
            if txt:
                parts.append(txt)
        elif is_reply(ev, baseline):
            txt = event_text(ev).strip()
            if txt:
                parts.append(txt)
    if streaming_seq is None:
        return None
    combined = "\n\n".join(parts)
    return (streaming_seq, combined) if combined.strip() else (streaming_seq, "")


def latest_commentary_after(events: Any, since_seq: int) -> tuple[int, str] | None:
    """Return ``(seq, text)`` for the newest interim commentary newer than ``since_seq``."""
    best_seq = int(since_seq or 0)
    best_text: str | None = None
    for ev in events or []:
        if not isinstance(ev, dict) or ev.get("event_name") != "message.assistant":
            continue
        seq = int(ev.get("seq") or 0)
        if seq <= best_seq:
            continue
        p = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
        if not is_commentary_payload(p):
            continue
        txt = (p.get("display_text") or p.get("content") or ev.get("display_text") or "").strip()
        if txt:
            best_seq = seq
            best_text = txt
    return (best_seq, best_text) if best_text is not None else None


def _collect_raw_resource_entries(event: dict[str, Any]) -> list[dict[str, Any]]:
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    raw_list: list[dict[str, Any]] = []
    for src in (event.get("resources"), payload.get("resources")):
        if isinstance(src, list):
            raw_list.extend(x for x in src if isinstance(x, dict))
    data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
    if data:
        for key, default_kind in (("images", "image"), ("files", "file")):
            items = data.get(key)
            if isinstance(items, list):
                for x in items:
                    if isinstance(x, dict) and not x.get("missing"):
                        item = dict(x)
                        item.setdefault("kind", default_kind)
                        raw_list.append(item)
        for key, default_kind in (("image", "image"), ("file", "file")):
            x = data.get(key)
            if isinstance(x, dict) and not x.get("missing"):
                item = dict(x)
                item.setdefault("kind", default_kind)
                raw_list.append(item)
    return raw_list


def parse_resources(event: Any) -> list[dict[str, Any]]:
    """Extract normalized downloadable resource descriptors from one or more Muse events."""
    if isinstance(event, list):
        merged: list[dict[str, Any]] = []
        seen_keys: set[str] = set()
        for ev in event:
            for item in parse_resources(ev):
                key = str(item.get("remote_path") or item.get("uri") or item.get("name") or "")
                if key not in seen_keys:
                    seen_keys.add(key)
                    merged.append(item)
        return merged
    if not isinstance(event, dict):
        return []

    raw_list = _collect_raw_resource_entries(event)
    if not raw_list:
        return []

    parsed: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entry in raw_list:
        meta = entry.get("metadata")
        if isinstance(meta, str):
            try:
                meta = json.loads(meta)
            except ValueError:
                meta = {}
        if not isinstance(meta, dict):
            meta = {}
        variants = (
            meta.get("variants")
            if isinstance(meta.get("variants"), dict)
            else entry.get("variants")
            if isinstance(entry.get("variants"), dict)
            else {}
        )
        remote_path = None
        for cand in (
            meta.get("path"),
            entry.get("path"),
            entry.get("uri"),
            variants.get("original"),
            entry.get("url"),
        ):
            remote_path = normalize_remote_path(cand) if isinstance(cand, str) and cand else None
            if remote_path:
                break

        raw_name = (
            (posixpath.basename(remote_path) if remote_path else "")
            or entry.get("label")
            or entry.get("name")
            or meta.get("name")
            or ""
        )
        mime_type = (
            entry.get("mime_type")
            or entry.get("mime")
            or meta.get("mime_type")
            or meta.get("mime")
            or guess_mime_type(raw_name)
        )
        kind = _infer_kind(entry.get("kind") or meta.get("kind"), mime_type, str(raw_name))
        name = _safe_filename(str(raw_name), fallback=f"{kind}.bin")
        if "." not in name and mime_type:
            ext = mimetypes.guess_extension(mime_type) or ""
            if ext:
                name += ext

        dedupe_key = str(remote_path or entry.get("uri") or entry.get("url") or name)
        if dedupe_key in seen:
            continue
        seen.add(dedupe_key)

        size_val = (
            meta.get("size_bytes")
            or entry.get("size_bytes")
            or entry.get("byte_len")
            or entry.get("size")
        )
        parsed.append(
            {
                "kind": kind,
                "name": name,
                "mime_type": mime_type,
                "remote_path": remote_path,
                "uri": entry.get("uri") or entry.get("path"),
                "size_bytes": int(size_val) if isinstance(size_val, (int, float)) else None,
                "width": meta.get("width") or entry.get("width"),
                "height": meta.get("height") or entry.get("height"),
            }
        )
    return parsed


def parse_delta_resources(ev: str | dict[str, Any], payload: Any = None) -> list[dict[str, Any]]:
    """Extract downloadable file/image resources from a live ``chat.subscribe`` event."""
    if isinstance(ev, str):
        ev_name = ev
        body = payload
        if not isinstance(body, dict):
            return []
        events: list[dict[str, Any]] = [{"event_name": ev_name, "payload": body}]
    elif isinstance(ev, dict):
        if isinstance(ev.get("payload"), dict):
            body = ev["payload"]
            events = [ev]
        else:
            ev_name = str(ev.get("event_name") or ev.get("event") or "delta.presentation")
            body = ev
            events = [{"event_name": ev_name, "payload": body}]
    else:
        return []

    presentations = body.get("presentations")
    if isinstance(presentations, list):
        for pres in presentations:
            if isinstance(pres, dict):
                events.append({"event_name": "delta.presentation", "payload": pres})
    return parse_resources(events)


def collect_turn_reply(events: Any, baseline: int) -> dict[str, Any] | None:
    """Collect a completed turn's text, resources, and widget choices after ``baseline``."""
    ordered = sorted(
        (e for e in (events or []) if isinstance(e, dict)),
        key=lambda item: item.get("seq", 0) or 0,
    )
    first_idx: int | None = None
    for idx, ev in enumerate(ordered):
        if is_streaming_reply(ev, baseline):
            return None
        if is_reply(ev, baseline):
            first_idx = idx
            break
    if first_idx is None:
        return None

    turn_events: list[dict[str, Any]] = []
    texts: list[str] = []
    choices: dict[str, list[str]] = {}

    # Presentations (attachments or widgets) can precede the assistant text event in the same turn.
    pre_start = 0
    for idx in range(first_idx - 1, -1, -1):
        if ordered[idx].get("event_name") == "message.user":
            pre_start = idx + 1
            break
    for ev in ordered[pre_start:first_idx]:
        if int(ev.get("seq") or 0) > baseline:
            choices.update(extract_widget_choices(ev.get("payload")))
            if ev.get("event_name") == "delta.presentation":
                turn_events.append(ev)

    for ev in ordered[first_idx:]:
        ev_name = ev.get("event_name")
        if ev_name == "message.user":
            break
        if is_streaming_reply(ev, baseline):
            return None
        choices.update(extract_widget_choices(ev.get("payload")))
        if ev_name == "delta.presentation":
            turn_events.append(ev)
        elif is_reply(ev, baseline):
            turn_events.append(ev)
            txt = event_text(ev).strip()
            if txt:
                texts.append(txt)

    return {
        "seq": max((e.get("seq", 0) or 0) for e in turn_events),
        "text": "\n\n".join(texts),
        "turn_events": turn_events,
        "resources": parse_resources(turn_events),
        "choices": choices,
    }


def download_dir_for(
    base_dir: str | Path | None = None,
    session_id: str | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path:
    """Return the dated per-session download directory using ``resolve_paths().download_dir``."""
    if base_dir is not None:
        root = Path(os.path.expanduser(str(base_dir)))
    else:
        root = resolve_paths(env).download_dir
    day = time.strftime("%Y-%m-%d")
    bucket = _safe_filename((session_id or "main")[:8], fallback="main")
    return root / day / bucket


def _unique_dest(directory: Path, filename: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    safe = _safe_filename(filename, fallback="attachment.bin")
    candidate = directory / safe
    if not candidate.exists():
        return candidate
    stem, suffix = candidate.stem, candidate.suffix
    for i in range(1, 1000):
        alt = directory / f"{stem}-{i}{suffix}"
        if not alt.exists():
            return alt
    return directory / f"{stem}-{int(time.time())}{suffix}"


def download_reply_resources(
    gateway: Any,
    resources: Sequence[Mapping[str, Any]],
    *,
    session_id: str | None = None,
    download_dir: str | Path | None = None,
    max_bytes: int | None = None,
    env: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Download parsed reply resources to disk while enforcing ``max_bytes`` size limits."""
    if not resources:
        return []
    if max_bytes is not None:
        limit = max_bytes
    else:
        default_mb = DEFAULT_MAX_AUTO_BYTES / (1024 * 1024)
        limit = int(env_float("MUSED_AUTO_DOWNLOAD_MAX_MB", default_mb, env=env) * 1024 * 1024)

    target_dir = download_dir_for(download_dir, session_id=session_id, env=env)
    results: list[dict[str, Any]] = []

    for res in resources:
        entry = dict(res)
        rpath = res.get("remote_path")
        if not rpath:
            entry["downloaded"] = False
            entry["skipped"] = "no downloadable remote_path"
            results.append(entry)
            continue
        if not hasattr(gateway, "download_raw"):
            entry["downloaded"] = False
            entry["skipped"] = "gateway lacks download_raw"
            results.append(entry)
            continue
        known_size = res.get("size_bytes")
        if limit is not None and limit >= 0 and known_size is not None and known_size > limit:
            entry["downloaded"] = False
            entry["skipped"] = f"exceeds auto-download limit ({limit} bytes): {rpath}"
            results.append(entry)
            continue

        dest = _unique_dest(target_dir, str(res.get("name") or "attachment.bin"))
        try:
            written = gateway.download_raw(rpath, dest_path=str(dest), max_bytes=limit)
            entry["downloaded"] = True
            entry["local_path"] = str(dest)
            entry["size_bytes"] = written
        except Exception as exc:  # noqa: BLE001
            log.warning("failed to download %s: %s", rpath, exc)
            try:
                if dest.exists():
                    dest.unlink()
            except OSError:
                pass
            entry["downloaded"] = False
            entry["error"] = str(exc)
        results.append(entry)

    return results


def upload_bytes(
    gateway: Any,
    raw: bytes,
    filename: str,
    *,
    remote_path: str | None = None,
    overwrite: bool = True,
    chunk_bytes: int = DEFAULT_UPLOAD_CHUNK_BYTES,
) -> dict[str, Any]:
    """Upload raw bytes to the Muse VM via 48 KB chunked ``fs.write`` calls."""
    if chunk_bytes <= 0:
        raise ValueError("chunk_bytes must be positive")
    safe_name = _safe_filename(filename, fallback="upload.bin")
    if remote_path is not None:
        rel = normalize_remote_path(remote_path)
        if not rel:
            raise ValueError(f"invalid remote_path: {remote_path!r}")
    else:
        stamp = time.strftime("%Y%m%d-%H%M%S")
        rel = f"workspace/uploads/{stamp}-{uuid.uuid4().hex[:6]}-{safe_name}"

    mime = guess_mime_type(safe_name)
    chunks_sent = 0
    if not raw:
        gateway.call_json(
            "fs.write",
            body={
                "path": rel,
                "data_base64": "",
                "overwrite": bool(overwrite),
                "append": False,
                "create_parent": True,
            },
        )
        chunks_sent = 1
    else:
        for i in range(0, len(raw), chunk_bytes):
            chunk = raw[i : i + chunk_bytes]
            gateway.call_json(
                "fs.write",
                body={
                    "path": rel,
                    "data_base64": base64.b64encode(chunk).decode("ascii"),
                    "overwrite": bool(overwrite) if chunks_sent == 0 else False,
                    "append": chunks_sent > 0,
                    "create_parent": True,
                },
            )
            chunks_sent += 1

    return {
        "remote_path": rel,
        "filename": safe_name,
        "mime_type": mime,
        "size_bytes": len(raw),
        "chunks": chunks_sent,
    }


def upload_file(
    gateway: Any,
    local_path: str | Path,
    *,
    remote_path: str | None = None,
    overwrite: bool = True,
    chunk_bytes: int = DEFAULT_UPLOAD_CHUNK_BYTES,
) -> dict[str, Any]:
    """Read a local file and upload it to the Muse VM via :func:`upload_bytes`."""
    src = Path(os.path.abspath(os.path.expanduser(str(local_path).strip())))
    if not src.exists() or not src.is_file():
        raise ValueError(f"local file not found: {src}")
    info = upload_bytes(
        gateway,
        src.read_bytes(),
        src.name,
        remote_path=remote_path,
        overwrite=overwrite,
        chunk_bytes=chunk_bytes,
    )
    info["local_path"] = str(src)
    return info


def format_size(size_bytes: Any) -> str:
    """Format a byte count as human-readable plain text (B / KB / MB)."""
    if not isinstance(size_bytes, (int, float)) or isinstance(size_bytes, bool) or size_bytes < 0:
        return ""
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.1f} MB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.1f} KB"
    return f"{int(size_bytes)} B"


__all__ = [
    "DEFAULT_MAX_AUTO_BYTES",
    "DEFAULT_UPLOAD_CHUNK_BYTES",
    "HATCH_WIDGET_TOKEN_RE",
    "NO_WIDGET_INSTRUCTIONS",
    "STREAM_CAPABILITIES",
    "PlainTextChoiceStreamFilter",
    "collect_turn_reply",
    "compute_safe_remainder",
    "download_dir_for",
    "download_reply_resources",
    "event_session_id",
    "event_text",
    "extract_transcript_text",
    "extract_widget_choices",
    "format_size",
    "guess_mime_type",
    "is_commentary_payload",
    "is_main_stream_surface",
    "is_reply",
    "is_streaming_reply",
    "latest_commentary_after",
    "latest_streaming_reply",
    "normalize_remote_path",
    "parse_delta_resources",
    "parse_resources",
    "render_plain_text_choices",
    "replace_widget_tokens",
    "upload_bytes",
    "upload_file",
]
