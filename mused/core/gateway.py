"""Muse gateway client: HTTPS auth, Noise-XX WebSocket transport, and protobuf framing.

Protocol assets (``routes.json``, ``desc0.bin``, ``desc1.bin``) are loaded
exclusively from the bundled ``mused.core.assets`` package via
``importlib.resources``.
"""

from __future__ import annotations

import collections
import contextlib
import importlib.resources
import json
import os
import queue as queue_mod
import re
import struct
import threading
import time
import urllib.parse
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, overload

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from noise.connection import Keypair, NoiseConnection

if TYPE_CHECKING:
    from typing_extensions import Self

try:
    from curl_cffi import requests as rq
    from curl_cffi.requests import WebSocket, WebSocketTimeout

    _CURL_IMPORT_ERROR: BaseException | None = None
except (ImportError, OSError) as _curl_error:  # pragma: no cover - broken native dep fallback
    # Keep module/schema imports usable so callers receive a structured AuthError
    # instead of an import-time crash when curl_cffi is missing or broken.
    rq = None  # type: ignore[assignment]
    WebSocket = None  # type: ignore[assignment]
    WebSocketTimeout = TimeoutError  # type: ignore[assignment]
    _CURL_IMPORT_ERROR = _curl_error

_ASSETS_PACKAGE = "mused.core.assets"

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36"
)
GATEWAY_HOST = "hatch.metaaivm.com"
NOISE_CHUNK_SIZE = 48 * 1024

SERVICE_IDS: dict[str, int] = {
    "daemon": 0,
    "sentinel": 1,
    "vault": 2,
    "authd": 3,
}

_HTTP_502_RE = re.compile(r"\b502\b")
_COOKIE_HEADER_PREFIX_RE = re.compile(r"^cookie\s*:\s*", re.IGNORECASE)


def _read_asset_bytes(name: str) -> bytes:
    return importlib.resources.files(_ASSETS_PACKAGE).joinpath(name).read_bytes()


def _read_asset_text(name: str) -> str:
    return importlib.resources.files(_ASSETS_PACKAGE).joinpath(name).read_text(encoding="utf-8")


def _build_descriptor_pool() -> descriptor_pool.DescriptorPool:
    pool = descriptor_pool.DescriptorPool()
    for idx in (0, 1):
        fd = descriptor_pb2.FileDescriptorProto()
        fd.ParseFromString(_read_asset_bytes(f"desc{idx}.bin"))
        pool.Add(fd)
    return pool


def _load_routes() -> dict[str, dict[str, Any]]:
    raw_routes: list[dict[str, Any]] = json.loads(_read_asset_text("routes.json"))
    return {entry["method"]: entry for entry in raw_routes}


_pool = _build_descriptor_pool()


def _msg(name: str) -> Any:
    return message_factory.GetMessageClass(_pool.FindMessageTypeByName(name))


NoiseTransportFrame: Any = _msg("ingress_rev_proxy.NoiseTransportFrame")
ServiceRequest: Any = _msg("hatch.noise.ServiceRequest")
ServiceResponse: Any = _msg("hatch.noise.ServiceResponse")
ServiceFrame: Any = _msg("hatch.noise.ServiceFrame")
ApplicationRequest: Any = _msg("hatch.noise.ApplicationRequest")

ROUTES: dict[str, dict[str, Any]] = _load_routes()


class AuthError(RuntimeError):
    """Raised when Muse authentication cookies or tokens are missing, invalid, or rejected."""


class GatewayError(RuntimeError):
    """Raised when the Muse gateway returns an error status or invalid response."""

    def __init__(self, status: int, payload: Any) -> None:
        super().__init__(f"gateway status={status} payload={payload!r}")
        self.status = status
        self.payload = payload


class VMUnavailableError(GatewayError):
    """Raised when the user's Muse VM is asleep, restarting, or temporarily unreachable."""


def hatch_headers(cookies: str, access_token: str | None = None) -> dict[str, str]:
    """Build standard browser-compatible headers for Muse HTTPS endpoints."""
    headers: dict[str, str] = {
        "User-Agent": UA,
        "Referer": "https://muse.ai/",
        "Origin": "https://muse.ai",
        "Sec-Fetch-Site": "same-origin",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Dest": "empty",
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Cookie": cookies,
    }
    if access_token:
        headers["Authorization"] = f"Bearer {access_token}"
    return headers


def _require_http() -> Any:
    if rq is None or WebSocket is None:
        detail = f" ({_CURL_IMPORT_ERROR})" if _CURL_IMPORT_ERROR is not None else ""
        raise AuthError(f"curl_cffi is unavailable{detail}; reinstall project dependencies")
    return rq


def _is_vm_unavailable_ws_error(exc: BaseException) -> bool:
    status = getattr(exc, "status_code", None)
    if status == 502:
        return True
    msg = str(exc)
    return bool(_HTTP_502_RE.search(msg)) or "refused websocket upgrade" in msg.lower()


def _parse_json_cookies(raw: str) -> list[str] | None:
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None

    parts: list[str] = []
    if isinstance(parsed, dict):
        cookies_field = parsed.get("cookies")
        if isinstance(cookies_field, dict):
            mapping: Mapping[Any, Any] = cookies_field
        elif isinstance(cookies_field, list):
            for item in cookies_field:
                if isinstance(item, dict) and item.get("name") and item.get("value") is not None:
                    parts.append(f"{item['name']}={item['value']}")
            return parts
        else:
            mapping = parsed
        for key, value in mapping.items():
            if isinstance(key, str) and key.strip() and value is not None and not isinstance(value, (dict, list)):
                parts.append(f"{key.strip()}={value}")
        return parts

    if isinstance(parsed, list):
        for item in parsed:
            if isinstance(item, dict) and item.get("name") and item.get("value") is not None:
                parts.append(f"{item['name']}={item['value']}")
        return parts

    return None


def _parse_netscape_cookies(raw: str) -> list[str]:
    parts: list[str] = []
    for line in raw.splitlines():
        raw_line = line.rstrip("\r\n")
        if not raw_line.strip():
            continue
        leading = raw_line.lstrip()
        if leading[:10].lower() == "#httponly_":
            entry = leading[10:]
        elif leading.startswith("#"):
            continue
        else:
            entry = leading

        cols = entry.split("\t")
        if len(cols) >= 7:
            domain = cols[0].strip()
            name = cols[5].strip()
            value = cols[6].strip()
            if domain and name:
                parts.append(f"{name}={value}")
    return parts


def _parse_raw_cookie_lines(raw: str) -> list[str]:
    pairs: list[str] = []
    for line in raw.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        candidate = _COOKIE_HEADER_PREFIX_RE.sub("", stripped)
        segments = [seg.strip() for seg in candidate.split(";") if seg.strip()]
        if not segments:
            continue
        line_pairs: list[str] = []
        valid_line = True
        for seg in segments:
            if "=" not in seg:
                valid_line = False
                break
            name, value = seg.split("=", 1)
            name = name.strip()
            if not name or any(ch.isspace() for ch in name):
                valid_line = False
                break
            line_pairs.append(f"{name}={value.strip()}")
        if valid_line and line_pairs:
            pairs.extend(line_pairs)
    return pairs


def load_cookies(path: str | Path) -> str:
    """Load cookies from a Netscape jar (including ``#HttpOnly_``), raw header, or JSON file."""
    cookie_path = Path(path)
    raw_text = cookie_path.read_text(encoding="utf-8")
    stripped = raw_text.strip()
    if not stripped:
        raise AuthError(f"cookies file is empty: {cookie_path}")

    if stripped.startswith(("{", "[")):
        json_parts = _parse_json_cookies(stripped)
        if json_parts is not None:
            if not json_parts:
                raise AuthError(f"no cookies found in JSON file: {cookie_path}")
            return "; ".join(json_parts)

    netscape_parts = _parse_netscape_cookies(raw_text)
    if netscape_parts:
        return "; ".join(netscape_parts)

    raw_parts = _parse_raw_cookie_lines(raw_text)
    if raw_parts:
        return "; ".join(raw_parts)

    raise AuthError(f"could not parse cookies file: {cookie_path}")


def _raise_on_redirect(response: Any, endpoint: str) -> None:
    """Refuse 3xx responses from cookie-bearing muse.ai calls instead of following them."""
    status = int(getattr(response, "status_code", 0) or 0)
    if 300 <= status < 400:
        raise AuthError(
            f"{endpoint} -> unexpected redirect (HTTP {status}); refusing to follow it with "
            "Muse session cookies (cookies expired? re-login)"
        )


def fetch_access_token(cookies: str) -> str:
    """Validate cookies against ``/api/auth/check`` and return the bearer access token."""
    response = _require_http().post(
        "https://muse.ai/api/auth/check",
        headers=hatch_headers(cookies),
        data=b"",
        impersonate="chrome",
        timeout=20,
        allow_redirects=False,
    )
    _raise_on_redirect(response, "auth/check")
    if response.status_code != 200:
        raise AuthError(
            f"auth/check -> {response.status_code} {response.text[:120]} (cookies expired? re-login)"
        )
    try:
        token = response.json()["access_token"]
    except (ValueError, KeyError, TypeError) as exc:
        raise AuthError(f"auth/check returned unexpected payload: {response.text[:120]!r}") from exc
    return str(token)


def fetch_hatch_token(cookies: str, access_token: str, vm_id: str) -> str:
    """Exchange a Muse access token for a scoped Noise gateway hatch token."""
    response = _require_http().post(
        "https://muse.ai/api/hatch/token",
        headers=hatch_headers(cookies, access_token),
        json={"vmAddress": f"wss://{vm_id}.metaaivm.com/", "vmName": vm_id},
        impersonate="chrome",
        timeout=20,
        allow_redirects=False,
    )
    _raise_on_redirect(response, "hatch/token")
    if response.status_code != 200:
        raise AuthError(f"hatch/token -> {response.status_code} {response.text[:160]}")
    try:
        token = response.json()["token"]
    except (ValueError, KeyError, TypeError) as exc:
        raise AuthError(f"hatch/token returned unexpected payload: {response.text[:160]!r}") from exc
    return str(token)


def fetch_session_info(cookies: str) -> dict[str, Any]:
    """Discover the user's assigned personal VM (``vm_id`` and session metadata)."""
    response = _require_http().get(
        "https://muse.ai/api/session",
        headers=hatch_headers(cookies),
        impersonate="chrome",
        timeout=20,
        allow_redirects=False,
    )
    _raise_on_redirect(response, "api/session")
    if response.status_code != 200:
        raise AuthError(f"api/session -> {response.status_code} (cookies expired? re-login)")
    try:
        info = response.json()
    except ValueError as exc:
        raise AuthError(f"api/session returned non-JSON ({response.text[:80]!r})") from exc
    if not isinstance(info, dict):
        raise AuthError(f"api/session returned unexpected payload ({info!r})")
    if (
        info.get("status") == "unavailable"
        and isinstance(info.get("vm_resolution_issue"), dict)
        and info["vm_resolution_issue"].get("kind") == "retryable"
    ):
        raise VMUnavailableError(-1, "Muse VM resolution is temporarily unavailable")
    if "vm_id" not in info:
        raise GatewayError(-1, "session response did not include vm_id")
    return info


class Subscription:
    """Live NDJSON event stream over a multiplexed ``Gateway`` stream."""

    def __init__(
        self,
        gateway: Gateway,
        stream_id: int,
        frame_queue: queue_mod.Queue[Any],
        service_id: int,
        initial_buf: bytes = b"",
        ended: bool = False,
    ) -> None:
        self._gw = gateway
        self.stream_id = stream_id
        self._q = frame_queue
        self._service_id = service_id
        self._buf = bytearray(initial_buf or b"")
        self._pending: collections.deque[bytes] = collections.deque()
        self._ended = bool(ended)
        self._closed = False
        self._extract_lines()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def _extract_lines(self) -> None:
        while True:
            idx = self._buf.find(b"\n")
            if idx == -1:
                break
            line = bytes(self._buf[:idx])
            del self._buf[: idx + 1]
            if line.strip():
                self._pending.append(line)

    def next_raw(self, timeout: float = 1.0) -> bytes | None:
        """Return next NDJSON line bytes, ``None`` on timeout, or raise ``StopIteration`` on EOF."""
        if self._pending:
            return self._pending.popleft()
        if self._ended or self._closed:
            if self._buf.strip():
                tail = bytes(self._buf)
                self._buf.clear()
                return tail
            raise StopIteration

        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            if self._pending:
                return self._pending.popleft()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            try:
                item = self._q.get(timeout=remaining)
            except queue_mod.Empty:
                return None
            if item is None:
                self._ended = True
                if self._buf.strip():
                    tail = bytes(self._buf)
                    self._buf.clear()
                    return tail
                raise StopIteration
            if isinstance(item, BaseException):
                self._ended = True
                if self._closed:
                    raise StopIteration
                raise item
            kind = item.WhichOneof("kind")
            if kind == "body_chunk":
                if item.body_chunk.data:
                    self._buf.extend(item.body_chunk.data)
                    self._extract_lines()
                if item.body_chunk.end_body:
                    self._ended = True
                if self._pending:
                    return self._pending.popleft()
                if self._ended:
                    if self._buf.strip():
                        tail = bytes(self._buf)
                        self._buf.clear()
                        return tail
                    raise StopIteration
            elif kind == "reset":
                self._ended = True
                if self._pending:
                    return self._pending.popleft()
                raise StopIteration

    def next_json(self, timeout: float = 1.0) -> Any | None:
        """Return next decoded JSON value, ``None`` on timeout, or raise ``StopIteration`` on EOF."""
        deadline = time.monotonic() + max(0.0, float(timeout))
        while True:
            if self._pending:
                raw = self.next_raw(timeout=0.0)
            else:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if self._ended or self._closed:
                        raw = self.next_raw(timeout=0.0)
                    else:
                        return None
                else:
                    raw = self.next_raw(timeout=remaining)
            if raw is None:
                return None
            try:
                return json.loads(raw)
            except json.JSONDecodeError:
                continue

    def close(self) -> None:
        """Close the subscription locally and reset the remote gateway stream."""
        if self._closed:
            return
        self._closed = True
        self._ended = True
        with contextlib.suppress(Exception):
            self._q.put_nowait(None)
        self._gw.reset_stream(
            self.stream_id,
            service_id=self._service_id,
            code=0,
            reason="client_unsubscribed",
        )


class Gateway:
    """One authenticated, stream-multiplexed Noise-XX connection to a personal Muse VM."""

    def __init__(
        self,
        cookies: str,
        vm_id: str | None = None,
        access_token: str | None = None,
        hatch_token: str | None = None,
    ) -> None:
        if vm_id is None:
            vm_id = str(fetch_session_info(cookies)["vm_id"])
        self.vm_id: str = vm_id
        resolved_access = access_token or fetch_access_token(cookies)
        resolved_hatch = hatch_token or fetch_hatch_token(cookies, resolved_access, vm_id)
        url = (
            f"wss://{GATEWAY_HOST}/v1/noise?vm_id={urllib.parse.quote(vm_id, safe='')}"
            f"&auth_token={urllib.parse.quote(resolved_hatch, safe='')}"
        )
        _require_http()
        self.ws: Any = WebSocket()
        try:
            self.ws.connect(url, impersonate="chrome", timeout=20)
        except Exception as exc:
            with contextlib.suppress(Exception):
                self.ws.close()
            if _is_vm_unavailable_ws_error(exc):
                raise VMUnavailableError(
                    502,
                    "Muse VM refused the gateway handshake (502); it is asleep or restarting",
                ) from exc
            raise

        try:
            noise = NoiseConnection.from_name(b"Noise_XX_25519_AESGCM_SHA256")
            noise.set_as_initiator()
            noise.set_keypair_from_private_bytes(Keypair.STATIC, os.urandom(32))
            noise.start_handshake()
            self.ws.send_bytes(bytes(noise.write_message(b"")))
            m2, _ = self.ws.recv()
            noise.read_message(bytes(m2))
            self.ws.send_bytes(bytes(noise.write_message(b"")))
            if not noise.handshake_finished:
                raise ConnectionError("Noise-XX handshake did not complete")
        except BaseException:
            with contextlib.suppress(Exception):
                self.ws.close()
            raise

        self.noise: NoiseConnection = noise
        self.stream: int = 1
        self._send_lock = threading.Lock()
        self._recv_lock = threading.Lock()
        self._rx_chunks: dict[int, dict[int, bytes]] = {}
        self._streams: dict[int, queue_mod.Queue[Any]] = {}
        self._streams_lock = threading.Lock()
        self._closed = False
        self._reader_error: BaseException | None = None
        self._reader_thread = threading.Thread(
            target=self._demux_loop,
            name=f"muse-gw-{str(vm_id)[:8]}",
            daemon=True,
        )
        self._reader_thread.start()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def is_alive(self) -> bool:
        """Return True if the gateway connection has not closed or failed."""
        return (not self._closed) and (self._reader_error is None)

    # -- low-level framing -------------------------------------------------
    def _send_envelope(self, service_id: int, frame_bytes: bytes) -> None:
        outer_bytes = ServiceRequest(service=service_id, payload=frame_bytes).SerializeToString()
        chunk_id = struct.unpack("<q", os.urandom(8))[0]
        # Noise AEAD transport messages are capped at 65535 bytes; split larger
        # envelopes across 48 KB NoiseTransportFrame chunks to keep overhead safe.
        parts = [
            outer_bytes[i : i + NOISE_CHUNK_SIZE]
            for i in range(0, len(outer_bytes), NOISE_CHUNK_SIZE)
        ] or [b""]
        total = len(parts)
        with self._send_lock:
            for idx, part in enumerate(parts):
                frame = NoiseTransportFrame(
                    chunk_id=chunk_id,
                    chunk_index=idx,
                    total_chunks=total,
                    payload=part,
                )
                self.ws.send_bytes(bytes(self.noise.encrypt(frame.SerializeToString())))

    def _read_frame(self, timeout: float = 15.0) -> Any:
        # Serialize ws.recv and Noise decrypt so concurrent callers never
        # desynchronize the transport cipher state.
        with self._recv_lock:
            while True:
                data, _flags = self.ws.recv(timeout=timeout)
                if not data:
                    raise EOFError("Muse gateway WebSocket closed")
                plaintext = bytes(self.noise.decrypt(bytes(data)))
                ntf = NoiseTransportFrame()
                ntf.ParseFromString(plaintext)
                total = ntf.total_chunks or 1
                if total <= 1:
                    outer_payload = bytes(ntf.payload)
                    break
                bucket = self._rx_chunks.setdefault(ntf.chunk_id, {})
                bucket[ntf.chunk_index] = bytes(ntf.payload)
                if len(bucket) >= total:
                    outer_payload = b"".join(bucket[i] for i in range(total))
                    del self._rx_chunks[ntf.chunk_id]
                    break
        sr = ServiceResponse()
        sr.ParseFromString(outer_payload)
        sf = ServiceFrame()
        sf.ParseFromString(sr.payload)
        return sf

    def _is_recv_timeout(self, exc: BaseException) -> bool:
        if isinstance(exc, (TimeoutError, WebSocketTimeout)):
            return True
        if getattr(exc, "code", None) == 28:
            return True
        return "timed out" in str(exc).lower()

    def _demux_loop(self) -> None:
        ping_pending = False
        try:
            while not self._closed:
                try:
                    sf = self._read_frame(timeout=15.0)
                except BaseException as exc:
                    if self._closed:
                        break
                    if self._is_recv_timeout(exc):
                        with self._streams_lock:
                            has_active = bool(self._streams)
                        if not has_active:
                            ping_pending = False
                            continue
                        if ping_pending:
                            raise ConnectionError("Muse gateway keepalive ping timed out") from exc
                        # Send lightweight keepalive so long thinking/tool turns (>20s)
                        # do not drop live subscriptions.
                        self._open("connection.ping", body={})
                        ping_pending = True
                        continue
                    raise
                ping_pending = False
                with self._streams_lock:
                    q = self._streams.get(sf.stream_id)
                if q is not None:
                    q.put(sf)
        except BaseException as exc:  # noqa: BLE001
            if not self._closed:
                self._reader_error = exc
            with self._streams_lock:
                queues = list(self._streams.values())
            for q in queues:
                with contextlib.suppress(Exception):
                    q.put(exc)

    def _unregister_stream(self, sid: int) -> None:
        with self._streams_lock:
            self._streams.pop(sid, None)

    def reset_stream(
        self,
        stream_id: int,
        service_id: int = 0,
        code: int = 0,
        reason: str = "cancelled",
    ) -> None:
        """Unregister a stream locally and send a polite ServiceFrame reset."""
        self._unregister_stream(stream_id)
        if self._closed or self._reader_error is not None:
            return
        with contextlib.suppress(Exception):
            frame = ServiceFrame(stream_id=stream_id)
            frame.reset.code = int(code)
            frame.reset.reason = str(reason)
            self._send_envelope(service_id, frame.SerializeToString())

    def _open_stream_queue(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
    ) -> tuple[int, queue_mod.Queue[Any], int]:
        if self._closed:
            raise ConnectionError("Muse gateway is closed")
        if self._reader_error is not None:
            raise ConnectionError(f"Muse gateway disconnected: {self._reader_error}") from self._reader_error
        route = ROUTES[method]
        path: str = route["path"]
        for key, value in (path_params or {}).items():
            path = path.replace("{" + key + "}", urllib.parse.quote(str(value), safe=""))
        if query:
            qs = urllib.parse.urlencode({k: v for k, v in query.items() if v is not None})
            if qs:
                path = path + ("&" if "?" in path else "?") + qs
        raw = b"" if body is None else (body if isinstance(body, bytes) else json.dumps(body).encode("utf-8"))
        req = ApplicationRequest(verb=route["http"], path=path, body=raw, end_body=True)
        h_req_id = req.headers.add()
        h_req_id.key = "x-request-id"
        h_req_id.value = str(uuid.uuid4())
        if raw:
            h_ct = req.headers.add()
            h_ct.key = "content-type"
            h_ct.value = "application/json"
        service_id = SERVICE_IDS.get(route.get("service", "daemon"), 0)
        frame_queue: queue_mod.Queue[Any] = queue_mod.Queue()
        with self._streams_lock:
            sid = self.stream
            self.stream += 1
            self._streams[sid] = frame_queue
        frame = ServiceFrame(stream_id=sid)
        frame.request.CopyFrom(req)
        try:
            self._send_envelope(service_id, frame.SerializeToString())
        except Exception:
            self._unregister_stream(sid)
            raise
        return sid, frame_queue, service_id

    def _open(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
    ) -> int:
        sid, _q, _svc = self._open_stream_queue(method, path_params, body, query)
        self._unregister_stream(sid)
        return sid

    def _wait_frame(self, frame_queue: queue_mod.Queue[Any], deadline: float) -> Any:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("timed out waiting for gateway frame")
        try:
            item = frame_queue.get(timeout=remaining)
        except queue_mod.Empty:
            raise TimeoutError("timed out waiting for gateway frame") from None
        if isinstance(item, BaseException):
            raise item
        return item

    def open_stream(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
        timeout: float = 15.0,
    ) -> int:
        """Open a streaming request and wait for its initial 2xx HTTP response frame."""
        sid, q, _svc = self._open_stream_queue(method, path_params, body, query)
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                sf = self._wait_frame(q, deadline)
                kind = sf.WhichOneof("kind")
                if kind == "response":
                    status = sf.response.status
                    if status < 200 or status >= 300:
                        payload = bytes(sf.response.body or b"")[:500].decode("utf-8", "replace")
                        raise GatewayError(status, payload)
                    return sid
                if kind == "reset":
                    raise GatewayError(-1, f"stream reset {sf.reset.code}: {sf.reset.reason}")
            raise TimeoutError(f"no response header for {method}")
        finally:
            self._unregister_stream(sid)

    def open_subscription(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
        timeout: float = 15.0,
    ) -> Subscription:
        """Open a live NDJSON subscription stream and return a ``Subscription`` handle."""
        sid, q, svc = self._open_stream_queue(method, path_params, body, query)
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                sf = self._wait_frame(q, deadline)
                kind = sf.WhichOneof("kind")
                if kind == "response":
                    status = sf.response.status
                    initial_body = bytes(sf.response.body or b"")
                    if status < 200 or status >= 300:
                        self._unregister_stream(sid)
                        raise GatewayError(status, initial_body[:500].decode("utf-8", "replace"))
                    return Subscription(
                        self,
                        sid,
                        q,
                        svc,
                        initial_buf=initial_body,
                        ended=bool(sf.response.end_body),
                    )
                if kind == "reset":
                    self._unregister_stream(sid)
                    raise GatewayError(-1, f"stream reset {sf.reset.code}: {sf.reset.reason}")
            self._unregister_stream(sid)
            raise TimeoutError(f"no response header for {method}")
        except BaseException:
            self._unregister_stream(sid)
            raise

    # -- unary request/response --------------------------------------------
    def request(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> bytes:
        """Perform a unary gateway RPC and return the raw response payload bytes."""
        route = ROUTES[method]
        if route["http"] == "GET" and body is not None and query is None:
            query, body = body, None
        sid, q, svc = self._open_stream_queue(method, path_params, body, query)
        status: int | None = None
        chunks: list[bytes] = []
        ended = False
        server_reset = False
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                try:
                    sf = self._wait_frame(q, deadline)
                except TimeoutError:
                    break
                kind = sf.WhichOneof("kind")
                if kind == "response":
                    status = sf.response.status
                    if sf.response.body:
                        chunks.append(bytes(sf.response.body))
                    if sf.response.end_body:
                        ended = True
                        break
                elif kind == "body_chunk":
                    chunks.append(bytes(sf.body_chunk.data))
                    if sf.body_chunk.end_body:
                        ended = True
                        break
                elif kind == "reset":
                    server_reset = True
                    raise GatewayError(-1, f"stream reset {sf.reset.code}: {sf.reset.reason}")
        finally:
            if ended or server_reset:
                self._unregister_stream(sid)
            else:
                self.reset_stream(sid, service_id=svc, code=0, reason="request_aborted")
        if status is None:
            raise TimeoutError(f"no response for {method}")
        if not ended:
            raise TimeoutError(f"response timed out before end_body for {method}")
        payload = b"".join(chunks)
        if status < 200 or status >= 300:
            raise GatewayError(status, payload[:500].decode("utf-8", "replace"))
        return payload

    @overload
    def download_raw(
        self,
        rel_path: str,
        dest_path: None = None,
        timeout: float = 120.0,
        max_bytes: int | None = None,
    ) -> bytes: ...

    @overload
    def download_raw(
        self,
        rel_path: str,
        dest_path: str | Path,
        timeout: float = 120.0,
        max_bytes: int | None = None,
    ) -> int: ...

    def download_raw(
        self,
        rel_path: str,
        dest_path: str | Path | None = None,
        timeout: float = 120.0,
        max_bytes: int | None = None,
    ) -> bytes | int:
        """Download a file from the Muse VM via ``GET /media/raw/<rel_path>``.

        When ``dest_path`` is provided, streams chunks to a temporary file in the
        same directory and atomically replaces ``dest_path``, returning total bytes
        written. Otherwise returns the downloaded ``bytes``.
        """
        if not isinstance(rel_path, str) or not rel_path.strip():
            raise ValueError("rel_path must be a non-empty string")
        cleaned = rel_path.strip().removeprefix("sandbox://").lstrip("/")
        parts = [p for p in cleaned.split("/") if p and p != "."]
        if not parts or any(p == ".." for p in parts):
            raise ValueError(f"invalid remote path: {rel_path!r}")
        encoded = "/".join(urllib.parse.quote(p, safe="") for p in parts)
        path = f"/media/raw/{encoded}"

        if self._closed:
            raise ConnectionError("Muse gateway is closed")
        if self._reader_error is not None:
            raise ConnectionError(f"Muse gateway disconnected: {self._reader_error}") from self._reader_error

        req = ApplicationRequest(verb="GET", path=path, body=b"", end_body=True)
        h_req_id = req.headers.add()
        h_req_id.key = "x-request-id"
        h_req_id.value = str(uuid.uuid4())
        q: queue_mod.Queue[Any] = queue_mod.Queue()
        with self._streams_lock:
            sid = self.stream
            self.stream += 1
            self._streams[sid] = q
        frame = ServiceFrame(stream_id=sid)
        frame.request.CopyFrom(req)
        try:
            self._send_envelope(0, frame.SerializeToString())
        except Exception:
            self._unregister_stream(sid)
            raise

        status: int | None = None
        total = 0
        chunks: list[bytes] | None = [] if dest_path is None else None
        fh: Any = None
        tmp_path: Path | None = None
        dest_file = Path(dest_path) if dest_path is not None else None
        err_preview = bytearray()
        ended = False
        server_reset = False
        deadline = time.monotonic() + timeout
        try:
            if dest_file is not None:
                dest_file.parent.mkdir(parents=True, exist_ok=True)
                tmp_path = dest_file.parent / f".{dest_file.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
                fh = tmp_path.open("wb")

            def _consume(data: bytes) -> None:
                nonlocal total
                if not data:
                    return
                if status is not None and (status < 200 or status >= 300):
                    if len(err_preview) < 500:
                        err_preview.extend(data[: 500 - len(err_preview)])
                    return
                total += len(data)
                if max_bytes is not None and total > max_bytes:
                    raise ValueError(f"remote file exceeds max_bytes ({max_bytes})")
                if fh is not None:
                    fh.write(data)
                elif chunks is not None:
                    chunks.append(data)

            while time.monotonic() < deadline:
                try:
                    sf = self._wait_frame(q, deadline)
                except TimeoutError:
                    break
                kind = sf.WhichOneof("kind")
                if kind == "response":
                    status = sf.response.status
                    if sf.response.body:
                        _consume(bytes(sf.response.body))
                    if sf.response.end_body:
                        ended = True
                        break
                elif kind == "body_chunk":
                    _consume(bytes(sf.body_chunk.data))
                    if sf.body_chunk.end_body:
                        ended = True
                        break
                elif kind == "reset":
                    server_reset = True
                    raise GatewayError(-1, f"stream reset {sf.reset.code}: {sf.reset.reason}")

            if status is None:
                raise TimeoutError(f"no response for GET {path}")
            if not ended:
                raise TimeoutError(f"download timed out before end_body for GET {path}")
            if status < 200 or status >= 300:
                raise GatewayError(status, bytes(err_preview).decode("utf-8", "replace"))
            if fh is not None and dest_file is not None and tmp_path is not None:
                fh.close()
                fh = None
                os.replace(tmp_path, dest_file)
                tmp_path = None
                return total
            return b"".join(chunks or [])
        finally:
            if ended or server_reset:
                self._unregister_stream(sid)
            else:
                self.reset_stream(sid, service_id=0, code=0, reason="download_aborted")
            if fh is not None:
                with contextlib.suppress(OSError):
                    fh.close()
            if tmp_path is not None:
                with contextlib.suppress(OSError):
                    tmp_path.unlink()

    def call_json(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> Any:
        """Perform a unary JSON gateway RPC and unwrap ``result`` on success."""
        raw = self.request(method, path_params, body, query, timeout)
        try:
            decoded = json.loads(raw) if raw else {}
        except json.JSONDecodeError as exc:
            raise GatewayError(-1, f"non-JSON response: {raw[:200]!r}") from exc
        if isinstance(decoded, dict) and decoded.get("ok") is False:
            raise GatewayError(-1, f"api error: {decoded.get('error')}")
        return decoded.get("result", decoded) if isinstance(decoded, dict) else decoded

    # -- subscriptions (ndjson event streams) -------------------------------
    def subscribe_raw(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
        max_records: int = 100,
        idle_timeout: float = 10.0,
        overall_timeout: float = 120.0,
    ) -> list[bytes]:
        """Open a subscription and collect raw NDJSON record lines until limits expire."""
        sub = self.open_subscription(
            method,
            path_params,
            body,
            query,
            timeout=min(30.0, overall_timeout),
        )
        records: list[bytes] = []
        deadline = time.monotonic() + overall_timeout
        idle_deadline = time.monotonic() + idle_timeout
        try:
            while len(records) < max_records:
                now = time.monotonic()
                if now >= deadline or now >= idle_deadline:
                    break
                wait = min(2.0, deadline - now, idle_deadline - now)
                try:
                    rec = sub.next_raw(timeout=wait)
                except StopIteration:
                    break
                if rec is None:
                    continue
                idle_deadline = time.monotonic() + idle_timeout
                records.append(rec)
        finally:
            sub.close()
        return records

    def subscribe_json(
        self,
        method: str,
        path_params: Mapping[str, Any] | None = None,
        body: Any = None,
        query: Mapping[str, Any] | None = None,
        max_records: int = 100,
        idle_timeout: float = 10.0,
        overall_timeout: float = 120.0,
    ) -> list[Any]:
        """Open a subscription and collect decoded JSON records."""
        out: list[Any] = []
        for line in self.subscribe_raw(
            method,
            path_params=path_params,
            body=body,
            query=query,
            max_records=max_records,
            idle_timeout=idle_timeout,
            overall_timeout=overall_timeout,
        ):
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return out

    def close(self) -> None:
        """Close the WebSocket, wake all waiting streams, and join the reader thread."""
        self._closed = True
        with contextlib.suppress(Exception):
            self.ws.close()
        with self._streams_lock:
            queues = list(self._streams.values())
            self._streams.clear()
        eof = EOFError("Muse gateway closed")
        for q in queues:
            with contextlib.suppress(Exception):
                q.put_nowait(eof)
        reader = getattr(self, "_reader_thread", None)
        if reader is not None and reader is not threading.current_thread() and reader.is_alive():
            reader.join(timeout=2.0)


__all__ = [
    "GATEWAY_HOST",
    "NOISE_CHUNK_SIZE",
    "ROUTES",
    "SERVICE_IDS",
    "UA",
    "ApplicationRequest",
    "AuthError",
    "Gateway",
    "GatewayError",
    "NoiseTransportFrame",
    "ServiceFrame",
    "ServiceRequest",
    "ServiceResponse",
    "Subscription",
    "VMUnavailableError",
    "fetch_access_token",
    "fetch_hatch_token",
    "fetch_session_info",
    "hatch_headers",
    "load_cookies",
]
