"""Unit tests for the Muse gateway (mused.core.gateway) and media parser (mused.core.media)."""

from __future__ import annotations

import ast
import base64
import json
import os
import queue
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pytest
from noise.connection import Keypair, NoiseConnection

import mused.core.gateway as gw_mod
from mused.core.gateway import (
    AuthError,
    Gateway,
    GatewayError,
    NoiseTransportFrame,
    ServiceFrame,
    ServiceRequest,
    ServiceResponse,
    VMUnavailableError,
    fetch_access_token,
    fetch_hatch_token,
    fetch_session_info,
    hatch_headers,
    load_cookies,
)


class _FakeNoiseServerWebSocket:
    """In-memory WebSocket paired with a real Noise-XX responder for end-to-end gateway tests."""

    def __init__(self, handler: Any | None = None) -> None:
        self.connected_url: str | None = None
        self.closed = False
        self.received_chunks_per_msg: list[int] = []
        self.received_requests: list[tuple[int, Any]] = []
        self._handler = handler
        self._to_client: queue.Queue[bytes | BaseException | None] = queue.Queue()
        self._server_noise = NoiseConnection.from_name(b"Noise_XX_25519_AESGCM_SHA256")
        self._server_noise.set_as_responder()
        self._server_noise.set_keypair_from_private_bytes(Keypair.STATIC, os.urandom(32))
        self._server_noise.start_handshake()
        self._handshake_step = 0
        self._rx_chunks: dict[int, dict[int, bytes]] = {}
        self._send_lock = threading.Lock()

    def connect(self, url: str, **_kwargs: Any) -> None:
        self.connected_url = url

    def send_bytes(self, data: bytes) -> None:
        if self.closed:
            raise EOFError("socket closed")
        if not self._server_noise.handshake_finished:
            if self._handshake_step == 0:
                self._server_noise.read_message(data)
                m2 = bytes(self._server_noise.write_message(b""))
                self._handshake_step = 1
                self._to_client.put(m2)
            elif self._handshake_step == 1:
                self._server_noise.read_message(data)
                self._handshake_step = 2
                assert self._server_noise.handshake_finished
            return

        pt = bytes(self._server_noise.decrypt(data))
        ntf = NoiseTransportFrame()
        ntf.ParseFromString(pt)
        total = ntf.total_chunks or 1
        if total <= 1:
            outer_bytes = bytes(ntf.payload)
            self.received_chunks_per_msg.append(1)
        else:
            bucket = self._rx_chunks.setdefault(ntf.chunk_id, {})
            bucket[ntf.chunk_index] = bytes(ntf.payload)
            if len(bucket) < total:
                return
            outer_bytes = b"".join(bucket[i] for i in range(total))
            del self._rx_chunks[ntf.chunk_id]
            self.received_chunks_per_msg.append(total)

        sr = ServiceRequest()
        sr.ParseFromString(outer_bytes)
        sf = ServiceFrame()
        sf.ParseFromString(sr.payload)
        self.received_requests.append((sr.service, sf))

        if self._handler is not None:
            self._handler(self, sr.service, sf)

    def push_service_frame(self, sf: ServiceFrame, *, chunk_size: int = 48 * 1024) -> None:
        outer = ServiceResponse(payload=sf.SerializeToString()).SerializeToString()
        parts = [outer[i : i + chunk_size] for i in range(0, len(outer), chunk_size)] or [b""]
        chunk_id = int.from_bytes(os.urandom(8), "little", signed=True)
        with self._send_lock:
            for idx, part in enumerate(parts):
                fr = NoiseTransportFrame(
                    chunk_id=chunk_id,
                    chunk_index=idx,
                    total_chunks=len(parts),
                    payload=part,
                )
                ct = bytes(self._server_noise.encrypt(fr.SerializeToString()))
                self._to_client.put(ct)

    def push_error(self, exc: BaseException) -> None:
        self._to_client.put(exc)

    def recv(self, timeout: float | None = None) -> tuple[bytes, int]:
        wait = 5.0 if timeout is None else float(timeout)
        try:
            item = self._to_client.get(timeout=wait)
        except queue.Empty:
            raise TimeoutError("recv timed out") from None
        if item is None:
            return b"", 0
        if isinstance(item, BaseException):
            raise item
        return item, 0

    def close(self) -> None:
        self.closed = True
        self._to_client.put(None)


def test_assets_loaded_strictly_from_package_not_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ROUTES and descriptors must load from mused.core.assets even when cwd is poisoned."""
    (tmp_path / "routes.json").write_text(
        json.dumps([{"method": "poisoned.only", "http": "GET", "path": "/poisoned"}]),
        encoding="utf-8",
    )
    (tmp_path / "desc0.bin").write_bytes(b"POISONED_DESC_0")
    (tmp_path / "desc1.bin").write_bytes(b"POISONED_DESC_1")

    monkeypatch.chdir(tmp_path)

    # In-process loader calls must ignore poisoned cwd files.
    routes = gw_mod._load_routes()
    assert len(routes) > 200
    assert "poisoned.only" not in routes
    assert "chat.history" in routes
    assert "connection.ping" in routes

    pool = gw_mod._build_descriptor_pool()
    assert pool.FindMessageTypeByName("ingress_rev_proxy.NoiseTransportFrame") is not None

    # Cold import in a fresh interpreter whose cwd contains poisoned assets must also succeed.
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import mused.core.gateway as g; "
                "assert len(g.ROUTES) > 200; "
                "assert 'poisoned.only' not in g.ROUTES; "
                "assert 'chat.history' in g.ROUTES; "
                "f = g.NoiseTransportFrame(chunk_id=1, chunk_index=0, total_chunks=1, payload=b'ok'); "
                "assert f.payload == b'ok'"
            ),
        ],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert gw_mod.SERVICE_IDS == {"daemon": 0, "sentinel": 1, "vault": 2, "authd": 3}


def test_load_cookies_parses_netscape_httponly_raw_and_json(tmp_path: Path) -> None:
    """load_cookies parses #HttpOnly_ Netscape rows, raw headers, JSON maps, and rejects empties."""
    # 1. Netscape with #HttpOnly_ prefix and standard rows
    netscape_file = tmp_path / "netscape.txt"
    netscape_file.write_text(
        "# Netscape HTTP Cookie File\n"
        "# This is a comment\n"
        "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tabc\n"
        ".muse.ai\tTRUE\t/\tTRUE\t0\tdatr\txyz\n",
        encoding="utf-8",
    )
    assert load_cookies(netscape_file) == "hatch_sess=abc; datr=xyz"

    # 2. Netscape with ONLY an #HttpOnly_ row
    httponly_only = tmp_path / "httponly_only.txt"
    httponly_only.write_text(
        "#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tabc==\n",
        encoding="utf-8",
    )
    assert load_cookies(httponly_only) == "hatch_sess=abc=="

    # 3. Raw Cookie: header and bare a=b; c=d string
    raw_header = tmp_path / "raw_header.txt"
    raw_header.write_text("Cookie: hatch_sess=abc; datr=xyz\n", encoding="utf-8")
    assert load_cookies(raw_header) == "hatch_sess=abc; datr=xyz"

    bare_raw = tmp_path / "bare_raw.txt"
    bare_raw.write_text("a=b; c=d\n", encoding="utf-8")
    assert load_cookies(bare_raw) == "a=b; c=d"

    # 4. JSON cookie maps (nested {"cookies": {...}} and flat dict)
    json_nested = tmp_path / "nested.json"
    json_nested.write_text(json.dumps({"cookies": {"hatch_sess": "abc", "datr": "xyz"}}), encoding="utf-8")
    assert load_cookies(json_nested) == "hatch_sess=abc; datr=xyz"

    json_flat = tmp_path / "flat.json"
    json_flat.write_text(json.dumps({"a": "1", "b": "2"}), encoding="utf-8")
    assert load_cookies(json_flat) == "a=1; b=2"

    # 5. Empty / comment-only / empty JSON / garbage must raise AuthError
    for name, content in (
        ("empty.txt", "   \n"),
        ("comments.txt", "# just a comment\n# another\n"),
        ("empty.json", "{}"),
        ("empty_nested.json", '{"cookies": {}}'),
        ("garbage.txt", "not a valid cookie line"),
    ):
        bad_file = tmp_path / name
        bad_file.write_text(content, encoding="utf-8")
        with pytest.raises(AuthError):
            load_cookies(bad_file)


def test_gateway_502_maps_to_vm_unavailable_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mocked WebSocket raising a 502 upgrade error maps to VMUnavailableError."""

    class _Failing502WebSocket:
        def __init__(self) -> None:
            self.closed = False

        def connect(self, _url: str, **_kwargs: Any) -> None:
            raise RuntimeError("curl_cffi.CurlError: Refused WebSocket upgrade (HTTP 502 Bad Gateway)")

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(gw_mod, "WebSocket", _Failing502WebSocket)

    with pytest.raises(VMUnavailableError) as exc_info:
        Gateway(cookies="hatch_sess=abc", vm_id="vm-502", access_token="acc", hatch_token="ht")
    assert isinstance(exc_info.value, GatewayError)
    assert "502" in str(exc_info.value)


def test_hatch_headers_and_http_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    """hatch_headers and HTTPS auth/session helpers handle success and error responses."""
    h1 = hatch_headers("hatch_sess=abc")
    assert h1["Cookie"] == "hatch_sess=abc"
    assert "Authorization" not in h1
    assert h1["Origin"] == "https://muse.ai"

    h2 = hatch_headers("hatch_sess=abc", access_token="tok-123")
    assert h2["Authorization"] == "Bearer tok-123"

    class _Resp:
        def __init__(self, status_code: int, body: Any = None, text: str = "") -> None:
            self.status_code = status_code
            self._body = body
            self.text = text

        def json(self) -> Any:
            if isinstance(self._body, BaseException):
                raise self._body
            return self._body

    class _FakeRQ:
        def __init__(self) -> None:
            self.get_resp = _Resp(200, {"vm_id": "vm-123"})
            self.post_resp = _Resp(200, {"access_token": "acc-1", "token": "hatch-1"})

        def get(self, *_args: Any, **_kwargs: Any) -> _Resp:
            return self.get_resp

        def post(self, *_args: Any, **_kwargs: Any) -> _Resp:
            return self.post_resp

    fake_rq = _FakeRQ()
    monkeypatch.setattr(gw_mod, "rq", fake_rq)
    monkeypatch.setattr(gw_mod, "WebSocket", object)

    assert fetch_access_token("hatch_sess=abc") == "acc-1"
    assert fetch_hatch_token("hatch_sess=abc", "acc-1", "vm-123") == "hatch-1"
    assert fetch_session_info("hatch_sess=abc") == {"vm_id": "vm-123"}

    fake_rq.get_resp = _Resp(
        200,
        {"status": "unavailable", "vm_resolution_issue": {"kind": "retryable"}},
    )
    with pytest.raises(VMUnavailableError):
        fetch_session_info("hatch_sess=abc")

    fake_rq.get_resp = _Resp(200, {"status": "ok"})
    with pytest.raises(GatewayError):
        fetch_session_info("hatch_sess=abc")

    fake_rq.get_resp = _Resp(401, {}, text="unauthorized")
    with pytest.raises(AuthError):
        fetch_session_info("hatch_sess=abc")

    fake_rq.post_resp = _Resp(403, {}, text="forbidden")
    with pytest.raises(AuthError):
        fetch_access_token("hatch_sess=abc")
    with pytest.raises(AuthError):
        fetch_hatch_token("hatch_sess=abc", "acc-1", "vm-123")


def test_gateway_noise_handshake_chunking_streaming_download_and_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify Noise-XX handshake, 48 KB chunking, subscriptions, download_raw, and clean close."""
    ws_holder: dict[str, _FakeNoiseServerWebSocket] = {}

    def _handle(server: _FakeNoiseServerWebSocket, _service: int, sf: ServiceFrame) -> None:
        if sf.WhichOneof("kind") != "request":
            return
        req = sf.request
        if req.path == "/api/chat/sxs/select":
            resp = ServiceFrame(stream_id=sf.stream_id)
            resp.response.status = 200
            # Large response > 48 KB to exercise multi-chunk NoiseTransportFrame receive
            large_body = json.dumps({"ok": True, "result": {"pad": "x" * 60000}}).encode("utf-8")
            resp.response.body = large_body
            resp.response.end_body = True
            server.push_service_frame(resp, chunk_size=16 * 1024)
        elif req.path.startswith("/media/raw/"):
            resp = ServiceFrame(stream_id=sf.stream_id)
            resp.response.status = 200
            resp.response.body = b"hello "
            resp.response.end_body = False
            server.push_service_frame(resp)

            chunk = ServiceFrame(stream_id=sf.stream_id)
            chunk.body_chunk.data = b"world!"
            chunk.body_chunk.end_body = True
            server.push_service_frame(chunk)
        elif req.path == "/tasks":
            resp = ServiceFrame(stream_id=sf.stream_id)
            resp.response.status = 200
            resp.response.body = json.dumps({"ok": False, "error": "task_failed"}).encode("utf-8")
            resp.response.end_body = True
            server.push_service_frame(resp)
        elif req.path == "/activity":
            resp = ServiceFrame(stream_id=sf.stream_id)
            resp.response.status = 500
            resp.response.body = b"internal error"
            resp.response.end_body = True
            server.push_service_frame(resp)
        else:
            # Subscription-style NDJSON stream
            resp = ServiceFrame(stream_id=sf.stream_id)
            resp.response.status = 200
            resp.response.body = b'{"event":"first"}\nnot-json\n'
            resp.response.end_body = False
            server.push_service_frame(resp)

            chunk = ServiceFrame(stream_id=sf.stream_id)
            chunk.body_chunk.data = b'{"event":"second"}\n'
            chunk.body_chunk.end_body = True
            server.push_service_frame(chunk)

    def _ws_factory() -> _FakeNoiseServerWebSocket:
        ws = _FakeNoiseServerWebSocket(handler=_handle)
        ws_holder["ws"] = ws
        return ws

    monkeypatch.setattr(gw_mod, "WebSocket", _ws_factory)
    monkeypatch.setattr(gw_mod, "rq", object())

    gw = Gateway(cookies="hatch_sess=abc", vm_id="vm-test-1", access_token="acc", hatch_token="ht")
    try:
        assert gw.is_alive()

        # 1. Send >48 KB POST body (verifies 48 KB outgoing chunking) + >48 KB multi-chunk response
        big_payload = {"blob": "A" * 110_000}
        result = gw.call_json("chat.sxs.select", body=big_payload)
        assert len(result["pad"]) == 60000
        assert ws_holder["ws"].received_chunks_per_msg[-1] >= 3

        # 2. Live subscription NDJSON parsing (skips invalid JSON lines in next_json)
        sub = gw.open_subscription("chat.mark_seen", path_params={"thread_id": "t-1"}, body={"seen": True})
        assert sub.next_json(timeout=2.0) == {"event": "first"}
        assert sub.next_json(timeout=2.0) == {"event": "second"}
        with pytest.raises(StopIteration):
            sub.next_json(timeout=0.5)
        sub.close()

        # 2b. subscribe_json convenience wrapper & open_stream + error handling
        records = gw.subscribe_json(
            "chat.mark_seen",
            path_params={"thread_id": "t-2"},
            body={"seen": True},
            max_records=5,
            idle_timeout=1.0,
            overall_timeout=5.0,
        )
        assert records == [{"event": "first"}, {"event": "second"}]

        with pytest.raises(GatewayError, match="task_failed"):
            gw.call_json("tasks.list")
        with pytest.raises(GatewayError) as err_500:
            gw.open_stream("activity.list")
        assert err_500.value.status == 500

        # 3. download_raw in-memory & atomic dest_path + path traversal guard
        assert gw.download_raw("sandbox://workspace/notes.txt") == b"hello world!"
        dest = tmp_path / "sub" / "notes.txt"
        written = gw.download_raw("workspace/notes.txt", dest_path=dest)
        assert written == 12
        assert dest.read_bytes() == b"hello world!"

        with pytest.raises(ValueError, match="max_bytes"):
            gw.download_raw("workspace/notes.txt", max_bytes=4)
        with pytest.raises(ValueError, match="invalid remote path"):
            gw.download_raw("../etc/passwd")
    finally:
        gw.close()

    assert not gw.is_alive()
    assert ws_holder["ws"].closed
    assert not gw._reader_thread.is_alive()


def test_gateway_keepalive_ping_on_active_stream_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """When an active stream waits past recv timeout, demux sends connection.ping."""
    ping_seen = threading.Event()

    def _handle(server: _FakeNoiseServerWebSocket, _service: int, sf: ServiceFrame) -> None:
        if sf.WhichOneof("kind") != "request":
            return
        if sf.request.path == gw_mod.ROUTES["connection.ping"]["path"]:
            ping_seen.set()
            resp = ServiceFrame(stream_id=sf.stream_id)
            resp.response.status = 200
            resp.response.end_body = True
            server.push_service_frame(resp)

    ws_holder: dict[str, _FakeNoiseServerWebSocket] = {}

    def _ws_factory() -> _FakeNoiseServerWebSocket:
        ws = _FakeNoiseServerWebSocket(handler=_handle)
        ws_holder["ws"] = ws
        return ws

    monkeypatch.setattr(gw_mod, "WebSocket", _ws_factory)
    monkeypatch.setattr(gw_mod, "rq", object())

    gw = Gateway(cookies="hatch_sess=abc", vm_id="vm-ping", access_token="acc", hatch_token="ht")
    try:
        # Register an active stream and trigger a recv timeout on the reader loop
        sid, q, _svc = gw._open_stream_queue("chat.history")
        ws_holder["ws"].push_error(TimeoutError("recv timed out"))
        assert ping_seen.wait(timeout=3.0), "expected demux loop to emit connection.ping on timeout"
        assert gw.is_alive()
        assert q.empty()
        gw._unregister_stream(sid)
    finally:
        gw.close()
    assert not gw._reader_thread.is_alive()


def test_request_and_download_raw_mid_stream_timeout_raises_and_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mid-stream timeout after 200 end_body=False raises TimeoutError, resets stream, and leaves no partial file."""
    ws_holder: dict[str, _FakeNoiseServerWebSocket] = {}
    reset_stream_ids: list[int] = []

    def _handle(server: _FakeNoiseServerWebSocket, _service: int, sf: ServiceFrame) -> None:
        kind = sf.WhichOneof("kind")
        if kind == "reset":
            reset_stream_ids.append(sf.stream_id)
            return
        if kind != "request":
            return
        # Always send a 200 header with partial body and end_body=False, then stall forever.
        resp = ServiceFrame(stream_id=sf.stream_id)
        resp.response.status = 200
        resp.response.body = b"partial-data-"
        resp.response.end_body = False
        server.push_service_frame(resp)

    def _ws_factory() -> _FakeNoiseServerWebSocket:
        ws = _FakeNoiseServerWebSocket(handler=_handle)
        ws_holder["ws"] = ws
        return ws

    monkeypatch.setattr(gw_mod, "WebSocket", _ws_factory)
    monkeypatch.setattr(gw_mod, "rq", object())

    gw = Gateway(cookies="hatch_sess=abc", vm_id="vm-stall", access_token="acc", hatch_token="ht")
    try:
        # 1. Unary request() must raise TimeoutError rather than returning truncated bytes.
        with pytest.raises(TimeoutError, match="end_body"):
            gw.request("chat.history", timeout=0.15)

        # 2. download_raw() into a new dest_path must raise TimeoutError, not create dest_path, and clean up .tmp.
        dest_dir = tmp_path / "dl"
        dest_new = dest_dir / "file.bin"
        with pytest.raises(TimeoutError, match="end_body"):
            gw.download_raw("workspace/file.bin", dest_path=dest_new, timeout=0.15)
        assert not dest_new.exists()
        assert list(dest_dir.glob("*.tmp")) == []

        # 3. download_raw() into an existing dest_path must not overwrite it and must clean up .tmp.
        dest_existing = dest_dir / "existing.bin"
        dest_existing.write_bytes(b"original-intact")
        with pytest.raises(TimeoutError, match="end_body"):
            gw.download_raw("workspace/existing.bin", dest_path=dest_existing, timeout=0.15)
        assert dest_existing.read_bytes() == b"original-intact"
        assert list(dest_dir.glob("*.tmp")) == []

        # 4. download_raw() in-memory must also raise TimeoutError instead of returning truncated bytes.
        with pytest.raises(TimeoutError, match="end_body"):
            gw.download_raw("workspace/mem.bin", timeout=0.15)

        # 5. download_raw() early abort (max_bytes) must also send a stream reset.
        with pytest.raises(ValueError, match="max_bytes"):
            gw.download_raw("workspace/too_big.bin", max_bytes=4, timeout=0.5)

        # All 5 aborted streams should have sent polite ServiceFrame resets.
        assert len(reset_stream_ids) == 5
    finally:
        gw.close()
    assert not gw._reader_thread.is_alive()


def test_load_cookies_preserves_netscape_trailing_tab_empty_value(tmp_path: Path) -> None:
    """Final Netscape row with empty column 7 ending in a tab must not be dropped by strip()."""
    cookie_file = tmp_path / "trailing_tab.txt"
    cookie_file.write_text("#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\tempty_flag\t", encoding="utf-8")
    assert load_cookies(cookie_file) == "empty_flag="


def test_subscription_next_json_zero_timeout_drains_buffered_lines() -> None:
    """Subscription.next_json(timeout=0) drains already-buffered lines before timing out."""

    class _DummyGW:
        def reset_stream(self, *_args: Any, **_kwargs: Any) -> None:
            pass

    q: queue.Queue[Any] = queue.Queue()
    sub = gw_mod.Subscription(
        _DummyGW(),  # type: ignore[arg-type]
        stream_id=1,
        frame_queue=q,
        service_id=0,
        initial_buf=b'not-json\n{"seq": 1}\n{"seq": 2}\n',
        ended=False,
    )
    assert sub.next_json(timeout=0) == {"seq": 1}
    assert sub.next_json(timeout=0) == {"seq": 2}
    assert sub.next_json(timeout=0) is None
    sub.close()
    with pytest.raises(StopIteration):
        sub.next_json(timeout=0)


# ---------------------------------------------------------------------------
# Task 1.4: mused.core.media tests
# ---------------------------------------------------------------------------


def test_widget_choice_filter_plain_text_and_native_strip_modes() -> None:
    """PlainTextChoiceStreamFilter and replace_widget_tokens handle split tokens, inline mentions, and native stripping."""
    from mused.core.media import (
        NO_WIDGET_INSTRUCTIONS,
        PlainTextChoiceStreamFilter,
        extract_widget_choices,
        render_plain_text_choices,
        replace_widget_tokens,
    )

    assert "muse.create_options" in NO_WIDGET_INSTRUCTIONS
    assert "[[hatch_widget:" in NO_WIDGET_INSTRUCTIONS

    wid = "widget-11111111-2222-3333-4444-555555555555"
    presentation_payload = {
        "data": {
            "widget_json": json.dumps(
                {
                    "widget_id": wid,
                    "type": "options",
                    "options": [
                        {"label": "Deploy to staging"},
                        {"text": "Run tests first"},
                        {"label": "Deploy to staging"},  # duplicate should dedupe
                    ],
                }
            )
        }
    }
    recovered = extract_widget_choices(presentation_payload)
    assert recovered == {wid: ["Deploy to staging", "Run tests first"]}

    # Fallback untyped options container without widget_id maps to ""
    assert extract_widget_choices({"type": "choice_list", "choices": ["Yes", "No"]}) == {
        "": ["Yes", "No"]
    }

    # Plain-text rendering helper
    rendered = render_plain_text_choices(["Alpha", "Beta"])
    assert "**Choices:**" in rendered
    assert "1. Alpha" in rendered
    assert "2. Beta" in rendered

    # Backticked inline mentions must stay untouched in both modes
    inline_text = f"Avoid emitting `[[hatch_widget:{wid}]]` inline in prose."
    assert replace_widget_tokens(inline_text, recovered, strip_when_native=False) == inline_text
    assert replace_widget_tokens(inline_text, recovered, strip_when_native=True) == inline_text

    # 1. Plain-text mode (strip_when_native=False) with split token across chunks & deferred label arrival
    plain_filter = PlainTextChoiceStreamFilter(strip_when_native=False)
    out_parts = [
        plain_filter.feed("What next?\n[[hatch"),
        plain_filter.feed(f"_widget:{wid[:18]}"),
        plain_filter.feed(f"{wid[18:]}]]\n"),
    ]
    # Labels haven't arrived yet, so token was deferred rather than leaked
    assert "[[hatch_widget:" not in "".join(out_parts)
    plain_filter.choices.update(recovered)
    out_parts.append(plain_filter.flush())
    plain_combined = "".join(out_parts)
    assert "What next?" in plain_combined
    assert "1. Deploy to staging" in plain_combined
    assert "2. Run tests first" in plain_combined
    assert "[[hatch_widget:" not in plain_combined
    assert plain_filter.emitted_choices == []

    # 2. Native strip mode (strip_when_native=True): immediate strip when labels known
    native_filter = PlainTextChoiceStreamFilter(choices=recovered, strip_when_native=True)
    native_out = (
        native_filter.feed("Choose an action:\n[[hatch_widget:")
        + native_filter.feed(f"{wid}]]\n")
        + native_filter.feed(f"Note: `{inline_text}`")
        + native_filter.flush()
    )
    assert "[[hatch_widget:" not in native_out.replace(inline_text, "")
    assert "1. Deploy to staging" not in native_out
    assert "**Choices:**" not in native_out
    assert "Choose an action:" in native_out
    assert inline_text in native_out
    assert native_filter.emitted_choices == ["Deploy to staging", "Run tests first"]

    # 3. Native strip mode with trailing token (no trailing newline, resolved in flush)
    deferred_native = PlainTextChoiceStreamFilter(strip_when_native=True)
    p1 = deferred_native.feed(f"Ready?\n[[hatch_widget:{wid}]]")
    assert p1 == "Ready?\n"
    deferred_native.choices.update(recovered)
    p2 = deferred_native.flush()
    assert p2 == ""
    assert deferred_native.emitted_choices == ["Deploy to staging", "Run tests first"]

    # 4. Native strip mode via replace_widget_tokens directly
    direct = replace_widget_tokens(
        f"Pick one:\n[[hatch_widget:{wid}]]\nThanks.",
        recovered,
        strip_when_native=True,
    )
    assert direct == "Pick one:\nThanks."

    # 5. Missing labels in native mode still replaces token with safe plain-text fallback
    no_label_out = replace_widget_tokens(
        f"Pick one:\n[[hatch_widget:{wid}]]",
        {},
        strip_when_native=True,
    )
    assert "[[hatch_widget:" not in no_label_out
    assert "Reply with your choice in plain text." in no_label_out


def test_normalize_remote_path_rejects_traversal() -> None:
    """normalize_remote_path rejects traversal, null bytes, backslashes, and absolute escapes."""
    from mused.core.media import normalize_remote_path

    # Valid paths preserved cleanly
    assert normalize_remote_path("workspace/foo.png") == "workspace/foo.png"
    assert normalize_remote_path("workspace/./sub/foo.png") == "workspace/sub/foo.png"
    assert normalize_remote_path("sandbox://workspace/foo.png") == "workspace/foo.png"
    assert normalize_remote_path("/media/raw/workspace/foo.png") == "workspace/foo.png"
    assert (
        normalize_remote_path("https://hatch.metaaivm.com/media/raw/workspace/my%20file.png")
        == "workspace/my file.png"
    )

    # Reject traversal, absolute escapes, backslashes, null bytes, and drive letters
    rejected = [
        "",
        "   ",
        ".",
        "../etc/passwd",
        "workspace/../../etc/passwd",
        "/abs/escape",
        "/etc/passwd",
        "sandbox:///abs/escape",
        "sandbox://../etc/passwd",
        "/media/raw/../etc/passwd",
        "https://hatch.metaaivm.com/media/raw/..%2Fetc/passwd",
        "https://hatch.metaaivm.com/media/raw/workspace/a%00b.png",
        "https://hatch.metaaivm.com/other/workspace/foo.png",
        "workspace\\foo.png",
        "..\\etc\\passwd",
        "workspace/foo\x00.png",
        "C:/Windows/win.ini",
        "D:secret.txt",
    ]
    for bad in rejected:
        assert normalize_remote_path(bad) is None, f"expected None for {bad!r}"


def test_upload_bytes_chunks_above_48kb_and_download_respects_size_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """upload_bytes splits >48 KB payloads across fs.write chunks and download enforces max_bytes."""
    from mused.core.media import (
        DEFAULT_UPLOAD_CHUNK_BYTES,
        download_dir_for,
        download_reply_resources,
        upload_bytes,
        upload_file,
    )

    assert DEFAULT_UPLOAD_CHUNK_BYTES == 48 * 1024

    class _FakeGateway:
        def __init__(self) -> None:
            self.writes: list[dict[str, Any]] = []
            self.downloads: dict[str, bytes] = {}

        def call_json(self, method: str, body: dict[str, Any] | None = None, **_kw: Any) -> dict[str, Any]:
            assert method == "fs.write"
            assert body is not None
            self.writes.append(body)
            return {"ok": True}

        def download_raw(
            self,
            rel_path: str,
            dest_path: str | Path | None = None,
            max_bytes: int | None = None,
            **_kw: Any,
        ) -> int:
            data = self.downloads[rel_path]
            if max_bytes is not None and len(data) > max_bytes:
                if dest_path is not None:
                    Path(dest_path).write_bytes(data[:max_bytes])
                raise ValueError(f"remote file exceeds max_bytes ({max_bytes})")
            assert dest_path is not None
            Path(dest_path).write_bytes(data)
            return len(data)

    gw = _FakeGateway()
    payload = os.urandom(110_000)  # > 2 * 48 KB -> 3 chunks
    res = upload_bytes(gw, payload, "report.bin", remote_path="workspace/out/report.bin")

    assert res["remote_path"] == "workspace/out/report.bin"
    assert res["size_bytes"] == len(payload)
    assert res["chunks"] == 3
    assert len(gw.writes) == 3
    assert gw.writes[0]["overwrite"] is True and gw.writes[0]["append"] is False
    assert gw.writes[1]["overwrite"] is False and gw.writes[1]["append"] is True
    assert gw.writes[2]["overwrite"] is False and gw.writes[2]["append"] is True
    reassembled = b"".join(base64.b64decode(w["data_base64"]) for w in gw.writes)
    assert reassembled == payload

    with pytest.raises(ValueError, match="invalid remote_path"):
        upload_bytes(gw, b"abc", "x.txt", remote_path="../escape.txt")

    # upload_file reads local file and uploads via upload_bytes
    local_src = tmp_path / "sample.txt"
    local_src.write_bytes(b"hello upload")
    gw.writes.clear()
    up_info = upload_file(gw, str(local_src), remote_path="workspace/sample.txt")
    assert up_info["local_path"] == str(local_src)
    assert up_info["chunks"] == 1
    assert base64.b64decode(gw.writes[0]["data_base64"]) == b"hello upload"

    # download_dir_for resolves via MUSED_DOWNLOAD_DIR / MUSED_DATA_DIR
    monkeypatch.setenv("MUSED_DATA_DIR", str(tmp_path / "data-root"))
    monkeypatch.delenv("MUSED_DOWNLOAD_DIR", raising=False)
    d1 = download_dir_for(session_id="sess12345678")
    assert d1.parts[-3:] == ("downloads", d1.parts[-2], "sess1234")
    assert str(d1).startswith(str(tmp_path / "data-root"))

    monkeypatch.setenv("MUSED_DOWNLOAD_DIR", str(tmp_path / "custom-dl"))
    d2 = download_dir_for(session_id="abcd")
    assert str(d2).startswith(str(tmp_path / "custom-dl"))

    # download_reply_resources enforces max_bytes (both pre-check and streaming failure cleanup)
    gw.downloads["workspace/small.png"] = b"PNGDATA"
    gw.downloads["workspace/stream_too_big.bin"] = b"X" * 2048
    resources = [
        {"kind": "image", "name": "small.png", "remote_path": "workspace/small.png", "size_bytes": 7},
        {"kind": "file", "name": "known_big.bin", "remote_path": "workspace/known_big.bin", "size_bytes": 5000},
        {"kind": "file", "name": "stream_too_big.bin", "remote_path": "workspace/stream_too_big.bin"},
    ]
    results = download_reply_resources(
        gw,
        resources,
        session_id="test1234",
        download_dir=tmp_path / "dl",
        max_bytes=1024,
    )
    assert len(results) == 3
    assert results[0]["downloaded"] is True
    assert Path(results[0]["local_path"]).read_bytes() == b"PNGDATA"
    assert results[1]["downloaded"] is False
    assert "exceeds auto-download limit" in results[1]["skipped"]
    assert results[2]["downloaded"] is False
    assert "max_bytes" in results[2]["error"]
    # Partial file from failed streaming download must be removed
    assert not any((tmp_path / "dl").rglob("stream_too_big.bin"))


def test_compute_safe_remainder_prevents_duplication() -> None:
    """compute_safe_remainder avoids re-emitting streamed prefixes across formatting variants."""
    from mused.core.media import compute_safe_remainder

    assert compute_safe_remainder("", "Hello world") == "Hello world"
    assert compute_safe_remainder("Hello", "") == ""
    assert compute_safe_remainder("Hello ", "Hello world!") == "world!"
    assert compute_safe_remainder("Hello world", "Hello world") == ""
    assert compute_safe_remainder("Hello \n", "Hello world") == " world"
    assert compute_safe_remainder("  Hello world  ", "Hello world") == ""
    assert compute_safe_remainder("Hello   world", "Hello world\nExtra line") == "\nExtra line"
    # Tail-anchor match when formatting diverged earlier in the message
    streamed = "Intro paragraph with slightly different punctuation. Now the conclusion starts here"
    final_text = "Intro paragraph with slightly different punctuation! Now the conclusion starts here and finishes."
    assert compute_safe_remainder(streamed, final_text) == " and finishes."
    # Completely disjoint text falls back with paragraph separation
    assert compute_safe_remainder("First part", "Second unrelated block") == "\n\nSecond unrelated block"


def test_stream_classifiers_transcript_and_turn_reply_parsing() -> None:
    """Stream classifiers, session ID extraction, delta/history resources, and turn collection work end-to-end."""
    from mused.core.media import (
        collect_turn_reply,
        event_session_id,
        extract_transcript_text,
        format_size,
        is_commentary_payload,
        is_main_stream_surface,
        is_reply,
        is_streaming_reply,
        latest_commentary_after,
        latest_streaming_reply,
        parse_delta_resources,
    )

    assert is_commentary_payload({"metadata": {"message_kind": "commentary"}}) is True
    assert is_commentary_payload({"metadata": {"public_commentary": True}}) is True
    assert is_commentary_payload({"metadata": {"recipient": "commentary"}}) is True
    assert is_commentary_payload({"metadata": {"message_kind": "final"}}) is False

    assert is_main_stream_surface({}) is True
    assert is_main_stream_surface({"stream_lane": "main", "transcript_surface": "main_chat"}) is True
    assert is_main_stream_surface({"stream_lane": "subagent"}) is False
    assert is_main_stream_surface({"transcript_surface": "subagent"}) is False

    assert event_session_id({"event_name": "sessions.updated", "payload": {"session": {"session_id": "s1"}}}) == "s1"
    assert event_session_id({"event_name": "delta.text", "payload": {"chat_context": {"chat_id": "s2"}}}) == "s2"
    assert event_session_id("delta.text", {"session_id": "s3"}) == "s3"

    assert (
        extract_transcript_text(
            {
                "transcript": {
                    "messages": [
                        {"role": "user", "content": "ignored"},
                        {"role": "assistant", "content": [{"type": "text", "text": "Hello "}, {"type": "text", "text": "world"}]},
                    ]
                }
            }
        )
        == "Hello world"
    )
    assert extract_transcript_text({"display_text": "fallback"}) == "fallback"

    delta_res = parse_delta_resources(
        "delta.presentation",
        {
            "presentations": [
                {"data": {"images": [{"path": "sandbox://workspace/chart.png", "size_bytes": 1234}]}}
            ]
        },
    )
    assert len(delta_res) == 1
    assert delta_res[0]["remote_path"] == "workspace/chart.png"
    assert delta_res[0]["kind"] == "image"

    wid = "widget-aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    events = [
        {"seq": 1, "event_name": "message.user", "payload": {"content": "Hi"}},
        {"seq": 2, "event_name": "message.assistant", "payload": {"display_text": "Thinking...", "metadata": {"message_kind": "commentary"}}},
        {
            "seq": 3,
            "event_name": "delta.presentation",
            "payload": {
                "data": {
                    "files": [{"path": "workspace/out.pdf", "mime_type": "application/pdf"}],
                    "widget_id": wid,
                    "options": ["Option A", "Option B"],
                }
            },
        },
        {"seq": 4, "event_name": "message.assistant", "payload": {"display_text": "Streaming...", "metadata": {"streaming": True}}},
    ]
    assert latest_commentary_after(events, 1) == (2, "Thinking...")
    assert is_streaming_reply(events[3], 1) is True
    assert is_reply(events[3], 1) is False
    assert latest_streaming_reply(events, 1) == (4, "Streaming...")
    assert collect_turn_reply(events, 1) is None

    # Mark assistant reply completed
    events[3] = {"seq": 4, "event_name": "message.assistant", "payload": {"display_text": "Done!", "status": "completed"}}
    turn = collect_turn_reply(events, 1)
    assert turn is not None
    assert turn["seq"] == 4
    assert turn["text"] == "Done!"
    assert turn["choices"] == {wid: ["Option A", "Option B"]}
    assert len(turn["resources"]) == 1
    assert turn["resources"][0]["remote_path"] == "workspace/out.pdf"

    assert format_size(512) == "512 B"
    assert format_size(2048) == "2.0 KB"
    assert format_size(2 * 1024 * 1024) == "2.0 MB"


def test_media_module_has_zero_acp_imports() -> None:
    """mused.core.media must remain strictly client-neutral with zero ACP SDK imports."""
    import mused.core.media as media_mod

    source = Path(media_mod.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imported_roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported_roots.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported_roots.add(node.module.split(".")[0])
    assert "acp" not in imported_roots
    assert "agent_client_protocol" not in imported_roots

