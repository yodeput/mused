"""Tests for live Muse usage/quota client and self-healing Next-Action discovery."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import pytest

from mused.core import usage as usage_mod
from mused.core.config import MusedPaths, load_config, save_config
from mused.core.gateway import AuthError, GatewayError
from mused.core.usage import (
    DEFAULT_SUBSCRIPTION_ACTION_ID,
    discover_subscription_action_id,
    fetch_usage,
    format_reset_countdown,
    parse_rsc_subscription_response,
)

LIVE_RSC_BODY = (
    '0:{"a":"$@1","q":"","i":false}\n'
    '1:{"success":true,"subscription":{'
    '"subscriptionType":"FREE",'
    '"tier":{"tierId":"hatch_free","name":"Muse Free","tierCode":"HATCH_FREE","isPaid":false,"rank":0},'
    '"usage":{"state":"METERED","percentUsed":10,"resetsAt":1798446942,"quotaStatus":"SUFFICIENT"},'
    '"statusSubtitle":"Weekly limit resets on Dec 28",'
    '"usageRowLabel":"Free plan",'
    '"usageRowValueLabel":"10% used",'
    '"usageRowFooter":null,'
    '"billingSubtitle":null,'
    '"topupBalance":1240000000,'
    '"topupTotal":1240000000,'
    '"topupRowLabel":"Additional tokens",'
    '"topupRowValueLabel":"0% used (31B tokens left)",'
    '"topupEligible":true,'
    '"agreement":null'
    "}}"
)


@dataclass
class _FakeResponse:
    status_code: int
    text: str
    headers: dict[str, str] | None = None
    url: str = ""


def _write_cookies(paths: MusedPaths, content: str = "hatch_sess=test-session-token") -> None:
    paths.cookies_file.parent.mkdir(parents=True, exist_ok=True)
    paths.cookies_file.write_text(content + "\n", encoding="utf-8")


def test_parse_rsc_subscription_response_extracts_live_shape() -> None:
    sub = parse_rsc_subscription_response(LIVE_RSC_BODY)

    assert sub["subscriptionType"] == "FREE"
    assert sub["tier"]["name"] == "Muse Free"
    assert sub["tier"]["tierCode"] == "HATCH_FREE"
    assert sub["usage"]["state"] == "METERED"
    assert sub["usage"]["percentUsed"] == 10
    assert sub["usage"]["resetsAt"] == 1798446942
    assert sub["usage"]["quotaStatus"] == "SUFFICIENT"
    assert sub["topupBalance"] == 1240000000
    assert sub["topupTotal"] == 1240000000
    assert sub["topupRowLabel"] == "Additional tokens"
    assert sub["topupRowValueLabel"] == "0% used (31B tokens left)"
    assert sub["topupEligible"] is True


def test_parse_rsc_subscription_response_errors() -> None:
    with pytest.raises(GatewayError):
        parse_rsc_subscription_response("")

    with pytest.raises(GatewayError):
        parse_rsc_subscription_response(
            '0:{"a":"$@1"}\n1:E{"digest":"NEXT_NOT_FOUND","message":"Failed to find Server Action"}'
        )

    with pytest.raises(AuthError):
        parse_rsc_subscription_response('0:{"a":"$@1"}\n1:{"success":false,"error":"Unauthorized"}')

    with pytest.raises(GatewayError):
        parse_rsc_subscription_response("<html><body>Not Found</body></html>")


def test_format_reset_countdown() -> None:
    now = 1_700_000_000.0

    assert format_reset_countdown(None, now=now) is None
    assert format_reset_countdown(now + (6 * 86400) + (14 * 3600) + 120, now=now) == "6d 14h"
    assert format_reset_countdown(now + (3 * 3600) + (20 * 60) + 5, now=now) == "3h 20m"
    assert format_reset_countdown(now + (45 * 60), now=now) == "45m"
    assert format_reset_countdown(now + 30, now=now) == "<1m"
    assert format_reset_countdown(now - 10, now=now) == "<1m"
    assert format_reset_countdown(now + (2 * 86400), now=now) == "2d"
    assert format_reset_countdown(now + (4 * 3600), now=now) == "4h"
    # Millisecond Unix timestamps are normalized safely.
    assert format_reset_countdown((now + (3 * 3600) + (20 * 60)) * 1000, now=now) == "3h 20m"


def test_discover_subscription_action_id_follows_lazy_immutable_chunks() -> None:
    discovered_target = "40b8543b16fd341fb0eabb78dda06647b09e0e8472"
    pages = {
        "https://muse.ai/": _FakeResponse(
            200,
            (
                '<html><head>'
                '<script src="https://evil.example.com/_next/static/chunks/ignored.js"></script>'
                '<script src="/_next/static/chunks/app-main.js"></script>'
                "</head></html>"
            ),
        ),
        "https://muse.ai/_next/static/chunks/app-main.js": _FakeResponse(
            200,
            'const lazy = ["static/immutable/chunks/settings-9f8e7d.js"];',
        ),
        "https://muse.ai/_next/static/immutable/chunks/settings-9f8e7d.js": _FakeResponse(
            200,
            (
                'const a=(0,e.createServerReference)("0000000000000000000000000000000000000000",'
                'e.callServer,void 0,e.findSourceMapURL,"unrelatedAction");'
                f'const b=(0,e.createServerReference)("{discovered_target}",'
                'e.callServer,void 0,e.findSourceMapURL,"fetchSubscriptionAction");'
            ),
        ),
    }
    requested_urls: list[str] = []

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        requested_urls.append(url)
        assert "hatch_sess=test" in headers["Cookie"]
        return pages.get(url, _FakeResponse(404, "not found"))

    action_id = discover_subscription_action_id("hatch_sess=test", http_get=fake_get)
    assert action_id == discovered_target
    assert "https://evil.example.com/_next/static/chunks/ignored.js" not in requested_urls


def test_fetch_usage_self_heals_stale_action_id_and_caches_new_id(mused_paths: MusedPaths) -> None:
    _write_cookies(mused_paths)
    initial_cfg = load_config(mused_paths)
    initial_cfg["usage_action_id"] = "staleactionid0000000000000000000000000000"
    save_config(initial_cfg, paths=mused_paths)
    preserved_node_id = initial_cfg["node_id"]

    fresh_action_id = "newactionid1234567890abcdef1234567890abcd"
    post_calls: list[dict[str, Any]] = []

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        post_calls.append({"url": url, "headers": dict(headers), "data": data})
        if headers.get("Next-Action") == fresh_action_id:
            return _FakeResponse(200, LIVE_RSC_BODY)
        return _FakeResponse(404, "Server action not found")

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        if url == "https://muse.ai/":
            return _FakeResponse(
                200,
                '<script src="/_next/static/immutable/chunks/settings-live.js"></script>',
            )
        if url == "https://muse.ai/_next/static/immutable/chunks/settings-live.js":
            return _FakeResponse(
                200,
                (
                    f'createServerReference("{fresh_action_id}",'
                    'e.callServer,void 0,e.findSourceMapURL,"fetchSubscriptionAction")'
                ),
            )
        return _FakeResponse(404, "not found")

    now = 1798446942 - (6 * 86400 + 14 * 3600 + 10)
    result = fetch_usage(
        initial_cfg,
        paths=mused_paths,
        http_post=fake_post,
        http_get=fake_get,
        now=now,
    )

    assert len(post_calls) == 2
    assert post_calls[0]["url"] == "https://muse.ai/"
    assert post_calls[0]["headers"]["Next-Action"] == "staleactionid0000000000000000000000000000"
    assert post_calls[0]["headers"]["Accept"] == "text/x-component"
    assert post_calls[0]["headers"]["Content-Type"] == "text/plain;charset=UTF-8"
    assert json.loads(post_calls[0]["data"]) == [{"includeAgreement": True}]
    assert post_calls[1]["headers"]["Next-Action"] == fresh_action_id

    assert result["plan_name"] == "Muse Free"
    assert result["subscription_type"] == "FREE"
    assert result["tier"]["tierCode"] == "HATCH_FREE"
    assert result["usage"] == {
        "state": "METERED",
        "percent_used": 10,
        "resets_at": 1798446942,
        "resets_in": "6d 14h",
        "quota_status": "SUFFICIENT",
    }
    assert result["status_subtitle"] == "Weekly limit resets on Dec 28"
    assert result["usage_row_label"] == "Free plan"
    assert result["usage_row_value_label"] == "10% used"
    assert result["topup"] == {
        "label": "Additional tokens",
        "value_label": "0% used (31B tokens left)",
        "balance": 1240000000,
        "total": 1240000000,
        "eligible": True,
    }
    assert result["agreement"] is None
    assert result["raw"]["subscriptionType"] == "FREE"

    persisted = load_config(mused_paths)
    assert persisted["usage_action_id"] == fresh_action_id
    assert persisted["node_id"] == preserved_node_id
    assert initial_cfg["usage_action_id"] == fresh_action_id


def test_fetch_usage_self_heals_on_rsc_error_response(mused_paths: MusedPaths) -> None:
    _write_cookies(mused_paths)
    fresh_action_id = "newactionid9999999999abcdef1234567890abcd"

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        if headers.get("Next-Action") == fresh_action_id:
            return _FakeResponse(200, LIVE_RSC_BODY)
        return _FakeResponse(
            200,
            '0:{"a":"$@1"}\n1:E{"digest":"NEXT_SERVER_ACTION_NOT_FOUND","message":"Server action not found"}',
        )

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        if url == "https://muse.ai/":
            return _FakeResponse(
                200,
                '<script src="/_next/static/immutable/chunks/sub.js"></script>',
            )
        if url == "https://muse.ai/_next/static/immutable/chunks/sub.js":
            return _FakeResponse(
                200,
                f'createServerReference("{fresh_action_id}",t,void 0,n,"fetchSubscriptionAction")',
            )
        return _FakeResponse(404, "not found")

    result = fetch_usage(paths=mused_paths, http_post=fake_post, http_get=fake_get)
    assert result["plan_name"] == "Muse Free"
    assert load_config(mused_paths)["usage_action_id"] == fresh_action_id


@pytest.mark.parametrize("status_code", [401, 403])
def test_fetch_usage_raises_auth_error_on_401(mused_paths: MusedPaths, status_code: int) -> None:
    _write_cookies(mused_paths)
    get_called = False

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        return _FakeResponse(status_code, "Unauthorized")

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        nonlocal get_called
        get_called = True
        return _FakeResponse(200, "")

    with pytest.raises(AuthError):
        fetch_usage(paths=mused_paths, http_post=fake_post, http_get=fake_get)

    assert get_called is False


def test_fetch_usage_uses_default_id_without_discovery_when_valid(mused_paths: MusedPaths) -> None:
    _write_cookies(mused_paths)
    seen_action_ids: list[str] = []

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        seen_action_ids.append(headers["Next-Action"])
        return _FakeResponse(200, LIVE_RSC_BODY)

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        raise AssertionError("http_get should not be called when cached/default action ID works")

    result = fetch_usage(paths=mused_paths, http_post=fake_post, http_get=fake_get)
    assert seen_action_ids == [DEFAULT_SUBSCRIPTION_ACTION_ID]
    assert result["usage"]["percent_used"] == 10


def test_fetch_usage_missing_cookies_raises_auth_error(mused_paths: MusedPaths) -> None:
    with pytest.raises(AuthError):
        fetch_usage(paths=mused_paths)


def test_fetch_usage_does_not_cache_action_id_when_retry_fails(mused_paths: MusedPaths) -> None:
    _write_cookies(mused_paths)
    cfg = load_config(mused_paths)
    cfg["usage_action_id"] = "staleactionid0000000000000000000000000000"
    save_config(cfg, paths=mused_paths)

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        return _FakeResponse(400, "Bad Request")

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        if url == "https://muse.ai/":
            return _FakeResponse(200, '<script src="/_next/static/chunks/s.js"></script>')
        if url == "https://muse.ai/_next/static/chunks/s.js":
            return _FakeResponse(
                200,
                'createServerReference("brokennewid1234567890abcdef1234567890abcd",a,b,"fetchSubscriptionAction")',
            )
        return _FakeResponse(404, "not found")

    with pytest.raises(GatewayError):
        fetch_usage(cfg, paths=mused_paths, http_post=fake_post, http_get=fake_get)

    assert load_config(mused_paths)["usage_action_id"] == "staleactionid0000000000000000000000000000"


def test_fetch_usage_non_stale_503_skips_discovery(mused_paths: MusedPaths) -> None:
    _write_cookies(mused_paths)

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        return _FakeResponse(503, "Service Unavailable")

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        raise AssertionError("http_get should not be called for HTTP 503")

    with pytest.raises(GatewayError) as exc_info:
        fetch_usage(paths=mused_paths, http_post=fake_post, http_get=fake_get)

    assert exc_info.value.status == 503


@pytest.mark.parametrize(
    "response",
    [
        _FakeResponse(302, "", headers={"Location": "/login"}),
        _FakeResponse(200, "<html>Login</html>", url="https://muse.ai/login"),
    ],
)
def test_fetch_usage_raises_auth_error_on_auth_redirect(
    mused_paths: MusedPaths,
    response: _FakeResponse,
) -> None:
    _write_cookies(mused_paths)
    get_called = False

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        return response

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        nonlocal get_called
        get_called = True
        return _FakeResponse(200, "")

    with pytest.raises(AuthError):
        fetch_usage(paths=mused_paths, http_post=fake_post, http_get=fake_get)

    assert get_called is False


def test_discover_subscription_action_id_raises_auth_error_on_chunk_redirect() -> None:
    def fake_get_302(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        if url == "https://muse.ai/":
            return _FakeResponse(
                200,
                '<script src="/_next/static/chunks/app.js"></script>',
                url="https://muse.ai/",
            )
        return _FakeResponse(302, "", headers={"Location": "https://muse.ai/login"})

    with pytest.raises(AuthError):
        discover_subscription_action_id("hatch_sess=expired", http_get=fake_get_302)

    def fake_get_followed(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        if url == "https://muse.ai/":
            return _FakeResponse(
                200,
                '<script src="/_next/static/chunks/app.js"></script>',
                url="https://muse.ai/",
            )
        return _FakeResponse(200, "<html>Login</html>", url="https://muse.ai/login")

    with pytest.raises(AuthError):
        discover_subscription_action_id("hatch_sess=expired", http_get=fake_get_followed)


def test_discover_subscription_action_id_allows_legitimate_oauth_named_chunk() -> None:
    target_action = "40b8543b16fd341fb0eabb78dda06647b09e0e8472"
    oauth_chunk_url = "https://muse.ai/_next/static/chunks/oauth-helper.js"
    next_chunk_url = "https://muse.ai/_next/static/immutable/chunks/billing-123.js"
    fetched_urls: list[str] = []

    def fake_get(url: str, *, headers: dict[str, str]) -> _FakeResponse:
        fetched_urls.append(url)
        if url == "https://muse.ai/":
            return _FakeResponse(
                200,
                '<script src="/_next/static/chunks/oauth-helper.js"></script>',
                url=url,
            )
        if url == oauth_chunk_url:
            return _FakeResponse(
                200,
                'const nextChunk = "static/immutable/chunks/billing-123.js";',
                url=oauth_chunk_url,
            )
        if url == next_chunk_url:
            return _FakeResponse(
                200,
                (
                    f'createServerReference("{target_action}",'
                    'e.callServer,void 0,e.findSourceMapURL,"fetchSubscriptionAction")'
                ),
                url=next_chunk_url,
            )
        return _FakeResponse(404, "not found", url=url)

    discovered = discover_subscription_action_id("hatch_sess=valid", http_get=fake_get)
    assert oauth_chunk_url in fetched_urls
    assert discovered == target_action


def test_default_http_helpers_disable_redirects(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict[str, Any]] = []

    class _FakeRequests:
        @staticmethod
        def post(url: str, **kwargs: Any) -> _FakeResponse:
            captured.append({"method": "POST", "url": url, **kwargs})
            return _FakeResponse(200, LIVE_RSC_BODY)

        @staticmethod
        def get(url: str, **kwargs: Any) -> _FakeResponse:
            captured.append({"method": "GET", "url": url, **kwargs})
            return _FakeResponse(200, "")

    monkeypatch.setattr(usage_mod, "rq", _FakeRequests)

    usage_mod._default_http_post("https://muse.ai/", headers={"Accept": "text/x-component"}, data="[]")
    usage_mod._default_http_get("https://muse.ai/", headers={"Accept": "text/html"})

    assert len(captured) == 2
    assert captured[0]["method"] == "POST"
    assert captured[0]["allow_redirects"] is False
    assert captured[1]["method"] == "GET"
    assert captured[1]["allow_redirects"] is False


def test_require_http_raises_runtime_error_when_curl_cffi_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(usage_mod, "rq", None)
    with pytest.raises(RuntimeError) as exc_info:
        usage_mod._require_http()
    assert not isinstance(exc_info.value, AuthError)


def test_fetch_usage_honors_cfg_cookies_cookies_file_and_env(
    mused_paths: MusedPaths,
    tmp_path: Any,
) -> None:
    seen_cookies: list[str] = []

    def fake_post(url: str, *, headers: dict[str, str], data: str) -> _FakeResponse:
        seen_cookies.append(headers["Cookie"])
        return _FakeResponse(200, LIVE_RSC_BODY)

    # 1. Inline cfg["cookies"] takes precedence even when no cookies file exists.
    res_inline = fetch_usage(
        {"cookies": "hatch_sess=inline-token"},
        paths=mused_paths,
        http_post=fake_post,
    )
    assert res_inline["plan_name"] == "Muse Free"
    assert seen_cookies[-1] == "hatch_sess=inline-token"

    # 2. cfg["cookies_file"] takes precedence over default paths.cookies_file.
    custom_file = tmp_path / "custom-cookies.txt"
    custom_file.write_text("hatch_sess=from-cfg-file\n", encoding="utf-8")
    res_file = fetch_usage(
        {"cookies_file": str(custom_file)},
        paths=mused_paths,
        http_post=fake_post,
    )
    assert res_file["plan_name"] == "Muse Free"
    assert seen_cookies[-1] == "hatch_sess=from-cfg-file"

    # Missing cfg["cookies_file"] raises AuthError rather than silently falling back.
    with pytest.raises(AuthError):
        fetch_usage(
            {"cookies_file": str(tmp_path / "does-not-exist.txt")},
            paths=mused_paths,
            http_post=fake_post,
        )

    # 3. env is forwarded to resolve_cookies_path when cfg has no cookies/cookies_file.
    env_cookies = tmp_path / "env-cookies.txt"
    env_cookies.write_text("hatch_sess=from-env-file\n", encoding="utf-8")
    res_env = fetch_usage(
        None,
        env={
            "MUSED_CONFIG_DIR": str(tmp_path / "env-cfg"),
            "MUSED_COOKIES_FILE": str(env_cookies),
        },
        http_post=fake_post,
    )
    assert res_env["plan_name"] == "Muse Free"
    assert seen_cookies[-1] == "hatch_sess=from-env-file"
