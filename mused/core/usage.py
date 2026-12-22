"""Live Muse subscription usage and quota client with self-healing Next-Action discovery."""

from __future__ import annotations

import collections
import inspect
import json
import math
import re
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from mused.core.config import MusedPaths, load_config, resolve_cookies_path, resolve_paths, save_config
from mused.core.gateway import AuthError, GatewayError, hatch_headers, load_cookies

try:
    from curl_cffi import requests as rq

    _CURL_IMPORT_ERROR: BaseException | None = None
except (ImportError, OSError) as _curl_error:  # pragma: no cover - broken native dep fallback
    rq = None  # type: ignore[assignment]
    _CURL_IMPORT_ERROR = _curl_error

MUSE_BASE_URL = "https://muse.ai"
MUSE_USAGE_URL = "https://muse.ai/"
DEFAULT_SUBSCRIPTION_ACTION_ID: str = "40b8543b16fd341fb0eabb78dda06647b09e0e8472"

_SUBSCRIPTION_REQUEST_BODY = json.dumps([{"includeAgreement": True}])
_DEFAULT_HTTP_TIMEOUT = 20.0
_MAX_DISCOVERY_CHUNKS = 80
_STALE_ACTION_STATUS_CODES = frozenset({400, 404, 405, 422, 500})
_REDIRECT_STATUS_CODES = frozenset({301, 302, 303, 307, 308})
_AUTH_REDIRECT_MARKERS = ("/login", "/signin", "/auth", "oauth")

_RSC_LINE_RE = re.compile(r"^([0-9a-fA-F]+):(.*)$")
_SERVER_REFERENCE_RE = re.compile(
    r"""createServerReference\s*\)?\s*\(\s*["']([^"'\s]{6,128})["']"""
    r"""(?:(?!createServerReference)[^;{}]){0,350}?["']fetchSubscriptionAction["']""",
    re.DOTALL,
)
_CHUNK_URL_RE = re.compile(
    r"""(?:(?<=["'(\s,=:])|^)(?:https://muse\.ai)?(?:/_next/)?static/[A-Za-z0-9._/@%+-]+\.js"""
    r"""(?:\?[A-Za-z0-9._=&%-]+)?"""
)
_AUTH_ERROR_HINT_RE = re.compile(
    r"\b(?:unauthori[sz]ed|unauthenticated|not\s+authenticated|login\s+required|"
    r"session\s+expired|forbidden|invalid\s+session)\b",
    re.IGNORECASE,
)
_PRIORITY_CHUNK_KEYWORDS = (
    "subscription",
    "settings",
    "billing",
    "usage",
    "account",
    "immutable",
    "app",
    "page",
    "layout",
)


def _require_http() -> Any:
    if rq is None:
        detail = f" ({_CURL_IMPORT_ERROR})" if _CURL_IMPORT_ERROR is not None else ""
        raise RuntimeError(f"curl_cffi is unavailable{detail}; reinstall project dependencies")
    return rq


def _accepts_kwarg(fn: Any, name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return True
    for param in sig.parameters.values():
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            return True
        if param.name == name and param.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            return True
    return False


def _default_http_post(
    url: str,
    *,
    headers: dict[str, str],
    data: str,
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> Any:
    return _require_http().post(
        url,
        headers=headers,
        data=data,
        impersonate="chrome",
        timeout=timeout,
        allow_redirects=False,
    )


def _default_http_get(
    url: str,
    *,
    headers: dict[str, str],
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> Any:
    return _require_http().get(
        url,
        headers=headers,
        impersonate="chrome",
        timeout=timeout,
        allow_redirects=False,
    )


def _invoke_http_post(
    http_post: Any,
    url: str,
    *,
    headers: dict[str, str],
    data: str,
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> Any:
    if http_post is None:
        return _default_http_post(url, headers=headers, data=data, timeout=timeout)
    kwargs: dict[str, Any] = {}
    if _accepts_kwarg(http_post, "headers"):
        kwargs["headers"] = headers
    if _accepts_kwarg(http_post, "data"):
        kwargs["data"] = data
    if _accepts_kwarg(http_post, "timeout"):
        kwargs["timeout"] = timeout
    return http_post(url, **kwargs)


def _invoke_http_get(
    http_get: Any,
    url: str,
    *,
    headers: dict[str, str],
    timeout: float = _DEFAULT_HTTP_TIMEOUT,
) -> Any:
    if http_get is None:
        return _default_http_get(url, headers=headers, timeout=timeout)
    kwargs: dict[str, Any] = {}
    if _accepts_kwarg(http_get, "headers"):
        kwargs["headers"] = headers
    if _accepts_kwarg(http_get, "timeout"):
        kwargs["timeout"] = timeout
    return http_get(url, **kwargs)


def _response_status(resp: Any) -> int:
    status = getattr(resp, "status_code", None)
    if status is None:
        status = getattr(resp, "status", 0)
    return int(status or 0)


def _response_text(resp: Any) -> str:
    text = getattr(resp, "text", None)
    if isinstance(text, str):
        return text
    content = getattr(resp, "content", None)
    if isinstance(content, (bytes, bytearray)):
        return bytes(content).decode("utf-8", "replace")
    return "" if text is None else str(text)


def _response_headers(resp: Any) -> Mapping[str, str]:
    headers = getattr(resp, "headers", None)
    if isinstance(headers, Mapping):
        return headers
    return {}


def _response_url(resp: Any) -> str:
    url = getattr(resp, "url", None)
    return str(url) if isinstance(url, str) else ""


def _header_get_ci(headers: Mapping[str, str], key: str) -> str | None:
    target = key.lower()
    for name, value in headers.items():
        if str(name).lower() == target:
            return str(value)
    return None


def _normalize_url_for_compare(url: str) -> str:
    return url.strip().rstrip("/").lower()


def _is_auth_redirect(
    status: int,
    headers: Mapping[str, str],
    final_url: str = "",
    requested_url: str = "",
) -> bool:
    if status in _REDIRECT_STATUS_CODES:
        location = (_header_get_ci(headers, "location") or "").lower()
        if any(marker in location for marker in _AUTH_REDIRECT_MARKERS):
            return True
    if final_url:
        norm_final = _normalize_url_for_compare(final_url)
        norm_requested = _normalize_url_for_compare(requested_url) if requested_url else ""
        if (not norm_requested or norm_final != norm_requested) and any(
            marker in norm_final for marker in _AUTH_REDIRECT_MARKERS
        ):
            return True
    return False


def _is_auth_error_message(message: str) -> bool:
    return bool(_AUTH_ERROR_HINT_RE.search(message))


def _usage_post_headers(cookies: str, action_id: str) -> dict[str, str]:
    return {
        **hatch_headers(cookies),
        "Accept": "text/x-component",
        "Content-Type": "text/plain;charset=UTF-8",
        "Next-Action": action_id,
    }


def _page_get_headers(cookies: str) -> dict[str, str]:
    headers = hatch_headers(cookies)
    headers.pop("Content-Type", None)
    headers["Accept"] = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
    return headers


def _asset_get_headers(cookies: str) -> dict[str, str]:
    headers = hatch_headers(cookies)
    headers.pop("Content-Type", None)
    headers["Accept"] = "*/*"
    return headers


def _extract_action_id_from_text(text: str) -> str | None:
    if "fetchSubscriptionAction" not in text:
        return None
    match = _SERVER_REFERENCE_RE.search(text)
    if match:
        return match.group(1)
    return None


def _normalize_chunk_url(raw_ref: str) -> str | None:
    ref = raw_ref.strip()
    if not ref:
        return None
    if ref.startswith("https://muse.ai/"):
        return ref
    if ref.startswith("/_next/static/"):
        return f"{MUSE_BASE_URL}{ref}"
    if ref.startswith("static/"):
        return f"{MUSE_BASE_URL}/_next/{ref}"
    return None


def _chunk_priority(url: str) -> tuple[int, str]:
    lowered = url.lower()
    for idx, keyword in enumerate(_PRIORITY_CHUNK_KEYWORDS):
        if keyword in lowered:
            return (idx, url)
    return (len(_PRIORITY_CHUNK_KEYWORDS), url)


def _extract_chunk_urls(text: str) -> list[str]:
    unescaped = text.replace(r"\/", "/")
    seen: set[str] = set()
    urls: list[str] = []
    for match in _CHUNK_URL_RE.finditer(unescaped):
        normalized = _normalize_chunk_url(match.group(0))
        if normalized and normalized not in seen:
            seen.add(normalized)
            urls.append(normalized)
    urls.sort(key=_chunk_priority)
    return urls


def parse_rsc_subscription_response(body: str) -> dict[str, Any]:
    """Parse a Next.js RSC Flight response from ``fetchSubscriptionAction``.

    Returns the extracted ``subscription`` dictionary or raises ``AuthError`` /
    ``GatewayError`` when the payload indicates an error or lacks subscription data.
    """
    if not isinstance(body, str) or not body.strip():
        raise GatewayError(-1, "empty RSC subscription response")

    error_messages: list[str] = []
    fallback_subscription: dict[str, Any] | None = None

    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line:
            continue

        payload_str = line
        rsc_match = _RSC_LINE_RE.match(line)
        if rsc_match:
            payload_str = rsc_match.group(2).strip()
            if not payload_str:
                continue
            if payload_str.startswith("E{"):
                err_raw = payload_str[1:]
                try:
                    err_obj = json.loads(err_raw)
                    if isinstance(err_obj, dict):
                        msg = str(
                            err_obj.get("message")
                            or err_obj.get("digest")
                            or err_obj.get("error")
                            or err_raw
                        )
                    else:
                        msg = err_raw
                except json.JSONDecodeError:
                    msg = err_raw
                error_messages.append(msg)
                continue

        if not payload_str.startswith("{"):
            continue

        try:
            parsed = json.loads(payload_str)
        except json.JSONDecodeError:
            continue
        if not isinstance(parsed, dict):
            continue

        if parsed.get("success") is False:
            msg = str(parsed.get("error") or parsed.get("message") or parsed)
            error_messages.append(msg)
            continue

        subscription = parsed.get("subscription")
        if isinstance(subscription, dict):
            return subscription

        if fallback_subscription is None and (
            "subscriptionType" in parsed or ("tier" in parsed and "usage" in parsed)
        ):
            fallback_subscription = parsed

    if fallback_subscription is not None:
        return fallback_subscription

    if error_messages:
        combined = "; ".join(error_messages)
        if _is_auth_error_message(combined):
            raise AuthError(f"Muse usage action rejected session: {combined}")
        raise GatewayError(-1, f"RSC subscription action error: {combined}")

    raise GatewayError(-1, f"could not locate subscription payload in RSC response: {body[:160]!r}")


def discover_subscription_action_id(
    cookies: str,
    *,
    http_get: Any = None,
) -> str:
    """Discover the live Next.js ``fetchSubscriptionAction`` Server Action ID from muse.ai."""
    resp = _invoke_http_get(http_get, MUSE_USAGE_URL, headers=_page_get_headers(cookies))
    status = _response_status(resp)
    headers = _response_headers(resp)
    final_url = _response_url(resp)
    if status in (401, 403) or _is_auth_redirect(
        status, headers, final_url, requested_url=MUSE_USAGE_URL
    ):
        raise AuthError(f"muse.ai returned HTTP {status} during action discovery; re-login required")
    if status != 200:
        raise GatewayError(status, f"failed to fetch muse.ai HTML for action discovery: {status}")

    html = _response_text(resp)
    direct = _extract_action_id_from_text(html)
    if direct:
        return direct

    queue: collections.deque[tuple[str, int]] = collections.deque()
    seen: set[str] = set()
    for url in _extract_chunk_urls(html):
        if url not in seen:
            seen.add(url)
            queue.append((url, 1))

    asset_headers = _asset_get_headers(cookies)
    fetched = 0
    while queue and fetched < _MAX_DISCOVERY_CHUNKS:
        chunk_url, depth = queue.popleft()
        fetched += 1
        chunk_resp = _invoke_http_get(http_get, chunk_url, headers=asset_headers)
        chunk_status = _response_status(chunk_resp)
        chunk_headers = _response_headers(chunk_resp)
        chunk_final_url = _response_url(chunk_resp)
        if chunk_status in (401, 403) or _is_auth_redirect(
            chunk_status, chunk_headers, chunk_final_url, requested_url=chunk_url
        ):
            raise AuthError(f"muse.ai chunk fetch returned HTTP {chunk_status}; re-login required")
        if chunk_status != 200:
            continue

        chunk_text = _response_text(chunk_resp)
        found = _extract_action_id_from_text(chunk_text)
        if found:
            return found

        if depth < 2:
            child_urls = _extract_chunk_urls(chunk_text)
            if "subscription" in chunk_text.lower() or "settings" in chunk_text.lower():
                for child_url in reversed(child_urls):
                    if child_url not in seen:
                        seen.add(child_url)
                        queue.appendleft((child_url, depth + 1))
            else:
                for child_url in child_urls:
                    if child_url not in seen:
                        seen.add(child_url)
                        queue.append((child_url, depth + 1))

    raise GatewayError(-1, "could not discover fetchSubscriptionAction ID from muse.ai JS chunks")


def format_reset_countdown(
    resets_at: float | None,
    *,
    now: float | None = None,
) -> str | None:
    """Format a Unix timestamp reset target as a compact plain-text countdown."""
    if resets_at is None or isinstance(resets_at, bool):
        return None
    try:
        target = float(resets_at)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(target):
        return None

    # Normalize millisecond Unix timestamps if encountered.
    if target > 1e12:
        target /= 1000.0

    current = time.time() if now is None else float(now)
    delta = target - current
    if delta < 60:
        return "<1m"

    total_minutes = int(delta // 60)
    days, rem_minutes = divmod(total_minutes, 24 * 60)
    hours, minutes = divmod(rem_minutes, 60)

    if days > 0:
        return f"{days}d {hours}h" if hours > 0 else f"{days}d"
    if hours > 0:
        return f"{hours}h {minutes}m" if minutes > 0 else f"{hours}h"
    return f"{minutes}m"


def _normalize_subscription(
    subscription: dict[str, Any],
    *,
    now: float | None = None,
) -> dict[str, Any]:
    raw_tier = subscription.get("tier")
    tier = dict(raw_tier) if isinstance(raw_tier, dict) else {}
    raw_usage = subscription.get("usage")
    usage_obj = raw_usage if isinstance(raw_usage, dict) else {}

    subscription_type = subscription.get("subscriptionType")
    plan_name = tier.get("name") or subscription_type
    resets_at = usage_obj.get("resetsAt")

    return {
        "plan_name": plan_name,
        "subscription_type": subscription_type,
        "tier": tier,
        "usage": {
            "state": usage_obj.get("state"),
            "percent_used": usage_obj.get("percentUsed"),
            "resets_at": resets_at,
            "resets_in": format_reset_countdown(resets_at, now=now),
            "quota_status": usage_obj.get("quotaStatus"),
        },
        "status_subtitle": subscription.get("statusSubtitle"),
        "usage_row_label": subscription.get("usageRowLabel"),
        "usage_row_value_label": subscription.get("usageRowValueLabel"),
        "topup": {
            "label": subscription.get("topupRowLabel"),
            "value_label": subscription.get("topupRowValueLabel"),
            "balance": subscription.get("topupBalance"),
            "total": subscription.get("topupTotal"),
            "eligible": subscription.get("topupEligible"),
        },
        "agreement": subscription.get("agreement"),
        "raw": subscription,
    }


def _execute_usage_action(
    cookies: str,
    action_id: str,
    *,
    http_post: Any,
) -> tuple[dict[str, Any] | None, GatewayError | None, bool]:
    """Execute one POST against ``fetchSubscriptionAction``.

    Returns ``(subscription, error, is_stale_action_candidate)``.
    Raises ``AuthError`` immediately for authentication failures.
    """
    resp = _invoke_http_post(
        http_post,
        MUSE_USAGE_URL,
        headers=_usage_post_headers(cookies, action_id),
        data=_SUBSCRIPTION_REQUEST_BODY,
    )
    status = _response_status(resp)
    headers = _response_headers(resp)
    final_url = _response_url(resp)
    text = _response_text(resp)

    if status in (401, 403) or _is_auth_redirect(
        status, headers, final_url, requested_url=MUSE_USAGE_URL
    ):
        raise AuthError(
            f"usage request rejected (HTTP {status}); cookies may be expired — run 'mused login'"
        )

    if status == 200:
        try:
            return (parse_rsc_subscription_response(text), None, False)
        except AuthError:
            raise
        except GatewayError as exc:
            return (None, exc, True)

    err = GatewayError(status, text[:200])
    return (None, err, status in _STALE_ACTION_STATUS_CODES)


def fetch_usage(
    cfg: dict[str, Any] | None = None,
    *,
    paths: MusedPaths | None = None,
    env: Mapping[str, str] | None = None,
    http_post: Any = None,
    http_get: Any = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Fetch normalized live Muse plan, quota, and top-up usage without waking the VM."""
    resolved_paths = paths if paths is not None else resolve_paths(env)
    cookies: str | None = None
    if isinstance(cfg, Mapping):
        raw_cookies = cfg.get("cookies")
        if isinstance(raw_cookies, str) and raw_cookies.strip():
            cookies = raw_cookies.strip()
        else:
            cfg_file = cfg.get("cookies_file")
            if cfg_file:
                cookie_path = Path(str(cfg_file))
                if not cookie_path.exists():
                    raise AuthError(
                        f"not logged in (cookies file not found: {cookie_path}); run 'mused login'"
                    )
                try:
                    cookies = load_cookies(cookie_path)
                except OSError as exc:
                    raise AuthError(f"Could not read cookies file {cookie_path}: {exc}") from exc

    if cookies is None:
        cookies_path = resolve_cookies_path(resolved_paths, env=env)
        if not cookies_path.exists():
            raise AuthError(
                f"not logged in (cookies file not found: {cookies_path}); run 'mused login'"
            )
        try:
            cookies = load_cookies(cookies_path)
        except OSError as exc:
            raise AuthError(f"Could not read cookies file {cookies_path}: {exc}") from exc

    active_cfg = load_config(resolved_paths, env=env) if cfg is None else cfg
    cached_id = active_cfg.get("usage_action_id") if isinstance(active_cfg, dict) else None
    action_id = (
        cached_id.strip()
        if isinstance(cached_id, str) and cached_id.strip()
        else DEFAULT_SUBSCRIPTION_ACTION_ID
    )

    subscription, first_error, should_rediscover = _execute_usage_action(
        cookies,
        action_id,
        http_post=http_post,
    )

    if subscription is None:
        assert first_error is not None
        if not should_rediscover:
            raise first_error

        try:
            fresh_action_id = discover_subscription_action_id(cookies, http_get=http_get)
        except AuthError:
            raise
        except GatewayError as discovery_exc:
            raise GatewayError(
                first_error.status,
                f"{first_error.payload} (action ID re-discovery failed: {discovery_exc.payload})",
            ) from first_error

        if fresh_action_id == action_id:
            raise first_error

        subscription, retry_error, _ = _execute_usage_action(
            cookies,
            fresh_action_id,
            http_post=http_post,
        )
        if subscription is None:
            assert retry_error is not None
            raise retry_error

        persisted_cfg = load_config(resolved_paths, env=env)
        persisted_cfg["usage_action_id"] = fresh_action_id
        save_config(persisted_cfg, paths=resolved_paths)
        if isinstance(cfg, dict):
            cfg["usage_action_id"] = fresh_action_id

    return _normalize_subscription(subscription, now=now)


__all__ = [
    "DEFAULT_SUBSCRIPTION_ACTION_ID",
    "MUSE_BASE_URL",
    "MUSE_USAGE_URL",
    "discover_subscription_action_id",
    "fetch_usage",
    "format_reset_countdown",
    "parse_rsc_subscription_response",
]
