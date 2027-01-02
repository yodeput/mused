//! Live Muse subscription usage and quota client with self-healing Next-Action discovery.

use std::collections::{HashSet, VecDeque};
use std::sync::OnceLock;

use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use regex::Regex;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use url::Url;

use crate::auth::persist_refreshed_cookies;
use crate::config::{load_config_at, resolve_cookies_path, resolve_paths, save_config_at, EnvMap};
use crate::error::MusedError;
use crate::gateway::{
    build_no_redirect_http_client, fetch_access_token_with_cookies, hatch_headers, load_cookies,
    merge_cookie_header, parse_set_cookie_headers, MUSE_BASE_URL,
};

pub const DEFAULT_SUBSCRIPTION_ACTION_ID: &str = "40c985ea28ddf1a46e03882544f090568fddef8571";
const SUBSCRIPTION_REQUEST_BODY: &str = r#"[{"includeAgreement":true}]"#;
const MAX_DISCOVERY_CHUNKS: usize = 250;
const DISCOVERY_BATCH_SIZE: usize = 8;
/// Per-body cap for discovery HTML/chunks (decompressed bytes retained
/// and scanned). Next.js chunks carrying the action reference are far
/// smaller; anything past the cap is not downloaded further, so a
/// pathological multi-MB chunk cannot stall or bloat discovery.
const MAX_DISCOVERY_BODY_BYTES: usize = 4 * 1024 * 1024;

const STALE_ACTION_STATUS_CODES: &[u16] = &[400, 404, 405, 409, 422, 500];
const REDIRECT_STATUS_CODES: &[u16] = &[301, 302, 303, 307, 308];
const AUTH_REDIRECT_MARKERS: &[&str] = &["/login", "/signin", "/auth", "oauth"];
const PRIORITY_CHUNK_KEYWORDS: &[&str] = &[
    "subscription",
    "settings",
    "billing",
    "usage",
    "account",
    "immutable",
    "app",
    "page",
    "layout",
];

fn rsc_line_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^([0-9a-fA-F]+):(.*)$").unwrap())
}

fn server_reference_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        // Match createServerReference("action_id", ..., "fetchSubscriptionAction")
        // within a bounded window without lookahead (Rust regex has no lookahead).
        Regex::new(r#"(?s)createServerReference\s*\)?\s*\(\s*["']([^"'\s]{6,128})["'][^;{}]{0,350}?["']fetchSubscriptionAction["']"#).unwrap()
    })
}

fn chunk_url_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?:https?://[^"'\s,)<]+)?(?:/_next/)?static/[A-Za-z0-9._/@%+-]+\.js(?:\?[A-Za-z0-9._=&%-]+)?"#).unwrap()
    })
}

fn auth_error_hint_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)\b(?:unauthori[sz]ed|unauthenticated|not\s+authenticated|login\s+required|session\s+expired|forbidden|invalid\s+session)\b").unwrap()
    })
}

/// Normalized usage quota metrics.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UsageMetrics {
    pub state: Option<Value>,
    pub percent_used: Option<Value>,
    pub resets_at: Option<Value>,
    pub resets_in: Option<String>,
    pub quota_status: Option<Value>,
}

/// Normalized top-up / additional tokens information.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TopupInfo {
    pub label: Option<Value>,
    pub value_label: Option<Value>,
    pub balance: Option<Value>,
    pub total: Option<Value>,
    pub eligible: Option<Value>,
}

/// Normalized cloud VM disk & workspace storage telemetry extracted from `vm.health`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DiskInfo {
    pub used_bytes: u64,
    pub total_bytes: u64,
    pub available_bytes: u64,
    pub usage_percent: f64,
    pub home_used_bytes: Option<u64>,
    pub home_quota_bytes: Option<u64>,
    pub data_used_bytes: Option<u64>,
    pub status: Option<String>,
}

fn format_gib(bytes: u64) -> String {
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    if bytes as f64 >= GIB {
        format!("{:.1} GB", bytes as f64 / GIB)
    } else if bytes as f64 >= MIB {
        format!("{:.1} MB", bytes as f64 / MIB)
    } else {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    }
}

impl DiskInfo {
    /// Human-readable single-line disk summary matching `df -h` GiB units.
    pub fn format_summary(&self) -> String {
        let mut s = format!(
            "{} / {} ({:.1}% used, {} free)",
            format_gib(self.used_bytes),
            format_gib(self.total_bytes),
            self.usage_percent,
            format_gib(self.available_bytes),
        );
        if let Some(home_used) = self.home_used_bytes {
            if let Some(quota) = self.home_quota_bytes.filter(|&q| q > 0) {
                s.push_str(&format!(
                    "; home {} / {} quota",
                    format_gib(home_used),
                    format_gib(quota)
                ));
            } else {
                s.push_str(&format!("; home {}", format_gib(home_used)));
            }
        }
        s
    }
}

/// Extract cloud VM disk usage and `/home/hatch` subvolume quota from a `vm.health` JSON payload.
pub fn extract_disk_info(health: &Value) -> Option<DiskInfo> {
    let resources = health.get("resources")?.as_object()?;

    let home_obj = resources
        .get("home_hatch_usage")
        .and_then(|v| v.as_object());
    let storage_obj = resources.get("storage").and_then(|v| v.as_object());
    let storage_usage = storage_obj
        .and_then(|s| s.get("usage"))
        .and_then(|v| v.as_object());

    let pick_u64 = |key: &str, rv_key: &str, root_key: &str| -> Option<u64> {
        home_obj
            .and_then(|m| m.get(key))
            .and_then(|v| v.as_u64())
            .or_else(|| {
                storage_usage
                    .and_then(|m| m.get(key))
                    .and_then(|v| v.as_u64())
            })
            .or_else(|| resources.get(rv_key).and_then(|v| v.as_u64()))
            .or_else(|| resources.get(root_key).and_then(|v| v.as_u64()))
    };

    let total_bytes = pick_u64("total_bytes", "disk_rv_total_bytes", "disk_total_bytes")?;
    if total_bytes == 0 {
        return None;
    }
    let used_bytes = pick_u64("used_bytes", "disk_rv_used_bytes", "disk_used_bytes").unwrap_or(0);
    let available_bytes = pick_u64(
        "available_bytes",
        "disk_rv_available_bytes",
        "disk_available_bytes",
    )
    .unwrap_or_else(|| total_bytes.saturating_sub(used_bytes));

    let usage_percent = home_obj
        .and_then(|m| m.get("usage_percent"))
        .and_then(|v| v.as_f64())
        .or_else(|| {
            storage_usage
                .and_then(|m| m.get("usage_percent"))
                .and_then(|v| v.as_f64())
        })
        .or_else(|| {
            resources
                .get("disk_rv_usage_percent")
                .and_then(|v| v.as_f64())
        })
        .or_else(|| resources.get("disk_usage_percent").and_then(|v| v.as_f64()))
        .unwrap_or((used_bytes as f64 / total_bytes as f64) * 100.0);

    let subvolumes = storage_obj
        .and_then(|s| s.get("subvolumes"))
        .and_then(|v| v.as_array());

    let find_subvol = |path: &str| -> Option<&serde_json::Map<String, Value>> {
        subvolumes?.iter().find_map(|entry| {
            let obj = entry.as_object()?;
            if obj.get("path").and_then(|v| v.as_str()) == Some(path) {
                Some(obj)
            } else {
                None
            }
        })
    };

    let home_subvol = home_obj
        .and_then(|m| m.get("subvolume"))
        .and_then(|v| v.as_object())
        .or_else(|| find_subvol("/home/hatch"));

    let home_used_bytes = home_subvol
        .and_then(|sv| sv.get("usage"))
        .and_then(|u| {
            u.get("exclusive_bytes")
                .or_else(|| u.get("referenced_bytes"))
        })
        .and_then(|v| v.as_u64());
    let home_quota_bytes = home_subvol
        .and_then(|sv| sv.get("quota"))
        .and_then(|q| {
            q.get("max_exclusive_bytes")
                .or_else(|| q.get("max_referenced_bytes"))
        })
        .and_then(|v| v.as_u64());

    let data_used_bytes = find_subvol("/data")
        .and_then(|sv| sv.get("usage"))
        .and_then(|u| {
            u.get("exclusive_bytes")
                .or_else(|| u.get("referenced_bytes"))
        })
        .and_then(|v| v.as_u64());

    let status = health
        .get("storage_status")
        .and_then(|v| v.as_str())
        .or_else(|| {
            storage_obj
                .and_then(|s| s.get("verdict"))
                .and_then(|v| v.as_str())
        })
        .map(str::to_string);

    Some(DiskInfo {
        used_bytes,
        total_bytes,
        available_bytes,
        usage_percent,
        home_used_bytes,
        home_quota_bytes,
        data_used_bytes,
        status,
    })
}

/// Normalized live Muse subscription and usage response.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct UsageInfo {
    pub plan_name: Option<String>,
    pub subscription_type: Option<String>,
    pub tier: Value,
    pub usage: UsageMetrics,
    pub status_subtitle: Option<Value>,
    pub usage_row_label: Option<Value>,
    pub usage_row_value_label: Option<Value>,
    pub topup: TopupInfo,
    pub agreement: Option<Value>,
    pub raw: Value,
}

fn is_auth_redirect(
    status: u16,
    headers: &HeaderMap,
    final_url: &str,
    requested_url: &str,
) -> bool {
    if REDIRECT_STATUS_CODES.contains(&status) {
        if let Some(loc) = headers.get("location").and_then(|v| v.to_str().ok()) {
            let lower = loc.to_ascii_lowercase();
            if AUTH_REDIRECT_MARKERS.iter().any(|m| lower.contains(m)) {
                return true;
            }
        }
        // Any 3xx on cookie-bearing muse.ai call is also treated as auth redirect
        return true;
    }
    if !final_url.is_empty() {
        let norm_final = final_url.trim().trim_end_matches('/').to_ascii_lowercase();
        let norm_req = requested_url
            .trim()
            .trim_end_matches('/')
            .to_ascii_lowercase();
        if (norm_req.is_empty() || norm_final != norm_req)
            && AUTH_REDIRECT_MARKERS.iter().any(|m| norm_final.contains(m))
        {
            return true;
        }
    }
    false
}

fn usage_post_headers(cookies: &str, action_id: &str) -> HeaderMap {
    let mut h = hatch_headers(cookies, None);
    h.insert(
        HeaderName::from_static("accept"),
        HeaderValue::from_static("text/x-component"),
    );
    h.insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("text/plain;charset=UTF-8"),
    );
    if let Ok(v) = HeaderValue::from_str(action_id) {
        h.insert(HeaderName::from_static("next-action"), v);
    }
    h
}

fn page_get_headers(cookies: &str) -> HeaderMap {
    let mut h = hatch_headers(cookies, None);
    h.remove("content-type");
    h.insert(
        HeaderName::from_static("accept"),
        HeaderValue::from_static("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"),
    );
    h
}

fn asset_get_headers(cookies: &str) -> HeaderMap {
    let mut h = hatch_headers(cookies, None);
    h.remove("content-type");
    h.insert(
        HeaderName::from_static("accept"),
        HeaderValue::from_static("*/*"),
    );
    h
}

fn extract_action_id_from_text(text: &str) -> Option<String> {
    if !text.contains("fetchSubscriptionAction") {
        return None;
    }
    server_reference_re()
        .captures(text)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_string())
}

fn normalize_chunk_url(raw_ref: &str, base_url: &str) -> Option<String> {
    let r = raw_ref.trim();
    if r.is_empty() {
        return None;
    }
    let base_clean = base_url.trim_end_matches('/');
    if r.starts_with("http://") || r.starts_with("https://") {
        let base_parsed = Url::parse(base_clean).ok()?;
        let ref_parsed = Url::parse(r).ok()?;
        if ref_parsed.origin() == base_parsed.origin() {
            return Some(r.to_string());
        }
        return None;
    }
    if r.starts_with("/_next/static/") {
        return Some(format!("{base_clean}{r}"));
    }
    if r.starts_with("static/") {
        return Some(format!("{base_clean}/_next/{r}"));
    }
    None
}

fn chunk_priority(url: &str) -> (usize, String) {
    let lower = url.to_ascii_lowercase();
    for (idx, kw) in PRIORITY_CHUNK_KEYWORDS.iter().enumerate() {
        if lower.contains(kw) {
            return (idx, url.to_string());
        }
    }
    (PRIORITY_CHUNK_KEYWORDS.len(), url.to_string())
}

fn extract_chunk_urls(text: &str, base_url: &str) -> Vec<String> {
    let unescaped = text.replace(r"\/", "/");
    let mut seen = HashSet::new();
    let mut urls = Vec::new();
    for m in chunk_url_re().find_iter(&unescaped) {
        if let Some(norm) = normalize_chunk_url(m.as_str(), base_url) {
            if seen.insert(norm.clone()) {
                urls.push(norm);
            }
        }
    }
    urls.sort_by_key(|u| chunk_priority(u));
    urls
}

/// Format a Unix timestamp reset target (seconds or milliseconds) as a compact countdown (`<1m`, `45m`, `3h 12m`, `2d 4h`).
pub fn format_reset_countdown(resets_at: Option<f64>, now: DateTime<Utc>) -> Option<String> {
    let mut target = resets_at?;
    if !target.is_finite() {
        return None;
    }
    if target > 1e12 {
        target /= 1000.0;
    }
    let current = now.timestamp() as f64;
    let delta = target - current;
    if delta < 60.0 {
        return Some("<1m".to_string());
    }
    let total_minutes = (delta / 60.0).floor() as i64;
    let days = total_minutes / (24 * 60);
    let rem_minutes = total_minutes % (24 * 60);
    let hours = rem_minutes / 60;
    let minutes = rem_minutes % 60;

    if days > 0 {
        if hours > 0 {
            Some(format!("{days}d {hours}h"))
        } else {
            Some(format!("{days}d"))
        }
    } else if hours > 0 {
        if minutes > 0 {
            Some(format!("{hours}h {minutes}m"))
        } else {
            Some(format!("{hours}h"))
        }
    } else {
        Some(format!("{minutes}m"))
    }
}

fn normalize_subscription(subscription: Value, now: DateTime<Utc>) -> UsageInfo {
    let obj = subscription.as_object();
    let tier = obj
        .and_then(|m| m.get("tier"))
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}));
    let usage_obj = obj.and_then(|m| m.get("usage")).and_then(|v| v.as_object());

    let subscription_type = obj
        .and_then(|m| m.get("subscriptionType"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let plan_name = tier
        .get("name")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .or_else(|| subscription_type.clone());

    let resets_at_val = usage_obj.and_then(|u| u.get("resetsAt")).cloned();
    let resets_at_f64 =
        resets_at_val
            .as_ref()
            .and_then(|v| if v.is_boolean() { None } else { v.as_f64() });

    UsageInfo {
        plan_name,
        subscription_type,
        tier,
        usage: UsageMetrics {
            state: usage_obj.and_then(|u| u.get("state")).cloned(),
            percent_used: usage_obj.and_then(|u| u.get("percentUsed")).cloned(),
            resets_at: resets_at_val,
            resets_in: format_reset_countdown(resets_at_f64, now),
            quota_status: usage_obj.and_then(|u| u.get("quotaStatus")).cloned(),
        },
        status_subtitle: obj.and_then(|m| m.get("statusSubtitle")).cloned(),
        usage_row_label: obj.and_then(|m| m.get("usageRowLabel")).cloned(),
        usage_row_value_label: obj.and_then(|m| m.get("usageRowValueLabel")).cloned(),
        topup: TopupInfo {
            label: obj.and_then(|m| m.get("topupRowLabel")).cloned(),
            value_label: obj.and_then(|m| m.get("topupRowValueLabel")).cloned(),
            balance: obj.and_then(|m| m.get("topupBalance")).cloned(),
            total: obj.and_then(|m| m.get("topupTotal")).cloned(),
            eligible: obj.and_then(|m| m.get("topupEligible")).cloned(),
        },
        agreement: obj.and_then(|m| m.get("agreement")).cloned(),
        raw: subscription,
    }
}

/// Parse a Next.js RSC Flight response from `fetchSubscriptionAction` into a [`UsageInfo`].
pub fn parse_rsc_subscription_response(body: &str) -> Result<UsageInfo, MusedError> {
    parse_rsc_subscription_response_at(body, Utc::now())
}

pub fn parse_rsc_subscription_response_at(
    body: &str,
    now: DateTime<Utc>,
) -> Result<UsageInfo, MusedError> {
    if body.trim().is_empty() {
        return Err(MusedError::gateway_text(
            -1,
            "empty RSC subscription response",
        ));
    }

    let mut error_messages: Vec<String> = Vec::new();
    let mut fallback_subscription: Option<Value> = None;

    for raw_line in body.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }

        let payload_str = if let Some(caps) = rsc_line_re().captures(line) {
            let rest = caps.get(2).map(|m| m.as_str().trim()).unwrap_or("");
            if rest.is_empty() {
                continue;
            }
            if let Some(err_raw) = rest.strip_prefix("E{") {
                let err_json = format!("{{{err_raw}");
                let msg = serde_json::from_str::<Value>(&err_json)
                    .ok()
                    .and_then(|v| {
                        v.get("message")
                            .or_else(|| v.get("digest"))
                            .or_else(|| v.get("error"))
                            .and_then(|s| s.as_str())
                            .map(str::to_string)
                    })
                    .unwrap_or(err_json);
                error_messages.push(msg);
                continue;
            }
            rest
        } else {
            line
        };

        if !payload_str.starts_with('{') {
            continue;
        }
        let Ok(parsed) = serde_json::from_str::<Value>(payload_str) else {
            continue;
        };
        let Some(obj) = parsed.as_object() else {
            continue;
        };
        if obj.get("success").and_then(|v| v.as_bool()) == Some(false) {
            let msg = obj
                .get("error")
                .or_else(|| obj.get("message"))
                .map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
                .unwrap_or_else(|| parsed.to_string());
            error_messages.push(msg);
            continue;
        }
        if let Some(sub) = obj.get("subscription").filter(|v| v.is_object()) {
            return Ok(normalize_subscription(sub.clone(), now));
        }
        if fallback_subscription.is_none()
            && (obj.contains_key("subscriptionType")
                || (obj.contains_key("tier") && obj.contains_key("usage")))
        {
            fallback_subscription = Some(parsed);
        }
    }

    if let Some(sub) = fallback_subscription {
        return Ok(normalize_subscription(sub, now));
    }

    if !error_messages.is_empty() {
        let combined = error_messages.join("; ");
        if auth_error_hint_re().is_match(&combined) {
            return Err(MusedError::Auth(format!(
                "Muse usage action rejected session: {combined}"
            )));
        }
        return Err(MusedError::gateway_text(
            -1,
            format!("RSC subscription action error: {combined}"),
        ));
    }

    let preview: String = body.chars().take(160).collect();
    Err(MusedError::gateway_text(
        -1,
        format!("could not locate subscription payload in RSC response: {preview}"),
    ))
}

/// Outcome of streaming one discovery body (HTML page or JS chunk).
enum DiscoveryBody {
    /// Action ID found; the rest of the body was not downloaded.
    Found(String),
    /// Body fully read (or capped) with no action ID: the retained
    /// prefix, used for child chunk URL extraction.
    Text(String),
}

/// Stream a discovery body, scanning for the action ID as bytes arrive
/// and stopping the download the moment it is found or the cap is hit.
///
/// Early exit is exact, not approximate: the regex's leftmost match is
/// decided as soon as its `fetchSubscriptionAction` tail is present --
/// an earlier candidate that could still match with that tail would be
/// the leftmost match of the buffered prefix already, and one separated
/// by `;{}` or beyond the 350-char window can never match later text.
/// The full regex only runs when a new `fetchSubscriptionAction`
/// occurrence arrives, so ordinary padding costs one linear scan.
/// A stream error discards the partial body, matching the old
/// `resp.text().await.unwrap_or_default()` behavior.
async fn scan_discovery_body(resp: reqwest::Response) -> DiscoveryBody {
    const KEYWORD: &[u8] = b"fetchSubscriptionAction";
    let mut buf: Vec<u8> = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = match chunk_res {
            Ok(chunk) => chunk,
            Err(_) => return DiscoveryBody::Text(String::new()),
        };
        let prev_len = buf.len();
        let room = MAX_DISCOVERY_BODY_BYTES.saturating_sub(prev_len);
        let take = room.min(chunk.len());
        buf.extend_from_slice(&chunk[..take]);
        // Only a keyword occurrence completed by this chunk can create
        // a new match; check the seam window, then run the real regex
        // over the whole prefix for exact leftmost semantics.
        let seam = prev_len.saturating_sub(KEYWORD.len() - 1);
        if buf[seam..].windows(KEYWORD.len()).any(|w| w == KEYWORD) {
            let text = String::from_utf8_lossy(&buf);
            if let Some(found) = extract_action_id_from_text(&text) {
                return DiscoveryBody::Found(found);
            }
        }
        if take < chunk.len() || buf.len() >= MAX_DISCOVERY_BODY_BYTES {
            break;
        }
    }
    DiscoveryBody::Text(String::from_utf8_lossy(&buf).into_owned())
}

/// One chunk fetch inside a discovery batch.
enum ChunkOutcome {
    Found(String),
    Auth(u16),
    /// 200 body prefix (possibly capped) with no action ID.
    Body(String),
    /// Network error or non-200: skipped, as before.
    Skip,
}

impl ChunkOutcome {
    /// Found/Auth decide the whole discovery once every earlier batch
    /// entry has resolved non-decisively (batch-order semantics).
    fn is_decisive(&self) -> bool {
        matches!(self, Self::Found(_) | Self::Auth(_))
    }
}

/// Bounded BFS (depth <= 2, <= 250 same-origin chunks, each body capped
/// at [`MAX_DISCOVERY_BODY_BYTES`]) to rediscover the
/// `fetchSubscriptionAction` ID. Bodies stream with early exit on the
/// action ID; once a batch entry is decisive, later siblings still
/// downloading are aborted instead of read to completion.
pub async fn discover_subscription_action_id(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
) -> Result<String, MusedError> {
    let usage_url = format!("{}/", base_url.trim_end_matches('/'));
    let resp = http
        .get(&usage_url)
        .headers(page_get_headers(cookies))
        .send()
        .await
        .map_err(|e| MusedError::gateway_text(-1, format!("action discovery GET failed: {e}")))?;

    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let final_url = resp.url().to_string();
    if status == 401 || status == 403 || is_auth_redirect(status, &headers, &final_url, &usage_url)
    {
        return Err(MusedError::Auth(format!(
            "muse.ai returned HTTP {status} during action discovery; re-login required"
        )));
    }
    if status != 200 {
        return Err(MusedError::gateway_text(
            status as i32,
            format!("failed to fetch muse.ai HTML for action discovery: {status}"),
        ));
    }

    let html = match scan_discovery_body(resp).await {
        DiscoveryBody::Found(found) => return Ok(found),
        DiscoveryBody::Text(text) => text,
    };

    let mut queue: VecDeque<(String, usize)> = VecDeque::new();
    let mut seen: HashSet<String> = HashSet::new();
    for url in extract_chunk_urls(&html, base_url) {
        if seen.insert(url.clone()) {
            queue.push_back((url, 1));
        }
    }

    let asset_hdrs = asset_get_headers(cookies);
    let mut fetched = 0usize;
    while !queue.is_empty() && fetched < MAX_DISCOVERY_CHUNKS {
        let mut batch: Vec<(String, usize)> = Vec::with_capacity(DISCOVERY_BATCH_SIZE);
        while batch.len() < DISCOVERY_BATCH_SIZE && fetched < MAX_DISCOVERY_CHUNKS {
            let Some(item) = queue.pop_front() else {
                break;
            };
            fetched += 1;
            batch.push(item);
        }
        let batch_len = batch.len();

        type BatchFut = std::pin::Pin<
            Box<dyn std::future::Future<Output = (usize, String, usize, ChunkOutcome)> + Send>,
        >;
        let mut pending: Vec<(usize, BatchFut)> = batch
            .into_iter()
            .enumerate()
            .map(|(index, (chunk_url, depth))| {
                let http = http.clone();
                let hdrs = asset_hdrs.clone();
                let fut = Box::pin(async move {
                    let outcome = match http.get(&chunk_url).headers(hdrs).send().await {
                        Err(_) => ChunkOutcome::Skip,
                        Ok(cresp) => {
                            let cstatus = cresp.status().as_u16();
                            let cheaders = cresp.headers().clone();
                            let cfinal = cresp.url().to_string();
                            if cstatus == 401
                                || cstatus == 403
                                || is_auth_redirect(cstatus, &cheaders, &cfinal, &chunk_url)
                            {
                                ChunkOutcome::Auth(cstatus)
                            } else if cstatus != 200 {
                                ChunkOutcome::Skip
                            } else {
                                match scan_discovery_body(cresp).await {
                                    DiscoveryBody::Found(found) => ChunkOutcome::Found(found),
                                    DiscoveryBody::Text(text) => ChunkOutcome::Body(text),
                                }
                            }
                        }
                    };
                    (index, chunk_url, depth, outcome)
                }) as BatchFut;
                (index, fut)
            })
            .collect();

        // Collect completions as they land. The earliest decisive
        // entry wins once all earlier entries resolve; siblings after
        // it are dropped (aborting their downloads) as soon as it is
        // known, without waiting for the earlier entries to finish.
        let mut outcomes: Vec<Option<(String, usize, ChunkOutcome)>> =
            (0..batch_len).map(|_| None).collect();
        let mut decisive_index: Option<usize> = None;
        std::future::poll_fn(|cx| {
            loop {
                let mut progressed = false;
                let mut i = 0;
                while i < pending.len() {
                    match pending[i].1.as_mut().poll(cx) {
                        std::task::Poll::Ready((index, chunk_url, depth, outcome)) => {
                            // Dropping the future aborts its download.
                            drop(pending.remove(i));
                            progressed = true;
                            if outcome.is_decisive()
                                && decisive_index.is_none_or(|current| index < current)
                            {
                                decisive_index = Some(index);
                            }
                            outcomes[index] = Some((chunk_url, depth, outcome));
                        }
                        std::task::Poll::Pending => i += 1,
                    }
                }
                if let Some(decisive) = decisive_index {
                    // Abort siblings that can no longer affect the result.
                    pending.retain(|(index, _)| *index < decisive);
                    if outcomes[..=decisive].iter().all(|o| o.is_some()) {
                        return std::task::Poll::Ready(());
                    }
                }
                if pending.is_empty() {
                    return std::task::Poll::Ready(());
                }
                if !progressed {
                    return std::task::Poll::Pending;
                }
            }
        })
        .await;
        drop(pending);

        for outcome in outcomes.into_iter().flatten() {
            let (_chunk_url, depth, outcome) = outcome;
            match outcome {
                ChunkOutcome::Auth(cstatus) => {
                    return Err(MusedError::Auth(format!(
                        "muse.ai chunk fetch returned HTTP {cstatus}; re-login required"
                    )));
                }
                ChunkOutcome::Found(found) => return Ok(found),
                ChunkOutcome::Skip => continue,
                ChunkOutcome::Body(ctext) => {
                    if depth < 2 {
                        let child_urls = extract_chunk_urls(&ctext, base_url);
                        let lower = ctext.to_ascii_lowercase();
                        let high_prio =
                            lower.contains("subscription") || lower.contains("settings");
                        if high_prio {
                            for cu in child_urls.into_iter().rev() {
                                if seen.insert(cu.clone()) {
                                    queue.push_front((cu, depth + 1));
                                }
                            }
                        } else {
                            for cu in child_urls {
                                if seen.insert(cu.clone()) {
                                    queue.push_back((cu, depth + 1));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    Err(MusedError::gateway_text(
        -1,
        "could not discover fetchSubscriptionAction ID from muse.ai JS chunks",
    ))
}

enum ActionAttempt {
    Success(Box<UsageInfo>, Vec<crate::gateway::SetCookieUpdate>),
    Stale(MusedError),
    Fatal(MusedError),
}

async fn execute_usage_action(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
    action_id: &str,
    now: DateTime<Utc>,
) -> ActionAttempt {
    let usage_url = format!("{}/", base_url.trim_end_matches('/'));
    let resp = match http
        .post(&usage_url)
        .headers(usage_post_headers(cookies, action_id))
        .body(SUBSCRIPTION_REQUEST_BODY)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return ActionAttempt::Fatal(MusedError::gateway_text(
                -1,
                format!("usage request failed: {e}"),
            ));
        }
    };

    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let set_cookies = parse_set_cookie_headers(&headers, now);
    let final_url = resp.url().to_string();
    let text = resp.text().await.unwrap_or_default();

    if status == 401 || status == 403 || is_auth_redirect(status, &headers, &final_url, &usage_url)
    {
        return ActionAttempt::Fatal(MusedError::Auth(format!(
            "usage request rejected (HTTP {status}); cookies may be expired — run 'mused login'"
        )));
    }

    if status == 200 {
        return match parse_rsc_subscription_response_at(&text, now) {
            Ok(info) => ActionAttempt::Success(Box::new(info), set_cookies),
            Err(e @ MusedError::Auth(_)) => ActionAttempt::Fatal(e),
            Err(e) => ActionAttempt::Stale(e),
        };
    }

    let preview: String = text.chars().take(200).collect();
    let err = MusedError::gateway_text(status as i32, preview);
    if STALE_ACTION_STATUS_CODES.contains(&status) {
        ActionAttempt::Stale(err)
    } else {
        ActionAttempt::Fatal(err)
    }
}

/// Fetch live Muse plan, quota usage, and top-up balance without waking the Muse VM.
pub async fn fetch_usage(
    env: Option<&EnvMap>,
    base_url_override: Option<&str>,
) -> Result<UsageInfo, MusedError> {
    let paths = resolve_paths(env);
    let cookies_path = resolve_cookies_path(Some(&paths), env);
    if !cookies_path.exists() {
        return Err(MusedError::Auth(format!(
            "not logged in (cookies file not found: {}); run 'mused login'",
            cookies_path.display()
        )));
    }
    let mut cookies = load_cookies(&cookies_path)?;
    let cfg = load_config_at(&paths, env)?;
    let cached_id = cfg
        .get("usage_action_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let action_id = cached_id
        .unwrap_or(DEFAULT_SUBSCRIPTION_ACTION_ID)
        .to_string();

    let base_url = base_url_override.unwrap_or(MUSE_BASE_URL);
    let http = build_no_redirect_http_client()?;
    let now = Utc::now();

    let attempt = match execute_usage_action(&http, base_url, &cookies, &action_id, now).await {
        ActionAttempt::Fatal(MusedError::Auth(first_auth_err)) => {
            // Try one automatic cookie rotation via POST /api/auth/check before failing.
            match fetch_access_token_with_cookies(&http, base_url, &cookies).await {
                Ok((_, updates)) if !updates.is_empty() => {
                    cookies = merge_cookie_header(&cookies, &updates);
                    let _ = persist_refreshed_cookies(&cookies_path, &updates);
                    execute_usage_action(&http, base_url, &cookies, &action_id, Utc::now()).await
                }
                Ok(_) => ActionAttempt::Fatal(MusedError::Auth(first_auth_err)),
                Err(refresh_err) => ActionAttempt::Fatal(refresh_err),
            }
        }
        other => other,
    };

    match attempt {
        ActionAttempt::Success(info, set_cookies) => {
            if !set_cookies.is_empty() {
                let _ = persist_refreshed_cookies(&cookies_path, &set_cookies);
            }
            Ok(*info)
        }
        ActionAttempt::Fatal(err) => Err(err),
        ActionAttempt::Stale(first_err) => {
            let fresh_id = match discover_subscription_action_id(&http, base_url, &cookies).await {
                Ok(id) => id,
                Err(e @ MusedError::Auth(_)) => return Err(e),
                Err(_) => return Err(first_err),
            };
            if fresh_id == action_id {
                return Err(first_err);
            }
            match execute_usage_action(&http, base_url, &cookies, &fresh_id, now).await {
                ActionAttempt::Success(info, set_cookies) => {
                    if !set_cookies.is_empty() {
                        let _ = persist_refreshed_cookies(&cookies_path, &set_cookies);
                    }
                    let mut persisted = load_config_at(&paths, env)?;
                    persisted.insert("usage_action_id".to_string(), Value::String(fresh_id));
                    save_config_at(&persisted, &paths)?;
                    Ok(*info)
                }
                ActionAttempt::Stale(e) | ActionAttempt::Fatal(e) => Err(e),
            }
        }
    }
}
