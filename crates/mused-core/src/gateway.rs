//! Muse gateway client: HTTPS auth, Noise-XX WebSocket transport, and protobuf framing.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Buf, Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures_util::{Sink, SinkExt, StreamExt};
use prost::Message as ProstMessage;
use rand::RngCore;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, SET_COOKIE};
use serde_json::Value;
use tokio::sync::{mpsc, Mutex};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;
use uuid::Uuid;

use crate::error::MusedError;
use crate::proto::{
    routes, service_frame, service_id_for, NoiseTransportFrame, ServiceFrame, ServiceResponse,
};

/// How long opening the WebSocket may take, retries and the waits between them included.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const RATE_LIMIT_WAITS: [Duration; 2] = [Duration::from_secs(2), Duration::from_secs(5)];
pub const GATEWAY_HOST: &str = "hatch.metaaivm.com";
pub const MUSE_BASE_URL: &str = "https://muse.ai";

/// HTTPS + WebSocket endpoints for the Muse gateway connect chain.
///
/// Production code always uses [`GatewayEndpoints::default`]. The explicit
/// override exists so tests (and only tests / explicit callers) can drive
/// the real auth -> hatch -> Noise connect chain against a local fake
/// gateway; it is never read from the environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayEndpoints {
    /// Base URL for `/api/auth/check`, `/api/session`, `/api/hatch/token`
    /// and `/api/hatch/vm/wake` (no trailing slash required).
    pub base_url: String,
    /// WebSocket base URL; `vm_id` and `auth_token` query pairs are appended.
    pub ws_base_url: String,
}

impl GatewayEndpoints {
    pub fn new(base_url: impl Into<String>, ws_base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            ws_base_url: ws_base_url.into(),
        }
    }
}

impl Default for GatewayEndpoints {
    fn default() -> Self {
        Self {
            base_url: MUSE_BASE_URL.to_string(),
            ws_base_url: format!("wss://{GATEWAY_HOST}/v1/noise"),
        }
    }
}

/// Access token (plus rotated cookie header, when rotation happened) that a
/// connect / wake / validate step ended up with. Threaded through the
/// connect chain so a token fetched or refreshed by any successful step is
/// cached and reused by the next lane / wake poll instead of repeating
/// `POST /api/auth/check`. Never serialized or logged.
#[derive(Clone)]
pub(crate) struct ConnectAuthState {
    pub token: String,
    /// Merged `Cookie:` header after `Set-Cookie` rotation, when any
    /// rotation was observed; `None` means "cookies on disk are current".
    pub cookies: Option<String>,
}

impl ConnectAuthState {
    pub(crate) fn new(token: String, cookies: Option<String>) -> Self {
        Self { token, cookies }
    }
}

pub const NOISE_CHUNK_SIZE: usize = 48 * 1024;
pub const USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36";

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";
const MAX_NOISE_MSG_LEN: usize = 65535;
/// AES-GCM tag appended to every Noise transport message.
const NOISE_TAG_LEN: usize = 16;

/// Reassembly caps for multi-chunk Noise messages. A chunk carries at
/// most `NOISE_CHUNK_SIZE` payload bytes; legitimate outer frames are
/// far below these bounds (media auto-download caps at 50MiB, and file
/// downloads stream as separate frames), while a peer that never
/// completes an assembly can no longer grow memory without bound:
/// reserved capacity across all incomplete assemblies is capped, and
/// assemblies idle for `RX_ASSEMBLY_TTL` expire.
const MAX_RX_TOTAL_CHUNKS: u32 = 8192;
const MAX_RX_ASSEMBLY_BYTES: usize = 128 * 1024 * 1024;
const MAX_RX_ASSEMBLIES: usize = 128;
const MAX_RX_BUFFERED_BYTES: usize = 256 * 1024 * 1024;
const RX_ASSEMBLY_TTL: Duration = Duration::from_secs(60);
const RX_PRUNE_INTERVAL: Duration = Duration::from_secs(1);

/// Encrypt one Noise message directly into a fresh exact-sized
/// `BytesMut` and freeze it, so the writer queues the ciphertext with
/// no intermediate buffer and no copy. `capacity` must cover the whole
/// message (transport: `plain.len() + NOISE_TAG_LEN`).
fn encrypt_into_bytes_mut(
    capacity: usize,
    write: impl FnOnce(&mut [u8]) -> Result<usize, snow::Error>,
) -> Result<Bytes, snow::Error> {
    let mut enc = BytesMut::with_capacity(capacity);
    let spare = enc.spare_capacity_mut();
    // SAFETY: snow's `write_message` treats `message` as output-only:
    // it checks the length, then the AES-GCM cipher copies the
    // plaintext in and encrypts in place, writing the first returned
    // `len` bytes before anything reads them (verified against snow
    // 0.9.7's default resolver). We only publish `len` bytes via
    // `set_len` after success and after checking `len <= capacity`;
    // on error the `BytesMut` is dropped with length still zero, so no
    // uninitialized byte is ever exposed as initialized.
    let out =
        unsafe { std::slice::from_raw_parts_mut(spare.as_mut_ptr().cast::<u8>(), spare.len()) };
    let len = write(out)?;
    assert!(len <= capacity, "snow wrote past the message capacity");
    // SAFETY: `len` bytes were initialized by `write` above.
    unsafe { enc.set_len(len) };
    Ok(enc.freeze())
}

/// Return a shared, connection-pooled `reqwest::Client` that NEVER follows HTTP redirects
/// (required for cookie-bearing calls). Reusing the pooled client eliminates repeated cold
/// TCP+TLS handshakes to `muse.ai` across auth, session, wake, and usage requests.
pub fn build_no_redirect_http_client() -> Result<reqwest::Client, MusedError> {
    static SHARED_CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    match SHARED_CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            // JSON/HTML/JS payloads only on this client: negotiate
            // gzip/brotli explicitly (scoped here, not globally).
            .gzip(true)
            .brotli(true)
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(20))
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(8)
            .tcp_keepalive(Duration::from_secs(30))
            .build()
            .map_err(|e| format!("failed to build HTTP client: {e}"))
    }) {
        Ok(client) => Ok(client.clone()),
        Err(msg) => Err(MusedError::Config(msg.clone())),
    }
}

/// Build standard browser-compatible headers for Muse HTTPS endpoints.
pub fn hatch_headers(cookies: &str, access_token: Option<&str>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let pairs: &[(&str, &str)] = &[
        ("user-agent", USER_AGENT),
        ("referer", "https://muse.ai/"),
        ("origin", "https://muse.ai"),
        ("sec-fetch-site", "same-origin"),
        ("sec-fetch-mode", "cors"),
        ("sec-fetch-dest", "empty"),
        ("accept", "application/json"),
        ("content-type", "application/json"),
    ];
    for (k, v) in pairs {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            headers.insert(name, val);
        }
    }
    if let Ok(val) = HeaderValue::from_str(cookies) {
        headers.insert(HeaderName::from_static("cookie"), val);
    }
    if let Some(tok) = access_token {
        if let Ok(val) = HeaderValue::from_str(&format!("Bearer {tok}")) {
            headers.insert(HeaderName::from_static("authorization"), val);
        }
    }
    headers
}

fn parse_json_cookies(raw: &str) -> Option<Vec<String>> {
    let parsed: Value = serde_json::from_str(raw).ok()?;
    let mut parts = Vec::new();
    match parsed {
        Value::Object(map) => {
            if let Some(cookies_field) = map.get("cookies") {
                match cookies_field {
                    Value::Object(cmap) => {
                        for (k, v) in cmap {
                            let k = k.trim();
                            if !k.is_empty() && !v.is_null() && !v.is_object() && !v.is_array() {
                                let val_str = match v {
                                    Value::String(s) => s.clone(),
                                    other => other.to_string(),
                                };
                                parts.push(format!("{k}={val_str}"));
                            }
                        }
                        return Some(parts);
                    }
                    Value::Array(arr) => {
                        for item in arr {
                            if let Some(obj) = item.as_object() {
                                if let (Some(name), Some(val)) =
                                    (obj.get("name").and_then(|v| v.as_str()), obj.get("value"))
                                {
                                    if !name.trim().is_empty() && !val.is_null() {
                                        let val_str = match val {
                                            Value::String(s) => s.clone(),
                                            other => other.to_string(),
                                        };
                                        parts.push(format!("{}={}", name.trim(), val_str));
                                    }
                                }
                            }
                        }
                        return Some(parts);
                    }
                    _ => {}
                }
            }
            for (k, v) in map {
                let k = k.trim();
                if !k.is_empty() && !v.is_null() && !v.is_object() && !v.is_array() {
                    let val_str = match v {
                        Value::String(s) => s,
                        other => other.to_string(),
                    };
                    parts.push(format!("{k}={val_str}"));
                }
            }
            Some(parts)
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(obj) = item.as_object() {
                    if let (Some(name), Some(val)) =
                        (obj.get("name").and_then(|v| v.as_str()), obj.get("value"))
                    {
                        if !name.trim().is_empty() && !val.is_null() {
                            let val_str = match val {
                                Value::String(s) => s.clone(),
                                other => other.to_string(),
                            };
                            parts.push(format!("{}={}", name.trim(), val_str));
                        }
                    }
                }
            }
            Some(parts)
        }
        _ => None,
    }
}

fn parse_netscape_cookies(raw: &str) -> Vec<String> {
    let mut parts = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.trim().is_empty() {
            continue;
        }
        let leading = trimmed.trim_start();
        let entry = if leading.len() >= 10 && leading[..10].eq_ignore_ascii_case("#httponly_") {
            &leading[10..]
        } else if leading.starts_with('#') {
            continue;
        } else {
            leading
        };
        let cols: Vec<&str> = entry.split('\t').collect();
        if cols.len() >= 7 {
            let domain = cols[0].trim();
            let name = cols[5].trim();
            let value = cols[6].trim();
            if !domain.is_empty() && !name.is_empty() {
                parts.push(format!("{name}={value}"));
            }
        }
    }
    parts
}

fn strip_cookie_header_prefix(s: &str) -> &str {
    let lower = s.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("cookie") {
        let after_ws = rest.trim_start();
        if after_ws.starts_with(':') {
            let colon_idx = s.find(':').unwrap();
            return s[colon_idx + 1..].trim_start();
        }
    }
    s
}

fn parse_raw_cookie_lines(raw: &str) -> Vec<String> {
    let mut pairs = Vec::new();
    for line in raw.lines() {
        let stripped = line.trim();
        if stripped.is_empty() || stripped.starts_with('#') {
            continue;
        }
        let candidate = strip_cookie_header_prefix(stripped);
        let segments: Vec<&str> = candidate
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if segments.is_empty() {
            continue;
        }
        let mut line_pairs = Vec::new();
        let mut valid = true;
        for seg in segments {
            let Some((name, val)) = seg.split_once('=') else {
                valid = false;
                break;
            };
            let name = name.trim();
            if name.is_empty() || name.chars().any(char::is_whitespace) {
                valid = false;
                break;
            }
            line_pairs.push(format!("{name}={}", val.trim()));
        }
        if valid && !line_pairs.is_empty() {
            pairs.extend(line_pairs);
        }
    }
    pairs
}

/// Load cookies from versioned `auth.json`, JSON array/dict, Netscape `#HttpOnly_` jar, or raw `Cookie:` header.
pub fn load_cookies(path: &Path) -> Result<String, MusedError> {
    let raw_text = fs::read_to_string(path).map_err(|e| {
        MusedError::Auth(format!(
            "Could not read cookies file {}: {e}",
            path.display()
        ))
    })?;
    let stripped = raw_text.trim();
    if stripped.is_empty() {
        return Err(MusedError::Auth(format!(
            "cookies file is empty: {}",
            path.display()
        )));
    }

    if stripped.starts_with('{') || stripped.starts_with('[') {
        if let Some(parts) = parse_json_cookies(stripped) {
            if parts.is_empty() {
                return Err(MusedError::Auth(format!(
                    "no cookies found in JSON file: {}",
                    path.display()
                )));
            }
            return Ok(parts.join("; "));
        }
    }

    let netscape = parse_netscape_cookies(&raw_text);
    if !netscape.is_empty() {
        return Ok(netscape.join("; "));
    }

    let raw_parts = parse_raw_cookie_lines(&raw_text);
    if !raw_parts.is_empty() {
        return Ok(raw_parts.join("; "));
    }

    Err(MusedError::Auth(format!(
        "could not parse cookies file: {}",
        path.display()
    )))
}

/// Parsed cookie update extracted from HTTP `Set-Cookie` response headers.
#[derive(Debug, Clone, PartialEq)]
pub struct SetCookieUpdate {
    pub name: String,
    pub value: String,
    pub domain: Option<String>,
    pub path: Option<String>,
    pub expires: Option<f64>,
    pub http_only: bool,
    pub secure: bool,
    pub same_site: Option<String>,
    pub max_age_zero: bool,
}

fn is_muse_set_cookie_domain(domain: &str) -> bool {
    let cleaned = domain.trim().trim_start_matches('.').to_ascii_lowercase();
    cleaned.is_empty()
        || cleaned == "muse.ai"
        || cleaned == "metaaivm.com"
        || cleaned.ends_with(".muse.ai")
        || cleaned.ends_with(".metaaivm.com")
}

/// Parse `Set-Cookie` response headers for Muse domains, preferring the latest
/// non-empty value when the server emits deletion stubs (`Max-Age=0`) alongside
/// a rotated replacement cookie of the same name.
pub fn parse_set_cookie_headers(headers: &HeaderMap, now: DateTime<Utc>) -> Vec<SetCookieUpdate> {
    let mut order: Vec<String> = Vec::new();
    let mut best: HashMap<String, SetCookieUpdate> = HashMap::new();

    for raw_hdr in headers.get_all(SET_COOKIE) {
        let Ok(raw) = raw_hdr.to_str() else {
            continue;
        };
        let mut parts = raw.split(';');
        let Some(first) = parts.next() else {
            continue;
        };
        let Some((raw_name, raw_val)) = first.split_once('=') else {
            continue;
        };
        let name = raw_name.trim().to_string();
        if name.is_empty() || name.chars().any(char::is_whitespace) {
            continue;
        }
        let value = raw_val.trim().to_string();

        let mut domain: Option<String> = None;
        let mut path: Option<String> = None;
        let mut max_age: Option<i64> = None;
        let mut expires_hdr: Option<f64> = None;
        let mut http_only = false;
        let mut secure = false;
        let mut same_site: Option<String> = None;

        for attr in parts {
            let trimmed = attr.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some((k, v)) = trimmed.split_once('=') {
                let key = k.trim().to_ascii_lowercase();
                let val = v.trim();
                match key.as_str() {
                    "domain" if !val.is_empty() => domain = Some(val.to_string()),
                    "path" if !val.is_empty() => path = Some(val.to_string()),
                    "max-age" => {
                        if let Ok(secs) = val.parse::<i64>() {
                            max_age = Some(secs);
                        }
                    }
                    "expires" => {
                        if let Ok(dt) = DateTime::parse_from_rfc2822(val) {
                            expires_hdr = Some(dt.timestamp() as f64);
                        }
                    }
                    "samesite" if !val.is_empty() => same_site = Some(val.to_string()),
                    _ => {}
                }
            } else {
                match trimmed.to_ascii_lowercase().as_str() {
                    "httponly" => http_only = true,
                    "secure" => secure = true,
                    _ => {}
                }
            }
        }

        if let Some(ref d) = domain {
            if !is_muse_set_cookie_domain(d) {
                continue;
            }
        }

        let max_age_zero = value.is_empty() || max_age.is_some_and(|s| s <= 0);
        let expires = if max_age_zero {
            None
        } else if let Some(secs) = max_age {
            Some(now.timestamp() as f64 + secs as f64)
        } else {
            expires_hdr.filter(|e| e.is_finite() && *e > 0.0)
        };

        let candidate = SetCookieUpdate {
            name: name.clone(),
            value,
            domain,
            path,
            expires,
            http_only,
            secure,
            same_site,
            max_age_zero,
        };

        match best.entry(name.clone()) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                order.push(name);
                slot.insert(candidate);
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                if !candidate.max_age_zero {
                    // Always prefer a fresh non-empty cookie over an earlier Max-Age=0 deletion
                    // stub, and prefer the latest non-empty rotation if multiple are sent.
                    slot.insert(candidate);
                }
            }
        }
    }

    order
        .into_iter()
        .filter_map(|k| best.remove(&k))
        .filter(|u| !u.max_age_zero && !u.value.is_empty())
        .collect()
}

/// Merge parsed `Set-Cookie` updates into a raw `Cookie:` header string, replacing
/// matching cookie names in place and appending any newly issued cookies.
pub fn merge_cookie_header(existing_header: &str, updates: &[SetCookieUpdate]) -> String {
    if updates.is_empty() {
        return existing_header.to_string();
    }

    let mut update_map: HashMap<&str, &str> = HashMap::new();
    let mut update_order: Vec<&str> = Vec::new();
    for u in updates {
        if u.max_age_zero || u.value.is_empty() {
            continue;
        }
        if !update_map.contains_key(u.name.as_str()) {
            update_order.push(u.name.as_str());
        }
        update_map.insert(u.name.as_str(), u.value.as_str());
    }
    if update_map.is_empty() {
        return existing_header.to_string();
    }

    let mut out: Vec<String> = Vec::new();
    let mut applied: std::collections::HashSet<String> = std::collections::HashSet::new();

    for seg in existing_header.split(';') {
        let part = seg.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((k, _v)) = part.split_once('=') {
            let name = k.trim();
            if let Some(new_val) = update_map.get(name) {
                if applied.insert(name.to_string()) {
                    out.push(format!("{name}={new_val}"));
                }
                // Drop any duplicate older cookies with the same name.
                continue;
            }
        }
        out.push(part.to_string());
    }

    for name in update_order {
        if !applied.contains(name) {
            if let Some(val) = update_map.get(name) {
                out.push(format!("{name}={val}"));
            }
        }
    }

    out.join("; ")
}

/// Format an HTTP auth failure clearly, surfacing Meta/Muse security checkpoints
/// without truncating or mislabeling them as expired cookies.
pub(crate) fn format_auth_http_error(endpoint: &str, status: u16, body: &str) -> String {
    if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(body) {
        let err_type = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let title = obj.get("title").and_then(|v| v.as_str()).unwrap_or("");
        let detail = obj
            .get("detail")
            .or_else(|| obj.get("error"))
            .or_else(|| obj.get("message"))
            .and_then(|v| v.as_str())
            .unwrap_or("");

        if err_type.eq_ignore_ascii_case("checkpointRequired")
            || title.to_ascii_lowercase().contains("checkpoint")
            || detail.to_ascii_lowercase().contains("checkpoint")
        {
            let msg = if !detail.is_empty() {
                detail
            } else if !title.is_empty() {
                title
            } else {
                "Security checkpoint required"
            };
            return format!(
                "{endpoint} -> {status} Checkpoint required: {msg} — open https://muse.ai/ in your browser to complete the security checkpoint, then retry (or run 'mused login')."
            );
        }

        if !detail.is_empty() {
            let suffix = if status == 401 || status == 403 {
                " (cookies expired? run 'mused login')"
            } else {
                ""
            };
            let preview: String = detail.chars().take(300).collect();
            return format!("{endpoint} -> {status} {preview}{suffix}");
        }
    }

    let preview: String = body.chars().take(300).collect();
    if preview.trim().is_empty() {
        format!("{endpoint} -> {status} (cookies expired? re-login)")
    } else {
        format!("{endpoint} -> {status} {preview} (cookies expired? re-login)")
    }
}

fn check_no_redirect(status: u16, endpoint: &str) -> Result<(), MusedError> {
    if (300..400).contains(&status) {
        return Err(MusedError::Auth(format!(
            "{endpoint} -> unexpected redirect (HTTP {status}); refusing to follow it with Muse session cookies (cookies expired? re-login)"
        )));
    }
    Ok(())
}

/// Validate cookies against `POST /api/auth/check` and return the bearer access token.
pub async fn fetch_access_token(
    http: &reqwest::Client,
    cookies: &str,
) -> Result<String, MusedError> {
    fetch_access_token_with_base(http, MUSE_BASE_URL, cookies).await
}

pub async fn fetch_access_token_with_base(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
) -> Result<String, MusedError> {
    let (token, _) = fetch_access_token_with_cookies(http, base_url, cookies).await?;
    Ok(token)
}

/// Validate cookies against `POST /api/auth/check`, returning both the bearer access
/// token and any rotated `Set-Cookie` headers issued by `muse.ai`.
pub async fn fetch_access_token_with_cookies(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
) -> Result<(String, Vec<SetCookieUpdate>), MusedError> {
    let url = format!("{}/api/auth/check", base_url.trim_end_matches('/'));
    let resp = http
        .post(&url)
        .headers(hatch_headers(cookies, None))
        .body(Vec::new())
        .send()
        .await
        .map_err(|e| MusedError::Auth(format!("auth/check request failed: {e}")))?;

    let status = resp.status().as_u16();
    check_no_redirect(status, "auth/check")?;
    let set_cookies = parse_set_cookie_headers(resp.headers(), Utc::now());
    let text = resp.text().await.unwrap_or_default();
    if status != 200 {
        return Err(MusedError::Auth(format_auth_http_error(
            "auth/check",
            status,
            &text,
        )));
    }
    let parsed: Value = serde_json::from_str(&text).map_err(|_| {
        let preview: String = text.chars().take(120).collect();
        MusedError::Auth(format!("auth/check returned unexpected payload: {preview}"))
    })?;
    let token = parsed
        .get("access_token")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MusedError::Auth("auth/check response missing access_token".into()))?;
    Ok((token.to_string(), set_cookies))
}

/// Discover the user's assigned personal VM via `GET /api/session`.
pub async fn fetch_session_info(
    http: &reqwest::Client,
    cookies: &str,
) -> Result<Value, MusedError> {
    fetch_session_info_with_base(http, MUSE_BASE_URL, cookies).await
}

pub async fn fetch_session_info_with_base(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
) -> Result<Value, MusedError> {
    let (info, _) = fetch_session_info_with_cookies(http, base_url, cookies).await?;
    Ok(info)
}

/// Discover the user's assigned personal VM via `GET /api/session`, also returning
/// any `Set-Cookie` headers issued by the server.
pub async fn fetch_session_info_with_cookies(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
) -> Result<(Value, Vec<SetCookieUpdate>), MusedError> {
    let url = format!("{}/api/session", base_url.trim_end_matches('/'));
    let resp = http
        .get(&url)
        .headers(hatch_headers(cookies, None))
        .send()
        .await
        .map_err(|e| MusedError::Auth(format!("api/session request failed: {e}")))?;

    let status = resp.status().as_u16();
    check_no_redirect(status, "api/session")?;
    let set_cookies = parse_set_cookie_headers(resp.headers(), Utc::now());
    let text = resp.text().await.unwrap_or_default();
    if status == 502 {
        return Err(MusedError::VMUnavailable(
            "api/session returned HTTP 502; Muse VM is asleep or restarting".into(),
        ));
    }
    if status != 200 {
        return Err(MusedError::Auth(format_auth_http_error(
            "api/session",
            status,
            &text,
        )));
    }
    let info: Value = serde_json::from_str(&text).map_err(|_| {
        let preview: String = text.chars().take(80).collect();
        MusedError::Auth(format!("api/session returned non-JSON ({preview})"))
    })?;
    let Some(obj) = info.as_object() else {
        return Err(MusedError::Auth(format!(
            "api/session returned unexpected payload ({info})"
        )));
    };
    if obj.get("status").and_then(|v| v.as_str()) == Some("unavailable")
        && obj
            .get("vm_resolution_issue")
            .and_then(|v| v.as_object())
            .and_then(|m| m.get("kind"))
            .and_then(|v| v.as_str())
            == Some("retryable")
    {
        return Err(MusedError::VMUnavailable(
            "Muse VM resolution is temporarily unavailable".into(),
        ));
    }
    if !obj.contains_key("vm_id") {
        return Err(MusedError::gateway_text(
            -1,
            "session response did not include vm_id",
        ));
    }
    Ok((info, set_cookies))
}

/// Exchange a Muse access token for a scoped Noise gateway hatch token.
pub async fn fetch_hatch_token(
    http: &reqwest::Client,
    cookies: &str,
    access_token: &str,
    vm_id: &str,
) -> Result<String, MusedError> {
    fetch_hatch_token_with_base(http, MUSE_BASE_URL, cookies, access_token, vm_id).await
}

pub async fn fetch_hatch_token_with_base(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
    access_token: &str,
    vm_id: &str,
) -> Result<String, MusedError> {
    let (token, _) =
        fetch_hatch_token_with_cookies(http, base_url, cookies, access_token, vm_id).await?;
    Ok(token)
}

/// Exchange a Muse access token for a scoped Noise gateway hatch token, also returning
/// any `Set-Cookie` headers issued by the server.
pub async fn fetch_hatch_token_with_cookies(
    http: &reqwest::Client,
    base_url: &str,
    cookies: &str,
    access_token: &str,
    vm_id: &str,
) -> Result<(String, Vec<SetCookieUpdate>), MusedError> {
    let url = format!("{}/api/hatch/token", base_url.trim_end_matches('/'));
    let body = serde_json::json!({
        "vmAddress": format!("wss://{vm_id}.metaaivm.com/"),
        "vmName": vm_id,
    });
    let resp = http
        .post(&url)
        .headers(hatch_headers(cookies, Some(access_token)))
        .json(&body)
        .send()
        .await
        .map_err(|e| MusedError::Auth(format!("hatch/token request failed: {e}")))?;

    let status = resp.status().as_u16();
    check_no_redirect(status, "hatch/token")?;
    let set_cookies = parse_set_cookie_headers(resp.headers(), Utc::now());
    let text = resp.text().await.unwrap_or_default();
    if status != 200 {
        return Err(MusedError::Auth(format_auth_http_error(
            "hatch/token",
            status,
            &text,
        )));
    }
    let parsed: Value = serde_json::from_str(&text).map_err(|_| {
        let preview: String = text.chars().take(160).collect();
        MusedError::Auth(format!(
            "hatch/token returned unexpected payload: {preview}"
        ))
    })?;
    let token = parsed
        .get("token")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MusedError::Auth("hatch/token response missing token".into()))?;
    Ok((token.to_string(), set_cookies))
}

#[derive(Debug)]
enum StreamItem {
    Frame(ServiceFrame),
    Closed(String),
}

struct WriterCommand {
    service_id: i32,
    frame_bytes: Vec<u8>,
}

/// Writer batch caps: drain only commands already queued (never wait, so a
/// lone RPC gains no latency), feed them in strict FIFO order, then flush
/// once. Caps bound how much one flush can queue ahead of later frames;
/// there is no ping/reset priority lane, so stream/reset/close ordering is
/// exactly the enqueue order.
const WRITER_BATCH_MAX_COMMANDS: usize = 64;
const WRITER_BATCH_MAX_FED_BYTES: usize = 256 * 1024;

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

fn varint_len(mut value: u64) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}

fn put_tag(out: &mut Vec<u8>, field: u32, wire_type: u32) {
    put_varint(out, u64::from((field << 3) | wire_type));
}

fn put_len_field(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    put_tag(out, field, 2);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn len_field_len(field: u32, len: usize) -> usize {
    varint_len(u64::from((field << 3) | 2)) + varint_len(len as u64) + len
}

fn stream_id_len(stream_id: i64) -> usize {
    if stream_id == 0 {
        0
    } else {
        1 + varint_len(stream_id as u64)
    }
}

fn put_stream_id(out: &mut Vec<u8>, stream_id: i64) {
    if stream_id != 0 {
        put_tag(out, 1, 0);
        put_varint(out, stream_id as u64);
    }
}

/// Manual `ServiceRequest` header (service + payload length); the payload
/// bytes themselves follow separately, so the writer never copies the
/// frame into an outer buffer. Byte-identical to prost: proto3 omits a
/// zero service and an empty payload.
fn encode_service_request_header(service_id: i32, frame_len: usize, out: &mut Vec<u8>) {
    out.clear();
    if service_id != 0 {
        put_tag(out, 1, 0);
        put_varint(out, service_id as i64 as u64);
    }
    if frame_len > 0 {
        put_tag(out, 2, 2);
        put_varint(out, frame_len as u64);
    }
}

/// Manual `NoiseTransportFrame` header written into the reused plaintext
/// buffer; the chunk payload is appended after it. All four fields are
/// proto3-optional and the writer always set them, so all four are always
/// encoded, including zero/empty values.
fn encode_noise_transport_frame_header(
    chunk_id: i64,
    chunk_index: u32,
    total_chunks: u32,
    payload_len: usize,
    out: &mut Vec<u8>,
) {
    out.clear();
    put_tag(out, 1, 0);
    put_varint(out, chunk_id as u64);
    put_tag(out, 2, 0);
    put_varint(out, u64::from(chunk_index));
    put_tag(out, 3, 0);
    put_varint(out, u64::from(total_chunks));
    put_tag(out, 4, 2);
    put_varint(out, payload_len as u64);
}

/// Append `outer[start..start + len]` where the logical outer payload is
/// `header` followed by `frame`, without materializing the concatenation.
fn append_outer_slice(out: &mut Vec<u8>, header: &[u8], frame: &[u8], start: usize, len: usize) {
    let end = start + len;
    if start < header.len() {
        out.extend_from_slice(&header[start..end.min(header.len())]);
    }
    if end > header.len() {
        let frame_start = start.saturating_sub(header.len());
        out.extend_from_slice(&frame[frame_start..end - header.len()]);
    }
}

/// Manual `ServiceFrame{request: ApplicationRequest}` encoding into one
/// presized buffer; the body is copied exactly once from the caller slice.
/// Byte-identical to prost (proto3 omits empty body / false end_body).
fn encode_request_frame(
    stream_id: i64,
    verb: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    end_body: bool,
) -> Vec<u8> {
    let header_len =
        |key: &str, value: &str| len_field_len(1, key.len()) + len_field_len(2, value.len());
    let mut inner_len = len_field_len(1, verb.len()) + len_field_len(2, path.len());
    for (key, value) in headers {
        inner_len += len_field_len(3, header_len(key, value));
    }
    if !body.is_empty() {
        inner_len += len_field_len(4, body.len());
    }
    if end_body {
        inner_len += 2;
    }
    let mut out = Vec::with_capacity(stream_id_len(stream_id) + len_field_len(2, inner_len));
    put_stream_id(&mut out, stream_id);
    put_tag(&mut out, 2, 2);
    put_varint(&mut out, inner_len as u64);
    put_len_field(&mut out, 1, verb.as_bytes());
    put_len_field(&mut out, 2, path.as_bytes());
    for (key, value) in headers {
        put_tag(&mut out, 3, 2);
        put_varint(&mut out, header_len(key, value) as u64);
        put_len_field(&mut out, 1, key.as_bytes());
        put_len_field(&mut out, 2, value.as_bytes());
    }
    if !body.is_empty() {
        put_len_field(&mut out, 4, body);
    }
    if end_body {
        put_tag(&mut out, 5, 0);
        put_varint(&mut out, 1);
    }
    debug_assert_eq!(out.len(), out.capacity());
    out
}

/// Manual `ServiceFrame{body_chunk: BodyChunk}` encoding, presized.
fn encode_body_chunk_frame(stream_id: i64, data: &[u8], end_body: bool) -> Vec<u8> {
    let mut inner_len = 0;
    if !data.is_empty() {
        inner_len += len_field_len(1, data.len());
    }
    if end_body {
        inner_len += 2;
    }
    let mut out = Vec::with_capacity(stream_id_len(stream_id) + len_field_len(4, inner_len));
    put_stream_id(&mut out, stream_id);
    put_tag(&mut out, 4, 2);
    put_varint(&mut out, inner_len as u64);
    if !data.is_empty() {
        put_len_field(&mut out, 1, data);
    }
    if end_body {
        put_tag(&mut out, 2, 0);
        put_varint(&mut out, 1);
    }
    debug_assert_eq!(out.len(), out.capacity());
    out
}

/// Manual `ServiceFrame{reset: Reset}` encoding, presized.
fn encode_reset_frame(stream_id: i64, code: i32, reason: &str) -> Vec<u8> {
    let mut inner_len = 0;
    if code != 0 {
        inner_len += 1 + varint_len(code as i64 as u64);
    }
    if !reason.is_empty() {
        inner_len += len_field_len(2, reason.len());
    }
    let mut out = Vec::with_capacity(stream_id_len(stream_id) + len_field_len(5, inner_len));
    put_stream_id(&mut out, stream_id);
    put_tag(&mut out, 5, 2);
    put_varint(&mut out, inner_len as u64);
    if code != 0 {
        put_tag(&mut out, 1, 0);
        put_varint(&mut out, code as i64 as u64);
    }
    if !reason.is_empty() {
        put_len_field(&mut out, 2, reason.as_bytes());
    }
    debug_assert_eq!(out.len(), out.capacity());
    out
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut value: u64 = 0;
    for i in 0..10 {
        let byte = *buf.get(*pos)?;
        *pos += 1;
        if i == 9 {
            // Only bit 63 may be set; anything wider is left to prost.
            if byte > 1 {
                return None;
            }
            value |= u64::from(byte) << 63;
            return Some(value);
        }
        value |= u64::from(byte & 0x7f) << (7 * i);
        if byte < 0x80 {
            return Some(value);
        }
    }
    None
}

fn read_len_slice<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let len = usize::try_from(read_varint(buf, pos)?).ok()?;
    let end = pos.checked_add(len)?;
    let slice = buf.get(*pos..end)?;
    *pos = end;
    Some(slice)
}

struct ParsedNoiseFrame<'a> {
    chunk_id: i64,
    chunk_index: u32,
    total_chunks: u32,
    payload: &'a [u8],
}

/// Borrowed-slice `NoiseTransportFrame` parse: no payload copy. Returns
/// `None` for anything not proven equivalent to prost (unknown fields,
/// groups, wrong wire types, malformed/overflowing varints, chunk counts
/// above u32), and the caller falls back to the prost decode, preserving
/// its exact errors. Duplicate singular fields keep the last value and
/// absent fields take the same defaults the prost path used.
fn parse_noise_transport_frame(buf: &[u8]) -> Option<ParsedNoiseFrame<'_>> {
    let mut parsed = ParsedNoiseFrame {
        chunk_id: 0,
        chunk_index: 0,
        total_chunks: 1,
        payload: &[],
    };
    let mut pos = 0;
    while pos < buf.len() {
        let tag = read_varint(buf, &mut pos)?;
        match (tag >> 3, tag & 7) {
            (1, 0) => parsed.chunk_id = read_varint(buf, &mut pos)? as i64,
            (2, 0) => {
                parsed.chunk_index = u32::try_from(read_varint(buf, &mut pos)?).ok()?;
            }
            (3, 0) => {
                parsed.total_chunks = u32::try_from(read_varint(buf, &mut pos)?).ok()?;
            }
            (4, 2) => parsed.payload = read_len_slice(buf, &mut pos)?,
            _ => return None,
        }
    }
    Some(parsed)
}

/// Borrowed-slice `ServiceResponse` payload; `None` falls back to prost.
fn parse_service_response_payload(buf: &[u8]) -> Option<&[u8]> {
    let mut payload: &[u8] = &[];
    let mut pos = 0;
    while pos < buf.len() {
        let tag = read_varint(buf, &mut pos)?;
        match (tag >> 3, tag & 7) {
            (1, 2) => payload = read_len_slice(buf, &mut pos)?,
            _ => return None,
        }
    }
    Some(payload)
}

fn decode_service_frame(outer: &[u8]) -> Result<ServiceFrame, String> {
    if let Some(payload) = parse_service_response_payload(outer) {
        return ServiceFrame::decode(payload)
            .map_err(|e| format!("ServiceFrame decode failed: {e}"));
    }
    let sr = ServiceResponse::decode(outer)
        .map_err(|e| format!("ServiceResponse decode failed: {e}"))?;
    ServiceFrame::decode(sr.payload.as_slice())
        .map_err(|e| format!("ServiceFrame decode failed: {e}"))
}

/// Caps for [`RxChunks`]; production uses the `MAX_RX_*` constants,
/// tests inject small limits.
#[derive(Debug, Clone, Copy)]
struct RxLimits {
    max_total_chunks: u32,
    max_assembly_bytes: usize,
    max_assemblies: usize,
    max_buffered_bytes: usize,
    ttl: Duration,
}

impl Default for RxLimits {
    fn default() -> Self {
        Self {
            max_total_chunks: MAX_RX_TOTAL_CHUNKS,
            max_assembly_bytes: MAX_RX_ASSEMBLY_BYTES,
            max_assemblies: MAX_RX_ASSEMBLIES,
            max_buffered_bytes: MAX_RX_BUFFERED_BYTES,
            ttl: RX_ASSEMBLY_TTL,
        }
    }
}

/// One incomplete multi-chunk message. Chunks arriving in order append
/// straight into `buf` (presized from the first chunk), so the normal
/// ordered path copies each part once and allocates no per-part
/// buffer; only out-of-order parts wait in `pending`.
struct RxAssembly {
    total: u32,
    next: u32,
    buf: Vec<u8>,
    pending: HashMap<u32, Vec<u8>>,
    pending_bytes: usize,
    updated: Instant,
}

impl RxAssembly {
    fn reserved(&self) -> usize {
        self.buf.capacity().saturating_add(self.pending_bytes)
    }

    fn append(&mut self, part: &[u8]) {
        let needed = self.buf.len() + part.len();
        if needed > self.buf.capacity() {
            self.buf.reserve_exact(needed - self.buf.len());
        }
        self.buf.extend_from_slice(part);
        self.next += 1;
    }
}

/// Incomplete multi-chunk assemblies keyed by `chunk_id`, with caps on
/// chunk count, per-assembly bytes, assembly count, and total reserved
/// bytes, plus idle expiry. A chunk that would break a cap drops its
/// assembly (or is itself dropped when no assembly exists yet) instead
/// of failing the gateway: other streams keep flowing and the affected
/// stream times out on its own. Invalid indices and totals above the
/// cap are dropped; a `total` that disagrees with the existing
/// assembly replaces it (chunk-id reuse after an abandoned assembly);
/// duplicates are ignored, first copy wins.
struct RxChunks {
    map: HashMap<i64, RxAssembly>,
    buffered_bytes: usize,
    limits: RxLimits,
    last_prune: Option<Instant>,
}

impl RxChunks {
    fn new() -> Self {
        Self::with_limits(RxLimits::default())
    }

    fn with_limits(limits: RxLimits) -> Self {
        Self {
            map: HashMap::new(),
            buffered_bytes: 0,
            limits,
            last_prune: None,
        }
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    fn remove(&mut self, chunk_id: i64) -> Option<RxAssembly> {
        let assembly = self.map.remove(&chunk_id)?;
        self.buffered_bytes = self.buffered_bytes.saturating_sub(assembly.reserved());
        Some(assembly)
    }

    /// Drop assemblies idle for at least the TTL, releasing their
    /// reserved bytes. Called on the reader's timeout tick and, at
    /// most once per `RX_PRUNE_INTERVAL`, from `reassemble`.
    fn prune_expired(&mut self, now: Instant) {
        let ttl = self.limits.ttl;
        let mut released = 0usize;
        self.map.retain(|_, assembly| {
            let keep = now.duration_since(assembly.updated) < ttl;
            if !keep {
                released = released.saturating_add(assembly.reserved());
            }
            keep
        });
        self.buffered_bytes = self.buffered_bytes.saturating_sub(released);
        self.last_prune = Some(now);
    }

    /// Feed one chunk; returns the combined outer payload once every
    /// chunk `0..total` has arrived in order, else `None`.
    fn reassemble(
        &mut self,
        now: Instant,
        chunk_id: i64,
        total: u32,
        chunk_index: u32,
        part: &[u8],
    ) -> Option<Vec<u8>> {
        if self
            .last_prune
            .is_none_or(|last| now.duration_since(last) >= RX_PRUNE_INTERVAL)
        {
            self.prune_expired(now);
        }
        if total > self.limits.max_total_chunks || chunk_index >= total {
            return None;
        }
        if self
            .map
            .get(&chunk_id)
            .is_some_and(|assembly| assembly.total != total)
        {
            self.remove(chunk_id);
        }
        if !self.map.contains_key(&chunk_id) {
            if self.map.len() >= self.limits.max_assemblies {
                return None;
            }
            // Presize from the first part: a non-last part is a full
            // chunk, so `total * part.len()` estimates the combined
            // size; a last part arriving first is short, so estimate
            // with the full chunk size instead. Reserved capacity
            // counts toward the buffered cap, so one chunk cannot
            // force an unaccounted large reservation.
            let estimate = if chunk_index + 1 < total {
                (total as usize).saturating_mul(part.len())
            } else {
                (total as usize).saturating_mul(NOISE_CHUNK_SIZE)
            }
            .min(self.limits.max_assembly_bytes.max(part.len()));
            if self.buffered_bytes.saturating_add(estimate) > self.limits.max_buffered_bytes {
                return None;
            }
            let assembly = RxAssembly {
                total,
                next: 0,
                buf: Vec::with_capacity(estimate),
                pending: HashMap::new(),
                pending_bytes: 0,
                updated: now,
            };
            self.buffered_bytes = self.buffered_bytes.saturating_add(assembly.reserved());
            self.map.insert(chunk_id, assembly);
        }
        let reserved_before = self.map.get(&chunk_id).map(RxAssembly::reserved)?;
        let mut drop_assembly = false;
        let mut completed = false;
        {
            let assembly = self.map.get_mut(&chunk_id)?;
            let projected = assembly
                .buf
                .len()
                .saturating_add(assembly.pending_bytes)
                .saturating_add(part.len());
            if projected > self.limits.max_assembly_bytes {
                drop_assembly = true;
            } else if chunk_index < assembly.next || assembly.pending.contains_key(&chunk_index) {
                // Duplicate: already appended or already waiting.
                return None;
            } else if chunk_index == assembly.next {
                assembly.append(part);
                while let Some(waiting) = assembly.pending.remove(&assembly.next) {
                    assembly.pending_bytes =
                        assembly.pending_bytes.saturating_sub(waiting.capacity());
                    assembly.append(&waiting);
                }
                assembly.updated = now;
                completed = assembly.next == assembly.total;
            } else {
                let owned = part.to_vec();
                assembly.pending_bytes = assembly.pending_bytes.saturating_add(owned.capacity());
                assembly.pending.insert(chunk_index, owned);
                assembly.updated = now;
            }
        }
        let reserved_after = self.map.get(&chunk_id).map(RxAssembly::reserved)?;
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_sub(reserved_before)
            .saturating_add(reserved_after);
        if drop_assembly || self.buffered_bytes > self.limits.max_buffered_bytes {
            self.remove(chunk_id);
            return None;
        }
        if completed {
            let assembly = self.remove(chunk_id)?;
            debug_assert!(assembly.pending.is_empty());
            return Some(assembly.buf);
        }
        None
    }
}

/// Decode one decrypted Noise plaintext into a `ServiceFrame`, or `None`
/// while a multi-chunk message is incomplete (or its chunk was dropped
/// by the reassembly caps). Single-chunk messages parse both wrapper
/// headers as borrowed slices, so the only payload copy left is prost
/// decoding the inner frame itself.
fn decode_incoming(
    plaintext: &[u8],
    rx_chunks: &mut RxChunks,
    now: Instant,
) -> Result<Option<ServiceFrame>, String> {
    if let Some(parsed) = parse_noise_transport_frame(plaintext) {
        if parsed.total_chunks <= 1 {
            return decode_service_frame(parsed.payload).map(Some);
        }
        let Some(combined) = rx_chunks.reassemble(
            now,
            parsed.chunk_id,
            parsed.total_chunks,
            parsed.chunk_index,
            parsed.payload,
        ) else {
            return Ok(None);
        };
        return decode_service_frame(&combined).map(Some);
    }
    let ntf = NoiseTransportFrame::decode(plaintext)
        .map_err(|e| format!("NoiseTransportFrame decode failed: {e}"))?;
    let total = ntf.total_chunks.unwrap_or(1).max(1);
    let chunk_id = ntf.chunk_id.unwrap_or(0);
    let chunk_index = ntf.chunk_index.unwrap_or(0);
    let part_payload = ntf.payload.unwrap_or_default();
    if total <= 1 {
        return decode_service_frame(&part_payload).map(Some);
    }
    let Some(combined) = rx_chunks.reassemble(now, chunk_id, total, chunk_index, &part_payload)
    else {
        return Ok(None);
    };
    decode_service_frame(&combined).map(Some)
}

/// Gateway writer task: strict FIFO, one flush per drained batch.
///
/// Awaits the first command, then drains only commands already queued
/// (`try_recv`, never a timer) up to the batch caps, `feed`s every
/// encrypted Noise chunk, and `flush`es once. Frame bytes are chunked
/// over the logical `ServiceRequest` header + frame concatenation into a
/// reused plaintext buffer, and ciphertext is encrypted directly into
/// the exact-sized `BytesMut` tungstenite queues, so per chunk the only
/// allocation is that ciphertext buffer and there is no copy. `closed` is checked before each
/// command: a command seen after close is never fed, while bytes already
/// fed in the batch are flushed before the sink closes, matching the old
/// per-frame send ordering. Encrypt/lock failure is terminal after
/// flushing what was fed; feed/flush failure is terminal immediately.
async fn run_writer<S>(
    mut sink: S,
    mut rx: mpsc::UnboundedReceiver<WriterCommand>,
    noise: Arc<StdMutex<snow::TransportState>>,
    closed: Arc<AtomicBool>,
) where
    S: Sink<WsMessage> + Unpin,
{
    let mut plain: Vec<u8> = Vec::with_capacity(NOISE_CHUNK_SIZE + 64);
    let mut header: Vec<u8> = Vec::with_capacity(32);
    'outer: while let Some(first) = rx.recv().await {
        let mut cmd = first;
        let mut commands = 0usize;
        let mut fed_bytes = 0usize;
        let mut terminal = false;
        let mut transport_failed = false;
        let mut stop = false;
        loop {
            if closed.load(Ordering::SeqCst) {
                stop = true;
                break;
            }
            commands += 1;
            encode_service_request_header(cmd.service_id, cmd.frame_bytes.len(), &mut header);
            let outer_len = header.len() + cmd.frame_bytes.len();
            let total_chunks = if outer_len == 0 {
                1
            } else {
                outer_len.div_ceil(NOISE_CHUNK_SIZE)
            } as u32;
            let mut id_bytes = [0u8; 8];
            rand::thread_rng().fill_bytes(&mut id_bytes);
            let chunk_id = i64::from_le_bytes(id_bytes);
            for idx in 0..total_chunks {
                let start = idx as usize * NOISE_CHUNK_SIZE;
                let len = NOISE_CHUNK_SIZE.min(outer_len.saturating_sub(start));
                encode_noise_transport_frame_header(chunk_id, idx, total_chunks, len, &mut plain);
                append_outer_slice(&mut plain, &header, &cmd.frame_bytes, start, len);
                let encrypted = {
                    let Ok(mut state) = noise.lock() else {
                        terminal = true;
                        break;
                    };
                    match encrypt_into_bytes_mut(plain.len() + NOISE_TAG_LEN, |out| {
                        state.write_message(&plain, out)
                    }) {
                        Ok(encrypted) => encrypted,
                        Err(_) => {
                            terminal = true;
                            break;
                        }
                    }
                };
                fed_bytes += encrypted.len();
                if sink.feed(WsMessage::Binary(encrypted)).await.is_err() {
                    transport_failed = true;
                    break;
                }
            }
            if terminal || transport_failed {
                break;
            }
            if commands >= WRITER_BATCH_MAX_COMMANDS || fed_bytes >= WRITER_BATCH_MAX_FED_BYTES {
                break;
            }
            match rx.try_recv() {
                Ok(next) => cmd = next,
                Err(_) => break,
            }
        }
        if !transport_failed && fed_bytes > 0 && sink.flush().await.is_err() {
            transport_failed = true;
        }
        if terminal || transport_failed || stop {
            break 'outer;
        }
    }
    let _ = sink.close().await;
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Returns true when `err` indicates a dropped/stale gateway transport that is safe to
/// recover by closing the cached gateway, reconnecting, and retrying the transfer once.
pub fn is_retryable_transport_error(err: &MusedError) -> bool {
    let MusedError::Gateway { status, payload } = err else {
        return false;
    };
    if *status != -1 {
        return false;
    }
    let lower = payload.to_string().to_ascii_lowercase();
    [
        "keepalive ping timed out",
        "websocket closed",
        "websocket error",
        "writer closed",
        "stream reset",
        "gateway is closed",
        "gateway disconnected",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

/// Returns true when the gateway answered but the Muse service behind it is down, as happens for
/// some seconds whenever the VM restarts that service.
pub fn is_service_unavailable(err: &MusedError) -> bool {
    matches!(
        err,
        MusedError::Gateway {
            status: 502 | 503,
            ..
        }
    )
}

struct GatewayInner {
    vm_id: String,
    auth_state: Option<ConnectAuthState>,
    next_stream_id: AtomicI64,
    alive: AtomicBool,
    closed: Arc<AtomicBool>,
    last_rx_epoch_ms: AtomicU64,
    reader_error: StdMutex<Option<String>>,
    streams: StdMutex<HashMap<i64, mpsc::UnboundedSender<StreamItem>>>,
    writer_tx: mpsc::UnboundedSender<WriterCommand>,
}

impl GatewayInner {
    fn unregister_stream(&self, sid: i64) {
        if let Ok(mut guard) = self.streams.lock() {
            guard.remove(&sid);
        }
    }

    fn reset_stream(&self, stream_id: i64, service_id: i32, code: i32, reason: &str) {
        self.unregister_stream(stream_id);
        if self.closed.load(Ordering::SeqCst) || !self.alive.load(Ordering::SeqCst) {
            return;
        }
        let _ = self.writer_tx.send(WriterCommand {
            service_id,
            frame_bytes: encode_reset_frame(stream_id, code, reason),
        });
    }

    fn open_stream_channel(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&[u8]>,
        query: Option<&[(String, String)]>,
    ) -> Result<(i64, mpsc::UnboundedReceiver<StreamItem>, i32), MusedError> {
        self.open_stream_channel_with_end_body(method, path_params, body, query, true)
    }

    fn open_stream_channel_with_end_body(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&[u8]>,
        query: Option<&[(String, String)]>,
        end_body: bool,
    ) -> Result<(i64, mpsc::UnboundedReceiver<StreamItem>, i32), MusedError> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(MusedError::gateway_text(-1, "Muse gateway is closed"));
        }
        if !self.alive.load(Ordering::SeqCst) {
            let err = self
                .reader_error
                .lock()
                .ok()
                .and_then(|g| g.clone())
                .unwrap_or_else(|| "disconnected".to_string());
            return Err(MusedError::gateway_text(
                -1,
                format!("Muse gateway disconnected: {err}"),
            ));
        }

        let route = routes()
            .get(method)
            .ok_or_else(|| MusedError::Validation(format!("Unknown Muse route: {method}")))?;

        let mut path = route.path.clone();
        if let Some(params) = path_params {
            for (k, v) in params {
                let encoded =
                    url::form_urlencoded::byte_serialize(v.as_bytes()).collect::<String>();
                path = path.replace(&format!("{{{k}}}"), &encoded);
            }
        }
        if let Some(q) = query {
            if !q.is_empty() {
                let mut ser = url::form_urlencoded::Serializer::new(String::new());
                for (k, v) in q {
                    ser.append_pair(k, v);
                }
                let qs = ser.finish();
                if !qs.is_empty() {
                    path.push(if path.contains('?') { '&' } else { '?' });
                    path.push_str(&qs);
                }
            }
        }

        let raw_body = body.unwrap_or(&[]);
        let mut uuid_buf = [0u8; 36];
        let request_id = Uuid::new_v4().hyphenated().encode_lower(&mut uuid_buf);
        let mut headers: Vec<(&str, &str)> = vec![("x-request-id", request_id)];
        if !raw_body.is_empty() {
            headers.push(("content-type", "application/json"));
        }
        let service_id = service_id_for(route.service.as_deref());
        let (tx, rx) = mpsc::unbounded_channel();
        let sid = self.next_stream_id.fetch_add(1, Ordering::SeqCst);
        let frame_bytes =
            encode_request_frame(sid, &route.http, &path, &headers, raw_body, end_body);
        {
            let mut guard = self
                .streams
                .lock()
                .map_err(|_| MusedError::gateway_text(-1, "stream table lock poisoned"))?;
            guard.insert(sid, tx);
        }

        if self
            .writer_tx
            .send(WriterCommand {
                service_id,
                frame_bytes,
            })
            .is_err()
        {
            self.unregister_stream(sid);
            return Err(MusedError::gateway_text(-1, "Muse gateway writer closed"));
        }

        Ok((sid, rx, service_id))
    }

    fn send_keepalive_ping(&self) {
        if let Ok((sid, _rx, _svc)) =
            self.open_stream_channel("connection.ping", None, Some(b"{}"), None)
        {
            self.unregister_stream(sid);
        }
    }
}

/// Result of reading one record from a live [`Subscription`].
#[derive(Debug, Clone, PartialEq)]
pub enum SubscriptionNext<T> {
    Item(T),
    Timeout,
    Eof,
}

/// Incremental NDJSON line splitter for one subscription stream.
///
/// Complete lines are queued in `pending` without their trailing `\n`;
/// a trailing `\r` is retained, matching the previous behavior. Lines
/// containing only ASCII whitespace are skipped. Bytes after the last
/// newline stay as tail parts and are delivered unchanged on EOF by
/// `drain_tail_if_any` when they contain non-whitespace.
///
/// Owned chunks move in as `Bytes` and lines inside a chunk split out
/// as refcounted slices with no payload copy; a line spanning chunks
/// is assembled exactly once. (Splitting from a growing `BytesMut`
/// would promote it to shared, making the next reserve copy the whole
/// remainder -- quadratic on long lines.) A split line keeps its chunk
/// allocation alive until consumed, which is the right trade here
/// because lines are consumed promptly and in order.
struct NdjsonBuffer {
    parts: Vec<Bytes>,
    parts_len: usize,
    pending: VecDeque<Bytes>,
}

impl NdjsonBuffer {
    fn new(initial: Vec<u8>) -> Self {
        let mut lines = Self {
            parts: Vec::new(),
            parts_len: 0,
            pending: VecDeque::new(),
        };
        lines.push_chunk(initial);
        lines
    }

    fn push_chunk(&mut self, chunk: Vec<u8>) {
        if chunk.is_empty() {
            return;
        }
        let mut chunk = Bytes::from(chunk);
        while let Some(newline) = memchr::memchr(b'\n', &chunk) {
            let part = chunk.split_to(newline);
            chunk.advance(1); // the newline itself
            if self.parts.is_empty() {
                if part.iter().any(|b| !b.is_ascii_whitespace()) {
                    self.pending.push_back(part);
                }
            } else {
                let has_content = part.iter().any(|b| !b.is_ascii_whitespace())
                    || self
                        .parts
                        .iter()
                        .any(|p| p.iter().any(|b| !b.is_ascii_whitespace()));
                let line = self.assemble(part);
                if has_content {
                    self.pending.push_back(line);
                }
            }
        }
        if !chunk.is_empty() {
            self.parts_len += chunk.len();
            self.parts.push(chunk);
        }
    }

    fn assemble(&mut self, last: Bytes) -> Bytes {
        let mut line = Vec::with_capacity(self.parts_len + last.len());
        for part in self.parts.drain(..) {
            line.extend_from_slice(&part);
        }
        line.extend_from_slice(&last);
        self.parts_len = 0;
        Bytes::from(line)
    }

    fn drain_tail_if_any(&mut self) -> Option<Bytes> {
        if self.parts.is_empty() {
            return None;
        }
        let has_content = self
            .parts
            .iter()
            .any(|p| p.iter().any(|b| !b.is_ascii_whitespace()));
        let tail = self.assemble(Bytes::new());
        has_content.then_some(tail)
    }

    #[cfg(test)]
    fn tail(&self) -> Vec<u8> {
        let mut tail = Vec::with_capacity(self.parts_len);
        for part in &self.parts {
            tail.extend_from_slice(part);
        }
        tail
    }
}

/// Live NDJSON event stream over a multiplexed [`Gateway`] stream.
pub struct Subscription {
    inner: Arc<GatewayInner>,
    pub stream_id: i64,
    service_id: i32,
    rx: mpsc::UnboundedReceiver<StreamItem>,
    lines: NdjsonBuffer,
    ended: bool,
    closed: bool,
}

impl Subscription {
    fn new(
        inner: Arc<GatewayInner>,
        stream_id: i64,
        service_id: i32,
        rx: mpsc::UnboundedReceiver<StreamItem>,
        initial_buf: Vec<u8>,
        ended: bool,
    ) -> Self {
        Self {
            inner,
            stream_id,
            service_id,
            rx,
            lines: NdjsonBuffer::new(initial_buf),
            ended,
            closed: false,
        }
    }

    /// Return the next raw NDJSON line bytes, `Timeout`, or `Eof`.
    pub async fn next_raw(
        &mut self,
        timeout: Duration,
    ) -> Result<SubscriptionNext<Bytes>, MusedError> {
        if let Some(line) = self.lines.pending.pop_front() {
            return Ok(SubscriptionNext::Item(line));
        }
        if self.ended || self.closed {
            return Ok(match self.lines.drain_tail_if_any() {
                Some(tail) => SubscriptionNext::Item(tail),
                None => SubscriptionNext::Eof,
            });
        }

        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(line) = self.lines.pending.pop_front() {
                return Ok(SubscriptionNext::Item(line));
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(SubscriptionNext::Timeout);
            }
            let remaining = deadline - now;
            match tokio::time::timeout(remaining, self.rx.recv()).await {
                Err(_) => return Ok(SubscriptionNext::Timeout),
                Ok(None) => {
                    self.ended = true;
                    return Ok(match self.lines.drain_tail_if_any() {
                        Some(tail) => SubscriptionNext::Item(tail),
                        None => SubscriptionNext::Eof,
                    });
                }
                Ok(Some(StreamItem::Closed(msg))) => {
                    self.ended = true;
                    if self.closed {
                        return Ok(SubscriptionNext::Eof);
                    }
                    return Err(MusedError::gateway_text(-1, msg));
                }
                Ok(Some(StreamItem::Frame(sf))) => match sf.kind {
                    Some(service_frame::Kind::BodyChunk(chunk)) => {
                        self.lines.push_chunk(chunk.data);
                        if chunk.end_body {
                            self.ended = true;
                        }
                        if let Some(line) = self.lines.pending.pop_front() {
                            return Ok(SubscriptionNext::Item(line));
                        }
                        if self.ended {
                            return Ok(match self.lines.drain_tail_if_any() {
                                Some(tail) => SubscriptionNext::Item(tail),
                                None => SubscriptionNext::Eof,
                            });
                        }
                    }
                    Some(service_frame::Kind::Reset(_)) => {
                        self.ended = true;
                        return Ok(match self.lines.drain_tail_if_any() {
                            Some(tail) => SubscriptionNext::Item(tail),
                            None => SubscriptionNext::Eof,
                        });
                    }
                    _ => {}
                },
            }
        }
    }

    /// Return the next decoded JSON event, `Timeout`, or `Eof`.
    pub async fn next_json(
        &mut self,
        timeout: Duration,
    ) -> Result<SubscriptionNext<Value>, MusedError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.next_raw(remaining).await? {
                SubscriptionNext::Timeout => return Ok(SubscriptionNext::Timeout),
                SubscriptionNext::Eof => return Ok(SubscriptionNext::Eof),
                SubscriptionNext::Item(raw) => {
                    if let Ok(val) = serde_json::from_slice::<Value>(&raw) {
                        return Ok(SubscriptionNext::Item(val));
                    }
                }
            }
        }
    }

    /// Close the subscription and send a polite `Reset` frame to the Muse gateway.
    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.ended = true;
        self.inner
            .reset_stream(self.stream_id, self.service_id, 0, "client_unsubscribed");
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.close();
    }
}

/// Full-duplex raw binary stream over a multiplexed [`Gateway`] Noise-XX channel
/// (used for `browser_stream.attach` websockify/RFB bridging).
pub struct DuplexStream {
    inner: Arc<GatewayInner>,
    pub stream_id: i64,
    service_id: i32,
    rx: mpsc::UnboundedReceiver<StreamItem>,
    initial_chunks: VecDeque<Vec<u8>>,
    ended: bool,
    closed: Arc<AtomicBool>,
}

/// Read half of a split [`DuplexStream`].
pub struct DuplexReader {
    inner: Arc<GatewayInner>,
    stream_id: i64,
    rx: mpsc::UnboundedReceiver<StreamItem>,
    initial_chunks: VecDeque<Vec<u8>>,
    ended: bool,
    closed: Arc<AtomicBool>,
}

/// Write half of a split [`DuplexStream`].
#[derive(Clone)]
pub struct DuplexWriter {
    inner: Arc<GatewayInner>,
    stream_id: i64,
    service_id: i32,
    closed: Arc<AtomicBool>,
}

impl DuplexWriter {
    /// Send a raw binary payload chunk to the remote Muse VM stream.
    pub fn send(&self, data: Vec<u8>) -> Result<(), MusedError> {
        if self.closed.load(Ordering::SeqCst)
            || self.inner.closed.load(Ordering::SeqCst)
            || !self.inner.alive.load(Ordering::SeqCst)
        {
            return Err(MusedError::gateway_text(-1, "duplex stream closed"));
        }
        if data.is_empty() {
            return Ok(());
        }
        self.inner
            .writer_tx
            .send(WriterCommand {
                service_id: self.service_id,
                frame_bytes: encode_body_chunk_frame(self.stream_id, &data, false),
            })
            .map_err(|_| MusedError::gateway_text(-1, "Muse gateway writer closed"))
    }

    /// Gracefully end the duplex stream by sending a final empty `BodyChunk(end_body=true)`.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        if !self.inner.closed.load(Ordering::SeqCst) && self.inner.alive.load(Ordering::SeqCst) {
            let _ = self.inner.writer_tx.send(WriterCommand {
                service_id: self.service_id,
                frame_bytes: encode_body_chunk_frame(self.stream_id, &[], true),
            });
        }
        self.inner.unregister_stream(self.stream_id);
    }
}

impl DuplexReader {
    /// Receive the next raw binary chunk from the remote Muse VM stream, or `Ok(None)` on clean EOF.
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>, MusedError> {
        if let Some(chunk) = self.initial_chunks.pop_front() {
            return Ok(Some(chunk));
        }
        if self.ended || self.closed.load(Ordering::SeqCst) {
            return Ok(None);
        }
        loop {
            match self.rx.recv().await {
                None => {
                    self.ended = true;
                    return Ok(None);
                }
                Some(StreamItem::Closed(msg)) => {
                    self.ended = true;
                    if self.closed.load(Ordering::SeqCst) {
                        return Ok(None);
                    }
                    return Err(MusedError::gateway_text(-1, msg));
                }
                Some(StreamItem::Frame(sf)) => match sf.kind {
                    Some(service_frame::Kind::BodyChunk(chunk)) => {
                        if chunk.end_body {
                            self.ended = true;
                        }
                        if !chunk.data.is_empty() {
                            return Ok(Some(chunk.data));
                        }
                        if self.ended {
                            return Ok(None);
                        }
                    }
                    Some(service_frame::Kind::Reset(r)) => {
                        self.ended = true;
                        if r.code == 0 {
                            return Ok(None);
                        }
                        return Err(MusedError::gateway_text(
                            -1,
                            format!("duplex stream reset {}: {}", r.code, r.reason),
                        ));
                    }
                    _ => {}
                },
            }
        }
    }
}

impl Drop for DuplexReader {
    fn drop(&mut self) {
        self.inner.unregister_stream(self.stream_id);
    }
}

impl DuplexStream {
    fn new(
        inner: Arc<GatewayInner>,
        stream_id: i64,
        service_id: i32,
        rx: mpsc::UnboundedReceiver<StreamItem>,
        initial_chunks: VecDeque<Vec<u8>>,
        ended: bool,
    ) -> Self {
        Self {
            inner,
            stream_id,
            service_id,
            rx,
            initial_chunks,
            ended,
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Split into independent concurrent read and write halves.
    pub fn split(self) -> (DuplexReader, DuplexWriter) {
        let reader = DuplexReader {
            inner: Arc::clone(&self.inner),
            stream_id: self.stream_id,
            rx: self.rx,
            initial_chunks: self.initial_chunks,
            ended: self.ended,
            closed: Arc::clone(&self.closed),
        };
        let writer = DuplexWriter {
            inner: self.inner,
            stream_id: self.stream_id,
            service_id: self.service_id,
            closed: self.closed,
        };
        (reader, writer)
    }
}

/// Speculative reserve after the first download chunk: up to the
/// caller's `max_bytes` cap, bounded at 16MiB so a large default cap
/// does not over-allocate for a small file, while an accurate cap
/// avoids repeated doubling copies.
fn reserve_download(buf: &mut Vec<u8>, max_bytes: Option<u64>) {
    if let Some(cap) = max_bytes {
        let want = (cap.min(16 * 1024 * 1024) as usize).saturating_sub(buf.len());
        if want > 0 {
            buf.reserve(want);
        }
    }
}

/// Rotations/vm_id accumulated across one connect chain, persisted with a
/// single atomic write instead of one fsync'd write per leg.
#[derive(Default)]
struct PendingPersist {
    updates: Vec<SetCookieUpdate>,
    vm_id: Option<String>,
}

/// Flush accumulated connect-chain rotations in one `spawn_blocking`
/// atomic write. Crash ordering: rotations are durable only at this
/// flush (just before WS use, or on the error path); a crash mid-chain
/// leaves the previous `auth.json` intact (atomic rename, never torn)
/// but may lose a server-side rotation from an earlier leg — a wider
/// window than the former per-leg persists, traded for one fsync per
/// connect. The rotated `hatch_sess` is still on disk before WS use.
async fn flush_pending_persist(
    cookies_path: Option<PathBuf>,
    pending: &Arc<StdMutex<PendingPersist>>,
) {
    let Some(path) = cookies_path else { return };
    let (updates, vm_id) = match pending.lock() {
        Ok(mut guard) => (std::mem::take(&mut guard.updates), guard.vm_id.take()),
        Err(_) => return,
    };
    if updates.is_empty() && vm_id.is_none() {
        return;
    }
    let _ = tokio::task::spawn_blocking(move || {
        crate::auth::persist_auth_updates(&path, &updates, vm_id.as_deref())
    })
    .await;
}

/// One authenticated, stream-multiplexed Noise-XX connection to a personal Muse VM.
pub struct Gateway {
    inner: Arc<GatewayInner>,
    reader_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    writer_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Gateway {
    /// Authenticate with `muse.ai` and establish a Noise-XX WebSocket connection.
    pub async fn connect(cookies: &str, vm_id: Option<&str>) -> Result<Self, MusedError> {
        Self::connect_with_tokens_and_persist(cookies, None, vm_id, None, None).await
    }

    /// Connect using optional pre-fetched `vm_id`, `access_token`, and `hatch_token`.
    pub async fn connect_with_tokens(
        cookies: &str,
        vm_id: Option<&str>,
        access_token: Option<&str>,
        hatch_token: Option<&str>,
    ) -> Result<Self, MusedError> {
        Self::connect_with_tokens_and_persist(cookies, None, vm_id, access_token, hatch_token).await
    }

    /// Authenticate with `muse.ai`, running `POST /api/auth/check` first so any rotated
    /// `Set-Cookie` (such as a renewed 30-day `hatch_sess`) is merged into subsequent
    /// `/api/session` and `/api/hatch/token` requests and optionally persisted to `cookies_path`.
    pub async fn connect_with_tokens_and_persist(
        cookies: &str,
        cookies_path: Option<&Path>,
        vm_id: Option<&str>,
        access_token: Option<&str>,
        hatch_token: Option<&str>,
    ) -> Result<Self, MusedError> {
        Self::connect_with_endpoints(
            cookies,
            cookies_path,
            vm_id,
            access_token,
            hatch_token,
            &GatewayEndpoints::default(),
        )
        .await
    }

    /// [`Self::connect_with_tokens_and_persist`] against explicit endpoints
    /// (production default unless a test supplies a fake gateway).
    pub async fn connect_with_endpoints(
        cookies: &str,
        cookies_path: Option<&Path>,
        vm_id: Option<&str>,
        access_token: Option<&str>,
        hatch_token: Option<&str>,
        endpoints: &GatewayEndpoints,
    ) -> Result<Self, MusedError> {
        Self::connect_with_endpoints_outcome(
            cookies,
            cookies_path,
            vm_id,
            access_token,
            hatch_token,
            endpoints,
        )
        .await
        .0
    }

    /// Like [`Self::connect_with_endpoints`], but also returns the access
    /// token / rotated cookies the chain resolved, even when the WebSocket
    /// leg fails (e.g. VM asleep): the token was accepted by hatch, so the
    /// caller can cache/thread it instead of re-authenticating next poll.
    pub(crate) async fn connect_with_endpoints_outcome(
        cookies: &str,
        cookies_path: Option<&Path>,
        vm_id: Option<&str>,
        access_token: Option<&str>,
        hatch_token: Option<&str>,
        endpoints: &GatewayEndpoints,
    ) -> (Result<Self, MusedError>, Option<ConnectAuthState>) {
        let state_slot: Arc<StdMutex<Option<ConnectAuthState>>> = Arc::new(StdMutex::new(None));
        let pending: Arc<StdMutex<PendingPersist>> =
            Arc::new(StdMutex::new(PendingPersist::default()));
        let result = Self::connect_with_endpoints_inner(
            cookies,
            cookies_path,
            vm_id,
            access_token,
            hatch_token,
            endpoints,
            &state_slot,
            &pending,
        )
        .await;
        if result.is_err() {
            // A later leg failed: still make earlier rotations durable
            // (the former code persisted each leg immediately).
            flush_pending_persist(cookies_path.map(Path::to_path_buf), &pending).await;
        }
        let state = state_slot.lock().ok().and_then(|mut g| g.take());
        (result, state)
    }

    #[allow(clippy::too_many_arguments)]
    async fn connect_with_endpoints_inner(
        cookies: &str,
        cookies_path: Option<&Path>,
        vm_id: Option<&str>,
        access_token: Option<&str>,
        hatch_token: Option<&str>,
        endpoints: &GatewayEndpoints,
        state_slot: &Arc<StdMutex<Option<ConnectAuthState>>>,
        pending: &Arc<StdMutex<PendingPersist>>,
    ) -> Result<Self, MusedError> {
        let http = build_no_redirect_http_client()?;
        let mut active_cookies = cookies.to_string();
        let mut cookies_rotated = false;
        let mut refreshed_auth = false;
        // Record the freshest token/cookies as soon as they are known so a
        // later leg failure still hands them back to the caller.
        let record_state = |token: &str, active: &str, rotated: bool| {
            if let Ok(mut guard) = state_slot.lock() {
                *guard = Some(ConnectAuthState::new(
                    token.to_string(),
                    rotated.then(|| active.to_string()),
                ));
            }
        };

        // Accumulate rotations; one coalesced write happens just before
        // WS use (and on the error path in the caller).
        let persist = |updates: &[SetCookieUpdate]| {
            if !updates.is_empty() && cookies_path.is_some() {
                if let Ok(mut guard) = pending.lock() {
                    guard.updates.extend_from_slice(updates);
                }
            }
        };
        let persist_vm = |vm: &str| {
            if cookies_path.is_some() {
                if let Ok(mut guard) = pending.lock() {
                    guard.vm_id = Some(vm.to_string());
                }
            }
        };

        // Always validate/rotate cookies via POST /api/auth/check BEFORE calling
        // /api/session or /api/hatch/token so a rotated Set-Cookie: hatch_sess is applied.
        let mut resolved_access = match access_token {
            Some(tok) if !tok.is_empty() => tok.to_string(),
            _ => {
                let (tok, updates) =
                    fetch_access_token_with_cookies(&http, &endpoints.base_url, &active_cookies)
                        .await?;
                if !updates.is_empty() {
                    active_cookies = merge_cookie_header(&active_cookies, &updates);
                    cookies_rotated = true;
                    persist(&updates);
                }
                refreshed_auth = true;
                tok
            }
        };
        record_state(&resolved_access, &active_cookies, cookies_rotated);

        let supplied_vm_id = vm_id.is_some_and(|id| !id.trim().is_empty());
        let mut resolved_vm_id = match vm_id {
            Some(id) if !id.trim().is_empty() => id.trim().to_string(),
            _ => {
                let info = match fetch_session_info_with_cookies(
                    &http,
                    &endpoints.base_url,
                    &active_cookies,
                )
                .await
                {
                    Ok((info, updates)) => {
                        if !updates.is_empty() {
                            active_cookies = merge_cookie_header(&active_cookies, &updates);
                            cookies_rotated = true;
                            persist(&updates);
                            record_state(&resolved_access, &active_cookies, cookies_rotated);
                        }
                        info
                    }
                    Err(MusedError::Auth(_)) if !refreshed_auth => {
                        let (tok, updates) = fetch_access_token_with_cookies(
                            &http,
                            &endpoints.base_url,
                            &active_cookies,
                        )
                        .await?;
                        resolved_access = tok;
                        if !updates.is_empty() {
                            active_cookies = merge_cookie_header(&active_cookies, &updates);
                            cookies_rotated = true;
                            persist(&updates);
                        }
                        refreshed_auth = true;
                        record_state(&resolved_access, &active_cookies, cookies_rotated);
                        let (info, sess_updates) = fetch_session_info_with_cookies(
                            &http,
                            &endpoints.base_url,
                            &active_cookies,
                        )
                        .await?;
                        if !sess_updates.is_empty() {
                            active_cookies = merge_cookie_header(&active_cookies, &sess_updates);
                            cookies_rotated = true;
                            persist(&sess_updates);
                            record_state(&resolved_access, &active_cookies, cookies_rotated);
                        }
                        info
                    }
                    Err(e) => return Err(e),
                };
                let discovered = info
                    .get("vm_id")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .ok_or_else(|| {
                        MusedError::gateway_text(-1, "session response did not include vm_id")
                    })?;
                persist_vm(&discovered);
                discovered
            }
        };

        let resolved_hatch = match hatch_token {
            Some(tok) if !tok.is_empty() => tok.to_string(),
            _ => {
                match fetch_hatch_token_with_cookies(
                    &http,
                    &endpoints.base_url,
                    &active_cookies,
                    &resolved_access,
                    &resolved_vm_id,
                )
                .await
                {
                    Ok((tok, updates)) => {
                        if !updates.is_empty() {
                            active_cookies = merge_cookie_header(&active_cookies, &updates);
                            cookies_rotated = true;
                            persist(&updates);
                            record_state(&resolved_access, &active_cookies, cookies_rotated);
                        }
                        tok
                    }
                    Err(MusedError::Auth(_)) if !refreshed_auth || supplied_vm_id => {
                        if !refreshed_auth {
                            let (tok, updates) = fetch_access_token_with_cookies(
                                &http,
                                &endpoints.base_url,
                                &active_cookies,
                            )
                            .await?;
                            resolved_access = tok;
                            if !updates.is_empty() {
                                active_cookies = merge_cookie_header(&active_cookies, &updates);
                                cookies_rotated = true;
                                persist(&updates);
                            }
                            record_state(&resolved_access, &active_cookies, cookies_rotated);
                        }
                        if supplied_vm_id {
                            if let Ok((info, sess_updates)) = fetch_session_info_with_cookies(
                                &http,
                                &endpoints.base_url,
                                &active_cookies,
                            )
                            .await
                            {
                                if !sess_updates.is_empty() {
                                    active_cookies =
                                        merge_cookie_header(&active_cookies, &sess_updates);
                                    cookies_rotated = true;
                                    persist(&sess_updates);
                                    record_state(
                                        &resolved_access,
                                        &active_cookies,
                                        cookies_rotated,
                                    );
                                }
                                if let Some(fresh_vm) = info
                                    .get("vm_id")
                                    .and_then(|v| v.as_str())
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                {
                                    resolved_vm_id = fresh_vm.to_string();
                                    persist_vm(fresh_vm);
                                }
                            }
                        }
                        let (htok, h_updates) = fetch_hatch_token_with_cookies(
                            &http,
                            &endpoints.base_url,
                            &active_cookies,
                            &resolved_access,
                            &resolved_vm_id,
                        )
                        .await?;
                        if !h_updates.is_empty() {
                            active_cookies = merge_cookie_header(&active_cookies, &h_updates);
                            cookies_rotated = true;
                            persist(&h_updates);
                            record_state(&resolved_access, &active_cookies, cookies_rotated);
                        }
                        htok
                    }
                    Err(e) => return Err(e),
                }
            }
        };

        let mut url = Url::parse(&endpoints.ws_base_url)
            .map_err(|e| MusedError::Config(format!("invalid gateway URL: {e}")))?;
        url.query_pairs_mut()
            .append_pair("vm_id", &resolved_vm_id)
            .append_pair("auth_token", &resolved_hatch);

        let mut headers = HeaderMap::new();
        if let Ok(ua) = HeaderValue::from_str(USER_AGENT) {
            headers.insert(HeaderName::from_static("user-agent"), ua);
        }
        let auth_state = ConnectAuthState::new(
            resolved_access.clone(),
            cookies_rotated.then(|| active_cookies.clone()),
        );
        record_state(&resolved_access, &active_cookies, cookies_rotated);
        // Write-before-WS-use: the rotated hatch_sess + vm_id are durable
        // (one atomic write) before the WebSocket leg starts.
        flush_pending_persist(cookies_path.map(Path::to_path_buf), pending).await;
        Self::connect_ws_url_with_auth_state(
            url.as_str(),
            resolved_vm_id,
            Some(headers),
            Some(auth_state),
        )
        .await
    }

    /// Connect directly to a Noise-XX WebSocket URL (used by both live `connect` and tests).
    pub async fn connect_ws_url(
        ws_url: &str,
        vm_id: impl Into<String>,
        extra_headers: Option<HeaderMap>,
    ) -> Result<Self, MusedError> {
        Self::connect_ws_url_with_auth_state(ws_url, vm_id, extra_headers, None).await
    }

    pub(crate) async fn connect_ws_url_with_auth_state(
        ws_url: &str,
        vm_id: impl Into<String>,
        extra_headers: Option<HeaderMap>,
        auth_state: Option<ConnectAuthState>,
    ) -> Result<Self, MusedError> {
        let mut req = ws_url
            .into_client_request()
            .map_err(|e| MusedError::Config(format!("invalid WebSocket URL: {e}")))?;
        if let Some(hdrs) = extra_headers {
            for (k, v) in hdrs.iter() {
                req.headers_mut().insert(k.clone(), v.clone());
            }
        }

        let target = Url::parse(ws_url)
            .map_err(|e| MusedError::Config(format!("invalid WebSocket URL: {e}")))?;
        let proxy = crate::proxy::proxy_for(&target, None)?;
        // The edge rate-limits new connections per address, which a shared proxy exit meets often.
        // Nothing has been sent yet, so waiting and asking again is safe.
        let deadline = tokio::time::Instant::now() + CONNECT_TIMEOUT;
        let mut waits = RATE_LIMIT_WAITS.iter();
        let (mut ws_stream, _resp) = loop {
            let attempt = tokio::time::timeout_at(deadline, async {
                Ok::<_, MusedError>(match &proxy {
                    Some(proxy) => {
                        let tunnel = crate::proxy::connect_through(proxy, &target).await?;
                        tokio_tungstenite::client_async_tls(req.clone(), tunnel).await
                    }
                    None => tokio_tungstenite::connect_async(req.clone()).await,
                })
            })
            .await
            .map_err(|_| {
                MusedError::Timeout("timed out connecting to Muse gateway WebSocket".into())
            })??;
            if let Err(WsError::Http(resp)) = &attempt {
                if resp.status().as_u16() == 429 {
                    if let Some(wait) = waits.next() {
                        let next = tokio::time::Instant::now() + *wait;
                        if next < deadline {
                            tokio::time::sleep_until(next).await;
                            continue;
                        }
                    }
                }
            }
            break attempt;
        }
        .map_err(|e| {
            let msg = e.to_string();
            if msg.contains("502") || msg.to_ascii_lowercase().contains("refused websocket") {
                MusedError::VMUnavailable(
                    "Muse VM refused the gateway handshake (502); it is asleep or restarting"
                        .into(),
                )
            } else {
                MusedError::gateway_text(-1, format!("WebSocket connection failed: {msg}"))
            }
        })?;

        // 3-message Noise-XX handshake: -> e, <- e, ee, s, es, -> s, se
        let builder = snow::Builder::new(
            NOISE_PATTERN
                .parse()
                .map_err(|e| MusedError::Config(format!("invalid Noise pattern: {e}")))?,
        );
        let keypair = builder
            .generate_keypair()
            .map_err(|e| MusedError::Config(format!("Noise keygen failed: {e}")))?;
        let mut noise = builder
            .local_private_key(&keypair.private)
            .build_initiator()
            .map_err(|e| MusedError::Config(format!("Noise initiator init failed: {e}")))?;

        // Noise-XX with empty payloads: msg1 is the 32-byte ephemeral
        // key, msg3 is the encrypted static key plus tag (64 bytes);
        // 128 bytes of capacity covers both with margin.
        let mut buf = vec![0u8; MAX_NOISE_MSG_LEN];
        let msg1 = encrypt_into_bytes_mut(128, |out| noise.write_message(&[], out))
            .map_err(|e| MusedError::gateway_text(-1, format!("Noise msg1 failed: {e}")))?;
        ws_stream
            .send(WsMessage::Binary(msg1))
            .await
            .map_err(|e| MusedError::gateway_text(-1, format!("Noise msg1 send failed: {e}")))?;

        let m2_bytes = loop {
            let frame = tokio::time::timeout(Duration::from_secs(20), ws_stream.next())
                .await
                .map_err(|_| MusedError::Timeout("Noise handshake msg2 timed out".into()))?;
            match frame {
                Some(Ok(WsMessage::Binary(b))) => break b,
                Some(Ok(WsMessage::Ping(p))) => {
                    let _ = ws_stream.send(WsMessage::Pong(p)).await;
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => {
                    return Err(MusedError::gateway_text(
                        -1,
                        format!("Noise msg2 recv error: {e}"),
                    ));
                }
                None => {
                    return Err(MusedError::gateway_text(
                        -1,
                        "Muse gateway closed during Noise handshake",
                    ));
                }
            }
        };

        noise
            .read_message(&m2_bytes, &mut buf)
            .map_err(|e| MusedError::gateway_text(-1, format!("Noise msg2 read failed: {e}")))?;

        let msg3 = encrypt_into_bytes_mut(128, |out| noise.write_message(&[], out))
            .map_err(|e| MusedError::gateway_text(-1, format!("Noise msg3 failed: {e}")))?;
        ws_stream
            .send(WsMessage::Binary(msg3))
            .await
            .map_err(|e| MusedError::gateway_text(-1, format!("Noise msg3 send failed: {e}")))?;

        if !noise.is_handshake_finished() {
            return Err(MusedError::gateway_text(
                -1,
                "Noise-XX handshake did not complete",
            ));
        }

        let transport = noise.into_transport_mode().map_err(|e| {
            MusedError::gateway_text(-1, format!("Noise transport transition failed: {e}"))
        })?;
        let noise_state = Arc::new(StdMutex::new(transport));

        let (ws_sink, mut ws_rx) = ws_stream.split();
        let (writer_tx, writer_rx) = mpsc::unbounded_channel::<WriterCommand>();

        let inner = Arc::new(GatewayInner {
            vm_id: vm_id.into(),
            auth_state,
            next_stream_id: AtomicI64::new(1),
            alive: AtomicBool::new(true),
            closed: Arc::new(AtomicBool::new(false)),
            last_rx_epoch_ms: AtomicU64::new(now_epoch_ms()),
            reader_error: StdMutex::new(None),
            streams: StdMutex::new(HashMap::new()),
            writer_tx,
        });

        let writer_noise = Arc::clone(&noise_state);
        let writer_closed = Arc::clone(&inner.closed);
        let writer_handle =
            tokio::spawn(run_writer(ws_sink, writer_rx, writer_noise, writer_closed));

        let reader_noise = Arc::clone(&noise_state);
        let reader_inner = Arc::clone(&inner);
        let reader_handle = tokio::spawn(async move {
            let mut dec_buf = vec![0u8; MAX_NOISE_MSG_LEN];
            let mut rx_chunks = RxChunks::new();
            let mut ping_pending = false;
            // One pinned keepalive deadline, reset on every received
            // message (and after each timeout) — identical 15s semantics
            // to recreating `timeout(15s, next())` per frame, without a
            // fresh timer registration per message.
            let keepalive = tokio::time::sleep(Duration::from_secs(15));
            tokio::pin!(keepalive);

            let err_msg: Option<String> = loop {
                if reader_inner.closed.load(Ordering::SeqCst) {
                    break None;
                }
                let next_msg = tokio::select! {
                    biased;
                    msg = ws_rx.next() => Ok(msg),
                    () = &mut keepalive => Err(()),
                };
                if next_msg.is_ok() {
                    keepalive
                        .as_mut()
                        .reset(tokio::time::Instant::now() + Duration::from_secs(15));
                }
                let msg = match next_msg {
                    Err(()) => {
                        keepalive
                            .as_mut()
                            .reset(tokio::time::Instant::now() + Duration::from_secs(15));
                        rx_chunks.prune_expired(Instant::now());
                        let has_active = reader_inner
                            .streams
                            .lock()
                            .map(|g| !g.is_empty())
                            .unwrap_or(false);
                        if !has_active {
                            ping_pending = false;
                            continue;
                        }
                        if ping_pending {
                            break Some("Muse gateway keepalive ping timed out".to_string());
                        }
                        reader_inner.send_keepalive_ping();
                        ping_pending = true;
                        continue;
                    }
                    Ok(None) => break Some("Muse gateway WebSocket closed".to_string()),
                    Ok(Some(Err(e))) => break Some(format!("Muse gateway WebSocket error: {e}")),
                    Ok(Some(Ok(m))) => m,
                };

                let ciphertext = match msg {
                    WsMessage::Binary(b) => b,
                    WsMessage::Pong(_) => {
                        ping_pending = false;
                        reader_inner
                            .last_rx_epoch_ms
                            .store(now_epoch_ms(), Ordering::Relaxed);
                        continue;
                    }
                    WsMessage::Close(_) => break Some("Muse gateway WebSocket closed".to_string()),
                    _ => continue,
                };
                if ciphertext.is_empty() {
                    break Some("Muse gateway WebSocket closed".to_string());
                }

                ping_pending = false;
                reader_inner
                    .last_rx_epoch_ms
                    .store(now_epoch_ms(), Ordering::Relaxed);

                let plaintext_len = {
                    let Ok(mut state) = reader_noise.lock() else {
                        break Some("Noise transport state poisoned".to_string());
                    };
                    match state.read_message(&ciphertext, &mut dec_buf) {
                        Ok(len) => len,
                        Err(e) => break Some(format!("Noise decrypt failed: {e}")),
                    }
                };

                let sf = match decode_incoming(
                    &dec_buf[..plaintext_len],
                    &mut rx_chunks,
                    Instant::now(),
                ) {
                    Ok(Some(sf)) => sf,
                    Ok(None) => continue,
                    Err(msg) => break Some(msg),
                };

                let target = reader_inner
                    .streams
                    .lock()
                    .ok()
                    .and_then(|g| g.get(&sf.stream_id).cloned());
                if let Some(tx) = target {
                    let _ = tx.send(StreamItem::Frame(sf));
                }
            };

            reader_inner.alive.store(false, Ordering::SeqCst);
            let reason = err_msg.unwrap_or_else(|| "Muse gateway closed".to_string());
            if !reader_inner.closed.load(Ordering::SeqCst) {
                if let Ok(mut g) = reader_inner.reader_error.lock() {
                    *g = Some(reason.clone());
                }
            }
            if let Ok(mut g) = reader_inner.streams.lock() {
                for (_, tx) in g.drain() {
                    let _ = tx.send(StreamItem::Closed(reason.clone()));
                }
            }
        });

        Ok(Self {
            inner,
            reader_handle: Mutex::new(Some(reader_handle)),
            writer_handle: Mutex::new(Some(writer_handle)),
        })
    }

    pub fn vm_id(&self) -> &str {
        &self.inner.vm_id
    }

    /// Token/cookies this connection authenticated with, when known.
    pub(crate) fn auth_state(&self) -> Option<ConnectAuthState> {
        self.inner.auth_state.clone()
    }

    pub fn is_alive(&self) -> bool {
        !self.inner.closed.load(Ordering::SeqCst) && self.inner.alive.load(Ordering::SeqCst)
    }

    pub fn has_active_streams(&self) -> bool {
        self.inner
            .streams
            .lock()
            .map(|g| !g.is_empty())
            .unwrap_or(false)
    }

    pub fn idle_duration(&self) -> Duration {
        let last = self.inner.last_rx_epoch_ms.load(Ordering::Relaxed);
        let now = now_epoch_ms();
        Duration::from_millis(now.saturating_sub(last))
    }

    pub fn reset_stream(&self, stream_id: i64, service_id: i32, code: i32, reason: &str) {
        self.inner.reset_stream(stream_id, service_id, code, reason);
    }

    /// Perform a unary gateway RPC and return raw response bytes.
    pub async fn request_raw(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<Vec<u8>, MusedError> {
        let route = routes()
            .get(method)
            .ok_or_else(|| MusedError::Validation(format!("Unknown Muse route: {method}")))?;

        let mut derived_query: Vec<(String, String)> = Vec::new();
        let (effective_body, effective_query) =
            if route.http == "GET" && body.is_some() && query.is_none() {
                if let Some(Value::Object(map)) = body {
                    for (k, v) in map {
                        if !v.is_null() {
                            let val_str = match v {
                                Value::String(s) => s.clone(),
                                other => other.to_string(),
                            };
                            derived_query.push((k.clone(), val_str));
                        }
                    }
                }
                (None, Some(derived_query.as_slice()))
            } else {
                (body, query)
            };

        let body_bytes =
            match effective_body {
                Some(v) => Some(serde_json::to_vec(v).map_err(|e| {
                    MusedError::Validation(format!("failed to encode JSON body: {e}"))
                })?),
                None => None,
            };

        self.collect_response(
            method,
            path_params,
            body_bytes.as_deref(),
            effective_query,
            timeout,
        )
        .await
    }

    /// [`Self::request_raw`] with a prebuilt request body: the caller
    /// serializes once into a reused buffer instead of handing over a
    /// `serde_json::Value` tree to clone/encode per call. No GET
    /// query derivation — `query` is used as given.
    pub async fn request_raw_body(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&[u8]>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<Vec<u8>, MusedError> {
        self.collect_response(method, path_params, body, query, timeout)
            .await
    }

    async fn collect_response(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&[u8]>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<Vec<u8>, MusedError> {
        let (sid, mut rx, svc) =
            self.inner
                .open_stream_channel(method, path_params, body, query)?;

        let deadline = tokio::time::Instant::now() + timeout;
        let mut status: Option<i32> = None;
        let mut chunks: Vec<u8> = Vec::new();
        let mut ended = false;
        let mut server_reset = false;
        let mut reset_err: Option<MusedError> = None;

        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline - now;
            match tokio::time::timeout(remaining, rx.recv()).await {
                Err(_) => break,
                Ok(None) => break,
                Ok(Some(StreamItem::Closed(msg))) => {
                    reset_err = Some(MusedError::gateway_text(-1, msg));
                    break;
                }
                Ok(Some(StreamItem::Frame(sf))) => match sf.kind {
                    Some(service_frame::Kind::Response(resp)) => {
                        status = Some(resp.status);
                        if chunks.is_empty() {
                            chunks = resp.body;
                        } else {
                            chunks.extend_from_slice(&resp.body);
                        }
                        if resp.end_body {
                            ended = true;
                            break;
                        }
                    }
                    Some(service_frame::Kind::BodyChunk(chunk)) => {
                        if chunks.is_empty() {
                            chunks = chunk.data;
                        } else {
                            chunks.extend_from_slice(&chunk.data);
                        }
                        if chunk.end_body {
                            ended = true;
                            break;
                        }
                    }
                    Some(service_frame::Kind::Reset(r)) => {
                        server_reset = true;
                        reset_err = Some(MusedError::gateway_text(
                            -1,
                            format!("stream reset {}: {}", r.code, r.reason),
                        ));
                        break;
                    }
                    _ => {}
                },
            }
        }

        if ended || server_reset {
            self.inner.unregister_stream(sid);
        } else {
            self.inner.reset_stream(sid, svc, 0, "request_aborted");
        }

        if let Some(err) = reset_err {
            return Err(err);
        }
        let Some(code) = status else {
            return Err(MusedError::Timeout(format!("no response for {method}")));
        };
        if !ended {
            return Err(MusedError::Timeout(format!(
                "response timed out before end_body for {method}"
            )));
        }
        if !(200..300).contains(&code) {
            let preview = String::from_utf8_lossy(&chunks[..chunks.len().min(500)]).to_string();
            return Err(MusedError::gateway_text(code, preview));
        }
        Ok(chunks)
    }

    /// Perform a unary JSON gateway RPC and unwrap `"result"` on success.
    pub async fn request(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<Value, MusedError> {
        let raw = self
            .request_raw(method, path_params, body, query, timeout)
            .await?;
        Self::unwrap_envelope(raw)
    }

    /// [`Self::request`] with a prebuilt request body (see
    /// [`Self::request_raw_body`]).
    pub async fn request_body(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&[u8]>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<Value, MusedError> {
        let raw = self
            .request_raw_body(method, path_params, body, query, timeout)
            .await?;
        Self::unwrap_envelope(raw)
    }

    fn unwrap_envelope(raw: Vec<u8>) -> Result<Value, MusedError> {
        if raw.is_empty() {
            return Ok(Value::Object(Default::default()));
        }
        let decoded: Value = serde_json::from_slice(&raw).map_err(|_| {
            let preview = String::from_utf8_lossy(&raw[..raw.len().min(200)]).to_string();
            MusedError::gateway_text(-1, format!("non-JSON response: {preview}"))
        })?;
        // Move `result`/`error` out of the owned envelope instead of
        // deep-cloning a potentially large payload tree.
        if let Value::Object(mut obj) = decoded {
            if obj.get("ok").and_then(|v| v.as_bool()) == Some(false) {
                let err = obj
                    .remove("error")
                    .unwrap_or_else(|| Value::String("unknown api error".into()));
                return Err(MusedError::Gateway {
                    status: -1,
                    payload: err,
                });
            }
            if let Some(res) = obj.remove("result") {
                return Ok(res);
            }
            return Ok(Value::Object(obj));
        }
        Ok(decoded)
    }

    /// Open a streaming request and wait for its initial 2xx response header.
    pub async fn open_stream(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<i64, MusedError> {
        let body_bytes =
            match body {
                Some(v) => Some(serde_json::to_vec(v).map_err(|e| {
                    MusedError::Validation(format!("failed to encode JSON body: {e}"))
                })?),
                None => None,
            };
        let (sid, mut rx, _svc) =
            self.inner
                .open_stream_channel(method, path_params, body_bytes.as_deref(), query)?;
        let deadline = tokio::time::Instant::now() + timeout;
        let result = loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break Err(MusedError::Timeout(format!(
                    "no response header for {method}"
                )));
            }
            match tokio::time::timeout(deadline - now, rx.recv()).await {
                Err(_) => {
                    break Err(MusedError::Timeout(format!(
                        "no response header for {method}"
                    )));
                }
                Ok(None) => {
                    break Err(MusedError::gateway_text(
                        -1,
                        format!("stream closed before response header for {method}"),
                    ));
                }
                Ok(Some(StreamItem::Closed(msg))) => {
                    break Err(MusedError::gateway_text(-1, msg));
                }
                Ok(Some(StreamItem::Frame(sf))) => match sf.kind {
                    Some(service_frame::Kind::Response(resp)) => {
                        if !(200..300).contains(&resp.status) {
                            let preview =
                                String::from_utf8_lossy(&resp.body[..resp.body.len().min(500)])
                                    .to_string();
                            break Err(MusedError::gateway_text(resp.status, preview));
                        }
                        break Ok(sid);
                    }
                    Some(service_frame::Kind::Reset(r)) => {
                        break Err(MusedError::gateway_text(
                            -1,
                            format!("stream reset {}: {}", r.code, r.reason),
                        ));
                    }
                    _ => {}
                },
            }
        };
        self.inner.unregister_stream(sid);
        result
    }

    /// Open a live NDJSON subscription stream.
    pub async fn subscribe(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        body: Option<&Value>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<Subscription, MusedError> {
        let body_bytes =
            match body {
                Some(v) => Some(serde_json::to_vec(v).map_err(|e| {
                    MusedError::Validation(format!("failed to encode JSON body: {e}"))
                })?),
                None => None,
            };
        let (sid, mut rx, svc) =
            self.inner
                .open_stream_channel(method, path_params, body_bytes.as_deref(), query)?;
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                self.inner.unregister_stream(sid);
                return Err(MusedError::Timeout(format!(
                    "no response header for {method}"
                )));
            }
            match tokio::time::timeout(deadline - now, rx.recv()).await {
                Err(_) => {
                    self.inner.unregister_stream(sid);
                    return Err(MusedError::Timeout(format!(
                        "no response header for {method}"
                    )));
                }
                Ok(None) => {
                    self.inner.unregister_stream(sid);
                    return Err(MusedError::gateway_text(
                        -1,
                        format!("stream closed before response header for {method}"),
                    ));
                }
                Ok(Some(StreamItem::Closed(msg))) => {
                    self.inner.unregister_stream(sid);
                    return Err(MusedError::gateway_text(-1, msg));
                }
                Ok(Some(StreamItem::Frame(sf))) => match sf.kind {
                    Some(service_frame::Kind::Response(resp)) => {
                        if !(200..300).contains(&resp.status) {
                            self.inner.unregister_stream(sid);
                            let preview =
                                String::from_utf8_lossy(&resp.body[..resp.body.len().min(500)])
                                    .to_string();
                            return Err(MusedError::gateway_text(resp.status, preview));
                        }
                        return Ok(Subscription::new(
                            Arc::clone(&self.inner),
                            sid,
                            svc,
                            rx,
                            resp.body,
                            resp.end_body,
                        ));
                    }
                    Some(service_frame::Kind::Reset(r)) => {
                        self.inner.unregister_stream(sid);
                        return Err(MusedError::gateway_text(
                            -1,
                            format!("stream reset {}: {}", r.code, r.reason),
                        ));
                    }
                    _ => {}
                },
            }
        }
    }

    /// Open a full-duplex bidirectional binary stream (`end_body = false` on request),
    /// e.g. `browser_stream.attach` (`/api/browser-task/{task_id}/websockify?mode=attach`).
    pub async fn open_duplex_stream(
        &self,
        method: &str,
        path_params: Option<&HashMap<String, String>>,
        query: Option<&[(String, String)]>,
        timeout: Duration,
    ) -> Result<DuplexStream, MusedError> {
        let (sid, mut rx, svc) = self.inner.open_stream_channel_with_end_body(
            method,
            path_params,
            None,
            query,
            false,
        )?;
        let deadline = tokio::time::Instant::now() + timeout;
        let mut early_chunks: VecDeque<Vec<u8>> = VecDeque::new();
        let mut early_bytes: usize = 0;
        const MAX_EARLY_BYTES: usize = 2 * 1024 * 1024;
        let mut early_ended = false;

        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                self.inner.reset_stream(sid, svc, 0, "duplex_open_timeout");
                return Err(MusedError::Timeout(format!(
                    "no response header for {method}"
                )));
            }
            match tokio::time::timeout(deadline - now, rx.recv()).await {
                Err(_) => {
                    self.inner.reset_stream(sid, svc, 0, "duplex_open_timeout");
                    return Err(MusedError::Timeout(format!(
                        "no response header for {method}"
                    )));
                }
                Ok(None) => {
                    self.inner.unregister_stream(sid);
                    return Err(MusedError::gateway_text(
                        -1,
                        format!("stream closed before response header for {method}"),
                    ));
                }
                Ok(Some(StreamItem::Closed(msg))) => {
                    self.inner.unregister_stream(sid);
                    return Err(MusedError::gateway_text(-1, msg));
                }
                Ok(Some(StreamItem::Frame(sf))) => match sf.kind {
                    Some(service_frame::Kind::Response(resp)) => {
                        if !(200..300).contains(&resp.status) {
                            self.inner.unregister_stream(sid);
                            let preview =
                                String::from_utf8_lossy(&resp.body[..resp.body.len().min(500)])
                                    .to_string();
                            return Err(MusedError::gateway_text(resp.status, preview));
                        }
                        if !resp.body.is_empty() {
                            early_chunks.push_front(resp.body);
                        }
                        let ended = resp.end_body || early_ended;
                        return Ok(DuplexStream::new(
                            Arc::clone(&self.inner),
                            sid,
                            svc,
                            rx,
                            early_chunks,
                            ended,
                        ));
                    }
                    Some(service_frame::Kind::BodyChunk(chunk)) => {
                        early_bytes = early_bytes.saturating_add(chunk.data.len());
                        if early_bytes > MAX_EARLY_BYTES {
                            self.inner
                                .reset_stream(sid, svc, 0, "early_frame_limit_exceeded");
                            return Err(MusedError::gateway_text(
                                -1,
                                format!("{method} exceeded early frame buffer limit"),
                            ));
                        }
                        if !chunk.data.is_empty() {
                            early_chunks.push_back(chunk.data);
                        }
                        if chunk.end_body {
                            early_ended = true;
                        }
                    }
                    Some(service_frame::Kind::Reset(r)) => {
                        self.inner.unregister_stream(sid);
                        return Err(MusedError::gateway_text(
                            -1,
                            format!("stream reset {}: {}", r.code, r.reason),
                        ));
                    }
                    _ => {}
                },
            }
        }
    }

    /// Download a file from the Muse VM via `GET /media/raw/<rel_path>` to `dest`,
    /// atomically replacing `dest` ONLY after `end_body == true`.
    /// On mid-stream timeout, error, or size cap overflow, deletes the temp file and sends a polite `Reset`.
    pub async fn download_raw(
        &self,
        rel_path: &str,
        dest: &Path,
        max_bytes: Option<u64>,
        timeout: Duration,
    ) -> Result<u64, MusedError> {
        let (path, sid, mut rx) = self.open_download_stream(rel_path)?;
        let parent = dest.parent().unwrap_or_else(|| Path::new("."));
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
        let tmp_name = format!(
            ".{}.{}.{}.tmp",
            dest.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("download"),
            std::process::id(),
            &Uuid::new_v4().simple().to_string()[..8]
        );
        let tmp_path: PathBuf = parent.join(tmp_name);
        // 256KiB buffer: 4KiB stream chunks no longer syscall per chunk.
        // `sync_all` before rename is unchanged (see finalize).
        let mut file = BufWriter::with_capacity(256 * 1024, File::create(&tmp_path)?);

        let mut status: Option<i32> = None;
        let mut total: u64 = 0;
        let mut err_preview: Vec<u8> = Vec::new();
        let mut ended = false;
        let mut server_reset = false;
        let mut stream_err: Option<MusedError> = None;
        let deadline = tokio::time::Instant::now() + timeout;

        let consume = |data: &[u8],
                       status: Option<i32>,
                       total: &mut u64,
                       err_preview: &mut Vec<u8>,
                       file: &mut BufWriter<File>|
         -> Result<(), MusedError> {
            if data.is_empty() {
                return Ok(());
            }
            if let Some(st) = status {
                if !(200..300).contains(&st) {
                    if err_preview.len() < 500 {
                        let take = (500 - err_preview.len()).min(data.len());
                        err_preview.extend_from_slice(&data[..take]);
                    }
                    return Ok(());
                }
            }
            *total += data.len() as u64;
            if let Some(cap) = max_bytes {
                if *total > cap {
                    return Err(MusedError::Validation(format!(
                        "remote file exceeds max_bytes ({cap})"
                    )));
                }
            }
            file.write_all(data)?;
            Ok(())
        };

        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            match tokio::time::timeout(deadline - now, rx.recv()).await {
                Err(_) => break,
                Ok(None) => break,
                Ok(Some(StreamItem::Closed(msg))) => {
                    stream_err = Some(MusedError::gateway_text(-1, msg));
                    break;
                }
                Ok(Some(StreamItem::Frame(sf))) => match sf.kind {
                    Some(service_frame::Kind::Response(resp)) => {
                        status = Some(resp.status);
                        if let Err(e) =
                            consume(&resp.body, status, &mut total, &mut err_preview, &mut file)
                        {
                            stream_err = Some(e);
                            break;
                        }
                        if resp.end_body {
                            ended = true;
                            break;
                        }
                    }
                    Some(service_frame::Kind::BodyChunk(chunk)) => {
                        if let Err(e) =
                            consume(&chunk.data, status, &mut total, &mut err_preview, &mut file)
                        {
                            stream_err = Some(e);
                            break;
                        }
                        if chunk.end_body {
                            ended = true;
                            break;
                        }
                    }
                    Some(service_frame::Kind::Reset(r)) => {
                        server_reset = true;
                        stream_err = Some(MusedError::gateway_text(
                            -1,
                            format!("stream reset {}: {}", r.code, r.reason),
                        ));
                        break;
                    }
                    _ => {}
                },
            }
        }

        if ended || server_reset {
            self.inner.unregister_stream(sid);
        } else {
            self.inner.reset_stream(sid, 0, 0, "download_aborted");
        }

        let finalize = (|| -> Result<u64, MusedError> {
            if let Some(e) = stream_err {
                return Err(e);
            }
            let Some(st) = status else {
                return Err(MusedError::Timeout(format!("no response for GET {path}")));
            };
            if !ended {
                return Err(MusedError::Timeout(format!(
                    "download timed out before end_body for GET {path}"
                )));
            }
            if !(200..300).contains(&st) {
                return Err(MusedError::gateway_text(
                    st,
                    String::from_utf8_lossy(&err_preview).to_string(),
                ));
            }
            file.flush()?;
            file.get_ref().sync_all()?;
            drop(file);
            fs::rename(&tmp_path, dest)?;
            Ok(total)
        })();

        if finalize.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        finalize
    }

    /// Download a remote file into memory (`Vec<u8>`) with strict `end_body` and `max_bytes` checks.
    pub async fn download_raw_bytes(
        &self,
        rel_path: &str,
        max_bytes: Option<u64>,
        timeout: Duration,
    ) -> Result<Vec<u8>, MusedError> {
        let (path, sid, mut rx) = self.open_download_stream(rel_path)?;
        let mut status: Option<i32> = None;
        let mut buf: Vec<u8> = Vec::new();
        let mut err_preview: Vec<u8> = Vec::new();
        let mut ended = false;
        let mut server_reset = false;
        let mut stream_err: Option<MusedError> = None;
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            match tokio::time::timeout(deadline - now, rx.recv()).await {
                Err(_) => break,
                Ok(None) => break,
                Ok(Some(StreamItem::Closed(msg))) => {
                    stream_err = Some(MusedError::gateway_text(-1, msg));
                    break;
                }
                Ok(Some(StreamItem::Frame(sf))) => match sf.kind {
                    Some(service_frame::Kind::Response(resp)) => {
                        status = Some(resp.status);
                        if !(200..300).contains(&resp.status) {
                            let take = (500 - err_preview.len()).min(resp.body.len());
                            err_preview.extend_from_slice(&resp.body[..take]);
                        } else {
                            if let Some(cap) = max_bytes {
                                if (buf.len() + resp.body.len()) as u64 > cap {
                                    stream_err = Some(MusedError::Validation(format!(
                                        "remote file exceeds max_bytes ({cap})"
                                    )));
                                    break;
                                }
                            }
                            if buf.is_empty() {
                                buf = resp.body;
                                reserve_download(&mut buf, max_bytes);
                            } else {
                                buf.extend_from_slice(&resp.body);
                            }
                        }
                        if resp.end_body {
                            ended = true;
                            break;
                        }
                    }
                    Some(service_frame::Kind::BodyChunk(chunk)) => {
                        if status.is_some_and(|st| !(200..300).contains(&st)) {
                            let take = (500 - err_preview.len()).min(chunk.data.len());
                            err_preview.extend_from_slice(&chunk.data[..take]);
                        } else {
                            if let Some(cap) = max_bytes {
                                if (buf.len() + chunk.data.len()) as u64 > cap {
                                    stream_err = Some(MusedError::Validation(format!(
                                        "remote file exceeds max_bytes ({cap})"
                                    )));
                                    break;
                                }
                            }
                            if buf.is_empty() {
                                buf = chunk.data;
                                reserve_download(&mut buf, max_bytes);
                            } else {
                                buf.extend_from_slice(&chunk.data);
                            }
                        }
                        if chunk.end_body {
                            ended = true;
                            break;
                        }
                    }
                    Some(service_frame::Kind::Reset(r)) => {
                        server_reset = true;
                        stream_err = Some(MusedError::gateway_text(
                            -1,
                            format!("stream reset {}: {}", r.code, r.reason),
                        ));
                        break;
                    }
                    _ => {}
                },
            }
        }

        if ended || server_reset {
            self.inner.unregister_stream(sid);
        } else {
            self.inner.reset_stream(sid, 0, 0, "download_aborted");
        }

        if let Some(e) = stream_err {
            return Err(e);
        }
        let Some(st) = status else {
            return Err(MusedError::Timeout(format!("no response for GET {path}")));
        };
        if !ended {
            return Err(MusedError::Timeout(format!(
                "download timed out before end_body for GET {path}"
            )));
        }
        if !(200..300).contains(&st) {
            return Err(MusedError::gateway_text(
                st,
                String::from_utf8_lossy(&err_preview).to_string(),
            ));
        }
        Ok(buf)
    }

    fn open_download_stream(
        &self,
        rel_path: &str,
    ) -> Result<(String, i64, mpsc::UnboundedReceiver<StreamItem>), MusedError> {
        let trimmed = rel_path.trim();
        if trimmed.is_empty() {
            return Err(MusedError::Validation(
                "rel_path must be a non-empty string".into(),
            ));
        }
        let cleaned = trimmed
            .strip_prefix("sandbox://")
            .unwrap_or(trimmed)
            .trim_start_matches('/');
        let parts: Vec<&str> = cleaned
            .split('/')
            .filter(|p| !p.is_empty() && *p != ".")
            .collect();
        if parts.is_empty() || parts.contains(&"..") {
            return Err(MusedError::Validation(format!(
                "invalid remote path: {rel_path:?}"
            )));
        }
        let encoded = parts
            .iter()
            .map(|p| url::form_urlencoded::byte_serialize(p.as_bytes()).collect::<String>())
            .collect::<Vec<_>>()
            .join("/");
        let path = format!("/media/raw/{encoded}");

        if self.inner.closed.load(Ordering::SeqCst) {
            return Err(MusedError::gateway_text(-1, "Muse gateway is closed"));
        }
        if !self.inner.alive.load(Ordering::SeqCst) {
            return Err(MusedError::gateway_text(-1, "Muse gateway disconnected"));
        }

        let mut uuid_buf = [0u8; 36];
        let request_id = Uuid::new_v4().hyphenated().encode_lower(&mut uuid_buf);
        let (tx, rx) = mpsc::unbounded_channel();
        let sid = self.inner.next_stream_id.fetch_add(1, Ordering::SeqCst);
        let frame_bytes = encode_request_frame(
            sid,
            "GET",
            &path,
            &[("x-request-id", request_id)],
            &[],
            true,
        );
        {
            let mut guard = self
                .inner
                .streams
                .lock()
                .map_err(|_| MusedError::gateway_text(-1, "stream table lock poisoned"))?;
            guard.insert(sid, tx);
        }
        if self
            .inner
            .writer_tx
            .send(WriterCommand {
                service_id: 0,
                frame_bytes,
            })
            .is_err()
        {
            self.inner.unregister_stream(sid);
            return Err(MusedError::gateway_text(-1, "Muse gateway writer closed"));
        }
        Ok((path, sid, rx))
    }

    /// Close the gateway connection and terminate background tasks.
    pub async fn close(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        self.inner.alive.store(false, Ordering::SeqCst);
        if let Ok(mut g) = self.inner.streams.lock() {
            for (_, tx) in g.drain() {
                let _ = tx.send(StreamItem::Closed("Muse gateway closed".into()));
            }
        }
        if let Some(h) = self.reader_handle.lock().await.take() {
            h.abort();
        }
        if let Some(h) = self.writer_handle.lock().await.take() {
            h.abort();
        }
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        self.inner.alive.store(false, Ordering::SeqCst);
        if let Ok(mut guard) = self.reader_handle.try_lock() {
            if let Some(h) = guard.take() {
                h.abort();
            }
        }
        if let Ok(mut guard) = self.writer_handle.try_lock() {
            if let Some(h) = guard.take() {
                h.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// Verbatim copy of the pre-fix extraction algorithm, kept as the
    /// reference for equivalence tests and the benchmark below. The only
    /// change is taking `buf` and `pending` as parameters instead of
    /// reading them from the subscription.
    fn extract_lines_old(buf: &mut Vec<u8>, pending: &mut VecDeque<Vec<u8>>) {
        while let Some(idx) = buf.iter().position(|&b| b == b'\n') {
            let line: Vec<u8> = buf.drain(..=idx).collect();
            let trimmed = &line[..line.len().saturating_sub(1)];
            if trimmed.iter().any(|b| !b.is_ascii_whitespace()) {
                pending.push_back(trimmed.to_vec());
            }
        }
    }

    fn tail_old(buf: &mut Vec<u8>) -> Option<Vec<u8>> {
        if buf.iter().any(|b| !b.is_ascii_whitespace()) {
            Some(std::mem::take(buf))
        } else {
            buf.clear();
            None
        }
    }

    fn pending_vec(lines: &NdjsonBuffer) -> Vec<Vec<u8>> {
        lines.pending.iter().map(|line| line.to_vec()).collect()
    }

    #[test]
    fn split_at_every_byte_offset_matches_old_algorithm() {
        let fixture: &[u8] = b"alpha\n  \t\r\nbeta\r\n\n  gamma  \npartial-tail";
        let expected: Vec<Vec<u8>> =
            vec![b"alpha".to_vec(), b"beta\r".to_vec(), b"  gamma  ".to_vec()];
        for split in 0..=fixture.len() {
            let mut lines = NdjsonBuffer::new(Vec::new());
            lines.push_chunk(fixture[..split].to_vec());
            lines.push_chunk(fixture[split..].to_vec());
            assert_eq!(pending_vec(&lines), expected, "split {split}");
            assert_eq!(lines.tail(), b"partial-tail", "split {split}");

            let mut old_buf: Vec<u8> = Vec::new();
            let mut old_pending: VecDeque<Vec<u8>> = VecDeque::new();
            for chunk in [&fixture[..split], &fixture[split..]] {
                if !chunk.is_empty() {
                    old_buf.extend_from_slice(chunk);
                    extract_lines_old(&mut old_buf, &mut old_pending);
                }
            }
            assert_eq!(
                old_pending.iter().cloned().collect::<Vec<_>>(),
                expected,
                "old split {split}"
            );
            assert_eq!(old_buf, lines.tail(), "old split {split}");

            assert_eq!(
                lines.drain_tail_if_any().as_deref(),
                Some(&b"partial-tail"[..]),
                "split {split}"
            );
            assert_eq!(tail_old(&mut old_buf), Some(b"partial-tail".to_vec()));
            assert_eq!(lines.drain_tail_if_any(), None, "split {split}");
            assert!(lines.tail().is_empty(), "split {split}");
        }
    }

    #[test]
    fn whitespace_only_lines_are_skipped_and_content_is_preserved() {
        let mut lines = NdjsonBuffer::new(b"\n \t\r\n\x0c\n\x0b\x0c\n  x  \n\t\n".to_vec());
        // Vertical tab is not ASCII whitespace for `u8::is_ascii_whitespace`,
        // so that line is content, exactly as the old algorithm treated it;
        // the form-feed-only line is skipped.
        assert_eq!(
            pending_vec(&lines),
            vec![b"\x0b\x0c".to_vec(), b"  x  ".to_vec()]
        );
        assert!(lines.tail().is_empty());
        assert_eq!(lines.drain_tail_if_any(), None);
    }

    #[test]
    fn crlf_retains_carriage_return() {
        let mut lines = NdjsonBuffer::new(Vec::new());
        lines.push_chunk(b"a\r\nb\nc\r".to_vec());
        assert_eq!(pending_vec(&lines), vec![b"a\r".to_vec(), b"b".to_vec()]);
        assert_eq!(lines.drain_tail_if_any().as_deref(), Some(&b"c\r"[..]));
    }

    #[test]
    fn tail_on_eof_is_preserved_or_dropped_exactly() {
        let mut lines = NdjsonBuffer::new(b"  \t\r".to_vec());
        assert_eq!(lines.drain_tail_if_any(), None);
        assert!(lines.tail().is_empty());
        lines.push_chunk(b"x\n".to_vec());
        assert_eq!(pending_vec(&lines), vec![b"x".to_vec()]);

        let mut lines = NdjsonBuffer::new(b"  tail  ".to_vec());
        assert_eq!(lines.drain_tail_if_any().as_deref(), Some(&b"  tail  "[..]));
        assert_eq!(lines.drain_tail_if_any(), None);

        let mut lines = NdjsonBuffer::new(Vec::new());
        assert_eq!(lines.drain_tail_if_any(), None);
    }

    #[test]
    fn empty_chunks_do_not_change_state() {
        let mut lines = NdjsonBuffer::new(Vec::new());
        lines.push_chunk(Vec::new());
        lines.push_chunk(b"par".to_vec());
        lines.push_chunk(Vec::new());
        assert!(lines.pending.is_empty());
        assert_eq!(lines.tail(), b"par");
        lines.push_chunk(b"tial\n".to_vec());
        lines.push_chunk(Vec::new());
        assert_eq!(pending_vec(&lines), vec![b"partial".to_vec()]);
        assert!(lines.tail().is_empty());
    }

    #[test]
    fn initial_buffer_extracts_complete_lines_and_keeps_tail() {
        let mut lines = NdjsonBuffer::new(b"a\nb\npartial".to_vec());
        assert_eq!(pending_vec(&lines), vec![b"a".to_vec(), b"b".to_vec()]);
        assert_eq!(lines.tail(), b"partial");
        assert_eq!(lines.drain_tail_if_any().as_deref(), Some(&b"partial"[..]));
    }

    #[test]
    fn long_line_in_many_chunks_is_completed_once() {
        let mut lines = NdjsonBuffer::new(Vec::new());
        for _ in 0..64 {
            lines.push_chunk(vec![b'x'; 1024]);
            assert!(lines.pending.is_empty());
        }
        lines.push_chunk(b"\nnext\n".to_vec());
        assert_eq!(lines.pending.len(), 2);
        assert_eq!(lines.pending[0].len(), 64 * 1024);
        assert_eq!(&lines.pending[1][..], &b"next"[..]);
        assert!(lines.tail().is_empty());
    }

    struct BenchCase {
        name: &'static str,
        input: Vec<u8>,
        lines: usize,
        chunk_bytes: Option<usize>,
    }

    fn repeated_lines(line_bytes: usize, lines: usize) -> Vec<u8> {
        let mut input = Vec::with_capacity(line_bytes * lines);
        for _ in 0..lines {
            let start = input.len();
            input.resize(start + line_bytes - 1, b'x');
            input.push(b'\n');
        }
        input
    }

    fn bench_cases() -> Vec<BenchCase> {
        let mut single = vec![b'x'; 4 * 1024 * 1024 - 1];
        single.push(b'\n');
        vec![
            BenchCase {
                name: "64kib_256b_lines",
                input: repeated_lines(256, 256),
                lines: 256,
                chunk_bytes: None,
            },
            BenchCase {
                name: "64kib_256b_lines_8kib_chunks",
                input: repeated_lines(256, 256),
                lines: 256,
                chunk_bytes: Some(8 * 1024),
            },
            BenchCase {
                name: "256kib_256b_lines",
                input: repeated_lines(256, 1024),
                lines: 1024,
                chunk_bytes: None,
            },
            BenchCase {
                name: "1mib_1kib_lines",
                input: repeated_lines(1024, 1024),
                lines: 1024,
                chunk_bytes: None,
            },
            BenchCase {
                name: "4mib_1kib_lines",
                input: repeated_lines(1024, 4096),
                lines: 4096,
                chunk_bytes: None,
            },
            BenchCase {
                name: "4mib_single_line_64kib_chunks",
                input: single,
                lines: 1,
                chunk_bytes: Some(64 * 1024),
            },
        ]
    }

    fn run_old(case: &BenchCase) -> (Duration, VecDeque<Vec<u8>>, Vec<u8>) {
        match case.chunk_bytes {
            None => {
                let mut buf = case.input.clone();
                let mut pending = VecDeque::new();
                let start = Instant::now();
                extract_lines_old(&mut buf, &mut pending);
                (start.elapsed(), pending, buf)
            }
            Some(chunk_bytes) => {
                let mut buf = Vec::new();
                let mut pending = VecDeque::new();
                let start = Instant::now();
                for chunk in case.input.chunks(chunk_bytes) {
                    buf.extend_from_slice(chunk);
                    extract_lines_old(&mut buf, &mut pending);
                }
                (start.elapsed(), pending, buf)
            }
        }
    }

    fn run_new(case: &BenchCase) -> (Duration, VecDeque<Vec<u8>>, Vec<u8>) {
        let mut lines = NdjsonBuffer::new(Vec::new());
        let elapsed = match case.chunk_bytes {
            None => {
                let input = case.input.clone();
                let start = Instant::now();
                lines.push_chunk(input);
                start.elapsed()
            }
            Some(chunk_bytes) => {
                let start = Instant::now();
                for chunk in case.input.chunks(chunk_bytes) {
                    lines.push_chunk(chunk.to_vec());
                }
                start.elapsed()
            }
        };
        let tail = lines.tail();
        (
            elapsed,
            lines
                .pending
                .into_iter()
                .map(|line| line.to_vec())
                .collect(),
            tail,
        )
    }

    fn median_ns(samples: &[Duration]) -> u128 {
        let mut ns: Vec<u128> = samples.iter().map(|d| d.as_nanos()).collect();
        ns.sort_unstable();
        let mid = ns.len() / 2;
        if ns.len() % 2 == 1 {
            ns[mid]
        } else {
            (ns[mid - 1] + ns[mid]) / 2
        }
    }

    /// Old-vs-new extraction benchmark on identical buffers, interleaved
    /// in-process. Run through scripts/10wh/extract-lines.py, which sets
    /// the run count and parses the BENCH lines printed here.
    #[test]
    #[ignore = "benchmark; run via scripts/10wh/extract-lines.py"]
    fn bench_extract_lines_old_vs_new() {
        let runs: usize = std::env::var("MUSED_EXTRACT_LINES_BENCH_RUNS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(15);
        assert!(runs >= 15, "benchmark needs at least 15 runs, got {runs}");
        for case in bench_cases() {
            let (_, old_pending, old_buf) = run_old(&case);
            let (_, new_pending, new_buf) = run_new(&case);
            assert_eq!(old_pending, new_pending, "{} warmup lines", case.name);
            assert_eq!(old_buf, new_buf, "{} warmup tail", case.name);
            assert_eq!(new_pending.len(), case.lines, "{} line count", case.name);

            let mut old_samples = Vec::with_capacity(runs);
            let mut new_samples = Vec::with_capacity(runs);
            for run in 0..runs {
                // Alternate the order so neither side always runs first.
                let (old, new) = if run % 2 == 0 {
                    let old = run_old(&case);
                    let new = run_new(&case);
                    (old, new)
                } else {
                    let new = run_new(&case);
                    let old = run_old(&case);
                    (old, new)
                };
                assert_eq!(old.1, new.1, "{} run {run} lines", case.name);
                assert_eq!(old.2, new.2, "{} run {run} tail", case.name);
                std::hint::black_box(&old.1);
                std::hint::black_box(&new.1);
                old_samples.push(old.0);
                new_samples.push(new.0);
            }
            let old_median = median_ns(&old_samples);
            let new_median = median_ns(&new_samples);
            println!(
                "BENCH case={} bytes={} lines={} chunk_bytes={} runs={} old_median_ns={} old_min_ns={} old_max_ns={} new_median_ns={} new_min_ns={} new_max_ns={} speedup={:.2} errors=0",
                case.name,
                case.input.len(),
                case.lines,
                case.chunk_bytes.unwrap_or(0),
                runs,
                old_median,
                old_samples.iter().min().map(|d| d.as_nanos()).unwrap_or(0),
                old_samples.iter().max().map(|d| d.as_nanos()).unwrap_or(0),
                new_median,
                new_samples.iter().min().map(|d| d.as_nanos()).unwrap_or(0),
                new_samples.iter().max().map(|d| d.as_nanos()).unwrap_or(0),
                old_median as f64 / new_median.max(1) as f64,
            );
        }
    }
    use crate::proto::{
        ApplicationRequest, BodyChunk, Header as ProtoHeader, Reset, ServiceRequest,
    };
    use std::pin::Pin;
    use std::task::{Context, Poll};

    #[test]
    fn manual_writer_encoding_matches_prost() {
        for service_id in [0, 1, 7, -3] {
            for frame_len in [
                0,
                1,
                100,
                NOISE_CHUNK_SIZE - 10,
                NOISE_CHUNK_SIZE,
                NOISE_CHUNK_SIZE + 1,
                2 * NOISE_CHUNK_SIZE + 5,
            ] {
                let frame: Vec<u8> = (0..frame_len).map(|i| (i % 251) as u8).collect();
                let mut header = Vec::new();
                encode_service_request_header(service_id, frame.len(), &mut header);
                let mut outer = header.clone();
                outer.extend_from_slice(&frame);
                let prost_outer = ServiceRequest {
                    service: service_id,
                    payload: frame.clone(),
                }
                .encode_to_vec();
                assert_eq!(outer, prost_outer, "service {service_id} len {frame_len}");
                let total = if outer.is_empty() {
                    1
                } else {
                    outer.len().div_ceil(NOISE_CHUNK_SIZE)
                } as u32;
                for chunk_id in [0, 1, -1, i64::MIN, i64::MAX] {
                    for idx in 0..total {
                        let start = idx as usize * NOISE_CHUNK_SIZE;
                        let len = NOISE_CHUNK_SIZE.min(outer.len().saturating_sub(start));
                        let mut plain = Vec::new();
                        encode_noise_transport_frame_header(chunk_id, idx, total, len, &mut plain);
                        append_outer_slice(&mut plain, &header, &frame, start, len);
                        let prost_plain = NoiseTransportFrame {
                            chunk_id: Some(chunk_id),
                            chunk_index: Some(idx),
                            total_chunks: Some(total),
                            payload: Some(outer[start..start + len].to_vec()),
                        }
                        .encode_to_vec();
                        assert_eq!(
                            plain, prost_plain,
                            "service {service_id} len {frame_len} chunk {chunk_id} idx {idx}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn manual_producer_frames_match_prost() {
        for stream_id in [0, 5, -9] {
            for (headers, body, end_body) in [
                (vec![], Vec::new(), true),
                (vec![("x-request-id", "abc")], b"{}".to_vec(), false),
                (
                    vec![
                        ("x-request-id", "abc"),
                        ("content-type", "application/json"),
                    ],
                    vec![b'x'; 70_000],
                    true,
                ),
            ] {
                let manual = encode_request_frame(
                    stream_id,
                    "POST",
                    "/chat/history?x=1",
                    &headers,
                    &body,
                    end_body,
                );
                let prost = ServiceFrame {
                    stream_id,
                    kind: Some(service_frame::Kind::Request(ApplicationRequest {
                        verb: "POST".to_string(),
                        path: "/chat/history?x=1".to_string(),
                        headers: headers
                            .iter()
                            .map(|(key, value)| ProtoHeader {
                                key: key.to_string(),
                                value: value.to_string(),
                            })
                            .collect(),
                        body,
                        end_body,
                    })),
                }
                .encode_to_vec();
                assert_eq!(manual, prost, "request sid {stream_id}");
            }
            for (data, end_body) in [
                (Vec::new(), true),
                (b"RFB".to_vec(), false),
                (vec![7u8; 100_000], false),
            ] {
                let manual = encode_body_chunk_frame(stream_id, &data, end_body);
                let prost = ServiceFrame {
                    stream_id,
                    kind: Some(service_frame::Kind::BodyChunk(BodyChunk { data, end_body })),
                }
                .encode_to_vec();
                assert_eq!(manual, prost, "body_chunk sid {stream_id}");
            }
            for (code, reason) in [(0, ""), (0, "download_aborted"), (3, "bye"), (-1, "x")] {
                let manual = encode_reset_frame(stream_id, code, reason);
                let prost = ServiceFrame {
                    stream_id,
                    kind: Some(service_frame::Kind::Reset(Reset {
                        code,
                        reason: reason.to_string(),
                    })),
                }
                .encode_to_vec();
                assert_eq!(manual, prost, "reset sid {stream_id} code {code}");
            }
        }
    }

    #[test]
    fn manual_reader_parse_matches_prost() {
        for ntf in [
            NoiseTransportFrame {
                chunk_id: Some(-42),
                chunk_index: Some(2),
                total_chunks: Some(3),
                payload: Some(b"payload".to_vec()),
            },
            NoiseTransportFrame {
                chunk_id: None,
                chunk_index: None,
                total_chunks: None,
                payload: None,
            },
            NoiseTransportFrame {
                chunk_id: Some(0),
                chunk_index: Some(0),
                total_chunks: Some(0),
                payload: Some(Vec::new()),
            },
        ] {
            let encoded = ntf.encode_to_vec();
            let parsed = parse_noise_transport_frame(&encoded).expect("fast path");
            assert_eq!(parsed.chunk_id, ntf.chunk_id.unwrap_or(0));
            assert_eq!(parsed.chunk_index, ntf.chunk_index.unwrap_or(0));
            assert_eq!(parsed.total_chunks, ntf.total_chunks.unwrap_or(1));
            assert_eq!(parsed.payload, ntf.payload.as_deref().unwrap_or(&[]));
        }
        // Reordered fields and duplicates (last wins, as prost).
        let mut reordered = Vec::new();
        put_len_field(&mut reordered, 4, b"first");
        put_tag(&mut reordered, 3, 0);
        put_varint(&mut reordered, 1);
        put_len_field(&mut reordered, 4, b"last");
        put_tag(&mut reordered, 1, 0);
        put_varint(&mut reordered, -7i64 as u64);
        let parsed = parse_noise_transport_frame(&reordered).expect("fast path");
        assert_eq!(parsed.chunk_id, -7);
        assert_eq!(parsed.total_chunks, 1);
        assert_eq!(parsed.payload, b"last");
        let prost = NoiseTransportFrame::decode(reordered.as_slice()).unwrap();
        assert_eq!(prost.payload.as_deref(), Some(&b"last"[..]));
        // Unknown fields and malformed bytes fall back to prost.
        let mut unknown = Vec::new();
        put_tag(&mut unknown, 9, 0);
        put_varint(&mut unknown, 5);
        assert!(parse_noise_transport_frame(&unknown).is_none());
        assert!(parse_noise_transport_frame(&[0x08]).is_none());
        assert!(parse_noise_transport_frame(&[0x22, 0x05, b'a']).is_none());
        assert!(parse_service_response_payload(&unknown).is_none());
        let sr = ServiceResponse {
            payload: b"frame".to_vec(),
        }
        .encode_to_vec();
        assert_eq!(parse_service_response_payload(&sr), Some(&b"frame"[..]));
        let mut rx_chunks = RxChunks::new();
        let err = decode_incoming(&[0x22, 0x05, b'a'], &mut rx_chunks, Instant::now()).unwrap_err();
        assert!(err.contains("NoiseTransportFrame decode failed"), "{err}");
    }

    #[test]
    fn decode_incoming_reassembles_out_of_order_chunks() {
        let frame = encode_body_chunk_frame(9, &vec![3u8; 100_000], false);
        let outer = ServiceResponse { payload: frame }.encode_to_vec();
        let parts: Vec<&[u8]> = outer.chunks(NOISE_CHUNK_SIZE).collect();
        assert_eq!(parts.len(), 3);
        let mut rx_chunks = RxChunks::new();
        for idx in [2usize, 0, 1] {
            let ntf = NoiseTransportFrame {
                chunk_id: Some(77),
                chunk_index: Some(idx as u32),
                total_chunks: Some(3),
                payload: Some(parts[idx].to_vec()),
            }
            .encode_to_vec();
            let decoded = decode_incoming(&ntf, &mut rx_chunks, Instant::now()).unwrap();
            if idx == 1 {
                let sf = decoded.expect("complete frame");
                assert_eq!(sf.stream_id, 9);
                match sf.kind {
                    Some(service_frame::Kind::BodyChunk(chunk)) => {
                        assert_eq!(chunk.data.len(), 100_000);
                        assert!(chunk.data.iter().all(|&b| b == 3));
                    }
                    other => panic!("unexpected kind {other:?}"),
                }
            } else {
                assert!(decoded.is_none(), "idx {idx} must be incomplete");
            }
        }
        assert!(rx_chunks.is_empty());
    }

    #[test]
    fn encrypt_into_bytes_mut_exact_truncated_and_error() {
        let exact = encrypt_into_bytes_mut(4, |out| {
            out.copy_from_slice(b"abcd");
            Ok(4)
        })
        .unwrap();
        assert_eq!(&exact[..], b"abcd");
        let truncated = encrypt_into_bytes_mut(8, |out| {
            out[..3].copy_from_slice(b"xyz");
            Ok(3)
        })
        .unwrap();
        assert_eq!(&truncated[..], b"xyz");
        let err = encrypt_into_bytes_mut(8, |_| Err(snow::Error::Input));
        assert!(err.is_err());
    }

    fn small_rx_limits() -> RxLimits {
        RxLimits {
            max_total_chunks: 4,
            max_assembly_bytes: 1024,
            max_assemblies: 8,
            max_buffered_bytes: 4096,
            ttl: Duration::from_secs(10),
        }
    }

    #[test]
    fn rx_chunks_ordered_interleaved_duplicates_and_invalid() {
        let now = Instant::now();
        let mut rx = RxChunks::with_limits(small_rx_limits());
        // Interleaved assemblies; in-order chunks append directly.
        assert!(rx.reassemble(now, 1, 2, 0, b"aaa").is_none());
        assert!(rx.reassemble(now, 2, 2, 1, b"ddd").is_none());
        // Duplicate of an appended chunk is ignored.
        assert!(rx.reassemble(now, 1, 2, 0, b"zzz").is_none());
        assert_eq!(rx.reassemble(now, 1, 2, 1, b"bbb").unwrap(), b"aaabbb");
        assert_eq!(rx.reassemble(now, 2, 2, 0, b"ccc").unwrap(), b"cccddd");
        assert!(rx.is_empty());
        assert_eq!(rx.buffered_bytes, 0);
        // Duplicate pending chunk: first copy wins.
        assert!(rx.reassemble(now, 3, 2, 1, b"xxx").is_none());
        assert!(rx.reassemble(now, 3, 2, 1, b"yyy").is_none());
        assert_eq!(rx.reassemble(now, 3, 2, 0, b"aaa").unwrap(), b"aaaxxx");
        // Invalid index / total above cap: dropped, no assembly kept.
        assert!(rx.reassemble(now, 4, 2, 2, b"bad").is_none());
        assert!(rx.reassemble(now, 4, 5, 0, b"bad").is_none());
        assert!(rx.is_empty());
        // Total mismatch replaces the abandoned assembly (id reuse).
        assert!(rx.reassemble(now, 5, 3, 0, b"aaa").is_none());
        assert!(rx.reassemble(now, 5, 2, 0, b"bbb").is_none());
        assert_eq!(rx.reassemble(now, 5, 2, 1, b"ccc").unwrap(), b"bbbccc");
        assert!(rx.is_empty());
        assert_eq!(rx.buffered_bytes, 0);
    }

    #[test]
    fn rx_chunks_caps_and_expiry() {
        let now = Instant::now();
        // Assembly-count cap: second concurrent assembly is dropped.
        let mut rx = RxChunks::with_limits(RxLimits {
            max_assemblies: 1,
            ..small_rx_limits()
        });
        assert!(rx.reassemble(now, 1, 2, 0, b"aaa").is_none());
        assert!(rx.reassemble(now, 2, 2, 0, b"bbb").is_none());
        assert_eq!(rx.map.len(), 1);
        assert_eq!(rx.reassemble(now, 1, 2, 1, b"ccc").unwrap(), b"aaaccc");
        // Per-assembly byte cap drops the whole assembly.
        let mut rx = RxChunks::with_limits(RxLimits {
            max_assembly_bytes: 10,
            ..small_rx_limits()
        });
        assert!(rx.reassemble(now, 1, 2, 0, b"aaaaaa").is_none());
        assert!(rx.reassemble(now, 1, 2, 1, b"bbbbbb").is_none());
        assert!(rx.is_empty());
        assert_eq!(rx.buffered_bytes, 0);
        // Buffered-reservation cap: a second assembly whose estimate
        // would exceed the cap is not created; the first still completes.
        let mut rx = RxChunks::with_limits(RxLimits {
            max_buffered_bytes: 15,
            ..small_rx_limits()
        });
        assert!(rx.reassemble(now, 1, 2, 0, b"aaaaaa").is_none());
        assert!(rx.reassemble(now, 2, 2, 0, b"bbbbbb").is_none());
        assert_eq!(rx.map.len(), 1);
        assert_eq!(
            rx.reassemble(now, 1, 2, 1, b"cccccc").unwrap(),
            b"aaaaaacccccc"
        );
        assert_eq!(rx.buffered_bytes, 0);
        // Idle expiry releases reserved bytes; later chunks start fresh.
        let mut rx = RxChunks::with_limits(small_rx_limits());
        assert!(rx.reassemble(now, 1, 2, 0, b"aaa").is_none());
        assert!(rx.buffered_bytes > 0);
        rx.prune_expired(now + Duration::from_secs(11));
        assert!(rx.is_empty());
        assert_eq!(rx.buffered_bytes, 0);
        let later = now + Duration::from_secs(12);
        assert!(rx.reassemble(later, 1, 2, 1, b"bbb").is_none());
        assert_eq!(rx.reassemble(later, 1, 2, 0, b"aaa").unwrap(), b"aaabbb");
    }

    #[derive(Debug, PartialEq)]
    enum WriterEvent {
        Feed(Bytes),
        Flush,
        Close,
    }

    struct RecordingSink {
        events: Arc<StdMutex<Vec<WriterEvent>>>,
        close_on_feed: Option<Arc<AtomicBool>>,
    }

    impl Sink<WsMessage> for RecordingSink {
        type Error = std::convert::Infallible;

        fn poll_ready(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn start_send(self: Pin<&mut Self>, item: WsMessage) -> Result<(), Self::Error> {
            let bytes = match item {
                WsMessage::Binary(b) => b,
                _ => Bytes::new(),
            };
            self.events.lock().unwrap().push(WriterEvent::Feed(bytes));
            if let Some(flag) = &self.close_on_feed {
                flag.store(true, Ordering::SeqCst);
            }
            Ok(())
        }

        fn poll_flush(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.events.lock().unwrap().push(WriterEvent::Flush);
            Poll::Ready(Ok(()))
        }

        fn poll_close(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.events.lock().unwrap().push(WriterEvent::Close);
            Poll::Ready(Ok(()))
        }
    }

    fn noise_pair() -> (Arc<StdMutex<snow::TransportState>>, snow::TransportState) {
        let pattern: snow::params::NoiseParams = NOISE_PATTERN.parse().unwrap();
        let initiator_builder = snow::Builder::new(pattern.clone());
        let initiator_kp = initiator_builder.generate_keypair().unwrap();
        let mut initiator = initiator_builder
            .local_private_key(&initiator_kp.private)
            .build_initiator()
            .unwrap();
        let responder_builder = snow::Builder::new(pattern);
        let responder_kp = responder_builder.generate_keypair().unwrap();
        let mut responder = responder_builder
            .local_private_key(&responder_kp.private)
            .build_responder()
            .unwrap();
        let mut buf = vec![0u8; MAX_NOISE_MSG_LEN];
        let n1 = initiator.write_message(&[], &mut buf).unwrap();
        let m1 = buf[..n1].to_vec();
        responder.read_message(&m1, &mut buf).unwrap();
        let n2 = responder.write_message(&[], &mut buf).unwrap();
        let m2 = buf[..n2].to_vec();
        initiator.read_message(&m2, &mut buf).unwrap();
        let n3 = initiator.write_message(&[], &mut buf).unwrap();
        let m3 = buf[..n3].to_vec();
        responder.read_message(&m3, &mut buf).unwrap();
        (
            Arc::new(StdMutex::new(initiator.into_transport_mode().unwrap())),
            responder.into_transport_mode().unwrap(),
        )
    }

    fn decrypt_events(
        events: &[WriterEvent],
        responder: &mut snow::TransportState,
    ) -> Vec<ServiceFrame> {
        let mut buf = vec![0u8; MAX_NOISE_MSG_LEN];
        let mut frames = Vec::new();
        let mut current: Option<(i64, u32, Vec<u8>)> = None;
        for event in events {
            let WriterEvent::Feed(ct) = event else {
                continue;
            };
            let n = responder.read_message(ct, &mut buf).unwrap();
            let ntf = NoiseTransportFrame::decode(&buf[..n]).unwrap();
            let chunk_id = ntf.chunk_id.unwrap();
            let total = ntf.total_chunks.unwrap();
            let payload = ntf.payload.unwrap();
            match &mut current {
                Some((id, _, outer)) if *id == chunk_id => outer.extend_from_slice(&payload),
                _ => {
                    assert!(current.is_none(), "interleaved chunk ids");
                    current = Some((chunk_id, total, payload));
                }
            }
            if ntf.chunk_index.unwrap() + 1 == total {
                let (_, _, outer) = current.take().unwrap();
                let sreq = ServiceRequest::decode(outer.as_slice()).unwrap();
                frames.push(ServiceFrame::decode(sreq.payload.as_slice()).unwrap());
            }
        }
        assert!(current.is_none(), "incomplete final frame");
        frames
    }

    #[tokio::test]
    async fn writer_batches_feed_then_one_flush_in_fifo_order() {
        let (initiator, mut responder) = noise_pair();
        let events = Arc::new(StdMutex::new(Vec::new()));
        let sink = RecordingSink {
            events: Arc::clone(&events),
            close_on_feed: None,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(WriterCommand {
            service_id: 1,
            frame_bytes: encode_body_chunk_frame(1, b"a", false),
        })
        .unwrap();
        tx.send(WriterCommand {
            service_id: 1,
            frame_bytes: encode_reset_frame(2, 0, "download_aborted"),
        })
        .unwrap();
        tx.send(WriterCommand {
            service_id: 3,
            frame_bytes: encode_body_chunk_frame(3, &vec![7u8; 100_000], false),
        })
        .unwrap();
        drop(tx);
        run_writer(sink, rx, initiator, Arc::new(AtomicBool::new(false))).await;
        let events = events.lock().unwrap();
        let flushes = events
            .iter()
            .filter(|e| matches!(e, WriterEvent::Flush))
            .count();
        assert_eq!(flushes, 1, "one flush per batch");
        assert!(matches!(events[events.len() - 2], WriterEvent::Flush));
        assert!(matches!(events[events.len() - 1], WriterEvent::Close));
        let frames = decrypt_events(&events, &mut responder);
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0].stream_id, 1);
        assert!(matches!(
            &frames[0].kind,
            Some(service_frame::Kind::BodyChunk(chunk)) if chunk.data == b"a"
        ));
        assert_eq!(frames[1].stream_id, 2);
        assert!(matches!(
            &frames[1].kind,
            Some(service_frame::Kind::Reset(reset)) if reset.reason == "download_aborted"
        ));
        assert_eq!(frames[2].stream_id, 3);
        assert!(matches!(
            &frames[2].kind,
            Some(service_frame::Kind::BodyChunk(chunk))
                if chunk.data.len() == 100_000 && chunk.data.iter().all(|&b| b == 7)
        ));
    }

    #[tokio::test]
    async fn writer_batch_cap_flushes_at_64_commands() {
        let (initiator, _responder) = noise_pair();
        let events = Arc::new(StdMutex::new(Vec::new()));
        let sink = RecordingSink {
            events: Arc::clone(&events),
            close_on_feed: None,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        for i in 0..100i64 {
            tx.send(WriterCommand {
                service_id: 1,
                frame_bytes: encode_body_chunk_frame(i + 1, b"x", false),
            })
            .unwrap();
        }
        drop(tx);
        run_writer(sink, rx, initiator, Arc::new(AtomicBool::new(false))).await;
        let events = events.lock().unwrap();
        let mut feeds_before_flush = Vec::new();
        let mut feeds = 0;
        for event in events.iter() {
            match event {
                WriterEvent::Feed(_) => feeds += 1,
                WriterEvent::Flush => {
                    feeds_before_flush.push(feeds);
                    feeds = 0;
                }
                WriterEvent::Close => {}
            }
        }
        assert_eq!(feeds_before_flush, vec![64, 36]);
    }

    #[tokio::test]
    async fn writer_close_suppresses_next_command_but_flushes_fed() {
        let (initiator, _responder) = noise_pair();
        let events = Arc::new(StdMutex::new(Vec::new()));
        let sink = RecordingSink {
            events: Arc::clone(&events),
            close_on_feed: None,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(WriterCommand {
            service_id: 1,
            frame_bytes: encode_body_chunk_frame(1, b"a", false),
        })
        .unwrap();
        drop(tx);
        run_writer(sink, rx, initiator, Arc::new(AtomicBool::new(true))).await;
        assert_eq!(*events.lock().unwrap(), vec![WriterEvent::Close]);

        let (initiator, _responder) = noise_pair();
        let closed = Arc::new(AtomicBool::new(false));
        let events = Arc::new(StdMutex::new(Vec::new()));
        let sink = RecordingSink {
            events: Arc::clone(&events),
            close_on_feed: Some(Arc::clone(&closed)),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        for i in 0..3i64 {
            tx.send(WriterCommand {
                service_id: 1,
                frame_bytes: encode_body_chunk_frame(i + 1, b"x", false),
            })
            .unwrap();
        }
        drop(tx);
        run_writer(sink, rx, initiator, closed).await;
        let events = events.lock().unwrap();
        assert_eq!(events.len(), 3, "feed + flush + close");
        assert!(matches!(events[0], WriterEvent::Feed(_)));
        assert!(matches!(events[1], WriterEvent::Flush));
        assert!(matches!(events[2], WriterEvent::Close));
    }
}
