//! Zero-Node Chromium CDP attach-first login, manual cookie import, logout, and Muse VM wake helpers.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures_util::stream::FuturesUnordered;
use futures_util::{SinkExt, StreamExt};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

use crate::config::{
    atomic_write_text, ensure_private_dir, env_int, file_lock, home_from_env, load_config_at,
    resolve_cookies_path, resolve_paths, EnvMap, MusedPaths, DEFAULT_ACCOUNT,
};
use crate::error::MusedError;
use crate::gateway::{
    build_no_redirect_http_client, fetch_access_token_with_base, fetch_access_token_with_cookies,
    fetch_session_info_with_base, fetch_session_info_with_cookies, hatch_headers, load_cookies,
    merge_cookie_header, parse_set_cookie_headers, ConnectAuthState, Gateway, GatewayEndpoints,
    SetCookieUpdate, MUSE_BASE_URL,
};

pub const MUSE_LOGIN_URL: &str = "https://muse.ai/";
pub const MUSE_WAKE_URL: &str = "https://muse.ai/api/hatch/vm/wake";

/// Cookie poll tick while waiting for sign-in. Local CDP only, so a
/// 250ms tick costs little and notices a completed login up to 1.25s
/// sooner than the historical flat 1.5s sleep after every poll.
const CDP_POLL_INTERVAL: Duration = Duration::from_millis(250);
const CDP_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(20);
const DEFAULT_CDP_PORTS: &[u16] = &[9222];

/// Single normalized cookie entry persisted in `accounts/default/auth.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CookieRecord {
    pub name: String,
    pub value: String,
    pub domain: String,
    pub path: String,
    #[serde(default)]
    pub expires: Option<f64>,
    #[serde(rename = "httpOnly", default)]
    pub http_only: bool,
    #[serde(default = "default_true")]
    pub secure: bool,
    #[serde(rename = "sameSite", skip_serializing_if = "Option::is_none", default)]
    pub same_site: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Versioned `auth.json` payload stored at `~/.config/mused/accounts/default/auth.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AuthStorePayload {
    pub version: u32,
    pub account: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub vm_id: Option<String>,
    pub updated_at: String,
    pub cookies: Vec<CookieRecord>,
}

/// Result of a CDP or manual login operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoginResult {
    pub ok: bool,
    pub method: String,
    pub auth_file: PathBuf,
    pub cookie_count: usize,
    pub verified: bool,
    pub vm_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cdp_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub browser: Option<PathBuf>,
}

/// Result of `logout`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogoutResult {
    pub ok: bool,
    pub removed: bool,
    pub removed_backup: bool,
    pub auth_file: PathBuf,
}

/// Result of `refresh_cookies`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshResult {
    pub ok: bool,
    pub refreshed: bool,
    pub persisted: bool,
    pub auth_file: PathBuf,
    pub updated_cookies: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_in_days: Option<f64>,
    pub updated_at: String,
}

/// Default background cookie keep-alive refresh threshold in hours (`MUSED_COOKIE_REFRESH_HOURS`).
pub const DEFAULT_COOKIE_REFRESH_HOURS: i64 = 6;

/// Handle for a background cookie keep-alive task; stops the task cleanly on drop or `.stop()`.
pub struct CookieKeepaliveHandle {
    stop_tx: Option<tokio::sync::watch::Sender<bool>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl CookieKeepaliveHandle {
    pub fn stop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(h) = self.task.take() {
            h.abort();
        }
    }
}

impl Drop for CookieKeepaliveHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Status callback for CDP login progress messages.
pub type StatusCallback = Arc<dyn Fn(&str) + Send + Sync>;

/// Options for [`login_via_cdp`].
#[derive(Clone)]
pub struct CdpLoginOptions {
    pub browser_path: Option<PathBuf>,
    pub cdp_url: Option<String>,
    pub attach_existing: bool,
    pub timeout: Duration,
    pub verify: bool,
    pub env: Option<EnvMap>,
    pub on_status: Option<StatusCallback>,
    /// Override `muse.ai` base URL for verification in tests.
    pub base_url_override: Option<String>,
}

impl Default for CdpLoginOptions {
    fn default() -> Self {
        Self {
            browser_path: None,
            cdp_url: None,
            attach_existing: true,
            timeout: Duration::from_secs(300),
            verify: true,
            env: None,
            on_status: None,
            base_url_override: None,
        }
    }
}

fn ps_net_cookie_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r#"(?i)System\.Net\.Cookie\s*\(\s*["']([^"']*)["']\s*,\s*["']([^"']*)["'](?:\s*,\s*["']([^"']*)["'](?:\s*,\s*["']([^"']*)["'])?)?\s*\)"#,
        )
        .unwrap()
    })
}

fn ps_header_cookie_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r#"(?i)["']cookie["']\s*=\s*["']([^"']*)["']"#).unwrap())
}

fn curl_cmd_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?im)^\s*curl(?:\.exe)?\b").unwrap())
}

fn curl_header_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)(?:^|\s)(?:-H|--header)(?:=|\s+)(?:\$)?(?:['"]([^'"]*)['"])"#).unwrap()
    })
}

fn curl_b_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"(?i)(?:^|\s)(?:-b|--cookie)(?:=|\s+)(?:\$)?(?:['"]([^'"]*)['"])"#).unwrap()
    })
}

/// Return true on Linux when neither `DISPLAY` nor `WAYLAND_DISPLAY` is set.
pub fn is_headless_environment(env: Option<&EnvMap>) -> bool {
    #[cfg(target_os = "linux")]
    {
        let get = |k: &str| match env {
            Some(m) => m.get(k).cloned(),
            None => std::env::var(k).ok(),
        };
        let display = get("DISPLAY")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let wayland = get("WAYLAND_DISPLAY")
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        display.is_empty() && wayland.is_empty()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = env;
        false
    }
}

fn which_in_path(cmd: &str, env: Option<&EnvMap>) -> Option<PathBuf> {
    let path_var = match env {
        Some(m) => m.get("PATH").cloned(),
        None => std::env::var("PATH").ok(),
    }?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(cmd);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

/// Locate an installed Chromium-based browser across Linux, macOS, and Windows.
pub fn discover_chromium_browser(
    override_path: Option<&Path>,
    env: Option<&EnvMap>,
) -> Option<PathBuf> {
    if let Some(p) = override_path {
        if p.is_file() {
            return Some(p.to_path_buf());
        }
        if let Some(s) = p.to_str() {
            return which_in_path(s, env);
        }
        return None;
    }

    #[cfg(target_os = "macos")]
    {
        let home = home_from_env(env);
        let app_suffixes = [
            "Google Chrome.app/Contents/MacOS/Google Chrome",
            "Brave Browser.app/Contents/MacOS/Brave Browser",
            "Microsoft Edge.app/Contents/MacOS/Microsoft Edge",
            "Chromium.app/Contents/MacOS/Chromium",
            "Arc.app/Contents/MacOS/Arc",
            "Vivaldi.app/Contents/MacOS/Vivaldi",
        ];
        for root in [PathBuf::from("/Applications"), home.join("Applications")] {
            for suffix in app_suffixes {
                let p = root.join(suffix);
                if p.is_file() {
                    return Some(p);
                }
            }
        }
        for cmd in [
            "google-chrome",
            "chromium",
            "brave-browser",
            "microsoft-edge",
        ] {
            if let Some(p) = which_in_path(cmd, env) {
                return Some(p);
            }
        }
        None
    }

    #[cfg(target_os = "windows")]
    {
        for cmd in [
            "chrome.exe",
            "chrome",
            "msedge.exe",
            "msedge",
            "brave.exe",
            "brave",
            "chromium.exe",
            "chromium",
        ] {
            if let Some(p) = which_in_path(cmd, env) {
                return Some(p);
            }
        }
        let get = |k: &str| match env {
            Some(m) => m.get(k).cloned(),
            None => std::env::var(k).ok(),
        };
        let mut roots = Vec::new();
        roots.push(PathBuf::from(
            get("PROGRAMFILES").unwrap_or_else(|| r"C:\Program Files".to_string()),
        ));
        roots.push(PathBuf::from(
            get("PROGRAMFILES(X86)").unwrap_or_else(|| r"C:\Program Files (x86)".to_string()),
        ));
        if let Some(local) = get("LOCALAPPDATA") {
            roots.push(PathBuf::from(local));
        }
        let rels = [
            "Google\\Chrome\\Application\\chrome.exe",
            "BraveSoftware\\Brave-Browser\\Application\\brave.exe",
            "Microsoft\\Edge\\Application\\msedge.exe",
            "Chromium\\Application\\chrome.exe",
        ];
        for r in roots {
            for rel in rels {
                let p = r.join(rel);
                if p.is_file() {
                    return Some(p);
                }
            }
        }
        None
    }

    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    {
        for cmd in [
            "google-chrome",
            "google-chrome-stable",
            "chromium",
            "chromium-browser",
            "brave-browser",
            "brave-browser-stable",
            "microsoft-edge",
            "microsoft-edge-stable",
            "vivaldi",
        ] {
            if let Some(p) = which_in_path(cmd, env) {
                return Some(p);
            }
        }
        for abs in [
            "/usr/bin/google-chrome",
            "/usr/bin/google-chrome-stable",
            "/usr/bin/chromium",
            "/usr/bin/chromium-browser",
            "/usr/bin/brave-browser",
            "/usr/bin/microsoft-edge",
            "/snap/bin/chromium",
            "/var/lib/flatpak/exports/bin/com.google.Chrome",
            "/var/lib/flatpak/exports/bin/org.chromium.Chromium",
            "/var/lib/flatpak/exports/bin/com.brave.Browser",
        ] {
            let p = PathBuf::from(abs);
            if p.is_file() {
                return Some(p);
            }
        }
        None
    }
}

fn is_muse_domain(domain: &str) -> bool {
    let cleaned = domain.trim().trim_start_matches('.').to_ascii_lowercase();
    cleaned.is_empty()
        || cleaned == "muse.ai"
        || cleaned == "metaaivm.com"
        || cleaned.ends_with(".muse.ai")
        || cleaned.ends_with(".metaaivm.com")
}

fn clean_field(s: &str) -> String {
    s.replace(['\r', '\n'], "").replace('\t', " ")
}

#[allow(clippy::too_many_arguments)]
fn normalize_cookie(
    name: &str,
    value: &str,
    domain: Option<&str>,
    path: Option<&str>,
    expires: Option<f64>,
    http_only: bool,
    secure: bool,
    same_site: Option<String>,
) -> Option<CookieRecord> {
    let n = clean_field(name).trim().to_string();
    if n.is_empty() || n.chars().any(char::is_whitespace) {
        return None;
    }
    let v = clean_field(value).trim().to_string();
    let d = domain
        .map(|s| clean_field(s).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| ".muse.ai".to_string());
    let p = path
        .map(|s| clean_field(s).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "/".to_string());
    let exp = expires.filter(|e| e.is_finite() && *e > 0.0);
    Some(CookieRecord {
        name: n,
        value: v,
        domain: d,
        path: p,
        expires: exp,
        http_only,
        secure,
        same_site,
    })
}

fn dedupe_cookies(cookies: Vec<CookieRecord>) -> Vec<CookieRecord> {
    let mut order: Vec<(String, String, String)> = Vec::new();
    let mut map: HashMap<(String, String, String), CookieRecord> = HashMap::new();
    for c in cookies {
        let key = (
            c.name.clone(),
            c.domain.to_ascii_lowercase(),
            c.path.clone(),
        );
        if !map.contains_key(&key) {
            order.push(key.clone());
        }
        map.insert(key, c);
    }
    order.into_iter().filter_map(|k| map.remove(&k)).collect()
}

fn strip_cookie_prefix(s: &str) -> &str {
    let trimmed = s.trim();
    if trimmed.len() >= 7 && trimmed[..6].eq_ignore_ascii_case("cookie") {
        let rest = trimmed[6..].trim_start();
        if let Some(after) = rest.strip_prefix(':') {
            return after.trim_start();
        }
    }
    trimmed
}

fn parse_cookie_pair_string(header_value: &str) -> Vec<CookieRecord> {
    let cleaned = strip_cookie_prefix(header_value);
    let mut out = Vec::new();
    for seg in cleaned.split(';') {
        let part = seg.trim();
        let Some((name, val)) = part.split_once('=') else {
            continue;
        };
        if let Some(c) = normalize_cookie(name, val, None, None, None, false, true, None) {
            out.push(c);
        }
    }
    out
}

fn parse_cookie_value_obj(obj: &serde_json::Map<String, Value>) -> Option<CookieRecord> {
    let domain = obj.get("domain").and_then(|v| v.as_str());
    if let Some(d) = domain {
        if !is_muse_domain(d) {
            return None;
        }
    }
    let name = obj.get("name").and_then(|v| v.as_str())?;
    let val = match obj.get("value")? {
        Value::String(s) => s.clone(),
        Value::Null => return None,
        other => other.to_string(),
    };
    let path = obj.get("path").and_then(|v| v.as_str());
    let expires = obj
        .get("expires")
        .or_else(|| obj.get("expirationDate"))
        .and_then(|v| v.as_f64());
    let http_only = obj
        .get("httpOnly")
        .or_else(|| obj.get("http_only"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let secure = obj.get("secure").and_then(|v| v.as_bool()).unwrap_or(true);
    let same_site = obj
        .get("sameSite")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    normalize_cookie(
        name, &val, domain, path, expires, http_only, secure, same_site,
    )
}

fn parse_json_cookie_jar(raw: &str) -> Option<Vec<CookieRecord>> {
    let parsed: Value = serde_json::from_str(raw).ok()?;
    let mut items = Vec::new();
    match parsed {
        Value::Object(map) => {
            if let Some(nested) = map.get("cookies") {
                match nested {
                    Value::Array(arr) => {
                        for item in arr {
                            if let Some(obj) = item.as_object() {
                                if let Some(c) = parse_cookie_value_obj(obj) {
                                    items.push(c);
                                }
                            }
                        }
                        return Some(dedupe_cookies(items));
                    }
                    Value::Object(cmap) => {
                        for (k, v) in cmap {
                            if !v.is_null() && !v.is_object() && !v.is_array() {
                                let vs = match v {
                                    Value::String(s) => s.clone(),
                                    other => other.to_string(),
                                };
                                if let Some(c) =
                                    normalize_cookie(k, &vs, None, None, None, false, true, None)
                                {
                                    items.push(c);
                                }
                            }
                        }
                        return Some(dedupe_cookies(items));
                    }
                    _ => {}
                }
            }
            for (k, v) in map {
                if !v.is_null() && !v.is_object() && !v.is_array() {
                    let vs = match v {
                        Value::String(s) => s,
                        other => other.to_string(),
                    };
                    if let Some(c) = normalize_cookie(&k, &vs, None, None, None, false, true, None)
                    {
                        items.push(c);
                    }
                }
            }
            Some(dedupe_cookies(items))
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(obj) = item.as_object() {
                    if let Some(c) = parse_cookie_value_obj(obj) {
                        items.push(c);
                    }
                }
            }
            Some(dedupe_cookies(items))
        }
        _ => None,
    }
}

fn parse_netscape_cookie_jar(raw: &str) -> Vec<CookieRecord> {
    let mut items = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.trim().is_empty() {
            continue;
        }
        let leading = trimmed.trim_start();
        let (http_only, entry) =
            if leading.len() >= 10 && leading[..10].eq_ignore_ascii_case("#httponly_") {
                (true, &leading[10..])
            } else if leading.starts_with('#') {
                continue;
            } else {
                (false, leading)
            };
        let cols: Vec<&str> = entry.split('\t').collect();
        if cols.len() < 7 {
            continue;
        }
        let domain = cols[0].trim();
        let path = cols[2].trim();
        let secure = cols[3].trim().eq_ignore_ascii_case("true");
        let expires = cols[4].trim().parse::<f64>().ok();
        let name = cols[5].trim();
        let value = cols[6].trim();
        if domain.is_empty() || name.is_empty() || !is_muse_domain(domain) {
            continue;
        }
        if let Some(c) = normalize_cookie(
            name,
            value,
            Some(domain),
            Some(path),
            expires,
            http_only,
            secure,
            None,
        ) {
            items.push(c);
        }
    }
    dedupe_cookies(items)
}

fn parse_curl_cookies(raw: &str) -> Vec<CookieRecord> {
    let mut text = raw.to_string();
    if text.contains("^\"") || text.contains("^\n") || text.contains("^\r\n") {
        text = text.replace("^\r\n", " ").replace("^\n", " ");
        for ch in ['&', '|', '<', '>', '^', '"', '%'] {
            text = text.replace(&format!("^{ch}"), &ch.to_string());
        }
    }
    text = text
        .replace("\\\r\n", " ")
        .replace("\\\n", " ")
        .replace("`\r\n", " ")
        .replace("`\n", " ");

    let mut cookie_strings = Vec::new();
    for caps in curl_header_re().captures_iter(&text) {
        let val = caps[1].trim();
        if val.len() >= 7 && val[..6].eq_ignore_ascii_case("cookie") {
            cookie_strings.push(val.to_string());
        }
    }
    for caps in curl_b_re().captures_iter(&text) {
        let val = caps[1].trim();
        if val.contains('=') {
            cookie_strings.push(val.to_string());
        }
    }

    let mut items = Vec::new();
    for cs in cookie_strings {
        items.extend(parse_cookie_pair_string(&cs));
    }
    dedupe_cookies(items)
}

fn parse_powershell_cookies(raw: &str) -> Vec<CookieRecord> {
    let mut items = Vec::new();
    for caps in ps_net_cookie_re().captures_iter(raw) {
        let name = &caps[1];
        let value = &caps[2];
        let path = caps.get(3).map(|m| m.as_str()).unwrap_or("/");
        let domain = caps.get(4).map(|m| m.as_str()).unwrap_or(".muse.ai");
        if !is_muse_domain(domain) {
            continue;
        }
        if let Some(c) = normalize_cookie(
            name,
            value,
            Some(domain),
            Some(path),
            None,
            false,
            true,
            None,
        ) {
            items.push(c);
        }
    }
    for caps in ps_header_cookie_re().captures_iter(raw) {
        items.extend(parse_cookie_pair_string(&caps[1]));
    }
    dedupe_cookies(items)
}

/// Parse Muse cookies from JSON, Netscape `#HttpOnly_`, bash/cmd/PowerShell `curl`,
/// PowerShell `Invoke-WebRequest`, or raw `Cookie:` headers.
pub fn parse_manual_cookies(raw: &str) -> Result<Vec<CookieRecord>, MusedError> {
    let stripped = raw.trim();
    if stripped.is_empty() {
        return Ok(Vec::new());
    }

    if stripped.starts_with('{') || stripped.starts_with('[') {
        if let Some(parsed) = parse_json_cookie_jar(stripped) {
            return Ok(parsed);
        }
    }

    let netscape = parse_netscape_cookie_jar(stripped);
    if !netscape.is_empty() {
        return Ok(netscape);
    }

    if curl_cmd_re().is_match(stripped) {
        let curl_items = parse_curl_cookies(stripped);
        if !curl_items.is_empty() {
            return Ok(curl_items);
        }
    }

    let lower = stripped.to_ascii_lowercase();
    if lower.contains("system.net.cookie")
        || lower.contains("invoke-webrequest")
        || ps_header_cookie_re().is_match(stripped)
    {
        let ps_items = parse_powershell_cookies(stripped);
        if !ps_items.is_empty() {
            return Ok(ps_items);
        }
    }

    let cookie_lines: Vec<&str> = stripped
        .lines()
        .map(str::trim)
        .filter(|l| {
            l.len() >= 7
                && l[..6].eq_ignore_ascii_case("cookie")
                && l[6..].trim_start().starts_with(':')
        })
        .collect();
    if !cookie_lines.is_empty() {
        let mut items = Vec::new();
        for l in cookie_lines {
            items.extend(parse_cookie_pair_string(l));
        }
        return Ok(dedupe_cookies(items));
    }

    let mut bare = Vec::new();
    for line in stripped.lines() {
        let mut candidate = line.trim();
        if candidate.is_empty() || candidate.starts_with('#') {
            continue;
        }
        if candidate.len() >= 2
            && ((candidate.starts_with('"') && candidate.ends_with('"'))
                || (candidate.starts_with('\'') && candidate.ends_with('\'')))
        {
            candidate = &candidate[1..candidate.len() - 1];
        }
        bare.extend(parse_cookie_pair_string(candidate));
    }
    Ok(dedupe_cookies(bare))
}

fn extract_hatch_sess(jar: &[CookieRecord]) -> Option<&str> {
    jar.iter()
        .find(|c| c.name == "hatch_sess" && !c.value.trim().is_empty())
        .map(|c| c.value.as_str())
}

fn jar_to_cookie_header(jar: &[CookieRecord]) -> String {
    jar.iter()
        .map(|c| format!("{}={}", c.name, c.value))
        .collect::<Vec<_>>()
        .join("; ")
}

/// Save normalized cookies atomically (`0600`) to `accounts/default/auth.json` (backing up prior file
/// to `.bak` during save and removing stale `.bak` when `clean_backup == true`).
pub fn save_auth_file(
    cookies: &[CookieRecord],
    vm_id: Option<&str>,
    env: Option<&EnvMap>,
) -> Result<PathBuf, MusedError> {
    save_auth_file_opts(cookies, vm_id, env, true)
}

fn save_auth_file_opts(
    cookies: &[CookieRecord],
    vm_id: Option<&str>,
    env: Option<&EnvMap>,
    clean_backup: bool,
) -> Result<PathBuf, MusedError> {
    let paths = resolve_paths(env);
    let deduped = dedupe_cookies(cookies.to_vec());
    if extract_hatch_sess(&deduped).is_none() {
        return Err(MusedError::Auth(
            "Missing required 'hatch_sess' cookie; existing credentials file was not modified."
                .into(),
        ));
    }

    let payload = AuthStorePayload {
        version: 1,
        account: DEFAULT_ACCOUNT.to_string(),
        vm_id: vm_id.map(str::to_string),
        updated_at: Utc::now().to_rfc3339(),
        cookies: deduped,
    };
    let mut formatted = serde_json::to_string_pretty(&payload)
        .map_err(|e| MusedError::Config(format!("failed to serialize auth.json: {e}")))?;
    formatted.push('\n');

    if let Some(parent) = paths.auth_file.parent() {
        ensure_private_dir(parent)?;
        if parent
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            == Some("accounts")
        {
            if let Some(gp) = parent.parent() {
                ensure_private_dir(gp)?;
            }
        }
    }

    let bak_path = PathBuf::from(format!("{}.bak", paths.auth_file.display()));
    file_lock(&paths.auth_file, || {
        if paths.auth_file.exists() {
            if let Ok(existing) = fs::read_to_string(&paths.auth_file) {
                let _ = atomic_write_text(&bak_path, &existing, true);
            }
        }
        atomic_write_text(&paths.auth_file, &formatted, true)
    })?;

    if clean_backup {
        let _ = fs::remove_file(&bak_path);
    }

    Ok(paths.auth_file)
}

fn is_loopback_host(host: &str) -> bool {
    matches!(
        host.trim()
            .trim_matches(['[', ']'])
            .to_ascii_lowercase()
            .as_str(),
        "127.0.0.1" | "localhost" | "::1"
    )
}

/// Accept ONLY loopback `ws://127.0.0.1:<port>/...`, `ws://localhost:<port>/...`, or `ws://[::1]:<port>/...`.
pub fn validate_cdp_ws_url(ws_url: &str, expected_port: Option<u16>) -> Result<String, MusedError> {
    let parsed = Url::parse(ws_url).map_err(|_| {
        MusedError::Auth(format!(
            "Refusing malformed DevTools WebSocket URL: {ws_url:?}"
        ))
    })?;
    let host = parsed.host_str().unwrap_or("");
    let port = parsed.port();
    if parsed.scheme() != "ws"
        || !is_loopback_host(host)
        || port.is_none()
        || (expected_port.is_some() && port != expected_port)
    {
        return Err(MusedError::Auth(format!(
            "Refusing unexpected DevTools WebSocket URL (expected loopback ws://): {ws_url:?}"
        )));
    }
    Ok(ws_url.to_string())
}

async fn resolve_cdp_ws_from_http(
    http: &reqwest::Client,
    host: &str,
    port: u16,
    timeout: Duration,
) -> Result<Option<String>, MusedError> {
    if !is_loopback_host(host) {
        return Err(MusedError::Auth(format!(
            "Refusing non-loopback CDP endpoint host: {host:?}"
        )));
    }
    let url_host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    let url = format!("http://{url_host}:{port}/json/version");
    let Ok(resp) = http.get(&url).timeout(timeout).send().await else {
        return Ok(None);
    };
    if resp.status().as_u16() != 200 {
        return Ok(None);
    }
    let Ok(payload) = resp.json::<Value>().await else {
        return Ok(None);
    };
    let Some(ws_url) = payload
        .get("webSocketDebuggerUrl")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Ok(None);
    };
    Ok(Some(validate_cdp_ws_url(ws_url, Some(port))?))
}

/// Resolve an explicit `--cdp-url` (`http://` or `ws://`) into a validated loopback WebSocket URL.
pub async fn resolve_explicit_cdp_url(raw: &str) -> Result<String, MusedError> {
    let cleaned = raw.trim();
    if cleaned.is_empty() {
        return Err(MusedError::Auth("CDP URL must be non-empty.".into()));
    }
    let with_scheme = if cleaned.contains("://") {
        cleaned.to_string()
    } else {
        format!("http://{cleaned}")
    };
    let parsed = Url::parse(&with_scheme)
        .map_err(|_| MusedError::Auth(format!("Malformed CDP URL: {raw:?}")))?;
    let host = parsed.host_str().unwrap_or("");
    if !is_loopback_host(host) {
        return Err(MusedError::Auth(format!(
            "Refusing non-loopback CDP URL (must use 127.0.0.1, localhost, or ::1): {raw:?}"
        )));
    }
    match parsed.scheme() {
        "ws" => validate_cdp_ws_url(&with_scheme, parsed.port()),
        "http" => {
            let port = parsed.port().unwrap_or(9222);
            let http = build_no_redirect_http_client()?;
            resolve_cdp_ws_from_http(&http, host, port, Duration::from_secs(2))
                .await?
                .ok_or_else(|| {
                    MusedError::Auth(format!(
                        "Could not reach a running browser DevTools endpoint at {with_scheme}."
                    ))
                })
        }
        _ => Err(MusedError::Auth(format!(
            "Unsupported CDP URL scheme (expected http:// or ws://): {raw:?}"
        ))),
    }
}

fn devtools_active_port_candidates(env: Option<&EnvMap>) -> Vec<PathBuf> {
    let home = home_from_env(env);
    let mut out = Vec::new();
    #[cfg(target_os = "macos")]
    {
        let base = home.join("Library").join("Application Support");
        for rel in [
            &["Google", "Chrome"][..],
            &["Google", "Chrome Beta"][..],
            &["Google", "Chrome Canary"][..],
            &["BraveSoftware", "Brave-Browser"][..],
            &["Microsoft Edge"][..],
            &["Chromium"][..],
            &["Arc", "User Data"][..],
        ] {
            let mut p = base.clone();
            for seg in rel {
                p.push(seg);
            }
            out.push(p.join("DevToolsActivePort"));
        }
    }
    #[cfg(target_os = "windows")]
    {
        let local = env
            .and_then(|m| m.get("LOCALAPPDATA").cloned())
            .or_else(|| std::env::var("LOCALAPPDATA").ok())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("AppData").join("Local"));
        for rel in [
            &["Google", "Chrome", "User Data"][..],
            &["BraveSoftware", "Brave-Browser", "User Data"][..],
            &["Microsoft", "Edge", "User Data"][..],
            &["Chromium", "User Data"][..],
        ] {
            let mut p = local.clone();
            for seg in rel {
                p.push(seg);
            }
            out.push(p.join("DevToolsActivePort"));
        }
    }
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    {
        let base = env
            .and_then(|m| m.get("XDG_CONFIG_HOME").cloned())
            .or_else(|| std::env::var("XDG_CONFIG_HOME").ok())
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".config"));
        for rel in [
            &["google-chrome"][..],
            &["chromium"][..],
            &["BraveSoftware", "Brave-Browser"][..],
            &["microsoft-edge"][..],
        ] {
            let mut p = base.clone();
            for seg in rel {
                p.push(seg);
            }
            out.push(p.join("DevToolsActivePort"));
        }
    }
    out
}

async fn tcp_port_open(port: u16) -> bool {
    // Async connect: the blocking `connect_timeout` used to stall the
    // executor thread for up to 250ms per dead candidate.
    tokio::time::timeout(
        Duration::from_millis(250),
        tokio::net::TcpStream::connect(("127.0.0.1", port)),
    )
    .await
    .is_ok_and(|res| res.is_ok())
}

/// Probe one discovery candidate exactly as the historical sequential
/// scan did: open-port check, `/json/version`, then the
/// `DevToolsActivePort` ws-path fallback. `None` is a miss.
async fn probe_cdp_candidate(
    http: &reqwest::Client,
    port: u16,
    ws_path: Option<String>,
) -> Option<String> {
    if !tcp_port_open(port).await {
        return None;
    }
    if let Ok(Some(ws_url)) =
        resolve_cdp_ws_from_http(http, "127.0.0.1", port, Duration::from_millis(400)).await
    {
        return Some(ws_url);
    }
    if let Some(path) = ws_path {
        let candidate_ws = format!("ws://127.0.0.1:{port}{path}");
        if let Ok(valid) = validate_cdp_ws_url(&candidate_ws, Some(port)) {
            return Some(valid);
        }
    }
    None
}

/// Detect an already-running local Chromium browser with remote debugging enabled.
pub async fn discover_running_cdp(env: Option<&EnvMap>) -> Option<String> {
    let mut seen_ports = HashSet::new();
    let mut candidates: Vec<(u16, Option<String>)> = Vec::new();

    for active_port_file in devtools_active_port_candidates(env) {
        if !active_port_file.is_file() {
            continue;
        }
        let Ok(text) = fs::read_to_string(&active_port_file) else {
            continue;
        };
        let lines: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();
        if lines.is_empty() {
            continue;
        }
        let Ok(port) = lines[0].parse::<u16>() else {
            continue;
        };
        if port == 0 || !seen_ports.insert(port) {
            continue;
        }
        let ws_path = lines
            .get(1)
            .filter(|p| p.starts_with('/'))
            .map(|p| (*p).to_string());
        candidates.push((port, ws_path));
    }

    for &port in DEFAULT_CDP_PORTS {
        if seen_ports.insert(port) {
            candidates.push((port, None));
        }
    }

    let http = build_no_redirect_http_client().ok()?;
    // Probe every candidate concurrently (dead ports and slow
    // `/json/version` replies no longer serialize), but keep the
    // historical candidate priority: return the first hit in
    // candidate order, as soon as every higher-priority candidate is
    // known to miss. A slow low-priority candidate never delays a
    // higher-priority hit.
    let total = candidates.len();
    let mut probes: FuturesUnordered<_> = candidates
        .into_iter()
        .enumerate()
        .map(|(idx, (port, ws_path))| {
            let http = http.clone();
            async move { (idx, probe_cdp_candidate(&http, port, ws_path).await) }
        })
        .collect();
    let mut results: Vec<Option<Option<String>>> = vec![None; total];
    let mut next_unresolved = 0usize;
    while let Some((idx, hit)) = probes.next().await {
        results[idx] = Some(hit);
        while next_unresolved < total {
            match &results[next_unresolved] {
                Some(Some(ws_url)) => return Some(ws_url.clone()),
                Some(None) => next_unresolved += 1,
                None => break,
            }
        }
    }
    None
}

async fn cdp_call<S>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
    req_id: u64,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, MusedError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let payload = json!({ "id": req_id, "method": method, "params": params }).to_string();
    ws.send(WsMessage::Text(payload.into()))
        .await
        .map_err(|e| MusedError::Auth(format!("CDP {method} send failed: {e}")))?;

    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(MusedError::Timeout(format!(
                "CDP {method} timed out waiting for response id={req_id}"
            )));
        }
        let msg = tokio::time::timeout(deadline - now, ws.next())
            .await
            .map_err(|_| MusedError::Timeout(format!("CDP {method} timed out")))?;
        match msg {
            Some(Ok(WsMessage::Text(txt))) => {
                if let Ok(val) = serde_json::from_str::<Value>(&txt) {
                    if val.get("id").and_then(|v| v.as_u64()) == Some(req_id) {
                        return Ok(val);
                    }
                }
            }
            Some(Ok(WsMessage::Binary(b))) => {
                if let Ok(val) = serde_json::from_slice::<Value>(&b) {
                    if val.get("id").and_then(|v| v.as_u64()) == Some(req_id) {
                        return Ok(val);
                    }
                }
            }
            Some(Ok(WsMessage::Ping(p))) => {
                let _ = ws.send(WsMessage::Pong(p)).await;
            }
            Some(Ok(WsMessage::Close(_))) | None => {
                return Err(MusedError::Auth(
                    "Lost DevTools connection to browser".into(),
                ));
            }
            Some(Ok(_)) => continue,
            Some(Err(e)) => {
                return Err(MusedError::Auth(format!(
                    "Lost DevTools connection to browser: {e}"
                )));
            }
        }
    }
}

fn find_free_port() -> Result<u16, MusedError> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

fn terminate_child(child: &mut Child) {
    if let Ok(Some(_)) = child.try_wait() {
        return;
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn read_stderr_tail(stderr_path: Option<&Path>) -> String {
    let Some(path) = stderr_path else {
        return String::new();
    };
    let Ok(text) = fs::read_to_string(path) else {
        return String::new();
    };
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect();
    if lines.is_empty() {
        return String::new();
    }
    let start = lines.len().saturating_sub(3);
    lines[start..].join(" | ").chars().take(300).collect()
}

async fn verify_cookie_header(
    cookie_header: &str,
    base_url: &str,
) -> Result<Option<String>, MusedError> {
    let http = build_no_redirect_http_client()?;
    // `auth/check` and `api/session` are independent (both take only
    // the cookie header), so join them instead of serializing two
    // round trips. Error precedence is unchanged: an auth/check
    // failure wins, then the session result decides as before.
    let (access, session) = tokio::join!(
        fetch_access_token_with_base(&http, base_url, cookie_header),
        fetch_session_info_with_base(&http, base_url, cookie_header)
    );
    access?;
    match session {
        Ok(info) => Ok(info
            .get("vm_id")
            .and_then(|v| v.as_str())
            .map(str::to_string)),
        Err(MusedError::VMUnavailable(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Sign in to Muse via CDP: attach to a running debug browser first, else launch an isolated Chromium window.
pub async fn login_via_cdp(opts: CdpLoginOptions) -> Result<LoginResult, MusedError> {
    let emit = |msg: &str| {
        if let Some(cb) = &opts.on_status {
            cb(msg);
        }
    };
    let base_url = opts.base_url_override.as_deref().unwrap_or(MUSE_BASE_URL);

    let env_cdp = opts
        .env
        .as_ref()
        .and_then(|m| m.get("MUSED_CDP_URL").cloned())
        .or_else(|| std::env::var("MUSED_CDP_URL").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let explicit_cdp = opts
        .cdp_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(env_cdp);

    let attached_ws_url = if let Some(raw) = explicit_cdp {
        Some(resolve_explicit_cdp_url(&raw).await?)
    } else if opts.attach_existing && opts.browser_path.is_none() {
        discover_running_cdp(opts.env.as_ref()).await
    } else {
        None
    };

    let attached_existing = attached_ws_url.is_some();
    let deadline = Instant::now() + opts.timeout.max(Duration::from_millis(50));
    let mut child: Option<Child> = None;
    let mut _temp_profile: Option<TempDir> = None;
    let mut stderr_log_path: Option<PathBuf> = None;
    let mut launched_browser: Option<PathBuf> = None;
    let mut target_id: Option<String> = None;
    let mut req_id = 0u64;

    let ws_url = if let Some(url) = attached_ws_url.clone() {
        url
    } else {
        if is_headless_environment(opts.env.as_ref()) {
            return Err(MusedError::HeadlessEnvironment(
                "No graphical display detected (DISPLAY and WAYLAND_DISPLAY are unset). Use 'mused login --manual' to paste cookies or pass --cdp-url for a tunneled browser.".into(),
            ));
        }

        let browser = discover_chromium_browser(opts.browser_path.as_deref(), opts.env.as_ref())
            .ok_or_else(|| {
                if let Some(p) = &opts.browser_path {
                    MusedError::BrowserNotFound(format!(
                        "Specified Chromium browser not found: {}. Check --browser or use 'mused login --manual'.",
                        p.display()
                    ))
                } else {
                    MusedError::BrowserNotFound(
                        "No Chromium-based browser (Chrome, Chromium, Brave, Edge) was found. Pass --browser <path>, --cdp-url <url>, or use 'mused login --manual'.".into(),
                    )
                }
            })?;

        let port = find_free_port()?;
        let profile = tempfile::Builder::new()
            .prefix("mused-cdp-profile-")
            .tempdir()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(profile.path(), fs::Permissions::from_mode(0o700));
        }
        let log_path = profile.path().join("browser-stderr.log");
        let stderr_file = File::create(&log_path)?;

        let mut cmd = Command::new(&browser);
        cmd.arg(format!("--remote-debugging-port={port}"))
            .arg(format!("--user-data-dir={}", profile.path().display()))
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg("--disable-default-apps")
            .arg("--disable-sync");
        #[cfg(target_os = "macos")]
        cmd.arg("--use-mock-keychain");
        #[cfg(target_os = "linux")]
        cmd.arg("--password-store=basic");
        cmd.arg("--new-window")
            .arg(MUSE_LOGIN_URL)
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr_file));

        emit(&format!(
            "Launching {} for Muse sign-in...",
            browser
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("browser")
        ));

        let mut proc_handle = cmd.spawn().map_err(|e| {
            MusedError::Auth(format!(
                "Failed to launch browser {}: {e}",
                browser.display()
            ))
        })?;

        let http = build_no_redirect_http_client()?;
        let disc_deadline = deadline.min(Instant::now() + CDP_DISCOVERY_TIMEOUT);
        let mut found_ws = None;
        while Instant::now() < disc_deadline {
            if let Ok(Some(_)) = proc_handle.try_wait() {
                let tail = read_stderr_tail(Some(&log_path));
                let suffix = if tail.is_empty() {
                    String::new()
                } else {
                    format!(" (browser stderr: {tail})")
                };
                return Err(MusedError::Auth(format!(
                    "Browser exited before DevTools debugging endpoint became ready.{suffix}"
                )));
            }
            if let Ok(Some(u)) =
                resolve_cdp_ws_from_http(&http, "127.0.0.1", port, Duration::from_secs(2)).await
            {
                found_ws = Some(u);
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        let Some(u) = found_ws else {
            terminate_child(&mut proc_handle);
            let tail = read_stderr_tail(Some(&log_path));
            let suffix = if tail.is_empty() {
                String::new()
            } else {
                format!(" (browser stderr: {tail})")
            };
            return Err(MusedError::Auth(format!(
                "Timed out waiting for browser DevTools endpoint on port {port}.{suffix}"
            )));
        };

        launched_browser = Some(browser);
        child = Some(proc_handle);
        stderr_log_path = Some(log_path);
        _temp_profile = Some(profile);
        u
    };

    let (mut ws, _) = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async(&ws_url),
    )
    .await
    .map_err(|_| MusedError::Auth("Timed out connecting to browser DevTools WebSocket".into()))?
    .map_err(|e| MusedError::Auth(format!("Failed to connect to CDP WebSocket: {e}")))?;

    if attached_existing {
        req_id += 1;
        if let Ok(resp) = cdp_call(
            &mut ws,
            req_id,
            "Target.createTarget",
            json!({ "url": MUSE_LOGIN_URL }),
            Duration::from_secs(5),
        )
        .await
        {
            if let Some(tid) = resp
                .get("result")
                .and_then(|r| r.get("targetId"))
                .and_then(|v| v.as_str())
            {
                target_id = Some(tid.to_string());
                req_id += 1;
                let _ = cdp_call(
                    &mut ws,
                    req_id,
                    "Target.activateTarget",
                    json!({ "targetId": tid }),
                    Duration::from_secs(2),
                )
                .await;
            }
        }
        emit(&format!(
            "Attached to running browser and opened {MUSE_LOGIN_URL} in a new tab. Waiting for Muse sign-in..."
        ));
    } else {
        emit("Waiting for Muse sign-in in browser window...");
    }

    let mut use_network_fallback = false;
    let mut last_failed_header: Option<String> = None;
    let mut last_auth_error: Option<MusedError> = None;

    let outcome = loop {
        if Instant::now() >= deadline {
            if let Some(err) = last_auth_error {
                break Err(err);
            }
            break Err(MusedError::Auth(format!(
                "Timed out after {}s waiting for Muse sign-in.",
                opts.timeout.as_secs()
            )));
        }

        if let Some(ref mut proc_handle) = child {
            if let Ok(Some(_)) = proc_handle.try_wait() {
                let tail = read_stderr_tail(stderr_log_path.as_deref());
                let suffix = if tail.is_empty() {
                    String::new()
                } else {
                    format!(" ({tail})")
                };
                break Err(MusedError::Auth(format!(
                    "Browser was closed before Muse sign-in completed.{suffix}"
                )));
            }
        }

        req_id += 1;
        let method = if use_network_fallback {
            "Network.getAllCookies"
        } else {
            "Storage.getCookies"
        };
        let mut resp =
            match cdp_call(&mut ws, req_id, method, json!({}), Duration::from_secs(5)).await {
                Ok(v) => v,
                Err(MusedError::Timeout(_)) => {
                    tokio::time::sleep(
                        CDP_POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
                    )
                    .await;
                    continue;
                }
                Err(e) => break Err(e),
            };

        if resp.get("error").is_some() && !use_network_fallback {
            use_network_fallback = true;
            req_id += 1;
            resp = match cdp_call(
                &mut ws,
                req_id,
                "Network.getAllCookies",
                json!({}),
                Duration::from_secs(5),
            )
            .await
            {
                Ok(v) => v,
                Err(MusedError::Timeout(_)) => {
                    tokio::time::sleep(
                        CDP_POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
                    )
                    .await;
                    continue;
                }
                Err(e) => break Err(e),
            };
        }

        let raw_cookies = resp
            .get("result")
            .and_then(|r| r.get("cookies"))
            .and_then(|c| c.as_array())
            .cloned()
            .unwrap_or_default();

        let mut muse_cookies = Vec::new();
        for item in raw_cookies {
            if let Some(obj) = item.as_object() {
                if let Some(c) = parse_cookie_value_obj(obj) {
                    muse_cookies.push(c);
                }
            }
        }
        muse_cookies = dedupe_cookies(muse_cookies);

        if extract_hatch_sess(&muse_cookies).is_some() {
            let cookie_header = jar_to_cookie_header(&muse_cookies);
            if last_failed_header.as_deref() != Some(cookie_header.as_str()) {
                let mut vm_id = None;
                if opts.verify {
                    emit("Detected Muse session cookie; verifying...");
                    match verify_cookie_header(&cookie_header, base_url).await {
                        Ok(id) => vm_id = id,
                        Err(e @ MusedError::Auth(_)) => {
                            last_failed_header = Some(cookie_header);
                            last_auth_error = Some(e);
                            tokio::time::sleep(
                                CDP_POLL_INTERVAL
                                    .min(deadline.saturating_duration_since(Instant::now())),
                            )
                            .await;
                            continue;
                        }
                        Err(e) => break Err(e),
                    }
                }

                let cookie_count = muse_cookies.len();
                let auth_file = match save_auth_file_opts(
                    &muse_cookies,
                    vm_id.as_deref(),
                    opts.env.as_ref(),
                    opts.verify,
                ) {
                    Ok(p) => p,
                    Err(e) => break Err(e),
                };

                // NEVER close an attached user browser! Only close an isolated browser we launched.
                if !attached_existing {
                    req_id += 1;
                    let _ = cdp_call(
                        &mut ws,
                        req_id,
                        "Browser.close",
                        json!({}),
                        Duration::from_secs(1),
                    )
                    .await;
                }

                break Ok(LoginResult {
                    ok: true,
                    method: if attached_existing {
                        "cdp_attach".to_string()
                    } else {
                        "cdp".to_string()
                    },
                    auth_file,
                    cookie_count,
                    verified: opts.verify,
                    vm_id,
                    cdp_url: if attached_existing {
                        Some(ws_url.clone())
                    } else {
                        None
                    },
                    target_id: target_id.clone(),
                    browser: launched_browser.clone(),
                });
            }
        }

        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            continue;
        }
        tokio::time::sleep(CDP_POLL_INTERVAL.min(rem)).await;
    };

    let _ = ws.close(None).await;
    if let Some(ref mut proc_handle) = child {
        terminate_child(proc_handle);
    }
    outcome
}

/// Import Muse cookies from manual input, optionally verify, and save atomically (`0600`).
pub async fn login_manual(
    raw: &str,
    verify: bool,
    env: Option<&EnvMap>,
) -> Result<LoginResult, MusedError> {
    login_manual_with_base(raw, verify, env, MUSE_BASE_URL).await
}

pub async fn login_manual_with_base(
    raw: &str,
    verify: bool,
    env: Option<&EnvMap>,
    base_url: &str,
) -> Result<LoginResult, MusedError> {
    let jar = parse_manual_cookies(raw)?;
    if extract_hatch_sess(&jar).is_none() {
        return Err(MusedError::Auth(
            "No 'hatch_sess' cookie found in input. Paste a Cookie header, Copy as cURL, Netscape cookies.txt, or JSON cookie export from muse.ai.".into(),
        ));
    }

    let vm_id = if verify {
        verify_cookie_header(&jar_to_cookie_header(&jar), base_url).await?
    } else {
        None
    };

    let cookie_count = jar.len();
    let auth_file = save_auth_file_opts(&jar, vm_id.as_deref(), env, verify)?;

    Ok(LoginResult {
        ok: true,
        method: "manual".to_string(),
        auth_file,
        cookie_count,
        verified: verify,
        vm_id,
        cdp_url: None,
        target_id: None,
        browser: None,
    })
}

/// Delete only the primary `auth.json` (and `auth.json.bak`), preserving any legacy `cookies.txt`.
pub fn logout(env: Option<&EnvMap>) -> Result<LogoutResult, MusedError> {
    let paths = resolve_paths(env);
    let primary = paths.auth_file;
    let bak = PathBuf::from(format!("{}.bak", primary.display()));

    let mut removed = false;
    let mut removed_backup = false;
    if primary.exists() {
        fs::remove_file(&primary)?;
        removed = true;
    }
    if bak.exists() {
        fs::remove_file(&bak)?;
        removed_backup = true;
    }

    Ok(LogoutResult {
        ok: true,
        removed,
        removed_backup,
        auth_file: primary,
    })
}

/// Outcome of one coalesced auth persist: whether the file was written,
/// plus the timestamps of the resulting on-disk payload, returned so
/// callers never re-read/re-parse `auth.json` just to report them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersistOutcome {
    pub persisted: bool,
    pub updated_at: Option<DateTime<Utc>>,
    pub hatch_expires: Option<DateTime<Utc>>,
}

fn payload_timestamps(
    payload: &AuthStorePayload,
) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    let updated_at = DateTime::parse_from_rfc3339(&payload.updated_at)
        .ok()
        .map(|dt| dt.with_timezone(&Utc));
    let hatch_exp = payload
        .cookies
        .iter()
        .find(|c| c.name == "hatch_sess")
        .and_then(|c| c.expires)
        .filter(|e| e.is_finite() && *e > 0.0)
        .and_then(|secs| DateTime::<Utc>::from_timestamp(secs as i64, 0));
    (updated_at, hatch_exp)
}

/// Merge rotated `Set-Cookie` updates and/or a discovered `vm_id` into an
/// existing JSON `auth.json` with ONE lock/read/atomic-write (0600, fsync
/// via `atomic_write_text`), however many connect-chain legs produced them.
///
/// Semantics preserved from the former per-leg persists: legacy non-JSON
/// files are untouched; a cookie merge that would leave no `hatch_sess` is
/// dropped (a `vm_id` change in the same call still writes); `updated_at`
/// is bumped only when a cookie actually changed, never for a vm_id-only
/// write. Crash ordering: nothing is durable until this single atomic
/// rename, which never tears the previous file.
pub fn persist_auth_updates(
    cookies_path: &Path,
    updates: &[SetCookieUpdate],
    vm_id: Option<&str>,
) -> Result<PersistOutcome, MusedError> {
    let valid_updates: Vec<&SetCookieUpdate> = updates
        .iter()
        .filter(|u| !u.max_age_zero && !u.value.is_empty())
        .collect();
    let clean_vm = vm_id.map(str::trim).filter(|v| !v.is_empty());
    if valid_updates.is_empty() && clean_vm.is_none() {
        // Nothing to write: report current timestamps with one unlocked
        // read (the same read the old re-read-after-persist performed).
        let (updated_at, hatch_expires) = auth_cookie_timestamps(cookies_path);
        return Ok(PersistOutcome {
            persisted: false,
            updated_at,
            hatch_expires,
        });
    }
    if !cookies_path.exists() {
        return Ok(PersistOutcome {
            persisted: false,
            updated_at: None,
            hatch_expires: None,
        });
    }

    file_lock(cookies_path, || {
        let unchanged = PersistOutcome {
            persisted: false,
            updated_at: None,
            hatch_expires: None,
        };
        let Ok(raw) = fs::read_to_string(cookies_path) else {
            return Ok(unchanged);
        };
        let trimmed = raw.trim();
        if !trimmed.starts_with('{') {
            // Preserve legacy Netscape cookies.txt or raw Cookie files untouched.
            return Ok(unchanged);
        }
        let Ok(mut payload) = serde_json::from_str::<AuthStorePayload>(trimmed) else {
            return Ok(unchanged);
        };

        // Cookie merge is dropped entirely when it cannot leave a
        // hatch_sess behind (former per-leg behavior); vm_id may still write.
        let merge_cookies = extract_hatch_sess(&payload.cookies).is_some()
            || valid_updates.iter().any(|u| u.name == "hatch_sess");
        let mut cookie_changed = false;
        if merge_cookies {
            for upd in &valid_updates {
                let existing_idx = payload.cookies.iter().position(|c| c.name == upd.name);
                let prev = existing_idx.map(|i| payload.cookies[i].clone());

                let value_changed = prev.as_ref().is_none_or(|p| p.value != upd.value);
                let expiry_extended = match (prev.as_ref().and_then(|p| p.expires), upd.expires) {
                    (Some(old_exp), Some(new_exp)) => new_exp - old_exp > 3600.0,
                    (None, Some(_)) => true,
                    _ => false,
                };

                let replacement = CookieRecord {
                    name: upd.name.clone(),
                    value: upd.value.clone(),
                    domain: upd
                        .domain
                        .clone()
                        .or_else(|| prev.as_ref().map(|p| p.domain.clone()))
                        .unwrap_or_else(|| ".muse.ai".to_string()),
                    path: upd
                        .path
                        .clone()
                        .or_else(|| prev.as_ref().map(|p| p.path.clone()))
                        .unwrap_or_else(|| "/".to_string()),
                    expires: upd
                        .expires
                        .or_else(|| prev.as_ref().and_then(|p| p.expires)),
                    http_only: upd.http_only || prev.as_ref().is_some_and(|p| p.http_only),
                    secure: upd.secure || prev.as_ref().is_none_or(|p| p.secure),
                    same_site: upd
                        .same_site
                        .clone()
                        .or_else(|| prev.as_ref().and_then(|p| p.same_site.clone())),
                };

                if value_changed || expiry_extended {
                    // Remove all older entries with the same cookie name so we never emit
                    // duplicate conflicting `hatch_sess=...` values across `.muse.ai` vs `muse.ai`.
                    payload.cookies.retain(|c| c.name != upd.name);
                    payload.cookies.push(replacement);
                    cookie_changed = true;
                }
            }
            if extract_hatch_sess(&payload.cookies).is_none() {
                cookie_changed = false;
            }
        }

        let vm_changed = clean_vm.is_some_and(|vm| payload.vm_id.as_deref() != Some(vm));
        if !cookie_changed && !vm_changed {
            let (updated_at, hatch_expires) = payload_timestamps(&payload);
            return Ok(PersistOutcome {
                persisted: false,
                updated_at,
                hatch_expires,
            });
        }
        if vm_changed {
            payload.vm_id = clean_vm.map(str::to_string);
        }
        if cookie_changed {
            payload.updated_at = Utc::now().to_rfc3339();
        }
        let mut formatted = serde_json::to_string_pretty(&payload)
            .map_err(|e| MusedError::Config(format!("failed to serialize auth.json: {e}")))?;
        formatted.push('\n');
        atomic_write_text(cookies_path, &formatted, true)?;
        let (updated_at, hatch_expires) = payload_timestamps(&payload);
        Ok(PersistOutcome {
            persisted: true,
            updated_at,
            hatch_expires,
        })
    })
}

/// Merge freshly rotated `Set-Cookie` updates into an existing JSON `auth.json` atomically (`0600`).
///
/// Returns `Ok(true)` if the file was updated on disk, or `Ok(false)` if `cookies_path` is not a
/// JSON `auth.json` file or no cookie value/expiry meaningfully changed.
pub fn persist_refreshed_cookies(
    cookies_path: &Path,
    updates: &[SetCookieUpdate],
) -> Result<bool, MusedError> {
    Ok(persist_auth_updates(cookies_path, updates, None)?.persisted)
}

/// Read the cached `vm_id` stored in a JSON `auth.json` file, if present.
pub fn auth_stored_vm_id(cookies_path: &Path) -> Option<String> {
    let raw = fs::read_to_string(cookies_path).ok()?;
    let payload: AuthStorePayload = serde_json::from_str(raw.trim()).ok()?;
    payload
        .vm_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Persist a discovered `vm_id` into an existing JSON `auth.json` atomically (`0600`)
/// so subsequent gateway connections skip the extra `GET /api/session` round-trip.
pub fn persist_auth_vm_id(cookies_path: &Path, vm_id: &str) -> Result<bool, MusedError> {
    Ok(persist_auth_updates(cookies_path, &[], Some(vm_id))?.persisted)
}

/// Inspect `(updated_at, hatch_sess_expires_at)` from a stored JSON `auth.json`.
pub fn auth_cookie_timestamps(
    cookies_path: &Path,
) -> (Option<DateTime<Utc>>, Option<DateTime<Utc>>) {
    let Ok(raw) = fs::read_to_string(cookies_path) else {
        return (None, None);
    };
    let Ok(payload) = serde_json::from_str::<AuthStorePayload>(raw.trim()) else {
        return (None, None);
    };
    payload_timestamps(&payload)
}

/// Proactively validate and renew saved Muse session cookies via `POST /api/auth/check`,
/// persisting any rotated `Set-Cookie` (such as a fresh 30-day `hatch_sess`) to `auth.json`.
pub async fn refresh_cookies(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    base_url_override: Option<&str>,
) -> Result<RefreshResult, MusedError> {
    let cookies_path = resolve_cookies_path(Some(paths), env);
    if !cookies_path.exists() {
        return Err(MusedError::Auth(format!(
            "Cookies file not found: {}. Run 'mused login' first.",
            cookies_path.display()
        )));
    }
    let cookies = load_cookies(&cookies_path)?;
    let http = build_no_redirect_http_client()?;
    let base_url = base_url_override.unwrap_or(MUSE_BASE_URL);
    let (_token, updates) = fetch_access_token_with_cookies(&http, base_url, &cookies).await?;

    let updated_cookies: Vec<String> = updates.iter().map(|u| u.name.clone()).collect();
    // One coalesced write off the async path; timestamps come back with
    // the outcome instead of a second read/parse of auth.json.
    let outcome = {
        let path = cookies_path.clone();
        tokio::task::spawn_blocking(move || persist_auth_updates(&path, &updates, None))
            .await
            .map_err(|e| MusedError::Config(format!("cookie persist task failed: {e}")))??
    };
    let persisted = outcome.persisted;
    let (updated_dt, hatch_exp) = (outcome.updated_at, outcome.hatch_expires);
    let now = Utc::now();
    let expires_at = hatch_exp.map(|dt| dt.to_rfc3339());
    let expires_in_days = hatch_exp.map(|dt| {
        let secs = (dt - now).num_seconds() as f64;
        ((secs / 86400.0) * 10.0).round() / 10.0
    });

    Ok(RefreshResult {
        ok: true,
        refreshed: !updated_cookies.is_empty(),
        persisted,
        auth_file: cookies_path,
        updated_cookies,
        expires_at,
        expires_in_days,
        updated_at: updated_dt.unwrap_or(now).to_rfc3339(),
    })
}

/// Spawn a lightweight background keep-alive task for long-running servers (`mused acp` / `mused mcp`)
/// that silently renews `hatch_sess` via `POST /api/auth/check` whenever `auth.json` hasn't been
/// refreshed within `MUSED_COOKIE_REFRESH_HOURS` (default: 6 hours; set `0` to disable).
pub fn spawn_cookie_keepalive(paths: MusedPaths, env: Option<EnvMap>) -> CookieKeepaliveHandle {
    let refresh_hours = env_int(
        "MUSED_COOKIE_REFRESH_HOURS",
        DEFAULT_COOKIE_REFRESH_HOURS,
        env.as_ref(),
    );
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    if refresh_hours <= 0 {
        return CookieKeepaliveHandle {
            stop_tx: Some(stop_tx),
            task: None,
        };
    }

    let threshold = chrono::Duration::hours(refresh_hours.clamp(1, 24 * 14));
    let poll_interval = Duration::from_secs(30 * 60);

    let task = tokio::spawn(async move {
        // Check shortly after startup (after initial handshake settles), then every 30 min.
        let mut initial_delay = true;
        loop {
            let sleep_dur = if initial_delay {
                initial_delay = false;
                Duration::from_secs(60)
            } else {
                poll_interval
            };
            tokio::select! {
                _ = tokio::time::sleep(sleep_dur) => {}
                res = stop_rx.changed() => {
                    if res.is_err() || *stop_rx.borrow() {
                        break;
                    }
                    continue;
                }
            }

            let cookies_path = resolve_cookies_path(Some(&paths), env.as_ref());
            if !cookies_path.exists() {
                continue;
            }
            let (updated_at, _) = auth_cookie_timestamps(&cookies_path);
            let due = match updated_at {
                Some(ts) => Utc::now().signed_duration_since(ts) >= threshold,
                None => true,
            };
            if due {
                match refresh_cookies(&paths, env.as_ref(), None).await {
                    Ok(res) => {
                        if res.persisted {
                            tracing::debug!(
                                updated_cookies = ?res.updated_cookies,
                                expires_at = ?res.expires_at,
                                "background keep-alive refreshed Muse session cookies"
                            );
                        }
                    }
                    Err(e) => {
                        tracing::debug!(error = %e, "background cookie keep-alive skipped/failed");
                    }
                }
            }
        }
    });

    CookieKeepaliveHandle {
        stop_tx: Some(stop_tx),
        task: Some(task),
    }
}

/// Validate saved Muse cookies against `/api/auth/check`, automatically persisting any
/// rotated `Set-Cookie` headers back to `auth.json`, and return the fresh bearer `access_token`.
pub async fn validate_cookies_with_token(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
) -> Result<String, MusedError> {
    validate_cookies_with_token_and_endpoints(paths, env, &GatewayEndpoints::default()).await
}

/// [`validate_cookies_with_token`] against explicit endpoints.
pub async fn validate_cookies_with_token_and_endpoints(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    endpoints: &GatewayEndpoints,
) -> Result<String, MusedError> {
    Ok(validate_cookies_state(paths, env, endpoints).await?.token)
}

/// Validate cookies and return the token plus any rotated cookie header, so
/// callers can cache both and skip the next `/api/auth/check` entirely.
pub(crate) async fn validate_cookies_state(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    endpoints: &GatewayEndpoints,
) -> Result<ConnectAuthState, MusedError> {
    let cookies_path = resolve_cookies_path(Some(paths), env);
    if !cookies_path.exists() {
        return Err(MusedError::Auth(format!(
            "Cookies file not found: {}. Run 'mused login' first.",
            cookies_path.display()
        )));
    }
    let cookies = load_cookies(&cookies_path)?;
    let http = build_no_redirect_http_client()?;
    let (token, updates) =
        fetch_access_token_with_cookies(&http, &endpoints.base_url, &cookies).await?;
    let rotated = if updates.is_empty() {
        None
    } else {
        let merged = merge_cookie_header(&cookies, &updates);
        let _ = persist_refreshed_cookies(&cookies_path, &updates);
        Some(merged)
    };
    Ok(ConnectAuthState::new(token, rotated))
}

/// Validate saved Muse cookies against `/api/auth/check` without panicking,
/// automatically persisting any rotated `Set-Cookie` headers back to `auth.json`.
pub async fn check_cookies_valid(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
) -> (bool, Option<String>) {
    match validate_cookies_with_token(paths, env).await {
        Ok(_) => (true, None),
        Err(e) => (false, Some(e.to_string())),
    }
}

/// Wake-readiness poll backoff: 250ms doubling to a 3s cap, so a VM that
/// comes up quickly is noticed in ~250ms instead of after a flat 3s sleep,
/// while a long boot still polls at most every 3s.
pub(crate) struct WakePollBackoff {
    next: Duration,
}

impl WakePollBackoff {
    pub(crate) fn new() -> Self {
        Self {
            next: Duration::from_millis(250),
        }
    }

    /// Sleep duration before the next poll, capped by the deadline.
    pub(crate) fn wait(&mut self, deadline: Instant) -> Duration {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let wait = self.next.min(remaining);
        self.next = (self.next * 2).min(Duration::from_secs(3));
        wait
    }
}

/// Fetch a fresh access token, merging/persisting any rotated cookies into
/// `cookies`. Returns the token; sets `cookies_rotated` on rotation.
async fn refresh_access_token(
    http: &reqwest::Client,
    endpoints: &GatewayEndpoints,
    cookies: &mut String,
    cookies_path: &Path,
    cookies_rotated: &mut bool,
) -> Result<String, MusedError> {
    let (token, updates) =
        fetch_access_token_with_cookies(http, &endpoints.base_url, cookies).await?;
    if !updates.is_empty() {
        *cookies = merge_cookie_header(cookies, &updates);
        *cookies_rotated = true;
        let _ = persist_refreshed_cookies(cookies_path, &updates);
    }
    Ok(token)
}

/// Send an HTTPS wake request for the user's Muse VM and optionally wait until ready.
pub async fn wake_vm(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    wait_ready: bool,
    timeout: Duration,
) -> Result<Value, MusedError> {
    wake_vm_with_endpoints(
        paths,
        env,
        wait_ready,
        timeout,
        &GatewayEndpoints::default(),
    )
    .await
}

/// [`wake_vm`] against explicit endpoints.
pub async fn wake_vm_with_endpoints(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    wait_ready: bool,
    timeout: Duration,
    endpoints: &GatewayEndpoints,
) -> Result<Value, MusedError> {
    Ok(
        wake_vm_state(paths, env, wait_ready, timeout, endpoints, None)
            .await?
            .0,
    )
}

/// Wake the VM, reusing `initial_state`'s token when supplied (no repeat
/// `/api/auth/check`; a stale token is refreshed once on session/wake 401)
/// and returning the token/cookies the wake ended with for caching.
/// The returned JSON is identical to [`wake_vm`]'s.
pub(crate) async fn wake_vm_state(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    wait_ready: bool,
    timeout: Duration,
    endpoints: &GatewayEndpoints,
    initial_state: Option<ConnectAuthState>,
) -> Result<(Value, Option<ConnectAuthState>), MusedError> {
    let cfg = load_config_at(paths, env)?;
    let cookies_path = resolve_cookies_path(Some(paths), env);
    if !cookies_path.exists() {
        return Err(MusedError::Auth(format!(
            "Cookies file not found: {}. Run 'mused login' first.",
            cookies_path.display()
        )));
    }
    let mut cookies_rotated = initial_state
        .as_ref()
        .is_some_and(|state| state.cookies.is_some());
    let mut cookies = match initial_state
        .as_ref()
        .and_then(|state| state.cookies.clone())
    {
        Some(rotated) => rotated,
        None => load_cookies(&cookies_path)?,
    };
    let http = build_no_redirect_http_client()?;
    // A supplied token is reused as-is; only a missing token authenticates
    // up front. `fresh_token` tracks whether this call already validated,
    // so a stale supplied token gets exactly one refresh retry.
    let mut fresh_token = false;
    let mut access_token = match initial_state.as_ref() {
        Some(state) if !state.token.is_empty() => state.token.clone(),
        _ => {
            fresh_token = true;
            refresh_access_token(
                &http,
                endpoints,
                &mut cookies,
                &cookies_path,
                &mut cookies_rotated,
            )
            .await?
        }
    };

    let vm_id = match cfg
        .get("vm_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| auth_stored_vm_id(&cookies_path))
    {
        Some(id) => id,
        None => {
            let info =
                match fetch_session_info_with_cookies(&http, &endpoints.base_url, &cookies).await {
                    Ok((info, updates)) => {
                        if !updates.is_empty() {
                            cookies = merge_cookie_header(&cookies, &updates);
                            cookies_rotated = true;
                            let _ = persist_refreshed_cookies(&cookies_path, &updates);
                        }
                        info
                    }
                    Err(MusedError::Auth(_)) if !fresh_token => {
                        access_token = refresh_access_token(
                            &http,
                            endpoints,
                            &mut cookies,
                            &cookies_path,
                            &mut cookies_rotated,
                        )
                        .await?;
                        fresh_token = true;
                        let (info, updates) =
                            fetch_session_info_with_cookies(&http, &endpoints.base_url, &cookies)
                                .await?;
                        if !updates.is_empty() {
                            cookies = merge_cookie_header(&cookies, &updates);
                            cookies_rotated = true;
                            let _ = persist_refreshed_cookies(&cookies_path, &updates);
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
            let _ = persist_auth_vm_id(&cookies_path, &discovered);
            discovered
        }
    };

    // One wake POST, with a single stale-token refresh retry on 401 when
    // the token came from the caller's cache rather than this call.
    let (status, body) = loop {
        let resp = http
            .post(format!(
                "{}/api/hatch/vm/wake",
                endpoints.base_url.trim_end_matches('/')
            ))
            .headers(hatch_headers(&cookies, Some(&access_token)))
            .json(&json!({ "vm_id": vm_id, "retry_count": 0 }))
            .send()
            .await
            .map_err(|e| MusedError::gateway_text(-1, format!("wake request failed: {e}")))?;
        let status = resp.status().as_u16();
        if (300..400).contains(&status) {
            return Err(MusedError::Auth(format!(
                "wake request -> unexpected redirect (HTTP {status}); refusing to follow it with Muse session cookies"
            )));
        }
        let wake_updates = parse_set_cookie_headers(resp.headers(), Utc::now());
        if !wake_updates.is_empty() {
            cookies = merge_cookie_header(&cookies, &wake_updates);
            cookies_rotated = true;
            let _ = persist_refreshed_cookies(&cookies_path, &wake_updates);
        }
        let text = resp.text().await.unwrap_or_default();
        let body: Value = serde_json::from_str(&text)
            .unwrap_or_else(|_| Value::String(text.chars().take(300).collect()));
        if status == 401 && !fresh_token {
            access_token = refresh_access_token(
                &http,
                endpoints,
                &mut cookies,
                &cookies_path,
                &mut cookies_rotated,
            )
            .await?;
            fresh_token = true;
            continue;
        }
        break (status, body);
    };
    if !(200..300).contains(&status) {
        return Err(MusedError::Gateway {
            status: status as i32,
            payload: body,
        });
    }

    let mut state = ConnectAuthState::new(access_token, cookies_rotated.then(|| cookies.clone()));
    let mut ready = false;
    if wait_ready {
        let deadline = Instant::now() + timeout;
        let mut backoff = WakePollBackoff::new();
        loop {
            let (result, outcome_state) = Gateway::connect_with_endpoints_outcome(
                &cookies,
                Some(&cookies_path),
                Some(&vm_id),
                Some(&state.token),
                None,
                endpoints,
            )
            .await;
            if let Some(outcome) = outcome_state {
                if outcome.cookies.is_some() {
                    cookies = outcome.cookies.clone().unwrap_or_else(|| cookies.clone());
                }
                state = outcome;
            }
            match result {
                Ok(gw) => {
                    gw.close().await;
                    ready = true;
                    break;
                }
                Err(MusedError::VMUnavailable(_)) => {
                    if Instant::now() >= deadline {
                        break;
                    }
                    tokio::time::sleep(backoff.wait(deadline)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    Ok((
        json!({
            "ok": true,
            "vm_id": vm_id,
            "wake_requested": true,
            "http_status": status,
            "ready": ready,
            "body": body,
        }),
        Some(state),
    ))
}

/// Open an authenticated Muse gateway connection, optionally waking a sleeping VM on 502.
pub async fn connect_gateway(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    auto_wake: bool,
    wake_timeout: Duration,
    on_waking: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<Gateway, MusedError> {
    connect_gateway_with_token(paths, env, None, auto_wake, wake_timeout, on_waking).await
}

/// Open an authenticated Muse gateway connection, optionally reusing a freshly validated
/// `access_token` and cached `vm_id` from `auth.json` to avoid redundant HTTPS round-trips.
pub async fn connect_gateway_with_token(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    access_token: Option<&str>,
    auto_wake: bool,
    wake_timeout: Duration,
    on_waking: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<Gateway, MusedError> {
    connect_gateway_with_token_and_endpoints(
        paths,
        env,
        access_token,
        auto_wake,
        wake_timeout,
        on_waking,
        &GatewayEndpoints::default(),
    )
    .await
}

/// [`connect_gateway_with_token`] against explicit endpoints.
pub async fn connect_gateway_with_token_and_endpoints(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    access_token: Option<&str>,
    auto_wake: bool,
    wake_timeout: Duration,
    on_waking: Option<&(dyn Fn() + Send + Sync)>,
    endpoints: &GatewayEndpoints,
) -> Result<Gateway, MusedError> {
    let initial_state = access_token
        .filter(|tok| !tok.is_empty())
        .map(|tok| ConnectAuthState::new(tok.to_string(), None));
    connect_gateway_state(
        paths,
        env,
        initial_state,
        auto_wake,
        wake_timeout,
        on_waking,
        endpoints,
    )
    .await
    .0
}

/// Connect, threading the resolved token through the wake request and every
/// readiness poll (no repeat `/api/auth/check` per poll), and return the
/// final token/cookies alongside the result for caller-side caching.
pub(crate) async fn connect_gateway_state(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    initial_state: Option<ConnectAuthState>,
    auto_wake: bool,
    wake_timeout: Duration,
    on_waking: Option<&(dyn Fn() + Send + Sync)>,
    endpoints: &GatewayEndpoints,
) -> (Result<Gateway, MusedError>, Option<ConnectAuthState>) {
    let cfg = match load_config_at(paths, env) {
        Ok(cfg) => cfg,
        Err(e) => return (Err(e), initial_state),
    };
    let cookies_path = resolve_cookies_path(Some(paths), env);
    if !cookies_path.exists() {
        return (
            Err(MusedError::Auth(format!(
                "Cookies file not found: {}. Run 'mused login' first.",
                cookies_path.display()
            ))),
            initial_state,
        );
    }
    let cookies = match initial_state
        .as_ref()
        .and_then(|state| state.cookies.clone())
    {
        Some(rotated) => rotated,
        None => match load_cookies(&cookies_path) {
            Ok(cookies) => cookies,
            Err(e) => return (Err(e), initial_state),
        },
    };
    let mut vm_id = cfg
        .get("vm_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| auth_stored_vm_id(&cookies_path));

    let (result, outcome_state) = Gateway::connect_with_endpoints_outcome(
        &cookies,
        Some(&cookies_path),
        vm_id.as_deref(),
        initial_state.as_ref().map(|state| state.token.as_str()),
        None,
        endpoints,
    )
    .await;
    let mut state = outcome_state.or(initial_state);
    match result {
        Ok(gw) => return (Ok(gw), state),
        Err(MusedError::VMUnavailable(msg)) => {
            if !auto_wake {
                return (Err(MusedError::VMUnavailable(msg)), state);
            }
        }
        Err(e) => return (Err(e), state),
    }

    if let Some(cb) = on_waking {
        cb();
    }

    let (wake_res, wake_state) =
        match wake_vm_state(paths, env, false, wake_timeout, endpoints, state.clone()).await {
            Ok(pair) => pair,
            Err(e) => return (Err(e), state),
        };
    if vm_id.is_none() {
        vm_id = wake_res
            .get("vm_id")
            .and_then(|v| v.as_str())
            .map(str::to_string);
    }
    if wake_state.is_some() {
        state = wake_state;
    }

    // Rotated cookies thread through `state`; otherwise re-read from disk in
    // case the wake persisted a freshly rotated `hatch_sess`.
    let mut poll_cookies = match state.as_ref().and_then(|s| s.cookies.clone()) {
        Some(rotated) => rotated,
        None => load_cookies(&cookies_path).unwrap_or(cookies),
    };

    let deadline = Instant::now() + wake_timeout;
    let mut backoff = WakePollBackoff::new();
    loop {
        let (result, outcome_state) = Gateway::connect_with_endpoints_outcome(
            &poll_cookies,
            Some(&cookies_path),
            vm_id.as_deref(),
            state.as_ref().map(|s| s.token.as_str()),
            None,
            endpoints,
        )
        .await;
        if let Some(outcome) = outcome_state {
            if let Some(rotated) = outcome.cookies.clone() {
                poll_cookies = rotated;
            }
            state = Some(outcome);
        }
        match result {
            Ok(gw) => return (Ok(gw), state),
            Err(MusedError::VMUnavailable(msg)) => {
                if Instant::now() >= deadline {
                    return (Err(MusedError::VMUnavailable(msg)), state);
                }
                tokio::time::sleep(backoff.wait(deadline)).await;
            }
            Err(e) => return (Err(e), state),
        }
    }
}

#[cfg(test)]
mod wake_backoff_tests {
    use super::*;

    #[test]
    fn wake_poll_backoff_doubles_from_250ms_to_3s_cap() {
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut backoff = WakePollBackoff::new();
        let waits: Vec<u64> = (0..7)
            .map(|_| backoff.wait(deadline).as_millis() as u64)
            .collect();
        assert_eq!(waits, vec![250, 500, 1000, 2000, 3000, 3000, 3000]);
    }

    #[test]
    fn wake_poll_backoff_is_capped_by_deadline() {
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut backoff = WakePollBackoff::new();
        assert!(backoff.wait(deadline) <= Duration::from_millis(100));
    }
}

#[cfg(test)]
mod persist_updates_tests {
    use super::*;
    use crate::gateway::SetCookieUpdate;

    fn write_auth(path: &Path, sess: &str, vm_id: Option<&str>, updated_at: &str) {
        let payload = json!({
            "version": 1,
            "account": "default",
            "vm_id": vm_id,
            "updated_at": updated_at,
            "cookies": [{
                "name": "hatch_sess", "value": sess, "domain": ".muse.ai",
                "path": "/", "expires": 1999999999.0, "httpOnly": true, "secure": true
            }]
        });
        fs::write(path, serde_json::to_string_pretty(&payload).unwrap()).unwrap();
    }

    fn update(value: &str) -> SetCookieUpdate {
        SetCookieUpdate {
            name: "hatch_sess".into(),
            value: value.into(),
            domain: Some(".muse.ai".into()),
            path: Some("/".into()),
            expires: Some(1999999999.0),
            http_only: true,
            secure: true,
            same_site: None,
            max_age_zero: false,
        }
    }

    #[test]
    fn coalesced_cookie_and_vm_persist_in_one_write_with_timestamps() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("auth.json");
        write_auth(&path, "old", None, "2020-01-01T00:00:00+00:00");
        let outcome = persist_auth_updates(&path, &[update("new")], Some("vm-1")).unwrap();
        assert!(outcome.persisted);
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("\"new\""), "{text}");
        assert!(text.contains("\"vm-1\""), "{text}");
        // Cookie change bumps updated_at; outcome timestamps match a re-read.
        assert_ne!(
            outcome.updated_at.unwrap().to_rfc3339(),
            "2020-01-01T00:00:00+00:00"
        );
        let (updated_at, hatch_expires) = auth_cookie_timestamps(&path);
        assert_eq!(outcome.updated_at, updated_at);
        assert_eq!(outcome.hatch_expires, hatch_expires);
    }

    #[test]
    fn vm_only_persist_keeps_updated_at() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("auth.json");
        write_auth(&path, "sess", None, "2020-01-01T00:00:00+00:00");
        let outcome = persist_auth_updates(&path, &[], Some("vm-2")).unwrap();
        assert!(outcome.persisted);
        assert_eq!(
            outcome.updated_at.unwrap().to_rfc3339(),
            "2020-01-01T00:00:00+00:00"
        );
        assert!(fs::read_to_string(&path).unwrap().contains("vm-2"));
    }

    #[test]
    fn nothing_to_persist_does_not_write() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("auth.json");
        write_auth(&path, "sess", Some("vm-1"), "2020-01-01T00:00:00+00:00");
        let before = fs::read_to_string(&path).unwrap();
        let outcome = persist_auth_updates(&path, &[], None).unwrap();
        assert!(!outcome.persisted);
        assert_eq!(fs::read_to_string(&path).unwrap(), before);
    }
}
