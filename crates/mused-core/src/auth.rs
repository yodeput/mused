//! Zero-Node Chromium CDP attach-first login, manual cookie import, logout, and Muse VM wake helpers.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

use crate::config::{
    atomic_write_text, ensure_private_dir, file_lock, home_from_env, load_config_at,
    resolve_cookies_path, resolve_paths, EnvMap, MusedPaths, DEFAULT_ACCOUNT,
};
use crate::error::MusedError;
use crate::gateway::{
    build_no_redirect_http_client, fetch_access_token_with_base, fetch_session_info_with_base,
    hatch_headers, load_cookies, Gateway, MUSE_BASE_URL,
};

pub const MUSE_LOGIN_URL: &str = "https://muse.ai/";
pub const MUSE_WAKE_URL: &str = "https://muse.ai/api/hatch/vm/wake";

const CDP_POLL_INTERVAL: Duration = Duration::from_millis(1500);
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

fn tcp_port_open(port: u16) -> bool {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    TcpStream::connect_timeout(&addr, Duration::from_millis(250)).is_ok()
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
    for (port, ws_path) in candidates {
        if !tcp_port_open(port) {
            continue;
        }
        if let Ok(Some(ws_url)) =
            resolve_cdp_ws_from_http(&http, "127.0.0.1", port, Duration::from_millis(400)).await
        {
            return Some(ws_url);
        }
        if let Some(path) = ws_path {
            let candidate_ws = format!("ws://127.0.0.1:{port}{path}");
            if let Ok(valid) = validate_cdp_ws_url(&candidate_ws, Some(port)) {
                return Some(valid);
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
    fetch_access_token_with_base(&http, base_url, cookie_header).await?;
    match fetch_session_info_with_base(&http, base_url, cookie_header).await {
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

/// Validate saved Muse cookies against `/api/auth/check` without panicking.
pub async fn check_cookies_valid(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
) -> (bool, Option<String>) {
    let cookies_path = resolve_cookies_path(Some(paths), env);
    if !cookies_path.exists() {
        return (
            false,
            Some(format!(
                "Cookies file not found: {}. Run 'mused login' first.",
                cookies_path.display()
            )),
        );
    }
    let cookies = match load_cookies(&cookies_path) {
        Ok(c) => c,
        Err(e) => return (false, Some(e.to_string())),
    };
    let http = match build_no_redirect_http_client() {
        Ok(c) => c,
        Err(e) => return (false, Some(e.to_string())),
    };
    match fetch_access_token_with_base(&http, MUSE_BASE_URL, &cookies).await {
        Ok(_) => (true, None),
        Err(e) => (false, Some(e.to_string())),
    }
}

/// Send an HTTPS wake request for the user's Muse VM and optionally wait until ready.
pub async fn wake_vm(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    wait_ready: bool,
    timeout: Duration,
) -> Result<Value, MusedError> {
    let cfg = load_config_at(paths, env)?;
    let cookies_path = resolve_cookies_path(Some(paths), env);
    if !cookies_path.exists() {
        return Err(MusedError::Auth(format!(
            "Cookies file not found: {}. Run 'mused login' first.",
            cookies_path.display()
        )));
    }
    let cookies = load_cookies(&cookies_path)?;
    let http = build_no_redirect_http_client()?;
    let access_token = fetch_access_token_with_base(&http, MUSE_BASE_URL, &cookies).await?;

    let vm_id = match cfg
        .get("vm_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(id) => id.to_string(),
        None => {
            let info = fetch_session_info_with_base(&http, MUSE_BASE_URL, &cookies).await?;
            info.get("vm_id")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .ok_or_else(|| {
                    MusedError::gateway_text(-1, "session response did not include vm_id")
                })?
        }
    };

    let resp = http
        .post(MUSE_WAKE_URL)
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
    let text = resp.text().await.unwrap_or_default();
    let body: Value = serde_json::from_str(&text)
        .unwrap_or_else(|_| Value::String(text.chars().take(300).collect()));
    if !(200..300).contains(&status) {
        return Err(MusedError::Gateway {
            status: status as i32,
            payload: body,
        });
    }

    let mut ready = false;
    if wait_ready {
        let deadline = Instant::now() + timeout;
        loop {
            match Gateway::connect_with_tokens(&cookies, Some(&vm_id), Some(&access_token), None)
                .await
            {
                Ok(gw) => {
                    gw.close().await;
                    ready = true;
                    break;
                }
                Err(MusedError::VMUnavailable(_)) => {
                    if Instant::now() >= deadline {
                        break;
                    }
                    let wait = Duration::from_secs(3)
                        .min(deadline.saturating_duration_since(Instant::now()));
                    tokio::time::sleep(wait.max(Duration::from_millis(200))).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    Ok(json!({
        "ok": true,
        "vm_id": vm_id,
        "wake_requested": true,
        "http_status": status,
        "ready": ready,
        "body": body,
    }))
}

/// Open an authenticated Muse gateway connection, optionally waking a sleeping VM on 502.
pub async fn connect_gateway(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
    auto_wake: bool,
    wake_timeout: Duration,
    on_waking: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<Gateway, MusedError> {
    let cfg = load_config_at(paths, env)?;
    let cookies_path = resolve_cookies_path(Some(paths), env);
    if !cookies_path.exists() {
        return Err(MusedError::Auth(format!(
            "Cookies file not found: {}. Run 'mused login' first.",
            cookies_path.display()
        )));
    }
    let cookies = load_cookies(&cookies_path)?;
    let mut vm_id = cfg
        .get("vm_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    match Gateway::connect(&cookies, vm_id.as_deref()).await {
        Ok(gw) => return Ok(gw),
        Err(MusedError::VMUnavailable(msg)) => {
            if !auto_wake {
                return Err(MusedError::VMUnavailable(msg));
            }
        }
        Err(e) => return Err(e),
    }

    if let Some(cb) = on_waking {
        cb();
    }

    let wake_res = wake_vm(paths, env, false, wake_timeout).await?;
    if vm_id.is_none() {
        vm_id = wake_res
            .get("vm_id")
            .and_then(|v| v.as_str())
            .map(str::to_string);
    }

    let deadline = Instant::now() + wake_timeout;
    loop {
        match Gateway::connect(&cookies, vm_id.as_deref()).await {
            Ok(gw) => return Ok(gw),
            Err(MusedError::VMUnavailable(msg)) => {
                if Instant::now() >= deadline {
                    return Err(MusedError::VMUnavailable(msg));
                }
                let wait =
                    Duration::from_secs(3).min(deadline.saturating_duration_since(Instant::now()));
                tokio::time::sleep(wait.max(Duration::from_millis(200))).await;
            }
            Err(e) => return Err(e),
        }
    }
}
