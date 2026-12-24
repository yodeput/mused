//! Cross-platform desktop permissions engine (`desktop.request_permissions`,
//! `/desktop-permissions`, and `mused desktop permissions`).
//!
//! Pure Apple frameworks FFI on macOS (zero external crates, zero `System Events`),
//! `/dev/uinput` + AT-SPI + audio checks on Linux, and PowerShell UIA + audio checks
//! on Windows.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use mused_core::MusedError;

use super::{parse_bool_forgiving, BuiltInDesktop};

pub const MAX_PERMISSION_WAIT_SECS: u64 = 30;
#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
const POLL_INTERVAL: Duration = Duration::from_millis(500);

pub const MACOS_VALID_PERMISSIONS: &[&str] = &[
    "accessibility",
    "post_event",
    "screen_capture",
    "microphone",
    "system_audio",
    "input_monitoring",
];
pub const MACOS_DEFAULT_PERMISSIONS: &[&str] = &["accessibility", "post_event", "screen_capture"];

pub const LINUX_VALID_PERMISSIONS: &[&str] = &["uinput", "atspi", "audio"];
pub const LINUX_DEFAULT_PERMISSIONS: &[&str] = &["uinput", "atspi", "audio"];

pub const WINDOWS_VALID_PERMISSIONS: &[&str] = &["uia", "audio"];
pub const WINDOWS_DEFAULT_PERMISSIONS: &[&str] = &["uia", "audio"];

pub const MACOS_CLI_HOST_ATTRIBUTION_WARNING: &str =
    "Grants triggered from Terminal apply to Terminal, not automatically to T3 Code/Zed — use /desktop-permissions inside your ACP client to check/request grants for that host.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermissionMode {
    #[default]
    Check,
    Request,
    OpenSettings,
}

impl PermissionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Check => "check",
            Self::Request => "request",
            Self::OpenSettings => "open_settings",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, MusedError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "check" => Ok(Self::Check),
            "request" => Ok(Self::Request),
            "open_settings" | "open-settings" => Ok(Self::OpenSettings),
            other => Err(MusedError::Validation(format!(
                "Invalid permission mode `{other}`. Expected one of: check, request, open_settings."
            ))),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PermissionRequestArgs {
    pub permissions: Option<Vec<String>>,
    pub mode: PermissionMode,
    pub wait_secs: u64,
    pub open_settings: bool,
}

impl PermissionRequestArgs {
    pub fn is_read_only(&self) -> bool {
        self.mode == PermissionMode::Check && !self.open_settings
    }

    pub fn from_json(args: &Value) -> Result<Self, MusedError> {
        let mode = match args.get("mode") {
            None | Some(Value::Null) => PermissionMode::Check,
            Some(Value::String(s)) => PermissionMode::parse(s)?,
            Some(_) => {
                return Err(MusedError::Validation(
                    "Invalid `mode`: expected string (`check`, `request`, or `open_settings`)."
                        .into(),
                ));
            }
        };

        let permissions = match args.get("permissions") {
            None | Some(Value::Null) => None,
            Some(Value::Array(arr)) => {
                let mut out = Vec::new();
                for item in arr {
                    let s = item.as_str().ok_or_else(|| {
                        MusedError::Validation(
                            "Invalid `permissions`: every entry must be a string.".into(),
                        )
                    })?;
                    push_csv_permissions(&mut out, s);
                }
                if out.is_empty() {
                    None
                } else {
                    Some(out)
                }
            }
            Some(Value::String(s)) => {
                let mut out = Vec::new();
                push_csv_permissions(&mut out, s);
                if out.is_empty() {
                    None
                } else {
                    Some(out)
                }
            }
            Some(_) => {
                return Err(MusedError::Validation(
                    "Invalid `permissions`: expected an array of permission names.".into(),
                ));
            }
        };

        let wait_secs = match args.get("wait_secs") {
            None | Some(Value::Null) => 0,
            Some(Value::Number(n)) => {
                if let Some(u) = n.as_u64() {
                    u.min(MAX_PERMISSION_WAIT_SECS)
                } else if let Some(i) = n.as_i64() {
                    if i < 0 {
                        0
                    } else {
                        (i as u64).min(MAX_PERMISSION_WAIT_SECS)
                    }
                } else if let Some(f) = n.as_f64().filter(|v| v.is_finite()) {
                    if f <= 0.0 {
                        0
                    } else {
                        (f.round() as u64).min(MAX_PERMISSION_WAIT_SECS)
                    }
                } else {
                    0
                }
            }
            Some(Value::String(s)) => s
                .trim()
                .parse::<u64>()
                .map(|v| v.min(MAX_PERMISSION_WAIT_SECS))
                .map_err(|_| {
                    MusedError::Validation("Invalid `wait_secs`: expected integer 0..=30.".into())
                })?,
            Some(_) => {
                return Err(MusedError::Validation(
                    "Invalid `wait_secs`: expected integer 0..=30.".into(),
                ));
            }
        };

        let open_settings = parse_bool_forgiving(args.get("open_settings"), false)
            || mode == PermissionMode::OpenSettings;

        Ok(Self {
            permissions,
            mode,
            wait_secs,
            open_settings,
        })
    }

    pub fn from_slash_args(raw: &str) -> Result<Self, MusedError> {
        let tokens = crate::slash::split_args(raw);
        let mut perms: Vec<String> = Vec::new();
        let mut saw_request = false;
        let mut saw_open_settings = false;
        let mut wait_secs: u64 = 0;

        let mut i = 0;
        while i < tokens.len() {
            let tok = tokens[i].as_str();
            if tok == "--request" {
                saw_request = true;
                if let Some(next) = tokens.get(i + 1) {
                    if !next.starts_with("--") {
                        push_csv_permissions(&mut perms, next);
                        i += 1;
                    }
                }
            } else if let Some(val) = tok.strip_prefix("--request=") {
                saw_request = true;
                push_csv_permissions(&mut perms, val);
            } else if tok == "--open-settings" {
                saw_open_settings = true;
                if let Some(next) = tokens.get(i + 1) {
                    if !next.starts_with("--") {
                        push_csv_permissions(&mut perms, next);
                        i += 1;
                    }
                }
            } else if let Some(val) = tok.strip_prefix("--open-settings=") {
                saw_open_settings = true;
                push_csv_permissions(&mut perms, val);
            } else if tok == "--wait" {
                let next = tokens.get(i + 1).ok_or_else(|| {
                    MusedError::Validation("`--wait` requires an integer value (0-30).".into())
                })?;
                wait_secs = next
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| {
                        MusedError::Validation(format!(
                            "Invalid `--wait` value `{next}`: expected integer 0..=30."
                        ))
                    })?
                    .min(MAX_PERMISSION_WAIT_SECS);
                i += 1;
            } else if let Some(val) = tok.strip_prefix("--wait=") {
                wait_secs = val
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| {
                        MusedError::Validation(format!(
                            "Invalid `--wait` value `{val}`: expected integer 0..=30."
                        ))
                    })?
                    .min(MAX_PERMISSION_WAIT_SECS);
            } else if tok.starts_with('-') {
                return Err(MusedError::Validation(format!(
                    "Unknown flag `{tok}`. Supported flags: --request, --open-settings, --wait."
                )));
            } else {
                push_csv_permissions(&mut perms, tok);
            }
            i += 1;
        }

        let mode = if saw_request {
            PermissionMode::Request
        } else if saw_open_settings {
            PermissionMode::OpenSettings
        } else {
            PermissionMode::Check
        };

        Ok(Self {
            permissions: if perms.is_empty() { None } else { Some(perms) },
            mode,
            wait_secs,
            open_settings: saw_open_settings,
        })
    }

    pub fn from_cli_flags(
        request: Option<String>,
        open_settings: Option<String>,
        wait: u64,
    ) -> Result<Self, MusedError> {
        let mut perms: Vec<String> = Vec::new();
        let saw_request = request.is_some();
        let saw_open = open_settings.is_some();

        if let Some(req_val) = request {
            push_csv_permissions(&mut perms, &req_val);
        }
        if let Some(open_val) = open_settings {
            push_csv_permissions(&mut perms, &open_val);
        }

        let mode = if saw_request {
            PermissionMode::Request
        } else if saw_open {
            PermissionMode::OpenSettings
        } else {
            PermissionMode::Check
        };

        Ok(Self {
            permissions: if perms.is_empty() { None } else { Some(perms) },
            mode,
            wait_secs: wait.min(MAX_PERMISSION_WAIT_SECS),
            open_settings: saw_open,
        })
    }

    pub fn resolve_permissions_for_os(&self, os: &str) -> Result<Vec<String>, MusedError> {
        let (valid, defaults) = valid_and_default_permissions_for_os(os);
        let Some(requested) = self.permissions.as_ref().filter(|v| !v.is_empty()) else {
            return Ok(defaults.iter().map(|s| (*s).to_string()).collect());
        };
        let mut resolved = Vec::with_capacity(requested.len());
        for raw in requested {
            let norm = raw.trim().to_ascii_lowercase();
            if norm.is_empty() {
                continue;
            }
            if !valid.contains(&norm.as_str()) {
                return Err(MusedError::Validation(format!(
                    "Unknown {os} desktop permission `{raw}`. Valid values: {}.",
                    valid.join(", ")
                )));
            }
            if !resolved.contains(&norm) {
                resolved.push(norm);
            }
        }
        if resolved.is_empty() {
            Ok(defaults.iter().map(|s| (*s).to_string()).collect())
        } else {
            Ok(resolved)
        }
    }
}

fn push_csv_permissions(out: &mut Vec<String>, raw: &str) {
    for part in raw.split(',') {
        let p = part.trim().to_ascii_lowercase();
        if !p.is_empty() && !out.contains(&p) {
            out.push(p);
        }
    }
}

pub fn valid_and_default_permissions_for_os(
    os: &str,
) -> (&'static [&'static str], &'static [&'static str]) {
    match os {
        "macos" => (MACOS_VALID_PERMISSIONS, MACOS_DEFAULT_PERMISSIONS),
        "linux" => (LINUX_VALID_PERMISSIONS, LINUX_DEFAULT_PERMISSIONS),
        "windows" => (WINDOWS_VALID_PERMISSIONS, WINDOWS_DEFAULT_PERMISSIONS),
        _ => (LINUX_VALID_PERMISSIONS, LINUX_DEFAULT_PERMISSIONS),
    }
}

pub fn current_os_name() -> &'static str {
    #[cfg(target_os = "macos")]
    {
        "macos"
    }
    #[cfg(target_os = "linux")]
    {
        "linux"
    }
    #[cfg(target_os = "windows")]
    {
        "windows"
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        std::env::consts::OS
    }
}

/// Extract `<...>.app` bundle path from a macOS executable path containing `.app/Contents/MacOS/`.
pub fn extract_app_bundle_from_exec_path(exec_path: &str) -> Option<String> {
    let marker = ".app/Contents/MacOS/";
    let idx = exec_path.find(marker)?;
    let bundle = &exec_path[..idx + 4];
    if bundle.is_empty() {
        None
    } else {
        Some(bundle.to_string())
    }
}

fn decode_xml_entities(raw: &str) -> String {
    raw.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

/// Pure-Rust XML plist `<key>...</key><string>...</string>` parser fallback.
pub fn parse_xml_plist_strings(xml: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let mut rest = xml;
    while let Some(key_start) = rest.find("<key>") {
        let after_key_open = &rest[key_start + 5..];
        let Some(key_end) = after_key_open.find("</key>") else {
            break;
        };
        let key = decode_xml_entities(after_key_open[..key_end].trim());
        let after_key = &after_key_open[key_end + 6..];
        let trimmed = after_key.trim_start();
        if let Some(after_str_open) = trimmed.strip_prefix("<string>") {
            if let Some(str_end) = after_str_open.find("</string>") {
                let val = decode_xml_entities(after_str_open[..str_end].trim());
                if !key.is_empty() {
                    map.insert(key, val);
                }
                rest = &after_str_open[str_end + 9..];
                continue;
            }
        }
        rest = after_key;
    }
    map
}

/// Map a macOS permission identifier to its System Settings Privacy & Security deep-link URL.
pub fn macos_settings_url_for(perm: &str) -> Option<&'static str> {
    match perm.trim().to_ascii_lowercase().as_str() {
        "accessibility" | "post_event" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility")
        }
        "screen_capture" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_ScreenCapture")
        }
        "system_audio" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_AudioCapture")
        }
        "input_monitoring" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_ListenEvent")
        }
        "microphone" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_Microphone")
        }
        _ => None,
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageDescriptions {
    pub microphone: Option<String>,
    pub audio_capture: Option<String>,
    pub screen_capture: Option<String>,
}

impl UsageDescriptions {
    pub fn from_plist_map(map: &BTreeMap<String, String>) -> Self {
        let non_empty = |k: &str| {
            map.get(k)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        };
        Self {
            microphone: non_empty("NSMicrophoneUsageDescription"),
            audio_capture: non_empty("NSAudioCaptureUsageDescription"),
            screen_capture: non_empty("NSScreenCaptureUsageDescription"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponsibleAppInfo {
    pub inferred: bool,
    pub pid: u32,
    pub executable_path: String,
    pub bundle_path: Option<String>,
    pub bundle_id: Option<String>,
    pub bundle_name: Option<String>,
    pub usage_descriptions: UsageDescriptions,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PermissionEntry {
    pub id: String,
    pub status: String,
    pub granted: Option<bool>,
    pub relaunch: Option<String>,
    pub settings_url: Option<String>,
    pub usage_description_present: Option<bool>,
    pub detail: String,
    pub next_action: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DesktopPermissionsReport {
    pub os: String,
    pub mode: String,
    pub all_granted: bool,
    pub screen_locked: bool,
    pub responsible_app: Option<ResponsibleAppInfo>,
    pub permissions: Vec<PermissionEntry>,
    pub opened_settings: Vec<String>,
    pub waited_secs: f64,
    pub warnings: Vec<String>,
    pub next_steps: Vec<String>,
}

impl DesktopPermissionsReport {
    pub fn to_json_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or_else(|_| json!({ "os": self.os, "mode": self.mode }))
    }

    /// Format a clean Markdown report with ZERO ANSI escape codes.
    pub fn format_markdown(&self, from_cli: bool) -> String {
        let mut lines = Vec::new();
        lines.push(format!(
            "### Desktop Permissions ({}, mode: `{}`)",
            self.os, self.mode
        ));

        if self.os == "macos" && from_cli {
            lines.push(String::new());
            lines.push(format!("Note: {MACOS_CLI_HOST_ATTRIBUTION_WARNING}"));
        }

        if let Some(app) = &self.responsible_app {
            let label = match (&app.bundle_name, &app.bundle_id) {
                (Some(n), Some(id)) => format!("{n} (`{id}`)"),
                (Some(n), None) => n.clone(),
                (None, Some(id)) => format!("`{id}`"),
                (None, None) => format!("`{}`", app.executable_path),
            };
            lines.push(format!(
                "- **Responsible app (inferred):** {label} (pid {})",
                app.pid
            ));
        }
        if self.screen_locked {
            lines.push(
                "- **Screen locked:** yes (prompts and Settings launches skipped)".to_string(),
            );
        }
        if self.waited_secs > 0.0 {
            lines.push(format!("- **Waited:** {:.1}s", self.waited_secs));
        }

        lines.push(String::new());
        lines.push("| Permission | Status | Relaunch | Detail |".to_string());
        lines.push("| --- | --- | --- | --- |".to_string());
        for p in &self.permissions {
            let relaunch = p.relaunch.as_deref().unwrap_or("-");
            let detail = p.detail.replace('|', "\\|").replace('\n', " ");
            lines.push(format!(
                "| `{}` | `{}` | `{}` | {} |",
                p.id, p.status, relaunch, detail
            ));
        }

        if !self.opened_settings.is_empty() {
            lines.push(String::new());
            lines.push("**Opened Settings:**".to_string());
            for url in &self.opened_settings {
                lines.push(format!("- `{url}`"));
            }
        }

        let mut warnings = Vec::new();
        for w in &self.warnings {
            if self.os == "macos" && from_cli && w == MACOS_CLI_HOST_ATTRIBUTION_WARNING {
                continue;
            }
            warnings.push(w.as_str());
        }
        if !warnings.is_empty() {
            lines.push(String::new());
            lines.push("**Warnings:**".to_string());
            for w in warnings {
                lines.push(format!("- {w}"));
            }
        }

        if !self.next_steps.is_empty() {
            lines.push(String::new());
            lines.push("**Next steps:**".to_string());
            for step in &self.next_steps {
                lines.push(format!("- {step}"));
            }
        }

        lines.join("\n")
    }
}

#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
fn compute_all_granted(entries: &[PermissionEntry]) -> bool {
    !entries.is_empty() && entries.iter().all(|e| e.granted == Some(true))
}

#[cfg(any(target_os = "macos", target_os = "linux", target_os = "windows"))]
fn collect_next_steps(entries: &[PermissionEntry]) -> Vec<String> {
    let mut steps = Vec::new();
    for entry in entries {
        if let Some(action) = &entry.next_action {
            if !action.is_empty() && !steps.contains(action) {
                steps.push(action.clone());
            }
        }
    }
    steps
}

impl BuiltInDesktop {
    /// Evaluate desktop permissions without an external cancellation token (convenience for CLI).
    pub async fn evaluate_permissions(
        &self,
        args: &PermissionRequestArgs,
    ) -> Result<DesktopPermissionsReport, MusedError> {
        self.evaluate_permissions_cancellable(args, CancellationToken::new())
            .await
    }

    /// Evaluate desktop permissions, honoring cancellation during `--wait` polling.
    pub async fn evaluate_permissions_cancellable(
        &self,
        args: &PermissionRequestArgs,
        cancel: CancellationToken,
    ) -> Result<DesktopPermissionsReport, MusedError> {
        let os = current_os_name();
        let requested = args.resolve_permissions_for_os(os)?;

        #[cfg(target_os = "macos")]
        {
            self.evaluate_macos_permissions(args, &requested, cancel)
                .await
        }
        #[cfg(target_os = "linux")]
        {
            self.evaluate_linux_permissions(args, &requested, cancel)
                .await
        }
        #[cfg(target_os = "windows")]
        {
            self.evaluate_windows_permissions(args, &requested, cancel)
                .await
        }
        #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
        {
            let _ = (args, requested, cancel);
            Ok(DesktopPermissionsReport {
                os: os.to_string(),
                mode: args.mode.as_str().to_string(),
                all_granted: false,
                screen_locked: false,
                responsible_app: None,
                permissions: Vec::new(),
                opened_settings: Vec::new(),
                waited_secs: 0.0,
                warnings: vec![format!(
                    "Unsupported OS `{os}` for desktop permission checks."
                )],
                next_steps: Vec::new(),
            })
        }
    }
}

#[cfg(target_os = "macos")]
mod macos {
    use std::ffi::{c_char, c_int, c_void, CStr, CString};
    use std::path::Path;
    use std::time::{Duration, Instant};

    use serde_json::{json, Value};
    use tokio_util::sync::CancellationToken;

    use mused_core::MusedError;

    use super::{
        collect_next_steps, compute_all_granted, extract_app_bundle_from_exec_path,
        macos_settings_url_for, parse_xml_plist_strings, DesktopPermissionsReport, PermissionEntry,
        PermissionMode, PermissionRequestArgs, ResponsibleAppInfo, UsageDescriptions,
        POLL_INTERVAL,
    };
    use crate::desktop::BuiltInDesktop;

    #[repr(C)]
    struct OpaqueCFCallbacks {
        _private: [u8; 0],
    }

    extern "C" {
        fn proc_pidpath(pid: c_int, buffer: *mut c_void, buffersize: u32) -> c_int;
        fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
    }

    #[link(name = "ApplicationServices", kind = "framework")]
    extern "C" {
        fn AXIsProcessTrusted() -> u8;
        fn AXIsProcessTrustedWithOptions(options: *const c_void) -> u8;
        static kAXTrustedCheckOptionPrompt: *const c_void;
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    extern "C" {
        static kCFBooleanTrue: *const c_void;
        static kCFTypeDictionaryKeyCallBacks: OpaqueCFCallbacks;
        static kCFTypeDictionaryValueCallBacks: OpaqueCFCallbacks;
        fn CFDictionaryCreate(
            allocator: *const c_void,
            keys: *const *const c_void,
            values: *const *const c_void,
            num_values: isize,
            key_callbacks: *const c_void,
            value_callbacks: *const c_void,
        ) -> *const c_void;
        fn CFRelease(cf: *const c_void);
    }

    #[link(name = "CoreGraphics", kind = "framework")]
    extern "C" {
        fn CGPreflightPostEventAccess() -> u8;
        fn CGRequestPostEventAccess() -> u8;
        fn CGPreflightScreenCaptureAccess() -> u8;
        fn CGRequestScreenCaptureAccess() -> u8;
        fn CGPreflightListenEventAccess() -> u8;
        fn CGRequestListenEventAccess() -> u8;
    }

    fn pid_exec_path(pid: u32) -> Option<String> {
        let mut buf = vec![0u8; 4096];
        let ret = unsafe {
            proc_pidpath(
                pid as c_int,
                buf.as_mut_ptr().cast::<c_void>(),
                buf.len() as u32,
            )
        };
        if ret <= 0 {
            return None;
        }
        let cstr = unsafe { CStr::from_ptr(buf.as_ptr().cast::<c_char>()) };
        let path = cstr.to_string_lossy().trim().to_string();
        if path.is_empty() {
            None
        } else {
            Some(path)
        }
    }

    fn probe_optional_symbol(name: &str) -> bool {
        let Ok(cname) = CString::new(name) else {
            return false;
        };
        const RTLD_DEFAULT: *mut c_void = (-2isize) as *mut c_void;
        !unsafe { dlsym(RTLD_DEFAULT, cname.as_ptr()) }.is_null()
    }

    fn ax_is_trusted() -> bool {
        unsafe { AXIsProcessTrusted() != 0 }
    }

    fn ax_request_trust() -> bool {
        unsafe {
            let keys = [kAXTrustedCheckOptionPrompt];
            let values = [kCFBooleanTrue];
            let dict = CFDictionaryCreate(
                std::ptr::null(),
                keys.as_ptr(),
                values.as_ptr(),
                1,
                (&kCFTypeDictionaryKeyCallBacks as *const OpaqueCFCallbacks).cast::<c_void>(),
                (&kCFTypeDictionaryValueCallBacks as *const OpaqueCFCallbacks).cast::<c_void>(),
            );
            if dict.is_null() {
                return AXIsProcessTrusted() != 0;
            }
            let trusted = AXIsProcessTrustedWithOptions(dict) != 0;
            CFRelease(dict);
            trusted
        }
    }

    fn post_event_preflight() -> bool {
        unsafe { CGPreflightPostEventAccess() != 0 }
    }

    fn post_event_request() -> bool {
        unsafe { CGRequestPostEventAccess() != 0 }
    }

    fn screen_capture_preflight() -> bool {
        unsafe { CGPreflightScreenCaptureAccess() != 0 }
    }

    fn screen_capture_request() -> bool {
        unsafe { CGRequestScreenCaptureAccess() != 0 }
    }

    fn listen_event_preflight() -> bool {
        unsafe { CGPreflightListenEventAccess() != 0 }
    }

    fn listen_event_request() -> bool {
        unsafe { CGRequestListenEventAccess() != 0 }
    }

    impl BuiltInDesktop {
        async fn macos_parent_pid(&self, pid: u32) -> Option<u32> {
            let pid_s = pid.to_string();
            let (ok, out, _) = self
                .run_cmd(
                    "/bin/ps",
                    &["-o", "ppid=", "-p", &pid_s],
                    None,
                    Duration::from_secs(2),
                )
                .await
                .ok()?;
            if !ok {
                return None;
            }
            out.trim()
                .parse::<u32>()
                .ok()
                .filter(|&p| p > 1 && p != pid)
        }

        async fn read_macos_info_plist(
            &self,
            plist_path: &Path,
        ) -> std::collections::BTreeMap<String, String> {
            let mut map = std::collections::BTreeMap::new();
            let plist_str = plist_path.to_string_lossy().to_string();
            if let Ok((true, out, _)) = self
                .run_cmd(
                    "/usr/bin/plutil",
                    &["-convert", "json", "-o", "-", &plist_str],
                    None,
                    Duration::from_secs(2),
                )
                .await
            {
                if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(&out) {
                    for (k, v) in obj {
                        if let Some(s) = v.as_str() {
                            map.insert(k, s.to_string());
                        }
                    }
                    if !map.is_empty() {
                        return map;
                    }
                }
            }
            if let Ok(raw) = std::fs::read_to_string(plist_path) {
                return parse_xml_plist_strings(&raw);
            }
            map
        }

        pub(crate) async fn infer_responsible_app(&self) -> Option<ResponsibleAppInfo> {
            let self_pid = std::process::id();
            let self_path = pid_exec_path(self_pid);
            let mut cur_pid = self_pid;

            for _ in 0..16 {
                if let Some(exec_path) = pid_exec_path(cur_pid) {
                    if let Some(bundle_path) = extract_app_bundle_from_exec_path(&exec_path) {
                        let plist_path =
                            Path::new(&bundle_path).join("Contents").join("Info.plist");
                        let plist = self.read_macos_info_plist(&plist_path).await;
                        let bundle_id = plist
                            .get("CFBundleIdentifier")
                            .cloned()
                            .filter(|s| !s.is_empty());
                        let bundle_name = plist
                            .get("CFBundleDisplayName")
                            .or_else(|| plist.get("CFBundleName"))
                            .cloned()
                            .filter(|s| !s.is_empty());
                        let usage_descriptions = UsageDescriptions::from_plist_map(&plist);
                        return Some(ResponsibleAppInfo {
                            inferred: true,
                            pid: cur_pid,
                            executable_path: exec_path,
                            bundle_path: Some(bundle_path),
                            bundle_id,
                            bundle_name,
                            usage_descriptions,
                        });
                    }
                }
                let Some(ppid) = self.macos_parent_pid(cur_pid).await else {
                    break;
                };
                cur_pid = ppid;
            }

            self_path.map(|exec_path| ResponsibleAppInfo {
                inferred: true,
                pid: self_pid,
                executable_path: exec_path,
                bundle_path: None,
                bundle_id: None,
                bundle_name: None,
                usage_descriptions: UsageDescriptions::default(),
            })
        }

        /// Silent macOS permission snapshot used by `desktop.doctor` (zero prompts, zero Settings).
        pub(crate) async fn macos_doctor_permissions_snapshot(&self) -> Value {
            let responsible = self.infer_responsible_app().await;
            let post_event_trusted = post_event_preflight();
            let screen_capture_trusted = screen_capture_preflight();
            let usage_descriptions = responsible
                .as_ref()
                .map(|r| r.usage_descriptions.clone())
                .unwrap_or_default();
            json!({
                "responsible_app": responsible,
                "post_event_trusted": post_event_trusted,
                "screen_capture_trusted": screen_capture_trusted,
                "usage_descriptions": usage_descriptions,
            })
        }

        fn evaluate_macos_entry(
            perm: &str,
            request: bool,
            responsible: Option<&ResponsibleAppInfo>,
        ) -> PermissionEntry {
            let settings_url = macos_settings_url_for(perm).map(str::to_string);
            let target_bundle_sym =
                probe_optional_symbol("kAXTrustedCheckOptionTargetBundleIdentifier");
            let target_all_sym = probe_optional_symbol("kAXTrustedCheckTargetAllApplications");

            match perm {
                "accessibility" => {
                    let granted = if request {
                        ax_request_trust()
                    } else {
                        ax_is_trusted()
                    };
                    let mut detail = if granted {
                        "Accessibility trust granted (`AXIsProcessTrusted() == true`).".to_string()
                    } else {
                        "Accessibility trust NOT granted (`AXIsProcessTrusted() == false`)."
                            .to_string()
                    };
                    if target_bundle_sym || target_all_sym {
                        detail.push_str(&format!(
                            " Extended AX target symbols: target_bundle={target_bundle_sym}, target_all={target_all_sym}."
                        ));
                    }
                    PermissionEntry {
                        id: "accessibility".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: None,
                        settings_url,
                        usage_description_present: None,
                        detail,
                        next_action: (!granted).then(|| {
                            "Enable the host app in System Settings > Privacy & Security > Accessibility (on macOS 27.3+, also check System & App Protection Override -> + -> Bypass System Protections / Choose Apps).".to_string()
                        }),
                    }
                }
                "post_event" => {
                    let granted = if request {
                        post_event_request()
                    } else {
                        post_event_preflight()
                    };
                    PermissionEntry {
                        id: "post_event".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: (!granted).then(|| "child_then_host".to_string()),
                        settings_url,
                        usage_description_present: None,
                        detail: if granted {
                            "CGEvent posting access granted (`CGPreflightPostEventAccess() == true`).".into()
                        } else {
                            "CGEvent posting access NOT granted; macOS caches TCC post-event grants per process and requires relaunching the child/host process after toggling.".into()
                        },
                        next_action: (!granted).then(|| {
                            "Enable the host app in System Settings > Privacy & Security > Accessibility, then relaunch the child/host process so the cached TCC post-event grant refreshes.".to_string()
                        }),
                    }
                }
                "screen_capture" => {
                    let granted = if request {
                        screen_capture_request()
                    } else {
                        screen_capture_preflight()
                    };
                    let usage_present =
                        responsible.and_then(|r| r.bundle_path.as_ref()).map(|_| {
                            responsible
                                .and_then(|r| r.usage_descriptions.screen_capture.as_ref())
                                .is_some()
                        });
                    PermissionEntry {
                        id: "screen_capture".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: (!granted).then(|| "child_then_host".to_string()),
                        settings_url,
                        usage_description_present: usage_present,
                        detail: if granted {
                            "Screen Recording access granted (`CGPreflightScreenCaptureAccess() == true`). Note: macOS Sequoia/26/27 may prompt for monthly re-consent.".into()
                        } else {
                            "Screen Recording access NOT granted; macOS requires relaunching the child/host app after toggling, and macOS Sequoia/26/27 requires periodic monthly re-consent.".into()
                        },
                        next_action: (!granted).then(|| {
                            "Enable the host app in System Settings > Privacy & Security > Screen & System Audio Recording, then relaunch the child/host app (macOS Sequoia/26/27 may also prompt monthly for re-consent).".to_string()
                        }),
                    }
                }
                "input_monitoring" => {
                    let granted = if request {
                        listen_event_request()
                    } else {
                        listen_event_preflight()
                    };
                    PermissionEntry {
                        id: "input_monitoring".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: (!granted).then(|| "child_then_host".to_string()),
                        settings_url,
                        usage_description_present: None,
                        detail: if granted {
                            "Input Monitoring access granted (`CGPreflightListenEventAccess() == true`).".into()
                        } else {
                            "Input Monitoring access NOT granted (`CGPreflightListenEventAccess() == false`).".into()
                        },
                        next_action: (!granted).then(|| {
                            "Enable the host app in System Settings > Privacy & Security > Input Monitoring and relaunch the child/host app.".to_string()
                        }),
                    }
                }
                "microphone" => {
                    let has_bundle = responsible.and_then(|r| r.bundle_path.as_ref()).is_some();
                    let usage_present = responsible
                        .and_then(|r| r.usage_descriptions.microphone.as_ref())
                        .is_some();
                    if has_bundle && !usage_present {
                        PermissionEntry {
                            id: "microphone".into(),
                            status: "blocked_missing_usage_description".into(),
                            granted: Some(false),
                            relaunch: None,
                            settings_url,
                            usage_description_present: Some(false),
                            detail: "Responsible .app bundle Info.plist is missing `NSMicrophoneUsageDescription`; skipped TCC request to avoid macOS abort.".into(),
                            next_action: Some(
                                "Add `NSMicrophoneUsageDescription` to the host app's Info.plist or grant Microphone access via System Settings > Privacy & Security > Microphone.".to_string()
                            ),
                        }
                    } else {
                        PermissionEntry {
                            id: "microphone".into(),
                            status: "unknown_until_probe".into(),
                            granted: None,
                            relaunch: None,
                            settings_url,
                            usage_description_present: has_bundle.then_some(usage_present),
                            detail: "Microphone TCC status is verified when an audio capture starts; no crash-prone AVFoundation prompt was forced.".into(),
                            next_action: Some(
                                "Review System Settings > Privacy & Security > Microphone if `desktop.listen` with `source=\"mic\"` fails.".to_string()
                            ),
                        }
                    }
                }
                "system_audio" => {
                    let has_bundle = responsible.and_then(|r| r.bundle_path.as_ref()).is_some();
                    let usage_present = responsible
                        .and_then(|r| r.usage_descriptions.audio_capture.as_ref())
                        .is_some();
                    PermissionEntry {
                        id: "system_audio".into(),
                        status: "unknown_until_probe".into(),
                        granted: None,
                        relaunch: None,
                        settings_url,
                        usage_description_present: has_bundle.then_some(usage_present),
                        detail: "System Audio capture (`kTCCServiceAudioCapture`) has no public macOS preflight API; verified on first capture probe.".into(),
                        next_action: Some(
                            "Enable the host app in System Settings > Privacy & Security > Screen & System Audio Recording (System Audio Recording Only).".to_string()
                        ),
                    }
                }
                other => PermissionEntry {
                    id: other.to_string(),
                    status: "unavailable".into(),
                    granted: Some(false),
                    relaunch: None,
                    settings_url,
                    usage_description_present: None,
                    detail: format!("Unsupported macOS permission `{other}`."),
                    next_action: None,
                },
            }
        }

        pub(super) async fn evaluate_macos_permissions(
            &self,
            args: &PermissionRequestArgs,
            requested: &[String],
            cancel: CancellationToken,
        ) -> Result<DesktopPermissionsReport, MusedError> {
            let screen_locked = self.macos_screen_locked().await;
            let responsible = self.infer_responsible_app().await;
            let mut warnings = Vec::new();
            let mut opened_settings = Vec::new();

            if screen_locked {
                warnings.push(
                    "macOS screen is currently locked (`com.apple.loginwindow` is frontmost); skipped OS permission prompts and System Settings launches."
                        .to_string(),
                );
            }

            let allow_prompt = args.mode == PermissionMode::Request && !screen_locked;
            let mut entries: Vec<PermissionEntry> = requested
                .iter()
                .map(|p| Self::evaluate_macos_entry(p, allow_prompt, responsible.as_ref()))
                .collect();

            let should_open_settings =
                (args.open_settings || args.mode == PermissionMode::OpenSettings) && !screen_locked;
            if should_open_settings {
                let mut urls = Vec::new();
                for entry in &entries {
                    let needs_open =
                        args.mode == PermissionMode::OpenSettings || entry.granted != Some(true);
                    if needs_open {
                        if let Some(url) = &entry.settings_url {
                            if !urls.contains(url) {
                                urls.push(url.clone());
                            }
                        }
                    }
                }
                for url in urls {
                    if let Ok((true, _, _)) = self
                        .run_cmd(
                            "/usr/bin/open",
                            &[url.as_str()],
                            None,
                            Duration::from_secs(3),
                        )
                        .await
                    {
                        opened_settings.push(url);
                    } else {
                        warnings.push(format!("Failed launching System Settings URL `{url}`."));
                    }
                }
            }

            let mut waited_secs = 0.0;
            if allow_prompt && args.wait_secs > 0 {
                let all_pollable_granted = |list: &[PermissionEntry]| {
                    list.iter()
                        .filter(|e| e.granted.is_some())
                        .all(|e| e.granted == Some(true))
                };
                if !all_pollable_granted(&entries) {
                    let started = Instant::now();
                    let deadline = Duration::from_secs(args.wait_secs);
                    while started.elapsed() < deadline {
                        if cancel.is_cancelled() {
                            break;
                        }
                        let remaining = deadline.saturating_sub(started.elapsed());
                        let step = remaining.min(POLL_INTERVAL);
                        tokio::select! {
                            _ = cancel.cancelled() => break,
                            _ = tokio::time::sleep(step) => {}
                        }
                        entries = requested
                            .iter()
                            .map(|p| Self::evaluate_macos_entry(p, false, responsible.as_ref()))
                            .collect();
                        if all_pollable_granted(&entries) {
                            break;
                        }
                    }
                    waited_secs = started.elapsed().as_secs_f64();
                }
            }

            let all_granted = compute_all_granted(&entries);
            let next_steps = collect_next_steps(&entries);

            Ok(DesktopPermissionsReport {
                os: "macos".to_string(),
                mode: args.mode.as_str().to_string(),
                all_granted,
                screen_locked,
                responsible_app: responsible,
                permissions: entries,
                opened_settings,
                waited_secs,
                warnings,
                next_steps,
            })
        }
    }
}

#[cfg(target_os = "linux")]
impl BuiltInDesktop {
    async fn evaluate_linux_entries(&self, requested: &[String]) -> Vec<PermissionEntry> {
        let mut entries = Vec::with_capacity(requested.len());
        for perm in requested {
            match perm.as_str() {
                "uinput" => {
                    let uinput_rw = super::input::uinput::UinputDevice::is_available();
                    let uinput_ready = self.linux_uinput_ready();
                    let ydotool_socket = Self::linux_ydotool_socket();
                    let granted = uinput_rw || uinput_ready || ydotool_socket;
                    let detail = if uinput_rw || uinput_ready {
                        format!(
                            "/dev/uinput rw={uinput_rw}, persistent_ready={uinput_ready}, ydotoold_socket={ydotool_socket}."
                        )
                    } else if ydotool_socket {
                        "ydotoold socket is reachable (fallback Wayland input available); /dev/uinput is not directly rw.".to_string()
                    } else {
                        "/dev/uinput is not readable/writable and ydotoold socket was not detected."
                            .to_string()
                    };
                    entries.push(PermissionEntry {
                        id: "uinput".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: None,
                        settings_url: None,
                        usage_description_present: None,
                        detail,
                        next_action: (!granted).then(|| {
                            "Grant `/dev/uinput` access via `/etc/udev/rules.d/99-uinput.rules` (`KERNEL==\"uinput\", MODE=\"0660\", GROUP=\"input\", OPTIONS+=\"static_node=uinput\"`), run `sudo setfacl -m u:$USER:rw /dev/uinput`, or start `ydotoold`.".to_string()
                        }),
                    });
                }
                "atspi" => {
                    let atspi = self.atspi_bus().await;
                    let granted = atspi.is_ok();
                    let detail = match atspi {
                        Ok(_) => "AT-SPI accessibility D-Bus session is reachable.".to_string(),
                        Err(e) => format!("AT-SPI accessibility bus unavailable: {e}"),
                    };
                    entries.push(PermissionEntry {
                        id: "atspi".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: None,
                        settings_url: None,
                        usage_description_present: None,
                        detail,
                        next_action: (!granted).then(|| {
                            "Enable desktop accessibility: `gsettings set org.gnome.desktop.interface toolkit-accessibility true` (and ensure `at-spi-bus-launcher` is running).".to_string()
                        }),
                    });
                }
                "audio" => {
                    let mut found = Vec::new();
                    for b in self.linux_audio_backends().await {
                        if !found.contains(&b) {
                            found.push(b);
                        }
                    }
                    for b in ["ffmpeg", "pw-record", "parec", "pactl"] {
                        if !found.contains(&b) && self.bin_exists(b).await {
                            found.push(b);
                        }
                    }
                    let granted = !found.is_empty();
                    let detail = if granted {
                        format!("Detected audio tools: {}.", found.join(", "))
                    } else {
                        "No Linux audio capture tools found (`ffmpeg`, `pw-record`, `parec`, `pactl`).".to_string()
                    };
                    entries.push(PermissionEntry {
                        id: "audio".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: None,
                        settings_url: None,
                        usage_description_present: None,
                        detail,
                        next_action: (!granted).then(|| {
                            "Install `pipewire-utils` (`pw-record`), `pulseaudio-utils` (`parec`/`pactl`), or `ffmpeg` for desktop audio capture.".to_string()
                        }),
                    });
                }
                other => {
                    entries.push(PermissionEntry {
                        id: other.to_string(),
                        status: "unavailable".into(),
                        granted: Some(false),
                        relaunch: None,
                        settings_url: None,
                        usage_description_present: None,
                        detail: format!("Unsupported Linux permission `{other}`."),
                        next_action: None,
                    });
                }
            }
        }
        entries
    }

    async fn evaluate_linux_permissions(
        &self,
        args: &PermissionRequestArgs,
        requested: &[String],
        cancel: CancellationToken,
    ) -> Result<DesktopPermissionsReport, MusedError> {
        let mut entries = self.evaluate_linux_entries(requested).await;
        let mut waited_secs = 0.0;

        if args.mode == PermissionMode::Request
            && args.wait_secs > 0
            && !compute_all_granted(&entries)
        {
            let started = std::time::Instant::now();
            let deadline = Duration::from_secs(args.wait_secs);
            while started.elapsed() < deadline {
                if cancel.is_cancelled() {
                    break;
                }
                let remaining = deadline.saturating_sub(started.elapsed());
                let step = remaining.min(POLL_INTERVAL);
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(step) => {}
                }
                entries = self.evaluate_linux_entries(requested).await;
                if compute_all_granted(&entries) {
                    break;
                }
            }
            waited_secs = started.elapsed().as_secs_f64();
        }

        let all_granted = compute_all_granted(&entries);
        let next_steps = collect_next_steps(&entries);

        Ok(DesktopPermissionsReport {
            os: "linux".to_string(),
            mode: args.mode.as_str().to_string(),
            all_granted,
            screen_locked: false,
            responsible_app: None,
            permissions: entries,
            opened_settings: Vec::new(),
            waited_secs,
            warnings: Vec::new(),
            next_steps,
        })
    }
}

#[cfg(target_os = "windows")]
impl BuiltInDesktop {
    async fn evaluate_windows_entries(&self, requested: &[String]) -> Vec<PermissionEntry> {
        let mut entries = Vec::with_capacity(requested.len());
        for perm in requested {
            match perm.as_str() {
                "uia" => {
                    let pwsh = self.bin_exists("pwsh").await;
                    let powershell = self.bin_exists("powershell").await;
                    let granted = pwsh || powershell;
                    let detail = match (pwsh, powershell) {
                        (true, true) => {
                            "PowerShell UI Automation available (`pwsh`, `powershell`).".into()
                        }
                        (true, false) => "PowerShell UI Automation available (`pwsh`).".into(),
                        (false, true) => {
                            "PowerShell UI Automation available (`powershell`).".into()
                        }
                        (false, false) => {
                            "Neither `pwsh` nor `powershell` found on PATH for Windows UI Automation.".into()
                        }
                    };
                    entries.push(PermissionEntry {
                        id: "uia".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: None,
                        settings_url: None,
                        usage_description_present: None,
                        detail,
                        next_action: (!granted).then(|| {
                            "Install PowerShell (`pwsh`) or ensure `powershell.exe` is on PATH for Windows UI Automation.".to_string()
                        }),
                    });
                }
                "audio" => {
                    let audio_bins = self.non_linux_audio_backends().await;
                    let granted = !audio_bins.is_empty();
                    let detail = if granted {
                        format!("Detected Windows audio tools: {}.", audio_bins.join(", "))
                    } else {
                        "`ffmpeg` was not found on PATH for Windows audio capture.".into()
                    };
                    entries.push(PermissionEntry {
                        id: "audio".into(),
                        status: if granted { "granted" } else { "denied" }.into(),
                        granted: Some(granted),
                        relaunch: None,
                        settings_url: None,
                        usage_description_present: None,
                        detail,
                        next_action: (!granted).then(|| {
                            "Install `ffmpeg` and add it to PATH for desktop audio capture (`winget install Gyan.FFmpeg`).".to_string()
                        }),
                    });
                }
                other => {
                    entries.push(PermissionEntry {
                        id: other.to_string(),
                        status: "unavailable".into(),
                        granted: Some(false),
                        relaunch: None,
                        settings_url: None,
                        usage_description_present: None,
                        detail: format!("Unsupported Windows permission `{other}`."),
                        next_action: None,
                    });
                }
            }
        }
        entries
    }

    async fn evaluate_windows_permissions(
        &self,
        args: &PermissionRequestArgs,
        requested: &[String],
        cancel: CancellationToken,
    ) -> Result<DesktopPermissionsReport, MusedError> {
        let mut entries = self.evaluate_windows_entries(requested).await;
        let mut waited_secs = 0.0;

        if args.mode == PermissionMode::Request
            && args.wait_secs > 0
            && !compute_all_granted(&entries)
        {
            let started = std::time::Instant::now();
            let deadline = Duration::from_secs(args.wait_secs);
            while started.elapsed() < deadline {
                if cancel.is_cancelled() {
                    break;
                }
                let remaining = deadline.saturating_sub(started.elapsed());
                let step = remaining.min(POLL_INTERVAL);
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = tokio::time::sleep(step) => {}
                }
                entries = self.evaluate_windows_entries(requested).await;
                if compute_all_granted(&entries) {
                    break;
                }
            }
            waited_secs = started.elapsed().as_secs_f64();
        }

        let all_granted = compute_all_granted(&entries);
        let next_steps = collect_next_steps(&entries);

        Ok(DesktopPermissionsReport {
            os: "windows".to_string(),
            mode: args.mode.as_str().to_string(),
            all_granted,
            screen_locked: false,
            responsible_app: None,
            permissions: entries,
            opened_settings: Vec::new(),
            waited_secs,
            warnings: Vec::new(),
            next_steps,
        })
    }
}
