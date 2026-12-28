//! `desktop.open_app`: launching desktop applications, `.desktop` entries (including Flatpak
//! exports), and URLs on Linux; `open` on macOS; `Start-Process` on Windows.
//!
//! Chromium and Electron applications only expose an accessibility tree when launched with
//! `--force-renderer-accessibility`, so `accessibility=true` (the default) injects that switch
//! unless it is already present.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use mused_core::MusedError;

use crate::mcp_bridge::McpCallOutput;

use super::{
    allow_sensitive_apps, is_sensitive_text, normalize_app_key, parse_bool_forgiving,
    parse_str_arg, BuiltInDesktop, WindowInfo,
};

/// Electron/Chromium-based application identifiers (compared against path, dot, dash and
/// underscore separated tokens so `com.visualstudio.code` and `code` both match).
pub const CHROMIUM_APP_TOKENS: &[&str] = &[
    "code",
    "codium",
    "vscode",
    "slack",
    "discord",
    "spotify",
    "signal",
    "teams",
    "postman",
    "notion",
    "obsidian",
    "element",
    "mattermost",
    "webcord",
    "vivaldi",
    "brave",
    "edge",
    "opera",
    "zed",
    "figma",
    "whatsapp",
    "skype",
    "keybase",
    "rocketchat",
    "mailspring",
    "ghostty",
];

pub const ACCESSIBILITY_FLAG: &str = "--force-renderer-accessibility";
const WINDOW_WAIT_SECS: f64 = 6.0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesktopEntry {
    /// File stem, e.g. `org.mozilla.firefox` or `google-chrome`.
    pub id: String,
    pub name: String,
    pub exec: Option<String>,
    pub try_exec: Option<String>,
    pub icon: Option<String>,
    pub wm_class: Option<String>,
    pub flatpak_id: Option<String>,
    pub terminal: bool,
    pub hidden: bool,
    pub path: PathBuf,
    /// Lower ranks win ties (user entries override system entries).
    pub dir_rank: usize,
}

/// Directories searched for `.desktop` files, most specific first.
pub fn desktop_entry_dirs(home: Option<&Path>) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(home) = home {
        dirs.push(home.join(".local/share/applications"));
        dirs.push(home.join(".local/share/flatpak/exports/share/applications"));
    }
    dirs.push(PathBuf::from("/var/lib/flatpak/exports/share/applications"));
    dirs.push(PathBuf::from("/usr/local/share/applications"));
    dirs.push(PathBuf::from("/usr/share/applications"));
    dirs.push(PathBuf::from("/var/lib/snapd/desktop/applications"));
    dirs
}

/// Unescapes the desktop-entry string escapes (`\n`, `\t`, `\s`, `\r`, `\\`).
pub fn unescape_desktop_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some('s') => out.push(' '),
            Some('\\') => out.push('\\'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

fn str_field(group: &std::collections::BTreeMap<String, String>, key: &str) -> Option<String> {
    group
        .get(key)
        .map(|v| unescape_desktop_string(v.trim()))
        .filter(|v| !v.is_empty())
}

fn bool_field(group: &std::collections::BTreeMap<String, String>, key: &str) -> bool {
    group
        .get(key)
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
}

/// Parses the `Desktop Entry` group of a `.desktop` file. Returns `None` for other types or
/// malformed files.
pub fn parse_desktop_entry(
    text: &str,
    id: &str,
    path: &Path,
    dir_rank: usize,
) -> Option<DesktopEntry> {
    let mut group: Option<std::collections::BTreeMap<String, String>> = None;
    let mut current_is_desktop_entry = false;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            current_is_desktop_entry = line == "[Desktop Entry]";
            if current_is_desktop_entry && group.is_none() {
                group = Some(std::collections::BTreeMap::new());
            }
            continue;
        }
        if !current_is_desktop_entry {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            if let Some(g) = group.as_mut() {
                g.entry(k.trim().to_string())
                    .or_insert_with(|| v.trim().to_string());
            }
        }
    }
    let g = group?;
    match g.get("Type").map(String::as_str) {
        Some("Application") | Some("DBUSActivatable") | None => {}
        _ => return None,
    }
    let name = str_field(&g, "Name").or_else(|| {
        g.iter()
            .find(|(k, _)| k.starts_with("Name["))
            .map(|(_, v)| unescape_desktop_string(v.trim()))
            .filter(|v| !v.is_empty())
    })?;
    Some(DesktopEntry {
        id: id.to_string(),
        name,
        exec: str_field(&g, "Exec"),
        try_exec: str_field(&g, "TryExec"),
        icon: str_field(&g, "Icon"),
        wm_class: str_field(&g, "StartupWMClass"),
        flatpak_id: str_field(&g, "X-Flatpak"),
        terminal: bool_field(&g, "Terminal"),
        hidden: bool_field(&g, "NoDisplay") || bool_field(&g, "Hidden"),
        path: path.to_path_buf(),
        dir_rank,
    })
}

/// Indexes every `.desktop` file below `dirs` (first occurrence of an id wins).
pub fn index_desktop_entries(dirs: &[PathBuf]) -> Vec<DesktopEntry> {
    let mut entries: Vec<DesktopEntry> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (rank, dir) in dirs.iter().enumerate() {
        let Ok(rd) = std::fs::read_dir(dir) else {
            continue;
        };
        let mut paths: Vec<PathBuf> = rd.filter_map(|e| e.ok()).map(|e| e.path()).collect();
        paths.sort();
        for path in paths {
            let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
                continue;
            };
            if !ext.eq_ignore_ascii_case("desktop") {
                continue;
            }
            let id = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            if id.is_empty() || seen.contains(id) {
                continue;
            }
            let Ok(text) = std::fs::read_to_string(&path) else {
                continue;
            };
            if let Some(entry) = parse_desktop_entry(&text, id, &path, rank) {
                seen.insert(id.to_string());
                entries.push(entry);
            }
        }
    }
    entries
}

/// Splits a desktop-entry `Exec` value into argv, honouring quotes and backslash escapes, and
/// expands field codes (`%f %F %u %U %i %c %k %%` and the deprecated `%d %D %n %N %v %m`).
/// File/URL codes are dropped because `desktop.open_app` appends its own `args` instead.
pub fn parse_exec_field(
    exec: &str,
    name: &str,
    icon: Option<&str>,
    desktop_path: &Path,
) -> Vec<String> {
    let mut raw_args: Vec<String> = Vec::new();
    let mut cur = String::new();
    let mut has_token = false;
    let mut in_quotes = false;
    let mut chars = exec.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(&n) = chars.peek() {
                    cur.push(n);
                    chars.next();
                    has_token = true;
                }
            }
            '"' => {
                in_quotes = !in_quotes;
                has_token = true;
            }
            c if c.is_whitespace() && !in_quotes => {
                if has_token {
                    raw_args.push(std::mem::take(&mut cur));
                    has_token = false;
                }
            }
            c => {
                cur.push(c);
                has_token = true;
            }
        }
    }
    if has_token {
        raw_args.push(cur);
    }

    let mut out = Vec::new();
    for arg in raw_args {
        // Flatpak exports escape field codes as `@@u %U @@`; drop those legacy codes.
        if arg.starts_with("@@") {
            continue;
        }
        let mut expanded = String::new();
        let mut extra: Option<String> = None;
        let mut it = arg.chars().peekable();
        while let Some(c) = it.next() {
            if c != '%' {
                expanded.push(c);
                continue;
            }
            match it.next() {
                Some('f') | Some('F') | Some('u') | Some('U') | Some('d') | Some('D')
                | Some('n') | Some('N') | Some('v') | Some('m') => {}
                Some('i') => {
                    if let Some(icon) = icon {
                        extra = Some(format!("--icon {icon}"));
                    }
                }
                Some('c') => expanded.push_str(name),
                Some('k') => expanded.push_str(&desktop_path.display().to_string()),
                Some('%') => expanded.push('%'),
                Some(other) => expanded.push(other),
                None => expanded.push('%'),
            }
        }
        if let Some(extra) = extra {
            let mut parts = extra.split(' ');
            let flag = parts.next().unwrap_or("--icon").to_string();
            let value = parts.next().unwrap_or("").to_string();
            out.push(flag);
            if !value.is_empty() {
                out.push(value);
            }
        }
        if !expanded.is_empty() {
            out.push(expanded);
        }
    }
    out
}

fn exe_basename(exec: Option<&str>) -> String {
    let Some(exec) = exec else {
        return String::new();
    };
    let argv = parse_exec_field(exec, "", None, Path::new(""));
    let Some(first) = argv.first() else {
        return String::new();
    };
    Path::new(first)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(first)
        .to_string()
}

/// Best entry for a query: desktop-entry id, Flatpak id, display name, executable, WM class or
/// icon (exact matches first, then prefixes/substring). Hidden entries need an exact match.
pub fn match_desktop_entry<'a>(
    entries: &'a [DesktopEntry],
    query: &str,
) -> Option<&'a DesktopEntry> {
    let lowered = query.trim().to_lowercase();
    // Accept both `google-chrome` and `google-chrome.desktop`.
    let q = lowered.strip_suffix(".desktop").unwrap_or(&lowered);
    if q.is_empty() {
        return None;
    }
    let mut best: Option<(u32, usize, &DesktopEntry)> = None;
    for entry in entries {
        let name = entry.name.to_lowercase();
        let exe = exe_basename(entry.exec.as_deref()).to_lowercase();
        let wm = entry.wm_class.as_deref().unwrap_or("").to_lowercase();
        let score = if entry.id.to_lowercase() == q {
            100
        } else if entry
            .flatpak_id
            .as_deref()
            .is_some_and(|f| f.eq_ignore_ascii_case(q))
        {
            96
        } else if name == q {
            92
        } else if !exe.is_empty() && exe == q {
            88
        } else if !wm.is_empty() && wm == q {
            86
        } else if entry
            .icon
            .as_deref()
            .is_some_and(|i| i.eq_ignore_ascii_case(q))
        {
            84
        } else if entry.id.to_lowercase().starts_with(q) {
            72
        } else if name.starts_with(q) {
            70
        } else if entry.id.to_lowercase().contains(q) {
            64
        } else if name.contains(q) {
            62
        } else if !exe.is_empty() && exe.contains(q) {
            50
        } else if !wm.is_empty() && wm.contains(q) {
            48
        } else {
            0
        };
        if score == 0 || (entry.hidden && score < 84) {
            continue;
        }
        let better = match best {
            None => true,
            Some((b, rank, _)) => score > b || (score == b && entry.dir_rank < rank),
        };
        if better {
            best = Some((score, entry.dir_rank, entry));
        }
    }
    best.map(|(_, _, e)| e)
}

/// Whether an executable name, desktop-entry id or Flatpak id belongs to a Chromium/Electron
/// application.
pub fn is_chromium_like(name: &str) -> bool {
    let lower = name.trim().to_lowercase();
    let lower = lower.strip_prefix("./").unwrap_or(&lower);
    let base = Path::new(&lower)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(lower);
    let base = base
        .strip_suffix(".exe")
        .or_else(|| base.strip_suffix(".sh"))
        .unwrap_or(base);
    if base.contains("chrom") || base.contains("electron") {
        return true;
    }
    let tokens: Vec<&str> = base
        .split(['.', '-', '_', ' ', '/', ':'])
        .filter(|t| !t.is_empty())
        .collect();
    CHROMIUM_APP_TOKENS.iter().any(|t| tokens.contains(t))
}

/// Inserts `--force-renderer-accessibility` after the executable (or after the Flatpak app id)
/// when the target is Chromium/Electron based and the flag is not present yet.
pub fn inject_accessibility_flag(argv: &mut Vec<String>, hints: &[&str]) -> bool {
    if argv.is_empty() || argv.iter().any(|a| a == ACCESSIBILITY_FLAG) {
        return false;
    }
    let mut insert_at = 1;
    let first = argv[0].rsplit('/').next().unwrap_or("");
    if first == "flatpak" {
        // `flatpak run [--opts] <app-id> [args]`: the app id identifies the toolkit.
        if let Some(run_pos) = argv.iter().position(|a| a == "run") {
            let app_pos = argv
                .iter()
                .enumerate()
                .skip(run_pos + 1)
                .find(|(_, a)| !a.starts_with("--"))
                .map(|(i, _)| i);
            insert_at = app_pos.map(|i| i + 1).unwrap_or(argv.len());
            if app_pos.is_some_and(|i| is_chromium_like(&argv[i])) {
                argv.insert(insert_at, ACCESSIBILITY_FLAG.to_string());
                return true;
            }
        }
    }
    let exe_chromium = is_chromium_like(first);
    let hints_chromium = hints.iter().any(|h| is_chromium_like(h));
    if !exe_chromium && !hints_chromium {
        return false;
    }
    argv.insert(insert_at, ACCESSIBILITY_FLAG.to_string());
    true
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LaunchRequest {
    pub app: Option<String>,
    pub desktop_entry: Option<String>,
    pub url: Option<String>,
    pub args: Vec<String>,
    pub accessibility: bool,
}

impl LaunchRequest {
    pub fn parse(args: &Value) -> Result<Self, MusedError> {
        let app = parse_str_arg(args.get("app"));
        let desktop_entry =
            parse_str_arg(args.get("desktop_entry")).or_else(|| parse_str_arg(args.get("entry")));
        let url = parse_str_arg(args.get("url"));
        if app.is_none() && desktop_entry.is_none() && url.is_none() {
            return Err(MusedError::Validation(
                "desktop.open_app needs one of `app`, `desktop_entry` or `url`.".into(),
            ));
        }
        let extra = match args.get("args") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect(),
            Some(Value::String(s)) => s.split_whitespace().map(str::to_string).collect(),
            Some(_) => {
                return Err(MusedError::Validation(
                    "`args` must be an array of strings or a single string.".into(),
                ));
            }
        };
        Ok(Self {
            app,
            desktop_entry,
            url,
            args: extra,
            accessibility: parse_bool_forgiving(args.get("accessibility"), true),
        })
    }

    /// Lower-cased tokens used to recognise the app's window once it appears.
    pub fn window_needles(&self) -> Vec<String> {
        let mut needles: Vec<String> = Vec::new();
        for s in [&self.app, &self.desktop_entry, &self.url]
            .into_iter()
            .flatten()
        {
            {
                let lower = s.to_lowercase();
                needles.push(lower.clone());
                needles.push(
                    Path::new(&lower)
                        .file_stem()
                        .and_then(|n| n.to_str())
                        .unwrap_or(&lower)
                        .to_string(),
                );
                for word in lower.split(['.', '-', '_', ' ', '/', ':']) {
                    if word.len() >= 3 && !needles.contains(&word.to_string()) {
                        needles.push(word.to_string());
                    }
                }
            }
        }
        needles.retain(|n| !n.is_empty());
        needles
    }
}

/// Outcome of a launch, used for the tool text and for window matching.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchOutcome {
    pub label: String,
    pub detail: String,
    pub pid: Option<u32>,
    pub extra_needles: Vec<String>,
}

#[derive(Default)]
pub(crate) struct AppState {
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    entries: Mutex<Option<(Instant, Vec<DesktopEntry>)>>,
}

impl BuiltInDesktop {
    /// Starts a program without waiting for it; stdio is detached so the child never blocks
    /// or dies with the tool call. Returns the pid.
    pub(crate) async fn spawn_detached(
        &self,
        program: &str,
        args: &[String],
    ) -> Result<u32, MusedError> {
        let env = self.desktop_env().await;
        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .envs(&env);
        #[cfg(unix)]
        cmd.process_group(0);
        let child = cmd
            .spawn()
            .map_err(|e| MusedError::Validation(format!("failed to launch `{program}`: {e}")))?;
        let pid = child.id().unwrap_or(0);
        drop(child);
        Ok(pid)
    }

    pub(super) async fn tool_open_app(
        &self,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<McpCallOutput, MusedError> {
        let request = LaunchRequest::parse(args)?;
        let wait_for_window = parse_bool_forgiving(args.get("wait_for_window"), true);
        let focus = parse_bool_forgiving(args.get("focus"), true);
        let maximize = args
            .get("maximize")
            .filter(|v| !v.is_null())
            .map(|v| parse_bool_forgiving(Some(v), false));
        if !allow_sensitive_apps(self.env())
            && request
                .app
                .iter()
                .chain(&request.desktop_entry)
                .chain(&request.url)
                .any(|t| is_sensitive_text(t))
        {
            return Err(MusedError::Validation(
                "Refused to open a sensitive password/credential application.".into(),
            ));
        }
        let started = Instant::now();
        let outcome = self.launch_app(&request).await?;
        let mut text = format!(
            "Launched {} ({}; {}ms).",
            outcome.label,
            outcome.detail,
            started.elapsed().as_millis()
        );
        if wait_for_window {
            let mut needles = request.window_needles();
            for n in &outcome.extra_needles {
                if !needles.contains(n) {
                    needles.push(n.clone());
                }
            }
            match self.wait_for_app_window(&needles, WINDOW_WAIT_SECS, &cancel).await {
                Ok(win) => {
                    text.push_str(&format!(
                        " Window appeared after {:.1}s: \"{}\" (app: `{}`, id: `{}`).",
                        started.elapsed().as_secs_f64(),
                        win.title,
                        win.app,
                        win.window_id
                    ));
                    if focus {
                        if let Ok(raised) = self
                            .focus_window_internal(
                                Some(&win.window_id),
                                (!win.title.is_empty()).then_some(win.title.as_str()),
                                (!win.app.is_empty()).then_some(win.app.as_str()),
                                maximize,
                                None,
                                true,
                            )
                            .await
                        {
                            text.push_str(&format!(" Raised {raised} and pinned in front."));
                        }
                    }
                }
                Err(_) => text.push_str(&format!(
                    " No matching window appeared within {WINDOW_WAIT_SECS:.0}s (the app may still be starting, may have joined an existing window, or may not expose a window list on this desktop)."
                )),
            }
        }
        text.push_str(
            " Follow up with desktop.observe (semantic tree) or desktop.screenshot (visual).",
        );
        Ok(McpCallOutput {
            text,
            is_error: false,
            media: Vec::new(),
        })
    }

    /// Polls the window list until a window matching any needle appears.
    pub(crate) async fn wait_for_app_window(
        &self,
        needles: &[String],
        timeout_secs: f64,
        cancel: &CancellationToken,
    ) -> Result<WindowInfo, MusedError> {
        let deadline = Instant::now() + Duration::from_secs_f64(timeout_secs.max(0.0));
        loop {
            if cancel.is_cancelled() {
                return Err(MusedError::Validation("Cancelled".into()));
            }
            if let Ok(windows) = self.query_windows().await {
                if let Some(win) = windows.into_iter().find(|w| window_matches(w, needles)) {
                    return Ok(win);
                }
            }
            if Instant::now() >= deadline {
                return Err(MusedError::Validation("window did not appear".into()));
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(MusedError::Validation("Cancelled".into())),
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }
}

/// Whether a window's title or app matches any needle (substring, case-insensitive; the
/// literal `#` needle matches nothing, e.g. for bare URLs).
pub fn window_matches(w: &WindowInfo, needles: &[String]) -> bool {
    let title = w.title.to_lowercase();
    let app = w.app.to_lowercase();
    let app_norm = normalize_app_key(&w.app);
    needles.iter().any(|n| {
        if n.is_empty() {
            return false;
        }
        let n_norm = normalize_app_key(n);
        title.contains(n)
            || app.contains(n)
            || (!n_norm.is_empty() && !app_norm.is_empty() && app_norm.contains(&n_norm))
    })
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;

    impl BuiltInDesktop {
        async fn desktop_entries(&self) -> Vec<DesktopEntry> {
            if let Some((at, entries)) = self
                .apps
                .entries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
            {
                if at.elapsed() < Duration::from_secs(30) {
                    return entries.clone();
                }
            }
            let home = dirs::home_dir();
            let entries = self
                .lanes
                .run_blocking(crate::desktop::DesktopLane::ComputerUse, move || {
                    index_desktop_entries(&desktop_entry_dirs(home.as_deref()))
                })
                .await
                .unwrap_or_default();
            *self.apps.entries.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((Instant::now(), entries.clone()));
            entries
        }

        pub(super) async fn launch_app(
            &self,
            request: &LaunchRequest,
        ) -> Result<LaunchOutcome, MusedError> {
            let has_explicit_app = request.desktop_entry.is_some() || request.app.is_some();
            if !has_explicit_app {
                if let Some(url) = &request.url {
                    let url = normalize_url(url);
                    let pid = self
                        .spawn_detached("xdg-open", std::slice::from_ref(&url))
                        .await?;
                    return Ok(LaunchOutcome {
                        label: format!("URL {url}"),
                        detail: "xdg-open".to_string(),
                        pid: Some(pid),
                        extra_needles: vec![
                            "chrome".to_string(),
                            "firefox".to_string(),
                            "chromium".to_string(),
                            "brave".to_string(),
                        ],
                    });
                }
            }
            let query = request
                .desktop_entry
                .as_deref()
                .or(request.app.as_deref())
                .unwrap_or_default();
            let url_arg = request.url.as_deref().map(normalize_url);
            let entries = self.desktop_entries().await;
            if let Some(entry) = match_desktop_entry(&entries, query) {
                let Some(exec) = entry.exec.as_deref() else {
                    return Err(MusedError::Validation(format!(
                        "`{}` ({}) has no Exec line; pass `app` with an executable name instead.",
                        entry.id, entry.name
                    )));
                };
                let mut argv: Vec<String> =
                    parse_exec_field(exec, &entry.name, entry.icon.as_deref(), &entry.path);
                if entry.terminal {
                    return Err(MusedError::Validation(format!(
                        "`{}` needs a terminal; open it from your terminal emulator instead.",
                        entry.name
                    )));
                }
                if let Some(try_exec) = entry.try_exec.as_deref() {
                    if !self.find_executable(try_exec).await {
                        return Err(MusedError::Validation(format!(
                            "`{}` requires `{try_exec}`, which is not installed.",
                            entry.name
                        )));
                    }
                }
                let exe = argv.first().cloned().unwrap_or_default();
                let injected = if request.accessibility {
                    inject_accessibility_flag(
                        &mut argv,
                        &[
                            entry.id.as_str(),
                            entry.flatpak_id.as_deref().unwrap_or(""),
                            entry.wm_class.as_deref().unwrap_or(""),
                        ],
                    )
                } else {
                    false
                };
                argv.extend(request.args.iter().cloned());
                if let Some(ref u) = url_arg {
                    argv.push(u.clone());
                }
                if exe.is_empty() {
                    return Err(MusedError::Validation(format!(
                        "`{}` has an empty Exec command.",
                        entry.id
                    )));
                }
                if !exe.contains('/') && !self.find_executable(&exe).await {
                    return Err(MusedError::Validation(format!(
                        "`{}` lists `{exe}`, which is not on PATH; install it or pass `app` with the executable name.",
                        entry.id
                    )));
                }
                let pid = self.spawn_detached(&exe, &argv[1..]).await?;
                return Ok(LaunchOutcome {
                    label: format!("\"{}\" via {}", entry.name, entry.id),
                    detail: format!(
                        "exec: {}{}",
                        argv.join(" "),
                        if injected {
                            format!(" [{ACCESSIBILITY_FLAG} added]")
                        } else {
                            String::new()
                        }
                    ),
                    pid: Some(pid),
                    extra_needles: vec![
                        Path::new(&exe)
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or(&exe)
                            .to_lowercase(),
                        entry.wm_class.clone().unwrap_or_default().to_lowercase(),
                    ],
                });
            }
            // Not a desktop entry: run the executable directly when it can be found.
            let resolved = self.find_executable_path(query).await;
            let Some(exe_path) = resolved else {
                let suggestions: Vec<String> = entries
                    .iter()
                    .filter(|e| {
                        let n = e.name.to_lowercase();
                        let q = query.to_lowercase();
                        !e.hidden && (n.contains(&q) || e.id.to_lowercase().contains(&q))
                    })
                    .take(6)
                    .map(|e| format!("{} ({})", e.name, e.id))
                    .collect();
                let mut msg = format!("No desktop entry or executable named `{query}`.");
                if !suggestions.is_empty() {
                    msg.push_str(" Similar entries: ");
                    msg.push_str(&suggestions.join(", "));
                }
                return Err(MusedError::Validation(msg));
            };
            let exe = exe_path.display().to_string();
            let mut argv: Vec<String> = vec![exe.clone()];
            argv.extend(request.args.iter().cloned());
            if let Some(ref u) = url_arg {
                argv.push(u.clone());
            }
            let injected = request.accessibility && inject_accessibility_flag(&mut argv, &[query]);
            let pid = self.spawn_detached(&exe, &argv[1..]).await?;
            Ok(LaunchOutcome {
                label: format!("`{query}`"),
                detail: format!(
                    "exec: {}{}",
                    argv.join(" "),
                    if injected {
                        format!(" [{ACCESSIBILITY_FLAG} added]")
                    } else {
                        String::new()
                    }
                ),
                pid: Some(pid),
                extra_needles: vec![Path::new(&exe)
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(&exe)
                    .to_lowercase()],
            })
        }
    }
}

/// Adds `https://` to bare domains so the opener never treats them as file paths.
pub fn normalize_url(input: &str) -> String {
    let s = input.trim();
    if s.contains("://") || s.contains(':') || s.starts_with('#') {
        return s.to_string();
    }
    format!("https://{s}")
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;

    impl BuiltInDesktop {
        pub(super) async fn launch_app(
            &self,
            request: &LaunchRequest,
        ) -> Result<LaunchOutcome, MusedError> {
            let explicit_app = request
                .app
                .clone()
                .or_else(|| request.desktop_entry.clone());
            if let Some(target) = explicit_app {
                let mut argv: Vec<String> = vec!["-a".to_string(), target.clone()];
                if let Some(url) = &request.url {
                    argv.push(normalize_url(url));
                }
                if !request.args.is_empty() {
                    argv.push("--args".to_string());
                    argv.extend(request.args.iter().cloned());
                }
                let pid = self.spawn_detached("open", &argv).await?;
                return Ok(LaunchOutcome {
                    label: format!("`{target}`"),
                    detail: format!("open {}", argv.join(" ")),
                    pid: Some(pid),
                    extra_needles: Vec::new(),
                });
            }
            if let Some(url) = &request.url {
                let norm = normalize_url(url);
                let pid = self
                    .spawn_detached("open", std::slice::from_ref(&norm))
                    .await?;
                return Ok(LaunchOutcome {
                    label: format!("URL {norm}"),
                    detail: "open".to_string(),
                    pid: Some(pid),
                    extra_needles: Vec::new(),
                });
            }
            Err(MusedError::Validation(
                "desktop.open_app needs one of `app`, `desktop_entry` or `url`.".into(),
            ))
        }
    }
}

#[cfg(target_os = "windows")]
mod windows {
    use super::*;

    impl BuiltInDesktop {
        pub(super) async fn launch_app(
            &self,
            request: &LaunchRequest,
        ) -> Result<LaunchOutcome, MusedError> {
            let explicit_app = request
                .app
                .clone()
                .or_else(|| request.desktop_entry.clone());
            let (target, mut launch_args) = if let Some(app_name) = explicit_app {
                let mut a = request.args.clone();
                if let Some(url) = &request.url {
                    a.push(normalize_url(url));
                }
                (app_name, a)
            } else {
                let url = request
                    .url
                    .as_deref()
                    .map(normalize_url)
                    .unwrap_or_default();
                (url, request.args.clone())
            };
            if request.accessibility
                && is_chromium_like(&target)
                && !launch_args.iter().any(|a| a == ACCESSIBILITY_FLAG)
            {
                launch_args.insert(0, ACCESSIBILITY_FLAG.to_string());
            }
            let escaped = target.replace('\'', "''");
            let mut ps = format!("Start-Process -FilePath '{escaped}'");
            if !launch_args.is_empty() {
                let list = launch_args
                    .iter()
                    .map(|a| format!("'{}'", a.replace('\'', "''")))
                    .collect::<Vec<_>>()
                    .join(",");
                ps.push_str(&format!(" -ArgumentList {list}"));
            }
            let (ok, _, err) = self
                .run_cmd(
                    "powershell",
                    &["-NoProfile", "-Command", &ps],
                    None,
                    Duration::from_secs(10),
                )
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Start-Process failed for `{target}`: {}",
                    err.trim()
                )));
            }
            Ok(LaunchOutcome {
                label: format!("`{target}`"),
                detail: "Start-Process".to_string(),
                pid: None,
                extra_needles: Vec::new(),
            })
        }
    }
}
