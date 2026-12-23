//! Discovery and safe bounded loading of workspace/user context files (`AGENTS.md`, `CLAUDE.md`)
//! and custom append-prompt instructions.

use std::collections::HashSet;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::config::{env_bool, env_int, expand_tilde, home_from_env, resolve_paths, EnvMap};
use crate::workspace::is_sensitive_root;

pub const DEFAULT_CONTEXT_FILES_MAX_CHARS: usize = 24 * 1024;
pub const DEFAULT_CONTEXT_FILE_MAX_CHARS: usize = 12 * 1024;
pub const DEFAULT_APPEND_PROMPT_MAX_CHARS: usize = 12 * 1024;

const BINARY_PROBE_BYTES: usize = 8192;
const TRUNCATED_MARKER: &str = "\n... [truncated]";
const MAX_PATH_PROBE_LEN: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ContextFile {
    pub path: PathBuf,
    pub display_path: String,
    /// `"user"` or `"project"`
    pub scope: String,
    pub content: String,
    pub truncated: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct AppendPromptResult {
    /// Human-readable source labels (e.g. `"user:~/.config/mused/append.md"`,
    /// `"project:.mused/APPEND.md"`, `"env:MUSED_APPEND_PROMPT"`, `"cli:--append-prompt"`).
    pub sources: Vec<String>,
    pub content: String,
    pub truncated: bool,
}

fn get_env_trimmed(env: Option<&EnvMap>, name: &str) -> Option<String> {
    let raw = match env {
        Some(map) => map.get(name).cloned(),
        None => std::env::var(name).ok(),
    }?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn format_user_display_path(
    file_path: &Path,
    config_dir: &Path,
    home: &Path,
    filename: &str,
) -> String {
    if config_dir == home.join(".config").join("mused") {
        format!("~/.config/mused/{filename}")
    } else {
        file_path.display().to_string()
    }
}

fn format_relative_posix(path: &Path, root: &Path) -> String {
    match path.strip_prefix(root) {
        Ok(rel) => {
            let joined = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            if joined.is_empty() {
                path.file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("")
                    .to_string()
            } else {
                joined
            }
        }
        Err(_) => path
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::to_string)
            .unwrap_or_else(|| path.display().to_string()),
    }
}

/// Truncate UTF-8 text on a character boundary to fit within `max_chars` (when possible)
/// and append `\n... [truncated]` when truncation occurs.
fn truncate_text(text: &str, max_chars: usize, force_truncated: bool) -> (String, bool) {
    let char_count = text.chars().count();
    if char_count <= max_chars && !force_truncated {
        return (text.to_string(), false);
    }

    let marker_chars = TRUNCATED_MARKER.chars().count();
    let keep_chars = if max_chars > marker_chars {
        max_chars - marker_chars
    } else {
        max_chars
    };

    let end_byte = text
        .char_indices()
        .nth(keep_chars)
        .map(|(idx, _)| idx)
        .unwrap_or(text.len());
    let mut out = text[..end_byte].trim_end().to_string();
    out.push_str(TRUNCATED_MARKER);
    (out, true)
}

/// Safely read a UTF-8 text file with a bounded byte read and binary/UTF-8 probe.
/// Returns `None` if the file cannot be opened, appears binary (NUL byte or invalid UTF-8),
/// or is empty/whitespace-only.
fn read_bounded_utf8_file(path: &Path, max_chars: usize) -> Option<(String, bool)> {
    if max_chars == 0 {
        return None;
    }

    let file = fs::File::open(path).ok()?;
    let read_limit = (max_chars.saturating_mul(4)).saturating_add(BINARY_PROBE_BYTES) as u64;

    let mut buf = Vec::new();
    file.take(read_limit.saturating_add(1))
        .read_to_end(&mut buf)
        .ok()?;

    let read_truncated = (buf.len() as u64) > read_limit;
    if read_truncated {
        buf.truncate(read_limit as usize);
    }

    let probe_len = buf.len().min(BINARY_PROBE_BYTES);
    let probe = &buf[..probe_len];
    if probe.contains(&0u8) {
        return None;
    }
    if let Err(err) = std::str::from_utf8(probe) {
        let incomplete_at_end = err.error_len().is_none()
            && (probe.len() - err.valid_up_to()) <= 3
            && (buf.len() > probe_len || read_truncated);
        if !incomplete_at_end {
            return None;
        }
    }

    if buf.contains(&0u8) {
        return None;
    }

    let text = match std::str::from_utf8(&buf) {
        Ok(s) => s,
        Err(err) => {
            if read_truncated && err.error_len().is_none() && (buf.len() - err.valid_up_to()) <= 3 {
                std::str::from_utf8(&buf[..err.valid_up_to()]).ok()?
            } else {
                return None;
            }
        }
    };

    let trimmed = text.strip_prefix('\u{feff}').unwrap_or(text).trim();
    if trimmed.is_empty() {
        return None;
    }

    Some(truncate_text(trimmed, max_chars, read_truncated))
}

/// Verify a user-scoped file exists and (if it is a symlink) resolves within `config_dir` or `home`.
fn resolve_safe_user_file(path: &Path, config_dir: &Path, home: &Path) -> Option<PathBuf> {
    let meta = fs::symlink_metadata(path).ok()?;
    if meta.file_type().is_symlink() {
        let canon = path.canonicalize().ok()?;
        if !canon.is_file() {
            return None;
        }
        let canon_cfg = config_dir.canonicalize().ok();
        let canon_home = home.canonicalize().ok();
        let inside_cfg = canon_cfg.as_ref().is_some_and(|c| canon.starts_with(c));
        let inside_home = canon_home.as_ref().is_some_and(|h| canon.starts_with(h));
        if !inside_cfg && !inside_home {
            return None;
        }
        Some(canon)
    } else if meta.is_file() {
        path.canonicalize().ok()
    } else {
        None
    }
}

/// Verify a project-scoped file exists and resolves within `confinement_root`.
fn resolve_safe_confined_file(path: &Path, confinement_root: &Path) -> Option<PathBuf> {
    let _meta = fs::symlink_metadata(path).ok()?;
    let canon = path.canonicalize().ok()?;
    if !canon.is_file() || !canon.starts_with(confinement_root) {
        return None;
    }
    Some(canon)
}

fn looks_like_file_path_candidate(val: &str) -> bool {
    !val.is_empty()
        && val.len() <= MAX_PATH_PROBE_LEN
        && !val.contains('\n')
        && !val.contains('\r')
        && !val.contains('\0')
}

/// Discover user-level and project-level context files (`AGENTS.md`, `CLAUDE.md`).
///
/// Order: user-level `<config_dir>/AGENTS.md` first (lowest precedence), followed by project
/// files walked from repository root down to `cwd` (highest precedence).
pub fn discover_context_files(cwd: Option<&Path>, env: Option<&EnvMap>) -> Vec<ContextFile> {
    if !env_bool("MUSED_AUTO_CONTEXT_FILES", true, env) {
        return Vec::new();
    }

    let max_total_i64 = env_int(
        "MUSED_CONTEXT_FILES_MAX_CHARS",
        DEFAULT_CONTEXT_FILES_MAX_CHARS as i64,
        env,
    );
    if max_total_i64 <= 0 {
        return Vec::new();
    }
    let mut remaining_budget = max_total_i64 as usize;

    let paths = resolve_paths(env);
    let home = home_from_env(env);
    let mut seen_paths: HashSet<PathBuf> = HashSet::new();
    let mut out: Vec<ContextFile> = Vec::new();

    // 1. User-level context file: <config_dir>/AGENTS.md
    let user_agents = paths.config_dir.join("AGENTS.md");
    if remaining_budget > 0 {
        if let Some(canon_user) = resolve_safe_user_file(&user_agents, &paths.config_dir, &home) {
            if !seen_paths.contains(&canon_user) {
                let per_file_cap = DEFAULT_CONTEXT_FILE_MAX_CHARS.min(remaining_budget);
                if let Some((content, truncated)) =
                    read_bounded_utf8_file(&canon_user, per_file_cap)
                {
                    let used = content.chars().count();
                    remaining_budget = remaining_budget.saturating_sub(used);
                    seen_paths.insert(canon_user.clone());
                    out.push(ContextFile {
                        path: canon_user,
                        display_path: format_user_display_path(
                            &user_agents,
                            &paths.config_dir,
                            &home,
                            "AGENTS.md",
                        ),
                        scope: "user".to_string(),
                        content,
                        truncated,
                    });
                }
            }
        }
    }

    // 2. Project-level walk-up from cwd to repo root (.git) or stopping before home / fs root
    let Some(cwd_path) = cwd else {
        return out;
    };
    if !cwd_path.is_dir() || is_sensitive_root(cwd_path, env) {
        return out;
    }
    let Ok(canon_cwd) = cwd_path.canonicalize() else {
        return out;
    };
    let canon_home = home.canonicalize().unwrap_or_else(|_| home.clone());

    let mut dir_chain: Vec<PathBuf> = Vec::new();
    let mut current = canon_cwd.as_path();
    loop {
        if fs::symlink_metadata(current.join(".git")).is_ok() {
            dir_chain.push(current.to_path_buf());
            break;
        }
        let is_fs_root = current.parent().is_none() || current.parent() == Some(current);
        if current == canon_home.as_path() || is_fs_root {
            break;
        }
        dir_chain.push(current.to_path_buf());
        match current.parent() {
            Some(parent) => current = parent,
            None => break,
        }
    }

    if dir_chain.is_empty() {
        return out;
    }

    dir_chain.reverse();
    let confinement_root = dir_chain[0].clone();

    for dir in &dir_chain {
        if remaining_budget == 0 {
            break;
        }

        for filename in ["AGENTS.md", "CLAUDE.md"] {
            let candidate = dir.join(filename);
            let Some(canon_file) = resolve_safe_confined_file(&candidate, &confinement_root) else {
                continue;
            };
            if seen_paths.contains(&canon_file) {
                // Already loaded this canonical file; stop falling back in the same dir.
                break;
            }
            let per_file_cap = DEFAULT_CONTEXT_FILE_MAX_CHARS.min(remaining_budget);
            if let Some((content, truncated)) = read_bounded_utf8_file(&canon_file, per_file_cap) {
                let used = content.chars().count();
                remaining_budget = remaining_budget.saturating_sub(used);
                seen_paths.insert(canon_file.clone());
                out.push(ContextFile {
                    path: canon_file,
                    display_path: format_relative_posix(&candidate, &confinement_root),
                    scope: "project".to_string(),
                    content,
                    truncated,
                });
                break;
            }
        }
    }

    out
}

/// Format discovered context files into a structured prompt section.
pub fn build_context_files_prompt(cwd: Option<&Path>, env: Option<&EnvMap>) -> String {
    let files = discover_context_files(cwd, env);
    if files.is_empty() {
        return String::new();
    }

    let mut sections = Vec::with_capacity(files.len() + 1);
    sections.push(
        "[Project & User Context Files]\n\
Follow these discovered workspace and user instruction files (project-scoped files take precedence over user defaults; deeper directories override parent directories):"
            .to_string(),
    );

    for f in files {
        sections.push(format!(
            "### [{}] {}\n{}",
            f.scope, f.display_path, f.content
        ));
    }

    sections.join("\n\n")
}

struct AppendAccumulator {
    seen_paths: HashSet<PathBuf>,
    sources: Vec<String>,
    parts: Vec<String>,
    remaining: usize,
    truncated: bool,
}

impl AppendAccumulator {
    fn new(budget: usize) -> Self {
        Self {
            seen_paths: HashSet::new(),
            sources: Vec::new(),
            parts: Vec::new(),
            remaining: budget,
            truncated: false,
        }
    }

    fn avail_for_next(&self) -> usize {
        let sep_len = if self.parts.is_empty() { 0 } else { 2 };
        self.remaining.saturating_sub(sep_len)
    }

    fn push_section(&mut self, label: String, text: String, was_truncated: bool) -> bool {
        let sep_len = if self.parts.is_empty() { 0 } else { 2 };
        if self.remaining <= sep_len {
            self.truncated = true;
            return false;
        }
        let avail = self.remaining - sep_len;
        let (final_text, trunc) = if was_truncated {
            (text, true)
        } else {
            truncate_text(&text, avail, false)
        };
        let used = final_text.chars().count() + sep_len;
        self.remaining = self.remaining.saturating_sub(used);
        self.sources.push(label);
        self.parts.push(final_text);
        if trunc {
            self.truncated = true;
            return false;
        }
        self.remaining > 0
    }

    fn push_text_or_path(&mut self, raw: &str, label: &str, home: &Path) -> bool {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return true;
        }
        let avail = self.avail_for_next();
        if avail == 0 {
            self.truncated = true;
            return false;
        }

        if looks_like_file_path_candidate(trimmed) {
            let expanded = expand_tilde(trimmed, home);
            if expanded.is_file() {
                let canon = expanded.canonicalize().unwrap_or(expanded);
                if !self.seen_paths.insert(canon.clone()) {
                    return true;
                }
                if let Some((content, trunc)) = read_bounded_utf8_file(&canon, avail) {
                    return self.push_section(label.to_string(), content, trunc);
                }
                // Binary or empty file: skip cleanly.
                return true;
            }
        }

        self.push_section(label.to_string(), trimmed.to_string(), false)
    }

    fn into_result(self) -> AppendPromptResult {
        AppendPromptResult {
            sources: self.sources,
            content: self.parts.join("\n\n"),
            truncated: self.truncated,
        }
    }
}

/// Resolve and combine custom append-prompt instructions from user config, project `.mused/APPEND.md`,
/// `MUSED_APPEND_PROMPT`, and CLI `--append-prompt`.
pub fn resolve_append_prompt(
    cwd: Option<&Path>,
    cli_append: Option<&str>,
    env: Option<&EnvMap>,
) -> AppendPromptResult {
    let paths = resolve_paths(env);
    let home = home_from_env(env);
    let mut acc = AppendAccumulator::new(DEFAULT_APPEND_PROMPT_MAX_CHARS);

    // 1. User file: <config_dir>/append.md
    let user_append = paths.config_dir.join("append.md");
    let avail = acc.avail_for_next();
    if avail > 0 {
        if let Some(canon_user) = resolve_safe_user_file(&user_append, &paths.config_dir, &home) {
            if acc.seen_paths.insert(canon_user.clone()) {
                if let Some((content, trunc)) = read_bounded_utf8_file(&canon_user, avail) {
                    let label = format!(
                        "user:{}",
                        format_user_display_path(
                            &user_append,
                            &paths.config_dir,
                            &home,
                            "append.md"
                        )
                    );
                    if !acc.push_section(label, content, trunc) {
                        return acc.into_result();
                    }
                }
            }
        }
    }

    // 2. Project file: <cwd>/.mused/APPEND.md
    if let Some(cwd_path) = cwd {
        if cwd_path.is_dir() && !is_sensitive_root(cwd_path, env) {
            if let Ok(canon_cwd) = cwd_path.canonicalize() {
                let proj_append = canon_cwd.join(".mused").join("APPEND.md");
                if let Some(canon_proj) = resolve_safe_confined_file(&proj_append, &canon_cwd) {
                    if acc.seen_paths.insert(canon_proj.clone()) {
                        let avail = acc.avail_for_next();
                        if avail > 0 {
                            if let Some((content, trunc)) =
                                read_bounded_utf8_file(&canon_proj, avail)
                            {
                                if !acc.push_section(
                                    "project:.mused/APPEND.md".to_string(),
                                    content,
                                    trunc,
                                ) {
                                    return acc.into_result();
                                }
                            }
                        } else {
                            acc.truncated = true;
                            return acc.into_result();
                        }
                    }
                }
            }
        }
    }

    // 3. Env: MUSED_APPEND_PROMPT
    if let Some(env_val) = get_env_trimmed(env, "MUSED_APPEND_PROMPT") {
        if !acc.push_text_or_path(&env_val, "env:MUSED_APPEND_PROMPT", &home) {
            return acc.into_result();
        }
    }

    // 4. CLI: --append-prompt
    if let Some(cli_val) = cli_append {
        let _ = acc.push_text_or_path(cli_val, "cli:--append-prompt", &home);
    }

    acc.into_result()
}

/// Format resolved custom append-prompt instructions into a `[Custom Instructions]` prompt block.
pub fn build_append_prompt(
    cwd: Option<&Path>,
    cli_append: Option<&str>,
    env: Option<&EnvMap>,
) -> String {
    let resolved = resolve_append_prompt(cwd, cli_append, env);
    if resolved.content.trim().is_empty() {
        return String::new();
    }
    format!("[Custom Instructions]\n{}", resolved.content)
}
