//! Confined local workspace FS tools with native ACP `fs/*` routing and inline diffs.
//!
//! All operations strictly confine paths to the active session's resolved `cwd`
//! (rejecting path traversal, outside absolute paths, Windows drive-relative paths,
//! NUL bytes, and existing/dangling/directory symlinks escaping `cwd` before any I/O
//! or permission prompt). By design, this module enforces ZERO filename secret denylist
//! so dotfiles such as `.env` inside `cwd` remain readable and editable.

use std::borrow::Cow;
use std::cell::RefCell;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::ffi::OsString;
use std::fs;
use std::io::{self, BufRead, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use regex::{Regex, RegexBuilder};
use serde_json::{json, Value};
use similar::TextDiff;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use mused_core::config::EnvMap;
use mused_core::hash::{sha256_hex, Sha256Stream};
use mused_core::workspace::{is_sensitive_root, WorkspaceStateStore, DEFAULT_EXCLUDED_DIRS};
use mused_core::MusedError;

use crate::permissions::{
    touches_git_dir, PermissionAction, PermissionGate, PermissionRequest, PermissionRequester,
    GIT_METADATA_WARNING, SCOPE_LOCAL_EXEC,
};
use crate::protocol::{
    ContentToolCallContent, FileEditToolCallContent, FsReadTextFileParams, FsWriteTextFileParams,
    SessionUpdate, TerminalCreateParams, TerminalCreateResult, TerminalIdParams,
    TerminalOutputResult, TerminalToolCallContent, TerminalWaitForExitResult, ToolCallContent,
    ToolCallLocation,
};

pub const WORKSPACE_TOOL_NAMES: &[&str] = &[
    // Canonical standard ACP coding tools
    "workspace.read_file",
    "workspace.edit_file",
    "workspace.write_file",
    "workspace.delete_file",
    "workspace.move_file",
    "workspace.list_files",
    "workspace.glob",
    "workspace.grep",
    "workspace.run_command",
    "workspace.read_skill",
    // Standard coding-agent short aliases
    "workspace.read",
    "workspace.edit",
    "workspace.write",
    "workspace.delete",
    "workspace.rm",
    "workspace.move",
    "workspace.mv",
    "workspace.rename",
    "workspace.find",
    "workspace.find_files",
    "workspace.search",
    "workspace.bash",
    "workspace.exec",
];

pub const DEFAULT_READ_MAX_LINES: usize = 2_000;
pub const DEFAULT_READ_MAX_BYTES: usize = 256 * 1024;
pub const FILE_HASH_PREFIX_LEN: usize = 12;
const BINARY_PROBE_BYTES: usize = 8 * 1024;
const MAX_FULL_HASH_BYTES: u64 = 16 * 1024 * 1024;
pub const DEFAULT_LIST_MAX_ENTRIES: usize = 200;
pub const DEFAULT_GREP_MAX_RESULTS: usize = 100;
const MAX_GREP_FILE_BYTES: u64 = 4 * 1024 * 1024;
pub const DEFAULT_EXEC_TIMEOUT_SECS: u64 = 120;
pub const MAX_EXEC_TIMEOUT_SECS: u64 = 600;
pub const MAX_EXEC_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_SYMLINK_DEPTH: usize = 40;

pub fn is_workspace_tool(tool_name: &str) -> bool {
    WORKSPACE_TOOL_NAMES.contains(&tool_name)
}

/// Built-in workspace tools that never mutate workspace state. This exact
/// list (canonical names + read aliases) is the only basis for treating a
/// workspace call as read-only; `run_command`/`bash`/`exec` and every
/// write/edit/delete/move tool stay ordered barriers.
pub const WORKSPACE_READ_ONLY_TOOL_NAMES: &[&str] = &[
    "read_file",
    "list_files",
    "glob",
    "grep",
    "read_skill",
    "read",
    "find",
    "find_files",
    "search",
];

pub fn is_workspace_tool_read_only(tool_name: &str) -> bool {
    let short = tool_name.strip_prefix("workspace.").unwrap_or(tool_name);
    WORKSPACE_READ_ONLY_TOOL_NAMES.contains(&short)
}

/// Capabilities advertised by the ACP client for native `fs/*` RPCs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClientFsCaps {
    pub read_text_file: bool,
    pub write_text_file: bool,
}

/// Error returned by a [`ClientFsRequester`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientFsError {
    /// Client does not implement the requested `fs/*` method (`-32601`).
    Unsupported,
    /// Target file does not exist on the client.
    NotFound,
    /// Other RPC or transport error.
    Failed(String),
}

/// Async transport abstraction for native ACP `fs/read_text_file` & `fs/write_text_file`.
#[async_trait]
pub trait ClientFsRequester: Send + Sync {
    async fn read_text_file(&self, params: FsReadTextFileParams) -> Result<String, ClientFsError>;
    async fn write_text_file(&self, params: FsWriteTextFileParams) -> Result<(), ClientFsError>;
}

/// Error returned by a [`ClientTerminalRequester`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientTerminalError {
    /// Client does not implement the requested `terminal/*` method (`-32601`).
    Unsupported,
    /// Other RPC or transport error.
    Failed(String),
}

/// Async transport abstraction for native ACP `terminal/*` RPCs.
#[async_trait]
pub trait ClientTerminalRequester: Send + Sync {
    async fn create(
        &self,
        params: TerminalCreateParams,
    ) -> Result<TerminalCreateResult, ClientTerminalError>;
    async fn output(
        &self,
        params: TerminalIdParams,
    ) -> Result<TerminalOutputResult, ClientTerminalError>;
    async fn wait_for_exit(
        &self,
        params: TerminalIdParams,
    ) -> Result<TerminalWaitForExitResult, ClientTerminalError>;
    async fn kill(&self, params: TerminalIdParams) -> Result<(), ClientTerminalError>;
    async fn release(&self, params: TerminalIdParams) -> Result<(), ClientTerminalError>;
}

fn is_windows_drive_relative(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    bytes.len() >= 2
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && !matches!(bytes.get(2), Some(b'/' | b'\\'))
}

fn is_windows_drive_absolute(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\')
}

/// Resolve `candidate` lexically while following any symlink (including dangling and
/// directory symlinks) so escaping targets are always detected before I/O.
fn resolve_with_symlinks(candidate: &Path) -> Result<PathBuf, MusedError> {
    Ok(resolve_with_symlinks_counted(candidate)?.0)
}

/// As [`resolve_with_symlinks`], also returning how many symlink components
/// resolution traversed (the count capped by `MAX_SYMLINK_DEPTH`). The walk
/// stores this per directory frame as its hop budget.
fn resolve_with_symlinks_counted(candidate: &Path) -> Result<(PathBuf, usize), MusedError> {
    let mut resolved = PathBuf::with_capacity(candidate.as_os_str().len());
    resolve_parts(candidate, &mut resolved, candidate)
}

/// Resolve only the suffix of `candidate` below the canonical workspace
/// `cwd`: the cwd prefix was canonicalized at construction, so its
/// components need no per-component lstat. Suffix components (including
/// `..` and symlink expansions that leave cwd) are resolved exactly as
/// in [`resolve_with_symlinks_counted`], so confinement semantics and
/// error strings are unchanged.
fn resolve_suffix_under_cwd(
    cwd: &Path,
    candidate: &Path,
    suffix: &Path,
) -> Result<PathBuf, MusedError> {
    let mut resolved = PathBuf::with_capacity(candidate.as_os_str().len());
    resolved.push(cwd);
    Ok(resolve_parts(candidate, &mut resolved, suffix)?.0)
}

/// One borrowed path component awaiting resolution. Only symlink targets
/// allocate (`Owned`); the candidate's own components are borrowed.
enum ResolvePart<'a> {
    Root,
    Parent,
    Normal(&'a std::ffi::OsStr),
    Owned(OsString),
}

fn resolve_parts(
    candidate: &Path,
    resolved: &mut PathBuf,
    parts_path: &Path,
) -> Result<(PathBuf, usize), MusedError> {
    let mut pending: VecDeque<ResolvePart<'_>> = VecDeque::new();
    for comp in parts_path.components() {
        match comp {
            Component::Prefix(p) => pending.push_back(ResolvePart::Normal(p.as_os_str())),
            Component::RootDir => pending.push_back(ResolvePart::Root),
            Component::CurDir => {}
            Component::ParentDir => pending.push_back(ResolvePart::Parent),
            Component::Normal(seg) => pending.push_back(ResolvePart::Normal(seg)),
        }
    }

    let mut symlink_hops = 0usize;
    while let Some(part) = pending.pop_front() {
        match part {
            ResolvePart::Root => {
                resolved.push(std::path::MAIN_SEPARATOR_STR);
                continue;
            }
            ResolvePart::Parent => {
                resolved.pop();
                continue;
            }
            ResolvePart::Normal(seg) => resolved.push(seg),
            ResolvePart::Owned(seg) => resolved.push(&seg),
        }

        if let Ok(meta) = fs::symlink_metadata(&*resolved) {
            if meta.file_type().is_symlink() {
                symlink_hops += 1;
                if symlink_hops > MAX_SYMLINK_DEPTH {
                    return Err(MusedError::Validation(format!(
                        "symlink loop detected while resolving {}",
                        candidate.display()
                    )));
                }
                let link_target = fs::read_link(&*resolved).map_err(|e| {
                    MusedError::Validation(format!(
                        "unable to read symlink {}: {e}",
                        resolved.display()
                    ))
                })?;

                // Remove the symlink component itself.
                resolved.pop();

                let mut target_parts: Vec<ResolvePart<'static>> = Vec::new();
                if link_target.is_absolute() {
                    resolved.clear();
                }
                for tc in link_target.components() {
                    match tc {
                        Component::Prefix(p) => {
                            target_parts.push(ResolvePart::Owned(p.as_os_str().to_os_string()))
                        }
                        Component::RootDir => target_parts.push(ResolvePart::Root),
                        Component::CurDir => {}
                        Component::ParentDir => target_parts.push(ResolvePart::Parent),
                        Component::Normal(seg) => {
                            target_parts.push(ResolvePart::Owned(seg.to_os_string()))
                        }
                    }
                }
                for tp in target_parts.into_iter().rev() {
                    pending.push_front(tp);
                }
            }
        }
    }

    Ok((std::mem::take(resolved), symlink_hops))
}

fn is_binary_probe(probe: &[u8], file_size: u64) -> bool {
    if probe.contains(&0) {
        return true;
    }
    match std::str::from_utf8(probe) {
        Ok(_) => false,
        Err(err) => {
            // Allow up to 3 trailing bytes of an incomplete UTF-8 code point when
            // the probe stopped before EOF.
            !(err.error_len().is_none()
                && file_size > probe.len() as u64
                && (probe.len() - err.valid_up_to()) <= 3)
        }
    }
}

fn detect_binary_mime(probe: &[u8], rel_display: &str) -> &'static str {
    if probe.starts_with(b"\x89PNG") {
        return "image/png";
    }
    if probe.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return "image/jpeg";
    }
    if probe.starts_with(b"GIF87a") || probe.starts_with(b"GIF89a") {
        return "image/gif";
    }
    if probe.starts_with(b"%PDF-") {
        return "application/pdf";
    }
    if probe.starts_with(b"PK\x03\x04") {
        return "application/zip";
    }
    if probe.starts_with(b"\x7fELF") {
        return "application/x-elf";
    }
    if probe.starts_with(&[0x1F, 0x8B]) {
        return "application/gzip";
    }
    if probe.len() >= 12 && &probe[0..4] == b"RIFF" && &probe[8..12] == b"WEBP" {
        return "image/webp";
    }
    if probe.len() >= 4
        && matches!(
            &probe[0..4],
            [0xFE, 0xED, 0xFA, 0xCE]
                | [0xFE, 0xED, 0xFA, 0xCF]
                | [0xCE, 0xFA, 0xED, 0xFE]
                | [0xCF, 0xFA, 0xED, 0xFE]
                | [0xCA, 0xFE, 0xBA, 0xBE]
        )
    {
        return "application/x-mach-binary";
    }
    if probe.starts_with(b"MZ") {
        return "application/vnd.microsoft.portable-executable";
    }
    let guessed = mused_core::media::guess_mime_type(rel_display);
    if guessed.starts_with("text/") {
        "application/octet-stream"
    } else {
        guessed
    }
}

fn append_footer(body: &mut String, footer: &str) {
    if !body.is_empty() && !body.ends_with('\n') {
        body.push('\n');
    }
    body.push_str(footer);
}

fn validate_expected_hash(raw: Option<&str>) -> Result<Option<String>, MusedError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let trimmed = raw.trim().to_ascii_lowercase();
    if !(6..=64).contains(&trimmed.len()) || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(MusedError::Validation(format!(
            "Invalid expected_hash {raw:?}: must be 6..=64 ASCII hex characters"
        )));
    }
    Ok(Some(trimmed))
}

struct LineSpan<'a> {
    line_no: usize,
    start: usize,
    content_end: usize,
    end: usize,
    text: &'a str,
    normalized: Cow<'a, str>,
}

/// Whitespace-normalize a line for fuzzy matching: trim spaces/tabs/CR at
/// both ends and collapse internal space/tab runs to one space. When the
/// trimmed slice already has single-space separation (the common case for
/// indented code) it is borrowed instead of allocating a copy per line.
fn normalize_line_for_fuzzy(line: &str) -> Cow<'_, str> {
    let trimmed = line.trim_matches([' ', '\t', '\r']);
    let mut prev_space = false;
    let mut needs_collapse = false;
    for &byte in trimmed.as_bytes() {
        if byte == b'\t' || (byte == b' ' && prev_space) {
            needs_collapse = true;
            break;
        }
        prev_space = byte == b' ';
    }
    if !needs_collapse {
        return Cow::Borrowed(trimmed);
    }
    let mut out = String::with_capacity(trimmed.len());
    let mut in_ws = false;
    for ch in trimmed.chars() {
        if ch == ' ' || ch == '\t' {
            if !in_ws {
                out.push(' ');
                in_ws = true;
            }
        } else {
            out.push(ch);
            in_ws = false;
        }
    }
    Cow::Owned(out)
}

/// Whitespace-normalized line matches for the fuzzy edit fallback.
///
/// Instead of comparing every window position by position, count how
/// often each distinct old line occurs in the file, anchor on the rarest
/// old line, and only verify windows that line up with an anchor
/// occurrence. The returned match starts are exactly the set (and order)
/// the naive window scan returns: every true match contains the anchor
/// line at the anchor offset, and every candidate is fully verified.
fn find_normalized_matches(file_lines: &[LineSpan<'_>], old_lines: &[Cow<'_, str>]) -> Vec<usize> {
    let win = old_lines.len();
    if win == 0 || old_lines.iter().all(|l| l.is_empty()) || file_lines.len() < win {
        return Vec::new();
    }
    let mut distinct: HashMap<&str, usize> = HashMap::with_capacity(win);
    let mut distinct_lines: Vec<&str> = Vec::new();
    for ol in old_lines {
        let key = ol.as_ref();
        if !distinct.contains_key(key) {
            distinct.insert(key, distinct_lines.len());
            distinct_lines.push(key);
        }
    }
    let mut positions: Vec<Vec<usize>> = vec![Vec::new(); distinct_lines.len()];
    if distinct_lines.len() <= 16 {
        // Few distinct old lines: a length check plus equality against
        // each beats hashing every file line. A file line equals at
        // most one distinct line.
        for (i, fl) in file_lines.iter().enumerate() {
            let normalized = fl.normalized.as_ref();
            for (d, &dl) in distinct_lines.iter().enumerate() {
                if normalized.len() == dl.len() && normalized == dl {
                    positions[d].push(i);
                    break;
                }
            }
        }
    } else {
        for (i, fl) in file_lines.iter().enumerate() {
            if let Some(&d) = distinct.get(fl.normalized.as_ref()) {
                positions[d].push(i);
            }
        }
    }
    // Rarest anchor occurrence; ties keep the earliest old-line offset.
    let mut anchor_k = 0usize;
    let mut anchor_positions: &[usize] = &positions[distinct[old_lines[0].as_ref()]];
    for (k, ol) in old_lines.iter().enumerate().skip(1) {
        let pos = &positions[distinct[ol.as_ref()]];
        if pos.len() < anchor_positions.len() {
            anchor_k = k;
            anchor_positions = pos;
        }
    }
    let mut matches = Vec::new();
    for &pos in anchor_positions {
        if pos < anchor_k {
            continue;
        }
        let i = pos - anchor_k;
        if i + win > file_lines.len() {
            break;
        }
        if file_lines[i..i + win]
            .iter()
            .zip(old_lines)
            .all(|(fl, ol)| fl.normalized.as_ref() == ol.as_ref())
        {
            matches.push(i);
        }
    }
    matches
}

fn split_line_spans(text: &str) -> Vec<LineSpan<'_>> {
    let mut spans = Vec::new();
    let mut offset = 0usize;
    for (line_no, raw) in (1usize..).zip(text.split_inclusive('\n')) {
        let start = offset;
        let end = start + raw.len();
        let without_lf = raw.strip_suffix('\n').unwrap_or(raw);
        let stripped = without_lf.strip_suffix('\r').unwrap_or(without_lf);
        let content_end = start + stripped.len();
        spans.push(LineSpan {
            line_no,
            start,
            content_end,
            end,
            text: stripped,
            normalized: normalize_line_for_fuzzy(stripped),
        });
        offset = end;
    }
    spans
}

/// Yield similarity tokens: maximal runs of alphanumeric or `_` chars,
/// exactly the pieces `split(|c| !c.is_alphanumeric() && c != '_')`
/// keeps. ASCII lines take a byte scan; other lines keep the char split
/// so Unicode alphanumeric tokens are unchanged.
fn for_each_similarity_token<'a>(line: &'a str, mut f: impl FnMut(&'a str)) {
    if line.is_ascii() {
        let bytes = line.as_bytes();
        let mut start = None;
        for (i, &byte) in bytes.iter().enumerate() {
            if byte.is_ascii_alphanumeric() || byte == b'_' {
                if start.is_none() {
                    start = Some(i);
                }
            } else if let Some(s) = start.take() {
                f(&line[s..i]);
            }
        }
        if let Some(s) = start {
            f(&line[s..]);
        }
    } else {
        for tok in line.split(|c: char| !c.is_alphanumeric() && c != '_') {
            if !tok.is_empty() {
                f(tok);
            }
        }
    }
}

/// Id of `tok` in the old-token map under ASCII lowercasing, matching
/// `tok.to_ascii_lowercase()` set membership without allocating for
/// tokens up to 64 bytes (only ASCII A-Z bytes change, so the lowered
/// stack buffer stays valid UTF-8).
fn similarity_token_id(map: &HashMap<String, u32>, tok: &str) -> Option<u32> {
    if !tok.bytes().any(|b| b.is_ascii_uppercase()) {
        return map.get(tok).copied();
    }
    if tok.len() <= 64 {
        let mut buf = [0u8; 64];
        for (dst, &byte) in buf.iter_mut().zip(tok.as_bytes()) {
            *dst = byte.to_ascii_lowercase();
        }
        let lowered = std::str::from_utf8(&buf[..tok.len()]).unwrap_or(tok);
        return map.get(lowered).copied();
    }
    map.get(&tok.to_ascii_lowercase()).copied()
}

fn format_closest_region_error(
    rel_display: &str,
    file_lines: &[LineSpan<'_>],
    old_lines: &[Cow<'_, str>],
) -> String {
    if file_lines.is_empty() {
        return format!(
            "old_text not found in {rel_display} (exact and whitespace-normalized search both found 0 matches; file is empty)."
        );
    }

    let win = old_lines.len().clamp(1, 12).min(file_lines.len());

    // Old-token set as ids. Token overlap of a window is the size of the
    // intersection with this set, so file lines only need the ids of old
    // tokens they contain, computed once per line (not once per window).
    let mut old_token_ids: HashMap<String, u32> = HashMap::new();
    for line in old_lines {
        for_each_similarity_token(line.as_ref(), |tok| {
            if similarity_token_id(&old_token_ids, tok).is_none() {
                let id = old_token_ids.len() as u32;
                old_token_ids.insert(tok.to_ascii_lowercase(), id);
            }
        });
    }
    // Suffix counts of scoreable (non-empty) old positions, for exact
    // bound pruning: a window that cannot exceed the best score so far
    // can never replace it (ties keep the earliest window).
    let mut suffix_nonempty = vec![0usize; win + 1];
    for k in (0..win).rev() {
        suffix_nonempty[k] = suffix_nonempty[k + 1] + usize::from(!old_lines[k].is_empty());
    }
    // Longest token of each scoreable old line: a necessary substring
    // for the contains checks below, checked first as a cheap filter.
    let old_longest_token: Vec<&str> = old_lines[..win]
        .iter()
        .map(|line| {
            let mut longest = "";
            for_each_similarity_token(line.as_ref(), |tok| {
                if tok.len() > longest.len() {
                    longest = tok;
                }
            });
            longest
        })
        .collect();
    // Exact token prefilters: a file token can only be an old token if
    // its ASCII-lowercased first byte and (for short tokens) its length
    // occur among old tokens. Most tokens skip the hash lookup.
    let mut token_first_byte = [false; 256];
    let mut token_len_present = [false; 129];
    for tok in old_token_ids.keys() {
        token_first_byte[tok.as_bytes()[0] as usize] = true;
        if tok.len() < token_len_present.len() {
            token_len_present[tok.len()] = true;
        }
    }

    // Flat per-line old-token ids (deduped within a line) + offsets, and
    // each line's longest-token span (offset, len) for contains filters.
    let mut line_token_offsets: Vec<usize> = Vec::with_capacity(file_lines.len() + 1);
    let mut line_token_ids: Vec<u32> = Vec::new();
    let mut line_longest_token: Vec<(u32, u32)> = Vec::new();
    line_token_offsets.push(0);
    if old_token_ids.is_empty() && suffix_nonempty[0] == 0 {
        line_token_offsets.resize(file_lines.len() + 1, 0);
    } else {
        line_longest_token.reserve(file_lines.len());
        let mut seen_at = vec![0usize; old_token_ids.len()];
        for (line_idx, fl) in file_lines.iter().enumerate() {
            let stamp = line_idx + 1;
            let normalized = fl.normalized.as_ref();
            let base = normalized.as_ptr() as usize;
            let mut longest = (0u32, 0u32);
            for_each_similarity_token(normalized, |tok| {
                let offset = tok.as_ptr() as usize - base;
                if tok.len() > longest.1 as usize
                    && offset <= u32::MAX as usize
                    && tok.len() <= u32::MAX as usize
                {
                    longest = (offset as u32, tok.len() as u32);
                }
                if token_first_byte[tok.as_bytes()[0].to_ascii_lowercase() as usize]
                    && (tok.len() >= token_len_present.len() || token_len_present[tok.len()])
                {
                    if let Some(id) = similarity_token_id(&old_token_ids, tok) {
                        if seen_at[id as usize] != stamp {
                            seen_at[id as usize] = stamp;
                            line_token_ids.push(id);
                        }
                    }
                }
            });
            line_longest_token.push(longest);
            line_token_offsets.push(line_token_ids.len());
        }
    }
    let line_ids =
        |i: usize| -> &[u32] { &line_token_ids[line_token_offsets[i]..line_token_offsets[i + 1]] };

    // Sliding-window token refcounts: `overlap` is always the exact
    // old/window token-set intersection size for the current window.
    let mut refcounts = vec![0u32; old_token_ids.len()];
    let mut overlap = 0usize;
    for i in 0..win {
        for &id in line_ids(i) {
            if refcounts[id as usize] == 0 {
                overlap += 1;
            }
            refcounts[id as usize] += 1;
        }
    }

    let mut best_idx = 0usize;
    let mut best_score = 0usize;
    for i in 0..=(file_lines.len() - win) {
        let token_score = overlap * 10;
        if token_score + 100 * suffix_nonempty[0] > best_score {
            let mut score = token_score;
            for k in 0..win {
                if score + 100 * suffix_nonempty[k] <= best_score {
                    score = best_score;
                    break;
                }
                let ol = old_lines[k].as_ref();
                if ol.is_empty() {
                    continue;
                }
                let fl = file_lines[i + k].normalized.as_ref();
                if fl == ol {
                    score += 100;
                } else if fl.is_empty() {
                    // ol.contains("") is always true.
                    score += 50;
                } else if fl.len() > ol.len() {
                    // fl containing ol implies fl contains ol's longest
                    // token; check that first.
                    let longest = old_longest_token[k];
                    if (longest.is_empty() || fl.contains(longest)) && fl.contains(ol) {
                        score += 50;
                    }
                } else if fl.len() < ol.len() {
                    // ol containing fl implies ol contains fl's longest
                    // token; check that first.
                    let (off, len) = line_longest_token[i + k];
                    let longest = &fl[off as usize..(off + len) as usize];
                    if (longest.is_empty() || ol.contains(longest)) && ol.contains(fl) {
                        score += 50;
                    }
                }
                // Equal lengths and unequal: neither contains the other.
            }
            if score > best_score {
                best_score = score;
                best_idx = i;
            }
        }
        if i + win < file_lines.len() {
            for &id in line_ids(i) {
                refcounts[id as usize] -= 1;
                if refcounts[id as usize] == 0 {
                    overlap -= 1;
                }
            }
            for &id in line_ids(i + win) {
                if refcounts[id as usize] == 0 {
                    overlap += 1;
                }
                refcounts[id as usize] += 1;
            }
        }
    }

    let display_count = if best_score == 0 {
        win.min(6)
    } else {
        win.min(12)
    };
    let region_start = file_lines[best_idx].line_no;
    let mut region_end = region_start;
    let mut snippet_lines = Vec::new();
    let mut snippet_chars = 0usize;

    for fl in &file_lines[best_idx..(best_idx + display_count).min(file_lines.len())] {
        let entry = format!("L{}: {}", fl.line_no, fl.text);
        if !snippet_lines.is_empty() && snippet_chars + entry.len() + 1 > 1200 {
            break;
        }
        let capped = if entry.len() > 1200 {
            let mut cut = 1200;
            while cut > 0 && !entry.is_char_boundary(cut) {
                cut -= 1;
            }
            format!("{}...", &entry[..cut])
        } else {
            entry
        };
        snippet_chars += capped.len() + 1;
        region_end = fl.line_no;
        snippet_lines.push(capped);
        if snippet_lines.len() >= 12 {
            break;
        }
    }

    format!(
        "old_text not found in {rel_display} (exact and whitespace-normalized search both found 0 matches).\n\
         Closest region (lines {region_start}-{region_end}):\n{}",
        snippet_lines.join("\n")
    )
}

fn compute_unified_diff(rel_display: &str, old_text: Option<&str>, new_text: &str) -> String {
    let old_str = old_text.unwrap_or("");
    let old_header = if old_text.is_some() {
        format!("a/{rel_display}")
    } else {
        "/dev/null".to_string()
    };
    let new_header = format!("b/{rel_display}");
    TextDiff::from_lines(old_str, new_text)
        .unified_diff()
        .context_radius(3)
        .header(&old_header, &new_header)
        .to_string()
}

fn atomic_write_confined(path: &Path, content: &str) -> Result<(), MusedError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    // Fast path: the parent almost always exists; `create_dir_all`
    // stats every component even then. A missing/file parent still
    // goes through `create_dir_all` and errors exactly as before.
    if !parent.is_dir() {
        fs::create_dir_all(parent)?;
    }

    #[cfg(unix)]
    let existing_mode = fs::metadata(path).ok().map(|m| {
        use std::os::unix::fs::PermissionsExt;
        m.permissions().mode() & 0o777
    });

    let tmp_name = format!(
        ".mused-fs-{}-{}.tmp",
        std::process::id(),
        &Uuid::new_v4().simple().to_string()[..8]
    );
    let tmp_path = parent.join(tmp_name);
    let write_res = (|| -> Result<(), MusedError> {
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()?;
        #[cfg(unix)]
        if let Some(mode) = existing_mode {
            use std::os::unix::fs::PermissionsExt;
            let _ = file.set_permissions(fs::Permissions::from_mode(mode));
        }
        drop(file);
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

fn short_hash(full_hex: &str) -> &str {
    &full_hex[..full_hex.len().min(FILE_HASH_PREFIX_LEN)]
}

fn is_excluded_walk_dir(name: &str) -> bool {
    DEFAULT_EXCLUDED_DIRS.contains(&name) || name.ends_with(".egg-info")
}

/// Glob pattern compiled once and matched with an iterative DP in
/// O(pattern_tokens * text_chars) time and O(text_chars) scratch, replacing
/// the previous per-file recursive matcher whose `**` backtracking was
/// exponential (e.g. `**a**a**a**b` against a long file name).
/// Semantics are unchanged: the pattern is trimmed, `\` is a separator in
/// both pattern and text, `*` matches any run without `/`, `?` matches one
/// char other than `/`, a run of 2+ `*` is `**` matching any run including
/// `/`, and `**/` may also match zero directories. `[`, `]` and other
/// characters are literal; there is no escape or character-class syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GlobToken {
    Char(char),
    AnyChar,
    Star,
    DoubleStar,
}

#[derive(Default)]
struct GlobScratch {
    text: Vec<char>,
    next: Vec<bool>,
    next2: Vec<bool>,
    cur: Vec<bool>,
}

struct CompiledGlob {
    tokens: Vec<GlobToken>,
    scratch: RefCell<GlobScratch>,
    /// No `/` and no `**`: the pattern cannot match a rel path containing
    /// `/` (`*`/`?` do not cross it), so matching the file name alone is
    /// exact and halves the DP work for patterns like `*.rs`.
    name_only: bool,
}

impl Clone for CompiledGlob {
    fn clone(&self) -> Self {
        Self {
            tokens: self.tokens.clone(),
            scratch: RefCell::new(GlobScratch::default()),
            name_only: self.name_only,
        }
    }
}

impl CompiledGlob {
    fn new(pattern: &str) -> Self {
        let normalized = pattern.trim().replace('\\', "/");
        let mut tokens = Vec::new();
        let mut chars = normalized.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '*' => {
                    let mut count = 1usize;
                    while chars.peek() == Some(&'*') {
                        chars.next();
                        count += 1;
                    }
                    tokens.push(if count >= 2 {
                        GlobToken::DoubleStar
                    } else {
                        GlobToken::Star
                    });
                }
                '?' => tokens.push(GlobToken::AnyChar),
                _ => tokens.push(GlobToken::Char(c)),
            }
        }
        let name_only = tokens
            .iter()
            .all(|t| !matches!(t, GlobToken::Char('/') | GlobToken::DoubleStar));
        Self {
            tokens,
            scratch: RefCell::new(GlobScratch::default()),
            name_only,
        }
    }

    fn matches(&self, text: &str) -> bool {
        let mut scratch = self.scratch.borrow_mut();
        let GlobScratch {
            text: chars,
            next,
            next2,
            cur,
        } = &mut *scratch;
        chars.clear();
        if text.contains('\\') {
            chars.extend(text.chars().map(|c| if c == '\\' { '/' } else { c }));
        } else {
            chars.extend(text.chars());
        }
        let text_len = chars.len();
        for row in [&mut *next, &mut *next2, &mut *cur] {
            row.clear();
            row.resize(text_len + 1, false);
        }
        // Row for "past the last token": only the empty suffix matches.
        next[text_len] = true;
        for i in (0..self.tokens.len()).rev() {
            let token = self.tokens[i];
            let double_star_slash = token == GlobToken::DoubleStar
                && matches!(self.tokens.get(i + 1), Some(GlobToken::Char('/')));
            for ti in (0..=text_len).rev() {
                cur[ti] = match token {
                    GlobToken::Char(c) => ti < text_len && chars[ti] == c && next[ti + 1],
                    GlobToken::AnyChar => ti < text_len && chars[ti] != '/' && next[ti + 1],
                    GlobToken::Star => {
                        next[ti] || (ti < text_len && chars[ti] != '/' && cur[ti + 1])
                    }
                    GlobToken::DoubleStar => next[ti] || (ti < text_len && cur[ti + 1]),
                };
            }
            if double_star_slash {
                // `**/` matching zero directories: skip both tokens, but
                // only at the position where `**` starts, not after it has
                // consumed characters (hence applied after the row above).
                for ti in 0..=text_len {
                    cur[ti] = cur[ti] || next2[ti];
                }
            }
            std::mem::swap(next2, next);
            std::mem::swap(next, cur);
        }
        next[0]
    }

    fn matches_rel_or_name(&self, rel: &str, name: &str) -> bool {
        if self.name_only {
            self.matches(name)
        } else {
            self.matches(rel.trim_end_matches('/')) || self.matches(name)
        }
    }
}

fn rel_posix(path: &Path, cwd: &Path) -> Option<String> {
    path.strip_prefix(cwd).ok().map(|rel| {
        rel.components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/")
    })
}

fn join_rel(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}/{name}")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WalkKind {
    File,
    Dir,
    Symlink,
    Other,
}

/// Sorted (by file name) children of `dir` with their entry kinds from
/// `DirEntry::file_type`, which does not follow symlinks and needs no
/// per-entry stat on platforms that report the type from the directory.
fn read_sorted_children(dir: &Path) -> Vec<(OsString, WalkKind)> {
    let Ok(rd) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut children: Vec<(OsString, WalkKind)> = rd
        .flatten()
        .map(|entry| {
            let name = entry.file_name();
            let file_type = entry
                .file_type()
                .or_else(|_| fs::symlink_metadata(dir.join(&name)).map(|m| m.file_type()));
            let kind = match file_type {
                Ok(ft) if ft.is_symlink() => WalkKind::Symlink,
                Ok(ft) if ft.is_dir() => WalkKind::Dir,
                Ok(ft) if ft.is_file() => WalkKind::File,
                _ => WalkKind::Other,
            };
            (name, kind)
        })
        .collect();
    children.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    children
}

/// Directory context shared by sibling walk entries: the logical
/// directory path, its symlink-resolved form, the exact symlink-hop
/// count resolving the logical path traversed, and the posix rel
/// prefix. Arc-shared so frontier units for siblings stay cheap.
struct WalkCtx {
    dir: PathBuf,
    resolved_dir: PathBuf,
    symlink_hops: usize,
    rel_prefix: String,
}

struct WalkFrame {
    ctx: Arc<WalkCtx>,
    children: Vec<(OsString, WalkKind)>,
    next: usize,
}

/// One ordered unit of walk work: a single directory entry plus its
/// parent context. Processing a unit enumerates exactly the files the
/// serial walk would enumerate for that entry's subtree, in the same
/// order, so ordered units partition the walk without changing its
/// output. Units are the bounded-parallelism currency for grep/list:
/// a frontier of units is expanded breadth-first (shallowest first)
/// until there are enough to feed the workers, then workers claim
/// units in order and results merge in unit order.
struct WalkUnit {
    ctx: Arc<WalkCtx>,
    name: OsString,
    kind: WalkKind,
    /// Frontier expansion already tried and found nothing to expand
    /// (symlink to a file/escape/dangling); do not retry.
    frontier_tried: bool,
}

/// Frontier size target per worker: enough units to balance skewed
/// subtrees without serially expanding the whole tree first.
const WALK_TARGET_UNITS_PER_WORKER: usize = 32;
/// Cap on serial frontier expansions (deep chains expand one level
/// per unit gained; past this the remaining unit is walked by one
/// worker, as a chain is inherently serial anyway).
const WALK_MAX_FRONTIER_EXPANSIONS: usize = 2048;
/// Below this many units the tree is small: stay serial and skip
/// thread spawn entirely.
const WALK_SERIAL_UNIT_LIMIT: usize = 16;
/// Grep searches this many files serially before parallelizing the
/// remainder, so a cap reached early (the common case) stops exactly
/// as the serial walk did instead of speculatively scanning the tree.
const GREP_SERIAL_PREFIX_FILES: usize = 256;

fn walk_workers() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .clamp(1, 8)
}

fn root_walk_ctx(root: &Path, cwd: &Path) -> Arc<WalkCtx> {
    Arc::new(WalkCtx {
        dir: root.to_path_buf(),
        resolved_dir: root.to_path_buf(),
        symlink_hops: 0,
        rel_prefix: rel_posix(root, cwd).unwrap_or_default(),
    })
}

fn push_rel(rel_buf: &mut String, name_lossy: &str) {
    if !rel_buf.is_empty() {
        rel_buf.push('/');
    }
    rel_buf.push_str(name_lossy);
}

/// Stream the confined files under `root` to `visit` as
/// `(logical path, posix rel path, file name)`, stopping when it
/// returns `false`. Files arrive in component-lexicographic order,
/// which is the order sorting the full paths would produce: a
/// depth-first walk that visits each directory's children sorted by
/// name enumerates leaf paths lexicographically by component sequence.
///
/// `root` must already be symlink-resolved and confined in `cwd` (as
/// `resolve_confined_path` returns). Confinement then needs no
/// per-entry resolution: a non-symlink entry's resolved path is
/// `resolved(parent)/name`, inside `cwd` whenever the parent is, so
/// only symlink entries are fully resolved and checked against `cwd`,
/// exactly as every entry was before. Excluded directory names are
/// pruned.
///
/// Ancestor aliases are re-entered, exactly as the old walk enumerated
/// them, instead of being pruned as cycles. Each frame carries the
/// exact symlink-hop count resolving its logical directory path
/// traversed: the resolved root is 0, a real directory inherits its
/// parent's count, and a symlink directory uses the counted full
/// resolution of its logical child path, which recounts the prefix and
/// any target-internal hops and rejects counts above
/// `MAX_SYMLINK_DEPTH`. A real entry therefore passes the old
/// per-entry confined check exactly when its parent frame did, and a
/// symlink entry is checked exactly as before, so the files enumerated
/// (and their order) match the old collect-and-sort walk on cyclic and
/// acyclic trees alike. The per-path budget bounds alias depth;
/// branching cycles can still multiply aliases exponentially in the
/// cap, as they did before (a grep cap may stop the walk early, a list
/// total counts every alias).
///
/// Path/rel/name are maintained in reused buffers (push on descend,
/// pop/truncate on return), so the walk allocates nothing per entry
/// beyond the sorted-children vectors.
#[cfg(test)]
fn walk_confined_files(root: &Path, cwd: &Path, visit: &mut dyn FnMut(&Path, &str, &str) -> bool) {
    let _ = walk_ctx(root_walk_ctx(root, cwd), cwd, visit);
}

/// [`walk_confined_files`] from an arbitrary directory context.
/// Returns `Some(remaining units)` when `visit` stopped the walk
/// early: the not-yet-visited entries, in exact walk order, as
/// ordered units a parallel phase can continue from. `None` when the
/// walk ran to completion.
fn walk_ctx(
    ctx: Arc<WalkCtx>,
    cwd: &Path,
    visit: &mut dyn FnMut(&Path, &str, &str) -> bool,
) -> Option<Vec<WalkUnit>> {
    let mut path_buf = ctx.dir.clone();
    let mut rel_buf = ctx.rel_prefix.clone();
    let mut name_buf = String::new();
    let mut stack = vec![WalkFrame {
        children: read_sorted_children(&ctx.dir),
        ctx,
        next: 0,
    }];
    loop {
        while matches!(stack.last(), Some(frame) if frame.next >= frame.children.len()) {
            stack.pop();
            if let Some(parent) = stack.last() {
                // Buffers held the popped frame's ctx, which is the
                // parent's ctx plus one component.
                path_buf.pop();
                rel_buf.truncate(parent.ctx.rel_prefix.len());
            }
        }
        let frame = stack.last_mut()?;
        let frame_ctx = frame.ctx.clone();
        let name_index = frame.next;
        let kind = frame.children[name_index].1;
        frame.next += 1;
        // Invariant: path_buf/rel_buf hold frame_ctx's dir/rel_prefix.
        match kind {
            WalkKind::File => {
                let name = &stack.last().expect("frame").children[name_index].0;
                name_buf.clear();
                name_buf.push_str(name.to_str().unwrap_or_default());
                path_buf.push(name);
                push_rel(&mut rel_buf, &name.to_string_lossy());
                let keep = visit(&path_buf, &rel_buf, &name_buf);
                path_buf.pop();
                rel_buf.truncate(frame_ctx.rel_prefix.len());
                if !keep {
                    return Some(remaining_units(&stack));
                }
            }
            WalkKind::Dir => {
                let child_ctx = {
                    let name = &stack.last().expect("frame").children[name_index].0;
                    if is_excluded_walk_dir(name.to_str().unwrap_or_default()) {
                        continue;
                    }
                    path_buf.push(name);
                    push_rel(&mut rel_buf, &name.to_string_lossy());
                    Arc::new(WalkCtx {
                        dir: path_buf.clone(),
                        resolved_dir: frame_ctx.resolved_dir.join(name),
                        symlink_hops: frame_ctx.symlink_hops,
                        rel_prefix: rel_buf.clone(),
                    })
                };
                let children = read_sorted_children(&child_ctx.dir);
                stack.push(WalkFrame {
                    ctx: child_ctx,
                    children,
                    next: 0,
                });
            }
            WalkKind::Symlink => {
                let child = {
                    let name = &stack.last().expect("frame").children[name_index].0;
                    frame_ctx.dir.join(name)
                };
                let Ok((resolved, symlink_hops)) = resolve_with_symlinks_counted(&child) else {
                    continue;
                };
                if !resolved.starts_with(cwd) {
                    continue;
                }
                // Classify through the logical path, as the old walk's
                // `is_dir`/`is_file` did, so an OS symlink traversal
                // limit below the resolver cap rejects the same entries
                // it rejected before.
                match fs::metadata(&child) {
                    Ok(meta) if meta.is_dir() => {
                        let child_ctx = {
                            let name = &stack.last().expect("frame").children[name_index].0;
                            if is_excluded_walk_dir(name.to_str().unwrap_or_default()) {
                                continue;
                            }
                            path_buf.push(name);
                            push_rel(&mut rel_buf, &name.to_string_lossy());
                            Arc::new(WalkCtx {
                                dir: path_buf.clone(),
                                resolved_dir: resolved,
                                symlink_hops,
                                rel_prefix: rel_buf.clone(),
                            })
                        };
                        let children = read_sorted_children(&child_ctx.dir);
                        stack.push(WalkFrame {
                            ctx: child_ctx,
                            children,
                            next: 0,
                        });
                    }
                    Ok(meta) if meta.is_file() => {
                        let name = &stack.last().expect("frame").children[name_index].0;
                        name_buf.clear();
                        name_buf.push_str(name.to_str().unwrap_or_default());
                        path_buf.push(name);
                        push_rel(&mut rel_buf, &name.to_string_lossy());
                        let keep = visit(&path_buf, &rel_buf, &name_buf);
                        path_buf.pop();
                        rel_buf.truncate(frame_ctx.rel_prefix.len());
                        if !keep {
                            return Some(remaining_units(&stack));
                        }
                    }
                    _ => {}
                }
            }
            WalkKind::Other => {}
        }
    }
}

/// Not-yet-visited entries of a stopped walk, in exact walk order:
/// the deepest frame's remaining children first, then each ancestor's.
fn remaining_units(stack: &[WalkFrame]) -> Vec<WalkUnit> {
    stack
        .iter()
        .rev()
        .flat_map(|frame| {
            frame.children[frame.next..]
                .iter()
                .map(|(name, kind)| WalkUnit {
                    ctx: frame.ctx.clone(),
                    name: name.clone(),
                    kind: *kind,
                    frontier_tried: false,
                })
        })
        .collect()
}

/// Enumerate one unit's subtree exactly as the serial walk would.
/// Returns `false` when `visit` stopped the walk.
fn walk_unit(
    unit: &WalkUnit,
    cwd: &Path,
    visit: &mut dyn FnMut(&Path, &str, &str) -> bool,
) -> bool {
    let name_str = unit.name.to_str().unwrap_or_default();
    match unit.kind {
        WalkKind::File => {
            let child = unit.ctx.dir.join(&unit.name);
            let rel = join_rel(&unit.ctx.rel_prefix, &unit.name.to_string_lossy());
            visit(&child, &rel, name_str)
        }
        WalkKind::Dir => {
            if is_excluded_walk_dir(name_str) {
                return true;
            }
            let ctx = Arc::new(WalkCtx {
                dir: unit.ctx.dir.join(&unit.name),
                resolved_dir: unit.ctx.resolved_dir.join(&unit.name),
                symlink_hops: unit.ctx.symlink_hops,
                rel_prefix: join_rel(&unit.ctx.rel_prefix, &unit.name.to_string_lossy()),
            });
            walk_ctx(ctx, cwd, visit).is_none()
        }
        WalkKind::Symlink => {
            let child = unit.ctx.dir.join(&unit.name);
            let Ok((resolved, symlink_hops)) = resolve_with_symlinks_counted(&child) else {
                return true;
            };
            if !resolved.starts_with(cwd) {
                return true;
            }
            match fs::metadata(&child) {
                Ok(meta) if meta.is_dir() => {
                    if is_excluded_walk_dir(name_str) {
                        return true;
                    }
                    let ctx = Arc::new(WalkCtx {
                        dir: child,
                        resolved_dir: resolved,
                        symlink_hops,
                        rel_prefix: join_rel(&unit.ctx.rel_prefix, &unit.name.to_string_lossy()),
                    });
                    walk_ctx(ctx, cwd, visit).is_none()
                }
                Ok(meta) if meta.is_file() => {
                    let rel = join_rel(&unit.ctx.rel_prefix, &unit.name.to_string_lossy());
                    visit(&child, &rel, name_str)
                }
                _ => true,
            }
        }
        WalkKind::Other => true,
    }
}

/// Expand a directory unit into its child units, applying the same
/// excluded-dir pruning and symlink confinement/classification as the
/// walk. `None` when the unit is not an expandable directory (file,
/// other, excluded, escaping/dangling symlink); the unit itself must
/// then be processed as-is. Expanding reads the directory once;
/// processing the children does not re-read it.
fn try_expand_unit(unit: &WalkUnit, cwd: &Path) -> Option<Vec<WalkUnit>> {
    let name_str = unit.name.to_str().unwrap_or_default();
    let ctx = match unit.kind {
        WalkKind::Dir => {
            if is_excluded_walk_dir(name_str) {
                return None;
            }
            Arc::new(WalkCtx {
                dir: unit.ctx.dir.join(&unit.name),
                resolved_dir: unit.ctx.resolved_dir.join(&unit.name),
                symlink_hops: unit.ctx.symlink_hops,
                rel_prefix: join_rel(&unit.ctx.rel_prefix, &unit.name.to_string_lossy()),
            })
        }
        WalkKind::Symlink => {
            let child = unit.ctx.dir.join(&unit.name);
            let (resolved, symlink_hops) = resolve_with_symlinks_counted(&child).ok()?;
            if !resolved.starts_with(cwd) {
                return None;
            }
            match fs::metadata(&child) {
                Ok(meta) if meta.is_dir() && !is_excluded_walk_dir(name_str) => {}
                _ => return None,
            }
            Arc::new(WalkCtx {
                dir: child,
                resolved_dir: resolved,
                symlink_hops,
                rel_prefix: join_rel(&unit.ctx.rel_prefix, &unit.name.to_string_lossy()),
            })
        }
        _ => return None,
    };
    Some(
        read_sorted_children(&ctx.dir)
            .into_iter()
            .map(|(name, kind)| WalkUnit {
                ctx: ctx.clone(),
                name,
                kind,
                frontier_tried: false,
            })
            .collect(),
    )
}

/// Expand a frontier of ordered units breadth-first (shallowest
/// expandable unit first, earliest on ties) until it holds at least
/// `target` units, nothing is expandable, or the expansion budget is
/// spent. Unit order is preserved exactly; expansion only refines
/// the partition. A small tree expands to exhaustion (all file/other
/// units), which the caller treats as serial.
fn expand_frontier(mut units: Vec<WalkUnit>, cwd: &Path, target: usize) -> Vec<WalkUnit> {
    fn depth(unit: &WalkUnit) -> usize {
        let prefix = &unit.ctx.rel_prefix;
        if prefix.is_empty() {
            0
        } else {
            prefix.matches('/').count() + 1
        }
    }
    let mut expansions = 0usize;
    while units.len() < target && expansions < WALK_MAX_FRONTIER_EXPANSIONS {
        let candidate = units
            .iter()
            .enumerate()
            .filter(|(_, unit)| {
                !unit.frontier_tried
                    && match unit.kind {
                        WalkKind::Dir => {
                            !is_excluded_walk_dir(unit.name.to_str().unwrap_or_default())
                        }
                        WalkKind::Symlink => true,
                        _ => false,
                    }
            })
            .min_by_key(|(index, unit)| (depth(unit), *index))
            .map(|(index, _)| index);
        let Some(index) = candidate else {
            break;
        };
        expansions += 1;
        match try_expand_unit(&units[index], cwd) {
            Some(children) => {
                units.splice(index..=index, children).for_each(drop);
            }
            None => units[index].frontier_tried = true,
        }
    }
    units
}

/// Keeps only the smallest `cap` offered strings (the ones a full sort
/// would show first) plus the total count, in O(cap) memory.
struct BoundedSelection {
    heap: BinaryHeap<String>,
    cap: usize,
    total: usize,
}

impl BoundedSelection {
    fn new(cap: usize) -> Self {
        Self {
            heap: BinaryHeap::new(),
            cap,
            total: 0,
        }
    }

    fn offer(&mut self, candidate: &str) {
        self.total += 1;
        if self.heap.len() < self.cap {
            self.heap.push(candidate.to_string());
        } else if self.cap > 0 && self.heap.peek().is_some_and(|top| candidate < top.as_str()) {
            self.heap.pop();
            self.heap.push(candidate.to_string());
        }
    }

    fn offer_owned(&mut self, candidate: String) {
        self.total += 1;
        if self.heap.len() < self.cap {
            self.heap.push(candidate);
        } else if self.cap > 0 && self.heap.peek().is_some_and(|top| candidate < *top) {
            self.heap.pop();
            self.heap.push(candidate);
        }
    }

    fn into_sorted(self) -> (Vec<String>, usize) {
        (self.heap.into_sorted_vec(), self.total)
    }
}

/// Exact literal prefilter for grep: when the pattern is a plain literal
/// (literal mode, or regex mode with no metacharacters), a matching line
/// implies the whole text contains the literal, so files without it can
/// skip the per-line regex scan. Case-insensitive matching is only
/// prefiltered for ASCII patterns against ASCII text, where ASCII case
/// folding is exact; anything else falls through to the regex.
#[derive(Clone)]
enum GrepLiteralPrefilter {
    Exact(String),
    AsciiFold(String),
}

impl GrepLiteralPrefilter {
    fn new(pattern: &str, is_regex: bool, case_sensitive: bool) -> Option<Self> {
        if pattern.is_empty() {
            return None;
        }
        if is_regex
            && pattern.chars().any(|c| {
                matches!(
                    c,
                    '\\' | '.'
                        | '^'
                        | '$'
                        | '|'
                        | '?'
                        | '*'
                        | '+'
                        | '('
                        | ')'
                        | '['
                        | ']'
                        | '{'
                        | '}'
                )
            })
        {
            return None;
        }
        if case_sensitive {
            Some(Self::Exact(pattern.to_string()))
        } else if pattern.is_ascii() {
            Some(Self::AsciiFold(pattern.to_ascii_lowercase()))
        } else {
            None
        }
    }

    /// Byte-first form of `may_match`, run on the raw file bytes so
    /// non-matching files skip the lossy conversion entirely. Exact
    /// equivalence with `may_match(&String::from_utf8_lossy(bytes))`:
    /// a literal's UTF-8 bytes occurring in the raw bytes decode to
    /// exactly that literal (an invalid sequence before it cannot
    /// consume its first byte, which is ASCII or a lead byte, never
    /// a continuation byte), and lossy text containing the literal
    /// implies its bytes are present -- except U+FFFD, which lossy
    /// conversion synthesizes from invalid bytes, so a literal
    /// containing it never skips. ASCII folding keeps the old rule:
    /// non-ASCII bytes mean the lossy text is non-ASCII, where
    /// Unicode folding could match, so never skip.
    fn may_match_bytes(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Exact(literal) => {
                literal.contains('\u{fffd}')
                    || memchr::memmem::find(bytes, literal.as_bytes()).is_some()
            }
            Self::AsciiFold(lowered) => {
                if !bytes.is_ascii() {
                    return true;
                }
                if lowered.len() > 32 {
                    return memchr::memmem::find(&bytes.to_ascii_lowercase(), lowered.as_bytes())
                        .is_some();
                }
                ascii_fold_contains(bytes, lowered.as_bytes())
            }
        }
    }

    /// Lossy-text form, kept as the differential reference for
    /// `may_match_bytes` in tests.
    #[cfg(test)]
    fn may_match(&self, text: &str) -> bool {
        match self {
            Self::Exact(literal) => text.contains(literal.as_str()),
            Self::AsciiFold(lowered) => {
                if !text.is_ascii() {
                    return true;
                }
                if lowered.len() > 32 {
                    // Long needles keep the allocating path: the
                    // candidate scan below is O(text * needle) on
                    // adversarial repeats, `contains` is not.
                    return text.to_ascii_lowercase().contains(lowered.as_str());
                }
                ascii_fold_contains(text.as_bytes(), lowered.as_bytes())
            }
        }
    }
}

/// ASCII case-insensitive substring search without allocating a
/// lowered copy of the haystack. `needle_lower` is already lowercased
/// ASCII. Candidate positions are first-byte case variants; each is
/// verified with `eq_ignore_ascii_case`.
fn ascii_fold_contains(haystack: &[u8], needle_lower: &[u8]) -> bool {
    if needle_lower.is_empty() {
        return true;
    }
    if needle_lower.len() > haystack.len() {
        return false;
    }
    let first_lower = needle_lower[0];
    let first_upper = first_lower.to_ascii_uppercase();
    let last_start = haystack.len() - needle_lower.len();
    let mut start = 0usize;
    while start <= last_start {
        let Some(offset) = memchr::memchr2(first_lower, first_upper, &haystack[start..=last_start])
        else {
            return false;
        };
        start += offset;
        if haystack[start..start + needle_lower.len()].eq_ignore_ascii_case(needle_lower) {
            return true;
        }
        start += 1;
    }
    false
}

/// Recursive list over ordered frontier units: expand breadth-first,
/// then either stay serial (small/fully-enumerated tree) or claim
/// units across bounded workers, each keeping its own bounded
/// selection. The global smallest `max_entries` strings are a subset
/// of the union of per-worker smallest `max_entries`, and totals sum,
/// so the merged result is exact regardless of claim order.
fn list_units(
    units: Vec<WalkUnit>,
    cwd: &Path,
    compiled: Option<&CompiledGlob>,
    max_entries: usize,
) -> (Vec<String>, usize) {
    let workers = walk_workers();
    let units = expand_frontier(units, cwd, workers * WALK_TARGET_UNITS_PER_WORKER);
    let fully_enumerated = units
        .iter()
        .all(|unit| matches!(unit.kind, WalkKind::File | WalkKind::Other));
    if workers <= 1
        || units.len() < WALK_SERIAL_UNIT_LIMIT
        || (fully_enumerated && units.len() < 1024)
    {
        let mut selection = BoundedSelection::new(max_entries);
        for unit in &units {
            walk_unit(unit, cwd, &mut |_path, rel, name| {
                if compiled.is_none_or(|glob| glob.matches_rel_or_name(rel, name)) {
                    selection.offer(rel);
                }
                true
            });
        }
        return selection.into_sorted();
    }
    let next = AtomicUsize::new(0);
    // Flat trees expand to one unit per file; claim those in chunks so
    // atomic contention stays negligible. Subtree units claim singly
    // for load balance.
    let chunk = if units.len() > 4096 {
        (units.len() / (workers * 16)).max(1)
    } else {
        1
    };
    // CompiledGlob scratch is RefCell (not Sync): clone per worker
    // before the scope and move each clone in.
    let globs: Vec<Option<CompiledGlob>> = (0..workers).map(|_| compiled.cloned()).collect();
    let selections: Vec<BoundedSelection> = std::thread::scope(|scope| {
        let handles: Vec<_> = globs
            .into_iter()
            .map(|glob| {
                let (units, next) = (&units, &next);
                scope.spawn(move || {
                    let mut selection = BoundedSelection::new(max_entries);
                    loop {
                        let start = next.fetch_add(chunk, Ordering::Relaxed);
                        if start >= units.len() {
                            break;
                        }
                        let end = (start + chunk).min(units.len());
                        for unit in &units[start..end] {
                            walk_unit(unit, cwd, &mut |_path, rel, name| {
                                if glob
                                    .as_ref()
                                    .is_none_or(|g| g.matches_rel_or_name(rel, name))
                                {
                                    selection.offer(rel);
                                }
                                true
                            });
                        }
                    }
                    selection
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().expect("list worker panicked"))
            .collect()
    });
    let mut merged = BoundedSelection::new(max_entries);
    let mut total = 0usize;
    for selection in selections {
        let (shown, worker_total) = selection.into_sorted();
        total += worker_total;
        for entry in shown {
            merged.offer_owned(entry);
        }
    }
    // offer_owned counted the merged entries; the exact total is the
    // sum of worker totals.
    merged.total = total;
    merged.into_sorted()
}

/// Matches from one ordered grep segment (serial prefix or one unit):
/// output lines for the first `cap` matches, the line count after
/// each match's context block (so a merge can take a partial segment
/// exactly), and the match count capped at `cap + 1` — enough to
/// prove truncation exactly without counting or storing beyond it.
#[derive(Default)]
struct GrepSegmentResult {
    lines: Vec<String>,
    match_ends: Vec<usize>,
    matches_capped: usize,
}

/// Bounded cache of compiled grep regexes, keyed by
/// `(pattern, is_regex, case_sensitive)`. Repeated greps with the
/// same pattern (the common agent loop) skip recompilation; compile
/// errors are never cached and surface byte-identically each time.
/// LRU-evicted at 32 entries; patterns over 4KiB compile uncached
/// so cache memory stays bounded regardless of pattern size.
const GREP_REGEX_CACHE_MAX_ENTRIES: usize = 32;
const GREP_REGEX_CACHE_MAX_PATTERN_BYTES: usize = 4096;

type GrepRegexCacheKey = (String, bool, bool);
type GrepRegexCache = Mutex<VecDeque<(GrepRegexCacheKey, Arc<Regex>)>>;

fn grep_regex_cache() -> &'static GrepRegexCache {
    static CACHE: OnceLock<GrepRegexCache> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(VecDeque::new()))
}

fn compile_grep_regex(
    pattern: &str,
    is_regex: bool,
    case_sensitive: bool,
) -> Result<Arc<Regex>, MusedError> {
    let cacheable = pattern.len() <= GREP_REGEX_CACHE_MAX_PATTERN_BYTES;
    if cacheable {
        let mut cache = grep_regex_cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = cache
            .iter()
            .position(|(key, _)| key.0 == pattern && key.1 == is_regex && key.2 == case_sensitive)
        {
            let entry = cache.remove(pos).expect("position checked");
            let re = Arc::clone(&entry.1);
            cache.push_back(entry);
            return Ok(re);
        }
    }
    // Compile outside the lock; a racing duplicate compile is
    // discarded on insert below.
    let pat_str = if is_regex {
        Cow::Borrowed(pattern)
    } else {
        Cow::Owned(regex::escape(pattern))
    };
    let re = Arc::new(
        RegexBuilder::new(&pat_str)
            .case_insensitive(!case_sensitive)
            .build()
            .map_err(|e| MusedError::Validation(format!("Invalid grep pattern: {e}")))?,
    );
    if cacheable {
        let mut cache = grep_regex_cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(pos) = cache
            .iter()
            .position(|(key, _)| key.0 == pattern && key.1 == is_regex && key.2 == case_sensitive)
        {
            let entry = cache.remove(pos).expect("position checked");
            let existing = Arc::clone(&entry.1);
            cache.push_back(entry);
            return Ok(existing);
        }
        while cache.len() >= GREP_REGEX_CACHE_MAX_ENTRIES {
            cache.pop_front();
        }
        cache.push_back((
            (pattern.to_string(), is_regex, case_sensitive),
            Arc::clone(&re),
        ));
    }
    Ok(re)
}

#[derive(Clone)]
struct GrepSearcher {
    re: Arc<Regex>,
    prefilter: Option<GrepLiteralPrefilter>,
    ctx: usize,
    cap: usize,
}

impl GrepSearcher {
    /// Search one file into `out`. Returns `false` when a match beyond
    /// the cap proves truncation and the walk should stop.
    fn search_file(&self, file: &Path, rel: &str, out: &mut GrepSegmentResult) -> bool {
        // One open + one fstat (the old path stat'ed, then `fs::read`
        // stat'ed again for its buffer size), and a capped read so a
        // growing/special file cannot balloon past the size limit the
        // metadata check just enforced.
        let Ok(mut handle) = fs::File::open(file) else {
            return true;
        };
        let Ok(meta) = handle.metadata() else {
            return true;
        };
        if meta.len() > MAX_GREP_FILE_BYTES {
            return true;
        }
        let mut bytes = Vec::with_capacity(meta.len() as usize);
        if Read::take(&mut handle, MAX_GREP_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .is_err()
            || bytes.len() as u64 > MAX_GREP_FILE_BYTES
        {
            return true;
        }
        let probe_len = bytes.len().min(4096);
        if memchr::memchr(0, &bytes[..probe_len]).is_some() {
            return true;
        }
        // Prefilter on raw bytes first: non-matching files (notably
        // invalid-UTF-8 ones) skip the lossy conversion entirely.
        if let Some(prefilter) = &self.prefilter {
            if !prefilter.may_match_bytes(&bytes) {
                return true;
            }
        }
        let text = String::from_utf8_lossy(&bytes);
        if self.ctx == 0 {
            // No context: stream lines without collecting them.
            for (idx, line) in text.lines().enumerate() {
                if !self.re.is_match(line) {
                    continue;
                }
                if out.matches_capped >= self.cap {
                    out.matches_capped = self.cap.saturating_add(1);
                    return false;
                }
                out.matches_capped += 1;
                out.lines.push(format!("{rel}:{}: {line}", idx + 1));
                out.match_ends.push(out.lines.len());
            }
            return true;
        }
        let file_lines: Vec<&str> = text.lines().collect();
        // Context ranges are emitted in match order and their ends are
        // non-decreasing, so one high-water mark replaces a per-file
        // printed-line set. A match line already shown as context of an
        // earlier match is not re-shown, as before.
        let mut printed_up_to: Option<usize> = None;
        for (idx, line) in file_lines.iter().enumerate() {
            if !self.re.is_match(line) {
                continue;
            }
            if out.matches_capped >= self.cap {
                out.matches_capped = self.cap.saturating_add(1);
                return false;
            }
            out.matches_capped += 1;
            let lo = idx.saturating_sub(self.ctx);
            let hi = (idx + self.ctx).min(file_lines.len().saturating_sub(1));
            let start = match printed_up_to {
                Some(up_to) => lo.max(up_to + 1),
                None => lo,
            };
            for (offset, shown) in file_lines[start..=hi].iter().enumerate() {
                let i = start + offset;
                let sep = if i == idx { ':' } else { '-' };
                out.lines.push(format!("{rel}:{}{sep} {shown}", i + 1));
            }
            out.match_ends.push(out.lines.len());
            printed_up_to = Some(hi);
        }
        true
    }

    fn search_unit(
        &self,
        unit: &WalkUnit,
        cwd: &Path,
        glob: Option<&CompiledGlob>,
        stop: &AtomicBool,
    ) -> GrepSegmentResult {
        let mut result = GrepSegmentResult::default();
        walk_unit(unit, cwd, &mut |file, rel, name| {
            if stop.load(Ordering::Relaxed) {
                return false;
            }
            if glob.is_none_or(|g| g.matches_rel_or_name(rel, name)) {
                self.search_file(file, rel, &mut result)
            } else {
                true
            }
        });
        result
    }
}

/// Merge ordered segment results into the first `cap` matches' lines,
/// the capped total, and the exact truncation flag (total > cap).
/// Per-segment counts capped at `cap + 1` sum to a capped total that
/// exceeds `cap` exactly when the true total does.
fn merge_grep_segments(
    segments: impl IntoIterator<Item = GrepSegmentResult>,
    cap: usize,
) -> (Vec<String>, usize, bool) {
    let sentinel = cap.saturating_add(1);
    let mut lines: Vec<String> = Vec::new();
    let mut total_capped = 0usize;
    let mut remaining = cap;
    for segment in segments {
        total_capped = total_capped
            .saturating_add(segment.matches_capped)
            .min(sentinel);
        if remaining > 0 && !segment.match_ends.is_empty() {
            let take = remaining.min(segment.match_ends.len());
            lines.extend(
                segment.lines[..segment.match_ends[take - 1]]
                    .iter()
                    .cloned(),
            );
            remaining -= take;
        }
    }
    (lines, total_capped, total_capped > cap)
}

/// Grep a confined target. Files are searched in the same
/// component-lexicographic order the old collect-and-sort produced.
/// A serial prefix runs first so an early cap stops exactly as
/// before; the remainder expands to ordered frontier units searched
/// by bounded workers claiming within a small window ahead of the
/// completed prefix, so speculation past a cap proof stays bounded
/// and a shared stop flag aborts in-flight units once the completed
/// prefix proves truncation. If the cap is reached exactly, the
/// remaining tree is still scanned for one more match so the
/// truncated flag stays exact (no note when total matches == cap).
/// Small remainders stay serial.
#[allow(clippy::too_many_arguments)]
fn grep_search(
    target: &Path,
    cwd: &Path,
    compiled_glob: Option<CompiledGlob>,
    prefilter: Option<GrepLiteralPrefilter>,
    re: Arc<Regex>,
    ctx: usize,
    cap: usize,
) -> (Vec<String>, usize, bool) {
    let searcher = GrepSearcher {
        re,
        prefilter,
        ctx,
        cap,
    };
    if target.is_file() {
        let mut result = GrepSegmentResult::default();
        let rel = rel_posix(target, cwd).unwrap_or_else(|| target.display().to_string());
        searcher.search_file(target, &rel, &mut result);
        return merge_grep_segments([result], cap);
    }
    let mut prefix = GrepSegmentResult::default();
    let mut visited = 0usize;
    let remaining = walk_ctx(root_walk_ctx(target, cwd), cwd, &mut |file, rel, name| {
        visited += 1;
        let keep = if compiled_glob
            .as_ref()
            .is_none_or(|glob| glob.matches_rel_or_name(rel, name))
        {
            searcher.search_file(file, rel, &mut prefix)
        } else {
            true
        };
        keep && visited < GREP_SERIAL_PREFIX_FILES
    });
    if prefix.matches_capped > cap {
        return merge_grep_segments([prefix], cap);
    }
    let Some(remaining) = remaining.filter(|units| !units.is_empty()) else {
        return merge_grep_segments([prefix], cap);
    };
    let workers = walk_workers();
    let units = expand_frontier(remaining, cwd, workers * WALK_TARGET_UNITS_PER_WORKER);
    if workers <= 1 || units.len() < WALK_SERIAL_UNIT_LIMIT {
        let stop = AtomicBool::new(false);
        let mut segments = vec![prefix];
        let mut cumulative = segments[0].matches_capped;
        for unit in &units {
            let result = searcher.search_unit(unit, cwd, compiled_glob.as_ref(), &stop);
            cumulative = cumulative
                .saturating_add(result.matches_capped)
                .min(cap.saturating_add(1));
            segments.push(result);
            if cumulative > cap {
                break;
            }
        }
        return merge_grep_segments(segments, cap);
    }
    struct GrepShared {
        results: Vec<Option<GrepSegmentResult>>,
        prefix_len: usize,
        prefix_matches: usize,
        next_claim: usize,
    }
    let shared = Mutex::new(GrepShared {
        results: (0..units.len()).map(|_| None).collect(),
        prefix_len: 0,
        prefix_matches: prefix.matches_capped,
        next_claim: 0,
    });
    let ready = Condvar::new();
    let stop = AtomicBool::new(false);
    let window = workers * 2;
    let worker_kits: Vec<(Option<CompiledGlob>, GrepSearcher)> = (0..workers)
        .map(|_| (compiled_glob.as_ref().cloned(), searcher.clone()))
        .collect();
    std::thread::scope(|scope| {
        for (glob, searcher) in worker_kits {
            let (shared, ready, stop, units) = (&shared, &ready, &stop, &units);
            scope.spawn(move || loop {
                let index = {
                    let mut state = shared.lock().expect("grep shared poisoned");
                    loop {
                        if stop.load(Ordering::Relaxed) || state.prefix_matches > cap {
                            stop.store(true, Ordering::Relaxed);
                            ready.notify_all();
                            return;
                        }
                        if state.next_claim >= units.len() {
                            return;
                        }
                        if state.next_claim < state.prefix_len + window {
                            let index = state.next_claim;
                            state.next_claim += 1;
                            break index;
                        }
                        state = ready.wait(state).expect("grep shared poisoned");
                    }
                };
                let result = searcher.search_unit(&units[index], cwd, glob.as_ref(), stop);
                let mut state = shared.lock().expect("grep shared poisoned");
                state.results[index] = Some(result);
                while state.prefix_len < units.len() && state.results[state.prefix_len].is_some() {
                    let matches = state.results[state.prefix_len]
                        .as_ref()
                        .expect("checked is_some")
                        .matches_capped;
                    state.prefix_matches = state
                        .prefix_matches
                        .saturating_add(matches)
                        .min(cap.saturating_add(1));
                    state.prefix_len += 1;
                }
                if state.prefix_matches > cap {
                    stop.store(true, Ordering::Relaxed);
                }
                ready.notify_all();
            });
        }
    });
    let state = shared.into_inner().expect("grep shared poisoned");
    merge_grep_segments(
        std::iter::once(prefix).chain(state.results.into_iter().flatten()),
        cap,
    )
}

/// Streaming capped lossy-UTF8 accumulator for one command output
/// stream. Stores only the first `cap` bytes of the lossy text
/// (truncated at a char boundary) and the exact lossy length capped
/// at `cap + 1` (enough to prove truncation), carrying an incomplete
/// UTF-8 tail across chunks. Decoding follows
/// `String::from_utf8_lossy` exactly: valid spans pass through, each
/// invalid sequence becomes one U+FFFD, and an incomplete tail at EOF
/// becomes one U+FFFD. Once over cap, chunks are drain-discarded
/// without decoding, so gigabyte output costs pipe throughput only
/// and memory stays bounded by the cap.
#[derive(Clone)]
struct CappedLossy {
    stored: String,
    total_capped: usize,
    pending: Vec<u8>,
    cap: usize,
}

impl CappedLossy {
    fn new(cap: usize) -> Self {
        Self {
            // Reserve up front (bounded) so stored text does not
            // reallocate-copy as it grows toward the cap; `append`
            // reserves exactly the room it is about to fill.
            stored: String::with_capacity(cap.min(4096)),
            total_capped: 0,
            pending: Vec::new(),
            cap,
        }
    }

    fn over_cap(&self) -> bool {
        self.total_capped > self.cap
    }

    fn append(&mut self, text: &str) {
        self.total_capped = self
            .total_capped
            .saturating_add(text.len())
            .min(self.cap.saturating_add(1));
        if self.stored.len() < self.cap {
            let room = self.cap - self.stored.len();
            let take = if text.len() <= room {
                text.len()
            } else {
                let mut cut = room;
                while cut > 0 && !text.is_char_boundary(cut) {
                    cut -= 1;
                }
                cut
            };
            // Reserve exactly the room about to be filled (never past
            // the cap) instead of doubling through realloc copies.
            let want = self.stored.len() + take;
            if want > self.stored.capacity() {
                self.stored.reserve_exact(want - self.stored.len());
            }
            self.stored.push_str(&text[..take]);
        }
    }

    fn push_chunk(&mut self, chunk: &[u8]) {
        if self.over_cap() {
            return;
        }
        let buf: Cow<'_, [u8]> = if self.pending.is_empty() {
            Cow::Borrowed(chunk)
        } else {
            let mut joined = std::mem::take(&mut self.pending);
            joined.extend_from_slice(chunk);
            Cow::Owned(joined)
        };
        let mut pos = 0usize;
        loop {
            match std::str::from_utf8(&buf[pos..]) {
                Ok(text) => {
                    self.append(text);
                    return;
                }
                Err(err) => {
                    let valid = err.valid_up_to();
                    if valid > 0 {
                        let text = std::str::from_utf8(&buf[pos..pos + valid]).expect("valid span");
                        self.append(text);
                        pos += valid;
                        if self.over_cap() {
                            return;
                        }
                    }
                    match err.error_len() {
                        Some(len) => {
                            self.append("\u{fffd}");
                            pos += len;
                            if self.over_cap() {
                                return;
                            }
                        }
                        None => {
                            self.pending = buf[pos..].to_vec();
                            return;
                        }
                    }
                }
            }
        }
    }

    /// EOF: an incomplete UTF-8 tail becomes one replacement char,
    /// exactly as `from_utf8_lossy` renders it.
    fn finish(&mut self) {
        if !self.pending.is_empty() {
            self.pending.clear();
            if !self.over_cap() {
                self.append("\u{fffd}");
            }
        }
    }
}

fn lock_capped(acc: &Mutex<CappedLossy>) -> std::sync::MutexGuard<'_, CappedLossy> {
    acc.lock().unwrap_or_else(|err| err.into_inner())
}

/// Drain one output stream into its capped accumulator until EOF,
/// discarding past the cap so the child never blocks on a full pipe.
async fn drain_capped<R>(mut reader: R, acc: Arc<Mutex<CappedLossy>>)
where
    R: tokio::io::AsyncRead + Unpin,
{
    use tokio::io::AsyncReadExt;
    let mut buf = vec![0u8; 32 * 1024];
    loop {
        match reader.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => lock_capped(&acc).push_chunk(&buf[..n]),
        }
    }
    lock_capped(&acc).finish();
}

/// Wait up to `grace` for reader tasks to reach EOF; abort any still
/// running (a grandchild holding the pipe open) and reap them so the
/// accumulator snapshot is stable.
async fn finish_reader_tasks(tasks: &mut [tokio::task::JoinHandle<()>], grace: Duration) {
    let join_all = async {
        for task in tasks.iter_mut() {
            let _ = task.await;
        }
    };
    if tokio::time::timeout(grace, join_all).await.is_err() {
        for task in tasks.iter() {
            task.abort();
        }
        for task in tasks.iter_mut() {
            let _ = task.await;
        }
    }
}

/// Assemble stdout + optional separator + stderr exactly as the old
/// buffered path did: separator `\n` iff stdout is non-empty, does
/// not end with `\n`, and stderr is non-empty; combined text
/// truncated to `cap` at a char boundary; truncated iff the exact
/// combined lossy length exceeds `cap`. Per-stream totals capped at
/// `cap + 1` decide both exactly: when stdout alone exceeds the cap
/// its stored prefix is the combined prefix, and when it does not,
/// its stored text is complete so the separator test is exact.
fn assemble_capped_output(
    stdout: &CappedLossy,
    stderr: &CappedLossy,
    cap: usize,
) -> (String, bool) {
    let separator = stdout.total_capped > 0
        && stdout.total_capped <= cap
        && !stdout.stored.ends_with('\n')
        && stderr.total_capped > 0;
    let total = stdout.total_capped + usize::from(separator) + stderr.total_capped;
    let truncated = total > cap;
    let mut combined = stdout.stored.clone();
    // Only fill from stderr when stdout fits the cap (stored is then
    // complete). If stdout alone exceeds the cap, its stored prefix
    // is the whole combined prefix even when a multi-byte char
    // straddling the cap left it shorter than the cap.
    if stdout.total_capped <= cap {
        let room = cap - combined.len() - usize::from(separator);
        let mut cut = room.min(stderr.stored.len());
        while cut > 0 && !stderr.stored.is_char_boundary(cut) {
            cut -= 1;
        }
        combined.reserve(usize::from(separator) + cut);
        if separator {
            combined.push('\n');
        }
        combined.push_str(&stderr.stored[..cut]);
    }
    (combined, truncated)
}

/// Structured outcome from executing a confined workspace shell command.
#[derive(Debug, Clone)]
pub struct CommandRunOutcome {
    pub text: String,
    pub terminal_id: Option<String>,
    pub exit_code: Option<i32>,
    pub signal: Option<String>,
    pub timed_out: bool,
    pub wait_error: Option<String>,
}

impl CommandRunOutcome {
    pub fn is_error(&self) -> bool {
        self.timed_out || self.wait_error.is_some()
    }
}

/// Rich structured output from a confined workspace tool invocation.
#[derive(Debug, Clone)]
pub struct WorkspaceToolOutput {
    pub text: String,
    pub diffs: Vec<FileEditToolCallContent>,
    pub locations: Vec<ToolCallLocation>,
    pub terminal_id: Option<String>,
    pub is_error: bool,
}

/// Session-scoped, `cwd`-confined local filesystem tools with native ACP `fs/*` & diff previews.
pub struct ConfinedWorkspaceFS {
    pub session_id: String,
    pub cwd: PathBuf,
    pub env: Option<EnvMap>,
    pub client_fs_caps: ClientFsCaps,
    pub client_fs: Option<Arc<dyn ClientFsRequester>>,
    pub client_terminal: bool,
    pub terminal_requester: Option<Arc<dyn ClientTerminalRequester>>,
    pub permission_requester: Option<Arc<dyn PermissionRequester>>,
    pub permissions: Arc<PermissionGate>,
    pub workspace_store: Option<WorkspaceStateStore>,
    pub sink: Option<Arc<dyn crate::streaming::AcpClientSink>>,
}

impl ConfinedWorkspaceFS {
    /// Create a confined workspace filesystem rooted at `cwd`.
    /// Refuses sensitive roots (`/`, drive root, `$HOME`, `~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.config`).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        session_id: impl Into<String>,
        cwd: PathBuf,
        env: Option<&EnvMap>,
        client_fs_caps: ClientFsCaps,
        client_fs: Option<Arc<dyn ClientFsRequester>>,
        permission_requester: Option<Arc<dyn PermissionRequester>>,
        permissions: Arc<PermissionGate>,
        workspace_store: Option<WorkspaceStateStore>,
    ) -> Result<Self, MusedError> {
        let resolved = cwd.canonicalize().map_err(|e| {
            MusedError::Validation(format!(
                "workspace directory not found {}: {e}",
                cwd.display()
            ))
        })?;
        if !resolved.is_dir() {
            return Err(MusedError::Validation(format!(
                "workspace path is not a directory: {}",
                resolved.display()
            )));
        }
        if is_sensitive_root(&resolved, env) {
            return Err(MusedError::Validation(format!(
                "refusing sensitive root as workspace cwd: {}",
                resolved.display()
            )));
        }

        Ok(Self {
            session_id: session_id.into(),
            cwd: resolved,
            env: env.cloned(),
            client_fs_caps,
            client_fs,
            client_terminal: false,
            terminal_requester: None,
            permission_requester,
            permissions,
            workspace_store,
            sink: None,
        })
    }

    pub fn with_sink(mut self, sink: Arc<dyn crate::streaming::AcpClientSink>) -> Self {
        self.sink = Some(sink);
        self
    }

    pub fn with_terminal(
        mut self,
        client_terminal: bool,
        terminal_requester: Option<Arc<dyn ClientTerminalRequester>>,
    ) -> Self {
        self.client_terminal = client_terminal;
        self.terminal_requester = terminal_requester;
        self
    }

    pub fn supports_client_terminal(&self) -> bool {
        self.client_terminal && self.terminal_requester.is_some()
    }

    pub fn supports_client_read(&self) -> bool {
        self.client_fs_caps.read_text_file && self.client_fs.is_some()
    }

    pub fn supports_client_write(&self) -> bool {
        self.client_fs_caps.write_text_file && self.client_fs.is_some()
    }

    /// Resolve `raw_path` and verify it remains strictly confined within `self.cwd`.
    ///
    /// Rejects empty paths, NUL bytes, `..` traversal, outside absolute paths, Windows
    /// drive-relative paths (`C:foo`), and existing/dangling/directory symlinks escaping `cwd`.
    /// Intentionally enforces ZERO filename secret denylist so `.env` etc. are allowed.
    pub fn resolve_confined_path(&self, raw_path: &str) -> Result<PathBuf, MusedError> {
        if raw_path.contains('\0') {
            return Err(MusedError::Validation(
                "path must not contain NUL bytes".into(),
            ));
        }
        if raw_path.trim().is_empty() {
            return Err(MusedError::Validation("path must not be empty".into()));
        }
        if is_windows_drive_relative(raw_path) {
            return Err(MusedError::Validation(format!(
                "Drive-relative path is not permitted: {raw_path:?}"
            )));
        }
        #[cfg(not(target_os = "windows"))]
        if is_windows_drive_absolute(raw_path) {
            return Err(MusedError::Validation(format!(
                "Path escapes session workspace root: {raw_path:?}"
            )));
        }

        let expanded =
            if raw_path == "~" || raw_path.starts_with("~/") || raw_path.starts_with("~\\") {
                let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
                if raw_path == "~" {
                    home
                } else {
                    home.join(&raw_path[2..])
                }
            } else {
                PathBuf::from(raw_path)
            };

        let candidate = if expanded.is_absolute() {
            expanded
        } else {
            self.cwd.join(&expanded)
        };

        let resolved = match candidate.strip_prefix(&self.cwd) {
            Ok(suffix) => resolve_suffix_under_cwd(&self.cwd, &candidate, suffix)?,
            Err(_) => resolve_with_symlinks(&candidate)?,
        };
        if !resolved.starts_with(&self.cwd) {
            return Err(MusedError::Validation(format!(
                "Path escapes session workspace root: {raw_path:?}"
            )));
        }
        Ok(resolved)
    }

    fn display_path(&self, resolved: &Path) -> String {
        // Single pass into one String: no per-component owned
        // Strings, no Vec, no join copy. Same output as before:
        // outside cwd or cwd itself is ".".
        let Ok(rel) = resolved.strip_prefix(&self.cwd) else {
            return ".".to_string();
        };
        let mut out = String::with_capacity(rel.as_os_str().len());
        for component in rel.components() {
            if !out.is_empty() {
                out.push('/');
            }
            out.push_str(&component.as_os_str().to_string_lossy());
        }
        if out.is_empty() {
            ".".to_string()
        } else {
            out
        }
    }

    /// Re-resolve a destination parent for the write/move confinement
    /// re-check: suffix-only when the parent is lexically under the
    /// canonical cwd, full resolution otherwise (e.g. dst == cwd, whose
    /// parent is above cwd and must still fail the caller's check).
    fn resolve_parent(&self, parent: &Path) -> Result<PathBuf, MusedError> {
        match parent.strip_prefix(&self.cwd) {
            Ok(suffix) => resolve_suffix_under_cwd(&self.cwd, parent, suffix),
            Err(_) => resolve_with_symlinks(parent),
        }
    }

    fn location(&self, resolved: &Path, line: Option<usize>) -> ToolCallLocation {
        ToolCallLocation {
            path: resolved.display().to_string(),
            line,
        }
    }

    /// Return MCP-compatible tool descriptors for all 10 built-in standard ACP workspace tools.
    /// Shared builtin descriptors. The catalog is pure static
    /// data (no env/cwd/session input), so it is built once per
    /// process and shared by Arc instead of rebuilt per bridge
    /// construction and per discovery.
    pub fn tool_descriptors_arc() -> Arc<[Value]> {
        static DESCRIPTORS: OnceLock<Arc<[Value]>> = OnceLock::new();
        Arc::clone(DESCRIPTORS.get_or_init(Self::build_tool_descriptors))
    }

    pub fn tool_descriptors() -> Vec<Value> {
        Self::tool_descriptors_arc().to_vec()
    }

    fn build_tool_descriptors() -> Arc<[Value]> {
        vec![
            json!({
                "name": "workspace.read_file",
                "description": "Read a UTF-8 text file inside the active session workspace directory (cwd). Supports 1-based line slicing via `line`+`limit` OR `start_line`+`end_line` (inclusive) to read large files in chunks.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "Relative or absolute file path inside the session workspace." },
                        "line": { "type": "integer", "minimum": 1, "description": "Optional 1-based starting line number (alias: start_line)." },
                        "limit": { "type": "integer", "minimum": 1, "description": "Optional maximum number of lines to return." },
                        "start_line": { "type": "integer", "minimum": 1, "description": "Optional 1-based starting line number (alias for line)." },
                        "end_line": { "type": "integer", "minimum": 1, "description": "Optional 1-based inclusive ending line number." }
                    },
                    "required": ["path"]
                }
            }),
            json!({
                "name": "workspace.edit_file",
                "description": "Replace exact text in an existing file inside the active session workspace directory (cwd), emitting an inline ACP diff and checking edit permission first.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "Relative or absolute file path inside the session workspace." },
                        "old_text": { "type": "string", "description": "Exact existing text to replace." },
                        "new_text": { "type": "string", "description": "Replacement text." },
                        "replace_all": { "type": "boolean", "description": "If true, replace every occurrence of old_text instead of requiring a unique match.", "default": false },
                        "expected_hash": { "type": "string", "description": "Optional 12-char SHA-256 prefix from [file_hash: ...] returned by workspace.read_file to prevent stale edits." }
                    },
                    "required": ["path", "old_text", "new_text"]
                }
            }),
            json!({
                "name": "workspace.write_file",
                "description": "Create or overwrite a UTF-8 text file inside the active session workspace directory (cwd), emitting an inline ACP diff and checking edit permission first.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "Relative or absolute file path inside the session workspace." },
                        "content": { "type": "string", "description": "Full UTF-8 text content to write to the file." },
                        "expected_hash": { "type": "string", "description": "Optional 12-char SHA-256 prefix from [file_hash: ...] returned by workspace.read_file to prevent stale edits." }
                    },
                    "required": ["path", "content"]
                }
            }),
            json!({
                "name": "workspace.delete_file",
                "description": "Delete an existing file inside the active session workspace directory (cwd), checking edit permission first.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "Relative or absolute file path inside the session workspace." }
                    },
                    "required": ["path"]
                }
            }),
            json!({
                "name": "workspace.move_file",
                "description": "Rename or move a file or directory inside the active session workspace directory (cwd), checking edit permission first.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "from": { "type": "string", "description": "Source path inside the session workspace." },
                        "to": { "type": "string", "description": "Destination path inside the session workspace." },
                        "overwrite": { "type": "boolean", "description": "Overwrite destination if it already exists (default: false).", "default": false }
                    },
                    "required": ["from", "to"]
                }
            }),
            json!({
                "name": "workspace.list_files",
                "description": "List files and directories inside the active session workspace directory (cwd), optionally filtered by subdirectory or glob pattern.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": "Optional relative or absolute directory path inside the session workspace (defaults to '.').", "default": "." },
                        "pattern": { "type": "string", "description": "Optional glob pattern to filter entries (e.g. '*.rs', 'src/**/*.py')." },
                        "recursive": { "type": "boolean", "description": "Walk subdirectories recursively (default: true).", "default": true },
                        "max_entries": { "type": "integer", "minimum": 1, "description": "Maximum number of entries to return (default: 200).", "default": DEFAULT_LIST_MAX_ENTRIES }
                    },
                    "required": []
                }
            }),
            json!({
                "name": "workspace.glob",
                "description": "Find files inside the active session workspace directory (cwd) matching a glob pattern (supports `*`, `?`, and `**`, e.g. `src/**/*.py`, `**/*.rs`).",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "pattern": { "type": "string", "description": "Glob pattern to match file paths (e.g. '**/*.rs', 'src/**/*.ts')." },
                        "path": { "type": "string", "description": "Optional relative or absolute subdirectory inside the workspace (defaults to '.').", "default": "." },
                        "max_entries": { "type": "integer", "minimum": 1, "description": "Maximum number of matches to return (default: 200).", "default": DEFAULT_LIST_MAX_ENTRIES }
                    },
                    "required": ["pattern"]
                }
            }),
            json!({
                "name": "workspace.grep",
                "description": "Search text or regex patterns across UTF-8 files inside the active session workspace directory (cwd), returning `path:line: content` matches.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "pattern": { "type": "string", "description": "Regex or literal text pattern to search for." },
                        "path": { "type": "string", "description": "Optional file or directory inside the workspace to search (defaults to '.').", "default": "." },
                        "glob": { "type": "string", "description": "Optional file glob filter (e.g. '*.py', 'src/**/*.rs')." },
                        "regex": { "type": "boolean", "description": "Treat pattern as regex (default: true; set false for literal text).", "default": true },
                        "case_sensitive": { "type": "boolean", "description": "Case-sensitive search (default: true).", "default": true },
                        "context_lines": { "type": "integer", "minimum": 0, "maximum": 10, "description": "Number of context lines before and after each match (default: 0).", "default": 0 },
                        "max_results": { "type": "integer", "minimum": 1, "description": "Maximum matching lines to return (default: 100).", "default": DEFAULT_GREP_MAX_RESULTS }
                    },
                    "required": ["pattern"]
                }
            }),
            json!({
                "name": "workspace.run_command",
                "description": "Execute a local shell command inside the active session workspace directory (cwd) via ACP native terminal (when supported) or local shell fallback, gated by session permissions.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "command": { "type": "string", "description": "Shell command to run inside the workspace directory." },
                        "cwd": { "type": "string", "description": "Optional subdirectory inside the session workspace (defaults to '.')." },
                        "timeout_secs": { "type": "integer", "minimum": 1, "maximum": 600, "description": "Optional command timeout in seconds (default: 120, max: 600)." }
                    },
                    "required": ["command"]
                }
            }),
            json!({
                "name": "workspace.read_skill",
                "description": "Read the full SKILL.md instructions (or a relative sub-file like references/guide.md) for a discovered local skill by skill name.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string", "description": "Skill name from [Available Local Skills] (e.g. 'antislop')." },
                        "sub_path": { "type": "string", "description": "Optional relative file path inside the skill directory (e.g. 'references/rules.md'). Defaults to SKILL.md." }
                    },
                    "required": ["name"]
                }
            }),
        ]
        .into()
    }

    /// Safely read a discovered local `SKILL.md` (or relative sub-file inside its skill directory)
    /// by skill name only. Never accepts arbitrary filesystem paths outside discovered skill dirs.
    pub fn read_skill(&self, name: &str) -> Result<String, MusedError> {
        self.read_skill_with_subpath(name, None)
    }

    pub fn read_skill_with_subpath(
        &self,
        name: &str,
        sub_path: Option<&str>,
    ) -> Result<String, MusedError> {
        let target = name.trim();
        if target.is_empty() {
            return Err(MusedError::Validation(
                "workspace.read_skill requires a non-empty 'name'".into(),
            ));
        }
        if target.contains('/') || target.contains('\\') || target.contains("..") {
            return Err(MusedError::Validation(format!(
                "Invalid skill name {target:?}: pass a skill name, not a file path"
            )));
        }
        let skills =
            mused_core::skills::discover_local_skills_metadata(Some(&self.cwd), self.env.as_ref());
        let found = skills
            .iter()
            .find(|s| s.name == target)
            .or_else(|| skills.iter().find(|s| s.name.eq_ignore_ascii_case(target)));
        let Some(skill) = found else {
            let mut avail: Vec<&str> = skills.iter().map(|s| s.name.as_str()).collect();
            avail.sort_unstable();
            let preview: Vec<&str> = avail.iter().copied().take(20).collect();
            let hint = if preview.is_empty() {
                "No local skills discovered.".to_string()
            } else if avail.len() > preview.len() {
                format!(
                    "Available ({} total): {}, ...",
                    avail.len(),
                    preview.join(", ")
                )
            } else {
                format!("Available: {}", preview.join(", "))
            };
            return Err(MusedError::Validation(format!(
                "Local skill `{target}` not found. {hint}"
            )));
        };
        if let Some(sub) = sub_path.map(str::trim).filter(|s| !s.is_empty()) {
            let raw = mused_core::skills::read_skill_subfile(skill, sub)?;
            return Ok(format!(
                "[Skill: {} ({}) — {}]\n{}",
                skill.name,
                skill.scope,
                sub,
                raw.trim()
            ));
        }
        let raw = fs::read_to_string(&skill.path)?;
        Ok(format!(
            "[Skill: {} ({})]\n{}",
            skill.name,
            skill.scope,
            raw.trim()
        ))
    }

    /// Extract confined absolute ACP [`ToolCallLocation`] entries from workspace tool arguments.
    /// Paths escaping `self.cwd` are never exposed.
    pub fn extract_tool_locations(
        &self,
        tool_name: &str,
        arguments: &Value,
    ) -> Vec<ToolCallLocation> {
        let obj = arguments.as_object();
        let short = tool_name.strip_prefix("workspace.").unwrap_or(tool_name);
        let extract_line = |m: &serde_json::Map<String, Value>| -> Option<usize> {
            m.get("line")
                .or_else(|| m.get("start_line"))
                .or_else(|| m.get("startLine"))
                .or_else(|| m.get("offset"))
                .and_then(|v| v.as_u64())
                .filter(|&n| n >= 1)
                .map(|n| n as usize)
        };
        let resolve_opt = |raw: Option<&str>, line: Option<usize>| -> Option<ToolCallLocation> {
            let p = raw.map(str::trim).filter(|s| !s.is_empty())?;
            let resolved = self.resolve_confined_path(p).ok()?;
            Some(ToolCallLocation {
                path: resolved.display().to_string(),
                line,
            })
        };
        match short {
            "read_file" | "read" => {
                let raw = obj.and_then(|m| m.get("path")).and_then(|v| v.as_str());
                let line = obj.and_then(extract_line);
                resolve_opt(raw, line).into_iter().collect()
            }
            "edit_file" | "edit" | "write_file" | "write" | "delete_file" | "delete" | "rm" => {
                let raw = obj.and_then(|m| m.get("path")).and_then(|v| v.as_str());
                resolve_opt(raw, None).into_iter().collect()
            }
            "move_file" | "move" | "mv" | "rename" => {
                let mut locs = Vec::new();
                let from_raw = obj
                    .and_then(|m| {
                        m.get("from")
                            .or_else(|| m.get("src"))
                            .or_else(|| m.get("source"))
                            .or_else(|| m.get("old_path"))
                    })
                    .and_then(|v| v.as_str());
                let to_raw = obj
                    .and_then(|m| {
                        m.get("to")
                            .or_else(|| m.get("dst"))
                            .or_else(|| m.get("destination"))
                            .or_else(|| m.get("new_path"))
                    })
                    .and_then(|v| v.as_str());
                if let Some(loc) = resolve_opt(from_raw, None) {
                    locs.push(loc);
                }
                if let Some(loc) = resolve_opt(to_raw, None) {
                    locs.push(loc);
                }
                locs
            }
            "list_files" | "glob" | "find" | "find_files" | "grep" | "search" => {
                let raw = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && *s != ".");
                match raw {
                    Some(p) => resolve_opt(Some(p), None).into_iter().collect(),
                    None => vec![ToolCallLocation {
                        path: self.cwd.display().to_string(),
                        line: None,
                    }],
                }
            }
            "run_command" | "exec" | "bash" => {
                let raw = obj
                    .and_then(|m| m.get("cwd"))
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && *s != ".");
                match raw {
                    Some(p) => resolve_opt(Some(p), None).into_iter().collect(),
                    None => vec![ToolCallLocation {
                        path: self.cwd.display().to_string(),
                        line: None,
                    }],
                }
            }
            _ => Vec::new(),
        }
    }

    /// Dispatch a confined workspace tool call and return `(result_text, optional_diff)`.
    pub async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<(String, Option<FileEditToolCallContent>), MusedError> {
        let out = self
            .call_tool_rich(tool_name, arguments, tool_call_id, cancel)
            .await?;
        Ok((out.text, out.diffs.into_iter().next()))
    }

    /// Dispatch a confined workspace tool call with full structured ACP metadata
    /// (diffs, locations, terminal id, and error fidelity).
    pub async fn call_tool_rich(
        &self,
        tool_name: &str,
        arguments: &Value,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<WorkspaceToolOutput, MusedError> {
        let obj = arguments.as_object();
        // Resolve each path once here (after argument validation, so
        // error order/strings are unchanged) and pass it down; locations
        // are built from that same resolution instead of re-resolving
        // in extract_tool_locations + the tool method.
        match tool_name {
            "workspace.read_file" | "workspace.read" => {
                let path = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.read_file requires 'path'".into())
                    })?;
                let raw_line = obj.and_then(|m| {
                    m.get("line")
                        .or_else(|| m.get("start_line"))
                        .or_else(|| m.get("startLine"))
                        .or_else(|| m.get("offset"))
                });
                let line = parse_opt_positive_usize(raw_line, "line")?;
                let raw_limit = obj.and_then(|m| {
                    m.get("limit")
                        .or_else(|| m.get("max_lines"))
                        .or_else(|| m.get("line_count"))
                });
                let mut limit = parse_opt_positive_usize(raw_limit, "limit")?;
                let raw_end = obj.and_then(|m| m.get("end_line").or_else(|| m.get("endLine")));
                if let Some(end_line) = parse_opt_positive_usize(raw_end, "end_line")? {
                    let start = line.unwrap_or(1);
                    if end_line < start {
                        return Err(MusedError::Validation(format!(
                            "end_line ({end_line}) must be >= start_line ({start})"
                        )));
                    }
                    let range_len = end_line - start + 1;
                    limit = Some(limit.map_or(range_len, |l| l.min(range_len)));
                }
                let resolved = self.resolve_confined_path(path)?;
                let locations = vec![self.location(&resolved, line)];
                let text = self.read_text_internal(&resolved, line, limit).await?;
                Ok(WorkspaceToolOutput {
                    text,
                    diffs: Vec::new(),
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.edit_file" | "workspace.edit" => {
                let path = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.edit_file requires 'path'".into())
                    })?;
                let old_text = obj
                    .and_then(|m| m.get("old_text").or_else(|| m.get("oldText")))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.edit_file requires 'old_text'".into())
                    })?;
                let new_text = obj
                    .and_then(|m| m.get("new_text").or_else(|| m.get("newText")))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.edit_file requires 'new_text'".into())
                    })?;
                let replace_all = obj
                    .and_then(|m| m.get("replace_all").or_else(|| m.get("replaceAll")))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let expected_hash = obj
                    .and_then(|m| m.get("expected_hash").or_else(|| m.get("expectedHash")))
                    .and_then(|v| v.as_str());
                let resolved = self.resolve_confined_path(path)?;
                let locations = vec![self.location(&resolved, None)];
                let (msg, diff) = self
                    .edit_file_resolved(
                        resolved,
                        old_text,
                        new_text,
                        replace_all,
                        expected_hash,
                        tool_call_id,
                        cancel,
                    )
                    .await?;
                Ok(WorkspaceToolOutput {
                    text: msg,
                    diffs: vec![diff],
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.write_file" | "workspace.write" => {
                let path = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.write_file requires 'path'".into())
                    })?;
                let content = obj
                    .and_then(|m| m.get("content"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.write_file requires 'content'".into())
                    })?;
                let expected_hash = obj
                    .and_then(|m| m.get("expected_hash").or_else(|| m.get("expectedHash")))
                    .and_then(|v| v.as_str());
                let resolved = self.resolve_confined_path(path)?;
                let locations = vec![self.location(&resolved, None)];
                let (msg, diff) = self
                    .write_file_resolved(resolved, content, expected_hash, tool_call_id, cancel)
                    .await?;
                Ok(WorkspaceToolOutput {
                    text: msg,
                    diffs: vec![diff],
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.delete_file" | "workspace.delete" | "workspace.rm" => {
                let path = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.delete_file requires 'path'".into())
                    })?;
                let resolved = self.resolve_confined_path(path)?;
                let locations = vec![self.location(&resolved, None)];
                let (msg, diff) = self
                    .delete_file_resolved(resolved, tool_call_id, cancel)
                    .await?;
                Ok(WorkspaceToolOutput {
                    text: msg,
                    diffs: diff.into_iter().collect(),
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.move_file" | "workspace.move" | "workspace.mv" | "workspace.rename" => {
                let from = obj
                    .and_then(|m| {
                        m.get("from")
                            .or_else(|| m.get("src"))
                            .or_else(|| m.get("source"))
                            .or_else(|| m.get("old_path"))
                    })
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.move_file requires 'from'".into())
                    })?;
                let to = obj
                    .and_then(|m| {
                        m.get("to")
                            .or_else(|| m.get("dst"))
                            .or_else(|| m.get("destination"))
                            .or_else(|| m.get("new_path"))
                    })
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.move_file requires 'to'".into())
                    })?;
                let overwrite = obj
                    .and_then(|m| m.get("overwrite"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false);
                let src = self.resolve_confined_path(from)?;
                let dst = self.resolve_confined_path(to)?;
                let locations = vec![self.location(&src, None), self.location(&dst, None)];
                let msg = self
                    .move_file_resolved(src, dst, overwrite, tool_call_id, cancel)
                    .await?;
                Ok(WorkspaceToolOutput {
                    text: msg,
                    diffs: Vec::new(),
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.list_files" => {
                let path = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(".");
                let pattern = obj.and_then(|m| m.get("pattern")).and_then(|v| v.as_str());
                let recursive = obj
                    .and_then(|m| m.get("recursive"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let max_entries = parse_opt_positive_usize(
                    obj.and_then(|m| m.get("max_entries")),
                    "max_entries",
                )?
                .unwrap_or(DEFAULT_LIST_MAX_ENTRIES);
                let raw_target = if path.trim().is_empty() { "." } else { path };
                let resolved = self.resolve_confined_path(raw_target)?;
                let locations = vec![self.location(&resolved, None)];
                let text = self
                    .list_files_resolved(resolved, pattern, recursive, max_entries)
                    .await?;
                Ok(WorkspaceToolOutput {
                    text,
                    diffs: Vec::new(),
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.glob" | "workspace.find" | "workspace.find_files" => {
                let pattern = obj
                    .and_then(|m| m.get("pattern").or_else(|| m.get("glob")))
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("**/*");
                let path = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(".");
                let max_entries = parse_opt_positive_usize(
                    obj.and_then(|m| m.get("max_entries").or_else(|| m.get("limit"))),
                    "max_entries",
                )?
                .unwrap_or(DEFAULT_LIST_MAX_ENTRIES);
                let raw_target = if path.trim().is_empty() { "." } else { path };
                let resolved = self.resolve_confined_path(raw_target)?;
                let locations = vec![self.location(&resolved, None)];
                let text = self
                    .list_files_resolved(resolved, Some(pattern), true, max_entries)
                    .await?;
                Ok(WorkspaceToolOutput {
                    text,
                    diffs: Vec::new(),
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.grep" | "workspace.search" => {
                let pattern = obj
                    .and_then(|m| m.get("pattern").or_else(|| m.get("query")))
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.grep requires 'pattern'".into())
                    })?;
                let path = obj
                    .and_then(|m| m.get("path"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(".");
                let file_glob = obj
                    .and_then(|m| m.get("glob").or_else(|| m.get("include")))
                    .and_then(|v| v.as_str());
                let is_regex = obj
                    .and_then(|m| m.get("regex"))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let case_sensitive = obj
                    .and_then(|m| m.get("case_sensitive").or_else(|| m.get("caseSensitive")))
                    .and_then(|v| v.as_bool())
                    .unwrap_or(true);
                let context_lines = obj
                    .and_then(|m| m.get("context_lines").or_else(|| m.get("contextLines")))
                    .and_then(|v| v.as_u64())
                    .map(|n| (n as usize).min(10))
                    .unwrap_or(0);
                let max_results = parse_opt_positive_usize(
                    obj.and_then(|m| m.get("max_results").or_else(|| m.get("maxResults"))),
                    "max_results",
                )?
                .unwrap_or(DEFAULT_GREP_MAX_RESULTS);
                let resolved = self.resolve_confined_path(path)?;
                let locations = vec![self.location(&resolved, None)];
                let text = self
                    .grep_resolved(
                        resolved,
                        pattern,
                        file_glob,
                        is_regex,
                        case_sensitive,
                        context_lines,
                        max_results,
                    )
                    .await?;
                Ok(WorkspaceToolOutput {
                    text,
                    diffs: Vec::new(),
                    locations,
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.read_skill" => {
                let name = obj
                    .and_then(|m| m.get("name"))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.read_skill requires 'name'".into())
                    })?;
                let sub_path = obj
                    .and_then(|m| m.get("sub_path").or_else(|| m.get("file")))
                    .and_then(|v| v.as_str());
                let text = self.read_skill_with_subpath(name, sub_path)?;
                Ok(WorkspaceToolOutput {
                    text,
                    diffs: Vec::new(),
                    locations: Vec::new(),
                    terminal_id: None,
                    is_error: false,
                })
            }
            "workspace.run_command" | "workspace.exec" | "workspace.bash" => {
                let command = obj
                    .and_then(|m| m.get("command").or_else(|| m.get("cmd")))
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        MusedError::Validation("workspace.run_command requires 'command'".into())
                    })?;
                let rel_cwd = obj.and_then(|m| m.get("cwd")).and_then(|v| v.as_str());
                let timeout_secs = parse_opt_positive_usize(
                    obj.and_then(|m| m.get("timeout_secs").or_else(|| m.get("timeout"))),
                    "timeout_secs",
                )?
                .map(|v| (v as u64).clamp(1, MAX_EXEC_TIMEOUT_SECS))
                .unwrap_or(DEFAULT_EXEC_TIMEOUT_SECS);
                let run_cwd = self.resolve_run_cwd(rel_cwd)?;
                let locations = vec![self.location(&run_cwd, None)];
                let outcome = self
                    .run_command_resolved(command, run_cwd, timeout_secs, tool_call_id, cancel)
                    .await?;
                let is_error = outcome.is_error();
                Ok(WorkspaceToolOutput {
                    text: outcome.text,
                    diffs: Vec::new(),
                    locations,
                    terminal_id: outcome.terminal_id,
                    is_error,
                })
            }
            _ => Err(MusedError::Validation(format!(
                "Unknown workspace tool: {tool_name:?}"
            ))),
        }
    }

    async fn read_text_internal(
        &self,
        resolved: &Path,
        line: Option<usize>,
        limit: Option<usize>,
    ) -> Result<String, MusedError> {
        let rel_display = self.display_path(resolved);
        // One metadata replaces the is_dir/exists/metadata stat trio.
        // Error precedence is unchanged: directory error before the
        // client read, client errors next, local not-found last (the
        // error arm re-checks existence so a metadata failure on a
        // path that exists still surfaces as the old io error).
        let meta_result = fs::metadata(resolved);
        if meta_result.as_ref().is_ok_and(|m| m.is_dir()) {
            return Err(MusedError::Validation(format!(
                "Path is a directory: {rel_display}"
            )));
        }
        if self.supports_client_read() {
            if let Some(ref client_fs) = self.client_fs {
                match client_fs
                    .read_text_file(FsReadTextFileParams {
                        session_id: self.session_id.clone(),
                        path: resolved.display().to_string(),
                        line,
                        limit,
                    })
                    .await
                {
                    Ok(mut content) => {
                        if line.is_none() && limit.is_none() {
                            let full_sha = sha256_hex(content.as_bytes());
                            let tag = format!("[file_hash: {}]", short_hash(&full_sha));
                            append_footer(&mut content, &tag);
                        }
                        return Ok(content);
                    }
                    Err(ClientFsError::Unsupported) => {}
                    Err(ClientFsError::NotFound) => {
                        return Err(MusedError::Validation(format!(
                            "File not found: {rel_display}"
                        )));
                    }
                    Err(ClientFsError::Failed(msg)) => {
                        return Err(MusedError::gateway_text(-1, msg));
                    }
                }
            }
        }
        let meta = match meta_result {
            Ok(meta) => meta,
            Err(_) if !resolved.exists() => {
                return Err(MusedError::Validation(format!(
                    "File not found: {rel_display}"
                )));
            }
            Err(_) => fs::metadata(resolved)?,
        };
        let file_size = meta.len();
        let mut file = fs::File::open(resolved)?;

        let mut probe = vec![0u8; (file_size as usize).min(BINARY_PROBE_BYTES)];
        let mut probe_read = 0usize;
        while probe_read < probe.len() {
            let n = file.read(&mut probe[probe_read..])?;
            if n == 0 {
                break;
            }
            probe_read += n;
        }
        probe.truncate(probe_read);
        if is_binary_probe(&probe, file_size) {
            let mime = detect_binary_mime(&probe, &rel_display);
            return Ok(format!(
                "[Binary file: {rel_display} ({file_size} bytes, detected: {mime}) — cannot display as UTF-8 text]"
            ));
        }

        // Keep the probe chunk: chain it ahead of the file instead of
        // seeking back and re-reading it. Buffer capacity scales with
        // file size up to 256KiB chunks for large/sliced reads.
        let reader_capacity = (file_size as usize).clamp(8192, 256 * 1024);
        let mut reader =
            io::BufReader::with_capacity(reader_capacity, io::Cursor::new(probe).chain(file));

        let start_line = line.unwrap_or(1);
        let max_lines = limit.unwrap_or(DEFAULT_READ_MAX_LINES);
        let max_bytes = DEFAULT_READ_MAX_BYTES;
        let should_hash_full = file_size <= MAX_FULL_HASH_BYTES;
        let mut hasher = should_hash_full.then(Sha256Stream::new);

        let mut current_line_no = 0usize;
        // Reserve the expected output size (bounded by file size,
        // byte cap, and line cap) instead of growing by doubling.
        let collected_capacity = (file_size as usize)
            .min(max_bytes)
            .min(max_lines.saturating_mul(128).max(1024));
        let mut collected = String::with_capacity(collected_capacity);
        let mut collected_lines = 0usize;
        let mut collected_bytes = 0usize;
        let mut truncated_by_lines = false;
        let mut truncated_by_bytes = false;
        let mut has_more = false;
        let mut first_collected_line: Option<usize> = None;
        let mut last_collected_line: Option<usize> = None;
        let mut stopped_early = false;
        let mut last_byte_was_newline = false;
        let mut line_buf = Vec::with_capacity((file_size as usize).min(4096));

        loop {
            line_buf.clear();
            let n = reader.read_until(b'\n', &mut line_buf)?;
            if n == 0 {
                break;
            }
            if let Some(ref mut h) = hasher {
                h.update(&line_buf);
            }
            current_line_no += 1;
            last_byte_was_newline = line_buf.last() == Some(&b'\n');

            if current_line_no < start_line {
                continue;
            }

            if collected_lines >= max_lines {
                has_more = true;
                if limit.is_none() {
                    truncated_by_lines = true;
                }
                stopped_early = true;
                break;
            }

            let line_str = String::from_utf8_lossy(&line_buf);
            let line_bytes = line_str.len();

            if collected_lines == 0 && line_bytes > max_bytes {
                let mut cut = max_bytes;
                while cut > 0 && !line_str.is_char_boundary(cut) {
                    cut -= 1;
                }
                collected.push_str(&line_str[..cut]);
                first_collected_line = Some(current_line_no);
                last_collected_line = Some(current_line_no);
                truncated_by_bytes = true;
                has_more = true;
                stopped_early = true;
                break;
            }

            if collected_bytes + line_bytes > max_bytes {
                truncated_by_bytes = true;
                has_more = true;
                stopped_early = true;
                break;
            }

            collected.push_str(&line_str);
            collected_lines += 1;
            collected_bytes += line_bytes;
            if first_collected_line.is_none() {
                first_collected_line = Some(current_line_no);
            }
            last_collected_line = Some(current_line_no);
        }

        let mut total_lines = if !stopped_early {
            Some(current_line_no)
        } else {
            None
        };

        if stopped_early && should_hash_full {
            // Drain the remainder for the hash + total line count in
            // buffer-sized (up to 256KiB) chunks. The memchr count is
            // exactly the old scalar loop: one increment for the
            // first byte iff the previous byte was a newline, plus
            // one per newline that is followed by another byte.
            loop {
                let chunk = reader.fill_buf()?;
                if chunk.is_empty() {
                    break;
                }
                if let Some(ref mut h) = hasher {
                    h.update(chunk);
                }
                if last_byte_was_newline {
                    current_line_no += 1;
                }
                if chunk.len() > 1 {
                    current_line_no +=
                        memchr::memchr_iter(b'\n', &chunk[..chunk.len() - 1]).count();
                }
                last_byte_was_newline = chunk.last() == Some(&b'\n');
                let n = chunk.len();
                reader.consume(n);
            }
            total_lines = Some(current_line_no);
        }

        let short_hash_opt = if should_hash_full {
            hasher.map(|h| short_hash(&h.finalize_hex()).to_string())
        } else {
            None
        };

        let is_sliced = line.is_some() || limit.is_some();
        let is_truncated = truncated_by_lines || truncated_by_bytes;

        if is_sliced || is_truncated {
            let mut footer =
                if let (Some(first), Some(last)) = (first_collected_line, last_collected_line) {
                    let total_part = total_lines.map(|t| format!(" of {t}")).unwrap_or_default();
                    let trunc_part = if truncated_by_bytes {
                        " (truncated at byte cap)"
                    } else if truncated_by_lines {
                        " (truncated at line cap)"
                    } else {
                        ""
                    };
                    let next_part = if has_more {
                        format!(
                            " — call workspace.read_file with start_line={} to continue",
                            last + 1
                        )
                    } else {
                        String::new()
                    };
                    format!("[Showing lines {first}-{last}{total_part}{trunc_part}{next_part}]")
                } else {
                    let total_part = total_lines
                        .map(|t| format!(" (file has {t} lines)"))
                        .unwrap_or_default();
                    format!("[No lines at start_line={start_line}{total_part}]")
                };
            if let Some(ref sh) = short_hash_opt {
                footer.push_str(&format!(" [file_hash: {sh}]"));
            }
            append_footer(&mut collected, &footer);
        } else if let Some(ref sh) = short_hash_opt {
            append_footer(&mut collected, &format!("[file_hash: {sh}]"));
        }

        Ok(collected)
    }

    /// Read full raw UTF-8 text for `edit_file` (never truncated, never includes metadata footers,
    /// and rejects binary files cleanly before editing).
    async fn read_full_text_for_edit(&self, resolved: &Path) -> Result<String, MusedError> {
        let rel_display = self.display_path(resolved);
        // One metadata + one open (was is_dir/exists/metadata, probe
        // open, then `fs::read` re-open). Error precedence unchanged:
        // directory, then client, then local not-found/binary.
        let meta_result = fs::metadata(resolved);
        if meta_result.as_ref().is_ok_and(|m| m.is_dir()) {
            return Err(MusedError::Validation(format!(
                "Path is a directory: {rel_display}"
            )));
        }
        if self.supports_client_read() {
            if let Some(ref client_fs) = self.client_fs {
                match client_fs
                    .read_text_file(FsReadTextFileParams {
                        session_id: self.session_id.clone(),
                        path: resolved.display().to_string(),
                        line: None,
                        limit: None,
                    })
                    .await
                {
                    Ok(content) => return Ok(content),
                    Err(ClientFsError::Unsupported) => {}
                    Err(ClientFsError::NotFound) => {
                        return Err(MusedError::Validation(format!(
                            "File not found: {rel_display}"
                        )));
                    }
                    Err(ClientFsError::Failed(msg)) => {
                        return Err(MusedError::gateway_text(-1, msg));
                    }
                }
            }
        }
        let meta = match meta_result {
            Ok(meta) => meta,
            Err(_) if !resolved.exists() => {
                return Err(MusedError::Validation(format!(
                    "File not found: {rel_display}"
                )));
            }
            Err(_) => fs::metadata(resolved)?,
        };
        let file_size = meta.len();
        let mut file = fs::File::open(resolved)?;
        let mut probe = vec![0u8; (file_size as usize).min(BINARY_PROBE_BYTES)];
        let mut probe_read = 0usize;
        while probe_read < probe.len() {
            let n = file.read(&mut probe[probe_read..])?;
            if n == 0 {
                break;
            }
            probe_read += n;
        }
        probe.truncate(probe_read);
        if is_binary_probe(&probe, file_size) {
            let mime = detect_binary_mime(&probe, &rel_display);
            return Err(MusedError::Validation(format!(
                "Cannot edit binary file: {rel_display} ({file_size} bytes, detected: {mime})"
            )));
        }
        // Same handle, probe bytes kept: read the remainder into a
        // buffer reserved from the metadata size (bounded reserve).
        let mut bytes = Vec::with_capacity((file_size as usize).min(64 * 1024 * 1024));
        bytes.extend_from_slice(&probe);
        file.read_to_end(&mut bytes)?;
        if memchr::memchr(0, &bytes).is_some() {
            let mime = detect_binary_mime(&probe, &rel_display);
            return Err(MusedError::Validation(format!(
                "Cannot edit binary file: {rel_display} ({file_size} bytes, detected: {mime})"
            )));
        }
        String::from_utf8(bytes).map_err(|_| {
            let mime = detect_binary_mime(&probe, &rel_display);
            MusedError::Validation(format!(
                "Cannot edit non-UTF-8 binary file: {rel_display} ({file_size} bytes, detected: {mime})"
            ))
        })
    }

    async fn read_optional_existing(&self, resolved: &Path) -> Result<Option<String>, MusedError> {
        if resolved.exists() && resolved.is_dir() {
            return Err(MusedError::Validation(format!(
                "Path is a directory: {}",
                self.display_path(resolved)
            )));
        }
        if self.supports_client_read() {
            if let Some(ref client_fs) = self.client_fs {
                match client_fs
                    .read_text_file(FsReadTextFileParams {
                        session_id: self.session_id.clone(),
                        path: resolved.display().to_string(),
                        line: None,
                        limit: None,
                    })
                    .await
                {
                    Ok(content) => return Ok(Some(content)),
                    Err(ClientFsError::NotFound) => return Ok(None),
                    Err(ClientFsError::Unsupported) => {}
                    Err(ClientFsError::Failed(_)) if !resolved.exists() => return Ok(None),
                    Err(ClientFsError::Failed(msg)) => {
                        return Err(MusedError::gateway_text(-1, msg));
                    }
                }
            }
        }
        if !resolved.exists() {
            return Ok(None);
        }
        let bytes = fs::read(resolved)?;
        Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
    }

    async fn write_text_internal(&self, resolved: &Path, content: &str) -> Result<(), MusedError> {
        if resolved.exists() && resolved.is_dir() {
            return Err(MusedError::Validation(format!(
                "Path is a directory: {}",
                self.display_path(resolved)
            )));
        }
        if self.supports_client_write() {
            if let Some(ref client_fs) = self.client_fs {
                match client_fs
                    .write_text_file(FsWriteTextFileParams {
                        session_id: self.session_id.clone(),
                        path: resolved.display().to_string(),
                        content: content.to_string(),
                    })
                    .await
                {
                    Ok(()) => return Ok(()),
                    Err(ClientFsError::Unsupported) => {}
                    Err(ClientFsError::NotFound | ClientFsError::Failed(_)) => {
                        return Err(MusedError::gateway_text(
                            -1,
                            format!(
                                "client fs/write_text_file failed for {}",
                                self.display_path(resolved)
                            ),
                        ));
                    }
                }
            }
        }

        if let Some(parent) = resolved.parent() {
            let parent_resolved = self.resolve_parent(parent)?;
            if !parent_resolved.starts_with(&self.cwd) {
                return Err(MusedError::Validation(format!(
                    "Parent directory escapes session workspace root: {}",
                    resolved.display()
                )));
            }
        }
        atomic_write_confined(resolved, content)
    }

    /// Record a precomputed digest (callers hash the new content once
    /// and reuse it for the `[file_hash: ...]` message).
    fn update_workspace_hash(&self, resolved: &Path, content_len: usize, digest: &str) {
        let Some(ref store) = self.workspace_store else {
            return;
        };
        let rel_posix = self.display_path(resolved);
        let _ = store.update_file_hash(&self.cwd, &rel_posix, digest, content_len as u64);
    }

    pub async fn read_file(
        &self,
        path: &str,
        line: Option<usize>,
        limit: Option<usize>,
    ) -> Result<String, MusedError> {
        let resolved = self.resolve_confined_path(path)?;
        self.read_text_internal(&resolved, line, limit).await
    }

    /// Execute a local shell command strictly inside `self.cwd` (or a confined subdirectory),
    /// gated by `PermissionGate` (`PermissionAction::LocalExec`). Uses ACP native `terminal/*`
    /// RPCs when advertised by the client, with automatic fallback to local shell execution.
    pub async fn run_command(
        &self,
        command: &str,
        rel_cwd: Option<&str>,
        timeout_secs: u64,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<String, MusedError> {
        let outcome = self
            .run_command_rich(command, rel_cwd, timeout_secs, tool_call_id, cancel)
            .await?;
        Ok(outcome.text)
    }

    /// Execute a local shell command and return a structured [`CommandRunOutcome`] with live ACP
    /// terminal embedding and strict timeout / `wait_for_exit` error fidelity.
    pub async fn run_command_rich(
        &self,
        command: &str,
        rel_cwd: Option<&str>,
        timeout_secs: u64,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<CommandRunOutcome, MusedError> {
        let run_cwd = self.resolve_run_cwd(rel_cwd)?;
        self.run_command_resolved(command, run_cwd, timeout_secs, tool_call_id, cancel)
            .await
    }

    fn resolve_run_cwd(&self, rel_cwd: Option<&str>) -> Result<PathBuf, MusedError> {
        match rel_cwd
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != ".")
        {
            Some(sub) => {
                let p = self.resolve_confined_path(sub)?;
                if !p.is_dir() {
                    return Err(MusedError::Validation(format!(
                        "cwd is not a directory: {}",
                        self.display_path(&p)
                    )));
                }
                Ok(p)
            }
            None => Ok(self.cwd.clone()),
        }
    }

    async fn run_command_resolved(
        &self,
        command: &str,
        run_cwd: PathBuf,
        timeout_secs: u64,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<CommandRunOutcome, MusedError> {
        let title_preview = if command.chars().count() > 80 {
            let cut: String = command.chars().take(77).collect();
            format!("{cut}...")
        } else {
            command.to_string()
        };
        let mut req = PermissionRequest::new(
            self.session_id.clone(),
            PermissionAction::LocalExec,
            format!("Run command: {title_preview}"),
        );
        req.tool_name = Some("workspace.run_command".to_string());
        req.scope = Some(SCOPE_LOCAL_EXEC.to_string());
        req.kind = Some("execute".to_string());
        req.tool_call_id = tool_call_id.clone();
        req.locations = vec![ToolCallLocation {
            path: run_cwd.display().to_string(),
            line: None,
        }];
        req.raw_input = Some(Arc::new(json!({
            "command": command,
            "cwd": self.display_path(&run_cwd),
            "timeout_secs": timeout_secs,
        })));

        let decision = self
            .permissions
            .check(req, cancel.clone(), self.permission_requester.as_deref())
            .await?;
        if !decision.allowed {
            if decision.cancelled {
                return Err(MusedError::Validation(
                    "Command execution cancelled by user".into(),
                ));
            }
            return Err(MusedError::Validation(format!(
                "Permission denied to run command: {title_preview}"
            )));
        }

        let timeout = Duration::from_secs(timeout_secs.clamp(1, MAX_EXEC_TIMEOUT_SECS));

        #[cfg(target_os = "windows")]
        let (shell_bin, shell_args) = (
            "cmd".to_string(),
            vec!["/C".to_string(), command.to_string()],
        );
        #[cfg(not(target_os = "windows"))]
        let (shell_bin, shell_args) = (
            "sh".to_string(),
            vec!["-c".to_string(), command.to_string()],
        );

        // 1. Prefer native ACP `terminal/*` when client advertises `terminal: true`.
        if self.supports_client_terminal() {
            if let Some(ref term) = self.terminal_requester {
                match term
                    .create(TerminalCreateParams {
                        session_id: self.session_id.clone(),
                        command: shell_bin.clone(),
                        args: shell_args.clone(),
                        cwd: Some(run_cwd.display().to_string()),
                        env: Vec::new(),
                        output_byte_limit: Some(MAX_EXEC_OUTPUT_BYTES as u64),
                    })
                    .await
                {
                    Ok(created) => {
                        let tid = created.terminal_id;
                        // Emit live terminal content block immediately before waiting for exit.
                        if let (Some(ref sink), Some(ref tc_id)) = (&self.sink, &tool_call_id) {
                            sink.session_update(
                                &self.session_id,
                                SessionUpdate::ToolCallProgress {
                                    tool_call_id: tc_id.clone(),
                                    name: Some("workspace.run_command".to_string()),
                                    status: "in_progress".to_string(),
                                    content: Some(vec![ToolCallContent::Terminal(
                                        TerminalToolCallContent::new(tid.clone()),
                                    )]),
                                    locations: Some(vec![ToolCallLocation {
                                        path: run_cwd.display().to_string(),
                                        line: None,
                                    }]),
                                    raw_output: None,
                                },
                            )
                            .await;
                        }

                        let id_params = TerminalIdParams {
                            session_id: self.session_id.clone(),
                            terminal_id: tid.clone(),
                        };
                        let mut timed_out = false;
                        let mut cancelled_run = false;
                        let mut exit_code: Option<i32> = None;
                        let mut signal: Option<String> = None;
                        let mut wait_error: Option<String> = None;

                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {
                                cancelled_run = true;
                                let _ = term.kill(id_params.clone()).await;
                            }
                            wait_res = tokio::time::timeout(timeout, term.wait_for_exit(id_params.clone())) => {
                                match wait_res {
                                    Ok(Ok(st)) => {
                                        exit_code = st.exit_code;
                                        signal = st.signal;
                                    }
                                    Ok(Err(e)) => {
                                        wait_error = Some(match e {
                                            ClientTerminalError::Unsupported => {
                                                "terminal/wait_for_exit unsupported".to_string()
                                            }
                                            ClientTerminalError::Failed(msg) => msg,
                                        });
                                    }
                                    Err(_) => {
                                        timed_out = true;
                                        let _ = term.kill(id_params.clone()).await;
                                    }
                                }
                            }
                        }

                        let out_res = term.output(id_params.clone()).await.unwrap_or_default();
                        let _ = term.release(id_params).await;
                        if exit_code.is_none() {
                            exit_code = out_res.exit_status.as_ref().and_then(|s| s.exit_code);
                        }
                        if signal.is_none() {
                            signal = out_res.exit_status.as_ref().and_then(|s| s.signal.clone());
                        }
                        if cancelled_run {
                            return Err(MusedError::Validation(
                                "Command execution cancelled".into(),
                            ));
                        }
                        let text = if let Some(ref err_msg) = wait_error {
                            let body = out_res.output.trim_end_matches('\r');
                            let mut formatted =
                                format!("[terminal/wait_for_exit error: {err_msg}]");
                            if !body.is_empty() {
                                formatted.push('\n');
                                formatted.push_str(body);
                            }
                            if out_res.truncated {
                                formatted.push_str("\n... [output truncated]");
                            }
                            formatted
                        } else {
                            format_command_output(
                                exit_code,
                                signal.as_deref(),
                                timed_out,
                                timeout_secs,
                                &out_res.output,
                                out_res.truncated,
                            )
                        };
                        return Ok(CommandRunOutcome {
                            text,
                            terminal_id: Some(tid),
                            exit_code,
                            signal,
                            timed_out,
                            wait_error,
                        });
                    }
                    Err(ClientTerminalError::Unsupported) => {
                        // Fall through cleanly to confined local shell execution.
                    }
                    Err(ClientTerminalError::Failed(msg)) => {
                        return Err(MusedError::gateway_text(
                            -1,
                            format!("ACP terminal/create failed: {msg}"),
                        ));
                    }
                }
            }
        }

        // 2. Confined local shell fallback inside `run_cwd`.
        let mut cmd = Command::new(&shell_bin);
        cmd.args(&shell_args)
            .current_dir(&run_cwd)
            .kill_on_drop(true)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());

        let mut child = cmd.spawn().map_err(|e| {
            MusedError::gateway_text(-1, format!("Failed to spawn local command: {e}"))
        })?;

        // Stream both pipes through capped accumulators: output past
        // the cap is drain-discarded instead of buffered whole, so a
        // command emitting gigabytes costs pipe throughput, not
        // memory. Readers share their accumulator so partial output
        // can be snapshotted on timeout, matching the ACP terminal
        // path (the old buffered path returned empty output then).
        let stdout_acc = Arc::new(Mutex::new(CappedLossy::new(MAX_EXEC_OUTPUT_BYTES)));
        let stderr_acc = Arc::new(Mutex::new(CappedLossy::new(MAX_EXEC_OUTPUT_BYTES)));
        let mut reader_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
        if let Some(stdout) = child.stdout.take() {
            reader_tasks.push(tokio::spawn(drain_capped(stdout, stdout_acc.clone())));
        }
        if let Some(stderr) = child.stderr.take() {
            reader_tasks.push(tokio::spawn(drain_capped(stderr, stderr_acc.clone())));
        }
        let snapshot = |stdout_acc: &Arc<Mutex<CappedLossy>>,
                        stderr_acc: &Arc<Mutex<CappedLossy>>| {
            assemble_capped_output(
                &lock_capped(stdout_acc),
                &lock_capped(stderr_acc),
                MAX_EXEC_OUTPUT_BYTES,
            )
        };
        let started = tokio::time::Instant::now();
        enum LocalRun {
            Exited(io::Result<std::process::ExitStatus>),
            TimedOut,
            Cancelled,
        }
        let run = tokio::select! {
            biased;
            _ = cancel.cancelled() => LocalRun::Cancelled,
            res = tokio::time::timeout(timeout, child.wait()) => match res {
                Ok(status) => LocalRun::Exited(status),
                Err(_) => LocalRun::TimedOut,
            },
        };
        match run {
            LocalRun::Cancelled => {
                let _ = child.start_kill();
                for task in &reader_tasks {
                    task.abort();
                }
                Err(MusedError::Validation("Command execution cancelled".into()))
            }
            LocalRun::TimedOut => {
                let _ = child.start_kill();
                finish_reader_tasks(&mut reader_tasks, Duration::from_millis(250)).await;
                let (combined, truncated) = snapshot(&stdout_acc, &stderr_acc);
                Ok(CommandRunOutcome {
                    text: format_command_output(
                        None,
                        Some("TIMEOUT"),
                        true,
                        timeout_secs,
                        &combined,
                        truncated,
                    ),
                    terminal_id: None,
                    exit_code: None,
                    signal: Some("TIMEOUT".to_string()),
                    timed_out: true,
                    wait_error: None,
                })
            }
            LocalRun::Exited(Err(e)) => {
                for task in &reader_tasks {
                    task.abort();
                }
                Err(MusedError::gateway_text(
                    -1,
                    format!("Command execution failed: {e}"),
                ))
            }
            LocalRun::Exited(Ok(status)) => {
                // Pipes normally EOF as the child exits; a grandchild
                // holding one open is bounded by the remaining timeout,
                // as the old wait_with_output was.
                let remaining = timeout
                    .checked_sub(started.elapsed())
                    .unwrap_or(Duration::ZERO);
                let readers_done = {
                    let join_all = async {
                        for task in reader_tasks.iter_mut() {
                            let _ = task.await;
                        }
                    };
                    tokio::time::timeout(remaining, join_all).await.is_ok()
                };
                if !readers_done {
                    finish_reader_tasks(&mut reader_tasks, Duration::ZERO).await;
                    let (combined, truncated) = snapshot(&stdout_acc, &stderr_acc);
                    return Ok(CommandRunOutcome {
                        text: format_command_output(
                            None,
                            Some("TIMEOUT"),
                            true,
                            timeout_secs,
                            &combined,
                            truncated,
                        ),
                        terminal_id: None,
                        exit_code: None,
                        signal: Some("TIMEOUT".to_string()),
                        timed_out: true,
                        wait_error: None,
                    });
                }
                let (combined, truncated) = snapshot(&stdout_acc, &stderr_acc);
                let exit_code = status.code();
                Ok(CommandRunOutcome {
                    text: format_command_output(
                        exit_code,
                        None,
                        false,
                        timeout_secs,
                        &combined,
                        truncated,
                    ),
                    terminal_id: None,
                    exit_code,
                    signal: None,
                    timed_out: false,
                    wait_error: None,
                })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn edit_file(
        &self,
        path: &str,
        old_text: &str,
        new_text: &str,
        replace_all: bool,
        expected_hash: Option<&str>,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<(String, FileEditToolCallContent), MusedError> {
        let resolved = self.resolve_confined_path(path)?;
        self.edit_file_resolved(
            resolved,
            old_text,
            new_text,
            replace_all,
            expected_hash,
            tool_call_id,
            cancel,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn edit_file_resolved(
        &self,
        resolved: PathBuf,
        old_text: &str,
        new_text: &str,
        replace_all: bool,
        expected_hash: Option<&str>,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<(String, FileEditToolCallContent), MusedError> {
        if old_text.is_empty() {
            return Err(MusedError::Validation(
                "old_text must be a non-empty string".into(),
            ));
        }
        let validated_hash = validate_expected_hash(expected_hash)?;

        let current_text = self.read_full_text_for_edit(&resolved).await?;
        let rel_display = self.display_path(&resolved);

        if let Some(ref expected) = validated_hash {
            let current_sha = sha256_hex(current_text.as_bytes());
            if !current_sha.starts_with(expected) {
                let current_short = short_hash(&current_sha);
                return Err(MusedError::Validation(format!(
                    "Stale file: {rel_display} has changed (expected hash {expected}, current [file_hash: {current_short}]). Call workspace.read_file to re-read before editing."
                )));
            }
        }

        let exact_positions: Vec<usize> = current_text
            .match_indices(old_text)
            .map(|(idx, _)| idx)
            .collect();

        let (updated_text, first_line, replaced_count, used_fuzzy_fallback) = if exact_positions
            .len()
            == 1
            || (!exact_positions.is_empty() && replace_all)
        {
            let updated = if replace_all {
                current_text.replace(old_text, new_text)
            } else {
                current_text.replacen(old_text, new_text, 1)
            };
            let line_no = current_text[..exact_positions[0]].matches('\n').count() + 1;
            let count = if replace_all {
                exact_positions.len()
            } else {
                1
            };
            (updated, line_no, count, false)
        } else if exact_positions.len() > 1 {
            return Err(MusedError::Validation(format_exact_match_error(
                &rel_display,
                &current_text,
                &exact_positions,
            )));
        } else {
            // Secondary fallback: whitespace-normalized line matching.
            let file_lines = split_line_spans(&current_text);
            let old_had_trailing_nl = old_text.ends_with('\n');
            let old_trimmed = old_text
                .strip_suffix('\n')
                .map(|s| s.strip_suffix('\r').unwrap_or(s))
                .unwrap_or(old_text);
            let old_lines: Vec<Cow<'_, str>> = old_trimmed
                .split('\n')
                .map(|l| normalize_line_for_fuzzy(l.strip_suffix('\r').unwrap_or(l)))
                .collect();

            let norm_matches = find_normalized_matches(&file_lines, &old_lines);
            let win = old_lines.len();

            if norm_matches.is_empty() {
                return Err(MusedError::Validation(format_closest_region_error(
                    &rel_display,
                    &file_lines,
                    &old_lines,
                )));
            }

            if norm_matches.len() > 1 && !replace_all {
                let lines_list: Vec<String> = norm_matches
                    .iter()
                    .map(|&idx| file_lines[idx].line_no.to_string())
                    .collect();
                return Err(MusedError::Validation(format!(
                        "old_text matched {} times in {rel_display} via whitespace-normalized search at lines {}; \
                         set replace_all=true or provide more surrounding context",
                        norm_matches.len(),
                        lines_list.join(", ")
                    )));
            }

            let mut chosen: Vec<usize> = Vec::new();
            let mut next_allowed = 0usize;
            for idx in norm_matches {
                if idx >= next_allowed {
                    chosen.push(idx);
                    next_allowed = idx + win;
                    if !replace_all {
                        break;
                    }
                }
            }

            let eol = if current_text.contains("\r\n") {
                "\r\n"
            } else {
                "\n"
            };
            let new_norm = new_text.replace("\r\n", "\n").replace('\n', eol);

            let mut updated = current_text.clone();
            for &idx in chosen.iter().rev() {
                let span_start = file_lines[idx].start;
                let last_span = &file_lines[idx + win - 1];
                let (span_end, replacement) = if old_had_trailing_nl {
                    let has_file_nl = last_span.end > last_span.content_end;
                    let rep = if has_file_nl && !new_norm.is_empty() && !new_norm.ends_with(eol) {
                        format!("{new_norm}{eol}")
                    } else {
                        new_norm.clone()
                    };
                    (last_span.end, rep)
                } else {
                    (last_span.content_end, new_norm.clone())
                };
                updated.replace_range(span_start..span_end, &replacement);
            }

            let line_no = file_lines[chosen[0]].line_no;
            (updated, line_no, chosen.len(), true)
        };

        let unified = compute_unified_diff(&rel_display, Some(&current_text), &updated_text);
        let diff = FileEditToolCallContent::new(
            resolved.display().to_string(),
            Some(current_text),
            updated_text,
            Some(unified),
        );
        let location = ToolCallLocation {
            path: resolved.display().to_string(),
            line: Some(first_line),
        };

        let git_meta = touches_git_dir(&resolved, Some(&self.cwd));
        let title = if git_meta {
            format!("WARNING (.git metadata): Edit {rel_display}")
        } else {
            format!("Edit {rel_display}")
        };
        let mut raw_input = json!({
            "path": rel_display,
            "old_text": old_text,
            "new_text": new_text,
            "replace_all": replace_all,
        });
        if git_meta {
            raw_input["warning"] = Value::String(GIT_METADATA_WARNING.to_string());
        }

        let mut req = PermissionRequest::new(&self.session_id, PermissionAction::LocalEdit, title);
        req.tool_name = Some("workspace.edit_file".to_string());
        req.tool_call_id = tool_call_id;
        req.diff_content = vec![diff.clone()];
        if git_meta {
            req.content = vec![ToolCallContent::Content(ContentToolCallContent::text(
                GIT_METADATA_WARNING,
            ))];
        }
        req.locations = vec![location];
        req.raw_input = Some(Arc::new(raw_input));
        req.force_prompt = git_meta;

        let decision = self
            .permissions
            .check(req, cancel, self.permission_requester.as_deref())
            .await?;
        if !decision.allowed {
            let reason = if decision.cancelled {
                "cancelled"
            } else {
                "denied"
            };
            return Err(MusedError::Validation(format!(
                "Local edit {reason} by user for {rel_display}"
            )));
        }

        self.write_text_internal(&resolved, &diff.new_text).await?;
        let new_full_sha = sha256_hex(diff.new_text.as_bytes());
        self.update_workspace_hash(&resolved, diff.new_text.len(), &new_full_sha);
        let new_short = short_hash(&new_full_sha);
        let noun = if replaced_count == 1 {
            "replacement"
        } else {
            "replacements"
        };
        let msg = if used_fuzzy_fallback {
            format!(
                "Edited {rel_display} ({replaced_count} {noun}) (matched via whitespace-normalized fallback). [file_hash: {new_short}]"
            )
        } else {
            format!("Edited {rel_display} ({replaced_count} {noun}). [file_hash: {new_short}]")
        };
        Ok((msg, diff))
    }

    pub async fn write_file(
        &self,
        path: &str,
        content: &str,
        expected_hash: Option<&str>,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<(String, FileEditToolCallContent), MusedError> {
        let resolved = self.resolve_confined_path(path)?;
        self.write_file_resolved(resolved, content, expected_hash, tool_call_id, cancel)
            .await
    }

    async fn write_file_resolved(
        &self,
        resolved: PathBuf,
        content: &str,
        expected_hash: Option<&str>,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<(String, FileEditToolCallContent), MusedError> {
        let validated_hash = validate_expected_hash(expected_hash)?;
        let old_text = self.read_optional_existing(&resolved).await?;
        let rel_display = self.display_path(&resolved);

        if let Some(ref expected) = validated_hash {
            match old_text.as_deref() {
                Some(existing) => {
                    let current_sha = sha256_hex(existing.as_bytes());
                    if !current_sha.starts_with(expected) {
                        let current_short = short_hash(&current_sha);
                        return Err(MusedError::Validation(format!(
                            "Stale file: {rel_display} has changed (expected hash {expected}, current [file_hash: {current_short}]). Call workspace.read_file to re-read before editing."
                        )));
                    }
                }
                None => {
                    return Err(MusedError::Validation(format!(
                        "Stale file: {rel_display} does not exist yet (expected hash {expected})."
                    )));
                }
            }
        }

        let is_new = old_text.is_none();
        let unified = compute_unified_diff(&rel_display, old_text.as_deref(), content);
        let diff = FileEditToolCallContent::new(
            resolved.display().to_string(),
            old_text,
            content.to_string(),
            Some(unified),
        );
        let location = ToolCallLocation {
            path: resolved.display().to_string(),
            line: Some(1),
        };

        let verb = if is_new { "Create" } else { "Write" };
        let byte_len = content.len();
        let git_meta = touches_git_dir(&resolved, Some(&self.cwd));
        let title = if git_meta {
            format!("WARNING (.git metadata): {verb} {rel_display}")
        } else {
            format!("{verb} {rel_display}")
        };
        let mut raw_input = json!({ "path": rel_display, "bytes": byte_len });
        if git_meta {
            raw_input["warning"] = Value::String(GIT_METADATA_WARNING.to_string());
        }

        let mut req = PermissionRequest::new(&self.session_id, PermissionAction::LocalEdit, title);
        req.tool_name = Some("workspace.write_file".to_string());
        req.tool_call_id = tool_call_id;
        req.diff_content = vec![diff.clone()];
        if git_meta {
            req.content = vec![ToolCallContent::Content(ContentToolCallContent::text(
                GIT_METADATA_WARNING,
            ))];
        }
        req.locations = vec![location];
        req.raw_input = Some(Arc::new(raw_input));
        req.force_prompt = git_meta;

        let decision = self
            .permissions
            .check(req, cancel, self.permission_requester.as_deref())
            .await?;
        if !decision.allowed {
            let reason = if decision.cancelled {
                "cancelled"
            } else {
                "denied"
            };
            return Err(MusedError::Validation(format!(
                "Local write {reason} by user for {rel_display}"
            )));
        }

        self.write_text_internal(&resolved, content).await?;
        let new_full_sha = sha256_hex(content.as_bytes());
        self.update_workspace_hash(&resolved, content.len(), &new_full_sha);
        let new_short = short_hash(&new_full_sha);
        let past = if is_new { "Created" } else { "Wrote" };
        Ok((
            format!("{past} {rel_display} ({byte_len} bytes). [file_hash: {new_short}]"),
            diff,
        ))
    }

    pub async fn list_files(
        &self,
        path: &str,
        pattern: Option<&str>,
        recursive: bool,
        max_entries: usize,
    ) -> Result<String, MusedError> {
        let raw_target = if path.trim().is_empty() { "." } else { path };
        let resolved = self.resolve_confined_path(raw_target)?;
        self.list_files_resolved(resolved, pattern, recursive, max_entries)
            .await
    }

    async fn list_files_resolved(
        &self,
        resolved: PathBuf,
        pattern: Option<&str>,
        recursive: bool,
        max_entries: usize,
    ) -> Result<String, MusedError> {
        if !resolved.exists() {
            return Err(MusedError::Validation(format!(
                "Directory not found: {}",
                self.display_path(&resolved)
            )));
        }
        if !resolved.is_dir() {
            return Err(MusedError::Validation(format!(
                "Path is not a directory: {}",
                self.display_path(&resolved)
            )));
        }

        let cwd = self.cwd.clone();
        // `None` and `""` match everything, as before; any other pattern is
        // compiled once for the whole walk.
        let compiled = match pattern {
            None | Some("") => None,
            Some(pat) => Some(CompiledGlob::new(pat)),
        };
        // Bounded selection: only the first `max_entries` entries in sorted
        // order are kept, plus the total count for the `(+N more)` line.
        let (shown, total) = tokio::task::spawn_blocking(move || {
            if recursive {
                let root_ctx = root_walk_ctx(&resolved, &cwd);
                let units = read_sorted_children(&resolved)
                    .into_iter()
                    .map(|(name, kind)| WalkUnit {
                        ctx: root_ctx.clone(),
                        name,
                        kind,
                        frontier_tried: false,
                    })
                    .collect();
                return list_units(units, &cwd, compiled.as_ref(), max_entries);
            }
            let mut selection = BoundedSelection::new(max_entries);
            {
                let root_rel = rel_posix(&resolved, &cwd).unwrap_or_default();
                for (name, kind) in read_sorted_children(&resolved) {
                    let is_dir = match kind {
                        WalkKind::Dir => true,
                        WalkKind::Symlink => {
                            let child = resolved.join(&name);
                            match resolve_with_symlinks(&child) {
                                Ok(target) if target.starts_with(&cwd) => fs::metadata(&child)
                                    .map(|meta| meta.is_dir())
                                    .unwrap_or(false),
                                _ => continue,
                            }
                        }
                        _ => false,
                    };
                    let rel = join_rel(&root_rel, &name.to_string_lossy());
                    let name_str = name.to_str().unwrap_or_default();
                    if compiled
                        .as_ref()
                        .is_none_or(|glob| glob.matches_rel_or_name(&rel, name_str))
                    {
                        selection.offer_owned(if is_dir { format!("{rel}/") } else { rel });
                    }
                }
            }
            selection.into_sorted()
        })
        .await
        .map_err(|e| MusedError::Config(format!("list_files task panicked: {e}")))?;

        if total == 0 {
            return Ok("(empty)".to_string());
        }
        let mut shown = shown;
        if total > shown.len() {
            shown.push(format!("... (+{} more entries)", total - shown.len()));
        }
        Ok(shown.join("\n"))
    }

    /// Delete an existing confined file inside `self.cwd`, gated by `PermissionAction::LocalEdit`
    /// (with forced prompt if targeting `.git/**`).
    pub async fn delete_file(
        &self,
        path: &str,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<(String, Option<FileEditToolCallContent>), MusedError> {
        let resolved = self.resolve_confined_path(path)?;
        self.delete_file_resolved(resolved, tool_call_id, cancel)
            .await
    }

    async fn delete_file_resolved(
        &self,
        resolved: PathBuf,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<(String, Option<FileEditToolCallContent>), MusedError> {
        let rel_display = self.display_path(&resolved);
        if !resolved.exists() {
            return Err(MusedError::Validation(format!(
                "File not found: {rel_display}"
            )));
        }
        if resolved.is_dir() {
            return Err(MusedError::Validation(format!(
                "Refusing to delete directory with delete_file: {rel_display}"
            )));
        }
        let existing = fs::read(&resolved)
            .ok()
            .and_then(|b| String::from_utf8(b).ok());
        let diff = existing.map(|old| {
            let unified = compute_unified_diff(&rel_display, Some(&old), "");
            FileEditToolCallContent::new(
                resolved.display().to_string(),
                Some(old),
                String::new(),
                Some(unified),
            )
        });
        let git_touch = touches_git_dir(&resolved, Some(&self.cwd));
        let mut req = PermissionRequest::new(
            self.session_id.clone(),
            PermissionAction::LocalEdit,
            format!("Delete {rel_display}"),
        );
        req.tool_name = Some("workspace.delete_file".to_string());
        req.kind = Some("delete".to_string());
        req.tool_call_id = tool_call_id;
        req.force_prompt = git_touch;
        req.locations = vec![ToolCallLocation {
            path: resolved.display().to_string(),
            line: Some(1),
        }];
        req.raw_input = Some(Arc::new(json!({ "path": rel_display })));
        if git_touch {
            req.content = vec![ToolCallContent::Content(ContentToolCallContent::text(
                GIT_METADATA_WARNING,
            ))];
        }
        let decision = self
            .permissions
            .check(req, cancel, self.permission_requester.as_deref())
            .await?;
        if !decision.allowed {
            let reason = if decision.cancelled {
                "cancelled"
            } else {
                "denied"
            };
            return Err(MusedError::Validation(format!(
                "Permission {reason} to delete {rel_display}"
            )));
        }
        fs::remove_file(&resolved)?;
        Ok((format!("Deleted {rel_display}"), diff))
    }

    /// Move or rename a confined file/directory inside `self.cwd`, gated by
    /// `PermissionAction::LocalEdit` (with forced prompt if either endpoint touches `.git/**`).
    pub async fn move_file(
        &self,
        from: &str,
        to: &str,
        overwrite: bool,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<String, MusedError> {
        let src = self.resolve_confined_path(from)?;
        let dst = self.resolve_confined_path(to)?;
        self.move_file_resolved(src, dst, overwrite, tool_call_id, cancel)
            .await
    }

    async fn move_file_resolved(
        &self,
        src: PathBuf,
        dst: PathBuf,
        overwrite: bool,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> Result<String, MusedError> {
        let src_disp = self.display_path(&src);
        let dst_disp = self.display_path(&dst);
        if !src.exists() {
            return Err(MusedError::Validation(format!(
                "Source path not found: {src_disp}"
            )));
        }
        if dst.exists() && !overwrite {
            return Err(MusedError::Validation(format!(
                "Destination already exists: {dst_disp} (set overwrite=true to replace)"
            )));
        }
        let git_touch =
            touches_git_dir(&src, Some(&self.cwd)) || touches_git_dir(&dst, Some(&self.cwd));
        let mut req = PermissionRequest::new(
            self.session_id.clone(),
            PermissionAction::LocalEdit,
            format!("Move {src_disp} -> {dst_disp}"),
        );
        req.tool_name = Some("workspace.move_file".to_string());
        req.kind = Some("move".to_string());
        req.tool_call_id = tool_call_id;
        req.force_prompt = git_touch;
        req.locations = vec![
            ToolCallLocation {
                path: src.display().to_string(),
                line: Some(1),
            },
            ToolCallLocation {
                path: dst.display().to_string(),
                line: Some(1),
            },
        ];
        req.raw_input = Some(Arc::new(
            json!({ "from": src_disp, "to": dst_disp, "overwrite": overwrite }),
        ));
        if git_touch {
            req.content = vec![ToolCallContent::Content(ContentToolCallContent::text(
                GIT_METADATA_WARNING,
            ))];
        }
        let decision = self
            .permissions
            .check(req, cancel, self.permission_requester.as_deref())
            .await?;
        if !decision.allowed {
            let reason = if decision.cancelled {
                "cancelled"
            } else {
                "denied"
            };
            return Err(MusedError::Validation(format!(
                "Permission {reason} to move {src_disp} -> {dst_disp}"
            )));
        }
        if let Some(parent) = dst.parent() {
            let parent_resolved = self.resolve_parent(parent)?;
            if !parent_resolved.starts_with(&self.cwd) {
                return Err(MusedError::Validation(format!(
                    "Destination parent escapes workspace root: {dst_disp}"
                )));
            }
            fs::create_dir_all(parent)?;
        }
        if dst.exists() && overwrite && dst.is_file() {
            let _ = fs::remove_file(&dst);
        }
        fs::rename(&src, &dst)?;
        Ok(format!("Moved {src_disp} -> {dst_disp}"))
    }

    /// Search UTF-8 text files inside `self.cwd` by regex or literal pattern.
    #[allow(clippy::too_many_arguments)]
    pub async fn grep(
        &self,
        pattern: &str,
        path: &str,
        file_glob: Option<&str>,
        is_regex: bool,
        case_sensitive: bool,
        context_lines: usize,
        max_results: usize,
    ) -> Result<String, MusedError> {
        let target = self.resolve_confined_path(path)?;
        self.grep_resolved(
            target,
            pattern,
            file_glob,
            is_regex,
            case_sensitive,
            context_lines,
            max_results,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn grep_resolved(
        &self,
        target: PathBuf,
        pattern: &str,
        file_glob: Option<&str>,
        is_regex: bool,
        case_sensitive: bool,
        context_lines: usize,
        max_results: usize,
    ) -> Result<String, MusedError> {
        if !target.exists() {
            return Err(MusedError::Validation(format!(
                "Path not found: {}",
                self.display_path(&target)
            )));
        }
        let re = compile_grep_regex(pattern, is_regex, case_sensitive)?;

        let cwd = self.cwd.clone();
        let compiled_glob = file_glob.map(CompiledGlob::new);
        let prefilter = GrepLiteralPrefilter::new(pattern, is_regex, case_sensitive);
        let cap = max_results.max(1);
        let ctx = context_lines.min(10);

        let (lines_out, total_matches, truncated) = tokio::task::spawn_blocking(move || {
            grep_search(&target, &cwd, compiled_glob, prefilter, re, ctx, cap)
        })
        .await
        .map_err(|e| MusedError::Config(format!("grep task panicked: {e}")))?;

        if total_matches == 0 {
            return Ok("(no matches)".to_string());
        }
        let mut body = lines_out.join("\n");
        if truncated {
            body.push_str(&format!("\n... [truncated at {max_results} matches]"));
        }
        Ok(body)
    }
}

fn parse_opt_positive_usize(val: Option<&Value>, name: &str) -> Result<Option<usize>, MusedError> {
    let Some(v) = val else {
        return Ok(None);
    };
    if v.is_null() {
        return Ok(None);
    }
    let Some(n) = v.as_u64() else {
        return Err(MusedError::Validation(format!(
            "{name} must be an integer >= 1"
        )));
    };
    if n < 1 {
        return Err(MusedError::Validation(format!(
            "{name} must be an integer >= 1"
        )));
    }
    Ok(Some(n as usize))
}

fn format_command_output(
    exit_code: Option<i32>,
    signal: Option<&str>,
    timed_out: bool,
    timeout_secs: u64,
    output: &str,
    truncated: bool,
) -> String {
    let header = if timed_out {
        format!("[timed out after {timeout_secs}s]")
    } else if let Some(code) = exit_code {
        format!("[exit_code: {code}]")
    } else if let Some(sig) = signal {
        format!("[signal: {sig}]")
    } else {
        "[exit_code: unknown]".to_string()
    };
    let trimmed = output.trim_end_matches('\r');
    let mut result = if trimmed.is_empty() {
        header
    } else {
        format!("{header}\n{trimmed}")
    };
    if truncated {
        result.push_str("\n... [output truncated]");
    }
    result
}

/// Format the ambiguous exact-match error for `workspace.edit_file`.
///
/// `positions` are the ascending byte offsets from `match_indices`. Line
/// numbers are computed in one linear pass over the text up to the last
/// match: each byte is examined once, instead of recounting newlines in
/// `text[..pos]` from scratch for every match (quadratic on files with
/// many matches, e.g. `;` in a minified bundle). Counting the byte
/// `b'\n'` is identical to counting the char `'\n'`, since 0x0A never
/// occurs inside a multi-byte UTF-8 sequence, and `\r` is ignored exactly
/// as before, so the produced error string is byte-identical to the
/// previous implementation, including listing every match line.
fn format_exact_match_error(rel_display: &str, text: &str, positions: &[usize]) -> String {
    use std::fmt::Write as _;

    let mut lines = String::with_capacity(positions.len().saturating_mul(6));
    let bytes = text.as_bytes();
    let mut scanned = 0usize;
    let mut line_no = 1usize;
    for (i, &pos) in positions.iter().enumerate() {
        line_no += bytes[scanned..pos]
            .iter()
            .filter(|&&byte| byte == b'\n')
            .count();
        scanned = pos;
        if i > 0 {
            lines.push_str(", ");
        }
        let _ = write!(lines, "{line_no}");
    }
    format!(
        "old_text matched {} times in {rel_display} at lines {lines}; \
         set replace_all=true or provide more surrounding context",
        positions.len()
    )
}

#[cfg(test)]
mod tests {
    use super::{
        compile_grep_regex, find_normalized_matches, format_closest_region_error,
        format_exact_match_error, grep_regex_cache, normalize_line_for_fuzzy, split_line_spans,
        BoundedSelection, CompiledGlob, GrepLiteralPrefilter, GREP_REGEX_CACHE_MAX_ENTRIES,
    };
    use std::borrow::Cow;
    use std::sync::Arc;

    /// Verbatim pre-fix algorithm, kept as the reference for exact
    /// error-string equality in tests and the ignored benchmark below.
    fn old_format_exact_match_error(rel_display: &str, text: &str, old_text: &str) -> String {
        let exact_positions: Vec<usize> =
            text.match_indices(old_text).map(|(idx, _)| idx).collect();
        let lines_list: Vec<String> = exact_positions
            .iter()
            .map(|&idx| (text[..idx].matches('\n').count() + 1).to_string())
            .collect();
        format!(
            "old_text matched {} times in {rel_display} at lines {}; \
             set replace_all=true or provide more surrounding context",
            exact_positions.len(),
            lines_list.join(", ")
        )
    }

    fn new_format_exact_match_error(rel_display: &str, text: &str, old_text: &str) -> String {
        let exact_positions: Vec<usize> =
            text.match_indices(old_text).map(|(idx, _)| idx).collect();
        format_exact_match_error(rel_display, text, &exact_positions)
    }

    #[test]
    fn exact_match_error_two_and_three_matches_byte_identical() {
        let two = "one\nrepeat\nthree\nfour\nrepeat\nsix\n";
        assert_eq!(
            new_format_exact_match_error("exact_dup.rs", two, "repeat"),
            "old_text matched 2 times in exact_dup.rs at lines 2, 5; \
             set replace_all=true or provide more surrounding context"
        );
        assert_eq!(
            new_format_exact_match_error("exact_dup.rs", two, "repeat"),
            old_format_exact_match_error("exact_dup.rs", two, "repeat")
        );

        let three = "repeat\nx\nrepeat\ny\nrepeat";
        assert_eq!(
            new_format_exact_match_error("f.txt", three, "repeat"),
            "old_text matched 3 times in f.txt at lines 1, 3, 5; \
             set replace_all=true or provide more surrounding context"
        );
        assert_eq!(
            new_format_exact_match_error("f.txt", three, "repeat"),
            old_format_exact_match_error("f.txt", three, "repeat")
        );
    }

    #[test]
    fn exact_match_error_hundred_matches_byte_identical() {
        let text = "needle\n".repeat(100);
        let expected_lines = (1..=100)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            new_format_exact_match_error("many.txt", &text, "needle"),
            format!(
                "old_text matched 100 times in many.txt at lines {expected_lines}; \
                 set replace_all=true or provide more surrounding context"
            )
        );
        assert_eq!(
            new_format_exact_match_error("many.txt", &text, "needle"),
            old_format_exact_match_error("many.txt", &text, "needle")
        );
    }

    #[test]
    fn exact_match_error_line_starts_ends_no_trailing_newline_and_crlf() {
        // Matches at a line start, a line end, and at EOF with no trailing
        // newline: lines 1, 2, 2, 3.
        let starts_ends = ";a\n;b;\n c;";
        assert_eq!(
            new_format_exact_match_error("f.txt", starts_ends, ";"),
            "old_text matched 4 times in f.txt at lines 1, 2, 2, 3; \
             set replace_all=true or provide more surrounding context"
        );
        // CRLF: only '\n' advances the line, exactly as before.
        let crlf = "a;\r\nb;\r\nc;";
        assert_eq!(
            new_format_exact_match_error("f.txt", crlf, ";"),
            "old_text matched 3 times in f.txt at lines 1, 2, 3; \
             set replace_all=true or provide more surrounding context"
        );
        for (text, old_text) in [(starts_ends, ";"), (crlf, ";")] {
            assert_eq!(
                new_format_exact_match_error("f.txt", text, old_text),
                old_format_exact_match_error("f.txt", text, old_text)
            );
        }
    }

    #[test]
    fn exact_match_error_match_spanning_newline_and_unicode_prefix() {
        // A match that itself contains '\n' is reported on the line where
        // it starts; multi-byte chars before a match do not skew offsets.
        let spanning = "a;\nb;\nc;\n";
        assert_eq!(
            new_format_exact_match_error("f.txt", spanning, ";\n"),
            old_format_exact_match_error("f.txt", spanning, ";\n")
        );
        assert!(
            new_format_exact_match_error("f.txt", spanning, ";\n").contains("at lines 1, 2, 3;")
        );

        let unicode = "\u{e9};\n\u{1f600};\n;";
        assert_eq!(
            new_format_exact_match_error("f.txt", unicode, ";"),
            old_format_exact_match_error("f.txt", unicode, ";")
        );
        assert!(new_format_exact_match_error("f.txt", unicode, ";").contains("at lines 1, 2, 3;"));
    }
    /// Verbatim pre-fix glob matcher, kept as the differential reference.
    fn old_glob_matches(pattern: &str, text: &str) -> bool {
        let norm_pat = pattern.trim().replace('\\', "/");
        let norm_txt = text.replace('\\', "/");
        let p: Vec<char> = norm_pat.chars().collect();
        let t: Vec<char> = norm_txt.chars().collect();
        fn match_rec(p: &[char], t: &[char], pi: usize, ti: usize) -> bool {
            let mut pi = pi;
            let mut ti = ti;
            while pi < p.len() {
                if p[pi] == '*' {
                    if pi + 1 < p.len() && p[pi + 1] == '*' {
                        let mut next_pi = pi + 2;
                        while next_pi < p.len() && p[next_pi] == '*' {
                            next_pi += 1;
                        }
                        if next_pi < p.len()
                            && p[next_pi] == '/'
                            && match_rec(p, t, next_pi + 1, ti)
                        {
                            return true;
                        }
                        for k in ti..=t.len() {
                            if match_rec(p, t, next_pi, k) {
                                return true;
                            }
                        }
                        return false;
                    }
                    let mut k = ti;
                    loop {
                        if match_rec(p, t, pi + 1, k) {
                            return true;
                        }
                        if k >= t.len() || t[k] == '/' {
                            return false;
                        }
                        k += 1;
                    }
                }
                if ti >= t.len() {
                    return false;
                }
                if p[pi] == '?' {
                    if t[ti] == '/' {
                        return false;
                    }
                    pi += 1;
                    ti += 1;
                } else if p[pi] == t[ti] {
                    pi += 1;
                    ti += 1;
                } else {
                    return false;
                }
            }
            ti == t.len()
        }
        match_rec(&p, &t, 0, 0)
    }

    #[test]
    fn compiled_glob_matches_old_recursive_matcher_on_corpus() {
        let patterns = [
            "",
            " ",
            "*",
            "**",
            "***",
            "?",
            "??",
            "*.rs",
            "**/*.rs",
            "src/**/*.rs",
            "src/*.rs",
            "src/**",
            "**/foo",
            "a/**/b",
            "a/**b",
            "a**b",
            "**a**a**b",
            "[abc].rs",
            "a[.]rs",
            "\\*.rs",
            "src\\**\\*.rs",
            ".env",
            ".*",
            "**/.env",
            "foo/",
            "**/",
            "/*",
            "a?c",
            "a?/c",
            "*a*b*c*",
            "**a*b**",
            "x**/y**/z",
            "café.txt",
            "*.tar.gz",
            "a*b*c",
            "**/**",
            "**/**/**.rs",
            " ?a? ",
            "**a**a**a**b",
            "**a**a**a**a",
            "node_modules/**",
            "**/node_modules/**",
        ];
        let texts = [
            "",
            "a",
            "b",
            "ab",
            "aab",
            "aaab",
            "a/b",
            "a/b/c",
            "src/main.rs",
            "src/deep/nested/lib.rs",
            "main.rs",
            ".env",
            "src/.env",
            "foo",
            "x/foo",
            "x/y/foo",
            "a/b",
            "axb",
            "a/x/yb",
            "[abc].rs",
            "a.rs",
            "b.rs",
            "c.rs",
            "a[.]rs",
            "src\\main.rs",
            "foo/",
            "a/c",
            "abc",
            "axbxc",
            "x/y/z",
            "x/a/y/b/z",
            "café.txt",
            "archive.tar.gz",
            "node_modules/pkg/index.js",
            "a/node_modules/b/c.js",
            ".hidden/file.txt",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaab",
            "d0/d1/d2/f000.rs",
            "a-b.txt",
            "a/b.txt",
        ];
        for pattern in patterns {
            let compiled = CompiledGlob::new(pattern);
            for text in texts {
                assert_eq!(
                    compiled.matches(text),
                    old_glob_matches(pattern, text),
                    "pattern {pattern:?} text {text:?}"
                );
            }
        }
        // Generated combinations over a small alphabet, including
        // separators and dotfiles.
        let fragments = ["a", "b", "*", "**", "?", "/", ".", "**/"];
        let mut generated_patterns: Vec<String> = Vec::new();
        for first in fragments {
            for second in fragments {
                generated_patterns.push(format!("{first}{second}"));
                for third in fragments {
                    generated_patterns.push(format!("{first}{second}{third}"));
                }
            }
        }
        let generated_texts = [
            "", "a", "b", ".a", "ab", "ba", "a/b", "b/a", "a.b", "aa/bb", "a/b/c", ".a/.b", "aaa",
            "aab", "aba",
        ];
        for pattern in &generated_patterns {
            let compiled = CompiledGlob::new(pattern);
            for text in generated_texts {
                assert_eq!(
                    compiled.matches(text),
                    old_glob_matches(pattern, text),
                    "pattern {pattern:?} text {text:?}"
                );
            }
        }
    }

    #[test]
    fn compiled_glob_adversarial_pattern_is_not_exponential() {
        let long_a = "a".repeat(200);
        assert!(!CompiledGlob::new("**a**a**a**b").matches(&long_a));
        assert!(CompiledGlob::new("**a**a**a**a").matches(&long_a));
        assert!(!CompiledGlob::new("**a**a**a**a**a**a**b").matches(&long_a));
    }

    /// Differential test: the streaming walk must enumerate exactly the
    /// files (in exactly the order) the pre-win7 collect-and-sort walk
    /// did, on acyclic and cyclic symlink trees. `old_walk_files` is that
    /// walk's recursive core verbatim (shared by recursive list and grep;
    /// both applied their glob to the collected files). Fixtures are
    /// temp-dir only; symlink creation is unix-gated like the integration
    /// tests, the walk itself is platform-independent.
    #[test]
    fn capped_lossy_assemble_matches_buffered_lossy_truncate() {
        use super::{assemble_capped_output, CappedLossy};
        fn old_assemble(stdout: &[u8], stderr: &[u8], cap: usize) -> (String, bool) {
            let stdout = String::from_utf8_lossy(stdout);
            let stderr = String::from_utf8_lossy(stderr);
            let mut combined = String::new();
            if !stdout.is_empty() {
                combined.push_str(&stdout);
            }
            if !stderr.is_empty() {
                if !combined.is_empty() && !combined.ends_with('\n') {
                    combined.push('\n');
                }
                combined.push_str(&stderr);
            }
            let mut truncated = false;
            if combined.len() > cap {
                let mut cut = cap;
                while cut > 0 && !combined.is_char_boundary(cut) {
                    cut -= 1;
                }
                combined.truncate(cut);
                truncated = true;
            }
            (combined, truncated)
        }
        fn feed(bytes: &[u8], cap: usize, chunk: usize) -> CappedLossy {
            let mut acc = CappedLossy::new(cap);
            for part in bytes.chunks(chunk.max(1)) {
                acc.push_chunk(part);
            }
            acc.finish();
            acc
        }
        // Deterministic bytes biased toward UTF-8 fragments, invalid
        // bytes, and newlines so chunk boundaries split sequences.
        let alphabet: &[u8] = b"ab\n\xc3\xa9\xff\xe2\x82\xac\xf0\x9f\x98\x80\xc3";
        let gen = |seed: u64, len: usize| -> Vec<u8> {
            let mut state = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            (0..len)
                .map(|_| {
                    state = state
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    alphabet[(state >> 33) as usize % alphabet.len()]
                })
                .collect()
        };
        for cap in [0usize, 1, 2, 3, 7, 16, 64] {
            for chunk in [1usize, 2, 3, 5, 64, 10_000] {
                for (seed, out_len, err_len) in [
                    (1u64, 0usize, 0usize),
                    (2, 5, 0),
                    (3, 0, 9),
                    (4, 40, 40),
                    (5, 300, 17),
                    (6, 17, 300),
                ] {
                    let stdout = gen(seed, out_len);
                    let stderr = gen(seed + 100, err_len);
                    let expected = old_assemble(&stdout, &stderr, cap);
                    let got = assemble_capped_output(
                        &feed(&stdout, cap, chunk),
                        &feed(&stderr, cap, chunk),
                        cap,
                    );
                    assert_eq!(got, expected, "cap={cap} chunk={chunk} seed={seed}");
                }
            }
        }
    }

    #[test]
    fn ascii_fold_contains_matches_lowercase_contains() {
        use super::ascii_fold_contains;
        let haystacks = [
            "",
            "a",
            "Needle in a Haystack",
            "aaaaab",
            "aAaAaA",
            "xyzNEEDLE",
            "no match here",
            "ababababab",
        ];
        let needles = [
            "",
            "a",
            "needle",
            "aaab",
            "aaa",
            "xyzneedle",
            "absent",
            "ababx",
            "longer than any haystack needle",
        ];
        for hay in haystacks {
            for needle in needles {
                assert_eq!(
                    ascii_fold_contains(hay.as_bytes(), needle.as_bytes()),
                    hay.to_ascii_lowercase().contains(needle),
                    "hay={hay:?} needle={needle:?}"
                );
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn walk_confined_files_matches_old_walk_on_cyclic_and_acyclic_trees() {
        use std::fs;
        use std::os::unix::fs::symlink;
        use std::path::{Path, PathBuf};

        use super::{is_excluded_walk_dir, resolve_with_symlinks, walk_confined_files};

        fn old_walk_files(root: &Path, cwd: &Path) -> Vec<PathBuf> {
            let mut files: Vec<PathBuf> = Vec::new();
            let mut stack = vec![root.to_path_buf()];
            while let Some(dir) = stack.pop() {
                let Ok(rd) = fs::read_dir(&dir) else {
                    continue;
                };
                let mut children: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
                children.sort();
                for child in children {
                    if !resolve_with_symlinks(&child).is_ok_and(|r| r.starts_with(cwd)) {
                        continue;
                    }
                    let name = child
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or_default();
                    if child.is_dir() {
                        if !is_excluded_walk_dir(name) {
                            stack.push(child);
                        }
                    } else if child.is_file() {
                        files.push(child);
                    }
                }
            }
            files.sort();
            files
        }

        fn assert_matches_old(root: &Path, cwd: &Path, label: &str) -> Vec<PathBuf> {
            // Both walks silently skip entries whose logical path the OS
            // refuses to traverse, and Linux intermittently returns ELOOP
            // for deep symlink paths under parallel load (observed ~50
            // failures per 80k stats of a 35-hop path), which drops
            // random entries from the old walk far more often than from
            // the streaming walk (it stats every entry through its full
            // logical path). Compare the longest enumeration of each
            // walk over a few attempts; a longer run is strictly one
            // with fewer OS drops, never extra entries.
            let mut streamed_best: Vec<PathBuf> = Vec::new();
            let mut old_best: Vec<PathBuf> = Vec::new();
            for _ in 0..10 {
                let mut streamed: Vec<PathBuf> = Vec::new();
                walk_confined_files(root, cwd, &mut |file, _rel, _name| {
                    streamed.push(file.to_path_buf());
                    true
                });
                if streamed.len() > streamed_best.len() {
                    streamed_best = streamed;
                }
                let old = old_walk_files(root, cwd);
                if old.len() > old_best.len() {
                    old_best = old;
                }
                if streamed_best == old_best {
                    return streamed_best;
                }
            }
            let first = streamed_best
                .iter()
                .zip(&old_best)
                .position(|(streamed, old)| streamed != old);
            panic!(
                "{label}: streamed {} files vs old {} files, first mismatch {first:?}: {:?} vs {:?}",
                streamed_best.len(),
                old_best.len(),
                first.and_then(|i| streamed_best.get(i)),
                first.and_then(|i| old_best.get(i)),
            );
        }

        let tmp = tempfile::TempDir::new().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let outside = base.join("outside");
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret.txt"), "needle secret\n").unwrap();

        // Acyclic: nested dirs, excluded dir, dir/file aliases, escapes,
        // dangling links, hard link.
        let ws = base.join("acyclic");
        fs::create_dir_all(ws.join("real/deep")).unwrap();
        fs::create_dir_all(ws.join("node_modules/pkg")).unwrap();
        fs::write(ws.join("real/file.txt"), "needle\n").unwrap();
        fs::write(ws.join("real/deep/lib.rs"), "needle\n").unwrap();
        fs::write(ws.join("node_modules/pkg/index.js"), "needle\n").unwrap();
        fs::hard_link(ws.join("real/file.txt"), ws.join("hard.txt")).unwrap();
        symlink(ws.join("real"), ws.join("alias_dir")).unwrap();
        symlink(ws.join("real/file.txt"), ws.join("alias_file.txt")).unwrap();
        symlink(&outside, ws.join("escape_dir")).unwrap();
        symlink(outside.join("secret.txt"), ws.join("escape_file.txt")).unwrap();
        symlink(ws.join("missing.txt"), ws.join("dangling_in.txt")).unwrap();
        symlink(outside.join("missing.txt"), ws.join("dangling_out.txt")).unwrap();
        let files = assert_matches_old(&ws, &ws, "acyclic");
        assert!(files.contains(&ws.join("alias_dir/file.txt")));
        assert!(files.contains(&ws.join("alias_file.txt")));
        assert!(!files.iter().any(|p| p.to_string_lossy().contains("secret")));
        assert!(!files
            .iter()
            .any(|p| p.to_string_lossy().contains("node_modules")));

        // Cyclic: root loop plus self loop plus acyclic alias. The old
        // walk re-enumerated aliases until the 40-hop cap; so must this.
        let ws = base.join("cyclic");
        fs::create_dir_all(ws.join("real")).unwrap();
        fs::write(ws.join("real/file.txt"), "needle\n").unwrap();
        fs::hard_link(ws.join("real/file.txt"), ws.join("hard.txt")).unwrap();
        symlink(ws.join("real"), ws.join("alias_dir")).unwrap();
        symlink(&ws, ws.join("loop_root")).unwrap();
        symlink(ws.join("real"), ws.join("real/self_loop")).unwrap();
        symlink(&outside, ws.join("escape_dir")).unwrap();
        symlink(ws.join("missing.txt"), ws.join("dangling_in.txt")).unwrap();
        let files = assert_matches_old(&ws, &ws, "cyclic");
        assert!(
            files.len() > 100,
            "cycle aliases enumerated: {}",
            files.len()
        );
        assert!(files.contains(&ws.join("loop_root/loop_root/hard.txt")));
        assert!(files.contains(&ws.join("alias_dir/self_loop/self_loop/file.txt")));
        assert!(!files.iter().any(|p| p.to_string_lossy().contains("secret")));
        // Exact hop-cap boundary (Linux traversal limit matches the cap):
        // a 40-hop alias path is enumerated, 41 hops is rejected.
        #[cfg(target_os = "linux")]
        {
            let mut at_cap = ws.join("alias_dir");
            for _ in 0..39 {
                at_cap.push("self_loop");
            }
            assert!(files.contains(&at_cap.join("file.txt")), "40 hops in");
            assert!(
                !files.contains(&at_cap.join("self_loop/file.txt")),
                "41 hops out"
            );
            let mut root_at_cap = ws.clone();
            for _ in 0..40 {
                root_at_cap.push("loop_root");
            }
            assert!(files.contains(&root_at_cap.join("hard.txt")), "40 hops in");
            assert!(
                !files.contains(&root_at_cap.join("loop_root/hard.txt")),
                "41 hops out"
            );
        }

        // Ancestor re-entry through a real directory: x -> a/b, b/up -> a,
        // then real b again resolves to an ancestor frame's directory.
        let ws = base.join("real-reentry");
        fs::create_dir_all(ws.join("a/b")).unwrap();
        fs::write(ws.join("a/b/file.txt"), "needle\n").unwrap();
        symlink(ws.join("a/b"), ws.join("x")).unwrap();
        symlink(ws.join("a"), ws.join("a/b/up")).unwrap();
        let files = assert_matches_old(&ws, &ws, "real re-entry");
        assert!(files.contains(&ws.join("x/up/b/file.txt")));
        assert!(files.contains(&ws.join("x/up/b/up/b/file.txt")));

        // Symlink chains: each link adds one hop, so the cap cuts the
        // chain at the same link the old per-entry check cut it.
        let ws = base.join("chain");
        fs::create_dir_all(ws.join("real")).unwrap();
        fs::write(ws.join("real/file.txt"), "needle\n").unwrap();
        symlink(ws.join("real"), ws.join("link0")).unwrap();
        symlink(ws.join("real/file.txt"), ws.join("flink0")).unwrap();
        for i in 1..=41 {
            symlink(
                ws.join(format!("link{}", i - 1)),
                ws.join(format!("link{i}")),
            )
            .unwrap();
            symlink(
                ws.join(format!("flink{}", i - 1)),
                ws.join(format!("flink{i}")),
            )
            .unwrap();
        }
        let files = assert_matches_old(&ws, &ws, "symlink chain");
        #[cfg(target_os = "linux")]
        {
            assert!(files.contains(&ws.join("link39/file.txt")), "40 hops in");
            assert!(!files.contains(&ws.join("link40/file.txt")), "41 hops out");
            assert!(files.contains(&ws.join("flink39")), "40 hops in");
            assert!(!files.contains(&ws.join("flink40")), "41 hops out");
        }
    }

    #[test]
    fn bounded_selection_keeps_first_n_sorted_and_total() {
        let mut selection = BoundedSelection::new(3);
        for candidate in ["d", "b", "f", "a", "e", "c", "a"] {
            selection.offer(candidate);
        }
        assert_eq!(
            selection.into_sorted(),
            (vec!["a".to_string(), "a".to_string(), "b".to_string()], 7)
        );
        let mut zero = BoundedSelection::new(0);
        zero.offer("x");
        zero.offer_owned("y".to_string());
        assert_eq!(zero.into_sorted(), (Vec::<String>::new(), 2));
        let mut roomy = BoundedSelection::new(200);
        roomy.offer_owned("b".to_string());
        roomy.offer("a");
        assert_eq!(
            roomy.into_sorted(),
            (vec!["a".to_string(), "b".to_string()], 2)
        );
    }

    #[test]
    fn grep_literal_prefilter_is_exact() {
        let exact = GrepLiteralPrefilter::new("needle", true, true).unwrap();
        assert!(exact.may_match("a needle b"));
        assert!(!exact.may_match("a NEEDLE b"));
        // Regex metacharacters disable the prefilter.
        assert!(GrepLiteralPrefilter::new("nee.le", true, true).is_none());
        assert!(GrepLiteralPrefilter::new("needle|other", true, true).is_none());
        // Literal mode keeps metacharacters literal.
        let literal = GrepLiteralPrefilter::new("nee.le", false, true).unwrap();
        assert!(literal.may_match("nee.le"));
        assert!(!literal.may_match("needle"));
        // ASCII case folding only against ASCII text.
        let fold = GrepLiteralPrefilter::new("NeEdLe", true, false).unwrap();
        assert!(fold.may_match("a NEEDLE b"));
        assert!(!fold.may_match("a haystack b"));
        assert!(fold.may_match("café haystack"));
        assert!(GrepLiteralPrefilter::new("café", true, false).is_none());
        assert!(GrepLiteralPrefilter::new("", false, true).is_none());
    }

    #[test]
    fn grep_byte_prefilter_matches_lossy_prefilter() {
        // Differential: byte-first must agree with lossy-first on
        // every sample, including invalid UTF-8 (the FFFD-literal
        // case is the one deliberate superset, checked separately).
        let prefilters = [
            GrepLiteralPrefilter::new("needle", true, true).unwrap(),
            GrepLiteralPrefilter::new("café", true, true).unwrap(),
            GrepLiteralPrefilter::new("NeEdLe", true, false).unwrap(),
            GrepLiteralPrefilter::new("a_very_long_needle_pattern_over_32_chars", true, false)
                .unwrap(),
        ];
        let samples: Vec<Vec<u8>> = vec![
            b"a needle b".to_vec(),
            b"a NEEDLE b".to_vec(),
            b"haystack".to_vec(),
            vec![0xff, 0xfe, b'n', b'e', b'e', b'd', b'l', b'e'],
            vec![0xff, 0xfe, 0x80, b'a', b'b', b'c'],
            "un café ici".as_bytes().to_vec(),
            vec![0xc3, 0x28, b'c', b'a', b'f'],
            b"A_VERY_LONG_NEEDLE_PATTERN_OVER_32_CHARS".to_vec(),
            vec![0xe2, 0x82],
            Vec::new(),
        ];
        for prefilter in &prefilters {
            for sample in &samples {
                assert_eq!(
                    prefilter.may_match_bytes(sample),
                    prefilter.may_match(&String::from_utf8_lossy(sample)),
                    "sample {sample:?}"
                );
            }
        }
        // A literal containing U+FFFD never byte-skips: lossy
        // conversion synthesizes it from invalid bytes.
        let fffd = GrepLiteralPrefilter::new("\u{fffd}x", false, true).unwrap();
        assert!(fffd.may_match_bytes(&[0xff, b'x']));
        assert!(fffd.may_match(&String::from_utf8_lossy(&[0xff, b'x'])));
    }

    #[test]
    fn grep_regex_cache_hits_errors_uncached_and_bounded() {
        let a = compile_grep_regex("r7_cache_probe_alpha", true, true).unwrap();
        let b = compile_grep_regex("r7_cache_probe_alpha", true, true).unwrap();
        assert!(Arc::ptr_eq(&a, &b), "repeat compile must hit cache");
        let c = compile_grep_regex("r7_cache_probe_alpha", true, false).unwrap();
        assert!(!Arc::ptr_eq(&a, &c), "case flag is part of the key");
        let lit = compile_grep_regex("r7.cache.probe", false, true).unwrap();
        assert!(lit.is_match("r7.cache.probe"));
        assert!(!lit.is_match("r7xcachexprobe"));
        // Errors are identical every time and never cached.
        let e1 = compile_grep_regex("(r7_unclosed", true, true).unwrap_err();
        let e2 = compile_grep_regex("(r7_unclosed", true, true).unwrap_err();
        assert_eq!(e1.to_string(), e2.to_string());
        assert!(e1.to_string().starts_with("Invalid grep pattern:"));
        {
            let cache = grep_regex_cache().lock().unwrap();
            assert!(
                cache.iter().all(|(key, _)| key.0 != "(r7_unclosed"),
                "compile error must not be cached"
            );
        }
        // Bounded: many unique patterns keep the cache at the cap.
        for i in 0..40 {
            compile_grep_regex(&format!("r7_bound_probe_{i}"), true, true).unwrap();
        }
        let cache = grep_regex_cache().lock().unwrap();
        assert!(cache.len() <= GREP_REGEX_CACHE_MAX_ENTRIES);
    }

    /// Verbatim pre-fix normalization, kept as the differential reference.
    fn old_normalize_line_for_fuzzy(line: &str) -> String {
        let trimmed = line.trim_matches([' ', '\t', '\r']);
        let mut out = String::with_capacity(trimmed.len());
        let mut in_ws = false;
        for ch in trimmed.chars() {
            if ch == ' ' || ch == '\t' {
                if !in_ws {
                    out.push(' ');
                    in_ws = true;
                }
            } else {
                out.push(ch);
                in_ws = false;
            }
        }
        out
    }

    fn old_tokenize_for_similarity(lines: &[&str]) -> std::collections::HashSet<String> {
        let mut tokens = std::collections::HashSet::new();
        for line in lines {
            for tok in line.split(|c: char| !c.is_alphanumeric() && c != '_') {
                if !tok.is_empty() {
                    tokens.insert(tok.to_ascii_lowercase());
                }
            }
        }
        tokens
    }

    /// (line_no, text, normalized) triples, the pre-fix LineSpan shape.
    fn old_split_line_spans(text: &str) -> Vec<(usize, &str, String)> {
        let mut spans = Vec::new();
        for (line_no, raw) in (1usize..).zip(text.split_inclusive('\n')) {
            let without_lf = raw.strip_suffix('\n').unwrap_or(raw);
            let stripped = without_lf.strip_suffix('\r').unwrap_or(without_lf);
            spans.push((line_no, stripped, old_normalize_line_for_fuzzy(stripped)));
        }
        spans
    }

    fn old_find_normalized_matches(text: &str, old_raw: &[&str]) -> Vec<usize> {
        let file_lines = old_split_line_spans(text);
        let old_lines: Vec<String> = old_raw
            .iter()
            .map(|l| old_normalize_line_for_fuzzy(l.strip_suffix('\r').unwrap_or(l)))
            .collect();
        let mut norm_matches = Vec::new();
        let win = old_lines.len();
        if win > 0 && old_lines.iter().any(|l| !l.is_empty()) && file_lines.len() >= win {
            for i in 0..=(file_lines.len() - win) {
                if file_lines[i..i + win]
                    .iter()
                    .zip(&old_lines)
                    .all(|(fl, ol)| fl.2 == *ol)
                {
                    norm_matches.push(i);
                }
            }
        }
        norm_matches
    }

    /// Verbatim pre-fix closest-region scoring/formatting.
    fn old_format_closest_region_error(rel_display: &str, text: &str, old_raw: &[&str]) -> String {
        let file_lines = old_split_line_spans(text);
        let old_lines: Vec<String> = old_raw
            .iter()
            .map(|l| old_normalize_line_for_fuzzy(l.strip_suffix('\r').unwrap_or(l)))
            .collect();
        if file_lines.is_empty() {
            return format!(
                "old_text not found in {rel_display} (exact and whitespace-normalized search both found 0 matches; file is empty)."
            );
        }
        let win = old_lines.len().clamp(1, 12).min(file_lines.len());
        let old_refs: Vec<&str> = old_lines.iter().map(String::as_str).collect();
        let old_tokens = old_tokenize_for_similarity(&old_refs);
        let mut best_idx = 0usize;
        let mut best_score = 0usize;
        for i in 0..=(file_lines.len() - win) {
            let mut score = 0usize;
            let mut win_refs = Vec::with_capacity(win);
            for (k, fl) in file_lines[i..i + win].iter().enumerate() {
                win_refs.push(fl.2.as_str());
                if let Some(ol) = old_lines.get(k) {
                    if !ol.is_empty() {
                        if fl.2 == *ol {
                            score += 100;
                        } else if fl.2.contains(ol.as_str()) || ol.contains(fl.2.as_str()) {
                            score += 50;
                        }
                    }
                }
            }
            if !old_tokens.is_empty() {
                let win_tokens = old_tokenize_for_similarity(&win_refs);
                let overlap = old_tokens.intersection(&win_tokens).count();
                score += overlap * 10;
            }
            if score > best_score {
                best_score = score;
                best_idx = i;
            }
        }
        let display_count = if best_score == 0 {
            win.min(6)
        } else {
            win.min(12)
        };
        let region_start = file_lines[best_idx].0;
        let mut region_end = region_start;
        let mut snippet_lines = Vec::new();
        let mut snippet_chars = 0usize;
        for fl in &file_lines[best_idx..(best_idx + display_count).min(file_lines.len())] {
            let entry = format!("L{}: {}", fl.0, fl.1);
            if !snippet_lines.is_empty() && snippet_chars + entry.len() + 1 > 1200 {
                break;
            }
            let capped = if entry.len() > 1200 {
                let mut cut = 1200;
                while cut > 0 && !entry.is_char_boundary(cut) {
                    cut -= 1;
                }
                format!("{}...", &entry[..cut])
            } else {
                entry
            };
            snippet_chars += capped.len() + 1;
            region_end = fl.0;
            snippet_lines.push(capped);
            if snippet_lines.len() >= 12 {
                break;
            }
        }
        format!(
            "old_text not found in {rel_display} (exact and whitespace-normalized search both found 0 matches).\nClosest region (lines {region_start}-{region_end}):\n{}",
            snippet_lines.join("\n")
        )
    }

    fn new_find_normalized_matches(text: &str, old_raw: &[&str]) -> Vec<usize> {
        let file_lines = split_line_spans(text);
        let old_lines: Vec<Cow<'_, str>> = old_raw
            .iter()
            .map(|l| normalize_line_for_fuzzy(l.strip_suffix('\r').unwrap_or(l)))
            .collect();
        find_normalized_matches(&file_lines, &old_lines)
    }

    fn new_format_closest_region_error(rel_display: &str, text: &str, old_raw: &[&str]) -> String {
        let file_lines = split_line_spans(text);
        let old_lines: Vec<Cow<'_, str>> = old_raw
            .iter()
            .map(|l| normalize_line_for_fuzzy(l.strip_suffix('\r').unwrap_or(l)))
            .collect();
        format_closest_region_error(rel_display, &file_lines, &old_lines)
    }

    fn assert_fuzzy_differential(text: &str, old_raw: &[&str]) {
        assert_eq!(
            new_format_closest_region_error("f.rs", text, old_raw),
            old_format_closest_region_error("f.rs", text, old_raw),
            "closest region differs: text={text:?} old={old_raw:?}"
        );
        assert_eq!(
            new_find_normalized_matches(text, old_raw),
            old_find_normalized_matches(text, old_raw),
            "normalized matches differ: text={text:?} old={old_raw:?}"
        );
    }

    #[test]
    fn fuzzy_normalize_cow_borrowed_and_owned_values_match_old() {
        for line in [
            "let x = 1;",
            "    let x = 1;  ",
            "\tlet x = 1;",
            "",
            "   ",
            "a b c",
        ] {
            let normalized = normalize_line_for_fuzzy(line);
            assert_eq!(normalized.as_ref(), old_normalize_line_for_fuzzy(line));
            assert!(
                matches!(normalized, Cow::Borrowed(_)),
                "expected borrowed for {line:?}"
            );
        }
        for line in ["let  x = 1;", "let\tx = 1;", "  a \t b  ", "a   b"] {
            let normalized = normalize_line_for_fuzzy(line);
            assert_eq!(normalized.as_ref(), old_normalize_line_for_fuzzy(line));
            assert!(
                matches!(normalized, Cow::Owned(_)),
                "expected owned for {line:?}"
            );
        }
    }

    #[test]
    fn fuzzy_closest_and_matches_differential_cases() {
        // Empty file / file shorter than the window.
        assert_fuzzy_differential("", &["x"]);
        assert_fuzzy_differential("only\n", &["a", "b", "c"]);
        // Exact tie between two identical regions: earliest wins.
        assert_fuzzy_differential(
            "alpha beta\ngamma delta\nmid\nalpha beta\ngamma delta\n",
            &["alpha beta", "gamma missing"],
        );
        // ASCII-lowercase token set: case differs, tokens still overlap.
        assert_fuzzy_differential(
            "FOO Bar_Baz QUX\nother line here\nfoo bar_baz qux\n",
            &["foo bar_baz missing_token"],
        );
        // Unicode alphanumeric tokens; only ASCII letters lowercase.
        assert_fuzzy_differential(
            "caf\u{e9} CAF\u{c9} \u{3b1}\u{3b2}\u{3b3}_2\nplain ascii line\n",
            &["CAF\u{e9} \u{3b1}\u{3b2}\u{3b3}_2 absent"],
        );
        // Empty file lines score +50 via contains(""); empty old lines 0.
        assert_fuzzy_differential("\n\nneedle here\n\n", &["needle", ""]);
        assert_fuzzy_differential("a\nb\nc\n", &["", ""]);
        assert_fuzzy_differential("a\n\nb\n", &["", "b"]);
        // Contains both directions and equal-length unequal lines.
        assert_fuzzy_differential(
            "prefix needle suffix\nneed\nabcd\nwxyz\n",
            &["needle", "needlepoint extra", "abce"],
        );
        // Repeated tokens across lines (sliding refcount removal).
        assert_fuzzy_differential(
            "same same same\nsame other\nother same\nzzz\nsame same\n",
            &["same other", "same missing"],
        );
        // No score at all: display window shrinks to 6 lines.
        assert_fuzzy_differential(
            "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight\n",
            &[
                "qqq www", "eee rrr", "ttt yyy", "uuu iii", "ooo ppp", "aaa sss", "ddd fff",
                "ggg hhh",
            ],
        );
        // CRLF, tabs, and collapsed spacing.
        assert_fuzzy_differential(
            "    let  x\t= 1;\r\n\treturn x;\r\n}\r\n",
            &["let x = 1;", "return y;"],
        );
        // Rarest anchor: common brace lines around one distinctive line,
        // overlapping matches, anchor absent, match at EOF.
        assert_fuzzy_differential("}\n}\nunique_anchor\n}\n}\n", &["}", "unique_anchor", "}"]);
        assert_fuzzy_differential("a\na\na\na\n", &["a", "a"]);
        assert_fuzzy_differential("a\nb\na\nb", &["a", "b"]);
        assert_fuzzy_differential("x\ny\nz\n", &["x", "absent_anchor"]);
        assert_fuzzy_differential("pad\npad\nfirst\nsecond", &["first", "second"]);
        // Old text longer than the 12-line closest window: tokens from
        // lines past the window still count toward overlap.
        let mut text = String::from("filler one\nfiller two\n");
        for k in 0..15 {
            text.push_str(&format!("region token{k} line\n"));
        }
        let old_owned: Vec<String> = (0..15)
            .map(|k| format!("region token{k} changed"))
            .collect();
        let old_refs: Vec<&str> = old_owned.iter().map(String::as_str).collect();
        assert_fuzzy_differential(&text, &old_refs);
        // Snippet truncation past 1200 chars.
        let long_line = "needle ".repeat(300);
        let text = format!("{long_line}\nshort\n");
        assert_fuzzy_differential(&text, &["needle absent"]);
    }

    #[test]
    fn fuzzy_closest_and_matches_differential_randomized() {
        const POOL: &[&str] = &[
            "    let Foo = bar_baz;",
            "\tlet  Foo\t= bar_baz;",
            "}",
            "",
            "    return Foo;",
            "caf\u{e9} CAF\u{c9} \u{3b1}\u{3b2};",
            "x",
            "longer line containing needle token",
            "needle",
            "same same same",
            "if enabled { run_task(); }",
            "    let value_42 = compute_7(input_3);",
            "UNIQUE_ANCHOR_LINE",
            "   ",
        ];
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as usize
        };
        for case in 0..300 {
            let file_len = next() % 40;
            let mut text = String::new();
            for _ in 0..file_len {
                text.push_str(POOL[next() % POOL.len()]);
                text.push_str(if next() % 7 == 0 { "\r\n" } else { "\n" });
            }
            let old_len = 1 + next() % 15;
            let old_raw: Vec<&str> = (0..old_len).map(|_| POOL[next() % POOL.len()]).collect();
            assert_fuzzy_differential(&text, &old_raw);
            let _ = case;
        }
    }

    fn bench_env_usize(name: &str, default: usize) -> usize {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    /// Generated minified-bundle-like text: 10 `;` matches per long line.
    fn bench_text(matches: usize, bytes_per_match: usize) -> String {
        let segment = format!("{};", "a".repeat(bytes_per_match - 1));
        let line = format!("{}\n", segment.repeat(10));
        line.repeat(matches / 10)
    }

    fn bench_ms(samples: &[f64]) -> String {
        samples
            .iter()
            .map(|v| format!("{v:.3}"))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// Release benchmark driven by scripts/10wh/exact-edit-many-matches.py.
    /// Times the verbatim pre-fix algorithm (old) interleaved with the
    /// production helper (new) on identical generated text and asserts the
    /// error strings are byte-identical. Old reps on the large size are
    /// capped by default because one old rep scans ~500 GB of prefixes.
    #[test]
    #[ignore = "release benchmark; run scripts/10wh/exact-edit-many-matches.py"]
    fn exact_edit_many_matches_bench() {
        use std::hint::black_box;
        use std::time::Instant;

        // Typical 50 KB file: few (3) and many (2000) matches. Each
        // sample repeats the call so sub-ms per-call times are stable;
        // reported ms are per call. Old/new interleave rep by rep.
        let typical_reps = bench_env_usize("EXACT_EDIT_BENCH_TYPICAL_REPS", 9);
        let mut few_text = String::with_capacity(50_000);
        for i in 0..500 {
            if matches!(i, 9 | 249 | 489) {
                few_text.push_str("repeat");
                few_text.push_str(&"a".repeat(93));
            } else {
                few_text.push_str(&"a".repeat(99));
            }
            few_text.push('\n');
        }
        for (label, text, needle, matches, iters) in [
            ("typical_few", few_text, "repeat", 3usize, 200usize),
            (
                "typical_many",
                bench_text(2_000, 25),
                ";",
                2_000usize,
                20usize,
            ),
        ] {
            assert_eq!(text.match_indices(needle).count(), matches);
            black_box(new_format_exact_match_error("bench.js", &text, needle).len());
            let mut old_ms = Vec::new();
            let mut new_ms = Vec::new();
            let mut old_out = String::new();
            let mut new_out = String::new();
            for rep in 0..typical_reps {
                let order: [bool; 2] = if rep % 2 == 0 {
                    [true, false]
                } else {
                    [false, true]
                };
                for run_old in order {
                    let start = Instant::now();
                    for _ in 0..iters {
                        if run_old {
                            old_out = old_format_exact_match_error("bench.js", &text, needle);
                        } else {
                            new_out = new_format_exact_match_error("bench.js", &text, needle);
                        }
                    }
                    let per_call = start.elapsed().as_secs_f64() * 1000.0 / iters as f64;
                    if run_old {
                        old_ms.push(per_call);
                    } else {
                        new_ms.push(per_call);
                    }
                }
            }
            black_box((old_out.len(), new_out.len()));
            assert_eq!(old_out, new_out, "error strings must be byte-identical");
            println!(
                "BENCH_JSON {{\"label\":\"{label}\",\"bytes\":{},\"matches\":{matches},\"iters\":{iters},\"error_len\":{},\"identical\":true,\"old_reps\":{},\"new_reps\":{},\"old_ms\":[{}],\"new_ms\":[{}]}}",
                text.len(), new_out.len(), old_ms.len(), new_ms.len(),
                bench_ms(&old_ms), bench_ms(&new_ms)
            );
        }
        if std::env::var_os("EXACT_EDIT_BENCH_SKIP_EXTREME").is_some() {
            return;
        }
        let old_reps_small = bench_env_usize("EXACT_EDIT_BENCH_OLD_REPS_SMALL", 7);
        let old_reps_large = bench_env_usize("EXACT_EDIT_BENCH_OLD_REPS_LARGE", 1);
        let new_reps = bench_env_usize("EXACT_EDIT_BENCH_NEW_REPS", 9);
        for (label, matches, bytes_per_match, old_reps) in [
            ("small", 20_000usize, 50usize, old_reps_small),
            ("large", 200_000usize, 25usize, old_reps_large),
        ] {
            let text = bench_text(matches, bytes_per_match);
            black_box(new_format_exact_match_error("bench.js", &text, ";").len());
            let mut old_ms = Vec::new();
            let mut new_ms = Vec::new();
            let mut old_out = String::new();
            let mut new_out = String::new();
            for rep in 0..old_reps.max(new_reps) {
                let order: [bool; 2] = if rep % 2 == 0 {
                    [true, false]
                } else {
                    [false, true]
                };
                for run_old in order {
                    if run_old && rep < old_reps {
                        let start = Instant::now();
                        old_out = old_format_exact_match_error("bench.js", &text, ";");
                        old_ms.push(start.elapsed().as_secs_f64() * 1000.0);
                        black_box(old_out.len());
                    }
                    if !run_old && rep < new_reps {
                        let start = Instant::now();
                        new_out = new_format_exact_match_error("bench.js", &text, ";");
                        new_ms.push(start.elapsed().as_secs_f64() * 1000.0);
                        black_box(new_out.len());
                    }
                }
            }
            assert_eq!(old_out, new_out, "error strings must be byte-identical");
            println!(
                "BENCH_JSON {{\"label\":\"{label}\",\"bytes\":{},\"matches\":{matches},\"error_len\":{},\"identical\":true,\"old_reps\":{},\"new_reps\":{},\"old_ms\":[{}],\"new_ms\":[{}]}}",
                text.len(),
                new_out.len(),
                old_ms.len(),
                new_ms.len(),
                bench_ms(&old_ms),
                bench_ms(&new_ms)
            );
        }

        // Normal unique-match edit segment (code path unchanged by this
        // fix): collect positions, count prefix newlines once, replacen.
        // The needle sits at the end of a ~5 MB text, the worst case for
        // the prefix count.
        let mut text = bench_text(200_000, 25);
        text.push_str("UNIQUE_NEEDLE");
        let unique_reps = bench_env_usize("EXACT_EDIT_BENCH_UNIQUE_REPS", 9);
        let mut unique_ms = Vec::new();
        for _ in 0..unique_reps {
            let start = Instant::now();
            let positions: Vec<usize> = text
                .match_indices("UNIQUE_NEEDLE")
                .map(|(idx, _)| idx)
                .collect();
            assert_eq!(positions.len(), 1);
            let line_no = text[..positions[0]].matches('\n').count() + 1;
            let updated = text.replacen("UNIQUE_NEEDLE", "REPLACED", 1);
            unique_ms.push(start.elapsed().as_secs_f64() * 1000.0);
            black_box((line_no, updated.len()));
        }
        println!(
            "BENCH_JSON {{\"label\":\"unique\",\"bytes\":{},\"matches\":1,\"identical\":true,\"old_reps\":0,\"new_reps\":{},\"old_ms\":[],\"new_ms\":[{}]}}",
            text.len(),
            unique_ms.len(),
            bench_ms(&unique_ms)
        );
    }
}
