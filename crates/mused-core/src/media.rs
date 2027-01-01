//! Client-neutral streaming parser, widget/choice filter, and chunked file transfers.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use base64::Engine as _;
use chrono::Utc;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use url::Url;
use uuid::Uuid;

use crate::config::{
    atomic_write_json, env_float, file_lock, read_json_file, resolve_paths, EnvMap,
};
use crate::error::MusedError;
use crate::gateway::Gateway;

pub const DEFAULT_MAX_AUTO_BYTES: u64 = 50 * 1024 * 1024;
pub const DEFAULT_UPLOAD_CHUNK_BYTES: usize = 48 * 1024;
pub const STREAM_CAPABILITIES: &[&str] = &["chat_cancel", "delta_stream"];

pub const NO_WIDGET_INSTRUCTIONS: &str = "\
[Plain-text choices]\n\
This client cannot render Muse app widgets. Do NOT call `muse.create_options` \
or embed `[[hatch_widget:...]]` tokens in this session. When you want to offer \
choices or a follow-up action, present them as a numbered plain-text list at \
the end of your reply (e.g. `1. ...` / `2. ...`) and let the user reply with \
a number or the choice text.";

const WIDGET_PREFIX: &str = "[[hatch_widget:";
const FALLBACK_CHOICE_PROMPT: &str = "Reply with your choice in plain text.";

fn widget_id_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"widget-[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
        )
        .unwrap()
    })
}

fn hatch_widget_line_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?m)^[ \t]*\[\[hatch_widget:(widget-[0-9a-fA-F-]{36})\]\][ \t]*(\r?\n|$)")
            .unwrap()
    })
}

fn partial_widget_suffix_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^(?:w(?:i(?:d(?:g(?:e(?:t(?:-[0-9a-fA-F-]*)?)?)?)?)?)?)?(?:\]\]?)?$").unwrap()
    })
}

fn safe_name_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[^A-Za-z0-9._-]+").unwrap())
}

fn windows_drive_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Za-z]:").unwrap())
}

fn non_ws_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\S+").unwrap())
}

fn sandbox_link_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"\[([^\]\n]*)\]\(\s*(?:<(sandbox://[^>\n]+)>|(sandbox://[^)\n]+))\s*\)")
            .unwrap()
    })
}

/// Normalize a Muse VM remote path while rejecting traversal, backslashes, NUL bytes,
/// bare absolute POSIX paths, and Windows drive-letter paths.
pub fn normalize_remote_path(raw: &str) -> Result<String, MusedError> {
    let mut s = raw.trim().to_string();
    if s.is_empty() || s.contains('\0') || s.contains('\\') {
        return Err(MusedError::Validation(format!(
            "invalid remote path: {raw:?}"
        )));
    }

    if let Some(rest) = s.strip_prefix("sandbox://") {
        s = rest.to_string();
    } else if s.starts_with("http://") || s.starts_with("https://") {
        let parsed = Url::parse(&s)
            .map_err(|_| MusedError::Validation(format!("invalid remote URL: {raw:?}")))?;
        let decoded = urlencoding_decode(parsed.path());
        let marker = "/media/raw/";
        let Some(idx) = decoded.find(marker) else {
            return Err(MusedError::Validation(format!(
                "URL does not contain /media/raw/: {raw:?}"
            )));
        };
        s = decoded[idx + marker.len()..].to_string();
    } else if let Some(rest) = s.strip_prefix("/media/raw/") {
        s = urlencoding_decode(rest);
    }

    if s.is_empty()
        || s.contains('\0')
        || s.contains('\\')
        || s.starts_with('/')
        || windows_drive_re().is_match(&s)
    {
        return Err(MusedError::Validation(format!(
            "invalid remote path: {raw:?}"
        )));
    }

    let parts: Vec<&str> = s
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
    if parts.is_empty() || parts.contains(&"..") {
        return Err(MusedError::Validation(format!(
            "invalid remote path: {raw:?}"
        )));
    }
    Ok(parts.join("/"))
}

fn urlencoding_decode(input: &str) -> String {
    let mut out = Vec::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(val) =
                u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16)
            {
                out.push(val);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

pub fn safe_filename(name: &str, fallback: &str) -> String {
    let normalized = name.replace('\\', "/");
    let base = normalized.rsplit('/').next().unwrap_or("").trim();
    let cleaned = safe_name_re().replace_all(base, "_");
    let trimmed = cleaned.trim_matches(['.', '_']);
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.chars().take(160).collect()
    }
}

pub fn guess_mime_type(path_or_name: &str) -> &'static str {
    let ext = Path::new(path_or_name)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase());
    match ext.as_deref() {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("avif") => "image/avif",
        Some("heic") => "image/heic",
        Some("heif") => "image/heif",
        Some("svg") => "image/svg+xml",
        Some("md" | "markdown") => "text/markdown",
        Some("txt") => "text/plain",
        Some("html" | "htm") => "text/html",
        Some("css") => "text/css",
        Some("js" | "jsx" | "mjs" | "cjs") => "text/javascript",
        Some("ts" | "tsx") => "text/typescript",
        Some("yaml" | "yml") => "text/yaml",
        Some("toml") => "application/toml",
        Some("json") => "application/json",
        Some("jsonl") => "application/x-ndjson",
        Some("csv") => "text/csv",
        Some("tsv") => "text/tab-separated-values",
        Some("pdf") => "application/pdf",
        Some("zip") => "application/zip",
        Some("gz") => "application/gzip",
        Some("tar") => "application/x-tar",
        Some("docx") => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        Some("xlsx") => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        Some("pptx") => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        Some("mp4") => "video/mp4",
        Some("webm") => "video/webm",
        Some("mp3") => "audio/mpeg",
        Some("wav") => "audio/wav",
        Some("ogg") => "audio/ogg",
        Some("m4a") => "audio/mp4",
        _ => "application/octet-stream",
    }
}

fn has_commentary_markers(obj: &serde_json::Map<String, Value>) -> bool {
    let is_commentary_str = |key: &str| {
        obj.get(key)
            .and_then(|v| v.as_str())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("commentary"))
    };
    is_commentary_str("message_kind")
        || obj.get("public_commentary").and_then(|v| v.as_bool()) == Some(true)
        || is_commentary_str("recipient")
        || is_commentary_str("channel")
}

pub fn is_commentary_payload(payload: &Value) -> bool {
    let candidates = [
        payload.as_object(),
        payload.get("metadata").and_then(|v| v.as_object()),
        payload
            .get("message")
            .and_then(|m| m.get("metadata"))
            .and_then(|v| v.as_object()),
    ];
    candidates.into_iter().flatten().any(has_commentary_markers)
}

pub fn is_main_stream_surface(payload: &Value) -> bool {
    let Some(obj) = payload.as_object() else {
        return false;
    };
    let lane = obj.get("stream_lane").and_then(|v| v.as_str());
    let surf = obj.get("transcript_surface").and_then(|v| v.as_str());
    if lane == Some("subagent") || surf == Some("subagent") {
        return false;
    }
    if let Some(l) = lane {
        if l != "main" {
            return false;
        }
    }
    if let Some(s) = surf {
        if s != "main" && s != "main_chat" {
            return false;
        }
    }
    true
}

pub fn event_session_id(ev: &Value) -> Option<String> {
    let obj = ev.as_object()?;
    let ev_name = obj
        .get("event_name")
        .or_else(|| obj.get("event"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let body = obj
        .get("payload")
        .and_then(|v| v.as_object())
        .unwrap_or(obj);
    fn non_empty(v: Option<&Value>) -> Option<&str> {
        v.and_then(|x| x.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }
    let top_sid = non_empty(obj.get("session_id"))
        .or_else(|| non_empty(obj.get("chat_id")))
        .or_else(|| non_empty(obj.get("thread_id")));

    if ev_name == "sessions.updated" {
        return body
            .get("session")
            .and_then(|v| v.as_object())
            .and_then(|s| non_empty(s.get("session_id")).or_else(|| non_empty(s.get("chat_id"))))
            .or_else(|| non_empty(body.get("session_id")))
            .or_else(|| non_empty(body.get("chat_id")))
            .or(top_sid)
            .map(str::to_string);
    }

    non_empty(body.get("session_id"))
        .or_else(|| non_empty(body.get("chat_id")))
        .or_else(|| non_empty(body.get("thread_id")))
        .or_else(|| {
            body.get("chat_context")
                .and_then(|v| v.as_object())
                .and_then(|c| {
                    non_empty(c.get("chat_id")).or_else(|| non_empty(c.get("session_id")))
                })
        })
        .or_else(|| {
            body.get("task_context")
                .and_then(|v| v.as_object())
                .and_then(|c| {
                    non_empty(c.get("chat_id")).or_else(|| non_empty(c.get("session_id")))
                })
        })
        .or_else(|| {
            body.get("data").and_then(|v| v.as_object()).and_then(|d| {
                non_empty(d.get("session_id"))
                    .or_else(|| non_empty(d.get("chat_id")))
                    .or_else(|| non_empty(d.get("thread_id")))
            })
        })
        .or_else(|| {
            body.get("session")
                .and_then(|v| v.as_object())
                .and_then(|s| {
                    non_empty(s.get("session_id")).or_else(|| non_empty(s.get("chat_id")))
                })
        })
        .or(top_sid)
        .map(str::to_string)
}

pub fn extract_transcript_text(payload: &Value) -> String {
    if let Some(msgs) = payload
        .get("transcript")
        .and_then(|t| t.get("messages"))
        .and_then(|m| m.as_array())
    {
        let mut parts = Vec::new();
        for msg in msgs {
            let role = msg.get("role").and_then(|v| v.as_str());
            if role.is_some() && role != Some("assistant") {
                continue;
            }
            if let Some(content) = msg.get("content") {
                if let Some(s) = content.as_str() {
                    if !s.is_empty() {
                        parts.push(s.to_string());
                    }
                } else if let Some(arr) = content.as_array() {
                    for blk in arr {
                        if blk.get("type").and_then(|v| v.as_str()) == Some("text") {
                            if let Some(t) = blk.get("text").and_then(|v| v.as_str()) {
                                parts.push(t.to_string());
                            }
                        }
                    }
                }
            }
        }
        if !parts.is_empty() {
            return parts.join("");
        }
    }
    payload
        .get("display_text")
        .or_else(|| payload.get("content"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string()
}

/// Option extracted from a Muse widget / choices payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChoiceOption {
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
}

fn choice_label(item: &Value) -> Option<String> {
    let raw = if let Some(s) = item.as_str() {
        s.trim()
    } else {
        let obj = item.as_object()?;
        ["label", "text", "title", "name", "value"]
            .iter()
            .find_map(|k| {
                obj.get(*k)
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })?
    };
    if raw.is_empty() {
        None
    } else {
        Some(raw.chars().take(300).collect())
    }
}

fn labels_from(val: Option<&Value>) -> Vec<String> {
    let Some(arr) = val.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    let mut labels = Vec::new();
    for item in arr {
        if let Some(l) = choice_label(item) {
            if !labels.contains(&l) {
                labels.push(l);
            }
            if labels.len() >= 20 {
                break;
            }
        }
    }
    labels
}

/// Recover `{widget_id: [choice labels]}` from a Muse event payload.
pub fn extract_widget_choices(payload: &Value) -> HashMap<String, Vec<String>> {
    let mut found: HashMap<String, Vec<String>> = HashMap::new();
    fn walk(node: &Value, depth: usize, found: &mut HashMap<String, Vec<String>>) {
        if depth > 8 {
            return;
        }
        match node {
            Value::String(s) => {
                let trimmed = s.trim();
                if (trimmed.starts_with('{') || trimmed.starts_with('[')) && trimmed.len() <= 65536
                {
                    if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                        walk(&parsed, depth + 1, found);
                    }
                }
            }
            Value::Array(arr) => {
                for item in arr {
                    walk(item, depth + 1, found);
                }
            }
            Value::Object(map) => {
                let mut labels = labels_from(map.get("options"));
                if labels.is_empty() {
                    labels = labels_from(map.get("choices"));
                }
                if !labels.is_empty() {
                    let widget_id =
                        ["widget_id", "id", "embed_token", "token"]
                            .iter()
                            .find_map(|k| {
                                map.get(*k)
                                    .and_then(|v| v.as_str())
                                    .and_then(|s| widget_id_re().find(s))
                                    .map(|m| m.as_str().to_string())
                            });
                    let kind = map
                        .get("type")
                        .or_else(|| map.get("kind"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    if let Some(wid) = widget_id {
                        found.entry(wid).or_insert(labels);
                    } else if kind.contains("option") || kind.contains("choice") {
                        found.entry(String::new()).or_insert(labels);
                    }
                }
                for v in map.values() {
                    walk(v, depth + 1, found);
                }
            }
            _ => {}
        }
    }
    walk(payload, 0, &mut found);
    found
}

/// Cheap necessary-condition gate for [`extract_widget_choices`]: returns
/// `false` only when the deep walk is guaranteed to find nothing, so the
/// streaming loop can skip it on ordinary text deltas. Choices can only
/// come from an object carrying an `options`/`choices` key, or from a
/// JSON-looking string the extractor would parse and walk; both are
/// detected here without allocating, regexing, or parsing. False
/// positives are fine (the extractor still runs); false negatives are not.
pub fn widget_choices_maybe_present(payload: &Value) -> bool {
    fn walk(node: &Value, depth: usize) -> bool {
        if depth > 8 {
            return false;
        }
        match node {
            Value::String(s) => {
                let trimmed = s.trim();
                (trimmed.starts_with('{') || trimmed.starts_with('[')) && trimmed.len() <= 65536
            }
            Value::Array(arr) => arr.iter().any(|item| walk(item, depth + 1)),
            Value::Object(map) => {
                map.contains_key("options")
                    || map.contains_key("choices")
                    || map.values().any(|v| walk(v, depth + 1))
            }
            _ => false,
        }
    }
    walk(payload, 0)
}

pub fn render_plain_text_choices(labels: &[String]) -> String {
    let mut lines = vec!["**Choices:**".to_string()];
    for (idx, label) in labels.iter().enumerate() {
        lines.push(format!("{}. {label}", idx + 1));
    }
    lines.push(String::new());
    lines.push("Reply with a number or the choice text.".to_string());
    lines.join("\n")
}

fn lookup_widget_labels(choices: &HashMap<String, Vec<String>>, widget_id: &str) -> Vec<String> {
    choices
        .get(widget_id)
        .or_else(|| choices.get(""))
        .map(|v| v.iter().filter(|s| !s.trim().is_empty()).cloned().collect())
        .unwrap_or_default()
}

pub fn replace_widget_tokens(
    text: &str,
    choices: &HashMap<String, Vec<String>>,
    strip_when_native: bool,
) -> String {
    if text.is_empty() || !text.contains(WIDGET_PREFIX) {
        return text.to_string();
    }
    hatch_widget_line_re()
        .replace_all(text, |caps: &regex::Captures<'_>| {
            let wid = &caps[1];
            let trailing = &caps[2];
            let labels = lookup_widget_labels(choices, wid);
            if !labels.is_empty() {
                if strip_when_native {
                    return String::new();
                }
                return format!("{}{trailing}", render_plain_text_choices(&labels));
            }
            format!("{FALLBACK_CHOICE_PROMPT}{trailing}")
        })
        .into_owned()
}

/// Incremental streaming filter for own-line `[[hatch_widget:...]]` tokens.
#[derive(Debug, Default)]
pub struct PlainTextChoiceStreamFilter {
    pub choices: HashMap<String, Vec<String>>,
    pub strip_when_native: bool,
    emitted: Vec<ChoiceOption>,
    held: String,
    pending_widget_ids: Vec<String>,
}

impl PlainTextChoiceStreamFilter {
    pub fn new(strip_when_native: bool) -> Self {
        Self {
            choices: HashMap::new(),
            strip_when_native,
            emitted: Vec::new(),
            held: String::new(),
            pending_widget_ids: Vec::new(),
        }
    }

    pub fn with_choices(choices: HashMap<String, Vec<String>>, strip_when_native: bool) -> Self {
        Self {
            choices,
            strip_when_native,
            emitted: Vec::new(),
            held: String::new(),
            pending_widget_ids: Vec::new(),
        }
    }

    pub fn add_choices(&mut self, more: HashMap<String, Vec<String>>) {
        for (k, v) in more {
            self.choices.insert(k, v);
        }
    }

    pub fn emitted_choices(&self) -> &[ChoiceOption] {
        &self.emitted
    }

    fn record_emitted(&mut self, labels: &[String]) {
        for label in labels {
            if !label.is_empty() && !self.emitted.iter().any(|c| c.label == *label) {
                self.emitted.push(ChoiceOption {
                    label: label.clone(),
                    value: None,
                });
            }
        }
    }

    fn is_partial_token_line(line: &str) -> bool {
        if line.is_empty() {
            return false;
        }
        let stripped = line.trim_start_matches([' ', '\t']);
        if stripped.is_empty() {
            return false;
        }
        if WIDGET_PREFIX.starts_with(stripped) {
            return true;
        }
        if let Some(rest) = stripped.strip_prefix(WIDGET_PREFIX) {
            let trimmed_rest = rest.trim_end_matches([' ', '\t', '\r']);
            let check = if trimmed_rest.ends_with("]]") {
                trimmed_rest
            } else {
                rest
            };
            return partial_widget_suffix_re().is_match(check);
        }
        false
    }

    fn replace_in_text(&mut self, text: &str, allow_defer: bool) -> String {
        if !text.contains(WIDGET_PREFIX) {
            return text.to_string();
        }
        let mut deferred = Vec::new();
        let mut to_record = Vec::new();
        let out = hatch_widget_line_re()
            .replace_all(text, |caps: &regex::Captures<'_>| {
                let wid = &caps[1];
                let trailing = &caps[2];
                let labels = lookup_widget_labels(&self.choices, wid);
                if !labels.is_empty() {
                    if self.strip_when_native {
                        to_record.extend(labels);
                        return String::new();
                    }
                    return format!("{}{trailing}", render_plain_text_choices(&labels));
                }
                if allow_defer {
                    deferred.push(wid.to_string());
                    return String::new();
                }
                format!("{FALLBACK_CHOICE_PROMPT}{trailing}")
            })
            .into_owned();

        self.pending_widget_ids.extend(deferred);
        self.record_emitted(&to_record);
        out
    }

    pub fn push(&mut self, chunk: &str) -> String {
        if chunk.is_empty() {
            return String::new();
        }
        let mut buf = std::mem::take(&mut self.held);
        buf.push_str(chunk);

        let tail = match buf.rfind('\n') {
            Some(nl) => &buf[nl + 1..],
            None => buf.as_str(),
        };
        if !tail.is_empty() && Self::is_partial_token_line(tail) {
            let tail_len = tail.len();
            self.held = buf.split_off(buf.len() - tail_len);
        }
        self.replace_in_text(&buf, true)
    }

    pub fn flush(&mut self) -> String {
        let mut out = String::new();
        if !self.held.is_empty() {
            let held = std::mem::take(&mut self.held);
            out.push_str(&self.replace_in_text(&held, false));
        }

        let pending = std::mem::take(&mut self.pending_widget_ids);
        for wid in pending {
            let labels = lookup_widget_labels(&self.choices, &wid);
            if !labels.is_empty() && self.strip_when_native {
                self.record_emitted(&labels);
                continue;
            }
            let rendered = if !labels.is_empty() {
                render_plain_text_choices(&labels)
            } else {
                FALLBACK_CHOICE_PROMPT.to_string()
            };
            if !out.is_empty() && !out.ends_with('\n') {
                out.push_str("\n\n");
            }
            out.push_str(&rendered);
        }
        out
    }
}

/// Linear-time overlap deduplication for Muse `delta.text_append` + `message.assistant` reconciliation.
pub fn compute_safe_remainder(streamed: &str, final_text: &str) -> String {
    if final_text.is_empty() {
        return String::new();
    }
    if streamed.is_empty() {
        return final_text.to_string();
    }
    if let Some(rem) = final_text.strip_prefix(streamed) {
        return rem.to_string();
    }
    let stripped_right = streamed.trim_end();
    if !stripped_right.is_empty() {
        if let Some(rem) = final_text.strip_prefix(stripped_right) {
            return rem.to_string();
        }
    }

    let s_norm = streamed.trim();
    let f_norm = final_text.trim();
    if s_norm.is_empty() {
        return final_text.to_string();
    }
    if s_norm == f_norm || s_norm.ends_with(f_norm) {
        return String::new();
    }
    if let Some(rem) = f_norm.strip_prefix(s_norm) {
        return rem.to_string();
    }

    let s_words: Vec<&str> = s_norm.split_whitespace().collect();
    let f_matches: Vec<regex::Match<'_>> = non_ws_re().find_iter(f_norm).collect();
    if !s_words.is_empty()
        && f_matches.len() >= s_words.len()
        && s_words[..s_words.len() - 1]
            .iter()
            .enumerate()
            .all(|(i, w)| f_matches[i].as_str() == *w)
    {
        let last_match = f_matches[s_words.len() - 1];
        let last_word = s_words[s_words.len() - 1];
        if last_match.as_str() == last_word {
            return f_norm[last_match.end()..].to_string();
        }
        if last_match.as_str().starts_with(last_word) {
            return f_norm[last_match.start() + last_word.len()..].to_string();
        }
    }

    if s_norm.chars().count() >= 12 {
        let chars: Vec<char> = s_norm.chars().collect();
        let mut tried = HashSet::new();
        for target_len in [40usize, 24, 16, 12] {
            let anchor_len = target_len.min(chars.len());
            if anchor_len < 12 || !tried.insert(anchor_len) {
                continue;
            }
            let anchor: String = chars[chars.len() - anchor_len..].iter().collect();
            if let Some(idx) = f_norm.rfind(&anchor) {
                return f_norm[idx + anchor.len()..].to_string();
            }
        }
        let head_len = 40.min(chars.len());
        let head_anchor: String = chars[..head_len].iter().collect();
        if f_norm.starts_with(&head_anchor) {
            return String::new();
        }
    }

    format!("\n\n{final_text}")
}

/// Stateful stream text deduplicator wrapping [`compute_safe_remainder`].
#[derive(Debug, Default)]
pub struct StreamTextDeduper {
    streamed: String,
}

impl StreamTextDeduper {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_delta(&mut self, chunk: &str) {
        self.streamed.push_str(chunk);
    }

    pub fn reconcile_final(&mut self, final_text: &str) -> String {
        let rem = compute_safe_remainder(&self.streamed, final_text);
        if !rem.is_empty() {
            self.streamed.push_str(&rem);
        }
        rem
    }

    pub fn streamed_text(&self) -> &str {
        &self.streamed
    }
}

/// High-level parsed Muse chat stream event.
#[derive(Debug, Clone, PartialEq)]
pub enum ParsedChatEvent {
    MessageStart,
    TextAppend(String),
    AssistantMessage(String),
    Commentary(String),
    ToolCallStarted {
        id: String,
        name: String,
        input: Value,
    },
    ToolCallCompleted {
        id: String,
        name: String,
        output: Value,
        is_error: bool,
    },
    TaskStatus {
        status: String,
        detail: Option<String>,
    },
    FileOutput {
        path: String,
        mime_type: String,
    },
    Other(Value),
}

pub fn parse_chat_event(event: &Value) -> ParsedChatEvent {
    let ev_name = event
        .get("event_name")
        .or_else(|| event.get("event"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let payload = event.get("payload").unwrap_or(event);

    match ev_name {
        "delta.message_start" => ParsedChatEvent::MessageStart,
        "delta.text_append" => {
            let text = payload
                .get("delta")
                .or_else(|| payload.get("text"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if is_commentary_payload(payload) {
                ParsedChatEvent::Commentary(text)
            } else {
                ParsedChatEvent::TextAppend(text)
            }
        }
        "delta.message_done" => {
            let text = extract_transcript_text(payload);
            if is_commentary_payload(payload) {
                ParsedChatEvent::Commentary(text)
            } else {
                ParsedChatEvent::AssistantMessage(text)
            }
        }
        "message.assistant" => {
            let text = payload
                .get("display_text")
                .or_else(|| payload.get("content"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if is_commentary_payload(payload) {
                ParsedChatEvent::Commentary(text)
            } else {
                ParsedChatEvent::AssistantMessage(text)
            }
        }
        "delta.tool_call_started" | "tool_call.started" => ParsedChatEvent::ToolCallStarted {
            id: payload
                .get("tool_call_id")
                .or_else(|| payload.get("id"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            name: payload
                .get("tool_name")
                .or_else(|| payload.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            input: payload
                .get("input")
                .or_else(|| payload.get("arguments"))
                .cloned()
                .unwrap_or(Value::Null),
        },
        "delta.tool_call_completed" | "tool_call.completed" => ParsedChatEvent::ToolCallCompleted {
            id: payload
                .get("tool_call_id")
                .or_else(|| payload.get("id"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            name: payload
                .get("tool_name")
                .or_else(|| payload.get("name"))
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            output: payload
                .get("output")
                .or_else(|| payload.get("result"))
                .cloned()
                .unwrap_or(Value::Null),
            is_error: payload
                .get("is_error")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
        },
        "delta.task_status" | "task.status" => ParsedChatEvent::TaskStatus {
            status: payload
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            detail: payload
                .get("detail")
                .or_else(|| payload.get("message"))
                .and_then(|v| v.as_str())
                .map(str::to_string),
        },
        "delta.presentation" => {
            let resources = parse_resources(event);
            if let Some(first) = resources.first() {
                if let Some(path) = first.get("remote_path").and_then(|v| v.as_str()) {
                    return ParsedChatEvent::FileOutput {
                        path: path.to_string(),
                        mime_type: first
                            .get("mime_type")
                            .and_then(|v| v.as_str())
                            .unwrap_or("application/octet-stream")
                            .to_string(),
                    };
                }
            }
            ParsedChatEvent::Other(event.clone())
        }
        _ => ParsedChatEvent::Other(event.clone()),
    }
}

/// Extract ordered events from a `chat.history` payload (`chat_events`, `events`, `messages`, `items`)
/// filtered strictly by `seq > after_seq`, returning `(filtered_events, max_seq)`.
pub fn extract_history_events(
    history_payload: &Value,
    after_seq: Option<i64>,
) -> (Vec<Value>, i64) {
    let raw_list: Vec<Value> = if let Some(arr) = history_payload.as_array() {
        arr.clone()
    } else if let Some(obj) = history_payload.as_object() {
        ["chat_events", "events", "messages", "items"]
            .iter()
            .find_map(|k| obj.get(*k).and_then(|v| v.as_array()).cloned())
            .unwrap_or_default()
    } else {
        Vec::new()
    };

    let mut max_seq = after_seq.unwrap_or(0);
    let mut events: Vec<Value> = raw_list
        .into_iter()
        .filter(|ev| ev.is_object())
        .filter(|ev| {
            let seq = ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0);
            if seq > max_seq {
                max_seq = seq;
            }
            match after_seq {
                Some(min_seq) => seq > min_seq,
                None => true,
            }
        })
        .collect();

    events.sort_by_key(|ev| ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0));
    (events, max_seq)
}

fn is_terminal_reply_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "completed"
            | "complete"
            | "done"
            | "failed"
            | "error"
            | "cancelled"
            | "canceled"
            | "interrupted"
    )
}

fn is_non_commentary_assistant(ev: &Value, baseline: i64) -> bool {
    if ev.get("event_name").and_then(|v| v.as_str()) != Some("message.assistant") {
        return false;
    }
    if ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0) <= baseline {
        return false;
    }
    let p = ev.get("payload").unwrap_or(&Value::Null);
    if is_commentary_payload(p) {
        return false;
    }
    if p.get("metadata")
        .and_then(|m| m.get("proactive"))
        .and_then(|v| v.as_bool())
        == Some(true)
    {
        return false;
    }
    let reply_to = ev
        .get("reply_to_message_id")
        .or_else(|| p.get("reply_to_message_id"));
    let is_thread = p
        .get("is_thread")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    !(reply_to.is_some_and(|v| !v.is_null()) && !is_thread)
}

pub fn is_streaming_reply(ev: &Value, baseline: i64) -> bool {
    if !is_non_commentary_assistant(ev, baseline) {
        return false;
    }
    let p = ev.get("payload").unwrap_or(&Value::Null);
    let streaming = p
        .get("metadata")
        .and_then(|m| m.get("streaming"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
        || p.get("streaming")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        || ev
            .get("streaming")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
    if streaming {
        return true;
    }
    if let Some(status) = p.get("status").and_then(|v| v.as_str()) {
        if !status.trim().is_empty() && !is_terminal_reply_status(status) {
            return true;
        }
    }
    false
}

pub fn is_reply(ev: &Value, baseline: i64) -> bool {
    if !is_non_commentary_assistant(ev, baseline) || is_streaming_reply(ev, baseline) {
        return false;
    }
    let p = ev.get("payload").unwrap_or(&Value::Null);
    let has_text = p
        .get("display_text")
        .or_else(|| p.get("content"))
        .and_then(|v| v.as_str())
        .is_some_and(|s| !s.is_empty());
    if !has_text {
        return false;
    }
    if let Some(ready) = p.get("display_text_ready").and_then(|v| v.as_bool()) {
        if !ready {
            return false;
        }
    }
    true
}

pub fn event_text(ev: &Value) -> String {
    let p = ev.get("payload").unwrap_or(&Value::Null);
    p.get("display_text")
        .or_else(|| p.get("content"))
        .or_else(|| ev.get("display_text"))
        .or_else(|| ev.get("text"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string()
}

pub fn latest_streaming_reply(events: &[Value], baseline: i64) -> Option<(i64, String)> {
    let mut ordered: Vec<&Value> = events.iter().filter(|e| e.is_object()).collect();
    ordered.sort_by_key(|e| e.get("seq").and_then(|v| v.as_i64()).unwrap_or(0));

    let mut parts = Vec::new();
    let mut streaming_seq = None;
    let mut seen_assistant = false;

    for ev in ordered {
        let seq = ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0);
        if seq <= baseline {
            continue;
        }
        if ev.get("event_name").and_then(|v| v.as_str()) == Some("message.user") && seen_assistant {
            break;
        }
        if is_non_commentary_assistant(ev, baseline) {
            seen_assistant = true;
        }
        if is_streaming_reply(ev, baseline) {
            streaming_seq = Some(seq);
            let txt = event_text(ev).trim_start().to_string();
            if !txt.is_empty() {
                parts.push(txt);
            }
        } else if is_reply(ev, baseline) {
            let txt = event_text(ev).trim().to_string();
            if !txt.is_empty() {
                parts.push(txt);
            }
        }
    }
    streaming_seq.map(|s| (s, parts.join("\n\n")))
}

pub fn latest_commentary_after(events: &[Value], since_seq: i64) -> Option<(i64, String)> {
    let mut best_seq = since_seq;
    let mut best_text = None;
    for ev in events {
        if ev.get("event_name").and_then(|v| v.as_str()) != Some("message.assistant") {
            continue;
        }
        let seq = ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0);
        if seq <= best_seq {
            continue;
        }
        let p = ev.get("payload").unwrap_or(&Value::Null);
        if !is_commentary_payload(p) {
            continue;
        }
        let txt = event_text(ev).trim().to_string();
        if !txt.is_empty() {
            best_seq = seq;
            best_text = Some(txt);
        }
    }
    best_text.map(|t| (best_seq, t))
}

fn is_internal_browser_thumbnail_path(remote_path: &str) -> bool {
    remote_path.starts_with("workspace/.hatch-browser/")
        || remote_path.starts_with(".hatch-browser/")
        || remote_path.contains("/.hatch-browser/")
}

/// `payload.data` keys that carry files in a `delta.presentation`, with the kind to assume
/// when an entry does not name its own. Each may hold one object or a list of them.
const PRESENTATION_MEDIA_KEYS: &[(&str, &str)] = &[
    ("images", "image"),
    ("videos", "video"),
    ("audios", "audio"),
    ("files", "file"),
    ("image", "image"),
    ("video", "video"),
    ("audio", "audio"),
    ("file", "file"),
];

/// Cheap necessary-condition gate for [`parse_resources`]: returns `false`
/// only when parsing is guaranteed to yield no resources, so the streaming
/// loop can skip it (and the merge) on ordinary text deltas. Resources can
/// only come from a `resources` array of objects (top level or payload),
/// a `payload.data` media key, a presentation `fallback_text` sandbox
/// link, or an `image`-kind payload with `image_path`; a `browser_task`
/// kind parses to nothing. False positives are fine; false negatives are not.
pub fn resources_maybe_present(event: &Value) -> bool {
    if let Some(arr) = event.as_array() {
        return !arr.is_empty();
    }
    let Some(obj) = event.as_object() else {
        return false;
    };
    let payload = obj.get("payload").and_then(|v| v.as_object());
    let payload_kind = payload
        .and_then(|p| p.get("kind"))
        .or_else(|| obj.get("kind"))
        .and_then(|v| v.as_str())
        .map(str::trim);
    if payload_kind.is_some_and(|k| k.eq_ignore_ascii_case("browser_task")) {
        return false;
    }
    fn has_resource_objects(value: Option<&Value>) -> bool {
        value
            .and_then(|v| v.as_array())
            .is_some_and(|arr| arr.iter().any(|item| item.is_object()))
    }
    if has_resource_objects(obj.get("resources")) {
        return true;
    }
    let Some(p) = payload else {
        return false;
    };
    if has_resource_objects(p.get("resources")) {
        return true;
    }
    if let Some(data) = p.get("data").and_then(|v| v.as_object()) {
        for (key, _default_kind) in PRESENTATION_MEDIA_KEYS {
            match data.get(*key) {
                Some(Value::Array(arr)) if arr.iter().any(|item| item.is_object()) => {
                    return true;
                }
                Some(Value::Object(_)) => return true,
                _ => {}
            }
        }
    }
    if obj.get("event_name").and_then(|v| v.as_str()) == Some("delta.presentation") {
        let fallback = p
            .get("fallback_text")
            .or_else(|| p.get("data").and_then(|d| d.get("fallback_text")))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if fallback.contains("sandbox://") {
            return true;
        }
    }
    payload_kind.is_some_and(|k| k.eq_ignore_ascii_case("image"))
        && p.get("image_path")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.trim().is_empty())
}

pub fn parse_resources(event: &Value) -> Vec<Value> {
    if let Some(arr) = event.as_array() {
        let mut merged = Vec::new();
        let mut seen = HashSet::new();
        for ev in arr {
            for item in parse_resources(ev) {
                let key = item
                    .get("remote_path")
                    .or_else(|| item.get("uri"))
                    .or_else(|| item.get("name"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if seen.insert(key) {
                    merged.push(item);
                }
            }
        }
        return merged;
    }

    let Some(obj) = event.as_object() else {
        return Vec::new();
    };
    let payload = obj.get("payload").and_then(|v| v.as_object());
    let payload_kind = payload
        .and_then(|p| p.get("kind"))
        .or_else(|| obj.get("kind"))
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_ascii_lowercase());
    if payload_kind.as_deref() == Some("browser_task") {
        return Vec::new();
    }

    let mut raw_list: Vec<Value> = Vec::new();
    if let Some(arr) = obj.get("resources").and_then(|v| v.as_array()) {
        raw_list.extend(arr.iter().filter(|v| v.is_object()).cloned());
    }
    if let Some(p) = payload {
        if let Some(arr) = p.get("resources").and_then(|v| v.as_array()) {
            raw_list.extend(arr.iter().filter(|v| v.is_object()).cloned());
        }
        let data = p.get("data").and_then(|v| v.as_object());
        let mut has_media_key = false;
        for (key, default_kind) in PRESENTATION_MEDIA_KEYS {
            let entries = match data.and_then(|d| d.get(*key)) {
                Some(Value::Array(arr)) => arr.as_slice(),
                Some(single @ Value::Object(_)) => std::slice::from_ref(single),
                _ => continue,
            };
            has_media_key = true;
            for entry in entries {
                let Some(mut m) = entry.as_object().cloned() else {
                    continue;
                };
                if m.get("missing").and_then(|v| v.as_bool()) != Some(true) {
                    m.entry("kind")
                        .or_insert_with(|| Value::String(default_kind.to_string()));
                    raw_list.push(Value::Object(m));
                }
            }
        }
        // Presentation kinds without a structured parser above still ship a Markdown
        // `fallback_text`; deliver the VM files it links to instead of dropping them.
        if !has_media_key
            && raw_list.is_empty()
            && obj.get("event_name").and_then(|v| v.as_str()) == Some("delta.presentation")
        {
            let fallback = p
                .get("fallback_text")
                .or_else(|| data.and_then(|d| d.get("fallback_text")))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            for caps in sandbox_link_re().captures_iter(fallback) {
                let Some(path) = caps.get(2).or_else(|| caps.get(3)) else {
                    continue;
                };
                raw_list.push(json!({ "label": &caps[1], "path": path.as_str().trim() }));
            }
        }
        if raw_list.is_empty() && payload_kind.as_deref() == Some("image") {
            if let Some(img_path) = p
                .get("image_path")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                raw_list.push(json!({
                    "kind": "image",
                    "path": img_path,
                }));
            }
        }
    }

    let mut parsed = Vec::new();
    let mut seen = HashSet::new();
    for entry in raw_list {
        let Some(eobj) = entry.as_object() else {
            continue;
        };
        let meta: serde_json::Map<String, Value> = match eobj.get("metadata") {
            Some(Value::Object(m)) => m.clone(),
            Some(Value::String(s)) => serde_json::from_str(s).unwrap_or_default(),
            _ => Default::default(),
        };
        let variants = meta
            .get("variants")
            .and_then(|v| v.as_object())
            .or_else(|| eobj.get("variants").and_then(|v| v.as_object()));

        let candidates = [
            meta.get("path").and_then(|v| v.as_str()),
            eobj.get("path").and_then(|v| v.as_str()),
            eobj.get("uri").and_then(|v| v.as_str()),
            variants
                .and_then(|v| v.get("original"))
                .and_then(|v| v.as_str()),
            eobj.get("url").and_then(|v| v.as_str()),
        ];
        let remote_path = candidates
            .into_iter()
            .flatten()
            .find_map(|c| normalize_remote_path(c).ok());

        if remote_path
            .as_deref()
            .is_some_and(is_internal_browser_thumbnail_path)
        {
            continue;
        }

        let raw_name = remote_path
            .as_deref()
            .and_then(|p| p.rsplit('/').next())
            .filter(|s| !s.is_empty())
            .or_else(|| eobj.get("label").and_then(|v| v.as_str()))
            .or_else(|| eobj.get("name").and_then(|v| v.as_str()))
            .or_else(|| meta.get("name").and_then(|v| v.as_str()))
            .unwrap_or("");

        let mime_type = eobj
            .get("mime_type")
            .or_else(|| eobj.get("mime"))
            .or_else(|| meta.get("mime_type"))
            .or_else(|| meta.get("mime"))
            .and_then(|v| v.as_str())
            .unwrap_or_else(|| guess_mime_type(raw_name))
            .to_string();

        let kind = eobj
            .get("kind")
            .or_else(|| meta.get("kind"))
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                if mime_type.starts_with("image/") {
                    "image".to_string()
                } else if mime_type.starts_with("video/") {
                    "video".to_string()
                } else if mime_type.starts_with("audio/") {
                    "audio".to_string()
                } else {
                    "file".to_string()
                }
            });

        let name = safe_filename(raw_name, &format!("{kind}.bin"));
        let dedupe_key = remote_path
            .clone()
            .or_else(|| eobj.get("uri").and_then(|v| v.as_str()).map(str::to_string))
            .or_else(|| eobj.get("url").and_then(|v| v.as_str()).map(str::to_string))
            .unwrap_or_else(|| name.clone());
        if !seen.insert(dedupe_key) {
            continue;
        }

        let size_bytes = meta
            .get("size_bytes")
            .or_else(|| eobj.get("size_bytes"))
            .or_else(|| eobj.get("byte_len"))
            .or_else(|| eobj.get("size"))
            .and_then(|v| v.as_u64());

        let label = eobj
            .get("label")
            .or_else(|| meta.get("label"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let mut item = json!({
            "kind": kind,
            "name": name,
            "mime_type": mime_type,
            "remote_path": remote_path,
            "uri": eobj.get("uri").or_else(|| eobj.get("path")).cloned().unwrap_or(Value::Null),
            "size_bytes": size_bytes,
            "width": meta.get("width").or_else(|| eobj.get("width")).cloned().unwrap_or(Value::Null),
            "height": meta.get("height").or_else(|| eobj.get("height")).cloned().unwrap_or(Value::Null),
        });
        if let Some(lbl) = label {
            if let Some(map) = item.as_object_mut() {
                map.insert("label".to_string(), Value::String(lbl));
            }
        }
        parsed.push(item);
    }
    parsed
}

pub fn collect_turn_reply(events: &[Value], baseline: i64) -> Option<Value> {
    let mut ordered: Vec<&Value> = events.iter().filter(|e| e.is_object()).collect();
    ordered.sort_by_key(|e| e.get("seq").and_then(|v| v.as_i64()).unwrap_or(0));

    let mut first_idx = None;
    for (idx, ev) in ordered.iter().enumerate() {
        if is_streaming_reply(ev, baseline) {
            return None;
        }
        if is_reply(ev, baseline) {
            first_idx = Some(idx);
            break;
        }
    }
    let first_idx = first_idx?;

    let mut turn_events: Vec<Value> = Vec::new();
    let mut texts: Vec<String> = Vec::new();
    let mut choices: HashMap<String, Vec<String>> = HashMap::new();

    let mut pre_start = 0;
    for idx in (0..first_idx).rev() {
        if ordered[idx].get("event_name").and_then(|v| v.as_str()) == Some("message.user") {
            pre_start = idx + 1;
            break;
        }
    }
    for ev in &ordered[pre_start..first_idx] {
        if ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0) > baseline {
            if let Some(p) = ev.get("payload") {
                choices.extend(extract_widget_choices(p));
            }
            if ev.get("event_name").and_then(|v| v.as_str()) == Some("delta.presentation") {
                turn_events.push((*ev).clone());
            }
        }
    }

    for ev in &ordered[first_idx..] {
        let ev_name = ev.get("event_name").and_then(|v| v.as_str()).unwrap_or("");
        if ev_name == "message.user" {
            break;
        }
        if is_streaming_reply(ev, baseline) {
            return None;
        }
        if let Some(p) = ev.get("payload") {
            choices.extend(extract_widget_choices(p));
        }
        if ev_name == "delta.presentation" {
            turn_events.push((*ev).clone());
        } else if is_reply(ev, baseline) {
            turn_events.push((*ev).clone());
            let txt = event_text(ev).trim().to_string();
            if !txt.is_empty() {
                texts.push(txt);
            }
        }
    }

    let max_seq = turn_events
        .iter()
        .filter_map(|e| e.get("seq").and_then(|v| v.as_i64()))
        .max()
        .unwrap_or(0);
    let resources = parse_resources(&Value::Array(turn_events.clone()));

    Some(json!({
        "seq": max_seq,
        "text": texts.join("\n\n"),
        "turn_events": turn_events,
        "resources": resources,
        "choices": choices,
    }))
}

pub fn download_dir_for(
    base_dir: Option<&Path>,
    session_id: Option<&str>,
    env: Option<&EnvMap>,
) -> PathBuf {
    let root = match base_dir {
        Some(p) => p.to_path_buf(),
        None => resolve_paths(env).download_dir,
    };
    let day = Utc::now().format("%Y-%m-%d").to_string();
    let sid_short: String = session_id.unwrap_or("main").chars().take(8).collect();
    let bucket = safe_filename(&sid_short, "main");
    root.join(day).join(bucket)
}

/// Per-bucket index of which local leaf each remote path was saved as.
/// Same-leaf files from different remote directories are saved with
/// deterministic suffixes (`report.png`, `report-2.png`, ...), so a
/// reopened chat cannot recover the mapping from the leaf name alone:
/// both resources would link `report.png`. The index records
/// `normalized remote_path -> leaf` in the download bucket itself.
const DOWNLOAD_INDEX_FILE: &str = ".mused-downloads.json";

fn valid_download_leaf(leaf: &str) -> bool {
    !leaf.is_empty()
        && leaf != DOWNLOAD_INDEX_FILE
        && !leaf.ends_with(".mused-downloads.json.lock")
        && Path::new(leaf).file_name().and_then(|n| n.to_str()) == Some(leaf)
}

/// Recorded `remote_path -> leaf` mapping for one download bucket.
/// Missing or malformed index reads as empty (legacy downloads).
pub fn read_download_index(dir: &Path) -> BTreeMap<String, String> {
    read_json_file(&dir.join(DOWNLOAD_INDEX_FILE))
        .and_then(|v| v.as_object().cloned())
        .map(|obj| {
            obj.into_iter()
                .filter_map(|(remote, leaf)| {
                    let leaf = leaf.as_str()?.to_string();
                    valid_download_leaf(&leaf).then_some((remote, leaf))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Merge `(remote_path, local_path)` pairs into the bucket index.
/// Only files directly inside `dir` are recorded. Best-effort for
/// callers: a failed record degrades reopen lookup to the legacy
/// plain-leaf search, it must not fail a completed download.
pub fn record_downloaded_files(
    dir: &Path,
    entries: &[(String, PathBuf)],
) -> Result<(), MusedError> {
    let pairs: Vec<(String, String)> = entries
        .iter()
        .filter_map(|(remote, local)| {
            if local.parent() != Some(dir) {
                return None;
            }
            let leaf = local.file_name()?.to_str()?.to_string();
            if !valid_download_leaf(&leaf) {
                return None;
            }
            let remote = normalize_remote_path(remote).unwrap_or_else(|_| remote.clone());
            Some((remote, leaf))
        })
        .collect();
    if pairs.is_empty() {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    let index_path = dir.join(DOWNLOAD_INDEX_FILE);
    file_lock(&index_path, || {
        let mut index = read_download_index(dir);
        index.extend(pairs);
        atomic_write_json(&index_path, &index, false)
    })
}

/// Destination for `remote_path` (plain leaf `leaf`) inside `dir`,
/// given the bucket `index` and leaves already claimed in this batch
/// (`used`, updated in place). A remote already recorded in the index
/// reuses its leaf, so re-downloading overwrites its own copy instead
/// of stealing a sibling's; a new remote whose leaf is claimed in this
/// batch or recorded for a different remote gets the first free
/// `-2`, `-3`, ... suffix before the final extension.
pub fn download_dest_for(
    dir: &Path,
    remote_path: &str,
    leaf: &str,
    index: &BTreeMap<String, String>,
    used: &mut HashSet<String>,
) -> PathBuf {
    let remote = normalize_remote_path(remote_path).unwrap_or_else(|_| remote_path.to_string());
    if let Some(mapped) = index.get(&remote) {
        if used.insert(mapped.clone()) {
            return dir.join(mapped);
        }
    }
    // Leaves recorded for other remotes are reserved, not claimed:
    // they block new assignments but must not block the mapped-reuse
    // branch above when that remote is re-downloaded later in the
    // same batch.
    let reserved: HashSet<&String> = index.values().collect();
    let free = |candidate: &str, used: &HashSet<String>| {
        candidate != DOWNLOAD_INDEX_FILE
            && !used.contains(candidate)
            && !reserved.contains(&candidate.to_string())
    };
    if free(leaf, used) {
        used.insert(leaf.to_string());
        return dir.join(leaf);
    }
    for n in 2.. {
        let candidate = match leaf.rfind('.') {
            Some(idx) if idx > 0 => format!("{}-{n}.{}", &leaf[..idx], &leaf[idx + 1..]),
            _ => format!("{leaf}-{n}"),
        };
        if free(&candidate, used) {
            used.insert(candidate.clone());
            return dir.join(candidate);
        }
    }
    unreachable!()
}

/// Session download buckets under `download_dir`, newest day first.
fn download_buckets(download_dir: &Path, session_id: &str) -> Vec<PathBuf> {
    let today = download_dir_for(Some(download_dir), Some(session_id), None);
    let Some(bucket) = today.file_name() else {
        return Vec::new();
    };
    let mut days: Vec<PathBuf> = fs::read_dir(download_dir)
        .map(|entries| entries.flatten().map(|day| day.path()).collect())
        .unwrap_or_default();
    days.sort();
    days.into_iter().rev().map(|day| day.join(bucket)).collect()
}

/// Per-replay index over one session's download buckets.
///
/// Replaying a reopened chat resolves every resource/link against the
/// same on-disk buckets. Rescanning per resource re-reads the day
/// listing, re-opens and re-parses every bucket's recorded index, and
/// stats the plain leaf in every bucket — O(resources x days) syscalls
/// for an answer that cannot change during one replay. This index
/// snapshots the buckets once (lazily, on first lookup): bucket order
/// newest-first exactly as [`download_buckets`], the recorded
/// remote -> leaf mapping per bucket inverted to remote -> recorded
/// copies newest-first, and plain leaves -> buckets holding that leaf
/// newest-first. Lookups then stat only the candidate copies, and
/// results (including negatives) are memoized per remote/filename for
/// the life of the index. Files downloaded or deleted after the
/// snapshot are not seen until a fresh index is built; one-shot
/// callers below build a fresh index per call, as before.
pub struct DownloadedFileIndex {
    download_dir: PathBuf,
    session_id: String,
    snapshot: Option<DownloadedSnapshot>,
    memo_remote: HashMap<(String, String), Option<PathBuf>>,
    memo_plain: HashMap<String, Option<PathBuf>>,
}

struct DownloadedSnapshot {
    /// Session buckets, newest day first.
    buckets: Vec<PathBuf>,
    /// Recorded remote -> `(bucket index, leaf)` copies, newest first.
    recorded: HashMap<String, Vec<(usize, String)>>,
    /// Plain leaf -> bucket indices listing that leaf, newest first.
    /// Presence in a listing is not proof of a file (it may be a
    /// directory or a broken symlink), so lookups still stat
    /// candidates in bucket order, exactly as the rescan did.
    leaves: HashMap<String, Vec<usize>>,
    /// Buckets whose listing failed for a reason other than absence
    /// (e.g. execute-only permissions): a known leaf may still stat
    /// there, so plain lookups probe them in bucket order. Absent
    /// buckets (`NotFound`/`NotADirectory`) are never probed.
    unlisted: Vec<usize>,
}

impl DownloadedFileIndex {
    pub fn new(download_dir: PathBuf, session_id: &str) -> Self {
        Self {
            download_dir,
            session_id: session_id.to_string(),
            snapshot: None,
            memo_remote: HashMap::new(),
            memo_plain: HashMap::new(),
        }
    }

    fn snapshot(&mut self) -> &DownloadedSnapshot {
        if self.snapshot.is_none() {
            let buckets = download_buckets(&self.download_dir, &self.session_id);
            let mut recorded: HashMap<String, Vec<(usize, String)>> = HashMap::new();
            let mut leaves: HashMap<String, Vec<usize>> = HashMap::new();
            let mut unlisted = Vec::new();
            for (idx, bucket) in buckets.iter().enumerate() {
                // List first: the recorded index is only opened when
                // the bucket actually holds one, instead of probing
                // every bucket for a usually-absent index file. An
                // unlistable bucket still gets its index read, since
                // execute-only access can open a known name.
                let mut has_index = false;
                match fs::read_dir(bucket) {
                    Ok(entries) => {
                        for entry in entries.flatten() {
                            let Ok(name) = entry.file_name().into_string() else {
                                continue;
                            };
                            if name == DOWNLOAD_INDEX_FILE {
                                has_index = true;
                            }
                            leaves.entry(name).or_default().push(idx);
                        }
                    }
                    Err(err)
                        if matches!(
                            err.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                        ) => {}
                    Err(_) => {
                        unlisted.push(idx);
                        has_index = true;
                    }
                }
                if has_index {
                    for (remote, leaf) in read_download_index(bucket) {
                        recorded.entry(remote).or_default().push((idx, leaf));
                    }
                }
            }
            self.snapshot = Some(DownloadedSnapshot {
                buckets,
                recorded,
                leaves,
                unlisted,
            });
        }
        self.snapshot.as_ref().expect("snapshot just built")
    }

    /// Newest local copy of `filename` for this session on any day.
    pub fn find(&mut self, filename: &str) -> Option<PathBuf> {
        if let Some(hit) = self.memo_plain.get(filename) {
            return hit.clone();
        }
        let result = self.find_plain(filename);
        self.memo_plain.insert(filename.to_string(), result.clone());
        result
    }

    fn find_plain(&mut self, filename: &str) -> Option<PathBuf> {
        let snapshot = self.snapshot();
        // Only a plain leaf can use the leaf map; anything with path
        // structure (`sub/x.png`, `..`, absolute, empty) keeps the
        // original bucket-join scan over the cached bucket list.
        let is_plain_leaf = !filename.is_empty()
            && Path::new(filename).file_name().and_then(|n| n.to_str()) == Some(filename);
        if !is_plain_leaf {
            return snapshot
                .buckets
                .iter()
                .map(|bucket| bucket.join(filename))
                .find(|copy| copy.is_file());
        }
        // Candidate buckets in newest-first order: those listing the
        // leaf, merged with unlistable buckets that must be probed.
        let listed = snapshot
            .leaves
            .get(filename)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let mut candidates: Vec<usize> = Vec::with_capacity(listed.len() + snapshot.unlisted.len());
        let (mut i, mut j) = (0, 0);
        while i < listed.len() || j < snapshot.unlisted.len() {
            let next = match (listed.get(i), snapshot.unlisted.get(j)) {
                (Some(&a), Some(&b)) if a < b => {
                    i += 1;
                    a
                }
                (Some(_), Some(&b)) => {
                    j += 1;
                    b
                }
                (Some(&a), None) => {
                    i += 1;
                    a
                }
                (None, Some(&b)) => {
                    j += 1;
                    b
                }
                (None, None) => break,
            };
            candidates.push(next);
        }
        candidates
            .into_iter()
            .map(|idx| snapshot.buckets[idx].join(filename))
            .find(|copy| copy.is_file())
    }

    /// Newest local copy of one remote file, for reopened-chat replay.
    /// The recorded index wins over the plain leaf: a resource saved as
    /// `report-2.png` links that file, never a sibling's `report.png`.
    /// If the index records this remote but every recorded copy is
    /// gone, returns `None` rather than stealing the plain-leaf
    /// sibling. With no index entry (legacy downloads), falls back to
    /// the plain leaf search of [`Self::find`].
    pub fn find_for_remote(&mut self, remote_path: &str, filename: &str) -> Option<PathBuf> {
        let remote = normalize_remote_path(remote_path).unwrap_or_else(|_| remote_path.to_string());
        let key = (remote, filename.to_string());
        if let Some(hit) = self.memo_remote.get(&key) {
            return hit.clone();
        }
        let (recorded, result) = {
            let snapshot = self.snapshot();
            match snapshot.recorded.get(&key.0) {
                Some(copies) => (
                    true,
                    copies
                        .iter()
                        .map(|(idx, leaf)| snapshot.buckets[*idx].join(leaf))
                        .find(|copy| copy.is_file()),
                ),
                None => (false, None),
            }
        };
        let result = match result {
            Some(copy) => Some(copy),
            None if recorded => None,
            None => self.find(filename),
        };
        self.memo_remote.insert(key, result.clone());
        result
    }
}

/// Newest local copy of `filename` downloaded for a session on any day. `download_dir_for`
/// buckets by date, so a file fetched yesterday is not in today's folder.
pub fn find_downloaded_file(
    download_dir: &Path,
    session_id: &str,
    filename: &str,
) -> Option<PathBuf> {
    DownloadedFileIndex::new(download_dir.to_path_buf(), session_id).find(filename)
}

/// One-shot form of [`DownloadedFileIndex::find_for_remote`]; replay
/// loops should share one index instead of rescanning per resource.
pub fn find_downloaded_file_for_remote(
    download_dir: &Path,
    session_id: &str,
    remote_path: &str,
    filename: &str,
) -> Option<PathBuf> {
    DownloadedFileIndex::new(download_dir.to_path_buf(), session_id)
        .find_for_remote(remote_path, filename)
}

fn unique_dest(dir: &Path, filename: &str) -> Result<PathBuf, MusedError> {
    fs::create_dir_all(dir)?;
    let safe = safe_filename(filename, "attachment.bin");
    let candidate = dir.join(&safe);
    if !candidate.exists() {
        return Ok(candidate);
    }
    let stem = candidate
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("attachment");
    let ext = candidate
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| format!(".{e}"))
        .unwrap_or_default();
    for i in 1..1000 {
        let alt = dir.join(format!("{stem}-{i}{ext}"));
        if !alt.exists() {
            return Ok(alt);
        }
    }
    Ok(dir.join(format!("{stem}-{}{ext}", Utc::now().timestamp())))
}

/// Upload raw bytes to the Muse VM via 48 KB chunked `fs.write` calls.
pub async fn upload_bytes_chunked(
    gw: &Gateway,
    raw: &[u8],
    filename: &str,
    remote_path: Option<&str>,
    overwrite: bool,
    chunk_bytes: usize,
) -> Result<Value, MusedError> {
    if chunk_bytes == 0 {
        return Err(MusedError::Validation(
            "chunk_bytes must be positive".into(),
        ));
    }
    let safe_name = safe_filename(filename, "upload.bin");
    let rel = match remote_path {
        Some(rp) => normalize_remote_path(rp)?,
        None => {
            let stamp = Utc::now().format("%Y%m%d-%H%M%S").to_string();
            let short_id = &Uuid::new_v4().simple().to_string()[..6];
            format!("workspace/uploads/{stamp}-{short_id}-{safe_name}")
        }
    };
    let mime = guess_mime_type(&safe_name);
    let mut chunks_sent = 0usize;

    if raw.is_empty() {
        gw.request(
            "fs.write",
            None,
            Some(&json!({
                "path": rel,
                "data_base64": "",
                "overwrite": overwrite,
                "append": false,
                "create_parent": true,
            })),
            None,
            Duration::from_secs(30),
        )
        .await?;
        chunks_sent = 1;
    } else {
        for chunk in raw.chunks(chunk_bytes) {
            let b64 = base64::engine::general_purpose::STANDARD.encode(chunk);
            gw.request(
                "fs.write",
                None,
                Some(&json!({
                    "path": rel,
                    "data_base64": b64,
                    "overwrite": if chunks_sent == 0 { overwrite } else { false },
                    "append": chunks_sent > 0,
                    "create_parent": true,
                })),
                None,
                Duration::from_secs(30),
            )
            .await?;
            chunks_sent += 1;
        }
    }

    Ok(json!({
        "remote_path": rel,
        "filename": safe_name,
        "mime_type": mime,
        "size_bytes": raw.len(),
        "chunks": chunks_sent,
    }))
}

/// Upload a local file in 48 KB chunks to `remote_path` on the Muse VM.
pub async fn upload_file_chunked(
    gw: &Gateway,
    local_path: &Path,
    remote_path: Option<&str>,
    overwrite: bool,
) -> Result<Value, MusedError> {
    if !local_path.is_file() {
        return Err(MusedError::Validation(format!(
            "local file not found: {}",
            local_path.display()
        )));
    }
    let raw = fs::read(local_path)?;
    let fname = local_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("upload.bin");
    let mut info = upload_bytes_chunked(
        gw,
        &raw,
        fname,
        remote_path,
        overwrite,
        DEFAULT_UPLOAD_CHUNK_BYTES,
    )
    .await?;
    if let Some(obj) = info.as_object_mut() {
        obj.insert(
            "local_path".to_string(),
            Value::String(local_path.display().to_string()),
        );
    }
    Ok(info)
}

/// Download a remote file from the Muse VM to `local_path` enforcing an optional `max_bytes` cap.
pub async fn download_file_bounded(
    gw: &Gateway,
    remote_path: &str,
    local_path: &Path,
    max_bytes: Option<u64>,
) -> Result<u64, MusedError> {
    let norm = normalize_remote_path(remote_path)?;
    gw.download_raw(&norm, local_path, max_bytes, Duration::from_secs(120))
        .await
}

/// Largest file delivered automatically, from `MUSED_AUTO_DOWNLOAD_MAX_MB` (default 50 MB).
pub fn auto_download_limit(env: Option<&EnvMap>) -> u64 {
    let default_mb = DEFAULT_MAX_AUTO_BYTES as f64 / (1024.0 * 1024.0);
    let mb = env_float("MUSED_AUTO_DOWNLOAD_MAX_MB", default_mb, env);
    (mb.max(0.0) * 1024.0 * 1024.0) as u64
}

/// Download parsed reply resources to disk while enforcing size limits.
pub async fn download_reply_resources(
    gw: &Gateway,
    resources: &[Value],
    session_id: Option<&str>,
    download_dir: Option<&Path>,
    max_bytes: Option<u64>,
    env: Option<&EnvMap>,
) -> Vec<Value> {
    if resources.is_empty() {
        return Vec::new();
    }
    let limit = max_bytes.unwrap_or_else(|| auto_download_limit(env));

    let target_dir = download_dir_for(download_dir, session_id, env);
    let mut results = Vec::with_capacity(resources.len());

    for res in resources {
        let mut entry = res.clone();
        let Some(obj) = entry.as_object_mut() else {
            results.push(entry);
            continue;
        };
        let Some(rpath) = obj
            .get("remote_path")
            .and_then(|v| v.as_str())
            .map(str::to_string)
        else {
            obj.insert("downloaded".into(), Value::Bool(false));
            obj.insert(
                "skipped".into(),
                Value::String("no downloadable remote_path".into()),
            );
            results.push(entry);
            continue;
        };

        if let Some(known_size) = obj.get("size_bytes").and_then(|v| v.as_u64()) {
            if known_size > limit {
                obj.insert("downloaded".into(), Value::Bool(false));
                obj.insert(
                    "skipped".into(),
                    Value::String(format!(
                        "exceeds auto-download limit ({limit} bytes): {rpath}"
                    )),
                );
                results.push(entry);
                continue;
            }
        }

        let fname = obj
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("attachment.bin");
        match unique_dest(&target_dir, fname) {
            Ok(dest) => match download_file_bounded(gw, &rpath, &dest, Some(limit)).await {
                Ok(written) => {
                    obj.insert("downloaded".into(), Value::Bool(true));
                    obj.insert(
                        "local_path".into(),
                        Value::String(dest.display().to_string()),
                    );
                    obj.insert("size_bytes".into(), json!(written));
                }
                Err(e) => {
                    let _ = fs::remove_file(&dest);
                    obj.insert("downloaded".into(), Value::Bool(false));
                    obj.insert("error".into(), Value::String(e.to_string()));
                }
            },
            Err(e) => {
                obj.insert("downloaded".into(), Value::Bool(false));
                obj.insert("error".into(), Value::String(e.to_string()));
            }
        }
        results.push(entry);
    }
    results
}

pub fn format_size(size_bytes: u64) -> String {
    if size_bytes >= 1024 * 1024 {
        format!("{:.1} MB", size_bytes as f64 / (1024.0 * 1024.0))
    } else if size_bytes >= 1024 {
        format!("{:.1} KB", size_bytes as f64 / 1024.0)
    } else {
        format!("{size_bytes} B")
    }
}
