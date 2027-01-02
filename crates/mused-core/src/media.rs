//! Client-neutral streaming parser, widget/choice filter, and chunked file transfers.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use base64::Engine as _;
use chrono::Utc;
use futures_util::{stream, StreamExt};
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
/// Max reply-resource downloads in flight at once in core (and
/// therefore MCP, which sends through core). Downloads stream to
/// preassigned destination paths over the multiplexed gateway, so 32
/// in flight is 32 streams + temp files, each still size-capped;
/// results are reassembled in input order regardless of completion.
pub const MEDIA_DOWNLOAD_CONCURRENCY: usize = 32;
/// Max distinct-file attachment uploads in flight at once in core.
/// Each file still uploads its 48KiB chunks sequentially (server cap
/// unknown); only distinct files overlap. Raised 4 -> 8: on failure
/// the orphan bound (already-started uploads that may complete with
/// no remote-delete cleanup) rises with it, from 4 to 8 files.
pub const MEDIA_UPLOAD_CONCURRENCY: usize = 8;
/// Back-compat alias for the old shared media bound; new code should
/// use the split download/upload constants above.
pub const MEDIA_CONCURRENCY: usize = MEDIA_UPLOAD_CONCURRENCY;
pub const STREAM_CAPABILITIES: &[&str] = &["chat_cancel", "delta_stream"];

pub const NO_WIDGET_INSTRUCTIONS: &str = "\
[Plain-text choices]\n\
This client cannot render Muse app widgets. Do NOT call `muse.create_options` \
or embed `[[hatch_widget:...]]` tokens in this session. When you want to offer \
choices or a follow-up action, present them as a numbered plain-text list at \
the end of your reply (e.g. `1. ...` / `2. ...`) and let the user reply with \
a number or the choice text.";

const WIDGET_PREFIX: &str = "[[hatch_widget:";
/// Longest question text shown to the user, in characters.
const MAX_QUESTION_CHARS: usize = 300;

fn widget_id_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"widget-\w[\w-]*").unwrap())
}

/// A widget marker. Muse uses ids of several shapes, such as `widget-<uuid>`,
/// `widget-<12 hex digits>` and `web-artifact-build-completed-<uuid>`.
fn widget_marker_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\[\[hatch_widget:(\w[\w.:-]*)\]\]").unwrap())
}

/// A marker at the end of a chunk that the next chunk may continue.
fn open_widget_marker_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\[\[hatch_widget:[\w.:-]*(?:\]|\]\][ \t]*\r?)?$").unwrap())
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

/// Borrowed form of [`event_session_id`]: identical precedence, no allocation.
pub fn event_session_id_ref(ev: &Value) -> Option<&str> {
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
            .or(top_sid);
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
}

pub fn event_session_id(ev: &Value) -> Option<String> {
    event_session_id_ref(ev).map(str::to_string)
}

/// Borrowed display text of an event payload (`display_text`, then
/// `content`); `""` when absent or not a string. No allocation.
pub fn payload_text_ref(payload: &Value) -> &str {
    payload
        .get("display_text")
        .or_else(|| payload.get("content"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
}

/// Transcript text as a [`Cow`]: borrowed when it is a single transcript
/// part or the payload display text, owned only when several transcript
/// parts must be joined. Same text as [`extract_transcript_text`].
pub fn extract_transcript_text_cow(payload: &Value) -> Cow<'_, str> {
    if let Some(msgs) = payload
        .get("transcript")
        .and_then(|t| t.get("messages"))
        .and_then(|m| m.as_array())
    {
        let mut parts: Vec<&str> = Vec::new();
        for msg in msgs {
            let role = msg.get("role").and_then(|v| v.as_str());
            if role.is_some() && role != Some("assistant") {
                continue;
            }
            if let Some(content) = msg.get("content") {
                if let Some(text) = content.as_str() {
                    if !text.is_empty() {
                        parts.push(text);
                    }
                } else if let Some(arr) = content.as_array() {
                    for blk in arr {
                        if blk.get("type").and_then(|v| v.as_str()) == Some("text") {
                            if let Some(t) = blk.get("text").and_then(|v| v.as_str()) {
                                parts.push(t);
                            }
                        }
                    }
                }
            }
        }
        match parts.len() {
            0 => {}
            1 => return Cow::Borrowed(parts[0]),
            _ => {
                let cap: usize = parts.iter().map(|part| part.len()).sum();
                let mut joined = String::with_capacity(cap);
                for part in parts {
                    joined.push_str(part);
                }
                return Cow::Owned(joined);
            }
        }
    }
    Cow::Borrowed(payload_text_ref(payload))
}

pub fn extract_transcript_text(payload: &Value) -> String {
    extract_transcript_text_cow(payload).into_owned()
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
                let data = map.get("data");
                let labels = [
                    map.get("options"),
                    map.get("choices"),
                    data.and_then(|d| d.get("options")),
                    data.and_then(|d| d.get("choices")),
                ]
                .into_iter()
                .map(labels_from)
                .find(|labels| !labels.is_empty())
                .unwrap_or_default();
                if !labels.is_empty() {
                    let widget_id = ["widget_id", "id", "embed_token", "token"]
                        .iter()
                        .find_map(|k| {
                            map.get(*k)
                                .and_then(|v| v.as_str())
                                .and_then(|s| widget_id_re().find(s))
                                .map(|m| m.as_str().to_string())
                        })
                        .or_else(|| {
                            map.get("widget_id")
                                .and_then(|v| v.as_str())
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty())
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

/// Replace the widget markers in a complete text with their numbered lists.
pub fn replace_widget_tokens(text: &str, choices: &HashMap<String, Vec<String>>) -> String {
    if !text.contains(WIDGET_PREFIX) {
        return text.to_string();
    }
    let mut filter = PlainTextChoiceStreamFilter::with_choices(choices.clone(), false);
    filter.push(text) + &filter.flush()
}

/// Where the last marker starts if the next chunk may continue it, including the blanks before
/// it. A complete marker counts too: what follows on its line decides how it is replaced.
fn open_marker_start(text: &str) -> Option<usize> {
    let start = match text.rfind(WIDGET_PREFIX) {
        Some(at) if open_widget_marker_re().is_match(&text[at..]) => at,
        _ => {
            let len = (1..WIDGET_PREFIX.len())
                .rev()
                .find(|len| text.ends_with(&WIDGET_PREFIX[..*len]))?;
            text.len() - len
        }
    };
    Some(text[..start].trim_end_matches([' ', '\t']).len())
}

/// The character, the length and the rest of `line` if it starts or ends a Markdown code block.
fn code_fence(line: &str) -> Option<(char, usize, &str)> {
    let mark = line.chars().next().filter(|c| matches!(c, '`' | '~'))?;
    let rest = line.trim_start_matches(mark);
    let len = line.len() - rest.len();
    (len >= 3).then_some((mark, len, rest))
}

/// A choice between several options, to be asked when the reply is complete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChoiceQuestion {
    pub widget_id: String,
    pub text: String,
    pub options: Vec<String>,
}

/// Finds the question that belongs to a widget in the text before it, because the widget itself
/// carries only the options.
#[derive(Debug, Default)]
struct QuestionFinder {
    last_line: String,
    last_question: String,
}

impl QuestionFinder {
    fn add_line(&mut self, line: &str) {
        let text = line.trim_matches(|c: char| c.is_whitespace() || "*_#>".contains(c));
        if !text.contains(char::is_alphanumeric) {
            return;
        }
        self.last_line.clear();
        self.last_line.push_str(text);
        let is_heading = line.trim_start().starts_with('#');
        if text.ends_with('?') && !is_heading {
            self.last_question.clear();
            self.last_question.push_str(text);
        }
    }

    fn question(&self) -> String {
        let text = if self.last_question.is_empty() || self.last_line.ends_with(['?', ':']) {
            &self.last_line
        } else {
            &self.last_question
        };
        let text = text.replace("**", "");
        let len = text.chars().count();
        if len == 0 {
            "Choose an option".to_string()
        } else if len > MAX_QUESTION_CHARS {
            // The question is at the end.
            let end: String = text.chars().skip(len - MAX_QUESTION_CHARS).collect();
            format!("…{end}")
        } else {
            text
        }
    }
}

/// Streaming filter for `[[hatch_widget:...]]` markers.
///
/// A widget becomes a question (see [`Self::with_questions`]), suggestions, or a numbered list in
/// the text, whatever the client can show. A marker without known options disappears.
#[derive(Debug, Default)]
pub struct PlainTextChoiceStreamFilter {
    pub choices: HashMap<String, Vec<String>>,
    pub strip_when_native: bool,
    ask_questions: bool,
    emitted: Vec<ChoiceOption>,
    questions: Vec<ChoiceQuestion>,
    question_finder: QuestionFinder,
    /// End of the text that may be the beginning of a marker.
    held: String,
    /// What was let through of the current line.
    line: String,
    /// The part of `line` that belongs to the widgets already found in it.
    line_used: usize,
    /// Character and length of the fence around the current code block.
    open_fence: Option<(char, usize)>,
    /// Widgets whose options are not known yet, with their question text.
    pending: Vec<(String, String)>,
}

impl PlainTextChoiceStreamFilter {
    pub fn new(strip_when_native: bool) -> Self {
        Self::with_choices(HashMap::new(), strip_when_native)
    }

    pub fn with_choices(choices: HashMap<String, Vec<String>>, strip_when_native: bool) -> Self {
        Self {
            choices,
            strip_when_native,
            ..Default::default()
        }
    }

    /// Collect widgets with several options in [`Self::questions`] instead of showing them.
    /// A widget with one option stays a suggestion or list: it offers a next step and must not
    /// hold up the conversation.
    pub fn with_questions(mut self, ask_questions: bool) -> Self {
        self.ask_questions = ask_questions;
        self
    }

    pub fn add_choices(&mut self, more: HashMap<String, Vec<String>>) {
        for (k, v) in more {
            self.choices.insert(k, v);
        }
    }

    pub fn emitted_choices(&self) -> &[ChoiceOption] {
        &self.emitted
    }

    pub fn questions(&self) -> &[ChoiceQuestion] {
        &self.questions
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

    /// Hand the widget to the client, or return the list that takes its place in the text.
    fn show_widget(&mut self, id: &str, question: String, labels: Vec<String>) -> Option<String> {
        if self.ask_questions && labels.len() > 1 {
            if !self.questions.iter().any(|q| q.widget_id == id) {
                self.questions.push(ChoiceQuestion {
                    widget_id: id.to_string(),
                    text: question,
                    options: labels,
                });
                self.question_finder = QuestionFinder::default();
            }
            None
        } else if self.strip_when_native {
            self.record_emitted(&labels);
            None
        } else {
            Some(render_plain_text_choices(&labels))
        }
    }

    fn end_line(&mut self) {
        match (self.open_fence, code_fence(self.line.trim())) {
            (None, Some((mark, len, info))) if mark == '~' || !info.contains('`') => {
                self.open_fence = Some((mark, len));
            }
            (None, _) => self.question_finder.add_line(&self.line[self.line_used..]),
            (Some((open, open_len)), Some((mark, len, ""))) if mark == open && len >= open_len => {
                self.open_fence = None;
            }
            (Some(_), _) => {}
        }
        self.line.clear();
        self.line_used = 0;
    }

    /// Let `text` through, keeping track of the line it ends in.
    fn emit(&mut self, text: &str, out: &mut String) {
        out.push_str(text);
        for piece in text.split_inclusive('\n') {
            self.line.push_str(piece);
            if piece.ends_with('\n') {
                self.end_line();
            }
        }
    }

    fn in_code(&self) -> bool {
        self.open_fence.is_some() || self.line.matches('`').count() % 2 == 1
    }

    /// Replace all markers in `text`, which ends where a line, a message or unrelated text ends.
    fn replace_markers(&mut self, text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut rest = text;
        while let Some(found) = widget_marker_re().captures(rest) {
            let (marker, id) = (found.get_match(), &found[1]);
            let before = rest[..marker.start()].trim_end_matches([' ', '\t']);
            let blanks = &rest[before.len()..marker.start()];
            self.emit(before, &mut out);
            if self.in_code() {
                self.emit(&rest[before.len()..marker.end()], &mut out);
                rest = &rest[marker.end()..];
                continue;
            }

            let has_own_line = self.line.is_empty();
            if !has_own_line {
                self.emit(blanks, &mut out);
                self.question_finder.add_line(&self.line[self.line_used..]);
            }
            rest = rest[marker.end()..].trim_start_matches([' ', '\t']);
            let question = self.question_finder.question();
            let labels = lookup_widget_labels(&self.choices, id);
            let list = if labels.is_empty() {
                self.pending.push((id.to_string(), question));
                None
            } else {
                self.show_widget(id, question, labels)
            };
            match list {
                Some(list) => {
                    if !has_own_line {
                        self.emit("\n\n", &mut out);
                    }
                    self.emit(&list, &mut out);
                    if !rest.is_empty() && !rest.starts_with(['\r', '\n']) {
                        self.emit("\n\n", &mut out);
                    }
                }
                None if has_own_line => {
                    rest = rest
                        .strip_prefix("\r\n")
                        .or_else(|| rest.strip_prefix('\n'))
                        .unwrap_or(rest);
                }
                None => {}
            }
            self.line_used = self.line.len();
        }
        self.emit(rest, &mut out);
        out
    }

    pub fn push(&mut self, chunk: &str) -> String {
        if chunk.is_empty() {
            return String::new();
        }
        let mut buf = std::mem::take(&mut self.held);
        buf.push_str(chunk);
        if let Some(start) = open_marker_start(&buf) {
            self.held = buf.split_off(start);
        }
        self.replace_markers(&buf)
    }

    /// Release what was held back, because nothing follows it on its line.
    pub fn end_message(&mut self) -> String {
        let held = std::mem::take(&mut self.held);
        let out = self.replace_markers(&held);
        self.open_fence = None;
        out
    }

    pub fn flush(&mut self) -> String {
        let held = std::mem::take(&mut self.held);
        let mut out = self.replace_markers(&held);
        for (id, question) in std::mem::take(&mut self.pending) {
            let labels = lookup_widget_labels(&self.choices, &id);
            if labels.is_empty() {
                self.pending.push((id, question));
            } else if let Some(list) = self.show_widget(&id, question, labels) {
                if !self.line.is_empty() {
                    self.emit("\n\n", &mut out);
                }
                self.emit(&list, &mut out);
            }
        }
        out
    }
}

/// Linear-time overlap deduplication for Muse `delta.text_append` + `message.assistant` reconciliation.
///
/// Allocation-free apart from the returned remainder: the word-overlap
/// scan walks both texts with iterators (no word/match vectors) and the
/// anchor fallback borrows tail/head slices (no char vector), so a
/// reformatted 256 KiB final costs scans, not O(n) allocations.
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

    // Word-overlap: every streamed word but the last must match the final
    // text word-for-word; the last may be a prefix of its final word
    // (stream cut mid-word). Iterator form of the original vector scan.
    {
        let mut s_words = s_norm.split_whitespace().peekable();
        let mut f_matches = non_ws_re().find_iter(f_norm);
        let mut matched = true;
        let mut last: Option<(&str, regex::Match<'_>)> = None;
        while let Some(word) = s_words.next() {
            let Some(f_match) = f_matches.next() else {
                matched = false;
                break;
            };
            if s_words.peek().is_some() {
                if f_match.as_str() != word {
                    matched = false;
                    break;
                }
            } else {
                last = Some((word, f_match));
            }
        }
        if matched {
            if let Some((last_word, last_match)) = last {
                if last_match.as_str() == last_word {
                    return f_norm[last_match.end()..].to_string();
                }
                if last_match.as_str().starts_with(last_word) {
                    return f_norm[last_match.start() + last_word.len()..].to_string();
                }
            }
        }
    }

    if s_norm.chars().take(12).count() >= 12 {
        // Byte offsets of the last up-to-40 chars, for borrowed anchors.
        // Taking 41 from the end tells whether more chars precede them.
        let mut tail_offsets: Vec<usize> = s_norm
            .char_indices()
            .rev()
            .take(41)
            .map(|(idx, _)| idx)
            .collect();
        tail_offsets.reverse();
        let total_chars = if tail_offsets.len() > 40 {
            tail_offsets.remove(0);
            usize::MAX
        } else {
            tail_offsets.len()
        };
        let mut tried = [0usize; 4];
        let mut tried_len = 0;
        for target_len in [40usize, 24, 16, 12] {
            let anchor_len = target_len.min(total_chars);
            if anchor_len < 12 || tried[..tried_len].contains(&anchor_len) {
                continue;
            }
            tried[tried_len] = anchor_len;
            tried_len += 1;
            let start = tail_offsets[tail_offsets.len() - anchor_len];
            let anchor = &s_norm[start..];
            if let Some(idx) = f_norm.rfind(anchor) {
                return f_norm[idx + anchor.len()..].to_string();
            }
        }
        let head_end = s_norm
            .char_indices()
            .nth(40)
            .map_or(s_norm.len(), |(idx, _)| idx);
        if f_norm.starts_with(&s_norm[..head_end]) {
            return String::new();
        }
    }

    format!("\n\n{final_text}")
}

/// Stateful stream text deduplicator wrapping [`compute_safe_remainder`].
///
/// Incremental reconcile: `verified_len` is a watermark — a prefix of
/// the streamed text already proven to be an exact prefix of a
/// reconciled final text — guarded by head/tail anchors (up to 64
/// bytes each) of that prefix. When a later final still carries both
/// anchors at the watermark offset, only the streamed tail past the
/// watermark is compared and the remainder is sliced off, so repeated
/// snapshots of a growing final cost O(remainder), not O(final) scans
/// and allocations per snapshot. Any anchor or tail mismatch (edited
/// or reformatted final) falls back to the full
/// [`compute_safe_remainder`], keeping results identical.
#[derive(Debug, Default)]
pub struct StreamTextDeduper {
    streamed: String,
    verified_len: usize,
    head_anchor: String,
    tail_anchor: String,
}

const ANCHOR_BYTES: usize = 64;

fn anchor_head(text: &str) -> &str {
    let mut end = text.len().min(ANCHOR_BYTES);
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn anchor_tail(text: &str) -> &str {
    let mut start = text.len().saturating_sub(ANCHOR_BYTES);
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

impl StreamTextDeduper {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_delta(&mut self, chunk: &str) {
        self.streamed.push_str(chunk);
    }

    pub fn is_empty(&self) -> bool {
        self.streamed.is_empty()
    }

    fn set_verified(&mut self, len: usize) {
        let len = len.min(self.streamed.len());
        if len == self.verified_len && len > 0 {
            return;
        }
        self.verified_len = len;
        let prefix = &self.streamed[..len];
        self.head_anchor = anchor_head(prefix).to_string();
        self.tail_anchor = anchor_tail(prefix).to_string();
    }

    fn clear_verified(&mut self) {
        self.verified_len = 0;
        self.head_anchor.clear();
        self.tail_anchor.clear();
    }

    fn reconcile_inner(&mut self, final_text: &str, record: bool) -> String {
        if final_text.is_empty() {
            return String::new();
        }
        if self.streamed.is_empty() {
            let rem = final_text.to_string();
            if record {
                self.streamed.push_str(&rem);
                self.set_verified(self.streamed.len());
            }
            return rem;
        }

        // Watermark fast path: anchors still at the verified offset and
        // the streamed tail past it is a prefix of the final tail.
        if self.verified_len > 0
            && self.verified_len <= self.streamed.len()
            && final_text.len() >= self.verified_len
            && final_text.starts_with(self.head_anchor.as_str())
            && final_text.get(self.verified_len - self.tail_anchor.len()..self.verified_len)
                == Some(self.tail_anchor.as_str())
        {
            if let Some(rest) =
                final_text[self.verified_len..].strip_prefix(&self.streamed[self.verified_len..])
            {
                let rem = rest.to_string();
                if record {
                    self.streamed.push_str(&rem);
                }
                // Pre-record streamed (now including `rem` when recorded)
                // is an exact prefix of this final either way.
                let verified = self.streamed.len();
                self.set_verified(verified);
                return rem;
            }
            // Anchor matched but the tail diverged: full fallback below.
        }

        let rem = compute_safe_remainder(&self.streamed, final_text);
        if final_text.starts_with(&self.streamed) {
            let verified = self.streamed.len();
            self.set_verified(verified);
        } else if self.streamed.starts_with(final_text) {
            self.set_verified(final_text.len());
        } else {
            self.clear_verified();
        }
        if record && !rem.is_empty() {
            self.streamed.push_str(&rem);
            if final_text.starts_with(&self.streamed) {
                let verified = self.streamed.len();
                self.set_verified(verified);
            }
        }
        rem
    }

    /// Remainder of `final_text` past what already streamed, recording
    /// it as streamed (the original deduper contract).
    pub fn reconcile_final(&mut self, final_text: &str) -> String {
        self.reconcile_inner(final_text, true)
    }

    /// Remainder of `final_text` past what already streamed, without
    /// recording it; the caller records what it actually emits (which
    /// may add a separator before the remainder) via
    /// [`Self::record_delta`]. The watermark still advances over the
    /// pre-remainder streamed prefix.
    pub fn reconcile_preview(&mut self, final_text: &str) -> String {
        self.reconcile_inner(final_text, false)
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
            let text = extract_transcript_text_cow(payload).into_owned();
            if is_commentary_payload(payload) {
                ParsedChatEvent::Commentary(text)
            } else {
                ParsedChatEvent::AssistantMessage(text)
            }
        }
        "message.assistant" => {
            let text = payload_text_ref(payload).to_string();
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
            let resources = if resources_maybe_present(event) {
                parse_resources(event)
            } else {
                Vec::new()
            };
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

const HISTORY_LIST_KEYS: [&str; 4] = ["chat_events", "events", "messages", "items"];

fn history_list_ref(history_payload: &Value) -> &[Value] {
    if let Some(arr) = history_payload.as_array() {
        arr.as_slice()
    } else if let Some(obj) = history_payload.as_object() {
        HISTORY_LIST_KEYS
            .iter()
            .find_map(|k| obj.get(*k).and_then(|v| v.as_array()))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    } else {
        &[]
    }
}

fn event_seq(ev: &Value) -> i64 {
    ev.get("seq").and_then(|v| v.as_i64()).unwrap_or(0)
}

/// Max `seq` over the object events of a `chat.history` payload,
/// without cloning or sorting the event list. Matches the `max_seq`
/// [`extract_history_events`] returns for `after_seq = None`.
pub fn history_max_seq(history_payload: &Value) -> i64 {
    history_list_ref(history_payload)
        .iter()
        .filter(|ev| ev.is_object())
        .map(event_seq)
        .max()
        .unwrap_or(0)
        .max(0)
}

/// Extract ordered events from a `chat.history` payload (`chat_events`, `events`, `messages`, `items`)
/// filtered strictly by `seq > after_seq`, returning `(filtered_events, max_seq)`.
///
/// Borrowed form: only events that survive the filter are cloned, so a
/// narrow `after_seq` window over a large history stays cheap. Prefer
/// [`extract_history_events_owned`] when the caller owns the payload.
pub fn extract_history_events(
    history_payload: &Value,
    after_seq: Option<i64>,
) -> (Vec<Value>, i64) {
    let mut max_seq = after_seq.unwrap_or(0);
    let mut events: Vec<Value> = Vec::new();
    for ev in history_list_ref(history_payload) {
        if !ev.is_object() {
            continue;
        }
        let seq = event_seq(ev);
        if seq > max_seq {
            max_seq = seq;
        }
        if after_seq.is_none_or(|min_seq| seq > min_seq) {
            events.push(ev.clone());
        }
    }
    events.sort_by_cached_key(event_seq);
    (events, max_seq)
}

/// Owned form of [`extract_history_events`]: moves the event list out
/// of the payload instead of cloning it, so replaying a history of
/// large events copies nothing. Identical filtering, ordering
/// (stable by `seq`), and `max_seq`.
pub fn extract_history_events_owned(
    history_payload: Value,
    after_seq: Option<i64>,
) -> (Vec<Value>, i64) {
    let raw_list: Vec<Value> = match history_payload {
        Value::Array(arr) => arr,
        Value::Object(mut obj) => {
            let key = HISTORY_LIST_KEYS
                .iter()
                .find(|k| obj.get(**k).is_some_and(|v| v.is_array()));
            match key.and_then(|k| obj.remove(*k)) {
                Some(Value::Array(arr)) => arr,
                _ => Vec::new(),
            }
        }
        _ => Vec::new(),
    };

    let mut max_seq = after_seq.unwrap_or(0);
    let mut events: Vec<Value> = Vec::with_capacity(raw_list.len());
    for ev in raw_list {
        if !ev.is_object() {
            continue;
        }
        let seq = event_seq(&ev);
        if seq > max_seq {
            max_seq = seq;
        }
        if after_seq.is_none_or(|min_seq| seq > min_seq) {
            events.push(ev);
        }
    }
    events.sort_by_cached_key(event_seq);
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

/// Borrowed form of [`event_text`]: payload `display_text`/`content`,
/// then top-level `display_text`/`text`; `""` when absent. No allocation,
/// for scans that only measure, trim, or compare the text.
pub fn event_text_ref(ev: &Value) -> &str {
    let p = ev.get("payload").unwrap_or(&Value::Null);
    p.get("display_text")
        .or_else(|| p.get("content"))
        .or_else(|| ev.get("display_text"))
        .or_else(|| ev.get("text"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
}

pub fn event_text(ev: &Value) -> String {
    event_text_ref(ev).to_string()
}

pub fn latest_streaming_reply(events: &[Value], baseline: i64) -> Option<(i64, String)> {
    let mut ordered: Vec<&Value> = events.iter().filter(|e| e.is_object()).collect();
    ordered.sort_by_cached_key(|e| event_seq(e));

    let mut parts: Vec<&str> = Vec::new();
    let mut streaming_seq = None;
    let mut seen_assistant = false;

    for ev in ordered {
        let seq = event_seq(ev);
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
            let txt = event_text_ref(ev).trim_start();
            if !txt.is_empty() {
                parts.push(txt);
            }
        } else if is_reply(ev, baseline) {
            let txt = event_text_ref(ev).trim();
            if !txt.is_empty() {
                parts.push(txt);
            }
        }
    }
    streaming_seq.map(|seq| (seq, parts.join("\n\n")))
}

pub fn latest_commentary_after(events: &[Value], since_seq: i64) -> Option<(i64, String)> {
    let mut best_seq = since_seq;
    let mut best_text: Option<&str> = None;
    for ev in events {
        if ev.get("event_name").and_then(|v| v.as_str()) != Some("message.assistant") {
            continue;
        }
        let seq = event_seq(ev);
        if seq <= best_seq {
            continue;
        }
        let p = ev.get("payload").unwrap_or(&Value::Null);
        if !is_commentary_payload(p) {
            continue;
        }
        let txt = event_text_ref(ev).trim();
        if !txt.is_empty() {
            best_seq = seq;
            best_text = Some(txt);
        }
    }
    best_text.map(|t| (best_seq, t.to_string()))
}

/// Cheap gate for the history safety-net check: exactly
/// `collect_turn_reply(events, baseline).is_some()
///     || latest_streaming_reply(events, baseline).is_some()`
/// without cloning turn events, joining reply text, or walking widget
/// choices / resources. One ordered pass simulating both scans.
pub fn has_turn_reply_or_streaming(events: &[Value], baseline: i64) -> bool {
    let mut ordered: Vec<&Value> = events.iter().filter(|e| e.is_object()).collect();
    ordered.sort_by_cached_key(|e| event_seq(e));

    // collect_turn_reply state: searching for the first reply, then
    // collecting until the next user event; a streaming reply in either
    // phase (before any user break) voids the collect.
    #[derive(PartialEq)]
    enum Collect {
        Searching,
        Collecting,
        Done,
        Dead,
    }
    let mut collect = Collect::Searching;
    // latest_streaming_reply state.
    let mut seen_assistant = false;
    let mut latest_done = false;

    for ev in ordered {
        let seq = event_seq(ev);
        let ev_name = ev.get("event_name").and_then(|v| v.as_str()).unwrap_or("");
        let streaming = is_streaming_reply(ev, baseline);
        let reply = !streaming && is_reply(ev, baseline);

        match collect {
            Collect::Searching => {
                if streaming {
                    collect = Collect::Dead;
                } else if reply {
                    collect = Collect::Collecting;
                }
            }
            Collect::Collecting => {
                if ev_name == "message.user" {
                    collect = Collect::Done;
                } else if streaming {
                    collect = Collect::Dead;
                }
            }
            Collect::Done | Collect::Dead => {}
        }

        if !latest_done && seq > baseline {
            if ev_name == "message.user" && seen_assistant {
                latest_done = true;
            } else {
                if is_non_commentary_assistant(ev, baseline) {
                    seen_assistant = true;
                }
                if streaming {
                    return true;
                }
            }
        }
        if collect == Collect::Done && latest_done {
            return true;
        }
    }
    collect == Collect::Collecting || collect == Collect::Done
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

/// Resources across a slice of turn events, gated per event. Identical
/// to `parse_resources(&Value::Array(events.to_vec()))` (same cross-event
/// dedupe key) without cloning the events into a wrapper array.
fn parse_resources_gated(events: &[&Value]) -> Vec<Value> {
    let mut merged = Vec::new();
    let mut seen = HashSet::new();
    for ev in events {
        if !resources_maybe_present(ev) {
            continue;
        }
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
    merged
}

pub fn collect_turn_reply(events: &[Value], baseline: i64) -> Option<Value> {
    collect_turn_reply_impl(events, baseline, true)
}

/// [`collect_turn_reply`] without cloning the turn events into the
/// result (`turn_events` is empty): identical `seq`/`text`/`resources`/
/// `choices`. For snapshot loops that re-collect on every history poll
/// and never read the cloned events.
pub fn collect_turn_reply_summary(events: &[Value], baseline: i64) -> Option<Value> {
    collect_turn_reply_impl(events, baseline, false)
}

fn collect_turn_reply_impl(
    events: &[Value],
    baseline: i64,
    include_turn_events: bool,
) -> Option<Value> {
    let mut ordered: Vec<&Value> = events.iter().filter(|e| e.is_object()).collect();
    ordered.sort_by_cached_key(|e| event_seq(e));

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

    let mut turn_events: Vec<&Value> = Vec::new();
    let mut texts: Vec<&str> = Vec::new();
    let mut choices: HashMap<String, Vec<String>> = HashMap::new();

    let mut pre_start = 0;
    for idx in (0..first_idx).rev() {
        if ordered[idx].get("event_name").and_then(|v| v.as_str()) == Some("message.user") {
            pre_start = idx + 1;
            break;
        }
    }
    for ev in &ordered[pre_start..first_idx] {
        if event_seq(ev) > baseline {
            if let Some(p) = ev.get("payload") {
                if widget_choices_maybe_present(p) {
                    choices.extend(extract_widget_choices(p));
                }
            }
            if ev.get("event_name").and_then(|v| v.as_str()) == Some("delta.presentation") {
                turn_events.push(ev);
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
            if widget_choices_maybe_present(p) {
                choices.extend(extract_widget_choices(p));
            }
        }
        if ev_name == "delta.presentation" {
            turn_events.push(ev);
        } else if is_reply(ev, baseline) {
            turn_events.push(ev);
            let txt = event_text_ref(ev).trim();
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
    let resources = parse_resources_gated(&turn_events);
    let turn_events: Vec<Value> = if include_turn_events {
        turn_events.into_iter().cloned().collect()
    } else {
        Vec::new()
    };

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
    snapshot: Option<Arc<DownloadedSnapshot>>,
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
            self.snapshot = Some(Arc::new(DownloadedSnapshot {
                buckets,
                recorded,
                leaves,
                unlisted,
            }));
        }
        self.snapshot.as_deref().expect("snapshot just built")
    }

    /// Fork sharing the built bucket snapshot (built now if needed),
    /// with fresh lookup memos. Replay prefetch renders messages in
    /// parallel through forks so the bucket scan still happens once
    /// while per-message candidate stats overlap.
    pub fn fork(&mut self) -> Self {
        self.snapshot();
        Self {
            download_dir: self.download_dir.clone(),
            session_id: self.session_id.clone(),
            snapshot: self.snapshot.clone(),
            memo_remote: HashMap::new(),
            memo_plain: HashMap::new(),
        }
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

/// Pick a free destination, avoiding destinations already reserved
/// for earlier entries in the same batch. Parallel downloads preassign
/// every destination before any transfer starts, so same-name
/// resources deterministically get `name`, `name-1`, ... in input
/// order instead of racing for one path.
fn unique_dest_reserved(
    dir: &Path,
    filename: &str,
    reserved: &mut HashSet<PathBuf>,
) -> Result<PathBuf, MusedError> {
    fs::create_dir_all(dir)?;
    let safe = safe_filename(filename, "attachment.bin");
    let candidate = dir.join(&safe);
    if !candidate.exists() && !reserved.contains(&candidate) {
        reserved.insert(candidate.clone());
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
        if !alt.exists() && !reserved.contains(&alt) {
            reserved.insert(alt.clone());
            return Ok(alt);
        }
    }
    let alt = dir.join(format!("{stem}-{}{ext}", Utc::now().timestamp()));
    reserved.insert(alt.clone());
    Ok(alt)
}

/// Prebuilt `fs.write` JSON body, reused across chunks of one upload.
/// Byte-identical to `serde_json::to_vec(&json!({path, data_base64,
/// overwrite, append, create_parent}))` (serde_json's default BTreeMap
/// key order is alphabetical; a unit test pins this). Per chunk the
/// only work is base64 `encode_slice` into the presized buffer — no
/// `Value` tree, no base64 `String`, no path clone. The base64
/// alphabet needs no JSON escaping; the path is escaped once via serde.
struct FsWriteBody {
    buf: Vec<u8>,
    prefix_append: Vec<u8>,
    prefix_no_append: Vec<u8>,
    suffix_overwrite: Vec<u8>,
    suffix_no_overwrite: Vec<u8>,
}

impl FsWriteBody {
    fn new(rel: &str, max_chunk: usize) -> Self {
        let path_json = serde_json::to_string(rel).unwrap_or_else(|_| "\"\"".to_string());
        let prefix = |append: bool| {
            format!(
                "{{\"append\":{},\"create_parent\":true,\"data_base64\":\"",
                append
            )
            .into_bytes()
        };
        let suffix = |overwrite: bool| {
            format!("\",\"overwrite\":{},\"path\":{}}}", overwrite, path_json).into_bytes()
        };
        let prefix_append = prefix(true);
        let prefix_no_append = prefix(false);
        let suffix_overwrite = suffix(true);
        let suffix_no_overwrite = suffix(false);
        let capacity =
            prefix_no_append.len() + max_chunk.div_ceil(3) * 4 + suffix_no_overwrite.len();
        Self {
            buf: Vec::with_capacity(capacity),
            prefix_append,
            prefix_no_append,
            suffix_overwrite,
            suffix_no_overwrite,
        }
    }

    fn build(&mut self, chunk: &[u8], overwrite: bool, append: bool) -> &[u8] {
        self.buf.clear();
        self.buf.extend_from_slice(if append {
            &self.prefix_append
        } else {
            &self.prefix_no_append
        });
        let encoded_len = chunk.len().div_ceil(3) * 4;
        let start = self.buf.len();
        self.buf.resize(start + encoded_len, 0);
        let written = base64::engine::general_purpose::STANDARD
            .encode_slice(chunk, &mut self.buf[start..start + encoded_len])
            .expect("presized base64 buffer");
        debug_assert_eq!(written, encoded_len);
        self.buf.extend_from_slice(if overwrite {
            &self.suffix_overwrite
        } else {
            &self.suffix_no_overwrite
        });
        &self.buf
    }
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
    let mut body = FsWriteBody::new(&rel, chunk_bytes);

    if raw.is_empty() {
        gw.request_body(
            "fs.write",
            None,
            Some(body.build(&[], overwrite, false)),
            None,
            Duration::from_secs(30),
        )
        .await?;
        chunks_sent = 1;
    } else {
        for chunk in raw.chunks(chunk_bytes) {
            let overwrite_chunk = chunks_sent == 0 && overwrite;
            let append = chunks_sent > 0;
            gw.request_body(
                "fs.write",
                None,
                Some(body.build(chunk, overwrite_chunk, append)),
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
/// Streams from disk chunk by chunk (never holds the whole file), so a
/// 16 MiB attachment costs one chunk of memory. Chunks still send
/// sequentially: appends to one remote path must stay ordered.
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
    let fname = local_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("upload.bin");
    let safe_name = safe_filename(fname, "upload.bin");
    let rel = match remote_path {
        Some(rp) => normalize_remote_path(rp)?,
        None => {
            let stamp = Utc::now().format("%Y%m%d-%H%M%S").to_string();
            let short_id = &Uuid::new_v4().simple().to_string()[..6];
            format!("workspace/uploads/{stamp}-{short_id}-{safe_name}")
        }
    };
    let mut file = fs::File::open(local_path)?;
    let mut buf = vec![0u8; DEFAULT_UPLOAD_CHUNK_BYTES];
    let mut body = FsWriteBody::new(&rel, DEFAULT_UPLOAD_CHUNK_BYTES);
    let mut chunks_sent = 0usize;
    let mut size_bytes = 0usize;
    loop {
        let mut filled = 0usize;
        while filled < buf.len() {
            let n = file.read(&mut buf[filled..])?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        if filled == 0 && chunks_sent > 0 {
            break;
        }
        let overwrite_chunk = chunks_sent == 0 && overwrite;
        let append = chunks_sent > 0;
        gw.request_body(
            "fs.write",
            None,
            Some(body.build(&buf[..filled], overwrite_chunk, append)),
            None,
            Duration::from_secs(30),
        )
        .await?;
        chunks_sent += 1;
        size_bytes += filled;
        if filled < buf.len() {
            break;
        }
    }
    Ok(json!({
        "remote_path": rel,
        "filename": safe_name,
        "mime_type": guess_mime_type(&safe_name),
        "size_bytes": size_bytes,
        "chunks": chunks_sent,
        "local_path": local_path.display().to_string(),
    }))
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
///
/// Destinations are preassigned sequentially in input order (same-name
/// collision leaves are deterministic), transfers then run with bounded
/// parallelism ([`MEDIA_DOWNLOAD_CONCURRENCY`]) over distinct destinations, and
/// results are returned in exact input order.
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
    let mut slots: Vec<Option<Value>> = (0..resources.len()).map(|_| None).collect();
    struct Job {
        idx: usize,
        entry: Value,
        rpath: String,
        dest: PathBuf,
    }
    let mut jobs: Vec<Job> = Vec::new();
    let mut reserved: HashSet<PathBuf> = HashSet::new();
    for (idx, res) in resources.iter().enumerate() {
        let mut entry = res.clone();
        let Some(obj) = entry.as_object_mut() else {
            slots[idx] = Some(entry);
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
            slots[idx] = Some(entry);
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
                slots[idx] = Some(entry);
                continue;
            }
        }
        let fname = obj
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("attachment.bin")
            .to_string();
        match unique_dest_reserved(&target_dir, &fname, &mut reserved) {
            Ok(dest) => jobs.push(Job {
                idx,
                entry,
                rpath,
                dest,
            }),
            Err(e) => {
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert("downloaded".into(), Value::Bool(false));
                    obj.insert("error".into(), Value::String(e.to_string()));
                }
                slots[idx] = Some(entry);
            }
        }
    }
    let mut done: Vec<(usize, Value)> = stream::iter(jobs.into_iter().map(|job| async move {
        let Job {
            idx,
            mut entry,
            rpath,
            dest,
        } = job;
        let result = download_file_bounded(gw, &rpath, &dest, Some(limit)).await;
        if let Some(obj) = entry.as_object_mut() {
            match result {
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
            }
        }
        (idx, entry)
    }))
    .buffer_unordered(MEDIA_DOWNLOAD_CONCURRENCY)
    .collect()
    .await;
    done.sort_by_key(|(idx, _)| *idx);
    for (idx, entry) in done {
        slots[idx] = Some(entry);
    }
    slots
        .into_iter()
        .map(|s| s.expect("every slot filled"))
        .collect()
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

#[cfg(test)]
mod dest_tests {
    use super::*;

    #[test]
    fn reserved_dests_are_deterministic_for_same_name_batch() {
        let dir = std::env::temp_dir().join(format!("mused-dest-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut reserved = HashSet::new();
        let a = unique_dest_reserved(&dir, "x.png", &mut reserved).unwrap();
        let b = unique_dest_reserved(&dir, "x.png", &mut reserved).unwrap();
        let c = unique_dest_reserved(&dir, "x.png", &mut reserved).unwrap();
        assert_eq!(a.file_name().unwrap(), "x.png");
        assert_eq!(b.file_name().unwrap(), "x-1.png");
        assert_eq!(c.file_name().unwrap(), "x-2.png");
        let _ = fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod fs_write_body_tests {
    use super::*;

    #[test]
    fn prebuilt_body_is_byte_identical_to_json_value_encoding() {
        let paths = [
            "workspace/uploads/bench.bin",
            "workspace/uploads/a b\"c\\d.bin",
            "workspace/uploads/\u{00fc}n\u{00ef}code-\u{6587}\u{4ef6}.bin",
        ];
        let chunks: Vec<Vec<u8>> = vec![
            Vec::new(),
            vec![1],
            vec![1, 2],
            vec![1, 2, 3],
            (0..DEFAULT_UPLOAD_CHUNK_BYTES)
                .map(|i| (i % 251) as u8)
                .collect(),
        ];
        for rel in paths {
            let mut body = FsWriteBody::new(rel, DEFAULT_UPLOAD_CHUNK_BYTES);
            for chunk in &chunks {
                for overwrite in [false, true] {
                    for append in [false, true] {
                        let expected = serde_json::to_vec(&json!({
                            "path": rel,
                            "data_base64": base64::engine::general_purpose::STANDARD.encode(chunk),
                            "overwrite": overwrite,
                            "append": append,
                            "create_parent": true,
                        }))
                        .unwrap();
                        assert_eq!(body.build(chunk, overwrite, append), expected.as_slice());
                    }
                }
            }
        }
    }
}
