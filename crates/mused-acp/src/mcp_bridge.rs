//! Client-neutral local MCP bridge (`stdio`, `http`, `sse`) and incremental
//! `` ```mused-tool-call `` streaming filter.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{oneshot, Mutex, Notify};
use tokio_util::sync::CancellationToken;
use url::Url;

use mused_core::config::{env_float, env_int, EnvMap};
use mused_core::VERSION;

use crate::local_fs::{is_workspace_tool, ConfinedWorkspaceFS};
use crate::protocol::FileEditToolCallContent;

pub const WORKSPACE_SERVER_NAME: &str = "workspace";
pub const TOOL_CALL_FENCE_TAG: &str = "mused-tool-call";
pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

pub const DEFAULT_MCP_TIMEOUT_SECS: f64 = 30.0;
pub const DEFAULT_MCP_DISCOVER_TIMEOUT_SECS: f64 = 15.0;
pub const DEFAULT_MCP_RESULT_MAX_CHARS: usize = 16_000;

/// Parsed tool call request extracted from a `` ```mused-tool-call `` fence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpCallRequest {
    pub server: String,
    pub tool: String,
    #[serde(default)]
    pub arguments: Value,
}

/// Structured outcome from executing a bridged local MCP or workspace tool.
#[derive(Debug, Clone)]
pub struct ToolCallResult {
    pub server: String,
    pub tool: String,
    pub text: String,
    pub is_error: bool,
    pub diff_content: Option<FileEditToolCallContent>,
}

impl ToolCallResult {
    pub fn qualified_name(&self) -> String {
        if self.server.is_empty() {
            return self.tool.clone();
        }
        let prefix = format!("{}.", self.server);
        if self.tool.starts_with(&prefix) {
            self.tool.clone()
        } else {
            format!("{}.{}", self.server, self.tool)
        }
    }
}

// ---------------------------------------------------------------------------
// Incremental `mused-tool-call` fence filter
// ---------------------------------------------------------------------------

pub fn normalize_tool_call(payload: &Value) -> Option<McpCallRequest> {
    let obj = payload.as_object()?;
    let mut server = obj
        .get("server")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .unwrap_or("")
        .to_string();

    let mut tool = obj
        .get("tool")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            obj.get("name")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })?
        .to_string();

    if server.is_empty() {
        if let Some((srv_part, tool_part)) = tool.split_once('.') {
            let s = srv_part.trim();
            let t = tool_part.trim();
            if !s.is_empty() && !t.is_empty() {
                server = s.to_string();
                tool = t.to_string();
            }
        }
    }

    if server == WORKSPACE_SERVER_NAME {
        if let Some(rest) = tool.strip_prefix(&format!("{WORKSPACE_SERVER_NAME}.")) {
            if rest.is_empty() {
                return None;
            }
            tool = rest.to_string();
        }
    }

    let raw_args = obj.get("arguments").or_else(|| obj.get("args"));
    let arguments = match raw_args {
        Some(Value::Object(m)) => Value::Object(m.clone()),
        _ => Value::Object(Map::new()),
    };

    Some(McpCallRequest {
        server,
        tool,
        arguments,
    })
}

fn collect_calls_from_value(val: &Value, out: &mut Vec<McpCallRequest>) {
    match val {
        Value::Object(_) => {
            if let Some(call) = normalize_tool_call(val) {
                out.push(call);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                if let Some(call) = normalize_tool_call(item) {
                    out.push(call);
                }
            }
        }
        _ => {}
    }
}

fn try_repair_tool_call_json(stripped: &str) -> Option<Value> {
    let mut cleaned = String::with_capacity(stripped.len() + 4);
    let mut stack: Vec<char> = Vec::new();
    let mut in_string = false;
    let mut escaped = false;
    let mut chars = stripped.chars().peekable();
    let mut extra_closing = 0usize;

    while let Some(c) = chars.next() {
        if in_string {
            cleaned.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => {
                in_string = true;
                cleaned.push(c);
            }
            '{' => {
                stack.push('}');
                cleaned.push(c);
            }
            '[' => {
                stack.push(']');
                cleaned.push(c);
            }
            '}' | ']' => {
                if stack.last() == Some(&c) {
                    stack.pop();
                    cleaned.push(c);
                } else {
                    extra_closing += 1;
                }
            }
            ',' => {
                let mut lookahead = chars.clone();
                let mut next_sig = None;
                for lc in lookahead.by_ref() {
                    if !lc.is_ascii_whitespace() {
                        next_sig = Some(lc);
                        break;
                    }
                }
                if !matches!(next_sig, Some('}' | ']')) {
                    cleaned.push(c);
                }
            }
            _ => cleaned.push(c),
        }
    }

    if in_string || stack.len() > 3 || extra_closing > 2 {
        return None;
    }
    while let Some(closer) = stack.pop() {
        cleaned.push(closer);
    }
    serde_json::from_str::<Value>(&cleaned).ok()
}

fn parse_tool_call_block_with_error(body: &str) -> (Vec<McpCallRequest>, Option<String>) {
    let stripped = body.trim();
    if stripped.is_empty() {
        return (Vec::new(), None);
    }

    let mut calls = Vec::new();
    let first_err = match serde_json::from_str::<Value>(stripped) {
        Ok(parsed) => {
            collect_calls_from_value(&parsed, &mut calls);
            if !calls.is_empty() {
                return (calls, None);
            }
            Some("JSON object did not contain a valid `tool` field".to_string())
        }
        Err(e) => Some(e.to_string()),
    };

    // Fallback 1: decode sequential JSON objects (JSONL inside one fence).
    let mut de = serde_json::Deserializer::from_str(stripped).into_iter::<Value>();
    while let Some(Ok(val)) = de.next() {
        collect_calls_from_value(&val, &mut calls);
    }
    if !calls.is_empty() {
        return (calls, None);
    }

    // Fallback 2: minimal structural repair (e.g. missing 1..3 trailing `}`/`]` or trailing comma
    // on large payloads like multi-KB `workspace.write_file` JSON blocks).
    if let Some(repaired) = try_repair_tool_call_json(stripped) {
        collect_calls_from_value(&repaired, &mut calls);
        if !calls.is_empty() {
            return (calls, None);
        }
    }

    (
        Vec::new(),
        Some(first_err.unwrap_or_else(|| "invalid JSON inside mused-tool-call block".to_string())),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OpenFenceMatch {
    fence_start: usize,
    after_tag: usize,
}

fn find_open_fence(line: &str) -> Option<OpenFenceMatch> {
    let mut search_from = 0usize;
    while let Some(rel) = line[search_from..].find("```") {
        let idx = search_from + rel;
        let after_ticks = &line[idx + 3..];
        let trimmed_ws = after_ticks.trim_start_matches([' ', '\t']);
        let ws_len = after_ticks.len() - trimmed_ws.len();
        if trimmed_ws.len() >= TOOL_CALL_FENCE_TAG.len()
            && trimmed_ws.is_char_boundary(TOOL_CALL_FENCE_TAG.len())
            && trimmed_ws[..TOOL_CALL_FENCE_TAG.len()].eq_ignore_ascii_case(TOOL_CALL_FENCE_TAG)
        {
            let after_tag_idx = idx + 3 + ws_len + TOOL_CALL_FENCE_TAG.len();
            let after_tag = &line[after_tag_idx..];
            let payload_start = after_tag
                .trim_start_matches([' ', '\t'])
                .trim_end_matches(['\r', ' ', '\t']);
            if payload_start.is_empty()
                || payload_start.starts_with('{')
                || payload_start.starts_with('[')
            {
                return Some(OpenFenceMatch {
                    fence_start: idx,
                    after_tag: after_tag_idx,
                });
            }
        }
        search_from = idx + 3;
    }
    None
}

/// Find the first closing `` ``` `` outside JSON double-quoted string literals.
fn find_closing_fence_outside_json_string(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_string {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            in_string = true;
            i += 1;
            continue;
        }
        if b == b'`' && bytes[i..].starts_with(b"```") {
            return Some(i);
        }
        i += 1;
    }
    None
}

fn is_close_fence(line: &str) -> bool {
    let trimmed = line
        .trim_end_matches('\r')
        .trim_matches(|c| c == ' ' || c == '\t');
    trimmed == "```"
}

fn trailing_fence_hold_start(rem: &str) -> Option<usize> {
    if rem.is_empty() {
        return None;
    }
    // Check from each backtick run in `rem` whether the suffix from that run could become
    // an opening `` ```mused-tool-call `` fence (multi-line or single-line JSON) once the
    // rest of the line or stream arrives.
    let bytes = rem.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'`' {
            let suffix = &rem[i..];
            if could_be_open_fence(suffix) {
                return Some(i);
            }
            while i < bytes.len() && bytes[i] == b'`' {
                i += 1;
            }
        } else {
            i += 1;
        }
    }
    None
}

fn could_be_open_fence(partial_line: &str) -> bool {
    if partial_line.is_empty() {
        return false;
    }
    let stripped = partial_line.trim_start_matches([' ', '\t']);
    if stripped.is_empty() {
        return true;
    }
    if "```".starts_with(stripped) {
        return true;
    }
    let Some(after_ticks) = stripped.strip_prefix("```") else {
        return false;
    };
    let after = after_ticks
        .trim_start_matches([' ', '\t'])
        .trim_end_matches('\r');
    if after.is_empty() {
        return true;
    }
    if after.len() <= TOOL_CALL_FENCE_TAG.len() {
        return TOOL_CALL_FENCE_TAG
            .as_bytes()
            .get(..after.len())
            .map(|prefix| prefix.eq_ignore_ascii_case(after.as_bytes()))
            .unwrap_or(false);
    }
    if !after.is_char_boundary(TOOL_CALL_FENCE_TAG.len())
        || !after[..TOOL_CALL_FENCE_TAG.len()].eq_ignore_ascii_case(TOOL_CALL_FENCE_TAG)
    {
        return false;
    }
    let remainder = after[TOOL_CALL_FENCE_TAG.len()..].trim_start_matches([' ', '\t']);
    remainder.is_empty() || remainder.starts_with('{') || remainder.starts_with('[')
}

/// Incremental streaming filter extracting `` ```mused-tool-call `` blocks across arbitrary splits.
#[derive(Debug, Default)]
pub struct ToolCallStreamFilter {
    pub calls: Vec<McpCallRequest>,
    pub parse_errors: Vec<String>,
    pub extracted_blocks: usize,
    in_block: bool,
    block_lines: String,
    pending: String,
    pop_cursor: usize,
}

impl ToolCallStreamFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_in_block(&self) -> bool {
        self.in_block
    }

    pub fn has_calls(&self) -> bool {
        !self.calls.is_empty()
    }

    pub fn has_parse_errors(&self) -> bool {
        !self.parse_errors.is_empty()
    }

    pub fn pop_calls(&mut self) -> Vec<McpCallRequest> {
        let out = self.calls[self.pop_cursor..].to_vec();
        self.pop_cursor = self.calls.len();
        out
    }

    fn finish_block(&mut self) {
        self.extracted_blocks += 1;
        let body = std::mem::take(&mut self.block_lines);
        let (parsed, err) = parse_tool_call_block_with_error(&body);
        self.calls.extend(parsed);
        if let Some(msg) = err {
            self.parse_errors.push(msg);
        }
        self.in_block = false;
    }

    fn process_non_block_line(&mut self, raw_line: &str, add_newline: bool, emitted: &mut String) {
        let mut rest = raw_line;
        let mut saw_fence = false;
        loop {
            let Some(m) = find_open_fence(rest) else {
                if saw_fence {
                    let trimmed_after = rest.trim_matches(['\r', ' ', '\t']);
                    if !trimmed_after.is_empty() {
                        emitted.push_str(trimmed_after);
                        if add_newline {
                            emitted.push('\n');
                        }
                    }
                } else {
                    emitted.push_str(rest);
                    if add_newline {
                        emitted.push('\n');
                    }
                }
                break;
            };
            saw_fence = true;
            let prose_before = rest[..m.fence_start].trim_end_matches([' ', '\t']);
            if !prose_before.is_empty() {
                emitted.push_str(prose_before);
                emitted.push('\n');
            }
            let payload_trimmed = rest[m.after_tag..].trim_start_matches([' ', '\t']);
            if payload_trimmed
                .trim_end_matches(['\r', ' ', '\t'])
                .is_empty()
            {
                self.in_block = true;
                self.block_lines.clear();
                break;
            }
            if let Some(close_idx) = find_closing_fence_outside_json_string(payload_trimmed) {
                self.block_lines.clear();
                self.block_lines.push_str(&payload_trimmed[..close_idx]);
                self.in_block = true;
                self.finish_block();
                rest = &payload_trimmed[close_idx + 3..];
                continue;
            }
            self.in_block = true;
            self.block_lines.clear();
            self.block_lines
                .push_str(payload_trimmed.trim_end_matches('\r'));
            self.block_lines.push('\n');
            break;
        }
    }

    /// Process one streamed text chunk and return safe visible prose.
    pub fn feed(&mut self, chunk: &str) -> String {
        if chunk.is_empty() {
            return String::new();
        }
        let mut buf = std::mem::take(&mut self.pending);
        buf.push_str(chunk);

        let mut emitted = String::new();
        let mut cursor = 0usize;
        while let Some(rel_nl) = buf[cursor..].find('\n') {
            let nl_idx = cursor + rel_nl;
            let raw_line = &buf[cursor..nl_idx];
            cursor = nl_idx + 1;

            if self.in_block {
                if is_close_fence(raw_line) {
                    self.finish_block();
                } else {
                    let trimmed_r = raw_line.trim_end_matches(['\r', ' ', '\t']);
                    if let Some(before_close) = trimmed_r.strip_suffix("```") {
                        let before_trim = before_close.trim_end();
                        if before_trim.ends_with('}') || before_trim.ends_with(']') {
                            self.block_lines.push_str(before_close);
                            self.block_lines.push('\n');
                            self.finish_block();
                            continue;
                        }
                    }
                    self.block_lines.push_str(raw_line);
                    self.block_lines.push('\n');
                }
            } else {
                self.process_non_block_line(raw_line, true, &mut emitted);
            }
        }

        let rem = &buf[cursor..];
        if !rem.is_empty() {
            if self.in_block {
                self.pending.push_str(rem);
            } else if let Some(hold_idx) = trailing_fence_hold_start(rem) {
                if hold_idx > 0 {
                    emitted.push_str(&rem[..hold_idx]);
                }
                self.pending.push_str(&rem[hold_idx..]);
            } else {
                emitted.push_str(rem);
            }
        }

        emitted
    }

    /// Flush any buffered trailing fragment at the end of a stream.
    pub fn flush(&mut self) -> String {
        if self.in_block {
            if !self.pending.is_empty() {
                let tail = std::mem::take(&mut self.pending);
                if !is_close_fence(&tail) {
                    let trimmed_r = tail.trim_end_matches(['\r', ' ', '\t']);
                    if let Some(before_close) = trimmed_r.strip_suffix("```") {
                        self.block_lines.push_str(before_close);
                    } else {
                        self.block_lines.push_str(&tail);
                    }
                }
            }
            self.finish_block();
            return String::new();
        }
        if self.pending.is_empty() {
            return String::new();
        }
        let tail = std::mem::take(&mut self.pending);
        let mut emitted = String::new();
        self.process_non_block_line(&tail, false, &mut emitted);
        if self.in_block {
            self.finish_block();
        }
        emitted
    }
}

/// Extract all `` ```mused-tool-call `` tool calls from complete text.
pub fn extract_mcp_calls(text: &str) -> Vec<McpCallRequest> {
    if text.is_empty() {
        return Vec::new();
    }
    let mut flt = ToolCallStreamFilter::new();
    let _ = flt.feed(text);
    let _ = flt.flush();
    flt.calls
}

// ---------------------------------------------------------------------------
// External MCP server spec normalization
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpServerSpec {
    Stdio {
        name: String,
        command: String,
        args: Vec<String>,
        env: BTreeMap<String, String>,
    },
    Http {
        name: String,
        url: String,
        headers: BTreeMap<String, String>,
    },
    Sse {
        name: String,
        url: String,
        headers: BTreeMap<String, String>,
    },
}

impl McpServerSpec {
    pub fn name(&self) -> &str {
        match self {
            McpServerSpec::Stdio { name, .. }
            | McpServerSpec::Http { name, .. }
            | McpServerSpec::Sse { name, .. } => name,
        }
    }
}

fn extract_kv_pairs(raw: Option<&Value>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let Some(val) = raw else {
        return out;
    };
    if let Some(obj) = val.as_object() {
        for (k, v) in obj {
            let key = k.trim();
            if !key.is_empty() {
                let s = v
                    .as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| v.to_string());
                out.insert(key.to_string(), s);
            }
        }
    } else if let Some(arr) = val.as_array() {
        for item in arr {
            if let Some(obj) = item.as_object() {
                if let Some(key) = obj
                    .get("name")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let val_str = obj
                        .get("value")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    out.insert(key.to_string(), val_str);
                }
            }
        }
    }
    out
}

pub fn normalize_mcp_server_spec(spec: &Value) -> Option<McpServerSpec> {
    let obj = spec.as_object()?;
    let name = obj.get("name")?.as_str()?.trim().to_string();
    if name.is_empty() {
        return None;
    }

    let mut raw_type = obj
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if raw_type == "streamable-http" || raw_type == "streamable_http" {
        raw_type = "http".to_string();
    }
    if raw_type.is_empty() {
        if obj
            .get("command")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.trim().is_empty())
        {
            raw_type = "stdio".to_string();
        } else if let Some(u) = obj.get("url").and_then(|v| v.as_str()) {
            let is_sse = Url::parse(u)
                .ok()
                .is_some_and(|parsed| parsed.path().trim_end_matches('/').ends_with("/sse"));
            raw_type = if is_sse { "sse" } else { "http" }.to_string();
        }
    }

    match raw_type.as_str() {
        "stdio" => {
            let command = obj.get("command")?.as_str()?.trim().to_string();
            if command.is_empty() {
                return None;
            }
            let args = obj
                .get("args")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default();
            let env = extract_kv_pairs(obj.get("env"));
            Some(McpServerSpec::Stdio {
                name,
                command,
                args,
                env,
            })
        }
        "http" => {
            let url = obj.get("url")?.as_str()?.trim().to_string();
            if url.is_empty() {
                return None;
            }
            let headers = extract_kv_pairs(obj.get("headers"));
            Some(McpServerSpec::Http { name, url, headers })
        }
        "sse" => {
            let url = obj.get("url")?.as_str()?.trim().to_string();
            if url.is_empty() {
                return None;
            }
            let headers = extract_kv_pairs(obj.get("headers"));
            Some(McpServerSpec::Sse { name, url, headers })
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// MCP JSON-RPC Helpers & External Clients (Stdio, HTTP, SSE)
// ---------------------------------------------------------------------------

fn format_mcp_tool_result(result: &Value) -> (String, bool) {
    let Some(obj) = result.as_object() else {
        return (
            if result.is_null() {
                String::new()
            } else {
                result.to_string()
            },
            false,
        );
    };
    let is_error = obj
        .get("isError")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let mut parts = Vec::new();
    match obj.get("content") {
        Some(Value::Array(blocks)) => {
            for block in blocks {
                if let Some(bobj) = block.as_object() {
                    let btype = bobj
                        .get("type")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_ascii_lowercase();
                    match btype.as_str() {
                        "text" => {
                            parts.push(
                                bobj.get("text")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("")
                                    .to_string(),
                            );
                        }
                        "image" => {
                            let mime = bobj
                                .get("mimeType")
                                .and_then(|v| v.as_str())
                                .unwrap_or("image/*");
                            let len = bobj
                                .get("data")
                                .and_then(|v| v.as_str())
                                .map(str::len)
                                .unwrap_or(0);
                            parts.push(format!("[image: {mime}, {len} base64 chars]"));
                        }
                        "audio" => {
                            let mime = bobj
                                .get("mimeType")
                                .and_then(|v| v.as_str())
                                .unwrap_or("audio/*");
                            parts.push(format!("[audio: {mime}]"));
                        }
                        "resource" => {
                            if let Some(res) = bobj.get("resource").and_then(|v| v.as_object()) {
                                if let Some(t) = res.get("text").and_then(|v| v.as_str()) {
                                    parts.push(t.to_string());
                                } else {
                                    let uri = res
                                        .get("uri")
                                        .and_then(|v| v.as_str())
                                        .unwrap_or("resource");
                                    parts.push(format!("[resource: {uri}]"));
                                }
                            }
                        }
                        _ => parts.push(block.to_string()),
                    }
                } else {
                    parts.push(block.to_string());
                }
            }
        }
        Some(Value::String(s)) => parts.push(s.clone()),
        _ => {}
    }

    if parts.is_empty() {
        if let Some(sc) = obj.get("structuredContent") {
            if !sc.is_null() {
                if let Ok(pretty) = serde_json::to_string_pretty(sc) {
                    parts.push(pretty);
                }
            }
        }
    }

    (parts.join("\n"), is_error)
}

fn parse_sse_json_messages(body: &str) -> Vec<Value> {
    let mut messages = Vec::new();
    let mut data_lines: Vec<String> = Vec::new();

    let flush = |data_lines: &mut Vec<String>, messages: &mut Vec<Value>| {
        if data_lines.is_empty() {
            return;
        }
        let raw = data_lines.join("\n");
        data_lines.clear();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
            match parsed {
                Value::Object(_) => messages.push(parsed),
                Value::Array(arr) => {
                    for item in arr {
                        if item.is_object() {
                            messages.push(item);
                        }
                    }
                }
                _ => {}
            }
        }
    };

    for line in body.lines() {
        if line.is_empty() {
            flush(&mut data_lines, &mut messages);
            continue;
        }
        if line.starts_with(':') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("data:") {
            data_lines.push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
        }
    }
    flush(&mut data_lines, &mut messages);
    messages
}

fn extract_jsonrpc_result(msg: &Value) -> Result<Value, String> {
    if let Some(err) = msg.get("error").filter(|v| !v.is_null()) {
        if let Some(obj) = err.as_object() {
            let code = obj.get("code").cloned().unwrap_or(json!("unknown"));
            let message = obj
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("Unknown MCP error");
            return Err(format!("MCP error {code}: {message}"));
        }
        return Err(format!("MCP error: {err}"));
    }
    Ok(msg.get("result").cloned().unwrap_or(Value::Null))
}

#[async_trait]
pub trait McpClient: Send + Sync {
    fn transport(&self) -> &'static str;
    async fn list_tools(&self, timeout: Duration) -> Result<Vec<Value>, String>;
    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String>;
    async fn close(&self);
}

// ---------------------------------------------------------------------------
// StdioMcpClient (full-duplex multiplexed JSON-RPC over stdin/stdout)
// ---------------------------------------------------------------------------

type PendingStdioReplies = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>>;

struct StdioProcHandle {
    child: Mutex<Child>,
    stdin: Mutex<ChildStdin>,
    pending: PendingStdioReplies,
    alive: Arc<AtomicBool>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
    stdout_task: tokio::task::JoinHandle<()>,
    stderr_task: tokio::task::JoinHandle<()>,
    initialized: AtomicBool,
}

impl StdioProcHandle {
    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn write_line(&self, name: &str, msg: &Value) -> Result<(), String> {
        let mut raw = serde_json::to_string(msg).map_err(|e| e.to_string())?;
        raw.push('\n');
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(raw.as_bytes())
            .await
            .map_err(|e| format!("Failed writing to stdio MCP server '{name}': {e}"))?;
        stdin
            .flush()
            .await
            .map_err(|e| format!("Failed flushing stdio MCP server '{name}': {e}"))?;
        Ok(())
    }

    async fn send_request(
        &self,
        name: &str,
        req_id: u64,
        msg: &Value,
        method: &str,
        timeout: Duration,
    ) -> Result<Value, String> {
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(req_id, tx);

        if let Err(err) = self.write_line(name, msg).await {
            self.pending.lock().await.remove(&req_id);
            return Err(err);
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => {
                self.pending.lock().await.remove(&req_id);
                let tail: Vec<String> = self.stderr_tail.lock().await.iter().cloned().collect();
                let suffix = if tail.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", tail.join("; "))
                };
                Err(format!(
                    "Stdio MCP server '{name}' exited before replying to '{method}'{suffix}"
                ))
            }
            Err(_) => {
                self.pending.lock().await.remove(&req_id);
                Err(format!(
                    "Timed out waiting for '{method}' from stdio MCP server '{name}'"
                ))
            }
        }
    }

    async fn shutdown(&self) {
        self.alive.store(false, Ordering::SeqCst);
        self.stdout_task.abort();
        self.stderr_task.abort();
        let mut pending = self.pending.lock().await;
        for (_, tx) in pending.drain() {
            let _ = tx.send(Err("Stdio MCP server closed".to_string()));
        }
        let mut child = self.child.lock().await;
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
}

pub struct StdioMcpClient {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<PathBuf>,
    next_id: AtomicU64,
    init_lock: Mutex<()>,
    proc: Mutex<Option<Arc<StdioProcHandle>>>,
}

impl StdioMcpClient {
    pub fn new(
        name: impl Into<String>,
        command: impl Into<String>,
        args: Vec<String>,
        env: BTreeMap<String, String>,
        cwd: Option<PathBuf>,
    ) -> Self {
        Self {
            name: name.into(),
            command: command.into(),
            args,
            env,
            cwd,
            next_id: AtomicU64::new(1),
            init_lock: Mutex::new(()),
            proc: Mutex::new(None),
        }
    }

    async fn ensure_handle(&self, timeout: Duration) -> Result<Arc<StdioProcHandle>, String> {
        // Fast path: already spawned, alive, and initialized — zero contention across concurrent calls.
        {
            let guard = self.proc.lock().await;
            if let Some(ref handle) = *guard {
                if handle.is_alive() && handle.initialized.load(Ordering::SeqCst) {
                    return Ok(Arc::clone(handle));
                }
            }
        }

        let _init_guard = self.init_lock.lock().await;
        {
            let guard = self.proc.lock().await;
            if let Some(ref handle) = *guard {
                if handle.is_alive() && handle.initialized.load(Ordering::SeqCst) {
                    return Ok(Arc::clone(handle));
                }
            }
        }

        // Clean up any dead prior process handle before respawning.
        if let Some(old) = self.proc.lock().await.take() {
            old.shutdown().await;
        }

        let mut cmd = Command::new(&self.command);
        cmd.args(&self.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .envs(&self.env);
        if let Some(ref c) = self.cwd {
            cmd.current_dir(c);
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("Failed to start stdio MCP server '{}': {e}", self.name))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| format!("Stdio MCP server '{}' stdin unavailable", self.name))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| format!("Stdio MCP server '{}' stdout unavailable", self.name))?;
        let stderr = child.stderr.take();

        let stderr_tail = Arc::new(Mutex::new(VecDeque::with_capacity(20)));
        let tail_clone = Arc::clone(&stderr_tail);
        let stderr_task = tokio::spawn(async move {
            if let Some(se) = stderr {
                let mut reader = BufReader::new(se);
                let mut line = String::new();
                while let Ok(n) = reader.read_line(&mut line).await {
                    if n == 0 {
                        break;
                    }
                    let trimmed = line.trim().to_string();
                    line.clear();
                    if !trimmed.is_empty() {
                        let mut q = tail_clone.lock().await;
                        if q.len() >= 20 {
                            q.pop_front();
                        }
                        q.push_back(trimmed);
                    }
                }
            }
        });

        let pending: PendingStdioReplies = Arc::new(Mutex::new(HashMap::new()));
        let alive = Arc::new(AtomicBool::new(true));
        let pending_reader = Arc::clone(&pending);
        let alive_reader = Arc::clone(&alive);
        let tail_reader = Arc::clone(&stderr_tail);
        let srv_name = self.name.clone();
        let stdout_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let err_reason: String = loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => {
                        let tail: Vec<String> = tail_reader.lock().await.iter().cloned().collect();
                        let suffix = if tail.is_empty() {
                            String::new()
                        } else {
                            format!(" ({})", tail.join("; "))
                        };
                        break format!("Stdio MCP server '{srv_name}' exited{suffix}");
                    }
                    Err(e) => {
                        break format!("Read error from stdio MCP server '{srv_name}': {e}");
                    }
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                            if let Some(id) = parsed.get("id").and_then(|v| v.as_u64()) {
                                if let Some(tx) = pending_reader.lock().await.remove(&id) {
                                    let _ = tx.send(extract_jsonrpc_result(&parsed));
                                }
                            }
                        }
                    }
                }
            };
            alive_reader.store(false, Ordering::SeqCst);
            let mut map = pending_reader.lock().await;
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(err_reason.clone()));
            }
        });

        let handle = Arc::new(StdioProcHandle {
            child: Mutex::new(child),
            stdin: Mutex::new(stdin),
            pending,
            alive,
            stderr_tail,
            stdout_task,
            stderr_task,
            initialized: AtomicBool::new(false),
        });

        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let init_msg = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": { "name": "mused", "version": VERSION }
            }
        });
        if let Err(err) = handle
            .send_request(&self.name, req_id, &init_msg, "initialize", timeout)
            .await
        {
            handle.shutdown().await;
            return Err(err);
        }
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {}
        });
        let _ = handle.write_line(&self.name, &notif).await;
        handle.initialized.store(true, Ordering::SeqCst);
        *self.proc.lock().await = Some(Arc::clone(&handle));
        Ok(handle)
    }

    async fn request(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, String> {
        let handle = self.ensure_handle(timeout).await?;
        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let msg = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        });
        handle
            .send_request(&self.name, req_id, &msg, method, timeout)
            .await
    }
}

#[async_trait]
impl McpClient for StdioMcpClient {
    fn transport(&self) -> &'static str {
        "stdio"
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Vec<Value>, String> {
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = HashSet::new();
        loop {
            let params = match cursor {
                Some(ref c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let res = self.request("tools/list", params, timeout).await?;
            if let Some(arr) = res.get("tools").and_then(|v| v.as_array()) {
                for item in arr {
                    if item.get("name").and_then(|v| v.as_str()).is_some() {
                        tools.push(item.clone());
                    }
                }
            }
            match res
                .get("nextCursor")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                Some(next) if seen.insert(next.to_string()) => cursor = Some(next.to_string()),
                _ => break,
            }
        }
        Ok(tools)
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String> {
        let args = if arguments.is_object() {
            arguments.clone()
        } else {
            json!({})
        };
        let res = self
            .request(
                "tools/call",
                json!({ "name": tool_name, "arguments": args }),
                timeout,
            )
            .await?;
        Ok(format_mcp_tool_result(&res))
    }

    async fn close(&self) {
        if let Some(handle) = self.proc.lock().await.take() {
            handle.shutdown().await;
        }
    }
}

// ---------------------------------------------------------------------------
// HttpMcpClient (Streamable HTTP)
// ---------------------------------------------------------------------------

struct HttpSessionState {
    initialized: bool,
    session_id: Option<String>,
    protocol_version: Option<String>,
}

pub struct HttpMcpClient {
    pub name: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    client: reqwest::Client,
    next_id: AtomicU64,
    init_lock: Mutex<()>,
    state: Mutex<HttpSessionState>,
}

impl HttpMcpClient {
    pub fn new(
        name: impl Into<String>,
        url: impl Into<String>,
        headers: BTreeMap<String, String>,
    ) -> Self {
        Self {
            name: name.into(),
            url: url.into(),
            headers,
            client: reqwest::Client::new(),
            next_id: AtomicU64::new(1),
            init_lock: Mutex::new(()),
            state: Mutex::new(HttpSessionState {
                initialized: false,
                session_id: None,
                protocol_version: None,
            }),
        }
    }

    async fn post_jsonrpc(
        &self,
        payload: &Value,
        expect_id: Option<u64>,
        timeout: Duration,
    ) -> Result<Value, String> {
        let (sid, pver) = {
            let st = self.state.lock().await;
            (st.session_id.clone(), st.protocol_version.clone())
        };
        let mut req = self
            .client
            .post(&self.url)
            .timeout(timeout)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }
        if let Some(s) = sid {
            req = req.header("Mcp-Session-Id", s);
        }
        if let Some(pv) = pver {
            req = req.header("MCP-Protocol-Version", pv);
        }

        let resp = req
            .json(payload)
            .send()
            .await
            .map_err(|e| format!("HTTP MCP request to '{}' failed: {e}", self.name))?;

        if let Some(new_sid) = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
        {
            self.state.lock().await.session_id = Some(new_sid);
        }

        let status = resp.status();
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let body_text = resp.text().await.unwrap_or_default();

        if status.as_u16() >= 400 {
            let snippet: String = body_text.trim().chars().take(300).collect();
            return Err(format!(
                "HTTP MCP server '{}' returned {}: {snippet}",
                self.name,
                status.as_u16()
            ));
        }

        let Some(eid) = expect_id else {
            return Ok(Value::Null);
        };
        if status.as_u16() == 202 || body_text.trim().is_empty() {
            return Err(format!(
                "HTTP MCP server '{}' returned an empty response (HTTP {}) for request id {eid}",
                self.name,
                status.as_u16()
            ));
        }

        if content_type.contains("text/event-stream") {
            for msg in parse_sse_json_messages(&body_text) {
                if msg.get("id").and_then(|v| v.as_u64()) == Some(eid) {
                    return extract_jsonrpc_result(&msg);
                }
            }
            return Err(format!(
                "HTTP MCP server '{}' SSE response missing reply for id {eid}",
                self.name
            ));
        }

        let parsed: Value = serde_json::from_str(&body_text)
            .map_err(|e| format!("Invalid JSON from HTTP MCP server '{}': {e}", self.name))?;
        if let Some(arr) = parsed.as_array() {
            for item in arr {
                if item.get("id").and_then(|v| v.as_u64()) == Some(eid) {
                    return extract_jsonrpc_result(item);
                }
            }
            return Err(format!(
                "HTTP MCP server '{}' batch response missing reply for id {eid}",
                self.name
            ));
        }
        extract_jsonrpc_result(&parsed)
    }

    async fn ensure_initialized(&self, timeout: Duration) -> Result<(), String> {
        if self.state.lock().await.initialized {
            return Ok(());
        }
        let _init_guard = self.init_lock.lock().await;
        if self.state.lock().await.initialized {
            return Ok(());
        }
        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let init_payload = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": { "name": "mused", "version": VERSION }
            }
        });
        let res = self
            .post_jsonrpc(&init_payload, Some(req_id), timeout)
            .await?;
        let pver = res
            .get("protocolVersion")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        {
            let mut st = self.state.lock().await;
            if let Some(pv) = pver {
                st.protocol_version = Some(pv);
            }
            st.initialized = true;
        }
        let _ = self
            .post_jsonrpc(
                &json!({ "jsonrpc": "2.0", "method": "notifications/initialized", "params": {} }),
                None,
                timeout,
            )
            .await;
        Ok(())
    }
}

#[async_trait]
impl McpClient for HttpMcpClient {
    fn transport(&self) -> &'static str {
        "http"
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Vec<Value>, String> {
        self.ensure_initialized(timeout).await?;
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = HashSet::new();
        loop {
            let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
            let params = match cursor {
                Some(ref c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let res = self
                .post_jsonrpc(
                    &json!({ "jsonrpc": "2.0", "id": req_id, "method": "tools/list", "params": params }),
                    Some(req_id),
                    timeout,
                )
                .await?;
            if let Some(arr) = res.get("tools").and_then(|v| v.as_array()) {
                for item in arr {
                    if item.get("name").and_then(|v| v.as_str()).is_some() {
                        tools.push(item.clone());
                    }
                }
            }
            match res
                .get("nextCursor")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                Some(next) if seen.insert(next.to_string()) => cursor = Some(next.to_string()),
                _ => break,
            }
        }
        Ok(tools)
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String> {
        self.ensure_initialized(timeout).await?;
        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let args = if arguments.is_object() {
            arguments.clone()
        } else {
            json!({})
        };
        let res = self
            .post_jsonrpc(
                &json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "tools/call",
                    "params": { "name": tool_name, "arguments": args }
                }),
                Some(req_id),
                timeout,
            )
            .await?;
        Ok(format_mcp_tool_result(&res))
    }

    async fn close(&self) {
        let mut st = self.state.lock().await;
        st.initialized = false;
        st.session_id = None;
    }
}

// ---------------------------------------------------------------------------
// SseMcpClient (Legacy HTTP+SSE with automatic re-initialize on stream drop)
// ---------------------------------------------------------------------------

struct SseShared {
    post_url: Mutex<Option<String>>,
    stream_error: Mutex<Option<String>>,
    endpoint_notify: Notify,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>,
    initialized: AtomicBool,
    stream_alive: AtomicBool,
    closed: AtomicBool,
}

impl SseShared {
    async fn fail_all(&self, msg: String) {
        self.initialized.store(false, Ordering::SeqCst);
        self.stream_alive.store(false, Ordering::SeqCst);
        *self.post_url.lock().await = None;
        *self.stream_error.lock().await = Some(msg.clone());
        self.endpoint_notify.notify_waiters();
        let mut pending = self.pending.lock().await;
        for (_, tx) in pending.drain() {
            let _ = tx.send(Err(msg.clone()));
        }
    }
}

pub struct SseMcpClient {
    pub name: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    client: reqwest::Client,
    next_id: AtomicU64,
    shared: Arc<SseShared>,
    reader_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    init_lock: Mutex<()>,
}

impl SseMcpClient {
    pub fn new(
        name: impl Into<String>,
        url: impl Into<String>,
        headers: BTreeMap<String, String>,
    ) -> Self {
        Self {
            name: name.into(),
            url: url.into(),
            headers,
            client: reqwest::Client::new(),
            next_id: AtomicU64::new(1),
            shared: Arc::new(SseShared {
                post_url: Mutex::new(None),
                stream_error: Mutex::new(None),
                endpoint_notify: Notify::new(),
                pending: Mutex::new(HashMap::new()),
                initialized: AtomicBool::new(false),
                stream_alive: AtomicBool::new(false),
                closed: AtomicBool::new(false),
            }),
            reader_task: Mutex::new(None),
            init_lock: Mutex::new(()),
        }
    }

    fn needs_initialize(&self) -> bool {
        !self.shared.initialized.load(Ordering::SeqCst)
            || !self.shared.stream_alive.load(Ordering::SeqCst)
    }

    async fn ensure_stream(&self, timeout: Duration) -> Result<String, String> {
        if !self.shared.stream_alive.load(Ordering::SeqCst) {
            let mut task_guard = self.reader_task.lock().await;
            if !self.shared.stream_alive.load(Ordering::SeqCst) {
                if let Some(old) = task_guard.take() {
                    old.abort();
                }
                self.shared.closed.store(false, Ordering::SeqCst);
                *self.shared.stream_error.lock().await = None;
                *self.shared.post_url.lock().await = None;

                let shared = Arc::clone(&self.shared);
                let client = self.client.clone();
                let url = self.url.clone();
                let headers = self.headers.clone();
                let name = self.name.clone();

                let handle = tokio::spawn(async move {
                    let mut req = client.get(&url).header("Accept", "text/event-stream");
                    for (k, v) in &headers {
                        req = req.header(k, v);
                    }
                    let resp = match req.send().await {
                        Ok(r) => r,
                        Err(e) => {
                            if !shared.closed.load(Ordering::SeqCst) {
                                shared
                                    .fail_all(format!("SSE MCP server '{name}' connect error: {e}"))
                                    .await;
                            }
                            return;
                        }
                    };
                    if resp.status().as_u16() >= 400 {
                        let code = resp.status().as_u16();
                        let body = resp.text().await.unwrap_or_default();
                        if !shared.closed.load(Ordering::SeqCst) {
                            shared
                                .fail_all(format!(
                                    "SSE MCP server '{name}' returned {code}: {}",
                                    body.chars().take(300).collect::<String>()
                                ))
                                .await;
                        }
                        return;
                    }

                    shared.stream_alive.store(true, Ordering::SeqCst);
                    let mut stream = resp.bytes_stream();
                    let mut buf = String::new();
                    let mut event_name = String::new();
                    let mut data_lines: Vec<String> = Vec::new();

                    async fn handle_sse_event(
                        ev_name: &str,
                        data: &str,
                        base_url: &str,
                        shared: &SseShared,
                    ) {
                        let clean_ev = if ev_name.trim().is_empty() {
                            "message".to_string()
                        } else {
                            ev_name.trim().to_ascii_lowercase()
                        };
                        let payload_text = data.trim();
                        if payload_text.is_empty() {
                            return;
                        }
                        if clean_ev == "endpoint" {
                            let resolved = Url::parse(base_url)
                                .and_then(|b| b.join(payload_text))
                                .map(|u| u.to_string())
                                .unwrap_or_else(|_| payload_text.to_string());
                            *shared.post_url.lock().await = Some(resolved);
                            shared.endpoint_notify.notify_waiters();
                            return;
                        }
                        if clean_ev == "message"
                            || payload_text.starts_with('{')
                            || payload_text.starts_with('[')
                        {
                            if let Ok(parsed) = serde_json::from_str::<Value>(payload_text) {
                                let items = match parsed {
                                    Value::Array(arr) => arr,
                                    other => vec![other],
                                };
                                for item in items {
                                    if let Some(id) = item.get("id").and_then(|v| v.as_u64()) {
                                        if let Some(tx) = shared.pending.lock().await.remove(&id) {
                                            let _ = tx.send(Ok(item));
                                        }
                                    }
                                }
                            }
                        }
                    }

                    while let Some(chunk_res) = stream.next().await {
                        let bytes = match chunk_res {
                            Ok(b) => b,
                            Err(e) => {
                                if !shared.closed.load(Ordering::SeqCst) {
                                    shared
                                        .fail_all(format!(
                                            "SSE MCP server '{name}' stream error: {e}"
                                        ))
                                        .await;
                                }
                                return;
                            }
                        };
                        buf.push_str(&String::from_utf8_lossy(&bytes));
                        while let Some(nl) = buf.find('\n') {
                            let line = buf[..nl].trim_end_matches('\r').to_string();
                            buf.drain(..=nl);
                            if line.is_empty() {
                                if !data_lines.is_empty() {
                                    let joined = data_lines.join("\n");
                                    data_lines.clear();
                                    let ev = std::mem::take(&mut event_name);
                                    handle_sse_event(&ev, &joined, &url, &shared).await;
                                } else {
                                    event_name.clear();
                                }
                                continue;
                            }
                            if line.starts_with(':') {
                                continue;
                            }
                            if let Some(ev) = line.strip_prefix("event:") {
                                event_name = ev.trim().to_string();
                            } else if let Some(d) = line.strip_prefix("data:") {
                                data_lines.push(d.strip_prefix(' ').unwrap_or(d).to_string());
                            }
                        }
                    }

                    if !data_lines.is_empty() {
                        let joined = data_lines.join("\n");
                        handle_sse_event(&event_name, &joined, &url, &shared).await;
                    }
                    if !shared.closed.load(Ordering::SeqCst) {
                        shared
                            .fail_all(format!("SSE MCP server '{name}' stream closed"))
                            .await;
                    }
                });
                *task_guard = Some(handle);
            }
        }

        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(url) = self.shared.post_url.lock().await.clone() {
                return Ok(url);
            }
            if let Some(err) = self.shared.stream_error.lock().await.clone() {
                return Err(err);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(format!(
                    "Timed out waiting for endpoint event from SSE MCP server '{}'",
                    self.name
                ));
            }
            let notified = self.shared.endpoint_notify.notified();
            let _ = tokio::time::timeout(deadline - now, notified).await;
        }
    }

    async fn send_request_raw(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, String> {
        let post_url = self.ensure_stream(timeout).await?;
        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        });

        let (tx, rx) = oneshot::channel();
        self.shared.pending.lock().await.insert(req_id, tx);

        let mut req = self
            .client
            .post(&post_url)
            .timeout(timeout)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }

        let resp = match req.json(&payload).send().await {
            Ok(r) => r,
            Err(e) => {
                self.shared.pending.lock().await.remove(&req_id);
                return Err(format!("SSE MCP POST to '{}' failed: {e}", self.name));
            }
        };

        let status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let body = resp.text().await.unwrap_or_default();

        if status >= 400 {
            self.shared.pending.lock().await.remove(&req_id);
            return Err(format!(
                "SSE MCP server '{}' POST returned {status}: {}",
                self.name,
                body.chars().take(300).collect::<String>()
            ));
        }

        // Some servers reply directly in the POST body instead of over SSE.
        if status == 200 && content_type.contains("application/json") && !body.trim().is_empty() {
            if let Ok(direct) = serde_json::from_str::<Value>(&body) {
                if direct.get("result").is_some() || direct.get("error").is_some() {
                    self.shared.pending.lock().await.remove(&req_id);
                    return extract_jsonrpc_result(&direct);
                }
            }
        }

        let res = tokio::time::timeout(timeout, rx).await;
        self.shared.pending.lock().await.remove(&req_id);
        match res {
            Ok(Ok(Ok(msg))) => extract_jsonrpc_result(&msg),
            Ok(Ok(Err(e))) => Err(e),
            Ok(Err(_)) => Err(format!("SSE MCP server '{}' channel closed", self.name)),
            Err(_) => Err(format!(
                "Timed out waiting for '{method}' from SSE MCP server '{}'",
                self.name
            )),
        }
    }

    async fn ensure_initialized(&self, timeout: Duration) -> Result<(), String> {
        if !self.needs_initialize() {
            return Ok(());
        }
        let _guard = self.init_lock.lock().await;
        if !self.needs_initialize() {
            return Ok(());
        }
        let _ = self
            .send_request_raw(
                "initialize",
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": { "name": "mused", "version": VERSION }
                }),
                timeout,
            )
            .await?;
        if let Some(post_url) = self.shared.post_url.lock().await.clone() {
            let mut req = self
                .client
                .post(&post_url)
                .timeout(timeout)
                .header("Content-Type", "application/json");
            for (k, v) in &self.headers {
                req = req.header(k, v);
            }
            let _ = req
                .json(&json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/initialized",
                    "params": {}
                }))
                .send()
                .await;
        }
        self.shared.initialized.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl McpClient for SseMcpClient {
    fn transport(&self) -> &'static str {
        "sse"
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Vec<Value>, String> {
        self.ensure_initialized(timeout).await?;
        let mut tools = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = HashSet::new();
        loop {
            let params = match cursor {
                Some(ref c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let res = self.send_request_raw("tools/list", params, timeout).await?;
            if let Some(arr) = res.get("tools").and_then(|v| v.as_array()) {
                for item in arr {
                    if item.get("name").and_then(|v| v.as_str()).is_some() {
                        tools.push(item.clone());
                    }
                }
            }
            match res
                .get("nextCursor")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
            {
                Some(next) if seen.insert(next.to_string()) => cursor = Some(next.to_string()),
                _ => break,
            }
        }
        Ok(tools)
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String> {
        self.ensure_initialized(timeout).await?;
        let args = if arguments.is_object() {
            arguments.clone()
        } else {
            json!({})
        };
        let res = self
            .send_request_raw(
                "tools/call",
                json!({ "name": tool_name, "arguments": args }),
                timeout,
            )
            .await?;
        Ok(format_mcp_tool_result(&res))
    }

    async fn close(&self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.initialized.store(false, Ordering::SeqCst);
        self.shared.stream_alive.store(false, Ordering::SeqCst);
        *self.shared.post_url.lock().await = None;
        if let Some(task) = self.reader_task.lock().await.take() {
            task.abort();
        }
        self.shared.pending.lock().await.clear();
    }
}

// ---------------------------------------------------------------------------
// Unified SessionMcpBridge
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ServerStatus {
    transport: String,
    status: String,
    error: Option<String>,
}

fn truncate_text(text: &str, max_chars: usize) -> String {
    if max_chars == 0 || text.chars().count() <= max_chars {
        return text.to_string();
    }
    let total = text.chars().count();
    let suffix = format!("\n... [truncated, {total} chars total]");
    let keep = max_chars.saturating_sub(suffix.len()).max(1);
    let prefix: String = text.chars().take(keep).collect();
    format!("{prefix}{suffix}")
}

fn summarize_schema_params(schema: Option<&Value>) -> String {
    let Some(obj) = schema.and_then(|v| v.as_object()) else {
        return String::new();
    };
    let Some(props) = obj.get("properties").and_then(|v| v.as_object()) else {
        return String::new();
    };
    let required: HashSet<&str> = obj
        .get("required")
        .and_then(|v| v.as_array())
        .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
        .unwrap_or_default();
    let mut parts = Vec::new();
    for (pname, pspec) in props {
        let ptype = pspec.get("type").and_then(|v| v.as_str()).unwrap_or("any");
        let mark = if required.contains(pname.as_str()) {
            ""
        } else {
            "?"
        };
        parts.push(format!("{pname}{mark}: {ptype}"));
    }
    parts.join(", ")
}

/// Session-scoped bridge merging built-in `workspace.*` tools with external MCP servers.
pub struct SessionMcpBridge {
    pub local_fs: Option<Arc<ConfinedWorkspaceFS>>,
    pub timeout: Duration,
    pub discover_timeout: Duration,
    pub result_max_chars: usize,
    clients: BTreeMap<String, Arc<dyn McpClient>>,
    tools: Mutex<BTreeMap<String, Vec<Value>>>,
    status: Mutex<BTreeMap<String, ServerStatus>>,
    order: Vec<String>,
}

impl SessionMcpBridge {
    pub fn new(
        mcp_servers: &[Value],
        local_fs: Option<Arc<ConfinedWorkspaceFS>>,
        env: Option<&EnvMap>,
    ) -> Self {
        let timeout_secs = env_float("MUSED_MCP_TIMEOUT", DEFAULT_MCP_TIMEOUT_SECS, env).max(0.5);
        let discover_secs = env_float(
            "MUSED_MCP_DISCOVER_TIMEOUT",
            DEFAULT_MCP_DISCOVER_TIMEOUT_SECS,
            env,
        )
        .max(0.5);
        let result_max_chars = env_int(
            "MUSED_MCP_RESULT_MAX_CHARS",
            DEFAULT_MCP_RESULT_MAX_CHARS as i64,
            env,
        )
        .max(0) as usize;

        let mut clients: BTreeMap<String, Arc<dyn McpClient>> = BTreeMap::new();
        let mut tools: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        let mut status: BTreeMap<String, ServerStatus> = BTreeMap::new();
        let mut order: Vec<String> = Vec::new();

        if local_fs.is_some() {
            let ws_tools = ConfinedWorkspaceFS::tool_descriptors();
            tools.insert(WORKSPACE_SERVER_NAME.to_string(), ws_tools);
            status.insert(
                WORKSPACE_SERVER_NAME.to_string(),
                ServerStatus {
                    transport: "builtin".to_string(),
                    status: "ready".to_string(),
                    error: None,
                },
            );
            order.push(WORKSPACE_SERVER_NAME.to_string());
        }

        for raw in mcp_servers {
            let Some(spec) = normalize_mcp_server_spec(raw) else {
                continue;
            };
            let srv_name = spec.name().to_string();
            if srv_name == WORKSPACE_SERVER_NAME && local_fs.is_some() {
                continue;
            }
            let (client, transport): (Arc<dyn McpClient>, &'static str) = match spec {
                McpServerSpec::Stdio {
                    name,
                    command,
                    args,
                    env,
                } => (
                    Arc::new(StdioMcpClient::new(
                        name,
                        command,
                        args,
                        env,
                        local_fs.as_ref().map(|fs| fs.cwd.clone()),
                    )),
                    "stdio",
                ),
                McpServerSpec::Http { name, url, headers } => {
                    (Arc::new(HttpMcpClient::new(name, url, headers)), "http")
                }
                McpServerSpec::Sse { name, url, headers } => {
                    (Arc::new(SseMcpClient::new(name, url, headers)), "sse")
                }
            };
            clients.insert(srv_name.clone(), client);
            tools.entry(srv_name.clone()).or_default();
            status.insert(
                srv_name.clone(),
                ServerStatus {
                    transport: transport.to_string(),
                    status: "pending".to_string(),
                    error: None,
                },
            );
            if !order.contains(&srv_name) {
                order.push(srv_name);
            }
        }

        Self {
            local_fs,
            timeout: Duration::from_secs_f64(timeout_secs),
            discover_timeout: Duration::from_secs_f64(discover_secs),
            result_max_chars,
            clients,
            tools: Mutex::new(tools),
            status: Mutex::new(status),
            order,
        }
    }

    pub fn server_names(&self) -> &[String] {
        &self.order
    }

    pub fn has_local_fs(&self) -> bool {
        self.local_fs.is_some()
    }

    pub async fn has_tools(&self) -> bool {
        self.tools.lock().await.values().any(|v| !v.is_empty())
    }

    pub async fn get_tools(&self) -> BTreeMap<String, Vec<Value>> {
        self.tools.lock().await.clone()
    }

    /// Discover tools from all attached external MCP servers concurrently and merge built-in tools.
    pub async fn discover(&self) -> BTreeMap<String, Vec<Value>> {
        if self.local_fs.is_some() {
            self.tools.lock().await.insert(
                WORKSPACE_SERVER_NAME.to_string(),
                ConfinedWorkspaceFS::tool_descriptors(),
            );
            self.status.lock().await.insert(
                WORKSPACE_SERVER_NAME.to_string(),
                ServerStatus {
                    transport: "builtin".to_string(),
                    status: "ready".to_string(),
                    error: None,
                },
            );
        }

        let mut futs = Vec::new();
        for (name, client) in &self.clients {
            let name = name.clone();
            let client = Arc::clone(client);
            let timeout = self.discover_timeout;
            futs.push(async move {
                let res = client.list_tools(timeout).await;
                (name, client.transport(), res)
            });
        }
        let results = futures_util::future::join_all(futs).await;
        let mut tools_guard = self.tools.lock().await;
        let mut status_guard = self.status.lock().await;
        for (name, transport, res) in results {
            match res {
                Ok(tlist) => {
                    tools_guard.insert(name.clone(), tlist);
                    status_guard.insert(
                        name,
                        ServerStatus {
                            transport: transport.to_string(),
                            status: "ready".to_string(),
                            error: None,
                        },
                    );
                }
                Err(err) => {
                    tools_guard.insert(name.clone(), Vec::new());
                    status_guard.insert(
                        name,
                        ServerStatus {
                            transport: transport.to_string(),
                            status: "error".to_string(),
                            error: Some(err),
                        },
                    );
                }
            }
        }
        tools_guard.clone()
    }

    /// Resolve `(server, tool)` including shorthand dotted names, dotted server names,
    /// and unique tool lookup.
    pub async fn resolve_call_target(&self, server: &str, tool: &str) -> (String, String) {
        let mut srv = server.trim().to_string();
        let mut name = tool.trim().to_string();

        let mut sorted_names = self.order.clone();
        sorted_names.sort_by_key(|s| std::cmp::Reverse(s.len()));

        if srv.is_empty() && name.contains('.') {
            let mut matched = false;
            for known in &sorted_names {
                let prefix = format!("{known}.");
                if let Some(rest) = name.strip_prefix(&prefix) {
                    if !rest.trim().is_empty() {
                        srv = known.clone();
                        name = rest.trim().to_string();
                        matched = true;
                        break;
                    }
                }
            }
            if !matched {
                if let Some((cs, ct)) = name.split_once('.') {
                    let s = cs.trim();
                    let t = ct.trim();
                    if !s.is_empty() && !t.is_empty() {
                        srv = s.to_string();
                        name = t.to_string();
                    }
                }
            }
        } else if !srv.is_empty() && !self.order.contains(&srv) && !name.is_empty() {
            let combined = format!("{srv}.{name}");
            for known in &sorted_names {
                let prefix = format!("{known}.");
                if let Some(rest) = combined.strip_prefix(&prefix) {
                    if !rest.trim().is_empty() {
                        srv = known.clone();
                        name = rest.trim().to_string();
                        break;
                    }
                }
            }
        }

        if srv == WORKSPACE_SERVER_NAME {
            if let Some(rest) = name.strip_prefix(&format!("{WORKSPACE_SERVER_NAME}.")) {
                name = rest.to_string();
            }
        }

        if srv.is_empty() && !name.is_empty() {
            let tools_guard = self.tools.lock().await;
            let mut matches = Vec::new();
            for (sname, tlist) in tools_guard.iter() {
                for desc in tlist {
                    let dname = desc.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    if dname == name
                        || (sname == WORKSPACE_SERVER_NAME && dname == format!("workspace.{name}"))
                    {
                        matches.push(sname.clone());
                        break;
                    }
                }
            }
            if matches.len() == 1 {
                srv = matches.remove(0);
            }
        }

        (srv, name)
    }

    pub async fn is_workspace_call(&self, server: &str, tool: &str) -> bool {
        if self.local_fs.is_none() {
            return false;
        }
        let (srv, name) = self.resolve_call_target(server, tool).await;
        if srv != WORKSPACE_SERVER_NAME {
            return false;
        }
        let full = if name.starts_with(&format!("{WORKSPACE_SERVER_NAME}.")) {
            name
        } else {
            format!("{WORKSPACE_SERVER_NAME}.{name}")
        };
        is_workspace_tool(&full)
    }

    pub async fn call_tool(
        &self,
        server: &str,
        tool: &str,
        arguments: &Value,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> ToolCallResult {
        self.call_tool_with_timeout(server, tool, arguments, tool_call_id, cancel, self.timeout)
            .await
    }

    pub async fn call_tool_with_timeout(
        &self,
        server: &str,
        tool: &str,
        arguments: &Value,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
        timeout: Duration,
    ) -> ToolCallResult {
        let (srv, short_tool) = self.resolve_call_target(server, tool).await;

        if srv == WORKSPACE_SERVER_NAME {
            if let Some(ref fs) = self.local_fs {
                let full_ws_tool = if short_tool.starts_with(&format!("{WORKSPACE_SERVER_NAME}.")) {
                    short_tool.clone()
                } else {
                    format!("{WORKSPACE_SERVER_NAME}.{short_tool}")
                };
                return match fs
                    .call_tool(&full_ws_tool, arguments, tool_call_id, cancel)
                    .await
                {
                    Ok((text, diff_content)) => {
                        let limit = if full_ws_tool == "workspace.read_skill"
                            && self.result_max_chars > 0
                        {
                            self.result_max_chars.max(32_000)
                        } else {
                            self.result_max_chars
                        };
                        ToolCallResult {
                            server: WORKSPACE_SERVER_NAME.to_string(),
                            tool: short_tool,
                            text: truncate_text(&text, limit),
                            is_error: false,
                            diff_content,
                        }
                    }
                    Err(e) => ToolCallResult {
                        server: WORKSPACE_SERVER_NAME.to_string(),
                        tool: short_tool,
                        text: format!("Error: {e}"),
                        is_error: true,
                        diff_content: None,
                    },
                };
            }
        }

        if srv.is_empty() {
            return ToolCallResult {
                server: String::new(),
                tool: short_tool,
                text: format!("Error: Unable to resolve MCP server for tool '{tool}'."),
                is_error: true,
                diff_content: None,
            };
        }

        let Some(client) = self.clients.get(&srv) else {
            return ToolCallResult {
                server: srv.clone(),
                tool: short_tool,
                text: format!("Error: Unknown MCP server '{srv}'."),
                is_error: true,
                diff_content: None,
            };
        };

        let call_fut = client.call_tool(&short_tool, arguments, timeout);
        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("Cancelled".to_string()),
            res = call_fut => res,
        };

        match outcome {
            Ok((text, is_error)) => ToolCallResult {
                server: srv,
                tool: short_tool,
                text: truncate_text(&text, self.result_max_chars),
                is_error,
                diff_content: None,
            },
            Err(err) => ToolCallResult {
                server: srv,
                tool: short_tool,
                text: format!("Error: {err}"),
                is_error: true,
                diff_content: None,
            },
        }
    }

    /// Static local tool-calling protocol rules (placed first in Turn-1 preamble for prompt cache reuse).
    pub fn static_tool_call_instructions() -> &'static str {
        "[Local Tool Calling Protocol]\n\
         Local tools are available in this session. To invoke a tool, emit a fenced \
         `mused-tool-call` JSON block inside your SAME visible message and stop to wait for the result:\n\n\
         ```mused-tool-call\n\
         {\"server\": \"<server>\", \"tool\": \"<tool>\", \"arguments\": {}}\n\
         ```\n\n\
         For built-in workspace tools you may also use the shorthand form:\n\n\
         ```mused-tool-call\n\
         {\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"README.md\"}}\n\
         ```\n\n\
         CRITICAL RULES for calling local tools:\n\
         - ALWAYS put a newline after ```mused-tool-call and before the closing ``` (never put the JSON on the same line as the opening fence).\n\
         - ALWAYS include the fenced `mused-tool-call` block in the SAME message right after any intro sentence (e.g. \"Checking now:\").\n\
         - NEVER end a message with \":\" or say you are calling a tool without including the fenced `mused-tool-call` block in that exact message — otherwise the bridge receives nothing to execute.\n\
         - NEVER place a `mused-tool-call` block only inside private reasoning/thinking."
    }

    /// Build only the dynamically discovered `[Local MCP Tools]` server & tool catalog.
    pub async fn build_tools_catalog_only(&self) -> String {
        let tools_guard = self.tools.lock().await;
        let mut sections = Vec::new();
        for srv in &self.order {
            let Some(tlist) = tools_guard.get(srv) else {
                continue;
            };
            if tlist.is_empty() {
                continue;
            }
            let mut lines = vec![format!("### Server `{srv}`")];
            for desc in tlist {
                let raw_name = desc.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let display_name = if srv == WORKSPACE_SERVER_NAME
                    && raw_name.starts_with(&format!("{WORKSPACE_SERVER_NAME}."))
                {
                    raw_name.to_string()
                } else {
                    format!("{srv}.{raw_name}")
                };
                let params = summarize_schema_params(desc.get("inputSchema"));
                let sig = if params.is_empty() {
                    format!("`{display_name}()`")
                } else {
                    format!("`{display_name}({params})`")
                };
                let summary = desc
                    .get("description")
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.trim().lines().next())
                    .unwrap_or("");
                if summary.is_empty() {
                    lines.push(format!("- {sig}"));
                } else {
                    lines.push(format!("- {sig}: {summary}"));
                }
            }
            sections.push(lines.join("\n"));
        }

        if sections.is_empty() {
            return String::new();
        }

        format!("[Local MCP Tools]\n{}", sections.join("\n\n"))
    }

    /// Build a client-neutral prompt block advertising available local tools using `mused-tool-call`.
    pub async fn build_prompt_context(&self) -> String {
        let catalog = self.build_tools_catalog_only().await;
        if catalog.is_empty() {
            return String::new();
        }
        format!("{}\n\n{catalog}", Self::static_tool_call_instructions())
    }

    pub async fn format_status_markdown(&self) -> String {
        let status_guard = self.status.lock().await;
        if status_guard.is_empty() {
            return "No local MCP servers or workspace tools are attached to this session."
                .to_string();
        }
        let tools_guard = self.tools.lock().await;
        let mut lines = vec!["## Local MCP Tools".to_string(), String::new()];
        for srv in &self.order {
            let Some(info) = status_guard.get(srv) else {
                continue;
            };
            let tlist = tools_guard.get(srv).map(Vec::as_slice).unwrap_or(&[]);
            let mut header = format!(
                "- **{srv}** (`{}`) — {} ({} tools)",
                info.transport,
                info.status,
                tlist.len()
            );
            if let Some(ref err) = info.error {
                header.push_str(&format!(": {err}"));
            }
            lines.push(header);
            if !tlist.is_empty() {
                let mut names: Vec<String> = tlist
                    .iter()
                    .take(20)
                    .map(|t| format!("`{}`", t.get("name").and_then(|v| v.as_str()).unwrap_or("")))
                    .collect();
                if tlist.len() > 20 {
                    names.push(format!("... (+{} more)", tlist.len() - 20));
                }
                lines.push(format!("  - Tools: {}", names.join(", ")));
            }
        }
        lines.join("\n")
    }

    pub async fn close(&self) {
        let futs: Vec<_> = self.clients.values().map(|c| c.close()).collect();
        futures_util::future::join_all(futs).await;
    }
}
