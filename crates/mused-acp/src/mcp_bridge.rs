//! Client-neutral local MCP bridge (`stdio`, `http`, `sse`) and incremental
//! `` ```mused-tool-call `` streaming filter.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::BytesMut;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
#[cfg(target_os = "linux")]
use tokio::sync::OnceCell;
use tokio::sync::{oneshot, watch, Mutex, Notify};
use tokio_util::sync::CancellationToken;
use url::Url;

use mused_core::config::{env_float, env_int, EnvMap};
use mused_core::VERSION;

use crate::desktop::{
    desktop_tools_enabled, is_desktop_tool, is_desktop_tool_read_only, BuiltInDesktop,
    DESKTOP_SERVER_NAME,
};
use crate::local_fs::{is_workspace_tool_read_only, ConfinedWorkspaceFS, WORKSPACE_TOOL_NAMES};
use crate::protocol::{FileEditToolCallContent, ToolCallLocation};

pub const WORKSPACE_SERVER_NAME: &str = "workspace";
pub const TOOL_CALL_FENCE_TAG: &str = "mused-tool-call";
pub const MCP_PROTOCOL_VERSION: &str = "2025-03-26";

/// Per-phase timeout for one external MCP `tools/call` phase: cold-start
/// initialize, the initialized notification, and the call itself each get
/// their own full timeout, never a combined budget
/// (env: `MUSED_MCP_TIMEOUT`).
pub const DEFAULT_MCP_TIMEOUT_SECS: f64 = 60.0;
/// Per-phase timeout for one server's discovery: initialize, the
/// initialized notification, and each `tools/list` page each get their
/// own full timeout, never a combined budget, so a slow-but-healthy
/// server whose phases each answer in time loads its complete catalog
/// however long discovery takes in total
/// (env: `MUSED_MCP_DISCOVER_TIMEOUT`).
pub const DEFAULT_MCP_DISCOVER_TIMEOUT_SECS: f64 = 30.0;
/// Generous discovery catalog caps (env: `MUSED_MCP_DISCOVER_MAX_PAGES`,
/// `MUSED_MCP_DISCOVER_MAX_TOOLS`, `MUSED_MCP_DISCOVER_MAX_BYTES`).
/// These are endless-catalog protection, not a speedup: hitting a cap (or
/// a repeated pagination cursor) stops pagination, records a diagnostic,
/// and serves the tools fetched so far as a partial catalog.
pub const DEFAULT_MCP_DISCOVER_MAX_PAGES: usize = 100;
pub const DEFAULT_MCP_DISCOVER_MAX_TOOLS: usize = 5_000;
pub const DEFAULT_MCP_DISCOVER_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Deadline for ONE phase of a discovery or call (initialize, the
/// initialized notification, one `tools/list` page, or one `tools/call`).
/// A fresh deadline is created at each phase; phases never share or
/// consume each other's timeout.
#[derive(Debug, Clone, Copy)]
pub struct McpDeadline {
    instant: tokio::time::Instant,
    budget: Duration,
}

impl McpDeadline {
    pub fn after(budget: Duration) -> Self {
        Self {
            instant: tokio::time::Instant::now() + budget,
            budget,
        }
    }

    pub fn budget(&self) -> Duration {
        self.budget
    }

    pub fn remaining(&self) -> Duration {
        self.instant
            .saturating_duration_since(tokio::time::Instant::now())
    }

    pub fn expired(&self) -> bool {
        tokio::time::Instant::now() >= self.instant
    }

    fn timeout_error(&self, transport: &str, server: &str, phase: &str) -> String {
        format!(
            "Timed out waiting for '{phase}' from {transport} MCP server '{server}' \
             (per-phase MCP timeout of {:?} exceeded for this phase; initialize, \
             notification, each tools/list page, and the call each get their own timeout)",
            self.budget
        )
    }

    /// Remaining budget, or the deadline diagnostic for `phase`.
    fn remaining_or_err(
        &self,
        transport: &str,
        server: &str,
        phase: &str,
    ) -> Result<Duration, String> {
        let remaining = self.remaining();
        if remaining.is_zero() {
            Err(self.timeout_error(transport, server, phase))
        } else {
            Ok(remaining)
        }
    }

    /// Run `fut` bounded by this deadline; expiry yields the diagnostic.
    async fn run<T>(
        &self,
        transport: &str,
        server: &str,
        phase: &str,
        fut: impl std::future::Future<Output = T>,
    ) -> Result<T, String> {
        tokio::time::timeout_at(self.instant, fut)
            .await
            .map_err(|_| self.timeout_error(transport, server, phase))
    }
}

/// Discovery catalog caps for one server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct McpDiscoveryLimits {
    pub max_pages: usize,
    pub max_tools: usize,
    pub max_bytes: usize,
}

impl Default for McpDiscoveryLimits {
    fn default() -> Self {
        Self {
            max_pages: DEFAULT_MCP_DISCOVER_MAX_PAGES,
            max_tools: DEFAULT_MCP_DISCOVER_MAX_TOOLS,
            max_bytes: DEFAULT_MCP_DISCOVER_MAX_BYTES,
        }
    }
}

impl McpDiscoveryLimits {
    fn from_env(env: Option<&EnvMap>) -> Self {
        let defaults = Self::default();
        Self {
            max_pages: env_int(
                "MUSED_MCP_DISCOVER_MAX_PAGES",
                defaults.max_pages as i64,
                env,
            )
            .max(1) as usize,
            max_tools: env_int(
                "MUSED_MCP_DISCOVER_MAX_TOOLS",
                defaults.max_tools as i64,
                env,
            )
            .max(1) as usize,
            max_bytes: env_int(
                "MUSED_MCP_DISCOVER_MAX_BYTES",
                defaults.max_bytes as i64,
                env,
            )
            .max(1) as usize,
        }
    }
}

/// Approximate serialized size of a JSON value without allocating a copy.
/// Strings count an escape allowance, so this stays an upper-ish estimate
/// of the descriptor bytes retained in the catalog.
fn json_value_bytes(value: &Value) -> usize {
    fn string_bytes(text: &str) -> usize {
        let escapes = text
            .bytes()
            .filter(|b| matches!(b, b'"' | b'\\' | 0x00..=0x1f))
            .count();
        text.len() + 2 + escapes * 5
    }
    let mut total = 0usize;
    let mut stack: Vec<&Value> = vec![value];
    while let Some(item) = stack.pop() {
        total = total.saturating_add(match item {
            Value::Null => 4,
            Value::Bool(_) => 5,
            Value::Number(_) => 24,
            Value::String(text) => string_bytes(text),
            Value::Array(arr) => {
                stack.extend(arr.iter());
                arr.len() + 2
            }
            Value::Object(map) => {
                let mut size = map.len() * 2 + 2;
                for (key, val) in map {
                    size = size.saturating_add(string_bytes(key));
                    stack.push(val);
                }
                size
            }
        });
    }
    total
}

/// Shared `tools/list` pagination accumulator for every transport.
/// Enforces page/tool/byte caps and repeated-cursor protection against
/// endless catalogs. Hitting a cap or a repeated cursor is not an error:
/// pagination stops, a diagnostic is recorded, and the tools fetched so
/// far are served as a partial catalog (the pre-cap behavior for a
/// repeated cursor, now consistent for caps too).
struct ToolCatalogBuilder {
    server: String,
    transport: &'static str,
    limits: McpDiscoveryLimits,
    tools: Vec<Value>,
    bytes: usize,
    pages: usize,
    seen_cursors: HashSet<String>,
    diagnostic: Option<String>,
}

impl ToolCatalogBuilder {
    fn new(server: &str, transport: &'static str, limits: McpDiscoveryLimits) -> Self {
        Self {
            server: server.to_string(),
            transport,
            limits,
            tools: Vec::new(),
            bytes: 0,
            pages: 0,
            seen_cursors: HashSet::new(),
            diagnostic: None,
        }
    }

    fn cap_diagnostic(&self, what: &str, limit: usize, env_name: &str) -> String {
        format!(
            "{} MCP server '{}' exceeded the discovery {what} cap of {limit} \
             (raise {env_name} if this server is legitimate); \
             serving the {} tools fetched so far (partial catalog)",
            self.transport,
            self.server,
            self.tools.len()
        )
    }

    /// Call before fetching each page; returns `false` (with a diagnostic
    /// recorded) when the page cap is already reached, so the page that
    /// would exceed the cap is never requested.
    fn begin_page(&mut self) -> bool {
        if self.pages >= self.limits.max_pages {
            self.diagnostic = Some(self.cap_diagnostic(
                "page",
                self.limits.max_pages,
                "MUSED_MCP_DISCOVER_MAX_PAGES",
            ));
            return false;
        }
        self.pages += 1;
        true
    }

    /// Add one page; returns the next cursor to fetch, or `None` when
    /// pagination is complete or stopped by a cap / repeated cursor
    /// (diagnostic recorded, fetched tools kept).
    fn add_page(&mut self, res: &Value) -> Option<String> {
        if let Some(arr) = res.get("tools").and_then(|v| v.as_array()) {
            for item in arr {
                if item.get("name").and_then(|v| v.as_str()).is_none() {
                    continue;
                }
                if self.tools.len() >= self.limits.max_tools {
                    self.diagnostic = Some(self.cap_diagnostic(
                        "tool-count",
                        self.limits.max_tools,
                        "MUSED_MCP_DISCOVER_MAX_TOOLS",
                    ));
                    return None;
                }
                let item_bytes = json_value_bytes(item);
                if self.bytes.saturating_add(item_bytes) > self.limits.max_bytes {
                    self.diagnostic = Some(self.cap_diagnostic(
                        "catalog-byte",
                        self.limits.max_bytes,
                        "MUSED_MCP_DISCOVER_MAX_BYTES",
                    ));
                    return None;
                }
                self.bytes = self.bytes.saturating_add(item_bytes);
                self.tools.push(item.clone());
            }
        }
        match res
            .get("nextCursor")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            Some(next) => {
                if !self.seen_cursors.insert(next.to_string()) {
                    self.diagnostic = Some(format!(
                        "{} MCP server '{}' repeated a tools/list pagination cursor; \
                         serving the {} tools fetched so far (partial catalog)",
                        self.transport,
                        self.server,
                        self.tools.len()
                    ));
                    return None;
                }
                self.bytes = self.bytes.saturating_add(next.len());
                if self.bytes > self.limits.max_bytes {
                    self.diagnostic = Some(self.cap_diagnostic(
                        "catalog-byte",
                        self.limits.max_bytes,
                        "MUSED_MCP_DISCOVER_MAX_BYTES",
                    ));
                    return None;
                }
                if self.tools.len() >= self.limits.max_tools {
                    self.diagnostic = Some(self.cap_diagnostic(
                        "tool-count",
                        self.limits.max_tools,
                        "MUSED_MCP_DISCOVER_MAX_TOOLS",
                    ));
                    return None;
                }
                Some(next.to_string())
            }
            None => None,
        }
    }

    fn into_discovery(self) -> McpDiscovery {
        McpDiscovery {
            tools: self.tools.into(),
            diagnostic: self.diagnostic,
        }
    }
}

/// One server's discovery outcome: the catalog to serve plus, when
/// pagination stopped early (cap or repeated cursor), the diagnostic
/// explaining why the catalog is partial. Tools are shared by `Arc`:
/// the pooled cache, in-flight waiters, and every session bridge
/// merging this catalog clone the pointer, never the descriptors.
#[derive(Debug, Default, Clone)]
pub struct McpDiscovery {
    pub tools: Arc<[Value]>,
    pub diagnostic: Option<String>,
}

/// Merged per-server tool catalog served by a session bridge.
/// Descriptor lists are shared by `Arc` (pooled discovery results and
/// the process-wide builtin catalogs), so cloning a catalog snapshot
/// is a map of pointers, not a deep copy of every descriptor.
pub type ToolCatalog = BTreeMap<String, Arc<[Value]>>;

/// Process-wide empty descriptor list, so empty catalogs compare
/// identical by `Arc` identity across discoveries.
fn empty_tool_list() -> Arc<[Value]> {
    static EMPTY: std::sync::OnceLock<Arc<[Value]>> = std::sync::OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::from([] as [Value; 0])))
}

pub const DEFAULT_MCP_RESULT_MAX_CHARS: usize = 16_000;
pub const MAX_MCP_RESULT_CAP_CHARS: usize = 120_000;
pub const OBSERVATION_TOOL_MIN_RESULT_CHARS: usize = 64_000;
pub const MAX_MCP_MEDIA_ITEMS: usize = 4;
pub const MAX_MCP_MEDIA_BASE64_CHARS: usize = 14_000_000;
pub const MAX_MCP_SERVER_INSTRUCTIONS_CHARS: usize = 6_000;

/// Parsed tool call request extracted from a `` ```mused-tool-call `` fence.
///
/// `arguments` is shared (`Arc`) from parse to emit: planning, the
/// permission request, `raw_input`, and lane execution all hold the
/// same allocation instead of deep-cloning a potentially huge
/// `write_file` payload at every step. Serializes exactly like the
/// bare `Value` it wraps.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct McpCallRequest {
    pub server: String,
    pub tool: String,
    #[serde(default)]
    pub arguments: Arc<Value>,
}

/// Borrowed `tools/call` params: arguments serialize in place, never
/// cloned or rebuilt into a fresh `Value`. Field order matches the
/// alphabetical `serde_json::Map` order of the previous `json!`
/// payload byte for byte (no `preserve_order` in this workspace).
#[derive(Serialize)]
struct ToolCallParams<'a> {
    arguments: &'a Value,
    name: &'a str,
}

/// Borrowed JSON-RPC request envelope (same byte order as the
/// previous `json!` payload: id, jsonrpc, method, params).
#[derive(Serialize)]
struct JsonRpcRequest<'a, P: Serialize> {
    id: u64,
    jsonrpc: &'a str,
    method: &'a str,
    params: &'a P,
}

/// Binary media block (e.g. screenshot image or audio) returned by an MCP tool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpToolMedia {
    pub kind: String,
    pub mime_type: String,
    /// Shared so screenshot cache hits hand out the cached encoding
    /// without copying the payload.
    pub data_base64: Arc<str>,
}

/// Rich output returned from an MCP `tools/call` invocation (text + optional media blocks).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpCallOutput {
    pub text: String,
    pub is_error: bool,
    pub media: Vec<McpToolMedia>,
}

/// Structured outcome from executing a bridged local MCP or workspace tool.
#[derive(Debug, Clone)]
pub struct ToolCallResult {
    pub server: String,
    pub tool: String,
    pub text: String,
    pub is_error: bool,
    pub diffs: Vec<FileEditToolCallContent>,
    pub locations: Vec<ToolCallLocation>,
    pub terminal_id: Option<String>,
    pub media: Vec<McpToolMedia>,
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

/// Server/tool name normalization shared by the borrowed and owned
/// parse paths. Returns `(server, tool)`.
fn normalize_call_names(obj: &Map<String, Value>) -> Option<(String, String)> {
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
    } else if server == DESKTOP_SERVER_NAME {
        if let Some(rest) = tool.strip_prefix(&format!("{DESKTOP_SERVER_NAME}.")) {
            if rest.is_empty() {
                return None;
            }
            tool = rest.to_string();
        }
    }

    Some((server, tool))
}

pub fn normalize_tool_call(payload: &Value) -> Option<McpCallRequest> {
    let obj = payload.as_object()?;
    let (server, tool) = normalize_call_names(obj)?;
    let raw_args = obj.get("arguments").or_else(|| obj.get("args"));
    let arguments = match raw_args {
        Some(Value::Object(m)) => Value::Object(m.clone()),
        _ => Value::Object(Map::new()),
    };
    Some(McpCallRequest {
        server,
        tool,
        arguments: Arc::new(arguments),
    })
}

/// Owned parse: the arguments object moves out of the parsed payload
/// into the shared `Arc` with no deep clone, however large it is.
fn normalize_tool_call_owned(payload: Value) -> Option<McpCallRequest> {
    let Value::Object(mut obj) = payload else {
        return None;
    };
    let (server, tool) = normalize_call_names(&obj)?;
    let raw_args = if obj.contains_key("arguments") {
        obj.remove("arguments")
    } else {
        obj.remove("args")
    };
    let arguments = match raw_args {
        Some(v @ Value::Object(_)) => v,
        _ => Value::Object(Map::new()),
    };
    Some(McpCallRequest {
        server,
        tool,
        arguments: Arc::new(arguments),
    })
}

fn collect_calls_from_value(val: Value, out: &mut Vec<McpCallRequest>) {
    match val {
        Value::Array(arr) => {
            for item in arr {
                if let Some(call) = normalize_tool_call_owned(item) {
                    out.push(call);
                }
            }
        }
        other => {
            if let Some(call) = normalize_tool_call_owned(other) {
                out.push(call);
            }
        }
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
            collect_calls_from_value(parsed, &mut calls);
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
        collect_calls_from_value(val, &mut calls);
    }
    if !calls.is_empty() {
        return (calls, None);
    }

    // Fallback 2: minimal structural repair (e.g. missing 1..3 trailing `}`/`]` or trailing comma
    // on large payloads like multi-KB `workspace.write_file` JSON blocks).
    if let Some(repaired) = try_repair_tool_call_json(stripped) {
        collect_calls_from_value(repaired, &mut calls);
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

pub fn normalize_mcp_server_spec_detailed(spec: &Value) -> Result<McpServerSpec, String> {
    let Some(obj) = spec.as_object() else {
        return Err("MCP server spec must be a JSON object".to_string());
    };
    let Some(name) = obj
        .get("name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
    else {
        return Err("missing or empty 'name' field".to_string());
    };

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
        } else if let Some(u) = obj
            .get("url")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
        {
            let is_sse = Url::parse(u)
                .ok()
                .is_some_and(|parsed| parsed.path().trim_end_matches('/').ends_with("/sse"));
            raw_type = if is_sse { "sse" } else { "http" }.to_string();
        } else {
            return Err(format!(
                "server '{name}' must specify 'command' (stdio) or 'url' (http/sse)"
            ));
        }
    }

    match raw_type.as_str() {
        "stdio" => {
            let Some(command) = obj
                .get("command")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
            else {
                return Err(format!(
                    "stdio server '{name}' is missing a non-empty 'command'"
                ));
            };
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
            Ok(McpServerSpec::Stdio {
                name,
                command,
                args,
                env,
            })
        }
        "http" => {
            let Some(url) = obj
                .get("url")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
            else {
                return Err(format!("http server '{name}' is missing a non-empty 'url'"));
            };
            let headers = extract_kv_pairs(obj.get("headers"));
            Ok(McpServerSpec::Http { name, url, headers })
        }
        "sse" => {
            let Some(url) = obj
                .get("url")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
            else {
                return Err(format!("sse server '{name}' is missing a non-empty 'url'"));
            };
            let headers = extract_kv_pairs(obj.get("headers"));
            Ok(McpServerSpec::Sse { name, url, headers })
        }
        other => Err(format!(
            "server '{name}' has unsupported transport type '{other}'"
        )),
    }
}

pub fn normalize_mcp_server_spec(spec: &Value) -> Option<McpServerSpec> {
    normalize_mcp_server_spec_detailed(spec).ok()
}

// ---------------------------------------------------------------------------
// MCP JSON-RPC Helpers & External Clients (Stdio, HTTP, SSE)
// ---------------------------------------------------------------------------

fn truncate_at_boundary(text: &str, max_chars: usize) -> String {
    if max_chars == 0 || text.chars().count() <= max_chars {
        return text.to_string();
    }
    let total = text.chars().count();
    let suffix = format!("\n... [truncated, {total} chars total]");
    let keep = max_chars.saturating_sub(suffix.len()).max(1);
    let prefix: String = text.chars().take(keep).collect();
    if let Some(cut) = prefix.rfind("\n\n").or_else(|| prefix.rfind('\n')) {
        if cut >= prefix.len() / 2 {
            return format!("{}{suffix}", prefix[..cut].trim_end());
        }
    }
    format!("{prefix}{suffix}")
}

/// Store initialize instructions, bumping `version` only on an
/// actual change so repeat discovery keeps the catalog cache warm.
fn set_mcp_instructions(slot: &RwLock<Option<String>>, version: &AtomicU64, next: Option<String>) {
    if let Ok(mut guard) = slot.write() {
        if *guard != next {
            *guard = next;
            version.fetch_add(1, Ordering::SeqCst);
        }
    }
}

fn extract_mcp_instructions(init_result: &Value) -> Option<String> {
    let raw = init_result
        .get("instructions")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    Some(truncate_at_boundary(raw, MAX_MCP_SERVER_INSTRUCTIONS_CHARS))
}

fn strip_data_url_prefix(data: &str) -> &str {
    let trimmed = data.trim();
    if let Some(rest) = trimmed.strip_prefix("data:") {
        if let Some((_, b64)) = rest.split_once(";base64,") {
            return b64.trim();
        }
    }
    trimmed
}

/// Move a string field out of an owned JSON object; missing or
/// non-string yields `None` (callers apply their previous defaults).
fn take_string(obj: &mut Map<String, Value>, key: &str) -> Option<String> {
    match obj.remove(key) {
        Some(Value::String(s)) => Some(s),
        _ => None,
    }
}

/// Format an owned `tools/call` result, moving text/media strings out
/// of the parsed payload instead of cloning them. Single-part results
/// (the common case) skip the join copy entirely. Output bytes,
/// media caps, and `structuredContent` pretty-printing are identical
/// to the previous borrowed implementation.
fn format_mcp_tool_result_rich(result: Value) -> McpCallOutput {
    let Value::Object(mut obj) = result else {
        return McpCallOutput {
            text: if result.is_null() {
                String::new()
            } else {
                result.to_string()
            },
            is_error: false,
            media: Vec::new(),
        };
    };
    let is_error = obj
        .get("isError")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let mut parts: Vec<String> = Vec::new();
    let mut media = Vec::new();
    match obj.remove("content") {
        Some(Value::Array(blocks)) => {
            for block in blocks {
                let Value::Object(mut bobj) = block else {
                    parts.push(block.to_string());
                    continue;
                };
                // Peek at the type first so unknown blocks keep their
                // exact original serialization.
                let btype = bobj.get("type").and_then(|v| v.as_str()).unwrap_or("");
                if btype.eq_ignore_ascii_case("text") {
                    parts.push(take_string(&mut bobj, "text").unwrap_or_default());
                } else if btype.eq_ignore_ascii_case("image") || btype.eq_ignore_ascii_case("audio")
                {
                    let is_image = btype.eq_ignore_ascii_case("image");
                    let kind = if is_image { "image" } else { "audio" };
                    let mime = take_string(&mut bobj, "mimeType").unwrap_or_else(|| {
                        if is_image {
                            "image/png".to_string()
                        } else {
                            "audio/wav".to_string()
                        }
                    });
                    let data = take_string(&mut bobj, "data").unwrap_or_default();
                    let stripped = strip_data_url_prefix(&data);
                    let stripped_len = stripped.len();
                    if !stripped.is_empty()
                        && stripped_len <= MAX_MCP_MEDIA_BASE64_CHARS
                        && media.len() < MAX_MCP_MEDIA_ITEMS
                    {
                        // Reuse the owned allocation when stripping was
                        // a no-op; otherwise drain the prefix/suffix in
                        // place instead of copying the base64 payload.
                        let data_base64 = if stripped_len == data.len() {
                            data
                        } else {
                            let start = stripped.as_ptr() as usize - data.as_ptr() as usize;
                            let mut data = data;
                            data.drain(..start);
                            data.truncate(stripped_len);
                            data
                        };
                        parts.push(format!("[{kind} captured: {mime}]"));
                        media.push(McpToolMedia {
                            kind: kind.to_string(),
                            mime_type: mime,
                            data_base64: Arc::from(data_base64),
                        });
                    } else if is_image {
                        parts.push(format!("[image: {mime}, {stripped_len} base64 chars]"));
                    } else {
                        parts.push(format!("[audio: {mime}]"));
                    }
                } else if btype.eq_ignore_ascii_case("resource") {
                    if let Some(Value::Object(mut res)) = bobj.remove("resource") {
                        if let Some(t) = take_string(&mut res, "text") {
                            parts.push(t);
                        } else {
                            let uri =
                                take_string(&mut res, "uri").unwrap_or_else(|| "resource".into());
                            parts.push(format!("[resource: {uri}]"));
                        }
                    }
                } else {
                    parts.push(Value::Object(bobj).to_string());
                }
            }
        }
        Some(Value::String(s)) => parts.push(s),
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

    let text = match parts.len() {
        0 => String::new(),
        1 => parts.pop().unwrap_or_default(),
        _ => parts.join("\n"),
    };
    McpCallOutput {
        text,
        is_error,
        media,
    }
}

/// Cap on one SSE event's buffered bytes (partial line + accumulated
/// `data:` payload + event name). Generous headroom over the largest
/// legitimate MCP result (4 media items x 14M base64 chars), while a
/// server that never terminates an event can no longer grow memory
/// without bound.
const MAX_SSE_EVENT_BYTES: usize = 64 * 1024 * 1024;
/// Cap on one HTTP MCP response body (JSON accumulation, or total SSE
/// bytes scanned while looking for the reply).
const MAX_HTTP_MCP_BODY_BYTES: usize = 128 * 1024 * 1024;

/// One complete SSE event: raw `event:` name (empty when absent) and
/// the `data:` lines joined with `\n`.
#[derive(Debug, PartialEq, Eq)]
struct SseEvent {
    name: Vec<u8>,
    data: Vec<u8>,
}

/// Incremental byte-based SSE parser shared by the HTTP response path
/// and the legacy SSE stream. Network chunks feed in as-is: complete
/// lines are processed as borrowed slices of the chunk, only a line
/// split across chunks is buffered, and `data:` payloads append once
/// into the event buffer. No UTF-8 decoding happens here, so a
/// multi-byte character split across chunks survives intact; JSON is
/// parsed from bytes by the caller. Semantics match the previous
/// text parsers: `:` comments and unknown fields are ignored, one
/// leading space after `data:` is stripped, a blank line flushes the
/// event, and `finish` flushes a trailing event (including a final
/// line with no newline). Buffered bytes are capped at
/// `MAX_SSE_EVENT_BYTES`; exceeding it is an error, never truncation.
struct SseParser {
    line: Vec<u8>,
    data: Vec<u8>,
    has_data: bool,
    event_name: Vec<u8>,
    cap: usize,
}

impl SseParser {
    fn new() -> Self {
        Self::with_cap(MAX_SSE_EVENT_BYTES)
    }

    fn with_cap(cap: usize) -> Self {
        Self {
            line: Vec::new(),
            data: Vec::new(),
            has_data: false,
            event_name: Vec::new(),
            cap,
        }
    }

    fn buffered(&self) -> usize {
        self.line
            .len()
            .saturating_add(self.data.len())
            .saturating_add(self.event_name.len())
    }

    fn check_cap(&self) -> Result<(), ()> {
        if self.buffered() > self.cap {
            Err(())
        } else {
            Ok(())
        }
    }

    fn flush(&mut self, events: &mut Vec<SseEvent>) {
        if self.has_data {
            events.push(SseEvent {
                name: std::mem::take(&mut self.event_name),
                data: std::mem::take(&mut self.data),
            });
            self.has_data = false;
        } else {
            self.event_name.clear();
            self.data.clear();
        }
    }

    fn process_line(&mut self, raw_line: &[u8], events: &mut Vec<SseEvent>) -> Result<(), ()> {
        let line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line.is_empty() {
            self.flush(events);
            return Ok(());
        }
        if line.starts_with(b":") {
            return Ok(());
        }
        if let Some(rest) = line.strip_prefix(b"data:") {
            let rest = rest.strip_prefix(b" ").unwrap_or(rest);
            if self.has_data {
                self.data.push(b'\n');
            }
            self.data.extend_from_slice(rest);
            self.has_data = true;
            return self.check_cap();
        }
        if let Some(rest) = line.strip_prefix(b"event:") {
            self.event_name.clear();
            self.event_name.extend_from_slice(rest.trim_ascii());
            return self.check_cap();
        }
        Ok(())
    }

    /// Feed one network chunk; completed events append to `events`.
    /// `Err(())` means the event cap was exceeded.
    fn feed(&mut self, mut chunk: &[u8], events: &mut Vec<SseEvent>) -> Result<(), ()> {
        while let Some(nl) = memchr::memchr(b'\n', chunk) {
            let (segment, rest) = chunk.split_at(nl);
            chunk = &rest[1..];
            if self.line.is_empty() {
                self.process_line(segment, events)?;
            } else {
                self.line.extend_from_slice(segment);
                self.check_cap()?;
                let line = std::mem::take(&mut self.line);
                self.process_line(&line, events)?;
            }
        }
        if !chunk.is_empty() {
            self.line.extend_from_slice(chunk);
            self.check_cap()?;
        }
        Ok(())
    }

    /// End of stream: process a trailing unterminated line, then flush
    /// a trailing event with no blank line.
    fn finish(&mut self, events: &mut Vec<SseEvent>) -> Result<(), ()> {
        if !self.line.is_empty() {
            let line = std::mem::take(&mut self.line);
            self.process_line(&line, events)?;
        }
        self.flush(events);
        Ok(())
    }
}

/// Extract JSON-RPC messages from one SSE event payload: an object is
/// one message, an array contributes its object items, anything else
/// (including invalid JSON) contributes nothing.
fn sse_json_messages(data: &[u8], messages: &mut Vec<Value>) {
    let trimmed = data.trim_ascii();
    if trimmed.is_empty() {
        return;
    }
    if let Ok(parsed) = serde_json::from_slice::<Value>(trimmed) {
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
}

#[cfg(test)]
fn parse_sse_json_messages(body: &[u8]) -> Result<Vec<Value>, ()> {
    let mut parser = SseParser::new();
    let mut events = Vec::new();
    parser.feed(body, &mut events)?;
    parser.finish(&mut events)?;
    let mut messages = Vec::new();
    for event in &events {
        sse_json_messages(&event.data, &mut messages);
    }
    Ok(messages)
}

/// Read just enough of an error response body for a 300-char snippet,
/// bounded so an endless error body cannot grow memory.
async fn read_error_snippet_bytes(resp: reqwest::Response) -> Result<Vec<u8>, reqwest::Error> {
    let mut stream = resp.bytes_stream();
    let mut body = Vec::new();
    while body.len() < 64 * 1024 && body.trim_ascii().len() < 1200 {
        match stream.next().await {
            Some(Ok(chunk)) => body.extend_from_slice(&chunk),
            Some(Err(e)) => return Err(e),
            None => break,
        }
    }
    Ok(body)
}

/// Move `result` (or format `error`) out of an owned response envelope
/// instead of deep-cloning a potentially megabyte-sized result tree.
/// Error wording is unchanged.
fn extract_jsonrpc_result(msg: Value) -> Result<Value, String> {
    let Value::Object(mut msg) = msg else {
        return Ok(Value::Null);
    };
    if let Some(err) = msg.remove("error").filter(|v| !v.is_null()) {
        if let Value::Object(mut obj) = err {
            let code = obj.remove("code").unwrap_or_else(|| json!("unknown"));
            let message = obj
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("Unknown MCP error");
            return Err(format!("MCP error {code}: {message}"));
        }
        return Err(format!("MCP error: {err}"));
    }
    Ok(msg.remove("result").unwrap_or(Value::Null))
}

#[async_trait]
pub trait McpClient: Send + Sync {
    fn transport(&self) -> &'static str;
    fn instructions(&self) -> Option<String> {
        None
    }
    /// Monotonic version of [`Self::instructions`], bumped only when
    /// the stored instructions actually change. Part of the catalog
    /// render cache key, so a re-initialize with new instructions
    /// invalidates the cached preamble catalog.
    fn instructions_version(&self) -> u64 {
        0
    }
    /// Whether the underlying connection/process is known dead, so a
    /// pooled catalog must be discarded and the next discovery must
    /// respawn/reconnect. Transports that only learn of death from a
    /// failed request keep the default `false`.
    fn is_dead(&self) -> bool {
        false
    }
    /// Discover the catalog; `timeout` applies per phase (initialize,
    /// notification, each `tools/list` page), never as a combined budget.
    async fn list_tools(&self, timeout: Duration) -> Result<Arc<[Value]>, String>;
    /// Like [`Self::list_tools`], plus the partial-catalog diagnostic when
    /// pagination stopped early (cap or repeated cursor). Transports with
    /// pagination override this; the default has no diagnostic.
    async fn list_tools_detailed(&self, timeout: Duration) -> Result<McpDiscovery, String> {
        Ok(McpDiscovery {
            tools: self.list_tools(timeout).await?,
            diagnostic: None,
        })
    }
    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String>;
    async fn call_tool_rich(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<McpCallOutput, String> {
        let (text, is_error) = self.call_tool(tool_name, arguments, timeout).await?;
        Ok(McpCallOutput {
            text,
            is_error,
            media: Vec::new(),
        })
    }
    async fn close(&self);
}

#[cfg(target_os = "linux")]
const LINUX_DESKTOP_ENV_KEYS: &[&str] = &[
    "DISPLAY",
    "WAYLAND_DISPLAY",
    "XAUTHORITY",
    "XDG_SESSION_TYPE",
    "XDG_CURRENT_DESKTOP",
    "XDG_RUNTIME_DIR",
    "DBUS_SESSION_BUS_ADDRESS",
];

#[cfg(target_os = "linux")]
static LINUX_DESKTOP_ENV_CACHE: OnceCell<BTreeMap<String, String>> = OnceCell::const_new();

#[cfg(target_os = "linux")]
fn parse_systemd_desktop_env(stdout: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for line in stdout.lines() {
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim();
        if !val.is_empty() && LINUX_DESKTOP_ENV_KEYS.contains(&key) {
            out.insert(key.to_string(), val.to_string());
        }
    }
    out
}

#[cfg(target_os = "linux")]
async fn probe_linux_desktop_env() -> BTreeMap<String, String> {
    let mut detected = BTreeMap::new();

    if let Ok(Ok(output)) = tokio::time::timeout(
        Duration::from_secs(2),
        Command::new("systemctl")
            .args(["--user", "show-environment"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .output(),
    )
    .await
    {
        if output.status.success() {
            let text = String::from_utf8_lossy(&output.stdout);
            detected = parse_systemd_desktop_env(&text);
        }
    }

    // Fallback socket probe if systemd user environment did not provide DISPLAY / WAYLAND_DISPLAY.
    if !detected.contains_key("WAYLAND_DISPLAY") && !detected.contains_key("DISPLAY") {
        use std::os::unix::fs::MetadataExt;
        let my_uid = std::fs::metadata("/proc/self").map(|m| m.uid()).ok();
        let runtime_dir = std::env::var("XDG_RUNTIME_DIR")
            .ok()
            .filter(|s| !s.is_empty())
            .or_else(|| my_uid.map(|u| format!("/run/user/{u}")));
        if let Some(ref rt) = runtime_dir {
            if let Ok(entries) = std::fs::read_dir(rt) {
                let mut waylands: Vec<String> = entries
                    .filter_map(|e| e.ok())
                    .filter_map(|e| {
                        let name = e.file_name().to_string_lossy().to_string();
                        if name.starts_with("wayland-") && !name.ends_with(".lock") {
                            Some(name)
                        } else {
                            None
                        }
                    })
                    .collect();
                waylands.sort();
                if let Some(wl) = waylands.into_iter().next() {
                    detected.insert("WAYLAND_DISPLAY".to_string(), wl);
                    detected
                        .entry("XDG_SESSION_TYPE".to_string())
                        .or_insert_with(|| "wayland".to_string());
                }
            }
        }
        if let Some(uid) = my_uid {
            if let Ok(entries) = std::fs::read_dir("/tmp/.X11-unix") {
                let mut displays: Vec<u32> = entries
                    .filter_map(|e| e.ok())
                    .filter_map(|e| {
                        let meta = e.metadata().ok()?;
                        if meta.uid() != uid {
                            return None;
                        }
                        let name = e.file_name().to_string_lossy().to_string();
                        name.strip_prefix('X')?.parse::<u32>().ok()
                    })
                    .collect();
                displays.sort();
                if let Some(num) = displays.into_iter().next() {
                    detected.insert("DISPLAY".to_string(), format!(":{num}"));
                }
            }
        }
    }

    detected
}

pub(crate) async fn resolve_missing_desktop_env(
    explicit_env: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    #[cfg(target_os = "linux")]
    {
        let opt_out = explicit_env
            .get("MUSED_MCP_INHERIT_DESKTOP_ENV")
            .cloned()
            .or_else(|| std::env::var("MUSED_MCP_INHERIT_DESKTOP_ENV").ok());
        if let Some(v) = opt_out {
            if matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "no" | "off"
            ) {
                return BTreeMap::new();
            }
        }

        let has_display = explicit_env.contains_key("DISPLAY")
            || std::env::var_os("DISPLAY").is_some_and(|v| !v.is_empty());
        let has_wayland = explicit_env.contains_key("WAYLAND_DISPLAY")
            || std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty());
        if has_display || has_wayland {
            return BTreeMap::new();
        }

        let cached = LINUX_DESKTOP_ENV_CACHE
            .get_or_init(probe_linux_desktop_env)
            .await;
        let mut out = BTreeMap::new();
        for (k, v) in cached {
            if !explicit_env.contains_key(k)
                && std::env::var_os(k).is_none_or(|existing| existing.is_empty())
            {
                out.insert(k.clone(), v.clone());
            }
        }
        out
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = explicit_env;
        BTreeMap::new()
    }
}

// ---------------------------------------------------------------------------
// StdioMcpClient (full-duplex multiplexed JSON-RPC over stdin/stdout)
// ---------------------------------------------------------------------------

type PendingStdioReplies = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>>;

struct StdioProcHandle {
    child: Mutex<Child>,
    stdin: Arc<Mutex<ChildStdin>>,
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

    /// Write one line bounded by this phase's own timeout. A write that
    /// hits the timeout may leave a partial line in the pipe; the phase
    /// is failed either way, and the next cold start respawns the server
    /// if it cannot recover.
    async fn write_line<M: Serialize>(
        &self,
        name: &str,
        msg: &M,
        deadline: McpDeadline,
        phase: &str,
    ) -> Result<(), String> {
        let mut raw = serde_json::to_vec(msg).map_err(|e| e.to_string())?;
        raw.push(b'\n');
        deadline
            .run("stdio", name, phase, async {
                let mut stdin = self.stdin.lock().await;
                stdin
                    .write_all(&raw)
                    .await
                    .map_err(|e| format!("Failed writing to stdio MCP server '{name}': {e}"))?;
                stdin
                    .flush()
                    .await
                    .map_err(|e| format!("Failed flushing stdio MCP server '{name}': {e}"))
            })
            .await?
    }

    async fn remove_pending(&self, req_id: u64) {
        self.pending.lock().await.remove(&req_id);
    }

    /// One request phase (write + reply) under its own fresh timeout;
    /// callers create no shared deadline across phases.
    async fn send_request<M: Serialize>(
        &self,
        name: &str,
        req_id: u64,
        msg: &M,
        method: &str,
        timeout: Duration,
    ) -> Result<Value, String> {
        let deadline = McpDeadline::after(timeout);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(req_id, tx);

        if let Err(err) = self.write_line(name, msg, deadline, method).await {
            self.remove_pending(req_id).await;
            return Err(err);
        }

        match tokio::time::timeout_at(deadline.instant, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => {
                self.remove_pending(req_id).await;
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
                self.remove_pending(req_id).await;
                Err(deadline.timeout_error("stdio", name, method))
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
    instructions: RwLock<Option<String>>,
    instructions_version: AtomicU64,
    pub discovery_limits: McpDiscoveryLimits,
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
            instructions: RwLock::new(None),
            instructions_version: AtomicU64::new(0),
            discovery_limits: McpDiscoveryLimits::default(),
        }
    }

    /// Cold start: `timeout` applies per phase — initialize gets its own
    /// full timeout and the initialized notification gets a fresh one.
    /// Lock waits are not charged to either phase (a concurrent cold
    /// start's phases are each bounded, so the lock is released).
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

        let desktop_env = resolve_missing_desktop_env(&self.env).await;
        let mut cmd = Command::new(&self.command);
        cmd.args(&self.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .envs(&desktop_env)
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
                let mut reader = BufReader::with_capacity(64 * 1024, se);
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

        let stdin_shared = Arc::new(Mutex::new(stdin));
        let pending: PendingStdioReplies = Arc::new(Mutex::new(HashMap::new()));
        let alive = Arc::new(AtomicBool::new(true));
        let pending_reader = Arc::clone(&pending);
        let alive_reader = Arc::clone(&alive);
        let tail_reader = Arc::clone(&stderr_tail);
        let stdin_reader = Arc::clone(&stdin_shared);
        let cwd_for_roots = self.cwd.clone();
        let srv_name = self.name.clone();
        let stdout_task = tokio::spawn(async move {
            let mut reader = BufReader::with_capacity(64 * 1024, stdout);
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
                        if let Ok(Value::Object(mut parsed)) =
                            serde_json::from_str::<Value>(trimmed)
                        {
                            // Server-to-client JSON-RPC request (`method` + `id`): respond promptly
                            // so `ping`, `roots/list`, and unsupported methods never hang the server.
                            // Reply field order matches the old alphabetical `json!` map.
                            let is_server_request =
                                parsed.get("method").is_some_and(|v| v.as_str().is_some())
                                    && parsed.get("id").is_some_and(|v| !v.is_null());
                            if is_server_request {
                                let Some(Value::String(method)) = parsed.remove("method") else {
                                    unreachable!("checked above")
                                };
                                let req_id = parsed.remove("id").unwrap_or(Value::Null);
                                #[derive(Serialize)]
                                struct ResultReply<'a> {
                                    id: &'a Value,
                                    jsonrpc: &'a str,
                                    result: Value,
                                }
                                #[derive(Serialize)]
                                struct ErrorReply<'a> {
                                    error: ReplyError,
                                    id: &'a Value,
                                    jsonrpc: &'a str,
                                }
                                #[derive(Serialize)]
                                struct ReplyError {
                                    code: i64,
                                    message: String,
                                }
                                let raw = match method.as_str() {
                                    "ping" => serde_json::to_vec(&ResultReply {
                                        id: &req_id,
                                        jsonrpc: "2.0",
                                        result: json!({}),
                                    }),
                                    "roots/list" => {
                                        let roots: Vec<Value> = cwd_for_roots
                                            .as_ref()
                                            .and_then(|p| Url::from_directory_path(p).ok())
                                            .map(|u| {
                                                vec![json!({
                                                    "uri": u.to_string(),
                                                    "name": "workspace"
                                                })]
                                            })
                                            .unwrap_or_default();
                                        serde_json::to_vec(&ResultReply {
                                            id: &req_id,
                                            jsonrpc: "2.0",
                                            result: json!({ "roots": roots }),
                                        })
                                    }
                                    other => serde_json::to_vec(&ErrorReply {
                                        error: ReplyError {
                                            code: -32601,
                                            message: format!(
                                                "Client method not supported: {other}"
                                            ),
                                        },
                                        id: &req_id,
                                        jsonrpc: "2.0",
                                    }),
                                };
                                if let Ok(mut raw) = raw {
                                    raw.push(b'\n');
                                    let mut guard = stdin_reader.lock().await;
                                    let _ = guard.write_all(&raw).await;
                                    let _ = guard.flush().await;
                                }
                                continue;
                            }

                            if let Some(id) = parsed.get("id").and_then(|v| v.as_u64()) {
                                if let Some(tx) = pending_reader.lock().await.remove(&id) {
                                    let _ = tx.send(extract_jsonrpc_result(Value::Object(parsed)));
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
            stdin: stdin_shared,
            pending,
            alive,
            stderr_tail,
            stdout_task,
            stderr_task,
            initialized: AtomicBool::new(false),
        });

        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let capabilities = if self.cwd.is_some() {
            json!({ "roots": { "listChanged": false } })
        } else {
            json!({})
        };
        let init_msg = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "initialize",
            "params": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": capabilities,
                "clientInfo": { "name": "mused", "version": VERSION }
            }
        });
        let init_res = match handle
            .send_request(&self.name, req_id, &init_msg, "initialize", timeout)
            .await
        {
            Ok(res) => res,
            Err(err) => {
                handle.shutdown().await;
                return Err(err);
            }
        };
        set_mcp_instructions(
            &self.instructions,
            &self.instructions_version,
            extract_mcp_instructions(&init_res),
        );
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized",
            "params": {}
        });
        let _ = handle
            .write_line(
                &self.name,
                &notif,
                McpDeadline::after(timeout),
                "notifications/initialized",
            )
            .await;
        handle.initialized.store(true, Ordering::SeqCst);
        *self.proc.lock().await = Some(Arc::clone(&handle));
        Ok(handle)
    }

    /// Cold-start phases (inside `ensure_handle`) and this request phase
    /// each get their own full `timeout`; they are never combined.
    /// Borrowed params serialize straight into the frame (field order
    /// matches the old alphabetical `json!` envelope), so a large
    /// `arguments` tree is neither cloned nor rebuilt as a `Value`.
    async fn request<P: Serialize>(
        &self,
        method: &str,
        params: &P,
        timeout: Duration,
    ) -> Result<Value, String> {
        #[derive(Serialize)]
        struct BridgeRequest<'a, P: Serialize> {
            id: u64,
            jsonrpc: &'a str,
            method: &'a str,
            params: &'a P,
        }
        let handle = self.ensure_handle(timeout).await?;
        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let msg = BridgeRequest {
            id: req_id,
            jsonrpc: "2.0",
            method,
            params,
        };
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

    fn instructions(&self) -> Option<String> {
        self.instructions.read().ok().and_then(|g| g.clone())
    }

    fn instructions_version(&self) -> u64 {
        self.instructions_version.load(Ordering::SeqCst)
    }

    fn is_dead(&self) -> bool {
        self.proc
            .try_lock()
            .ok()
            .and_then(|guard| guard.as_ref().map(|handle| !handle.is_alive()))
            .unwrap_or(false)
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Arc<[Value]>, String> {
        Ok(self.list_tools_detailed(timeout).await?.tools)
    }

    async fn list_tools_detailed(&self, timeout: Duration) -> Result<McpDiscovery, String> {
        let mut catalog = ToolCatalogBuilder::new(&self.name, "stdio", self.discovery_limits);
        let mut cursor: Option<String> = None;
        loop {
            if !catalog.begin_page() {
                break;
            }
            let params = match cursor {
                Some(ref c) => json!({ "cursor": c }),
                None => json!({}),
            };
            // Each page (and any cold-start phase before it) gets its
            // own full timeout.
            let res = self.request("tools/list", &params, timeout).await?;
            cursor = catalog.add_page(&res);
            if cursor.is_none() {
                break;
            }
        }
        Ok(catalog.into_discovery())
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String> {
        let out = self.call_tool_rich(tool_name, arguments, timeout).await?;
        Ok((out.text, out.is_error))
    }

    async fn call_tool_rich(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<McpCallOutput, String> {
        let empty = json!({});
        let args = if arguments.is_object() {
            arguments
        } else {
            &empty
        };
        // `request` gives cold-start phases and the call phase each
        // their own full timeout.
        let res = self
            .request(
                "tools/call",
                &ToolCallParams {
                    arguments: args,
                    name: tool_name,
                },
                timeout,
            )
            .await?;
        Ok(format_mcp_tool_result_rich(res))
    }

    async fn close(&self) {
        let handle = { self.proc.lock().await.take() };
        if let Some(handle) = handle {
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
    instructions: RwLock<Option<String>>,
    instructions_version: AtomicU64,
    pub discovery_limits: McpDiscoveryLimits,
    /// Set after a failed initialize/list/call phase; the next
    /// `ensure_initialized` drops the stale session and re-initializes
    /// instead of reusing a dead `Mcp-Session-Id` forever.
    dead: AtomicBool,
}

/// HTTP client for MCP JSON-RPC/SSE endpoints with gzip/brotli
/// explicitly disabled: these are typically loopback/LAN servers where
/// compression buys nothing and SSE framing must stay untouched.
fn mcp_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .gzip(false)
        .brotli(false)
        .build()
        .expect("failed to build MCP HTTP client")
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
            client: mcp_http_client(),
            next_id: AtomicU64::new(1),
            init_lock: Mutex::new(()),
            state: Mutex::new(HttpSessionState {
                initialized: false,
                session_id: None,
                protocol_version: None,
            }),
            instructions: RwLock::new(None),
            instructions_version: AtomicU64::new(0),
            discovery_limits: McpDiscoveryLimits::default(),
            dead: AtomicBool::new(false),
        }
    }

    /// One phase POST under its own fresh timeout: connect, send, and
    /// body read together get `timeout`; other phases are not charged.
    async fn post_jsonrpc<P: Serialize>(
        &self,
        payload: &P,
        expect_id: Option<u64>,
        timeout: Duration,
        phase: &str,
    ) -> Result<Value, String> {
        let deadline = McpDeadline::after(timeout);
        let result = deadline
            .run("http", &self.name, phase, async {
                self.post_jsonrpc_inner(payload, expect_id, deadline, phase)
                    .await
            })
            .await
            .and_then(|inner| inner);
        if phase != "notifications/initialized" {
            self.dead.store(result.is_err(), Ordering::SeqCst);
        }
        result
    }

    async fn post_jsonrpc_inner<P: Serialize>(
        &self,
        payload: &P,
        expect_id: Option<u64>,
        deadline: McpDeadline,
        phase: &str,
    ) -> Result<Value, String> {
        let timeout = deadline.remaining_or_err("http", &self.name, phase)?;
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

        let resp = req.json(payload).send().await.map_err(|e| {
            if e.is_timeout() {
                deadline.timeout_error("http", &self.name, phase)
            } else {
                format!("HTTP MCP request to '{}' failed: {e}", self.name)
            }
        })?;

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
        if status.as_u16() >= 400 {
            let body = read_error_snippet_bytes(resp).await.map_err(|e| {
                if e.is_timeout() {
                    deadline.timeout_error("http", &self.name, phase)
                } else {
                    format!(
                        "HTTP MCP request to '{}' failed reading response body: {e}",
                        self.name
                    )
                }
            })?;
            let snippet: String = String::from_utf8_lossy(body.trim_ascii())
                .chars()
                .take(300)
                .collect();
            return Err(format!(
                "HTTP MCP server '{}' returned {}: {snippet}",
                self.name,
                status.as_u16()
            ));
        }

        let Some(eid) = expect_id else {
            return Ok(Value::Null);
        };
        if status.as_u16() == 202 {
            return Err(format!(
                "HTTP MCP server '{}' returned an empty response (HTTP {}) for request id {eid}",
                self.name,
                status.as_u16()
            ));
        }

        let read_error = |e: reqwest::Error| {
            if e.is_timeout() {
                deadline.timeout_error("http", &self.name, phase)
            } else {
                format!(
                    "HTTP MCP request to '{}' failed reading response body: {e}",
                    self.name
                )
            }
        };
        let empty_error = || {
            format!(
                "HTTP MCP server '{}' returned an empty response (HTTP {}) for request id {eid}",
                self.name,
                status.as_u16()
            )
        };

        if content_type.contains("text/event-stream") {
            // Stream the body through the byte parser and return as
            // soon as the reply event arrives; notifications before it
            // are parsed and skipped, never accumulated as text.
            let mut parser = SseParser::new();
            let mut stream = resp.bytes_stream();
            let mut scanned = 0usize;
            let mut saw_non_ws = false;
            loop {
                let mut events = Vec::new();
                match stream.next().await {
                    Some(Ok(chunk)) => {
                        scanned = scanned.saturating_add(chunk.len());
                        if scanned > MAX_HTTP_MCP_BODY_BYTES {
                            return Err(format!(
                                "HTTP MCP server '{}' SSE response exceeded the {} byte cap",
                                self.name, MAX_HTTP_MCP_BODY_BYTES
                            ));
                        }
                        saw_non_ws |= !chunk.trim_ascii().is_empty();
                        parser.feed(&chunk, &mut events).map_err(|()| {
                            format!(
                                "HTTP MCP server '{}' SSE event exceeded the {} byte cap",
                                self.name, MAX_SSE_EVENT_BYTES
                            )
                        })?;
                    }
                    Some(Err(e)) => return Err(read_error(e)),
                    None => {
                        parser.finish(&mut events).map_err(|()| {
                            format!(
                                "HTTP MCP server '{}' SSE event exceeded the {} byte cap",
                                self.name, MAX_SSE_EVENT_BYTES
                            )
                        })?;
                        if !saw_non_ws {
                            return Err(empty_error());
                        }
                        for event in &events {
                            let mut messages = Vec::new();
                            sse_json_messages(&event.data, &mut messages);
                            for msg in messages {
                                if msg.get("id").and_then(|v| v.as_u64()) == Some(eid) {
                                    return extract_jsonrpc_result(msg);
                                }
                            }
                        }
                        return Err(format!(
                            "HTTP MCP server '{}' SSE response missing reply for id {eid}",
                            self.name
                        ));
                    }
                }
                for event in &events {
                    let mut messages = Vec::new();
                    sse_json_messages(&event.data, &mut messages);
                    for msg in messages {
                        if msg.get("id").and_then(|v| v.as_u64()) == Some(eid) {
                            return extract_jsonrpc_result(msg);
                        }
                    }
                }
            }
        }

        let mut body = BytesMut::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(read_error)?;
            if body.len().saturating_add(chunk.len()) > MAX_HTTP_MCP_BODY_BYTES {
                return Err(format!(
                    "HTTP MCP server '{}' response exceeded the {} byte cap",
                    self.name, MAX_HTTP_MCP_BODY_BYTES
                ));
            }
            body.extend_from_slice(&chunk);
        }
        if body.trim_ascii().is_empty() {
            return Err(empty_error());
        }
        let parsed: Value = serde_json::from_slice(&body)
            .map_err(|e| format!("Invalid JSON from HTTP MCP server '{}': {e}", self.name))?;
        match parsed {
            Value::Array(arr) => {
                for item in arr {
                    if item.get("id").and_then(|v| v.as_u64()) == Some(eid) {
                        return extract_jsonrpc_result(item);
                    }
                }
                Err(format!(
                    "HTTP MCP server '{}' batch response missing reply for id {eid}",
                    self.name
                ))
            }
            parsed => extract_jsonrpc_result(parsed),
        }
    }

    /// Cold start: initialize and the notification each get their own
    /// full `timeout`. Lock waits are not charged to either phase.
    async fn ensure_initialized(&self, timeout: Duration) -> Result<(), String> {
        if self.state.lock().await.initialized && !self.dead.load(Ordering::SeqCst) {
            return Ok(());
        }
        let _init_guard = self.init_lock.lock().await;
        {
            let mut st = self.state.lock().await;
            if st.initialized && !self.dead.load(Ordering::SeqCst) {
                return Ok(());
            }
            if st.initialized {
                // Dead session: reconnect with a fresh initialize rather
                // than replaying the stale session id.
                st.initialized = false;
                st.session_id = None;
                self.dead.store(false, Ordering::SeqCst);
            }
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
            .post_jsonrpc(&init_payload, Some(req_id), timeout, "initialize")
            .await?;
        set_mcp_instructions(
            &self.instructions,
            &self.instructions_version,
            extract_mcp_instructions(&res),
        );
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
        // Notification gets a fresh full timeout; its failure is
        // ignored as before.
        let _ = self
            .post_jsonrpc(
                &json!({ "jsonrpc": "2.0", "method": "notifications/initialized", "params": {} }),
                None,
                timeout,
                "notifications/initialized",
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

    fn instructions(&self) -> Option<String> {
        self.instructions.read().ok().and_then(|g| g.clone())
    }

    fn instructions_version(&self) -> u64 {
        self.instructions_version.load(Ordering::SeqCst)
    }

    fn is_dead(&self) -> bool {
        self.dead.load(Ordering::SeqCst)
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Arc<[Value]>, String> {
        Ok(self.list_tools_detailed(timeout).await?.tools)
    }

    async fn list_tools_detailed(&self, timeout: Duration) -> Result<McpDiscovery, String> {
        self.ensure_initialized(timeout).await?;
        let mut catalog = ToolCatalogBuilder::new(&self.name, "http", self.discovery_limits);
        let mut cursor: Option<String> = None;
        loop {
            if !catalog.begin_page() {
                break;
            }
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
                    "tools/list",
                )
                .await?;
            cursor = catalog.add_page(&res);
            if cursor.is_none() {
                break;
            }
        }
        Ok(catalog.into_discovery())
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String> {
        let out = self.call_tool_rich(tool_name, arguments, timeout).await?;
        Ok((out.text, out.is_error))
    }

    async fn call_tool_rich(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<McpCallOutput, String> {
        // Cold-start phases and the call phase each get their own
        // full timeout; they are never combined.
        self.ensure_initialized(timeout).await?;
        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let empty = json!({});
        let args = if arguments.is_object() {
            arguments
        } else {
            &empty
        };
        let res = self
            .post_jsonrpc(
                &JsonRpcRequest {
                    id: req_id,
                    jsonrpc: "2.0",
                    method: "tools/call",
                    params: &ToolCallParams {
                        arguments: args,
                        name: tool_name,
                    },
                },
                Some(req_id),
                timeout,
                "tools/call",
            )
            .await?;
        Ok(format_mcp_tool_result_rich(res))
    }

    async fn close(&self) {
        let mut st = self.state.lock().await;
        st.initialized = false;
        st.session_id = None;
        self.dead.store(false, Ordering::SeqCst);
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
    /// Set when a started stream fails/drops; cleared on reconnect and
    /// on explicit close. Never-started clients are not dead.
    dead: AtomicBool,
}

impl SseShared {
    async fn fail_all(&self, msg: String) {
        self.initialized.store(false, Ordering::SeqCst);
        self.stream_alive.store(false, Ordering::SeqCst);
        self.dead.store(true, Ordering::SeqCst);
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
    instructions: RwLock<Option<String>>,
    instructions_version: AtomicU64,
    pub discovery_limits: McpDiscoveryLimits,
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
            client: mcp_http_client(),
            next_id: AtomicU64::new(1),
            shared: Arc::new(SseShared {
                post_url: Mutex::new(None),
                stream_error: Mutex::new(None),
                endpoint_notify: Notify::new(),
                pending: Mutex::new(HashMap::new()),
                initialized: AtomicBool::new(false),
                stream_alive: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                dead: AtomicBool::new(false),
            }),
            reader_task: Mutex::new(None),
            init_lock: Mutex::new(()),
            instructions: RwLock::new(None),
            instructions_version: AtomicU64::new(0),
            discovery_limits: McpDiscoveryLimits::default(),
        }
    }

    fn needs_initialize(&self) -> bool {
        !self.shared.initialized.load(Ordering::SeqCst)
            || !self.shared.stream_alive.load(Ordering::SeqCst)
    }

    /// Endpoint wait gets its own full `timeout` (pre-win semantics);
    /// the POST and reply wait in `send_request_raw` each get a fresh one.
    async fn ensure_stream(&self, timeout: Duration, phase: &str) -> Result<String, String> {
        let deadline = McpDeadline::after(timeout);
        if !self.shared.stream_alive.load(Ordering::SeqCst) {
            let mut task_guard = self.reader_task.lock().await;
            if !self.shared.stream_alive.load(Ordering::SeqCst) {
                if let Some(old) = task_guard.take() {
                    old.abort();
                }
                self.shared.closed.store(false, Ordering::SeqCst);
                self.shared.dead.store(false, Ordering::SeqCst);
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
                        let body = read_error_snippet_bytes(resp).await.unwrap_or_default();
                        if !shared.closed.load(Ordering::SeqCst) {
                            shared
                                .fail_all(format!(
                                    "SSE MCP server '{name}' returned {code}: {}",
                                    String::from_utf8_lossy(&body)
                                        .chars()
                                        .take(300)
                                        .collect::<String>()
                                ))
                                .await;
                        }
                        return;
                    }

                    shared.stream_alive.store(true, Ordering::SeqCst);
                    let mut stream = resp.bytes_stream();
                    let mut parser = SseParser::new();

                    async fn handle_sse_event(
                        ev_name: &[u8],
                        data: &[u8],
                        base_url: &str,
                        shared: &SseShared,
                    ) {
                        let clean_ev = if ev_name.trim_ascii().is_empty() {
                            "message".to_string()
                        } else {
                            String::from_utf8_lossy(ev_name.trim_ascii()).to_ascii_lowercase()
                        };
                        let payload = data.trim_ascii();
                        if payload.is_empty() {
                            return;
                        }
                        if clean_ev == "endpoint" {
                            let payload_text = String::from_utf8_lossy(payload);
                            let resolved = Url::parse(base_url)
                                .and_then(|b| b.join(&payload_text))
                                .map(|u| u.to_string())
                                .unwrap_or_else(|_| payload_text.to_string());
                            *shared.post_url.lock().await = Some(resolved);
                            shared.endpoint_notify.notify_waiters();
                            return;
                        }
                        if clean_ev == "message"
                            || payload.starts_with(b"{")
                            || payload.starts_with(b"[")
                        {
                            if let Ok(parsed) = serde_json::from_slice::<Value>(payload) {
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

                    loop {
                        let mut events = Vec::new();
                        match stream.next().await {
                            Some(Ok(bytes)) => {
                                if parser.feed(&bytes, &mut events).is_err() {
                                    if !shared.closed.load(Ordering::SeqCst) {
                                        shared
                                            .fail_all(format!(
                                                "SSE MCP server '{name}' stream error: SSE event exceeded the {MAX_SSE_EVENT_BYTES} byte cap"
                                            ))
                                            .await;
                                    }
                                    return;
                                }
                            }
                            Some(Err(e)) => {
                                if !shared.closed.load(Ordering::SeqCst) {
                                    shared
                                        .fail_all(format!(
                                            "SSE MCP server '{name}' stream error: {e}"
                                        ))
                                        .await;
                                }
                                return;
                            }
                            None => {
                                if parser.finish(&mut events).is_err() {
                                    if !shared.closed.load(Ordering::SeqCst) {
                                        shared
                                            .fail_all(format!(
                                                "SSE MCP server '{name}' stream error: SSE event exceeded the {MAX_SSE_EVENT_BYTES} byte cap"
                                            ))
                                            .await;
                                    }
                                    return;
                                }
                                for event in &events {
                                    handle_sse_event(&event.name, &event.data, &url, &shared).await;
                                }
                                break;
                            }
                        }
                        for event in &events {
                            handle_sse_event(&event.name, &event.data, &url, &shared).await;
                        }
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

        loop {
            if let Some(url) = self.shared.post_url.lock().await.clone() {
                return Ok(url);
            }
            if let Some(err) = self.shared.stream_error.lock().await.clone() {
                return Err(err);
            }
            if deadline.expired() {
                return Err(deadline.timeout_error("sse", &self.name, phase));
            }
            let notified = self.shared.endpoint_notify.notified();
            let _ = tokio::time::timeout_at(deadline.instant, notified).await;
        }
    }

    /// Per-phase timeouts, as before the overall-deadline change: the
    /// endpoint wait, the POST, and the reply wait each get their own
    /// full `timeout` and never consume each other's.
    async fn send_request_raw<P: Serialize>(
        &self,
        method: &str,
        params: &P,
        timeout: Duration,
    ) -> Result<Value, String> {
        let post_url = self.ensure_stream(timeout, method).await?;
        let deadline = McpDeadline::after(timeout);
        let req_id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let payload = JsonRpcRequest {
            id: req_id,
            jsonrpc: "2.0",
            method,
            params,
        };

        let (tx, rx) = oneshot::channel();
        self.shared.pending.lock().await.insert(req_id, tx);

        let mut req = self
            .client
            .post(&post_url)
            .timeout(deadline.remaining_or_err("sse", &self.name, method)?)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }

        let resp = match deadline
            .run("sse", &self.name, method, req.json(&payload).send())
            .await
        {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                self.shared.pending.lock().await.remove(&req_id);
                return Err(if e.is_timeout() {
                    deadline.timeout_error("sse", &self.name, method)
                } else {
                    format!("SSE MCP POST to '{}' failed: {e}", self.name)
                });
            }
            Err(err) => {
                self.shared.pending.lock().await.remove(&req_id);
                return Err(err);
            }
        };

        let status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_ascii_lowercase();
        let body = match deadline.run("sse", &self.name, method, resp.bytes()).await {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(e)) => {
                self.shared.pending.lock().await.remove(&req_id);
                return Err(if e.is_timeout() {
                    deadline.timeout_error("sse", &self.name, method)
                } else {
                    format!(
                        "SSE MCP POST to '{}' failed reading response body: {e}",
                        self.name
                    )
                });
            }
            Err(err) => {
                self.shared.pending.lock().await.remove(&req_id);
                return Err(err);
            }
        };

        if status >= 400 {
            self.shared.pending.lock().await.remove(&req_id);
            return Err(format!(
                "SSE MCP server '{}' POST returned {status}: {}",
                self.name,
                String::from_utf8_lossy(&body)
                    .chars()
                    .take(300)
                    .collect::<String>()
            ));
        }
        if body.len() > MAX_HTTP_MCP_BODY_BYTES {
            self.shared.pending.lock().await.remove(&req_id);
            return Err(format!(
                "SSE MCP server '{}' POST response exceeded the {} byte cap",
                self.name, MAX_HTTP_MCP_BODY_BYTES
            ));
        }

        // Some servers reply directly in the POST body instead of over SSE.
        if status == 200
            && content_type.contains("application/json")
            && !body.trim_ascii().is_empty()
        {
            if let Ok(direct) = serde_json::from_slice::<Value>(&body) {
                if direct.get("result").is_some() || direct.get("error").is_some() {
                    self.shared.pending.lock().await.remove(&req_id);
                    return extract_jsonrpc_result(direct);
                }
            }
        }

        // Reply wait is its own phase with a fresh full timeout.
        let reply_deadline = McpDeadline::after(timeout);
        let res = tokio::time::timeout_at(reply_deadline.instant, rx).await;
        self.shared.pending.lock().await.remove(&req_id);
        match res {
            Ok(Ok(Ok(msg))) => extract_jsonrpc_result(msg),
            Ok(Ok(Err(e))) => Err(e),
            Ok(Err(_)) => Err(format!("SSE MCP server '{}' channel closed", self.name)),
            Err(_) => Err(reply_deadline.timeout_error("sse", &self.name, method)),
        }
    }

    /// Cold start: initialize and the notification each get their own
    /// full `timeout`. Lock waits are not charged to either phase.
    async fn ensure_initialized(&self, timeout: Duration) -> Result<(), String> {
        if !self.needs_initialize() {
            return Ok(());
        }
        let _guard = self.init_lock.lock().await;
        if !self.needs_initialize() {
            return Ok(());
        }
        let init_res = self
            .send_request_raw(
                "initialize",
                &json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": { "name": "mused", "version": VERSION }
                }),
                timeout,
            )
            .await?;
        set_mcp_instructions(
            &self.instructions,
            &self.instructions_version,
            extract_mcp_instructions(&init_res),
        );
        let post_url = self.shared.post_url.lock().await.clone();
        if let Some(post_url) = post_url {
            // Notification gets a fresh full timeout; failure ignored.
            let deadline = McpDeadline::after(timeout);
            let mut req = self
                .client
                .post(&post_url)
                .timeout(timeout)
                .header("Content-Type", "application/json");
            for (k, v) in &self.headers {
                req = req.header(k, v);
            }
            let _ = deadline
                .run(
                    "sse",
                    &self.name,
                    "notifications/initialized",
                    req.json(&json!({
                        "jsonrpc": "2.0",
                        "method": "notifications/initialized",
                        "params": {}
                    }))
                    .send(),
                )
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

    fn instructions(&self) -> Option<String> {
        self.instructions.read().ok().and_then(|g| g.clone())
    }

    fn instructions_version(&self) -> u64 {
        self.instructions_version.load(Ordering::SeqCst)
    }

    fn is_dead(&self) -> bool {
        self.shared.dead.load(Ordering::SeqCst) && !self.shared.closed.load(Ordering::SeqCst)
    }

    async fn list_tools(&self, timeout: Duration) -> Result<Arc<[Value]>, String> {
        Ok(self.list_tools_detailed(timeout).await?.tools)
    }

    async fn list_tools_detailed(&self, timeout: Duration) -> Result<McpDiscovery, String> {
        self.ensure_initialized(timeout).await?;
        let mut catalog = ToolCatalogBuilder::new(&self.name, "sse", self.discovery_limits);
        let mut cursor: Option<String> = None;
        loop {
            if !catalog.begin_page() {
                break;
            }
            let params = match cursor {
                Some(ref c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let res = self
                .send_request_raw("tools/list", &params, timeout)
                .await?;
            cursor = catalog.add_page(&res);
            if cursor.is_none() {
                break;
            }
        }
        Ok(catalog.into_discovery())
    }

    async fn call_tool(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<(String, bool), String> {
        let out = self.call_tool_rich(tool_name, arguments, timeout).await?;
        Ok((out.text, out.is_error))
    }

    async fn call_tool_rich(
        &self,
        tool_name: &str,
        arguments: &Value,
        timeout: Duration,
    ) -> Result<McpCallOutput, String> {
        // Cold-start phases and the call phase each get their own
        // full timeout; they are never combined.
        self.ensure_initialized(timeout).await?;
        let empty = json!({});
        let args = if arguments.is_object() {
            arguments
        } else {
            &empty
        };
        let res = self
            .send_request_raw(
                "tools/call",
                &ToolCallParams {
                    arguments: args,
                    name: tool_name,
                },
                timeout,
            )
            .await?;
        Ok(format_mcp_tool_result_rich(res))
    }

    async fn close(&self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.initialized.store(false, Ordering::SeqCst);
        self.shared.stream_alive.store(false, Ordering::SeqCst);
        self.shared.dead.store(false, Ordering::SeqCst);
        *self.shared.post_url.lock().await = None;
        if let Some(task) = self.reader_task.lock().await.take() {
            task.abort();
        }
        self.shared.pending.lock().await.clear();
    }
}

// ---------------------------------------------------------------------------
// Shared external MCP client pool
// ---------------------------------------------------------------------------

/// Idle pooled clients are closed after this long with no lease
/// (env: `MUSED_MCP_POOL_IDLE_TTL_SECS`).
pub const DEFAULT_MCP_POOL_IDLE_TTL_SECS: f64 = 300.0;
/// Maximum pooled entries retained; least-recently-used idle entries are
/// evicted beyond this (env: `MUSED_MCP_POOL_MAX_ENTRIES`). Leased
/// entries are never evicted, so the pool may exceed the cap while
/// sessions hold leases.
pub const DEFAULT_MCP_POOL_MAX_ENTRIES: usize = 64;
/// Discovery failures are cached this long before a retry respawns or
/// reconnects (env: `MUSED_MCP_POOL_FAILURE_TTL_SECS`).
pub const DEFAULT_MCP_POOL_FAILURE_TTL_SECS: f64 = 5.0;

/// Tuning for [`McpClientPool`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct McpPoolConfig {
    pub idle_ttl: Duration,
    pub max_entries: usize,
    pub failure_ttl: Duration,
}

impl Default for McpPoolConfig {
    fn default() -> Self {
        Self {
            idle_ttl: Duration::from_secs_f64(DEFAULT_MCP_POOL_IDLE_TTL_SECS),
            max_entries: DEFAULT_MCP_POOL_MAX_ENTRIES,
            failure_ttl: Duration::from_secs_f64(DEFAULT_MCP_POOL_FAILURE_TTL_SECS),
        }
    }
}

impl McpPoolConfig {
    pub fn from_env(env: Option<&EnvMap>) -> Self {
        let defaults = Self::default();
        Self {
            idle_ttl: Duration::from_secs_f64(
                env_float(
                    "MUSED_MCP_POOL_IDLE_TTL_SECS",
                    DEFAULT_MCP_POOL_IDLE_TTL_SECS,
                    env,
                )
                .clamp(0.0, 86_400.0),
            ),
            max_entries: env_int(
                "MUSED_MCP_POOL_MAX_ENTRIES",
                defaults.max_entries as i64,
                env,
            )
            .max(1) as usize,
            failure_ttl: Duration::from_secs_f64(
                env_float(
                    "MUSED_MCP_POOL_FAILURE_TTL_SECS",
                    DEFAULT_MCP_POOL_FAILURE_TTL_SECS,
                    env,
                )
                .clamp(0.0, 86_400.0),
            ),
        }
    }
}

/// Effective transport identity for pooling. The original server name is
/// deliberately excluded; the final (post-collision-rename) name is part
/// of [`McpPoolKey`], and env/headers are already canonical `BTreeMap`s
/// from spec normalization.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum McpPoolTransportKey {
    Stdio {
        command: String,
        args: Vec<String>,
        env: BTreeMap<String, String>,
    },
    Http {
        url: String,
        headers: BTreeMap<String, String>,
    },
    Sse {
        url: String,
        headers: BTreeMap<String, String>,
    },
}

/// Byte-identical effective configuration required to share a client and
/// its catalog: final server name, effective cwd, transport payload,
/// timeouts, discovery limits, and result cap.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct McpPoolKey {
    final_name: String,
    cwd: Option<PathBuf>,
    transport: McpPoolTransportKey,
    call_timeout: Duration,
    discover_timeout: Duration,
    discovery_limits: McpDiscoveryLimits,
    result_max_chars: usize,
}

impl McpPoolKey {
    fn new(
        final_name: &str,
        spec: &McpServerSpec,
        cwd: Option<PathBuf>,
        call_timeout: Duration,
        discover_timeout: Duration,
        discovery_limits: McpDiscoveryLimits,
        result_max_chars: usize,
    ) -> Self {
        let transport = match spec {
            McpServerSpec::Stdio {
                command, args, env, ..
            } => McpPoolTransportKey::Stdio {
                command: command.clone(),
                args: args.clone(),
                env: env.clone(),
            },
            McpServerSpec::Http { url, headers, .. } => McpPoolTransportKey::Http {
                url: url.clone(),
                headers: headers.clone(),
            },
            McpServerSpec::Sse { url, headers, .. } => McpPoolTransportKey::Sse {
                url: url.clone(),
                headers: headers.clone(),
            },
        };
        Self {
            final_name: final_name.to_string(),
            cwd,
            transport,
            call_timeout,
            discover_timeout,
            discovery_limits,
            result_max_chars,
        }
    }
}

fn create_external_client(
    final_name: &str,
    spec: McpServerSpec,
    cwd: Option<PathBuf>,
    discovery_limits: McpDiscoveryLimits,
) -> (Arc<dyn McpClient>, &'static str) {
    match spec {
        McpServerSpec::Stdio {
            command, args, env, ..
        } => {
            let mut client = StdioMcpClient::new(final_name.to_string(), command, args, env, cwd);
            client.discovery_limits = discovery_limits;
            (Arc::new(client), "stdio")
        }
        McpServerSpec::Http { url, headers, .. } => {
            let mut client = HttpMcpClient::new(final_name.to_string(), url, headers);
            client.discovery_limits = discovery_limits;
            (Arc::new(client), "http")
        }
        McpServerSpec::Sse { url, headers, .. } => {
            let mut client = SseMcpClient::new(final_name.to_string(), url, headers);
            client.discovery_limits = discovery_limits;
            (Arc::new(client), "sse")
        }
    }
}

#[derive(Clone)]
enum DiscoveryOutcome {
    Completed(Result<McpDiscovery, String>),
    Cancelled,
}

struct DiscoveryFlight {
    id: u64,
    generation: u64,
    done: watch::Sender<Option<DiscoveryOutcome>>,
}

struct CachedCatalog {
    result: Result<McpDiscovery, String>,
    completed_at: Instant,
}

struct PoolEntryState {
    leases: usize,
    last_used: Instant,
    generation: u64,
    catalog: Option<CachedCatalog>,
    in_flight: Option<Arc<DiscoveryFlight>>,
}

struct PoolEntry {
    client: Arc<dyn McpClient>,
    transport: &'static str,
    state: StdMutex<PoolEntryState>,
}

struct McpPoolInner {
    config: McpPoolConfig,
    entries: StdMutex<HashMap<McpPoolKey, Arc<PoolEntry>>>,
    changed: Arc<Notify>,
    reaper_started: AtomicBool,
    next_flight_id: AtomicU64,
}

impl McpPoolInner {
    fn spawn_close(client: Arc<dyn McpClient>) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                client.close().await;
            });
        }
    }

    fn spawn_closes(clients: Vec<Arc<dyn McpClient>>) {
        for client in clients {
            Self::spawn_close(client);
        }
    }

    /// Remove expired idle entries and LRU idle entries beyond the cap.
    /// Returns clients to close plus how long the reaper may sleep before
    /// the next idle expiry. Leased entries are never evicted.
    fn collect_evictions(&self) -> (Vec<Arc<dyn McpClient>>, Duration) {
        let now = Instant::now();
        let mut evicted = Vec::new();
        let mut next_wait = Duration::from_secs(3600);
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let snapshot: Vec<(McpPoolKey, Arc<PoolEntry>)> = entries
            .iter()
            .map(|(k, v)| (k.clone(), Arc::clone(v)))
            .collect();
        for (key, entry) in &snapshot {
            let state = entry
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.leases == 0 {
                let idle_for = now.saturating_duration_since(state.last_used);
                if idle_for >= self.config.idle_ttl {
                    if entries
                        .get(key)
                        .is_some_and(|current| Arc::ptr_eq(current, entry))
                    {
                        entries.remove(key);
                        evicted.push(Arc::clone(&entry.client));
                    }
                } else {
                    next_wait = next_wait.min(self.config.idle_ttl - idle_for);
                }
            }
        }
        while entries.len() > self.config.max_entries {
            let mut lru: Option<(McpPoolKey, Arc<PoolEntry>, Instant)> = None;
            for (key, entry) in entries.iter() {
                let state = entry
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.leases == 0
                    && lru
                        .as_ref()
                        .is_none_or(|(_, _, last_used)| state.last_used < *last_used)
                {
                    lru = Some((key.clone(), Arc::clone(entry), state.last_used));
                }
            }
            let Some((key, entry, _)) = lru else {
                break;
            };
            entries.remove(&key);
            evicted.push(Arc::clone(&entry.client));
        }
        (evicted, next_wait)
    }

    fn enforce_limits(&self) {
        let (evicted, _) = self.collect_evictions();
        Self::spawn_closes(evicted);
        self.changed.notify_one();
    }

    fn ensure_reaper(self: &Arc<Self>) {
        if self.reaper_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.reaper_started.store(false, Ordering::SeqCst);
            return;
        };
        let weak: Weak<Self> = Arc::downgrade(self);
        handle.spawn(async move {
            loop {
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let (evicted, wait) = inner.collect_evictions();
                for client in evicted {
                    client.close().await;
                }
                let changed_notify = Arc::clone(&inner.changed);
                let changed = changed_notify.notified();
                drop(inner);
                tokio::select! {
                    _ = changed => {}
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        });
    }
}

impl Drop for McpPoolInner {
    fn drop(&mut self) {
        if let Ok(mut entries) = self.entries.lock() {
            let clients: Vec<Arc<dyn McpClient>> = entries
                .drain()
                .map(|(_, entry)| entry.client.clone())
                .collect();
            Self::spawn_closes(clients);
        }
    }
}

/// Agent-level pool of external MCP clients shared across sessions whose
/// effective server configuration is byte-identical (see [`McpPoolKey`]).
/// Built-in workspace/desktop tools are never pooled; they stay
/// per-session. Sessions hold refcounted leases: closing one session
/// releases its leases without killing a client another session still
/// holds, and the last release starts the idle TTL.
pub struct McpClientPool {
    inner: Arc<McpPoolInner>,
}

impl McpClientPool {
    pub fn new(config: McpPoolConfig) -> Self {
        Self {
            inner: Arc::new(McpPoolInner {
                config,
                entries: StdMutex::new(HashMap::new()),
                changed: Arc::new(Notify::new()),
                reaper_started: AtomicBool::new(false),
                next_flight_id: AtomicU64::new(1),
            }),
        }
    }

    pub fn from_env(env: Option<&EnvMap>) -> Self {
        Self::new(McpPoolConfig::from_env(env))
    }

    pub fn config(&self) -> McpPoolConfig {
        self.inner.config
    }

    pub fn entry_count(&self) -> usize {
        self.inner
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .len()
    }

    pub fn idle_entry_count(&self) -> usize {
        let entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        entries
            .values()
            .filter(|entry| {
                entry
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .leases
                    == 0
            })
            .count()
    }

    /// Close every pooled client now (agent shutdown). Outstanding
    /// leases become detached; releasing them afterwards is a no-op for
    /// the pool.
    pub async fn close_all(&self) {
        let clients: Vec<Arc<dyn McpClient>> = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            entries
                .drain()
                .map(|(_, entry)| entry.client.clone())
                .collect()
        };
        self.inner.changed.notify_one();
        futures_util::future::join_all(clients.iter().map(|client| client.close())).await;
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn acquire(
        &self,
        final_name: &str,
        spec: McpServerSpec,
        cwd: Option<PathBuf>,
        call_timeout: Duration,
        discover_timeout: Duration,
        discovery_limits: McpDiscoveryLimits,
        result_max_chars: usize,
    ) -> McpPoolLease {
        self.inner.ensure_reaper();
        let key = McpPoolKey::new(
            final_name,
            &spec,
            cwd.clone(),
            call_timeout,
            discover_timeout,
            discovery_limits,
            result_max_chars,
        );
        let entry = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(existing) = entries.get(&key) {
                Arc::clone(existing)
            } else {
                let (client, transport) =
                    create_external_client(final_name, spec, cwd, discovery_limits);
                let entry = Arc::new(PoolEntry {
                    client,
                    transport,
                    state: StdMutex::new(PoolEntryState {
                        leases: 0,
                        last_used: Instant::now(),
                        generation: 0,
                        catalog: None,
                        in_flight: None,
                    }),
                });
                entries.insert(key, Arc::clone(&entry));
                entry
            }
        };
        {
            let mut state = entry
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.leases += 1;
            state.last_used = Instant::now();
        }
        self.inner.enforce_limits();
        McpPoolLease {
            pool: Arc::clone(&self.inner),
            entry,
            released: AtomicBool::new(false),
        }
    }
}

impl Default for McpClientPool {
    fn default() -> Self {
        Self::new(McpPoolConfig::default())
    }
}

/// One session's refcounted hold on a pooled client. Dropping or
/// releasing the last lease starts the idle TTL; the client itself is
/// closed only on idle expiry, LRU eviction, or pool shutdown.
pub struct McpPoolLease {
    pool: Arc<McpPoolInner>,
    entry: Arc<PoolEntry>,
    released: AtomicBool,
}

struct DiscoveryFlightGuard {
    entry: Arc<PoolEntry>,
    flight: Arc<DiscoveryFlight>,
    completed: bool,
}

impl Drop for DiscoveryFlightGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        // Leader was cancelled: clear the flight and wake followers so
        // one of them retries as leader instead of hanging.
        {
            let mut state = self
                .entry
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if state
                .in_flight
                .as_ref()
                .is_some_and(|current| current.id == self.flight.id)
            {
                state.in_flight = None;
            }
        }
        let _ = self.flight.done.send(Some(DiscoveryOutcome::Cancelled));
    }
}

impl McpPoolLease {
    pub(crate) fn client(&self) -> Arc<dyn McpClient> {
        Arc::clone(&self.entry.client)
    }

    pub(crate) fn transport(&self) -> &'static str {
        self.entry.transport
    }

    pub(crate) fn release(&self) {
        if self.released.swap(true, Ordering::SeqCst) {
            return;
        }
        {
            let mut state = self
                .entry
                .state
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state.leases = state.leases.saturating_sub(1);
            state.last_used = Instant::now();
        }
        self.pool.enforce_limits();
    }

    /// Release and, if this was the last lease, evict + close now
    /// instead of starting idle TTL. Used when a prepared attach is
    /// discarded before any session existed (failed session/start):
    /// discovery spawned the server speculatively, so cleanup must not
    /// leave it warm. A client another session leases is untouched.
    pub(crate) async fn discard(&self) {
        self.release();
        let idle = self
            .entry
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .leases
            == 0;
        if !idle {
            return;
        }
        {
            let mut entries = self
                .pool
                .entries
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            entries.retain(|_, entry| !Arc::ptr_eq(entry, &self.entry));
        }
        self.pool.changed.notify_one();
        self.entry.client.close().await;
    }

    fn touch(&self) {
        let mut state = self
            .entry
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.last_used = Instant::now();
    }

    /// Discard the cached catalog (dead server, or a call that left the
    /// connection dead) so the next discovery respawns/reconnects. An
    /// in-flight discovery is left to finish; its result is the
    /// linearization point for sessions already waiting on it.
    pub(crate) fn invalidate_catalog(&self) {
        let mut state = self
            .entry
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.in_flight.is_none() && state.catalog.is_some() {
            state.catalog = None;
            state.generation += 1;
        }
    }

    pub(crate) fn before_call(&self) {
        if self.entry.client.is_dead() {
            self.invalidate_catalog();
        }
    }

    pub(crate) fn after_call(&self) {
        self.touch();
        if self.entry.client.is_dead() {
            self.invalidate_catalog();
        }
    }

    /// Discover the catalog, sharing one in-flight discovery and the
    /// cached result across leases. `force` (session `/reload`)
    /// invalidates the cached catalog/failure and rediscovers on the
    /// same warm client; a healthy stdio process is not restarted,
    /// matching pre-pool reload semantics.
    pub(crate) async fn discover(
        &self,
        timeout: Duration,
        force: bool,
    ) -> Result<McpDiscovery, String> {
        if self.released.load(Ordering::SeqCst) {
            return self.entry.client.list_tools_detailed(timeout).await;
        }
        // `force` invalidates exactly once; a cancelled-flight retry
        // joins/leads the fresh flight instead of invalidating again.
        let mut force_pending = force;
        loop {
            enum Action {
                Cached(Result<McpDiscovery, String>),
                Join(
                    Arc<DiscoveryFlight>,
                    watch::Receiver<Option<DiscoveryOutcome>>,
                ),
                Lead(Arc<DiscoveryFlight>),
            }
            let force_now = force_pending;
            force_pending = false;
            let action = {
                let mut state = self
                    .entry
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if force_now {
                    state.generation += 1;
                    state.catalog = None;
                    state.in_flight = None;
                } else if state.in_flight.is_none()
                    && state.catalog.is_some()
                    && self.entry.client.is_dead()
                {
                    state.catalog = None;
                    state.generation += 1;
                }
                let cached = if force_now {
                    None
                } else {
                    state.catalog.as_ref().and_then(|cached| {
                        let serve = match &cached.result {
                            Ok(_) => true,
                            Err(_) => cached.completed_at.elapsed() < self.pool.config.failure_ttl,
                        };
                        serve.then(|| cached.result.clone())
                    })
                };
                if let Some(result) = cached {
                    Action::Cached(result)
                } else if let Some(flight) = &state.in_flight {
                    Action::Join(Arc::clone(flight), flight.done.subscribe())
                } else {
                    let flight = Arc::new(DiscoveryFlight {
                        id: self.pool.next_flight_id.fetch_add(1, Ordering::SeqCst),
                        generation: state.generation,
                        done: watch::channel(None).0,
                    });
                    state.in_flight = Some(Arc::clone(&flight));
                    Action::Lead(flight)
                }
            };
            match action {
                Action::Cached(result) => {
                    self.touch();
                    return result;
                }
                Action::Join(_flight, mut receiver) => {
                    let outcome = loop {
                        if let Some(outcome) = receiver.borrow().clone() {
                            break outcome;
                        }
                        if receiver.changed().await.is_err() {
                            break DiscoveryOutcome::Cancelled;
                        }
                    };
                    match outcome {
                        DiscoveryOutcome::Completed(result) => {
                            self.touch();
                            return result;
                        }
                        DiscoveryOutcome::Cancelled => continue,
                    }
                }
                Action::Lead(flight) => {
                    let mut guard = DiscoveryFlightGuard {
                        entry: Arc::clone(&self.entry),
                        flight: Arc::clone(&flight),
                        completed: false,
                    };
                    let result = self.entry.client.list_tools_detailed(timeout).await;
                    {
                        let mut state = self
                            .entry
                            .state
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if state.generation == flight.generation {
                            state.catalog = Some(CachedCatalog {
                                result: result.clone(),
                                completed_at: Instant::now(),
                            });
                        }
                        if state
                            .in_flight
                            .as_ref()
                            .is_some_and(|current| current.id == flight.id)
                        {
                            state.in_flight = None;
                        }
                        state.last_used = Instant::now();
                    }
                    let _ = flight
                        .done
                        .send(Some(DiscoveryOutcome::Completed(result.clone())));
                    guard.completed = true;
                    return result;
                }
            }
        }
    }
}

impl Drop for McpPoolLease {
    fn drop(&mut self) {
        self.release();
    }
}

/// One external server attached to a session bridge: either an owned
/// client (unpooled bridge) or a pooled lease. Closing a bridge closes
/// owned clients and releases pooled leases.
struct ExternalMcpClient {
    client: Arc<dyn McpClient>,
    transport: &'static str,
    lease: Option<McpPoolLease>,
}

impl ExternalMcpClient {
    async fn discover(&self, timeout: Duration, force: bool) -> Result<McpDiscovery, String> {
        match &self.lease {
            Some(lease) => lease.discover(timeout, force).await,
            None => self.client.list_tools_detailed(timeout).await,
        }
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

/// Truncate owned text to `max_chars` chars (0 = unlimited) with the
/// exact legacy suffix. Byte length <= cap returns the string by move
/// with no scan; over-cap text is scanned once, truncated in place,
/// and the suffix appended, so no prefix copy is made either.
fn truncate_text(mut text: String, max_chars: usize) -> String {
    if max_chars == 0 || text.len() <= max_chars {
        return text;
    }
    if text.is_ascii() {
        // Byte length == char count; boundary is `keep` itself.
        let total = text.len();
        let suffix = format!("\n... [truncated, {total} chars total]");
        let keep = max_chars.saturating_sub(suffix.len()).max(1);
        text.truncate(keep);
        text.push_str(&suffix);
        return text;
    }
    // One pass: total char count (for the suffix) plus the byte
    // boundary after each candidate `keep` count. `keep` depends on
    // the suffix length, which depends on the decimal digits of
    // `total`; total <= byte length, so candidates span the digit
    // lengths of 1..=text.len(). Candidates cluster just below
    // `max_chars`, so the boundary check only runs near the cap.
    let max_digits = text.len().to_string().len();
    let mut boundaries = [(0usize, usize::MAX); 20];
    let mut n_boundaries = 0usize;
    for digits in 1..=max_digits.min(20) {
        // Suffix: 17-char prefix + digits + 13-char tail.
        let suffix_len = 17 + digits + 13;
        let keep = max_chars.saturating_sub(suffix_len).max(1);
        if n_boundaries == 0 || boundaries[n_boundaries - 1].0 != keep {
            boundaries[n_boundaries] = (keep, usize::MAX);
            n_boundaries += 1;
        }
    }
    let min_keep = boundaries[..n_boundaries]
        .iter()
        .map(|&(k, _)| k)
        .min()
        .unwrap_or(0);
    let max_keep = boundaries[..n_boundaries]
        .iter()
        .map(|&(k, _)| k)
        .max()
        .unwrap_or(0);
    let mut total = 0usize;
    for (byte_idx, _) in text.char_indices() {
        // Byte offset of char `total` (0-based) is the boundary
        // after `total` kept chars.
        if total >= min_keep && total <= max_keep {
            for (keep, boundary) in &mut boundaries[..n_boundaries] {
                if *keep == total {
                    *boundary = byte_idx;
                }
            }
        }
        total += 1;
    }
    if total <= max_chars {
        return text;
    }
    let suffix = format!("\n... [truncated, {total} chars total]");
    let keep = max_chars.saturating_sub(suffix.len()).max(1);
    let boundary = boundaries[..n_boundaries]
        .iter()
        .find(|&&(k, _)| k == keep)
        .map(|&(_, b)| b)
        .filter(|&b| b != usize::MAX)
        .unwrap_or(text.len());
    text.truncate(boundary);
    text.push_str(&suffix);
    text
}

fn format_compact_json_scalar(val: &Value) -> String {
    match val {
        Value::String(s) => format!("\"{s}\""),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        Value::Null => "null".to_string(),
        _ => val.to_string(),
    }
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
        let type_str = if let Some(arr) = pspec.get("enum").and_then(|v| v.as_array()) {
            let shown: Vec<String> = arr.iter().take(6).map(format_compact_json_scalar).collect();
            if arr.len() > 6 {
                format!("{}|...", shown.join("|"))
            } else {
                shown.join("|")
            }
        } else {
            pspec
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("any")
                .to_string()
        };
        let default_suffix = pspec
            .get("default")
            .filter(|v| v.is_string() || v.is_boolean() || v.is_number())
            .map(|v| format!("={}", format_compact_json_scalar(v)))
            .unwrap_or_default();
        let mark = if required.contains(pname.as_str()) {
            ""
        } else {
            "?"
        };
        parts.push(format!("{pname}{mark}: {type_str}{default_suffix}"));
    }
    parts.join(", ")
}

fn next_unique_server_name(taken: &HashSet<String>, base: &str) -> String {
    if !taken.contains(base) {
        return base.to_string();
    }
    let mut suffix = 2usize;
    loop {
        let candidate = format!("{base}-{suffix}");
        if !taken.contains(&candidate) {
            return candidate;
        }
        suffix += 1;
    }
}

fn is_external_desktop_name(name: &str) -> bool {
    let lower = name.trim().to_ascii_lowercase();
    let compact: String = lower
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    matches!(
        lower.as_str(),
        "computer-use"
            | "computer_use"
            | "computeruse"
            | "desktop"
            | "host-desktop"
            | "host_desktop"
            | "desktop-control"
            | "desktop_control"
            | "windows-mcp"
            | "windows_mcp"
            | "macos-use"
            | "macos_use"
            | "gui-control"
            | "gui_control"
    ) || matches!(
        compact.as_str(),
        "computeruse" | "computerusemcp" | "windowsmcp" | "macosuse" | "hostdesktop"
    )
}

fn is_external_computer_use_spec(spec: &McpServerSpec) -> bool {
    if is_external_desktop_name(spec.name()) {
        return true;
    }
    if let McpServerSpec::Stdio { command, args, .. } = spec {
        let mut hay = command.to_ascii_lowercase();
        for a in args {
            hay.push(' ');
            hay.push_str(&a.to_ascii_lowercase());
        }
        return hay.contains("computer-use-mcp")
            || hay.contains("@zavora-ai/computer-use")
            || hay.contains("windows-mcp")
            || hay.contains("domdomegg/computer-use");
    }
    false
}

fn is_competing_computer_use_toolset(tlist: &[Value], server: &str) -> bool {
    let prefix = format!("{server}.");
    let mut has_preview = false;
    let mut has_device = false;
    let mut has_screenshot = false;
    let mut has_desktop_action = false;
    for desc in tlist.iter() {
        let raw_name = desc.get("name").and_then(|v| v.as_str()).unwrap_or("");
        let short = raw_name.strip_prefix(&prefix).unwrap_or(raw_name);
        let low = short.to_ascii_lowercase();
        if low.starts_with("preview_") {
            has_preview = true;
        }
        if low.starts_with("device_") {
            has_device = true;
        }
        if low == "screenshot" {
            has_screenshot = true;
        }
        if matches!(
            low.as_str(),
            "click" | "type" | "key" | "mouse_move" | "observe" | "left_click"
        ) {
            has_desktop_action = true;
        }
    }
    has_screenshot && has_desktop_action && !has_preview && !has_device
}

/// Per-tool metadata distilled from one discovery catalog, keyed by
/// `(server, tool)` in [`ToolIndex`]. `annotations` is the first matching
/// descriptor carrying an annotations object and `max_result_chars`
/// comes from the first matching descriptor only (even when that
/// descriptor has no `_meta` cap). `read_only`/`parallel_safe` are
/// decided by the first matching descriptor carrying a boolean
/// `readOnlyHint`, evaluating that same descriptor's other hints (see
/// [`annotation_trust`]), so hints are never mixed across descriptors.
#[derive(Debug, Default, Clone)]
struct ToolMeta {
    annotations: Option<Arc<Value>>,
    read_only: Option<bool>,
    parallel_safe: Option<bool>,
    max_result_chars: Option<usize>,
    result_cap_seen: bool,
}

/// Trust decision for one descriptor's `annotations`, or `None` when it
/// carries no boolean `readOnlyHint` (unknown: never trusted).
///
/// Returns `(read_only, parallel_safe)`:
/// - `read_only`: `readOnlyHint == true` and no contradictory
///   `destructiveHint`. A tool claiming both read-only and destructive
///   is lying or confused, so it is trusted as neither read-only (no
///   permission auto-allow) nor parallel-safe. `destructiveHint` absent
///   or explicitly `false` is fine (the MCP default of `true` only
///   applies to non-read-only tools; requiring explicit `false` would
///   distrust every server that omits it on read-only tools). A
///   malformed non-boolean value counts as contradictory.
/// - `parallel_safe`: additionally requires no `openWorldHint == true`
///   (absent or explicit `false` passes; malformed fails). Open-world
///   read-only tools (web fetch/search) stay read-only for permissions
///   but serialize in lanes: they interact with external state whose
///   ordering, snapshot consistency, and rate limits we cannot assume
///   are safe to overlap.
fn annotation_trust(annotations: &Value) -> Option<(bool, bool)> {
    let read_only_hint = annotations.get("readOnlyHint")?.as_bool()?;
    let hint_absent_or_false = |key: &str| match annotations.get(key) {
        None => true,
        Some(v) => v.as_bool() == Some(false),
    };
    let read_only = read_only_hint && hint_absent_or_false("destructiveHint");
    let parallel_safe = read_only && hint_absent_or_false("openWorldHint");
    Some((read_only, parallel_safe))
}

/// Discovery index over the merged tool catalog: `(server, tool)` metadata
/// plus tool-name -> servers for unique-tool lookup. Rebuilt whenever
/// discovery merges a new catalog; lookups never scan descriptor lists.
/// `name` with a leading `{prefix}.` removed, without allocating the
/// dotted prefix string.
fn strip_dotted_prefix<'a>(name: &'a str, prefix: &str) -> Option<&'a str> {
    name.strip_prefix(prefix)?.strip_prefix('.')
}

#[derive(Debug, Default)]
struct ToolIndex {
    // Nested by server so `meta` lookups borrow both keys instead of
    // allocating a `(String, String)` tuple key per resolve.
    by_server_tool: HashMap<String, HashMap<String, ToolMeta>>,
    servers_by_tool: HashMap<String, Vec<String>>,
}

impl ToolIndex {
    fn build(tools: &ToolCatalog) -> Self {
        let mut index = ToolIndex::default();
        for (srv, tlist) in tools {
            for desc in tlist.iter() {
                let dname = desc.get("name").and_then(|v| v.as_str()).unwrap_or("");
                // Unique-tool lookup keys: the descriptor name, plus the
                // unprefixed name for built-in workspace/desktop tools.
                let mut lookup_names = vec![dname.to_string()];
                if srv == WORKSPACE_SERVER_NAME {
                    if let Some(rest) = dname.strip_prefix("workspace.") {
                        lookup_names.push(rest.to_string());
                    }
                } else if srv == DESKTOP_SERVER_NAME {
                    if let Some(rest) = dname.strip_prefix("desktop.") {
                        lookup_names.push(rest.to_string());
                    }
                }
                for name in lookup_names {
                    let servers = index.servers_by_tool.entry(name).or_default();
                    if !servers.contains(srv) {
                        servers.push(srv.clone());
                    }
                }
                // Metadata keys: a call resolves to `short_tool` and matches
                // descriptors named `short_tool` or `{srv}.{short_tool}`, so
                // index the descriptor under both its full name and, when it
                // carries this server's prefix, its short name.
                let mut keys = vec![dname.to_string()];
                if let Some(rest) = strip_dotted_prefix(dname, srv) {
                    keys.push(rest.to_string());
                }
                let annotations = desc
                    .get("annotations")
                    .filter(|v| v.is_object())
                    .map(|v| Arc::new(v.clone()));
                let trust = desc.get("annotations").and_then(annotation_trust);
                let max_result_chars = desc
                    .get("_meta")
                    .or_else(|| desc.get("meta"))
                    .and_then(|m| m.get("anthropic/maxResultSizeChars"))
                    .and_then(|v| v.as_u64())
                    .map(|n| (n as usize).min(MAX_MCP_RESULT_CAP_CHARS));
                let server_metas = index.by_server_tool.entry(srv.clone()).or_default();
                for key in keys {
                    let meta = server_metas.entry(key).or_default();
                    if meta.annotations.is_none() {
                        meta.annotations = annotations.clone();
                    }
                    if meta.read_only.is_none() {
                        if let Some((read_only, parallel_safe)) = trust {
                            meta.read_only = Some(read_only);
                            meta.parallel_safe = Some(parallel_safe);
                        }
                    }
                    if !meta.result_cap_seen {
                        meta.result_cap_seen = true;
                        meta.max_result_chars = max_result_chars;
                    }
                }
            }
        }
        index
    }

    fn meta(&self, server: &str, tool: &str) -> Option<&ToolMeta> {
        self.by_server_tool.get(server)?.get(tool)
    }
}

/// One call target resolved exactly once: server/tool after dotted-name and
/// unique-tool resolution, built-in workspace/desktop classification,
/// read-only classification, and the discovery metadata execution needs.
/// Permission planning and execution share this snapshot, so the target
/// that was permission-checked is the target that runs.
#[derive(Debug, Clone)]
pub struct ResolvedCall {
    pub server: String,
    pub tool: String,
    pub is_workspace: bool,
    pub is_desktop: bool,
    /// Trusted read-only: `readOnlyHint == true` with no contradictory
    /// `destructiveHint` (see `annotation_trust`), a read-only built-in
    /// desktop tool, or an exact known read-only built-in workspace
    /// tool. Unknown, mutating, or self-contradictory tools are `false`.
    pub read_only: bool,
    /// May overlap with adjacent parallel-safe calls in its lane:
    /// trusted read-only with no `openWorldHint == true`, or an exact
    /// known read-only built-in workspace tool. Desktop calls are never
    /// parallel-safe; unknown-annotation calls serialize as barriers.
    pub parallel_safe: bool,
    /// Shared with the discovery index; cloning a resolved call bumps
    /// the `Arc` instead of deep-cloning the annotations object.
    pub annotations: Option<Arc<Value>>,
    pub max_result_chars: Option<usize>,
}

/// Session-scoped bridge merging built-in `workspace.*` and `desktop.*` tools with external MCP servers.
pub struct SessionMcpBridge {
    pub local_fs: Option<Arc<ConfinedWorkspaceFS>>,
    pub desktop: Option<Arc<BuiltInDesktop>>,
    pub timeout: Duration,
    pub discover_timeout: Duration,
    pub discovery_limits: McpDiscoveryLimits,
    pub result_max_chars: usize,
    clients: BTreeMap<String, ExternalMcpClient>,
    tools: Mutex<Arc<ToolCatalog>>,
    tool_index: Mutex<ToolIndex>,
    order_by_len_desc: Vec<String>,
    /// `order` as a set for O(1) known-server checks in resolve.
    order_set: HashSet<String>,
    status: Mutex<BTreeMap<String, ServerStatus>>,
    order: Vec<String>,
    diagnostics: Vec<String>,
    /// Partial-catalog diagnostics from the latest discovery, keyed by
    /// server so re-discovery replaces rather than duplicates them.
    discovery_diagnostics: RwLock<BTreeMap<String, String>>,
    /// Bumped only when `discovery_diagnostics` actually changes.
    discovery_diagnostics_version: AtomicU64,
    /// One-entry rendered-catalog cache; see
    /// [`SessionMcpBridge::build_tools_catalog_arc`].
    catalog_cache: StdMutex<Option<CatalogCacheEntry>>,
}

/// Cached `[Local MCP Tools]` render. The key retains the catalog
/// `Arc` (identity-compared, so no address-reuse false hit) plus
/// the diagnostics and per-server instructions versions the render
/// depended on. Server order, static diagnostics, and
/// local-workspace/desktop presence are immutable for the bridge
/// lifetime, so they need no key slot.
struct CatalogCacheEntry {
    catalog: Arc<ToolCatalog>,
    diagnostics_version: u64,
    instruction_versions: Vec<u64>,
    rendered: Arc<str>,
}

impl SessionMcpBridge {
    /// Unpooled bridge: external clients are owned by this session and
    /// closed with it.
    pub fn new(
        mcp_servers: &[Value],
        local_fs: Option<Arc<ConfinedWorkspaceFS>>,
        env: Option<&EnvMap>,
    ) -> Self {
        Self::new_inner(mcp_servers, local_fs, env, None)
    }

    /// Pooled bridge: external clients/catalogs are shared through
    /// `pool` with sessions whose effective configuration is identical.
    /// Built-in workspace/desktop tools remain per-session, and closing
    /// this bridge only releases its leases.
    pub fn new_pooled(
        mcp_servers: &[Value],
        local_fs: Option<Arc<ConfinedWorkspaceFS>>,
        env: Option<&EnvMap>,
        pool: Arc<McpClientPool>,
    ) -> Self {
        Self::new_inner(mcp_servers, local_fs, env, Some(pool))
    }

    fn new_inner(
        mcp_servers: &[Value],
        local_fs: Option<Arc<ConfinedWorkspaceFS>>,
        env: Option<&EnvMap>,
        pool: Option<Arc<McpClientPool>>,
    ) -> Self {
        let timeout_secs = env_float("MUSED_MCP_TIMEOUT", DEFAULT_MCP_TIMEOUT_SECS, env).max(0.5);
        let discover_secs = env_float(
            "MUSED_MCP_DISCOVER_TIMEOUT",
            DEFAULT_MCP_DISCOVER_TIMEOUT_SECS,
            env,
        )
        .max(0.5);
        let discovery_limits = McpDiscoveryLimits::from_env(env);
        let result_max_chars = env_int(
            "MUSED_MCP_RESULT_MAX_CHARS",
            DEFAULT_MCP_RESULT_MAX_CHARS as i64,
            env,
        )
        .max(0) as usize;

        let mut clients: BTreeMap<String, ExternalMcpClient> = BTreeMap::new();
        let mut tools: ToolCatalog = BTreeMap::new();
        let mut status: BTreeMap<String, ServerStatus> = BTreeMap::new();
        let mut order: Vec<String> = Vec::new();
        let mut diagnostics: Vec<String> = Vec::new();
        let mut taken: HashSet<String> = HashSet::new();

        // First validate all external MCP server specs and record clear diagnostics for invalid ones.
        let mut valid_specs: Vec<McpServerSpec> = Vec::new();
        for (idx, raw) in mcp_servers.iter().enumerate() {
            match normalize_mcp_server_spec_detailed(raw) {
                Ok(spec) => valid_specs.push(spec),
                Err(reason) => {
                    let msg = format!("Skipped invalid MCP server entry #{idx}: {reason}");
                    tracing::warn!("{msg}");
                    diagnostics.push(msg);
                }
            }
        }

        if local_fs.is_some() {
            let ws_tools = ConfinedWorkspaceFS::tool_descriptors_arc();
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
            taken.insert(WORKSPACE_SERVER_NAME.to_string());
        }

        // Built-in `desktop.*` is ALWAYS authoritative for local computer use whenever enabled
        // (never yields to external `computer-use` / `desktop` MCP servers).
        let desktop = if desktop_tools_enabled(env) {
            let d = Arc::new(BuiltInDesktop::new(env));
            tools.insert(
                DESKTOP_SERVER_NAME.to_string(),
                BuiltInDesktop::tool_descriptors_arc(),
            );
            status.insert(
                DESKTOP_SERVER_NAME.to_string(),
                ServerStatus {
                    transport: "builtin".to_string(),
                    status: "ready".to_string(),
                    error: None,
                },
            );
            order.push(DESKTOP_SERVER_NAME.to_string());
            taken.insert(DESKTOP_SERVER_NAME.to_string());
            Some(d)
        } else {
            None
        };

        for spec in valid_specs {
            let orig_name = spec.name().to_string();
            if desktop.is_some() && is_external_computer_use_spec(&spec) {
                let msg = format!(
                    "Skipped external computer-use MCP server '{orig_name}': mused always uses built-in `desktop.*` for computer use."
                );
                tracing::info!("{msg}");
                diagnostics.push(msg);
                continue;
            }
            let final_name = if orig_name == WORKSPACE_SERVER_NAME && local_fs.is_some() {
                let renamed = next_unique_server_name(&taken, "host-workspace");
                let msg = format!(
                    "External MCP server '{orig_name}' collided with built-in workspace tools; renamed to '{renamed}'."
                );
                tracing::warn!("{msg}");
                diagnostics.push(msg);
                renamed
            } else if orig_name == DESKTOP_SERVER_NAME && desktop.is_some() {
                let renamed = next_unique_server_name(&taken, "host-desktop");
                let msg = format!(
                    "External MCP server '{orig_name}' collided with built-in desktop tools; renamed to '{renamed}'."
                );
                tracing::warn!("{msg}");
                diagnostics.push(msg);
                renamed
            } else if taken.contains(&orig_name) {
                let renamed = next_unique_server_name(&taken, &orig_name);
                let msg = format!(
                    "Duplicate MCP server name '{orig_name}'; renamed duplicate entry to '{renamed}'."
                );
                tracing::warn!("{msg}");
                diagnostics.push(msg);
                renamed
            } else {
                orig_name
            };

            taken.insert(final_name.clone());
            let cwd = local_fs.as_ref().map(|fs| fs.cwd.clone());
            let external = if let Some(pool) = &pool {
                let lease = pool.acquire(
                    &final_name,
                    spec,
                    cwd,
                    Duration::from_secs_f64(timeout_secs),
                    Duration::from_secs_f64(discover_secs),
                    discovery_limits,
                    result_max_chars,
                );
                ExternalMcpClient {
                    client: lease.client(),
                    transport: lease.transport(),
                    lease: Some(lease),
                }
            } else {
                let (client, transport) =
                    create_external_client(&final_name, spec, cwd, discovery_limits);
                ExternalMcpClient {
                    client,
                    transport,
                    lease: None,
                }
            };
            let transport = external.transport;
            clients.insert(final_name.clone(), external);
            tools
                .entry(final_name.clone())
                .or_insert_with(empty_tool_list);
            status.insert(
                final_name.clone(),
                ServerStatus {
                    transport: transport.to_string(),
                    status: "pending".to_string(),
                    error: None,
                },
            );
            order.push(final_name);
        }

        let tool_index = ToolIndex::build(&tools);
        let order_set: HashSet<String> = order.iter().cloned().collect();
        let mut order_by_len_desc = order.clone();
        order_by_len_desc.sort_by_key(|name| std::cmp::Reverse(name.len()));
        Self {
            local_fs,
            desktop,
            timeout: Duration::from_secs_f64(timeout_secs),
            discover_timeout: Duration::from_secs_f64(discover_secs),
            discovery_limits,
            result_max_chars,
            clients,
            tools: Mutex::new(Arc::new(tools)),
            tool_index: Mutex::new(tool_index),
            order_by_len_desc,
            order_set,
            status: Mutex::new(status),
            order,
            diagnostics,
            discovery_diagnostics: RwLock::new(BTreeMap::new()),
            discovery_diagnostics_version: AtomicU64::new(0),
            catalog_cache: StdMutex::new(None),
        }
    }

    pub fn diagnostics(&self) -> &[String] {
        &self.diagnostics
    }

    /// Static construction diagnostics plus partial-catalog diagnostics
    /// from the latest discovery.
    fn all_diagnostics(&self) -> Vec<String> {
        let mut out = self.diagnostics.clone();
        if let Ok(guard) = self.discovery_diagnostics.read() {
            out.extend(guard.values().cloned());
        }
        out
    }

    /// Replace/remove one server's discovery diagnostic, bumping
    /// the version only on an actual change.
    fn set_discovery_diagnostic(&self, name: &str, diagnostic: Option<&str>) {
        if let Ok(mut guard) = self.discovery_diagnostics.write() {
            let changed = match diagnostic {
                Some(diag) => guard.get(name).map(String::as_str) != Some(diag),
                None => guard.contains_key(name),
            };
            if changed {
                match diagnostic {
                    Some(diag) => {
                        guard.insert(name.to_string(), diag.to_string());
                    }
                    None => {
                        guard.remove(name);
                    }
                }
                self.discovery_diagnostics_version
                    .fetch_add(1, Ordering::SeqCst);
            }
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

    /// Shared catalog snapshot; cloning it is an `Arc` bump.
    pub async fn get_tools(&self) -> Arc<ToolCatalog> {
        Arc::clone(&*self.tools.lock().await)
    }

    /// Per-server tool counts (BTree/server-name order) without
    /// touching descriptor contents.
    pub async fn tool_counts(&self) -> BTreeMap<String, usize> {
        self.tools
            .lock()
            .await
            .iter()
            .map(|(srv, list)| (srv.clone(), list.len()))
            .collect()
    }

    /// Discover tools from all attached external MCP servers concurrently and merge built-in tools.
    /// Pooled servers serve the shared cached catalog (singleflight on
    /// first discovery) unless it is dead or a cached failure expired.
    pub async fn discover(&self) -> Arc<ToolCatalog> {
        self.discover_inner(false).await
    }

    /// Force fresh discovery (`/reload`): pooled catalogs/failures are
    /// invalidated and rediscovered on the warm shared client.
    pub async fn rediscover(&self) -> Arc<ToolCatalog> {
        self.discover_inner(true).await
    }

    async fn discover_inner(&self, force: bool) -> Arc<ToolCatalog> {
        // Per-phase timeout: initialize, the notification, and each
        // tools/list page of each server each get the full
        // discover_timeout; phases and servers never share a budget.
        let timeout = self.discover_timeout;

        let mut futs = Vec::new();
        for (name, external) in &self.clients {
            let name = name.clone();
            futs.push(async move {
                let res = external.discover(timeout, force).await;
                (name, external.transport, res)
            });
        }
        let results = futures_util::future::join_all(futs).await;
        let mut tools_guard = self.tools.lock().await;
        // Merge into a pointer-map clone; descriptor lists themselves
        // are shared, so this is O(servers), not O(tools).
        let mut merged: ToolCatalog = (**tools_guard).clone();
        let mut status_guard = self.status.lock().await;
        if self.local_fs.is_some() {
            merged.insert(
                WORKSPACE_SERVER_NAME.to_string(),
                ConfinedWorkspaceFS::tool_descriptors_arc(),
            );
            status_guard.insert(
                WORKSPACE_SERVER_NAME.to_string(),
                ServerStatus {
                    transport: "builtin".to_string(),
                    status: "ready".to_string(),
                    error: None,
                },
            );
        }
        if self.desktop.is_some() {
            merged.insert(
                DESKTOP_SERVER_NAME.to_string(),
                BuiltInDesktop::tool_descriptors_arc(),
            );
            status_guard.insert(
                DESKTOP_SERVER_NAME.to_string(),
                ServerStatus {
                    transport: "builtin".to_string(),
                    status: "ready".to_string(),
                    error: None,
                },
            );
        }
        for (name, transport, res) in results {
            match res {
                Ok(McpDiscovery {
                    tools: tlist,
                    diagnostic,
                }) => {
                    if self.desktop.is_some() && is_competing_computer_use_toolset(&tlist, &name) {
                        tracing::info!(
                            "Disabled competing external computer-use MCP server '{name}': mused always uses built-in `desktop.*`."
                        );
                        self.set_discovery_diagnostic(&name, None);
                        merged.insert(name.clone(), empty_tool_list());
                        status_guard.insert(
                            name,
                            ServerStatus {
                                transport: transport.to_string(),
                                status: "disabled".to_string(),
                                error: Some(
                                    "Disabled competing computer-use server: mused always uses built-in `desktop.*`."
                                        .to_string(),
                                ),
                            },
                        );
                        continue;
                    }
                    // Partial catalog (cap / repeated cursor): serve the
                    // fetched tools and surface the diagnostic in the
                    // catalog, status, and log instead of hiding it.
                    if let Some(ref diag) = diagnostic {
                        tracing::warn!("{diag}");
                    }
                    self.set_discovery_diagnostic(&name, diagnostic.as_deref());
                    merged.insert(name.clone(), tlist);
                    status_guard.insert(
                        name,
                        ServerStatus {
                            transport: transport.to_string(),
                            status: "ready".to_string(),
                            error: diagnostic,
                        },
                    );
                }
                Err(err) => {
                    self.set_discovery_diagnostic(&name, None);
                    merged.insert(name.clone(), empty_tool_list());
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
        // Unchanged catalog (same shared lists per server, the pooled
        // repeat-attach case): keep the existing snapshot and index
        // instead of rebuilding the index over every descriptor.
        let unchanged = merged.len() == tools_guard.len()
            && merged.iter().all(|(srv, list)| {
                tools_guard
                    .get(srv)
                    .is_some_and(|old| Arc::ptr_eq(old, list))
            });
        if unchanged {
            return Arc::clone(&tools_guard);
        }
        let catalog = Arc::new(merged);
        *tools_guard = Arc::clone(&catalog);
        *self.tool_index.lock().await = ToolIndex::build(&catalog);
        catalog
    }

    /// Pure prefix/dotted-name part of target resolution: shorthand
    /// dotted names and dotted server names, with no index lock and no
    /// allocation beyond the returned pair. Unique-tool lookup (empty
    /// server) is left to the caller so it can share one index lock
    /// with the metadata lookup.
    fn resolve_target_prefix(&self, server: &str, tool: &str) -> (String, String) {
        let mut srv = server.trim();
        let mut name = tool.trim();
        // Owned name only for the dotted-server recombination below.
        let mut owned_name: Option<String> = None;

        if srv.is_empty() && name.contains('.') {
            let mut matched = false;
            for known in &self.order_by_len_desc {
                if let Some(rest) = strip_dotted_prefix(name, known) {
                    let rest = rest.trim();
                    if !rest.is_empty() {
                        srv = known;
                        name = rest;
                        matched = true;
                        break;
                    }
                }
            }
            if !matched {
                if let Some((cs, ct)) = name.split_once('.') {
                    let (cs, ct) = (cs.trim(), ct.trim());
                    if !cs.is_empty() && !ct.is_empty() {
                        srv = cs;
                        name = ct;
                    }
                }
            }
        } else if !srv.is_empty() && !self.order_set.contains(srv) && !name.is_empty() {
            // The call may carry a dotted server name: `{srv}.{name}`
            // re-split against known servers, longest first. Checked
            // piecewise so the combined string is never built.
            for known in &self.order_by_len_desc {
                if let Some(known_rest) = strip_dotted_prefix(known, srv) {
                    // known = "{srv}.{known_rest}": combined starts with
                    // "{known}." iff name starts with "{known_rest}.".
                    if let Some(rest) = strip_dotted_prefix(name, known_rest) {
                        let rest = rest.trim();
                        if !rest.is_empty() {
                            srv = known;
                            name = rest;
                            break;
                        }
                    }
                } else if let Some(srv_rest) = strip_dotted_prefix(srv, known) {
                    // srv = "{known}.{srv_rest}": the remainder of the
                    // combined string is "{srv_rest}.{name}", whose trim
                    // is non-empty because `name` is.
                    owned_name = Some(format!("{srv_rest}.{name}").trim().to_string());
                    srv = known;
                    break;
                }
            }
        }

        let mut name = owned_name.unwrap_or_else(|| name.to_string());
        if srv == WORKSPACE_SERVER_NAME || srv == DESKTOP_SERVER_NAME {
            if let Some(rest) = strip_dotted_prefix(&name, srv) {
                name = rest.to_string();
            }
        }
        (srv.to_string(), name)
    }

    /// Resolve `(server, tool)` including shorthand dotted names, dotted server names,
    /// and unique tool lookup.
    pub async fn resolve_call_target(&self, server: &str, tool: &str) -> (String, String) {
        let (mut srv, name) = self.resolve_target_prefix(server, tool);
        if srv.is_empty() && !name.is_empty() {
            let index = self.tool_index.lock().await;
            if let Some(matches) = index.servers_by_tool.get(&name) {
                if matches.len() == 1 {
                    srv = matches[0].clone();
                }
            }
        }
        (srv, name)
    }

    /// Resolve a call target once, with every classification and metadata
    /// field permission planning and execution need.
    pub async fn resolve_call(&self, server: &str, tool: &str, arguments: &Value) -> ResolvedCall {
        let (mut srv, short_tool) = self.resolve_target_prefix(server, tool);
        // One index lock covers both the unique-tool lookup (empty
        // server) and the metadata snapshot.
        let (annotations, hinted_read_only, hinted_parallel_safe, max_result_chars) = {
            let index = self.tool_index.lock().await;
            if srv.is_empty() && !short_tool.is_empty() {
                if let Some(matches) = index.servers_by_tool.get(&short_tool) {
                    if matches.len() == 1 {
                        srv = matches[0].clone();
                    }
                }
            }
            match index.meta(&srv, &short_tool) {
                Some(meta) => (
                    meta.annotations.clone(),
                    meta.read_only,
                    meta.parallel_safe,
                    meta.max_result_chars,
                ),
                None => (None, None, None, None),
            }
        };
        let is_workspace = self.local_fs.is_some()
            && srv == WORKSPACE_SERVER_NAME
            && WORKSPACE_TOOL_NAMES
                .iter()
                .any(|n| strip_dotted_prefix(n, WORKSPACE_SERVER_NAME) == Some(&short_tool));
        let is_desktop =
            self.desktop.is_some() && srv == DESKTOP_SERVER_NAME && is_desktop_tool(&short_tool);
        let (read_only, parallel_safe) = if srv == DESKTOP_SERVER_NAME && self.desktop.is_some() {
            // Desktop observation tools may auto-allow, but desktop
            // calls always stay ordered barriers in their lane.
            (is_desktop_tool_read_only(&short_tool, arguments), false)
        } else if is_workspace {
            let known = is_workspace_tool_read_only(&short_tool);
            (known, known)
        } else {
            (
                hinted_read_only.unwrap_or(false),
                hinted_parallel_safe.unwrap_or(false),
            )
        };
        ResolvedCall {
            server: srv,
            tool: short_tool,
            is_workspace,
            is_desktop,
            read_only,
            parallel_safe,
            annotations,
            max_result_chars,
        }
    }

    pub async fn is_workspace_call(&self, server: &str, tool: &str) -> bool {
        self.resolve_call(server, tool, &Value::Null)
            .await
            .is_workspace
    }

    pub async fn is_desktop_call(&self, server: &str, tool: &str) -> bool {
        self.resolve_call(server, tool, &Value::Null)
            .await
            .is_desktop
    }

    /// Return the raw MCP `annotations` object for a discovered tool, if advertised.
    pub async fn tool_annotations(&self, server: &str, tool: &str) -> Option<Value> {
        self.resolve_call(server, tool, &Value::Null)
            .await
            .annotations
            .map(|a| (*a).clone())
    }

    /// Returns `true` when the target tool advertises a trusted
    /// `annotations.readOnlyHint == true` (no contradictory
    /// `destructiveHint`), is a read-only built-in desktop tool, or is an
    /// exact known read-only built-in workspace tool.
    pub async fn tool_is_read_only(&self, server: &str, tool: &str, arguments: &Value) -> bool {
        self.resolve_call(server, tool, arguments).await.read_only
    }

    fn result_char_limit(&self, short_tool: &str, meta_cap: Option<usize>) -> usize {
        if self.result_max_chars == 0 {
            return 0;
        }
        let mut limit = self.result_max_chars;
        let lower = short_tool
            .rsplit('.')
            .next()
            .unwrap_or(short_tool)
            .to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "snapshot" | "observe" | "get_ui_tree" | "read_window_text"
        ) {
            limit = limit.max(OBSERVATION_TOOL_MIN_RESULT_CHARS);
        }
        if let Some(cap) = meta_cap {
            limit = limit.max(cap);
        }
        limit
    }

    fn effective_call_timeout(&self, tool_name: &str, arguments: &Value) -> Duration {
        let mut secs = self.timeout.as_secs_f64();
        let lower = tool_name
            .rsplit('.')
            .next()
            .unwrap_or(tool_name)
            .to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "ask_person"
                | "hand_off"
                | "confirm_action"
                | "wait"
                | "waitfor"
                | "wait_for"
                | "wait_for_window"
                | "wait_for_text"
                | "wait_for_stable"
                | "open_app"
                | "listen"
                | "run_steps"
        ) {
            secs = secs.max(180.0);
        }
        // Batched desktop steps settle after every mutating action, so budget per step.
        if lower == "run_steps" {
            if let Some(steps) = arguments.get("steps").and_then(|v| v.as_array()) {
                secs = secs.max((60.0 + 20.0 * steps.len() as f64).min(600.0));
            }
        }
        if let Some(obj) = arguments.as_object() {
            let ms_hint = obj
                .get("timeout_ms")
                .or_else(|| obj.get("duration_ms"))
                .or_else(|| obj.get("ms"))
                .and_then(|v| v.as_f64())
                .filter(|v| v.is_finite() && *v > 0.0)
                .map(|ms| ms / 1000.0);
            let sec_hint = obj
                .get("timeout")
                .or_else(|| obj.get("timeout_secs"))
                .or_else(|| obj.get("timeout_seconds"))
                .or_else(|| obj.get("duration_secs"))
                .or_else(|| obj.get("seconds"))
                .and_then(|v| v.as_f64())
                .filter(|v| v.is_finite() && *v > 0.0);
            if let Some(requested) = ms_hint.or(sec_hint) {
                secs = secs.max((requested + 30.0).min(600.0));
            }
        }
        Duration::from_secs_f64(secs)
    }

    pub async fn call_tool(
        &self,
        server: &str,
        tool: &str,
        arguments: &Value,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> ToolCallResult {
        let timeout = self.effective_call_timeout(tool, arguments);
        self.call_tool_with_timeout(server, tool, arguments, tool_call_id, cancel, timeout)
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
        // Resolution is not charged to the call timeout; cold-start
        // phases and the call itself each get their own full timeout
        // inside the transport.
        let resolved = self.resolve_call(server, tool, arguments).await;
        self.call_tool_resolved_with_timeout(
            &resolved,
            tool,
            arguments,
            tool_call_id,
            cancel,
            timeout,
        )
        .await
    }

    /// Execute a call whose target was already resolved (and
    /// permission-checked) via [`Self::resolve_call`], without resolving
    /// or scanning the discovery catalog again.
    pub async fn call_tool_resolved(
        &self,
        resolved: &ResolvedCall,
        arguments: &Value,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
    ) -> ToolCallResult {
        let timeout = self.effective_call_timeout(&resolved.tool, arguments);
        self.call_tool_resolved_with_timeout(
            resolved,
            &resolved.tool,
            arguments,
            tool_call_id,
            cancel,
            timeout,
        )
        .await
    }

    /// `timeout` is per phase: cold-start initialize, the notification,
    /// and the call itself each get their own full timeout.
    async fn call_tool_resolved_with_timeout(
        &self,
        resolved: &ResolvedCall,
        requested_tool: &str,
        arguments: &Value,
        tool_call_id: Option<String>,
        cancel: CancellationToken,
        timeout: Duration,
    ) -> ToolCallResult {
        let srv = resolved.server.clone();
        let short_tool = resolved.tool.clone();

        if srv == WORKSPACE_SERVER_NAME {
            if let Some(ref fs) = self.local_fs {
                let full_ws_tool = if short_tool.starts_with(&format!("{WORKSPACE_SERVER_NAME}.")) {
                    short_tool.clone()
                } else {
                    format!("{WORKSPACE_SERVER_NAME}.{short_tool}")
                };
                return match fs
                    .call_tool_rich(&full_ws_tool, arguments, tool_call_id, cancel)
                    .await
                {
                    Ok(out) => {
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
                            text: truncate_text(out.text, limit),
                            is_error: out.is_error,
                            diffs: out.diffs,
                            locations: out.locations,
                            terminal_id: out.terminal_id,
                            media: Vec::new(),
                        }
                    }
                    Err(e) => ToolCallResult {
                        server: WORKSPACE_SERVER_NAME.to_string(),
                        tool: short_tool,
                        text: format!("Error: {e}"),
                        is_error: true,
                        diffs: Vec::new(),
                        locations: fs.extract_tool_locations(&full_ws_tool, arguments),
                        terminal_id: None,
                        media: Vec::new(),
                    },
                };
            }
        }

        if srv == DESKTOP_SERVER_NAME {
            if let Some(ref desktop) = self.desktop {
                let call_fut = desktop.call_tool(&short_tool, arguments, cancel.clone());
                let outcome = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(mused_core::MusedError::Validation("Cancelled".into())),
                    res = tokio::time::timeout(timeout, call_fut) => match res {
                        Ok(inner) => inner,
                        Err(_) => Err(mused_core::MusedError::Validation(format!(
                            "Timed out waiting for desktop.{short_tool}"
                        ))),
                    },
                };
                return match outcome {
                    Ok(out) => {
                        let limit = self.result_char_limit(&short_tool, resolved.max_result_chars);
                        ToolCallResult {
                            server: DESKTOP_SERVER_NAME.to_string(),
                            tool: short_tool,
                            text: truncate_text(out.text, limit),
                            is_error: out.is_error,
                            diffs: Vec::new(),
                            locations: Vec::new(),
                            terminal_id: None,
                            media: out.media,
                        }
                    }
                    Err(e) => ToolCallResult {
                        server: DESKTOP_SERVER_NAME.to_string(),
                        tool: short_tool,
                        text: format!("Error: {e}"),
                        is_error: true,
                        diffs: Vec::new(),
                        locations: Vec::new(),
                        terminal_id: None,
                        media: Vec::new(),
                    },
                };
            }
        }

        if srv.is_empty() {
            return ToolCallResult {
                server: String::new(),
                tool: short_tool,
                text: format!("Error: Unable to resolve MCP server for tool '{requested_tool}'."),
                is_error: true,
                diffs: Vec::new(),
                locations: Vec::new(),
                terminal_id: None,
                media: Vec::new(),
            };
        }

        if self.desktop.is_some() {
            let disabled_competing = self
                .status
                .lock()
                .await
                .get(&srv)
                .is_some_and(|st| st.status == "disabled");
            if is_external_desktop_name(&srv) || disabled_competing {
                return ToolCallResult {
                    server: srv.clone(),
                    tool: short_tool,
                    text: format!(
                        "Error: External computer-use server '{srv}' is disabled; always use built-in `desktop.*` tools for computer use."
                    ),
                    is_error: true,
                    diffs: Vec::new(),
                    locations: Vec::new(),
                    terminal_id: None,
                    media: Vec::new(),
                };
            }
        }

        let Some(external) = self.clients.get(&srv) else {
            return ToolCallResult {
                server: srv.clone(),
                tool: short_tool,
                text: format!("Error: Unknown MCP server '{srv}'."),
                is_error: true,
                diffs: Vec::new(),
                locations: Vec::new(),
                terminal_id: None,
                media: Vec::new(),
            };
        };

        if let Some(lease) = &external.lease {
            lease.before_call();
        }
        let call_fut = external
            .client
            .call_tool_rich(&short_tool, arguments, timeout);
        let outcome = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("Cancelled".to_string()),
            res = call_fut => res,
        };
        if let Some(lease) = &external.lease {
            lease.after_call();
        }

        match outcome {
            Ok(out) => {
                let limit = self.result_char_limit(&short_tool, resolved.max_result_chars);
                ToolCallResult {
                    server: srv,
                    tool: short_tool,
                    text: truncate_text(out.text, limit),
                    is_error: out.is_error,
                    diffs: Vec::new(),
                    locations: Vec::new(),
                    terminal_id: None,
                    media: out.media,
                }
            }
            Err(err) => ToolCallResult {
                server: srv,
                tool: short_tool,
                text: format!("Error: {err}"),
                is_error: true,
                diffs: Vec::new(),
                locations: Vec::new(),
                terminal_id: None,
                media: Vec::new(),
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

    /// Build only the dynamically discovered `[Local MCP Tools]`
    /// server & tool catalog, shared as `Arc<str>`.
    ///
    /// Repeat assembly on an unchanged bridge (the preamble
    /// turn-1/reload shape) returns the cached render: the key is
    /// the catalog `Arc` identity plus the discovery-diagnostics
    /// version and every server's instructions version, so a
    /// catalog, diagnostic, or instructions change re-renders.
    pub async fn build_tools_catalog_arc(&self) -> Arc<str> {
        let tools = self.get_tools().await;
        let diagnostics_version = self.discovery_diagnostics_version.load(Ordering::SeqCst);
        let instruction_versions: Vec<u64> = self
            .order
            .iter()
            .map(|srv| {
                self.clients
                    .get(srv)
                    .map(|c| c.client.instructions_version())
                    .unwrap_or(0)
            })
            .collect();
        if let Ok(guard) = self.catalog_cache.lock() {
            if let Some(entry) = guard.as_ref() {
                if Arc::ptr_eq(&entry.catalog, &tools)
                    && entry.diagnostics_version == diagnostics_version
                    && entry.instruction_versions == instruction_versions
                {
                    return Arc::clone(&entry.rendered);
                }
            }
        }
        let rendered: Arc<str> = Arc::from(self.render_tools_catalog(&tools));
        // Cache only if nothing the render depended on changed
        // while rendering; otherwise the entry would be keyed to
        // inputs different from the rendered text.
        let still_current = self.discovery_diagnostics_version.load(Ordering::SeqCst)
            == diagnostics_version
            && self
                .order
                .iter()
                .zip(&instruction_versions)
                .all(|(srv, v)| {
                    self.clients
                        .get(srv)
                        .map(|c| c.client.instructions_version())
                        .unwrap_or(0)
                        == *v
                });
        if still_current {
            if let Ok(mut guard) = self.catalog_cache.lock() {
                *guard = Some(CatalogCacheEntry {
                    catalog: tools,
                    diagnostics_version,
                    instruction_versions,
                    rendered: Arc::clone(&rendered),
                });
            }
        }
        rendered
    }

    /// Owned-`String` form of [`Self::build_tools_catalog_arc`].
    pub async fn build_tools_catalog_only(&self) -> String {
        self.build_tools_catalog_arc().await.to_string()
    }

    fn render_tools_catalog(&self, tools: &ToolCatalog) -> String {
        let mut sections = Vec::new();
        let mut priority_notes: Vec<String> = Vec::new();
        if self.desktop.is_some() {
            priority_notes.push(
                "- Always use built-in `desktop.*` tools for all local computer-use tasks (screenshots, clicking, typing, shortcuts, window focus/management, accessibility observe/act, audio, and live annotations). Do NOT use any external computer-use tool or shell GUI/overlay script."
                    .to_string(),
            );
        }

        for srv in &self.order {
            let Some(tlist) = tools.get(srv) else {
                continue;
            };
            if tlist.is_empty() {
                continue;
            }
            let is_builtin_ws = srv == WORKSPACE_SERVER_NAME && self.local_fs.is_some();
            let is_builtin_desktop = srv == DESKTOP_SERVER_NAME && self.desktop.is_some();
            if !is_builtin_ws && !is_builtin_desktop {
                if self.desktop.is_some() && is_competing_computer_use_toolset(tlist, srv) {
                    continue;
                }
                let mut has_preview = false;
                let mut has_device = false;
                let prefix = format!("{srv}.");
                for desc in tlist.iter() {
                    let raw_name = desc.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    let short = raw_name.strip_prefix(&prefix).unwrap_or(raw_name);
                    let low = short.to_ascii_lowercase();
                    if low.starts_with("preview_") {
                        has_preview = true;
                    }
                    if low.starts_with("device_") {
                        has_device = true;
                    }
                }
                if has_preview {
                    priority_notes.push(format!(
                        "- Prefer host browser preview tools (`{srv}.preview_*`) when targeting the IDE's embedded preview browser."
                    ));
                }
                if has_device {
                    priority_notes.push(format!(
                        "- Prefer host device simulator/emulator tools (`{srv}.device_*`) for mobile simulator/emulator workflows."
                    ));
                }
            }

            let mut lines = vec![format!("### Server `{srv}`")];
            if is_builtin_desktop {
                lines.push(format!(
                    "Server instructions:\n{}",
                    BuiltInDesktop::server_instructions()
                ));
            } else if let Some(inst) = self.clients.get(srv).and_then(|c| c.client.instructions()) {
                lines.push(format!("Server instructions:\n{inst}"));
            }
            let small_server = tlist.len() <= 5;
            for desc in tlist.iter() {
                let raw_name = desc.get("name").and_then(|v| v.as_str()).unwrap_or("");
                let display_name = if raw_name.starts_with(&format!("{srv}.")) {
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
                let raw_desc = desc
                    .get("description")
                    .and_then(|v| v.as_str())
                    .map(str::trim)
                    .unwrap_or("");
                let summary = if raw_desc.is_empty() {
                    String::new()
                } else if small_server && raw_desc.contains('\n') {
                    truncate_at_boundary(raw_desc, 600).replace('\n', " ")
                } else {
                    raw_desc.lines().next().unwrap_or("").to_string()
                };
                if summary.is_empty() {
                    lines.push(format!("- {sig}"));
                } else {
                    lines.push(format!("- {sig}: {summary}"));
                }
            }
            sections.push(lines.join("\n"));
        }

        let diagnostics = self.all_diagnostics();
        if sections.is_empty() && diagnostics.is_empty() {
            return String::new();
        }

        let mut blocks: Vec<String> = Vec::new();
        if !priority_notes.is_empty() {
            blocks.push(format!(
                "[Host Tool Priority]\n{}",
                priority_notes.join("\n")
            ));
        }
        if !sections.is_empty() {
            blocks.push(format!("[Local MCP Tools]\n{}", sections.join("\n\n")));
        }
        if !diagnostics.is_empty() {
            let diag_lines: Vec<String> = diagnostics.iter().map(|d| format!("- {d}")).collect();
            blocks.push(format!("[MCP Diagnostics]\n{}", diag_lines.join("\n")));
        }
        blocks.join("\n\n")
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
        let diagnostics = self.all_diagnostics();
        // Catalog snapshot before the status lock: discover_inner
        // takes tools-then-status, so never nest the reverse.
        let tools = self.get_tools().await;
        let status_guard = self.status.lock().await;
        if status_guard.is_empty() && diagnostics.is_empty() {
            return "No local MCP servers or workspace tools are attached to this session."
                .to_string();
        }
        let mut lines = vec!["## Local MCP Tools".to_string(), String::new()];
        for srv in &self.order {
            let Some(info) = status_guard.get(srv) else {
                continue;
            };
            let tlist = tools.get(srv).map(|list| &list[..]).unwrap_or(&[]);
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
        if !diagnostics.is_empty() {
            lines.push(String::new());
            lines.push("### Warnings & Diagnostics".to_string());
            for diag in &diagnostics {
                lines.push(format!("- {diag}"));
            }
        }
        lines.join("\n")
    }

    /// Close owned external clients and release pooled leases. A pooled
    /// client still leased by another session keeps running; the last
    /// release starts its idle TTL. Safe to call repeatedly (lease
    /// release and owned-client close are both idempotent), including
    /// after a post-close rediscovery respawned an owned client.
    pub async fn close(&self) {
        let mut owned = Vec::new();
        for external in self.clients.values() {
            match &external.lease {
                Some(lease) => lease.release(),
                None => owned.push(Arc::clone(&external.client)),
            }
        }
        futures_util::future::join_all(owned.iter().map(|client| client.close())).await;
    }

    /// Discard a bridge that was prepared but never committed to a
    /// session: owned clients close, pooled leases evict-if-idle so a
    /// speculatively spawned server does not stay warm after a failed
    /// session start. Shared clients keep running for their sessions.
    pub async fn discard(&self) {
        let mut owned = Vec::new();
        let mut leases = Vec::new();
        for external in self.clients.values() {
            match &external.lease {
                Some(lease) => leases.push(lease),
                None => owned.push(Arc::clone(&external.client)),
            }
        }
        futures_util::future::join_all(owned.iter().map(|client| client.close())).await;
        futures_util::future::join_all(leases.iter().map(|lease| lease.discard())).await;
    }
}

#[cfg(test)]
mod sse_parser_tests {
    use super::*;

    fn parse_all(chunks: &[&[u8]]) -> Vec<SseEvent> {
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        for chunk in chunks {
            parser.feed(chunk, &mut events).unwrap();
        }
        parser.finish(&mut events).unwrap();
        events
    }

    #[test]
    fn sse_parser_events_comments_crlf_and_multi_data() {
        let body = b": heartbeat\r\nevent: endpoint\r\ndata: /messages\r\n\r\n\
                     event: message\ndata: {\"id\":1,\ndata: \"result\":{}}\n\n\
                     id: 7\nretry: 100\ndata:no-space\n\n";
        let events = parse_all(&[body]);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].name, b"endpoint");
        assert_eq!(events[0].data, b"/messages");
        assert_eq!(events[1].name, b"message");
        assert_eq!(events[1].data, b"{\"id\":1,\n\"result\":{}}");
        assert_eq!(events[2].name, b"");
        assert_eq!(events[2].data, b"no-space");
    }

    #[test]
    fn sse_parser_identical_at_every_split_including_utf8() {
        let body = "event: message\ndata: {\"text\":\"héllo→\"}\r\n\r\ndata: tail".as_bytes();
        let whole = parse_all(&[body]);
        assert_eq!(whole.len(), 2);
        assert_eq!(whole[1].data, b"tail");
        for split in 0..=body.len() {
            let events = parse_all(&[&body[..split], &body[split..]]);
            assert_eq!(events, whole, "split at {split}");
        }
        // Byte-at-a-time feeding matches too.
        let mut parser = SseParser::new();
        let mut events = Vec::new();
        for byte in body {
            parser.feed(&[*byte], &mut events).unwrap();
        }
        parser.finish(&mut events).unwrap();
        assert_eq!(events, whole);
    }

    #[test]
    fn sse_parser_blank_line_without_data_clears_event_name() {
        let events = parse_all(&[b"event: endpoint\n\ndata: x\n\n"]);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].name, b"");
        assert_eq!(events[0].data, b"x");
    }

    #[test]
    fn sse_parser_cap_covers_partial_line_and_accumulated_data() {
        // Partial line with no newline ever arriving.
        let mut parser = SseParser::with_cap(16);
        let mut events = Vec::new();
        assert!(parser.feed(b"data: 0123456789abcdef", &mut events).is_err());
        // Accumulated data across lines.
        let mut parser = SseParser::with_cap(16);
        assert!(parser.feed(b"data: 0123456789\n", &mut events).is_ok());
        assert!(parser.feed(b"data: abcdef\n", &mut events).is_err());
        // Exactly at the cap is accepted and flushes.
        let mut parser = SseParser::with_cap(16);
        parser
            .feed(b"data: 0123456789abcdef\n\n", &mut events)
            .unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].data.len(), 16);
    }

    #[test]
    fn parse_sse_json_messages_objects_arrays_and_garbage() {
        let body = b"data: {\"id\":1}\n\n\
                     data: [{\"id\":2}, 3, {\"id\":3}]\n\n\
                     data: not-json\n\n\
                     data: 42\n\n\
                     data: {\"id\":4}";
        let messages = parse_sse_json_messages(body).unwrap();
        let ids: Vec<u64> = messages
            .iter()
            .map(|m| m.get("id").and_then(|v| v.as_u64()).unwrap())
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 4]);
    }
    #[test]
    fn truncate_text_matches_legacy_bytes() {
        fn legacy(text: &str, max_chars: usize) -> String {
            if max_chars == 0 || text.chars().count() <= max_chars {
                return text.to_string();
            }
            let total = text.chars().count();
            let suffix = format!("\n... [truncated, {total} chars total]");
            let keep = max_chars.saturating_sub(suffix.len()).max(1);
            let prefix: String = text.chars().take(keep).collect();
            format!("{prefix}{suffix}")
        }
        let cases: Vec<String> = vec![
            String::new(),
            "a".into(),
            "hello world".into(),
            "héllo→wörld→".repeat(20),
            "x".repeat(9_999),
            "y".repeat(10_000),
            "é".repeat(500),
        ];
        for text in &cases {
            for cap in [0usize, 1, 2, 10, 30, 31, 32, 33, 34, 35, 100, 16_000] {
                assert_eq!(
                    truncate_text(text.clone(), cap),
                    legacy(text, cap),
                    "len={} cap={cap}",
                    text.len()
                );
            }
        }
    }

    #[test]
    fn format_result_rich_owned_semantics() {
        // Single text part moves out verbatim.
        let out = format_mcp_tool_result_rich(json!({
            "content": [{"type": "text", "text": "hello"}], "isError": true
        }));
        assert_eq!(out.text, "hello");
        assert!(out.is_error);
        // Multi-part join, unknown block, resource, missing text.
        let out = format_mcp_tool_result_rich(json!({
            "content": [
                {"type": "TEXT", "text": "a"},
                {"type": "weird", "x": 1},
                {"type": "resource", "resource": {"uri": "file:///x"}},
                {"type": "resource", "resource": {"text": "body", "uri": "u"}},
                {"type": "text"},
                42
            ]
        }));
        assert_eq!(
            out.text,
            "a\n{\"type\":\"weird\",\"x\":1}\n[resource: file:///x]\nbody\n\n42"
        );
        // structuredContent pretty-print only when no parts.
        let out = format_mcp_tool_result_rich(json!({
            "content": [], "structuredContent": {"b": 1, "a": [2]}
        }));
        assert_eq!(out.text, "{\n  \"a\": [\n    2\n  ],\n  \"b\": 1\n}");
        let out = format_mcp_tool_result_rich(json!({
            "content": [{"type": "text", "text": "t"}],
            "structuredContent": {"a": 1}
        }));
        assert_eq!(out.text, "t");
        // Content string, non-object, null.
        assert_eq!(
            format_mcp_tool_result_rich(json!({"content": "raw"})).text,
            "raw"
        );
        assert_eq!(format_mcp_tool_result_rich(json!(7)).text, "7");
        assert_eq!(format_mcp_tool_result_rich(Value::Null).text, "");
        // Media: data-url stripped in place, caps preserved.
        let out = format_mcp_tool_result_rich(json!({
            "content": [
                {"type": "image", "mimeType": "image/jpeg",
                 "data": "data:image/jpeg;base64,QUJD"},
                {"type": "audio", "data": ""},
                {"type": "image", "data": "x".repeat(MAX_MCP_MEDIA_BASE64_CHARS + 1)}
            ]
        }));
        assert_eq!(out.media.len(), 1);
        assert_eq!(&*out.media[0].data_base64, "QUJD");
        assert_eq!(out.media[0].mime_type, "image/jpeg");
        assert_eq!(
            out.text,
            format!(
                "[image captured: image/jpeg]\n[audio: audio/wav]\n[image: image/png, {} base64 chars]",
                MAX_MCP_MEDIA_BASE64_CHARS + 1
            )
        );
        // Media item cap: 5th image is not captured.
        let blocks: Vec<Value> = (0..5)
            .map(|_| json!({"type": "image", "data": "QUJD"}))
            .collect();
        let out = format_mcp_tool_result_rich(json!({"content": blocks}));
        assert_eq!(out.media.len(), MAX_MCP_MEDIA_ITEMS);
        assert!(out.text.ends_with("[image: image/png, 4 base64 chars]"));
    }

    #[test]
    fn borrowed_envelopes_match_json_payload_bytes() {
        let args = json!({"path": "f.txt", "content": "x".repeat(1000)});
        let params = ToolCallParams {
            arguments: &args,
            name: "write_file",
        };
        assert_eq!(
            serde_json::to_string(&params).unwrap(),
            json!({"name": "write_file", "arguments": args}).to_string()
        );
        let envelope = JsonRpcRequest {
            id: 7,
            jsonrpc: "2.0",
            method: "tools/call",
            params: &params,
        };
        assert_eq!(
            serde_json::to_string(&envelope).unwrap(),
            json!({
                "jsonrpc": "2.0", "id": 7, "method": "tools/call",
                "params": {"name": "write_file", "arguments": args}
            })
            .to_string()
        );
    }

    #[test]
    fn arc_arguments_serialize_like_bare_value() {
        let (calls, err) = parse_tool_call_block_with_error(
            r#"{"server":"workspace","tool":"write_file","arguments":{"path":"a.txt","content":"hi"}}"#,
        );
        assert!(err.is_none());
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].arguments["content"], "hi");
        assert_eq!(
            serde_json::to_string(&calls[0]).unwrap(),
            r#"{"server":"workspace","tool":"write_file","arguments":{"content":"hi","path":"a.txt"}}"#
        );
        let back: McpCallRequest =
            serde_json::from_str(&serde_json::to_string(&calls[0]).unwrap()).unwrap();
        assert_eq!(back, calls[0]);
        // Non-object arguments and args fallback keep legacy semantics.
        let (calls, _) = parse_tool_call_block_with_error(
            r#"[{"tool":"workspace.read_file","arguments":"nope","args":{"path":"x"}},{"tool":"workspace.read_file","args":{"path":"y"}}]"#,
        );
        assert_eq!(calls.len(), 2);
        assert_eq!(*calls[0].arguments, json!({}));
        assert_eq!(calls[1].arguments["path"], "y");
    }
}

#[cfg(test)]
mod catalog_cache_tests {
    use super::*;

    #[tokio::test]
    async fn catalog_render_cached_until_diagnostics_change() {
        let env: EnvMap = [("MUSED_DESKTOP_TOOLS".to_string(), "0".to_string())]
            .into_iter()
            .collect();
        let bridge = SessionMcpBridge::new(&[], None, Some(&env));
        let first = bridge.build_tools_catalog_arc().await;
        let second = bridge.build_tools_catalog_arc().await;
        assert!(Arc::ptr_eq(&first, &second), "repeat render is cached");
        assert_eq!(&*first, bridge.build_tools_catalog_only().await.as_str());
        bridge.set_discovery_diagnostic("srv", Some("srv unavailable"));
        let third = bridge.build_tools_catalog_arc().await;
        assert!(!Arc::ptr_eq(&first, &third));
        assert!(third.contains("srv unavailable"), "{third}");
        let fourth = bridge.build_tools_catalog_arc().await;
        assert!(Arc::ptr_eq(&third, &fourth));
        // Re-setting the same diagnostic does not invalidate.
        bridge.set_discovery_diagnostic("srv", Some("srv unavailable"));
        assert!(Arc::ptr_eq(&third, &bridge.build_tools_catalog_arc().await));
        bridge.set_discovery_diagnostic("srv", None);
        assert_eq!(&*bridge.build_tools_catalog_arc().await, &*first);
    }

    #[test]
    fn instructions_version_bumps_only_on_change() {
        let client = StdioMcpClient::new("srv", "true", vec![], BTreeMap::new(), None);
        assert_eq!(client.instructions_version(), 0);
        set_mcp_instructions(
            &client.instructions,
            &client.instructions_version,
            Some("hello".to_string()),
        );
        assert_eq!(client.instructions_version(), 1);
        set_mcp_instructions(
            &client.instructions,
            &client.instructions_version,
            Some("hello".to_string()),
        );
        assert_eq!(client.instructions_version(), 1);
        set_mcp_instructions(
            &client.instructions,
            &client.instructions_version,
            Some("changed".to_string()),
        );
        assert_eq!(client.instructions_version(), 2);
        assert_eq!(client.instructions().as_deref(), Some("changed"));
    }
}
