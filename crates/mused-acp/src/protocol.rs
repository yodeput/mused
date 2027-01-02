//! Typed ACP v1 JSON-RPC 2.0 protocol structs and unstable extensions.

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Supported ACP v1 protocol version.
pub const ACP_PROTOCOL_VERSION: u32 = 1;

/// JSON-RPC 2.0 standard and ACP-specific error codes.
pub mod error_codes {
    pub const PARSE_ERROR: i32 = -32700;
    pub const INVALID_REQUEST: i32 = -32600;
    pub const METHOD_NOT_FOUND: i32 = -32601;
    pub const INVALID_PARAMS: i32 = -32602;
    pub const INTERNAL_ERROR: i32 = -32603;
    /// ACP authentication required error code (`MusedError::Auth`).
    pub const AUTH_REQUIRED: i32 = -32000;
}

// ---------------------------------------------------------------------------
// JSON-RPC 2.0 Wire Envelope
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl JsonRpcError {
    pub fn new(code: i32, message: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            code,
            message: message.into(),
            data,
        }
    }

    pub fn auth_required(message: impl Into<String>) -> Self {
        let msg = message.into();
        Self {
            code: error_codes::AUTH_REQUIRED,
            message: "Authentication required".to_string(),
            data: Some(serde_json::json!({ "message": msg })),
        }
    }

    pub fn invalid_params(message: impl Into<String>) -> Self {
        let msg = message.into();
        Self {
            code: error_codes::INVALID_PARAMS,
            message: msg.clone(),
            data: Some(serde_json::json!({ "message": msg })),
        }
    }

    pub fn method_not_found(method: &str) -> Self {
        Self {
            code: error_codes::METHOD_NOT_FOUND,
            message: format!("Method not found: {method}"),
            data: None,
        }
    }

    pub fn internal_error(message: impl Into<String>) -> Self {
        let msg = message.into();
        Self {
            code: error_codes::INTERNAL_ERROR,
            message: msg.clone(),
            data: Some(serde_json::json!({ "message": msg })),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
}

impl JsonRpcNotification {
    pub fn new(method: impl Into<String>, params: Option<Value>) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            method: method.into(),
            params,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    pub fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Value, error: JsonRpcError) -> Self {
        Self {
            jsonrpc: "2.0".to_string(),
            id,
            result: None,
            error: Some(error),
        }
    }
}

// ---------------------------------------------------------------------------
// Initialize & Capabilities
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Implementation {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub version: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientFsCapabilities {
    #[serde(default, alias = "read_text_file")]
    pub read_text_file: bool,
    #[serde(default, alias = "write_text_file")]
    pub write_text_file: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientSessionCapabilities {
    #[serde(
        default,
        alias = "prompt_suggestions",
        skip_serializing_if = "Option::is_none"
    )]
    pub prompt_suggestions: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagents: Option<Value>,
    #[serde(
        default,
        alias = "session_notices",
        alias = "sessionNotices",
        skip_serializing_if = "Option::is_none"
    )]
    pub notices: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<Value>,
}

fn cap_value_enabled(v: Option<&Value>) -> bool {
    v.is_some_and(|val| !val.is_null() && val != &Value::Bool(false))
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClientCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fs: Option<ClientFsCapabilities>,
    #[serde(default)]
    pub terminal: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<ClientSessionCapabilities>,
    #[serde(flatten)]
    pub extra: HashMap<String, Value>,
}

impl ClientCapabilities {
    pub fn supports_prompt_suggestions(&self) -> bool {
        cap_value_enabled(
            self.session
                .as_ref()
                .and_then(|s| s.prompt_suggestions.as_ref()),
        )
    }

    /// The client can ask the user questions (`elicitation/create` in form mode).
    pub fn supports_form_elicitation(&self) -> bool {
        cap_value_enabled(self.extra.get("elicitation").and_then(|e| e.get("form")))
    }

    pub fn supports_subagents(&self) -> bool {
        cap_value_enabled(self.session.as_ref().and_then(|s| s.subagents.as_ref()))
            || cap_value_enabled(self.extra.get("subagents"))
    }

    pub fn supports_session_notices(&self) -> bool {
        cap_value_enabled(self.session.as_ref().and_then(|s| s.notices.as_ref()))
            || cap_value_enabled(self.extra.get("notices"))
            || cap_value_enabled(self.extra.get("sessionNotices"))
            || cap_value_enabled(self.extra.get("session_notices"))
    }

    pub fn supports_compaction_updates(&self) -> bool {
        cap_value_enabled(self.session.as_ref().and_then(|s| s.compaction.as_ref()))
            || cap_value_enabled(self.extra.get("compaction"))
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeParams {
    #[serde(default, alias = "protocol_version")]
    pub protocol_version: Option<u32>,
    #[serde(
        default,
        alias = "client_capabilities",
        skip_serializing_if = "Option::is_none"
    )]
    pub client_capabilities: Option<ClientCapabilities>,
    #[serde(
        default,
        alias = "client_info",
        skip_serializing_if = "Option::is_none"
    )]
    pub client_info: Option<Implementation>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptCapabilities {
    pub image: bool,
    pub audio: bool,
    pub embedded_context: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpCapabilities {
    pub http: bool,
    pub sse: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmptyCapability {}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCapabilities {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub list: Option<EmptyCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fork: Option<EmptyCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume: Option<EmptyCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub close: Option<EmptyCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delete: Option<EmptyCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive: Option<EmptyCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<EmptyCapability>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentAuthCapabilities {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<EmptyCapability>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentCapabilities {
    pub load_session: bool,
    pub prompt_capabilities: PromptCapabilities,
    pub mcp_capabilities: McpCapabilities,
    pub session_capabilities: SessionCapabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<AgentAuthCapabilities>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalAuthMethod {
    pub id: String,
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(rename = "type")]
    pub method_type: String,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResult {
    pub protocol_version: u32,
    pub agent_info: Implementation,
    pub agent_capabilities: AgentCapabilities,
    pub auth_methods: Vec<TerminalAuthMethod>,
    #[serde(rename = "_meta", skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
}

// ---------------------------------------------------------------------------
// Auth Status
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthenticateParams {
    #[serde(default, alias = "method_id")]
    pub method_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthAccount {
    pub label: String,
    pub active: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthStatusResult {
    pub state: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub accounts: Vec<AuthAccount>,
}

// ---------------------------------------------------------------------------
// Modes & Config Options
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMode {
    pub id: String,
    pub name: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionModeState {
    pub current_mode_id: String,
    pub available_modes: Vec<SessionMode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigSelectOption {
    pub value: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionConfigOptionSelect {
    pub id: String,
    pub name: String,
    pub description: String,
    pub category: String,
    #[serde(rename = "type")]
    pub option_type: String,
    pub current_value: String,
    pub options: Vec<SessionConfigSelectOption>,
}

// ---------------------------------------------------------------------------
// Session Lifecycle Params & Results
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionNewParams {
    #[serde(default)]
    pub cwd: String,
    #[serde(default, alias = "additional_directories")]
    pub additional_directories: Option<Vec<String>>,
    #[serde(default, alias = "mcp_servers")]
    pub mcp_servers: Option<Vec<Value>>,
    #[serde(default, alias = "config_options")]
    pub config_options: Option<Vec<Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionNewResult {
    pub session_id: String,
    pub modes: SessionModeState,
    pub config_options: Vec<SessionConfigOptionSelect>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLoadParams {
    #[serde(default, alias = "session_id")]
    pub session_id: String,
    #[serde(default)]
    pub cwd: String,
    #[serde(default, alias = "mcp_servers")]
    pub mcp_servers: Option<Vec<Value>>,
    #[serde(default, alias = "config_options")]
    pub config_options: Option<Vec<Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLoadResult {
    pub modes: SessionModeState,
    pub config_options: Vec<SessionConfigOptionSelect>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkParams {
    #[serde(default, alias = "session_id")]
    pub session_id: String,
    #[serde(default)]
    pub cwd: String,
    #[serde(default, alias = "mcp_servers")]
    pub mcp_servers: Option<Vec<Value>>,
    #[serde(default, alias = "config_options")]
    pub config_options: Option<Vec<Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionForkResult {
    pub session_id: String,
    pub modes: SessionModeState,
    pub config_options: Vec<SessionConfigOptionSelect>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionListParams {
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub cursor: Option<String>,
    #[serde(default)]
    pub archived: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionInfo {
    pub session_id: String,
    pub cwd: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub archived: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionListResult {
    pub sessions: Vec<SessionInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionIdParams {
    #[serde(alias = "session_id")]
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSetTitleParams {
    #[serde(alias = "session_id")]
    pub session_id: String,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSetTitleResult {
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSetModeParams {
    #[serde(alias = "session_id")]
    pub session_id: String,
    #[serde(alias = "mode_id")]
    pub mode_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSetConfigOptionParams {
    #[serde(alias = "session_id")]
    pub session_id: String,
    #[serde(alias = "config_id")]
    pub config_id: String,
    pub value: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSetConfigOptionResult {
    pub config_options: Vec<SessionConfigOptionSelect>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PromptQueueMode {
    #[default]
    FollowUp,
    Steering,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPromptParams {
    #[serde(alias = "session_id")]
    pub session_id: String,
    pub prompt: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionSteeringParams {
    #[serde(alias = "session_id")]
    pub session_id: String,
    #[serde(default)]
    pub prompt: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptUsage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    pub total_tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionPromptResult {
    pub stop_reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<PromptUsage>,
}

// ---------------------------------------------------------------------------
// Content Blocks, Tool Calls, Diffs, Locations, Slash Commands, Suggestions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextContentBlock {
    #[serde(rename = "type")]
    pub block_type: String,
    pub text: String,
}

impl TextContentBlock {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            block_type: "text".to_string(),
            text: text.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallLocation {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileEditToolCallContent {
    #[serde(rename = "type")]
    pub content_type: Arc<str>,
    pub path: Arc<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old_text: Option<Arc<String>>,
    pub new_text: Arc<String>,
    #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Arc<Value>>,
}

impl FileEditToolCallContent {
    pub fn new(
        path: impl Into<String>,
        old_text: Option<String>,
        new_text: impl Into<String>,
        unified_diff: Option<String>,
    ) -> Self {
        // Arc-shared so cloning a diff for the permission payload is a
        // refcount bump instead of copying old/new/unified text; the
        // serialized bytes are unchanged.
        Self {
            content_type: Arc::from("diff"),
            path: Arc::new(path.into()),
            old_text: old_text.map(Arc::new),
            new_text: Arc::new(new_text.into()),
            meta: unified_diff.map(|u| Arc::new(serde_json::json!({ "unifiedDiff": u }))),
        }
    }

    pub fn unified_diff(&self) -> Option<&str> {
        self.meta
            .as_ref()
            .and_then(|m| m.get("unifiedDiff"))
            .and_then(|v| v.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalToolCallContent {
    #[serde(rename = "type")]
    pub content_type: String,
    pub terminal_id: String,
}

impl TerminalToolCallContent {
    pub fn new(terminal_id: impl Into<String>) -> Self {
        Self {
            content_type: "terminal".to_string(),
            terminal_id: terminal_id.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContentToolCallContent {
    #[serde(rename = "type")]
    pub content_type: String,
    pub content: TextContentBlock,
}

impl ContentToolCallContent {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            content_type: "content".to_string(),
            content: TextContentBlock::new(text),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionToolCallContent {
    #[serde(rename = "type")]
    pub content_type: String,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
}

impl SessionToolCallContent {
    pub fn new(
        session_id: impl Into<String>,
        title: Option<String>,
        status: Option<String>,
    ) -> Self {
        Self {
            content_type: "session".to_string(),
            session_id: session_id.into(),
            title,
            status,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ToolCallContent {
    Terminal(TerminalToolCallContent),
    Session(SessionToolCallContent),
    Diff(FileEditToolCallContent),
    Content(ContentToolCallContent),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallUpdate {
    pub tool_call_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<Vec<ToolCallContent>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub locations: Option<Vec<ToolCallLocation>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_input: Option<Arc<Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnstructuredCommandInput {
    pub hint: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AvailableCommand {
    pub name: String,
    pub description: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<UnstructuredCommandInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptSuggestion {
    pub prompt: Vec<TextContentBlock>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanEntry {
    pub content: String,
    pub priority: String,
    pub status: String,
}

// ---------------------------------------------------------------------------
// SessionUpdate Variants
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "sessionUpdate")]
pub enum SessionUpdate {
    #[serde(rename = "agent_message_chunk")]
    AgentMessageChunk { content: TextContentBlock },

    #[serde(rename = "user_message_chunk")]
    UserMessageChunk { content: TextContentBlock },

    #[serde(rename = "agent_thought_chunk")]
    AgentThoughtChunk { content: TextContentBlock },

    #[serde(rename = "tool_call", rename_all = "camelCase")]
    ToolCallStart {
        tool_call_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        title: String,
        kind: String,
        status: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        content: Option<Vec<ToolCallContent>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        locations: Option<Vec<ToolCallLocation>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        raw_input: Option<Arc<Value>>,
    },

    #[serde(rename = "tool_call_update", rename_all = "camelCase")]
    ToolCallProgress {
        tool_call_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        status: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        content: Option<Vec<ToolCallContent>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        locations: Option<Vec<ToolCallLocation>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        raw_output: Option<Value>,
    },

    #[serde(rename = "available_commands_update", rename_all = "camelCase")]
    AvailableCommandsUpdate {
        available_commands: Vec<AvailableCommand>,
    },

    #[serde(rename = "prompt_suggestions_update", rename_all = "camelCase")]
    PromptSuggestionsUpdate { suggestions: Vec<PromptSuggestion> },

    #[serde(rename = "current_mode_update", rename_all = "camelCase")]
    CurrentModeUpdate { current_mode_id: String },

    #[serde(rename = "config_option_update", rename_all = "camelCase")]
    ConfigOptionUpdate {
        config_options: Vec<SessionConfigOptionSelect>,
    },

    #[serde(rename = "session_info_update", rename_all = "camelCase")]
    SessionInfoUpdate {
        #[serde(skip_serializing_if = "Option::is_none")]
        title: Option<String>,
    },

    #[serde(rename = "usage_update", rename_all = "camelCase")]
    UsageUpdate { used: u64, size: u64 },

    #[serde(rename = "plan", rename_all = "camelCase")]
    Plan {
        entries: Arc<[PlanEntry]>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        operation: Option<String>,
    },

    #[serde(rename = "session_notice", rename_all = "camelCase")]
    SessionNotice {
        level: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        message: String,
        #[serde(rename = "_meta", default, skip_serializing_if = "Option::is_none")]
        meta: Option<Value>,
    },

    #[serde(rename = "compaction", rename_all = "camelCase")]
    Compaction {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        compaction_count: Option<u64>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdateNotification {
    pub session_id: String,
    pub update: SessionUpdate,
}

// ---------------------------------------------------------------------------
// Permissions & Client FS RPC
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    #[serde(alias = "option_id")]
    pub option_id: String,
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPermissionParams {
    pub session_id: String,
    pub tool_call: ToolCallUpdate,
    pub options: Vec<PermissionOption>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPermissionOutcome {
    pub outcome: String,
    #[serde(default, alias = "option_id", skip_serializing_if = "Option::is_none")]
    pub option_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPermissionResult {
    pub outcome: RequestPermissionOutcome,
}

impl RequestPermissionResult {
    pub fn selected(option_id: impl Into<String>) -> Self {
        Self {
            outcome: RequestPermissionOutcome {
                outcome: "selected".to_string(),
                option_id: Some(option_id.into()),
            },
        }
    }

    pub fn cancelled() -> Self {
        Self {
            outcome: RequestPermissionOutcome {
                outcome: "cancelled".to_string(),
                option_id: None,
            },
        }
    }
}

/// `elicitation/create` in form mode: the client shows the fields of `requested_schema`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateElicitationParams {
    pub session_id: String,
    pub mode: String,
    pub message: String,
    pub requested_schema: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateElicitationResult {
    /// `accept`, `decline` or `cancel`.
    pub action: String,
    /// The filled-in fields by name, for `accept`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<HashMap<String, Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FsReadTextFileParams {
    pub session_id: String,
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FsReadTextFileResult {
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FsWriteTextFileParams {
    pub session_id: String,
    pub path: String,
    pub content: String,
}

// ---------------------------------------------------------------------------
// Native ACP Client Terminal RPC (`terminal/*`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalEnvVar {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalCreateParams {
    pub session_id: String,
    pub command: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<TerminalEnvVar>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_byte_limit: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalCreateResult {
    #[serde(alias = "terminal_id")]
    pub terminal_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalIdParams {
    pub session_id: String,
    pub terminal_id: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalExitStatus {
    #[serde(default, alias = "exit_code", skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalOutputResult {
    #[serde(default)]
    pub output: String,
    #[serde(default)]
    pub truncated: bool,
    #[serde(
        default,
        alias = "exit_status",
        skip_serializing_if = "Option::is_none"
    )]
    pub exit_status: Option<TerminalExitStatus>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TerminalWaitForExitResult {
    #[serde(default, alias = "exit_code", skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<String>,
}
