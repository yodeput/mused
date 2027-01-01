//! Typed MCP JSON-RPC 2.0 protocol types and request dispatcher.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::tools::McpToolRegistry;

pub const JSONRPC_VERSION: &str = "2.0";
pub const SUPPORTED_PROTOCOL_VERSIONS: &[&str] = &["2025-03-26", "2024-11-05"];
pub const DEFAULT_PROTOCOL_VERSION: &str = "2024-11-05";

pub const PARSE_ERROR: i64 = -32700;
pub const INVALID_REQUEST: i64 = -32600;
pub const METHOD_NOT_FOUND: i64 = -32601;
pub const INVALID_PARAMS: i64 = -32602;
pub const INTERNAL_ERROR: i64 = -32603;

pub const SERVER_INSTRUCTIONS: &str = "Personal Muse (muse.ai) cloud agent bridge. Use these tools to inspect Muse status and quota usage, manage threads, send messages with files/images, query memory and scheduled tasks, transfer VM files, and bind local project directories to threads.";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpToolDefinition {
    pub name: String,
    pub description: String,
    #[serde(rename = "inputSchema")]
    pub input_schema: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    #[serde(default)]
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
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
            jsonrpc: JSONRPC_VERSION.to_string(),
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Value, code: i64, message: impl Into<String>, data: Option<Value>) -> Self {
        Self {
            jsonrpc: JSONRPC_VERSION.to_string(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data,
            }),
        }
    }
}

fn negotiate_protocol_version(requested: Option<&str>) -> &'static str {
    if let Some(req) = requested {
        for &supported in SUPPORTED_PROTOCOL_VERSIONS {
            if supported == req {
                return supported;
            }
        }
    }
    DEFAULT_PROTOCOL_VERSION
}

/// Parse a raw JSON-RPC 2.0 text frame and dispatch it against `registry`.
/// Returns `None` for notifications that do not expect a response.
pub async fn handle_jsonrpc_str(registry: &McpToolRegistry, raw: &str) -> Option<Value> {
    handle_jsonrpc_str_response(registry, raw)
        .await
        .map(|resp| {
            serde_json::to_value(resp).unwrap_or_else(|_| json!({"jsonrpc": "2.0", "id": null}))
        })
}

/// Like [`handle_jsonrpc_str`], but returns the typed response so callers
/// that serialize to text (stdio) skip an intermediate deep clone of the
/// payload into a `Value` tree.
pub(crate) async fn handle_jsonrpc_str_response(
    registry: &McpToolRegistry,
    raw: &str,
) -> Option<JsonRpcResponse> {
    let parsed: Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(e) => {
            return Some(JsonRpcResponse::err(
                Value::Null,
                PARSE_ERROR,
                format!("Parse error: {e}"),
                None,
            ));
        }
    };
    handle_jsonrpc_value_response(registry, parsed).await
}

/// Dispatch a parsed JSON-RPC 2.0 value against `registry`.
/// Returns `None` for notifications (messages without an `id`).
pub async fn handle_jsonrpc_value(registry: &McpToolRegistry, value: Value) -> Option<Value> {
    handle_jsonrpc_value_response(registry, value)
        .await
        .map(|resp| {
            serde_json::to_value(resp).unwrap_or_else(|_| json!({"jsonrpc": "2.0", "id": null}))
        })
}

/// Typed-response core of [`handle_jsonrpc_value`]; see
/// [`handle_jsonrpc_str_response`] for why it exists.
pub(crate) async fn handle_jsonrpc_value_response(
    registry: &McpToolRegistry,
    value: Value,
) -> Option<JsonRpcResponse> {
    let req: JsonRpcRequest = match serde_json::from_value(value) {
        Ok(r) => r,
        Err(e) => {
            return Some(JsonRpcResponse::err(
                Value::Null,
                INVALID_REQUEST,
                format!("Invalid Request: {e}"),
                None,
            ));
        }
    };

    if req.jsonrpc != JSONRPC_VERSION {
        let id = req.id.unwrap_or(Value::Null);
        return Some(JsonRpcResponse::err(
            id,
            INVALID_REQUEST,
            "Invalid Request: jsonrpc must be \"2.0\"",
            None,
        ));
    }

    // Notifications (no id) do not receive a JSON-RPC response.
    let id = req.id?;

    let response = match req.method.as_str() {
        "initialize" => {
            let requested = req
                .params
                .as_ref()
                .and_then(|p| p.get("protocolVersion"))
                .and_then(|v| v.as_str());
            let negotiated = negotiate_protocol_version(requested);
            JsonRpcResponse::ok(
                id,
                json!({
                    "protocolVersion": negotiated,
                    "capabilities": {
                        "tools": {
                            "listChanged": false
                        }
                    },
                    "serverInfo": {
                        "name": "mused",
                        "version": mused_core::VERSION
                    },
                    "instructions": SERVER_INSTRUCTIONS
                }),
            )
        }
        "ping" => JsonRpcResponse::ok(id, json!({})),
        "tools/list" => {
            let tools = registry.list_tools();
            JsonRpcResponse::ok(id, json!({ "tools": tools }))
        }
        "tools/call" => {
            let params = req.params.unwrap_or_else(|| json!({}));
            let Some(name) = params.get("name").and_then(|v| v.as_str()) else {
                return Some(JsonRpcResponse::err(
                    id,
                    INVALID_PARAMS,
                    "Missing required parameter 'name'",
                    None,
                ));
            };
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !arguments.is_object() {
                return Some(JsonRpcResponse::err(
                    id,
                    INVALID_PARAMS,
                    "Parameter 'arguments' must be a JSON object",
                    None,
                ));
            }

            if !registry.has_tool(name) {
                return Some(JsonRpcResponse::err(
                    id,
                    INVALID_PARAMS,
                    format!("Unknown tool: {name}"),
                    None,
                ));
            }

            let payload = registry.call_tool(name, arguments).await;
            let text = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".to_string());
            JsonRpcResponse::ok(
                id,
                json!({
                    "content": [
                        {
                            "type": "text",
                            "text": text
                        }
                    ],
                    "structuredContent": payload,
                    "isError": false
                }),
            )
        }
        "notifications/initialized" | "notifications/cancelled" => {
            return None;
        }
        other => JsonRpcResponse::err(
            id,
            METHOD_NOT_FOUND,
            format!("Method not found: {other}"),
            None,
        ),
    };

    Some(response)
}
