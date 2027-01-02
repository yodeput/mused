//! Typed MCP JSON-RPC 2.0 protocol types and request dispatcher.
//!
//! Ingress is single-pass: a raw frame deserializes directly into
//! [`JsonRpcRequest`] (params move into the dispatcher as one owned
//! `Value` tree) instead of building a generic `Value` first and then
//! converting it with `from_value`. Error codes, ids, and messages are
//! preserved from that two-step shape: syntax/EOF errors are parse
//! errors, shape errors are invalid-request errors with the serde
//! position suffix stripped (the old `from_value` errors carried no
//! position), and duplicate envelope fields keep the last value, as
//! the old intermediate `Map` did.
//!
//! Egress keeps the result as [`RawValue`]: `tools/list` serializes the
//! borrowed definitions directly, and `tools/call` serializes the tool
//! payload exactly once, reusing that text as both the content text
//! and the raw `structuredContent` instead of traversing the payload
//! tree a second time. Field order matches the previous `json!` map
//! (alphabetical) byte for byte.

use std::fmt;

use serde::de::{self, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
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

#[derive(Debug, Clone, Serialize)]
pub struct JsonRpcRequest {
    #[serde(default)]
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Option<Value>,
}

impl<'de> Deserialize<'de> for JsonRpcRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct RequestVisitor;

        impl<'de> Visitor<'de> for RequestVisitor {
            type Value = JsonRpcRequest;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("struct JsonRpcRequest")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut jsonrpc: Option<String> = None;
                let mut id: Option<Value> = None;
                let mut method: Option<String> = None;
                let mut params: Option<Value> = None;
                while let Some(key) = map.next_key::<String>()? {
                    // Duplicate fields overwrite, matching the last-wins
                    // behavior of the old intermediate `Value` map.
                    match key.as_str() {
                        "jsonrpc" => jsonrpc = Some(map.next_value()?),
                        "id" => id = map.next_value()?,
                        "method" => method = Some(map.next_value()?),
                        "params" => params = map.next_value()?,
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                let method = method.ok_or_else(|| de::Error::missing_field("method"))?;
                Ok(JsonRpcRequest {
                    jsonrpc: jsonrpc.unwrap_or_default(),
                    id,
                    method,
                    params,
                })
            }
        }

        deserializer.deserialize_map(RequestVisitor)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

fn raw_value(text: String) -> Box<RawValue> {
    RawValue::from_string(text)
        .unwrap_or_else(|_| RawValue::from_string("null".to_string()).expect("valid raw"))
}

impl JsonRpcResponse {
    pub fn ok(id: Value, result: Value) -> Self {
        Self::ok_raw(id, raw_value(result.to_string()))
    }

    pub fn ok_raw(id: Value, result: Box<RawValue>) -> Self {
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

/// Strip serde_json's trailing ` at line L column C` position suffix so
/// shape errors read exactly as the old `from_value` errors did.
fn strip_position(message: String) -> String {
    if let Some(idx) = message.rfind(" at line ") {
        let suffix = &message[idx + " at line ".len()..];
        let mut parts = suffix.splitn(2, " column ");
        if let (Some(line), Some(column)) = (parts.next(), parts.next()) {
            if !line.is_empty()
                && line.bytes().all(|b| b.is_ascii_digit())
                && !column.is_empty()
                && column.bytes().all(|b| b.is_ascii_digit())
            {
                return message[..idx].to_string();
            }
        }
    }
    message
}

/// Parse a raw JSON-RPC 2.0 text frame and dispatch it against `registry`.
/// Returns `None` for notifications that do not expect a response.
pub async fn handle_jsonrpc_str(registry: &McpToolRegistry, raw: &str) -> Option<Value> {
    handle_jsonrpc_bytes_response(registry, raw.as_bytes())
        .await
        .map(|resp| {
            serde_json::to_value(resp).unwrap_or_else(|_| json!({"jsonrpc": "2.0", "id": null}))
        })
}

/// Like [`handle_jsonrpc_str`], but returns the typed response so callers
/// that serialize to text (stdio) skip an intermediate deep clone of the
/// payload into a `Value` tree.
pub(crate) async fn handle_jsonrpc_bytes_response(
    registry: &McpToolRegistry,
    raw: &[u8],
) -> Option<JsonRpcResponse> {
    // The stdio reader already validated UTF-8; parsing from `&str`
    // skips the slice parser's per-string revalidation. Invalid UTF-8
    // (direct callers only) keeps the slice path and its errors.
    let parsed = match std::str::from_utf8(raw) {
        Ok(text) => serde_json::from_str(text),
        Err(_) => serde_json::from_slice(raw),
    };
    let req: JsonRpcRequest = match parsed {
        Ok(req) => req,
        Err(e) if e.is_syntax() || e.is_eof() => {
            return Some(JsonRpcResponse::err(
                Value::Null,
                PARSE_ERROR,
                format!("Parse error: {e}"),
                None,
            ));
        }
        Err(e) => {
            return Some(JsonRpcResponse::err(
                Value::Null,
                INVALID_REQUEST,
                format!("Invalid Request: {}", strip_position(e.to_string())),
                None,
            ));
        }
    };
    dispatch(registry, req).await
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
/// [`handle_jsonrpc_bytes_response`] for why it exists. The HTTP
/// transport already holds a parsed `Value` (axum `Json` extractor,
/// whose rejection behavior is unchanged), so this converts it by
/// moving the owned tree into the typed request.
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
    dispatch(registry, req).await
}

#[derive(Serialize)]
struct ToolsListResult<'a> {
    tools: Vec<ToolDefinitionRef<'a>>,
}

// Field order matches the previous alphabetical `Value` map exactly:
// description, inputSchema, name.
#[derive(Serialize)]
struct ToolDefinitionRef<'a> {
    description: &'a str,
    #[serde(rename = "inputSchema")]
    input_schema: &'a Value,
    name: &'a str,
}

// Field order matches the previous alphabetical `json!` map exactly:
// content, isError, structuredContent; inside content: text, type.
#[derive(Serialize)]
struct ToolCallResult<'a> {
    content: [ToolCallContent<'a>; 1],
    #[serde(rename = "isError")]
    is_error: bool,
    #[serde(rename = "structuredContent")]
    structured_content: &'a RawValue,
}

#[derive(Serialize)]
struct ToolCallContent<'a> {
    text: &'a str,
    #[serde(rename = "type")]
    kind: &'a str,
}

async fn dispatch(registry: &McpToolRegistry, req: JsonRpcRequest) -> Option<JsonRpcResponse> {
    let JsonRpcRequest {
        jsonrpc,
        id,
        method,
        params,
    } = req;

    if jsonrpc != JSONRPC_VERSION {
        return Some(JsonRpcResponse::err(
            id.unwrap_or(Value::Null),
            INVALID_REQUEST,
            "Invalid Request: jsonrpc must be \"2.0\"",
            None,
        ));
    }

    // Notifications (no id) do not receive a JSON-RPC response.
    let id = id?;

    let response = match method.as_str() {
        "initialize" => {
            let requested = params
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
            // Definitions never change for a registry, so the serialized
            // result is built once and shared byte-for-byte afterwards.
            let text = registry.tools_list_json(|definitions| {
                let result = ToolsListResult {
                    tools: definitions
                        .iter()
                        .map(|tool| ToolDefinitionRef {
                            description: &tool.description,
                            input_schema: &tool.input_schema,
                            name: &tool.name,
                        })
                        .collect(),
                };
                serde_json::to_string(&result)
                    .unwrap_or_else(|_| "{\"tools\":[]}".into())
                    .into()
            });
            JsonRpcResponse::ok_raw(id, raw_value(text.to_string()))
        }
        "tools/call" => {
            // Move `name`/`arguments` out of the owned params object
            // instead of cloning a potentially megabyte-sized arguments
            // tree. Non-object params behave as before: no name.
            let mut params = match params {
                Some(Value::Object(map)) => map,
                _ => serde_json::Map::new(),
            };
            let Some(Value::String(name)) = params.remove("name") else {
                return Some(JsonRpcResponse::err(
                    id,
                    INVALID_PARAMS,
                    "Missing required parameter 'name'",
                    None,
                ));
            };
            let arguments = params.remove("arguments").unwrap_or_else(|| json!({}));
            if !arguments.is_object() {
                return Some(JsonRpcResponse::err(
                    id,
                    INVALID_PARAMS,
                    "Parameter 'arguments' must be a JSON object",
                    None,
                ));
            }
            if !registry.has_tool(&name) {
                return Some(JsonRpcResponse::err(
                    id,
                    INVALID_PARAMS,
                    format!("Unknown tool: {name}"),
                    None,
                ));
            }

            let payload = registry.call_tool(&name, arguments).await;
            // Serialize the payload once; the same text is the content
            // text and, embedded raw, the structuredContent.
            let text = serde_json::to_string(&payload).unwrap_or_else(|_| "{}".to_string());
            let raw = raw_value(text);
            let result = ToolCallResult {
                content: [ToolCallContent {
                    text: raw.get(),
                    kind: "text",
                }],
                is_error: false,
                structured_content: &raw,
            };
            let encoded = serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_string());
            JsonRpcResponse::ok_raw(id, raw_value(encoded))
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::Duration;

    use mused_core::{EnvMap, MuseClient};

    use super::*;

    fn registry() -> McpToolRegistry {
        let mut env: EnvMap = BTreeMap::new();
        env.insert(
            "MUSED_CONFIG_DIR".to_string(),
            "/tmp/mused-protocol-test-config".to_string(),
        );
        let client = Arc::new(MuseClient::new(Some(env), false, Duration::from_secs(5)));
        McpToolRegistry::new(
            client,
            PathBuf::from("/tmp"),
            PathBuf::from("/tmp"),
            false,
            false,
        )
    }

    #[test]
    fn tools_list_json_builds_once_and_shares_bytes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let reg = registry();
        let builds = AtomicUsize::new(0);
        let first = reg.tools_list_json(|defs| {
            builds.fetch_add(1, Ordering::SeqCst);
            assert_eq!(defs.len(), 25);
            Arc::from("{\"tools\":[]}")
        });
        let second = reg.tools_list_json(|_| {
            builds.fetch_add(1, Ordering::SeqCst);
            Arc::from("rebuilt")
        });
        assert_eq!(builds.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(&*first, "{\"tools\":[]}");
    }

    async fn roundtrip(raw: &str) -> Option<String> {
        handle_jsonrpc_bytes_response(&registry(), raw.as_bytes())
            .await
            .map(|resp| serde_json::to_string(&resp).unwrap())
    }

    #[tokio::test]
    async fn parse_and_shape_errors_match_two_step_ingress() {
        // Syntax error: parse error, position kept.
        let resp = roundtrip("{not json").await.unwrap();
        assert!(resp.contains("\"code\":-32700"), "{resp}");
        assert!(resp.contains("Parse error:"), "{resp}");
        // Valid JSON, wrong shape: invalid request, no position suffix.
        for raw in [
            "[1,2]",
            "\"hello\"",
            "{\"jsonrpc\":\"2.0\",\"id\":1}",
            "{\"jsonrpc\":2,\"id\":1,\"method\":\"ping\"}",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":7}",
        ] {
            let resp = roundtrip(raw).await.unwrap();
            assert!(resp.contains("\"code\":-32600"), "{raw} -> {resp}");
            assert!(resp.contains("Invalid Request:"), "{raw} -> {resp}");
            assert!(!resp.contains(" at line "), "{raw} -> {resp}");
            assert!(resp.contains("\"id\":null"), "{raw} -> {resp}");
        }
        // Wrong version keeps the request id.
        let resp = roundtrip("{\"jsonrpc\":\"1.0\",\"id\":9,\"method\":\"ping\"}")
            .await
            .unwrap();
        assert!(resp.contains("\"id\":9"), "{resp}");
        assert!(resp.contains("jsonrpc must be"), "{resp}");
    }

    #[tokio::test]
    async fn duplicate_envelope_fields_keep_last_value() {
        let resp = roundtrip(
            "{\"jsonrpc\":\"1.0\",\"jsonrpc\":\"2.0\",\"id\":1,\"id\":2,\"method\":\"nope\",\"method\":\"ping\"}",
        )
        .await
        .unwrap();
        assert_eq!(resp, "{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{}}");
    }

    #[tokio::test]
    async fn notifications_and_unknown_methods() {
        assert!(roundtrip("{\"jsonrpc\":\"2.0\",\"method\":\"ping\"}")
            .await
            .is_none());
        let resp = roundtrip("{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"nope\"}")
            .await
            .unwrap();
        assert!(resp.contains("\"code\":-32601"), "{resp}");
        assert!(resp.contains("Method not found: nope"), "{resp}");
    }

    #[tokio::test]
    async fn tools_call_param_errors_preserved() {
        for (raw, needle) in [
            (
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\"}",
                "Missing required parameter 'name'",
            ),
            (
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":\"x\"}",
                "Missing required parameter 'name'",
            ),
            (
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":7}}",
                "Missing required parameter 'name'",
            ),
            (
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"muse_status\",\"arguments\":[1]}}",
                "Parameter 'arguments' must be a JSON object",
            ),
            (
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"nope_tool\"}}",
                "Unknown tool: nope_tool",
            ),
        ] {
            let resp = roundtrip(raw).await.unwrap();
            assert!(resp.contains("\"code\":-32602"), "{raw} -> {resp}");
            assert!(resp.contains(needle), "{raw} -> {resp}");
        }
    }

    #[tokio::test]
    async fn tools_call_result_shape_and_order() {
        // muse_project_list is local-only; with no projects file the
        // payload is deterministic in shape (count may vary only if a
        // real file existed under the test config dir, which it does not
        // in a fresh checkout; assert shape, not the exact payload).
        let resp = roundtrip(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"muse_project_list\",\"arguments\":{}}}",
        )
        .await
        .unwrap();
        let value: Value = serde_json::from_str(&resp).unwrap();
        let result = &value["result"];
        assert_eq!(result["isError"], json!(false));
        assert_eq!(result["content"][0]["type"], json!("text"));
        let text = result["content"][0]["text"].as_str().unwrap();
        let structured: Value = serde_json::from_str(text).unwrap();
        assert_eq!(structured, result["structuredContent"]);
        // Byte order: content < isError < structuredContent, text < type.
        let content_at = resp.find("\"content\"").unwrap();
        let is_error_at = resp.find("\"isError\"").unwrap();
        let structured_at = resp.find("\"structuredContent\"").unwrap();
        assert!(
            content_at < is_error_at && is_error_at < structured_at,
            "{resp}"
        );
    }
}
