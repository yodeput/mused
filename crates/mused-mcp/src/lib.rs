//! 25-tool general Muse MCP server supporting stdio, Streamable HTTP, and SSE transports.

pub mod http;
pub mod protocol;
pub mod stdio;
pub mod tools;

use std::path::PathBuf;
use std::sync::Arc;

use mused_core::{MuseClient, MusedError};

pub use http::{
    build_http_router, is_loopback_host, validate_http_binding, MAX_SSE_SESSIONS,
    SSE_QUEUE_CAPACITY, SSE_SEND_TIMEOUT,
};
pub use protocol::{handle_jsonrpc_str, handle_jsonrpc_value, McpToolDefinition};
pub use stdio::{serve_stdio, serve_stdio_io};
pub use tools::{
    LocalPathGuard, McpToolRegistry, MAX_ATTACHMENTS, MAX_MEMORY_LINES, MAX_TIMEOUT_SECS,
    MAX_TOOL_LIMIT,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpTransport {
    Stdio,
    StreamableHttp,
    Sse,
}

#[derive(Debug, Clone)]
pub struct McpServerConfig {
    pub transport: McpTransport,
    pub host: String,
    pub port: u16,
    pub token: Option<String>,
    pub allow_unauthenticated: bool,
    pub enable_raw: bool,
    pub allow_any_path: bool,
    pub cwd: PathBuf,
    pub download_dir: PathBuf,
}

/// Start the 25-tool Muse MCP server over stdio, Streamable HTTP, or SSE.
pub async fn serve_mcp(config: McpServerConfig, client: Arc<MuseClient>) -> Result<(), MusedError> {
    let _cookie_keepalive =
        mused_core::spawn_cookie_keepalive(client.paths.clone(), client.env.clone());
    let registry = Arc::new(McpToolRegistry::new(
        client,
        config.cwd,
        config.download_dir,
        config.enable_raw,
        config.allow_any_path,
    ));

    match config.transport {
        McpTransport::Stdio => serve_stdio(registry).await,
        McpTransport::StreamableHttp | McpTransport::Sse => {
            http::serve_http(
                registry,
                &config.host,
                config.port,
                config.token,
                config.allow_unauthenticated,
            )
            .await
        }
    }
}
