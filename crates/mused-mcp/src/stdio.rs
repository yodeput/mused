//! Newline-delimited JSON-RPC 2.0 MCP stdio transport (100% stdout purity).

use std::sync::Arc;

use mused_core::MusedError;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};

use crate::protocol::handle_jsonrpc_str;
use crate::tools::McpToolRegistry;

/// Run the MCP stdio JSON-RPC loop over process stdin/stdout.
pub async fn serve_stdio(registry: Arc<McpToolRegistry>) -> Result<(), MusedError> {
    let stdin = BufReader::new(tokio::io::stdin());
    let stdout = tokio::io::stdout();
    serve_stdio_io(registry, stdin, stdout).await
}

/// Run the MCP stdio JSON-RPC loop over arbitrary async streams (used by tests).
pub async fn serve_stdio_io<R, W>(
    registry: Arc<McpToolRegistry>,
    mut reader: R,
    mut writer: W,
) -> Result<(), MusedError>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut line = String::new();
    loop {
        line.clear();
        let read = reader.read_line(&mut line).await?;
        if read == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(resp) = handle_jsonrpc_str(&registry, trimmed).await {
            let encoded = serde_json::to_string(&resp).map_err(|e| {
                MusedError::Config(format!("Failed to serialize MCP response: {e}"))
            })?;
            writer.write_all(encoded.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            writer.flush().await?;
        }
    }
    Ok(())
}
