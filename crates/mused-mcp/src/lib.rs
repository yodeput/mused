use std::path::PathBuf;
use std::sync::Arc;

use mused_core::{MuseClient, MusedError};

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

pub async fn serve_mcp(
    _config: McpServerConfig,
    _client: Arc<MuseClient>,
) -> Result<(), MusedError> {
    Err(MusedError::Config("mused-mcp not yet implemented".into()))
}
