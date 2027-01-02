//! Modular ACP v1 server library for `mused`.

pub mod agent;
pub mod context;
pub mod desktop;
pub mod live_browser;
pub mod local_fs;
pub mod mcp_bridge;
pub mod permissions;
pub mod protocol;
pub mod questions;
pub mod sessions;
pub mod slash;
pub mod streaming;

use std::sync::Arc;

use mused_core::{MuseClient, MusedError};

#[derive(Debug, Clone)]
pub struct AcpServerConfig {
    pub default_mode: String,
    pub no_wake: bool,
    pub append_prompt: Option<String>,
}

impl Default for AcpServerConfig {
    fn default() -> Self {
        Self {
            default_mode: "ask".to_string(),
            no_wake: false,
            append_prompt: None,
        }
    }
}

pub async fn run_acp_stdio(
    config: AcpServerConfig,
    client: Arc<MuseClient>,
) -> Result<(), MusedError> {
    agent::run_acp_stdio(config, client).await
}
