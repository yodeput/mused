use std::sync::Arc;

use mused_core::{MuseClient, MusedError};

#[derive(Debug, Clone)]
pub struct AcpServerConfig {
    pub default_mode: String,
    pub no_wake: bool,
}

impl Default for AcpServerConfig {
    fn default() -> Self {
        Self {
            default_mode: "ask".to_string(),
            no_wake: false,
        }
    }
}

pub async fn run_acp_stdio(
    _config: AcpServerConfig,
    _client: Arc<MuseClient>,
) -> Result<(), MusedError> {
    Err(MusedError::Config("mused-acp not yet implemented".into()))
}
