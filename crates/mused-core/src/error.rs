//! Structured error hierarchy and CLI exit code mapping.

use serde_json::Value;
use thiserror::Error;

/// Unified error type across `mused-core`, `mused-mcp`, `mused-acp`, and `mused-cli`.
#[derive(Debug, Error)]
pub enum MusedError {
    /// Authentication cookies or tokens are missing, expired, malformed, or rejected.
    #[error("{0}")]
    Auth(String),

    /// No supported Chromium-based browser executable could be found for CDP login.
    #[error("{0}")]
    BrowserNotFound(String),

    /// Interactive browser login attempted without a graphical display.
    #[error("{0}")]
    HeadlessEnvironment(String),

    /// The Muse gateway returned an error status or invalid response.
    #[error("gateway status={status} payload={payload}")]
    Gateway { status: i32, payload: Value },

    /// The user's personal Muse VM is asleep, restarting, or temporarily unreachable.
    #[error("{0}")]
    VMUnavailable(String),

    /// Operation timed out waiting for the Muse gateway or remote endpoint.
    #[error("{0}")]
    Timeout(String),

    /// Configuration or state storage error.
    #[error("{0}")]
    Config(String),

    /// Input validation or path confinement failure.
    #[error("{0}")]
    Validation(String),

    /// Underlying filesystem or transport I/O failure.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

impl MusedError {
    /// Map this error to the documented `mused` CLI exit code:
    /// - `2`: authentication / browser / headless login error
    /// - `5`: Muse VM unavailable / sleeping
    /// - `1`: all other errors
    pub fn exit_code(&self) -> i32 {
        match self {
            MusedError::Auth(_)
            | MusedError::BrowserNotFound(_)
            | MusedError::HeadlessEnvironment(_) => 2,
            MusedError::VMUnavailable(_) => 5,
            MusedError::Gateway { .. }
            | MusedError::Timeout(_)
            | MusedError::Config(_)
            | MusedError::Validation(_)
            | MusedError::Io(_) => 1,
        }
    }

    pub fn gateway_text(status: i32, message: impl Into<String>) -> Self {
        MusedError::Gateway {
            status,
            payload: Value::String(message.into()),
        }
    }
}
