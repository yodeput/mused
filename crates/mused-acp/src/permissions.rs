//! Unified ACP `session/request_permission` gate across local FS, local MCP,
//! workspace sync, and Muse Sentinel egress.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use serde_json::Value;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use mused_core::config::EnvMap;
use mused_core::MusedError;

use crate::protocol::{
    FileEditToolCallContent, PermissionOption, RequestPermissionParams, RequestPermissionResult,
    SessionModeState, ToolCallContent, ToolCallLocation, ToolCallUpdate,
};
use crate::sessions::AcpMode;

pub const SCOPE_LOCAL_EDIT: &str = "local_edit";
pub const SCOPE_LOCAL_EXEC: &str = "local_exec";
pub const SCOPE_PATCH: &str = "patch";

pub const GIT_METADATA_WARNING: &str =
    "WARNING: this change modifies .git metadata or hooks. Git hooks and config can run \
     arbitrary commands on your machine. Review carefully before approving.";

/// High-level permission category across the 4 ACP gates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PermissionCategory {
    LocalFs,
    LocalMcp,
    WorkspaceSync,
    MuseEgress,
}

/// Specific gated action evaluated by [`PermissionGate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PermissionAction {
    WorkspaceSync,
    LocalEdit,
    LocalExec,
    PatchApply,
    McpTool,
    MuseEgress,
}

impl PermissionAction {
    pub fn category(&self) -> PermissionCategory {
        match self {
            PermissionAction::WorkspaceSync => PermissionCategory::WorkspaceSync,
            PermissionAction::LocalEdit | PermissionAction::PatchApply => {
                PermissionCategory::LocalFs
            }
            PermissionAction::LocalExec | PermissionAction::McpTool => PermissionCategory::LocalMcp,
            PermissionAction::MuseEgress => PermissionCategory::MuseEgress,
        }
    }

    pub fn default_tool_kind(&self) -> &'static str {
        match self {
            PermissionAction::WorkspaceSync => "read",
            PermissionAction::LocalEdit | PermissionAction::PatchApply => "edit",
            PermissionAction::LocalExec | PermissionAction::McpTool => "execute",
            PermissionAction::MuseEgress => "fetch",
        }
    }

    pub fn default_scope(&self) -> Option<&'static str> {
        match self {
            PermissionAction::LocalEdit => Some(SCOPE_LOCAL_EDIT),
            PermissionAction::LocalExec => Some(SCOPE_LOCAL_EXEC),
            PermissionAction::PatchApply => Some(SCOPE_PATCH),
            _ => None,
        }
    }
}

/// Remembered session-scoped permission decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RememberState {
    None,
    Allow,
    Deny,
}

/// Result of evaluating or prompting for an ACP permission check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionDecision {
    pub allowed: bool,
    pub option_id: String,
    pub remember: RememberState,
    pub cancelled: bool,
    pub auto_approved: bool,
    pub from_cache: bool,
}

/// Error returned by a [`PermissionRequester`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PermissionRequestError {
    /// Client does not implement `session/request_permission` (`-32601`).
    Unsupported,
    /// Transport or protocol failure.
    Failed(String),
}

/// Async transport abstraction for sending `session/request_permission` to an ACP client.
#[async_trait]
pub trait PermissionRequester: Send + Sync {
    async fn request_permission(
        &self,
        params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError>;
}

/// Input parameters for [`PermissionGate::check`].
#[derive(Debug, Clone)]
pub struct PermissionRequest {
    pub session_id: String,
    pub action: PermissionAction,
    pub title: String,
    pub tool_name: Option<String>,
    pub scope: Option<String>,
    pub kind: Option<String>,
    pub tool_call_id: Option<String>,
    pub diff_content: Vec<FileEditToolCallContent>,
    pub content: Vec<ToolCallContent>,
    pub locations: Vec<ToolCallLocation>,
    pub raw_input: Option<Arc<Value>>,
    pub options: Option<Vec<PermissionOption>>,
    /// When `true`, bypasses mode auto-approval and remembered session decisions,
    /// offers only one-shot options by default, and never caches the outcome.
    pub force_prompt: bool,
}

impl PermissionRequest {
    pub fn new(
        session_id: impl Into<String>,
        action: PermissionAction,
        title: impl Into<String>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            action,
            title: title.into(),
            tool_name: None,
            scope: None,
            kind: None,
            tool_call_id: None,
            diff_content: Vec::new(),
            content: Vec::new(),
            locations: Vec::new(),
            raw_input: None,
            options: None,
            force_prompt: false,
        }
    }
}

/// Return a canonical per-workspace permission cache key (`workspace:<resolved>`).
pub fn workspace_scope(root: &Path) -> String {
    let resolved = root.canonicalize().unwrap_or_else(|_| root.to_path_buf());
    let s = resolved.display().to_string();
    #[cfg(target_os = "windows")]
    let norm = s.replace('/', "\\").to_ascii_lowercase();
    #[cfg(not(target_os = "windows"))]
    let norm = s;
    format!("workspace:{norm}")
}

/// Return a canonical per-MCP-tool or per-server permission cache key.
pub fn mcp_scope(server: &str, tool: Option<&str>) -> String {
    let srv = server.trim();
    match tool.map(str::trim).filter(|t| !t.is_empty()) {
        Some(t) => format!("mcp:{srv}.{t}"),
        None => format!("mcp:{srv}"),
    }
}

/// Return `true` if `path` (optionally relative to `root`) has a `.git` path segment.
///
/// Segments are compared case-insensitively with trailing dots/spaces stripped so
/// `.GIT`, `.git.`, and the Windows 8.3 short name `GIT~1` are also treated as git metadata.
pub fn touches_git_dir(path: &Path, root: Option<&Path>) -> bool {
    let target = match root {
        Some(r) => path.strip_prefix(r).unwrap_or(path),
        None => path,
    };
    let raw = target.to_string_lossy().replace('\\', "/");
    for part in raw.split('/').filter(|p| !p.is_empty()) {
        let cleaned = if part == "." || part == ".." {
            part.to_string()
        } else {
            part.trim_end_matches([' ', '.']).to_ascii_lowercase()
        };
        if cleaned == ".git" || cleaned == "git~1" {
            return true;
        }
    }
    false
}

/// One-shot permission options for forced prompts (never cached for the session).
pub fn forced_permission_options() -> Vec<PermissionOption> {
    vec![
        PermissionOption {
            option_id: "allow_once".to_string(),
            name: "Allow once".to_string(),
            kind: "allow_once".to_string(),
        },
        PermissionOption {
            option_id: "reject_once".to_string(),
            name: "Reject".to_string(),
            kind: "reject_once".to_string(),
        },
    ]
}

/// Standard ACP permission options for local actions.
pub fn standard_permission_options() -> Vec<PermissionOption> {
    vec![
        PermissionOption {
            option_id: "allow_once".to_string(),
            name: "Allow once".to_string(),
            kind: "allow_once".to_string(),
        },
        PermissionOption {
            option_id: "allow_always".to_string(),
            name: "Allow for session".to_string(),
            kind: "allow_always".to_string(),
        },
        PermissionOption {
            option_id: "reject_once".to_string(),
            name: "Reject once".to_string(),
            kind: "reject_once".to_string(),
        },
        PermissionOption {
            option_id: "reject_always".to_string(),
            name: "Reject for session".to_string(),
            kind: "reject_always".to_string(),
        },
    ]
}

/// ACP permission options for Muse Sentinel network egress approvals.
pub fn egress_permission_options() -> Vec<PermissionOption> {
    vec![
        PermissionOption {
            option_id: "allow_once".to_string(),
            name: "Allow once".to_string(),
            kind: "allow_once".to_string(),
        },
        PermissionOption {
            option_id: "allow_session".to_string(),
            name: "Allow for session".to_string(),
            kind: "allow_once".to_string(),
        },
        PermissionOption {
            option_id: "allow_always".to_string(),
            name: "Always allow domain".to_string(),
            kind: "allow_always".to_string(),
        },
        PermissionOption {
            option_id: "reject_once".to_string(),
            name: "Reject once".to_string(),
            kind: "reject_once".to_string(),
        },
        PermissionOption {
            option_id: "reject_always".to_string(),
            name: "Always reject domain".to_string(),
            kind: "reject_always".to_string(),
        },
    ]
}

fn interpret_response(
    response: &RequestPermissionResult,
    options: &[PermissionOption],
) -> PermissionDecision {
    if response.outcome.outcome == "cancelled" {
        return PermissionDecision {
            allowed: false,
            option_id: "cancelled".to_string(),
            remember: RememberState::None,
            cancelled: true,
            auto_approved: false,
            from_cache: false,
        };
    }

    let option_id = response
        .outcome
        .option_id
        .as_deref()
        .map(str::trim)
        .unwrap_or("");
    if option_id.is_empty() {
        return PermissionDecision {
            allowed: false,
            option_id: "cancelled".to_string(),
            remember: RememberState::None,
            cancelled: true,
            auto_approved: false,
            from_cache: false,
        };
    }

    if let Some(matched) = options.iter().find(|opt| opt.option_id == option_id) {
        return match matched.kind.as_str() {
            "allow_once" => PermissionDecision {
                allowed: true,
                option_id: option_id.to_string(),
                remember: RememberState::None,
                cancelled: false,
                auto_approved: false,
                from_cache: false,
            },
            "allow_always" => PermissionDecision {
                allowed: true,
                option_id: option_id.to_string(),
                remember: RememberState::Allow,
                cancelled: false,
                auto_approved: false,
                from_cache: false,
            },
            "reject_once" => PermissionDecision {
                allowed: false,
                option_id: option_id.to_string(),
                remember: RememberState::None,
                cancelled: false,
                auto_approved: false,
                from_cache: false,
            },
            "reject_always" => PermissionDecision {
                allowed: false,
                option_id: option_id.to_string(),
                remember: RememberState::Deny,
                cancelled: false,
                auto_approved: false,
                from_cache: false,
            },
            _ => PermissionDecision {
                allowed: false,
                option_id: option_id.to_string(),
                remember: RememberState::None,
                cancelled: false,
                auto_approved: false,
                from_cache: false,
            },
        };
    }

    // Fail closed: an unknown option_id never grants permission.
    let lowered = option_id.to_ascii_lowercase();
    let remember = if lowered == "reject_always" || lowered == "deny_always" {
        RememberState::Deny
    } else {
        RememberState::None
    };
    PermissionDecision {
        allowed: false,
        option_id: option_id.to_string(),
        remember,
        cancelled: false,
        auto_approved: false,
        from_cache: false,
    }
}

#[derive(Debug, Default)]
struct GateState {
    modes: HashMap<String, AcpMode>,
    remembered: HashMap<String, HashMap<String, RememberState>>,
}

/// Per-session permission policy evaluator and `session/request_permission` broker.
#[derive(Debug)]
pub struct PermissionGate {
    default_mode: AcpMode,
    state: RwLock<GateState>,
}

impl PermissionGate {
    pub fn new(default_mode: Option<AcpMode>, env: Option<&EnvMap>) -> Self {
        let mode = default_mode.unwrap_or_else(|| AcpMode::from_env(env));
        Self {
            default_mode: mode,
            state: RwLock::new(GateState::default()),
        }
    }

    pub fn get_mode(&self, session_id: &str) -> AcpMode {
        self.state
            .read()
            .ok()
            .and_then(|s| s.modes.get(session_id).copied())
            .unwrap_or(self.default_mode)
    }

    pub fn set_mode(
        &self,
        session_id: &str,
        mode_id: &str,
    ) -> Result<SessionModeState, MusedError> {
        let mode = AcpMode::parse_strict(mode_id)?;
        if let Ok(mut s) = self.state.write() {
            s.modes.insert(session_id.to_string(), mode);
        }
        Ok(mode.to_mode_state())
    }

    pub fn mode_state(&self, session_id: &str) -> SessionModeState {
        self.get_mode(session_id).to_mode_state()
    }

    /// Return `true` if `action` is auto-approved under the session's active mode.
    /// `MuseEgress` is NEVER auto-approved.
    pub fn is_auto_approved(&self, session_id: &str, action: PermissionAction) -> bool {
        if action == PermissionAction::MuseEgress {
            return false;
        }
        match self.get_mode(session_id) {
            AcpMode::Ask => false,
            AcpMode::AutoEdits => matches!(
                action,
                PermissionAction::WorkspaceSync
                    | PermissionAction::LocalEdit
                    | PermissionAction::PatchApply
            ),
            AcpMode::FullAuto => matches!(
                action,
                PermissionAction::WorkspaceSync
                    | PermissionAction::LocalEdit
                    | PermissionAction::LocalExec
                    | PermissionAction::PatchApply
                    | PermissionAction::McpTool
            ),
        }
    }

    /// Look up a remembered session-scoped decision (checking MCP server fallback via `rsplit_once('.')`).
    pub fn get_remembered(&self, session_id: &str, scope: &str) -> Option<RememberState> {
        let guard = self.state.read().ok()?;
        let session_cache = guard.remembered.get(session_id)?;
        if let Some(&direct) = session_cache.get(scope) {
            return Some(direct);
        }
        if scope.starts_with("mcp:") {
            if let Some((server_scope, _tool)) = scope.rsplit_once('.') {
                return session_cache.get(server_scope).copied();
            }
        }
        None
    }

    pub fn remember(&self, session_id: &str, scope: &str, decision: RememberState) {
        if !matches!(decision, RememberState::Allow | RememberState::Deny) {
            return;
        }
        if let Ok(mut guard) = self.state.write() {
            guard
                .remembered
                .entry(session_id.to_string())
                .or_default()
                .insert(scope.to_string(), decision);
        }
    }

    pub fn clear_remembered(&self, session_id: &str, scope: Option<&str>) {
        if let Ok(mut guard) = self.state.write() {
            match scope {
                None => {
                    guard.remembered.remove(session_id);
                }
                Some(sc) => {
                    if let Some(cache) = guard.remembered.get_mut(session_id) {
                        cache.remove(sc);
                    }
                }
            }
        }
    }

    pub fn clear_session(&self, session_id: &str) {
        if let Ok(mut guard) = self.state.write() {
            guard.modes.remove(session_id);
            guard.remembered.remove(session_id);
        }
    }

    /// Peek at the decision [`Self::check`] would return for a non-forced
    /// `McpTool` request without building the request or dialog params:
    /// `Some(decision)` when cancellation, mode auto-approval, or a
    /// remembered allow/deny settles it, `None` when a dialog (or the
    /// no-requester `unsupported` outcome) is still required. `scope` is
    /// `(server, tool_part)` as passed to [`mcp_scope`], or `None` for an
    /// empty server (no effective scope, so nothing is remembered).
    /// Mode and remembered state are read under one lock, so the peek is
    /// a consistent snapshot; callers that get `None` must still run
    /// [`Self::check`], which re-evaluates everything before prompting.
    pub fn peek_mcp_decision(
        &self,
        session_id: &str,
        scope: Option<(&str, &str)>,
        cancel: &CancellationToken,
    ) -> Option<PermissionDecision> {
        if cancel.is_cancelled() {
            return Some(PermissionDecision {
                allowed: false,
                option_id: "cancelled".to_string(),
                remember: RememberState::None,
                cancelled: true,
                auto_approved: false,
                from_cache: false,
            });
        }
        let guard = self.state.read().ok();
        let mode = guard
            .as_ref()
            .and_then(|g| g.modes.get(session_id).copied())
            .unwrap_or(self.default_mode);
        // `McpTool` auto-approval: FullAuto only (see `is_auto_approved`),
        // and it precedes remembered decisions exactly as in `check`.
        if mode == AcpMode::FullAuto {
            return Some(PermissionDecision {
                allowed: true,
                option_id: "auto_approved".to_string(),
                remember: RememberState::None,
                cancelled: false,
                auto_approved: true,
                from_cache: false,
            });
        }
        let (server, tool_part) = scope?;
        let scope = mcp_scope(server, Some(tool_part));
        let cache = guard.as_ref()?.remembered.get(session_id)?;
        let remembered = cache.get(&scope).copied().or_else(|| {
            scope
                .rsplit_once('.')
                .and_then(|(server_scope, _tool)| cache.get(server_scope).copied())
        });
        match remembered {
            Some(RememberState::Allow) => Some(PermissionDecision {
                allowed: true,
                option_id: "allow_always".to_string(),
                remember: RememberState::Allow,
                cancelled: false,
                auto_approved: false,
                from_cache: true,
            }),
            Some(RememberState::Deny) => Some(PermissionDecision {
                allowed: false,
                option_id: "reject_always".to_string(),
                remember: RememberState::Deny,
                cancelled: false,
                auto_approved: false,
                from_cache: true,
            }),
            _ => None,
        }
    }

    /// Evaluate mode policy, remembered decisions, or prompt via `requester` raced cleanly
    /// against `cancel`.
    pub async fn check(
        &self,
        req: PermissionRequest,
        cancel: CancellationToken,
        requester: Option<&dyn PermissionRequester>,
    ) -> Result<PermissionDecision, MusedError> {
        if cancel.is_cancelled() {
            return Ok(PermissionDecision {
                allowed: false,
                option_id: "cancelled".to_string(),
                remember: RememberState::None,
                cancelled: true,
                auto_approved: false,
                from_cache: false,
            });
        }

        if !req.force_prompt && self.is_auto_approved(&req.session_id, req.action) {
            return Ok(PermissionDecision {
                allowed: true,
                option_id: "auto_approved".to_string(),
                remember: RememberState::None,
                cancelled: false,
                auto_approved: true,
                from_cache: false,
            });
        }

        let effective_scope: Option<String> = req
            .scope
            .clone()
            .or_else(|| req.action.default_scope().map(str::to_string));

        let cacheable = !req.force_prompt
            && req.action != PermissionAction::MuseEgress
            && effective_scope.as_deref().is_some_and(|s| !s.is_empty());

        if cacheable {
            if let Some(ref sc) = effective_scope {
                match self.get_remembered(&req.session_id, sc) {
                    Some(RememberState::Allow) => {
                        return Ok(PermissionDecision {
                            allowed: true,
                            option_id: "allow_always".to_string(),
                            remember: RememberState::Allow,
                            cancelled: false,
                            auto_approved: false,
                            from_cache: true,
                        });
                    }
                    Some(RememberState::Deny) => {
                        return Ok(PermissionDecision {
                            allowed: false,
                            option_id: "reject_always".to_string(),
                            remember: RememberState::Deny,
                            cancelled: false,
                            auto_approved: false,
                            from_cache: true,
                        });
                    }
                    _ => {}
                }
            }
        }

        let Some(requester) = requester else {
            return Ok(PermissionDecision {
                allowed: false,
                option_id: "unsupported".to_string(),
                remember: RememberState::None,
                cancelled: false,
                auto_approved: false,
                from_cache: false,
            });
        };

        let mut merged_content: Vec<ToolCallContent> = req
            .diff_content
            .into_iter()
            .map(ToolCallContent::Diff)
            .collect();
        merged_content.extend(req.content);

        let resolved_kind = req
            .kind
            .unwrap_or_else(|| req.action.default_tool_kind().to_string());

        let resolved_options = if let Some(opts) = req.options {
            opts
        } else if req.force_prompt {
            forced_permission_options()
        } else if req.action == PermissionAction::MuseEgress {
            egress_permission_options()
        } else {
            standard_permission_options()
        };

        let tool_call = ToolCallUpdate {
            tool_call_id: req
                .tool_call_id
                .unwrap_or_else(|| format!("perm-{}", &Uuid::new_v4().simple().to_string()[..12])),
            name: req.tool_name,
            kind: Some(resolved_kind),
            status: Some("pending".to_string()),
            title: Some(req.title),
            content: if merged_content.is_empty() {
                None
            } else {
                Some(merged_content)
            },
            locations: if req.locations.is_empty() {
                None
            } else {
                Some(req.locations)
            },
            raw_input: req.raw_input,
        };

        let params = RequestPermissionParams {
            session_id: req.session_id.clone(),
            tool_call,
            options: resolved_options.clone(),
        };

        // Race `session/request_permission` cleanly against cancellation with zero leaked tasks.
        let decision = tokio::select! {
            biased;
            _ = cancel.cancelled() => PermissionDecision {
                allowed: false,
                option_id: "cancelled".to_string(),
                remember: RememberState::None,
                cancelled: true,
                auto_approved: false,
                from_cache: false,
            },
            res = requester.request_permission(params) => match res {
                Ok(resp) => interpret_response(&resp, &resolved_options),
                Err(PermissionRequestError::Unsupported) => PermissionDecision {
                    allowed: false,
                    option_id: "unsupported".to_string(),
                    remember: RememberState::None,
                    cancelled: false,
                    auto_approved: false,
                    from_cache: false,
                },
                Err(PermissionRequestError::Failed(msg)) => {
                    return Err(MusedError::Gateway {
                        status: -1,
                        payload: Value::String(msg),
                    });
                }
            }
        };

        if cacheable
            && matches!(
                decision.remember,
                RememberState::Allow | RememberState::Deny
            )
        {
            if let Some(ref sc) = effective_scope {
                self.remember(&req.session_id, sc, decision.remember);
            }
        }

        Ok(decision)
    }
}
