//! ACP slash command registry, parser, and async command handlers for all 17 commands.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::{json, Value};
use similar::TextDiff;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use mused_core::config::{env_int, EnvMap};
use mused_core::context_files::{discover_context_files, resolve_append_prompt};
use mused_core::media::{download_dir_for, format_size, normalize_remote_path};
use mused_core::skills::{
    clear_local_skills_cache, discover_local_skills, discover_local_skills_cached_limited,
    discover_local_skills_cached_metadata_arc, discover_local_skills_metadata,
    load_local_skill_text, SkillInfo, DEFAULT_AUTO_SKILLS_MAX,
};
use mused_core::workspace::{
    get_auto_push_max_bytes, is_sensitive_root, is_syncable_project_dir, parse_unified_diff_paths,
    patch_touches_git, project_slug, scan_workspace_preview, validate_and_apply_patch,
    WorkspaceStateStore,
};

use crate::context::ContextCategoryBreakdown;
use crate::live_browser::{try_open_in_client_preview_panel, LiveBrowserServer};
use crate::mcp_bridge::SessionMcpBridge;
use crate::permissions::{
    touches_git_dir, workspace_scope, PermissionAction, PermissionGate, PermissionRequest,
    GIT_METADATA_WARNING,
};
use crate::protocol::{
    AvailableCommand, ContentToolCallContent, FileEditToolCallContent, SessionUpdate,
    TextContentBlock, ToolCallContent, ToolCallLocation, UnstructuredCommandInput,
};
use crate::streaming::{
    approval_id_of, approval_matches_session, map_egress_decision, pending_approval_id,
    pending_approval_items, AcpClientSink, MuseBackend,
};

pub const PUSH_PREVIEW_LIMIT: usize = 25;

pub const APPROVE_DECISIONS: &[&str] = &[
    "allow_once",
    "allow_session",
    "allow_always",
    "reject_once",
    "reject_always",
    "deny",
    "deny_always",
];

fn cmd_input(hint: &str) -> Option<UnstructuredCommandInput> {
    Some(UnstructuredCommandInput {
        hint: hint.to_string(),
    })
}

/// All 17 supported ACP slash commands.
pub fn available_slash_commands() -> Vec<AvailableCommand> {
    vec![
        AvailableCommand {
            name: "status".into(),
            description: "Show Muse authentication, VM health, session state, and usage summary"
                .into(),
            input: None,
        },
        AvailableCommand {
            name: "activity".into(),
            description:
                "Show live Muse VM activity: active turns, subagents, chats, scheduled jobs, and disk"
                    .into(),
            input: None,
        },
        AvailableCommand {
            name: "usage".into(),
            description:
                "Show live Muse plan, quota usage, reset countdown, and additional tokens".into(),
            input: None,
        },
        AvailableCommand {
            name: "context".into(),
            description: "Show session context window usage and per-category token breakdown"
                .into(),
            input: None,
        },
        AvailableCommand {
            name: "browser".into(),
            description:
                "Open Muse VM live browser preview, take control, give back control, or stop"
                    .into(),
            input: cmd_input("[open|takeover|release|stop] [task_id]"),
        },
        AvailableCommand {
            name: "wake".into(),
            description: "Wake a sleeping Muse cloud VM".into(),
            input: None,
        },
        AvailableCommand {
            name: "upload".into(),
            description: "Upload a local file to the Muse VM workspace".into(),
            input: cmd_input("<local_path> [remote_path]"),
        },
        AvailableCommand {
            name: "files".into(),
            description: "List files inside the Muse VM workspace".into(),
            input: cmd_input("[remote_path]"),
        },
        AvailableCommand {
            name: "download".into(),
            description: "Download a file from the Muse VM to local disk".into(),
            input: cmd_input("<remote_path> [local_path]"),
        },
        AvailableCommand {
            name: "tools".into(),
            description: "List attached local MCP servers and built-in workspace tools".into(),
            input: None,
        },
        AvailableCommand {
            name: "approve".into(),
            description:
                "List or decide pending Muse Sentinel egress approvals for this session".into(),
            input: cmd_input(
                "<approval_id> <allow_once|allow_session|allow_always|reject_once|reject_always>",
            ),
        },
        AvailableCommand {
            name: "sync-skills".into(),
            description:
                "Sync local SKILL.md skills to Muse VM workspace/custom-skills/ (files deleted locally are deleted there too)"
                    .into(),
            input: cmd_input("[skill_name ...]"),
        },
        AvailableCommand {
            name: "skill".into(),
            description: "Inject a local SKILL.md into the current or next prompt".into(),
            input: cmd_input("<skill_name> [message]"),
        },
        AvailableCommand {
            name: "skills".into(),
            description:
                "List discovered workspace & user SKILL.md skills and active AGENTS.md/CLAUDE.md context files"
                    .into(),
            input: None,
        },
        AvailableCommand {
            name: "push-cwd".into(),
            description: "Sync the session workspace directory to the Muse VM (permission-gated)"
                .into(),
            input: cmd_input("[--force]"),
        },
        AvailableCommand {
            name: "pull-patch".into(),
            description:
                "Download, validate (git apply --check), and apply a remote patch (permission-gated)"
                    .into(),
            input: cmd_input("<remote_patch_path>"),
        },
        AvailableCommand {
            name: "reload".into(),
            description:
                "Re-discover local MCP tools, skills, context files (AGENTS.md/CLAUDE.md), and APPEND instructions"
                    .into(),
            input: None,
        },
        AvailableCommand {
            name: "desktop-permissions".into(),
            description:
                "Check or request local OS desktop permissions (Accessibility, Screen Capture, Input, Audio)"
                    .into(),
            input: cmd_input("[--request [perm1,perm2]] [--open-settings [perm]] [--wait <secs>]"),
        },
    ]
}

/// Sort skills for display (workspace first, then lowercased name) with
/// each sort key computed once. The stable sort preserves the discovery
/// name order for case-only ties, matching the catalog order.
fn sort_skills_for_display(skills: &mut [SkillInfo]) {
    skills.sort_by_cached_key(|s| {
        (
            if s.scope == "workspace" { 0u8 } else { 1u8 },
            s.name.to_ascii_lowercase(),
        )
    });
}

pub fn build_available_commands_update() -> SessionUpdate {
    SessionUpdate::AvailableCommandsUpdate {
        available_commands: available_slash_commands(),
    }
}

/// Build `available_commands_update` including both standard slash commands and discovered local
/// skills advertised with a leading `$` prefix (e.g. `$delivery-squad`) so ACP clients such as
/// T3 Code populate their `$` skill autocomplete picker automatically.
pub fn build_available_commands_update_for_workspace(
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
) -> SessionUpdate {
    let mut commands = available_slash_commands();
    let max_skills = env_int("MUSED_AUTO_SKILLS_MAX", DEFAULT_AUTO_SKILLS_MAX as i64, env)
        .clamp(0, 200) as usize;
    if max_skills > 0 {
        // Same cached catalog as the preamble: display-ordered, and
        // descriptions are read only for the advertised prefix.
        let skills = discover_local_skills_cached_limited(cwd, env, max_skills);
        for skill in skills {
            let desc = skill
                .description
                .as_deref()
                .map(str::trim)
                .filter(|d| !d.is_empty())
                .map(|d| format!("[{}] {d}", skill.scope))
                .unwrap_or_else(|| format!("[{}] Local SKILL.md skill", skill.scope));
            commands.push(AvailableCommand {
                name: format!("${}", skill.name),
                description: desc,
                input: cmd_input("[instructions]"),
            });
        }
    }
    SessionUpdate::AvailableCommandsUpdate {
        available_commands: commands,
    }
}

/// Detect `$<skill_name>` mentions in a user prompt that match discovered local skills and return
/// bounded `[Skill: ...]` instruction blocks to prepend automatically (ignoring shell variables
/// like `$HOME`, `$PATH`, or `$1` that are not discovered skills).
pub fn expand_dollar_skill_mentions(
    text: &str,
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
) -> Option<String> {
    if !text.contains('$') {
        return None;
    }
    let skills = discover_local_skills_cached_metadata_arc(cwd, env);
    if skills.is_empty() {
        return None;
    }
    let bytes = text.as_bytes();
    let mut matched: Vec<&mused_core::skills::SkillInfo> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            let prev_ok = i == 0 || {
                let prev = bytes[i - 1];
                !(prev.is_ascii_alphanumeric() || prev == b'_' || prev == b'\\')
            };
            if prev_ok && i + 1 < bytes.len() {
                let start = i + 1;
                let mut end = start;
                while end < bytes.len() {
                    let b = bytes[end];
                    if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
                        end += 1;
                    } else {
                        break;
                    }
                }
                let token = text[start..end].trim_end_matches('.');
                if !token.is_empty() {
                    if let Some(sk) = skills.iter().find(|s| s.name == token).or_else(|| {
                        skills
                            .iter()
                            .filter(|s| s.name.eq_ignore_ascii_case(token))
                            .min_by(|a, b| a.name.cmp(&b.name))
                    }) {
                        if seen.insert(sk.name.to_ascii_lowercase()) {
                            matched.push(sk);
                            if matched.len() >= 5 {
                                break;
                            }
                        }
                    }
                }
                i = end;
                continue;
            }
        }
        i += 1;
    }
    if matched.is_empty() {
        return None;
    }
    let mut blocks = Vec::new();
    for sk in matched {
        if let Ok(raw) = std::fs::read_to_string(&sk.path) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let clipped: String = if trimmed.len() > 64 * 1024 {
                    format!(
                        "{}...\n[truncated]",
                        trimmed.chars().take(64 * 1024).collect::<String>()
                    )
                } else {
                    trimmed.to_string()
                };
                blocks.push(format!("[Skill: {} ({})]\n{clipped}", sk.name, sk.scope));
            }
        }
    }
    if blocks.is_empty() {
        None
    } else {
        Some(blocks.join("\n\n"))
    }
}

/// Parse `/<command> [args]` from a prompt string, or return `None` if not a known command.
pub fn parse_slash_command(text: &str) -> Option<(String, String)> {
    let stripped = text.trim();
    if !stripped.starts_with('/') {
        return None;
    }
    let (first_line, rest_lines) = match stripped.split_once('\n') {
        Some((f, r)) => (f, r),
        None => (stripped, ""),
    };
    let after_slash = first_line[1..].trim();
    if after_slash.is_empty() {
        return None;
    }
    let (cmd_raw, first_args) = match after_slash.split_once(char::is_whitespace) {
        Some((c, a)) => (c, a.trim()),
        None => (after_slash, ""),
    };
    let cmd = cmd_raw.trim().to_ascii_lowercase();
    let known = available_slash_commands().iter().any(|c| c.name == cmd);
    if !known {
        return None;
    }
    let args = if rest_lines.is_empty() {
        first_args.to_string()
    } else if first_args.is_empty() {
        rest_lines.trim().to_string()
    } else {
        format!("{first_args}\n{rest_lines}").trim().to_string()
    };
    Some((cmd, args))
}

/// Split command arguments honoring single and double quotes.
pub fn split_args(raw: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for ch in raw.chars() {
        if escaped {
            cur.push(ch);
            escaped = false;
            continue;
        }
        if ch == '\\' && quote != Some('\'') {
            escaped = true;
            continue;
        }
        if let Some(q) = quote {
            if ch == q {
                quote = None;
            } else {
                cur.push(ch);
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            quote = Some(ch);
            continue;
        }
        if ch.is_whitespace() {
            if !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
            }
        } else {
            cur.push(ch);
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

/// Return the first `limit` sorted relative paths plus an `... and N more` line.
pub fn format_sync_preview(rel_paths: &[String], limit: usize) -> Vec<String> {
    let mut ordered = rel_paths.to_vec();
    ordered.sort();
    let take = ordered.len().min(limit);
    let mut shown = ordered[..take].to_vec();
    if ordered.len() > take {
        shown.push(format!("... and {} more", ordered.len() - take));
    }
    shown
}

pub fn patch_touches_git_dir(cwd: &Path, files: &[String]) -> bool {
    if patch_touches_git(files) {
        return true;
    }
    let root = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
    for rel in files {
        if touches_git_dir(Path::new(rel), None) {
            return true;
        }
        let target = root.join(rel);
        if touches_git_dir(&target, Some(&root)) {
            return true;
        }
    }
    false
}

/// Build diff preview items and locations for a patch against `cwd`.
pub fn build_patch_diff_contents(
    cwd: &Path,
    patch_text: &str,
    files: &[String],
) -> (Vec<FileEditToolCallContent>, Vec<ToolCallLocation>) {
    let root = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
    let mut diffs = Vec::new();
    let mut locations = Vec::new();

    for rel in files {
        let target = root.join(rel);
        let old_text = if target.is_file() {
            std::fs::read(&target)
                .ok()
                .map(|b| String::from_utf8_lossy(&b).into_owned())
        } else {
            None
        };
        let unified = TextDiff::from_lines(old_text.as_deref().unwrap_or(""), patch_text)
            .unified_diff()
            .header(&format!("a/{rel}"), &format!("b/{rel}"))
            .to_string();
        diffs.push(FileEditToolCallContent::new(
            target.display().to_string(),
            old_text,
            patch_text.to_string(),
            Some(unified),
        ));
        locations.push(ToolCallLocation {
            path: target.display().to_string(),
            line: Some(1),
        });
    }
    (diffs, locations)
}

/// Validate a patch via `mused_core::workspace::validate_and_apply_patch`, emit full
/// `ToolCallStart -> PermissionGate -> ToolCallProgress` lifecycle, honor `.git/**`
/// override, and apply if approved.
#[allow(clippy::too_many_arguments)]
pub async fn apply_validated_patch_with_permission(
    sink: Arc<dyn AcpClientSink>,
    permissions: Arc<PermissionGate>,
    session_id: &str,
    cwd: &Path,
    patch_text: &str,
    label: &str,
    local_patch_path: Option<&Path>,
    cancel: CancellationToken,
) -> (bool, String) {
    let cwd_owned = cwd.to_path_buf();
    let patch_owned = patch_text.to_string();
    let check = tokio::task::spawn_blocking(move || {
        validate_and_apply_patch(&cwd_owned, &patch_owned, false)
    })
    .await;

    let report = match check {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => {
            return (
                false,
                format!("Patch `{label}` failed `git apply --check`: {e}"),
            );
        }
        Err(e) => {
            return (false, format!("Patch `{label}` validation panicked: {e}"));
        }
    };

    if !report.ok {
        let err = report
            .error
            .unwrap_or_else(|| "patch validation failed".to_string());
        let suffix = local_patch_path
            .map(|p| format!(" (saved at {})", p.display()))
            .unwrap_or_default();
        return (
            false,
            format!("Patch `{label}` failed `git apply --check`: {err}{suffix}"),
        );
    }

    let files = if report.files.is_empty() {
        parse_unified_diff_paths(patch_text)
    } else {
        report.files
    };
    let (diffs, locations) = build_patch_diff_contents(cwd, patch_text, &files);
    let git_meta = report.touches_git || patch_touches_git_dir(cwd, &files);

    let plural = if files.len() == 1 { "" } else { "s" };
    let mut title = format!("Apply patch {label} ({} file{plural})", files.len());
    if git_meta {
        title = format!("WARNING (.git metadata): {title}");
    }
    let mut patch_raw_input = json!({ "patch": label, "files": files });
    if git_meta {
        patch_raw_input["warning"] = Value::String(GIT_METADATA_WARNING.to_string());
    }
    let patch_raw_input = Arc::new(patch_raw_input);

    let tc_id = format!("patch-{}", &Uuid::new_v4().simple().to_string()[..10]);

    // 1. ToolCallStart
    sink.session_update(
        session_id,
        SessionUpdate::ToolCallStart {
            tool_call_id: tc_id.clone(),
            name: Some("workspace.apply_patch".to_string()),
            title: title.clone(),
            kind: "edit".to_string(),
            status: "pending".to_string(),
            content: if diffs.is_empty() {
                None
            } else {
                Some(diffs.iter().cloned().map(ToolCallContent::Diff).collect())
            },
            locations: if locations.is_empty() {
                None
            } else {
                Some(locations.clone())
            },
            raw_input: Some(Arc::clone(&patch_raw_input)),
        },
    )
    .await;

    // 2. PermissionGate check
    let mut req = PermissionRequest::new(session_id, PermissionAction::PatchApply, title);
    req.tool_name = Some("workspace.apply_patch".to_string());
    req.kind = Some("edit".to_string());
    req.tool_call_id = Some(tc_id.clone());
    req.diff_content = diffs.clone();
    if git_meta {
        req.content = vec![ToolCallContent::Content(ContentToolCallContent::text(
            GIT_METADATA_WARNING,
        ))];
    }
    req.locations = locations.clone();
    req.raw_input = Some(patch_raw_input);
    req.force_prompt = git_meta;

    let requester = sink.permission_requester();
    let decision = match permissions.check(req, cancel, requester.as_deref()).await {
        Ok(d) => d,
        Err(e) => {
            let msg = format!("Permission check failed for patch `{label}`: {e}");
            sink.session_update(
                session_id,
                SessionUpdate::ToolCallProgress {
                    tool_call_id: tc_id,
                    name: Some("workspace.apply_patch".to_string()),
                    status: "failed".to_string(),
                    content: Some(vec![ToolCallContent::Content(
                        ContentToolCallContent::text(&msg),
                    )]),
                    locations: if locations.is_empty() {
                        None
                    } else {
                        Some(locations)
                    },
                    raw_output: Some(json!({ "applied": false, "error": e.to_string() })),
                },
            )
            .await;
            return (false, msg);
        }
    };

    if !decision.allowed {
        let reason = if decision.cancelled {
            "cancelled"
        } else {
            "declined"
        };
        let saved_note = local_patch_path
            .map(|p| format!(" Patch remains on disk at `{}`.", p.display()))
            .unwrap_or_default();
        let msg = format!("Patch `{label}` was {reason} and not applied.{saved_note}");
        sink.session_update(
            session_id,
            SessionUpdate::ToolCallProgress {
                tool_call_id: tc_id,
                name: Some("workspace.apply_patch".to_string()),
                status: "failed".to_string(),
                content: Some(vec![ToolCallContent::Content(
                    ContentToolCallContent::text(&msg),
                )]),
                locations: if locations.is_empty() {
                    None
                } else {
                    Some(locations)
                },
                raw_output: Some(json!({ "applied": false, "reason": reason, "files": files })),
            },
        )
        .await;
        return (false, msg);
    }

    // 3. ToolCallProgress (in_progress)
    sink.session_update(
        session_id,
        SessionUpdate::ToolCallProgress {
            tool_call_id: tc_id.clone(),
            name: Some("workspace.apply_patch".to_string()),
            status: "in_progress".to_string(),
            content: None,
            locations: if locations.is_empty() {
                None
            } else {
                Some(locations.clone())
            },
            raw_output: None,
        },
    )
    .await;

    let cwd_owned = cwd.to_path_buf();
    let patch_owned = patch_text.to_string();
    let applied = tokio::task::spawn_blocking(move || {
        validate_and_apply_patch(&cwd_owned, &patch_owned, true)
    })
    .await;

    let apply_ok = match applied {
        Ok(Ok(r)) if r.ok && r.applied => Ok(()),
        Ok(Ok(r)) => Err(r.error.unwrap_or_else(|| "git apply failed".to_string())),
        Ok(Err(e)) => Err(e.to_string()),
        Err(e) => Err(format!("patch apply panicked: {e}")),
    };

    if let Err(err) = apply_ok {
        let msg = format!("Failed to apply patch `{label}`: {err}");
        sink.session_update(
            session_id,
            SessionUpdate::ToolCallProgress {
                tool_call_id: tc_id,
                name: Some("workspace.apply_patch".to_string()),
                status: "failed".to_string(),
                content: Some(vec![ToolCallContent::Content(
                    ContentToolCallContent::text(&msg),
                )]),
                locations: if locations.is_empty() {
                    None
                } else {
                    Some(locations)
                },
                raw_output: Some(json!({ "applied": false, "error": err, "files": files })),
            },
        )
        .await;
        return (false, msg);
    }

    // 4. ToolCallProgress (completed)
    sink.session_update(
        session_id,
        SessionUpdate::ToolCallProgress {
            tool_call_id: tc_id,
            name: Some("workspace.apply_patch".to_string()),
            status: "completed".to_string(),
            content: if diffs.is_empty() {
                None
            } else {
                Some(diffs.into_iter().map(ToolCallContent::Diff).collect())
            },
            locations: if locations.is_empty() {
                None
            } else {
                Some(locations)
            },
            raw_output: Some(json!({ "applied": true, "files": files })),
        },
    )
    .await;

    let file_list = if files.is_empty() {
        label.to_string()
    } else {
        files.join(", ")
    };
    (
        true,
        format!("Applied patch `{label}` cleanly ({file_list})."),
    )
}

/// Session context needed by [`handle_slash_command`].
pub struct SlashContext<'a> {
    pub session_id: &'a str,
    pub muse_session_id: &'a str,
    pub cwd: Option<&'a Path>,
    pub mcp_bridge: Option<Arc<SessionMcpBridge>>,
    pub backend: Arc<dyn MuseBackend>,
    pub sink: Arc<dyn AcpClientSink>,
    pub permissions: Arc<PermissionGate>,
    pub workspace_store: &'a WorkspaceStateStore,
    pub cancel: CancellationToken,
    pub context_snapshot: Option<ContextCategoryBreakdown>,
    pub live_browser: Option<Arc<LiveBrowserServer>>,
    pub last_browser_task_id: Option<String>,
    pub append_prompt: Option<&'a str>,
    pub active_subagents: std::collections::BTreeMap<String, String>,
}

/// Outcome of executing a slash command.
#[derive(Debug, Clone)]
pub enum SlashOutcome {
    /// Command fully handled and emitted its own response.
    Handled {
        /// Optional pending skill `(name, text)` to attach to the next prompt.
        pending_skill: Option<(String, String)>,
    },
    /// `/reload` completed; changed preamble blocks will be injected on the next turn.
    Reloaded,
    /// Command rewrote the user prompt (e.g. `/skill <name> <message>`).
    RewrittenPrompt(String),
}

async fn emit_text(sink: &Arc<dyn AcpClientSink>, session_id: &str, text: impl Into<String>) {
    let s = text.into();
    if !s.is_empty() {
        sink.session_update(
            session_id,
            SessionUpdate::AgentMessageChunk {
                content: TextContentBlock::new(s),
            },
        )
        .await;
    }
}

fn format_json_scalar(val: &Value) -> String {
    match val {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn format_usage_summary(usage: &mused_core::usage::UsageInfo) -> String {
    let plan = usage.plan_name.as_deref().unwrap_or("Muse");
    let pct = usage
        .usage
        .percent_used
        .as_ref()
        .and_then(|v| v.as_f64())
        .map(|p| format!("{p:.0}%"))
        .unwrap_or_else(|| "unknown".to_string());
    let reset = usage
        .usage
        .resets_in
        .as_deref()
        .map(|r| format!(", resets in {r}"))
        .unwrap_or_default();
    format!("{plan} ({pct} used{reset})")
}

/// Execute any of the 18 ACP slash commands.
pub async fn handle_slash_command(
    ctx: SlashContext<'_>,
    command: &str,
    args: &str,
) -> SlashOutcome {
    let tokens = split_args(args);
    let sid = ctx.session_id;

    match command {
        "context" => {
            let snapshot = ctx.context_snapshot.unwrap_or_default();
            let mut out = snapshot.format_detailed_markdown();
            let ctx_files = mused_core::discover_context_files(ctx.cwd, ctx.backend.env());
            if !ctx_files.is_empty() {
                out.push_str("\n\n**Active context files (`AGENTS.md` / `CLAUDE.md`):**\n");
                for f in &ctx_files {
                    out.push_str(&format!(
                        "- `{}` ({}, {} bytes)\n",
                        f.path.display(),
                        f.scope,
                        f.content.len()
                    ));
                }
            }
            emit_text(&ctx.sink, sid, out).await;
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "browser" => {
            let (action, explicit_tid, extra_arg) = match tokens.as_slice() {
                [] => ("open", None, None),
                [first]
                    if matches!(
                        first.to_ascii_lowercase().as_str(),
                        "open" | "status" | "takeover" | "release" | "give-back" | "stop" | "close"
                    ) =>
                {
                    (first.as_str(), None, None)
                }
                [first] => ("open", Some(first.as_str()), None),
                [first, second]
                    if matches!(
                        first.to_ascii_lowercase().as_str(),
                        "open" | "status" | "takeover" | "release" | "give-back" | "stop" | "close"
                    ) =>
                {
                    (first.as_str(), Some(second.as_str()), None)
                }
                [first, second, third, ..] => {
                    (first.as_str(), Some(second.as_str()), Some(third.as_str()))
                }
                [first, second] => ("open", Some(first.as_str()), Some(second.as_str())),
            };
            let task_id = explicit_tid
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| ctx.last_browser_task_id.clone());

            let Some(task_id) = task_id else {
                emit_text(
                    &ctx.sink,
                    sid,
                    "No browser task is active in this session yet. Usage: `/browser [open|takeover|release|stop] <task_id>`.",
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            };

            let mut params = HashMap::new();
            params.insert("task_id".to_string(), task_id.clone());
            let low_action = action.to_ascii_lowercase();

            match low_action.as_str() {
                "takeover" => {
                    let _ = ctx
                        .backend
                        .call_json(
                            "browser_task.present",
                            Some(&params),
                            Some(&json!({})),
                            None,
                            None,
                        )
                        .await;
                    match ctx
                        .backend
                        .call_json(
                            "browser_task.takeover",
                            Some(&params),
                            Some(&json!({})),
                            None,
                            None,
                        )
                        .await
                    {
                        Ok(res) => {
                            let tid_str = res
                                .get("lease")
                                .and_then(|l| l.get("takeover_id"))
                                .or_else(|| res.get("takeover_id"))
                                .and_then(|v| v.as_str())
                                .unwrap_or("");
                            let live_url =
                                ctx.live_browser.as_ref().map(|lb| lb.viewer_url(&task_id));
                            let url_line = live_url
                                .as_deref()
                                .map(|u| format!("\n- **Live Control URL:** {u}"))
                                .unwrap_or_default();
                            if let (Some(ref url), Some(ref bridge)) = (&live_url, &ctx.mcp_bridge)
                            {
                                let _ = try_open_in_client_preview_panel(
                                    bridge,
                                    url,
                                    ctx.cancel.clone(),
                                )
                                .await;
                            }
                            let id_line = if tid_str.is_empty() {
                                String::new()
                            } else {
                                format!("\n- **Takeover ID:** `{tid_str}`")
                            };
                            emit_text(
                                &ctx.sink,
                                sid,
                                format!(
                                    "You now have control of Muse VM browser `{task_id}`.{id_line}{url_line}\n\nUse `/browser release` or click **Give Back Control** in the live viewer when done."
                                ),
                            )
                            .await;
                        }
                        Err(e) => {
                            emit_text(
                                &ctx.sink,
                                sid,
                                format!("Failed to take control of browser task `{task_id}`: {e}"),
                            )
                            .await;
                        }
                    }
                }
                "release" | "give-back" => {
                    let mut takeover_id = extra_arg.map(str::to_string);
                    if takeover_id.is_none() {
                        if let Ok(state) = ctx
                            .backend
                            .call_json("browser_task.get", Some(&params), None, None, None)
                            .await
                        {
                            takeover_id = state
                                .get("lease")
                                .and_then(|l| l.get("takeover_id"))
                                .and_then(|v| v.as_str())
                                .map(str::to_string);
                        }
                    }
                    let body = match takeover_id.as_deref().filter(|s| !s.is_empty()) {
                        Some(tid) => json!({ "takeover_id": tid }),
                        None => json!({}),
                    };
                    match ctx
                        .backend
                        .call_json(
                            "browser_task.release",
                            Some(&params),
                            Some(&body),
                            None,
                            None,
                        )
                        .await
                    {
                        Ok(_) => {
                            emit_text(
                                &ctx.sink,
                                sid,
                                format!("Handed browser control back to Muse for `{task_id}`."),
                            )
                            .await;
                        }
                        Err(e) => {
                            emit_text(
                                &ctx.sink,
                                sid,
                                format!("Failed to release browser control for `{task_id}`: {e}"),
                            )
                            .await;
                        }
                    }
                }
                "stop" | "close" => {
                    let route = if low_action == "close" {
                        "browser_task.close"
                    } else {
                        "browser_task.stop"
                    };
                    match ctx
                        .backend
                        .call_json(route, Some(&params), Some(&json!({})), None, None)
                        .await
                    {
                        Ok(_) => {
                            emit_text(&ctx.sink, sid, format!("Browser task `{task_id}` stopped."))
                                .await;
                        }
                        Err(e) => {
                            emit_text(
                                &ctx.sink,
                                sid,
                                format!("Failed to stop browser task `{task_id}`: {e}"),
                            )
                            .await;
                        }
                    }
                }
                _ => {
                    let info = ctx
                        .backend
                        .call_json("browser_task.get", Some(&params), None, None, None)
                        .await
                        .ok();
                    let status = info
                        .as_ref()
                        .and_then(|v| v.get("status").or_else(|| v.get("display_state")))
                        .and_then(|v| v.as_str())
                        .unwrap_or("active");
                    let owner = info
                        .as_ref()
                        .and_then(|v| v.get("lease"))
                        .and_then(|l| l.get("control_owner"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("agent");
                    let active_url = info
                        .as_ref()
                        .and_then(|v| {
                            v.get("active_tab")
                                .and_then(|t| t.get("url"))
                                .or_else(|| v.get("current_site").and_then(|s| s.get("url")))
                        })
                        .and_then(|v| v.as_str());

                    let mut lines = vec![
                        format!("- **Browser Task:** `{task_id}`"),
                        format!("- **Status:** {status} (control: `{owner}`)"),
                    ];
                    if let Some(u) = active_url.filter(|s| !s.is_empty()) {
                        lines.push(format!("- **Page:** {u}"));
                    }
                    if let Some(ref lb) = ctx.live_browser {
                        let viewer_url = lb.session_live_url(sid);
                        let opened = if let Some(ref bridge) = ctx.mcp_bridge {
                            try_open_in_client_preview_panel(
                                bridge,
                                &viewer_url,
                                ctx.cancel.clone(),
                            )
                            .await
                        } else {
                            false
                        };
                        if opened {
                            lines.push(format!(
                                "- **Live Preview:** Opened in side panel ({viewer_url})"
                            ));
                        } else {
                            lines.push(format!("- **Live Preview:** {viewer_url}"));
                        }
                    }
                    lines.push(
                        "- **Controls:** `/browser takeover` · `/browser release` · `/browser stop`"
                            .to_string(),
                    );
                    emit_text(&ctx.sink, sid, lines.join("\n")).await;
                }
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "usage" => {
            // Overlap the cloud-disk health probe with the usage fetch
            // only when the probe cannot wake a sleeping VM. Otherwise
            // keep the old order exactly: health runs only after usage
            // succeeds, so a failed usage lookup wakes nothing.
            let (usage_res, health_res) = if ctx.backend.health_probe_wont_wake() {
                let (usage_res, health_res) = tokio::join!(
                    ctx.backend.fetch_usage(),
                    ctx.backend.call_json("vm.health", None, None, None, None),
                );
                (usage_res, Some(health_res))
            } else {
                (ctx.backend.fetch_usage().await, None)
            };
            match usage_res {
                Ok(u) => {
                    let plan = u.plan_name.as_deref().unwrap_or("Muse");
                    let pct = u
                        .usage
                        .percent_used
                        .as_ref()
                        .map(|v| format!("{}%", format_json_scalar(v)))
                        .unwrap_or_else(|| "unknown".to_string());
                    let resets = u.usage.resets_in.as_deref().unwrap_or("unknown");
                    let mut lines = vec![
                        format!("- **Plan:** {plan}"),
                        format!("- **Used:** {pct}"),
                        format!("- **Resets:** {resets}"),
                    ];
                    if let Some(ref bal) = u.topup.value_label {
                        let rendered = format_json_scalar(bal);
                        if !rendered.is_empty() {
                            lines.push(format!("- **Top-up:** {rendered}"));
                        }
                    }
                    let health_res = match health_res {
                        Some(res) => Some(res),
                        None => Some(
                            ctx.backend
                                .call_json("vm.health", None, None, None, None)
                                .await,
                        ),
                    };
                    if let Some(Ok(health)) = health_res {
                        if let Some(disk) = mused_core::extract_disk_info(&health) {
                            lines.push(format!("- **Cloud disk:** {}", disk.format_summary()));
                        }
                    }
                    emit_text(&ctx.sink, sid, lines.join("\n")).await;
                }
                Err(e) => emit_text(&ctx.sink, sid, format!("Usage unavailable: {e}")).await,
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "activity" => {
            let (health_res, sessions_res, subagents_res, tasks_res) = tokio::join!(
                ctx.backend.call_json("vm.health", None, None, None, None),
                ctx.backend
                    .call_json("sessions.list", None, None, None, None),
                ctx.backend
                    .call_json("subagents.status", None, None, None, None),
                ctx.backend.call_json("tasks.list", None, None, None, None),
            );
            match health_res {
                Ok(health) => {
                    let vm_id = ctx.backend.vm_id().await;
                    let snap = mused_core::build_activity_snapshot(
                        vm_id,
                        &health,
                        sessions_res.ok().as_ref(),
                        subagents_res.ok().as_ref(),
                        tasks_res.ok().as_ref(),
                        8,
                        chrono::Utc::now(),
                    );
                    let mut lines = vec![
                        format!("- **VM status:** {}", snap.vm_status),
                        format!("- **Activity:** {}", snap.summary.format_short_summary()),
                    ];
                    let mut budget = Vec::new();
                    if let Some(ref c) = snap.summary.cron_runs {
                        budget.push(format!("cron {}/{}", c.in_flight, c.limit));
                    }
                    if let Some(ref h) = snap.summary.hook_polls {
                        budget.push(format!("hooks {}/{}", h.in_flight, h.limit));
                    }
                    if let Some(ref m) = snap.summary.maintenance_runs {
                        budget.push(format!("maintenance {}/{}", m.in_flight, m.limit));
                    }
                    if !budget.is_empty() {
                        lines.push(format!("- **Background:** {}", budget.join(" · ")));
                    }
                    if let Some(ref disk) = snap.disk {
                        lines.push(format!("- **Cloud disk:** {}", disk.format_summary()));
                    }
                    if !snap.active_threads.is_empty() {
                        lines.push(format!(
                            "\n**Active chats ({}):**",
                            snap.active_threads.len()
                        ));
                        for t in &snap.active_threads {
                            lines.push(format!(
                                "- `[{}]` {} (`{}`)",
                                t.status, t.title, t.session_id
                            ));
                        }
                    }
                    if !snap.subagents.is_empty() {
                        lines.push(format!("\n**Subagents ({}):**", snap.subagents.len()));
                        for s in &snap.subagents {
                            match &s.detail {
                                Some(d) => {
                                    lines.push(format!("- `[{}]` {} — {}", s.status, s.name, d))
                                }
                                None => lines.push(format!("- `[{}]` {}", s.status, s.name)),
                            }
                        }
                    }
                    if !snap.recent_threads.is_empty() {
                        lines.push(format!(
                            "\n**Recent chats ({}):**",
                            snap.recent_threads.len()
                        ));
                        for t in &snap.recent_threads {
                            lines.push(format!(
                                "- `[{}]` {} (`{}`)",
                                t.status, t.title, t.session_id
                            ));
                        }
                    }
                    if !snap.scheduled_jobs.is_empty() {
                        lines.push(format!(
                            "\n**Scheduled jobs ({}):**",
                            snap.scheduled_jobs.len()
                        ));
                        for j in &snap.scheduled_jobs {
                            let st = if j.enabled { "enabled" } else { "paused" };
                            let next = j
                                .next_run_in
                                .as_deref()
                                .map(|n| format!(" — next in {n}"))
                                .unwrap_or_default();
                            lines.push(format!(
                                "- `[{}]` {} (`{}`){}",
                                st, j.name, j.schedule, next
                            ));
                        }
                    }
                    emit_text(&ctx.sink, sid, lines.join("\n")).await;
                }
                Err(e) => emit_text(&ctx.sink, sid, format!("Activity unavailable: {e}")).await,
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "status" => {
            let mut lines = vec![
                format!("- **Session:** `{sid}`"),
                format!("- **Muse thread:** `{}`", ctx.muse_session_id),
            ];
            if let Some(cwd) = ctx.cwd {
                lines.push(format!("- **Workspace:** `{}`", cwd.display()));
            }
            lines.push(format!(
                "- **Mode:** `{}`",
                ctx.permissions.get_mode(sid).as_str()
            ));

            let (health_res, usage_res) = tokio::join!(
                ctx.backend.call_json("vm.health", None, None, None, None),
                ctx.backend.fetch_usage(),
            );
            match health_res {
                Ok(health) => {
                    let vm_id = ctx
                        .backend
                        .vm_id()
                        .await
                        .unwrap_or_else(|| "unknown".to_string());
                    let st = health
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or("online");
                    lines.push(format!("- **VM ID:** `{vm_id}`"));
                    lines.push(format!("- **VM status:** {st}"));
                    if let Some(disk) = mused_core::extract_disk_info(&health) {
                        lines.push(format!("- **Cloud disk:** {}", disk.format_summary()));
                    }
                    if let Some(activity) = mused_core::extract_vm_activity(&health) {
                        lines.push(format!(
                            "- **Activity:** {}",
                            activity.format_short_summary()
                        ));
                    }
                }
                Err(e) => lines.push(format!("- **VM status:** unavailable ({e})")),
            }

            match usage_res {
                Ok(u) => lines.push(format!("- **Usage:** {}", format_usage_summary(&u))),
                Err(e) => lines.push(format!("- **Usage:** unavailable ({e})")),
            }
            if let Some(ref snap) = ctx.context_snapshot {
                lines.push(format!("- **Context:** {}", snap.format_short_summary()));
            }
            if !ctx.active_subagents.is_empty() {
                let list: Vec<String> = ctx
                    .active_subagents
                    .iter()
                    .map(|(id, title)| format!("`{id}` ({title})"))
                    .collect();
                lines.push(format!(
                    "- **Background subagents ({}):** {}",
                    list.len(),
                    list.join(", ")
                ));
            }
            emit_text(&ctx.sink, sid, lines.join("\n")).await;
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "wake" => {
            match ctx.backend.wake_vm().await {
                Ok(res) => {
                    let st = res
                        .get("status")
                        .and_then(|v| v.as_str())
                        .unwrap_or("ready");
                    emit_text(&ctx.sink, sid, format!("Muse VM wake status: {st}")).await;
                }
                Err(e) => emit_text(&ctx.sink, sid, format!("Wake failed: {e}")).await,
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "tools" => {
            if let Some(ref bridge) = ctx.mcp_bridge {
                emit_text(&ctx.sink, sid, bridge.format_status_markdown().await).await;
            } else {
                emit_text(
                    &ctx.sink,
                    sid,
                    "No local MCP servers or workspace tools are attached.",
                )
                .await;
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "files" => {
            let remote_path = tokens.first().map(String::as_str).unwrap_or("workspace");
            match ctx
                .backend
                .call_json(
                    "fs.list",
                    None,
                    Some(&json!({ "path": remote_path })),
                    None,
                    None,
                )
                .await
            {
                Ok(raw) => {
                    let items = raw
                        .as_array()
                        .or_else(|| raw.get("entries").and_then(|v| v.as_array()))
                        .or_else(|| raw.get("files").and_then(|v| v.as_array()))
                        .cloned()
                        .unwrap_or_default();
                    if items.is_empty() {
                        emit_text(&ctx.sink, sid, format!("(empty directory: {remote_path})"))
                            .await;
                    } else {
                        let rendered: Vec<String> = items
                            .iter()
                            .map(|item| {
                                let name = item
                                    .get("name")
                                    .or_else(|| item.get("path"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("?");
                                let is_dir = item
                                    .get("is_dir")
                                    .and_then(|v| v.as_bool())
                                    .unwrap_or(false)
                                    || item.get("type").and_then(|v| v.as_str()) == Some("dir");
                                if is_dir {
                                    format!("{name}/")
                                } else {
                                    name.to_string()
                                }
                            })
                            .collect();
                        emit_text(&ctx.sink, sid, rendered.join("\n")).await;
                    }
                }
                Err(e) => {
                    emit_text(&ctx.sink, sid, format!("Failed to list remote files: {e}")).await
                }
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "upload" => {
            if tokens.is_empty() {
                emit_text(
                    &ctx.sink,
                    sid,
                    "Usage: `/upload <local_path> [remote_path]`",
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }
            let mut local = PathBuf::from(&tokens[0]);
            if !local.is_absolute() {
                if let Some(cwd) = ctx.cwd {
                    local = cwd.join(local);
                }
            }
            let remote = tokens.get(1).map(String::as_str);
            match ctx.backend.upload_file(&local, remote).await {
                Ok(info) => {
                    let lp = info
                        .get("local_path")
                        .and_then(|v| v.as_str())
                        .unwrap_or(&tokens[0]);
                    let rp = info
                        .get("remote_path")
                        .and_then(|v| v.as_str())
                        .unwrap_or("workspace/uploads");
                    let sz = info
                        .get("size_bytes")
                        .and_then(|v| v.as_u64())
                        .map(format_size)
                        .unwrap_or_else(|| "0 B".to_string());
                    emit_text(&ctx.sink, sid, format!("Uploaded `{lp}` -> `{rp}` ({sz}).")).await;
                }
                Err(e) => emit_text(&ctx.sink, sid, format!("Upload failed: {e}")).await,
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "download" => {
            if tokens.is_empty() {
                emit_text(
                    &ctx.sink,
                    sid,
                    "Usage: `/download <remote_path> [local_path]`",
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }
            let norm_remote = match normalize_remote_path(&tokens[0]) {
                Ok(p) => p,
                Err(_) => {
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!("Invalid remote path: `{}`", tokens[0]),
                    )
                    .await;
                    return SlashOutcome::Handled {
                        pending_skill: None,
                    };
                }
            };
            let dest = if let Some(raw_dest) = tokens.get(1) {
                let p = PathBuf::from(raw_dest);
                if p.is_absolute() {
                    p
                } else if let Some(cwd) = ctx.cwd {
                    cwd.join(p)
                } else {
                    p
                }
            } else {
                let dl_dir = download_dir_for(
                    Some(&ctx.backend.paths().download_dir),
                    Some(ctx.muse_session_id),
                    ctx.backend.env(),
                );
                let _ = std::fs::create_dir_all(&dl_dir);
                let fname = norm_remote.rsplit('/').next().unwrap_or("download.bin");
                dl_dir.join(fname)
            };
            match ctx.backend.download_raw(&norm_remote, &dest, None).await {
                Ok(written) => {
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!(
                            "Downloaded `{norm_remote}` -> `{}` ({}).",
                            dest.display(),
                            format_size(written)
                        ),
                    )
                    .await;
                }
                Err(e) => emit_text(&ctx.sink, sid, format!("Download failed: {e}")).await,
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "approve" => {
            if tokens.is_empty() {
                match ctx
                    .backend
                    .call_json("egress.approvals", None, None, None, None)
                    .await
                {
                    Ok(raw) => {
                        let matched: Vec<&Value> = pending_approval_items(&raw)
                            .iter()
                            .filter(|item| {
                                pending_approval_id(item).is_some()
                                    && approval_matches_session(item, ctx.muse_session_id, None)
                            })
                            .collect();
                        if matched.is_empty() {
                            emit_text(
                                &ctx.sink,
                                sid,
                                "No pending Sentinel egress approvals for this session.",
                            )
                            .await;
                        } else {
                            let mut lines =
                                vec!["Pending Sentinel egress approvals for this session:".into()];
                            for item in &matched {
                                let aid = approval_id_of(item);
                                let target = item
                                    .get("url")
                                    .or_else(|| item.get("domain"))
                                    .or_else(|| item.get("host"))
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("(unknown)");
                                lines.push(format!("- `{aid}`: {target}"));
                            }
                            lines.push(
                                "Run `/approve <approval_id> allow_once|allow_session|allow_always|reject_once|reject_always`.".into(),
                            );
                            emit_text(&ctx.sink, sid, lines.join("\n")).await;
                        }
                    }
                    Err(e) => {
                        emit_text(
                            &ctx.sink,
                            sid,
                            format!("Failed to fetch pending approvals: {e}"),
                        )
                        .await;
                    }
                }
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }

            let approval_id = &tokens[0];
            let decision_arg = tokens
                .get(1)
                .map(|s| s.trim().to_ascii_lowercase())
                .unwrap_or_default();
            if !APPROVE_DECISIONS.contains(&decision_arg.as_str()) {
                emit_text(
                    &ctx.sink,
                    sid,
                    format!(
                        "Usage: `/approve <approval_id> <decision>` where decision is one of: {}. \
                         Run `/approve` without arguments to list pending approvals.",
                        APPROVE_DECISIONS.join(", ")
                    ),
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }

            let body = map_egress_decision(&decision_arg);
            let mut params = HashMap::new();
            params.insert("approval_id".to_string(), approval_id.clone());
            match ctx
                .backend
                .call_json(
                    "egress.approval.decide",
                    Some(&params),
                    Some(&body),
                    None,
                    None,
                )
                .await
            {
                Ok(_) => {
                    let dec_str = body
                        .get("decision")
                        .and_then(|v| v.as_str())
                        .unwrap_or(&decision_arg);
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!(
                            "Submitted Sentinel decision `{dec_str}` for approval `{approval_id}`."
                        ),
                    )
                    .await;
                }
                Err(e) => {
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!("Failed to decide approval `{approval_id}`: {e}"),
                    )
                    .await;
                }
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "sync-skills" => {
            let names_opt = if tokens.is_empty() {
                None
            } else {
                Some(tokens.as_slice())
            };
            match ctx.backend.sync_skills(ctx.cwd, names_opt).await {
                Ok(res) => {
                    let synced = res
                        .get("synced")
                        .and_then(|v| v.as_array())
                        .map(|a| a.len())
                        .unwrap_or(0);
                    let count = |key: &str| res.get(key).and_then(|v| v.as_u64()).unwrap_or(0);
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!(
                            "Synced {synced} skills ({} files uploaded, {} deleted, {} unchanged).",
                            count("files_uploaded"),
                            count("files_deleted"),
                            count("files_unchanged"),
                        ),
                    )
                    .await;
                }
                Err(e) => emit_text(&ctx.sink, sid, format!("Skill sync failed: {e}")).await,
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "skills" => {
            let mut avail = discover_local_skills(ctx.cwd, ctx.backend.env());
            sort_skills_for_display(&mut avail);
            let ws: Vec<_> = avail.iter().filter(|s| s.scope == "workspace").collect();
            let user: Vec<_> = avail.iter().filter(|s| s.scope != "workspace").collect();
            let ctx_files = mused_core::discover_context_files(ctx.cwd, ctx.backend.env());
            let mut lines = vec![format!(
                "**Discovered local skills:** {} ({} workspace, {} user)",
                avail.len(),
                ws.len(),
                user.len()
            )];
            if !ws.is_empty() {
                lines.push(String::new());
                lines.push("**Workspace skills** (walk-up `.agents/skills`, `.claude/skills`, `.codex/skills`, `.gemini/skills`, `skills`):".to_string());
                for s in ws {
                    match s.description.as_deref() {
                        Some(d) if !d.is_empty() => lines.push(format!("- `{}` — {d}", s.name)),
                        _ => lines.push(format!("- `{}`", s.name)),
                    }
                }
            }
            if !user.is_empty() {
                lines.push(String::new());
                lines.push("**User skills:**".to_string());
                for s in user {
                    match s.description.as_deref() {
                        Some(d) if !d.is_empty() => lines.push(format!("- `{}` — {d}", s.name)),
                        _ => lines.push(format!("- `{}`", s.name)),
                    }
                }
            }
            if !ctx_files.is_empty() {
                lines.push(String::new());
                lines.push("**Active context files (`AGENTS.md` / `CLAUDE.md`):**".to_string());
                for f in ctx_files {
                    lines.push(format!(
                        "- `{}` ({}, {} bytes)",
                        f.path.display(),
                        f.scope,
                        f.content.len()
                    ));
                }
            }
            lines.push(String::new());
            lines.push(
                "Tip: Use `/skill <name> [message]` to inject a skill, or `workspace.read_skill` (with optional `sub_path`) on demand."
                    .to_string(),
            );
            emit_text(&ctx.sink, sid, lines.join("\n")).await;
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "skill" => {
            if args.trim().is_empty() {
                let mut avail = discover_local_skills(ctx.cwd, ctx.backend.env());
                if avail.is_empty() {
                    emit_text(&ctx.sink, sid, "No local SKILL.md skills found.").await;
                } else {
                    sort_skills_for_display(&mut avail);
                    let ws: Vec<_> = avail.iter().filter(|s| s.scope == "workspace").collect();
                    let user: Vec<_> = avail.iter().filter(|s| s.scope != "workspace").collect();
                    let mut lines = vec![
                        "Usage: `/skill <name> [message]`".to_string(),
                        format!(
                            "Discovered {} local skills ({} workspace, {} user):",
                            avail.len(),
                            ws.len(),
                            user.len()
                        ),
                    ];
                    if !ws.is_empty() {
                        lines.push(String::new());
                        lines.push("**Workspace skills:**".to_string());
                        for s in ws {
                            match s.description.as_deref() {
                                Some(d) if !d.is_empty() => {
                                    lines.push(format!("- `{}` — {d}", s.name))
                                }
                                _ => lines.push(format!("- `{}`", s.name)),
                            }
                        }
                    }
                    if !user.is_empty() {
                        lines.push(String::new());
                        lines.push("**User skills:**".to_string());
                        for s in user {
                            match s.description.as_deref() {
                                Some(d) if !d.is_empty() => {
                                    lines.push(format!("- `{}` — {d}", s.name))
                                }
                                _ => lines.push(format!("- `{}`", s.name)),
                            }
                        }
                    }
                    emit_text(&ctx.sink, sid, lines.join("\n")).await;
                }
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }

            let trimmed = args.trim();
            let (skill_name, trailing_msg) = match trimmed.split_once(char::is_whitespace) {
                Some((n, m)) => (n.trim(), m.trim()),
                None => (trimmed, ""),
            };
            let Some(skill_text) = load_local_skill_text(skill_name, ctx.cwd, ctx.backend.env())
            else {
                let avail: Vec<String> = discover_local_skills_metadata(ctx.cwd, ctx.backend.env())
                    .into_iter()
                    .map(|s| s.name)
                    .collect();
                let hint = if avail.is_empty() {
                    String::new()
                } else {
                    format!(" Available: {}", avail.join(", "))
                };
                emit_text(
                    &ctx.sink,
                    sid,
                    format!("Skill `{skill_name}` not found.{hint}"),
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            };

            if !trailing_msg.is_empty() {
                return SlashOutcome::RewrittenPrompt(format!(
                    "[Skill: {skill_name}]\n{}\n\n{trailing_msg}",
                    skill_text.trim()
                ));
            }
            emit_text(
                &ctx.sink,
                sid,
                format!(
                    "Loaded local skill `{skill_name}`. It will be included with your next message."
                ),
            )
            .await;
            SlashOutcome::Handled {
                pending_skill: Some((skill_name.to_string(), skill_text)),
            }
        }

        "push-cwd" => {
            let Some(cwd_path) = ctx.cwd else {
                emit_text(
                    &ctx.sink,
                    sid,
                    "No workspace directory is associated with this session.",
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            };
            if !is_syncable_project_dir(cwd_path, ctx.backend.env()) {
                emit_text(
                    &ctx.sink,
                    sid,
                    format!(
                        "Directory `{}` is not a syncable project workspace.",
                        cwd_path.display()
                    ),
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }

            let force = tokens.iter().any(|t| t == "--force");
            let cap = get_auto_push_max_bytes(ctx.backend.env());
            let scanned = match scan_workspace_preview(cwd_path, cap, cap) {
                Ok(files) => files,
                Err(e) => {
                    emit_text(&ctx.sink, sid, format!("Workspace scan failed: {e}")).await;
                    return SlashOutcome::Handled {
                        pending_skill: None,
                    };
                }
            };
            let total_bytes: u64 = scanned.iter().map(|f| f.size).sum();
            let rel_paths: Vec<String> = scanned.iter().map(|f| f.path.clone()).collect();
            let preview = format_sync_preview(&rel_paths, PUSH_PREVIEW_LIMIT);
            let preview_text = if preview.is_empty() {
                "Files to upload:\n  (none)".to_string()
            } else {
                format!(
                    "Files to upload:\n{}",
                    preview
                        .iter()
                        .map(|p| format!("  {p}"))
                        .collect::<Vec<_>>()
                        .join("\n")
                )
            };
            let slug = project_slug(cwd_path);
            let dir_name = cwd_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or(&slug);
            let title = format!(
                "Sync workspace {dir_name} to Muse VM ({} files, {})",
                scanned.len(),
                format_size(total_bytes)
            );

            let mut req = PermissionRequest::new(sid, PermissionAction::WorkspaceSync, title);
            req.scope = Some(workspace_scope(cwd_path));
            req.kind = Some("read".to_string());
            req.content = vec![ToolCallContent::Content(ContentToolCallContent::text(
                preview_text,
            ))];
            req.raw_input = Some(Arc::new(json!({
                "cwd": cwd_path.display().to_string(),
                "files": scanned.len(),
                "bytes": total_bytes,
                "force": force,
                "preview": preview,
            })));

            let requester = ctx.sink.permission_requester();
            let decision = match ctx
                .permissions
                .check(req, ctx.cancel.clone(), requester.as_deref())
                .await
            {
                Ok(d) => d,
                Err(e) => {
                    emit_text(&ctx.sink, sid, format!("Workspace sync failed: {e}")).await;
                    return SlashOutcome::Handled {
                        pending_skill: None,
                    };
                }
            };
            if !decision.allowed {
                let reason = if decision.cancelled {
                    "cancelled"
                } else {
                    "denied"
                };
                emit_text(&ctx.sink, sid, format!("Workspace sync {reason}.")).await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }

            match ctx
                .backend
                .push_cwd(cwd_path, ctx.workspace_store, force)
                .await
            {
                Ok(res) => {
                    let uploaded = res
                        .get("uploaded")
                        .and_then(|v| v.as_array())
                        .map(|a| a.len())
                        .unwrap_or(0);
                    let unchanged = res.get("unchanged").and_then(|v| v.as_u64()).unwrap_or(0);
                    let remote_root = res
                        .get("remote_root")
                        .and_then(|v| v.as_str())
                        .unwrap_or("workspace/projects");
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!(
                            "Synced workspace to `{remote_root}` ({uploaded} uploaded, {unchanged} unchanged)."
                        ),
                    )
                    .await;
                }
                Err(e) => emit_text(&ctx.sink, sid, format!("Workspace sync failed: {e}")).await,
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "pull-patch" => {
            if tokens.is_empty() {
                emit_text(&ctx.sink, sid, "Usage: `/pull-patch <remote_patch_path>`").await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }
            let Some(cwd_path) = ctx.cwd else {
                emit_text(
                    &ctx.sink,
                    sid,
                    "No workspace directory is associated with this session.",
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            };
            if is_sensitive_root(cwd_path, ctx.backend.env()) {
                emit_text(
                    &ctx.sink,
                    sid,
                    format!(
                        "Refusing to apply patches in `{}`: it is a filesystem root, the home \
                         directory, or a sensitive home subdirectory.",
                        cwd_path.display()
                    ),
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }
            let norm_remote = match normalize_remote_path(&tokens[0]) {
                Ok(p) => p,
                Err(_) => {
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!("Invalid remote patch path: `{}`", tokens[0]),
                    )
                    .await;
                    return SlashOutcome::Handled {
                        pending_skill: None,
                    };
                }
            };

            let dl_dir = download_dir_for(
                Some(&ctx.backend.paths().download_dir),
                Some(ctx.muse_session_id),
                ctx.backend.env(),
            );
            let _ = std::fs::create_dir_all(&dl_dir);
            let label = norm_remote
                .rsplit('/')
                .next()
                .unwrap_or("changes.patch")
                .to_string();
            let local_patch = dl_dir.join(&label);

            if let Err(e) = ctx
                .backend
                .download_raw(&norm_remote, &local_patch, None)
                .await
            {
                emit_text(
                    &ctx.sink,
                    sid,
                    format!("Failed to download patch `{norm_remote}`: {e}"),
                )
                .await;
                return SlashOutcome::Handled {
                    pending_skill: None,
                };
            }
            let patch_text = match std::fs::read_to_string(&local_patch) {
                Ok(t) => t,
                Err(e) => {
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!("Failed to read downloaded patch: {e}"),
                    )
                    .await;
                    return SlashOutcome::Handled {
                        pending_skill: None,
                    };
                }
            };

            let (_ok, msg) = apply_validated_patch_with_permission(
                Arc::clone(&ctx.sink),
                Arc::clone(&ctx.permissions),
                sid,
                cwd_path,
                &patch_text,
                &label,
                Some(&local_patch),
                ctx.cancel,
            )
            .await;
            emit_text(&ctx.sink, sid, msg).await;
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        "reload" => {
            let mut lines = vec!["Reloaded local session context:".to_string()];

            if let Some(ref bridge) = ctx.mcp_bridge {
                let discovered = bridge.rediscover().await;
                let server_count = discovered.len();
                let tool_count: usize = discovered.values().map(|list| list.len()).sum();
                lines.push(format!(
                    "- **MCP tools:** {tool_count} tools across {server_count} server(s)"
                ));
            } else {
                lines.push("- **MCP tools:** none attached".to_string());
            }

            clear_local_skills_cache();
            let skills = discover_local_skills_cached_metadata_arc(ctx.cwd, ctx.backend.env());
            let ws_skills = skills.iter().filter(|s| s.scope == "workspace").count();
            let user_skills = skills.len().saturating_sub(ws_skills);
            lines.push(format!(
                "- **Skills:** {} total ({ws_skills} workspace, {user_skills} user)",
                skills.len()
            ));

            let context_files = discover_context_files(ctx.cwd, ctx.backend.env());
            if context_files.is_empty() {
                lines.push("- **Context files:** none".to_string());
            } else {
                let paths: Vec<String> = context_files
                    .iter()
                    .map(|f| format!("`{}`", f.display_path))
                    .collect();
                lines.push(format!("- **Context files:** {}", paths.join(", ")));
            }

            let append_res = resolve_append_prompt(ctx.cwd, ctx.append_prompt, ctx.backend.env());
            if append_res.sources.is_empty() {
                lines.push("- **Custom APPEND instructions:** none".to_string());
            } else {
                let srcs: Vec<String> = append_res
                    .sources
                    .iter()
                    .map(|s| format!("`{s}`"))
                    .collect();
                lines.push(format!(
                    "- **Custom APPEND instructions:** {}",
                    srcs.join(", ")
                ));
            }

            lines.push(
                "\nChanged preamble blocks will be sent automatically on your next prompt."
                    .to_string(),
            );
            emit_text(&ctx.sink, sid, lines.join("\n")).await;
            SlashOutcome::Reloaded
        }

        "desktop-permissions" => {
            let parsed = match crate::desktop::PermissionRequestArgs::from_slash_args(args) {
                Ok(p) => p,
                Err(e) => {
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!(
                            "Invalid `/desktop-permissions` arguments: {e}\n\nUsage: `/desktop-permissions [--request [perm1,perm2]] [--open-settings [perm]] [--wait <secs>]`"
                        ),
                    )
                    .await;
                    return SlashOutcome::Handled {
                        pending_skill: None,
                    };
                }
            };
            let desktop = ctx
                .mcp_bridge
                .as_ref()
                .and_then(|b| b.desktop.clone())
                .unwrap_or_else(|| {
                    Arc::new(crate::desktop::BuiltInDesktop::new(ctx.backend.env()))
                });
            match desktop
                .evaluate_permissions_cancellable(&parsed, ctx.cancel)
                .await
            {
                Ok(report) => {
                    emit_text(&ctx.sink, sid, report.format_markdown(false)).await;
                }
                Err(e) => {
                    emit_text(
                        &ctx.sink,
                        sid,
                        format!("Failed checking desktop permissions: {e}"),
                    )
                    .await;
                }
            }
            SlashOutcome::Handled {
                pending_skill: None,
            }
        }

        _ => SlashOutcome::Handled {
            pending_skill: None,
        },
    }
}
