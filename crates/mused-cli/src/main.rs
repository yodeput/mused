//! Plain-text `mused` CLI entrypoint with strict exit code contract (0, 1, 2, 5).

use std::fs;
use std::io::{self, IsTerminal, Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use clap::error::ErrorKind;
use clap::{Args, ColorChoice, CommandFactory, Parser, Subcommand, ValueEnum};
use mused_acp::live_browser::{LiveBrowserServer, MuseClientLiveBrowserBackend};
use mused_acp::{run_acp_stdio, AcpServerConfig};
use mused_cli::formatters::{
    format_activity_text, format_config_text, format_doctor_text, format_files_text,
    format_generic_text, format_history_text, format_login_text, format_logout_text,
    format_memory_text, format_permissions_text, format_push_cwd_dry_run_text,
    format_push_cwd_text, format_refresh_text, format_send_text, format_skills_text,
    format_task_runs_text, format_tasks_text, format_threads_text, format_transfer_text,
    format_update_text, format_usage_text, format_wake_text, render_ascii_progress_bar,
};
use mused_core::{
    discover_local_skills_metadata_with_extras, env_bool, get_auto_push_max_bytes,
    is_syncable_project_dir, login_manual, login_via_cdp, logout, push_cwd_to_vm,
    redact_sensitive_in_place, refresh_cookies, resolve_paths, scan_workspace_preview,
    sync_skills_to_vm, CdpLoginOptions, MuseClient, MusedError, SendOptions, WorkspaceStateStore,
    VERSION,
};
use mused_mcp::{serve_mcp, McpServerConfig, McpTransport};
use serde_json::{json, Value};

const EXIT_OK: i32 = 0;
const EXIT_ERROR: i32 = 1;
const EXIT_AUTH: i32 = 2;
const EXIT_VM_UNAVAILABLE: i32 = 5;

#[derive(Debug, Parser)]
#[command(
    name = "mused",
    about = "Unofficial muse ACP & MCP Server for personal Muse (muse.ai) cloud agents",
    color = ColorChoice::Never,
    disable_version_flag = true
)]
struct Cli {
    /// Show version and exit
    #[arg(short = 'V', long = "version")]
    version: bool,

    /// Emit machine-readable JSON output
    #[arg(long, global = true)]
    json: bool,

    /// Enable debug logging to stderr
    #[arg(long, global = true)]
    verbose: bool,

    /// Fail with exit code 5 instead of automatically waking a sleeping Muse VM
    #[arg(long, global = true)]
    no_wake: bool,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum AcpModeArg {
    Ask,
    #[value(name = "auto_edits")]
    AutoEdits,
    #[value(name = "full_auto")]
    FullAuto,
}

impl AcpModeArg {
    fn as_str(self) -> &'static str {
        match self {
            AcpModeArg::Ask => "ask",
            AcpModeArg::AutoEdits => "auto_edits",
            AcpModeArg::FullAuto => "full_auto",
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum McpTransportArg {
    Stdio,
    #[value(name = "streamable-http")]
    StreamableHttp,
    Sse,
}

impl From<McpTransportArg> for McpTransport {
    fn from(v: McpTransportArg) -> Self {
        match v {
            McpTransportArg::Stdio => McpTransport::Stdio,
            McpTransportArg::StreamableHttp => McpTransport::StreamableHttp,
            McpTransportArg::Sse => McpTransport::Sse,
        }
    }
}

#[derive(Debug, Subcommand)]
enum DesktopAction {
    /// Check or request local OS desktop permissions
    Permissions {
        /// Request OS permission grants for comma-separated permissions (or OS defaults if empty)
        #[arg(long, value_name = "PERMS", num_args = 0..=1, default_missing_value = "")]
        request: Option<String>,
        /// Open OS privacy settings (optionally for a specific permission)
        #[arg(long = "open-settings", value_name = "PERM", num_args = 0..=1, default_missing_value = "")]
        open_settings: Option<String>,
        /// Poll up to N seconds (0-30) after --request for grants to take effect
        #[arg(long, default_value_t = 0)]
        wait: u64,
    },
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Sign in to Muse via browser or manual cookie import
    Login(LoginArgs),

    /// Remove the saved Muse session
    Logout,

    /// Proactively renew saved Muse session cookies (0-token, does not wake VM)
    Refresh,

    /// Check authentication, session info, usage summary, and Muse VM health
    Doctor,

    /// Show Muse plan, quota usage, reset countdown, and additional token balance
    Usage,

    /// Show live Muse VM activity (0-token: active turns, subagents, chats, jobs, disk)
    Activity {
        /// Continuously poll and refresh live activity until Ctrl-C
        #[arg(long)]
        watch: bool,
        /// Refresh interval in seconds when --watch is enabled (min 2s, default 5s)
        #[arg(long, default_value_t = 5.0)]
        interval: f64,
        /// Maximum number of recent chats to include (default: 8)
        #[arg(long, default_value_t = 8)]
        limit: usize,
    },

    /// Wake a sleeping Muse cloud VM
    Wake {
        /// Send wake request without waiting for the VM to come online
        #[arg(long)]
        no_wait: bool,
        /// Maximum seconds to wait for the VM to become ready (default: 60)
        #[arg(long, default_value_t = 60.0)]
        timeout: f64,
    },

    /// Open a local live VM browser viewer with Take Control / Give Back Control
    Browser {
        /// Muse browser task ID
        task_id: String,
        /// Take control of the browser task and exit
        #[arg(long)]
        takeover: bool,
        /// Give control back to Muse and exit
        #[arg(long)]
        release: bool,
        /// Optional takeover_id when releasing control
        #[arg(long)]
        takeover_id: Option<String>,
        /// Stop the browser task and exit
        #[arg(long)]
        stop: bool,
        /// Open the live viewer URL in your default system browser
        #[arg(long)]
        open: bool,
    },

    /// Check for and install mused updates (explicit only)
    Update {
        /// Check for updates without installing
        #[arg(short = 'c', long)]
        check: bool,
        /// Reinstall even if already on the latest version
        #[arg(short = 'f', long)]
        force: bool,
        /// Switch update channel to canary (main branch) and update
        #[arg(long)]
        canary: bool,
        /// Switch update channel to stable (latest release) and update
        #[arg(long)]
        stable: bool,
        /// Install a specific GitHub Release tag (e.g. v0.2.0)
        #[arg(long = "version")]
        target_version: Option<String>,
    },

    /// Run the ACP v1 server over stdio (Zed, T3 Code, JetBrains, Neovim)
    Acp {
        /// Default ACP permission mode (default: ask)
        #[arg(long, value_enum)]
        mode: Option<AcpModeArg>,
        /// Sign in to Muse via browser or manual cookie import (ACP terminal auth helper)
        #[arg(long)]
        login: bool,
        /// Additional instruction text or path to a file appended to the ACP session preamble
        #[arg(long = "append-prompt", value_name = "TEXT_OR_PATH")]
        append_prompt: Option<String>,
    },

    /// Run the general MCP server (stdio default, or streamable-http/sse)
    Mcp {
        /// MCP transport mode (default: stdio)
        #[arg(long, value_enum, default_value_t = McpTransportArg::Stdio)]
        transport: McpTransportArg,
        /// Bind host for HTTP/SSE transport (default: 127.0.0.1)
        #[arg(long, default_value = "127.0.0.1")]
        host: String,
        /// Bind port for HTTP/SSE transport (default: 8765)
        #[arg(long, default_value_t = 8765)]
        port: u16,
        /// Bearer token for HTTP/SSE transport (or set MUSED_MCP_TOKEN)
        #[arg(long)]
        token: Option<String>,
        /// Allow binding non-loopback HTTP/SSE without a bearer token
        #[arg(long)]
        allow_unauthenticated: bool,
        /// Enable the muse_raw gateway route tool (disabled by default)
        #[arg(long)]
        enable_raw: bool,
        /// Allow muse_upload/muse_send/muse_download to use any local path
        #[arg(long)]
        allow_any_path: bool,
    },

    /// List, create, rename, pin, archive, or delete Muse threads
    Threads(ThreadsArgs),

    /// Send a message (with optional files/images) to a Muse thread
    Send {
        /// Message text to send
        #[arg(default_value = "")]
        message: String,
        /// Target Muse thread session ID
        #[arg(short = 't', long = "thread", alias = "session-id")]
        session_id: Option<String>,
        /// Local file to upload and attach (repeatable)
        #[arg(short = 'f', long = "file")]
        files: Vec<PathBuf>,
        /// Local image to upload and attach (repeatable)
        #[arg(short = 'i', long = "image")]
        images: Vec<PathBuf>,
        /// Seconds to wait for Muse reply (default: 120)
        #[arg(long, default_value_t = 120.0)]
        timeout: f64,
        /// Return immediately without waiting for the reply
        #[arg(long)]
        no_wait: bool,
        /// Do not automatically download reply media/files
        #[arg(long)]
        no_download: bool,
        /// Destination directory for downloaded reply media
        #[arg(long)]
        download_dir: Option<PathBuf>,
    },

    /// Read messages from a Muse thread
    History {
        /// Optional thread session ID
        session_id: Option<String>,
        /// Target Muse thread session ID
        #[arg(short = 't', long = "thread", alias = "session-id")]
        thread_flag: Option<String>,
        /// Maximum number of history events to return (default: 20)
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },

    /// Search or read Muse long-term memory entries
    Memory {
        #[command(subcommand)]
        action: Option<MemoryAction>,
    },

    /// List scheduled Muse tasks, inspect runs, or delete a job
    Tasks {
        #[command(subcommand)]
        action: Option<TasksAction>,
    },

    /// List/revoke Muse Sentinel egress rules or decide pending approvals
    Permissions {
        #[command(subcommand)]
        action: Option<PermissionsAction>,
    },

    /// Local desktop computer-use diagnostics and OS permissions
    Desktop {
        #[command(subcommand)]
        action: DesktopAction,
    },

    /// List files inside the Muse VM workspace
    Files {
        /// Remote directory path (default: workspace)
        #[arg(default_value = "workspace")]
        path: String,
    },

    /// Upload a local file to the Muse VM
    Upload {
        /// Local file path
        local_path: PathBuf,
        /// Destination path inside the Muse VM
        #[arg(long = "remote", alias = "remote-path")]
        remote_path: Option<String>,
        /// Fail if the remote path already exists
        #[arg(long)]
        no_overwrite: bool,
    },

    /// Download a file or media artifact from the Muse VM
    Download {
        /// Remote path inside the Muse VM
        remote_path: String,
        /// Local destination path
        dest_path: Option<PathBuf>,
        /// Local destination path
        #[arg(short = 'o', long)]
        output: Option<PathBuf>,
    },

    /// Show or update Muse model and reasoning effort
    Config {
        /// Set Muse model identifier
        #[arg(long)]
        model: Option<String>,
        /// Set reasoning effort / thought level
        #[arg(long)]
        thought_level: Option<String>,
    },

    /// List or sync local SKILL.md skills to the Muse VM
    Skills(SkillsArgs),

    /// Upload a local project directory to the Muse VM
    #[command(name = "push-cwd")]
    PushCwd {
        /// Local project directory to sync (default: current working directory)
        directory: Option<PathBuf>,
        /// Target remote root directory on the Muse VM
        #[arg(long)]
        remote_root: Option<String>,
        /// Re-upload all matching files regardless of cached hashes
        #[arg(long)]
        force: bool,
        /// Override maximum total sync size in MB
        #[arg(long)]
        max_mb: Option<f64>,
        /// List the files that would be uploaded without contacting Muse
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Debug, Args, Default)]
struct LoginArgs {
    /// Import cookies manually via stdin
    #[arg(long)]
    manual: bool,
    /// Read manual cookie input from a file
    #[arg(long)]
    from_file: Option<PathBuf>,
    /// Read manual cookie input from stdin
    #[arg(long)]
    stdin: bool,
    /// Path to a Chromium-based browser executable (forces isolated launch)
    #[arg(long)]
    browser: Option<PathBuf>,
    /// Connect to an already-running browser DevTools endpoint (e.g. http://127.0.0.1:9222)
    #[arg(long)]
    cdp_url: Option<String>,
    /// Always launch an isolated Chromium window instead of attaching to a running browser
    #[arg(long)]
    no_attach: bool,
    /// Browser sign-in timeout in seconds (default: 300)
    #[arg(long, default_value_t = 300.0)]
    timeout: f64,
    /// Skip live verification against muse.ai/api/auth/check
    #[arg(long)]
    no_verify: bool,
}

#[derive(Debug, Args)]
struct ThreadsArgs {
    /// Include archived threads
    #[arg(long, alias = "include-archived")]
    archived: bool,
    /// Limit number of threads returned
    #[arg(long)]
    limit: Option<usize>,
    #[command(subcommand)]
    action: Option<ThreadsAction>,
}

#[derive(Debug, Subcommand)]
enum ThreadsAction {
    /// List Muse threads
    List {
        /// Include archived threads
        #[arg(long, alias = "include-archived")]
        archived: bool,
        /// Limit number of threads returned
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Create a new thread
    Create {
        /// Optional thread title
        title: Option<String>,
    },
    /// Rename a thread
    Rename {
        /// Thread session ID
        session_id: String,
        /// New thread title
        title: String,
    },
    /// Pin a thread
    Pin {
        /// Thread session ID
        session_id: String,
    },
    /// Unpin a thread
    Unpin {
        /// Thread session ID
        session_id: String,
    },
    /// Archive a thread
    Archive {
        /// Thread session ID
        session_id: String,
    },
    /// Unarchive a thread
    Unarchive {
        /// Thread session ID
        session_id: String,
    },
    /// Delete a thread
    Delete {
        /// Thread session ID
        session_id: String,
    },
}

#[derive(Debug, Subcommand)]
enum MemoryAction {
    /// Search Muse memory
    Search {
        /// Search query
        query: String,
        /// Maximum results
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Read a Muse memory entry
    Get {
        /// Memory entry path
        path: String,
        /// Start line (1-based)
        #[arg(long)]
        start_line: Option<usize>,
        /// End line (1-based)
        #[arg(long)]
        end_line: Option<usize>,
    },
}

#[derive(Debug, Subcommand)]
enum TasksAction {
    /// List scheduled tasks
    List,
    /// Inspect recent task runs
    Runs {
        /// Optional job ID filter
        job_id: Option<String>,
        /// Maximum runs to return
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Delete a scheduled task
    Delete {
        /// Scheduled task job ID
        job_id: String,
    },
}

#[derive(Debug, Subcommand)]
enum PermissionsAction {
    /// List active Sentinel egress rules
    List,
    /// List pending Sentinel egress approvals
    Approvals {
        /// Show historical approval decisions instead of pending approvals
        #[arg(long)]
        history: bool,
    },
    /// Approve or reject a pending Sentinel egress approval
    Approve {
        /// Approval ID
        approval_id: String,
        /// Decision value (default: allow_once)
        decision: Option<String>,
        /// Decision value
        #[arg(long = "decision")]
        decision_flag: Option<String>,
        /// Optional approval scope
        #[arg(long)]
        scope: Option<String>,
        /// Optional decision note
        #[arg(long)]
        note: Option<String>,
    },
    /// Revoke a Sentinel egress permission rule
    Revoke {
        /// Rule ID to revoke
        rule_id: Option<String>,
        /// Rule ID to revoke
        #[arg(long = "rule-id")]
        rule_id_flag: Option<String>,
        /// Domain to revoke
        #[arg(long)]
        domain: Option<String>,
    },
    /// Reset Sentinel egress permissions
    Reset,
}

#[derive(Debug, Args)]
struct SkillsArgs {
    /// Additional local directory to scan for SKILL.md skills (repeatable)
    #[arg(long = "dir")]
    extra_dirs: Vec<PathBuf>,
    #[command(subcommand)]
    action: Option<SkillsAction>,
}

#[derive(Debug, Subcommand)]
enum SkillsAction {
    /// List local SKILL.md skills
    List {
        /// Additional local directory to scan for SKILL.md skills (repeatable)
        #[arg(long = "dir")]
        extra_dirs: Vec<PathBuf>,
    },
    /// Sync local skills to Muse VM workspace/custom-skills/ (files deleted locally are deleted there too)
    Sync {
        /// Specific skill names to sync (default: all)
        names: Vec<String>,
        /// Additional local directory to scan for SKILL.md skills (repeatable)
        #[arg(long = "dir")]
        extra_dirs: Vec<PathBuf>,
    },
}

fn write_stdout_raw(s: &str) {
    let mut out = io::stdout().lock();
    if let Err(err) = out.write_all(s.as_bytes()).and_then(|()| out.flush()) {
        if err.kind() == io::ErrorKind::BrokenPipe {
            std::process::exit(EXIT_OK);
        }
        let _ = writeln!(io::stderr(), "Error: failed writing to stdout: {err}");
        std::process::exit(EXIT_ERROR);
    }
}

fn write_stdout_line(s: &str) {
    let mut out = io::stdout().lock();
    if let Err(err) = writeln!(out, "{s}").and_then(|()| out.flush()) {
        if err.kind() == io::ErrorKind::BrokenPipe {
            std::process::exit(EXIT_OK);
        }
        let _ = writeln!(io::stderr(), "Error: failed writing to stdout: {err}");
        std::process::exit(EXIT_ERROR);
    }
}

/// Emit one command result. The plain-text form is built lazily (only in
/// text mode) and the JSON form redacts the owned tree in place and
/// streams it to stdout: neither mode pays for the other, and large
/// payloads are never cloned just to redact/serialize them.
fn emit(data: Value, as_json: bool, plain: impl FnOnce(&Value) -> String) {
    if as_json {
        write_stdout_json(data);
    } else {
        write_stdout_line(&plain(&data));
    }
}

/// Pretty-print `data` plus a trailing newline through a 64 KiB buffer
/// flushed once. Stdout's lock is line-buffered, so writing pretty JSON
/// straight to it pays one write syscall per line; buffering collapses
/// that to one write per 64 KiB. Bytes and error kind (including
/// `BrokenPipe`, now surfacing at the final flush for small payloads)
/// are identical to the unbuffered form.
fn write_json_pretty<W: Write>(out: W, data: &Value) -> io::Result<()> {
    let mut out = io::BufWriter::with_capacity(64 * 1024, out);
    serde_json::to_writer_pretty(&mut out, data).map_err(io::Error::from)?;
    writeln!(out)?;
    out.flush()
}

fn write_stdout_json(mut data: Value) {
    redact_sensitive_in_place(&mut data);
    let res = write_json_pretty(io::stdout().lock(), &data);
    if let Err(err) = res {
        if err.kind() == io::ErrorKind::BrokenPipe {
            std::process::exit(EXIT_OK);
        }
        let _ = writeln!(io::stderr(), "Error: failed writing to stdout: {err}");
        std::process::exit(EXIT_ERROR);
    }
}

fn emit_error(message: &str, code: &str, as_json: bool) {
    if as_json {
        write_stdout_json(json!({
            "ok": false,
            "error": message,
            "code": code
        }));
    } else {
        eprintln!("Error: {message}");
    }
}

fn init_tracing(verbose: bool) {
    let level = if verbose {
        tracing::Level::DEBUG
    } else {
        tracing::Level::WARN
    };
    let _ = tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_ansi(false)
        .with_max_level(level)
        .try_init();
}

fn report_dispatch_error(err: &MusedError, as_json: bool) -> i32 {
    let err_code = match err {
        MusedError::Auth(_)
        | MusedError::BrowserNotFound(_)
        | MusedError::HeadlessEnvironment(_) => "auth_error",
        MusedError::VMUnavailable(_) => "vm_unavailable",
        MusedError::Validation(_) => "invalid_arguments",
        _ => "runtime_error",
    };
    emit_error(&err.to_string(), err_code, as_json);
    err.exit_code()
}

/// Synchronous one-shots that never touch the network or a gateway:
/// run them without spawning a thread or building a Tokio runtime.
fn cmd_logout(as_json: bool) -> Result<i32, MusedError> {
    let res = logout(None)?;
    let val = serde_json::to_value(&res).unwrap_or_else(|_| json!({"ok": true}));
    emit(val, as_json, format_logout_text);
    Ok(EXIT_OK)
}

fn cmd_skills_list(extra_dirs: &[PathBuf], as_json: bool) -> Result<i32, MusedError> {
    let cwd = std::env::current_dir().ok();
    let skills = discover_local_skills_metadata_with_extras(cwd.as_deref(), extra_dirs, None);
    let payload = json!({
        "skills": skills.iter().map(|s| json!({
            "name": s.name,
            "path": s.path.display().to_string(),
        })).collect::<Vec<_>>()
    });
    emit(payload, as_json, format_skills_text);
    Ok(EXIT_OK)
}

/// Conservative current-thread whitelist: single request/response
/// one-shots. Long-lived or parallel work (ACP/MCP servers, browser
/// viewer, send/upload/download media fan-out, login, update, desktop,
/// activity --watch) keeps the multi-thread runtime.
fn is_one_shot(command: &Commands) -> bool {
    matches!(
        command,
        Commands::Refresh
            | Commands::Doctor
            | Commands::Usage
            | Commands::Wake { .. }
            | Commands::Threads(_)
            | Commands::History { .. }
            | Commands::Memory { .. }
            | Commands::Tasks { .. }
            | Commands::Permissions { .. }
            | Commands::Files { .. }
            | Commands::Config { .. }
            | Commands::Skills(_)
            | Commands::PushCwd { .. }
            | Commands::Activity { watch: false, .. }
    )
}

fn main() {
    let raw_args: Vec<String> = std::env::args().collect();
    let want_json = raw_args.iter().any(|a| a == "--json");

    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(err) => {
            match err.kind() {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => {
                    write_stdout_raw(&err.to_string());
                    std::process::exit(EXIT_OK);
                }
                _ => {
                    if want_json {
                        emit_error(err.to_string().trim(), "invalid_arguments", true);
                    } else {
                        eprint!("{err}");
                    }
                    // Map clap syntax errors to exit code 1 (preserving 2 exclusively for AuthError).
                    std::process::exit(EXIT_ERROR);
                }
            }
        }
    };

    if cli.version {
        emit(json!({ "version": VERSION }), cli.json, |_| {
            format!("mused {VERSION}")
        });
        std::process::exit(EXIT_OK);
    }

    let Some(command) = cli.command else {
        let mut cmd = Cli::command();
        let help = cmd.render_help().to_string();
        write_stdout_line(&help);
        std::process::exit(EXIT_OK);
    };

    init_tracing(cli.verbose);

    let as_json = cli.json;
    let no_wake = cli.no_wake;

    // Sync bypass: logout and skills listing are pure local filesystem
    // work; skip the extra thread and Tokio runtime entirely.
    let command = match command {
        Commands::Logout => {
            std::process::exit(match cmd_logout(as_json) {
                Ok(code) => code,
                Err(err) => report_dispatch_error(&err, as_json),
            });
        }
        Commands::Skills(args) if !matches!(args.action, Some(SkillsAction::Sync { .. })) => {
            let mut dirs = args.extra_dirs;
            if let Some(SkillsAction::List { extra_dirs }) = args.action {
                dirs.extend(extra_dirs);
            }
            std::process::exit(match cmd_skills_list(&dirs, as_json) {
                Ok(code) => code,
                Err(err) => report_dispatch_error(&err, as_json),
            });
        }
        other => other,
    };
    let one_shot = is_one_shot(&command);
    // Windows defaults to a 1 MiB main-thread stack, which can overflow debug async futures.
    // Run the Tokio runtime and boxed CLI dispatch with an explicit 8 MiB stack on all platforms.
    const STACK_SIZE: usize = 8 * 1024 * 1024;
    let handle = std::thread::Builder::new()
        .name("mused-main".to_string())
        .stack_size(STACK_SIZE)
        .spawn(move || {
            let rt = if one_shot {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("failed to initialize Tokio runtime")
            } else {
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_stack_size(STACK_SIZE)
                    .build()
                    .expect("failed to initialize Tokio runtime")
            };
            rt.block_on(async move {
                match Box::pin(dispatch(command, as_json, no_wake)).await {
                    Ok(exit_code) => exit_code,
                    Err(err) => report_dispatch_error(&err, as_json),
                }
            })
        })
        .expect("failed to spawn mused main thread");

    let code = handle.join().unwrap_or(EXIT_ERROR);
    std::process::exit(code);
}

async fn dispatch(command: Commands, as_json: bool, no_wake: bool) -> Result<i32, MusedError> {
    match command {
        Commands::Login(args) => cmd_login(args, as_json).await,
        Commands::Desktop { action } => match action {
            DesktopAction::Permissions {
                request,
                open_settings,
                wait,
            } => {
                let args = mused_acp::desktop::PermissionRequestArgs::from_cli_flags(
                    request,
                    open_settings,
                    wait,
                )?;
                let desktop = mused_acp::desktop::BuiltInDesktop::new(None);
                let mut report = desktop.evaluate_permissions(&args).await?;
                if report.os == "macos" {
                    let warning =
                        mused_acp::desktop::MACOS_CLI_HOST_ATTRIBUTION_WARNING.to_string();
                    if !report.warnings.contains(&warning) {
                        report.warnings.push(warning);
                    }
                }
                let payload = report.to_json_value();
                emit(payload, as_json, |_| report.format_markdown(true));
                Ok(EXIT_OK)
            }
        },
        Commands::Logout => cmd_logout(as_json),
        Commands::Refresh => {
            let paths = resolve_paths(None);
            let res = refresh_cookies(&paths, None, None).await?;
            let val = serde_json::to_value(&res).unwrap_or_else(|_| json!({"ok": true}));
            emit(val, as_json, format_refresh_text);
            Ok(EXIT_OK)
        }
        Commands::Doctor => {
            let client = MuseClient::new(None, false, Duration::from_secs(60));
            let res = client.status(true, true).await;
            client.close().await;
            let code = if res.get("authenticated").and_then(|v| v.as_bool()) != Some(true) {
                EXIT_AUTH
            } else if res.get("vm_status").and_then(|v| v.as_str()) == Some("sleeping") {
                EXIT_VM_UNAVAILABLE
            } else if res.get("ok").and_then(|v| v.as_bool()) != Some(true) {
                EXIT_ERROR
            } else {
                EXIT_OK
            };
            emit(res, as_json, format_doctor_text);
            Ok(code)
        }
        Commands::Usage => {
            let client = MuseClient::new(None, false, Duration::from_secs(60));
            let (usage_res, disk_opt) = tokio::join!(client.usage(), client.disk_info_if_awake());
            let info = usage_res?;
            client.close().await;
            let mut val = serde_json::to_value(&info).unwrap_or_else(|_| json!({}));
            if let (Some(obj), Some(disk)) = (val.as_object_mut(), disk_opt) {
                obj.insert(
                    "disk".to_string(),
                    serde_json::to_value(disk).unwrap_or(Value::Null),
                );
            }
            emit(val, as_json, format_usage_text);
            Ok(EXIT_OK)
        }
        Commands::Activity {
            watch,
            interval,
            limit,
        } => {
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let sleep_dur = Duration::from_secs_f64(interval.max(2.0));
            let mut tick = 0usize;
            loop {
                let snap = client.activity(limit.max(1)).await?;
                let val = serde_json::to_value(&snap).unwrap_or_else(|_| json!({}));
                if !watch {
                    client.close().await;
                    emit(val, as_json, format_activity_text);
                    return Ok(EXIT_OK);
                }
                if tick > 0 && !as_json {
                    write_stdout_line("\n---");
                }
                emit(val, as_json, format_activity_text);
                tick += 1;
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {
                        client.close().await;
                        return Ok(EXIT_OK);
                    }
                    _ = tokio::time::sleep(sleep_dur) => {}
                }
            }
        }
        Commands::Wake { no_wait, timeout } => {
            let client = MuseClient::new(None, false, Duration::from_secs(60));
            let res = client
                .wake(!no_wait, Some(Duration::from_secs_f64(timeout.max(0.1))))
                .await?;
            client.close().await;
            emit(res, as_json, format_wake_text);
            Ok(EXIT_OK)
        }
        Commands::Browser {
            task_id,
            takeover,
            release,
            takeover_id,
            stop,
            open,
        } => {
            let client = Arc::new(MuseClient::new(None, !no_wake, Duration::from_secs(60)));
            if stop {
                let res = client.browser_task_stop(&task_id).await?;
                client.close().await;
                emit(res, as_json, |_| format!("Browser task {task_id} stopped."));
                return Ok(EXIT_OK);
            }
            if release {
                let mut tid = takeover_id;
                if tid.is_none() {
                    if let Ok(state) = client.browser_task_get(&task_id).await {
                        tid = state
                            .get("lease")
                            .and_then(|l| l.get("takeover_id"))
                            .and_then(|v| v.as_str())
                            .map(str::to_string);
                    }
                }
                let res = client
                    .browser_task_release(&task_id, tid.as_deref())
                    .await?;
                client.close().await;
                emit(res, as_json, |_| {
                    format!("Handed browser control back to Muse for {task_id}.")
                });
                return Ok(EXIT_OK);
            }
            if takeover {
                let _ = client.browser_task_present(&task_id, None).await;
                let res = client.browser_task_takeover(&task_id, None).await?;
                client.close().await;
                emit(res, as_json, |v| {
                    let tid = v
                        .get("lease")
                        .and_then(|l| l.get("takeover_id"))
                        .and_then(|x| x.as_str())
                        .unwrap_or("");
                    if tid.is_empty() {
                        format!("Took control of browser task {task_id}.")
                    } else {
                        format!("Took control of browser task {task_id} (takeover_id: {tid}).")
                    }
                });
                return Ok(EXIT_OK);
            }

            let backend = Arc::new(MuseClientLiveBrowserBackend::new(Arc::clone(&client)));
            let server = LiveBrowserServer::start(backend).await?;
            let url = server.viewer_url(&task_id);
            let payload = json!({
                "ok": true,
                "task_id": task_id,
                "url": url,
                "listen": server.addr().to_string(),
            });
            emit(payload, as_json, |v| {
                format!(
                    "Muse VM Live Browser ready for {}\nOpen in browser: {}\nPress Ctrl-C to stop.",
                    v.get("task_id").and_then(|x| x.as_str()).unwrap_or(""),
                    v.get("url").and_then(|x| x.as_str()).unwrap_or("")
                )
            });
            if open {
                open_url_in_system_browser(&url);
            }
            let _ = tokio::signal::ctrl_c().await;
            server.shutdown().await;
            client.close().await;
            Ok(EXIT_OK)
        }
        Commands::Update {
            check,
            force,
            canary,
            stable,
            target_version,
        } => {
            if canary && stable {
                return Err(MusedError::Validation(
                    "Cannot combine --canary and --stable.".into(),
                ));
            }
            let opts = mused_core::UpdateOptions {
                check_only: check,
                canary,
                target_version,
                force,
                github_token: std::env::var("GITHUB_TOKEN")
                    .ok()
                    .filter(|s| !s.trim().is_empty()),
                ..mused_core::UpdateOptions::default()
            };

            let progress_cb: Option<mused_core::ProgressCallback> = if !as_json && !check {
                let is_tty = io::stderr().is_terminal();
                let last_pct = Arc::new(AtomicI32::new(-1));
                Some(Arc::new(move |downloaded: u64, total: Option<u64>| {
                    let pct: u8 = match total {
                        Some(t) if t > 0 => ((downloaded.saturating_mul(100)) / t).min(100) as u8,
                        _ => 0,
                    };
                    let prev = last_pct.swap(pct as i32, Ordering::Relaxed);
                    if prev == pct as i32 {
                        return;
                    }
                    let line = render_ascii_progress_bar(pct, 24, Some("Downloading"));
                    let mut err = io::stderr();
                    if is_tty {
                        let suffix = if pct >= 100 { "\n" } else { "" };
                        let _ = write!(err, "\r{line}{suffix}");
                        let _ = err.flush();
                    } else if pct == 0 || pct == 100 {
                        let _ = writeln!(err, "{line}");
                    }
                }))
            } else {
                None
            };

            // Explicit-only updater invocation: never called from any other subcommand.
            let res = mused_core::run_update(opts, progress_cb).await?;
            let val = serde_json::to_value(&res).unwrap_or_else(|_| json!({}));
            emit(val, as_json, format_update_text);
            Ok(EXIT_OK)
        }
        Commands::Acp {
            mode,
            login,
            append_prompt,
        } => {
            if login {
                return cmd_login(
                    LoginArgs {
                        timeout: 300.0,
                        ..LoginArgs::default()
                    },
                    as_json,
                )
                .await;
            }
            let default_mode = mode
                .map(|m| m.as_str().to_string())
                .or_else(|| {
                    std::env::var("MUSED_DEFAULT_MODE")
                        .ok()
                        .filter(|s| !s.trim().is_empty())
                })
                .unwrap_or_else(|| "ask".to_string());
            let config = AcpServerConfig {
                default_mode,
                no_wake,
                append_prompt,
            };
            let client = Arc::new(MuseClient::new(None, !no_wake, Duration::from_secs(60)));
            run_acp_stdio(config, client).await?;
            Ok(EXIT_OK)
        }
        Commands::Mcp {
            transport,
            host,
            port,
            token,
            allow_unauthenticated,
            enable_raw,
            allow_any_path,
        } => {
            let effective_token = token
                .or_else(|| std::env::var("MUSED_MCP_TOKEN").ok())
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty());
            let effective_raw = enable_raw || env_bool("MUSED_MCP_ENABLE_RAW", false, None);
            let effective_any_path =
                allow_any_path || env_bool("MUSED_MCP_ALLOW_ANY_PATH", false, None);
            let paths = resolve_paths(None);
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));

            let config = McpServerConfig {
                transport: transport.into(),
                host,
                port,
                token: effective_token,
                allow_unauthenticated,
                enable_raw: effective_raw,
                allow_any_path: effective_any_path,
                cwd,
                download_dir: paths.download_dir,
            };
            let client = Arc::new(MuseClient::new(None, !no_wake, Duration::from_secs(60)));
            serve_mcp(config, client).await?;
            Ok(EXIT_OK)
        }
        Commands::Threads(args) => {
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = match args.action {
                None => {
                    let items = client.threads(args.archived, args.limit).await?;
                    emit(Value::Array(items), as_json, |v| {
                        format_threads_text(v.as_array().map(|a| a.as_slice()).unwrap_or(&[]))
                    });
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::List { archived, limit }) => {
                    let items = client
                        .threads(archived || args.archived, limit.or(args.limit))
                        .await?;
                    emit(Value::Array(items), as_json, |v| {
                        format_threads_text(v.as_array().map(|a| a.as_slice()).unwrap_or(&[]))
                    });
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::Create { title }) => {
                    let r = client.thread_create(title.as_deref()).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::Rename { session_id, title }) => {
                    let r = client.thread_rename(&session_id, &title).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::Pin { session_id }) => {
                    let r = client.thread_pin(&session_id, true).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::Unpin { session_id }) => {
                    let r = client.thread_pin(&session_id, false).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::Archive { session_id }) => {
                    let r = client.thread_archive(&session_id, true).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::Unarchive { session_id }) => {
                    let r = client.thread_archive(&session_id, false).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                Some(ThreadsAction::Delete { session_id }) => {
                    let r = client.thread_delete(&session_id).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
            };
            client.close().await;
            res
        }
        Commands::Send {
            message,
            session_id,
            files,
            images,
            timeout,
            no_wait,
            no_download,
            download_dir,
        } => {
            if message.trim().is_empty() && files.is_empty() && images.is_empty() {
                return Err(MusedError::Validation(
                    "Provide a message or at least one --file / --image.".into(),
                ));
            }
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let opts = SendOptions {
                session_id,
                files,
                images,
                timeout: Duration::from_secs_f64(timeout.max(0.0)),
                wait: !no_wait,
                download_media: !no_download,
                download_dir,
                ..SendOptions::default()
            };
            let res = client.send(&message, opts).await?;
            client.close().await;
            emit(res, as_json, format_send_text);
            Ok(EXIT_OK)
        }
        Commands::History {
            session_id,
            thread_flag,
            limit,
        } => {
            let sid = thread_flag.or(session_id);
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let events = client.history(sid.as_deref(), limit).await?;
            client.close().await;
            emit(Value::Array(events), as_json, |v| {
                format_history_text(v.as_array().map(|a| a.as_slice()).unwrap_or(&[]))
            });
            Ok(EXIT_OK)
        }
        Commands::Memory { action } => {
            let Some(action) = action else {
                return Err(MusedError::Validation(
                    "Specify a memory action: 'mused memory search <query>' or 'mused memory get <path>'.".into(),
                ));
            };
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = match action {
                MemoryAction::Search { query, limit } => {
                    client.memory_search(&query, limit).await?
                }
                MemoryAction::Get {
                    path,
                    start_line,
                    end_line,
                } => client.memory_get(&path, start_line, end_line).await?,
            };
            client.close().await;
            emit(res, as_json, format_memory_text);
            Ok(EXIT_OK)
        }
        Commands::Tasks { action } => {
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = match action.unwrap_or(TasksAction::List) {
                TasksAction::List => {
                    let r = client.tasks().await?;
                    emit(r, as_json, format_tasks_text);
                    Ok(EXIT_OK)
                }
                TasksAction::Runs { job_id, limit } => {
                    let r = client.task_runs(job_id.as_deref(), limit).await?;
                    emit(r, as_json, format_task_runs_text);
                    Ok(EXIT_OK)
                }
                TasksAction::Delete { job_id } => {
                    let r = client.task_delete(&job_id).await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
            };
            client.close().await;
            res
        }
        Commands::Permissions { action } => {
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = match action.unwrap_or(PermissionsAction::List) {
                PermissionsAction::List => {
                    let r = client.permissions_list().await?;
                    emit(r, as_json, |v| format_permissions_text(v, "rules"));
                    Ok(EXIT_OK)
                }
                PermissionsAction::Approvals { history } => {
                    let r = client.permissions_approvals(history).await?;
                    emit(r, as_json, |v| format_permissions_text(v, "approvals"));
                    Ok(EXIT_OK)
                }
                PermissionsAction::Approve {
                    approval_id,
                    decision,
                    decision_flag,
                    scope,
                    note,
                } => {
                    let dec = decision_flag
                        .or(decision)
                        .unwrap_or_else(|| "allow_once".to_string());
                    let r = client
                        .permissions_decide(&approval_id, &dec, scope.as_deref(), note.as_deref())
                        .await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                PermissionsAction::Revoke {
                    rule_id,
                    rule_id_flag,
                    domain,
                } => {
                    let rid = rule_id_flag.or(rule_id);
                    if rid.is_none() && domain.is_none() {
                        return Err(MusedError::Validation(
                            "Specify a rule ID or --domain to revoke.".into(),
                        ));
                    }
                    let r = client
                        .permissions_revoke(rid.as_deref(), domain.as_deref())
                        .await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
                PermissionsAction::Reset => {
                    let r = client.permissions_reset().await?;
                    emit(r, as_json, format_generic_text);
                    Ok(EXIT_OK)
                }
            };
            client.close().await;
            res
        }
        Commands::Files { path } => {
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = client.files(&path).await?;
            client.close().await;
            emit(res, as_json, format_files_text);
            Ok(EXIT_OK)
        }
        Commands::Upload {
            local_path,
            remote_path,
            no_overwrite,
        } => {
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = client
                .upload(&local_path, remote_path.as_deref(), !no_overwrite)
                .await?;
            client.close().await;
            emit(res, as_json, |v| format_transfer_text(v, "upload"));
            Ok(EXIT_OK)
        }
        Commands::Download {
            remote_path,
            dest_path,
            output,
        } => {
            let dest = output.or(dest_path);
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = client.download(&remote_path, dest.as_deref(), None).await?;
            client.close().await;
            emit(res, as_json, |v| format_transfer_text(v, "download"));
            Ok(EXIT_OK)
        }
        Commands::Config {
            model,
            thought_level,
        } => {
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let res = if model.is_some() || thought_level.is_some() {
                client
                    .config_update(model.as_deref(), thought_level.as_deref(), None)
                    .await?
            } else {
                client.config_get().await?
            };
            client.close().await;
            emit(res, as_json, format_config_text);
            Ok(EXIT_OK)
        }
        Commands::Skills(args) => {
            let cwd = std::env::current_dir().ok();
            match args.action {
                None => cmd_skills_list(&args.extra_dirs, as_json),
                Some(SkillsAction::List { extra_dirs }) => {
                    let mut all_dirs = args.extra_dirs;
                    all_dirs.extend(extra_dirs);
                    cmd_skills_list(&all_dirs, as_json)
                }
                Some(SkillsAction::Sync { names, .. }) => {
                    let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
                    let gw = client.gateway(None, None).await?;
                    let wanted = if names.is_empty() {
                        None
                    } else {
                        Some(names.as_slice())
                    };
                    let res = sync_skills_to_vm(&gw, cwd.as_deref(), wanted, None).await?;
                    client.close().await;
                    let code = if res.get("ok").and_then(|v| v.as_bool()).unwrap_or(true) {
                        EXIT_OK
                    } else {
                        EXIT_ERROR
                    };
                    emit(res, as_json, format_skills_text);
                    Ok(code)
                }
            }
        }
        Commands::PushCwd {
            directory,
            remote_root,
            force,
            max_mb,
            dry_run,
        } => {
            let target_dir = match directory {
                Some(d) => d,
                None => std::env::current_dir()?,
            };
            let max_bytes = max_mb.map(|mb| (mb.max(0.0) * 1024.0 * 1024.0) as u64);

            if dry_run {
                let resolved = target_dir.canonicalize().map_err(|e| {
                    MusedError::Validation(format!(
                        "directory not found {}: {e}",
                        target_dir.display()
                    ))
                })?;
                if !is_syncable_project_dir(&resolved, None) {
                    return Err(MusedError::Validation(format!(
                        "directory is not a syncable project workspace: {}",
                        resolved.display()
                    )));
                }
                let cap = max_bytes.unwrap_or_else(|| get_auto_push_max_bytes(None));
                let scanned = scan_workspace_preview(&resolved, cap, cap)?;
                let total_bytes: u64 = scanned.iter().map(|f| f.size).sum();
                let preview = json!({
                    "ok": true,
                    "dry_run": true,
                    "cwd": resolved.display().to_string(),
                    "total_files": scanned.len(),
                    "total_bytes": total_bytes,
                    "files": scanned.iter().map(|f| json!({
                        "path": f.path,
                        "size": f.size,
                    })).collect::<Vec<_>>()
                });
                emit(preview, as_json, format_push_cwd_dry_run_text);
                return Ok(EXIT_OK);
            }

            let paths = resolve_paths(None);
            let store = WorkspaceStateStore::new(paths.workspaces_file);
            let client = MuseClient::new(None, !no_wake, Duration::from_secs(60));
            let gw = client.gateway(None, None).await?;
            let res = push_cwd_to_vm(
                &gw,
                &target_dir,
                Some(&store),
                remote_root.as_deref(),
                max_bytes,
                force,
                None,
            )
            .await?;
            client.close().await;
            let code = if res.get("ok").and_then(|v| v.as_bool()).unwrap_or(true) {
                EXIT_OK
            } else {
                EXIT_ERROR
            };
            emit(res, as_json, format_push_cwd_text);
            Ok(code)
        }
    }
}

async fn cmd_login(args: LoginArgs, as_json: bool) -> Result<i32, MusedError> {
    let verify = !args.no_verify;

    if let Some(path) = args.from_file {
        let raw = fs::read_to_string(&path)?;
        let res = login_manual(&raw, verify, None).await?;
        let val = serde_json::to_value(&res).unwrap_or_else(|_| json!({"ok": true}));
        emit(val, as_json, format_login_text);
        return Ok(EXIT_OK);
    }

    if args.manual || args.stdin {
        if args.manual && !args.stdin && io::stdin().is_terminal() {
            eprintln!(
                "Warning: cookies pasted into an interactive terminal may remain visible in your terminal scrollback. To avoid that, use 'mused login --from-file <path>' or pipe cookies to 'mused login --stdin'."
            );
            eprintln!(
                "Paste a Muse Cookie header, Copy as cURL, Netscape cookies.txt, or JSON cookie export, then press Ctrl-D (Ctrl-Z on Windows):"
            );
        }
        let mut raw = String::new();
        io::stdin().read_to_string(&mut raw)?;
        let res = login_manual(&raw, verify, None).await?;
        let val = serde_json::to_value(&res).unwrap_or_else(|_| json!({"ok": true}));
        emit(val, as_json, format_login_text);
        return Ok(EXIT_OK);
    }

    let on_status: Option<mused_core::auth::StatusCallback> = if as_json {
        None
    } else {
        Some(Arc::new(|msg: &str| {
            eprintln!("{msg}");
        }))
    };

    let opts = CdpLoginOptions {
        browser_path: args.browser,
        cdp_url: args.cdp_url,
        attach_existing: !args.no_attach,
        timeout: Duration::from_secs_f64(args.timeout.max(1.0)),
        verify,
        env: None,
        on_status,
        base_url_override: None,
    };

    match login_via_cdp(opts).await {
        Ok(res) => {
            let val = serde_json::to_value(&res).unwrap_or_else(|_| json!({"ok": true}));
            emit(val, as_json, format_login_text);
            Ok(EXIT_OK)
        }
        Err(err @ (MusedError::HeadlessEnvironment(_) | MusedError::BrowserNotFound(_))) => {
            if !as_json && io::stdin().is_terminal() {
                eprintln!("{err}");
                eprintln!(
                    "Falling back to manual cookie import. Paste a Cookie header, Copy as cURL, Netscape cookies.txt, or JSON cookie export, then press Ctrl-D (or leave empty to cancel):"
                );
                let mut raw = String::new();
                io::stdin().read_to_string(&mut raw)?;
                if !raw.trim().is_empty() {
                    let res = login_manual(&raw, verify, None).await?;
                    let val = serde_json::to_value(&res).unwrap_or_else(|_| json!({"ok": true}));
                    emit(val, as_json, format_login_text);
                    return Ok(EXIT_OK);
                }
            }
            Err(MusedError::Auth(format!(
                "{err} Run 'mused login --manual', 'mused login --from-file <path>', or pipe cookies to 'mused login --stdin'."
            )))
        }
        Err(other) => Err(other),
    }
}

fn open_url_in_system_browser(url: &str) {
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open").arg(url).spawn();
    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let _ = std::process::Command::new("xdg-open").arg(url).spawn();
}

#[cfg(test)]
mod write_json_pretty_tests {
    use super::*;

    #[test]
    fn bytes_match_unbuffered_pretty_plus_newline() {
        let data = json!({"skills": [{"name": "a", "path": "/tmp/a/SKILL.md"}, {"name": "b", "path": "/tmp/b/SKILL.md"}], "ok": true});
        let mut buffered = Vec::new();
        write_json_pretty(&mut buffered, &data).unwrap();
        let mut plain = Vec::new();
        serde_json::to_writer_pretty(&mut plain, &data).unwrap();
        writeln!(plain).unwrap();
        assert_eq!(buffered, plain);
    }

    #[test]
    fn broken_pipe_kind_surfaces_at_flush() {
        struct BrokenPipe;
        impl Write for BrokenPipe {
            fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            }
            fn flush(&mut self) -> io::Result<()> {
                Err(io::Error::from(io::ErrorKind::BrokenPipe))
            }
        }
        // Small payload stays in the buffer until the final flush;
        // the error kind must still be BrokenPipe for the exit contract.
        let err = write_json_pretty(BrokenPipe, &json!({"ok": true})).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }
}
