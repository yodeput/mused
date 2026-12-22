"""Plain-text argparse CLI entrypoint for `mused`."""

from __future__ import annotations

import argparse
import inspect
import logging
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, NoReturn

from mused import __version__
from mused.cli.formatters import (
    format_config_text,
    format_doctor_text,
    format_files_text,
    format_generic_text,
    format_history_text,
    format_json,
    format_login_text,
    format_logout_text,
    format_memory_text,
    format_permissions_text,
    format_push_cwd_dry_run_text,
    format_push_cwd_text,
    format_send_text,
    format_skills_text,
    format_task_runs_text,
    format_tasks_text,
    format_threads_text,
    format_transfer_text,
    format_update_text,
    format_usage_text,
    format_wake_text,
)
from mused.core.auth import (
    BrowserNotFoundError,
    HeadlessEnvironmentError,
    login_manual,
    login_via_cdp,
    logout,
)
from mused.core.client import MuseClient
from mused.core.config import resolve_paths
from mused.core.gateway import AuthError, GatewayError, VMUnavailableError

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_AUTH = 2
EXIT_VM_UNAVAILABLE = 5


class _CliArgumentError(Exception):
    """Raised on invalid CLI syntax so exit code stays 1 (not argparse's default 2)."""


class _MusedArgumentParser(argparse.ArgumentParser):
    """ArgumentParser whose parse errors map to exit code 1 instead of 2."""

    def error(self, message: str) -> NoReturn:
        raise _CliArgumentError(message)


def _help_banner() -> str:
    return (
        f"mused {__version__} - Unofficial muse ACP & MCP Server for personal Muse (muse.ai) cloud agents\n"
        "\n"
        "Usage: mused <command> [options]\n"
        "\n"
        "Auth & diagnostics:\n"
        "  login       Sign in to Muse via browser or manual cookie import\n"
        "  logout      Remove the saved Muse session\n"
        "  doctor      Check authentication, session info, usage summary, and Muse VM health\n"
        "  usage       Show Muse plan, quota usage, reset countdown, and additional token balance\n"
        "  wake        Wake a sleeping Muse cloud VM\n"
        "  update      Check for and install mused updates (explicit only)\n"
        "\n"
        "Servers:\n"
        "  acp         Run the ACP v1 server over stdio (Zed, T3 Code, JetBrains, Neovim)\n"
        "  mcp         Run the general MCP server (stdio default, or streamable-http/sse)\n"
        "\n"
        "Muse workspace & chat:\n"
        "  threads     List, create, rename, pin, archive, or delete Muse threads\n"
        "  send        Send a message (with optional files/images) to a Muse thread\n"
        "  history     Read messages from a Muse thread\n"
        "  memory      Search or read Muse long-term memory entries\n"
        "  tasks       List scheduled Muse tasks, inspect runs, or delete a job\n"
        "  permissions List/revoke Muse Sentinel egress rules or decide pending approvals\n"
        "  files       List files inside the Muse VM workspace\n"
        "  upload      Upload a local file to the Muse VM\n"
        "  download    Download a file or media artifact from the Muse VM\n"
        "  config      Show or update Muse model and reasoning effort\n"
        "  skills      List or sync local SKILL.md skills to the Muse VM\n"
        "  push-cwd    Upload a local project directory to the Muse VM\n"
        "\n"
        "Global options:\n"
        "  --json      Emit machine-readable JSON output\n"
        "  --verbose   Enable debug logging to stderr\n"
        "  --no-wake   Do not automatically wake a sleeping Muse VM\n"
        "  --version   Show version and exit"
    )


def _configure_logging(*, verbose: bool, stderr_only: bool = False) -> None:
    level = logging.DEBUG if verbose else logging.WARNING
    if verbose or stderr_only:
        logging.basicConfig(
            level=level,
            stream=sys.stderr,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
            force=True,
        )


def _emit(data: Any, plain_text: str, *, as_json: bool) -> None:
    if as_json:
        print(format_json(data))
    else:
        print(plain_text)


def _emit_error(message: str, *, code: str, as_json: bool) -> None:
    if as_json:
        print(format_json({"ok": False, "error": message, "code": code}))
    else:
        print(f"Error: {message}", file=sys.stderr)


def _make_common_parent() -> argparse.ArgumentParser:
    parent = argparse.ArgumentParser(add_help=False)
    parent.add_argument(
        "--json",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Emit machine-readable JSON output",
    )
    parent.add_argument(
        "--verbose",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Enable debug logging to stderr",
    )
    parent.add_argument(
        "--no-wake",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Fail with exit code 5 instead of automatically waking a sleeping Muse VM",
    )
    return parent


def _build_parser() -> _MusedArgumentParser:
    common = _make_common_parent()
    parser = _MusedArgumentParser(
        prog="mused",
        add_help=True,
        parents=[common],
        description=f"mused {__version__} - Unofficial muse ACP & MCP Server for personal Muse (muse.ai) cloud agents",
    )
    parser.add_argument(
        "--version",
        action="store_true",
        default=False,
        help="Show version and exit",
    )

    sub = parser.add_subparsers(dest="command")

    # -- Auth & diagnostics ------------------------------------------------
    p_login = sub.add_parser(
        "login",
        parents=[common],
        help="Sign in to Muse via browser or manual cookie import",
    )
    p_login.add_argument("--manual", action="store_true", help="Import cookies manually via stdin")
    p_login.add_argument("--from-file", dest="from_file", help="Read manual cookie input from a file")
    p_login.add_argument("--stdin", action="store_true", help="Read manual cookie input from stdin")
    p_login.add_argument("--browser", help="Path to a Chromium-based browser executable (forces isolated launch)")
    p_login.add_argument(
        "--cdp-url",
        dest="cdp_url",
        help="Connect to an already-running browser DevTools endpoint (e.g. http://127.0.0.1:9222)",
    )
    p_login.add_argument(
        "--no-attach",
        dest="no_attach",
        action="store_true",
        help="Always launch an isolated Chromium window instead of attaching to a running browser",
    )
    p_login.add_argument(
        "--timeout",
        type=float,
        default=300.0,
        help="Browser sign-in timeout in seconds (default: 300)",
    )
    p_login.add_argument(
        "--no-verify",
        action="store_true",
        help="Skip live verification against muse.ai/api/auth/check",
    )

    sub.add_parser("logout", parents=[common], help="Remove the saved Muse session")
    sub.add_parser(
        "doctor",
        parents=[common],
        help="Check authentication, session info, usage summary, and Muse VM health",
    )
    sub.add_parser(
        "usage",
        parents=[common],
        help="Show Muse plan, quota usage, reset countdown, and additional token balance",
    )

    p_wake = sub.add_parser("wake", parents=[common], help="Wake a sleeping Muse cloud VM")
    p_wake.add_argument(
        "--no-wait",
        action="store_true",
        help="Send wake request without waiting for the VM to come online",
    )
    p_wake.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="Maximum seconds to wait for the VM to become ready (default: 60)",
    )

    p_update = sub.add_parser(
        "update",
        parents=[common],
        help="Check for and install mused updates (explicit only)",
    )
    p_update.add_argument(
        "-c",
        "--check",
        action="store_true",
        help="Check for updates without installing",
    )
    p_update.add_argument(
        "-f",
        "--force",
        action="store_true",
        help="Reinstall even if already on the latest version",
    )
    p_update.add_argument(
        "--canary",
        action="store_true",
        help="Switch update channel to canary (main branch) and update",
    )
    p_update.add_argument(
        "--stable",
        action="store_true",
        help="Switch update channel to stable (latest release) and update",
    )
    p_update.add_argument(
        "--version",
        dest="target_version",
        help="Install a specific GitHub Release tag (e.g. v0.1.0)",
    )

    # -- Servers -----------------------------------------------------------
    p_acp = sub.add_parser(
        "acp",
        parents=[common],
        help="Run the ACP v1 server over stdio (Zed, T3 Code, JetBrains, Neovim)",
    )
    p_acp.add_argument(
        "--mode",
        choices=("ask", "auto_edits", "full_auto"),
        default=None,
        help="Default ACP permission mode (default: ask)",
    )
    p_acp.add_argument(
        "--login",
        action="store_true",
        help="Sign in to Muse via browser or manual cookie import (ACP terminal auth helper)",
    )

    p_mcp = sub.add_parser(
        "mcp",
        parents=[common],
        help="Run the general MCP server (stdio default, or streamable-http/sse)",
    )
    p_mcp.add_argument(
        "--transport",
        choices=("stdio", "streamable-http", "sse"),
        default="stdio",
        help="MCP transport mode (default: stdio)",
    )
    p_mcp.add_argument(
        "--host",
        default="127.0.0.1",
        help="Bind host for HTTP/SSE transport (default: 127.0.0.1)",
    )
    p_mcp.add_argument(
        "--port",
        type=int,
        default=8765,
        help="Bind port for HTTP/SSE transport (default: 8765)",
    )
    p_mcp.add_argument(
        "--token",
        default=None,
        help="Bearer token for HTTP/SSE transport (or set MUSED_MCP_TOKEN)",
    )
    p_mcp.add_argument(
        "--allow-unauthenticated",
        action="store_true",
        help="Allow binding non-loopback HTTP/SSE without a bearer token",
    )
    p_mcp.add_argument(
        "--enable-raw",
        action="store_true",
        help="Enable the muse_raw gateway route tool (disabled by default)",
    )
    p_mcp.add_argument(
        "--allow-any-path",
        action="store_true",
        help=(
            "Allow muse_upload/muse_send/muse_download to use any local path "
            "(default: confined to the working directory and the mused download directory; "
            "or set MUSED_MCP_ALLOW_ANY_PATH=1)"
        ),
    )

    # -- Threads -----------------------------------------------------------
    p_threads = sub.add_parser(
        "threads",
        parents=[common],
        help="List, create, rename, pin, archive, or delete Muse threads",
    )
    p_threads.add_argument(
        "--archived",
        "--include-archived",
        dest="archived",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Include archived threads",
    )
    p_threads.add_argument(
        "--limit",
        type=int,
        default=argparse.SUPPRESS,
        help="Limit number of threads returned",
    )
    threads_sub = p_threads.add_subparsers(dest="threads_action")

    p_th_list = threads_sub.add_parser("list", parents=[common], help="List Muse threads")
    p_th_list.add_argument(
        "--archived",
        "--include-archived",
        dest="archived",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Include archived threads",
    )
    p_th_list.add_argument(
        "--limit",
        type=int,
        default=argparse.SUPPRESS,
        help="Limit number of threads returned",
    )

    p_th_create = threads_sub.add_parser("create", parents=[common], help="Create a new thread")
    p_th_create.add_argument("title", nargs="?", default=None, help="Optional thread title")

    p_th_rename = threads_sub.add_parser("rename", parents=[common], help="Rename a thread")
    p_th_rename.add_argument("session_id", help="Thread session ID")
    p_th_rename.add_argument("title", help="New thread title")

    for action_name, help_text in (
        ("pin", "Pin a thread"),
        ("unpin", "Unpin a thread"),
        ("archive", "Archive a thread"),
        ("unarchive", "Unarchive a thread"),
        ("delete", "Delete a thread"),
    ):
        p_act = threads_sub.add_parser(action_name, parents=[common], help=help_text)
        p_act.add_argument("session_id", help="Thread session ID")

    # -- Send & history ----------------------------------------------------
    p_send = sub.add_parser(
        "send",
        parents=[common],
        help="Send a message (with optional files/images) to a Muse thread",
    )
    p_send.add_argument("message", nargs="?", default="", help="Message text to send")
    p_send.add_argument(
        "-t",
        "--thread",
        "--session-id",
        dest="session_id",
        default=None,
        help="Target Muse thread session ID",
    )
    p_send.add_argument(
        "-f",
        "--file",
        dest="files",
        action="append",
        default=None,
        help="Local file to upload and attach (repeatable)",
    )
    p_send.add_argument(
        "-i",
        "--image",
        dest="images",
        action="append",
        default=None,
        help="Local image to upload and attach (repeatable)",
    )
    p_send.add_argument(
        "--timeout",
        type=float,
        default=120.0,
        help="Seconds to wait for Muse reply (default: 120)",
    )
    p_send.add_argument(
        "--no-wait",
        action="store_true",
        help="Return immediately without waiting for the reply",
    )
    p_send.add_argument(
        "--no-download",
        action="store_true",
        help="Do not automatically download reply media/files",
    )
    p_send.add_argument(
        "--download-dir",
        default=None,
        help="Destination directory for downloaded reply media",
    )

    p_history = sub.add_parser(
        "history",
        parents=[common],
        help="Read messages from a Muse thread",
    )
    p_history.add_argument("session_id", nargs="?", default=None, help="Optional thread session ID")
    p_history.add_argument(
        "-t",
        "--thread",
        "--session-id",
        dest="thread_flag",
        default=None,
        help="Target Muse thread session ID",
    )
    p_history.add_argument(
        "--limit",
        type=int,
        default=20,
        help="Maximum number of history events to return (default: 20)",
    )

    # -- Memory ------------------------------------------------------------
    p_memory = sub.add_parser(
        "memory",
        parents=[common],
        help="Search or read Muse long-term memory entries",
    )
    mem_sub = p_memory.add_subparsers(dest="memory_action")

    p_mem_search = mem_sub.add_parser("search", parents=[common], help="Search Muse memory")
    p_mem_search.add_argument("query", help="Search query")
    p_mem_search.add_argument("--limit", type=int, default=None, help="Maximum results")

    p_mem_get = mem_sub.add_parser("get", parents=[common], help="Read a Muse memory entry")
    p_mem_get.add_argument("path", help="Memory entry path")
    p_mem_get.add_argument("--start-line", type=int, default=None, help="Start line (1-based)")
    p_mem_get.add_argument("--end-line", type=int, default=None, help="End line (1-based)")

    # -- Tasks -------------------------------------------------------------
    p_tasks = sub.add_parser(
        "tasks",
        parents=[common],
        help="List scheduled Muse tasks, inspect runs, or delete a job",
    )
    tasks_sub = p_tasks.add_subparsers(dest="tasks_action")

    tasks_sub.add_parser("list", parents=[common], help="List scheduled tasks")

    p_task_runs = tasks_sub.add_parser("runs", parents=[common], help="Inspect recent task runs")
    p_task_runs.add_argument("job_id", nargs="?", default=None, help="Optional job ID filter")
    p_task_runs.add_argument("--limit", type=int, default=None, help="Maximum runs to return")

    p_task_delete = tasks_sub.add_parser("delete", parents=[common], help="Delete a scheduled task")
    p_task_delete.add_argument("job_id", help="Scheduled task job ID")

    # -- Permissions -------------------------------------------------------
    p_perms = sub.add_parser(
        "permissions",
        parents=[common],
        help="List/revoke Muse Sentinel egress rules or decide pending approvals",
    )
    perms_sub = p_perms.add_subparsers(dest="permissions_action")

    perms_sub.add_parser("list", parents=[common], help="List active Sentinel egress rules")

    p_approvals = perms_sub.add_parser(
        "approvals",
        parents=[common],
        help="List pending Sentinel egress approvals",
    )
    p_approvals.add_argument(
        "--history",
        action="store_true",
        help="Show historical approval decisions instead of pending approvals",
    )

    p_approve = perms_sub.add_parser(
        "approve",
        parents=[common],
        help="Approve or reject a pending Sentinel egress approval",
    )
    p_approve.add_argument("approval_id", help="Approval ID")
    p_approve.add_argument(
        "decision",
        nargs="?",
        default=None,
        help="Decision value (default: allow_once)",
    )
    p_approve.add_argument("--decision", dest="decision_flag", default=None, help="Decision value")
    p_approve.add_argument("--scope", default=None, help="Optional approval scope")
    p_approve.add_argument("--note", default=None, help="Optional decision note")

    p_revoke = perms_sub.add_parser(
        "revoke",
        parents=[common],
        help="Revoke a Sentinel egress permission rule",
    )
    p_revoke.add_argument("rule_id", nargs="?", default=None, help="Rule ID to revoke")
    p_revoke.add_argument("--rule-id", dest="rule_id_flag", default=None, help="Rule ID to revoke")
    p_revoke.add_argument("--domain", default=None, help="Domain to revoke")

    perms_sub.add_parser("reset", parents=[common], help="Reset Sentinel egress permissions")

    # -- Files, upload & download ------------------------------------------
    p_files = sub.add_parser(
        "files",
        parents=[common],
        help="List files inside the Muse VM workspace",
    )
    p_files.add_argument(
        "path",
        nargs="?",
        default="workspace",
        help="Remote directory path (default: workspace)",
    )

    p_upload = sub.add_parser("upload", parents=[common], help="Upload a local file to the Muse VM")
    p_upload.add_argument("local_path", help="Local file path")
    p_upload.add_argument(
        "--remote",
        "--remote-path",
        dest="remote_path",
        default=None,
        help="Destination path inside the Muse VM",
    )
    p_upload.add_argument(
        "--no-overwrite",
        action="store_true",
        help="Fail if the remote path already exists",
    )

    p_download = sub.add_parser(
        "download",
        parents=[common],
        help="Download a file or media artifact from the Muse VM",
    )
    p_download.add_argument("remote_path", help="Remote path inside the Muse VM")
    p_download.add_argument("dest_path", nargs="?", default=None, help="Local destination path")
    p_download.add_argument(
        "-o",
        "--output",
        dest="output",
        default=None,
        help="Local destination path",
    )

    # -- Config ------------------------------------------------------------
    p_config = sub.add_parser(
        "config",
        parents=[common],
        help="Show or update Muse model and reasoning effort",
    )
    p_config.add_argument("--model", default=None, help="Set Muse model identifier")
    p_config.add_argument(
        "--thought-level",
        dest="thought_level",
        default=None,
        help="Set reasoning effort / thought level",
    )

    # -- Skills ------------------------------------------------------------
    p_skills = sub.add_parser(
        "skills",
        parents=[common],
        help="List or sync local SKILL.md skills to the Muse VM",
    )
    p_skills.add_argument(
        "--dir",
        dest="extra_dirs",
        action="append",
        default=argparse.SUPPRESS,
        help="Additional local directory to scan for SKILL.md skills (repeatable)",
    )
    skills_sub = p_skills.add_subparsers(dest="skills_action")

    p_sk_list = skills_sub.add_parser("list", parents=[common], help="List local SKILL.md skills")
    p_sk_list.add_argument(
        "--dir",
        dest="extra_dirs",
        action="append",
        default=argparse.SUPPRESS,
        help="Additional local directory to scan for SKILL.md skills (repeatable)",
    )

    p_sk_sync = skills_sub.add_parser(
        "sync",
        parents=[common],
        help="Upload local skills to Muse VM workspace/custom-skills/",
    )
    p_sk_sync.add_argument("names", nargs="*", help="Specific skill names to sync (default: all)")
    p_sk_sync.add_argument(
        "--dir",
        dest="extra_dirs",
        action="append",
        default=argparse.SUPPRESS,
        help="Additional local directory to scan for SKILL.md skills (repeatable)",
    )

    # -- Workspace push-cwd ------------------------------------------------
    p_push = sub.add_parser(
        "push-cwd",
        parents=[common],
        help="Upload a local project directory to the Muse VM",
    )
    p_push.add_argument(
        "directory",
        nargs="?",
        default=None,
        help="Local project directory to sync (default: current working directory)",
    )
    p_push.add_argument(
        "--remote-root",
        dest="remote_root",
        default=None,
        help="Target remote root directory on the Muse VM",
    )
    p_push.add_argument(
        "--force",
        action="store_true",
        help="Re-upload all matching files regardless of cached hashes",
    )
    p_push.add_argument(
        "--max-mb",
        dest="max_mb",
        type=float,
        default=None,
        help="Override maximum total sync size in MB",
    )
    p_push.add_argument(
        "--dry-run",
        dest="dry_run",
        action="store_true",
        help="List the files that would be uploaded without contacting Muse",
    )

    return parser


def _cmd_login(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    verify = not bool(args.no_verify)

    if args.from_file:
        source_path = Path(args.from_file).expanduser()
        raw = source_path.read_text(encoding="utf-8")
        result = login_manual(raw, verify=verify, paths=paths)
        _emit(result, format_login_text(result), as_json=args.json)
        return EXIT_OK

    if args.manual or args.stdin:
        if args.manual and not args.stdin and sys.stdin.isatty():
            print(
                "Warning: cookies pasted into an interactive terminal may remain visible in "
                "your terminal scrollback. To avoid that, use 'mused login --from-file <path>' "
                "or pipe cookies to 'mused login --stdin'.",
                file=sys.stderr,
            )
            print(
                "Paste a Muse Cookie header, Copy as cURL, Netscape cookies.txt, "
                "or JSON cookie export, then press Ctrl-D (Ctrl-Z on Windows):",
                file=sys.stderr,
            )
        raw = sys.stdin.read()
        result = login_manual(raw, verify=verify, paths=paths)
        _emit(result, format_login_text(result), as_json=args.json)
        return EXIT_OK

    def _on_status(msg: str) -> None:
        if not args.json:
            print(msg, file=sys.stderr)

    try:
        result = login_via_cdp(
            browser_path=args.browser,
            cdp_url=getattr(args, "cdp_url", None),
            attach_existing=not bool(getattr(args, "no_attach", False)),
            timeout=args.timeout,
            verify=verify,
            paths=paths,
            on_status=_on_status,
        )
        _emit(result, format_login_text(result), as_json=args.json)
        return EXIT_OK
    except (HeadlessEnvironmentError, BrowserNotFoundError) as exc:
        if not args.json and sys.stdin.isatty():
            print(f"{exc}", file=sys.stderr)
            print(
                "Falling back to manual cookie import. Paste a Cookie header, Copy as cURL, "
                "Netscape cookies.txt, or JSON cookie export, then press Ctrl-D "
                "(or leave empty to cancel):",
                file=sys.stderr,
            )
            raw = sys.stdin.read()
            if raw.strip():
                result = login_manual(raw, verify=verify, paths=paths)
                _emit(result, format_login_text(result), as_json=args.json)
                return EXIT_OK
        raise AuthError(
            f"{exc} Run 'mused login --manual', 'mused login --from-file <path>', "
            "or pipe cookies to 'mused login --stdin'."
        ) from exc


def _cmd_logout(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    result = logout(paths=paths)
    _emit(result, format_logout_text(result), as_json=args.json)
    return EXIT_OK


def _cmd_doctor(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=False) as client:
        result = client.status(check_vm=True, include_usage=True)
    _emit(result, format_doctor_text(result), as_json=args.json)

    if not result.get("authenticated"):
        return EXIT_AUTH
    vm_status = str(result.get("vm_status") or "")
    if vm_status == "sleeping":
        return EXIT_VM_UNAVAILABLE
    if not result.get("ok"):
        return EXIT_ERROR
    return EXIT_OK


def _cmd_usage(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=False) as client:
        data = client.usage()
    _emit(data, format_usage_text(data), as_json=args.json)
    return EXIT_OK


def _cmd_wake(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=False) as client:
        result = client.wake(wait_ready=not args.no_wait, timeout=args.timeout)
    _emit(result, format_wake_text(result), as_json=args.json)
    return EXIT_OK


def _cmd_update(args: argparse.Namespace) -> int:
    if args.canary and args.stable:
        raise _CliArgumentError("Cannot combine --canary and --stable.")
    channel: str | None = None
    if args.canary:
        channel = "canary"
    elif args.stable:
        channel = "stable"

    # Explicit-only import: never imported or invoked by any other command.
    from mused.core.updater import format_progress_bar, run_update

    progress_cb = None
    if not args.json and not args.check:
        is_tty = bool(getattr(sys.stderr, "isatty", lambda: False)())
        last_pct = [-1]

        def _render_download_progress(label: str, downloaded: int, total: int | None) -> None:
            if total is not None and total > 0:
                pct = min(100, max(0, int((downloaded * 100) / total)))
            else:
                pct = 100 if downloaded > 0 and total == downloaded else 0
            if pct == last_pct[0]:
                return
            last_pct[0] = pct
            line = format_progress_bar(pct, label=label)
            if is_tty:
                end = "\n" if pct >= 100 else ""
                print(f"\r{line}", end=end, file=sys.stderr, flush=True)
            elif pct in (0, 100):
                print(line, file=sys.stderr, flush=True)

        progress_cb = _render_download_progress

    paths = resolve_paths()
    result = run_update(
        check_only=bool(args.check),
        force=bool(args.force),
        channel=channel,
        target_version=args.target_version,
        paths=paths,
        progress_cb=progress_cb,
    )
    _emit(result, format_update_text(result), as_json=args.json)
    return EXIT_OK


def _cmd_acp(args: argparse.Namespace) -> int:
    if getattr(args, "login", False):
        login_args = argparse.Namespace(
            from_file=None,
            manual=False,
            stdin=False,
            browser=None,
            timeout=300.0,
            no_verify=False,
            json=bool(args.json),
            verbose=bool(args.verbose),
        )
        return _cmd_login(login_args)

    _configure_logging(verbose=bool(args.verbose), stderr_only=True)
    if args.mode:
        os.environ["MUSED_DEFAULT_MODE"] = args.mode

    from mused.acp.agent import run_acp_stdio

    kwargs: dict[str, Any] = {"verbose": bool(args.verbose)}
    try:
        sig = inspect.signature(run_acp_stdio)
        if args.mode is not None:
            if "mode" in sig.parameters:
                kwargs["mode"] = args.mode
            elif "default_mode" in sig.parameters:
                kwargs["default_mode"] = args.mode
    except (TypeError, ValueError):
        pass

    run_acp_stdio(**kwargs)
    return EXIT_OK


def _cmd_mcp(args: argparse.Namespace) -> int:
    _configure_logging(verbose=bool(args.verbose), stderr_only=True)

    from mused.mcp.server import serve_mcp

    serve_mcp(
        transport=args.transport,
        host=args.host,
        port=args.port,
        token=args.token,
        allow_unauthenticated=bool(args.allow_unauthenticated),
        enable_raw=True if args.enable_raw else None,
        verbose=bool(args.verbose),
        auto_wake=not bool(args.no_wake),
        allow_any_path=bool(args.allow_any_path),
    )
    return EXIT_OK


def _cmd_threads(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    action = args.threads_action or "list"
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        if action == "list":
            include_archived = bool(getattr(args, "archived", False))
            limit = getattr(args, "limit", None)
            items = client.threads(include_archived=include_archived, limit=limit)
            _emit(items, format_threads_text(items), as_json=args.json)
            return EXIT_OK
        if action == "create":
            res = client.thread_create(title=args.title)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "rename":
            res = client.thread_rename(args.session_id, args.title)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "pin":
            res = client.thread_pin(args.session_id, pinned=True)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "unpin":
            res = client.thread_pin(args.session_id, pinned=False)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "archive":
            res = client.thread_archive(args.session_id, archived=True)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "unarchive":
            res = client.thread_archive(args.session_id, archived=False)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "delete":
            res = client.thread_delete(args.session_id)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK

    raise _CliArgumentError(f"Unknown threads subcommand: {action!r}")


def _cmd_send(args: argparse.Namespace) -> int:
    message = args.message or ""
    if not message.strip() and not args.files and not args.images:
        raise _CliArgumentError("Provide a message or at least one --file / --image.")

    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        res = client.send(
            message,
            session_id=args.session_id,
            files=args.files,
            images=args.images,
            timeout=args.timeout,
            wait=not args.no_wait,
            download_media=not args.no_download,
            download_dir=args.download_dir,
        )
    _emit(res, format_send_text(res), as_json=args.json)
    return EXIT_OK


def _cmd_history(args: argparse.Namespace) -> int:
    session_id = args.thread_flag or args.session_id
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        events = client.history(session_id=session_id, limit=args.limit)
    _emit(events, format_history_text(events), as_json=args.json)
    return EXIT_OK


def _cmd_memory(args: argparse.Namespace) -> int:
    action = args.memory_action
    if not action:
        raise _CliArgumentError("Specify a memory action: 'mused memory search <query>' or 'mused memory get <path>'.")

    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        if action == "search":
            res = client.memory_search(args.query, limit=args.limit)
        elif action == "get":
            res = client.memory_get(
                args.path,
                start_line=args.start_line,
                end_line=args.end_line,
            )
        else:
            raise _CliArgumentError(f"Unknown memory subcommand: {action!r}")
    _emit(res, format_memory_text(res), as_json=args.json)
    return EXIT_OK


def _cmd_tasks(args: argparse.Namespace) -> int:
    action = args.tasks_action or "list"
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        if action == "list":
            res = client.tasks_list()
            _emit(res, format_tasks_text(res), as_json=args.json)
            return EXIT_OK
        if action == "runs":
            res = client.tasks_runs(job_id=args.job_id, limit=args.limit)
            _emit(res, format_task_runs_text(res), as_json=args.json)
            return EXIT_OK
        if action == "delete":
            res = client.tasks_delete(args.job_id)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
    raise _CliArgumentError(f"Unknown tasks subcommand: {action!r}")


def _cmd_permissions(args: argparse.Namespace) -> int:
    action = args.permissions_action or "list"
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        if action == "list":
            res = client.permissions_list()
            _emit(res, format_permissions_text(res, mode="rules"), as_json=args.json)
            return EXIT_OK
        if action == "approvals":
            res = client.approvals_list(include_history=bool(args.history))
            _emit(res, format_permissions_text(res, mode="approvals"), as_json=args.json)
            return EXIT_OK
        if action == "approve":
            decision = args.decision_flag or args.decision or "allow_once"
            res = client.approval_decide(
                args.approval_id,
                decision,
                scope=args.scope,
                note=args.note,
            )
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "revoke":
            rule_id = args.rule_id_flag or args.rule_id
            if not rule_id and not args.domain:
                raise _CliArgumentError("Specify a rule ID or --domain to revoke.")
            res = client.permissions_revoke(rule_id=rule_id, domain=args.domain)
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
        if action == "reset":
            res = client.permissions_reset()
            _emit(res, format_generic_text(res), as_json=args.json)
            return EXIT_OK
    raise _CliArgumentError(f"Unknown permissions subcommand: {action!r}")


def _cmd_files(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        res = client.files_list(args.path)
    _emit(res, format_files_text(res), as_json=args.json)
    return EXIT_OK


def _cmd_upload(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        res = client.upload(
            args.local_path,
            remote_path=args.remote_path,
            overwrite=not args.no_overwrite,
        )
    _emit(res, format_transfer_text(res, action="upload"), as_json=args.json)
    return EXIT_OK


def _cmd_download(args: argparse.Namespace) -> int:
    dest = args.output or args.dest_path
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        res = client.download(args.remote_path, dest_path=dest)
    _emit(res, format_transfer_text(res, action="download"), as_json=args.json)
    return EXIT_OK


def _cmd_config(args: argparse.Namespace) -> int:
    paths = resolve_paths()
    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        if args.model is not None or args.thought_level is not None:
            res = client.config_set(model=args.model, thought_level=args.thought_level)
        else:
            res = client.config_get()
    _emit(res, format_config_text(res), as_json=args.json)
    return EXIT_OK


def _cmd_skills(args: argparse.Namespace) -> int:
    from mused.core.skills import discover_local_skills, sync_skills_to_vm

    action = args.skills_action or "list"
    extra_dirs = getattr(args, "extra_dirs", None)
    if action == "list":
        discovered = discover_local_skills(extra_dirs=extra_dirs)
        payload = {
            "skills": [
                {"name": name, "path": str(path)}
                for name, path in sorted(discovered.items(), key=lambda pair: pair[0].lower())
            ]
        }
        _emit(payload, format_skills_text(payload), as_json=args.json)
        return EXIT_OK

    if action == "sync":
        paths = resolve_paths()
        with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
            gw = client._get_gateway()
            res = sync_skills_to_vm(gw, names=args.names or None, extra_dirs=extra_dirs)
        _emit(res, format_skills_text(res), as_json=args.json)
        return EXIT_OK if res.get("ok", True) else EXIT_ERROR

    raise _CliArgumentError(f"Unknown skills subcommand: {action!r}")


def _push_cwd_dry_run(target_dir: Path, max_bytes: int | None) -> dict[str, Any]:
    """Scan a workspace locally (no network or VM calls) and describe what would upload."""
    from mused.core.workspace import is_syncable_project_dir, scan_workspace_files

    resolved = target_dir.resolve()
    if not is_syncable_project_dir(resolved):
        raise ValueError(f"directory is not a syncable project workspace: {resolved}")
    scanned = scan_workspace_files(resolved, max_bytes=max_bytes)
    files = [
        {"path": rel, "size": int(meta.get("size") or 0)}
        for rel, meta in sorted(scanned.items(), key=lambda pair: pair[0])
    ]
    return {
        "ok": True,
        "dry_run": True,
        "cwd": str(resolved),
        "total_files": len(files),
        "total_bytes": sum(item["size"] for item in files),
        "files": files,
    }


def _cmd_push_cwd(args: argparse.Namespace) -> int:
    from mused.core.workspace import WorkspaceStateStore, push_cwd_to_vm

    target_dir = Path(args.directory).expanduser() if args.directory else Path.cwd()
    max_bytes = int(args.max_mb * 1024 * 1024) if args.max_mb is not None else None

    if getattr(args, "dry_run", False):
        preview = _push_cwd_dry_run(target_dir, max_bytes)
        _emit(preview, format_push_cwd_dry_run_text(preview), as_json=args.json)
        return EXIT_OK

    paths = resolve_paths()
    store = WorkspaceStateStore(paths.workspaces_file)

    with MuseClient(paths=paths, auto_wake=not args.no_wake) as client:
        gw = client._get_gateway()
        res = push_cwd_to_vm(
            gw,
            target_dir,
            store=store,
            remote_root=args.remote_root,
            max_bytes=max_bytes,
            force=bool(args.force),
        )
    _emit(res, format_push_cwd_text(res), as_json=args.json)
    return EXIT_OK if res.get("ok", True) else EXIT_ERROR


_HANDLERS: dict[str, Any] = {
    "login": _cmd_login,
    "logout": _cmd_logout,
    "doctor": _cmd_doctor,
    "usage": _cmd_usage,
    "wake": _cmd_wake,
    "update": _cmd_update,
    "acp": _cmd_acp,
    "mcp": _cmd_mcp,
    "threads": _cmd_threads,
    "send": _cmd_send,
    "history": _cmd_history,
    "memory": _cmd_memory,
    "tasks": _cmd_tasks,
    "permissions": _cmd_permissions,
    "files": _cmd_files,
    "upload": _cmd_upload,
    "download": _cmd_download,
    "config": _cmd_config,
    "skills": _cmd_skills,
    "push-cwd": _cmd_push_cwd,
}


def main(argv: Sequence[str] | None = None) -> int:
    """Run the `mused` CLI and return a POSIX exit code (0, 1, 2, or 5)."""
    arg_list = list(sys.argv[1:] if argv is None else argv)

    if not arg_list or arg_list in (["-h"], ["--help"]):
        print(_help_banner())
        return EXIT_OK

    want_json = "--json" in arg_list
    parser = _build_parser()
    defaults = argparse.Namespace(json=False, verbose=False, no_wake=False)

    try:
        args = parser.parse_args(arg_list, namespace=defaults)
    except SystemExit as exc:
        code = exc.code
        return EXIT_OK if code in (None, 0) else EXIT_ERROR
    except _CliArgumentError as exc:
        _emit_error(str(exc), code="invalid_arguments", as_json=want_json)
        return EXIT_ERROR

    if args.version:
        _emit({"version": __version__}, f"mused {__version__}", as_json=args.json)
        return EXIT_OK

    if not args.command:
        print(_help_banner())
        return EXIT_OK

    _configure_logging(verbose=bool(args.verbose))
    handler = _HANDLERS.get(args.command)
    if handler is None:
        _emit_error(f"Unknown command: {args.command}", code="invalid_arguments", as_json=args.json)
        return EXIT_ERROR

    try:
        return int(handler(args))
    except _CliArgumentError as exc:
        _emit_error(str(exc), code="invalid_arguments", as_json=args.json)
        return EXIT_ERROR
    except AuthError as exc:
        _emit_error(str(exc), code="auth_error", as_json=args.json)
        return EXIT_AUTH
    except VMUnavailableError as exc:
        _emit_error(str(exc), code="vm_unavailable", as_json=args.json)
        return EXIT_VM_UNAVAILABLE
    except (GatewayError, OSError, ValueError, RuntimeError) as exc:
        _emit_error(str(exc), code="runtime_error", as_json=args.json)
        return EXIT_ERROR
    except KeyboardInterrupt:
        return 130


__all__ = ["EXIT_AUTH", "EXIT_ERROR", "EXIT_OK", "EXIT_VM_UNAVAILABLE", "main"]
