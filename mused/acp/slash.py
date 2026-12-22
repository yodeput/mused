"""ACP slash command registry, parser, and async command handlers."""

from __future__ import annotations

import asyncio
import shlex
import shutil
import subprocess
import tempfile
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

import acp.schema as S

from mused.acp.permissions import GIT_METADATA_WARNING, touches_git_dir, workspace_scope
from mused.acp.streaming import (
    approval_id_of,
    approval_matches_session,
    extract_pending_approvals,
    map_egress_decision,
)
from mused.cli.formatters import (
    format_files_text,
    format_push_cwd_text,
    format_skills_text,
    format_usage_summary_line,
    format_usage_text,
    format_wake_text,
)
from mused.core.media import download_dir_for, format_size, normalize_remote_path, upload_file
from mused.core.skills import discover_local_skills, load_local_skill_text, sync_skills_to_vm
from mused.core.workspace import (
    apply_local_patch,
    is_sensitive_root_dir,
    is_syncable_project_dir,
    parse_unified_diff_paths,
    project_slug,
    push_cwd_to_vm,
    scan_workspace_files,
)

if TYPE_CHECKING:
    from mused.acp.agent import MuseACPAgent


def _cmd_input(hint: str) -> S.AvailableCommandInput:
    return S.AvailableCommandInput(root=S.UnstructuredCommandInput(hint=hint))


AVAILABLE_SLASH_COMMANDS: tuple[S.AvailableCommand, ...] = (
    S.AvailableCommand(
        name="status",
        description="Show Muse authentication, VM health, session state, and usage summary",
    ),
    S.AvailableCommand(
        name="usage",
        description="Show live Muse plan, quota usage, reset countdown, and additional tokens",
    ),
    S.AvailableCommand(
        name="wake",
        description="Wake a sleeping Muse cloud VM",
    ),
    S.AvailableCommand(
        name="upload",
        description="Upload a local file to the Muse VM workspace",
        input=_cmd_input("<local_path> [remote_path]"),
    ),
    S.AvailableCommand(
        name="files",
        description="List files inside the Muse VM workspace",
        input=_cmd_input("[remote_path]"),
    ),
    S.AvailableCommand(
        name="download",
        description="Download a file from the Muse VM to local disk",
        input=_cmd_input("<remote_path> [local_path]"),
    ),
    S.AvailableCommand(
        name="tools",
        description="List attached local MCP servers and built-in workspace tools",
    ),
    S.AvailableCommand(
        name="approve",
        description="List or decide pending Muse Sentinel egress approvals for this session",
        input=_cmd_input("<approval_id> <allow_once|allow_session|allow_always|reject_once|reject_always>"),
    ),
    S.AvailableCommand(
        name="sync-skills",
        description="Upload local SKILL.md skills to Muse VM workspace/custom-skills/",
        input=_cmd_input("[skill_name ...]"),
    ),
    S.AvailableCommand(
        name="skill",
        description="Inject a local SKILL.md into the current or next prompt",
        input=_cmd_input("<skill_name> [message]"),
    ),
    S.AvailableCommand(
        name="push-cwd",
        description="Sync the session workspace directory to the Muse VM (permission-gated)",
        input=_cmd_input("[--force]"),
    ),
    S.AvailableCommand(
        name="pull-patch",
        description="Download, validate (git apply --check), and apply a remote patch (permission-gated)",
        input=_cmd_input("<remote_patch_path>"),
    ),
)

_KNOWN_COMMANDS: frozenset[str] = frozenset(cmd.name for cmd in AVAILABLE_SLASH_COMMANDS)

APPROVE_DECISIONS: tuple[str, ...] = (
    "allow_once",
    "allow_session",
    "allow_always",
    "reject_once",
    "reject_always",
    "deny",
    "deny_always",
)
_APPROVE_USAGE = (
    "Usage: `/approve <approval_id> <decision>` where decision is one of: "
    + ", ".join(APPROVE_DECISIONS)
    + ". Run `/approve` without arguments to list pending approvals."
)

PUSH_PREVIEW_LIMIT = 25


def format_sync_preview(rel_paths: Sequence[str], *, limit: int = PUSH_PREVIEW_LIMIT) -> list[str]:
    """Return the first ``limit`` sorted relative paths plus an ``... and N more`` line."""
    ordered = sorted(rel_paths)
    shown = ordered[: max(0, limit)]
    remaining = len(ordered) - len(shown)
    if remaining > 0:
        shown.append(f"... and {remaining} more")
    return shown


def patch_touches_git_dir(cwd: Path, files: Sequence[str]) -> bool:
    """Return True if any patch target is (or resolves through a symlink into) ``.git``."""
    root = cwd.resolve()
    for rel in files:
        if touches_git_dir(rel):
            return True
        try:
            resolved = (root / rel).resolve(strict=False)
        except (OSError, RuntimeError, ValueError):
            return True
        if touches_git_dir(resolved, root):
            return True
    return False


def build_available_commands_update() -> S.AvailableCommandsUpdate:
    """Build the ACP ``available_commands_update`` payload advertising all slash commands."""
    return S.AvailableCommandsUpdate(
        session_update="available_commands_update",
        available_commands=list(AVAILABLE_SLASH_COMMANDS),
    )


def parse_slash_command(text: str) -> tuple[str, str] | None:
    """Parse ``/<command> [args]`` from a prompt string, or return ``None`` if not a known command."""
    stripped = (text or "").strip()
    if not stripped.startswith("/"):
        return None
    first_line, _, rest_lines = stripped.partition("\n")
    parts = first_line[1:].strip().split(None, 1)
    if not parts:
        return None
    cmd = parts[0].strip().lower()
    if cmd not in _KNOWN_COMMANDS:
        return None
    args = parts[1].strip() if len(parts) > 1 else ""
    if rest_lines:
        args = f"{args}\n{rest_lines}".strip() if args else rest_lines.strip()
    return (cmd, args)


def _split_args(raw: str) -> list[str]:
    if not raw.strip():
        return []
    try:
        return shlex.split(raw)
    except ValueError:
        return raw.split()


def build_patch_diff_contents(
    cwd: Path,
    patch_text: str,
    files: Sequence[str],
) -> tuple[list[S.FileEditToolCallContent], list[S.ToolCallLocation]]:
    """Compute exact before/after ``FileEditToolCallContent(type='diff')`` previews for a patch."""
    root = cwd.resolve()
    diffs: list[S.FileEditToolCallContent] = []
    locations: list[S.ToolCallLocation] = []

    old_by_rel: dict[str, str | None] = {}
    abs_by_rel: dict[str, Path] = {}

    with tempfile.TemporaryDirectory(prefix="mused-patch-preview-") as tmpdir:
        tmp_root = Path(tmpdir)
        for rel in files:
            target = (root / rel).resolve()
            if not target.is_relative_to(root):
                continue
            abs_by_rel[rel] = target
            if target.is_file():
                raw_bytes = target.read_bytes()
                old_by_rel[rel] = raw_bytes.decode("utf-8", errors="replace")
                staged = tmp_root / rel
                staged.parent.mkdir(parents=True, exist_ok=True)
                staged.write_bytes(raw_bytes)
            else:
                old_by_rel[rel] = None

        git_bin = shutil.which("git")
        applied_preview = False
        if git_bin is not None:
            proc = subprocess.run(
                [git_bin, "apply", "-p1"],
                cwd=str(tmp_root),
                input=patch_text.encode("utf-8"),
                capture_output=True,
                check=False,
                timeout=15,
            )
            applied_preview = proc.returncode == 0

        for rel, target in abs_by_rel.items():
            old_text = old_by_rel[rel]
            if applied_preview:
                staged = tmp_root / rel
                new_text = staged.read_text(encoding="utf-8", errors="replace") if staged.is_file() else ""
            else:
                new_text = patch_text
            diffs.append(
                S.FileEditToolCallContent(
                    type="diff",
                    path=str(target),
                    old_text=old_text,
                    new_text=new_text,
                )
            )
            locations.append(S.ToolCallLocation(path=str(target), line=1))

    return (diffs, locations)


async def apply_validated_patch_with_permission(
    agent: MuseACPAgent,
    session_id: str,
    cwd: Path,
    patch_text: str,
    *,
    label: str,
    local_patch_path: Path | None = None,
    cancel_ev: asyncio.Event | None = None,
) -> tuple[bool, str]:
    """Validate a patch via ``git apply --check``, prompt with native diffs, and apply if allowed."""
    check = await asyncio.to_thread(apply_local_patch, cwd, patch_text, check_only=True)
    if not check.get("ok"):
        err = check.get("error") or "patch validation failed"
        suffix = f" (saved at {local_patch_path})" if local_patch_path else ""
        return (False, f"Patch `{label}` failed `git apply --check`: {err}{suffix}")

    files = list(check.get("files") or parse_unified_diff_paths(patch_text))
    diffs, locations = await asyncio.to_thread(build_patch_diff_contents, cwd, patch_text, files)
    git_meta = patch_touches_git_dir(cwd, files)
    title = f"Apply patch {label} ({len(files)} file{'s' if len(files) != 1 else ''})"
    if git_meta:
        title = f"WARNING (.git metadata): {title}"
    patch_raw_input: dict[str, object] = {"patch": label, "files": files}
    if git_meta:
        patch_raw_input["warning"] = GIT_METADATA_WARNING
    warning_content = (
        [
            S.ContentToolCallContent(
                type="content",
                content=S.TextContentBlock(type="text", text=GIT_METADATA_WARNING),
            )
        ]
        if git_meta
        else None
    )
    tc_id = f"patch-{uuid.uuid4().hex[:10]}"
    can_update = agent.conn is not None and hasattr(agent.conn, "session_update")

    if can_update:
        await agent.conn.session_update(
            session_id=session_id,
            update=S.ToolCallStart(
                session_update="tool_call",
                tool_call_id=tc_id,
                title=title,
                kind="edit",
                status="pending",
                content=list(diffs) if diffs else None,
                locations=locations or None,
                raw_input=patch_raw_input,
            ),
        )

    decision = await agent.permissions.check(
        session_id,
        "patch_apply",
        conn=agent.conn,
        title=title,
        kind="edit",
        tool_call_id=tc_id,
        diff_content=diffs,
        content=warning_content,
        locations=locations,
        raw_input=patch_raw_input,
        cancel_ev=cancel_ev,
        force_prompt=git_meta,
    )
    if not decision.allowed:
        reason = "cancelled" if decision.cancelled else "declined"
        saved_note = f" Patch remains on disk at `{local_patch_path}`." if local_patch_path else ""
        msg = f"Patch `{label}` was {reason} and not applied.{saved_note}"
        if can_update:
            await agent.conn.session_update(
                session_id=session_id,
                update=S.ToolCallProgress(
                    session_update="tool_call_update",
                    tool_call_id=tc_id,
                    status="failed",
                    content=[
                        S.ContentToolCallContent(
                            type="content",
                            content=S.TextContentBlock(type="text", text=msg),
                        )
                    ],
                    locations=locations or None,
                    raw_output={"applied": False, "reason": reason, "files": files},
                ),
            )
        return (False, msg)

    if can_update:
        await agent.conn.session_update(
            session_id=session_id,
            update=S.ToolCallProgress(
                session_update="tool_call_update",
                tool_call_id=tc_id,
                status="in_progress",
                locations=locations or None,
            ),
        )

    applied = await asyncio.to_thread(apply_local_patch, cwd, patch_text, check_only=False)
    if not applied.get("ok"):
        err = applied.get("error") or "git apply failed"
        msg = f"Failed to apply patch `{label}`: {err}"
        if can_update:
            await agent.conn.session_update(
                session_id=session_id,
                update=S.ToolCallProgress(
                    session_update="tool_call_update",
                    tool_call_id=tc_id,
                    status="failed",
                    content=[
                        S.ContentToolCallContent(
                            type="content",
                            content=S.TextContentBlock(type="text", text=msg),
                        )
                    ],
                    locations=locations or None,
                    raw_output={"applied": False, "error": err, "files": files},
                ),
            )
        return (False, msg)

    if can_update:
        await agent.conn.session_update(
            session_id=session_id,
            update=S.ToolCallProgress(
                session_update="tool_call_update",
                tool_call_id=tc_id,
                status="completed",
                content=list(diffs) if diffs else None,
                locations=locations or None,
                raw_output={"applied": True, "files": files},
            ),
        )

    file_list = ", ".join(files) if files else label
    return (True, f"Applied patch `{label}` cleanly ({file_list}).")


async def handle_slash_command(
    agent: MuseACPAgent,
    session_id: str,
    command: str,
    args: str,
    *,
    cancel_ev: asyncio.Event | None = None,
) -> tuple[bool, str | None]:
    """Execute an ACP slash command.

    Returns ``(handled, rewritten_prompt)``. When ``handled`` is ``True``, the
    command has already emitted its response text and the turn should end. When
    ``handled`` is ``False`` and ``rewritten_prompt`` is set (e.g. ``/skill``
    with a message), the caller proceeds to send ``rewritten_prompt`` to Muse.
    """
    sess = agent.get_session_state(session_id)
    tokens = _split_args(args)

    if command == "usage":
        try:
            data = await asyncio.to_thread(agent.fetch_usage_data)
            await agent.emit_text(session_id, format_usage_text(data))
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Usage unavailable: {exc}")
        return (True, None)

    if command == "status":
        lines: list[str] = []
        mode = agent.permissions.get_mode(session_id)
        lines.append(f"Session:     {session_id}")
        if sess is not None:
            lines.append(f"Muse thread: {sess.muse_session_id}")
            lines.append(f"Workspace:   {sess.cwd}")
        lines.append(f"Mode:        {mode}")

        try:
            gw = await agent.acquire_gateway(session_id=session_id)
            vm_id = getattr(gw, "vm_id", None) or "unknown"
            health = await asyncio.to_thread(gw.call_json, "vm.health")
            vm_state = health.get("status", "online") if isinstance(health, dict) else "online"
            lines.append(f"VM ID:       {vm_id}")
            lines.append(f"VM status:   {vm_state}")
        except Exception as exc:  # noqa: BLE001
            lines.append(f"VM status:   unavailable ({exc})")

        try:
            usage_data = await asyncio.to_thread(agent.fetch_usage_data)
            lines.append(f"Usage:       {format_usage_summary_line(usage_data)}")
        except Exception as exc:  # noqa: BLE001
            lines.append(f"Usage:       unavailable ({exc})")

        await agent.emit_text(session_id, "\n".join(lines))
        return (True, None)

    if command == "wake":
        try:
            res = await asyncio.to_thread(agent.wake_muse_vm)
            await agent.emit_text(session_id, format_wake_text(res))
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Wake failed: {exc}")
        return (True, None)

    if command == "tools":
        if sess is not None and sess.mcp_bridge is not None:
            await agent.emit_text(session_id, sess.mcp_bridge.format_status_markdown())
        else:
            await agent.emit_text(session_id, "No local MCP servers or workspace tools are attached.")
        return (True, None)

    if command == "files":
        remote_path = tokens[0] if tokens else "workspace"
        try:
            gw = await agent.acquire_gateway(session_id=session_id)
            raw = await asyncio.to_thread(gw.call_json, "fs.list", None, {"path": remote_path})
            await agent.emit_text(session_id, format_files_text(raw))
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Failed to list remote files: {exc}")
        return (True, None)

    if command == "upload":
        if not tokens:
            await agent.emit_text(session_id, "Usage: `/upload <local_path> [remote_path]`")
            return (True, None)
        raw_local = Path(tokens[0]).expanduser()
        if not raw_local.is_absolute() and sess is not None and sess.cwd:
            raw_local = Path(sess.cwd) / raw_local
        remote_dest = tokens[1] if len(tokens) > 1 else None
        try:
            gw = await agent.acquire_gateway(session_id=session_id)
            info = await asyncio.to_thread(upload_file, gw, raw_local, remote_path=remote_dest)
            size_str = format_size(info.get("size_bytes"))
            await agent.emit_text(
                session_id,
                f"Uploaded `{info['local_path']}` -> `{info['remote_path']}` ({size_str}).",
            )
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Upload failed: {exc}")
        return (True, None)

    if command == "download":
        if not tokens:
            await agent.emit_text(session_id, "Usage: `/download <remote_path> [local_path]`")
            return (True, None)
        norm_remote = normalize_remote_path(tokens[0])
        if not norm_remote:
            await agent.emit_text(session_id, f"Invalid remote path: `{tokens[0]}`")
            return (True, None)
        if len(tokens) > 1:
            dest = Path(tokens[1]).expanduser()
            if not dest.is_absolute() and sess is not None and sess.cwd:
                dest = Path(sess.cwd) / dest
        else:
            dl_dir = download_dir_for(
                agent.paths.download_dir,
                session_id=sess.muse_session_id if sess else session_id,
            )
            dl_dir.mkdir(parents=True, exist_ok=True)
            dest = dl_dir / Path(norm_remote).name
        try:
            gw = await agent.acquire_gateway(session_id=session_id)
            written = await asyncio.to_thread(gw.download_raw, norm_remote, dest_path=str(dest))
            await agent.emit_text(
                session_id,
                f"Downloaded `{norm_remote}` -> `{dest}` ({format_size(written)}).",
            )
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Download failed: {exc}")
        return (True, None)

    if command == "approve":
        try:
            gw = await agent.acquire_gateway(session_id=session_id)
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Gateway unavailable: {exc}")
            return (True, None)

        muse_sid = sess.muse_session_id if sess is not None else session_id
        if not tokens:
            try:
                raw = await asyncio.to_thread(gw.call_json, "egress.approvals")
            except Exception as exc:  # noqa: BLE001
                await agent.emit_text(session_id, f"Failed to fetch pending approvals: {exc}")
                return (True, None)

            matched = [
                item
                for item in extract_pending_approvals(raw)
                if approval_matches_session(item, muse_sid)
            ]
            if not matched:
                await agent.emit_text(session_id, "No pending Sentinel egress approvals for this session.")
                return (True, None)

            lines = ["Pending Sentinel egress approvals for this session:"]
            for item in matched:
                aid = approval_id_of(item)
                target = item.get("url") or item.get("domain") or item.get("host") or "(unknown)"
                lines.append(f"- `{aid}`: {target}")
            lines.append("Run `/approve <approval_id> allow_once|allow_session|allow_always|reject_once|reject_always`.")
            await agent.emit_text(session_id, "\n".join(lines))
            return (True, None)

        approval_id = tokens[0]
        decision_arg = tokens[1].strip().lower() if len(tokens) > 1 else ""
        if decision_arg not in APPROVE_DECISIONS:
            await agent.emit_text(session_id, _APPROVE_USAGE)
            return (True, None)
        body = map_egress_decision(decision_arg)
        try:
            await asyncio.to_thread(
                gw.call_json,
                "egress.approval.decide",
                {"approval_id": approval_id},
                body,
            )
            await agent.emit_text(
                session_id,
                f"Submitted Sentinel decision `{body['decision']}` for approval `{approval_id}`.",
            )
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Failed to decide approval `{approval_id}`: {exc}")
        return (True, None)

    if command == "sync-skills":
        names: Sequence[str] | None = tokens if tokens else None
        try:
            gw = await agent.acquire_gateway(session_id=session_id)
            res = await asyncio.to_thread(sync_skills_to_vm, gw, names, env=agent.env)
            await agent.emit_text(session_id, format_skills_text(res))
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Skill sync failed: {exc}")
        return (True, None)

    if command == "skill":
        if not args.strip():
            available = sorted(discover_local_skills(env=agent.env).keys())
            if available:
                await agent.emit_text(
                    session_id,
                    "Usage: `/skill <name> [message]`\nAvailable local skills: " + ", ".join(available),
                )
            else:
                await agent.emit_text(session_id, "No local SKILL.md skills found.")
            return (True, None)

        parts = args.strip().split(None, 1)
        skill_name = parts[0]
        trailing_msg = parts[1].strip() if len(parts) > 1 else ""
        skill_text = load_local_skill_text(skill_name, env=agent.env)
        if skill_text is None:
            available = sorted(discover_local_skills(env=agent.env).keys())
            hint = f" Available: {', '.join(available)}" if available else ""
            await agent.emit_text(session_id, f"Skill `{skill_name}` not found.{hint}")
            return (True, None)

        if trailing_msg:
            rewritten = f"[Skill: {skill_name}]\n{skill_text.strip()}\n\n{trailing_msg}"
            return (False, rewritten)

        if sess is not None:
            sess.pending_skill = (skill_name, skill_text)
        await agent.emit_text(
            session_id,
            f"Loaded local skill `{skill_name}`. It will be included with your next message.",
        )
        return (True, None)

    if command == "push-cwd":
        if sess is None or not sess.cwd:
            await agent.emit_text(session_id, "No workspace directory is associated with this session.")
            return (True, None)
        cwd_path = Path(sess.cwd).resolve()
        if not is_syncable_project_dir(cwd_path):
            await agent.emit_text(session_id, f"Directory `{cwd_path}` is not a syncable project workspace.")
            return (True, None)

        force = "--force" in tokens
        scanned = await asyncio.to_thread(scan_workspace_files, cwd_path, env=agent.env)
        total_bytes = sum(int(meta.get("size") or 0) for meta in scanned.values())
        slug = project_slug(cwd_path)
        title = (
            f"Sync workspace {cwd_path.name or slug} to Muse VM "
            f"({len(scanned)} files, {format_size(total_bytes) or '0 B'})"
        )
        preview = format_sync_preview(list(scanned.keys()))
        preview_text = "Files to upload:\n" + ("\n".join(f"  {p}" for p in preview) if preview else "  (none)")
        decision = await agent.permissions.check(
            session_id,
            "workspace_sync",
            conn=agent.conn,
            title=title,
            scope=workspace_scope(cwd_path),
            kind="read",
            content=[
                S.ContentToolCallContent(
                    type="content",
                    content=S.TextContentBlock(type="text", text=preview_text),
                )
            ],
            raw_input={
                "cwd": str(cwd_path),
                "files": len(scanned),
                "bytes": total_bytes,
                "force": force,
                "preview": preview,
            },
            cancel_ev=cancel_ev,
        )
        if not decision.allowed:
            reason = "cancelled" if decision.cancelled else "denied"
            await agent.emit_text(session_id, f"Workspace sync {reason}.")
            return (True, None)

        try:
            gw = await agent.acquire_gateway(session_id=session_id)
            res = await asyncio.to_thread(
                push_cwd_to_vm,
                gw,
                cwd_path,
                store=agent.workspace_store,
                force=force,
                env=agent.env,
            )
            await agent.emit_text(session_id, format_push_cwd_text(res))
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Workspace sync failed: {exc}")
        return (True, None)

    if command == "pull-patch":
        if not tokens:
            await agent.emit_text(session_id, "Usage: `/pull-patch <remote_patch_path>`")
            return (True, None)
        if sess is None or not sess.cwd:
            await agent.emit_text(session_id, "No workspace directory is associated with this session.")
            return (True, None)
        if is_sensitive_root_dir(sess.cwd):
            await agent.emit_text(
                session_id,
                f"Refusing to apply patches in `{sess.cwd}`: it is a filesystem root, the home "
                "directory, or a sensitive home subdirectory.",
            )
            return (True, None)

        norm_remote = normalize_remote_path(tokens[0])
        if not norm_remote:
            await agent.emit_text(session_id, f"Invalid remote patch path: `{tokens[0]}`")
            return (True, None)

        try:
            gw = await agent.acquire_gateway(session_id=session_id)
            dl_dir = download_dir_for(agent.paths.download_dir, session_id=sess.muse_session_id)
            dl_dir.mkdir(parents=True, exist_ok=True)
            local_patch = dl_dir / Path(norm_remote).name
            await asyncio.to_thread(gw.download_raw, norm_remote, dest_path=str(local_patch))
            patch_text = local_patch.read_text(encoding="utf-8", errors="replace")
        except Exception as exc:  # noqa: BLE001
            await agent.emit_text(session_id, f"Failed to download patch `{norm_remote}`: {exc}")
            return (True, None)

        _ok, msg = await apply_validated_patch_with_permission(
            agent,
            session_id,
            Path(sess.cwd),
            patch_text,
            label=Path(norm_remote).name,
            local_patch_path=local_patch,
            cancel_ev=cancel_ev,
        )
        await agent.emit_text(session_id, msg)
        return (True, None)

    return (False, None)


__all__ = [
    "APPROVE_DECISIONS",
    "AVAILABLE_SLASH_COMMANDS",
    "PUSH_PREVIEW_LIMIT",
    "apply_validated_patch_with_permission",
    "build_available_commands_update",
    "build_patch_diff_contents",
    "format_sync_preview",
    "handle_slash_command",
    "parse_slash_command",
    "patch_touches_git_dir",
]
