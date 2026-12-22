"""Local SKILL.md discovery and synchronization to the Muse VM."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from mused.core.config import resolve_paths
from mused.core.media import upload_bytes

REMOTE_SKILLS_ROOT = "workspace/custom-skills"
_MAX_SKILL_FILE_BYTES = 5 * 1024 * 1024
_SAFE_SKILL_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_SKIP_DIR_NAMES = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        ".venv",
        "venv",
        "node_modules",
        "__pycache__",
        ".pytest_cache",
        ".ruff_cache",
        ".mypy_cache",
        "dist",
        "build",
    }
)


def _home_from_env(env: Mapping[str, str] | None) -> Path:
    if env is None:
        return Path.home()
    for key in ("HOME", "USERPROFILE"):
        raw = (env.get(key) or "").strip()
        if raw:
            return Path(raw)
    return Path.home()


def _skill_search_dirs(
    extra_dirs: Sequence[str | Path] | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> list[Path]:
    env_map = os.environ if env is None else env
    home = _home_from_env(env)
    resolved_paths = resolve_paths(env_map)

    raw_dirs: list[Path] = []
    if extra_dirs:
        for item in extra_dirs:
            raw = str(item).strip()
            if raw:
                raw_dirs.append(Path(os.path.expanduser(raw)))

    env_dirs = (env_map.get("MUSED_SKILLS_DIRS") or "").strip()
    if env_dirs:
        for part in env_dirs.split(os.pathsep):
            cleaned = part.strip()
            if cleaned:
                raw_dirs.append(Path(os.path.expanduser(cleaned)))

    raw_dirs.extend(
        [
            resolved_paths.config_dir / "skills",
            home / ".agents" / "skills",
            home / ".claude" / "skills",
            home / ".codex" / "skills",
            home / ".gemini" / "config" / "skills",
        ]
    )

    deduped: list[Path] = []
    seen: set[str] = set()
    for d in raw_dirs:
        try:
            resolved = d.resolve()
        except OSError:
            continue
        key = os.path.normcase(str(resolved))
        if key not in seen:
            seen.add(key)
            deduped.append(resolved)
    return deduped


def _should_skip_dir(name: str) -> bool:
    return name in _SKIP_DIR_NAMES or name.endswith(".egg-info")


def discover_local_skills(
    extra_dirs: Sequence[str | Path] | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, Path]:
    """Discover local ``SKILL.md`` files across configured and standard skill directories.

    Returns a mapping of ``skill_name -> Path_to_SKILL_md``. Earlier directories
    (``extra_dirs``, then ``MUSED_SKILLS_DIRS``, then defaults) take precedence.
    """
    skills: dict[str, Path] = {}
    for root in _skill_search_dirs(extra_dirs, env=env):
        if not root.exists() or not root.is_dir():
            continue

        direct_skill = root / "SKILL.md"
        if direct_skill.is_file():
            skills.setdefault(root.name, direct_skill.resolve())
            continue

        try:
            children = sorted(root.iterdir(), key=lambda p: p.name.lower())
        except OSError:
            continue

        for child in children:
            if not child.is_dir():
                continue
            if child.name.startswith(".") or _should_skip_dir(child.name):
                continue
            skill_md = child / "SKILL.md"
            if skill_md.is_file():
                skills.setdefault(child.name, skill_md.resolve())

    return skills


def load_local_skill_text(
    name: str,
    *,
    extra_dirs: Sequence[str | Path] | None = None,
    env: Mapping[str, str] | None = None,
) -> str | None:
    """Read the UTF-8 contents of a discovered local ``SKILL.md`` by skill name."""
    target = (name or "").strip()
    if not target:
        return None
    skills = discover_local_skills(extra_dirs, env=env)
    skill_path = skills.get(target)
    if skill_path is None:
        lowered = target.lower()
        for skill_name, path in skills.items():
            if skill_name.lower() == lowered:
                skill_path = path
                break
    if skill_path is None or not skill_path.is_file():
        return None
    try:
        return skill_path.read_text(encoding="utf-8")
    except OSError:
        return None


def _safe_skill_slug(name: str) -> str:
    cleaned = _SAFE_SKILL_NAME_RE.sub("-", name.strip()).strip(".-")
    return cleaned or "skill"


def _iter_skill_files(skill_dir: Path) -> list[tuple[str, Path]]:
    root = skill_dir.resolve()
    collected: list[tuple[str, Path]] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(
            d for d in dirnames if not _should_skip_dir(d) and not d.startswith(".")
        )
        for fname in sorted(filenames):
            if fname == ".DS_Store":
                continue
            full = Path(dirpath) / fname
            if full.is_symlink():
                try:
                    resolved = full.resolve(strict=True)
                    resolved.relative_to(root)
                except (OSError, ValueError):
                    continue
            if not full.is_file():
                continue
            try:
                if full.stat().st_size > _MAX_SKILL_FILE_BYTES:
                    continue
            except OSError:
                continue
            rel_posix = full.relative_to(root).as_posix()
            collected.append((rel_posix, full))
    return collected


def sync_skills_to_vm(
    gw: Any,
    names: Sequence[str] | None = None,
    *,
    extra_dirs: Sequence[str | Path] | None = None,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Upload local skill folders (``SKILL.md`` and companions) to ``workspace/custom-skills/``."""
    discovered = discover_local_skills(extra_dirs, env=env)
    missing: list[str] = []
    selected: list[tuple[str, Path]] = []

    if names is not None:
        by_lower = {k.lower(): (k, v) for k, v in discovered.items()}
        seen_names: set[str] = set()
        for raw_name in names:
            wanted = str(raw_name).strip()
            if not wanted:
                continue
            match = (wanted, discovered[wanted]) if wanted in discovered else by_lower.get(wanted.lower())
            if match is None:
                missing.append(wanted)
                continue
            if match[0] not in seen_names:
                seen_names.add(match[0])
                selected.append(match)
    else:
        selected = sorted(discovered.items(), key=lambda pair: pair[0].lower())

    synced: list[str] = []
    errors: list[dict[str, str]] = []
    files_uploaded = 0
    bytes_uploaded = 0

    for skill_name, skill_md in selected:
        slug = _safe_skill_slug(skill_name)
        skill_files = _iter_skill_files(skill_md.parent)
        skill_ok = True
        for rel_posix, local_file in skill_files:
            remote_path = f"{REMOTE_SKILLS_ROOT}/{slug}/{rel_posix}"
            try:
                raw = local_file.read_bytes()
                upload_bytes(gw, raw, local_file.name, remote_path=remote_path, overwrite=True)
                files_uploaded += 1
                bytes_uploaded += len(raw)
            except Exception as exc:  # noqa: BLE001
                skill_ok = False
                errors.append({"skill": skill_name, "file": rel_posix, "error": str(exc)})
        if skill_ok:
            synced.append(skill_name)

    return {
        "ok": len(errors) == 0,
        "synced": synced,
        "missing": missing,
        "files_uploaded": files_uploaded,
        "bytes_uploaded": bytes_uploaded,
        "errors": errors,
        "remote_root": REMOTE_SKILLS_ROOT,
    }


__all__ = [
    "REMOTE_SKILLS_ROOT",
    "discover_local_skills",
    "load_local_skill_text",
    "sync_skills_to_vm",
]
