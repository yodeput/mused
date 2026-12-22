"""Stdlib-only migration bridge from legacy Python mused (0.1.x) to native Rust v0.2.0.

All diagnostic, progress, and error output is written strictly to sys.stderr so
stdio JSON-RPC protocols (`mused acp`, `mused mcp`) remain unpolluted on stdout.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

from . import __version__

DEFAULT_RELEASES_BASE_URL = "https://github.com/yodeput/mused/releases/download"
USER_AGENT = f"mused-migration-bridge/{__version__}"
_SHA256_LINE_RE = re.compile(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$")


def _log(msg: str) -> None:
    sys.stderr.write(f"{msg}\n")
    sys.stderr.flush()


def _die(msg: str, code: int = 1) -> None:
    _log(f"Error: {msg}")
    sys.exit(code)


def detect_target_triple() -> str:
    override = (os.environ.get("MUSED_TARGET") or "").strip()
    if override:
        return override

    system = platform.system().lower()
    machine = platform.machine().lower()

    if machine in ("x86_64", "amd64"):
        arch = "x86_64"
    elif machine in ("aarch64", "arm64"):
        arch = "aarch64"
    else:
        _die(f"Unsupported CPU architecture: {machine}. Supported: x86_64, aarch64.")

    if system == "linux":
        return f"{arch}-unknown-linux-musl"
    if system == "darwin":
        return f"{arch}-apple-darwin"
    if system == "windows":
        if arch != "x86_64":
            _die(f"Unsupported Windows architecture: {arch}. Supported: x86_64.")
        return "x86_64-pc-windows-msvc"

    _die(f"Unsupported operating system: {system}.")
    return ""


def expected_asset_name(version: str, target_triple: str) -> str:
    clean_ver = version.strip().lstrip("vV")
    ext = "zip" if "windows" in target_triple else "tar.gz"
    return f"mused-{clean_ver}-{target_triple}.{ext}"


def validate_asset_filename(name: str) -> str:
    cleaned = name.strip()
    if (
        not cleaned
        or cleaned in (".", "..")
        or ".." in cleaned
        or "/" in cleaned
        or "\\" in cleaned
        or Path(cleaned).name != cleaned
    ):
        _die(f"Refusing unsafe release asset filename: {name!r}")
    return cleaned


def resolve_install_dir(is_windows: bool) -> Path:
    override = (os.environ.get("MUSED_INSTALL_DIR") or "").strip()
    if override:
        return Path(override)

    if is_windows:
        local_app_data = (os.environ.get("LOCALAPPDATA") or "").strip()
        if local_app_data:
            return Path(local_app_data) / "mused" / "bin"
        return Path.home() / "AppData" / "Local" / "mused" / "bin"

    xdg_bin = (os.environ.get("XDG_BIN_HOME") or "").strip()
    if xdg_bin:
        return Path(xdg_bin)
    return Path.home() / ".local" / "bin"


def _download_public_file(url: str, dest: Path) -> None:
    """Download a public release file without sending GITHUB_TOKEN or Authorization."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp, dest.open("wb") as out:
            shutil.copyfileobj(resp, out, length=65536)
    except (urllib.error.URLError, OSError) as exc:
        if dest.exists():
            dest.unlink(missing_ok=True)
        _die(f"Failed to download {url}: {exc}")


def _lookup_expected_sha256(sums_text: str, asset_name: str) -> str | None:
    exact: str | None = None
    basename_matches: list[str] = []

    for raw_line in sums_text.splitlines():
        trimmed = raw_line.strip()
        if not trimmed or trimmed.startswith("#"):
            continue
        match = _SHA256_LINE_RE.match(raw_line)
        if not match:
            continue
        digest = match.group(1).lower()
        entry = match.group(2).strip()
        if entry == asset_name:
            exact = digest
            break
        normalized = entry.replace("\\", "/")
        if normalized.rsplit("/", 1)[-1] == asset_name:
            basename_matches.append(digest)

    if exact is not None:
        return exact
    if len(basename_matches) == 1:
        return basename_matches[0]
    return None


def _compute_sha256(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest().lower()


def _verify_sha256(archive_path: Path, sums_path: Path, asset_name: str) -> str:
    sums_text = sums_path.read_text(encoding="utf-8", errors="replace")
    expected = _lookup_expected_sha256(sums_text, asset_name)
    if not expected or len(expected) != 64:
        archive_path.unlink(missing_ok=True)
        _die(
            f"Checksum entry for {asset_name} was not found in SHA256SUMS.txt. "
            "Deleted downloaded archive and aborted."
        )
    actual = _compute_sha256(archive_path)
    if not hmac.compare_digest(actual, expected):
        archive_path.unlink(missing_ok=True)
        _die(
            f"SHA256 mismatch for {asset_name}: expected {expected}, got {actual}. "
            "Deleted downloaded archive and aborted."
        )
    return actual


def _is_unsafe_archive_path(entry_name: str) -> bool:
    if not entry_name:
        return True
    if entry_name.startswith(("/", "\\")):
        return True
    if "\\" in entry_name:
        return True
    # Reject drive prefixes such as C:...
    if len(entry_name) >= 2 and entry_name[1] == ":":
        return True
    parts = [p for p in entry_name.split("/") if p not in ("", ".")]
    if any(p == ".." for p in parts):
        return True
    return False


def _extract_binary_from_tar(archive_path: Path, extract_dir: Path, bin_name: str) -> Path:
    extracted: Path | None = None
    with tarfile.open(archive_path, mode="r:gz") as tf:
        members = tf.getmembers()
        for member in members:
            if _is_unsafe_archive_path(member.name):
                _die(f"Refusing tar archive with unsafe path entry: {member.name!r}")
            if member.issym() or member.islnk():
                _die(f"Refusing tar archive with symlink/hardlink entry: {member.name!r}")
            if member.isdev() or member.isfifo():
                _die(f"Refusing tar archive with special device entry: {member.name!r}")

        for member in members:
            if not member.isfile():
                continue
            parts = [p for p in member.name.split("/") if p not in ("", ".")]
            if len(parts) <= 2 and parts and parts[-1] == bin_name:
                src = tf.extractfile(member)
                if src is None:
                    continue
                out_path = extract_dir / bin_name
                with src, out_path.open("wb") as out:
                    shutil.copyfileobj(src, out, length=65536)
                extracted = out_path
                break

    if extracted is None or not extracted.is_file():
        _die(f"Archive {archive_path.name} did not contain a regular '{bin_name}' binary.")
    return extracted


def _extract_binary_from_zip(archive_path: Path, extract_dir: Path, bin_name: str) -> Path:
    root = extract_dir.resolve()
    extracted: Path | None = None
    with zipfile.ZipFile(archive_path, mode="r") as zf:
        infos = zf.infolist()
        for info in infos:
            norm_name = info.filename.replace("\\", "/")
            if _is_unsafe_archive_path(norm_name):
                _die(f"Refusing zip archive with unsafe path entry: {info.filename!r}")
            unix_mode = info.external_attr >> 16
            if (unix_mode & 0o170000) == 0o120000:
                _die(f"Refusing zip archive with symlink entry: {info.filename!r}")
            dest_check = (root / norm_name).resolve()
            try:
                dest_check.relative_to(root)
            except ValueError:
                _die(f"Refusing zip-slip entry path: {info.filename!r}")

        for info in infos:
            if info.is_dir():
                continue
            norm_name = info.filename.replace("\\", "/")
            parts = [p for p in norm_name.split("/") if p not in ("", ".")]
            if len(parts) <= 2 and parts and parts[-1].lower() == bin_name.lower():
                out_path = extract_dir / bin_name
                with zf.open(info, "r") as src, out_path.open("wb") as out:
                    shutil.copyfileobj(src, out, length=65536)
                extracted = out_path
                break

    if extracted is None or not extracted.is_file():
        _die(f"Archive {archive_path.name} did not contain '{bin_name}'.")
    return extracted


def _cleanup_legacy_uv_unix() -> None:
    uv_bin = shutil.which("uv")
    if not uv_bin:
        return
    try:
        listed = subprocess.run(
            [uv_bin, "tool", "list"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=15,
            check=False,
        )
        has_mused = any(
            line.strip().split()[0] == "mused"
            for line in (listed.stdout or "").splitlines()
            if line.strip()
        )
        if has_mused:
            _log("Removing legacy uv-managed mused installation...")
            subprocess.run(
                [uv_bin, "tool", "uninstall", "mused"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=30,
                check=False,
            )
    except (OSError, subprocess.SubprocessError):
        pass


def _prepend_user_path_windows(install_dir: Path) -> None:
    dir_str = str(install_dir)
    current = os.environ.get("PATH", "")
    parts = [p for p in current.split(";") if p]
    if not any(p.rstrip("\\").lower() == dir_str.rstrip("\\").lower() for p in parts):
        os.environ["PATH"] = f"{dir_str};{current}" if current else dir_str

    try:
        import winreg  # type: ignore[import-not-found]

        with winreg.OpenKey(
            winreg.HKEY_CURRENT_USER,
            "Environment",
            0,
            winreg.KEY_READ | winreg.KEY_SET_VALUE,
        ) as key:
            try:
                user_path, reg_type = winreg.QueryValueEx(key, "Path")
            except FileNotFoundError:
                user_path, reg_type = "", winreg.REG_EXPAND_SZ
            user_parts = [p for p in str(user_path).split(";") if p]
            if not any(
                p.rstrip("\\").lower() == dir_str.rstrip("\\").lower()
                for p in user_parts
            ):
                new_path = f"{dir_str};{user_path}" if user_path else dir_str
                winreg.SetValueEx(key, "Path", 0, reg_type, new_path)
    except Exception:
        pass


def _atomic_install(src_bin: Path, dest_bin: Path, is_windows: bool) -> None:
    dest_bin.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".mused.tmp.",
        dir=str(dest_bin.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as out, src_bin.open("rb") as inp:
            shutil.copyfileobj(inp, out, length=65536)
            out.flush()
            os.fsync(out.fileno())
        if not is_windows:
            os.chmod(tmp_path, 0o755)
        os.replace(tmp_path, dest_bin)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def main() -> None:
    target = detect_target_triple()
    is_windows = os.name == "nt" or "windows" in target
    bin_name = "mused.exe" if is_windows else "mused"
    asset_name = validate_asset_filename(expected_asset_name(__version__, target))

    base_url = (
        os.environ.get("MUSED_RELEASES_BASE_URL") or DEFAULT_RELEASES_BASE_URL
    ).rstrip("/")
    tag = f"v{__version__.lstrip('vV')}"
    asset_url = f"{base_url}/{tag}/{asset_name}"
    sums_url = f"{base_url}/{tag}/SHA256SUMS.txt"

    install_dir = resolve_install_dir(is_windows)
    dest_bin = install_dir / bin_name

    _log(f"Migrating mused to native binary {tag} ({target})...")

    with tempfile.TemporaryDirectory(prefix="mused-migrate-") as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)
        sums_path = tmp_dir / "SHA256SUMS.txt"
        archive_path = tmp_dir / asset_name
        extract_dir = tmp_dir / "extract"
        extract_dir.mkdir(parents=True, exist_ok=True)

        _download_public_file(sums_url, sums_path)
        _download_public_file(asset_url, archive_path)
        digest = _verify_sha256(archive_path, sums_path, asset_name)
        _log(f"Verified SHA256 for {asset_name}: {digest}")

        if asset_name.endswith(".zip"):
            extracted = _extract_binary_from_zip(archive_path, extract_dir, bin_name)
        else:
            extracted = _extract_binary_from_tar(archive_path, extract_dir, bin_name)

        if not is_windows:
            _cleanup_legacy_uv_unix()

        _atomic_install(extracted, dest_bin, is_windows=is_windows)

        if is_windows:
            _prepend_user_path_windows(install_dir)
            if shutil.which("uv"):
                _log(
                    "Note: if a legacy uv shim remains, remove it later with: "
                    "uv tool uninstall mused"
                )

    _log(f"Installed native mused {__version__} at {dest_bin}")

    argv = [str(dest_bin), *sys.argv[1:]]
    if os.name == "nt":
        sys.exit(subprocess.call(argv))
    os.execv(str(dest_bin), argv)


if __name__ == "__main__":
    main()
