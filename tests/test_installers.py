"""Tests for cross-platform one-liner installers (install.sh and install.ps1)."""

from __future__ import annotations

import hashlib
import json
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from mused.core.updater import CANARY_GIT_SPEC, GITHUB_API_BASE, GITHUB_REPO

REPO_ROOT = Path(__file__).resolve().parent.parent
INSTALL_SH = REPO_ROOT / "install.sh"
INSTALL_PS1 = REPO_ROOT / "install.ps1"

ANSI_ESCAPE_RE = re.compile(r"\x1b\[")


def _write_executable(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8", newline="\n")
    path.chmod(0o755)


def _link_system_tools(bin_dir: Path, names: list[str]) -> None:
    for name in names:
        found = shutil.which(name)
        if found:
            target = bin_dir / name
            if not target.exists():
                target.symlink_to(found)


def _create_mock_curl(
    bin_dir: Path,
    *,
    log_file: Path,
    api_payloads: dict[str, tuple[int, str]],
    downloads: dict[str, bytes],
    uv_install_script: str = "",
) -> None:
    """Create a Python-backed mock curl executable for isolated POSIX tests."""
    config_path = bin_dir / "mock_curl_config.json"
    config_path.write_text(
        json.dumps(
            {
                "log_file": str(log_file),
                "api_payloads": api_payloads,
                "downloads": {k: v.hex() for k, v in downloads.items()},
                "uv_install_script": uv_install_script,
            }
        ),
        encoding="utf-8",
    )
    script = f"""#!{sys.executable}
import json
import os
import stat
import sys
from pathlib import Path

cfg = json.loads(Path({str(config_path)!r}).read_text(encoding="utf-8"))
args = sys.argv[1:]
headers = []
config_headers = []
config_mode = None
out_path = None
write_out = None
url = None
i = 0
while i < len(args):
    a = args[i]
    if a in ("-H", "--header"):
        headers.append(args[i + 1])
        i += 2
    elif a in ("-K", "--config"):
        cfg_file = Path(args[i + 1])
        config_mode = stat.S_IMODE(os.stat(cfg_file).st_mode)
        for line in cfg_file.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "header":
                value = value.strip()
                if value.startswith('"') and value.endswith('"'):
                    value = value[1:-1]
                config_headers.append(value)
        i += 2
    elif a in ("-o", "--output"):
        out_path = args[i + 1]
        i += 2
    elif a in ("-w", "--write-out"):
        write_out = args[i + 1]
        i += 2
    elif a.startswith("-"):
        i += 1
    else:
        url = a
        i += 1

with Path(cfg["log_file"]).open("a", encoding="utf-8") as fh:
    fh.write(
        json.dumps(
            {{
                "url": url,
                "headers": headers + config_headers,
                "argv_headers": headers,
                "config_headers": config_headers,
                "config_mode": config_mode,
                "argv": args,
                "out_path": out_path,
            }}
        )
        + "\\n"
    )

if url == "https://astral.sh/uv/install.sh":
    if out_path:
        Path(out_path).write_text(cfg["uv_install_script"], encoding="utf-8")
    else:
        sys.stdout.write(cfg["uv_install_script"])
    sys.exit(0)

if url in cfg["api_payloads"]:
    status, body = cfg["api_payloads"][url]
    if out_path:
        Path(out_path).write_text(body, encoding="utf-8")
    elif not (write_out and "%{{http_code}}" in write_out):
        sys.stdout.write(body)
    if write_out:
        sys.stdout.write(write_out.replace("%{{http_code}}", str(status)))
    if status >= 400 and not write_out:
        sys.exit(22)
    sys.exit(0)

if url in cfg["downloads"]:
    data = bytes.fromhex(cfg["downloads"][url])
    if out_path:
        Path(out_path).write_bytes(data)
    else:
        sys.stdout.buffer.write(data)
    if write_out:
        sys.stdout.write(write_out.replace("%{{http_code}}", "200"))
    sys.exit(0)

if write_out:
    if out_path:
        Path(out_path).write_text('{{"message":"Not Found"}}', encoding="utf-8")
    sys.stdout.write(write_out.replace("%{{http_code}}", "404"))
    sys.exit(0)

sys.stderr.write(f"mock curl: unexpected URL {{url}}\\n")
sys.exit(22)
"""
    _write_executable(bin_dir / "curl", script)


def _create_mock_uv(bin_dir: Path, *, log_file: Path) -> None:
    script = f"""#!{sys.executable}
import json
import sys
from pathlib import Path

with Path({str(log_file)!r}).open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"argv": sys.argv[1:]}}) + "\\n")
print("mock uv ok")
"""
    _write_executable(bin_dir / "uv", script)


def test_install_sh_passes_posix_syntax_and_dry_run_flags() -> None:
    assert INSTALL_SH.is_file(), f"Missing {INSTALL_SH}"
    content = INSTALL_SH.read_text(encoding="utf-8")

    # Strict POSIX sh header, set -eu, and plain-English output (no ANSI escapes).
    assert content.startswith("#!/bin/sh\n")
    assert "set -eu" in content
    assert not ANSI_ESCAPE_RE.search(content)
    assert "\\033[" not in content
    assert "\\x1b[" not in content

    # Required constants and mechanisms matching mused/core/updater.py.
    assert GITHUB_REPO in content
    assert GITHUB_API_BASE in content or "https://api.github.com/repos/${REPO}" in content
    assert "git+https://github.com/" in content
    assert "@main" in content
    assert "https://astral.sh/uv/install.sh" in content
    assert "SHA256SUMS.txt" in content
    assert "--progress-bar" in content
    assert "--progress=bar:force" in content
    assert "sha256sum" in content
    assert "shasum -a 256" in content
    assert "GITHUB_TOKEN" in content
    assert "uv tool install --force" in content
    assert "trap cleanup EXIT" in content
    assert "trap 'exit 130' INT" in content
    assert "trap 'exit 143' TERM" in content
    assert "trap 'exit 129' HUP" in content

    if sys.platform != "win32":
        mode = INSTALL_SH.stat().st_mode
        assert bool(mode & stat.S_IXUSR), "install.sh must be executable (chmod +x)"

    sh_bin = shutil.which("sh")
    if sys.platform == "win32" or sh_bin is None:
        pytest.skip("POSIX sh not available on this platform")

    # Syntax check with sh -n (and dash -n if installed).
    syntax_proc = subprocess.run(
        [sh_bin, "-n", str(INSTALL_SH)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert syntax_proc.returncode == 0, syntax_proc.stderr

    dash_bin = shutil.which("dash")
    if dash_bin:
        dash_proc = subprocess.run(
            [dash_bin, "-n", str(INSTALL_SH)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert dash_proc.returncode == 0, dash_proc.stderr

    # Help output
    help_proc = subprocess.run(
        [sh_bin, str(INSTALL_SH), "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert help_proc.returncode == 0, help_proc.stderr
    assert "--canary" in help_proc.stdout
    assert "--version" in help_proc.stdout
    assert "--dry-run" in help_proc.stdout
    assert "--yes" in help_proc.stdout
    assert not ANSI_ESCAPE_RE.search(help_proc.stdout)

    # Dry-run default (latest stable release)
    dry_default = subprocess.run(
        [sh_bin, str(INSTALL_SH), "--dry-run"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert dry_default.returncode == 0, dry_default.stderr
    assert "███    ███ ██    ██ ███████ ███████ ██████" in dry_default.stdout
    assert "DISCLAIMER:" in dry_default.stdout
    assert "Meta AI" in dry_default.stdout
    assert "banning" in dry_default.stdout
    assert "releases/latest" in dry_default.stdout
    assert "SHA256SUMS.txt" in dry_default.stdout
    assert "uv tool install --force" in dry_default.stdout
    assert not ANSI_ESCAPE_RE.search(dry_default.stdout)

    # Dry-run canary
    dry_canary = subprocess.run(
        [sh_bin, str(INSTALL_SH), "--canary", "--dry-run"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert dry_canary.returncode == 0, dry_canary.stderr
    assert CANARY_GIT_SPEC in dry_canary.stdout
    assert "uv tool install --force" in dry_canary.stdout

    # Dry-run specific version
    dry_ver = subprocess.run(
        [sh_bin, str(INSTALL_SH), "--version", "v0.1.0", "--dry-run"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert dry_ver.returncode == 0, dry_ver.stderr
    assert "v0.1.0" in dry_ver.stdout
    assert "SHA256SUMS.txt" in dry_ver.stdout

    # Reject mutually exclusive flags and unknown flags
    bad_combo = subprocess.run(
        [sh_bin, str(INSTALL_SH), "--canary", "--version", "v0.1.0", "--dry-run"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_combo.returncode != 0
    assert bad_combo.stderr.strip()

    bad_flag = subprocess.run(
        [sh_bin, str(INSTALL_SH), "--not-a-real-flag"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert bad_flag.returncode != 0
    assert bad_flag.stderr.strip()


@pytest.mark.skipif(sys.platform == "win32" or shutil.which("sh") is None, reason="POSIX sh only")
def test_install_sh_verified_wheel_github_token_hygiene_and_cleanup(tmp_path: Path) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _link_system_tools(
        bin_dir,
        ["awk", "basename", "cat", "chmod", "dirname", "grep", "mktemp", "rm", "sed", "sha256sum", "tr"],
    )

    wheel_name = "mused-0.2.0-py3-none-any.whl"
    wheel_bytes = b"PK\x03\x04fake-mused-wheel-payload"
    wheel_sha = hashlib.sha256(wheel_bytes).hexdigest()
    wheel_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.2.0/{wheel_name}"
    sums_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.2.0/SHA256SUMS.txt"
    sums_bytes = f"{wheel_sha}  {wheel_name}\n".encode()

    release_json = json.dumps(
        {
            "tag_name": "v0.2.0",
            "assets": [
                {"name": wheel_name, "browser_download_url": wheel_url},
                {"name": "SHA256SUMS.txt", "browser_download_url": sums_url},
            ],
        }
    )

    curl_log = tmp_path / "curl.jsonl"
    uv_log = tmp_path / "uv.jsonl"
    _create_mock_curl(
        bin_dir,
        log_file=curl_log,
        api_payloads={f"{GITHUB_API_BASE}/releases/latest": (200, release_json)},
        downloads={wheel_url: wheel_bytes, sums_url: sums_bytes},
    )
    _create_mock_uv(bin_dir, log_file=uv_log)

    tmp_work = tmp_path / "worktmp"
    tmp_work.mkdir()
    env = {
        "PATH": str(bin_dir),
        "HOME": str(tmp_path / "home"),
        "TMPDIR": str(tmp_work),
        "GITHUB_TOKEN": "ghp_test_token_12345",
    }

    proc = subprocess.run(
        [shutil.which("sh") or "/bin/sh", str(INSTALL_SH)],
        env=env,
        input="y\n",
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert "DISCLAIMER:" in proc.stdout
    assert "Meta AI" in proc.stdout
    assert "ghp_test_token_12345" not in proc.stdout
    assert "ghp_test_token_12345" not in proc.stderr

    # Verify GITHUB_TOKEN sent ONLY to GitHub API, never to asset downloads.
    curl_calls = [json.loads(line) for line in curl_log.read_text(encoding="utf-8").splitlines()]
    assert len(curl_calls) == 3
    api_call = next(c for c in curl_calls if c["url"] == f"{GITHUB_API_BASE}/releases/latest")
    assert any("Authorization: Bearer ghp_test_token_12345" in h for h in api_call["headers"])
    # The token must travel only through a 0600 curl config file (-K), never via argv.
    assert api_call["config_headers"] == ["Authorization: Bearer ghp_test_token_12345"]
    assert api_call["config_mode"] == 0o600
    assert not any("ghp_test_token_12345" in arg for arg in api_call["argv"])
    assert not any("authorization" in h.lower() for h in api_call["argv_headers"])
    for call in curl_calls:
        assert not any("ghp_test_token_12345" in arg for arg in call["argv"])
    for dl_call in curl_calls:
        if dl_call["url"] in (wheel_url, sums_url):
            assert not any("authorization" in h.lower() for h in dl_call["headers"])

    # Verify uv tool install --force <wheel_path> was invoked and progress bar reached 100%.
    assert "[########################] 100%" in proc.stdout
    uv_calls = [json.loads(line) for line in uv_log.read_text(encoding="utf-8").splitlines()]
    assert len(uv_calls) == 1
    assert uv_calls[0]["argv"][:3] == ["tool", "install", "--force"]
    assert uv_calls[0]["argv"][3].endswith(wheel_name)

    # Verify trap cleaned up the temporary directory.
    assert list(tmp_work.iterdir()) == []


@pytest.mark.skipif(sys.platform == "win32" or shutil.which("sh") is None, reason="POSIX sh only")
def test_install_sh_aborts_on_sha256_mismatch_and_cleans_temp_dir(tmp_path: Path) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _link_system_tools(
        bin_dir,
        ["awk", "basename", "cat", "chmod", "dirname", "grep", "mktemp", "rm", "sed", "sha256sum", "tr"],
    )

    wheel_name = "mused-0.2.0-py3-none-any.whl"
    wheel_bytes = b"tampered-wheel-bytes"
    wheel_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.2.0/{wheel_name}"
    sums_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.2.0/SHA256SUMS.txt"
    bad_sums = f"{'0' * 64}  {wheel_name}\n".encode()

    release_json = json.dumps(
        {
            "tag_name": "v0.2.0",
            "assets": [
                {"name": wheel_name, "browser_download_url": wheel_url},
                {"name": "SHA256SUMS.txt", "browser_download_url": sums_url},
            ],
        }
    )

    curl_log = tmp_path / "curl.jsonl"
    uv_log = tmp_path / "uv.jsonl"
    _create_mock_curl(
        bin_dir,
        log_file=curl_log,
        api_payloads={f"{GITHUB_API_BASE}/releases/latest": (200, release_json)},
        downloads={wheel_url: wheel_bytes, sums_url: bad_sums},
    )
    _create_mock_uv(bin_dir, log_file=uv_log)

    tmp_work = tmp_path / "worktmp"
    tmp_work.mkdir()
    env = {
        "PATH": str(bin_dir),
        "HOME": str(tmp_path / "home"),
        "TMPDIR": str(tmp_work),
    }

    proc = subprocess.run(
        [shutil.which("sh") or "/bin/sh", str(INSTALL_SH), "--yes"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode != 0
    assert "mismatch" in proc.stderr.lower() or "checksum" in proc.stderr.lower()
    assert not uv_log.exists(), "uv must not be called when SHA256 verification fails"
    assert list(tmp_work.iterdir()) == [], "temp dir must be cleaned up on SHA256 failure"


@pytest.mark.skipif(sys.platform == "win32" or shutil.which("sh") is None, reason="POSIX sh only")
def test_install_sh_disclaimer_rejection_aborts_before_network_or_uv(tmp_path: Path) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _link_system_tools(
        bin_dir,
        ["awk", "basename", "cat", "chmod", "dirname", "grep", "mktemp", "rm", "sed", "sha256sum", "tr"],
    )

    curl_log = tmp_path / "curl.jsonl"
    uv_log = tmp_path / "uv.jsonl"
    _create_mock_curl(bin_dir, log_file=curl_log, api_payloads={}, downloads={})
    _create_mock_uv(bin_dir, log_file=uv_log)

    env = {
        "PATH": str(bin_dir),
        "HOME": str(tmp_path / "home"),
        "TMPDIR": str(tmp_path),
    }

    # Explicit "n" or empty input (default N) must abort before touching network or uv.
    for reply in ("n\n", "\n", ""):
        proc = subprocess.run(
            [shutil.which("sh") or "/bin/sh", str(INSTALL_SH)],
            env=env,
            input=reply,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode != 0
        assert "DISCLAIMER:" in proc.stdout
        assert "Meta AI" in proc.stdout
        assert "banning" in proc.stdout
        assert "aborted" in proc.stderr.lower()
        assert not curl_log.exists(), "curl must not be called when disclaimer is declined"
        assert not uv_log.exists(), "uv must not be called when disclaimer is declined"


@pytest.mark.skipif(sys.platform == "win32" or shutil.which("sh") is None, reason="POSIX sh only")
def test_install_sh_canary_version_fallback_and_uv_bootstrap(tmp_path: Path) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _link_system_tools(
        bin_dir,
        ["awk", "basename", "cat", "chmod", "dirname", "grep", "mkdir", "mktemp", "rm", "sed", "sh", "tr"],
    )

    # Provide shasum wrapper (instead of sha256sum) to verify shasum -a 256 fallback too.
    shasum_script = f"""#!{sys.executable}
import hashlib
import sys
from pathlib import Path

assert sys.argv[1:3] == ["-a", "256"], f"unexpected args: {{sys.argv[1:]}}"
target = Path(sys.argv[3])
print(f"{{hashlib.sha256(target.read_bytes()).hexdigest()}}  {{target}}")
"""
    _write_executable(bin_dir / "shasum", shasum_script)

    home_dir = tmp_path / "home"
    local_bin = home_dir / ".local" / "bin"
    uv_log = tmp_path / "uv.jsonl"
    curl_log = tmp_path / "curl.jsonl"

    # Mock uv installer script that creates $HOME/.local/bin/uv.
    uv_bootstrap_script = f"""#!/bin/sh
set -eu
mkdir -p "$HOME/.local/bin"
cat > "$HOME/.local/bin/uv" <<'EOF'
#!{sys.executable}
import json, sys
from pathlib import Path
with Path({str(uv_log)!r}).open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"argv": sys.argv[1:]}}) + "\\n")
EOF
chmod +x "$HOME/.local/bin/uv"
"""

    wheel_name = "mused-0.1.0-py3-none-any.whl"
    wheel_bytes = b"wheel-0.1.0-bytes"
    wheel_sha = hashlib.sha256(wheel_bytes).hexdigest()
    wheel_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.1.0/{wheel_name}"
    sums_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.1.0/SHA256SUMS.txt"
    release_json = json.dumps(
        {
            "tag_name": "v0.1.0",
            "assets": [
                {"name": wheel_name, "browser_download_url": wheel_url},
                {"name": "SHA256SUMS.txt", "browser_download_url": sums_url},
            ],
        }
    )

    _create_mock_curl(
        bin_dir,
        log_file=curl_log,
        api_payloads={
            f"{GITHUB_API_BASE}/releases/tags/0.1.0": (404, '{"message":"Not Found"}'),
            f"{GITHUB_API_BASE}/releases/tags/v0.1.0": (200, release_json),
        },
        downloads={
            wheel_url: wheel_bytes,
            sums_url: f"{wheel_sha}  {wheel_name}\n".encode(),
        },
        uv_install_script=uv_bootstrap_script,
    )

    tmp_work = tmp_path / "worktmp"
    tmp_work.mkdir()
    env = {
        "PATH": str(bin_dir),
        "HOME": str(home_dir),
        "TMPDIR": str(tmp_work),
    }

    # 1. --version 0.1.0 (missing uv -> bootstraps uv, retries v0.1.0 tag, uses shasum -a 256)
    proc = subprocess.run(
        [shutil.which("sh") or "/bin/sh", str(INSTALL_SH), "--yes", "--version", "0.1.0"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert (local_bin / "uv").is_file()
    uv_calls = [json.loads(line) for line in uv_log.read_text(encoding="utf-8").splitlines()]
    assert len(uv_calls) == 1
    assert uv_calls[0]["argv"][:3] == ["tool", "install", "--force"]
    assert uv_calls[0]["argv"][3].endswith(wheel_name)
    assert list(tmp_work.iterdir()) == []

    # 2. --canary with MUSED_ACCEPT_DISCLAIMER=1 (now uv exists in $HOME/.local/bin -> installs canary git spec)
    proc_canary = subprocess.run(
        [shutil.which("sh") or "/bin/sh", str(INSTALL_SH), "--canary"],
        env={**env, "MUSED_ACCEPT_DISCLAIMER": "1"},
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc_canary.returncode == 0, f"stdout={proc_canary.stdout}\nstderr={proc_canary.stderr}"
    uv_calls = [json.loads(line) for line in uv_log.read_text(encoding="utf-8").splitlines()]
    assert len(uv_calls) == 2
    assert uv_calls[1]["argv"] == ["tool", "install", "--force", CANARY_GIT_SPEC]


@pytest.mark.skipif(sys.platform == "win32" or shutil.which("sh") is None, reason="POSIX sh only")
def test_install_sh_python3_json_parser_and_checksum_variants(tmp_path: Path) -> None:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    _link_system_tools(
        bin_dir,
        ["awk", "basename", "cat", "chmod", "dirname", "grep", "mktemp", "rm", "sed", "sha256sum", "tr"],
    )
    (bin_dir / "python3").symlink_to(sys.executable)

    wheel_name = "mused-0.3.0-py3-none-any.whl"
    wheel_bytes = b"wheel-0.3.0-payload"
    wheel_sha = hashlib.sha256(wheel_bytes).hexdigest().upper()
    wheel_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.3.0/{wheel_name}"
    sums_url = f"https://github.com/{GITHUB_REPO}/releases/download/v0.3.0/SHA256SUMS.txt"
    sums_bytes = f"# release checksums\r\n{wheel_sha} *dist/{wheel_name}\r\n".encode()

    release_json = json.dumps(
        {
            "tag_name": "v0.3.0",
            "assets": [
                {"name": "other-1.0.0-py3-none-any.whl", "browser_download_url": "https://example.invalid/other.whl"},
                {"name": wheel_name, "browser_download_url": wheel_url},
                {"name": "SHA256SUMS.txt", "browser_download_url": sums_url},
            ],
        },
        indent=2,
    )

    curl_log = tmp_path / "curl.jsonl"
    uv_log = tmp_path / "uv.jsonl"
    _create_mock_curl(
        bin_dir,
        log_file=curl_log,
        api_payloads={f"{GITHUB_API_BASE}/releases/latest": (200, release_json)},
        downloads={wheel_url: wheel_bytes, sums_url: sums_bytes},
    )
    _create_mock_uv(bin_dir, log_file=uv_log)

    tmp_work = tmp_path / "worktmp"
    tmp_work.mkdir()
    env = {
        "PATH": str(bin_dir),
        "HOME": str(tmp_path / "home"),
        "TMPDIR": f"{tmp_work}/",
        "GITHUB_TOKEN": "   ",
    }

    proc = subprocess.run(
        [shutil.which("sh") or "/bin/sh", str(INSTALL_SH), "-y"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"

    # Whitespace-only GITHUB_TOKEN must not send an Authorization header anywhere.
    curl_calls = [json.loads(line) for line in curl_log.read_text(encoding="utf-8").splitlines()]
    assert len(curl_calls) == 3
    for call in curl_calls:
        assert not any("authorization" in h.lower() for h in call["headers"])

    uv_calls = [json.loads(line) for line in uv_log.read_text(encoding="utf-8").splitlines()]
    assert len(uv_calls) == 1
    assert uv_calls[0]["argv"][:3] == ["tool", "install", "--force"]
    assert uv_calls[0]["argv"][3].endswith(wheel_name)
    assert list(tmp_work.iterdir()) == []


def test_install_ps1_contains_canary_version_and_sha256_check() -> None:
    assert INSTALL_PS1.is_file(), f"Missing {INSTALL_PS1}"
    content = INSTALL_PS1.read_text(encoding="utf-8")

    # Plain-English, no ANSI escape sequences.
    assert not ANSI_ESCAPE_RE.search(content)
    assert "`e[" not in content

    # Required PowerShell parameters & flags.
    assert "[switch]$Canary" in content
    assert "[string]$Version" in content
    assert "[switch]$DryRun" in content
    assert "[switch]$Yes" in content
    assert "[switch]$Help" in content

    # Disclaimer & confirmation gate before Ensure-Uv.
    assert "███    ███ ██    ██ ███████ ███████ ██████" in content
    assert "DISCLAIMER:" in content
    assert "Meta AI" in content
    assert "banning" in content
    assert "MUSED_ACCEPT_DISCLAIMER" in content
    assert "Read-Host" in content
    confirm_call = re.search(r"(?m)^Confirm-Disclaimer\r?$", content)
    ensure_uv_call = re.search(r"(?m)^\$uvExe = Ensure-Uv\r?$", content)
    assert confirm_call is not None and ensure_uv_call is not None
    assert confirm_call.start() < ensure_uv_call.start()

    # Repo, canary URL, uv bootstrap URL, and checksum verification.
    assert GITHUB_REPO in content
    assert "https://api.github.com/repos/" in content
    assert "git+https://github.com/" in content
    assert "@main" in content
    assert "https://astral.sh/uv/install.ps1" in content
    assert "SHA256SUMS.txt" in content
    assert "Format-ProgressBar" in content
    assert "-ShowProgress" in content
    assert "Get-FileHash" in content
    assert "SHA256" in content
    assert "GITHUB_TOKEN" in content
    assert "finally" in content
    assert "uv" in content
    assert "tool" in content
    assert "--force" in content

    # Third-party uv bootstrapper must run in an isolated child scope with StrictMode disabled.
    assert re.search(
        r"&\s*\{\s*Set-StrictMode\s+-Off\s*(?:;|\r?\n)\s*Invoke-Expression\s+\$installerScript\s*\}",
        content,
    )

    # Basic syntax sanity: balanced curly braces.
    assert content.count("{") == content.count("}")

    # If PowerShell is installed on the test machine, validate parsing & dry-run execution.
    pwsh = shutil.which("pwsh") or shutil.which("powershell")
    if pwsh:
        parse_cmd = (
            "$errors = $null; "
            f"[System.Management.Automation.Language.Parser]::ParseFile('{INSTALL_PS1}', [ref]$null, [ref]$errors) | Out-Null; "
            "if ($errors -and $errors.Count -gt 0) { $errors | ForEach-Object { Write-Error $_.Message }; exit 1 }"
        )
        parse_proc = subprocess.run(
            [pwsh, "-NoProfile", "-Command", parse_cmd],
            capture_output=True,
            text=True,
            check=False,
        )
        assert parse_proc.returncode == 0, parse_proc.stderr

        dry_proc = subprocess.run(
            [pwsh, "-NoProfile", "-File", str(INSTALL_PS1), "-Canary", "-DryRun"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert dry_proc.returncode == 0, dry_proc.stderr
        assert CANARY_GIT_SPEC in dry_proc.stdout
