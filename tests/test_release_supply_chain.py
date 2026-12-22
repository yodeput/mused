"""Release and CI supply-chain checks (pinned actions, installer assets, attestations)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"


# ---------------------------------------------------------------------------
# M1 / L9: workflow supply-chain checks
# ---------------------------------------------------------------------------

_USES_RE = re.compile(r"^\s*-?\s*uses:\s*(\S+)(.*)$")


def _workflow_texts() -> dict[str, str]:
    return {p.name: p.read_text(encoding="utf-8") for p in sorted(WORKFLOWS_DIR.glob("*.yml"))}


def test_every_action_is_pinned_to_full_commit_sha() -> None:
    texts = _workflow_texts()
    assert {"ci.yml", "release.yml"} <= set(texts)
    seen: set[str] = set()
    for name, text in texts.items():
        for line in text.splitlines():
            m = _USES_RE.match(line)
            if not m:
                continue
            ref, rest = m.group(1), m.group(2)
            action, _, sha = ref.partition("@")
            assert re.fullmatch(r"[0-9a-f]{40}", sha), f"{name}: {ref} is not pinned to a commit SHA"
            assert re.search(r"#\s*v\d+\.\d+\.\d+", rest), f"{name}: {ref} lacks a '# vX.Y.Z' comment"
            seen.add(action)
    assert {
        "actions/checkout",
        "actions/setup-python",
        "actions/upload-artifact",
        "actions/download-artifact",
        "actions/attest-build-provenance",
        "softprops/action-gh-release",
        "pypa/gh-action-pypi-publish",
    } <= seen


def test_release_publishes_installers_with_checksums_and_attestations() -> None:
    release = _workflow_texts()["release.yml"]
    assert "cp install.sh install.ps1 dist/" in release
    assert "sha256sum *.whl *.tar.gz install.sh install.ps1 > SHA256SUMS.txt" in release
    assert release.count("dist/install.sh") >= 3
    assert release.count("dist/install.ps1") >= 3
    assert "actions/attest-build-provenance@" in release
    assert "id-token: write" in release
    assert "attestations: write" in release
    assert "cp dist/*.whl dist/*.tar.gz pypi-dist/" in release


def test_workflows_parse_as_yaml() -> None:
    yaml = pytest.importorskip("yaml")
    for name, text in _workflow_texts().items():
        doc = yaml.safe_load(text)
        assert isinstance(doc, dict), name
        assert "jobs" in doc, name
    release = yaml.safe_load(_workflow_texts()["release.yml"])
    build_perms = release["jobs"]["build"]["permissions"]
    assert build_perms["id-token"] == "write"
    assert build_perms["attestations"] == "write"


def test_security_md_documents_release_trust_model() -> None:
    text = (REPO_ROOT / "SECURITY.md").read_text(encoding="utf-8")
    for needle in ("gh attestation verify", "SHA256SUMS.txt", "--canary", "curl | sh", "uv", "provenance"):
        assert needle in text, needle
