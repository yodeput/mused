# Contributing to `mused`

Thank you for your interest in contributing to `mused` (<https://github.com/yodeput/mused>)!

`mused` is an unofficial, MIT-licensed plain-text CLI, MCP server, and ACP v1 bridge for personal Muse (`muse.ai`) cloud agents.

## Prerequisites

- Python **3.10 or newer** (CI tests Python 3.10, 3.11, 3.12, and 3.13 on Linux, macOS, and Windows)
- `git`
- Optional: `uv` (if testing installer or tool-env workflows)

## Local Setup

Clone the repository and install `mused` in editable mode with development dependencies:

```bash
git clone https://github.com/yodeput/mused.git
cd mused
python -m venv .venv
source .venv/bin/activate  # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

## Architecture Overview

`mused` is organized into four layers:

- `mused/core/` — Noise-XX / protobuf Muse gateway and packaged protocol descriptors (`mused/core/assets/`), zero-Node Chromium CDP and manual auth, streaming media/widget parser, live usage client, cross-platform config/locking, project registry, local skills sync, `.gitignore`-aware workspace sync, explicit self-updater, and the unified `MuseClient` facade.
- `mused/cli/` — Strictly plain-text `argparse` CLI (`mused`) with `--json` output on every subcommand.
- `mused/mcp/` — Harness-agnostic FastMCP server exposing 25 general tools over `stdio`, `streamable-http`, and `sse`.
- `mused/acp/` — Modular ACP v1 server (`mused acp`) with session persistence, native modes (`ask`, `auto_edits`, `full_auto`), unified `session/request_permission` gating, confined local workspace `fs/*` tools with inline diffs, client-neutral local MCP bridge, slash commands, and native prompt suggestions.

## Verification Commands

Run lint, tests, and package checks before opening a pull request:

```bash
# Lint
ruff check .

# Full test suite (with 30s per-test timeout matching CI)
pytest -v --timeout=30

# Distribution build & metadata validation
python -m build
twine check dist/*
```

## Engineering Guidelines

Please keep these project invariants in mind when making changes:

1. **Strictly English:** All CLI help, output, errors, comments, tests, documentation, and commit messages must be in English.
2. **Plain-text CLI (No TUI):** Keep the CLI strictly plain-text on stdout/stderr with machine-readable `--json` output. Do not add curses/Textual/Rich TUIs or interactive terminal UIs.
3. **Zero Node.js / Playwright runtime dependencies:** Authentication relies on local Chromium CDP over `curl_cffi` WebSocket plus `--manual` fallback.
4. **Cross-platform compatibility:** Guard POSIX-only modules (`fcntl`, `os.chmod` nuances) cleanly so imports and tests succeed on Linux, macOS, and Windows.
5. **Packaged protocol assets:** Load files in `mused/core/assets/` exclusively via `importlib.resources` (never via `cwd`-relative paths).
6. **Explicit-only update checks:** Never add background or passive update checks to normal commands; update network requests belong strictly in `mused update`.
7. **Security and hygiene:** Preserve `0600` atomic writes for cookies/state, keep non-loopback HTTP/SSE MCP auth checks intact, preserve ACP `cwd` confinement, and never commit personal paths, local scratch files, or credentials.

## Submitting a Pull Request

1. Create a feature or fix branch from `main`.
2. Write focused commits using conventional prefixes (for example, `feat(cli): ...`, `fix(acp): ...`, `docs: ...`, `ci: ...`).
3. Add or update unit tests in `tests/` covering your change.
4. Verify `ruff check .` and `pytest -v --timeout=30` pass cleanly.
5. Open a pull request on <https://github.com/yodeput/mused/pulls> and complete the PR checklist.

## License and Attribution

By contributing, you agree that your contributions will be licensed under the [MIT License](LICENSE). Preserve the upstream copyright notices and attributions in `LICENSE`.
