# Changelog

All notable changes to `mused` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-22

Pure-Rust native executable migration of `mused`, an unofficial muse ACP & MCP Server for personal Muse (`muse.ai`) cloud agents. Preserves full CLI, MCP, and ACP v1 parity while eliminating all Python, `uv`, and Node.js runtime dependencies.

### Changed

- **Pure-Rust Single Binary Workspace (`crates/mused-core`, `mused-mcp`, `mused-acp`, `mused-cli`):**
  - Replaced the Python prototype with a standalone native Rust binary built across 5 prebuilt release targets (`x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-pc-windows-msvc`) with compile-time embedded protobuf descriptors and route tables.
  - Native Chromium CDP authentication (`tokio-tungstenite`), Noise-XX WebSocket gateway (`snow` + `prost`, including full-duplex binary streams), live `delta_stream` & history parser, self-healing `usage` client, POSIX `0600` atomic state/cookie storage with `fs2` locking, 25-tool MCP server (`stdio`, `streamable-http`, `sse` with constant-time bearer auth), and full ACP v1 server (14 slash commands including `/context` and `/browser`, confined `fs/*` workspace tools, unlimited-round local MCP bridge, inline VM media & attachments, live context window meter, auto-title sync, structured `plan` checklists, typed VM tool-call kinds with local `cwd` path mapping, cloud subagent cards, native prompt suggestions, and loopback Live VM Browser Preview with **Take Control** / **Give Back Control** / **Stop** over noVNC + Noise-XX).
- **Live VM Browser Viewer (`mused browser` & ACP `/browser`):**
  - Added a loopback-only (`127.0.0.1`), 256-bit token-authenticated live browser viewer bridging WebSocket RFB frames over Noise-XX (`browser_stream.attach`) with `browser_task.{get,present,takeover,heartbeat,release,stop,close,viewer}`, auto-opening in ACP client browser side panels (`preview_open`) when available, and attaching the live preview URL to `Muse VM Browser` tool cards with lazy on-demand fallback snapshot loading.
- **Zero-Dependency Native Installers (`install.sh`, `install.ps1`):**
  - Rewrote both POSIX and PowerShell installers to download and verify prebuilt native archives against `SHA256SUMS.txt` with tar/zip-slip validation, atomic binary installation, and zero Python/`uv`/Node.js dependencies.
- **Self-Replacing Native Updater (`mused update`):**
  - Replaced `uv`/`pipx`/`pip` updater backend with direct GitHub Releases native archive download, constant-time SHA-256 verification, tar/zip-slip checks, and atomic executable replacement.
- **Upgrading from `0.1.x`:**
  - Existing `0.1.x` users can upgrade seamlessly via either `mused update` (via the stdlib-only `0.2.0` migration bridge wheel) or re-running `install.sh` / `install.ps1`, preserving `~/.config/mused/` credentials with zero re-login required.
- **Serial Staged CI & Release Workflows:**
  - Migrated `.github/workflows/ci.yml` (`lint` -> serial `test` on Linux/macOS/Windows) and `.github/workflows/release.yml` (`test` -> serial 5-target `build` with static musl checks & macOS ad-hoc `codesign` -> `release` with `SHA256SUMS.txt` and Sigstore SLSA build provenance attestations). Every action is pinned to a 40-character commit SHA.

### Removed

- Removed legacy Python package sources (`mused/`, `tests/`, `pyproject.toml`) and PyPI publishing job.

## [0.1.1] - 2026-12-22

### Added

- **Auth:** `mused login` now attaches to an already-running Chromium browser with remote debugging enabled by default (`DevToolsActivePort` or `127.0.0.1:9222`), opens `https://muse.ai/` in a new tab, and leaves the browser open after capturing cookies.
- **Auth:** Added `--cdp-url` (`MUSED_CDP_URL`) and `--no-attach` flags to `mused login`.

### Fixed

- **Auth:** Isolated Chromium fallback now passes `--use-mock-keychain` (macOS) and `--password-store=basic` (Linux) to avoid OS keyring stalls, and captures browser `stderr` diagnostics on startup errors.
- **ACP:** Downloaded Muse media attachments now render as clean Markdown embeds and bullet links under `**Attachments:**` instead of raw `ResourceContentBlock` chunks.

## [0.1.0] - 2026-12-22

Initial public release of `mused`, an unofficial muse ACP & MCP Server for personal Muse (`muse.ai`) cloud agents.

### Security

- ACP: edits, writes, and patches targeting `.git/**` always require an explicit permission prompt (never auto-approved or cached); unknown permission option IDs now fail closed; MCP server-level remembered decisions work for dotted server names.
- ACP: sessions whose `cwd` is a filesystem root, `$HOME`, or `~/.ssh` / `~/.aws` / `~/.gnupg` / `~/.config` no longer get local workspace tools or automatic patch application.
- ACP: `/push-cwd` permission prompts include a preview of the files to upload; `/approve <id>` now requires an explicit decision.
- CLI: new `mused push-cwd --dry-run` lists files, count, and total size without contacting Muse; sensitive home subdirectories are refused as sync roots; `mused login --manual` warns about terminal scrollback; `--json` output redacts credential-like keys.
- MCP: `muse_upload`, `muse_send`, and `muse_download` local paths are confined to the working directory and the download directory unless `--allow-any-path` / `MUSED_MCP_ALLOW_ANY_PATH=1` is set.
- Auth: CDP login only accepts a loopback DevTools WebSocket URL on the launched port; cookie-bearing muse.ai requests no longer follow redirects; a verified login removes the stale `cookies.txt.bak`.
- Installer: `install.sh` passes `GITHUB_TOKEN` to `curl` via a temporary `0600` config file instead of the command line and disables redirects for the `wget` fallback.
- Release: all GitHub Actions are pinned to commit SHAs; releases publish `install.sh` and `install.ps1` covered by `SHA256SUMS.txt` plus build provenance attestations.

### Added

- **Core Gateway & Client (`mused/core/`):**
  - Noise-XX WebSocket and protobuf gateway with bundled protocol descriptors loaded via `importlib.resources`.
  - Zero-Node.js authentication via local Chromium CDP WebSocket plus `--manual` cookie import (`Cookie:` header, cURL, Netscape `cookies.txt`, JSON) and `mused logout`.
  - Live `delta_stream` and history parser with commentary classification, interactive choice/widget extraction, and chunked file upload/download.
  - Self-healing live usage/quota client (`fetchSubscriptionAction`) with automatic `Next-Action` ID rediscovery and reset countdown formatting.
  - Cross-platform configuration and state storage (`MUSED_*`, `XDG_*`) with POSIX `0600` atomic writes and cross-platform file locking.
  - Local project registry, `SKILL.md` discovery and VM sync, `.gitignore`-aware workspace delta sync, and `git apply` patch workflow.
  - Explicit-only self-updater (`mused update`) supporting stable/canary channels, installer method detection (`uv`, `pipx`, editable git, `pip` venv, system), and `SHA256SUMS.txt` verification.
- **Plain-Text CLI (`mused/cli/`):**
  - Full `mused` command suite with strictly plain-text output and `--json` support across all subcommands (`login`, `logout`, `doctor`, `usage`, `wake`, `update`, `acp`, `mcp`, `threads`, `send`, `history`, `memory`, `tasks`, `permissions`, `files`, `upload`, `download`, `config`, `skills`, `push-cwd`).
- **MCP Server (`mused/mcp/`):**
  - Harness-agnostic FastMCP server exposing 25 general tools over `stdio`, `streamable-http`, and `sse`.
  - Non-loopback HTTP/SSE bearer-token authentication guard (`--token` / `MUSED_MCP_TOKEN`) and opt-in `muse_raw` tool (`--enable-raw` / `MUSED_MCP_ENABLE_RAW=1`) with credential redaction.
- **ACP v1 Server (`mused/acp/`):**
  - Modular ACP v1 agent (`mused acp`) with persistent session mapping, native modes (`ask`, `auto_edits`, `full_auto`), and unified `session/request_permission` gating.
  - Confined local workspace tools (`workspace.read_file`, `workspace.edit_file`, `workspace.write_file`, `workspace.list_files`) supporting native ACP `fs/*` capabilities and inline diff previews.
  - Client-neutral local MCP bridge (`stdio`, `http`, `sse`), ACP slash command router, and native `prompt_suggestions_update` emission.
- **Distribution, CI & Repository Hygiene:**
  - Cross-platform `uv`-backed one-liner installers (`install.sh` and `install.ps1`) with `--canary`, `--version`, `--dry-run`, and SHA-256 verification.
  - GitHub Actions CI matrix (Linux, macOS, Windows × Python 3.10–3.13), wheel smoke test, and tag-triggered GitHub Release workflow with `SHA256SUMS.txt` and opt-in PyPI Trusted Publishing.
  - MIT License, `SECURITY.md`, `CONTRIBUTING.md`, issue forms, and pull request template.

[Unreleased]: https://github.com/yodeput/mused/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/yodeput/mused/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/yodeput/mused/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/yodeput/mused/releases/tag/v0.1.0
