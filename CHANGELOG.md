# Changelog

All notable changes to `mused` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-22

Initial pure-Rust native binary release of `mused`, an unofficial muse ACP & MCP Server for personal Muse (`muse.ai`) cloud agents.

### Added

- **Pure-Rust Single Binary Workspace (`crates/mused-core`, `mused-mcp`, `mused-acp`, `mused-cli`):**
  - Standalone native executable with zero Python, `uv`, or Node.js runtime dependencies (`x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-pc-windows-msvc`).
- **Core Gateway & Client (`crates/mused-core`):**
  - Noise-XX WebSocket and protobuf gateway (`snow`, `prost`, `tokio-tungstenite`) with compile-time embedded protocol descriptors and route table.
  - Native Chromium CDP authentication attaching to an already-running browser by default (`DevToolsActivePort` or `127.0.0.1:9222`), with `--cdp-url` (`MUSED_CDP_URL`), `--no-attach`, isolated browser fallback (`--use-mock-keychain` / `--password-store=basic`), `--manual` cookie import (`Cookie:` header, cURL, Netscape `cookies.txt`, JSON), and `mused logout`.
  - Live `delta_stream` and history parser with commentary classification, interactive choice/widget extraction, and chunked 48 KB file upload/download.
  - Self-healing live usage/quota client (`fetchSubscriptionAction`) with automatic `Next-Action` ID rediscovery and reset countdown formatting.
  - Cross-platform configuration and state storage (`MUSED_*`, `XDG_*`) with POSIX `0600` atomic writes and `fs2` file locking.
  - Local project registry, `SKILL.md` discovery and VM sync, `.gitignore`-aware workspace delta sync, and `git apply` patch workflow.
  - Explicit-only native binary self-updater (`mused update`) with constant-time SHA-256 verification against `SHA256SUMS.txt`, tar/zip-slip protection, and atomic executable replacement.
- **Plain-Text CLI (`crates/mused-cli`):**
  - Full `mused` command suite with strictly plain-text output (zero ANSI/TUI) and `--json` support across all subcommands (`login`, `logout`, `doctor`, `usage`, `wake`, `update`, `acp`, `mcp`, `threads`, `send`, `history`, `memory`, `tasks`, `permissions`, `files`, `upload`, `download`, `config`, `skills`, `push-cwd`).
- **MCP Server (`crates/mused-mcp`):**
  - Harness-agnostic MCP server exposing 25 general tools over `stdio`, `streamable-http`, and `sse`.
  - Non-loopback HTTP/SSE constant-time bearer-token authentication guard (`--token` / `MUSED_MCP_TOKEN`) and opt-in `muse_raw` tool (`--enable-raw` / `MUSED_MCP_ENABLE_RAW=1`) with credential redaction.
- **ACP v1 Server (`crates/mused-acp`):**
  - Modular ACP v1 agent (`mused acp`) with persistent session mapping, native modes (`ask`, `auto_edits`, `full_auto`), and unified `session/request_permission` gating.
  - Confined local workspace tools (`workspace.read_file`, `workspace.edit_file`, `workspace.write_file`, `workspace.list_files`) supporting native ACP `fs/*` capabilities and inline diff previews.
  - Client-neutral local MCP bridge (`stdio`, `http`, `sse`), 12 ACP slash commands (`/status`, `/usage`, `/wake`, `/upload`, `/files`, `/download`, `/tools`, `/approve`, `/sync-skills`, `/skill`, `/push-cwd`, `/pull-patch`), Markdown attachment rendering, and native `prompt_suggestions_update` emission.
- **Distribution, CI & Security:**
  - Zero-dependency native binary installers (`install.sh` and `install.ps1`) with `--canary`, `--version`, `--dry-run`, `--yes`, SHA-256 verification, and tar/zip-slip protection.
  - Serial staged GitHub Actions CI (`lint` -> `test` across Linux/macOS/Windows) and 5-target native Release workflow with `SHA256SUMS.txt` and Sigstore SLSA build provenance attestations, with every action pinned to a 40-char commit SHA.

### Security

- ACP: edits, writes, and patches targeting `.git/**` always require an explicit permission prompt (never auto-approved or cached); unknown permission option IDs fail closed; sessions whose `cwd` is a filesystem root, `$HOME`, or `~/.ssh` / `~/.aws` / `~/.gnupg` / `~/.config` receive no local workspace tools or automatic patch application.
- ACP & CLI: `/push-cwd` previews files before approval and `mused push-cwd --dry-run` lists files without contacting Muse; workspace scanning relies on `.gitignore` and confinement without a filename-based secret denylist.
- MCP: `muse_upload`, `muse_send`, and `muse_download` local paths are confined to the working directory and download directory unless `--allow-any-path` / `MUSED_MCP_ALLOW_ANY_PATH=1` is set.
- Auth: CDP login only accepts a loopback DevTools WebSocket URL; cookie-bearing muse.ai requests never follow redirects; `--json` output recursively redacts credential-like keys.
- Installers: `GITHUB_TOKEN` is sent only to GitHub API calls (via temporary `0600` curl `-K` config file or `wget --max-redirect=0`), never to asset downloads.

[Unreleased]: https://github.com/yodeput/mused/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/yodeput/mused/releases/tag/v0.1.0
