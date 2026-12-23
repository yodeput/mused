# Changelog

All notable changes to `mused` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.2] - 2026-12-23

### Added

- **Live VM Activity Telemetry (`mused activity`, ACP `/activity`):** Added a 0-token live activity snapshot built from `vm.health`, `sessions.list`, `subagents.status`, and `tasks.list`, showing active turns, subagents, tool calls, subprocesses, browser tasks, recent chats, scheduled jobs, and cloud disk. The CLI supports `--watch` polling (`--interval` in seconds, default 5, minimum 2) and `--limit` for recent chats (default 8), and ACP `/status` includes a one-line activity summary.
- **Cloud VM Disk Info (`mused-core`, `mused-cli`, `mused-acp`):** Extracted cloud disk telemetry from `vm.health` (used, total, and available bytes, usage percent, and home-directory quota when reported) and showed it as a `Cloud disk` line in `mused usage`, `mused doctor`, and ACP `/usage`, `/activity`, and `/status`.

### Fixed

- **Media Download Auto-Reconnect (`mused-core`, `mused-acp`):** The dedicated media lane now reconnects proactively after 45 seconds idle and retries a download once after a retryable transport error, instead of failing the transfer on a stale gateway connection.

## [0.2.1] - 2026-12-23

### Fixed

- **Usage & Status Self-Healing (`mused-core`):** Treated Next.js HTTP `409` (`"Server Action unavailable."`) as a stale `Next-Action` response, updated the default `fetchSubscriptionAction` ID, and raised chunk discovery from 80 sequential fetches to 250 concurrent batched fetches so `/usage` and `/status` self-heal cleanly after Muse web deployments.
- **POSIX Installer (`install.sh`):** Fixed GitHub Release asset extraction when release JSON contains nested asset objects (such as `"uploader": {...}`), preventing false missing-archive errors on real GitHub API responses.
- **Native Updater (`mused update`):** Mapped locally built Linux `*-unknown-linux-gnu*` target triples to the published static `*-unknown-linux-musl` release archives so `cargo build` / `cargo install` binaries can self-update cleanly.
- **Windows CLI & Test Stability (`mused-cli`, `mused-core`):** Increased the CLI Tokio runtime and main dispatch stack size to 8 MiB with `Box::pin` dispatch (resolving `STATUS_STACK_OVERFLOW` / `0xC00000FD` on Windows default 1 MiB stacks) and populated `LOCALAPPDATA`/`USERPROFILE` in Windows CDP discovery tests.

## [0.2.0] - 2026-12-23

Pure-Rust native executable migration of `mused`, an unofficial muse ACP & MCP Server for personal Muse (`muse.ai`) cloud agents. Preserves full CLI, MCP, and ACP v1 parity while eliminating all Python, `uv`, and Node.js runtime dependencies.

### Added

- **ACP Harness & Context Engineering (`mused-core`, `mused-acp`, `mused-cli`):**
  - **Context Files & Custom Append Instructions:** Automatic discovery and bounded loading of `AGENTS.md` / `CLAUDE.md` (user `<config_dir>/AGENTS.md` plus project walk-up from `cwd` to repository root) and custom append instructions (`~/.config/mused/append.md`, `<cwd>/.mused/APPEND.md`, `MUSED_APPEND_PROMPT`, and `mused acp --append-prompt <TEXT_OR_PATH>`).
  - **Static-First Preamble Ordering & Per-Block Token Breakdown:** Ordered Turn-1 preamble blocks statically first (`tool_rules`, `no_widget`) followed by dynamic blocks (`session_isolation`, `mcp_tools`, `context_files`, `skills_catalog`, `custom_instructions`) for better prompt cache reuse, persisted per-block hashes (`preamble_block_hashes`) in `sessions.json`, and surfaced per-block token estimates in `/context`.
  - **Post-Compaction Anti-Rot Refresh:** Automatically re-anchors project scope, local tool-calling rules, active context files, and custom instructions on the first prompt after a Muse compaction event (`[Post-Compaction Session Refresh]`).
  - **`/reload` Slash Command (15th command):** Re-discovers local MCP tools, skills, context files, and custom append instructions mid-session and injects only changed preamble blocks on the next turn.
  - **Turn Queueing & Steering Preemption (`_meta.steering`):** Advertises `_meta.steering.supported: true` in `initialize`; overlapping `session/prompt` calls now queue strictly FIFO (`mode: "followUp"` default), while `_session/steering` / `session/steering` or `session/prompt` with `mode: "steering"` preempts the active turn and stale queued follow-ups cleanly with a `[Steering Redirect]` prefix.
  - **Hardened Local FS Tools (`mused-acp`):** Bounded streaming `workspace.read_file` with `[file_hash: ...]` headers, optimistic concurrency checking via `expected_hash`, and whitespace-tolerant fuzzy fallback in `workspace.edit_file`.
  - **ACP Conformance Test Suite (`acp_conformance.rs`):** End-to-end verification of `stdout` JSON-RPC 2.0 purity over real OS stdio pipes, golden `initialize` capability contract, mid-prompt `session/close` cancellation, FIFO prompt queueing + steering preemption, and `session/load` replay hygiene.
- **Full Standard ACP Workspace Toolset (`mused-acp`):**
  - Expanded built-in `cwd`-confined workspace tools to 10 canonical tools: `workspace.read_file` (supporting `line`/`limit` and `start_line`/`end_line`/`offset` range slicing), `workspace.edit_file`, `workspace.write_file`, `workspace.delete_file`, `workspace.move_file`, `workspace.list_files`, `workspace.glob` (`**` recursive matching), `workspace.grep` (regex/literal content search with context lines, glob filtering, and binary skipping), `workspace.run_command` (backed by native ACP `terminal/*` RPCs with confined local shell fallback and `PermissionAction::LocalExec` gating), and `workspace.read_skill` — plus standard short aliases (`read`, `edit`, `write`, `delete`/`rm`, `move`/`mv`/`rename`, `find`/`find_files`, `search`, `bash`/`exec`).
  - Added ACP `session/fork` (`sessionCapabilities.fork`) to fork an existing session into a new Muse thread seeded with parent transcript context.
- **Automatic Workspace & User-Space Skills Catalog (`mused-core`, `mused-acp`):**
  - Automatically discovers and catalogs `SKILL.md` skills from both workspace and user-space directories (prioritizing workspace overrides) into the Turn-1 `[Available Local Skills]` preamble (`MUSED_AUTO_SKILLS_CATALOG=1`, `MUSED_AUTO_SKILLS_MAX=60`) with on-demand confined loading via `workspace.read_skill` and grouped workspace/user listings in `/skill`.
- **Live VM Browser Viewer (`mused browser` & ACP `/browser`):**
  - Added a single-port, session-scoped loopback-only (`127.0.0.1`), 256-bit token-authenticated live noVNC/RFB viewer (`/v/{token}/session/{session_id}/live`) bridging WebSocket RFB frames over Noise-XX (`browser_stream.attach`) with auto-routing to the active VM browser, multi-browser tab switcher, Standby Live Snapshots, compact collapsible toolbar, `1x` desktop viewport metrics, and **Take Control** / **Give Back Control** / **Stop** controls (`browser_task.{get,present,takeover,heartbeat,release,stop,close,viewer}`), auto-opening in ACP client browser side panels (`preview_open`) when available.

### Changed

- **Pure-Rust Single Binary Workspace (`crates/mused-core`, `mused-mcp`, `mused-acp`, `mused-cli`):**
  - Replaced the Python prototype with a standalone native Rust binary built across 5 prebuilt release targets (`x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl`, `aarch64-apple-darwin`, `x86_64-apple-darwin`, `x86_64-pc-windows-msvc`) with compile-time embedded protobuf descriptors and route tables.
  - Native Chromium CDP authentication (`tokio-tungstenite`), Noise-XX WebSocket gateway (`snow` + `prost`, including full-duplex binary streams), live `delta_stream` & history parser, self-healing `usage` client, POSIX `0600` atomic state/cookie storage with `fs2` locking, 25-tool MCP server (`stdio`, `streamable-http`, `sse` with constant-time bearer auth), and full ACP v1 server (14 slash commands including `/context` and `/browser`, unlimited-round local MCP bridge, inline VM media & attachments, live context window meter via `usage_update` + `PromptResponse.usage`, auto-title sync via `session_info_update`, structured `plan` checklists, typed VM tool-call kinds with local `cwd` path mapping, cloud subagent cards, and native prompt suggestions).
- **Split Concurrency Lanes (`mused-core`, `mused-acp`):**
  - Separated chat streaming, local MCP tool execution, and browser/media I/O onto independent lanes (`media_gw` dedicated Noise-XX gateway, full-duplex multiplexed `StdioMcpClient`, immediate local MCP tool-call dispatch while VM browser/subagents run, concurrent permitted MCP tool calls, overlapping `session/prompt` cancellation, and concurrent media downloads).
- **Strict Thread & Project Context Isolation (`mused-core`, `mused-acp`):**
  - Added Turn-1 `[Session & Project Isolation Scope]` + ACP turn-lifecycle guidance, expanded `event_session_id` stream filtering, session-scoped live browser views, per-session VM upload paths, preamble deduplication across idle `session/close` -> `session/load` (`preamble_hash`), and automatic catch-up delivery of missed proactive Muse background updates (`last_delivered_seq`).
- **Zero-Dependency Native Installers (`install.sh`, `install.ps1`):**
  - Rewrote both POSIX and PowerShell installers to download and verify prebuilt native archives against `SHA256SUMS.txt` with tar/zip-slip validation, atomic binary installation, and zero Python/`uv`/Node.js dependencies.
- **Self-Replacing Native Updater (`mused update`):**
  - Replaced `uv`/`pipx`/`pip` updater backend with direct GitHub Releases native archive download, constant-time SHA-256 verification, tar/zip-slip checks, and atomic executable replacement.
- **Upgrading from `0.1.x`:**
  - Existing `0.1.x` users can upgrade seamlessly via either `mused update` (via the stdlib-only `0.2.0` migration bridge wheel) or re-running `install.sh` / `install.ps1`, preserving `~/.config/mused/` credentials with zero re-login required.
- **Serial Staged CI & Release Workflows:**
  - Migrated `.github/workflows/ci.yml` (`lint` -> serial `test` on Linux/macOS/Windows) and `.github/workflows/release.yml` (`test` -> serial 5-target `build` with static musl checks & macOS ad-hoc `codesign` -> `release` with `SHA256SUMS.txt` and Sigstore SLSA build provenance attestations). Every action is pinned to a 40-character commit SHA.

### Fixed

- **ACP Tool-Call & Media Streaming Reliability:**
  - Captured `` ```mused-tool-call `` blocks emitted inside `commentary` messages, inline mid-line fences (`prose: ```mused-tool-call`), and single-line JSON fences (`` ```mused-tool-call {...} ``` `` with space instead of newline, including nested backticks inside JSON strings and multi-block lines) across arbitrary chunk splits.
  - Auto-repaired minor structural JSON omissions (such as missing trailing closing braces on large `workspace.write_file` payloads) and returned actionable parse errors to Muse for automatic self-correction instead of silently dropping malformed tool-call blocks.
  - Rewrote plain Markdown `[label](sandbox://workspace/...)` links inline alongside `![alt](...)` image links (embedding media inline and linking non-media files locally), and reported errors cleanly on empty HTTP `202` MCP responses.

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

[Unreleased]: https://github.com/yodeput/mused/compare/v0.2.2...HEAD
[0.2.2]: https://github.com/yodeput/mused/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/yodeput/mused/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/yodeput/mused/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/yodeput/mused/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/yodeput/mused/releases/tag/v0.1.0
