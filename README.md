# mused

[![CI](https://github.com/yodeput/mused/actions/workflows/ci.yml/badge.svg)](https://github.com/yodeput/mused/actions/workflows/ci.yml)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange.svg)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](https://github.com/yodeput/mused/blob/main/LICENSE)
[![Latest Release](https://img.shields.io/github/v/release/yodeput/mused)](https://github.com/yodeput/mused/releases/latest)

**Unofficial muse ACP & MCP Server for personal Muse (muse.ai) cloud agents.**

> **Unofficial:** `mused` is an independent open-source project and is not affiliated with, endorsed by, or officially supported by Meta AI or `muse.ai`. It uses Muse's unversioned web protocol with your own authenticated session cookies, which may violate terms of service and result in account restriction or banning. Use at your own risk.

## Install

`mused` ships as a single native static/standalone executable with zero Python, `uv`, or Node.js runtime dependencies (Linux `x86_64`/`aarch64`, macOS Apple Silicon/Intel, and Windows `x86_64`). Both installers display the unofficial Meta AI / Muse disclaimer and ask you to agree before installing (pass `--yes` / `-Yes` or set `MUSED_ACCEPT_DISCLAIMER=1` for non-interactive use).

**Linux / macOS:**

```sh
curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh
```

**Windows (PowerShell):**

```powershell
irm https://raw.githubusercontent.com/yodeput/mused/main/install.ps1 | iex
```

**Build from source (Rust 1.85+):**

```sh
git clone https://github.com/yodeput/mused.git
cd mused
cargo build --release --bin mused
install -m 0755 target/release/mused ~/.local/bin/mused
```

**Update (explicit only, no background checks):**

```sh
mused update             # latest GitHub Release (SHA-256 verified)
mused update --check     # check without installing
mused update --canary    # track canary release (--version v0.2.0 for a pinned release)
```

Existing `0.1.x` users can upgrade to `v0.2.0` seamlessly via either `mused update` or re-running `install.sh` / `install.ps1` with zero re-login required.

## Quick Start

```sh
# 1. Sign in via your already-running browser (remote debugging enabled: opens https://muse.ai/
#    in a new tab) or falls back to launching an isolated Chrome/Chromium/Brave/Edge window
mused login
mused login --cdp-url http://127.0.0.1:9222   # attach to a specific local DevTools port

# Or import cookies manually (SSH, headless, Firefox, Safari)
mused login --manual            # paste Cookie header, Copy as cURL, Netscape, or JSON
mused login --from-file jar.txt

# 2. Check auth, VM health, and quota usage
mused doctor
mused usage
```

## CLI Commands

Every command prints plain text (no TUI/ANSI) and accepts `--json`, `--verbose`, and `--no-wake`.

| Command | Description |
| :--- | :--- |
| `mused login` / `logout` | Sign in (browser CDP or `--manual`) or clear saved session |
| `mused doctor` / `usage` / `wake` | Check health, inspect plan/quota usage, or wake sleeping VM |
| `mused update` | Check for or install updates (`--check`, `--force`, `--canary`, `--version`) |
| `mused threads` / `send` / `history` | Manage Muse threads, send prompts/files, and read history |
| `mused memory` / `tasks` / `permissions` | Search memory, inspect scheduled tasks, or manage Sentinel egress rules |
| `mused files` / `upload` / `download` | Browse and transfer files with the Muse VM workspace |
| `mused browser <task_id>` | Open the live VM browser viewer with Take Control / Give Back Control (`--open`, `--takeover`, `--release`, `--stop`) |
| `mused config` / `skills` / `push-cwd` | Set model/effort, sync local `SKILL.md` skills, or delta-sync a project |
| `mused acp` / `mcp` | Run the ACP v1 server or MCP server |

Run `mused` or `mused <command> --help` for full options. Exit codes: `0` ok, `1` error, `2` auth required, `5` VM sleeping.

## ACP Setup (`mused acp`)

Works with **Zed**, **T3 Code**, **JetBrains**, **Neovim**, and any ACP v1 client. Always pass `acp` as an argument.

**Zed (`~/.config/zed/settings.json`):**

```json
{
  "agent_servers": {
    "Muse": {
      "command": "mused",
      "args": ["acp"],
      "env": { "MUSED_DEFAULT_MODE": "ask" }
    }
  }
}
```

**T3 Code / JetBrains / Neovim:** configure command `mused` with args `["acp"]`.

- **Permission modes** (`--mode` / `MUSED_DEFAULT_MODE`): `ask` *(default)* prompts before workspace sync, local edits/patches, local MCP calls, and Muse egress approvals; `auto_edits` auto-approves sync and edits; `full_auto` auto-approves local actions while keeping Muse egress approvals prompted.
- **Context files & custom instructions:** automatically discovers `AGENTS.md` / `CLAUDE.md` (from `~/.config/mused/AGENTS.md` and workspace directories up to the repository root; disable with `MUSED_AUTO_CONTEXT_FILES=0`) and combines custom instructions from `~/.config/mused/append.md`, `<cwd>/.mused/APPEND.md`, `MUSED_APPEND_PROMPT`, and `mused acp --append-prompt <TEXT_OR_PATH>`.
- **Built-in features:** full standard ACP coding toolset confined to `cwd` (`workspace.read_file` with bounded streaming reads, `[file_hash: ...]` headers, and `line`/`limit` & `start_line`/`end_line` slicing, `workspace.edit_file` with `expected_hash` optimistic concurrency and fuzzy matching, `workspace.write_file`, `workspace.delete_file`, `workspace.move_file`, `workspace.list_files`, `workspace.glob`, `workspace.grep`, `workspace.run_command` via ACP native `terminal/*` + local shell fallback, and `workspace.read_skill`, plus standard short aliases like `bash`/`exec`/`search`/`find`), automatic workspace & user-space `SKILL.md` cataloging on Turn 1 (`.agents/skills`, `.claude/skills`, `.codex/skills`, `.gemini/config/skills`; `MUSED_AUTO_SKILLS_CATALOG=1`, `MUSED_AUTO_SKILLS_MAX=60`), static-first Turn-1 preamble ordering with post-compaction refresh, FIFO prompt queueing + `_meta.steering` mid-turn preemption (`_session/steering` or `mode: "steering"`), `session/fork` support, client MCP server bridging (unlimited tool rounds by default; optional cap via `MUSED_MCP_MAX_ROUNDS=N`), live VM browser preview & takeover, live context window meter (`usage_update` + `/context` with per-block preamble breakdown), auto-title sync (`session_info_update`), structured `plan` checklists, typed VM tool-call kinds with local `cwd` path mapping & cloud subagent cards, native prompt suggestion chips (plain-text fallback), dynamic model/effort `configOptions`, and 15 slash commands (`/status`, `/usage`, `/context`, `/browser`, `/wake`, `/upload`, `/files`, `/download`, `/tools`, `/approve`, `/sync-skills`, `/skill`, `/push-cwd`, `/pull-patch`, `/reload`).
- **Live VM Browser Preview & Control:** when Muse starts a cloud browser task, `mused acp` starts a loopback-only (`127.0.0.1`), 256-bit token-authenticated live RFB/noVNC viewer proxied over Noise-XX (`browser_stream.attach`) with **Take Control** (`browser_task.takeover` + lease heartbeat), **Give Back Control** (`browser_task.release` + auto-release on close), and **Stop** (`browser_task.stop`) — matching `muse.ai` web. The viewer URL is attached to the `Muse VM Browser` tool card (with on-demand fallback snapshot rendering when connecting or after completion), opens automatically in the client's browser side panel when `preview_open` is available (set `MUSED_AUTO_OPEN_BROWSER_PREVIEW=0` to disable), and can also be controlled via `/browser [open|takeover|release|stop] [task_id]` or `mused browser <task_id> --open`.
- **Safety rails:** edits, writes, or patches that touch `.git/**` always prompt (even in `full_auto`); sessions whose `cwd` is a filesystem root, `$HOME`, or `~/.ssh` / `~/.aws` / `~/.gnupg` / `~/.config` get no local workspace tools; `/push-cwd` lists the files it will upload before you approve (`mused push-cwd --dry-run` does the same from a terminal without contacting Muse). Workspace scanning honors `.gitignore` and confinement without a filename-based secret denylist, so add secrets such as `.env` to `.gitignore` if they should not be synced.

## MCP Setup (`mused mcp`)

Exposes 25 Muse tools over `stdio` *(default)*, `streamable-http`, or `sse`.

**Claude Code:**

```sh
claude mcp add mused -- mused mcp
```

**Cursor (`.cursor/mcp.json`) / Claude (`.mcp.json`) / T3 Code:**

```json
{
  "mcpServers": {
    "mused": { "command": "mused", "args": ["mcp"] }
  }
}
```

**Codex (`~/.codex/config.toml`):**

```toml
[mcp_servers.mused]
command = "mused"
args = ["mcp"]
```

**Streamable HTTP / SSE:**

```sh
export MUSED_MCP_TOKEN="$(openssl rand -base64 32)"
mused mcp --transport streamable-http --host 0.0.0.0 --port 8765
```

Non-loopback HTTP/SSE hosts require `--token` / `MUSED_MCP_TOKEN` (unless `--allow-unauthenticated` is explicitly passed).

**Tools (25):**
- **Status & VM:** `muse_status`, `muse_usage`, `muse_wake`
- **Threads & Chat:** `muse_threads`, `muse_thread_create`, `muse_thread_rename`, `muse_thread_archive`, `muse_thread_pin`, `muse_thread_delete`, `muse_send`, `muse_wait_reply`, `muse_history`, `muse_feed`
- **Memory & Tasks:** `muse_memory_search`, `muse_memory_get`, `muse_tasks`, `muse_task_runs`, `muse_task_delete`
- **Files & Projects:** `muse_files`, `muse_upload`, `muse_download`, `muse_project_init`, `muse_project_resolve`, `muse_project_list`
- **Advanced:** `muse_raw` *(disabled by default; enable with `--enable-raw` or `MUSED_MCP_ENABLE_RAW=1`)*

Local paths passed to `muse_upload`, `muse_send`, and `muse_download` must resolve inside the server's working directory or the mused download directory. Pass `--allow-any-path` (or set `MUSED_MCP_ALLOW_ANY_PATH=1`) to lift this restriction for trusted clients.

## Configuration & Security

- State and credentials (`0600`) live in `~/.config/mused/` (`config.json` + `accounts/default/{auth.json,sessions.json,workspaces.json,projects.json}`; override via `MUSED_CONFIG_DIR`, `MUSED_AUTH_FILE`, or `MUSED_COOKIES_FILE`); downloads go to `~/.local/share/mused/downloads/` (`MUSED_DOWNLOAD_DIR`).
- See [SECURITY.md](https://github.com/yodeput/mused/blob/main/SECURITY.md) and [CONTRIBUTING.md](https://github.com/yodeput/mused/blob/main/CONTRIBUTING.md).

## TODO

- Multi Account support

## License

[MIT](https://github.com/yodeput/mused/blob/main/LICENSE). The embedded in-browser RFB viewer bundles [`@novnc/novnc`](https://github.com/novnc/noVNC) under the [MPL-2.0 License](https://github.com/yodeput/mused/blob/main/crates/mused-acp/assets/NOVNC-LICENSE.txt).
