# mused

[![CI](https://github.com/yodeput/mused/actions/workflows/ci.yml/badge.svg)](https://github.com/yodeput/mused/actions/workflows/ci.yml)
[![Python 3.10-3.13](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12%20%7C%203.13-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](https://github.com/yodeput/mused/blob/main/LICENSE)
[![Latest Release](https://img.shields.io/github/v/release/yodeput/mused)](https://github.com/yodeput/mused/releases/latest)

**Unofficial muse ACP & MCP Server for personal [Muse](https://muse.ai/) cloud agents.**

> **Unofficial:** `mused` is an independent open-source project and is not affiliated with, endorsed by, or officially supported by Meta AI or `muse.ai`. It uses Muse's unversioned web protocol with your own authenticated session cookies, which may violate terms of service and result in account restriction or banning. Use at your own risk.

## Install

Requires Python 3.10–3.13 (Linux, macOS, or Windows). Both installers display the unofficial Meta AI / Muse disclaimer and ask you to agree before installing (pass `--yes` / `-Yes` or set `MUSED_ACCEPT_DISCLAIMER=1` for non-interactive use).

**Linux / macOS:**

```sh
curl -fsSL https://raw.githubusercontent.com/yodeput/mused/main/install.sh | sh
```

**Windows (PowerShell):**

```powershell
irm https://raw.githubusercontent.com/yodeput/mused/main/install.ps1 | iex
```

**Or via `uv` / `pipx` / `pip`:**

```sh
uv tool install git+https://github.com/yodeput/mused
# or: pipx install git+https://github.com/yodeput/mused
# or: pip install git+https://github.com/yodeput/mused
```

**Update (explicit only, no background checks):**

```sh
mused update             # latest GitHub Release (SHA-256 verified)
mused update --check     # check without installing
mused update --canary    # track main branch (--stable to switch back)
```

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
| `mused update` | Check for or install updates (`--check`, `--force`, `--canary`, `--stable`, `--version`) |
| `mused threads` / `send` / `history` | Manage Muse threads, send prompts/files, and read history |
| `mused memory` / `tasks` / `permissions` | Search memory, inspect scheduled tasks, or manage Sentinel egress rules |
| `mused files` / `upload` / `download` | Browse and transfer files with the Muse VM workspace |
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
- **Built-in features:** confined local editing (`workspace.*` via ACP `fs/*` with native inline diffs), client MCP server bridging, native prompt suggestion chips (plain-text fallback), dynamic model/effort `configOptions`, and slash commands (`/status`, `/usage`, `/wake`, `/upload`, `/files`, `/download`, `/tools`, `/approve`, `/sync-skills`, `/skill`, `/push-cwd`, `/pull-patch`).
- **Safety rails:** edits, writes, or patches that touch `.git/**` always prompt (even in `full_auto`); sessions whose `cwd` is a filesystem root, `$HOME`, or `~/.ssh` / `~/.aws` / `~/.gnupg` / `~/.config` get no local workspace tools; `/push-cwd` lists the files it will upload before you approve (`mused push-cwd --dry-run` does the same from a terminal without contacting Muse).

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
export MUSED_MCP_TOKEN="$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"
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

- Multi-account support

## License

[MIT](https://github.com/yodeput/mused/blob/main/LICENSE)
