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

**T3 Code / JetBrains / Neovim:** configure command `mused` with args `["acp"]` (optional: `["acp", "--append-prompt", "/path/to/instructions.md"]`).

### Permission Modes & Safety Rails

- **Modes** (`--mode` / `MUSED_DEFAULT_MODE`):
  - `ask` *(default)*: prompts before workspace sync, local file edits/deletes/moves/patches, local shell execution, local MCP calls, and Muse egress approvals.
  - `auto_edits`: auto-approves workspace sync and confined local file edits/patches; still prompts for shell commands, local MCP tools, and Muse egress.
  - `full_auto`: auto-approves all confined local actions while **always** prompting for Muse Sentinel egress approvals.
- **Hard safety rails:**
  - Any edit, write, delete, move, or patch targeting `.git/**` **always** prompts (even in `full_auto`).
  - Sessions whose `cwd` is a filesystem root, `$HOME`, or `~/.ssh` / `~/.aws` / `~/.gnupg` / `~/.config` receive zero local workspace tools.
  - `/push-cwd` lists files before approval (`mused push-cwd --dry-run` previews from a terminal). Workspace scanning respects `.gitignore` without a filename-based secret denylist—add secrets like `.env` to `.gitignore` if they should not be synced.

### Built-in Local Workspace Tools (10 Confined Tools)

All local tools are strictly confined to the active session's `cwd` (blocking `..` traversal, outside paths, NUL bytes, and escaping symlinks) and support standard short aliases (`read`, `edit`, `write`, `delete`/`rm`, `move`/`mv`/`rename`, `find`/`find_files`, `search`, `bash`/`exec`).

| Tool | Description |
| :--- | :--- |
| `workspace.read_file` | Bounded line-by-line streaming read (default 2,000 lines / 256 KiB cap, 8 KiB binary guard, continuation footer, `[file_hash: ...]` tag, `line`/`limit` & `start_line`/`end_line` slicing; routes via native ACP `fs/read_text_file` when supported) |
| `workspace.edit_file` | Exact-match replace with inline ACP diff, unique whitespace-normalized fuzzy fallback, actionable line-number errors, and optional `expected_hash` stale-file guard |
| `workspace.write_file` | Atomic create/overwrite with inline ACP diff, optional `expected_hash` guard, and native ACP `fs/write_text_file` routing |
| `workspace.delete_file` | Delete an existing file inside `cwd` with diff preview and `.git/**` protection |
| `workspace.move_file` | Rename or move files/directories inside `cwd` with `.git/**` protection |
| `workspace.list_files` | List files and directories with optional glob filter and depth controls |
| `workspace.glob` | Recursive file finder supporting `*`, `?`, and `**` patterns (e.g. `src/**/*.rs`) |
| `workspace.grep` | Pure-Rust regex/literal content search with `context_lines`, file glob filter, and automatic binary skipping |
| `workspace.run_command` | Run shell commands inside `cwd` via native ACP `terminal/*` RPCs (with confined local shell fallback), gated by `PermissionAction::LocalExec` |
| `workspace.read_skill` | Read discovered workspace or user-space `SKILL.md` files by skill name only (never arbitrary paths) |

### Context Files, Custom Instructions & Skills

- **Context files (`AGENTS.md` / `CLAUDE.md`):** automatically walks up from `cwd` to the repository root (preferring `AGENTS.md`, falling back to `CLAUDE.md` per directory) plus `~/.config/mused/AGENTS.md` (disable with `MUSED_AUTO_CONTEXT_FILES=0`, cap with `MUSED_CONTEXT_FILES_MAX_CHARS`).
- **Custom instructions (`APPEND`):** merges `~/.config/mused/append.md`, `<cwd>/.mused/APPEND.md`, `MUSED_APPEND_PROMPT`, and `mused acp --append-prompt <TEXT_OR_PATH>`.
- **Auto-cataloged local skills:** discovers `SKILL.md` across workspace and user-space directories (`.agents/skills`, `.claude/skills`, `.codex/skills`, `.gemini/config/skills`; workspace overrides user) and injects a compact `[Available Local Skills]` catalog on Turn 1 (`MUSED_AUTO_SKILLS_CATALOG=1`, `MUSED_AUTO_SKILLS_MAX=60`) loaded on demand via `workspace.read_skill`.
- **Static-first preamble & anti-rot refresh:** orders static protocol rules ahead of dynamic project context, deduplicates unchanged preambles across idle `session/close` → `session/load` (`preamble_hash`), automatically re-anchors instructions after Muse server compaction, and surfaces missed proactive background updates (`last_delivered_seq`).

### ACP Capabilities, Streaming & Live VM Browser

- **Turn semantics & concurrency:** advertises `_meta.steering.supported = true` with FIFO prompt queueing for overlapping `followUp` prompts and preemptive mid-turn steering (`_session/steering` or `mode: "steering"`). Splits chat streaming, local MCP tool execution (unlimited rounds by default; cap via `MUSED_MCP_MAX_ROUNDS=N`, auto-repairing minor missing closing braces and feeding parse errors back for self-correction), and browser/media I/O onto separate lanes.
- **Session & UI protocol:** `session/new`, `session/load`, `session/resume`, `session/fork`, `session/list`, `session/close`, `session/delete`, `archive`/`unarchive`, `set_title` (plus auto-title sync via `session_info_update`), dynamic model/effort `configOptions`, live context window meter (`usage_update` + `PromptResponse.usage` + `/context` per-block breakdown), structured `plan` checklists, typed VM tool-call kinds with local `cwd` path mapping, cloud subagent cards, choices from Muse as native questions (`elicitation/create`, with room for your own answer) or prompt suggestion chips (numbered list as fallback), and inline media/file rewriting for `![alt](sandbox://workspace/...)` and `[label](sandbox://workspace/...)`.
- **Live VM Browser Preview & Control:** starts a single-port, session-scoped loopback (`127.0.0.1`), 256-bit token-authenticated live RFB/noVNC viewer over Noise-XX (`browser_stream.attach`) with auto-routing to the active browser, multi-browser tab switcher, Standby Live Snapshots, compact collapsible toolbar, and **Take Control** / **Give Back Control** / **Stop** controls. Auto-opens in the client's browser side panel when `preview_open` is available (`MUSED_AUTO_OPEN_BROWSER_PREVIEW=0` to disable), and works standalone via `/browser` or `mused browser <task_id> --open`.

### ACP Slash Commands (15)

| Command | Description |
| :--- | :--- |
| `/status` | Show session info, active mode, context window summary, and MCP status |
| `/usage` | Show Muse plan quota usage, reset countdown, and additional token balance |
| `/context` | Show compaction-aware context window usage and per-block preamble token breakdown |
| `/reload` | Re-discover local MCP tools, skills, context files, and `APPEND` instructions mid-session |
| `/browser [open\|takeover\|release\|stop] [task_id]` | Open or control the live VM browser viewer |
| `/wake` | Wake a sleeping Muse cloud VM |
| `/upload <local_path>` | Upload a local file into the session's Muse VM directory |
| `/files [path]` | List files inside the Muse VM workspace |
| `/download <remote_path>` | Download a file from the Muse VM into the local download directory |
| `/tools` | List connected local MCP servers and discovered tools |
| `/approve [id] [allow_once\|allow_session\|allow_always\|deny]` | Inspect or decide pending Muse Sentinel egress approvals |
| `/sync-skills [names...]` | Sync local `SKILL.md` directories to `workspace/custom-skills/`; files deleted locally since an earlier sync are deleted there too |
| `/skill [name] [message]` | List workspace & user skills or inject a skill into the current/next message |
| `/push-cwd [--force]` | Preview and delta-sync the local project directory to the Muse VM |
| `/pull-patch` | Fetch and apply a validated unified diff from the Muse VM |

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
- Key environment variables:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `MUSED_DEFAULT_MODE` | `ask` | Default ACP permission mode (`ask`, `auto_edits`, `full_auto`) |
| `HTTPS_PROXY` / `ALL_PROXY` | *(unset)* | `http://` proxy for `muse.ai` and the gateway WebSocket (`NO_PROXY` hosts are reached directly) |
| `MUSED_MCP_MAX_ROUNDS` | `0` *(unlimited)* | Optional cap on local MCP tool rounds per turn |
| `MUSED_AUTO_CONTEXT_FILES` | `1` | Auto-discover `AGENTS.md` / `CLAUDE.md` into Turn 1 preamble |
| `MUSED_CONTEXT_FILES_MAX_CHARS` | `24576` | Total character cap for discovered context files |
| `MUSED_APPEND_PROMPT` | *(unset)* | Extra instructions text or file path appended to the ACP preamble |
| `MUSED_AUTO_SKILLS_CATALOG` | `1` | Auto-catalog workspace & user `SKILL.md` skills on Turn 1 |
| `MUSED_AUTO_SKILLS_MAX` | `60` | Maximum skills included in the Turn 1 catalog |
| `MUSED_AUTO_OPEN_BROWSER_PREVIEW` | `1` | Auto-open live VM browser viewer in client side panel (`preview_open`) |
| `MUSED_SESSION_ISOLATION` | `1` | Include Turn 1 thread/project isolation & ACP turn-lifecycle rules |
| `MUSED_AUTO_DOWNLOAD_MAX_MB` | `50` | Largest file downloaded automatically from a Muse reply; fetch bigger ones with `/download` or `mused download` |
| `MUSED_MCP_TOKEN` | *(unset)* | Bearer token required for non-loopback `mused mcp` HTTP/SSE hosts |
| `MUSED_MCP_DISCOVER_MAX_PAGES` | `100` | Most pages read from the tool list of one MCP server |
| `MUSED_MCP_DISCOVER_MAX_TOOLS` | `5000` | Most tools read from the tool list of one MCP server |
| `MUSED_MCP_DISCOVER_MAX_BYTES` | `16777216` | Most bytes read from the tool list of one MCP server |
| `MUSED_MCP_POOL_IDLE_TTL_SECS` | `300` | Seconds a shared external MCP client stays warm after its last session lease is released |
| `MUSED_MCP_POOL_MAX_ENTRIES` | `64` | Maximum shared external MCP clients retained (LRU idle eviction beyond this) |
| `MUSED_MCP_POOL_FAILURE_TTL_SECS` | `5` | Seconds a shared MCP discovery failure is cached before retrying |

- See [SECURITY.md](https://github.com/yodeput/mused/blob/main/SECURITY.md) and [CONTRIBUTING.md](https://github.com/yodeput/mused/blob/main/CONTRIBUTING.md).

## TODO

- Multi Account support

## License

[MIT](https://github.com/yodeput/mused/blob/main/LICENSE). The embedded in-browser RFB viewer bundles [`@novnc/novnc`](https://github.com/novnc/noVNC) under the [MPL-2.0 License](https://github.com/yodeput/mused/blob/main/crates/mused-acp/assets/NOVNC-LICENSE.txt).
