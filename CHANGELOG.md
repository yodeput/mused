# Changelog

All notable changes to `mused` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.5] - 2027-01-02

### Added

- **Choices From Muse Are Real Questions (`mused-acp`, `mused-core`):** When Muse offers two or more options, `mused` now asks you through the client's own question form (ACP `elicitation/create`, in T3 Code for example) and sends your answer to Muse. You can also answer in your own words. The turn waits for the answer. If you skip the question, the options stay in the chat as a numbered list. A single option stays a suggestion, so it never holds up the chat. Clients without question forms get suggestions or the numbered list, as before.

### Fixed

- **No More `[[hatch_widget:...]]` in Replies (`mused-core`, `mused-acp`, `mused-mcp`, `mused-cli`):** Muse changed its option widgets, and `mused` no longer recognized them: replies showed the raw marker, and the options were missing. They are recognized again, also when the marker shares its line with text, in reopened chats, and in `mused send`. `mused history` now shows the options too.
- **Chats Survive a Muse Service Restart (`mused-acp`, `mused-core`):** The Muse VM restarts its chat service now and then and answers `502` for some seconds. A prompt or tool result sent in that window failed the whole turn with `gateway status=502 payload=""`. `mused` now shows `Muse is not available, retry 1/3 in 60 seconds` in the chat, waits, and sends the message again, up to three times. It checks the chat history first, so nothing is posted twice, and cancelling still works while it waits. Not covered yet, these still fail at once: starting a new chat during a restart, a message whose attachment is being uploaded at that moment, `mused send`, and `mused mcp`.
- **Gateway WebSocket Honors Proxy Environment Variables (`mused-core`):** The WebSocket to `hatch.metaaivm.com` always connected directly, so behind a proxy `mused login` worked and everything else failed. It now tunnels through the `http://` proxy in `HTTPS_PROXY` / `ALL_PROXY` with `CONNECT`, except for `NO_PROXY` hosts. TLS is still negotiated with the gateway itself. (#4)
- **Rate-Limited Gateway Connections Are Retried (`mused-core`):** A `429` while opening the WebSocket is retried after 2 and 5 seconds instead of failing at once, within the 20 seconds connecting may take. (#4)
- **Reopened Chats Link to the Right File (`mused-acp`, `mused-core`):** When two downloads had the same name, the second one was saved as `report-2.png`, but a reopened chat linked both to `report.png`. `mused` now records which file belongs to which link, in `.mused-downloads.json` next to the downloads.
- **Timed-Out Commands Keep Their Output (`mused-acp`):** `workspace.run_command` returned no output when a command hit its timeout. It now returns what the command had printed until then.
- **Contradictory MCP Tools Ask for Permission (`mused-acp`):** An MCP tool that declares itself both read-only and destructive counted as read-only, so `auto_edits` ran it without asking. It now counts as a tool that changes things.

### Changed

- **Skills Sync Mirrors Your Local Skills (`mused-core`, `mused-cli`, `mused-acp`):** `mused skills sync` and `/sync-skills` uploaded every file every time. They now send only what changed since the last sync, and **delete files on the VM** that an earlier sync uploaded and that are gone locally. Files that Muse created itself, and skills that only another project has, are left alone. The first sync with this version uploads everything once. The output shows how many files were uploaded, deleted, and unchanged.
- **Less Waiting Around Each Message (`mused-acp`, `mused-core`):**
  - `chat.history` is read once per prompt, while the subscription opens, instead of before every message and every tool result.
  - Attachments and context of a queued message are prepared while the current turn still runs, and stopping a turn no longer delays the next message.
  - Opening, reopening, and forking a chat runs MCP discovery, history, and model refresh at the same time.
  - `mused send` and the `muse_send` tool notice a finished answer through the live event stream instead of asking every 1.5 seconds.
- **External MCP Servers Are Shared Between Chats (`mused-acp`):** Chats of one `mused acp` process that use the same MCP server in the same folder now share one running server and its tool list, instead of starting it again for every chat. That includes whatever the server keeps in memory, such as an open browser. A server that no chat uses is closed after five minutes. The settings are `MUSED_MCP_POOL_IDLE_TTL_SECS`, `MUSED_MCP_POOL_MAX_ENTRIES`, and `MUSED_MCP_POOL_FAILURE_TTL_SECS`. Clients that start one process per chat see no difference.
- **Read-Only Tool Calls Run Side by Side (`mused-acp`):** When Muse asks for several tools at once, neighboring read-only calls run in parallel, up to 16 for local files and 8 per external MCP server. Calls that change something still run one by one and in order.
- **Faster Search and Edits in Large Folders (`mused-acp`):** `workspace.grep` and `workspace.list_files` search in parallel and stop as soon as the result limit is reached. An edit whose text matches many places in a large file is rejected in milliseconds instead of seconds.
- **Faster Transfers (`mused-core`, `mused-acp`, `mused-cli`):** Several attachments and generated files are transferred at once. `mused push-cwd` sends changed files in parallel and, on Linux and macOS, no longer reads files that have not changed. Responses from `muse.ai` can be compressed with gzip or Brotli.
- **`mused mcp` Handles Requests Side by Side (`mused-mcp`):** A slow tool call no longer blocks the requests behind it, so responses can arrive in a different order than the requests. One call returns at most 1,000 results or 10,000 memory lines and waits at most one hour, a message carries at most 100 attachments, and the SSE transport accepts 128 sessions.
- **Faster Desktop Tools (`mused-acp`):**
  - Clicking, typing, and observing read the accessibility tree less often, unchanged screenshots are not encoded again, and a region screenshot with `grim` or `scrot` captures only that region.
  - On Linux, `desktop.type` types a character every 4 ms instead of every 8 to 12 ms.
  - `desktop.type` pastes text of more than 256 characters through the clipboard and then restores the text that was there before. In a terminal, pass `paste_shortcut: "ctrl+shift+v"` or `method: "type"`.
- **Limits for MCP Tool Lists (`mused-acp`):** A tool list is read up to 100 pages, 5,000 tools, or 16 MiB per server. Beyond that, `mused` uses the tools read so far and says so. Change the limits with `MUSED_MCP_DISCOVER_MAX_PAGES`, `MUSED_MCP_DISCOVER_MAX_TOOLS`, and `MUSED_MCP_DISCOVER_MAX_BYTES`.

## [0.3.4] - 2027-01-01

### Fixed

- **Generated Videos and Audio Now Download Automatically (`mused-core`, `mused-acp`, `mused-mcp`):**
  - `parse_resources` ignored `delta.presentation` events of `kind: "video"` (`data.videos[]`), so generated clips stayed on the Muse VM and only their label surfaced, as reasoning text. Video and audio entries are now downloaded and embedded like images and files. Presentation kinds `mused` does not know yet fall back to the `sandbox://` links in their `fallback_text`.
  - Files Muse posts between ACP turns (e.g. a render that finishes after the client went idle) are now downloaded and linked on the next turn instead of being dropped.
- **Reopened Chats Link to Files Already on Disk (`mused-acp`):** `session/load` only looked in today's download folder, so files fetched on an earlier day were shown as "not cached locally", and inline `sandbox://` links were replayed as dead links. Both now point to the newest local copy. Reopening a chat still never downloads anything.
- **Failed Downloads Keep the Existing Copy (`mused-acp`):** When Muse linked a file again and the new download failed, the copy already on disk was deleted.
- **`MUSED_AUTO_DOWNLOAD_MAX_MB` Now Applies to ACP (`mused-acp`):** ACP previously hard-coded the 50 MB limit. Files over the limit are reported with the `/download` command that fetches them.

### Changed

- The ACP preamble now tells Muse that its files exist only on the VM and must be delivered as `sandbox://workspace/...` links, so replies stop presenting VM paths as local ones.

## [0.3.3] - 2026-12-30

### Changed

- **3× Faster `mused doctor`, CLI Cold Starts & Gateway Reconnects (`mused-core`):**
  - Switched `build_no_redirect_http_client()` to a process-wide pooled `reqwest::Client` (`OnceLock`, keep-alive pool up to 8 idle connections per host), eliminating repeated cold TCP+TLS handshakes to `muse.ai` across auth, session, wake, and usage requests.
  - Added `auth_stored_vm_id()` and `persist_auth_vm_id()` so `connect_gateway` and `wake_vm` reuse the cached `vm_id` in `auth.json` instead of issuing an extra `GET /api/session` round-trip on every connect (with automatic fallback and re-discovery if `vm_id` is missing or stale).
  - Added a 5-minute in-memory `access_token` cache on `MuseClient` (auto-invalidated on auth error or `close()`), removing the duplicate `POST /api/auth/check` call during `mused doctor` and speeding up `media_gateway` idle reconnects.
  - Parallelized `MuseClient::status()` (`mused doctor`) to run live `usage()` concurrently with the gateway connection and multiplex `vm.health`, `identity`, and `sessions.list` over Noise-XX via `tokio::join!`, with tight best-effort caps (`4s` for `sessions.list`, `6s` for `identity`) so busy VMs with hundreds of threads no longer block `doctor` for 15+ seconds.
- **Faster ACP Session Startup, Switching & Per-Turn Disk I/O (`mused-acp`, `mused-core`):**
  - Added non-blocking background Noise-XX gateway pre-warming right after ACP `initialize` (without waking sleeping VMs).
  - Parallelized `model.get` and `config.get` inside `refresh_model_config()` with a 60-second TTL cache (invalidated on `/reload`), eliminating up to 6 serial RPCs during `session/new` / `session/load` / `session/set_config_option`, and overlapped `replay_history` with model refresh on `session/load`.
  - Added a 30-second TTL cache for local `SKILL.md` discovery (`discover_local_skills_cached`, invalidated on `/reload`) so prompts containing `$` no longer trigger repeated directory walks.
  - Switched `SessionStore` (`sessions.json`) to compact JSON and skipped disk writes/`fsync` on no-op `upsert()` calls when stored fields are unchanged.

## [0.3.2] - 2026-12-30

### Added

- **Automatic Session Cookie Renewal & Keep-Alive (`mused-core`, `mused-acp`, `mused-mcp`):**
  - Captures rotated `Set-Cookie` headers (such as Muse's sliding 30-day `hatch_sess` refresh) from `/api/auth/check`, `/api/session`, `/api/hatch/token`, `/api/hatch/vm/wake`, and usage requests, merges them into active in-memory requests, and atomically persists updates (`0600` + file lock) back to `auth.json` while deduplicating stale cookie entries and ignoring `Max-Age=0` deletion stubs when a replacement is present.
  - Added lightweight background cookie keep-alive (`spawn_cookie_keepalive`) for long-running `mused acp` and `mused mcp` servers, renewing cookies automatically whenever `auth.json` has not been refreshed within `MUSED_COOKIE_REFRESH_HOURS` (default `6` hours; set `0` to disable) with zero VM tokens and without waking a sleeping VM.
- **Manual Session Refresh Command (`mused refresh`):**
  - Added `mused refresh` (with `--json` support) to proactively validate and renew saved Muse session cookies via `POST /api/auth/check` and display remaining cookie expiry without waking the cloud VM.
- **ACP Browser-Managed Authentication (`mused-acp`):**
  - Advertises both `mused-login` (`type: "terminal"` with `_meta["terminal-auth"]` metadata) and `mused-browser-login` (`type: "agent"`) in `initialize.authMethods`, and wires `authenticate(methodId: "mused-browser-login")` to launch Chromium CDP login (`login_via_cdp`) and reset cached gateways directly.

### Fixed

- **Eliminated False `api/session -> 401` / `"Sign in with the agent's own command"` Loops (`mused-core`):**
  - Reordered `Gateway::connect_with_tokens_and_persist` to call `POST /api/auth/check` **before** `GET /api/session` and `POST /api/hatch/token`, applying any rotated `Set-Cookie: hatch_sess` immediately and adding a single automatic refresh-and-retry on `401`/`403` for `/api/session`, `/api/hatch/token`, and `usage`.
- **Untruncated, Actionable `403 checkpointRequired` Errors (`gateway.rs`):**
  - Stopped truncating `checkpointRequired` JSON payloads at 120 characters and mislabeling them as expired cookies; `mused` now reports the full checkpoint detail with clear guidance to complete verification at `https://muse.ai/`.

## [0.3.1] - 2026-12-28

### Added

- **Live Zero-Dependency Cross-Platform Desktop Annotations (`desktop.annotate`, 20th desktop tool):**
  - Renders live, transparent, click-through, always-on-top desktop overlays directly in pure Rust with zero external scripts or runtimes — `wayland-layer-shell-rust` (`zwlr_layer_shell_v1` `LAYER_OVERLAY` + `wl_shm` `memfd_create` + empty input region) on Linux Wayland, Win32 layered windows (`WS_EX_LAYERED | WS_EX_TRANSPARENT | WS_EX_TOPMOST | WS_EX_NOACTIVATE`) on Windows, and native AppKit borderless `NSWindow` overlays on macOS.
  - Supports narration/statement banners (6 positions), translucent highlights, boxes, circles, ellipses, polygons, solid/dashed lines, arrows, freehand drawings/paths, spotlights, checkmarks, crosses, step badges, click pulses, element-`ref` targeting, auto-clear TTL, luminance-aware label contrast, and in-process Rust screenshot compositing fallback (`include_annotations: true`) when no live overlay is active.
  - Also runnable inline inside `desktop.run_steps` (`{"action": "annotate", ...}`) without stealing window focus or blocking input.
- **Native Pure-Rust Wayland Foreign-Toplevel Window Control (`wayland.rs`) & Foreground Window Pinning:**
  - Zero-dependency Wayland wire client supporting COSMIC (`zcosmic_toplevel_info_v1` v1 + `ext_foreign_toplevel_list_v1` + `zcosmic_toplevel_manager_v1`) and wlroots (`zwlr_foreign_toplevel_manager_v1`), reporting live window `focused`, `minimized`, `maximized`, and `fullscreen` states in ~1 ms with stable `wl:<id>` IDs.
  - Cross-format app-id normalization (`"Google Chrome"` / `"google-chrome"` / `"com.google.Chrome"`), `desktop.focus_window` unminimize/raise/maximize/fullscreen + `keep_front` foreground pinning that automatically tracks app window replacements (e.g., Chrome Profile Picker transitioning to the main browser window), and `desktop.open_app` combined `app` + `url` launch with auto-focus and optional `maximize`.
- **Four-Lane Isolated Desktop Execution (`lanes.rs`, `agent.rs`):**
  - Split built-in desktop operations across four dedicated OS worker lanes — `desktop:annotating` (`mused-annotate-lane`), `desktop:screen_capture` (`mused-capture-lane`), `desktop:computer_use` (`mused-computer-use-lane`), and `desktop:audio` (`mused-audio-lane`) — wired into both `BuiltInDesktop` and the ACP Phase 2 parallel tool dispatcher so live annotations, screenshots, audio capture, and interactive input execute concurrently without blocking each other, with live lane telemetry in `desktop.doctor`.
- **High-Efficiency Batching, Delta Perception & Element Zoom (`desktop.run_steps`, `desktop.observe`, `desktop.screenshot`, `desktop.wait_for`):**
  - **`desktop.run_steps`:** Added `capture: "window" | "screen" | "none"`, per-step inline `expect: { text, element, window, changed, stable, timeout_secs }` (halting immediately on mismatch and attaching the failure state/screenshot), forgiving `wait` durations (`seconds`, `duration_secs`, `ms`, `duration_ms`, and auto-ms `duration > 60`), `key.text` alias, and step aliases (`wait_for_text`, `wait_for_stable`, `set_target`, `mouse_move`).
  - **`desktop.observe(since)`:** Pass a previous observation `epoch` (`3`, `"e3"`, `"epoch:3"`) to receive compact `+/-/~` element diffs instead of repeating the full tree.
  - **`desktop.screenshot` zoom & window crop:** Pass `ref: "e12"` + `padding` (0–400 px, default 24) to zoom directly onto a popover/toast/control, or `capture: "window"` / `window: "target" | "focused" | "<name>"` to crop to a window (with automatic coordinate mapping back to screen space and graceful full-screen fallback when a Wayland compositor omits window bounds).
  - **`desktop.wait_for(stable)`:** Added visual stability polling (`stable: true`, `stable_ms: 100..5000`, default 500 ms) and `changed` alias for `frame_change`.
  - Updated built-in `desktop` server instructions and tool schemas to guide agents into batched multi-step runs, delta observation, and targeted zoom automatically.

### Changed

- **Built-in `desktop.*` Enforced as Sole Computer-Use Toolset (`mcp_bridge.rs`):**
  - Removed `MUSED_DESKTOP_AUTO_YIELD` yielding; when `MUSED_DESKTOP_TOOLS` is enabled, `mused` skips spawning external computer-use MCP servers (`computer-use`, `windows-mcp`, `macos-use`, `@zavora-ai/computer-use-mcp`, etc.), suppresses disguised competing computer-use toolsets while keeping host IDE tools (`t3-code` `preview_*`, `device_*`), and redirects any blocked call to built-in `desktop.*`.

### Fixed

- **Prevented Google Chrome 156+ `SIGABRT` Crash During Linux AT-SPI Inspection (`observe.rs`):**
  - Replaced `org.freedesktop.DBus.Properties.GetAll("org.a11y.atspi.Accessible")` and `GetAll("org.a11y.atspi.Value")` with per-property `Properties.Get` calls (`Name`, `ChildCount`, `AccessibleId`, `CurrentValue`), avoiding an upstream `libatk-bridge-2.0` `g_value_type_compatible` / malformed `a{sv}` assertion that aborted Chromium/Chrome with exit status 134 whenever `mused` walked accessibility trees.
- **COSMIC Wayland Live Focus State & 100× Faster Visual `run_steps` Batches (`wayland.rs`, `mod.rs`, `observe.rs`):**
  - Bound `zcosmic_toplevel_info_v1` at v1 alongside `ext_foreign_toplevel_list_v1` so `cosmic-comp` emits real initial `focused`/`minimized`/`maximized` states immediately instead of reporting every window as `focused: false` and `minimized: false`.
  - Removed AT-SPI fallback merging inside Wayland `query_windows()` (dropping window queries from 2.5–5 s to ~1 ms and eliminating bogus `(0, 0)` Wayland AT-SPI extents that corrupted window crops).
  - Hard-capped AT-SPI `settle()` at `SETTLE_CAP` (1.5 s) and switched visual/input-only `run_steps` batches (`return_state` = `screenshot` or `none`) to a fast 25 ms / 120 ms micro-settle instead of walking AT-SPI after every keystroke, reducing multi-step batches from ~100 s to ~1 s.
- **Live Overlay Visual Polish (`capture.rs`, `annotate.rs`):**
  - Skipped software annotation re-compositing on screenshots when a native live overlay is already active on screen (preventing duplicate stacked banners), deduplicated identical `badge` + `label` text, and improved pill text contrast on bright highlight colors.

## [0.3.0] - 2026-12-24

### Added

- **Built-in Cross-Platform Computer-Use Engine (`desktop.*`, 19 tools):**
  - Replaced external desktop MCP dependency with a zero-runtime, pure-Rust built-in `desktop.*` toolset (`doctor`, `request_permissions`, `observe`, `act`, `wait_for`, `open_app`, `list_displays`, `list_windows`, `screenshot`, `listen`, `clipboard`, `click`, `move`, `scroll`, `type`, `key`, `focus_window`, `wait`, `run_steps`) running on its own non-blocking concurrency lane.
  - **Semantic Accessibility Perception & Action (`desktop.observe`, `desktop.act`, `desktop.wait_for`, `desktop.open_app`):** Session-stable element refs (`e1`, `e2`, ...), incremental snapshot diffing, and native accessibility backends — direct D-Bus AT-SPI (`zbus`) on Linux, native Rust `AXUIElement` FFI (`ApplicationServices` + `CoreFoundation`, with `AXEnhancedUserInterface`, `AXStandardWindow` preference, and menu-bar pruning) on macOS, and PowerShell UIA on Windows.
  - **High-Speed Native Input & Capture:** Split persistent `/dev/uinput` virtual keyboard and pointer devices (`mused-virtual-keyboard`, `mused-virtual-pointer`) + detached `wl-copy` on Linux Wayland; native Rust `CoreGraphics` `CGEvent` FFI, `NSScreen.screens` logical-point multi-monitor coordinates, `CGWindowListCopyWindowInfo` window discovery, `com.apple.loginwindow` lock-screen detection, and in-process Rust crop/resize/JPEG encoding with frame hashing (`sha2`) on macOS.
  - **System & Microphone Audio Capture (`desktop.listen`):** Captures system loopback or microphone audio (PipeWire/PulseAudio on Linux, `ffmpeg`/AVFoundation on macOS, WASAPI/DirectShow on Windows) with peak/RMS dBFS telemetry and WAV attachment output.
- **Unified Cross-Platform Desktop Permissions Engine (`desktop.request_permissions`, `/desktop-permissions`, `mused desktop permissions`):**
  - Centralized OS permission inspection, interactive consent prompts, Settings deep links, bounded polling (`wait_secs`), and remediation guidance across tool, ACP slash command (zero-LLM-turn), and CLI surfaces.
  - macOS pure-FFI preflight (`AXIsProcessTrusted`, `CGPreflight/Request{PostEvent,ScreenCapture}Access`), ancestor-PID responsible-app attribution, `Info.plist` usage-description preflight gating, lock-screen guards, and upgraded silent `desktop.doctor` diagnostics (`responsible_app`, `post_event_trusted`, `screen_capture_trusted`, `usage_descriptions`).
- **ACP Host-Tool Integration & Protocol Extensions (`mused-acp`):**
  - **Live Terminal Streaming (`ToolCallContent::Terminal`):** Emits ACP `{"type":"terminal","terminalId":"..."}` immediately after `terminal/create` before `wait_for_exit`, with strict error/timeout status fidelity (`failed`) and cleanup.
  - **Rich Tool Metadata, Locations & Diffs:** Populates absolute 1-based `locations` on `ToolCallStart`, `PermissionRequest`, and `ToolCallProgress`; adds programmatic `name`, concise human-readable `title`, annotation-aware `kind` mapping, and ACP-spec multi-diff content with `_meta.unifiedDiff`.
  - **Host Tool Priority & Diagnostics:** Renames colliding external `"workspace"` MCP servers to `"host-workspace"`, disambiguates duplicate tool names, emits `[MCP Diagnostics]` and `[Host Tool Priority]` guidance, and supports `MUSED_DESKTOP_AUTO_YIELD` when a host browser/device tool is present.
  - **Native ACP Subagent Sessions (`ToolCallContent::Session`):** Streams Muse cloud subagents as linked child sessions (`<parent>::subagent-<id>`) when the client advertises `subagents` capability (preserving v1 card fallback) and surfaces active background subagents in `/status`.
  - **Plan Operations, Compaction & Session Notices:** Adds `planId`, `title`, and incremental `operation` (`replace`/`upsert`/`clear`) to `SessionUpdate::Plan`, plus capability-gated `SessionUpdate::Compaction` and `SessionUpdate::SessionNotice` (MCP diagnostics, compaction events, and ≥80% high-context warnings).
- **Agent Skills Autocomplete (`$skill`), Monorepo Discovery & Subfile Reading (`mused-core`, `mused-acp`):**
  - Advertises discovered workspace and user skills as `$<skill-name>` in `available_commands_update` (enabling `$` skill autocomplete in ACP clients like T3 Code) and auto-expands `$<skill-name>` prompt mentions into injected `[Skill: ...]` context blocks while ignoring shell variables.
  - Added `/skills` ACP slash command (18 commands total), monorepo walk-up `.agents/skills` discovery up to `.git`, confined `sub_path` loading in `workspace.read_skill`, and active `AGENTS.md`/`CLAUDE.md` reporting in `/context`.

### Fixed

- **ACP Stale Stream Replay & Proactive Catch-Up (`mused-acp`):**
  - Separated per-session `last_chat_event_seq` from VM-global `last_stream_seq` so `deliver_missed_proactive_updates` accurately catches up missed background replies instead of filtering them out against the higher outer stream sequence.
  - Guarded `task.status` and `turn.completed`/`chat.done`/`delta.turn_done` against pre-turn replayed lifecycle events that lack `chat_event_seq`, and added a post-loop `chat.history` safety net so stale stream backlogs can no longer terminate `session/prompt` early with empty output.
- **ACP Steering & Queued Prompt Orchestration (`mused-acp`):**
  - Awaited the preempted turn's `chat.cancel` RPC (bounded to 3s) before dispatching the steering turn's `chat.stream`, eliminating a race where a delayed cancel could abort the new steering turn.
  - Advertised `steering.supported` and `promptQueueing` on `agentCapabilities._meta` alongside `InitializeResult._meta`, and accepted `queued` / `queue_after_active` / `restart_active` / `_meta.steering: true` prompt-mode aliases.
- **macOS Desktop Backends & Clippy Hygiene (`mused-acp`):**
  - Replaced stalling `Finder` and `System Events` AppleScripts with native CoreGraphics/AppKit/AXUIElement backends, reducing macOS `observe` and `list_windows`/`list_displays` latency from 4–30s timeouts to ~90–310ms, and fixed Retina logical-point coordinate mapping and `total_ms` capture accounting.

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

[Unreleased]: https://github.com/yodeput/mused/compare/v0.3.4...HEAD
[0.3.4]: https://github.com/yodeput/mused/compare/v0.3.3...v0.3.4
[0.3.3]: https://github.com/yodeput/mused/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/yodeput/mused/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/yodeput/mused/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/yodeput/mused/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/yodeput/mused/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/yodeput/mused/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/yodeput/mused/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/yodeput/mused/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/yodeput/mused/releases/tag/v0.1.0
