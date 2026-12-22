# Contributing to `mused`

Thank you for your interest in contributing to `mused` (<https://github.com/yodeput/mused>)!

`mused` is an unofficial, MIT-licensed muse ACP & MCP Server for personal Muse (`muse.ai`) cloud agents.

## Prerequisites

- Rust **1.85 or newer** (`rustup`, `cargo`, `rustfmt`, `clippy`)
- `git`

## Local Setup

Clone the repository and build the workspace:

```bash
git clone https://github.com/yodeput/mused.git
cd mused
cargo build --workspace
```

## Architecture Overview

`mused` is organized as a Cargo workspace with four crates:

- `crates/mused-core/` — Noise-XX / protobuf Muse gateway with compile-time embedded protocol descriptors (`assets/`), zero-Node Chromium CDP and manual auth, streaming media/widget parser, live usage client, cross-platform config/locking, project registry, local skills sync, `.gitignore`-aware workspace sync, explicit native-binary self-updater, and the unified `MuseClient` facade.
- `crates/mused-cli/` — Strictly plain-text `clap` CLI (`mused`) with `--json` output on every subcommand.
- `crates/mused-mcp/` — Harness-agnostic MCP server exposing 25 general tools over `stdio`, `streamable-http`, and `sse`.
- `crates/mused-acp/` — Modular ACP v1 server (`mused acp`) with session persistence, native modes (`ask`, `auto_edits`, `full_auto`), unified `session/request_permission` gating, confined local workspace `fs/*` tools with inline diffs, client-neutral local MCP bridge, slash commands, and native prompt suggestions.

## Verification Commands

Run formatting, lint, tests, and release build checks before opening a pull request:

```bash
# Formatting
cargo fmt --all -- --check

# Clippy (warnings denied)
cargo clippy --workspace --all-targets -- -D warnings

# Full workspace test suite
cargo test --workspace

# Release binary build
cargo build --release --bin mused
```

## Engineering Guidelines

Please keep these project invariants in mind when making changes:

1. **Strictly English:** All CLI help, output, errors, comments, tests, documentation, and commit messages must be in English.
2. **Plain-text CLI (No TUI):** Keep the CLI strictly plain-text on stdout/stderr with machine-readable `--json` output. Do not add ANSI colors, spinners, or terminal UIs.
3. **Zero external runtime dependencies:** `mused` ships as a standalone native Rust binary with no Python, `uv`, Node.js, or Playwright runtime requirements. Authentication relies on local Chromium CDP over native WebSocket plus `--manual` fallback.
4. **Cross-platform compatibility:** Keep code and tests portable across Linux (`musl`), macOS (`aarch64` / `x86_64`), and Windows (`msvc`).
5. **Embedded protocol assets:** Protocol descriptors and route tables are compiled directly into the binary via `include_str!` / `include_bytes!` (never loaded from `cwd`-relative paths).
6. **Explicit-only update checks:** Never add background or passive update checks to normal commands; update network requests belong strictly in `mused update`.
7. **Security and hygiene:** Preserve `0600` atomic writes for cookies/state, keep non-loopback HTTP/SSE MCP auth checks intact, preserve ACP `cwd` confinement (without a filename-based secret denylist—relying on `.gitignore` and confinement), and never commit personal paths, local scratch files, or credentials.

## Submitting a Pull Request

1. Create a feature or fix branch from `main`.
2. Write focused commits using conventional prefixes (for example, `feat(cli): ...`, `fix(acp): ...`, `docs: ...`, `ci: ...`).
3. Add or update unit/integration tests under `crates/*/tests/` covering your change.
4. Verify `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo test --workspace` pass cleanly.
5. Open a pull request on <https://github.com/yodeput/mused/pulls> and complete the PR checklist.

## License and Attribution

By contributing, you agree that your contributions will be licensed under the [MIT License](LICENSE). Preserve the upstream copyright notices and attributions in `LICENSE`.
