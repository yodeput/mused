# Security Policy

> **Disclaimer:** `mused` is an unofficial community client for personal Muse (`muse.ai`) cloud agents and is not affiliated with or endorsed by Muse.

## Supported Versions

Security fixes are applied to the latest release on the active minor series:

| Version | Supported |
| :--- | :--- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities in public GitHub issues or pull requests.

Instead, report them privately using GitHub Security Advisories:

- <https://github.com/yodeput/mused/security/advisories/new>

Include as much detail as possible to help reproduce and assess the issue:

- Affected `mused` version (`mused --version`), OS, and Python version
- Component involved (CLI, auth/cookies, MCP server, ACP server, local workspace tools, updater/installers)
- Minimal reproduction steps or proof of concept
- Potential security impact and any suggested mitigation

We aim to acknowledge reports within 72 hours and coordinate a fix and disclosure timeline with the reporter.

## Credential and Cookie-Jar Hygiene

`mused` stores Muse authentication cookies and local state in your user config directory:

- Default path: `~/.config/mused/accounts/default/auth.json` inside `0700` account directories (override with `MUSED_CONFIG_DIR`, `MUSED_AUTH_FILE`, `MUSED_COOKIES_FILE`, or `XDG_CONFIG_HOME`).
- Companion state files: global `config.json` plus per-account `accounts/default/{sessions.json,workspaces.json,projects.json}`.

Security practices built into `mused` and recommended for operators:

- **Restrictive permissions (`0600`):** On POSIX systems, `mused` creates account directories with mode `0700` and writes credentials and state files atomically via temporary-file replacement (`os.replace`) with mode `0600`. On Windows or shared systems, ensure your user profile directory has private NTFS ACLs.
- **Never share or commit credentials:** Keep `auth.json` (and any exported `cookies.txt`) out of version control, chat logs, screenshots, and bug reports. Treat your Muse session cookies as equivalent to account credentials.
- **Revoke local state when done:** Run `mused logout` to remove stored cookies when decommissioning or sharing a machine.
- **No passive network calls:** `mused` performs zero background telemetry or passive version checks; update queries only run when you explicitly invoke `mused update`.

## HTTP and SSE MCP Server Guidance

The default `mused mcp` transport is `stdio`, which communicates only with the local spawning client over standard input/output.

If you expose `mused mcp` over HTTP (`--transport streamable-http` or `--transport sse`):

- **Prefer loopback binding:** Bind to `127.0.0.1`, `localhost`, or `::1` whenever possible.
- **Require bearer authentication off-loopback:** Non-loopback hosts (such as `0.0.0.0`) are refused at startup unless `--token` / `MUSED_MCP_TOKEN` is configured or `--allow-unauthenticated` is explicitly passed. Always generate a high-entropy token (for example, `python -c "import secrets; print(secrets.token_urlsafe(32))"`) and pass it via `MUSED_MCP_TOKEN` rather than process command-line arguments where other local users can inspect `ps` output.
- **Terminate TLS in front of remote listeners:** Never send bearer tokens over plaintext HTTP across untrusted networks; place a TLS-terminating reverse proxy (or private mesh/VPN) in front of any non-loopback listener.
- **Keep `muse_raw` disabled unless needed:** The raw gateway route tool (`muse_raw`) is disabled by default and requires explicit opt-in via `--enable-raw` or `MUSED_MCP_ENABLE_RAW=1`. Even when enabled, sensitive credential fields are redacted in responses, but you should only enable it for trusted clients.

## ACP Workspace Confinement and Permissions

When running `mused acp`:

- **Session `cwd` confinement:** Local workspace tools (`workspace.read_file`, `workspace.edit_file`, `workspace.write_file`, `workspace.list_files`) resolve real paths strictly within the active ACP session `cwd` and reject path traversal (`../`) and symlinks that resolve outside `cwd`.
- **Unsafe `cwd` roots are refused:** If the session `cwd` is a filesystem root, your home directory, or a sensitive home subdirectory (`~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.config`), local workspace tools and automatic patch application are disabled for that session. Normal Muse chat keeps working. `mused push-cwd` and `/push-cwd` also refuse these directories as sync roots.
- **Permission gating:** Local file edits/writes, bridged local MCP tools, and Muse VM egress approvals are gated through ACP `session/request_permission` according to the session mode (`ask`, `auto_edits`, or `full_auto`). Use `ask` (the default) when working on sensitive repositories.
- **`.git` metadata always prompts:** Any edit, write, or patch that targets a path inside `.git` (for example `.git/config` or `.git/hooks/*`) always shows an explicit permission prompt with a warning, even in `auto_edits` / `full_auto` mode and even if "Allow for session" was chosen earlier. Such approvals are never cached. Without a client that supports permission prompts, these changes are refused.
- **Unknown permission responses fail closed:** A permission response whose option ID was not offered is treated as a rejection.
- **Review before syncing:** The `/push-cwd` permission prompt lists the files that will be uploaded. From a terminal, `mused push-cwd --dry-run` prints the same list (with sizes) without contacting Muse. Workspace scanning honors `.gitignore`, skips VCS/build directories, and applies size caps; it does not filter files by name, so add secrets such as `.env` to `.gitignore` if they must not be uploaded.

## MCP Local Path Confinement

By default, `mused mcp` only accepts local paths for `muse_upload` (`local_path`), `muse_send` (`files`, `images`, `download_dir`), `muse_wait_reply` (`download_dir`), and `muse_download` (`dest_path`) when the resolved path (after following symlinks) lies inside the server's working directory or the mused download directory. Other paths return a structured `path_not_allowed` error. To lift this restriction for trusted clients, start the server with `mused mcp --allow-any-path` or set `MUSED_MCP_ALLOW_ANY_PATH=1`.

## Release Integrity and Trust Model

Official GitHub Releases at <https://github.com/yodeput/mused/releases> are built by the `Release` GitHub Actions workflow from a version tag. Every third-party action in CI and release workflows is pinned to a full commit SHA.

Each release publishes these assets:

- the wheel (`.whl`) and source distribution (`.tar.gz`),
- the installers `install.sh` and `install.ps1`,
- `SHA256SUMS.txt`, covering all of the files above.

What each mechanism protects against:

- **SHA-256 checksums (integrity):** `mused update` and the `install.sh` / `install.ps1` installers verify the downloaded wheel's SHA-256 digest against `SHA256SUMS.txt` and delete any unverified or mismatched artifact before invoking `uv`, `pipx`, or `pip`. Checksums detect corrupted or swapped downloads, but `SHA256SUMS.txt` is served from the same release as the wheel, so on their own they do not prove who built the files.
- **GitHub artifact attestations (build provenance):** For tagged releases, the workflow creates signed SLSA build provenance attestations (via Sigstore) for the wheel, sdist, installers, and `SHA256SUMS.txt`. An attestation proves that a file was built by this repository's release workflow at a specific commit. This is the stronger check.

Verify a downloaded release asset with the GitHub CLI:

```sh
gh attestation verify mused-0.1.0-py3-none-any.whl --repo yodeput/mused
gh attestation verify install.sh --repo yodeput/mused
sha256sum -c SHA256SUMS.txt --ignore-missing
```

Trust boundaries to be aware of:

- **`curl | sh` installs:** Piping `install.sh` from `raw.githubusercontent.com/.../main/install.sh` trusts the current `main` branch and GitHub's TLS delivery at that moment. For a verifiable install, download `install.sh` (or `install.ps1`) from a tagged GitHub Release, check it with `gh attestation verify` and `SHA256SUMS.txt`, read it, and then run it.
- **`uv` bootstrap:** If `uv` is missing, the installers download and run the official `uv` installer from `https://astral.sh/uv/install.sh` (or `install.ps1`). That script is outside this project's release and checksum process; install `uv` yourself beforehand if you prefer to verify it independently.
- **`--canary` is unverified:** `install.sh --canary`, `install.ps1 -Canary`, and `mused update --canary` install straight from the `main` branch with `uv tool install git+https://github.com/yodeput/mused@main`. Canary builds have no release checksums or attestations and may contain unreviewed changes. Use the stable channel for anything security-sensitive.
- **`GITHUB_TOKEN` in installers:** The optional token is sent only to `api.github.com` release-metadata requests, never to asset downloads. `install.sh` passes it to `curl` through a temporary `0600` config file (never on the command line) and disables redirects for the `wget` fallback.
