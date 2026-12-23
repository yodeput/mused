use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use flate2::write::GzEncoder;
use flate2::Compression;
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::net::TcpListener;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir")
        .parent()
        .expect("repo root")
        .to_path_buf()
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn build_mock_tar_gz(script_body: &[u8]) -> (Vec<u8>, String) {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut builder = tar::Builder::new(&mut encoder);
        let mut header = tar::Header::new_gnu();
        header.set_size(script_body.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        builder
            .append_data(&mut header, "mused", script_body)
            .expect("append mused binary");
        builder.finish().expect("finish tar");
    }
    let archive_bytes = encoder.finish().expect("finish gzip");
    let digest = sha256_hex(&archive_bytes);
    (archive_bytes, digest)
}

fn find_on_path(bin: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

#[cfg(unix)]
fn build_uv_free_path(tmp_bin: &Path) -> String {
    use std::os::unix::fs::symlink;
    fs::create_dir_all(tmp_bin).unwrap();
    let tools = [
        "sh",
        "curl",
        "wget",
        "tar",
        "gzip",
        "awk",
        "tr",
        "sed",
        "grep",
        "mktemp",
        "mkdir",
        "cp",
        "chmod",
        "mv",
        "rm",
        "find",
        "head",
        "sha256sum",
        "shasum",
        "uname",
        "cat",
    ];
    for tool in tools {
        if let Some(real) = find_on_path(tool) {
            let link = tmp_bin.join(tool);
            if !link.exists() {
                let _ = symlink(real, link);
            }
        }
    }
    tmp_bin.display().to_string()
}

#[cfg(unix)]
fn install_mock_uv(bin_dir: &Path, log_file: &Path, install_dir: &Path) {
    use std::os::unix::fs::PermissionsExt;
    fs::create_dir_all(bin_dir).unwrap();
    let uv_path = bin_dir.join("uv");
    let script = format!(
        r#"#!/bin/sh
printf '%s\n' "$*" >> "{log}"
if [ "$1" = "tool" ] && [ "$2" = "list" ]; then
    printf 'mused v0.1.1\n'
    exit 0
fi
if [ "$1" = "tool" ] && [ "$2" = "uninstall" ] && [ "$3" = "mused" ]; then
    rm -f "{inst}/mused"
    exit 0
fi
exit 0
"#,
        log = log_file.display(),
        inst = install_dir.display()
    );
    fs::write(&uv_path, script).unwrap();
    fs::set_permissions(&uv_path, fs::Permissions::from_mode(0o755)).unwrap();
}

type AuthLog = Arc<Mutex<Vec<(String, Option<String>)>>>;

#[derive(Clone)]
struct MockReleaseState {
    base_url: String,
    asset_name: String,
    archive_bytes: Arc<Vec<u8>>,
    sums_text: String,
    recorded_auth: AuthLog,
}

async fn handle_release_latest(
    State(state): State<MockReleaseState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    state
        .recorded_auth
        .lock()
        .unwrap()
        .push(("/repos/yodeput/mused/releases/latest".to_string(), auth));

    let ver = env!("CARGO_PKG_VERSION");
    let payload = json!({
        "tag_name": format!("v{ver}"),
        "assets": [
            {
                "name": state.asset_name,
                "uploader": { "login": "github-actions[bot]", "id": 41898282 },
                "browser_download_url": format!("{}/download/v{ver}/{}", state.base_url, state.asset_name)
            },
            {
                "name": "SHA256SUMS.txt",
                "uploader": { "login": "github-actions[bot]", "id": 41898282 },
                "browser_download_url": format!("{}/download/v{ver}/SHA256SUMS.txt", state.base_url)
            }
        ]
    });
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        payload.to_string(),
    )
}

async fn handle_sums(
    State(state): State<MockReleaseState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let ver = env!("CARGO_PKG_VERSION");
    state
        .recorded_auth
        .lock()
        .unwrap()
        .push((format!("/download/v{ver}/SHA256SUMS.txt"), auth));
    (StatusCode::OK, state.sums_text.clone())
}

async fn handle_archive(
    State(state): State<MockReleaseState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let ver = env!("CARGO_PKG_VERSION");
    state
        .recorded_auth
        .lock()
        .unwrap()
        .push((format!("/download/v{ver}/{}", state.asset_name), auth));
    (StatusCode::OK, state.archive_bytes.as_ref().clone())
}

async fn spawn_mock_release_server(
    asset_name: &str,
    archive_bytes: Vec<u8>,
    sums_text: String,
) -> (String, AuthLog) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let recorded_auth = Arc::new(Mutex::new(Vec::new()));

    let state = MockReleaseState {
        base_url: base_url.clone(),
        asset_name: asset_name.to_string(),
        archive_bytes: Arc::new(archive_bytes),
        sums_text,
        recorded_auth: Arc::clone(&recorded_auth),
    };

    let ver = env!("CARGO_PKG_VERSION");
    let archive_route = format!("/download/v{ver}/{asset_name}");
    let sums_route = format!("/download/v{ver}/SHA256SUMS.txt");
    let app = Router::new()
        .route(
            "/repos/yodeput/mused/releases/latest",
            get(handle_release_latest),
        )
        .route(&sums_route, get(handle_sums))
        .route(&archive_route, get(handle_archive))
        .with_state(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    (base_url, recorded_auth)
}

#[test]
fn install_sh_passes_posix_sh_and_dash_syntax_checks() {
    let script_path = repo_root().join("install.sh");
    let content = fs::read_to_string(&script_path).expect("read install.sh");
    let lower = content.to_ascii_lowercase();

    // Zero legacy Python / pip / Node / uv-install dependencies
    for forbidden in [
        "uv tool install",
        "uv pip",
        "pip install",
        "pyproject.toml",
        "python",
        "node.exe",
    ] {
        assert!(
            !lower.contains(forbidden),
            "install.sh must not reference legacy dependency {forbidden:?}"
        );
    }

    // Best-effort legacy uv cleanup is present
    assert!(
        content.contains("uv tool uninstall mused"),
        "install.sh must include best-effort legacy `uv tool uninstall mused` cleanup"
    );

    #[cfg(unix)]
    {
        let sh_out = Command::new("sh")
            .arg("-n")
            .arg(&script_path)
            .output()
            .expect("run sh -n");
        assert!(
            sh_out.status.success(),
            "sh -n install.sh failed: {}",
            String::from_utf8_lossy(&sh_out.stderr)
        );

        if let Some(dash_bin) = find_on_path("dash") {
            let dash_out = Command::new(dash_bin)
                .arg("-n")
                .arg(&script_path)
                .output()
                .expect("run dash -n");
            assert!(
                dash_out.status.success(),
                "dash -n install.sh failed: {}",
                String::from_utf8_lossy(&dash_out.stderr)
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn install_sh_downloads_verifies_sha256_extracts_and_installs_binary_without_uv() {
    use std::os::unix::fs::PermissionsExt;

    let script_path = repo_root().join("install.sh");
    let target = "x86_64-unknown-linux-musl";
    let asset_name = format!("mused-{}-{target}.tar.gz", env!("CARGO_PKG_VERSION"));
    let (archive_bytes, sha256_hex) = build_mock_tar_gz(b"#!/bin/sh\necho 'mused 0.2.0'\n");
    let sums_text = format!("{sha256_hex}  {asset_name}\n");

    let (base_url, _recorded) =
        spawn_mock_release_server(&asset_name, archive_bytes, sums_text).await;

    let tmp = TempDir::new().unwrap();
    let install_dir = tmp.path().join("bin");
    let clean_path = build_uv_free_path(&tmp.path().join("clean-path"));

    let install_dir_clone = install_dir.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new("sh")
            .arg(&script_path)
            .arg("--yes")
            .env("PATH", &clean_path)
            .env("MUSED_GITHUB_API_URL", &base_url)
            .env("MUSED_INSTALL_DIR", &install_dir_clone)
            .env("MUSED_TARGET", target)
            .env_remove("GITHUB_TOKEN")
            .output()
            .expect("run install.sh")
    })
    .await
    .unwrap();

    assert!(
        output.status.success(),
        "install.sh failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let installed_bin = install_dir.join("mused");
    assert!(installed_bin.is_file(), "expected installed mused binary");
    let mode = fs::metadata(&installed_bin).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o755, "installed binary must have 0755 permissions");

    let run_out = Command::new(&installed_bin).output().unwrap();
    assert!(run_out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&run_out.stdout).trim(),
        "mused 0.2.0"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn install_sh_aborts_on_sha256_mismatch_and_scopes_github_token_to_api_only() {
    let script_path = repo_root().join("install.sh");
    let target = "x86_64-unknown-linux-musl";
    let asset_name = format!("mused-{}-{target}.tar.gz", env!("CARGO_PKG_VERSION"));
    let (archive_bytes, _real_sha256) = build_mock_tar_gz(b"#!/bin/sh\necho 'tampered'\n");
    let bad_sha = "0".repeat(64);
    let sums_text = format!("{bad_sha}  {asset_name}\n");

    let (base_url, recorded) =
        spawn_mock_release_server(&asset_name, archive_bytes, sums_text).await;

    let tmp = TempDir::new().unwrap();
    let install_dir = tmp.path().join("bin");
    let token = "ghp_test_secret_token_12345";

    let install_dir_clone = install_dir.clone();
    let output = tokio::task::spawn_blocking(move || {
        Command::new("sh")
            .arg(&script_path)
            .arg("--yes")
            .env("GITHUB_TOKEN", token)
            .env("MUSED_GITHUB_API_URL", &base_url)
            .env("MUSED_INSTALL_DIR", &install_dir_clone)
            .env("MUSED_TARGET", target)
            .output()
            .expect("run install.sh")
    })
    .await
    .unwrap();

    assert!(
        !output.status.success(),
        "install.sh must fail on SHA256 mismatch"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("SHA256 mismatch"),
        "expected SHA256 mismatch error in stderr, got: {stderr}"
    );
    assert!(
        !install_dir.join("mused").exists(),
        "mused binary must not be installed when SHA256 fails"
    );

    // Verify GITHUB_TOKEN scoping: sent ONLY to GitHub API, NEVER to download routes
    let requests = recorded.lock().unwrap().clone();
    assert!(
        requests.len() >= 3,
        "expected API + SHA256SUMS + archive requests, got: {requests:?}"
    );
    for (path, auth_header) in &requests {
        if path.starts_with("/repos/") {
            assert_eq!(
                auth_header.as_deref(),
                Some("Bearer ghp_test_secret_token_12345"),
                "GitHub API request {path} must carry GITHUB_TOKEN"
            );
        } else {
            assert!(
                auth_header.is_none(),
                "Download route {path} must NEVER receive GITHUB_TOKEN (got {auth_header:?})"
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn install_sh_cleans_up_legacy_uv_before_install_and_skips_on_sha256_mismatch() {
    use std::os::unix::fs::PermissionsExt;

    let script_path = repo_root().join("install.sh");
    let target = "x86_64-unknown-linux-musl";
    let asset_name = format!("mused-{}-{target}.tar.gz", env!("CARGO_PKG_VERSION"));
    let (archive_bytes, valid_sha) = build_mock_tar_gz(b"#!/bin/sh\necho 'mused 0.2.0 native'\n");

    // 1. Happy path: mock uv uninstalls legacy shim BEFORE native binary is placed
    {
        let sums_text = format!("{valid_sha}  {asset_name}\n");
        let (base_url, _) =
            spawn_mock_release_server(&asset_name, archive_bytes.clone(), sums_text).await;

        let tmp = TempDir::new().unwrap();
        let install_dir = tmp.path().join("bin");
        fs::create_dir_all(&install_dir).unwrap();
        fs::write(install_dir.join("mused"), b"#!/bin/sh\necho 'legacy uv'\n").unwrap();

        let path_bin = tmp.path().join("path-bin");
        let clean_path = build_uv_free_path(&path_bin);
        let uv_log = tmp.path().join("uv.log");
        install_mock_uv(&path_bin, &uv_log, &install_dir);

        let script_clone = script_path.clone();
        let install_dir_clone = install_dir.clone();
        let out = tokio::task::spawn_blocking(move || {
            Command::new("sh")
                .arg(&script_clone)
                .arg("--yes")
                .env("PATH", &clean_path)
                .env("MUSED_GITHUB_API_URL", &base_url)
                .env("MUSED_INSTALL_DIR", &install_dir_clone)
                .env("MUSED_TARGET", target)
                .env_remove("GITHUB_TOKEN")
                .output()
                .expect("run install.sh")
        })
        .await
        .unwrap();

        assert!(
            out.status.success(),
            "install.sh failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );

        let log_text = fs::read_to_string(&uv_log).unwrap_or_default();
        assert!(
            log_text.contains("tool uninstall mused"),
            "expected uv tool uninstall mused to be invoked, got log:\n{log_text}"
        );

        let installed = install_dir.join("mused");
        assert!(
            installed.is_file(),
            "native mused binary must survive after uv cleanup"
        );
        let mode = fs::metadata(&installed).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o755);
        let run_out = Command::new(&installed).output().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&run_out.stdout).trim(),
            "mused 0.2.0 native"
        );
    }

    // 2. SHA-256 mismatch: uv tool uninstall mused must NOT be called
    {
        let bad_sums = format!("{}  {asset_name}\n", "f".repeat(64));
        let (base_url, _) = spawn_mock_release_server(&asset_name, archive_bytes, bad_sums).await;

        let tmp = TempDir::new().unwrap();
        let install_dir = tmp.path().join("bin");
        fs::create_dir_all(&install_dir).unwrap();
        let existing_shim = install_dir.join("mused");
        fs::write(&existing_shim, b"#!/bin/sh\necho 'existing-install'\n").unwrap();

        let path_bin = tmp.path().join("path-bin");
        let clean_path = build_uv_free_path(&path_bin);
        let uv_log = tmp.path().join("uv.log");
        install_mock_uv(&path_bin, &uv_log, &install_dir);

        let install_dir_clone = install_dir.clone();
        let out = tokio::task::spawn_blocking(move || {
            Command::new("sh")
                .arg(&script_path)
                .arg("--yes")
                .env("PATH", &clean_path)
                .env("MUSED_GITHUB_API_URL", &base_url)
                .env("MUSED_INSTALL_DIR", &install_dir_clone)
                .env("MUSED_TARGET", target)
                .env_remove("GITHUB_TOKEN")
                .output()
                .expect("run install.sh")
        })
        .await
        .unwrap();

        assert!(!out.status.success(), "expected failure on SHA256 mismatch");
        let log_text = fs::read_to_string(&uv_log).unwrap_or_default();
        assert!(
            !log_text.contains("tool uninstall mused"),
            "uv tool uninstall mused must NOT run when SHA256 fails, got log:\n{log_text}"
        );
        assert!(
            existing_shim.is_file(),
            "existing mused install must remain untouched on SHA256 mismatch"
        );
    }
}

#[cfg(unix)]
#[test]
fn install_sh_dry_run_and_disclaimer_yes_flags() {
    let script_path = repo_root().join("install.sh");
    let tmp = TempDir::new().unwrap();
    let install_dir = tmp.path().join("bin");

    // --dry-run with --yes --version v0.2.0
    let dry_yes = Command::new("sh")
        .arg(&script_path)
        .args(["--dry-run", "--yes", "--version", "v0.2.0"])
        .env("MUSED_INSTALL_DIR", &install_dir)
        .env("MUSED_TARGET", "x86_64-unknown-linux-musl")
        .output()
        .unwrap();
    assert!(
        dry_yes.status.success(),
        "dry-run failed: {}",
        String::from_utf8_lossy(&dry_yes.stderr)
    );
    let stdout = String::from_utf8_lossy(&dry_yes.stdout);
    assert!(stdout.contains("Dry run enabled"));
    assert!(stdout.contains("DISCLAIMER"));
    assert!(stdout.contains("v0.2.0"));
    assert!(stdout.contains("Disclaimer pre-accepted"));
    assert!(!install_dir.join("mused").exists());

    // --dry-run with MUSED_ACCEPT_DISCLAIMER=1
    let dry_env = Command::new("sh")
        .arg(&script_path)
        .arg("--dry-run")
        .env("MUSED_ACCEPT_DISCLAIMER", "1")
        .env("MUSED_INSTALL_DIR", &install_dir)
        .env("MUSED_TARGET", "x86_64-unknown-linux-musl")
        .output()
        .unwrap();
    assert!(dry_env.status.success());
    let env_stdout = String::from_utf8_lossy(&dry_env.stdout);
    assert!(env_stdout.contains("Disclaimer pre-accepted"));

    // Declining disclaimer interactively aborts installation
    let mut child = Command::new("sh")
        .arg(&script_path)
        .env("MUSED_INSTALL_DIR", &install_dir)
        .env("MUSED_TARGET", "x86_64-unknown-linux-musl")
        .env_remove("MUSED_ACCEPT_DISCLAIMER")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.as_mut().unwrap().write_all(b"n\n").unwrap();
    let declined = child.wait_with_output().unwrap();
    assert!(!declined.status.success());
    let decl_stderr = String::from_utf8_lossy(&declined.stderr);
    assert!(
        decl_stderr.contains("Installation aborted"),
        "expected abort message, got: {decl_stderr}"
    );
}

#[test]
fn install_ps1_static_assertions_and_optional_pwsh_ast_check() {
    let ps1_path = repo_root().join("install.ps1");
    let content = fs::read_to_string(&ps1_path).expect("read install.ps1");
    let lower = content.to_ascii_lowercase();

    // Zero legacy Python / uv-install / pip / Node dependencies
    for forbidden in [
        "uv tool install",
        "uv pip",
        "pip install",
        "python",
        "pyproject.toml",
        "node.exe",
    ] {
        assert!(
            !lower.contains(forbidden),
            "install.ps1 must not reference legacy dependency {forbidden:?}"
        );
    }

    // Required security, verification, legacy uv cleanup & User PATH prepend primitives
    for required in [
        "Get-FileHash",
        "SHA256SUMS.txt",
        "mused.exe",
        "zip-slip",
        "GetFullPath",
        "GITHUB_TOKEN",
        "Get-GitHubApiHeaders",
        "Get-DownloadHeaders",
        "Remove-LegacyUvMused",
        "tool uninstall mused",
        "\"$Directory;$userPath\"",
        "MUSED_ACCEPT_DISCLAIMER",
        "MUSED_INSTALL_DIR",
        "MUSED_GITHUB_API_URL",
        "MUSED_RELEASES_BASE_URL",
    ] {
        assert!(
            content.contains(required),
            "install.ps1 missing required check/symbol: {required:?}"
        );
    }

    // Verify Get-DownloadHeaders does not attach Authorization header
    let dl_fn_start = content
        .find("function Get-DownloadHeaders")
        .expect("Get-DownloadHeaders present");
    let dl_fn_slice = &content[dl_fn_start..(dl_fn_start + 220).min(content.len())];
    assert!(
        !dl_fn_slice.contains("Authorization"),
        "Get-DownloadHeaders must never include Authorization header"
    );

    // Optional live PowerShell AST parse check when `pwsh` is installed
    if let Some(pwsh_bin) = find_on_path("pwsh") {
        let escaped = ps1_path.display().to_string().replace('\'', "''");
        let cmd = format!(
            "$errors = $null; [System.Management.Automation.Language.Parser]::ParseFile('{escaped}', [ref]$null, [ref]$errors) | Out-Null; if ($errors.Count -gt 0) {{ $errors | ForEach-Object {{ Write-Error $_.Message }}; exit 1 }}"
        );
        let out = Command::new(pwsh_bin)
            .args(["-NoProfile", "-NonInteractive", "-Command", &cmd])
            .output()
            .expect("run pwsh AST check");
        assert!(
            out.status.success(),
            "pwsh AST check failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn migration_wheel_happy_path_preserves_stdout_purity_cleans_uv_and_never_leaks_github_token()
{
    use std::os::unix::fs::PermissionsExt;

    let Some(python3) = find_on_path("python3") else {
        return;
    };

    let target = "x86_64-unknown-linux-musl";
    let asset_name = format!("mused-{}-{target}.tar.gz", env!("CARGO_PKG_VERSION"));
    let mock_bin =
        b"#!/bin/sh\nprintf '{\"jsonrpc\":\"2.0\",\"id\":1,\"args\":\"%s\"}\\n' \"$*\"\n";
    let (archive_bytes, valid_sha) = build_mock_tar_gz(mock_bin);
    let sums_text = format!("{valid_sha}  {asset_name}\n");

    let (base_url, recorded) =
        spawn_mock_release_server(&asset_name, archive_bytes, sums_text).await;

    let tmp = TempDir::new().unwrap();
    let install_dir = tmp.path().join("bin");
    fs::create_dir_all(&install_dir).unwrap();
    fs::write(install_dir.join("mused"), b"#!/bin/sh\necho 'old-shim'\n").unwrap();

    let uv_dir = tmp.path().join("uv-bin");
    let uv_log = tmp.path().join("uv.log");
    install_mock_uv(&uv_dir, &uv_log, &install_dir);

    let orig_path = std::env::var("PATH").unwrap_or_default();
    let test_path = format!("{}:{orig_path}", uv_dir.display());
    let wheel_src = repo_root().join("migration-wheel");
    let releases_base = format!("{base_url}/download");

    let install_dir_clone = install_dir.clone();
    let out = tokio::task::spawn_blocking(move || {
        Command::new(&python3)
            .args([
                "-c",
                "import sys, mused._migrate as m; sys.argv = ['mused', 'acp', '--mode', 'ask']; m.main()",
            ])
            .env("PYTHONPATH", &wheel_src)
            .env("PATH", &test_path)
            .env("MUSED_RELEASES_BASE_URL", &releases_base)
            .env("MUSED_TARGET", target)
            .env("MUSED_INSTALL_DIR", &install_dir_clone)
            .env("GITHUB_TOKEN", "secret-token-should-not-leak")
            .output()
            .expect("run migration wheel")
    })
    .await
    .unwrap();

    assert!(
        out.status.success(),
        "migration wheel failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    // Stdout purity: ONLY the exec'd binary's JSON-RPC line, zero migration logs
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        "{\"jsonrpc\":\"2.0\",\"id\":1,\"args\":\"acp --mode ask\"}\n"
    );

    let installed = install_dir.join("mused");
    assert!(installed.is_file(), "installed binary must exist");
    let mode = fs::metadata(&installed).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o755);

    let uv_log_text = fs::read_to_string(&uv_log).unwrap_or_default();
    assert!(
        uv_log_text.contains("tool uninstall mused"),
        "expected mock uv to record tool uninstall mused, got:\n{uv_log_text}"
    );

    let requests = recorded.lock().unwrap().clone();
    assert!(
        requests.len() >= 2,
        "expected SHA256SUMS + archive requests, got: {requests:?}"
    );
    for (path, auth) in &requests {
        assert!(
            auth.is_none(),
            "migration wheel must NEVER send Authorization header to {path} (got {auth:?})"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn migration_wheel_aborts_on_sha256_mismatch_with_empty_stdout() {
    let Some(python3) = find_on_path("python3") else {
        return;
    };

    let target = "x86_64-unknown-linux-musl";
    let asset_name = format!("mused-{}-{target}.tar.gz", env!("CARGO_PKG_VERSION"));
    let (archive_bytes, _) = build_mock_tar_gz(b"#!/bin/sh\necho 'tampered'\n");
    let bad_sums = format!("{}  {asset_name}\n", "0".repeat(64));

    let (base_url, _) = spawn_mock_release_server(&asset_name, archive_bytes, bad_sums).await;

    let tmp = TempDir::new().unwrap();
    let install_dir = tmp.path().join("bin");
    let wheel_src = repo_root().join("migration-wheel");
    let releases_base = format!("{base_url}/download");

    let install_dir_clone = install_dir.clone();
    let out = tokio::task::spawn_blocking(move || {
        Command::new(&python3)
            .args([
                "-c",
                "import sys, mused._migrate as m; sys.argv = ['mused', '--version']; m.main()",
            ])
            .env("PYTHONPATH", &wheel_src)
            .env("MUSED_RELEASES_BASE_URL", &releases_base)
            .env("MUSED_TARGET", target)
            .env("MUSED_INSTALL_DIR", &install_dir_clone)
            .output()
            .expect("run migration wheel")
    })
    .await
    .unwrap();

    assert!(
        !out.status.success(),
        "migration wheel must fail on SHA256 mismatch"
    );
    assert!(
        out.stdout.is_empty(),
        "stdout must remain empty on failure, got: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("SHA256 mismatch"),
        "expected SHA256 mismatch on stderr, got: {stderr}"
    );
    assert!(
        !install_dir.join("mused").exists(),
        "binary must not be installed when SHA256 fails"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn migration_wheel_rejects_tar_traversal_and_zip_slip() {
    let Some(python3) = find_on_path("python3") else {
        return;
    };

    let tmp = TempDir::new().unwrap();
    let wheel_src = repo_root().join("migration-wheel");

    // Part A: Malicious tar.gz containing `../escape` with a VALID matching SHA256SUMS.txt
    let bad_tar_path = tmp.path().join("bad.tar.gz");
    let make_tar = Command::new(&python3)
        .args([
            "-c",
            r#"
import io, sys, tarfile
with tarfile.open(sys.argv[1], "w:gz") as tf:
    data = b"pwned"
    info = tarfile.TarInfo(name="../escape")
    info.size = len(data)
    tf.addfile(info, io.BytesIO(data))
"#,
            bad_tar_path.to_str().unwrap(),
        ])
        .output()
        .expect("build malicious tar.gz");
    assert!(make_tar.status.success());

    let bad_tar_bytes = fs::read(&bad_tar_path).unwrap();
    let valid_sha = sha256_hex(&bad_tar_bytes);
    let target = "x86_64-unknown-linux-musl";
    let asset_name = format!("mused-{}-{target}.tar.gz", env!("CARGO_PKG_VERSION"));
    let sums_text = format!("{valid_sha}  {asset_name}\n");

    let (base_url, _) = spawn_mock_release_server(&asset_name, bad_tar_bytes, sums_text).await;

    let install_dir = tmp.path().join("install-root").join("bin");
    let releases_base = format!("{base_url}/download");

    let py_clone = python3.clone();
    let wheel_clone = wheel_src.clone();
    let install_dir_clone = install_dir.clone();
    let tar_out = tokio::task::spawn_blocking(move || {
        Command::new(&py_clone)
            .args([
                "-c",
                "import sys, mused._migrate as m; sys.argv = ['mused', '--version']; m.main()",
            ])
            .env("PYTHONPATH", &wheel_clone)
            .env("MUSED_RELEASES_BASE_URL", &releases_base)
            .env("MUSED_TARGET", target)
            .env("MUSED_INSTALL_DIR", &install_dir_clone)
            .output()
            .expect("run migration wheel with traversal tar")
    })
    .await
    .unwrap();

    assert!(
        !tar_out.status.success(),
        "migration wheel must reject tar traversal entry"
    );
    assert!(tar_out.stdout.is_empty());
    let tar_stderr = String::from_utf8_lossy(&tar_out.stderr);
    assert!(
        tar_stderr.contains("unsafe path entry"),
        "expected unsafe path entry error on stderr, got: {tar_stderr}"
    );
    assert!(!install_dir.join("mused").exists());
    assert!(!tmp.path().join("escape").exists());
    assert!(!tmp.path().join("install-root").join("escape").exists());

    // Part B: Zip-slip archive containing `../escape.exe` rejected by _extract_binary_from_zip
    let bad_zip_path = tmp.path().join("bad.zip");
    let extract_dir = tmp.path().join("zip-extract").join("inner");
    fs::create_dir_all(&extract_dir).unwrap();

    let zip_out = Command::new(&python3)
        .args([
            "-c",
            r#"
import sys, zipfile
from pathlib import Path
import mused._migrate as m

zip_path = Path(sys.argv[1])
extract_dir = Path(sys.argv[2])
with zipfile.ZipFile(zip_path, "w") as zf:
    zf.writestr("../escape.exe", b"pwned")
m._extract_binary_from_zip(zip_path, extract_dir, "mused.exe")
"#,
            bad_zip_path.to_str().unwrap(),
            extract_dir.to_str().unwrap(),
        ])
        .env("PYTHONPATH", &wheel_src)
        .output()
        .expect("run zip-slip test");

    assert!(
        !zip_out.status.success(),
        "zip-slip archive must be rejected"
    );
    assert!(zip_out.stdout.is_empty());
    let zip_stderr = String::from_utf8_lossy(&zip_out.stderr);
    assert!(
        zip_stderr.contains("unsafe path entry") || zip_stderr.contains("zip-slip"),
        "expected zip-slip/unsafe path rejection on stderr, got: {zip_stderr}"
    );
    assert!(!tmp.path().join("zip-extract").join("escape.exe").exists());
    assert!(!tmp.path().join("escape.exe").exists());
}
