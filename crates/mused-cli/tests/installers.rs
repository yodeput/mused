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
    let mut hasher = Sha256::new();
    hasher.update(&archive_bytes);
    let sha256_hex = hex::encode(hasher.finalize());
    (archive_bytes, sha256_hex)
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

    let payload = json!({
        "tag_name": "v0.2.0",
        "assets": [
            {
                "name": state.asset_name,
                "browser_download_url": format!("{}/download/v0.2.0/{}", state.base_url, state.asset_name)
            },
            {
                "name": "SHA256SUMS.txt",
                "browser_download_url": format!("{}/download/v0.2.0/SHA256SUMS.txt", state.base_url)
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
    state
        .recorded_auth
        .lock()
        .unwrap()
        .push(("/download/v0.2.0/SHA256SUMS.txt".to_string(), auth));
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
    state
        .recorded_auth
        .lock()
        .unwrap()
        .push((format!("/download/v0.2.0/{}", state.asset_name), auth));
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

    let archive_route = format!("/download/v0.2.0/{asset_name}");
    let app = Router::new()
        .route(
            "/repos/yodeput/mused/releases/latest",
            get(handle_release_latest),
        )
        .route("/download/v0.2.0/SHA256SUMS.txt", get(handle_sums))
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

    // Zero Python/uv dependencies in the native installer
    for forbidden in ["uv tool", "pip install", "pyproject.toml", "python3"] {
        assert!(
            !content.contains(forbidden),
            "install.sh must not reference legacy dependency {forbidden:?}"
        );
    }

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
    let asset_name = format!("mused-0.2.0-{target}.tar.gz");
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
    let asset_name = format!("mused-0.2.0-{target}.tar.gz");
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

    // Zero legacy Python / uv / pip / Node dependencies
    for forbidden in [
        "uv tool",
        "pip install",
        "python",
        "pyproject.toml",
        "node.exe",
    ] {
        assert!(
            !content.to_ascii_lowercase().contains(forbidden),
            "install.ps1 must not reference legacy dependency {forbidden:?}"
        );
    }

    // Required security & verification primitives
    for required in [
        "Get-FileHash",
        "SHA256SUMS.txt",
        "mused.exe",
        "zip-slip",
        "GetFullPath",
        "GITHUB_TOKEN",
        "Get-GitHubApiHeaders",
        "Get-DownloadHeaders",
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
