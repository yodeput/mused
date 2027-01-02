//! Explicit-only GitHub Releases binary self-updater with constant-time SHA-256 verification.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use flate2::read::GzDecoder;
use futures_util::StreamExt;
use regex::Regex;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use semver::Version;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use subtle::ConstantTimeEq;
use tar::Archive;
use tempfile::TempDir;

use crate::error::MusedError;
use crate::hash::{sha256_file, Sha256Stream};
use crate::{TARGET_TRIPLE, VERSION};

pub const GITHUB_REPO: &str = "yodeput/mused";
pub const GITHUB_API_BASE: &str = "https://api.github.com/repos/yodeput/mused";
pub const GITHUB_REPO_URL: &str = "https://github.com/yodeput/mused";

pub type ProgressCallback = Arc<dyn Fn(u64, Option<u64>) + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InstallKind {
    StandaloneBinary,
    CargoDevBuild,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpdateOptions {
    pub check_only: bool,
    pub canary: bool,
    pub target_version: Option<String>,
    pub force: bool,
    pub github_token: Option<String>,
    /// Override GitHub API base URL (used in tests).
    pub api_base_override: Option<String>,
    /// Override executable path to replace (used in tests).
    pub current_exe_override: Option<PathBuf>,
    /// Override target triple (used in tests).
    pub target_triple_override: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateCheckResult {
    pub current_version: String,
    pub latest_version: String,
    pub update_available: bool,
    pub tag_name: String,
    pub asset_name: String,
    pub asset_url: String,
    pub sums_url: String,
    pub install_kind: InstallKind,
    pub release_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateApplyResult {
    pub current_version: String,
    pub latest_version: String,
    pub tag_name: String,
    pub updated: bool,
    pub status: String,
    pub install_kind: InstallKind,
    pub executable: PathBuf,
    pub message: String,
}

fn sha256_line_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\s*([0-9a-fA-F]{64})\s+\*?(.+?)\s*$").unwrap())
}

/// Detect whether `exe` is a standalone installed binary or a `cargo` dev build (`target/debug` or `target/release`).
pub fn detect_install_kind(exe: &Path) -> InstallKind {
    let normalized = exe
        .display()
        .to_string()
        .replace('\\', "/")
        .to_ascii_lowercase();
    if normalized.contains("/target/debug/") || normalized.contains("/target/release/") {
        return InstallKind::CargoDevBuild;
    }
    InstallKind::StandaloneBinary
}

/// Normalize a Rust host target triple to the published release asset triple.
///
/// Linux releases are distributed as static `musl` binaries (`*-unknown-linux-musl`),
/// so locally built `*-unknown-linux-gnu*` binaries resolve to their matching `musl` asset.
pub fn normalize_release_target_triple(target_triple: &str) -> String {
    let trimmed = target_triple.trim();
    if let Some((arch, _)) = trimmed.split_once("-unknown-linux-gnu") {
        if !arch.is_empty() {
            return format!("{arch}-unknown-linux-musl");
        }
    }
    trimmed.to_string()
}

/// Expected release archive filename for `(version, target_triple)`.
pub fn expected_asset_name(version: &str, target_triple: &str) -> String {
    let clean_ver = version.trim().trim_start_matches(['v', 'V']);
    let release_triple = normalize_release_target_triple(target_triple);
    let ext = if release_triple.contains("windows") {
        "zip"
    } else {
        "tar.gz"
    };
    format!("mused-{clean_ver}-{release_triple}.{ext}")
}

fn binary_name_for_triple(target_triple: &str) -> &'static str {
    if target_triple.contains("windows") {
        "mused.exe"
    } else {
        "mused"
    }
}

fn normalize_version(raw: &str) -> String {
    raw.trim().trim_start_matches(['v', 'V']).to_string()
}

fn is_newer_version(latest: &str, current: &str) -> bool {
    let l = normalize_version(latest);
    let c = normalize_version(current);
    match (Version::parse(&l), Version::parse(&c)) {
        (Ok(lv), Ok(cv)) => lv > cv,
        _ => l != c,
    }
}

fn validate_asset_filename(name: &str) -> Result<String, MusedError> {
    let cleaned = name.trim();
    if cleaned.is_empty()
        || cleaned.contains('/')
        || cleaned.contains('\\')
        || cleaned == "."
        || cleaned == ".."
        || Path::new(cleaned).file_name().and_then(|n| n.to_str()) != Some(cleaned)
    {
        return Err(MusedError::Validation(format!(
            "Refusing unsafe release asset filename: {name:?}"
        )));
    }
    Ok(cleaned.to_string())
}

fn parse_sha256_sums(sums_text: &str, asset_name: &str) -> Option<String> {
    let mut exact = None;
    let mut basename_matches = Vec::new();
    for line in sums_text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let Some(caps) = sha256_line_re().captures(line) else {
            continue;
        };
        let digest = caps[1].to_ascii_lowercase();
        let entry = caps[2].trim();
        if entry == asset_name {
            exact = Some(digest);
            break;
        }
        let norm = entry.replace('\\', "/");
        if norm.rsplit('/').next() == Some(asset_name) {
            basename_matches.push(digest);
        }
    }
    if exact.is_some() {
        return exact;
    }
    if basename_matches.len() == 1 {
        return basename_matches.into_iter().next();
    }
    None
}

/// Verify `file_path`'s SHA-256 digest against `sums_text` using constant-time comparison.
/// Immediately deletes `file_path` if the entry is missing or the digest does not match.
pub fn verify_sha256(
    file_path: &Path,
    sums_text: &str,
    asset_name: &str,
) -> Result<String, MusedError> {
    let Some(expected) = parse_sha256_sums(sums_text, asset_name) else {
        let _ = fs::remove_file(file_path);
        return Err(MusedError::Validation(format!(
            "Checksum entry for {asset_name:?} not found in SHA256SUMS.txt; deleted unverified file."
        )));
    };

    if !file_path.is_file() {
        return Err(MusedError::Validation(format!(
            "Downloaded file not found for SHA256 verification: {}",
            file_path.display()
        )));
    }

    let (actual, _) = sha256_file(file_path)?;
    compare_sha256(file_path, &actual, &expected, asset_name)
}

/// Constant-time digest comparison shared by [`verify_sha256`] and the
/// streamed-download path. Deletes `file_path` on mismatch.
fn compare_sha256(
    file_path: &Path,
    actual: &str,
    expected: &str,
    asset_name: &str,
) -> Result<String, MusedError> {
    let eq = actual.as_bytes().ct_eq(expected.as_bytes());
    if !bool::from(eq) {
        let _ = fs::remove_file(file_path);
        return Err(MusedError::Validation(format!(
            "SHA256 mismatch for {asset_name}: expected {expected}, got {actual}. Deleted tampered file."
        )));
    }
    Ok(actual.to_string())
}

/// Verify a digest computed while the archive streamed to disk, with
/// the same missing-entry / mismatch errors (and deletion) as
/// [`verify_sha256`], without re-reading the archive from disk.
fn verify_streamed_sha256(
    file_path: &Path,
    actual: &str,
    sums_text: &str,
    asset_name: &str,
) -> Result<String, MusedError> {
    let Some(expected) = parse_sha256_sums(sums_text, asset_name) else {
        let _ = fs::remove_file(file_path);
        return Err(MusedError::Validation(format!(
            "Checksum entry for {asset_name:?} not found in SHA256SUMS.txt; deleted unverified file."
        )));
    };
    compare_sha256(file_path, actual, &expected, asset_name)
}

fn validate_archive_entry_path(path: &Path) -> Result<(), MusedError> {
    if path.is_absolute() {
        return Err(MusedError::Validation(format!(
            "Refusing absolute path in release archive: {}",
            path.display()
        )));
    }
    for comp in path.components() {
        match comp {
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(MusedError::Validation(format!(
                    "Refusing path traversal in release archive: {}",
                    path.display()
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Extract `binary_name` (`mused` or `mused.exe`) from a `.tar.gz` or `.zip` archive into `dest_dir`,
/// rejecting zip-slip, tar traversal, absolute paths, and symlinks.
pub fn extract_binary_from_archive(
    archive_path: &Path,
    dest_dir: &Path,
    binary_name: &str,
) -> Result<PathBuf, MusedError> {
    let fname = archive_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    fs::create_dir_all(dest_dir)?;

    if fname.ends_with(".zip") {
        let file = File::open(archive_path)?;
        let mut archive = zip::ZipArchive::new(file)
            .map_err(|e| MusedError::Validation(format!("invalid zip archive: {e}")))?;

        let mut extracted: Option<PathBuf> = None;
        for i in 0..archive.len() {
            let mut entry = archive
                .by_index(i)
                .map_err(|e| MusedError::Validation(format!("zip entry error: {e}")))?;
            let raw_name = entry.name().to_string();
            let entry_path = Path::new(&raw_name);
            validate_archive_entry_path(entry_path)?;
            if entry.is_symlink() {
                return Err(MusedError::Validation(format!(
                    "Refusing symlink in release zip archive: {raw_name:?}"
                )));
            }
            if entry.is_dir() {
                continue;
            }
            if entry_path.file_name().and_then(|n| n.to_str()) == Some(binary_name) {
                let out_path = dest_dir.join(binary_name);
                let mut out_file = File::create(&out_path)?;
                std::io::copy(&mut entry, &mut out_file)?;
                out_file.sync_all()?;
                extracted = Some(out_path);
            }
        }
        return extracted.ok_or_else(|| {
            MusedError::Validation(format!(
                "Binary {binary_name:?} not found in zip archive {}",
                archive_path.display()
            ))
        });
    }

    // Default: .tar.gz
    let file = File::open(archive_path)?;
    let gz = GzDecoder::new(file);
    let mut archive = Archive::new(gz);
    let mut extracted: Option<PathBuf> = None;

    for entry_res in archive
        .entries()
        .map_err(|e| MusedError::Validation(format!("invalid tar.gz archive: {e}")))?
    {
        let mut entry =
            entry_res.map_err(|e| MusedError::Validation(format!("tar entry error: {e}")))?;
        let entry_type = entry.header().entry_type();
        let entry_path = entry
            .path()
            .map_err(|e| MusedError::Validation(format!("invalid tar entry path: {e}")))?
            .into_owned();
        validate_archive_entry_path(&entry_path)?;
        if entry_type.is_symlink() || entry_type.is_hard_link() {
            return Err(MusedError::Validation(format!(
                "Refusing symlink/hardlink in release tar archive: {}",
                entry_path.display()
            )));
        }
        if !entry_type.is_file() {
            continue;
        }
        if entry_path.file_name().and_then(|n| n.to_str()) == Some(binary_name) {
            let out_path = dest_dir.join(binary_name);
            let mut out_file = File::create(&out_path)?;
            std::io::copy(&mut entry, &mut out_file)?;
            out_file.sync_all()?;
            extracted = Some(out_path);
        }
    }

    extracted.ok_or_else(|| {
        MusedError::Validation(format!(
            "Binary {binary_name:?} not found in tar.gz archive {}",
            archive_path.display()
        ))
    })
}

fn github_api_headers(token: Option<&str>) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        HeaderName::from_static("accept"),
        HeaderValue::from_static("application/vnd.github+json"),
    );
    if let Ok(ua) = HeaderValue::from_str(&format!("mused/{VERSION}")) {
        h.insert(HeaderName::from_static("user-agent"), ua);
    }
    h.insert(
        HeaderName::from_static("x-github-api-version"),
        HeaderValue::from_static("2022-11-28"),
    );
    if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(val) = HeaderValue::from_str(&format!("Bearer {tok}")) {
            h.insert(HeaderName::from_static("authorization"), val);
        }
    }
    h
}

/// Headers for asset downloads — NEVER include `Authorization` / `GITHUB_TOKEN`!
fn asset_download_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    if let Ok(ua) = HeaderValue::from_str(&format!("mused/{VERSION}")) {
        h.insert(HeaderName::from_static("user-agent"), ua);
    }
    h
}

/// Client for GitHub API JSON + SHA256SUMS text: gzip/brotli on.
fn build_updater_http() -> Result<reqwest::Client, MusedError> {
    reqwest::Client::builder()
        .gzip(true)
        .brotli(true)
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| MusedError::Config(format!("failed to build updater HTTP client: {e}")))
}

/// Client for the release asset itself: compression OFF, always. The
/// asset is already a compressed archive; negotiating gzip/brotli
/// would only add a decompression pass, and keeping the wire bytes
/// identical to the archive bytes keeps content-length/progress and
/// the SHA-256 verification exactly as they were.
fn build_updater_download_http() -> Result<reqwest::Client, MusedError> {
    reqwest::Client::builder()
        .gzip(false)
        .brotli(false)
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| MusedError::Config(format!("failed to build updater HTTP client: {e}")))
}

/// Query GitHub Releases for the latest (or requested) `mused` release matching the current target triple.
pub async fn check_for_update(opts: &UpdateOptions) -> Result<UpdateCheckResult, MusedError> {
    let http = build_updater_http()?;
    let api_base = opts
        .api_base_override
        .as_deref()
        .unwrap_or(GITHUB_API_BASE)
        .trim_end_matches('/');
    let target_triple = opts
        .target_triple_override
        .as_deref()
        .unwrap_or(TARGET_TRIPLE);

    let exe = match &opts.current_exe_override {
        Some(p) => p.clone(),
        None => std::env::current_exe().unwrap_or_else(|_| PathBuf::from("mused")),
    };
    let install_kind = detect_install_kind(&exe);

    let token = opts
        .github_token
        .clone()
        .or_else(|| std::env::var("GITHUB_TOKEN").ok());
    let headers = github_api_headers(token.as_deref());

    let url = if let Some(ref tag) = opts.target_version {
        let cleaned = tag.trim();
        if cleaned.is_empty() {
            return Err(MusedError::Validation(
                "target_version must be non-empty".into(),
            ));
        }
        let encoded = url::form_urlencoded::byte_serialize(cleaned.as_bytes()).collect::<String>();
        format!("{api_base}/releases/tags/{encoded}")
    } else if opts.canary {
        format!("{api_base}/releases/tags/canary")
    } else {
        format!("{api_base}/releases/latest")
    };

    let resp =
        http.get(&url).headers(headers).send().await.map_err(|e| {
            MusedError::gateway_text(-1, format!("GitHub release check failed: {e}"))
        })?;

    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        return Err(MusedError::gateway_text(
            status as i32,
            format!("GitHub API returned HTTP {status} for {url}"),
        ));
    }

    let payload: Value = resp
        .json()
        .await
        .map_err(|e| MusedError::gateway_text(-1, format!("Invalid JSON from GitHub: {e}")))?;

    let tag_name = payload
        .get("tag_name")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MusedError::gateway_text(-1, "GitHub release missing tag_name"))?
        .to_string();

    let latest_version = normalize_version(&tag_name);
    let release_url = payload
        .get("html_url")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| format!("{GITHUB_REPO_URL}/releases/tag/{tag_name}"));

    let expected_name = expected_asset_name(&latest_version, target_triple);
    let assets = payload
        .get("assets")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    let mut asset_name = None;
    let mut asset_url = None;
    let mut sums_url = None;

    for asset in assets {
        let name = asset
            .get("name")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        let dl = asset
            .get("browser_download_url")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .unwrap_or("");
        if name.is_empty() || dl.is_empty() {
            continue;
        }
        if name == "SHA256SUMS.txt" {
            sums_url = Some(dl.to_string());
        } else if name == expected_name {
            asset_name = Some(validate_asset_filename(name)?);
            asset_url = Some(dl.to_string());
        }
    }

    let asset_name = asset_name.ok_or_else(|| {
        MusedError::Validation(format!(
            "Release {tag_name} does not contain expected asset {expected_name:?}"
        ))
    })?;
    let asset_url = asset_url.unwrap();
    let sums_url = sums_url.ok_or_else(|| {
        MusedError::Validation(format!(
            "Release {tag_name} is missing SHA256SUMS.txt; refusing unverified update."
        ))
    })?;

    let update_available = if opts.target_version.is_some() || opts.canary {
        normalize_version(&latest_version) != normalize_version(VERSION)
    } else {
        is_newer_version(&latest_version, VERSION)
    };

    Ok(UpdateCheckResult {
        current_version: VERSION.to_string(),
        latest_version,
        update_available,
        tag_name,
        asset_name,
        asset_url,
        sums_url,
        install_kind,
        release_url,
    })
}

async fn download_to_file(
    http: &reqwest::Client,
    url: &str,
    dest: &Path,
    on_progress: Option<&ProgressCallback>,
) -> Result<(u64, String), MusedError> {
    // Hash each chunk as it streams in, so verification never needs a
    // second full read of the archive from disk.
    let resp = http
        .get(url)
        .headers(asset_download_headers())
        .send()
        .await
        .map_err(|e| MusedError::gateway_text(-1, format!("Asset download failed: {e}")))?;

    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        return Err(MusedError::gateway_text(
            status as i32,
            format!("Asset download returned HTTP {status} for {url}"),
        ));
    }

    let total = resp.content_length();
    if let Some(cb) = on_progress {
        cb(0, total);
    }

    let mut file = BufWriter::with_capacity(256 * 1024, File::create(dest)?);
    let mut hasher = Sha256Stream::new();
    let mut downloaded = 0u64;
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res
            .map_err(|e| MusedError::gateway_text(-1, format!("Download stream error: {e}")))?;
        hasher.update(&chunk);
        file.write_all(&chunk)?;
        downloaded += chunk.len() as u64;
        if let Some(cb) = on_progress {
            cb(downloaded, total);
        }
    }
    file.flush()?;
    file.get_ref().sync_all()?;
    if let Some(cb) = on_progress {
        let final_total = total.unwrap_or(downloaded).max(downloaded);
        cb(final_total, Some(final_total));
    }
    Ok((downloaded, hasher.finalize_hex()))
}

/// Atomically replace `target_exe` with `new_bin`.
/// - POSIX: copy into same-directory temp file, `chmod 0755`, `sync_all`, atomic `rename`.
/// - Windows: remove stale `<exe>.old`, rename running `<exe>` -> `<exe>.old`, move new binary into place.
fn replace_executable(target_exe: &Path, new_bin: &Path) -> Result<(), MusedError> {
    let parent = target_exe.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut tmp = tempfile::Builder::new()
            .prefix(".mused-update-")
            .tempfile_in(parent)?;
        let mut src = File::open(new_bin)?;
        std::io::copy(&mut src, tmp.as_file_mut())?;
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o755))?;
        tmp.as_file_mut().sync_all()?;
        tmp.persist(target_exe)
            .map_err(|e| MusedError::Io(e.error))?;
        Ok(())
    }

    #[cfg(windows)]
    {
        let old_path = PathBuf::from(format!("{}.old", target_exe.display()));
        if old_path.exists() {
            let _ = fs::remove_file(&old_path);
        }
        let staged = parent.join(format!(".mused-new-{}.exe", std::process::id()));
        fs::copy(new_bin, &staged)?;
        if target_exe.exists() {
            fs::rename(target_exe, &old_path)?;
        }
        if let Err(e) = fs::rename(&staged, target_exe) {
            if old_path.exists() && !target_exe.exists() {
                let _ = fs::rename(&old_path, target_exe);
            }
            let _ = fs::remove_file(&staged);
            return Err(MusedError::Io(e));
        }
        Ok(())
    }
}

/// Check for and (unless `check_only`) download, SHA-256 verify, extract, and atomically replace `mused`.
pub async fn run_update(
    opts: UpdateOptions,
    on_progress: Option<ProgressCallback>,
) -> Result<UpdateApplyResult, MusedError> {
    let exe = match &opts.current_exe_override {
        Some(p) => p.clone(),
        None => std::env::current_exe()?,
    };
    let target_triple = opts
        .target_triple_override
        .as_deref()
        .unwrap_or(TARGET_TRIPLE)
        .to_string();

    let check = check_for_update(&opts).await?;

    if opts.check_only {
        let msg = if check.update_available {
            format!(
                "Update available: {} -> {} ({})",
                check.current_version, check.latest_version, check.release_url
            )
        } else {
            format!("mused {} is up to date.", check.current_version)
        };
        return Ok(UpdateApplyResult {
            current_version: check.current_version,
            latest_version: check.latest_version,
            tag_name: check.tag_name,
            updated: false,
            status: "checked".to_string(),
            install_kind: check.install_kind,
            executable: exe,
            message: msg,
        });
    }

    if !opts.force && !check.update_available {
        return Ok(UpdateApplyResult {
            current_version: check.current_version.clone(),
            latest_version: check.latest_version,
            tag_name: check.tag_name,
            updated: false,
            status: "up_to_date".to_string(),
            install_kind: check.install_kind,
            executable: exe,
            message: format!("mused {} is already up to date.", check.current_version),
        });
    }

    if check.install_kind == InstallKind::CargoDevBuild && !opts.force {
        return Err(MusedError::Config(format!(
            "Refusing to overwrite cargo dev build at {}. Run 'git pull && cargo build --release' or pass --force.",
            exe.display()
        )));
    }

    let http = build_updater_http()?;
    let tmp_dir = TempDir::new()?;
    let safe_name = validate_asset_filename(&check.asset_name)?;
    let archive_path = tmp_dir.path().join(&safe_name);
    let download_http = build_updater_download_http()?;

    // Overlap the SHA256SUMS.txt fetch (no GITHUB_TOKEN!) with the
    // asset download: they are independent, and the archive is hashed
    // while it streams. Error precedence matches the historical
    // sequential flow: a sums failure wins over a download failure.
    let fetch_sums = async {
        let sums_resp = http
            .get(&check.sums_url)
            .headers(asset_download_headers())
            .send()
            .await
            .map_err(|e| {
                MusedError::gateway_text(-1, format!("Failed to fetch SHA256SUMS.txt: {e}"))
            })?;
        let sums_status = sums_resp.status().as_u16();
        if !(200..300).contains(&sums_status) {
            return Err(MusedError::gateway_text(
                sums_status as i32,
                format!("SHA256SUMS.txt fetch returned HTTP {sums_status}"),
            ));
        }
        Ok::<String, MusedError>(sums_resp.text().await.unwrap_or_default())
    };
    let (sums_text, download) = tokio::join!(
        fetch_sums,
        download_to_file(
            &download_http,
            &check.asset_url,
            &archive_path,
            on_progress.as_ref(),
        )
    );
    let sums_text = sums_text?;
    let (_downloaded, archive_digest) = download?;

    // Strict constant-time SHA-256 verification of the streamed digest
    // (deletes archive on mismatch/unlisted, same errors as before)
    verify_streamed_sha256(&archive_path, &archive_digest, &sums_text, &safe_name)?;

    let extract_dir = tmp_dir.path().join("extract");
    let bin_name = binary_name_for_triple(&target_triple);
    let new_bin = extract_binary_from_archive(&archive_path, &extract_dir, bin_name)?;

    replace_executable(&exe, &new_bin)?;

    Ok(UpdateApplyResult {
        current_version: check.current_version.clone(),
        latest_version: check.latest_version.clone(),
        tag_name: check.tag_name,
        updated: true,
        status: "updated".to_string(),
        install_kind: check.install_kind,
        executable: exe,
        message: format!(
            "Updated mused from {} to {}.",
            check.current_version, check.latest_version
        ),
    })
}
