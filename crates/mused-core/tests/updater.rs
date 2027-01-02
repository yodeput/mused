use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use flate2::write::GzEncoder;
use flate2::Compression;
use mused_core::updater::{
    detect_install_kind, expected_asset_name, extract_binary_from_archive, run_update,
    verify_sha256, InstallKind, UpdateOptions,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use tar::Builder as TarBuilder;
use tempfile::TempDir;
use tokio::net::TcpListener;
use zip::write::SimpleFileOptions;
use zip::ZipWriter;

#[test]
fn verify_sha256_accepts_matching_hash_and_deletes_file_on_mismatch_or_unlisted() {
    let tmp = TempDir::new().unwrap();
    let payload = b"hello release archive";
    let digest = hex::encode(Sha256::digest(payload));
    let asset = "mused-0.2.0-x86_64-unknown-linux-musl.tar.gz";

    // Matching hash succeeds
    let good = tmp.path().join("good.tar.gz");
    fs::write(&good, payload).unwrap();
    let sums = format!("{digest}  {asset}\n");
    assert_eq!(verify_sha256(&good, &sums, asset).unwrap(), digest);
    assert!(good.exists());

    // Mismatch deletes temp file
    let bad = tmp.path().join("bad.tar.gz");
    fs::write(&bad, b"tampered").unwrap();
    assert!(verify_sha256(&bad, &sums, asset).is_err());
    assert!(!bad.exists(), "tampered file must be deleted immediately");

    // Unlisted asset deletes temp file
    let unlisted = tmp.path().join("unlisted.tar.gz");
    fs::write(&unlisted, payload).unwrap();
    assert!(verify_sha256(&unlisted, &sums, "other-asset.tar.gz").is_err());
    assert!(
        !unlisted.exists(),
        "unlisted file must be deleted immediately"
    );
}

#[test]
fn extract_binary_rejects_zip_slip_and_tar_traversal() {
    let tmp = TempDir::new().unwrap();
    let dest = tmp.path().join("out");

    // 1. Zip-slip archive
    let zip_path = tmp.path().join("evil.zip");
    {
        let f = File::create(&zip_path).unwrap();
        let mut zw = ZipWriter::new(f);
        zw.start_file("../mused.exe", SimpleFileOptions::default())
            .unwrap();
        zw.write_all(b"evil").unwrap();
        zw.finish().unwrap();
    }
    assert!(extract_binary_from_archive(&zip_path, &dest, "mused.exe").is_err());

    // 2. Tar traversal archive (constructed with raw header bytes to bypass tar builder checks)
    let tar_path = tmp.path().join("evil.tar.gz");
    {
        let f = File::create(&tar_path).unwrap();
        let enc = GzEncoder::new(f, Compression::default());
        let mut tb = TarBuilder::new(enc);
        let mut header = tar::Header::new_gnu();
        header.set_size(4);
        header.set_mode(0o755);
        // Set symlink entry type, which must be rejected
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_cksum();
        tb.append_link(&mut header, "mused", "/etc/passwd").unwrap();
        tb.finish().unwrap();
    }
    assert!(extract_binary_from_archive(&tar_path, &dest, "mused").is_err());
}

#[tokio::test]
async fn run_update_downloads_verifies_and_atomically_replaces_binary_with_progress_callback() {
    let tmp = TempDir::new().unwrap();
    let triple = "x86_64-unknown-linux-musl";
    let asset_name = expected_asset_name("9.9.9", triple);
    let new_binary_bytes = b"#!/bin/sh\necho new-mused-9.9.9\n".to_vec();

    // Build valid .tar.gz archive in memory
    let mut archive_buf = Vec::new();
    {
        let enc = GzEncoder::new(&mut archive_buf, Compression::default());
        let mut tb = TarBuilder::new(enc);
        let mut header = tar::Header::new_gnu();
        header.set_size(new_binary_bytes.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        tb.append_data(&mut header, "mused", new_binary_bytes.as_slice())
            .unwrap();
        tb.finish().unwrap();
    }
    let archive_digest = hex::encode(Sha256::digest(&archive_buf));
    let sums_body = format!("{archive_digest}  {asset_name}\n");

    let api_saw_auth = Arc::new(AtomicBool::new(false));
    let asset_saw_auth = Arc::new(AtomicBool::new(false));
    let api_auth_clone = Arc::clone(&api_saw_auth);
    let asset_auth_clone = Arc::clone(&asset_saw_auth);
    // Scoped compression: API JSON + SHA256SUMS negotiate gzip/brotli;
    // the archive asset itself must never offer either.
    let encodings = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    let enc_api = Arc::clone(&encodings);
    let enc_asset = Arc::clone(&encodings);
    let enc_sums = Arc::clone(&encodings);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let base_api = base.clone();
    let asset_name_route = asset_name.clone();
    let archive_bytes_route = archive_buf.clone();
    let sums_route = sums_body.clone();

    let app = Router::new()
        .route(
            "/releases/latest",
            get(move |headers: HeaderMap| {
                let auth_flag = Arc::clone(&api_auth_clone);
                let base_url = base_api.clone();
                let aname = asset_name_route.clone();
                async move {
                    if headers.get("authorization").is_some() {
                        auth_flag.store(true, Ordering::SeqCst);
                    }
                    enc_api.lock().unwrap().push((
                        "api".into(),
                        headers
                            .get("accept-encoding")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .into(),
                    ));
                    let body = json!({
                        "tag_name": "v9.9.9",
                        "html_url": "https://github.com/yodeput/mused/releases/tag/v9.9.9",
                        "assets": [
                            { "name": aname, "browser_download_url": format!("{base_url}/dl/{aname}") },
                            { "name": "SHA256SUMS.txt", "browser_download_url": format!("{base_url}/dl/SHA256SUMS.txt") }
                        ]
                    });
                    (StatusCode::OK, body.to_string()).into_response()
                }
            }),
        )
        .route(
            &format!("/dl/{asset_name}"),
            get(move |headers: HeaderMap| {
                let auth_flag = Arc::clone(&asset_auth_clone);
                let data = archive_bytes_route.clone();
                async move {
                    if headers.get("authorization").is_some() {
                        auth_flag.store(true, Ordering::SeqCst);
                    }
                    enc_asset.lock().unwrap().push((
                        "asset".into(),
                        headers
                            .get("accept-encoding")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .into(),
                    ));
                    (StatusCode::OK, data).into_response()
                }
            }),
        )
        .route(
            "/dl/SHA256SUMS.txt",
            get(move |headers: HeaderMap| {
                let s = sums_route.clone();
                let enc_sums = Arc::clone(&enc_sums);
                async move {
                    enc_sums.lock().unwrap().push((
                        "sums".into(),
                        headers
                            .get("accept-encoding")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .into(),
                    ));
                    (StatusCode::OK, s).into_response()
                }
            }),
        );

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let installed_exe = tmp.path().join("bin").join("mused");
    fs::create_dir_all(installed_exe.parent().unwrap()).unwrap();
    fs::write(&installed_exe, b"old-binary").unwrap();

    let progress_calls = Arc::new(AtomicUsize::new(0));
    let progress_clone = Arc::clone(&progress_calls);

    let res = run_update(
        UpdateOptions {
            github_token: Some("ghp_test_token".into()),
            api_base_override: Some(base),
            current_exe_override: Some(installed_exe.clone()),
            target_triple_override: Some(triple.into()),
            ..Default::default()
        },
        Some(Arc::new(move |_dl, _total| {
            progress_clone.fetch_add(1, Ordering::SeqCst);
        })),
    )
    .await
    .unwrap();

    assert!(res.updated);
    assert_eq!(res.latest_version, "9.9.9");
    assert_eq!(fs::read(&installed_exe).unwrap(), new_binary_bytes);
    assert!(progress_calls.load(Ordering::SeqCst) > 0);
    assert!(
        api_saw_auth.load(Ordering::SeqCst),
        "GITHUB_TOKEN should be sent to API"
    );
    assert!(
        !asset_saw_auth.load(Ordering::SeqCst),
        "GITHUB_TOKEN must NEVER be sent to asset downloads"
    );
    let encodings = encodings.lock().unwrap().clone();
    for (kind, enc) in &encodings {
        if kind == "asset" {
            assert!(
                !enc.contains("gzip") && !enc.contains("br"),
                "asset download must not offer compression: {enc}"
            );
        } else {
            assert!(
                enc.contains("gzip") && enc.contains("br"),
                "{kind} should offer gzip+brotli: {enc}"
            );
        }
    }
    assert_eq!(encodings.len(), 3, "api+sums+asset: {encodings:?}");
}

#[tokio::test]
async fn run_update_aborts_on_cargo_dev_build_without_force() {
    let tmp = TempDir::new().unwrap();
    let triple = "x86_64-unknown-linux-musl";
    let asset_name = expected_asset_name("9.9.9", triple);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let base_api = base.clone();

    let app = Router::new().route(
        "/releases/latest",
        get(move || {
            let base_url = base_api.clone();
            let aname = asset_name.clone();
            async move {
                let body = json!({
                    "tag_name": "v9.9.9",
                    "assets": [
                        { "name": aname, "browser_download_url": format!("{base_url}/dl/{aname}") },
                        { "name": "SHA256SUMS.txt", "browser_download_url": format!("{base_url}/dl/SHA256SUMS.txt") }
                    ]
                });
                (StatusCode::OK, body.to_string()).into_response()
            }
        }),
    );

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let dev_exe = tmp.path().join("target").join("debug").join("mused");
    fs::create_dir_all(dev_exe.parent().unwrap()).unwrap();
    fs::write(&dev_exe, b"dev-build").unwrap();

    let err = run_update(
        UpdateOptions {
            api_base_override: Some(base),
            current_exe_override: Some(dev_exe.clone()),
            target_triple_override: Some(triple.into()),
            force: false,
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("cargo dev build"));
    assert_eq!(fs::read(&dev_exe).unwrap(), b"dev-build");
}

#[test]
fn detect_install_kind_distinguishes_target_debug_release_from_installed_bin() {
    assert_eq!(
        detect_install_kind(Path::new("/work/repo/target/debug/mused")),
        InstallKind::CargoDevBuild
    );
    assert_eq!(
        detect_install_kind(Path::new("/work/repo/target/release/mused")),
        InstallKind::CargoDevBuild
    );
    assert_eq!(
        detect_install_kind(Path::new("/usr/local/bin/mused")),
        InstallKind::StandaloneBinary
    );
}

#[test]
fn expected_asset_name_maps_linux_gnu_triples_to_static_musl_assets() {
    assert_eq!(
        mused_core::updater::expected_asset_name("0.2.0", "x86_64-unknown-linux-gnu"),
        "mused-0.2.0-x86_64-unknown-linux-musl.tar.gz"
    );
    assert_eq!(
        mused_core::updater::expected_asset_name("v0.2.0", "aarch64-unknown-linux-gnu"),
        "mused-0.2.0-aarch64-unknown-linux-musl.tar.gz"
    );
    assert_eq!(
        mused_core::updater::expected_asset_name("0.2.0", "x86_64-unknown-linux-musl"),
        "mused-0.2.0-x86_64-unknown-linux-musl.tar.gz"
    );
    assert_eq!(
        mused_core::updater::expected_asset_name("0.2.0", "aarch64-apple-darwin"),
        "mused-0.2.0-aarch64-apple-darwin.tar.gz"
    );
    assert_eq!(
        mused_core::updater::expected_asset_name("0.2.0", "x86_64-pc-windows-msvc"),
        "mused-0.2.0-x86_64-pc-windows-msvc.zip"
    );
}

#[tokio::test]
async fn run_update_overlap_preserves_sums_error_precedence_and_streamed_mismatch() {
    let tmp = TempDir::new().unwrap();
    let triple = "x86_64-unknown-linux-musl";
    let asset_name = expected_asset_name("9.9.9", triple);

    async fn fake_release(
        asset_name: String,
        sums_status: StatusCode,
        sums_body: String,
        asset_status: StatusCode,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        let base_api = base.clone();
        let route_asset = asset_name.clone();
        let app = Router::new()
            .route(
                "/releases/latest",
                get(move || {
                    let base_url = base_api.clone();
                    let aname = route_asset.clone();
                    async move {
                        json!({
                            "tag_name": "v9.9.9",
                            "assets": [
                                { "name": aname, "browser_download_url": format!("{base_url}/dl/{aname}") },
                                { "name": "SHA256SUMS.txt", "browser_download_url": format!("{base_url}/dl/SHA256SUMS.txt") }
                            ]
                        })
                        .to_string()
                    }
                }),
            )
            .route(
                &format!("/dl/{asset_name}"),
                get(move || async move {
                    (asset_status, b"not-a-real-archive".to_vec()).into_response()
                }),
            )
            .route(
                "/dl/SHA256SUMS.txt",
                get(move || {
                    let body = sums_body.clone();
                    async move { (sums_status, body).into_response() }
                }),
            );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        base
    }

    let exe = tmp.path().join("bin").join("mused");
    fs::create_dir_all(exe.parent().unwrap()).unwrap();
    fs::write(&exe, b"old-binary").unwrap();
    let opts = |base: String| UpdateOptions {
        api_base_override: Some(base),
        current_exe_override: Some(exe.clone()),
        target_triple_override: Some(triple.into()),
        ..Default::default()
    };

    // Sums and asset both fail: the sums error wins, as it did when the
    // sums fetch ran first sequentially.
    let base = fake_release(
        asset_name.clone(),
        StatusCode::INTERNAL_SERVER_ERROR,
        String::new(),
        StatusCode::NOT_FOUND,
    )
    .await;
    let err = run_update(opts(base), None).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("SHA256SUMS.txt fetch returned HTTP 500"),
        "sums error must win, got: {err}"
    );
    assert_eq!(fs::read(&exe).unwrap(), b"old-binary");

    // Streamed digest mismatch: same error as file re-read verification,
    // installed binary untouched.
    let wrong_digest = hex::encode(Sha256::digest(b"something else"));
    let base = fake_release(
        asset_name.clone(),
        StatusCode::OK,
        format!("{wrong_digest}  {asset_name}\n"),
        StatusCode::OK,
    )
    .await;
    let err = run_update(opts(base), None).await.unwrap_err();
    assert!(
        err.to_string().contains("SHA256 mismatch"),
        "streamed mismatch error, got: {err}"
    );
    assert_eq!(fs::read(&exe).unwrap(), b"old-binary");
}
