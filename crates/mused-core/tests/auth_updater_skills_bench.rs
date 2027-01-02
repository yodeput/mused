//! Ignored bench harness for auth verify / CDP discovery+poll /
//! updater overlap+stream-hash / skills cache+scan+listing wins,
//! driven by `scripts/10wh/auth-updater-skills.py`.
//!
//! Uses only public API present at base 0d933c1
//! (`auth::login_manual_with_base`, `discover_running_cdp`,
//! `login_via_cdp`, `updater::run_update`, skills catalog/discovery)
//! so the same file builds the "before" binary in a base checkout and
//! the "after" binary here. Fake loopback servers and temp fixtures
//! only: no live account, browser, GitHub, or real skills/config.
//!
//! Scenario via `MUSED_AUTH_UPDATER_SKILLS_BENCH_SCENARIO` (see script).
//! Prints one `BENCH_JSON {...}` line: ms, ms/op, a checksum of the
//! normalized result (ports/paths excluded), and an error count.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::Router;
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::{SinkExt, StreamExt};
use mused_core::auth::login_manual_with_base;
use mused_core::updater::{expected_asset_name, run_update, UpdateOptions};
use mused_core::{
    build_skills_catalog_prompt_arc, clear_local_skills_cache, discover_local_skills,
    discover_running_cdp, login_via_cdp, CdpLoginOptions, EnvMap,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tar::Builder as TarBuilder;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

struct Outcome {
    ops: usize,
    ms: f64,
    checksum: u64,
    errors: usize,
}

async fn serve(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    base
}

fn temp_env(tmp: &TempDir) -> EnvMap {
    let mut env = EnvMap::new();
    env.insert("HOME".into(), tmp.path().display().to_string());
    env.insert("USERPROFILE".into(), tmp.path().display().to_string());
    env.insert(
        "LOCALAPPDATA".into(),
        tmp.path()
            .join("AppData")
            .join("Local")
            .display()
            .to_string(),
    );
    env.insert("XDG_CONFIG_HOME".into(), tmp.path().display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        tmp.path().join("config").display().to_string(),
    );
    env
}

// --- auth verify: auth/check + session, each delayed -----------------------

async fn auth_verify(delay_ms: u64, ops: usize) -> Outcome {
    let delay = Duration::from_millis(delay_ms);
    let app = Router::new()
        .route(
            "/api/auth/check",
            post(move || async move {
                tokio::time::sleep(delay).await;
                json!({ "access_token": "bench-token" }).to_string()
            }),
        )
        .route(
            "/api/session",
            get(move || async move {
                tokio::time::sleep(delay).await;
                json!({ "vm_id": "vm-bench", "status": "ready" }).to_string()
            }),
        );
    let base = serve(app).await;
    let tmp = TempDir::new().unwrap();
    let env = temp_env(&tmp);
    let mut errors = 0usize;
    let mut checksum: u64 = 0;
    let started = Instant::now();
    for _ in 0..ops {
        match login_manual_with_base(
            "Cookie: hatch_sess=bench; theme=dark",
            true,
            Some(&env),
            &base,
        )
        .await
        {
            Ok(res) => {
                if !res.ok || !res.verified || res.vm_id.as_deref() != Some("vm-bench") {
                    errors += 1;
                }
                checksum = checksum.wrapping_add(fnv1a(
                    format!("{}:{}:{:?}", res.method, res.cookie_count, res.vm_id).as_bytes(),
                ));
            }
            Err(_) => errors += 1,
        }
    }
    Outcome {
        ops,
        ms: started.elapsed().as_secs_f64() * 1000.0,
        checksum,
        errors,
    }
}

// --- CDP discovery: delayed misses ahead of one valid candidate -----------

fn cdp_candidate_dirs(tmp: &Path) -> Vec<PathBuf> {
    #[cfg(target_os = "macos")]
    {
        let base = tmp.join("Library").join("Application Support");
        vec![
            base.join("Google").join("Chrome"),
            base.join("Google").join("Chrome Beta"),
            base.join("Google").join("Chrome Canary"),
            base.join("BraveSoftware").join("Brave-Browser"),
        ]
    }
    #[cfg(target_os = "windows")]
    {
        let base = tmp.join("AppData").join("Local");
        vec![
            base.join("Google").join("Chrome").join("User Data"),
            base.join("BraveSoftware")
                .join("Brave-Browser")
                .join("User Data"),
            base.join("Microsoft").join("Edge").join("User Data"),
            base.join("Chromium").join("User Data"),
        ]
    }
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    {
        vec![
            tmp.join("google-chrome"),
            tmp.join("chromium"),
            tmp.join("BraveSoftware").join("Brave-Browser"),
            tmp.join("microsoft-edge"),
        ]
    }
}

async fn cdp_discovery(miss_delay_ms: u64, ops: usize) -> Outcome {
    let tmp = TempDir::new().unwrap();
    let env = temp_env(&tmp);
    let dirs = cdp_candidate_dirs(tmp.path());
    for (idx, dir) in dirs.iter().enumerate() {
        let valid = idx + 1 == dirs.len();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let app = Router::new().route(
            "/json/version",
            get(move || async move {
                if valid {
                    (
                        StatusCode::OK,
                        json!({
                            "webSocketDebuggerUrl":
                                format!("ws://127.0.0.1:{port}/devtools/browser/bench")
                        })
                        .to_string(),
                    )
                        .into_response()
                } else {
                    tokio::time::sleep(Duration::from_millis(miss_delay_ms)).await;
                    (StatusCode::NOT_FOUND, "nope").into_response()
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        fs::create_dir_all(dir).unwrap();
        // Misses carry no ws path: with one, the fallback in
        // `discover_running_cdp` would accept the first open port
        // after its HTTP miss and never reach the valid candidate.
        let contents = if valid {
            format!("{port}\n/devtools/browser/bench\n")
        } else {
            format!("{port}\n")
        };
        fs::write(dir.join("DevToolsActivePort"), contents).unwrap();
    }
    let mut errors = 0usize;
    let mut checksum: u64 = 0;
    let started = Instant::now();
    for _ in 0..ops {
        match discover_running_cdp(Some(&env)).await {
            Some(url) if url.ends_with("/devtools/browser/bench") => {
                checksum = checksum.wrapping_add(fnv1a(b"ws://127.0.0.1/devtools/browser/bench"));
            }
            _ => errors += 1,
        }
    }
    Outcome {
        ops,
        ms: started.elapsed().as_secs_f64() * 1000.0,
        checksum,
        errors,
    }
}

// --- CDP poll: session cookie appears after a delay ------------------------

async fn cdp_poll(appear_ms: u64) -> Outcome {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let polls = Arc::new(AtomicUsize::new(0));
    let polls_srv = Arc::clone(&polls);
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let born = Instant::now();
        while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
            let req: Value = serde_json::from_str(&txt).unwrap();
            let id = req["id"].as_u64().unwrap();
            let method = req["method"].as_str().unwrap();
            let resp = match method {
                "Target.createTarget" => json!({ "id": id, "result": { "targetId": "tab-bench" } }),
                "Storage.getCookies" | "Network.getAllCookies" => {
                    polls_srv.fetch_add(1, Ordering::SeqCst);
                    if born.elapsed() >= Duration::from_millis(appear_ms) {
                        json!({ "id": id, "result": { "cookies": [
                            { "name": "hatch_sess", "value": "bench", "domain": ".muse.ai", "path": "/", "httpOnly": true, "secure": true }
                        ] } })
                    } else {
                        json!({ "id": id, "result": { "cookies": [] } })
                    }
                }
                _ => json!({ "id": id, "result": {} }),
            };
            if ws
                .send(WsMessage::Text(resp.to_string().into()))
                .await
                .is_err()
            {
                break;
            }
        }
    });
    let tmp = TempDir::new().unwrap();
    let env = temp_env(&tmp);
    let started = Instant::now();
    let res = login_via_cdp(CdpLoginOptions {
        cdp_url: Some(format!("ws://127.0.0.1:{port}/devtools/browser/mock")),
        verify: false,
        timeout: Duration::from_secs(15),
        env: Some(env),
        ..Default::default()
    })
    .await;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let (checksum, errors) = match res {
        Ok(r) if r.ok && r.method == "cdp_attach" && r.cookie_count == 1 => {
            (fnv1a(b"cdp_attach:1:tab-bench"), 0)
        }
        _ => (0, 1),
    };
    let _ = polls.load(Ordering::SeqCst);
    Outcome {
        ops: 1,
        ms,
        checksum,
        errors,
    }
}

// --- updater: delayed sums + delayed asset, streamed archive --------------

fn bench_binary_bytes(len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    while out.len() < len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.extend_from_slice(&state.to_le_bytes());
    }
    out.truncate(len);
    out
}

async fn updater(delay_ms: u64, binary_len: usize, ops: usize) -> Outcome {
    let triple = "x86_64-unknown-linux-musl";
    let asset_name = expected_asset_name("9.9.9", triple);
    let binary = bench_binary_bytes(binary_len);
    let mut archive_buf = Vec::new();
    {
        let enc = GzEncoder::new(&mut archive_buf, Compression::fast());
        let mut tb = TarBuilder::new(enc);
        let mut header = tar::Header::new_gnu();
        header.set_size(binary.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        tb.append_data(&mut header, "mused", binary.as_slice())
            .unwrap();
        tb.finish().unwrap();
    }
    let sums_body = format!(
        "{}  {asset_name}\n",
        hex::encode(Sha256::digest(&archive_buf))
    );
    let archive = Arc::new(archive_buf);
    let delay = Duration::from_millis(delay_ms);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let base_api = base.clone();
    let asset_route = asset_name.clone();
    let archive_route = Arc::clone(&archive);
    let app = Router::new()
        .route(
            "/releases/latest",
            get(move || {
                let base_url = base_api.clone();
                let aname = asset_route.clone();
                async move {
                    json!({
                        "tag_name": "v9.9.9",
                        "html_url": "https://example.invalid/releases/v9.9.9",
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
            get(move || {
                let data = (*archive_route).clone();
                async move {
                    tokio::time::sleep(delay).await;
                    (StatusCode::OK, data).into_response()
                }
            }),
        )
        .route(
            "/dl/SHA256SUMS.txt",
            get(move || {
                let sums = sums_body.clone();
                async move {
                    tokio::time::sleep(delay).await;
                    (StatusCode::OK, sums).into_response()
                }
            }),
        );
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = TempDir::new().unwrap();
    let expected_hash = fnv1a(&binary);
    let mut errors = 0usize;
    let mut checksum: u64 = 0;
    let started = Instant::now();
    for i in 0..ops {
        let exe = tmp.path().join(format!("bin-{i}")).join("mused");
        fs::create_dir_all(exe.parent().unwrap()).unwrap();
        fs::write(&exe, b"old-mused").unwrap();
        let opts = UpdateOptions {
            api_base_override: Some(base.clone()),
            current_exe_override: Some(exe.clone()),
            target_triple_override: Some(triple.to_string()),
            ..Default::default()
        };
        match run_update(opts, None).await {
            Ok(res) => {
                let installed = fs::read(&exe).unwrap_or_default();
                if !res.updated || res.status != "updated" || fnv1a(&installed) != expected_hash {
                    errors += 1;
                }
                checksum = checksum.wrapping_add(fnv1a(
                    format!("{}:{}:{}", res.status, res.latest_version, installed.len()).as_bytes(),
                ));
            }
            Err(_) => errors += 1,
        }
    }
    Outcome {
        ops,
        ms: started.elapsed().as_secs_f64() * 1000.0,
        checksum,
        errors,
    }
}

// --- skills: cached hit / miss rescan / fresh listing ----------------------

fn write_skill(root: &Path, name: &str, scope: &str) {
    let dir = root.join(name);
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("SKILL.md"),
        format!(
            "---\nname: {name}\ndescription: {scope} skill {name} for catalog benchmarking with a realistic one-line summary.\n---\n# {name}\n\nBody.\n"
        ),
    )
    .unwrap();
}

fn skills_fixture(skills: usize) -> (TempDir, PathBuf, EnvMap) {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let project = tmp.path().join("project");
    fs::create_dir_all(project.join(".git")).unwrap();
    let workspace_root = project.join(".agents").join("skills");
    let user_root = home.join(".agents").join("skills");
    fs::create_dir_all(&workspace_root).unwrap();
    fs::create_dir_all(&user_root).unwrap();
    for i in 0..skills {
        let name = format!("skill-{i:04}");
        if i % 2 == 0 {
            write_skill(&workspace_root, &name, "Workspace");
        } else {
            write_skill(&user_root, &name, "User");
        }
    }
    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        home.join(".config").join("mused").display().to_string(),
    );
    env.insert("MUSED_AUTO_SKILLS_MAX".into(), "60".into());
    (tmp, project, env)
}

fn skills_catalog(skills: usize, ops: usize, cold: bool) -> Outcome {
    let (_tmp, project, env) = skills_fixture(skills);
    clear_local_skills_cache();
    let warm = build_skills_catalog_prompt_arc(Some(&project), Some(&env), true);
    let expected = fnv1a(warm.as_bytes());
    let mut errors = usize::from(warm.is_empty());
    let mut checksum: u64 = 0;
    let started = Instant::now();
    for _ in 0..ops {
        if cold {
            clear_local_skills_cache();
        }
        let catalog = build_skills_catalog_prompt_arc(Some(&project), Some(&env), true);
        let hash = fnv1a(catalog.as_bytes());
        if hash != expected {
            errors += 1;
        }
        checksum = checksum.wrapping_add(hash);
    }
    Outcome {
        ops,
        ms: started.elapsed().as_secs_f64() * 1000.0,
        checksum,
        errors,
    }
}

fn skills_listing(skills: usize, ops: usize) -> Outcome {
    let (_tmp, project, env) = skills_fixture(skills);
    let mut errors = 0usize;
    let mut checksum: u64 = 0;
    let started = Instant::now();
    for _ in 0..ops {
        let found = discover_local_skills(Some(&project), Some(&env));
        if found.len() != skills || found.iter().any(|s| s.description.is_none()) {
            errors += 1;
        }
        let mut hash: u64 = 0;
        for skill in &found {
            hash = hash.wrapping_add(fnv1a(skill.name.as_bytes()));
            hash = hash.wrapping_add(fnv1a(skill.description.as_deref().unwrap_or("").as_bytes()));
            hash = hash.wrapping_add(fnv1a(skill.scope.as_bytes()));
        }
        checksum = checksum.wrapping_add(hash);
    }
    Outcome {
        ops,
        ms: started.elapsed().as_secs_f64() * 1000.0,
        checksum,
        errors,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "bench harness driven by scripts/10wh/auth-updater-skills.py"]
async fn auth_updater_skills_bench() {
    let scenario = std::env::var("MUSED_AUTH_UPDATER_SKILLS_BENCH_SCENARIO")
        .unwrap_or_else(|_| "auth_verify_typical".to_string());
    let out = match scenario.as_str() {
        "auth_verify_typical" => auth_verify(100, 5).await,
        "auth_verify_extreme" => auth_verify(300, 3).await,
        "cdp_discovery_typical" => cdp_discovery(120, 3).await,
        "cdp_discovery_extreme" => cdp_discovery(340, 2).await,
        "cdp_poll_typical" => cdp_poll(700).await,
        "cdp_poll_extreme" => cdp_poll(2200).await,
        "updater_typical" => updater(150, 1024 * 1024, 3).await,
        "updater_extreme" => updater(400, 8 * 1024 * 1024, 2).await,
        "skills_hit_typical" => skills_catalog(100, 200, false),
        "skills_hit_extreme" => skills_catalog(1000, 100, false),
        "skills_miss_typical" => skills_catalog(100, 50, true),
        "skills_miss_extreme" => skills_catalog(1000, 20, true),
        "skills_listing_typical" => skills_listing(100, 50),
        "skills_listing_extreme" => skills_listing(1000, 20),
        other => panic!("unknown scenario {other}"),
    };
    println!(
        "BENCH_JSON {}",
        serde_json::json!({
            "scenario": scenario,
            "ops": out.ops,
            "ms": out.ms,
            "ms_per_op": out.ms / out.ops as f64,
            "checksum": format!("{:016x}", out.checksum),
            "errors": out.errors,
        })
    );
    assert_eq!(out.errors, 0);
}
