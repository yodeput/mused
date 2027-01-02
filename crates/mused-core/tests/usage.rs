use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::Router;
use chrono::{TimeZone, Utc};
use mused_core::config::{load_config, resolve_paths, save_config};
use mused_core::gateway::build_no_redirect_http_client;
use mused_core::usage::{
    discover_subscription_action_id, fetch_usage, format_reset_countdown,
    parse_rsc_subscription_response, DEFAULT_SUBSCRIPTION_ACTION_ID,
};
use mused_core::{EnvMap, MusedError};
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;

#[test]
fn parse_rsc_subscription_response_and_format_reset_countdown() {
    let now = Utc.with_ymd_and_hms(2026, 12, 22, 12, 0, 0).unwrap();
    assert_eq!(
        format_reset_countdown(Some((now.timestamp() + 30) as f64), now).as_deref(),
        Some("<1m")
    );
    assert_eq!(
        format_reset_countdown(Some((now.timestamp() + 45 * 60) as f64), now).as_deref(),
        Some("45m")
    );
    assert_eq!(
        format_reset_countdown(Some((now.timestamp() + 3 * 3600 + 12 * 60) as f64), now).as_deref(),
        Some("3h 12m")
    );
    assert_eq!(
        format_reset_countdown(Some((now.timestamp() + 2 * 86400 + 4 * 3600) as f64), now)
            .as_deref(),
        Some("2d 4h")
    );

    let rsc = format!(
        "0:[\"$\",\"div\",null,{{}}]\n1:{{\"success\":true,\"subscription\":{{\"subscriptionType\":\"PRO\",\"tier\":{{\"name\":\"Muse Pro\"}},\"usage\":{{\"state\":\"active\",\"percentUsed\":42,\"resetsAt\":{}}}}}}}\n",
        now.timestamp() + 3600
    );
    let parsed = parse_rsc_subscription_response(&rsc).unwrap();
    assert_eq!(parsed.plan_name.as_deref(), Some("Muse Pro"));
    assert_eq!(parsed.usage.percent_used, Some(json!(42)));
}

#[tokio::test]
async fn fetch_usage_self_heals_stale_action_id_and_persists_to_config_preserving_existing_keys() {
    let fresh_id = "new_action_id_1234567890abcdef";
    let fresh_id_post = fresh_id.to_string();
    let fresh_id_js = fresh_id.to_string();

    let app = Router::new()
        .route(
            "/",
            post(move |headers: HeaderMap| {
                let fresh = fresh_id_post.clone();
                async move {
                    let act = headers
                        .get("next-action")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if act == fresh {
                        (
                            StatusCode::OK,
                            r#"1:{"success":true,"subscription":{"subscriptionType":"PRO","tier":{"name":"Pro"},"usage":{"percentUsed":17}}}"#,
                        )
                            .into_response()
                    } else {
                        (StatusCode::CONFLICT, "Server Action unavailable.").into_response()
                    }
                }
            })
            .get(|| async {
                (
                    StatusCode::OK,
                    r#"<html><script src="/_next/static/chunks/settings-usage.js"></script></html>"#,
                )
                    .into_response()
            }),
        )
        .route(
            "/_next/static/chunks/settings-usage.js",
            get(move || {
                let fresh = fresh_id_js.clone();
                async move {
                    (
                        StatusCode::OK,
                        format!(r#"const x = createServerReference("{fresh}", callServer, void 0, "fetchSubscriptionAction");"#),
                    )
                        .into_response()
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());
    let paths = resolve_paths(Some(&env));
    fs::create_dir_all(&paths.account_dir).unwrap();
    fs::write(
        &paths.auth_file,
        r#"{"version":1,"cookies":[{"name":"hatch_sess","value":"ok"}]}"#,
    )
    .unwrap();

    let mut cfg = load_config(Some(&env)).unwrap();
    cfg.insert("existing_key".into(), json!("keep-me"));
    cfg.insert(
        "usage_action_id".into(),
        json!(DEFAULT_SUBSCRIPTION_ACTION_ID),
    );
    save_config(&cfg, Some(&env)).unwrap();

    let info = fetch_usage(Some(&env), Some(&base)).await.unwrap();
    assert_eq!(info.plan_name.as_deref(), Some("Pro"));
    assert_eq!(info.usage.percent_used, Some(json!(17)));

    let reloaded = load_config(Some(&env)).unwrap();
    assert_eq!(
        reloaded.get("usage_action_id").and_then(|v| v.as_str()),
        Some(fresh_id)
    );
    assert_eq!(
        reloaded.get("existing_key").and_then(|v| v.as_str()),
        Some("keep-me")
    );
}

#[tokio::test]
async fn fetch_usage_raises_auth_error_on_3xx_redirect_without_following() {
    let app = Router::new().route(
        "/",
        post(|| async {
            (StatusCode::FOUND, [("location", "https://muse.ai/login")]).into_response()
        }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());
    let paths = resolve_paths(Some(&env));
    fs::create_dir_all(&paths.account_dir).unwrap();
    fs::write(
        &paths.auth_file,
        r#"{"version":1,"cookies":[{"name":"hatch_sess","value":"exp"}]}"#,
    )
    .unwrap();

    let err = fetch_usage(Some(&env), Some(&base)).await.unwrap_err();
    assert!(
        matches!(err, MusedError::Auth(_)),
        "expected Auth error, got {err:?}"
    );
}

#[tokio::test]
async fn discover_action_id_does_not_false_positive_auth_error_on_http_200_oauth_chunk_url() {
    let app = Router::new()
        .route(
            "/",
            get(|| async {
                (
                    StatusCode::OK,
                    r#"<html><script src="/_next/static/chunks/oauth-auth-bundle.js"></script></html>"#,
                )
                    .into_response()
            }),
        )
        .route(
            "/_next/static/chunks/oauth-auth-bundle.js",
            get(|| async {
                (
                    StatusCode::OK,
                    r#"createServerReference("discovered_oauth_chunk_id_99", s, void 0, "fetchSubscriptionAction")"#,
                )
                    .into_response()
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let http = build_no_redirect_http_client().unwrap();
    let discovered = discover_subscription_action_id(&http, &base, "hatch_sess=ok")
        .await
        .unwrap();
    assert_eq!(discovered, "discovered_oauth_chunk_id_99");
}

#[tokio::test]
async fn fetch_usage_skips_discovery_on_503_transient_error() {
    let get_hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = Arc::clone(&get_hits);

    let app = Router::new().route(
        "/",
        post(|| async { (StatusCode::SERVICE_UNAVAILABLE, "overloaded").into_response() }).get(
            move || {
                let hits = Arc::clone(&hits_clone);
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    StatusCode::OK.into_response()
                }
            },
        ),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());
    let paths = resolve_paths(Some(&env));
    fs::create_dir_all(&paths.account_dir).unwrap();
    fs::write(
        &paths.auth_file,
        r#"{"version":1,"cookies":[{"name":"hatch_sess","value":"ok"}]}"#,
    )
    .unwrap();

    let err = fetch_usage(Some(&env), Some(&base)).await.unwrap_err();
    assert!(matches!(err, MusedError::Gateway { status: 503, .. }));
    assert_eq!(
        get_hits.load(Ordering::SeqCst),
        0,
        "must not trigger action discovery on 503 transient error"
    );
}

#[test]
fn extract_disk_info_parses_vm_health_storage_and_home_subvolume_quota() {
    let health = json!({
        "storage_status": "OK",
        "resources": {
            "home_hatch_usage": {
                "path": "/home/hatch",
                "used_bytes": 5_998_448_640u64,
                "total_bytes": 161_042_399_232u64,
                "available_bytes": 154_015_313_920u64,
                "usage_percent": 3.724763583134742,
                "subvolume": {
                    "id": 256,
                    "quota": { "max_exclusive_bytes": 107_374_182_400u64 },
                    "usage": { "exclusive_bytes": 5_001_617_408u64 }
                }
            },
            "storage": {
                "verdict": "OK",
                "subvolumes": [
                    {
                        "path": "/data",
                        "usage": { "exclusive_bytes": 971_812_864u64 }
                    }
                ]
            }
        }
    });

    let disk = mused_core::extract_disk_info(&health).expect("disk info");
    assert_eq!(disk.used_bytes, 5_998_448_640);
    assert_eq!(disk.total_bytes, 161_042_399_232);
    assert_eq!(disk.available_bytes, 154_015_313_920);
    assert_eq!(disk.home_used_bytes, Some(5_001_617_408));
    assert_eq!(disk.home_quota_bytes, Some(107_374_182_400));
    assert_eq!(disk.data_used_bytes, Some(971_812_864));
    assert_eq!(disk.status.as_deref(), Some("OK"));

    let summary = disk.format_summary();
    assert!(summary.contains("5.6 GB / 150.0 GB"), "summary: {summary}");
    assert!(summary.contains("3.7% used"), "summary: {summary}");
    assert!(
        summary.contains("home 4.7 GB / 100.0 GB quota"),
        "summary: {summary}"
    );

    assert!(mused_core::extract_disk_info(&json!({})).is_none());
}

#[test]
fn build_activity_snapshot_extracts_turns_subagents_threads_jobs_and_disk() {
    let now = Utc.with_ymd_and_hms(2026, 12, 23, 9, 0, 0).unwrap();
    let health = json!({
        "all_healthy": "HEALTHY",
        "active_turn_count": 2,
        "root_turn_active": true,
        "active_memory_flush_count": 1,
        "deployment_blocking_browser_task_count": 1,
        "runtime_work": {
            "active_count": 2,
            "active_user_facing": 2,
            "active_internal": 1,
            "active_children": {
                "subagent": 3,
                "tool_call": 2,
                "tracked_subprocess": 1,
                "eager_compaction": 0
            },
            "by_phase": { "tool_execution": 2 },
            "by_subphase": { "generate_image": 1 }
        },
        "background_budget": {
            "classes": {
                "cron_runs": { "in_flight": 1, "limit": 20 },
                "hook_polls": { "in_flight": 0, "limit": 8 },
                "maintenance_runs": { "in_flight": 0, "limit": 7 }
            }
        },
        "resources": {
            "home_hatch_usage": {
                "used_bytes": 5_998_448_640u64,
                "total_bytes": 161_042_399_232u64,
                "available_bytes": 154_015_313_920u64,
                "usage_percent": 3.7
            }
        }
    });
    let sessions = json!({
        "sessions": [
            { "session_id": "s-live", "title": "Gambar T-Rex masa kini", "status": "running" },
            { "session_id": "s-done", "title": "Selesai kemarin", "status": "completed" },
            { "session_id": "s-arch", "title": "Arsip lama", "status": "completed", "archived": true }
        ]
    });
    let subagents = json!({
        "subagents": [
            { "id": "sub-1", "name": "Image render", "status": "running", "stage": "generate_image" }
        ]
    });
    let tasks = json!({
        "schedules": [
            {
                "id": "heartbeat",
                "title": null,
                "schedule_key": "interval@30m",
                "enabled": true,
                "next_run_at_utc": now.timestamp() + 1800
            }
        ]
    });

    let snap = mused_core::build_activity_snapshot(
        Some("vm-123".into()),
        &health,
        Some(&sessions),
        Some(&subagents),
        Some(&tasks),
        5,
        now,
    );

    assert_eq!(snap.vm_status, "HEALTHY");
    assert!(snap.summary.is_busy());
    let short = snap.summary.format_short_summary();
    assert!(short.contains("2 turns"), "short: {short}");
    assert!(short.contains("3 subagents"), "short: {short}");
    assert!(short.contains("2 tool calls"), "short: {short}");
    assert!(short.contains("1 browser task"), "short: {short}");
    assert!(short.contains("cron 1/20"), "short: {short}");
    assert!(short.contains("phase: tool_execution"), "short: {short}");

    assert_eq!(snap.active_threads.len(), 1);
    assert_eq!(snap.active_threads[0].title, "Gambar T-Rex masa kini");
    assert_eq!(snap.recent_threads.len(), 1);
    assert_eq!(snap.recent_threads[0].session_id, "s-done");
    assert_eq!(snap.subagents.len(), 1);
    assert_eq!(snap.subagents[0].detail.as_deref(), Some("generate_image"));
    assert_eq!(snap.scheduled_jobs.len(), 1);
    assert_eq!(snap.scheduled_jobs[0].next_run_in.as_deref(), Some("30m"));
    assert!(snap.disk.is_some());
}

// ---- streaming discovery: early exit, sibling abort, cap, gzip ----

fn action_snippet(id: &str) -> String {
    format!("createServerReference(\"{id}\", callServer, void 0, \"fetchSubscriptionAction\");")
}

fn throttled_body(
    body: Vec<u8>,
    slice: usize,
    delay: std::time::Duration,
    written: Arc<AtomicUsize>,
) -> axum::body::Body {
    let state = (0usize, Arc::new(body), written);
    axum::body::Body::from_stream(futures_util::stream::unfold(
        state,
        move |(offset, body, written)| async move {
            if offset >= body.len() {
                return None;
            }
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let end = (offset + slice).min(body.len());
            written.fetch_add(end - offset, Ordering::SeqCst);
            Some((
                Ok::<Vec<u8>, std::io::Error>(body[offset..end].to_vec()),
                (end, body, written),
            ))
        },
    ))
}

async fn discovery_server(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    base
}

fn html_with_chunks(names: &[&str]) -> String {
    names
        .iter()
        .map(|n| format!("<script src=\"/_next/static/chunks/{n}\"></script>"))
        .collect()
}

#[tokio::test]
async fn discovery_early_exit_aborts_siblings() {
    let id = "early_action_id_0123456789abcdef";
    let mut main = action_snippet(id).into_bytes();
    main.resize(2 * 1024 * 1024, b'x');
    let main_written = Arc::new(AtomicUsize::new(0));
    let sibling_written = Arc::new(AtomicUsize::new(0));
    let mut names = vec!["subscription-main.js"];
    let sibling_names: Vec<String> = (1..=7).map(|i| format!("chunk-{i}.js")).collect();
    names.extend(sibling_names.iter().map(String::as_str));
    let html = html_with_chunks(&names);

    let mw = Arc::clone(&main_written);
    let mut app = Router::new()
        .route(
            "/",
            get(move || {
                let html = html.clone();
                async move { (StatusCode::OK, html) }
            }),
        )
        .route(
            "/_next/static/chunks/subscription-main.js",
            get(move || {
                let body = main.clone();
                let written = Arc::clone(&mw);
                async move {
                    throttled_body(
                        body,
                        16 * 1024,
                        std::time::Duration::from_millis(2),
                        written,
                    )
                }
            }),
        );
    for name in &sibling_names {
        let sw = Arc::clone(&sibling_written);
        app = app.route(
            &format!("/_next/static/chunks/{name}"),
            get(move || {
                let written = Arc::clone(&sw);
                async move {
                    throttled_body(
                        vec![b'y'; 2 * 1024 * 1024],
                        16 * 1024,
                        std::time::Duration::from_millis(2),
                        written,
                    )
                }
            }),
        );
    }
    let base = discovery_server(app).await;
    let http = build_no_redirect_http_client().unwrap();
    let found = discover_subscription_action_id(&http, &base, "session=1")
        .await
        .unwrap();
    assert_eq!(found, id);
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    assert!(
        main_written.load(Ordering::SeqCst) < 256 * 1024,
        "main chunk not early-exited: {} bytes",
        main_written.load(Ordering::SeqCst)
    );
    assert!(
        sibling_written.load(Ordering::SeqCst) < 1024 * 1024,
        "siblings not aborted: {} bytes",
        sibling_written.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn discovery_finds_action_split_across_stream_chunks() {
    let id = "split_action_id_0123456789abcdef";
    let body = format!("var a=1;{}var b=2;", action_snippet(id)).into_bytes();
    let written = Arc::new(AtomicUsize::new(0));
    let html = html_with_chunks(&["subscription-main.js"]);
    let app = Router::new()
        .route(
            "/",
            get(move || {
                let html = html.clone();
                async move { (StatusCode::OK, html) }
            }),
        )
        .route(
            "/_next/static/chunks/subscription-main.js",
            get(move || {
                let body = body.clone();
                let written = Arc::clone(&written);
                // 7-byte slices split the snippet and keyword everywhere.
                async move { throttled_body(body, 7, std::time::Duration::ZERO, written) }
            }),
        );
    let base = discovery_server(app).await;
    let http = build_no_redirect_http_client().unwrap();
    assert_eq!(
        discover_subscription_action_id(&http, &base, "session=1")
            .await
            .unwrap(),
        id
    );
}

#[tokio::test]
async fn discovery_offers_and_decodes_gzip_and_brotli() {
    use std::io::Write as _;
    let id = "gzip_action_id_0123456789abcdef0";
    let plain = format!("{}{}", action_snippet(id), "x".repeat(64 * 1024));
    let mut gz = Vec::new();
    {
        let mut enc = flate2::write::GzEncoder::new(&mut gz, flate2::Compression::default());
        enc.write_all(plain.as_bytes()).unwrap();
        enc.finish().unwrap();
    }
    let accept_encoding = Arc::new(std::sync::Mutex::new(String::new()));
    let ae = Arc::clone(&accept_encoding);
    let html = html_with_chunks(&["subscription-main.js"]);
    let app = Router::new()
        .route(
            "/",
            get(move || {
                let html = html.clone();
                async move { (StatusCode::OK, html) }
            }),
        )
        .route(
            "/_next/static/chunks/subscription-main.js",
            get(move |headers: HeaderMap| {
                let gz = gz.clone();
                let ae = Arc::clone(&ae);
                async move {
                    *ae.lock().unwrap() = headers
                        .get("accept-encoding")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    (StatusCode::OK, [("content-encoding", "gzip")], gz).into_response()
                }
            }),
        );
    let base = discovery_server(app).await;
    let http = build_no_redirect_http_client().unwrap();
    assert_eq!(
        discover_subscription_action_id(&http, &base, "session=1")
            .await
            .unwrap(),
        id
    );
    let ae = accept_encoding.lock().unwrap().clone();
    assert!(ae.contains("gzip"), "gzip not offered: {ae}");
    assert!(ae.contains("br"), "brotli not offered: {ae}");
}

#[tokio::test]
async fn discovery_chunk_cap_ignores_action_past_cap() {
    let past_cap_id = "pastcap_action_id_0123456789abcd";
    let real_id = "real_action_id_0123456789abcdef0";
    let mut big = vec![b'x'; 5 * 1024 * 1024];
    big.extend_from_slice(action_snippet(past_cap_id).as_bytes());
    let big_written = Arc::new(AtomicUsize::new(0));
    let bw = Arc::clone(&big_written);
    let html = html_with_chunks(&["subscription-big.js", "settings-second.js"]);
    let app = Router::new()
        .route(
            "/",
            get(move || {
                let html = html.clone();
                async move { (StatusCode::OK, html) }
            }),
        )
        .route(
            "/_next/static/chunks/subscription-big.js",
            get(move || {
                let body = big.clone();
                let written = Arc::clone(&bw);
                async move {
                    throttled_body(
                        body,
                        64 * 1024,
                        std::time::Duration::from_millis(1),
                        written,
                    )
                }
            }),
        )
        .route(
            "/_next/static/chunks/settings-second.js",
            get(move || async move { (StatusCode::OK, action_snippet(real_id)) }),
        );
    let base = discovery_server(app).await;
    let http = build_no_redirect_http_client().unwrap();
    assert_eq!(
        discover_subscription_action_id(&http, &base, "session=1")
            .await
            .unwrap(),
        real_id
    );
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    assert!(
        big_written.load(Ordering::SeqCst) < 5 * 1024 * 1024,
        "cap did not stop download: {} bytes",
        big_written.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn discovery_batch_order_earlier_auth_beats_later_found() {
    let id = "later_action_id_0123456789abcdef";
    let html = html_with_chunks(&["subscription-first.js", "settings-second.js"]);
    let app = Router::new()
        .route(
            "/",
            get(move || {
                let html = html.clone();
                async move { (StatusCode::OK, html) }
            }),
        )
        .route(
            "/_next/static/chunks/subscription-first.js",
            get(|| async {
                tokio::time::sleep(std::time::Duration::from_millis(80)).await;
                StatusCode::FORBIDDEN
            }),
        )
        .route(
            "/_next/static/chunks/settings-second.js",
            get(move || async move { (StatusCode::OK, action_snippet(id)) }),
        );
    let base = discovery_server(app).await;
    let http = build_no_redirect_http_client().unwrap();
    let err = discover_subscription_action_id(&http, &base, "session=1")
        .await
        .unwrap_err();
    assert!(matches!(err, MusedError::Auth(_)), "got {err:?}");
}
