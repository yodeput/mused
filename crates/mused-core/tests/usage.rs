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
