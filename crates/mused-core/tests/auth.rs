use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mused_core::{
    discover_running_cdp, login_via_cdp, logout, parse_manual_cookies, resolve_explicit_cdp_url,
    resolve_paths, save_auth_file, validate_cdp_ws_url, CdpLoginOptions, CookieRecord, EnvMap,
    MusedError,
};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

#[test]
fn parse_manual_cookies_handles_json_netscape_curl_powershell_and_raw_header() {
    // 1. JSON array
    let json_raw = r#"[{"name":"hatch_sess","value":"j1","domain":".muse.ai"},{"name":"other","value":"ignore","domain":"example.com"}]"#;
    let parsed = parse_manual_cookies(json_raw).unwrap();
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].name, "hatch_sess");
    assert_eq!(parsed[0].value, "j1");

    // 2. Netscape #HttpOnly_
    let netscape = "# Netscape\n#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t1999999999\thatch_sess\tn1\n";
    let parsed = parse_manual_cookies(netscape).unwrap();
    assert_eq!(parsed.len(), 1);
    assert!(parsed[0].http_only);
    assert_eq!(parsed[0].value, "n1");

    // 3. Bash curl
    let curl = "curl 'https://muse.ai/api/session' \\\n  -H 'Cookie: hatch_sess=c1; theme=dark'";
    let parsed = parse_manual_cookies(curl).unwrap();
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].value, "c1");

    // 4. PowerShell Invoke-WebRequest / System.Net.Cookie
    let ps = r#"Invoke-WebRequest -Uri "https://muse.ai/" -Headers @{"cookie"="hatch_sess=ps1"}"#;
    let parsed = parse_manual_cookies(ps).unwrap();
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0].value, "ps1");

    // 5. Raw Cookie: header
    let raw = "Cookie: hatch_sess=r1; a=b";
    let parsed = parse_manual_cookies(raw).unwrap();
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0].value, "r1");
}

#[tokio::test]
async fn discover_running_cdp_reads_devtools_active_port_and_rejects_non_loopback() {
    // Reject non-loopback and port-mismatched URLs
    assert!(validate_cdp_ws_url("ws://192.168.1.10:9222/devtools/browser/1", None).is_err());
    assert!(validate_cdp_ws_url("ws://evil.com:9222/devtools/browser/1", None).is_err());
    assert!(validate_cdp_ws_url("ws://127.0.0.1:9223/devtools/browser/1", Some(9222)).is_err());
    assert!(validate_cdp_ws_url("ws://127.0.0.1:9222/devtools/browser/1", Some(9222)).is_ok());

    // Start a local listener so tcp_port_open succeeds and DevToolsActivePort resolves
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let _accept = tokio::spawn(async move {
        let _ = listener.accept().await;
    });

    let tmp = TempDir::new().unwrap();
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

    #[cfg(target_os = "macos")]
    let active_port_dir = tmp
        .path()
        .join("Library")
        .join("Application Support")
        .join("Google")
        .join("Chrome");
    #[cfg(target_os = "windows")]
    let active_port_dir = tmp
        .path()
        .join("AppData")
        .join("Local")
        .join("Google")
        .join("Chrome")
        .join("User Data");
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    let active_port_dir = tmp.path().join("google-chrome");

    fs::create_dir_all(&active_port_dir).unwrap();
    fs::write(
        active_port_dir.join("DevToolsActivePort"),
        format!("{port}\n/devtools/browser/test-id\n"),
    )
    .unwrap();

    let discovered = discover_running_cdp(Some(&env)).await;
    assert_eq!(
        discovered.as_deref(),
        Some(format!("ws://127.0.0.1:{port}/devtools/browser/test-id").as_str())
    );
}

#[tokio::test]
async fn resolve_explicit_cdp_url_rejects_remote_hosts() {
    let err = resolve_explicit_cdp_url("http://10.0.0.5:9222")
        .await
        .unwrap_err();
    assert!(matches!(err, MusedError::Auth(_)));

    let err2 = resolve_explicit_cdp_url("ws://remote.example:9222/devtools/browser/1")
        .await
        .unwrap_err();
    assert!(matches!(err2, MusedError::Auth(_)));

    let ok = resolve_explicit_cdp_url("ws://127.0.0.1:9222/devtools/browser/1")
        .await
        .unwrap();
    assert_eq!(ok, "ws://127.0.0.1:9222/devtools/browser/1");
}

#[tokio::test]
async fn login_via_cdp_attaches_to_running_browser_opens_tab_and_does_not_close_browser() {
    let saw_create_target = Arc::new(AtomicBool::new(false));
    let saw_browser_close = Arc::new(AtomicBool::new(false));
    let ct_flag = Arc::clone(&saw_create_target);
    let bc_flag = Arc::clone(&saw_browser_close);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
            let req: Value = serde_json::from_str(&txt).unwrap();
            let id = req["id"].as_u64().unwrap();
            let method = req["method"].as_str().unwrap();
            let resp = match method {
                "Target.createTarget" => {
                    ct_flag.store(true, Ordering::SeqCst);
                    json!({ "id": id, "result": { "targetId": "tab-42" } })
                }
                "Target.activateTarget" => json!({ "id": id, "result": {} }),
                "Storage.getCookies" => json!({
                    "id": id,
                    "result": {
                        "cookies": [
                            { "name": "hatch_sess", "value": "attached_cookie", "domain": ".muse.ai", "path": "/", "httpOnly": true, "secure": true }
                        ]
                    }
                }),
                "Browser.close" => {
                    bc_flag.store(true, Ordering::SeqCst);
                    json!({ "id": id, "result": {} })
                }
                _ => json!({ "id": id, "result": {} }),
            };
            ws.send(WsMessage::Text(resp.to_string().into()))
                .await
                .unwrap();
        }
    });

    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());

    let res = login_via_cdp(CdpLoginOptions {
        cdp_url: Some(format!("ws://127.0.0.1:{port}/devtools/browser/mock")),
        verify: false,
        timeout: Duration::from_secs(5),
        env: Some(env.clone()),
        ..Default::default()
    })
    .await
    .unwrap();

    assert!(res.ok);
    assert_eq!(res.method, "cdp_attach");
    assert_eq!(res.target_id.as_deref(), Some("tab-42"));
    assert!(saw_create_target.load(Ordering::SeqCst));
    assert!(
        !saw_browser_close.load(Ordering::SeqCst),
        "MUST NOT send Browser.close to an attached user browser"
    );
    assert!(res.auth_file.exists());
}

#[test]
fn logout_removes_primary_auth_json_and_preserves_legacy_cookies_txt() {
    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());

    let paths = resolve_paths(Some(&env));
    fs::write(&paths.legacy_cookies_file, "hatch_sess=legacy\n").unwrap();

    let cookies = vec![CookieRecord {
        name: "hatch_sess".into(),
        value: "primary".into(),
        domain: ".muse.ai".into(),
        path: "/".into(),
        expires: None,
        http_only: true,
        secure: true,
        same_site: None,
    }];
    let auth_path = save_auth_file(&cookies, Some("vm-1"), Some(&env)).unwrap();
    assert!(auth_path.exists());

    let res = logout(Some(&env)).unwrap();
    assert!(res.removed);
    assert!(!auth_path.exists());
    assert!(
        paths.legacy_cookies_file.exists(),
        "logout must preserve legacy cookies.txt"
    );
}

#[test]
fn set_cookie_parsing_prefers_rotated_value_over_deletion_stub_and_merges() {
    use chrono::Utc;
    use mused_core::{merge_cookie_header, parse_set_cookie_headers};
    use reqwest::header::{HeaderMap, HeaderValue, SET_COOKIE};

    let mut headers = HeaderMap::new();
    headers.append(
        SET_COOKIE,
        HeaderValue::from_static("hatch_sess=; Max-Age=0; Path=/"),
    );
    headers.append(
        SET_COOKIE,
        HeaderValue::from_static(
            "hatch_sess=rotated-new-token; Max-Age=2592000; Path=/; Domain=.muse.ai; HttpOnly; Secure",
        ),
    );
    headers.append(
        SET_COOKIE,
        HeaderValue::from_static("hatch_sess=; Max-Age=0; Path=/"),
    );
    headers.append(
        SET_COOKIE,
        HeaderValue::from_static("evil_cookie=nope; Max-Age=3600; Domain=.example.com"),
    );

    let now = Utc::now();
    let updates = parse_set_cookie_headers(&headers, now);
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].name, "hatch_sess");
    assert_eq!(updates[0].value, "rotated-new-token");
    assert_eq!(updates[0].domain.as_deref(), Some(".muse.ai"));
    assert!(updates[0].http_only);
    assert!(updates[0].secure);
    let exp = updates[0].expires.expect("Max-Age should compute expires");
    assert!(exp >= now.timestamp() as f64 + 2_591_900.0);

    let merged = merge_cookie_header(
        "datr=abc; hatch_sess=old-1; hatch_sess=old-2; wd=1",
        &updates,
    );
    assert_eq!(merged, "datr=abc; hatch_sess=rotated-new-token; wd=1");
}

#[tokio::test]
async fn refresh_cookies_persists_rotated_hatch_sess_and_handles_checkpoint_403() {
    use axum::http::{header::SET_COOKIE, HeaderMap, HeaderValue, StatusCode};
    use axum::routing::post;
    use axum::Router;
    use mused_core::{load_cookies, refresh_cookies, AuthStorePayload};
    use tokio::net::TcpListener;

    let app = Router::new()
        .route(
            "/api/auth/check",
            post(|| async {
                let mut headers = HeaderMap::new();
                headers.append(
                    SET_COOKIE,
                    HeaderValue::from_static("hatch_sess=; Max-Age=0; Path=/"),
                );
                headers.append(
                    SET_COOKIE,
                    HeaderValue::from_static(
                        "hatch_sess=fresh-30d-cookie; Max-Age=2592000; Path=/; Domain=.muse.ai; HttpOnly; Secure",
                    ),
                );
                (
                    StatusCode::OK,
                    headers,
                    r#"{"ok":true,"access_token":"tok-123"}"#,
                )
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());
    let paths = resolve_paths(Some(&env));

    save_auth_file(
        &[
            CookieRecord {
                name: "datr".into(),
                value: "keep-me".into(),
                domain: ".muse.ai".into(),
                path: "/".into(),
                expires: Some(2_000_000_000.0),
                http_only: true,
                secure: true,
                same_site: None,
            },
            CookieRecord {
                name: "hatch_sess".into(),
                value: "stale-cookie".into(),
                domain: "muse.ai".into(),
                path: "/".into(),
                expires: Some(1_700_000_000.0),
                http_only: true,
                secure: true,
                same_site: None,
            },
        ],
        Some("vm-test"),
        Some(&env),
    )
    .unwrap();

    let base_url = format!("http://{addr}");
    let res = refresh_cookies(&paths, Some(&env), Some(&base_url))
        .await
        .unwrap();
    assert!(res.ok);
    assert!(res.refreshed);
    assert!(res.persisted);
    assert_eq!(res.updated_cookies, vec!["hatch_sess".to_string()]);
    assert!(res.expires_in_days.unwrap_or(0.0) > 29.0);

    // Verify persisted auth.json updated cleanly without duplicate hatch_sess entries.
    let raw = fs::read_to_string(&paths.auth_file).unwrap();
    let payload: AuthStorePayload = serde_json::from_str(&raw).unwrap();
    let hatch_entries: Vec<&CookieRecord> = payload
        .cookies
        .iter()
        .filter(|c| c.name == "hatch_sess")
        .collect();
    assert_eq!(hatch_entries.len(), 1);
    assert_eq!(hatch_entries[0].value, "fresh-30d-cookie");
    assert_eq!(hatch_entries[0].domain, ".muse.ai");
    assert!(load_cookies(&paths.auth_file)
        .unwrap()
        .contains("datr=keep-me"));
    server.abort();

    // Verify 403 checkpointRequired produces an untruncated, actionable error message.
    let cp_app = Router::new().route(
        "/api/auth/check",
        post(|| async {
            (
                StatusCode::FORBIDDEN,
                r#"{"type":"checkpointRequired","title":"Checkpoint required","detail":"This account must complete a security checkpoint on muse.ai before continuing."}"#,
            )
        }),
    );
    let cp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cp_addr = cp_listener.local_addr().unwrap();
    let cp_server = tokio::spawn(async move {
        let _ = axum::serve(cp_listener, cp_app).await;
    });

    let cp_err = refresh_cookies(&paths, Some(&env), Some(&format!("http://{cp_addr}")))
        .await
        .unwrap_err();
    let msg = cp_err.to_string();
    assert!(
        msg.contains("Checkpoint required"),
        "expected Checkpoint required in: {msg}"
    );
    assert!(
        msg.contains("https://muse.ai/"),
        "expected https://muse.ai/ guidance in: {msg}"
    );
    assert!(
        !msg.contains("cookies expired"),
        "checkpoint error should not be mislabeled as cookies expired: {msg}"
    );
    cp_server.abort();
}

#[test]
fn auth_stored_vm_id_reads_and_persists_atomically() {
    use mused_core::{auth_stored_vm_id, persist_auth_vm_id};

    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());
    let paths = resolve_paths(Some(&env));

    save_auth_file(
        &[CookieRecord {
            name: "hatch_sess".into(),
            value: "tok-1".into(),
            domain: ".muse.ai".into(),
            path: "/".into(),
            expires: None,
            http_only: true,
            secure: true,
            same_site: None,
        }],
        None,
        Some(&env),
    )
    .unwrap();

    assert_eq!(auth_stored_vm_id(&paths.auth_file), None);
    assert!(persist_auth_vm_id(&paths.auth_file, "vm-cached-99").unwrap());
    assert_eq!(
        auth_stored_vm_id(&paths.auth_file).as_deref(),
        Some("vm-cached-99")
    );
    // Second write with identical vm_id is a no-op returning false.
    assert!(!persist_auth_vm_id(&paths.auth_file, "vm-cached-99").unwrap());
}

#[tokio::test]
async fn verify_join_preserves_error_precedence_and_vm_unavailable() {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use axum::Router;
    use mused_core::auth::login_manual_with_base;

    async fn fake_gateway(auth_status: StatusCode, session_status: StatusCode) -> String {
        let app = Router::new()
            .route(
                "/api/auth/check",
                post(move || async move {
                    (auth_status, json!({ "access_token": "tok" }).to_string()).into_response()
                }),
            )
            .route(
                "/api/session",
                get(move || async move {
                    (session_status, json!({ "vm_id": "vm-1" }).to_string()).into_response()
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        base
    }

    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("HOME".into(), tmp.path().display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        tmp.path().join("config").display().to_string(),
    );
    let raw = "Cookie: hatch_sess=bench";

    // Both succeed: verified with vm id.
    let base = fake_gateway(StatusCode::OK, StatusCode::OK).await;
    let res = login_manual_with_base(raw, true, Some(&env), &base)
        .await
        .unwrap();
    assert!(res.verified);
    assert_eq!(res.vm_id.as_deref(), Some("vm-1"));

    // Session 502 (VM unavailable) after auth success: verified, no vm.
    let base = fake_gateway(StatusCode::OK, StatusCode::BAD_GATEWAY).await;
    let res = login_manual_with_base(raw, true, Some(&env), &base)
        .await
        .unwrap();
    assert!(res.verified);
    assert_eq!(res.vm_id, None);

    // Auth failure wins over a session failure (joined, same precedence
    // as the historical sequential verify).
    let base = fake_gateway(StatusCode::UNAUTHORIZED, StatusCode::INTERNAL_SERVER_ERROR).await;
    let err = login_manual_with_base(raw, true, Some(&env), &base)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("401"),
        "auth error must win, got: {err}"
    );
}

#[tokio::test]
async fn discover_running_cdp_parallel_probes_keep_candidate_priority() {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use axum::Router;

    // First candidate is valid but slow; second is valid immediately.
    // Priority must still return the first candidate.
    let tmp = TempDir::new().unwrap();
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

    #[cfg(target_os = "macos")]
    let dirs = {
        let base = tmp.path().join("Library").join("Application Support");
        [
            base.join("Google").join("Chrome"),
            base.join("Google").join("Chrome Beta"),
        ]
    };
    #[cfg(target_os = "windows")]
    let dirs = {
        let base = tmp.path().join("AppData").join("Local");
        [
            base.join("Google").join("Chrome").join("User Data"),
            base.join("BraveSoftware")
                .join("Brave-Browser")
                .join("User Data"),
        ]
    };
    #[cfg(all(not(target_os = "macos"), not(target_os = "windows")))]
    let dirs = [
        tmp.path().join("google-chrome"),
        tmp.path().join("chromium"),
    ];

    let mut ports = Vec::new();
    for (idx, dir) in dirs.iter().enumerate() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        ports.push(port);
        let delay = if idx == 0 {
            Duration::from_millis(150)
        } else {
            Duration::ZERO
        };
        let app = Router::new().route(
            "/json/version",
            get(move || async move {
                tokio::time::sleep(delay).await;
                (
                    StatusCode::OK,
                    json!({
                        "webSocketDebuggerUrl":
                            format!("ws://127.0.0.1:{port}/devtools/browser/c{idx}")
                    })
                    .to_string(),
                )
                    .into_response()
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        fs::create_dir_all(dir).unwrap();
        fs::write(
            dir.join("DevToolsActivePort"),
            format!("{port}\n/devtools/browser/c{idx}\n"),
        )
        .unwrap();
    }

    let discovered = discover_running_cdp(Some(&env)).await;
    assert_eq!(
        discovered.as_deref(),
        Some(format!("ws://127.0.0.1:{}/devtools/browser/c0", ports[0]).as_str())
    );
}
