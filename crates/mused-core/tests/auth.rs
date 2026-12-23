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
