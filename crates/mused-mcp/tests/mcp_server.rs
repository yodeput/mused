use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use mused_core::{redact_sensitive, EnvMap, MuseClient};
use mused_mcp::{build_http_router, serve_stdio_io, validate_http_binding, McpToolRegistry};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, BufReader};
use tower::ServiceExt;

fn test_client(tmp: &TempDir) -> Arc<MuseClient> {
    let mut env: EnvMap = BTreeMap::new();
    env.insert(
        "MUSED_CONFIG_DIR".to_string(),
        tmp.path().join("config").display().to_string(),
    );
    env.insert(
        "MUSED_DOWNLOAD_DIR".to_string(),
        tmp.path().join("downloads").display().to_string(),
    );
    Arc::new(MuseClient::new(Some(env), false, Duration::from_secs(5)))
}

#[test]
fn registry_exposes_exact_25_tools_with_valid_json_schemas() {
    let tmp = TempDir::new().unwrap();
    let client = test_client(&tmp);
    let cwd = tmp.path().join("work");
    let dl = tmp.path().join("downloads");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&dl).unwrap();

    let registry = McpToolRegistry::new(client, cwd, dl, false, false);
    let tools = registry.list_tools();
    assert_eq!(tools.len(), 25, "expected exact 25 MCP tools");

    let expected: [&str; 25] = [
        "muse_status",
        "muse_usage",
        "muse_wake",
        "muse_threads",
        "muse_thread_create",
        "muse_thread_rename",
        "muse_thread_archive",
        "muse_thread_pin",
        "muse_thread_delete",
        "muse_send",
        "muse_wait_reply",
        "muse_history",
        "muse_feed",
        "muse_memory_search",
        "muse_memory_get",
        "muse_tasks",
        "muse_task_runs",
        "muse_task_delete",
        "muse_files",
        "muse_upload",
        "muse_download",
        "muse_raw",
        "muse_project_init",
        "muse_project_resolve",
        "muse_project_list",
    ];
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, expected);

    for tool in tools {
        assert!(!tool.description.trim().is_empty());
        assert_eq!(
            tool.input_schema.get("type").and_then(|v| v.as_str()),
            Some("object"),
            "tool {} schema must have type=object",
            tool.name
        );
        assert!(
            tool.input_schema
                .get("properties")
                .and_then(|v| v.as_object())
                .is_some(),
            "tool {} schema must have properties object",
            tool.name
        );
    }
}

#[tokio::test]
async fn muse_raw_is_disabled_by_default_and_redacts_when_enabled() {
    let tmp = TempDir::new().unwrap();
    let client = test_client(&tmp);
    let cwd = tmp.path().join("work");
    let dl = tmp.path().join("downloads");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&dl).unwrap();

    // Disabled by default
    let disabled_registry =
        McpToolRegistry::new(Arc::clone(&client), cwd.clone(), dl.clone(), false, false);
    let res = disabled_registry
        .call_tool("muse_raw", json!({ "method": "identity" }))
        .await;
    assert_eq!(res["ok"], json!(false));
    assert_eq!(res["code"], json!("raw_disabled"));
    let err_msg = res["error"].as_str().unwrap_or("");
    assert!(err_msg.contains("--enable-raw"));
    assert!(err_msg.contains("MUSED_MCP_ENABLE_RAW=1"));

    // Enabled: passes gate and validates route / invokes client.raw(..., redact=true)
    let enabled_registry = McpToolRegistry::new(client, cwd, dl, true, false);
    assert!(enabled_registry.enable_raw());
    let unknown_route = enabled_registry
        .call_tool("muse_raw", json!({ "method": "nonexistent.route" }))
        .await;
    assert_eq!(unknown_route["ok"], json!(false));
    assert_eq!(unknown_route["code"], json!("invalid_arguments"));

    let valid_route_no_auth = enabled_registry
        .call_tool("muse_raw", json!({ "method": "identity" }))
        .await;
    assert_eq!(valid_route_no_auth["ok"], json!(false));
    assert_eq!(valid_route_no_auth["code"], json!("auth_error"));

    // Verify redaction contract enforced by client.raw(..., redact = true)
    let sensitive = json!({
        "access_token": "tok-secret-123",
        "cookie": "hatch_sess=abc",
        "nested": { "api_key": "key-xyz", "safe": "visible" },
        "token_count": 42
    });
    let redacted = redact_sensitive(&sensitive);
    assert_eq!(redacted["access_token"], json!("[REDACTED]"));
    assert_eq!(redacted["cookie"], json!("[REDACTED]"));
    assert_eq!(redacted["nested"]["api_key"], json!("[REDACTED]"));
    assert_eq!(redacted["nested"]["safe"], json!("visible"));
    assert_eq!(redacted["token_count"], json!(42));
}

#[tokio::test]
async fn local_path_guard_confines_upload_download_send_to_cwd_and_download_dir_unless_allow_any_path(
) {
    let tmp = TempDir::new().unwrap();
    let client = test_client(&tmp);
    let cwd = tmp.path().join("work");
    let dl = tmp.path().join("downloads");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&dl).unwrap();
    fs::create_dir_all(&outside).unwrap();

    let inside_env = cwd.join(".env");
    fs::write(&inside_env, "SECRET=1\n").unwrap();
    let outside_file = outside.join("secret.txt");
    fs::write(&outside_file, "outside").unwrap();
    let dl_file = dl.join("artifact.bin");
    fs::write(&dl_file, "dl").unwrap();

    let confined = McpToolRegistry::new(Arc::clone(&client), cwd.clone(), dl.clone(), false, false);

    // Inside cwd (including .env — ZERO filename secret denylist!) and download_dir pass guard
    assert!(confined
        .path_guard()
        .rejection(Some(".env"), "Local path")
        .is_none());
    assert!(confined
        .path_guard()
        .rejection(Some(&inside_env.display().to_string()), "Local path")
        .is_none());
    assert!(confined
        .path_guard()
        .rejection(Some(&dl_file.display().to_string()), "Destination path")
        .is_none());
    assert!(confined
        .path_guard()
        .rejection(
            Some(&dl.join("new-sub/out.png").display().to_string()),
            "Destination path"
        )
        .is_none());

    // Traversal, outside absolute path, and NUL byte are rejected on upload/download/send
    let traversal_upload = confined
        .call_tool(
            "muse_upload",
            json!({ "local_path": "../outside/secret.txt" }),
        )
        .await;
    assert_eq!(traversal_upload["code"], json!("path_not_allowed"));

    let abs_download = confined
        .call_tool(
            "muse_download",
            json!({
                "remote_path": "workspace/a.txt",
                "dest_path": outside.join("stolen.txt").display().to_string()
            }),
        )
        .await;
    assert_eq!(abs_download["code"], json!("path_not_allowed"));

    let send_outside = confined
        .call_tool(
            "muse_send",
            json!({
                "message": "hi",
                "files": [outside_file.display().to_string()]
            }),
        )
        .await;
    assert_eq!(send_outside["code"], json!("path_not_allowed"));

    let nul_upload = confined
        .call_tool("muse_upload", json!({ "local_path": "ok.txt\0bad" }))
        .await;
    assert_eq!(nul_upload["code"], json!("path_not_allowed"));

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let escape_link = cwd.join("escape.txt");
        symlink(&outside_file, &escape_link).unwrap();
        let res = confined
            .call_tool(
                "muse_upload",
                json!({ "local_path": escape_link.display().to_string() }),
            )
            .await;
        assert_eq!(res["code"], json!("path_not_allowed"));

        let dangling_link = cwd.join("dangling.txt");
        symlink(outside.join("does-not-exist.txt"), &dangling_link).unwrap();
        let res = confined
            .call_tool(
                "muse_download",
                json!({
                    "remote_path": "workspace/a.txt",
                    "dest_path": dangling_link.display().to_string()
                }),
            )
            .await;
        assert_eq!(res["code"], json!("path_not_allowed"));
    }

    // With allow_any_path=true, confinement is lifted
    let unconfined = McpToolRegistry::new(client, cwd, dl, false, true);
    assert!(unconfined
        .path_guard()
        .rejection(Some(&outside_file.display().to_string()), "Local path")
        .is_none());
}

#[test]
fn validate_http_binding_blocks_non_loopback_without_token_or_allow_unauthenticated() {
    // Loopback hosts always allowed without token
    assert!(validate_http_binding("127.0.0.1", None, false).is_ok());
    assert!(validate_http_binding("localhost", None, false).is_ok());
    assert!(validate_http_binding("::1", None, false).is_ok());
    assert!(validate_http_binding("[::1]", None, false).is_ok());

    // Non-loopback hosts refused without token or explicit override
    for host in ["0.0.0.0", "::", "192.168.1.20", "example.com"] {
        let err = validate_http_binding(host, None, false).unwrap_err();
        assert!(
            err.to_string().contains("Refusing to bind"),
            "expected refusal for {host}, got: {err}"
        );
        // Blank token still refused
        assert!(validate_http_binding(host, Some("   "), false).is_err());
        // Valid token allowed
        assert!(validate_http_binding(host, Some("s3cr3t"), false).is_ok());
        // Explicit override allowed
        assert!(validate_http_binding(host, None, true).is_ok());
    }
}

#[tokio::test]
async fn http_bearer_middleware_enforces_constant_time_token_and_returns_401_www_authenticate() {
    let tmp = TempDir::new().unwrap();
    let client = test_client(&tmp);
    let cwd = tmp.path().join("work");
    let dl = tmp.path().join("downloads");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&dl).unwrap();

    let registry = Arc::new(McpToolRegistry::new(client, cwd, dl, false, false));
    let app = build_http_router(registry, Some("super-secret-token".to_string()));

    // Missing Authorization header -> 401 + WWW-Authenticate: Bearer
    let req_missing = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}).to_string(),
        ))
        .unwrap();
    let resp_missing = app.clone().oneshot(req_missing).await.unwrap();
    assert_eq!(resp_missing.status(), StatusCode::UNAUTHORIZED);
    let www_auth = resp_missing
        .headers()
        .get(header::WWW_AUTHENTICATE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(www_auth.starts_with("Bearer"));

    // Wrong token -> 401
    let req_wrong = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer wrong-token")
        .body(Body::from(
            json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}).to_string(),
        ))
        .unwrap();
    let resp_wrong = app.clone().oneshot(req_wrong).await.unwrap();
    assert_eq!(resp_wrong.status(), StatusCode::UNAUTHORIZED);

    // SSE endpoint also protected
    let req_sse_unauth = Request::builder()
        .method("GET")
        .uri("/sse")
        .body(Body::empty())
        .unwrap();
    let resp_sse_unauth = app.clone().oneshot(req_sse_unauth).await.unwrap();
    assert_eq!(resp_sse_unauth.status(), StatusCode::UNAUTHORIZED);

    // Valid token -> 200 OK JSON-RPC response
    let req_ok = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer super-secret-token")
        .body(Body::from(
            json!({"jsonrpc": "2.0", "id": 7, "method": "tools/list"}).to_string(),
        ))
        .unwrap();
    let resp_ok = app.oneshot(req_ok).await.unwrap();
    assert_eq!(resp_ok.status(), StatusCode::OK);
    let bytes = resp_ok.into_body().collect().await.unwrap().to_bytes();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed["id"], json!(7));
    assert_eq!(parsed["result"]["tools"].as_array().unwrap().len(), 25);
}

#[tokio::test]
async fn stdio_jsonrpc_handles_initialize_tools_list_and_tools_call_without_polluting_stdout() {
    let tmp = TempDir::new().unwrap();
    let client = test_client(&tmp);
    let cwd = tmp.path().join("work");
    let dl = tmp.path().join("downloads");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&dl).unwrap();

    let registry = Arc::new(McpToolRegistry::new(client, cwd, dl, false, false));

    let input_lines = [
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": { "name": "test", "version": "1.0" } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list"
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "muse_project_list",
                "arguments": {}
            }
        })
        .to_string(),
    ]
    .join("\n")
        + "\n";

    let reader = BufReader::new(input_lines.as_bytes());
    let (mut output_reader, output_writer) = tokio::io::duplex(1 << 20);
    serve_stdio_io(registry, reader, output_writer)
        .await
        .unwrap();
    let mut output = Vec::new();
    output_reader.read_to_end(&mut output).await.unwrap();

    let stdout_str = String::from_utf8(output).unwrap();
    let lines: Vec<&str> = stdout_str.lines().collect();
    // Notification emits nothing; 3 requests emit exactly 3 clean JSON-RPC lines.
    assert_eq!(lines.len(), 3, "unexpected stdout lines: {stdout_str}");

    // Dispatch is concurrent, so key responses by id instead of position.
    let by_id: std::collections::HashMap<i64, Value> = lines
        .iter()
        .map(|line| {
            let resp: Value = serde_json::from_str(line).unwrap();
            (resp["id"].as_i64().unwrap(), resp)
        })
        .collect();
    assert_eq!(by_id.len(), 3);

    let init_resp = &by_id[&1];
    assert_eq!(init_resp["jsonrpc"], json!("2.0"));
    assert_eq!(init_resp["result"]["protocolVersion"], json!("2025-03-26"));
    assert_eq!(init_resp["result"]["serverInfo"]["name"], json!("mused"));

    let list_resp = &by_id[&2];
    assert_eq!(list_resp["result"]["tools"].as_array().unwrap().len(), 25);

    let call_resp = &by_id[&3];
    assert_eq!(call_resp["result"]["structuredContent"]["ok"], json!(true));
    assert_eq!(call_resp["result"]["structuredContent"]["count"], json!(0));
    // Response shape is unchanged: text content mirrors structuredContent.
    let text = call_resp["result"]["content"][0]["text"].as_str().unwrap();
    let text_payload: Value = serde_json::from_str(text).unwrap();
    assert_eq!(text_payload, call_resp["result"]["structuredContent"]);
}

fn http_test_app(tmp: &TempDir) -> axum::Router {
    let client = test_client(tmp);
    let cwd = tmp.path().join("work");
    let dl = tmp.path().join("downloads");
    fs::create_dir_all(&cwd).unwrap();
    fs::create_dir_all(&dl).unwrap();
    let registry = Arc::new(McpToolRegistry::new(client, cwd, dl, false, false));
    build_http_router(registry, None)
}

async fn post_json(app: &axum::Router, uri: &str, body: Value) -> (StatusCode, Vec<u8>) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, bytes.to_vec())
}

#[tokio::test]
async fn http_small_responses_are_byte_identical_to_typed_encoding() {
    let tmp = TempDir::new().unwrap();
    let app = http_test_app(&tmp);

    let (status, bytes) = post_json(
        &app,
        "/mcp",
        json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, br#"{"jsonrpc":"2.0","id":1,"result":{}}"#.to_vec());

    // content text + structuredContent shape is unchanged, byte for byte.
    let (status, bytes) = post_json(
        &app,
        "/mcp",
        json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {"name": "muse_project_list", "arguments": {}}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // serde_json maps sort keys; this is the exact pre-existing wire
    // encoding (content text mirrors structuredContent).
    let expected = concat!(
        r#"{"jsonrpc":"2.0","id":3,"result":{"content":[{"text":""#,
        r#"{\"count\":0,\"ok\":true,\"projects\":[]}"#,
        r#"","type":"text"}],"isError":false,"structuredContent":{"count":0,"ok":true,"projects":[]}}}"#
    );
    assert_eq!(String::from_utf8(bytes).unwrap(), expected);

    // Notification: 202, empty body.
    let (status, bytes) = post_json(
        &app,
        "/mcp",
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert!(bytes.is_empty());
}

/// Read SSE frames (split on blank lines) until `want` frames arrive.
async fn read_sse_frames(
    stream: &mut (impl futures_util::Stream<Item = Result<axum::body::Bytes, axum::Error>> + Unpin),
    buf: &mut Vec<u8>,
    want: usize,
) -> Vec<Vec<u8>> {
    use futures_util::StreamExt;
    let mut frames = Vec::new();
    while frames.len() < want {
        if let Some(pos) = buf.windows(2).position(|w| w == b"\n\n") {
            let frame: Vec<u8> = buf.drain(..pos + 2).collect();
            frames.push(frame);
            continue;
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("SSE frame within 5s")
            .expect("SSE stream still open")
            .unwrap();
        buf.extend_from_slice(&chunk);
    }
    frames
}

#[tokio::test]
async fn sse_message_frame_reuses_exact_response_bytes() {
    let tmp = TempDir::new().unwrap();
    let app = http_test_app(&tmp);

    let req = Request::builder()
        .method("GET")
        .uri("/sse")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_TYPE], "text/event-stream");
    assert_eq!(resp.headers()[header::CACHE_CONTROL], "no-cache");
    let mut stream = resp.into_body().into_data_stream();
    let mut buf = Vec::new();
    let frames = read_sse_frames(&mut stream, &mut buf, 1).await;
    let endpoint = String::from_utf8(frames[0].clone()).unwrap();
    let session_id = endpoint
        .trim()
        .strip_prefix("event: endpoint\ndata: /messages?session_id=")
        .expect("endpoint frame shape")
        .to_string();

    let (status, body) = post_json(
        &app,
        &format!("/messages?session_id={session_id}"),
        json!({
            "jsonrpc": "2.0", "id": 9, "method": "tools/call",
            "params": {"name": "muse_project_list", "arguments": {}}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);

    let frames = read_sse_frames(&mut stream, &mut buf, 1).await;
    let mut expected_frame = b"event: message\ndata: ".to_vec();
    expected_frame.extend_from_slice(&body);
    expected_frame.extend_from_slice(b"\n\n");
    assert_eq!(frames[0], expected_frame, "SSE data must equal body bytes");
}

#[tokio::test]
async fn slow_sse_consumer_does_not_block_messages_callers() {
    let tmp = TempDir::new().unwrap();
    let app = http_test_app(&tmp);

    let req = Request::builder()
        .method("GET")
        .uri("/sse")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut stream = resp.into_body().into_data_stream();
    let mut buf = Vec::new();
    let frames = read_sse_frames(&mut stream, &mut buf, 1).await;
    let endpoint = String::from_utf8(frames[0].clone()).unwrap();
    let session_id = endpoint
        .trim()
        .strip_prefix("event: endpoint\ndata: /messages?session_id=")
        .unwrap()
        .to_string();

    // Never read the SSE stream again: the bounded queue fills, the
    // overflowing caller waits at most the send timeout, the session
    // is dropped, and later callers complete immediately. Every caller
    // still gets its response body.
    let started = std::time::Instant::now();
    for id in 1..=8 {
        let (status, body) = tokio::time::timeout(
            Duration::from_secs(5),
            post_json(
                &app,
                &format!("/messages?session_id={session_id}"),
                json!({"jsonrpc": "2.0", "id": id, "method": "ping"}),
            ),
        )
        .await
        .expect("caller must not block on slow SSE consumer");
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(
            body,
            format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{{}}}}").into_bytes()
        );
    }
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "8 posts past a dead SSE consumer took {:?}",
        started.elapsed()
    );

    // The cancelled stream ends (queued frames discarded) instead of
    // hanging or replaying the backlog.
    use futures_util::StreamExt;
    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(chunk) = stream.next().await {
            chunk.unwrap();
        }
    })
    .await;
    assert!(ended.is_ok(), "cancelled SSE stream must end");
}

#[tokio::test]
async fn sse_disconnect_then_messages_still_answers() {
    let tmp = TempDir::new().unwrap();
    let app = http_test_app(&tmp);

    let req = Request::builder()
        .method("GET")
        .uri("/sse")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let mut stream = resp.into_body().into_data_stream();
    let mut buf = Vec::new();
    let frames = read_sse_frames(&mut stream, &mut buf, 1).await;
    let endpoint = String::from_utf8(frames[0].clone()).unwrap();
    let session_id = endpoint
        .trim()
        .strip_prefix("event: endpoint\ndata: /messages?session_id=")
        .unwrap()
        .to_string();
    drop(stream); // client disconnect; drop guard unregisters session

    let (status, body) = post_json(
        &app,
        &format!("/messages?session_id={session_id}"),
        json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body, br#"{"jsonrpc":"2.0","id":2,"result":{}}"#.to_vec());
}
