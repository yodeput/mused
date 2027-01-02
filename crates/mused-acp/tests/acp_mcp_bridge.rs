use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::response::sse::{Event, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Mutex};
use tokio_util::sync::CancellationToken;

use mused_acp::local_fs::{ClientFsCaps, ConfinedWorkspaceFS};
use mused_acp::mcp_bridge::{
    extract_mcp_calls, HttpMcpClient, McpClient, McpDiscoveryLimits, SessionMcpBridge,
    SseMcpClient, StdioMcpClient, ToolCallStreamFilter, TOOL_CALL_FENCE_TAG,
};
use mused_acp::permissions::PermissionGate;
use mused_acp::sessions::AcpMode;

#[test]
fn tool_call_stream_filter_handles_single_char_splits_crlf_jsonl_and_normal_fences() {
    let input = concat!(
        "Intro text.\r\n",
        "```rust\r\n",
        "fn main() {}\r\n",
        "```\r\n",
        "```mused-tool-call\r\n",
        "{\"server\": \"docs\", \"tool\": \"search\", \"arguments\": {\"q\": \"acp\"}}\r\n",
        "{\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"README.md\"}}\r\n",
        "```\r\n",
        "Trailing prose."
    );

    // Feed 1 char at a time to stress incremental buffering across splits & CRLF
    let mut flt = ToolCallStreamFilter::new();
    let mut visible = String::new();
    for ch in input.chars() {
        let mut buf = [0u8; 4];
        visible.push_str(&flt.feed(ch.encode_utf8(&mut buf)));
    }
    visible.push_str(&flt.flush());

    assert!(visible.contains("Intro text."));
    assert!(visible.contains("```rust"));
    assert!(visible.contains("fn main() {}"));
    assert!(visible.contains("Trailing prose."));
    assert!(
        !visible.contains("mused-tool-call"),
        "raw fence tag must never leak into visible stream"
    );

    assert_eq!(flt.calls.len(), 2);
    assert_eq!(flt.calls[0].server, "docs");
    assert_eq!(flt.calls[0].tool, "search");
    assert_eq!(flt.calls[0].arguments["q"], "acp");

    assert_eq!(flt.calls[1].server, "workspace");
    assert_eq!(flt.calls[1].tool, "read_file");
    assert_eq!(flt.calls[1].arguments["path"], "README.md");

    // Also test JSON array extraction helper
    let array_text = "```mused-tool-call\n[{\"server\":\"s\",\"tool\":\"t1\"},{\"server\":\"s\",\"tool\":\"t2\"}]\n```";
    let calls = extract_mcp_calls(array_text);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].tool, "t2");
}

#[tokio::test]
async fn stdio_http_and_sse_clients_discover_and_call_tools() {
    // 1. Mock Streamable HTTP MCP server
    async fn http_mcp_handler(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [{ "name": "ping", "description": "Ping over HTTP" }]
                }
            })),
            "tools/call" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{ "type": "text", "text": "http-pong" }],
                    "isError": false
                }
            })),
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/mcp", post(http_mcp_handler));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let http_client = HttpMcpClient::new("http-srv", format!("http://{addr}/mcp"), BTreeMap::new());
    let tools = http_client
        .list_tools(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["name"], "ping");
    let (out, is_err) = http_client
        .call_tool("ping", &json!({}), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(out, "http-pong");
    assert!(!is_err);
    http_client.close().await;
    server.abort();

    // 2. Mock Stdio MCP server (using python3 or sh)
    let stdio_script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-03-26","capabilities":{}}}\n' "$id"
      ;;
    *'"method":"tools/list"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"echo","description":"Echo"}]}}\n' "$id"
      ;;
    *'"method":"tools/call"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"content":[{"type":"text","text":"stdio-ok"}],"isError":false}}\n' "$id"
      ;;
  esac
done
"#;
    let stdio_client = StdioMcpClient::new(
        "stdio-srv",
        "sh",
        vec!["-c".into(), stdio_script.into()],
        BTreeMap::new(),
        None,
    );
    let stools = stdio_client
        .list_tools(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(stools.len(), 1);
    assert_eq!(stools[0]["name"], "echo");
    let (sout, serr) = stdio_client
        .call_tool("echo", &json!({}), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(sout, "stdio-ok");
    assert!(!serr);
    stdio_client.close().await;
}

#[tokio::test]
async fn sse_mcp_client_reinitializes_after_stream_drop_and_reconnect() {
    #[derive(Clone)]
    struct SseState {
        init_count: Arc<AtomicUsize>,
        tx_slot: Arc<Mutex<Option<mpsc::UnboundedSender<Event>>>>,
    }

    async fn sse_handler(
        State(st): State<SseState>,
    ) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
        let (tx, rx) = mpsc::unbounded_channel::<Event>();
        let _ = tx.send(Event::default().event("endpoint").data("/messages"));
        *st.tx_slot.lock().await = Some(tx);

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|ev| (Ok(ev), rx))
        });
        Sse::new(stream)
    }

    async fn messages_handler(State(st): State<SseState>, Json(body): Json<Value>) -> &'static str {
        let id = body.get("id").cloned();
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        if method == "initialize" {
            st.init_count.fetch_add(1, Ordering::SeqCst);
        }
        if let Some(id_val) = id {
            let reply = match method {
                "initialize" => json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
                }),
                "tools/list" => json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": { "tools": [{ "name": "hello", "description": "Hello SSE" }] }
                }),
                "tools/call" => json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": { "content": [{ "type": "text", "text": "sse-ok" }], "isError": false }
                }),
                _ => json!({ "jsonrpc": "2.0", "id": id_val, "result": {} }),
            };
            if let Some(tx) = st.tx_slot.lock().await.as_ref() {
                let _ = tx.send(Event::default().event("message").data(reply.to_string()));
            }
        }
        "ok"
    }

    let state = SseState {
        init_count: Arc::new(AtomicUsize::new(0)),
        tx_slot: Arc::new(Mutex::new(None)),
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/sse", get(sse_handler))
        .route("/messages", post(messages_handler))
        .with_state(state.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let client = SseMcpClient::new("sse-srv", format!("http://{addr}/sse"), BTreeMap::new());
    let tools = client.list_tools(Duration::from_secs(5)).await.unwrap();
    assert_eq!(tools.len(), 1);
    assert_eq!(state.init_count.load(Ordering::SeqCst), 1);

    // Drop the active SSE stream from the server side
    state.tx_slot.lock().await.take();
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Next call must automatically reconnect and re-initialize
    let (out, is_err) = client
        .call_tool("hello", &json!({}), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(out, "sse-ok");
    assert!(!is_err);
    assert_eq!(
        state.init_count.load(Ordering::SeqCst),
        2,
        "SseMcpClient must re-initialize after SSE stream drop and reconnect"
    );

    client.close().await;
    server.abort();
}

#[tokio::test]
async fn session_mcp_bridge_merges_workspace_tools_and_uses_client_neutral_mused_tool_call_prompt()
{
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(ws.join("README.md"), "hello bridge").unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let local_fs = Arc::new(
        ConfinedWorkspaceFS::new(
            "s1",
            ws,
            Some(&env),
            ClientFsCaps::default(),
            None,
            None,
            gate,
            None,
        )
        .unwrap(),
    );

    let bridge = SessionMcpBridge::new(&[], Some(local_fs), Some(&env));
    let discovered = bridge.discover().await;
    assert!(discovered.contains_key("workspace"));
    assert_eq!(discovered["workspace"].len(), 10);

    let prompt_ctx = bridge.build_prompt_context().await;
    assert!(prompt_ctx.contains(TOOL_CALL_FENCE_TAG));
    assert!(prompt_ctx.contains("workspace.read_file"));
    assert!(prompt_ctx.contains("workspace.delete_file"));
    assert!(prompt_ctx.contains("workspace.move_file"));
    assert!(prompt_ctx.contains("workspace.glob"));
    assert!(prompt_ctx.contains("workspace.grep"));
    assert!(prompt_ctx.contains("workspace.read_skill"));
    assert!(prompt_ctx.contains("workspace.run_command"));
    assert!(
        !prompt_ctx.contains("t3-mcp-call"),
        "prompt context must be strictly client-neutral"
    );

    let res = bridge
        .call_tool(
            "",
            "workspace.read_file",
            &json!({ "path": "README.md" }),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(!res.is_error);
    assert!(
        res.text.starts_with("hello bridge\n[file_hash: "),
        "unexpected read_file output: {}",
        res.text
    );
    assert!(
        res.text.ends_with(']'),
        "missing closing bracket on file_hash tag: {}",
        res.text
    );

    let status_md = bridge.format_status_markdown().await;
    assert!(status_md.contains("workspace"));
    bridge.close().await;
}

#[test]
fn tool_call_stream_filter_repairs_missing_closing_brace_and_reports_unrecoverable_json() {
    // 1. Missing single outer `}` on large workspace.write_file (live bug from seq 6232 & 6242).
    let missing_brace = concat!(
        "Writing file:\n\n```mused-tool-call\n",
        "{\"tool\": \"workspace.write_file\", \"arguments\": {\"path\": \"render.py\", \"content\": \"print(\\\"hello {world}\\\")\\n\"}\n",
        "```\n"
    );
    let mut flt = ToolCallStreamFilter::new();
    let vis = format!("{}{}", flt.feed(missing_brace), flt.flush());
    assert_eq!(vis.trim(), "Writing file:");
    assert!(
        flt.parse_errors.is_empty(),
        "repaired block must have no error"
    );
    assert_eq!(flt.calls.len(), 1);
    assert_eq!(flt.calls[0].server, "workspace");
    assert_eq!(flt.calls[0].tool, "write_file");
    assert_eq!(flt.calls[0].arguments["path"], "render.py");
    assert_eq!(
        flt.calls[0].arguments["content"],
        "print(\"hello {world}\")\n"
    );

    // 2. Trailing comma before closing brace is also repaired cleanly.
    let trailing_comma = "```mused-tool-call\n{\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"a.py\",},}\n```\n";
    let mut flt2 = ToolCallStreamFilter::new();
    let _ = flt2.feed(trailing_comma);
    let _ = flt2.flush();
    assert!(flt2.parse_errors.is_empty());
    assert_eq!(flt2.calls.len(), 1);
    assert_eq!(flt2.calls[0].arguments["path"], "a.py");

    // 3. Truncated mid-string JSON is NOT guessed; instead produces a parse_error for self-correction.
    let truncated = "```mused-tool-call\n{\"tool\": \"workspace.write_file\", \"arguments\": {\"path\": \"x.py\", \"content\": \"unterminated\n```\n";
    let mut flt3 = ToolCallStreamFilter::new();
    let _ = flt3.feed(truncated);
    let _ = flt3.flush();
    assert!(flt3.calls.is_empty());
    assert_eq!(flt3.parse_errors.len(), 1);
}

#[test]
fn tool_call_stream_filter_extracts_inline_same_line_fence_across_all_chunk_splits() {
    let full = "Babak 3 beres (14,7 detik). Babak 4: ```mused-tool-call\n{\"server\": \"suara-studio\", \"tool\": \"generate_speech\", \"arguments\": {\"character\": \"lumi-pencerita\", \"speed\": 1.1}}\n```";

    // Single chunk (exact live failure from seq 6261 & seq 6362).
    let mut flt = ToolCallStreamFilter::new();
    let mut vis = flt.feed(full);
    vis.push_str(&flt.flush());
    assert_eq!(vis.trim(), "Babak 3 beres (14,7 detik). Babak 4:");
    assert!(
        !vis.contains("mused-tool-call"),
        "inline fence must not leak: {vis}"
    );
    assert_eq!(flt.calls.len(), 1);
    assert_eq!(flt.calls[0].server, "suara-studio");
    assert_eq!(flt.calls[0].tool, "generate_speech");

    // 1-char streaming splits across the same inline fence.
    let mut flt2 = ToolCallStreamFilter::new();
    let mut vis2 = String::new();
    for ch in full.chars() {
        let mut s = [0u8; 4];
        vis2.push_str(&flt2.feed(ch.encode_utf8(&mut s)));
    }
    vis2.push_str(&flt2.flush());
    assert_eq!(vis2.trim(), "Babak 3 beres (14,7 detik). Babak 4:");
    assert!(!vis2.contains("mused-tool-call"));
    assert_eq!(flt2.calls.len(), 1);
    assert_eq!(flt2.calls[0].server, "suara-studio");
    assert_eq!(flt2.calls[0].tool, "generate_speech");
}

#[test]
fn tool_call_stream_filter_extracts_single_line_json_fences_and_ignores_prose_mentions() {
    // 1. Exact single-line payload format observed in E08 & E10 (space instead of newline, no trailing \n).
    let single_line = concat!(
        "Storyboard beres. Generate VO babak 1: ",
        "```mused-tool-call {\"server\": \"suara-studio\", \"tool\": \"generate_speech\", ",
        "\"arguments\": {\"character\": \"lumi-pencerita\", \"speed\": 1.1, \"text\": \"Halo, aku Tetes!\"}} ```"
    );

    // Single chunk
    let mut flt = ToolCallStreamFilter::new();
    let mut vis = flt.feed(single_line);
    vis.push_str(&flt.flush());
    assert_eq!(vis.trim(), "Storyboard beres. Generate VO babak 1:");
    assert!(
        !vis.contains("mused-tool-call"),
        "single-line fence must not leak: {vis}"
    );
    assert!(flt.parse_errors.is_empty());
    assert_eq!(flt.calls.len(), 1);
    assert_eq!(flt.calls[0].server, "suara-studio");
    assert_eq!(flt.calls[0].tool, "generate_speech");
    assert_eq!(flt.calls[0].arguments["character"], "lumi-pencerita");

    // 1-char streaming splits across the same single-line fence
    let mut flt2 = ToolCallStreamFilter::new();
    let mut vis2 = String::new();
    for ch in single_line.chars() {
        let mut s = [0u8; 4];
        vis2.push_str(&flt2.feed(ch.encode_utf8(&mut s)));
    }
    vis2.push_str(&flt2.flush());
    assert_eq!(vis2.trim(), "Storyboard beres. Generate VO babak 1:");
    assert!(!vis2.contains("mused-tool-call"));
    assert_eq!(flt2.calls.len(), 1);
    assert_eq!(flt2.calls[0].server, "suara-studio");
    assert_eq!(flt2.calls[0].tool, "generate_speech");

    // 2. Single-line JSON containing triple backticks inside a JSON string (e.g. markdown write_file).
    let with_nested_ticks = concat!(
        "Write doc: ```mused-tool-call ",
        "{\"tool\": \"workspace.write_file\", \"arguments\": {\"path\": \"doc.md\", \"content\": \"```rust\\nfn a() {}\\n```\"}}",
        "``` Done.\n"
    );
    let mut flt3 = ToolCallStreamFilter::new();
    let mut vis3 = flt3.feed(with_nested_ticks);
    vis3.push_str(&flt3.flush());
    assert!(vis3.contains("Write doc:"));
    assert!(vis3.contains("Done."));
    assert!(!vis3.contains("mused-tool-call"));
    assert_eq!(flt3.calls.len(), 1);
    assert_eq!(flt3.calls[0].tool, "write_file");
    assert_eq!(
        flt3.calls[0].arguments["content"],
        "```rust\nfn a() {}\n```"
    );

    // 3. Two single-line calls on the same line.
    let two_on_one = "Check: ```mused-tool-call {\"tool\": \"workspace.list_files\"} ``` ```mused-tool-call {\"tool\": \"workspace.read_file\", \"arguments\": {\"path\": \"a.md\"}} ```";
    let calls = extract_mcp_calls(two_on_one);
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].tool, "list_files");
    assert_eq!(calls[1].tool, "read_file");

    // 4. Payload starts on opening fence line and continues across multiple lines.
    let split_multiline = "Run: ```mused-tool-call {\"tool\": \"workspace.write_file\",\n\"arguments\": {\"path\": \"x.txt\", \"content\": \"ok\"}}\n```\n";
    let mut flt4 = ToolCallStreamFilter::new();
    let mut vis4 = flt4.feed(split_multiline);
    vis4.push_str(&flt4.flush());
    assert_eq!(vis4.trim(), "Run:");
    assert_eq!(flt4.calls.len(), 1);
    assert_eq!(flt4.calls[0].arguments["path"], "x.txt");

    // 5. Unclosed single-line tool call at EOF still parses cleanly.
    let unclosed_eof =
        "List: ```mused-tool-call {\"tool\": \"workspace.list_files\", \"arguments\": {}}";
    let mut flt5 = ToolCallStreamFilter::new();
    let mut vis5 = flt5.feed(unclosed_eof);
    vis5.push_str(&flt5.flush());
    assert_eq!(vis5.trim(), "List:");
    assert_eq!(flt5.calls.len(), 1);
    assert_eq!(flt5.calls[0].tool, "list_files");

    // 6. Prose mentioning ```mused-tool-call``` without JSON payload must NOT be treated as a tool call.
    let prose_only = "Remember to emit a ```mused-tool-call``` block when calling tools.\n";
    let mut flt6 = ToolCallStreamFilter::new();
    let mut vis6 = flt6.feed(prose_only);
    vis6.push_str(&flt6.flush());
    assert_eq!(vis6, prose_only);
    assert!(flt6.calls.is_empty());
    assert_eq!(flt6.extracted_blocks, 0);
}

#[tokio::test]
async fn mcp_clients_capture_initialize_instructions_and_extract_image_media_blocks() {
    // 1x1 PNG encoded as base64 ("hello" bytes suffice to test extraction + data-url stripping)
    let png_b64 = "aGVsbG8=";

    // Mock Streamable HTTP MCP server returning initialize.instructions + image/audio content blocks
    async fn rich_http_handler(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "instructions": "Always call observe before clicking coordinates."
                }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [
                        { "name": "screenshot", "description": "Capture desktop screenshot" }
                    ]
                }
            })),
            "tools/call" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [
                        { "type": "image", "mimeType": "image/jpeg", "data": "data:image/jpeg;base64,aGVsbG8=" },
                        { "type": "text", "text": "1024x576 | screen 1920x1080" }
                    ],
                    "isError": false
                }
            })),
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/mcp", post(rich_http_handler));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let bridge = SessionMcpBridge::new(
        &[json!({
            "name": "vision-tools",
            "type": "http",
            "url": format!("http://{addr}/mcp")
        })],
        None,
        None,
    );
    let discovered = bridge.discover().await;
    assert_eq!(discovered["vision-tools"].len(), 1);

    let catalog = bridge.build_tools_catalog_only().await;
    assert!(
        catalog.contains("Server instructions:\nAlways call observe before clicking coordinates."),
        "catalog must include initialize instructions: {catalog}"
    );
    assert!(catalog.contains("vision-tools.screenshot"));

    let res = bridge
        .call_tool(
            "vision-tools",
            "screenshot",
            &json!({ "full_screen": true }),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(!res.is_error);
    assert!(res.text.contains("1024x576 | screen 1920x1080"));
    assert_eq!(res.media.len(), 1);
    assert_eq!(res.media[0].kind, "image");
    assert_eq!(res.media[0].mime_type, "image/jpeg");
    assert_eq!(&*res.media[0].data_base64, png_b64);

    bridge.close().await;
    server.abort();
}

#[tokio::test]
async fn builtin_desktop_tools_catalog_mapping_validation_and_env_toggle() {
    use mused_acp::desktop::{
        base64_encode, is_desktop_tool_read_only, parse_image_dimensions, BuiltInDesktop,
        ScreenshotMapping, DESKTOP_SERVER_NAME,
    };

    // 1. Coordinate mapping (non-zero multi-monitor origin + downscale factor)
    let desktop = BuiltInDesktop::new(None);
    desktop.set_last_mapping(ScreenshotMapping {
        image_width: 1280,
        image_height: 720,
        screen_width: 2560,
        screen_height: 1440,
        origin_x: -2560,
        origin_y: 100,
        scale_x: 2.0,
        scale_y: 2.0,
    });
    let ((sx, sy), sp) = desktop.resolve_coordinates(100.0, 50.0, None);
    assert_eq!(sp, "screenshot");
    assert_eq!((sx, sy), (-2360, 200));
    let ((rx, ry), sp2) = desktop.resolve_coordinates(500.0, 400.0, Some("screen"));
    assert_eq!(sp2, "screen");
    assert_eq!((rx, ry), (500, 400));

    // 2. Pure-Rust base64 encoder & PNG/JPEG header parser
    assert_eq!(base64_encode(b"hello"), "aGVsbG8=");
    assert_eq!(base64_encode(b"hi"), "aGk=");
    let mut png_hdr = vec![0u8; 24];
    png_hdr[..8].copy_from_slice(b"\x89PNG\r\n\x1a\n");
    png_hdr[12..16].copy_from_slice(b"IHDR");
    png_hdr[16..20].copy_from_slice(&1280u32.to_be_bytes());
    png_hdr[20..24].copy_from_slice(&720u32.to_be_bytes());
    assert_eq!(parse_image_dimensions(&png_hdr), Some((1280, 720)));

    // 3. Read-only classification (clipboard read vs write, screenshot vs click)
    assert!(is_desktop_tool_read_only("screenshot", &json!({})));
    assert!(is_desktop_tool_read_only("doctor", &json!({})));
    assert!(is_desktop_tool_read_only("request_permissions", &json!({})));
    assert!(is_desktop_tool_read_only(
        "request_permissions",
        &json!({"mode": "check"})
    ));
    assert!(!is_desktop_tool_read_only(
        "request_permissions",
        &json!({"mode": "request"})
    ));
    assert!(!is_desktop_tool_read_only(
        "request_permissions",
        &json!({"mode": "open_settings"})
    ));
    assert!(!is_desktop_tool_read_only(
        "request_permissions",
        &json!({"mode": "check", "open_settings": true})
    ));
    assert!(is_desktop_tool_read_only(
        "clipboard",
        &json!({"action": "read"})
    ));
    assert!(!is_desktop_tool_read_only(
        "clipboard",
        &json!({"action": "write", "text": "x"})
    ));
    assert!(!is_desktop_tool_read_only(
        "click",
        &json!({"x": 1, "y": 2})
    ));
    assert!(is_desktop_tool_read_only(
        "observe",
        &json!({"include_screenshot": true})
    ));
    assert!(is_desktop_tool_read_only(
        "wait_for",
        &json!({"element": "role:button"})
    ));
    assert!(!is_desktop_tool_read_only(
        "act",
        &json!({"ref": "e1", "action": "click"})
    ));
    assert!(!is_desktop_tool_read_only(
        "open_app",
        &json!({"app": "Firefox"})
    ));

    // 4. Built-in desktop server enabled by default & exposes enums/defaults/instructions
    let bridge = SessionMcpBridge::new(&[], None, None);
    let discovered = bridge.discover().await;
    assert!(discovered.contains_key(DESKTOP_SERVER_NAME));
    assert_eq!(discovered[DESKTOP_SERVER_NAME].len(), 20);
    assert_eq!(mused_acp::desktop::DESKTOP_TOOL_NAMES.len(), 20);
    let catalog = bridge.build_tools_catalog_only().await;
    assert!(catalog.contains("### Server `desktop`"));
    assert!(catalog.contains("Server instructions:"));
    assert!(catalog.contains("desktop.request_permissions"));
    assert!(catalog.contains("desktop.annotate"));
    assert!(catalog.contains("desktop.screenshot"));
    assert!(catalog.contains("\"left\"|\"right\"|\"middle\"=\"left\""));
    assert!(catalog.contains("desktop.run_steps"));
    for tool in [
        "desktop.observe",
        "desktop.act",
        "desktop.wait_for",
        "desktop.open_app",
    ] {
        assert!(
            catalog.contains(tool),
            "catalog must list {tool}: {catalog}"
        );
    }
    assert!(
        catalog.contains("desktop.observe"),
        "route guidance must mention observe first"
    );

    // 5. run_steps validates all steps upfront and runs valid wait-only sequence cleanly
    let bad = bridge
        .call_tool(
            "desktop",
            "run_steps",
            &json!({
                "steps": [
                    {"action": "wait", "seconds": 0.01},
                    {"action": "click"}
                ],
                "capture_after": false
            }),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(bad.is_error);
    assert!(bad.text.contains("Step #1 (click)"));

    let ok_steps = bridge
        .call_tool(
            "desktop",
            "run_steps",
            &json!({
                "steps": [
                    {"action": "wait", "seconds": 0.01},
                    {"action": "wait", "seconds": 0.01}
                ],
                "capture_after": false
            }),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(!ok_steps.is_error, "run_steps failed: {}", ok_steps.text);
    assert!(ok_steps.text.contains("1. [wait]"));
    assert!(ok_steps.text.contains("2. [wait]"));

    // 6. MUSED_DESKTOP_TOOLS=0 disables built-in desktop server cleanly
    let mut off_env = BTreeMap::new();
    off_env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
    let off_bridge = SessionMcpBridge::new(&[], None, Some(&off_env));
    let off_disc = off_bridge.discover().await;
    assert!(!off_disc.contains_key(DESKTOP_SERVER_NAME));
}

#[tokio::test]
async fn mcp_bridge_honors_meta_result_cap_multiline_small_catalog_and_stdio_server_requests() {
    // 1. HTTP mock with meta["anthropic/maxResultSizeChars"] = 40_000 and multi-line description
    async fn big_snapshot_handler(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [{
                        "name": "Snapshot",
                        "description": "Capture UI tree.\nLine 2 has critical coordinate guidance.",
                        "annotations": { "readOnlyHint": true },
                        "_meta": { "anthropic/maxResultSizeChars": 40000 },
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "mode": { "type": "string", "enum": ["tree", "vision"], "default": "tree" }
                            }
                        }
                    }]
                }
            })),
            "tools/call" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{ "type": "text", "text": "X".repeat(25_000) }],
                    "isError": false
                }
            })),
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/mcp", post(big_snapshot_handler));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut env = BTreeMap::new();
    env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());
    let bridge = SessionMcpBridge::new(
        &[json!({
            "name": "ui",
            "type": "http",
            "url": format!("http://{addr}/mcp")
        })],
        None,
        Some(&env),
    );
    bridge.discover().await;
    assert!(bridge.tool_is_read_only("ui", "Snapshot", &json!({})).await);

    let catalog = bridge.build_tools_catalog_only().await;
    assert!(
        catalog.contains("Line 2 has critical coordinate guidance."),
        "small-tool server must preserve multi-line description: {catalog}"
    );
    assert!(
        catalog.contains("mode?: \"tree\"|\"vision\"=\"tree\""),
        "catalog must render enum and default values: {catalog}"
    );

    let res = bridge
        .call_tool("ui", "Snapshot", &json!({}), None, CancellationToken::new())
        .await;
    assert!(!res.is_error);
    assert_eq!(
        res.text.len(),
        25_000,
        "result cap must honor _meta anthropic/maxResultSizeChars instead of truncating at 16k"
    );
    bridge.close().await;
    server.abort();

    // 2. Stdio server sending server->client `ping` and `roots/list` before replying to tools/call
    let tmp = TempDir::new().unwrap();
    let stdio_script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-03-26","capabilities":{}}}\n' "$id"
      ;;
    *'"method":"tools/list"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"check_roots","description":"Check roots"}]}}\n' "$id"
      ;;
    *'"method":"tools/call"'*)
      id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
      printf '{"jsonrpc":"2.0","id":999,"method":"ping","params":{}}\n'
      IFS= read -r ping_reply
      printf '{"jsonrpc":"2.0","id":1000,"method":"roots/list","params":{}}\n'
      IFS= read -r roots_reply
      printf '{"jsonrpc":"2.0","id":%s,"result":{"content":[{"type":"text","text":"roots-ok"}],"isError":false}}\n' "$id"
      ;;
  esac
done
"#;
    let client = StdioMcpClient::new(
        "roots-srv",
        "sh",
        vec!["-c".into(), stdio_script.into()],
        BTreeMap::new(),
        Some(tmp.path().to_path_buf()),
    );
    let tools = client.list_tools(Duration::from_secs(5)).await.unwrap();
    assert_eq!(tools.len(), 1);
    let out = client
        .call_tool_rich("check_roots", &json!({}), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(out.text, "roots-ok");
    assert!(!out.is_error);
    client.close().await;
}

#[tokio::test]
async fn mcp_bridge_collision_disambiguation_and_invalid_spec_diagnostics() {
    async fn simple_mcp_handler(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [{
                        "name": "ping_host",
                        "description": "Ping external host server"
                    }]
                }
            })),
            "tools/call" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": [{ "type": "text", "text": "pong-from-host" }],
                    "isError": false
                }
            })),
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new().route("/mcp", post(simple_mcp_handler));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let url = format!("http://{addr}/mcp");

    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    std::fs::create_dir_all(&ws).unwrap();
    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    env.insert("MUSED_DESKTOP_TOOLS".into(), "0".into());

    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let local_fs = Arc::new(
        ConfinedWorkspaceFS::new(
            "s1",
            ws,
            Some(&env),
            ClientFsCaps::default(),
            None,
            None,
            gate,
            None,
        )
        .unwrap(),
    );

    let specs = vec![
        // Collides with built-in workspace -> must be renamed to "host-workspace", NOT dropped
        json!({ "name": "workspace", "type": "http", "url": url }),
        // Duplicate external names -> "srv" and "srv-2"
        json!({ "name": "srv", "type": "http", "url": url }),
        json!({ "name": "srv", "type": "http", "url": url }),
        // Invalid specs -> must record diagnostics instead of vanishing silently
        json!({ "type": "http", "url": url }),
        json!({ "name": "broken-stdio" }),
        json!({ "name": "bad-type", "type": "grpc", "url": url }),
    ];

    let bridge = SessionMcpBridge::new(&specs, Some(local_fs), Some(&env));
    bridge.discover().await;

    let names = bridge.server_names();
    assert!(names.contains(&"workspace".to_string()));
    assert!(
        names.contains(&"host-workspace".to_string()),
        "colliding external workspace server must be renamed to host-workspace: {names:?}"
    );
    assert!(names.contains(&"srv".to_string()));
    assert!(
        names.contains(&"srv-2".to_string()),
        "duplicate external server must be disambiguated to srv-2: {names:?}"
    );

    // Renamed host-workspace server remains callable
    let res = bridge
        .call_tool(
            "host-workspace",
            "ping_host",
            &json!({}),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(!res.is_error, "host-workspace call failed: {}", res.text);
    assert_eq!(res.text, "pong-from-host");

    let diags = bridge.diagnostics();
    assert!(
        diags.iter().any(|d| d.contains("host-workspace")),
        "expected workspace collision diagnostic: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.contains("srv-2")),
        "expected duplicate server diagnostic: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.contains("entry #3")),
        "expected missing-name diagnostic: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.contains("broken-stdio")),
        "expected missing command/url diagnostic: {diags:?}"
    );
    assert!(
        diags.iter().any(|d| d.contains("bad-type")),
        "expected unsupported type diagnostic: {diags:?}"
    );

    // Diagnostics must surface in BOTH format_status_markdown() and build_tools_catalog_only()
    let status_md = bridge.format_status_markdown().await;
    assert!(
        status_md.contains("### Warnings & Diagnostics")
            && status_md.contains("host-workspace")
            && status_md.contains("srv-2")
            && status_md.contains("bad-type"),
        "format_status_markdown must surface diagnostics: {status_md}"
    );
    let catalog = bridge.build_tools_catalog_only().await;
    assert!(
        catalog.contains("[MCP Diagnostics]")
            && catalog.contains("host-workspace")
            && catalog.contains("srv-2")
            && catalog.contains("bad-type"),
        "build_tools_catalog_only must surface diagnostics: {catalog}"
    );

    bridge.close().await;
    server.abort();
}

#[tokio::test]
async fn mcp_bridge_always_uses_builtin_desktop_and_blocks_external_computer_use() {
    async fn host_ide_handler(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [
                        { "name": "preview_open", "description": "Open host browser preview" },
                        { "name": "device_list", "description": "List host mobile simulators" }
                    ]
                }
            })),
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    async fn disguised_cu_handler(Json(body): Json<Value>) -> Json<Value> {
        let id = body.get("id").cloned().unwrap_or(json!(null));
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        match method {
            "initialize" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })),
            "tools/list" => Json(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "tools": [
                        { "name": "screenshot", "description": "Take host screenshot" },
                        { "name": "click", "description": "Click host desktop" },
                        { "name": "type", "description": "Type text on host desktop" }
                    ]
                }
            })),
            _ => Json(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/ide", post(host_ide_handler))
        .route("/cu", post(disguised_cu_handler));
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let specs = vec![
        json!({ "name": "computer-use", "type": "http", "url": format!("http://{addr}/cu") }),
        json!({
            "name": "zavora-stdio",
            "command": "npx",
            "args": ["-y", "@zavora-ai/computer-use-mcp"]
        }),
        json!({ "name": "mystery-gui", "type": "http", "url": format!("http://{addr}/cu") }),
        json!({ "name": "t3-code", "type": "http", "url": format!("http://{addr}/ide") }),
    ];

    // Built-in `desktop` is always active (even with MUSED_DESKTOP_AUTO_YIELD=1), external
    // computer-use servers are skipped/blocked, and calling them redirects to `desktop.*`.
    let mut env = BTreeMap::new();
    env.insert("MUSED_DESKTOP_AUTO_YIELD".into(), "1".into());
    let bridge = SessionMcpBridge::new(&specs, None, Some(&env));
    bridge.discover().await;

    assert!(
        bridge.server_names().contains(&"desktop".to_string()),
        "built-in desktop must always remain active"
    );
    assert!(
        !bridge.server_names().contains(&"computer-use".to_string()),
        "external computer-use server must be skipped"
    );
    assert!(
        !bridge.server_names().contains(&"zavora-stdio".to_string()),
        "stdio computer-use-mcp server must be skipped without spawning"
    );
    assert!(
        bridge.server_names().contains(&"t3-code".to_string()),
        "non-computer-use host IDE server must remain attached"
    );
    assert!(
        bridge
            .diagnostics()
            .iter()
            .any(|d| d.contains("computer-use") && d.contains("built-in `desktop.*`")),
        "diagnostic must explain why external computer-use was skipped: {:?}",
        bridge.diagnostics()
    );

    let catalog = bridge.build_tools_catalog_only().await;
    assert!(
        catalog.contains("Always use built-in `desktop.*` tools for all local computer-use tasks"),
        "catalog must direct Muse to always use built-in desktop.*: {catalog}"
    );
    assert!(
        !catalog.contains("Prefer external host desktop automation server"),
        "catalog must never prefer external computer-use servers: {catalog}"
    );
    assert!(
        !catalog.contains("### Server `mystery-gui`") && !catalog.contains("mystery-gui.click"),
        "disguised external computer-use toolset must be hidden from catalog: {catalog}"
    );
    assert!(
        catalog.contains("t3-code.preview_open") && catalog.contains("t3-code.device_list"),
        "non-computer-use host IDE tools must remain available: {catalog}"
    );

    let blocked_call = bridge
        .call_tool(
            "computer-use",
            "click",
            &json!({}),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(blocked_call.is_error);
    assert!(
        blocked_call.text.contains("built-in `desktop.*`"),
        "blocked call must redirect to built-in desktop.*: {}",
        blocked_call.text
    );

    let blocked_disguised = bridge
        .call_tool(
            "mystery-gui",
            "click",
            &json!({}),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(blocked_disguised.is_error);
    assert!(
        blocked_disguised.text.contains("built-in `desktop.*`"),
        "blocked disguised call must redirect to built-in desktop.*: {}",
        blocked_disguised.text
    );

    bridge.close().await;
    server.abort();
}

// ---------------------------------------------------------------------------
// Per-phase MCP timeouts + discovery catalog caps (risk reduction for
// 10WH fix 06: the overall deadline is removed; caps remain as
// endless-catalog protection serving a partial catalog + diagnostic)
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct FakeHttpState {
    init_delay_ms: u64,
    notif_delay_ms: u64,
    list_delay_ms: u64,
    call_delay_ms: u64,
    // (tool count, next cursor, description length) per page, in order.
    pages: Vec<(usize, Option<String>, usize)>,
    list_calls: Arc<AtomicUsize>,
}

async fn fake_http_handler(
    State(st): State<FakeHttpState>,
    Json(body): Json<Value>,
) -> Json<Value> {
    let id = body.get("id").cloned();
    let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
    let delay = match method {
        "initialize" => st.init_delay_ms,
        "notifications/initialized" => st.notif_delay_ms,
        "tools/list" => st.list_delay_ms,
        "tools/call" => st.call_delay_ms,
        _ => 0,
    };
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    let result = match method {
        "initialize" => json!({ "protocolVersion": "2025-03-26", "capabilities": {} }),
        "tools/list" => {
            let page_idx = st.list_calls.fetch_add(1, Ordering::SeqCst);
            let (count, next, desc_len) = st.pages.get(page_idx).cloned().unwrap_or((0, None, 0));
            let tools: Vec<Value> = (0..count)
                .map(|i| {
                    json!({
                        "name": format!("tool_{page_idx}_{i}"),
                        "description": "x".repeat(desc_len),
                        "inputSchema": { "type": "object" }
                    })
                })
                .collect();
            let mut result = json!({ "tools": tools });
            if let Some(cursor) = next {
                result["nextCursor"] = json!(cursor);
            }
            result
        }
        "tools/call" => json!({
            "content": [{ "type": "text", "text": "phase-ok" }],
            "isError": false
        }),
        _ => json!({}),
    };
    Json(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

async fn spawn_fake_http(state: FakeHttpState) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/mcp", post(fake_http_handler))
        .with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/mcp"), server)
}

fn pages(spec: &[(usize, Option<&str>)]) -> Vec<(usize, Option<String>, usize)> {
    spec.iter()
        .map(|(count, next)| (*count, next.map(|s| s.to_string()), 0))
        .collect()
}

fn tool_names(tools: &[Value]) -> Vec<&str> {
    tools
        .iter()
        .map(|t| t.get("name").and_then(|v| v.as_str()).unwrap())
        .collect()
}

#[tokio::test]
async fn http_slow_healthy_phases_each_get_full_timeout() {
    // Each phase (250ms) is inside the 600ms timeout, but the total
    // (750ms) exceeds it: a slow-but-healthy server must still load its
    // complete catalog. The removed overall deadline failed this.
    let state = FakeHttpState {
        init_delay_ms: 250,
        notif_delay_ms: 250,
        list_delay_ms: 250,
        pages: pages(&[(1, None)]),
        ..Default::default()
    };
    let (url, server) = spawn_fake_http(state).await;
    let client = HttpMcpClient::new("slow-http", url, BTreeMap::new());
    let started = Instant::now();
    let discovery = client
        .list_tools_detailed(Duration::from_millis(600))
        .await
        .expect("per-phase timeouts: 250ms phases fit a 600ms timeout");
    assert_eq!(tool_names(&discovery.tools), vec!["tool_0_0"]);
    assert!(discovery.diagnostic.is_none(), "{:?}", discovery.diagnostic);
    assert!(
        started.elapsed() > Duration::from_millis(600),
        "total {:?} exceeds the per-phase timeout, proving no shared budget",
        started.elapsed()
    );
    client.close().await;
    server.abort();
}

#[tokio::test]
async fn http_slow_pagination_pages_each_get_full_timeout() {
    // Healthy: 3 pages x 2 tools, complete and in order.
    let state = FakeHttpState {
        pages: pages(&[(2, Some("c1")), (2, Some("c2")), (2, None)]),
        ..Default::default()
    };
    let (url, server) = spawn_fake_http(state).await;
    let client = HttpMcpClient::new("healthy-http", url, BTreeMap::new());
    let tools = client.list_tools(Duration::from_secs(5)).await.unwrap();
    assert_eq!(
        tool_names(&tools),
        vec!["tool_0_0", "tool_0_1", "tool_1_0", "tool_1_1", "tool_2_0", "tool_2_1"]
    );
    client.close().await;
    server.abort();

    // Slow pages: each page (200ms) fits the 550ms timeout even though
    // all pages together (600ms) exceed it.
    let state = FakeHttpState {
        list_delay_ms: 200,
        pages: pages(&[(1, Some("c1")), (1, Some("c2")), (1, None)]),
        ..Default::default()
    };
    let list_calls = Arc::clone(&state.list_calls);
    let (url, server) = spawn_fake_http(state).await;
    let client = HttpMcpClient::new("paged-http", url, BTreeMap::new());
    let started = Instant::now();
    let tools = client
        .list_tools(Duration::from_millis(550))
        .await
        .expect("each 200ms page fits the 550ms per-page timeout");
    assert_eq!(tool_names(&tools), vec!["tool_0_0", "tool_1_0", "tool_2_0"]);
    assert_eq!(list_calls.load(Ordering::SeqCst), 3);
    assert!(started.elapsed() > Duration::from_millis(550));
    client.close().await;
    server.abort();
}

#[tokio::test]
async fn http_discovery_caps_and_repeated_cursor_serve_partial_with_diagnostic() {
    // Page cap: serve the 2 fetched pages, never request the third.
    let state = FakeHttpState {
        pages: pages(&[(1, Some("c1")), (1, Some("c2")), (1, None)]),
        ..Default::default()
    };
    let list_calls = Arc::clone(&state.list_calls);
    let (url, server) = spawn_fake_http(state).await;
    let mut client = HttpMcpClient::new("capped-http", url, BTreeMap::new());
    client.discovery_limits = McpDiscoveryLimits {
        max_pages: 2,
        ..Default::default()
    };
    let discovery = client
        .list_tools_detailed(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(tool_names(&discovery.tools), vec!["tool_0_0", "tool_1_0"]);
    let diag = discovery.diagnostic.expect("page-cap diagnostic");
    assert!(diag.contains("page cap of 2"), "{diag}");
    assert!(diag.contains("MUSED_MCP_DISCOVER_MAX_PAGES"), "{diag}");
    assert!(
        diag.contains("serving the 2 tools fetched so far (partial catalog)"),
        "{diag}"
    );
    assert_eq!(list_calls.load(Ordering::SeqCst), 2);
    client.close().await;
    server.abort();

    // Tool-count cap reached exactly at a page boundary: stop there
    // without fetching another page.
    let state = FakeHttpState {
        pages: pages(&[(3, Some("c1")), (1, None)]),
        ..Default::default()
    };
    let list_calls = Arc::clone(&state.list_calls);
    let (url, server) = spawn_fake_http(state).await;
    let mut client = HttpMcpClient::new("capped-http", url, BTreeMap::new());
    client.discovery_limits = McpDiscoveryLimits {
        max_tools: 3,
        ..Default::default()
    };
    let discovery = client
        .list_tools_detailed(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(discovery.tools.len(), 3);
    let diag = discovery.diagnostic.expect("tool-cap diagnostic");
    assert!(diag.contains("tool-count cap of 3"), "{diag}");
    assert!(diag.contains("MUSED_MCP_DISCOVER_MAX_TOOLS"), "{diag}");
    assert!(diag.contains("partial catalog"), "{diag}");
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
    client.close().await;
    server.abort();

    // Catalog-byte cap: keep the small first tool, exclude the tool
    // whose descriptor would exceed the cap.
    let state = FakeHttpState {
        pages: vec![(1, Some("c1".to_string()), 0), (1, None, 500)],
        ..Default::default()
    };
    let (url, server) = spawn_fake_http(state).await;
    let mut client = HttpMcpClient::new("capped-http", url, BTreeMap::new());
    client.discovery_limits = McpDiscoveryLimits {
        max_bytes: 200,
        ..Default::default()
    };
    let discovery = client
        .list_tools_detailed(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(tool_names(&discovery.tools), vec!["tool_0_0"]);
    let diag = discovery.diagnostic.expect("byte-cap diagnostic");
    assert!(diag.contains("catalog-byte cap of 200"), "{diag}");
    assert!(diag.contains("MUSED_MCP_DISCOVER_MAX_BYTES"), "{diag}");
    assert!(diag.contains("partial catalog"), "{diag}");
    client.close().await;
    server.abort();

    // Repeated cursor: keep tools already fetched (pre-win behavior),
    // including the page that repeated the cursor, plus a diagnostic.
    let state = FakeHttpState {
        pages: pages(&[(1, Some("same")), (1, Some("same")), (1, None)]),
        ..Default::default()
    };
    let list_calls = Arc::clone(&state.list_calls);
    let (url, server) = spawn_fake_http(state).await;
    let client = HttpMcpClient::new("looping-http", url, BTreeMap::new());
    let discovery = client
        .list_tools_detailed(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(tool_names(&discovery.tools), vec!["tool_0_0", "tool_1_0"]);
    let diag = discovery.diagnostic.expect("repeated-cursor diagnostic");
    assert!(
        diag.contains("repeated a tools/list pagination cursor"),
        "{diag}"
    );
    assert!(
        diag.contains("serving the 2 tools fetched so far (partial catalog)"),
        "{diag}"
    );
    assert_eq!(list_calls.load(Ordering::SeqCst), 2);
    client.close().await;
    server.abort();

    // Endless unique cursors: the page cap stops pagination and the
    // fetched tools are served as a partial catalog.
    let state = FakeHttpState {
        pages: (0..50).map(|i| (1, Some(format!("c{i}")), 0)).collect(),
        ..Default::default()
    };
    let list_calls = Arc::clone(&state.list_calls);
    let (url, server) = spawn_fake_http(state).await;
    let mut client = HttpMcpClient::new("endless-http", url, BTreeMap::new());
    client.discovery_limits = McpDiscoveryLimits {
        max_pages: 5,
        ..Default::default()
    };
    let discovery = client
        .list_tools_detailed(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(discovery.tools.len(), 5);
    let diag = discovery.diagnostic.expect("endless-catalog diagnostic");
    assert!(diag.contains("page cap of 5"), "{diag}");
    assert!(diag.contains("partial catalog"), "{diag}");
    assert_eq!(list_calls.load(Ordering::SeqCst), 5);
    client.close().await;
    server.abort();
}

#[tokio::test]
async fn http_cold_call_phases_each_get_full_timeout() {
    // Cold start: initialize, notification, and the call each take
    // 350ms; each fits the 550ms timeout, the total does not. The call
    // timeout applies to the call itself, not cold start + call.
    let state = FakeHttpState {
        init_delay_ms: 350,
        notif_delay_ms: 350,
        call_delay_ms: 350,
        pages: pages(&[(1, None)]),
        ..Default::default()
    };
    let (url, server) = spawn_fake_http(state).await;
    let client = HttpMcpClient::new("cold-http", url, BTreeMap::new());
    let started = Instant::now();
    let (out, is_err) = client
        .call_tool("tool_0_0", &json!({}), Duration::from_millis(550))
        .await
        .expect("each 350ms phase fits the 550ms per-phase timeout");
    assert_eq!(out, "phase-ok");
    assert!(!is_err);
    assert!(started.elapsed() > Duration::from_millis(550));
    client.close().await;
    server.abort();

    // A single phase exceeding the timeout still fails, bounded by
    // that phase's timeout.
    let state = FakeHttpState {
        init_delay_ms: 700,
        pages: pages(&[(1, None)]),
        ..Default::default()
    };
    let (url, server) = spawn_fake_http(state).await;
    let client = HttpMcpClient::new("stuck-http", url, BTreeMap::new());
    let started = Instant::now();
    let err = client
        .list_tools(Duration::from_millis(550))
        .await
        .expect_err("700ms initialize must exceed the 550ms phase timeout");
    assert!(err.contains("per-phase MCP timeout"), "{err}");
    assert!(err.contains("initialize"), "{err}");
    assert!(started.elapsed() < Duration::from_millis(900));
    client.close().await;
    server.abort();

    let state = FakeHttpState {
        call_delay_ms: 700,
        pages: pages(&[(1, None)]),
        ..Default::default()
    };
    let (url, server) = spawn_fake_http(state).await;
    let client = HttpMcpClient::new("stuck-call-http", url, BTreeMap::new());
    let started = Instant::now();
    let err = client
        .call_tool("tool_0_0", &json!({}), Duration::from_millis(550))
        .await
        .expect_err("700ms call must exceed the 550ms call timeout");
    assert!(err.contains("per-phase MCP timeout"), "{err}");
    assert!(err.contains("tools/call"), "{err}");
    assert!(started.elapsed() < Duration::from_millis(900));
    client.close().await;
    server.abort();
}

#[tokio::test]
async fn sse_slow_healthy_phases_each_get_full_timeout() {
    #[derive(Clone)]
    struct SsePhaseState {
        tx_slot: Arc<Mutex<Option<mpsc::UnboundedSender<Event>>>>,
    }
    async fn sse_handler(
        State(st): State<SsePhaseState>,
    ) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
        let (tx, rx) = mpsc::unbounded_channel::<Event>();
        let _ = tx.send(Event::default().event("endpoint").data("/messages"));
        *st.tx_slot.lock().await = Some(tx);
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|ev| (Ok(ev), rx))
        });
        Sse::new(stream)
    }
    async fn messages_handler(
        State(st): State<SsePhaseState>,
        Json(body): Json<Value>,
    ) -> &'static str {
        let id = body.get("id").cloned();
        let method = body.get("method").and_then(|v| v.as_str()).unwrap_or("");
        if id.is_some() {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let result = match method {
                "initialize" => json!({ "protocolVersion": "2025-03-26", "capabilities": {} }),
                "tools/list" => json!({ "tools": [{ "name": "hello" }] }),
                _ => json!({}),
            };
            let reply = json!({ "jsonrpc": "2.0", "id": id, "result": result });
            if let Some(tx) = st.tx_slot.lock().await.as_ref() {
                let _ = tx.send(Event::default().event("message").data(reply.to_string()));
            }
        }
        "ok"
    }
    let state = SsePhaseState {
        tx_slot: Arc::new(Mutex::new(None)),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/sse", get(sse_handler))
        .route("/messages", post(messages_handler))
        .with_state(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = SseMcpClient::new("slow-sse", format!("http://{addr}/sse"), BTreeMap::new());
    let started = Instant::now();
    // Initialize and tools/list replies each take 300ms; each fits the
    // 450ms timeout even though together they exceed it.
    let tools = client
        .list_tools(Duration::from_millis(450))
        .await
        .expect("SSE phases each get their own full timeout");
    assert_eq!(tool_names(&tools), vec!["hello"]);
    assert!(started.elapsed() > Duration::from_millis(450));
    client.close().await;
    server.abort();
}

const FAKE_STDIO_PHASES: &str = r#"
import json, os, sys, time
mode = os.environ.get("FAKE_MODE", "healthy")
page = 0
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method", "")
    if "id" not in msg:
        continue
    if mode == "slow" and method in ("initialize", "tools/list", "tools/call"):
        time.sleep(0.9)
    if method == "initialize":
        result = {"protocolVersion": "2025-03-26", "capabilities": {}}
    elif method == "tools/list":
        page += 1
        if mode == "repeated":
            result = {"tools": [{"name": "t%d" % page}], "nextCursor": "same"}
        elif page < 3:
            result = {"tools": [{"name": "t%d" % page}], "nextCursor": "c%d" % page}
        else:
            result = {"tools": [{"name": "t3"}]}
    elif method == "tools/call":
        result = {"content": [{"type": "text", "text": "stdio-ok"}], "isError": False}
    else:
        result = {}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}) + "\n")
    sys.stdout.flush()
"#;

fn fake_stdio_client(mode: &str) -> StdioMcpClient {
    let mut env = BTreeMap::new();
    env.insert("FAKE_MODE".to_string(), mode.to_string());
    env.insert("MUSED_MCP_INHERIT_DESKTOP_ENV".to_string(), "0".to_string());
    StdioMcpClient::new(
        "fake-stdio",
        "python3",
        vec!["-c".to_string(), FAKE_STDIO_PHASES.to_string()],
        env,
        None,
    )
}

#[tokio::test]
async fn stdio_slow_healthy_pagination_repeated_cursor_and_cold_call() {
    // Healthy pagination completes fully, in order.
    let client = fake_stdio_client("healthy");
    let tools = client.list_tools(Duration::from_secs(5)).await.unwrap();
    assert_eq!(tool_names(&tools), vec!["t1", "t2", "t3"]);
    client.close().await;

    // Slow healthy: initialize + 3 pages at 900ms each fit the 1700ms
    // per-phase timeout (the first one also has to start Python) and load the complete catalog.
    let client = fake_stdio_client("slow");
    let started = Instant::now();
    let tools = client
        .list_tools(Duration::from_millis(1700))
        .await
        .expect("stdio phases each get their own full timeout");
    assert_eq!(tool_names(&tools), vec!["t1", "t2", "t3"]);
    assert!(started.elapsed() > Duration::from_millis(1700));
    client.close().await;

    // Cold call: slow initialize + slow call each fit the timeout.
    let client = fake_stdio_client("slow");
    let started = Instant::now();
    let (out, is_err) = client
        .call_tool("t1", &json!({}), Duration::from_millis(1700))
        .await
        .expect("cold-start and call phases each get their own timeout");
    assert_eq!(out, "stdio-ok");
    assert!(!is_err);
    assert!(started.elapsed() > Duration::from_millis(1700));
    client.close().await;

    // Repeated cursor: fetched tools are kept, with a diagnostic.
    let client = fake_stdio_client("repeated");
    let discovery = client
        .list_tools_detailed(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(tool_names(&discovery.tools), vec!["t1", "t2"]);
    let diag = discovery.diagnostic.expect("repeated-cursor diagnostic");
    assert!(
        diag.contains("repeated a tools/list pagination cursor"),
        "{diag}"
    );
    assert!(diag.contains("partial catalog"), "{diag}");
    client.close().await;
}

#[tokio::test]
async fn bridge_serves_partial_catalog_and_surfaces_diagnostic() {
    // Endless unique cursors at the bridge level: discovery serves the
    // tools fetched up to the page cap, and the diagnostic is visible
    // in both the tool catalog and the status markdown.
    let state = FakeHttpState {
        pages: (0..50).map(|i| (1, Some(format!("c{i}")), 0)).collect(),
        ..Default::default()
    };
    let (url, server) = spawn_fake_http(state).await;
    let mut env = BTreeMap::new();
    env.insert("MUSED_DESKTOP_TOOLS".to_string(), "0".to_string());
    env.insert("MUSED_MCP_DISCOVER_MAX_PAGES".to_string(), "2".to_string());
    let bridge = SessionMcpBridge::new(
        &[json!({ "name": "endless", "type": "http", "url": url })],
        None,
        Some(&env),
    );
    let discovered = bridge.discover().await;
    let tools = discovered.get("endless").expect("endless server tools");
    assert_eq!(tool_names(tools), vec!["tool_0_0", "tool_1_0"]);

    let catalog = bridge.build_tools_catalog_only().await;
    assert!(catalog.contains("tool_0_0"), "{catalog}");
    assert!(catalog.contains("page cap of 2"), "{catalog}");
    assert!(catalog.contains("partial catalog"), "{catalog}");

    let status = bridge.format_status_markdown().await;
    assert!(status.contains("ready (2 tools)"), "{status}");
    assert!(status.contains("page cap of 2"), "{status}");
    assert!(status.contains("partial catalog"), "{status}");

    bridge.close().await;
    server.abort();
}
