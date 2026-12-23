use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
    extract_mcp_calls, HttpMcpClient, McpClient, SessionMcpBridge, SseMcpClient, StdioMcpClient,
    ToolCallStreamFilter, TOOL_CALL_FENCE_TAG,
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
