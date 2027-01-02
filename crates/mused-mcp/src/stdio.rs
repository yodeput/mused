//! Newline-delimited JSON-RPC 2.0 MCP stdio transport (100% stdout purity).
//!
//! Requests are dispatched concurrently: each line runs in its own task so
//! a long tool call (for example `muse_wait_reply`) does not block later
//! `ping`/`tools/list` requests pipelined behind it, matching the HTTP
//! transport. A single writer task owns stdout and frames every response
//! as one line, so responses never interleave on the wire. Response order
//! may differ from request order, which JSON-RPC permits; every response
//! still carries its request id. Notifications produce no response.
//!
//! Ingress reads into a geometrically growing `BytesMut` (64 KiB read
//! cap) and splits complete lines out as refcounted `Bytes` slices, so
//! a megabyte attachment line moves to its task instead of being
//! cloned out of a reusable `String`. Egress encodes each response (newline included) into one
//! `Vec<u8>`; the writer drains already-queued responses into a 64 KiB
//! `BufWriter` and flushes once per batch, without adding any delay for
//! a lone response.

use std::future::Future;
use std::sync::Arc;

use bytes::{Buf, Bytes, BytesMut};
use mused_core::MusedError;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::protocol::{handle_jsonrpc_bytes_response, JsonRpcResponse};
use crate::tools::McpToolRegistry;

/// Bounded so a client that stops reading stdout applies backpressure to
/// request tasks instead of letting encoded responses pile up unbounded.
const RESPONSE_QUEUE_CAPACITY: usize = 64;
const IO_BUFFER_CAPACITY: usize = 64 * 1024;
/// Upper bound on one writer batch: already-queued responses only, so
/// batching never delays a response that arrives on its own.
const WRITER_BATCH_MAX_LINES: usize = 64;
const WRITER_BATCH_MAX_BYTES: usize = 1024 * 1024;

/// Run the MCP stdio JSON-RPC loop over process stdin/stdout.
pub async fn serve_stdio(registry: Arc<McpToolRegistry>) -> Result<(), MusedError> {
    serve_stdio_io(registry, tokio::io::stdin(), tokio::io::stdout()).await
}

/// Run the MCP stdio JSON-RPC loop over arbitrary async streams (used by tests).
///
/// The writer is moved into the single writer task, hence `Send + 'static`.
pub async fn serve_stdio_io<R, W>(
    registry: Arc<McpToolRegistry>,
    reader: R,
    writer: W,
) -> Result<(), MusedError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
{
    serve_stdio_with_handler(reader, writer, move |line: Bytes| {
        let registry = Arc::clone(&registry);
        async move { handle_jsonrpc_bytes_response(&registry, &line).await }
    })
    .await
}

/// Concurrent dispatch loop, generic over the per-line handler so tests can
/// inject a slow fake instead of a real tool call.
async fn serve_stdio_with_handler<R, W, F, Fut>(
    mut reader: R,
    writer: W,
    handler: F,
) -> Result<(), MusedError>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
    F: Fn(Bytes) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<JsonRpcResponse>> + Send + 'static,
{
    let handler = Arc::new(handler);
    let (response_tx, mut response_rx) = mpsc::channel::<Vec<u8>>(RESPONSE_QUEUE_CAPACITY);

    // The only task that touches stdout: whole lines only, one flush per
    // batch of already-queued responses.
    let writer_task = tokio::spawn(async move {
        let mut writer = BufWriter::with_capacity(IO_BUFFER_CAPACITY, writer);
        while let Some(first) = response_rx.recv().await {
            let mut batch_bytes = first.len();
            writer.write_all(&first).await?;
            let mut lines = 1;
            while lines < WRITER_BATCH_MAX_LINES && batch_bytes < WRITER_BATCH_MAX_BYTES {
                match response_rx.try_recv() {
                    Ok(line) => {
                        batch_bytes += line.len();
                        lines += 1;
                        writer.write_all(&line).await?;
                    }
                    Err(_) => break,
                }
            }
            writer.flush().await?;
        }
        writer.flush().await?;
        Ok::<(), std::io::Error>(())
    });

    let mut tasks = JoinSet::new();
    let mut read_error: Option<MusedError> = None;
    let mut task_error: Option<MusedError> = None;
    // Accumulation buffer for the current partial line plus at most one
    // read chunk of complete lines. Reads are capped at 64 KiB and the
    // buffer grows geometrically, so splitting lines out (which shares
    // the allocation with the dispatched line) never makes a later
    // reserve copy more than the bounded remainder, and a megabyte
    // line is copied O(n) overall on realloc instead of cloned.
    let mut buf = BytesMut::with_capacity(IO_BUFFER_CAPACITY);
    let mut scanned = 0usize;
    // Largest line seen (capped): after a large line splits out, the
    // remainder is small but the allocation is shared with the
    // dispatched line, so growing it would copy the partial next line
    // at every doubling. A fresh buffer sized to the hint lets the
    // next large line accumulate with no reserve copies at all.
    let mut line_hint = 0usize;
    'read: loop {
        // Stdout is gone (broken pipe): stop reading new requests instead
        // of running tools whose responses cannot be delivered.
        if writer_task.is_finished() {
            break;
        }
        if buf.capacity() - buf.len() < 8 * 1024 {
            if buf.len() <= IO_BUFFER_CAPACITY && line_hint > IO_BUFFER_CAPACITY {
                let mut next = BytesMut::with_capacity(line_hint + IO_BUFFER_CAPACITY);
                next.extend_from_slice(&buf);
                buf = next;
            } else {
                buf.reserve(buf.len().clamp(IO_BUFFER_CAPACITY, 4 * 1024 * 1024));
            }
        }
        let read_result = (&mut reader)
            .take(IO_BUFFER_CAPACITY as u64)
            .read_buf(&mut buf)
            .await;
        match read_result {
            Ok(0) => {
                // A final line without a trailing newline is still a
                // request, exactly as `read_line` delivered it.
                if !buf.is_empty() {
                    let line = std::mem::take(&mut buf).freeze();
                    match check_line(line) {
                        LineCheck::Dispatch(request) => {
                            spawn_request(&mut tasks, &handler, &response_tx, request);
                        }
                        LineCheck::Skip => {}
                        LineCheck::InvalidUtf8 => {
                            read_error = Some(invalid_utf8_error());
                        }
                    }
                }
                break;
            }
            Ok(_) => {}
            Err(e) => {
                read_error = Some(e.into());
                break;
            }
        }
        while let Some(offset) = memchr::memchr(b'\n', &buf[scanned..]) {
            let newline = scanned + offset;
            let line = buf.split_to(newline).freeze();
            buf.advance(1); // the newline itself
            scanned = 0;
            line_hint = line_hint.max(line.len().min(4 * 1024 * 1024));
            if line.len() > IO_BUFFER_CAPACITY && buf.len() <= IO_BUFFER_CAPACITY {
                // Remainder is at most one read chunk; move it to a
                // fresh hint-sized buffer now, before it grows into a
                // partial line that reserve would copy at each doubling.
                let mut next = BytesMut::with_capacity(line_hint + IO_BUFFER_CAPACITY);
                next.extend_from_slice(&buf);
                buf = next;
                scanned = 0;
            }
            match check_line(line) {
                LineCheck::Dispatch(request) => {
                    spawn_request(&mut tasks, &handler, &response_tx, request);
                }
                LineCheck::Skip => {}
                LineCheck::InvalidUtf8 => {
                    read_error = Some(invalid_utf8_error());
                    break 'read;
                }
            }
            // Reap finished tasks so a long-lived server does not retain
            // one completed handle per request it has ever served.
            while let Some(joined) = tasks.try_join_next() {
                record_task_error(joined, &mut task_error);
            }
            if writer_task.is_finished() {
                break 'read;
            }
        }
        scanned = buf.len();
    }
    drop(response_tx);

    if writer_task.is_finished() {
        // Broken stdout: in-flight responses cannot be delivered, so do
        // not wait out a long tool call before reporting the failure.
        tasks.abort_all();
    }
    while let Some(joined) = tasks.join_next().await {
        record_task_error(joined, &mut task_error);
    }

    let writer_error = match writer_task.await {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(MusedError::from(e)),
        Err(e) => Some(MusedError::Config(format!("MCP stdio writer failed: {e}"))),
    };
    match writer_error.or(read_error).or(task_error) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

enum LineCheck {
    Dispatch(Bytes),
    Skip,
    InvalidUtf8,
}

/// Preserve the old `read_line` + `trim` behavior: invalid UTF-8 is a
/// read error that ends the loop, whitespace-only lines are skipped,
/// and everything else is dispatched with its bytes moved, not cloned.
fn check_line(line: Bytes) -> LineCheck {
    match std::str::from_utf8(&line) {
        Ok(text) if text.trim().is_empty() => LineCheck::Skip,
        Ok(_) => LineCheck::Dispatch(line),
        Err(_) => LineCheck::InvalidUtf8,
    }
}

fn invalid_utf8_error() -> MusedError {
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "stream did not contain valid UTF-8",
    )
    .into()
}

fn spawn_request<F, Fut>(
    tasks: &mut JoinSet<()>,
    handler: &Arc<F>,
    response_tx: &mpsc::Sender<Vec<u8>>,
    request: Bytes,
) where
    F: Fn(Bytes) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<JsonRpcResponse>> + Send + 'static,
{
    let handler = Arc::clone(handler);
    let response_tx = response_tx.clone();
    tasks.spawn(async move {
        if let Some(resp) = handler(request).await {
            let mut encoded = serde_json::to_vec(&resp).unwrap_or_else(|_| {
                b"{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32603,\"message\":\"Failed to serialize MCP response\"}}"
                    .to_vec()
            });
            encoded.push(b'\n');
            // A failed send means the writer task is gone; the loop
            // reports that error, so there is nothing else to do here.
            let _ = response_tx.send(encoded).await;
        }
    });
}

fn record_task_error(
    joined: Result<(), tokio::task::JoinError>,
    task_error: &mut Option<MusedError>,
) {
    if let Err(e) = joined {
        // Aborted tasks only happen on the broken-stdout path, which
        // already reports the writer error.
        if !e.is_cancelled() && task_error.is_none() {
            *task_error = Some(MusedError::Config(format!("MCP request task failed: {e}")));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::time::{Duration, Instant};

    use serde_json::{json, Value};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};

    use super::*;

    /// Fake handler: sleeps `params.delay_ms`, then echoes the request id.
    /// Notifications (no id, or a `notifications/*` method) get no response,
    /// mirroring the real protocol dispatcher.
    async fn fake_handler(line: Bytes) -> Option<JsonRpcResponse> {
        let req: Value = serde_json::from_slice(&line).ok()?;
        let id = req.get("id")?.clone();
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        if method.starts_with("notifications/") {
            return None;
        }
        let delay_ms = req
            .pointer("/params/delay_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let pad_len = req
            .pointer("/params/pad_len")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize;
        Some(JsonRpcResponse::ok(
            id.clone(),
            json!({ "echo": id, "pad": "x".repeat(pad_len) }),
        ))
    }

    struct Harness {
        client_write: tokio::io::WriteHalf<tokio::io::DuplexStream>,
        client_lines:
            tokio::io::Lines<TokioBufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
        server: tokio::task::JoinHandle<Result<(), MusedError>>,
    }

    fn harness() -> Harness {
        let (client, server_stream) = tokio::io::duplex(1 << 20);
        let (server_read, server_write) = tokio::io::split(server_stream);
        let server = tokio::spawn(serve_stdio_with_handler(
            TokioBufReader::new(server_read),
            server_write,
            fake_handler,
        ));
        let (client_read, client_write) = tokio::io::split(client);
        Harness {
            client_write,
            client_lines: TokioBufReader::new(client_read).lines(),
            server,
        }
    }

    impl Harness {
        async fn send(&mut self, requests: &[Value]) {
            let payload: String = requests.iter().map(|r| format!("{r}\n")).collect();
            self.client_write
                .write_all(payload.as_bytes())
                .await
                .unwrap();
            self.client_write.flush().await.unwrap();
        }

        async fn next_response(&mut self) -> Value {
            let line = tokio::time::timeout(Duration::from_secs(10), self.client_lines.next_line())
                .await
                .expect("response timed out")
                .unwrap()
                .expect("stdout closed before response");
            serde_json::from_str(&line).expect("stdout line is not valid JSON")
        }
    }

    #[tokio::test]
    async fn slow_call_does_not_block_fast_requests_and_notifications_get_no_response() {
        let mut h = harness();
        let start = Instant::now();
        h.send(&[
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"delay_ms": 600}}),
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 99}}),
            json!({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
            json!({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
        ])
        .await;

        // Both fast responses arrive before the slow one, with correct ids.
        let first = h.next_response().await;
        let second = h.next_response().await;
        let fast_ids: HashSet<Value> = [first["id"].clone(), second["id"].clone()].into();
        assert_eq!(fast_ids, HashSet::from([json!(2), json!(3)]));
        assert_eq!(first["result"]["echo"], first["id"]);
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "fast responses waited for the slow call: {:?}",
            start.elapsed()
        );

        let slow = h.next_response().await;
        assert_eq!(slow["id"], json!(1));
        assert_eq!(slow["result"]["echo"], json!(1));

        // Exactly three responses were emitted, so the two notifications
        // produced nothing and stdout carried only JSON-RPC lines.
        let extra =
            tokio::time::timeout(Duration::from_millis(200), h.client_lines.next_line()).await;
        assert!(extra.is_err(), "unexpected extra stdout line: {extra:?}");
        drop(h.client_write);
        drop(h.client_lines);
        h.server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn interleaved_requests_keep_framing_and_ids() {
        let mut h = harness();
        // More requests than the response queue holds, finishing in roughly
        // reverse order, each with a payload large enough that interleaved
        // writes would corrupt the framing.
        let count = 100u64;
        let mut requests = Vec::new();
        for id in 0..count {
            requests.push(json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {"delay_ms": (count - id) * 2, "pad_len": 2000}
            }));
            if id % 10 == 0 {
                requests.push(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
            }
        }
        h.send(&requests).await;

        let mut seen = HashSet::new();
        for _ in 0..count {
            let resp = h.next_response().await;
            assert_eq!(resp["jsonrpc"], json!("2.0"));
            assert_eq!(resp["result"]["echo"], resp["id"]);
            assert_eq!(resp["result"]["pad"].as_str().unwrap().len(), 2000);
            assert!(seen.insert(resp["id"].as_u64().unwrap()), "duplicate id");
        }
        assert_eq!(seen.len() as u64, count);

        drop(h.client_write);
        drop(h.client_lines);
        h.server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn eof_drains_in_flight_request() {
        // The in-memory reader reaches EOF immediately, while the slow
        // request is still in flight; its response must still be written.
        let input = json!({
            "jsonrpc": "2.0", "id": "slow", "method": "tools/call",
            "params": {"delay_ms": 200}
        })
        .to_string()
            + "\n";
        let (mut client_read, server_write) = tokio::io::duplex(1 << 20);
        let server = tokio::spawn(serve_stdio_with_handler(
            std::io::Cursor::new(input.into_bytes()),
            server_write,
            fake_handler,
        ));
        let mut lines = TokioBufReader::new(&mut client_read).lines();
        let line = tokio::time::timeout(Duration::from_secs(10), lines.next_line())
            .await
            .expect("response timed out")
            .unwrap()
            .expect("stdout closed before response");
        let resp: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(resp["id"], json!("slow"));
        server.await.unwrap().unwrap();
    }
}
