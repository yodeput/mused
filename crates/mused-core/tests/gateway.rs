use std::collections::HashMap;
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use mused_core::gateway::{
    build_no_redirect_http_client, fetch_access_token_with_base, fetch_session_info_with_base,
    load_cookies, Gateway, SubscriptionNext, NOISE_CHUNK_SIZE,
};
use mused_core::proto::{
    service_frame, ApplicationResponse, BodyChunk, NoiseTransportFrame, ServiceFrame,
    ServiceRequest, ServiceResponse,
};
use mused_core::MusedError;
use prost::Message as ProstMessage;
use serde_json::json;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";

async fn spawn_mock_noise_server<F, Fut>(handler: F) -> String
where
    F: Fn(
            Arc<tokio::sync::Mutex<snow::TransportState>>,
            Arc<
                tokio::sync::Mutex<
                    futures_util::stream::SplitSink<
                        tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
                        WsMessage,
                    >,
                >,
            >,
            ServiceFrame,
        ) -> Fut
        + Send
        + Sync
        + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();

        let builder = snow::Builder::new(NOISE_PATTERN.parse().unwrap());
        let kp = builder.generate_keypair().unwrap();
        let mut noise = builder
            .local_private_key(&kp.private)
            .build_responder()
            .unwrap();
        let mut buf = vec![0u8; 65535];

        // Msg 1 from client
        let Some(Ok(WsMessage::Binary(m1))) = ws.next().await else {
            return;
        };
        noise.read_message(&m1, &mut buf).unwrap();
        // Msg 2 to client
        let n2 = noise.write_message(&[], &mut buf).unwrap();
        ws.send(WsMessage::Binary(buf[..n2].to_vec().into()))
            .await
            .unwrap();
        // Msg 3 from client
        let Some(Ok(WsMessage::Binary(m3))) = ws.next().await else {
            return;
        };
        noise.read_message(&m3, &mut buf).unwrap();

        let transport = Arc::new(tokio::sync::Mutex::new(
            noise.into_transport_mode().unwrap(),
        ));
        let (sink, mut rx) = ws.split();
        let sink = Arc::new(tokio::sync::Mutex::new(sink));

        let mut chunks_map: HashMap<i64, HashMap<u32, Vec<u8>>> = HashMap::new();
        while let Some(Ok(msg)) = rx.next().await {
            let WsMessage::Binary(ct) = msg else {
                continue;
            };
            let pt = {
                let mut t = transport.lock().await;
                let n = t.read_message(&ct, &mut buf).unwrap();
                buf[..n].to_vec()
            };
            let ntf = NoiseTransportFrame::decode(pt.as_slice()).unwrap();
            let total = ntf.total_chunks.unwrap_or(1).max(1);
            let chunk_id = ntf.chunk_id.unwrap_or(0);
            let chunk_index = ntf.chunk_index.unwrap_or(0);
            let part_payload = ntf.payload.unwrap_or_default();
            let outer = if total <= 1 {
                part_payload
            } else {
                let bucket = chunks_map.entry(chunk_id).or_default();
                bucket.insert(chunk_index, part_payload);
                if (bucket.len() as u32) < total {
                    continue;
                }
                let done = chunks_map.remove(&chunk_id).unwrap();
                let mut combined = Vec::new();
                for i in 0..total {
                    combined.extend_from_slice(&done[&i]);
                }
                combined
            };
            let sreq = ServiceRequest::decode(outer.as_slice()).unwrap();
            let sf = ServiceFrame::decode(sreq.payload.as_slice()).unwrap();
            let h = Arc::clone(&handler);
            let t = Arc::clone(&transport);
            let s = Arc::clone(&sink);
            tokio::spawn(async move {
                h(t, s, sf).await;
            });
        }
    });

    format!("ws://127.0.0.1:{}", addr.port())
}

async fn send_noise_frame(
    transport: &Arc<tokio::sync::Mutex<snow::TransportState>>,
    sink: &Arc<
        tokio::sync::Mutex<
            futures_util::stream::SplitSink<
                tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
                WsMessage,
            >,
        >,
    >,
    sf: ServiceFrame,
) {
    let outer = ServiceResponse {
        payload: sf.encode_to_vec(),
    }
    .encode_to_vec();
    let parts: Vec<&[u8]> = if outer.is_empty() {
        vec![&[]]
    } else {
        outer.chunks(NOISE_CHUNK_SIZE).collect()
    };
    let total = parts.len() as u32;
    let chunk_id = 42i64;
    let mut enc_buf = vec![0u8; 65535];

    let mut sink_guard = sink.lock().await;
    for (idx, part) in parts.into_iter().enumerate() {
        let ntf = NoiseTransportFrame {
            chunk_id: Some(chunk_id),
            chunk_index: Some(idx as u32),
            total_chunks: Some(total),
            payload: Some(part.to_vec()),
        }
        .encode_to_vec();
        let ct = {
            let mut t = transport.lock().await;
            let n = t.write_message(&ntf, &mut enc_buf).unwrap();
            enc_buf[..n].to_vec()
        };
        let _ = sink_guard.send(WsMessage::Binary(ct.into())).await;
    }
}

#[test]
fn load_cookies_supports_auth_json_netscape_httponly_and_raw_header() {
    let tmp = TempDir::new().unwrap();

    // 1. Versioned auth.json
    let auth_json = tmp.path().join("auth.json");
    fs::write(
        &auth_json,
        r#"{"version":1,"account":"default","cookies":[{"name":"hatch_sess","value":"abc"},{"name":"csrf","value":"xyz"}]}"#,
    )
    .unwrap();
    assert_eq!(
        load_cookies(&auth_json).unwrap(),
        "hatch_sess=abc; csrf=xyz"
    );

    // 2. Netscape with #HttpOnly_
    let netscape = tmp.path().join("cookies.txt");
    fs::write(
        &netscape,
        "# Netscape HTTP Cookie File\n#HttpOnly_.muse.ai\tTRUE\t/\tTRUE\t0\thatch_sess\tnetscape_val\n",
    )
    .unwrap();
    assert_eq!(load_cookies(&netscape).unwrap(), "hatch_sess=netscape_val");

    // 3. Raw Cookie: header
    let raw = tmp.path().join("raw.txt");
    fs::write(&raw, "Cookie: hatch_sess=raw_val; other=1\n").unwrap();
    assert_eq!(load_cookies(&raw).unwrap(), "hatch_sess=raw_val; other=1");
}

#[tokio::test]
async fn https_endpoints_reject_3xx_redirects_and_map_502_to_vm_unavailable() {
    let app = Router::new()
        .route(
            "/api/auth/check",
            post(|| async {
                (
                    StatusCode::FOUND,
                    [("location", "https://evil.example/steal")],
                )
                    .into_response()
            }),
        )
        .route(
            "/api/session",
            get(|| async { StatusCode::BAD_GATEWAY.into_response() }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let base = format!("http://127.0.0.1:{}", addr.port());
    let http = build_no_redirect_http_client().unwrap();

    let err = fetch_access_token_with_base(&http, &base, "hatch_sess=abc")
        .await
        .unwrap_err();
    assert!(
        matches!(err, MusedError::Auth(_)),
        "expected Auth error on 3xx, got {err:?}"
    );
    assert_eq!(err.exit_code(), 2);

    let err2 = fetch_session_info_with_base(&http, &base, "hatch_sess=abc")
        .await
        .unwrap_err();
    assert!(
        matches!(err2, MusedError::VMUnavailable(_)),
        "expected VMUnavailable on 502, got {err2:?}"
    );
    assert_eq!(err2.exit_code(), 5);
}

#[tokio::test]
async fn noise_xx_handshake_and_over_48kb_chunk_reassembly_roundtrip() {
    let ws_url = spawn_mock_noise_server(|transport, sink, sf| async move {
        if let Some(service_frame::Kind::Request(req)) = sf.kind {
            // Echo back a >64KB JSON payload to test >48KB chunk reassembly in both directions!
            let big_echo = "x".repeat(70_000);
            let resp_body = serde_json::to_vec(&json!({
                "ok": true,
                "result": {
                    "req_len": req.body.len(),
                    "echo": big_echo,
                }
            }))
            .unwrap();
            let reply = ServiceFrame {
                stream_id: sf.stream_id,
                kind: Some(service_frame::Kind::Response(ApplicationResponse {
                    status: 200,
                    headers: vec![],
                    body: resp_body,
                    end_body: true,
                })),
            };
            send_noise_frame(&transport, &sink, reply).await;
        }
    })
    .await;

    let gw = Gateway::connect_ws_url(&ws_url, "vm-test", None)
        .await
        .unwrap();
    assert!(gw.is_alive());

    let big_input = json!({ "data": "a".repeat(65_000) });
    let res = gw
        .request(
            "fs.write",
            None,
            Some(&big_input),
            None,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert!(res["req_len"].as_u64().unwrap() > 65_000);
    assert_eq!(res["echo"].as_str().unwrap().len(), 70_000);
    gw.close().await;
}

#[tokio::test]
async fn mid_stream_timeout_raises_error_cleans_temp_file_and_sends_reset() {
    let saw_reset = Arc::new(AtomicBool::new(false));
    let saw_reset_clone = Arc::clone(&saw_reset);

    let ws_url = spawn_mock_noise_server(move |transport, sink, sf| {
        let saw_reset = Arc::clone(&saw_reset_clone);
        async move {
            match sf.kind {
                Some(service_frame::Kind::Request(_)) => {
                    // Send partial response with end_body = false and then stall!
                    let partial = ServiceFrame {
                        stream_id: sf.stream_id,
                        kind: Some(service_frame::Kind::Response(ApplicationResponse {
                            status: 200,
                            headers: vec![],
                            body: b"partial-bytes".to_vec(),
                            end_body: false,
                        })),
                    };
                    send_noise_frame(&transport, &sink, partial).await;
                }
                Some(service_frame::Kind::Reset(_)) => {
                    saw_reset.store(true, Ordering::SeqCst);
                }
                _ => {}
            }
        }
    })
    .await;

    let gw = Gateway::connect_ws_url(&ws_url, "vm-test", None)
        .await
        .unwrap();

    let tmp = TempDir::new().unwrap();
    let dest = tmp.path().join("output.bin");
    let err = gw
        .download_raw(
            "workspace/file.bin",
            &dest,
            None,
            Duration::from_millis(250),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, MusedError::Timeout(_)),
        "expected Timeout error on truncated stream, got {err:?}"
    );
    // Dest file must NOT exist, and no .tmp files should remain!
    assert!(!dest.exists());
    let leftovers: Vec<_> = fs::read_dir(tmp.path()).unwrap().flatten().collect();
    assert!(leftovers.is_empty(), "leftover temp files: {leftovers:?}");

    // Wait briefly for server task to observe the polite Reset frame
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        saw_reset.load(Ordering::SeqCst),
        "expected polite Reset frame on abort"
    );
    gw.close().await;
}

#[tokio::test]
async fn subscription_receives_events_and_resets_stream_on_drop() {
    let saw_reset = Arc::new(AtomicBool::new(false));
    let saw_reset_clone = Arc::clone(&saw_reset);

    let ws_url = spawn_mock_noise_server(move |transport, sink, sf| {
        let saw_reset = Arc::clone(&saw_reset_clone);
        async move {
            match sf.kind {
                Some(service_frame::Kind::Request(_)) => {
                    let hdr = ServiceFrame {
                        stream_id: sf.stream_id,
                        kind: Some(service_frame::Kind::Response(ApplicationResponse {
                            status: 200,
                            headers: vec![],
                            body: b"{\"event\":\"first\"}\n".to_vec(),
                            end_body: false,
                        })),
                    };
                    send_noise_frame(&transport, &sink, hdr).await;

                    let chunk = ServiceFrame {
                        stream_id: sf.stream_id,
                        kind: Some(service_frame::Kind::BodyChunk(BodyChunk {
                            data: b"{\"event\":\"second\"}\n".to_vec(),
                            end_body: false,
                        })),
                    };
                    send_noise_frame(&transport, &sink, chunk).await;
                }
                Some(service_frame::Kind::Reset(_)) => {
                    saw_reset.store(true, Ordering::SeqCst);
                }
                _ => {}
            }
        }
    })
    .await;

    let gw = Gateway::connect_ws_url(&ws_url, "vm-test", None)
        .await
        .unwrap();

    {
        let mut sub = gw
            .subscribe("chat.subscribe", None, None, None, Duration::from_secs(3))
            .await
            .unwrap();
        let ev1 = sub.next_json(Duration::from_secs(2)).await.unwrap();
        assert_eq!(ev1, SubscriptionNext::Item(json!({ "event": "first" })));
        let ev2 = sub.next_json(Duration::from_secs(2)).await.unwrap();
        assert_eq!(ev2, SubscriptionNext::Item(json!({ "event": "second" })));
        // Drop sub -> must send Reset!
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        saw_reset.load(Ordering::SeqCst),
        "expected Reset frame on Subscription drop"
    );
    gw.close().await;
}

#[tokio::test]
async fn duplex_stream_bridges_bidirectional_rfb_frames_over_noise() {
    let client_frames = Arc::new(tokio::sync::Mutex::new(Vec::<Vec<u8>>::new()));
    let client_frames_srv = Arc::clone(&client_frames);
    let saw_end_body = Arc::new(AtomicBool::new(false));
    let saw_end_body_srv = Arc::clone(&saw_end_body);

    let ws_url = spawn_mock_noise_server(move |transport, sink, sf| {
        let client_frames = Arc::clone(&client_frames_srv);
        let saw_end_body = Arc::clone(&saw_end_body_srv);
        async move {
            match sf.kind {
                Some(service_frame::Kind::Request(req)) => {
                    assert_eq!(req.verb, "POST");
                    assert_eq!(req.path, "/api/browser-task/bt-99/websockify?mode=attach");
                    assert!(!req.end_body, "duplex stream request must keep body open");

                    let hdr = ServiceFrame {
                        stream_id: sf.stream_id,
                        kind: Some(service_frame::Kind::Response(ApplicationResponse {
                            status: 200,
                            headers: vec![],
                            body: b"RFB 003.008\n".to_vec(),
                            end_body: false,
                        })),
                    };
                    send_noise_frame(&transport, &sink, hdr).await;
                }
                Some(service_frame::Kind::BodyChunk(chunk)) => {
                    if !chunk.data.is_empty() {
                        client_frames.lock().await.push(chunk.data.clone());
                        // Echo back transformed bytes to verify full duplex
                        let reply = ServiceFrame {
                            stream_id: sf.stream_id,
                            kind: Some(service_frame::Kind::BodyChunk(BodyChunk {
                                data: b"SERVER_FRAME".to_vec(),
                                end_body: false,
                            })),
                        };
                        send_noise_frame(&transport, &sink, reply).await;
                    }
                    if chunk.end_body {
                        saw_end_body.store(true, Ordering::SeqCst);
                    }
                }
                _ => {}
            }
        }
    })
    .await;

    let gw = Gateway::connect_ws_url(&ws_url, "vm-test", None)
        .await
        .unwrap();
    let mut params = std::collections::HashMap::new();
    params.insert("task_id".to_string(), "bt-99".to_string());

    let stream = gw
        .open_duplex_stream(
            "browser_stream.attach",
            Some(&params),
            None,
            Duration::from_secs(3),
        )
        .await
        .unwrap();
    let (mut reader, writer) = stream.split();

    assert_eq!(
        reader.recv().await.unwrap().as_deref(),
        Some(b"RFB 003.008\n".as_slice())
    );
    writer.send(b"CLIENT_RFB".to_vec()).unwrap();
    assert_eq!(
        reader.recv().await.unwrap().as_deref(),
        Some(b"SERVER_FRAME".to_vec().as_slice())
    );
    writer.close();

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        client_frames.lock().await.as_slice(),
        &[b"CLIENT_RFB".to_vec()]
    );
    assert!(
        saw_end_body.load(Ordering::SeqCst),
        "expected end_body=true on DuplexWriter::close()"
    );
    gw.close().await;
}

#[test]
fn retryable_transport_error_classifies_stale_gateway_disconnects_only() {
    assert!(mused_core::is_retryable_transport_error(
        &MusedError::gateway_text(-1, "Muse gateway keepalive ping timed out")
    ));
    assert!(mused_core::is_retryable_transport_error(
        &MusedError::gateway_text(-1, "Muse gateway WebSocket closed")
    ));
    assert!(mused_core::is_retryable_transport_error(
        &MusedError::gateway_text(-1, "stream reset 1: aborted")
    ));
    assert!(!mused_core::is_retryable_transport_error(
        &MusedError::gateway_text(404, "Not found")
    ));
    assert!(!mused_core::is_retryable_transport_error(
        &MusedError::Validation("remote file exceeds max_bytes (52428800)".into())
    ));
    assert!(!mused_core::is_retryable_transport_error(
        &MusedError::Auth("cookies expired".into())
    ));
}

/// Answer the first `refusals` connections with a 429, then hand the rest on to `upstream`.
async fn rate_limited(refusals: usize, upstream: Option<String>) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            if counter.fetch_add(1, Ordering::SeqCst) < refusals {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(client.read_u8().await.unwrap());
                }
                client
                    .write_all(b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                continue;
            }
            let address = upstream.as_deref().unwrap().trim_start_matches("ws://");
            let mut server = TcpStream::connect(address).await.unwrap();
            tokio::spawn(async move {
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    (url, seen)
}

#[tokio::test]
async fn a_rate_limited_connection_is_tried_again() {
    let upstream = spawn_mock_noise_server(|_, _, _| async {}).await;
    let (url, seen) = rate_limited(1, Some(upstream)).await;
    let gw = Gateway::connect_ws_url(&url, "vm-test", None)
        .await
        .unwrap();
    assert!(gw.is_alive());
    assert_eq!(seen.load(Ordering::SeqCst), 2);
    gw.close().await;
}

#[tokio::test]
async fn a_connection_that_stays_rate_limited_fails_with_the_429_in_time() {
    let (url, seen) = rate_limited(usize::MAX, None).await;
    let started = std::time::Instant::now();
    let err = match Gateway::connect_ws_url(&url, "vm-test", None).await {
        Ok(_) => panic!("connected"),
        Err(err) => err.to_string(),
    };
    assert!(err.contains("429"), "{err}");
    assert_eq!(seen.load(Ordering::SeqCst), 3);
    assert!(started.elapsed() < Duration::from_secs(20));
}
