//! Ignored release bench harness for R7 gateway/auth/upload/reader/download,
//! driven by `scripts/10wh/gateway-r7.py`.
//!
//! Uses only public API present at base ec917cb so the same file builds the
//! before binary (base + harness) and the after binary (fix + harness).
//! Local fake only: axum HTTP (auth/session/hatch, rotating `hatch_sess` on
//! every leg) + Noise-XX WebSocket on 127.0.0.1, fresh temp config per run.
//! No live account, no network beyond loopback.
//!
//! Scenarios (`MUSED_GATEWAY_R7_SCENARIO`):
//!   cold_connect_rotation_typical  20 cold connects, rotation every leg
//!   cold_connect_rotation_extreme  100 cold connects, rotation every leg
//!   config_load_typical            5k load_config_at, node_id present
//!   config_load_extreme            50k load_config_at, node_id present
//!   upload_chunks_typical          21 x 48KiB fs.write chunks
//!   upload_chunks_extreme          2133 x 48KiB fs.write chunks
//!   reader_frames_typical          1k response frames on one stream
//!   reader_frames_extreme          100k response frames on one stream
//!   download_file_4k_typical       1024 x 4KiB chunks to file
//!   download_file_4k_extreme       8192 x 4KiB chunks to file
//!   download_bytes_4k_typical      1024 x 4KiB chunks to Vec
//!   download_bytes_4k_extreme      8192 x 4KiB chunks to Vec

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use prost::Message as ProstMessage;
use serde_json::{json, Value};
use tokio::net::TcpListener;

use mused_core::proto::{
    service_frame, ApplicationResponse, BodyChunk, NoiseTransportFrame, ServiceFrame,
    ServiceRequest, ServiceResponse,
};
use mused_core::{
    load_config_at, resolve_paths, save_auth_file, upload_bytes_chunked, CookieRecord, EnvMap,
    Gateway, GatewayEndpoints, DEFAULT_UPLOAD_CHUNK_BYTES,
};

const FNV_OFFSET: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

fn fnv(mut h: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

#[derive(Default, Clone, Copy)]
struct Counts {
    auth: usize,
    session: usize,
    hatch: usize,
    ws: usize,
    fs_write: usize,
    frames_sent: usize,
}

struct Fake {
    counts: Mutex<Counts>,
    body_hash: Mutex<u64>,
    body_bytes: Mutex<u64>,
    auth_path: Mutex<Option<std::path::PathBuf>>,
    inodes: Mutex<Vec<u64>>,
    frames_n: AtomicUsize,
    download_chunks: AtomicUsize,
    endpoints: GatewayEndpoints,
    ws_url: String,
}

impl Fake {
    fn counts(&self) -> Counts {
        *self.counts.lock().unwrap()
    }
    fn record_inode(&self) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if let Some(path) = self.auth_path.lock().unwrap().clone() {
                if let Ok(meta) = std::fs::metadata(&path) {
                    self.inodes.lock().unwrap().push(meta.ino());
                }
            }
        }
    }
    fn reset_transfer(&self) {
        *self.body_hash.lock().unwrap() = FNV_OFFSET;
        *self.body_bytes.lock().unwrap() = 0;
        let mut c = self.counts.lock().unwrap();
        c.fs_write = 0;
        c.frames_sent = 0;
    }
}

fn rotate_headers(value: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        "set-cookie",
        format!("hatch_sess={value}; Domain=.muse.ai; Path=/; HttpOnly")
            .parse()
            .unwrap(),
    );
    headers
}

async fn auth_check(State(fake): State<Arc<Fake>>) -> impl IntoResponse {
    fake.record_inode();
    let n = {
        let mut c = fake.counts.lock().unwrap();
        c.auth += 1;
        c.auth
    };
    (
        rotate_headers(&format!("sess-auth-{n}")),
        Json(json!({ "ok": true, "access_token": "access-1" })),
    )
}

async fn session(State(fake): State<Arc<Fake>>) -> impl IntoResponse {
    fake.record_inode();
    let n = {
        let mut c = fake.counts.lock().unwrap();
        c.session += 1;
        c.session
    };
    (
        rotate_headers(&format!("sess-session-{n}")),
        Json(json!({ "vm_id": "vm-fake-1" })),
    )
}

async fn hatch_token(State(fake): State<Arc<Fake>>) -> impl IntoResponse {
    fake.record_inode();
    let n = {
        let mut c = fake.counts.lock().unwrap();
        c.hatch += 1;
        c.hatch
    };
    (
        rotate_headers(&format!("sess-hatch-{n}")),
        Json(json!({ "token": "hatch-1" })),
    )
}

type WsStream = tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>;

async fn send_frame(
    transport: &mut snow::TransportState,
    ws: &mut WsStream,
    buf: &mut [u8],
    frame: ServiceFrame,
) -> bool {
    let outer = ServiceResponse {
        payload: frame.encode_to_vec(),
    }
    .encode_to_vec();
    let ntf = NoiseTransportFrame {
        payload: Some(outer),
        total_chunks: Some(1),
        chunk_id: Some(frame.stream_id),
        chunk_index: Some(0),
    };
    let Ok(len) = transport.write_message(&ntf.encode_to_vec(), buf) else {
        return false;
    };
    ws.send(tokio_tungstenite::tungstenite::Message::Binary(
        buf[..len].to_vec().into(),
    ))
    .await
    .is_ok()
}

fn response_frame(stream_id: i64, body: Vec<u8>, end_body: bool) -> ServiceFrame {
    ServiceFrame {
        stream_id,
        kind: Some(service_frame::Kind::Response(ApplicationResponse {
            status: 200,
            headers: vec![],
            body,
            end_body,
        })),
    }
}

fn chunk_frame(stream_id: i64, data: Vec<u8>, end_body: bool) -> ServiceFrame {
    ServiceFrame {
        stream_id,
        kind: Some(service_frame::Kind::BodyChunk(BodyChunk { data, end_body })),
    }
}

async fn serve_ws(fake: Arc<Fake>, stream: tokio::net::TcpStream) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    fake.counts.lock().unwrap().ws += 1;
    let builder = snow::Builder::new("Noise_XX_25519_AESGCM_SHA256".parse().unwrap());
    let Ok(keypair) = builder.generate_keypair() else {
        return;
    };
    let Ok(mut handshake) = builder
        .local_private_key(&keypair.private)
        .build_responder()
    else {
        return;
    };
    let mut buf = vec![0u8; 65535];
    let Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(msg1))) = ws.next().await else {
        return;
    };
    if handshake.read_message(&msg1, &mut buf).is_err() {
        return;
    }
    let Ok(len) = handshake.write_message(&[], &mut buf) else {
        return;
    };
    if ws
        .send(tokio_tungstenite::tungstenite::Message::Binary(
            buf[..len].to_vec().into(),
        ))
        .await
        .is_err()
    {
        return;
    }
    let Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(msg3))) = ws.next().await else {
        return;
    };
    if handshake.read_message(&msg3, &mut buf).is_err() {
        return;
    }
    let Ok(mut transport) = handshake.into_transport_mode() else {
        return;
    };

    let mut chunks_map: HashMap<i64, HashMap<u32, Vec<u8>>> = HashMap::new();
    while let Some(Ok(message)) = ws.next().await {
        let tokio_tungstenite::tungstenite::Message::Binary(ciphertext) = message else {
            continue;
        };
        let Ok(len) = transport.read_message(&ciphertext, &mut buf) else {
            break;
        };
        let Ok(ntf) = NoiseTransportFrame::decode(&buf[..len]) else {
            break;
        };
        let total = ntf.total_chunks.unwrap_or(1).max(1);
        let chunk_id = ntf.chunk_id.unwrap_or(0);
        let chunk_index = ntf.chunk_index.unwrap_or(0);
        let part = ntf.payload.unwrap_or_default();
        let outer = if total <= 1 {
            part
        } else {
            let bucket = chunks_map.entry(chunk_id).or_default();
            bucket.insert(chunk_index, part);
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
        let Ok(service_req) = ServiceRequest::decode(outer.as_slice()) else {
            continue;
        };
        let Ok(frame) = ServiceFrame::decode(service_req.payload.as_slice()) else {
            continue;
        };
        let Some(service_frame::Kind::Request(req)) = frame.kind else {
            continue;
        };
        let sid = frame.stream_id;
        if req.path.starts_with("/fs/write") {
            {
                let mut h = fake.body_hash.lock().unwrap();
                *h = fnv(*h, &req.body);
                *fake.body_bytes.lock().unwrap() += req.body.len() as u64;
                fake.counts.lock().unwrap().fs_write += 1;
            }
            let body = json!({ "ok": true, "result": {} }).to_string().into_bytes();
            if !send_frame(
                &mut transport,
                &mut ws,
                &mut buf,
                response_frame(sid, body, true),
            )
            .await
            {
                break;
            }
        } else if req.path.starts_with("/media/raw/") {
            let chunks = fake.download_chunks.load(Ordering::SeqCst);
            if !send_frame(
                &mut transport,
                &mut ws,
                &mut buf,
                response_frame(sid, vec![], false),
            )
            .await
            {
                break;
            }
            let mut ok = true;
            for i in 0..chunks {
                let data = vec![(i % 251) as u8; 4096];
                if !send_frame(
                    &mut transport,
                    &mut ws,
                    &mut buf,
                    chunk_frame(sid, data, i + 1 == chunks),
                )
                .await
                {
                    ok = false;
                    break;
                }
                fake.counts.lock().unwrap().frames_sent += 1;
            }
            if !ok {
                break;
            }
        } else {
            // /health and anything else: frames_n small response frames.
            let n = fake.frames_n.load(Ordering::SeqCst).max(1);
            if !send_frame(
                &mut transport,
                &mut ws,
                &mut buf,
                response_frame(sid, vec![7u8; 8], n == 1),
            )
            .await
            {
                break;
            }
            fake.counts.lock().unwrap().frames_sent += 1;
            let mut ok = true;
            for i in 1..n {
                if !send_frame(
                    &mut transport,
                    &mut ws,
                    &mut buf,
                    chunk_frame(sid, vec![7u8; 8], i + 1 == n),
                )
                .await
                {
                    ok = false;
                    break;
                }
                fake.counts.lock().unwrap().frames_sent += 1;
            }
            if !ok {
                break;
            }
        }
    }
}

async fn start_fake() -> Arc<Fake> {
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_port = http_listener.local_addr().unwrap().port();
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_port = ws_listener.local_addr().unwrap().port();
    let ws_url = format!("ws://127.0.0.1:{ws_port}/v1/noise");
    let fake = Arc::new(Fake {
        counts: Mutex::new(Counts::default()),
        body_hash: Mutex::new(FNV_OFFSET),
        body_bytes: Mutex::new(0),
        auth_path: Mutex::new(None),
        inodes: Mutex::new(Vec::new()),
        frames_n: AtomicUsize::new(1),
        download_chunks: AtomicUsize::new(0),
        endpoints: GatewayEndpoints::new(format!("http://127.0.0.1:{http_port}"), ws_url.clone()),
        ws_url,
    });
    let app = Router::new()
        .route("/api/auth/check", post(auth_check))
        .route("/api/session", get(session))
        .route("/api/hatch/token", post(hatch_token))
        .with_state(Arc::clone(&fake));
    tokio::spawn(async move {
        let _ = axum::serve(http_listener, app).await;
    });
    let ws_fake = Arc::clone(&fake);
    tokio::spawn(async move {
        while let Ok((stream, _)) = ws_listener.accept().await {
            tokio::spawn(serve_ws(Arc::clone(&ws_fake), stream));
        }
    });
    fake
}

struct Outcome {
    ms: f64,
    errors: usize,
    checksum: u64,
    counts: Counts,
    extra: Value,
}

async fn cold_connect(fake: &Arc<Fake>, connects: usize) -> Outcome {
    let tmp = tempfile::tempdir().unwrap();
    let mut env: EnvMap = BTreeMap::new();
    env.insert(
        "MUSED_CONFIG_DIR".to_string(),
        tmp.path().join("config").to_string_lossy().to_string(),
    );
    env.insert(
        "MUSED_DATA_DIR".to_string(),
        tmp.path().join("data").to_string_lossy().to_string(),
    );
    let mut errors = 0usize;
    let mut checksum = FNV_OFFSET;
    let mut total = Duration::ZERO;
    for _ in 0..connects {
        let auth_path = save_auth_file(
            &[CookieRecord {
                name: "hatch_sess".to_string(),
                value: "old-cookie".to_string(),
                domain: ".muse.ai".to_string(),
                path: "/".to_string(),
                expires: None,
                http_only: true,
                secure: true,
                same_site: None,
            }],
            None,
            Some(&env),
        )
        .unwrap();
        *fake.auth_path.lock().unwrap() = Some(auth_path.clone());
        fake.record_inode();
        let started = Instant::now();
        let result = Gateway::connect_with_endpoints(
            "hatch_sess=old-cookie",
            Some(&auth_path),
            None,
            None,
            None,
            &fake.endpoints,
        )
        .await;
        total += started.elapsed();
        match result {
            Ok(gw) => gw.close().await,
            Err(_) => errors += 1,
        }
        fake.record_inode();
        let raw = std::fs::read_to_string(&auth_path).unwrap_or_default();
        let mut parsed: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
        if let Value::Object(map) = &mut parsed {
            map.remove("updated_at");
        }
        checksum = fnv(checksum, parsed.to_string().as_bytes());
    }
    let distinct: HashSet<u64> = fake.inodes.lock().unwrap().iter().copied().collect();
    Outcome {
        ms: total.as_secs_f64() * 1000.0,
        errors,
        checksum,
        counts: fake.counts(),
        extra: json!({ "distinct_inodes": distinct.len(), "connects": connects }),
    }
}

fn config_load(loads: usize) -> Outcome {
    let tmp = tempfile::tempdir().unwrap();
    let mut env: EnvMap = BTreeMap::new();
    env.insert(
        "MUSED_CONFIG_DIR".to_string(),
        tmp.path().join("config").to_string_lossy().to_string(),
    );
    env.insert(
        "MUSED_DATA_DIR".to_string(),
        tmp.path().join("data").to_string_lossy().to_string(),
    );
    let paths = resolve_paths(Some(&env));
    std::fs::create_dir_all(&paths.config_dir).unwrap();
    std::fs::write(
        &paths.config_file,
        "{\"node_id\":\"0123456789abcdef\",\"usage_action_id\":\"act-1\",\"k\":[1,2,3]}\n",
    )
    .unwrap();
    let mut errors = 0usize;
    let mut checksum = FNV_OFFSET;
    let started = Instant::now();
    for _ in 0..loads {
        match load_config_at(&paths, Some(&env)) {
            Ok(cfg) => {
                checksum = fnv(checksum, Value::Object(cfg).to_string().as_bytes());
            }
            Err(_) => errors += 1,
        }
    }
    Outcome {
        ms: started.elapsed().as_secs_f64() * 1000.0,
        errors,
        checksum,
        counts: Counts::default(),
        extra: json!({ "loads": loads }),
    }
}

async fn upload(fake: &Arc<Fake>, chunks: usize) -> Outcome {
    let mut data = vec![0u8; chunks * DEFAULT_UPLOAD_CHUNK_BYTES];
    for (i, chunk) in data.chunks_mut(DEFAULT_UPLOAD_CHUNK_BYTES).enumerate() {
        chunk.fill((i % 251) as u8);
    }
    let gw = Gateway::connect_ws_url(&fake.ws_url, "vm-fake-1", None)
        .await
        .unwrap();
    fake.reset_transfer();
    let started = Instant::now();
    let result = upload_bytes_chunked(
        &gw,
        &data,
        "bench.bin",
        Some("workspace/uploads/bench.bin"),
        true,
        DEFAULT_UPLOAD_CHUNK_BYTES,
    )
    .await;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    gw.close().await;
    let (errors, mut checksum) = match &result {
        Ok(v) => (0, fnv(FNV_OFFSET, v.to_string().as_bytes())),
        Err(_) => (1, FNV_OFFSET),
    };
    checksum = fnv(checksum, &fake.body_hash.lock().unwrap().to_le_bytes());
    checksum = fnv(checksum, &fake.body_bytes.lock().unwrap().to_le_bytes());
    Outcome {
        ms,
        errors,
        checksum,
        counts: fake.counts(),
        extra: json!({ "chunks": chunks, "body_bytes": *fake.body_bytes.lock().unwrap() }),
    }
}

async fn reader_frames(fake: &Arc<Fake>, frames: usize) -> Outcome {
    fake.frames_n.store(frames, Ordering::SeqCst);
    let gw = Gateway::connect_ws_url(&fake.ws_url, "vm-fake-1", None)
        .await
        .unwrap();
    fake.reset_transfer();
    let started = Instant::now();
    let result = gw
        .request_raw("vm.health", None, None, None, Duration::from_secs(120))
        .await;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    gw.close().await;
    let (errors, checksum, len) = match &result {
        Ok(bytes) => (0, fnv(FNV_OFFSET, bytes), bytes.len()),
        Err(_) => (1, FNV_OFFSET, 0),
    };
    Outcome {
        ms,
        errors,
        checksum,
        counts: fake.counts(),
        extra: json!({ "frames": frames, "bytes": len }),
    }
}

async fn download(fake: &Arc<Fake>, chunks: usize, to_file: bool) -> Outcome {
    fake.download_chunks.store(chunks, Ordering::SeqCst);
    let total = (chunks * 4096) as u64;
    let gw = Gateway::connect_ws_url(&fake.ws_url, "vm-fake-1", None)
        .await
        .unwrap();
    fake.reset_transfer();
    let tmp = tempfile::tempdir().unwrap();
    let dest = tmp.path().join("download.bin");
    let started = Instant::now();
    let (errors, checksum, len) = if to_file {
        match gw
            .download_raw(
                "workspace/bench.bin",
                &dest,
                Some(total),
                Duration::from_secs(120),
            )
            .await
        {
            Ok(n) => {
                let ms = started.elapsed().as_secs_f64() * 1000.0;
                let bytes = std::fs::read(&dest).unwrap_or_default();
                gw.close().await;
                return Outcome {
                    ms,
                    errors: 0,
                    checksum: fnv(FNV_OFFSET, &bytes),
                    counts: fake.counts(),
                    extra: json!({ "chunks": chunks, "bytes": n }),
                };
            }
            Err(_) => (1, FNV_OFFSET, 0),
        }
    } else {
        match gw
            .download_raw_bytes("workspace/bench.bin", Some(total), Duration::from_secs(120))
            .await
        {
            Ok(bytes) => (0, fnv(FNV_OFFSET, &bytes), bytes.len() as u64),
            Err(_) => (1, FNV_OFFSET, 0),
        }
    };
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    gw.close().await;
    Outcome {
        ms,
        errors,
        checksum,
        counts: fake.counts(),
        extra: json!({ "chunks": chunks, "bytes": len }),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "bench harness driven by scripts/10wh/gateway-r7.py"]
async fn gateway_r7_bench() {
    let scenario = std::env::var("MUSED_GATEWAY_R7_SCENARIO").unwrap_or_default();
    let fake = start_fake().await;
    let outcome = match scenario.as_str() {
        "cold_connect_rotation_typical" => cold_connect(&fake, 20).await,
        "cold_connect_rotation_extreme" => cold_connect(&fake, 100).await,
        "config_load_typical" => config_load(5_000),
        "config_load_extreme" => config_load(50_000),
        "upload_chunks_typical" => upload(&fake, 21).await,
        "upload_chunks_extreme" => upload(&fake, 2133).await,
        "reader_frames_typical" => reader_frames(&fake, 1_000).await,
        "reader_frames_extreme" => reader_frames(&fake, 100_000).await,
        "download_file_4k_typical" => download(&fake, 1_024, true).await,
        "download_file_4k_extreme" => download(&fake, 8_192, true).await,
        "download_bytes_4k_typical" => download(&fake, 1_024, false).await,
        "download_bytes_4k_extreme" => download(&fake, 8_192, false).await,
        other => panic!("unknown MUSED_GATEWAY_R7_SCENARIO {other:?}"),
    };
    let c = outcome.counts;
    println!(
        "GATEWAY_R7_BENCH_JSON {}",
        json!({
            "scenario": scenario,
            "ms": outcome.ms,
            "errors": outcome.errors,
            "checksum": format!("{:016x}", outcome.checksum),
            "auth": c.auth,
            "session": c.session,
            "hatch": c.hatch,
            "ws": c.ws,
            "fs_write": c.fs_write,
            "frames_sent": c.frames_sent,
            "extra": outcome.extra,
        })
    );
}
