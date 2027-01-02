use std::collections::HashMap;
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use mused_core::gateway::{Gateway, NOISE_CHUNK_SIZE};
use mused_core::media::{
    download_file_bounded, extract_history_events, extract_widget_choices, is_commentary_payload,
    normalize_remote_path, parse_resources, replace_widget_tokens, upload_file_chunked,
    PlainTextChoiceStreamFilter, StreamTextDeduper, DEFAULT_UPLOAD_CHUNK_BYTES,
};
use mused_core::proto::{
    service_frame, ApplicationResponse, NoiseTransportFrame, ServiceFrame, ServiceRequest,
    ServiceResponse,
};
use prost::Message as ProstMessage;
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

const NOISE_PATTERN: &str = "Noise_XX_25519_AESGCM_SHA256";

#[test]
fn normalize_remote_path_rejects_traversal_absolute_drive_backslash_and_nul() {
    assert_eq!(
        normalize_remote_path("workspace/out/img.png").unwrap(),
        "workspace/out/img.png"
    );
    assert_eq!(
        normalize_remote_path("sandbox://workspace/a.txt").unwrap(),
        "workspace/a.txt"
    );
    assert_eq!(
        normalize_remote_path("/media/raw/workspace/a%20b.png").unwrap(),
        "workspace/a b.png"
    );

    assert!(normalize_remote_path("../secret").is_err());
    assert!(normalize_remote_path("workspace/../../etc/passwd").is_err());
    assert!(normalize_remote_path("/etc/passwd").is_err());
    assert!(normalize_remote_path(r"C:\Windows\win.ini").is_err());
    assert!(normalize_remote_path(r"workspace\file.txt").is_err());
    assert!(normalize_remote_path("workspace/a\0b.txt").is_err());
}

#[test]
fn choice_stream_filter_handles_split_chunks_inline_backticks_and_strip_when_native() {
    let wid = "widget-11111111-2222-3333-4444-555555555555";
    let mut choices = HashMap::new();
    choices.insert(wid.to_string(), vec!["Alpha".into(), "Beta".into()]);

    // Inline backticked mention must NOT be replaced
    let mut filter = PlainTextChoiceStreamFilter::with_choices(choices.clone(), false);
    let inline = format!("Use `[[hatch_widget:{wid}]]` inline.\n");
    let out = filter.push(&inline) + &filter.flush();
    assert_eq!(out, inline);

    // Split across chunks on its own line -> rendered as numbered choices when strip_when_native=false
    let mut filter2 = PlainTextChoiceStreamFilter::with_choices(choices.clone(), false);
    let mut combined = String::new();
    combined.push_str(&filter2.push("Pick one:\n[[hatch_"));
    combined.push_str(&filter2.push(&format!("widget:{wid}]]\n")));
    combined.push_str(&filter2.flush());
    assert!(combined.contains("1. Alpha"));
    assert!(combined.contains("2. Beta"));

    // strip_when_native=true -> stripped from text and recorded in emitted_choices
    let mut filter3 = PlainTextChoiceStreamFilter::with_choices(choices, true);
    let mut combined3 = String::new();
    combined3.push_str(&filter3.push("Pick one:\n[[hatch_"));
    combined3.push_str(&filter3.push(&format!("widget:{wid}]]\n")));
    combined3.push_str(&filter3.flush());
    assert_eq!(combined3, "Pick one:\n");
    assert_eq!(filter3.emitted_choices().len(), 2);
    assert_eq!(filter3.emitted_choices()[0].label, "Alpha");
    assert_eq!(filter3.emitted_choices()[1].label, "Beta");
}

const DRINKS: &str = "widget-0123456789ab";
const DRINK_LIST: &str =
    "**Choices:**\n1. Tea\n2. Coffee\n\nReply with a number or the choice text.";

fn drinks() -> HashMap<String, Vec<String>> {
    HashMap::from([(DRINKS.to_string(), vec!["Tea".into(), "Coffee".into()])])
}

/// What the user sees of `text`, cut into two chunks at every possible place.
fn visible_for_every_cut(
    text: &str,
    new_filter: impl Fn() -> PlainTextChoiceStreamFilter,
) -> String {
    let mut whole = new_filter();
    let expected = whole.push(text) + &whole.flush();
    for (at, _) in text.char_indices() {
        let mut filter = new_filter();
        let visible = filter.push(&text[..at]) + &filter.push(&text[at..]) + &filter.flush();
        assert_eq!(visible, expected, "cut at {at}");
    }
    expected
}

#[test]
fn options_inside_the_widget_data_belong_to_the_widget() {
    let payload = json!({
        "text": format!("[[hatch_widget:{DRINKS}]]"),
        "widgets": [{
            "data": { "button_style": "dotted_lines", "options": ["Tea", "Coffee"] },
            "display_text": "Tea / Coffee",
            "kind": "option",
            "state": { "data": {}, "version": 0 },
            "widget_id": DRINKS
        }]
    });
    assert_eq!(extract_widget_choices(&payload), drinks());
}

#[test]
fn widgets_keep_their_own_options_whatever_their_ids_look_like() {
    let payload = json!({
        "widgets": [
            { "widget_id": "opt_1", "kind": "option", "data": { "options": ["Tea", "Coffee"] } },
            { "widget_id": "opt_2", "kind": "option", "data": { "options": ["Rice", "Bread"] } }
        ]
    });
    assert_eq!(
        extract_widget_choices(&payload),
        HashMap::from([
            (
                "opt_1".to_string(),
                vec!["Tea".to_string(), "Coffee".to_string()]
            ),
            (
                "opt_2".to_string(),
                vec!["Rice".to_string(), "Bread".to_string()]
            ),
        ])
    );
}

#[test]
fn choice_marker_becomes_a_list_whatever_shares_its_line() {
    let list = || PlainTextChoiceStreamFilter::with_choices(drinks(), false);
    let marker = format!("[[hatch_widget:{DRINKS}]]");

    assert_eq!(
        visible_for_every_cut(&format!("Which drink?\n{marker}\n\nNo hurry.\n"), list),
        format!("Which drink?\n{DRINK_LIST}\n\nNo hurry.\n")
    );
    assert_eq!(
        visible_for_every_cut(&format!("Which drink? {marker} No hurry.\n"), list),
        format!("Which drink? \n\n{DRINK_LIST}\n\nNo hurry.\n")
    );
    assert_eq!(
        visible_for_every_cut(&format!("Which drink?{marker}"), list),
        format!("Which drink?\n\n{DRINK_LIST}")
    );
    assert_eq!(
        replace_widget_tokens(&format!("Which drink?\n{marker}"), &drinks()),
        format!("Which drink?\n{DRINK_LIST}")
    );
}

#[test]
fn choice_marker_shown_by_the_client_leaves_no_trace_in_the_text() {
    let native = || PlainTextChoiceStreamFilter::with_choices(drinks(), true);
    let marker = format!("[[hatch_widget:{DRINKS}]]");

    assert_eq!(
        visible_for_every_cut(&format!("Which drink?\n{marker}\n\nNo hurry.\n"), native),
        "Which drink?\n\nNo hurry.\n"
    );
    assert_eq!(
        visible_for_every_cut(&format!("Which drink? {marker} No hurry.\n"), native),
        "Which drink? No hurry.\n"
    );
    assert_eq!(
        visible_for_every_cut(
            &format!("Which drink?\r\n{marker}\r\nNo hurry.\r\n"),
            native
        ),
        "Which drink?\r\nNo hurry.\r\n"
    );
}

#[test]
fn marker_without_known_options_disappears() {
    let page = "[[hatch_widget:web-artifact-build-completed-11111111-2222-3333-4444-555555555555]]";
    let text = format!("The page is ready.\n{page}\nHave a look.\n");

    for native in [false, true] {
        assert_eq!(
            visible_for_every_cut(&text, || PlainTextChoiceStreamFilter::new(native)),
            "The page is ready.\nHave a look.\n"
        );
    }
    assert_eq!(
        replace_widget_tokens(&text, &HashMap::new()),
        "The page is ready.\nHave a look.\n"
    );
}

#[test]
fn marker_quoted_as_code_is_not_a_choice() {
    let list = || PlainTextChoiceStreamFilter::with_choices(drinks(), false);
    let marker = format!("[[hatch_widget:{DRINKS}]]");

    for quoted in [
        format!("Muse writes `{marker}` there.\n"),
        format!("```\n{marker}\nlet token = \"{marker}\";\n```\n"),
    ] {
        assert_eq!(visible_for_every_cut(&quoted, list), quoted);
        assert_eq!(replace_widget_tokens(&quoted, &drinks()), quoted);
    }
    for code in [
        "```\ncode\n```\n",
        "````md\n```js\ncode\n```\n````\n",
        "~~~\n```\n~~~\n",
    ] {
        assert_eq!(
            visible_for_every_cut(&format!("{code}{marker}\n"), list),
            format!("{code}{DRINK_LIST}\n")
        );
    }
}

#[test]
fn marker_at_the_end_of_a_message_does_not_wait_for_the_next_one() {
    let marker = format!("[[hatch_widget:{DRINKS}]]");

    let mut list = PlainTextChoiceStreamFilter::with_choices(drinks(), false);
    assert_eq!(
        list.push(&format!("Which drink?\n{marker}")),
        "Which drink?\n"
    );
    assert_eq!(list.end_message(), DRINK_LIST);
    assert_eq!(list.push("\n\nNo hurry."), "\n\nNo hurry.");

    let mut native = PlainTextChoiceStreamFilter::with_choices(drinks(), true);
    assert_eq!(
        native.push(&format!("Which drink?\n{marker}")),
        "Which drink?\n"
    );
    assert_eq!(native.end_message(), "");
    assert_eq!(native.push("\nNo hurry."), "\nNo hurry.");
    assert_eq!(native.emitted_choices().len(), 2);
}

#[test]
fn options_that_arrive_after_their_marker_are_still_shown() {
    let marker = format!("[[hatch_widget:{DRINKS}]]");
    let mut filter = PlainTextChoiceStreamFilter::new(false);
    assert_eq!(
        filter.push(&format!("Which drink?\n{marker}\n")),
        "Which drink?\n"
    );
    filter.add_choices(drinks());
    assert_eq!(filter.flush(), DRINK_LIST);

    let mut same_line = PlainTextChoiceStreamFilter::new(false);
    assert_eq!(
        same_line.push(&format!("Which drink? {marker} ")),
        "Which drink?"
    );
    same_line.add_choices(drinks());
    assert_eq!(same_line.flush(), format!(" \n\n{DRINK_LIST}"));
}

/// The questions found in `text`, as (question, options).
fn questions_in(text: &str) -> Vec<(String, Vec<String>)> {
    let mut filter = PlainTextChoiceStreamFilter::with_choices(
        HashMap::from([
            (DRINKS.to_string(), vec!["Tea".into(), "Coffee".into()]),
            (
                "widget-food".to_string(),
                vec!["Rice".into(), "Bread".into()],
            ),
            ("widget-more".to_string(), vec!["Show the menu".into()]),
        ]),
        true,
    )
    .with_questions(true);
    let visible = filter.push(text) + &filter.flush();
    assert!(!visible.contains("hatch_widget"), "{visible}");
    assert!(!visible.contains("Choices"), "{visible}");
    filter
        .questions()
        .iter()
        .map(|q| (q.text.clone(), q.options.clone()))
        .collect()
}

#[test]
fn widget_with_several_options_is_a_question_about_the_text_before_it() {
    let marker = format!("[[hatch_widget:{DRINKS}]]");
    for (text, question) in [
        ("Which drink do you want?\n\n", "Which drink do you want?"),
        (
            "**Which drink?**\n- Tea is hot\n- Coffee is strong\n\n",
            "Which drink?",
        ),
        (
            "Why so late?\nThe bus broke down.\n\nPick a drink:\n",
            "Pick a drink:",
        ),
        ("All done. Choose a drink. ", "All done. Choose a drink."),
        (
            "## What happened?\nThe bus broke down.\n",
            "The bus broke down.",
        ),
        (
            "Which drink?\n```\nlast: line of code?\n```\n",
            "Which drink?",
        ),
        ("", "Choose an option"),
    ] {
        assert_eq!(
            questions_in(&format!("{text}{marker}")),
            [(
                question.to_string(),
                vec!["Tea".to_string(), "Coffee".to_string()]
            )],
            "{text:?}"
        );
    }

    let long = format!("{} and which drink?\n{marker}", "word ".repeat(200));
    let text = questions_in(&long).remove(0).0;
    assert!(
        text.starts_with('…') && text.ends_with("and which drink?"),
        "{text}"
    );
    assert!(text.chars().count() <= 301, "{}", text.chars().count());
}

#[test]
fn every_widget_asks_its_own_question_once() {
    let text = format!(
        "Which drink?\n[[hatch_widget:{DRINKS}]]\nWhich food?\n[[hatch_widget:widget-food]]\n\
         Once more: [[hatch_widget:{DRINKS}]]\n"
    );
    assert_eq!(
        questions_in(&text),
        [
            (
                "Which drink?".to_string(),
                vec!["Tea".to_string(), "Coffee".to_string()]
            ),
            (
                "Which food?".to_string(),
                vec!["Rice".to_string(), "Bread".to_string()]
            ),
        ]
    );

    let same_lines = format!(
        "Which drink? [[hatch_widget:{DRINKS}]]\nPick a food. [[hatch_widget:widget-food]]\n"
    );
    let texts: Vec<String> = questions_in(&same_lines).into_iter().map(|q| q.0).collect();
    assert_eq!(texts, ["Which drink?", "Pick a food."]);
}

#[test]
fn only_a_question_uses_up_the_text_before_it() {
    let text = format!(
        "Which drink?\n[[hatch_widget:some-page]]\n[[hatch_widget:widget-more]]\n\
         [[hatch_widget:{DRINKS}]]\n"
    );
    let texts: Vec<String> = questions_in(&text).into_iter().map(|q| q.0).collect();
    assert_eq!(texts, ["Which drink?"]);
}

#[test]
fn widget_with_one_option_is_a_suggestion_and_not_a_question() {
    let text = "Lunch is ready.\n[[hatch_widget:widget-more]]\n";
    assert!(questions_in(text).is_empty());

    let menu = HashMap::from([("widget-more".to_string(), vec!["Show the menu".to_string()])]);
    let mut suggesting =
        PlainTextChoiceStreamFilter::with_choices(menu.clone(), true).with_questions(true);
    assert_eq!(
        suggesting.push(text) + &suggesting.flush(),
        "Lunch is ready.\n"
    );
    assert_eq!(suggesting.emitted_choices()[0].label, "Show the menu");

    let mut listing = PlainTextChoiceStreamFilter::with_choices(menu, false).with_questions(true);
    let visible = listing.push(text) + &listing.flush();
    assert!(visible.contains("1. Show the menu"), "{visible}");
}

#[test]
fn stream_text_deduper_handles_overlapping_final_assistant_messages_and_blank_line_separation() {
    let mut deduper = StreamTextDeduper::new();
    deduper.record_delta("Hello world");
    assert_eq!(deduper.reconcile_final("Hello world!"), "!");
    assert_eq!(deduper.reconcile_final("Hello world!"), "");

    // Distinct new paragraph -> separated by blank line
    let mut deduper2 = StreamTextDeduper::new();
    deduper2.record_delta("First paragraph.");
    assert_eq!(
        deduper2.reconcile_final("Second completely new paragraph."),
        "\n\nSecond completely new paragraph."
    );
}

#[test]
fn extract_history_events_filters_by_after_chat_event_seq() {
    let payload = json!({
        "chat_events": [
            { "seq": 3, "event_name": "message.assistant" },
            { "seq": 1, "event_name": "message.user" },
            { "seq": 5, "event_name": "message.assistant" }
        ]
    });

    let (events, max_seq) = extract_history_events(&payload, Some(2));
    assert_eq!(max_seq, 5);
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["seq"].as_i64(), Some(3));
    assert_eq!(events[1]["seq"].as_i64(), Some(5));
}

#[tokio::test]
async fn upload_file_chunked_splits_payloads_into_48kb_chunks_and_enforces_download_cap() {
    let received_writes: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let writes_clone = Arc::clone(&received_writes);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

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

        let Some(Ok(WsMessage::Binary(m1))) = ws.next().await else {
            return;
        };
        noise.read_message(&m1, &mut buf).unwrap();
        let n2 = noise.write_message(&[], &mut buf).unwrap();
        ws.send(WsMessage::Binary(buf[..n2].to_vec().into()))
            .await
            .unwrap();
        let Some(Ok(WsMessage::Binary(m3))) = ws.next().await else {
            return;
        };
        noise.read_message(&m3, &mut buf).unwrap();
        let mut transport = noise.into_transport_mode().unwrap();
        let mut rx_chunks: HashMap<i64, HashMap<u32, Vec<u8>>> = HashMap::new();

        while let Some(Ok(WsMessage::Binary(ct))) = ws.next().await {
            let n = transport.read_message(&ct, &mut buf).unwrap();
            let ntf = NoiseTransportFrame::decode(&buf[..n]).unwrap();
            let total = ntf.total_chunks.unwrap_or(1).max(1);
            let chunk_id = ntf.chunk_id.unwrap_or(0);
            let chunk_index = ntf.chunk_index.unwrap_or(0);
            let part_payload = ntf.payload.unwrap_or_default();
            let outer = if total <= 1 {
                part_payload
            } else {
                let bucket = rx_chunks.entry(chunk_id).or_default();
                bucket.insert(chunk_index, part_payload);
                if (bucket.len() as u32) < total {
                    continue;
                }
                let done = rx_chunks.remove(&chunk_id).unwrap();
                let mut combined = Vec::new();
                for i in 0..total {
                    combined.extend_from_slice(&done[&i]);
                }
                combined
            };
            let sreq = ServiceRequest::decode(outer.as_slice()).unwrap();
            let sf = ServiceFrame::decode(sreq.payload.as_slice()).unwrap();
            if let Some(service_frame::Kind::Request(req)) = sf.kind {
                let resp_body = if req.path.starts_with("/media/raw/") {
                    vec![b'Z'; 1024]
                } else {
                    let body: Value = serde_json::from_slice(&req.body).unwrap();
                    writes_clone.lock().unwrap().push(body);
                    serde_json::to_vec(&json!({ "ok": true, "result": { "written": true } }))
                        .unwrap()
                };
                let reply = ServiceFrame {
                    stream_id: sf.stream_id,
                    kind: Some(service_frame::Kind::Response(ApplicationResponse {
                        status: 200,
                        headers: vec![],
                        body: resp_body,
                        end_body: true,
                    })),
                };
                let outer_resp = ServiceResponse {
                    payload: reply.encode_to_vec(),
                }
                .encode_to_vec();
                let parts: Vec<&[u8]> = outer_resp.chunks(NOISE_CHUNK_SIZE).collect();
                for (idx, part) in parts.iter().enumerate() {
                    let frame = NoiseTransportFrame {
                        chunk_id: Some(99),
                        chunk_index: Some(idx as u32),
                        total_chunks: Some(parts.len() as u32),
                        payload: Some(part.to_vec()),
                    }
                    .encode_to_vec();
                    let en = transport.write_message(&frame, &mut buf).unwrap();
                    ws.send(WsMessage::Binary(buf[..en].to_vec().into()))
                        .await
                        .unwrap();
                }
            }
        }
    });

    let gw = Gateway::connect_ws_url(&format!("ws://127.0.0.1:{}", addr.port()), "vm-1", None)
        .await
        .unwrap();

    let tmp = TempDir::new().unwrap();
    let big_file = tmp.path().join("payload.bin");
    let data = vec![b'A'; DEFAULT_UPLOAD_CHUNK_BYTES * 2 + 100];
    fs::write(&big_file, &data).unwrap();

    let res = upload_file_chunked(&gw, &big_file, Some("workspace/uploads/payload.bin"), true)
        .await
        .unwrap();
    assert_eq!(res["chunks"].as_u64(), Some(3));
    {
        let calls = received_writes.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0]["append"].as_bool(), Some(false));
        assert_eq!(calls[1]["append"].as_bool(), Some(true));
        assert_eq!(calls[2]["append"].as_bool(), Some(true));
    }

    // Download with max_bytes=512 should fail on 1024-byte remote file
    let dl_dest = tmp.path().join("dl.bin");
    let err = download_file_bounded(&gw, "workspace/big.bin", &dl_dest, Some(512))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("max_bytes"));
    assert!(!dl_dest.exists());

    // Download with sufficient cap succeeds
    let written = download_file_bounded(&gw, "workspace/big.bin", &dl_dest, Some(2048))
        .await
        .unwrap();
    assert_eq!(written, 1024);
    assert_eq!(fs::read(&dl_dest).unwrap().len(), 1024);

    let _ = Duration::from_secs(1);
    gw.close().await;
}

#[test]
fn is_commentary_payload_detects_top_level_metadata_and_message_metadata_markers() {
    // Top-level markers
    assert!(is_commentary_payload(
        &json!({ "message_kind": "commentary" })
    ));
    assert!(is_commentary_payload(
        &json!({ "message_kind": " Commentary " })
    ));
    assert!(is_commentary_payload(&json!({ "public_commentary": true })));
    assert!(is_commentary_payload(&json!({ "recipient": "commentary" })));
    assert!(is_commentary_payload(&json!({ "channel": "commentary" })));

    // payload["metadata"] markers
    assert!(is_commentary_payload(&json!({
        "metadata": {
            "message_kind": "commentary",
            "public_commentary": true,
            "recipient": "commentary"
        }
    })));

    // payload["message"]["metadata"] markers
    assert!(is_commentary_payload(&json!({
        "message": {
            "metadata": {
                "channel": "commentary"
            }
        }
    })));

    // Normal assistant message returns false
    assert!(!is_commentary_payload(&json!({
        "metadata": {
            "message_kind": "message"
        }
    })));
    assert!(!is_commentary_payload(
        &json!({ "public_commentary": false })
    ));
}

#[test]
fn normalize_remote_path_and_parse_resources_handle_sandbox_uri_and_labels() {
    assert_eq!(
        normalize_remote_path("sandbox://workspace/your_files/foo.jpg").unwrap(),
        "workspace/your_files/foo.jpg"
    );
    assert!(normalize_remote_path("sandbox://workspace/../../etc/passwd").is_err());
    assert!(normalize_remote_path("sandbox:///etc/passwd").is_err());
    assert!(normalize_remote_path(r"sandbox://workspace\foo").is_err());
    assert!(normalize_remote_path("sandbox://workspace/a\0b.jpg").is_err());

    let event = json!({
        "event_name": "delta.presentation",
        "payload": {
            "data": {
                "images": [
                    {
                        "path": "sandbox://workspace/your_files/a.jpg",
                        "label": "EN Home",
                        "mime": "image/jpeg",
                        "byte_len": 12345
                    }
                ],
                "files": [
                    {
                        "path": "sandbox://workspace/archive.zip",
                        "label": "Bundle",
                        "mime": "application/zip",
                        "byte_len": 999
                    }
                ]
            }
        }
    });

    let resources = parse_resources(&event);
    assert_eq!(resources.len(), 2);

    assert_eq!(resources[0]["kind"], "image");
    assert_eq!(resources[0]["name"], "a.jpg");
    assert_eq!(resources[0]["label"], "EN Home");
    assert_eq!(resources[0]["remote_path"], "workspace/your_files/a.jpg");
    assert_eq!(resources[0]["mime_type"], "image/jpeg");
    assert_eq!(resources[0]["size_bytes"], 12345);

    assert_eq!(resources[1]["kind"], "file");
    assert_eq!(resources[1]["name"], "archive.zip");
    assert_eq!(resources[1]["label"], "Bundle");
    assert_eq!(resources[1]["remote_path"], "workspace/archive.zip");
    assert_eq!(resources[1]["mime_type"], "application/zip");
    assert_eq!(resources[1]["size_bytes"], 999);
}

#[test]
fn parse_resources_ignores_browser_task_and_hatch_browser_thumbnails_and_parses_singular_file() {
    // 1. browser_task presentation with latest_screenshot + data.images must return empty
    let browser_task_event = json!({
        "event_name": "delta.presentation",
        "payload": {
            "kind": "browser_task",
            "data": {
                "latest_screenshot": {
                    "url": "sandbox://workspace/.hatch-browser/01.jpg"
                },
                "images": [
                    {
                        "path": "sandbox://workspace/.hatch-browser/02.jpg",
                        "label": "Should Ignore"
                    }
                ]
            }
        }
    });
    assert!(parse_resources(&browser_task_event).is_empty());

    // 2. Non-browser_task event containing a .hatch-browser/ image alongside a real image filters only the thumbnail
    let mixed_images_event = json!({
        "event_name": "delta.presentation",
        "payload": {
            "kind": "image",
            "data": {
                "images": [
                    {
                        "path": "sandbox://workspace/.hatch-browser/thumb.jpg",
                        "label": "Thumb"
                    },
                    {
                        "path": "sandbox://workspace/your_files/real.png",
                        "label": "Real Screenshot",
                        "mime": "image/png",
                        "byte_len": 2048
                    }
                ]
            }
        }
    });
    let mixed = parse_resources(&mixed_images_event);
    assert_eq!(mixed.len(), 1);
    assert_eq!(mixed[0]["kind"], "image");
    assert_eq!(mixed[0]["remote_path"], "workspace/your_files/real.png");
    assert_eq!(mixed[0]["label"], "Real Screenshot");

    // 3. Singular payload.data.file
    let singular_file_event = json!({
        "event_name": "delta.presentation",
        "payload": {
            "kind": "file",
            "data": {
                "file": {
                    "path": "sandbox://workspace/your_files/yodeput-screenshots/yodeput-xyz-screenshots.zip",
                    "label": "yodeput-xyz-screenshots.zip",
                    "mime": "application/zip",
                    "byte_len": 1514230
                }
            }
        }
    });
    let files = parse_resources(&singular_file_event);
    assert_eq!(files.len(), 1);
    assert_eq!(files[0]["kind"], "file");
    assert_eq!(
        files[0]["remote_path"],
        "workspace/your_files/yodeput-screenshots/yodeput-xyz-screenshots.zip"
    );
    assert_eq!(files[0]["label"], "yodeput-xyz-screenshots.zip");
    assert_eq!(files[0]["mime_type"], "application/zip");
    assert_eq!(files[0]["size_bytes"], 1514230);

    // 4. Fallback payload.kind == "image" with payload.image_path
    let fallback_image_event = json!({
        "event_name": "delta.presentation",
        "payload": {
            "kind": "image",
            "image_path": "sandbox://workspace/your_files/fallback.jpg"
        }
    });
    let fallback = parse_resources(&fallback_image_event);
    assert_eq!(fallback.len(), 1);
    assert_eq!(fallback[0]["kind"], "image");
    assert_eq!(
        fallback[0]["remote_path"],
        "workspace/your_files/fallback.jpg"
    );
}

#[test]
fn parse_resources_extracts_video_audio_and_sandbox_fallback_presentations() {
    // 1. Wire shape Muse sends for generated clips: `kind: "video"` + `data.videos[]`.
    let videos = parse_resources(&json!({
        "event_name": "delta.presentation",
        "payload": {
            "kind": "video",
            "display_text": "Test clip",
            "data": {
                "fallback_text": "![Test clip](sandbox://workspace/sessions/s1/gen/clip.mp4)\n",
                "videos": [{
                    "byte_len": 12994409,
                    "duration_ms": 7000,
                    "label": "Test clip",
                    "mime": "video/mp4",
                    "missing": false,
                    "path": "sandbox://workspace/sessions/s1/gen/clip.mp4",
                    "variants": {
                        "original": "https://vm.example.com/media/raw/workspace/sessions/s1/gen/clip.mp4"
                    }
                }]
            }
        }
    }));
    assert_eq!(videos.len(), 1);
    assert_eq!(videos[0]["kind"], "video");
    assert_eq!(videos[0]["name"], "clip.mp4");
    assert_eq!(videos[0]["label"], "Test clip");
    assert_eq!(videos[0]["mime_type"], "video/mp4");
    assert_eq!(videos[0]["size_bytes"], 12994409);
    assert_eq!(
        videos[0]["remote_path"],
        "workspace/sessions/s1/gen/clip.mp4"
    );

    // 2. Singular video plus plural audio.
    let mixed = parse_resources(&json!({
        "event_name": "delta.presentation",
        "payload": {
            "data": {
                "video": { "path": "sandbox://workspace/one.webm" },
                "audios": [{ "path": "sandbox://workspace/voice.mp3", "label": "Voice" }]
            }
        }
    }));
    let mut kinds: Vec<_> = mixed.iter().map(|r| r["kind"].as_str().unwrap()).collect();
    kinds.sort_unstable();
    assert_eq!(kinds, ["audio", "video"]);

    // 3. A kind this client does not know yet still delivers the file named in `fallback_text`.
    let unknown = parse_resources(&json!({
        "event_name": "delta.presentation",
        "payload": {
            "kind": "document",
            "fallback_text": "[Deck](sandbox://workspace/out/deck.pptx)\n",
            "data": { "document": "opaque" }
        }
    }));
    assert_eq!(unknown.len(), 1);
    assert_eq!(unknown[0]["kind"], "file");
    assert_eq!(unknown[0]["label"], "Deck");
    assert_eq!(unknown[0]["remote_path"], "workspace/out/deck.pptx");

    // 4. External links and files the VM reports as missing are never treated as downloads.
    for payload in [
        json!({
            "kind": "external_link",
            "fallback_text": "[Approve](https://login.example.com/a/1)\n",
            "data": { "url": "https://login.example.com/a/1" }
        }),
        json!({
            "kind": "video",
            "fallback_text": "![Gone](sandbox://workspace/gone.mp4)\n",
            "data": { "videos": [{ "path": "sandbox://workspace/gone.mp4", "missing": true }] }
        }),
    ] {
        let event = json!({ "event_name": "delta.presentation", "payload": payload });
        assert!(parse_resources(&event).is_empty(), "{event}");
    }
}

#[test]
fn event_session_id_extracts_chat_thread_and_nested_task_context_ids() {
    use mused_core::media::event_session_id;

    assert_eq!(
        event_session_id(&json!({
            "event_name": "delta.presentation",
            "payload": { "task_context": { "chat_id": "sess-from-task-ctx" } }
        }))
        .as_deref(),
        Some("sess-from-task-ctx")
    );
    assert_eq!(
        event_session_id(&json!({
            "event_name": "subagent.progress",
            "payload": { "data": { "chat_id": "sess-from-data" } }
        }))
        .as_deref(),
        Some("sess-from-data")
    );
    assert_eq!(
        event_session_id(&json!({
            "event_name": "delta.text",
            "thread_id": "sess-from-thread-id",
            "payload": {}
        }))
        .as_deref(),
        Some("sess-from-thread-id")
    );
}

#[test]
fn harvest_gates_never_hide_widget_choices_or_resources_fixture_sweep() {
    use mused_core::media::{
        extract_widget_choices, resources_maybe_present, widget_choices_maybe_present,
    };

    // Payload shapes swept for the widget gate: gate=false must imply the
    // deep extractor finds nothing. Includes the shapes the streaming loop
    // actually harvests from (delta widgets, nested options, JSON strings).
    let widget_payloads: Vec<Value> = vec![
        json!({}),
        json!({"message_id": "m1", "delta": "plain text"}),
        json!({"delta": "[[hatch_widget:widget-11111111-2222-3333-4444-555555555555]]"}),
        json!({"widgets": [{"id": "w_12345678", "type": "choice", "options": [{"label": "Continue"}, {"label": "Explain more"}]}]}),
        json!({"options": [{"label": "A"}], "id": "widget-11111111-2222-3333-4444-555555555555"}),
        json!({"choices": ["A", "B"], "type": "choice"}),
        json!({"nested": {"deep": [{"options": [{"label": "X"}]}]}}),
        json!({"data": "{\"options\": [{\"label\": \"A\"}], \"type\": \"choice\"}"}),
        json!({"data": "[{\"choices\": [\"A\"], \"kind\": \"options\"}]"}),
        json!({"data": "not json at all"}),
        json!({"data": "{broken json"}),
        json!({"options": []}),
        json!({"options": "A"}),
        json!({"options": [{"nolabel": 1}]}),
        json!([{"options": [{"label": "A"}], "type": "choice"}]),
        json!("plain string"),
        json!(42),
        Value::Null,
    ];
    for payload in &widget_payloads {
        if !widget_choices_maybe_present(payload) {
            assert!(
                extract_widget_choices(payload).is_empty(),
                "widget gate false but extractor found choices in {payload}"
            );
        }
    }
    // Known harvestable shapes must pass the gate.
    for payload in [
        json!({"widgets": [{"id": "w_12345678", "type": "choice", "options": [{"label": "Continue"}]}]}),
        json!({"choices": ["A"], "type": "choice"}),
    ] {
        assert!(
            widget_choices_maybe_present(&payload),
            "gate missed {payload}"
        );
        assert!(!extract_widget_choices(&payload).is_empty());
    }
    // Nested options without an id/kind may extract to nothing, but the
    // gate must still pass them through (false positives are allowed).
    assert!(widget_choices_maybe_present(
        &json!({"nested": {"options": [{"label": "X"}]}})
    ));
    // Ordinary text deltas skip the walk.
    assert!(!widget_choices_maybe_present(&json!({
        "message_id": "m1", "message_seq": 100, "delta": "hello world"
    })));

    // Event shapes swept for the resource gate: gate=false must imply the
    // parser yields nothing.
    let resource_events: Vec<Value> = vec![
        json!({}),
        json!({"event_name": "delta.text_append", "payload": {"message_id": "m1", "delta": "hi"}}),
        json!({"event_name": "delta.text_append", "payload": {"delta": "hi", "resources": [{"remote_path": "workspace/a.txt"}]}}),
        json!({"resources": [{"uri": "sandbox://workspace/a.txt"}], "payload": {}}),
        json!({"resources": [], "payload": {}}),
        json!({"resources": ["not-an-object"], "payload": {}}),
        json!({"event_name": "delta.presentation", "payload": {"data": {"images": [{"remote_path": "workspace/i.png"}]}}}),
        json!({"event_name": "delta.presentation", "payload": {"data": {"image": {"remote_path": "workspace/i.png"}}}}),
        json!({"event_name": "delta.presentation", "payload": {"data": {"files": [{"remote_path": "workspace/f.pdf", "missing": true}]}}}),
        json!({"event_name": "delta.presentation", "payload": {"fallback_text": "see [a](sandbox://workspace/a.txt)"}}),
        json!({"event_name": "delta.presentation", "payload": {"data": {"fallback_text": "[a](sandbox://workspace/a.txt)"}}}),
        json!({"event_name": "delta.presentation", "payload": {"fallback_text": "no links here"}}),
        json!({"payload": {"kind": "image", "image_path": "workspace/i.png"}}),
        json!({"payload": {"kind": "image", "image_path": "  "}}),
        json!({"payload": {"kind": "browser_task", "resources": [{"remote_path": "workspace/a.txt"}]}}),
        json!({"kind": "browser_task", "payload": {"resources": [{"remote_path": "workspace/a.txt"}]}}),
        json!({"payload": {"data": {"videos": [], "audios": "nope", "file": null}}}),
        json!([{"payload": {"resources": [{"name": "a.txt"}]}}]),
        json!([]),
        json!("plain"),
        Value::Null,
    ];
    for event in &resource_events {
        if !resources_maybe_present(event) {
            assert!(
                parse_resources(event).is_empty(),
                "resource gate false but parser found resources in {event}"
            );
        }
    }
    // Known harvestable shapes must pass the gate.
    for event in [
        json!({"payload": {"resources": [{"remote_path": "workspace/a.txt"}]}}),
        json!({"resources": [{"name": "a.txt"}], "payload": {}}),
        json!({"event_name": "delta.presentation", "payload": {"data": {"images": [{"remote_path": "workspace/i.png"}]}}}),
        json!({"event_name": "delta.presentation", "payload": {"fallback_text": "[a](sandbox://workspace/a.txt)"}}),
        json!({"payload": {"kind": "image", "image_path": "workspace/i.png"}}),
    ] {
        assert!(resources_maybe_present(&event), "gate missed {event}");
        assert!(
            !parse_resources(&event).is_empty(),
            "parser empty for {event}"
        );
    }
    // Ordinary text deltas skip the parse.
    assert!(!resources_maybe_present(&json!({
        "event_name": "delta.text_append",
        "payload": {"message_id": "m1", "delta": "hello"}
    })));
}

#[test]
fn owned_extract_matches_borrowed_extract_and_history_max_seq_fixture_sweep() {
    use mused_core::media::{extract_history_events_owned, history_max_seq};
    let payloads: Vec<Value> = vec![
        json!([
            {"seq": 3, "id": "c"}, "junk", {"seq": 1, "id": "a"},
            {"seq": 3, "id": "c2"}, {"seq": -2, "id": "neg"}, {"id": "noseq"}, 42
        ]),
        json!({"chat_events": [{"seq": 2}, {"seq": 9}], "events": [{"seq": 100}]}),
        json!({"chat_events": "nope", "events": [{"seq": 4}, {"seq": 4, "id": "b"}]}),
        json!({"messages": [{"seq": 7}]}),
        json!({"items": []}),
        json!({"other": [{"seq": 5}]}),
        json!("scalar"),
        Value::Null,
    ];
    for payload in &payloads {
        assert_eq!(
            history_max_seq(payload),
            extract_history_events(payload, None).1,
            "max seq for {payload}"
        );
        for after in [None, Some(0), Some(2), Some(-5), Some(1000)] {
            assert_eq!(
                extract_history_events(payload, after),
                extract_history_events_owned(payload.clone(), after),
                "after={after:?} payload={payload}"
            );
        }
    }
}

#[test]
fn borrowed_text_refs_and_transcript_cow_preserve_precedence() {
    use mused_core::media::{
        event_text, event_text_ref, extract_transcript_text, extract_transcript_text_cow,
        payload_text_ref,
    };
    use std::borrow::Cow;
    assert_eq!(
        payload_text_ref(&json!({"display_text": "d", "content": "c"})),
        "d"
    );
    assert_eq!(payload_text_ref(&json!({"content": "c"})), "c");
    assert_eq!(payload_text_ref(&json!({})), "");
    for ev in [
        json!({"payload": {"display_text": "pd", "content": "pc"}, "display_text": "ed", "text": "et"}),
        json!({"payload": {"content": "pc"}, "display_text": "ed"}),
        json!({"display_text": "ed", "text": "et"}),
        json!({"text": "et"}),
        json!({}),
    ] {
        assert_eq!(event_text_ref(&ev), event_text(&ev));
    }

    let single = json!({"transcript": {"messages": [
        {"role": "user", "content": "skip"},
        {"role": "assistant", "content": [{"type": "text", "text": "only"}]}
    ]}, "display_text": "fallback"});
    assert!(matches!(
        extract_transcript_text_cow(&single),
        Cow::Borrowed("only")
    ));

    let multi = json!({"transcript": {"messages": [
        {"role": "assistant", "content": "one "},
        {"content": [{"type": "text", "text": ""}, {"type": "text", "text": "two"}, {"type": "image", "text": "no"}]}
    ]}});
    assert_eq!(extract_transcript_text_cow(&multi), "one two");
    assert_eq!(extract_transcript_text(&multi), "one two");

    let fallback = json!({"transcript": {"messages": []}, "content": "fb"});
    assert!(matches!(
        extract_transcript_text_cow(&fallback),
        Cow::Borrowed("fb")
    ));
}

#[test]
fn collect_and_reply_gate_match_ungated_semantics_fixture_sweep() {
    use mused_core::media::{
        collect_turn_reply, has_turn_reply_or_streaming, latest_streaming_reply,
    };
    let ev = |seq: i64, name: &str, payload: Value| json!({"seq": seq, "event_name": name, "payload": payload});
    let user = |seq| ev(seq, "message.user", json!({"display_text": "q"}));
    let reply = |seq| ev(seq, "message.assistant", json!({"display_text": "done"}));
    let streaming = |seq| {
        ev(
            seq,
            "message.assistant",
            json!({"display_text": "part", "streaming": true}),
        )
    };
    let commentary = |seq| {
        ev(
            seq,
            "message.assistant",
            json!({"display_text": "thinking", "message_kind": "commentary"}),
        )
    };
    let empty_assistant = |seq| ev(seq, "message.assistant", json!({"display_text": ""}));
    let cases: Vec<Vec<Value>> = vec![
        vec![],
        vec![user(1)],
        vec![user(1), reply(2)],
        vec![user(1), streaming(2)],
        vec![streaming(1), reply(2)],
        vec![reply(1), streaming(2)],
        vec![reply(1), user(2), streaming(3)],
        vec![user(1), reply(2), user(3), reply(4)],
        vec![commentary(1), reply(2)],
        vec![empty_assistant(1), user(2), streaming(3)],
        vec![reply(2), reply(1)],
        vec![user(5), streaming(6)],
    ];
    for events in &cases {
        for baseline in [0, 1, 5] {
            assert_eq!(
                has_turn_reply_or_streaming(events, baseline),
                collect_turn_reply(events, baseline).is_some()
                    || latest_streaming_reply(events, baseline).is_some(),
                "baseline={baseline} events={events:?}"
            );
        }
    }

    // Widget choices and resources survive the gates; duplicate resources
    // across turn events dedupe exactly as the array form did.
    let events = vec![
        user(1),
        ev(
            2,
            "delta.presentation",
            json!({"resources": [{"path": "workspace/a.txt"}]} ),
        ),
        ev(
            3,
            "message.assistant",
            json!({
                "display_text": " pick ",
                "widgets": [{"id": "w_12345678", "type": "choice", "options": [{"label": "Continue"}]}]
            }),
        ),
        ev(
            4,
            "delta.presentation",
            json!({"resources": [{"path": "workspace/a.txt"}, {"path": "workspace/b.txt"}]} ),
        ),
        ev(5, "message.assistant", json!({"display_text": "second"})),
    ];
    let collected = collect_turn_reply(&events, 0).expect("reply collected");
    assert_eq!(collected["seq"], json!(5));
    assert_eq!(collected["text"], json!("pick\n\nsecond"));
    assert_eq!(collected["resources"].as_array().map(Vec::len), Some(2));
    assert!(!collected["choices"].as_object().unwrap().is_empty());

    let summary = mused_core::media::collect_turn_reply_summary(&events, 0).unwrap();
    for field in ["seq", "text", "resources", "choices"] {
        assert_eq!(summary[field], collected[field], "summary field {field}");
    }
    assert_eq!(summary["turn_events"], json!([]));

    let plain = collect_turn_reply(&[user(1), reply(2)], 0).unwrap();
    assert_eq!(plain["resources"], json!([]));
    assert_eq!(plain["choices"], json!({}));
}

#[test]
fn incremental_reconcile_identical_chunks_including_reformat() {
    use mused_core::media::compute_safe_remainder;

    // Growing final over many snapshots: chunks are exact suffixes and
    // concatenate to the final text; a repeat yields nothing.
    let words: Vec<String> = (0..200).map(|i| format!("word{i}")).collect();
    let full = words.join(" ");
    let mut deduper = StreamTextDeduper::new();
    let mut emitted = String::new();
    for end in (10..=200).step_by(10) {
        let snapshot = words[..end].join(" ");
        let chunk = deduper.reconcile_final(&snapshot);
        emitted.push_str(&chunk);
        assert_eq!(emitted, snapshot);
    }
    assert_eq!(deduper.reconcile_final(&full), "");
    assert_eq!(deduper.streamed_text(), full);

    // Whitespace reformat after a verified exact prefix: anchors miss,
    // full fallback produces the identical chunk.
    let mut deduper = StreamTextDeduper::new();
    deduper.record_delta("alpha  beta\n\ngamma del");
    assert_eq!(deduper.reconcile_final("alpha  beta\n\ngamma del"), "");
    let reformatted = "alpha beta gamma delta epsilon";
    let expected = compute_safe_remainder(deduper.streamed_text(), reformatted);
    assert_eq!(expected, "ta epsilon");
    assert_eq!(deduper.reconcile_final(reformatted), expected);

    // Changed tail anchor also falls back to the full scan.
    let mut deduper = StreamTextDeduper::new();
    let streamed = "one two three four five six seven eight nine ten eleven twelve";
    deduper.record_delta(streamed);
    assert_eq!(deduper.reconcile_final(streamed), "");
    let changed = "one two three four five six seven eight nine ten eleven CHANGED plus more";
    let expected = compute_safe_remainder(streamed, changed);
    assert_eq!(deduper.reconcile_final(changed), expected);

    // Preview does not record; caller records separator + chunk, and the
    // next preview of the same final is empty (identical to full scan).
    let mut deduper = StreamTextDeduper::new();
    deduper.record_delta("Hello");
    let rem = deduper.reconcile_preview("Hello world");
    assert_eq!(rem, " world");
    assert_eq!(deduper.streamed_text(), "Hello");
    deduper.record_delta("\n\n");
    deduper.record_delta(&rem);
    assert_eq!(deduper.reconcile_preview("Hello world"), "");

    // Unicode anchors on char boundaries, growing final.
    let mut deduper = StreamTextDeduper::new();
    let base = "\u{1f600}\u{4e16}\u{754c}".repeat(30);
    deduper.record_delta(&base);
    assert_eq!(deduper.reconcile_final(&base), "");
    let grown = format!("{base} tail");
    assert_eq!(deduper.reconcile_final(&grown), " tail");
    assert_eq!(deduper.reconcile_final(&grown), "");

    // Distinct paragraph still gets blank-line separation.
    let mut deduper = StreamTextDeduper::new();
    deduper.record_delta("First paragraph here.");
    assert_eq!(
        deduper.reconcile_final("Second completely new paragraph."),
        "\n\nSecond completely new paragraph."
    );
}
