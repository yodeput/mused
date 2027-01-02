//! Unit and integration tests for the built-in `desktop.*` tools: in-process image encoding and
//! frame-hash de-duplication, observe snapshots / refs / selectors / diffs, evdev key mapping,
//! `.desktop` entry matching, `run_steps` v2 validation, tool descriptors, and (on Linux) an
//! end-to-end observe → act → wait_for run against a mock AT-SPI registry on a private D-Bus.

use std::collections::BTreeMap;
use std::time::Duration;

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use mused_acp::desktop::{
    apps, base64_encode, build_snapshot, crop_rect, diff_snapshots, frame_hash, hashes_match,
    header_json, key_plan, keys, parse_run_steps_plan, parse_selector, parse_since_epoch,
    parse_wait_duration_secs, pointer_plan, process_image, process_image_with_annotations,
    render_tree, resolve_ref, resolve_selector, sensitive_reason, typing_auto_paste,
    typing_pace_ms, typing_plan, wait_for_poll_sleep, zoom_region_for_bounds, ActAction,
    BuiltInDesktop, CapturedFrame, ElementBounds, EncodeOptions, MatchOp, ObserveOptions,
    RawElement, RawNode, RawTree, RefResolution, ReturnState, SelectorClause, SelectorField,
    StepAction, TreeDiff, TypingCaps, WaitCondition, ATSPI_ROLE_NAMES, DEFAULT_STABLE_MS,
    DESKTOP_TOOL_NAMES, MAX_WAIT_FOR_TIMEOUT_SECS,
};

fn cancel() -> CancellationToken {
    CancellationToken::new()
}

/// Environment that keeps every test away from the real desktop session: no inherited
/// session variables and an unreachable D-Bus address, so observe backends report
/// `unavailable` instead of touching the user's windows.
fn hermetic_env() -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert(
        "DBUS_SESSION_BUS_ADDRESS".to_string(),
        "unix:path=/nonexistent/mused-desktop-test-bus".to_string(),
    );
    env.insert("MUSED_MCP_INHERIT_DESKTOP_ENV".to_string(), "0".to_string());
    env
}

fn el(role: &str, name: &str) -> RawNode {
    RawNode {
        el: RawElement {
            role: role.to_string(),
            name: name.to_string(),
            ..RawElement::default()
        },
        children: Vec::new(),
    }
}

fn button(name: &str, x: i32, y: i32) -> RawNode {
    RawNode {
        el: RawElement {
            role: "push_button".into(),
            name: name.into(),
            bounds: Some(ElementBounds { x, y, w: 80, h: 24 }),
            states: vec!["enabled".into(), "focusable".into()],
            actions: vec!["click".into()],
            locator: format!("bus\u{1f}/root/{name}"),
            ..RawElement::default()
        },
        children: Vec::new(),
    }
}

fn entry(name: &str, value: &str) -> RawNode {
    RawNode {
        el: RawElement {
            role: "entry".into(),
            name: name.into(),
            value: Some(value.into()),
            bounds: Some(ElementBounds {
                x: 10,
                y: 10,
                w: 200,
                h: 24,
            }),
            states: vec!["enabled".into(), "focusable".into(), "editable".into()],
            ..RawElement::default()
        },
        children: Vec::new(),
    }
}

/// Settings dialog: a labelled slider, two buttons and a search field inside a panel.
fn settings_tree(cancel_name: &str) -> RawTree {
    let mut panel = el("panel", "");
    panel.children.push(el("label", "Speed"));
    panel.children.push(RawNode {
        el: RawElement {
            role: "slider".into(),
            name: "Speed".into(),
            value: Some("42".into()),
            states: vec!["enabled".into()],
            ..RawElement::default()
        },
        children: Vec::new(),
    });
    panel.children.push(button("OK", 120, 340));
    panel.children.push(button(cancel_name, 210, 340));
    let mut root = el("window", "Settings");
    root.children.push(panel);
    root.children.push(entry("Search", "hello"));
    RawTree {
        app: "mock-app".into(),
        window_title: "Settings".into(),
        window_id: "w1".into(),
        root,
        truncated: false,
        bounds_note: None,
    }
}

fn shift_bounds(node: &mut RawNode, dx: i32, dy: i32) {
    if let Some(b) = node.el.bounds.as_mut() {
        b.x += dx;
        b.y += dy;
    }
    for c in node.children.iter_mut() {
        shift_bounds(c, dx, dy);
    }
}

fn snapshot(
    tree: RawTree,
    epoch: u64,
    interactive_only: bool,
    max_elements: usize,
) -> mused_acp::desktop::ObserveSnapshot {
    build_snapshot(
        tree,
        &ObserveOptions {
            interactive_only,
            max_elements,
            ..ObserveOptions::default()
        },
        epoch,
        "atspi",
        Duration::from_millis(5),
    )
}

// ---------------------------------------------------------------------------
// P0.4 — in-process capture, frame hash, if_changed_since
// ---------------------------------------------------------------------------

fn gradient_png(width: u32, height: u32) -> Vec<u8> {
    let img = image::RgbImage::from_fn(width, height, |x, y| {
        image::Rgb([(x % 256) as u8, (y % 256) as u8, ((x + y) % 256) as u8])
    });
    let mut buf = std::io::Cursor::new(Vec::new());
    img.write_to(&mut buf, image::ImageFormat::Png)
        .expect("encode png fixture");
    buf.into_inner()
}

#[test]
fn image_crop_resize_encode_frame_hash_and_dedup() {
    let png = gradient_png(640, 360);
    assert_eq!(
        mused_acp::desktop::parse_image_dimensions(&png),
        Some((640, 360))
    );

    // Crop in-process, resize to max_width with the Triangle filter, JPEG encode.
    let opts = EncodeOptions {
        region: Some([10, 10, 100, 50]),
        crop: true,
        max_width: 50,
        quality: 80,
    };
    let jpeg = process_image(&png, &opts).expect("process jpeg");
    assert_eq!(jpeg.mime, "image/jpeg");
    assert_eq!((jpeg.width, jpeg.height), (50, 25));
    assert!(jpeg.bytes.starts_with(&[0xFF, 0xD8, 0xFF]));
    assert_eq!(
        mused_acp::desktop::parse_image_dimensions(&jpeg.bytes),
        Some((50, 25))
    );

    // No crop, no upscale, lossless PNG.
    let opts = EncodeOptions {
        region: None,
        crop: false,
        max_width: 1280,
        quality: 0,
    };
    let out = process_image(&png, &opts).expect("process png");
    assert_eq!(out.mime, "image/png");
    assert_eq!((out.width, out.height), (640, 360));
    assert!(out.bytes.starts_with(b"\x89PNG\r\n\x1a\n"));

    // Region outside the frame is a structured error; crop rects are clamped to the frame.
    let opts = EncodeOptions {
        region: Some([5000, 5000, 10, 10]),
        crop: true,
        max_width: 1280,
        quality: 80,
    };
    assert!(process_image(&png, &opts).is_err());
    assert_eq!(
        crop_rect((100, 100), [90, 90, 50, 50]),
        Some((90, 90, 10, 10))
    );
    assert_eq!(crop_rect((100, 100), [-20, -20, 10, 10]), None);

    // Frame hashing: deterministic, 64 lowercase hex chars, prefix matching for if_changed_since.
    let h1 = frame_hash(&jpeg.bytes);
    assert_eq!(h1, frame_hash(&jpeg.bytes));
    assert_eq!(h1.len(), 64);
    assert!(h1
        .bytes()
        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
    assert_ne!(h1, frame_hash(&out.bytes));
    assert!(hashes_match(&h1, &h1));
    assert!(hashes_match(&h1[..16], &h1));
    assert!(hashes_match(&h1[..16].to_ascii_uppercase(), &h1));
    assert!(!hashes_match("short", &h1));
    assert!(!hashes_match("00000000", &h1));
    let wrong = format!("zzzz{}", &h1[4..16]);
    assert!(!hashes_match(&wrong, &h1));
}

#[tokio::test]
async fn screenshot_pipeline_caches_mapping_and_skips_unchanged_frames() {
    let png = gradient_png(640, 360);
    let desktop = BuiltInDesktop::new(None);
    let frame = CapturedFrame {
        raw: png.clone(),
        backend: "test",
        region: Some([0, 0, 640, 360]),
        crop: false,
        layout: Some((0, 0, 640, 360)),
        capture_ms: 7,
    };
    let opts = EncodeOptions {
        region: None,
        crop: false,
        max_width: 1280,
        quality: 80,
    };
    let first = desktop
        .process_captured_frame(frame.clone(), opts, None)
        .await
        .expect("first frame");
    assert!(!first.is_error);
    assert_eq!(first.media.len(), 1);
    assert_eq!(first.media[0].mime_type, "image/jpeg");
    assert!(!first.media[0].data_base64.is_empty());
    assert!(first.text.contains("Screenshot captured via test"));
    assert!(first.text.contains("image 640x360 (image/jpeg"));
    assert!(first.text.contains("capture 7ms"));
    assert!(first.text.contains("encode "));
    assert!(first.text.contains("total "));
    assert!(first.text.contains("frame_hash "));
    let meta = desktop.last_screenshot().expect("meta cached");
    assert!(meta.path.exists(), "last screenshot copy kept on disk");
    assert_eq!((meta.width, meta.height), (640, 360));
    assert_eq!(meta.hash.len(), 64);
    let mapping = desktop.last_mapping().expect("mapping cached");
    assert_eq!(
        (
            mapping.image_width,
            mapping.image_height,
            mapping.screen_width,
            mapping.screen_height
        ),
        (640, 360, 640, 360)
    );
    assert_eq!(
        desktop.resolve_coordinates(320.0, 180.0, None),
        ((320, 180), "screenshot")
    );

    // Same frame + previous hash -> unchanged, zero media bytes.
    let again = desktop
        .process_captured_frame(frame.clone(), opts, Some(&meta.hash[..16]))
        .await
        .expect("dedup frame");
    assert!(!again.is_error);
    assert!(again.media.is_empty(), "unchanged frames carry no image");
    assert!(again.text.contains("\"unchanged\":true"), "{}", again.text);

    // Different hash -> new image.
    let changed = desktop
        .process_captured_frame(frame.clone(), opts, Some("0000000000000000"))
        .await
        .expect("changed frame");
    assert_eq!(changed.media.len(), 1);

    // A region capture maps image coordinates onto the region's origin and size.
    let region_frame = CapturedFrame {
        raw: gradient_png(100, 50),
        backend: "test",
        region: Some([-100, 50, 100, 50]),
        crop: false,
        layout: Some((-100, 50, 700, 410)),
        capture_ms: 1,
    };
    desktop
        .process_captured_frame(region_frame, opts, None)
        .await
        .expect("region frame");
    let m = desktop.last_mapping().unwrap();
    assert_eq!((m.origin_x, m.origin_y, m.screen_width), (-100, 50, 100));
    assert_eq!(
        desktop.resolve_coordinates(50.0, 25.0, None),
        ((-50, 75), "screenshot")
    );
    let _ = std::fs::remove_file(&meta.path);
}

// ---------------------------------------------------------------------------
// P0.1 — snapshots, refs, selectors, redaction, diffing
// ---------------------------------------------------------------------------

#[test]
fn snapshot_assigns_refs_filters_interactive_and_truncates() {
    let snap = snapshot(settings_tree("Cancel"), 1, true, 500);
    assert_eq!(snap.epoch, 1);
    assert_eq!(snap.backend, "atspi");
    assert_eq!(snap.app, "mock-app");
    assert_eq!(snap.window_title, "Settings");
    assert_eq!(snap.root_ref.as_deref(), Some("e1"));
    assert!(!snap.truncated);
    let names: Vec<&str> = snap.elements.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["Settings", "Speed", "OK", "Cancel", "Search"]);
    let ok = snap.find("e3").unwrap();
    assert_eq!(ok.role, "push_button");
    assert!(ok.interactive);
    assert_eq!(ok.depth, 1, "the excluded panel does not add indentation");
    assert_eq!(ok.ancestor_path, vec!["window:Settings", "panel:"]);
    assert_eq!(ok.path, vec![0, 2]);
    assert_eq!(ok.click_action_index(), Some(0));
    assert_eq!(snap.find("E3").unwrap().ref_id, "e3");
    assert_eq!(snap.find("ref:e3").unwrap().ref_id, "e3");
    assert!(snap.find("e99").is_none());
    let search = snap.find("e5").unwrap();
    assert_eq!(search.value.as_deref(), Some("hello"));
    assert_eq!(search.depth, 1, "entry is a direct child of the window");
    assert_eq!(snap.find("e2").unwrap().value.as_deref(), Some("42"));

    // interactive_only=false keeps labels and containers, with indentation by included depth.
    let full = snapshot(settings_tree("Cancel"), 2, false, 500);
    assert_eq!(full.elements.len(), 7);
    let label = full.elements.iter().find(|e| e.role == "label").unwrap();
    assert_eq!(label.depth, 2);
    assert!(!label.interactive);

    // The cap keeps the root and interactive elements first, and flags truncation.
    let capped = snapshot(settings_tree("Cancel"), 3, true, 3);
    assert!(capped.truncated);
    assert_eq!(capped.elements.len(), 3);
    assert_eq!(capped.elements[0].name, "Settings");
    assert!(capped.elements[1..].iter().all(|e| e.interactive));
    assert!(!snapshot(settings_tree("Cancel"), 4, false, 8).truncated);

    // Rendering: compact tree lines with bounds, flags and actions.
    let text = render_tree(&snap);
    assert!(
        text.contains("[e3] push_button \"OK\" @(120,340,80,24) actions=click"),
        "{text}"
    );
    assert!(text.contains("[e5] entry \"Search\" =\"hello\" @(10,10,200,24) editable"));
    assert!(
        text.starts_with("[e1] window \"Settings\"\n  [e2] slider"),
        "{text}"
    );
    let header = header_json(&snap);
    assert!(header.contains("\"elements\":5"));
    assert!(header.contains("\"truncated\":false"));
    assert!(header.contains("\"backend\":\"atspi\""));

    // Password fields never carry their text; the password flag is set instead.
    let mut pw = el("password_text", "PIN");
    pw.el.value = Some("1234".into());
    let tree = RawTree {
        root: pw,
        ..RawTree::default()
    };
    let snap = build_snapshot(tree, &ObserveOptions::default(), 9, "uia", Duration::ZERO);
    assert_eq!(snap.elements[0].value.as_deref(), Some("[redacted]"));
    assert!(snap.elements[0].states.contains(&"password".to_string()));
    assert!(render_tree(&snap).contains("password"));

    // Disabled controls are flagged; enabled ones are not.
    let mut disabled = button("Save", 0, 0);
    disabled.el.states.clear();
    let mut root = el("window", "W");
    root.children.push(disabled);
    let tree = RawTree {
        root,
        ..RawTree::default()
    };
    let snap = build_snapshot(tree, &ObserveOptions::default(), 9, "uia", Duration::ZERO);
    assert!(snap.elements[1].states.contains(&"disabled".to_string()));
    assert!(!snap.elements[1].is_enabled());
    assert!(snap.elements[0].states.is_empty());
    assert!(mused_acp::desktop::is_interactive(
        "text",
        &["editable".to_string()],
        &[]
    ));
    assert!(!mused_acp::desktop::is_interactive("text", &[], &[]));
    assert!(mused_acp::desktop::is_interactive(
        "panel",
        &[],
        &["click".to_string()]
    ));
    assert!(!mused_acp::desktop::is_interactive("panel", &[], &[]));
}

#[test]
fn selectors_parse_and_match_roles_names_and_states() {
    let sel = parse_selector("role:Button && name:Submit").unwrap();
    assert_eq!(sel.clauses.len(), 2);
    assert_eq!(
        sel.clauses[1],
        SelectorClause {
            field: Some(SelectorField::Name),
            op: MatchOp::Contains,
            value: "Submit".to_string(),
        }
    );
    assert!(parse_selector("").is_err());
    assert!(parse_selector("bogus:x").is_err());
    assert!(parse_selector("name:").is_err());
    assert_eq!(parse_selector("only && ").unwrap().clauses.len(), 1);

    let snap = snapshot(settings_tree("Cancel"), 1, true, 500);
    let matches = |s: &str| -> Vec<String> {
        let sel = parse_selector(s).unwrap();
        snap.matches(&sel).iter().map(|e| e.name.clone()).collect()
    };
    assert_eq!(matches("role:push_button && name:ok"), vec!["OK"]);
    assert_eq!(matches("name=OK"), vec!["OK"]);
    assert_eq!(matches("name:an"), vec!["Cancel"]);
    assert_eq!(matches("cancel"), vec!["Cancel"]);
    assert_eq!(matches("role:AXButton"), vec!["OK", "Cancel"]);
    assert_eq!(matches("role:ControlType.Button"), vec!["OK", "Cancel"]);
    assert_eq!(matches("role:entry"), vec!["Search"]);
    assert_eq!(matches("text:hello"), vec!["Search"]);
    assert_eq!(matches("value:42"), vec!["Speed"]);
    assert_eq!(matches("state:editable"), vec!["Search"]);
    assert_eq!(matches("action:click && name:Cancel"), vec!["Cancel"]);
    assert_eq!(matches("app:mock-app && window:settings").len(), 5);
    assert!(matches("role:push_button && name:Save").is_empty());
    assert_eq!(mused_acp::desktop::clean_role("AXButton"), "push_button");
    assert_eq!(mused_acp::desktop::clean_role("ControlType.Edit"), "entry");
    assert_eq!(mused_acp::desktop::clean_role("push button"), "push_button");
    assert_eq!(mused_acp::desktop::clean_role("entry"), "entry");
    assert_eq!(mused_acp::desktop::normalize_action("AXPress"), "press");
    assert_eq!(mused_acp::desktop::normalize_action("doAction"), "press");
    assert_eq!(
        mused_acp::desktop::normalize_action("Show Menu"),
        "show_menu"
    );
}

#[test]
fn refs_resolve_reprove_identity_or_report_stale_and_ambiguous() {
    let full = snapshot(settings_tree("Cancel"), 1, false, 500);
    let interactive = snapshot(settings_tree("Cancel"), 2, true, 500);
    assert_eq!(full.elements.len(), 7);
    assert_eq!(interactive.elements.len(), 5);

    // Direct hit in the latest snapshot.
    match resolve_ref(std::slice::from_ref(&full), "e3") {
        RefResolution::Found {
            element,
            by_identity,
            moved,
        } => {
            assert_eq!(element.name, "Speed");
            assert!(!by_identity && !moved);
        }
        other => panic!("expected Found, got {other:?}"),
    }
    assert!(matches!(
        resolve_ref(&[], "e3"),
        RefResolution::Unknown { .. }
    ));
    assert!(matches!(
        resolve_ref(std::slice::from_ref(&full), "nope"),
        RefResolution::Unknown { .. }
    ));
    let stale = resolve_ref(std::slice::from_ref(&full), "e99");
    assert!(matches!(stale, RefResolution::Stale { .. }));
    assert!(stale.error_message().starts_with("STALE_REF"));

    // Epoch 3: the Cancel button and the search field are gone; their old refs are stale and
    // the error lists similar elements that still exist.
    let mut shrunk_tree = settings_tree("Cancel");
    shrunk_tree.root.children[0].children.truncate(3);
    shrunk_tree.root.children.truncate(1);
    let shrunk = snapshot(shrunk_tree, 3, true, 500);
    assert_eq!(shrunk.elements.len(), 3);
    let history = vec![shrunk.clone(), full.clone()];
    match resolve_ref(&history, "e6") {
        RefResolution::Stale {
            candidates,
            reason,
            ref_id: _,
        } => {
            assert_eq!(candidates, vec!["[e3] push_button \"OK\""]);
            assert!(
                reason.contains("Cancel") && reason.contains("epoch 1"),
                "{reason}"
            );
        }
        other => panic!("expected Stale, got {other:?}"),
    }
    match resolve_ref(&history, "e7") {
        RefResolution::Stale {
            ref_id: _,
            candidates,
            reason: _,
        } => assert!(candidates.is_empty()),
        other => panic!("expected Stale, got {other:?}"),
    }
    assert!(matches!(
        resolve_ref(&history, "e3"),
        RefResolution::Found { .. }
    ));

    // Different filtering renumbers elements; a ref absent from the latest snapshot is re-proved
    // by identity against it.
    match resolve_ref(&[interactive.clone(), full.clone()], "e6") {
        RefResolution::Found {
            element,
            by_identity,
            moved,
        } => {
            assert!(by_identity && !moved);
            assert_eq!(element.ref_id, "e4");
            assert_eq!(element.name, "Cancel");
        }
        other => panic!("expected Found by identity, got {other:?}"),
    }
    match resolve_ref(&[interactive.clone(), full.clone()], "e7") {
        RefResolution::Found { element, .. } => {
            assert_eq!(element.ref_id, "e5");
            assert_eq!(element.name, "Search");
        }
        other => panic!("expected Found by identity, got {other:?}"),
    }

    // The window moved: identity ignores bounds and flags the element as moved.
    let mut moved_tree = settings_tree("Cancel");
    shift_bounds(&mut moved_tree.root, 500, 300);
    let moved = snapshot(moved_tree, 4, true, 500);
    match resolve_ref(&[moved.clone(), full.clone()], "e6") {
        RefResolution::Found {
            element,
            by_identity,
            moved,
        } => {
            assert!(by_identity && moved);
            assert_eq!(element.bounds.unwrap().x, 710);
        }
        other => panic!("expected Found by identity, got {other:?}"),
    }

    // Two identical buttons (same role, name, bounds and parent) -> a ref that is absent from
    // the latest snapshot is ambiguous, and selectors list both candidates.
    let checkbox = || RawNode {
        el: RawElement {
            role: "check_box".into(),
            name: "Remember me".into(),
            states: vec!["enabled".into()],
            ..RawElement::default()
        },
        children: Vec::new(),
    };
    let mut source_root = el("window", "Settings");
    source_root.children.push(checkbox());
    source_root
        .children
        .push(settings_tree("Cancel").root.children.remove(0));
    source_root.children.push(entry("Search", "hello"));
    source_root.children.push(button("OK", 120, 340));
    let source = snapshot(
        RawTree {
            root: source_root,
            ..RawTree::default()
        },
        5,
        true,
        500,
    );
    assert_eq!(source.elements.len(), 7);
    assert_eq!(source.find("e7").unwrap().name, "OK");
    let mut latest_root = el("window", "Settings");
    latest_root.children.push(checkbox());
    latest_root.children.push(button("OK", 120, 340));
    latest_root.children.push(button("Cancel", 210, 340));
    latest_root.children.push(entry("Search", "hello"));
    latest_root.children.push(button("OK", 120, 340));
    let latest = snapshot(
        RawTree {
            root: latest_root,
            ..RawTree::default()
        },
        6,
        true,
        500,
    );
    assert_eq!(latest.elements.len(), 6);
    match resolve_ref(&[latest.clone(), source.clone()], "e7") {
        RefResolution::Ambiguous { candidates, .. } => assert_eq!(candidates.len(), 2),
        other => panic!("expected Ambiguous, got {other:?}"),
    }
    assert!(resolve_ref(&[latest.clone(), source.clone()], "e7")
        .error_message()
        .starts_with("AMBIGUOUS_TARGET"));
    let err = resolve_selector(std::slice::from_ref(&latest), "name=OK").unwrap_err();
    assert!(err.starts_with("AMBIGUOUS_TARGET"), "{err}");
    assert!(err.contains("e3]") && err.contains("e6]"), "{err}");
    let err = resolve_selector(std::slice::from_ref(&latest), "name=Nothing").unwrap_err();
    assert!(err.starts_with("NOT_FOUND"), "{err}");
    assert!(resolve_selector(&[], "name=OK")
        .unwrap_err()
        .contains("NOT_FOUND"));
    let picked = resolve_selector(std::slice::from_ref(&latest), "name=Cancel").unwrap();
    assert_eq!(picked.bounds.unwrap().x, 210);

    // Visible + enabled matches win over hidden duplicates.
    let mut hidden_tree = settings_tree("Cancel");
    let mut hidden = button("OK", 0, 0);
    hidden.el.states = vec!["offscreen".into()];
    hidden_tree.root.children[0].children.push(hidden);
    let hidden_tree = snapshot(hidden_tree, 7, true, 500);
    let picked = resolve_selector(std::slice::from_ref(&hidden_tree), "name=OK").unwrap();
    assert_eq!(picked.bounds.unwrap().x, 120);
}

#[test]
fn tree_diff_reports_added_removed_and_changed_elements() {
    let before = snapshot(settings_tree("Cancel"), 1, true, 500);
    let mut after_tree = settings_tree("Apply");
    after_tree.root.children[1] = entry("Search", "hello world");
    after_tree.root.children[0].children[2]
        .el
        .bounds
        .as_mut()
        .unwrap()
        .y = 350;
    let after = snapshot(after_tree, 2, true, 500);
    let diff: TreeDiff = diff_snapshots(&before, &after);
    assert_eq!(
        diff.added,
        vec!["+ [e4] push_button \"Apply\" @(210,340,80,24)"]
    );
    assert_eq!(diff.removed, vec!["- [e4] push_button \"Cancel\""]);
    assert_eq!(diff.changed.len(), 2, "{:?}", diff.changed);
    assert!(
        diff.changed
            .iter()
            .any(|c| c.contains("[e3] push_button \"OK\"")
                && c.contains("(120,340,80,24)\u{2192}(120,350,80,24)")),
        "{:?}",
        diff.changed
    );
    assert!(
        diff.changed
            .iter()
            .any(|c| c.contains("value \"hello\"\u{2192}\"hello world\"")),
        "{:?}",
        diff.changed
    );
    assert_eq!(diff.unchanged, 2);
    let text = diff.render(1, 2);
    assert!(text.starts_with("diff epoch 1\u{2192}2: +1 -1 ~2"));
    assert!(diff_snapshots(&before, &before).is_empty());
    assert!(diff_snapshots(&before, &before)
        .render(1, 1)
        .contains("no visible changes"));

    // Repeated identical elements pair up in document order instead of churning.
    let mut list_root = el("window", "L");
    list_root.children.push(button("x", 0, 0));
    list_root.children.push(button("x", 0, 30));
    list_root.children.push(button("x", 0, 60));
    let list_tree = RawTree {
        root: list_root,
        ..RawTree::default()
    };
    let list_a = snapshot(list_tree.clone(), 1, true, 50);
    let mut shorter = list_tree;
    shorter.root.children.remove(1);
    let list_b = snapshot(shorter, 2, true, 50);
    let diff = diff_snapshots(&list_a, &list_b);
    assert_eq!(diff.removed.len(), 1);
    assert!(diff.added.is_empty());
    assert_eq!(diff.unchanged, 2);
}

#[test]
fn sensitive_applications_are_refused_and_redacted() {
    assert!(sensitive_reason("1Password", "").is_some());
    assert!(sensitive_reason("", "Bitwarden - Main").is_some());
    assert!(sensitive_reason("KeePassXC", "test").is_some());
    assert!(sensitive_reason("firefox", "New Tab").is_none());
    assert!(sensitive_reason("vscode", "notes.md").is_none());
}

#[tokio::test]
async fn observe_refuses_sensitive_trees_without_touching_a_backend() {
    let desktop = BuiltInDesktop::new(Some(&hermetic_env()));
    let out = desktop
        .call_tool("desktop.observe", &json!({"app": "Bitwarden"}), cancel())
        .await
        .expect("redaction is not an error");
    assert!(!out.is_error);
    assert!(out.text.contains("\"status\":\"redacted\""), "{}", out.text);
    assert!(out.text.contains("Refused"));
    // Redaction keys off the window title as well.
    let out = desktop
        .call_tool("desktop.observe", &json!({"window": "KeePassXC"}), cancel())
        .await
        .unwrap();
    assert!(out.text.contains("\"status\":\"redacted\""), "{}", out.text);
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"app": "Bitwarden", "root_ref": "e1"}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(out.text.contains("\"status\":\"redacted\""), "{}", out.text);

    // Acting on an unknown ref is refused before any input happens.
    let err = desktop
        .call_tool(
            "desktop.act",
            &json!({"ref": "not-a-ref", "action": "click"}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("STALE_REF"), "{err}");
    let err = desktop
        .call_tool("desktop.act", &json!({"action": "click"}), cancel())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("needs a target"), "{err}");
    let err = desktop
        .call_tool(
            "desktop.act",
            &json!({"ref": "e1", "action": "set_value", "value": ""}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("`value`"), "{err}");
    let err = desktop
        .call_tool("desktop.act", &json!({"x": 1, "y": 2}), cancel())
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Missing `action`"), "{err}");
}

#[test]
fn wait_conditions_parse_and_describe() {
    let cond = WaitCondition::parse(&json!({
        "element": "role:button && name:OK",
        "timeout_secs": 500.0
    }))
    .unwrap();
    assert_eq!(cond.timeout_secs, MAX_WAIT_FOR_TIMEOUT_SECS);
    assert!(cond.needs_tree());
    assert_eq!(cond.describe(), "element `role:button && name:OK`");
    let cond = WaitCondition::parse(&json!({"frame_change": true})).unwrap();
    assert!(!cond.needs_tree());
    assert_eq!(cond.describe(), "a screen frame change");
    let cond = WaitCondition::parse(&json!({"window": "Settings", "timeout_secs": -5.0})).unwrap();
    assert_eq!(cond.timeout_secs, 0.1);
    assert!(WaitCondition::parse(&json!({})).is_err());
    assert!(WaitCondition::parse(&json!({"timeout_secs": 5})).is_err());
}

// ---------------------------------------------------------------------------
// P0.3 — evdev key mapping, chords, backend plans
// ---------------------------------------------------------------------------

#[test]
fn evdev_key_mapping_and_chord_parsing() {
    use keys::*;
    assert_eq!(evdev_key_for_char('a'), Some((KEY_A, false)));
    assert_eq!(evdev_key_for_char('A'), Some((KEY_A, true)));
    assert_eq!(evdev_key_for_char('1'), Some((KEY_1, false)));
    assert_eq!(evdev_key_for_char('!'), Some((KEY_1, true)));
    assert_eq!(evdev_key_for_char('0'), Some((KEY_0, false)));
    assert_eq!(evdev_key_for_char(' '), Some((KEY_SPACE, false)));
    assert_eq!(evdev_key_for_char('\n'), Some((KEY_ENTER, false)));
    assert_eq!(evdev_key_for_char('\t'), Some((KEY_TAB, false)));
    assert_eq!(evdev_key_for_char('~'), Some((KEY_GRAVE, true)));
    assert_eq!(evdev_key_for_char('|'), Some((KEY_BACKSLASH, true)));
    assert_eq!(evdev_key_for_char('é'), None);
    assert_eq!(evdev_key_for_char('\u{1F600}'), None);

    let named = |n: &str| evdev_key_by_name(n).map(|(k, _)| k);
    assert_eq!(named("Return"), Some(28));
    assert_eq!(named("enter"), Some(28));
    assert_eq!(named("Escape"), Some(1));
    assert_eq!(named("Tab"), Some(15));
    assert_eq!(named("BackSpace"), Some(14));
    assert_eq!(named("Delete"), Some(111));
    assert_eq!(named("space"), Some(57));
    assert_eq!(named("Up"), Some(103));
    assert_eq!(named("Down"), Some(108));
    assert_eq!(named("Left"), Some(105));
    assert_eq!(named("Right"), Some(106));
    assert_eq!(named("Home"), Some(102));
    assert_eq!(named("End"), Some(107));
    assert_eq!(named("PageUp"), Some(104));
    assert_eq!(named("Page_Down"), Some(109));
    assert_eq!(named("page down"), Some(109));
    assert_eq!(named("print-screen"), Some(99));
    assert_eq!(named("ctrl"), Some(29));
    assert_eq!(named("shift"), Some(42));
    assert_eq!(named("alt"), Some(56));
    assert_eq!(named("super"), Some(125));
    assert_eq!(named("F1"), Some(59));
    assert_eq!(named("f5"), Some(63));
    assert_eq!(named("f12"), Some(88));
    assert_eq!(named("f13"), Some(183));
    assert_eq!(named("P"), Some(KEY_P));
    assert_eq!(evdev_key_for_char('p'), Some((KEY_P, false)));
    assert_eq!(
        evdev_key_for_char('b'),
        Some((48, false)),
        "QWERTY order, not alphabetical"
    );
    assert_eq!(evdev_key_for_char('Z'), Some((44, true)));
    assert_eq!(LETTER_CODES[0], 30);
    assert_eq!(LETTER_CODES[25], 44);
    assert_eq!(evdev_key_by_name("plus"), Some((KEY_EQUAL, true)));
    assert_eq!(named("not-a-key"), None);
    assert_eq!(named("f25"), None);

    let chord = parse_key_chord("ctrl+shift+p").unwrap();
    assert_eq!(chord.modifiers, vec![29, 42]);
    assert_eq!(
        chord.key,
        Some((KEY_P, false)),
        "the explicit shift modifier carries the shift"
    );
    let chord = parse_key_chord(" Return ").unwrap();
    assert!(chord.modifiers.is_empty());
    assert_eq!(chord.key, Some((28, false)));
    let chord = parse_key_chord("ctrl++").unwrap();
    assert_eq!(chord.modifiers, vec![29]);
    assert_eq!(chord.key, Some((KEY_EQUAL, true)));
    assert_eq!(parse_key_chord("+").unwrap().key, Some((KEY_EQUAL, true)));
    assert_eq!(parse_key_chord("ctrl").unwrap().modifiers, vec![29]);
    assert!(parse_key_chord("").is_err());
    assert!(parse_key_chord("  ").is_err());
    assert!(parse_key_chord("ctrl+banana").is_err());
    assert!(text_is_typeable("echo 'hello'\n"));
    assert!(!text_is_typeable("héllo"));
    assert!(!text_is_typeable("\u{1F600}"));
}

#[test]
#[cfg(target_os = "linux")]
fn uinput_axis_mapping_covers_the_virtual_screen() {
    use mused_acp::desktop::input::uinput::{abs_axis, UI_ABS_SETUP, UI_DEV_SETUP};
    assert_eq!(abs_axis(0, 0, 1920), 0);
    assert_eq!(abs_axis(1919, 0, 1920), 65535);
    assert_eq!(abs_axis(960, 0, 1920), 32785);
    assert_eq!(abs_axis(1919, 0, 1920), 65535);
    assert_eq!(abs_axis(5000, 0, 1920), 65535);
    assert_eq!(abs_axis(-500, 0, 1920), 0);
    assert_eq!(abs_axis(-1920, -1920, 1920), 0);
    assert_eq!(abs_axis(0, -1920, 1920), 65535);
    assert_eq!(
        abs_axis(10, 0, 0),
        65535,
        "degenerate ranges never divide by zero"
    );
    assert_eq!(UI_DEV_SETUP, 0x405c5503);
    assert_eq!(UI_ABS_SETUP, 0x401c5504);
}

#[test]
fn backend_plans_prefer_the_persistent_device_on_wayland() {
    let all = TypingCaps {
        wayland: true,
        uinput: true,
        wtype: true,
        xdotool: true,
        ydotool: true,
    };
    assert_eq!(
        typing_plan(all, true),
        vec!["uinput", "wtype", "xdotool", "ydotool"]
    );
    assert_eq!(typing_plan(all, false), vec!["wtype", "xdotool", "ydotool"]);
    let x11 = TypingCaps {
        wayland: false,
        ..all
    };
    assert_eq!(
        typing_plan(x11, true),
        vec!["xdotool", "uinput", "wtype", "ydotool"]
    );
    let ascii_only = TypingCaps {
        uinput: true,
        ..TypingCaps::default()
    };
    assert_eq!(typing_plan(ascii_only, true), vec!["uinput"]);
    assert!(
        typing_plan(ascii_only, false).is_empty(),
        "US keycodes cannot type non-ASCII"
    );
    assert!(typing_plan(TypingCaps::default(), true).is_empty());

    assert_eq!(
        pointer_plan(true, true, true, true),
        vec!["uinput", "xdotool", "ydotool"]
    );
    assert_eq!(
        pointer_plan(false, true, true, true),
        vec!["xdotool", "uinput", "ydotool"]
    );
    assert_eq!(pointer_plan(true, false, true, false), vec!["xdotool"]);
    assert!(pointer_plan(false, false, false, false).is_empty());
    assert_eq!(key_plan(true, true, false, false), vec!["uinput"]);
    assert_eq!(key_plan(false, false, true, false), vec!["xdotool"]);
    assert_eq!(pointer_plan(true, true, false, false), vec!["uinput"]);
}

// ---------------------------------------------------------------------------
// P0.5 — desktop entries, accessibility flag injection, URLs
// ---------------------------------------------------------------------------

const CHROME_ENTRY: &str = r#"[Desktop Entry]
Version=1.0
Type=Application
Name=Google Chrome
Name[de]=Google Chrome (Deutsch)
GenericName=Web Browser
Exec=/usr/bin/google-chrome-stable %U
TryExec=google-chrome-stable
Icon=google-chrome
StartupWMClass=Google-chrome
X-GNOME-UsesNotifications=true
"#;

const FLATPAK_ENTRY: &str = "[Desktop Entry]\nType=Application\nName=Chromium Web Browser\nExec=flatpak run --branch=stable --arch=x86_64 --command=chromium-browser com.org.Chromium.next @@u %U @@\nIcon=com.org.Chromium.next\nX-Flatpak=com.org.Chromium.next\nStartupWMClass=chromium-browser\n";

#[test]
fn desktop_entries_are_parsed_matched_and_launched_with_accessibility() {
    let entry = apps::parse_desktop_entry(
        CHROME_ENTRY,
        "google-chrome",
        std::path::Path::new("/usr/share/applications/google-chrome.desktop"),
        1,
    )
    .expect("entry parses");
    assert_eq!(entry.name, "Google Chrome");
    assert_eq!(entry.wm_class.as_deref(), Some("Google-chrome"));
    assert_eq!(entry.icon.as_deref(), Some("google-chrome"));
    assert!(!entry.hidden && !entry.terminal);

    let argv = apps::parse_exec_field(
        entry.exec.as_deref().unwrap(),
        &entry.name,
        entry.icon.as_deref(),
        &entry.path,
    );
    assert_eq!(argv, vec!["/usr/bin/google-chrome-stable"]);
    let mut argv = argv;
    assert!(apps::inject_accessibility_flag(&mut argv, &[&entry.id]));
    assert_eq!(argv[1], "--force-renderer-accessibility");
    assert!(
        !apps::inject_accessibility_flag(&mut argv, &[&entry.id]),
        "never duplicated"
    );

    let flatpak = apps::parse_desktop_entry(
        FLATPAK_ENTRY,
        "com.org.Chromium.next",
        std::path::Path::new(
            "/var/lib/flatpak/exports/share/applications/com.org.Chromium.next.desktop",
        ),
        2,
    )
    .expect("flatpak entry parses");
    assert_eq!(flatpak.flatpak_id.as_deref(), Some("com.org.Chromium.next"));
    let argv = apps::parse_exec_field(
        flatpak.exec.as_deref().unwrap(),
        &flatpak.name,
        flatpak.icon.as_deref(),
        &flatpak.path,
    );
    let mut argv = argv;
    assert_eq!(argv[0], "flatpak");
    assert!(apps::inject_accessibility_flag(&mut argv, &[]));
    let app_id_pos = argv
        .iter()
        .position(|a| a == "com.org.Chromium.next")
        .unwrap();
    assert_eq!(argv[app_id_pos + 1], "--force-renderer-accessibility");
    assert_eq!(argv.last().unwrap(), "--force-renderer-accessibility");
    assert!(
        !argv.iter().any(|a| a.contains('%') || a.starts_with("@@")),
        "{argv:?}"
    );

    // Icon expansion (%i) and percent escaping.
    let argv = apps::parse_exec_field(
        "gedit %i %U %%",
        "Text Editor",
        Some("org.gnome.gedit"),
        std::path::Path::new("/x/g.desktop"),
    );
    assert_eq!(argv, vec!["gedit", "--icon", "org.gnome.gedit", "%"]);
    let argv = apps::parse_exec_field(
        "\"/opt/My App/run.sh\" --file \"%f\"",
        "My App",
        None,
        std::path::Path::new("/x/a.desktop"),
    );
    assert_eq!(argv, vec!["/opt/My App/run.sh", "--file"]);
    let argv = apps::parse_exec_field(
        "app --name %c --desktop %k",
        "My App",
        None,
        std::path::Path::new("/x/a.desktop"),
    );
    assert_eq!(
        argv,
        vec!["app", "--name", "My App", "--desktop", "/x/a.desktop"]
    );
    assert_eq!(
        apps::unescape_desktop_string("a\\nb\\tc\\sd\\\\e"),
        "a\nb\tc d\\e"
    );

    // Hidden entries need an exact match; names, executables, WM classes and ids all resolve.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("google-chrome.desktop"), CHROME_ENTRY).unwrap();
    std::fs::write(
        dir.path().join("com.org.Chromium.next.desktop"),
        FLATPAK_ENTRY,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("hidden-tool.desktop"),
        "[Desktop Entry]\nType=Application\nName=Hidden Tool\nExec=hidden-tool\nNoDisplay=true\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("link.desktop"),
        "[Desktop Entry]\nType=Link\nName=Link\nURL=https://example.com\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("notes.txt"), "not an entry").unwrap();
    std::fs::create_dir(dir.path().join("subdir")).unwrap();
    let entries = apps::index_desktop_entries(&[dir.path().to_path_buf()]);
    assert_eq!(entries.len(), 3);
    let home_dirs = apps::desktop_entry_dirs(Some(std::path::Path::new("/home/tester")));
    assert_eq!(home_dirs.len(), 6);
    assert_eq!(
        home_dirs[0],
        std::path::PathBuf::from("/home/tester/.local/share/applications")
    );
    assert!(apps::desktop_entry_dirs(None).len() >= 4);
    let find = |q: &str| apps::match_desktop_entry(&entries, q).map(|e| e.name.clone());
    assert_eq!(find("Google Chrome").as_deref(), Some("Google Chrome"));
    assert_eq!(find("google chrome").as_deref(), Some("Google Chrome"));
    assert_eq!(find("google-chrome").as_deref(), Some("Google Chrome"));
    assert_eq!(
        find("google-chrome.desktop").as_deref(),
        Some("Google Chrome")
    );
    assert_eq!(
        find("Google-chrome").as_deref(),
        Some("Google Chrome"),
        "WM class"
    );
    assert_eq!(
        find("google-chrome-stable").as_deref(),
        Some("Google Chrome"),
        "executable"
    );
    assert_eq!(
        find("com.org.Chromium.next").as_deref(),
        Some("Chromium Web Browser"),
        "Flatpak id"
    );
    assert_eq!(find("chromium").as_deref(), Some("Chromium Web Browser"));
    assert_eq!(
        find("Hidden Tool").as_deref(),
        Some("Hidden Tool"),
        "exact name"
    );
    assert_eq!(
        find("hidden").as_deref(),
        None,
        "hidden entries need an exact match"
    );
    assert_eq!(find("nothing-here"), None);
    assert_eq!(find(""), None);

    assert!(apps::is_chromium_like("/usr/bin/google-chrome-stable"));
    assert!(apps::is_chromium_like("com.google.Chrome"));
    assert!(apps::is_chromium_like("electron"));
    assert!(apps::is_chromium_like("com.visualstudio.code"));
    assert!(apps::is_chromium_like("code"));
    assert!(!apps::is_chromium_like("gedit"));
    assert!(!apps::is_chromium_like("org.gnome.Evolution"));
    let mut argv = vec!["gedit".to_string()];
    assert!(!apps::inject_accessibility_flag(&mut argv, &["gedit"]));
    let mut argv = vec!["/usr/share/code/code".to_string()];
    assert!(apps::inject_accessibility_flag(
        &mut argv,
        &["com.visualstudio.code"]
    ));
    assert!(!apps::inject_accessibility_flag(&mut Vec::new(), &["code"]));

    assert_eq!(
        apps::normalize_url("example.com/path"),
        "https://example.com/path"
    );
    assert_eq!(
        apps::normalize_url("https://example.com"),
        "https://example.com"
    );
    assert_eq!(apps::normalize_url("mailto:a@b.c"), "mailto:a@b.c");
    assert_eq!(apps::normalize_url("#anchor"), "#anchor");

    let req = apps::LaunchRequest::parse(&json!({
        "app": "Firefox",
        "args": ["-P", "work"],
        "accessibility": false
    }))
    .unwrap();
    assert_eq!(req.args, vec!["-P", "work"]);
    assert!(!req.accessibility);
    assert!(apps::LaunchRequest::parse(&json!({})).is_err());
    assert!(apps::LaunchRequest::parse(&json!({"args": 5})).is_err());
    assert_eq!(
        apps::LaunchRequest::parse(&json!({"app": "code", "args": "file.rs"}))
            .unwrap()
            .args,
        vec!["file.rs"]
    );
    assert_eq!(
        apps::LaunchRequest::parse(&json!({"url": "example.com"}))
            .unwrap()
            .window_needles(),
        vec!["example.com", "example", "com"]
    );
    let win = mused_acp::desktop::WindowInfo {
        window_id: "1".into(),
        title: "Example Domain".into(),
        app: "firefox".into(),
        focused: true,
        bounds: None,
    };
    assert!(apps::window_matches(&win, &["example".to_string()]));
    assert!(!apps::window_matches(&win, &["#".to_string()]));
    assert!(!apps::window_matches(&win, &["nothing".to_string()]));
}

// ---------------------------------------------------------------------------
// P0.2 — run_steps v2 validation
// ---------------------------------------------------------------------------

#[test]
fn run_steps_plan_validates_every_step_upfront() {
    let err = parse_run_steps_plan(&json!({"steps": []})).unwrap_err();
    assert!(err.to_string().contains("at least 1"));
    assert!(parse_run_steps_plan(&json!({})).is_err());
    let too_many: Vec<Value> = (0..31)
        .map(|_| json!({"action": "wait", "seconds": 0.01}))
        .collect();
    assert!(parse_run_steps_plan(&json!({"steps": too_many}))
        .unwrap_err()
        .to_string()
        .contains("exceeds max length"));

    let err = parse_run_steps_plan(&json!({"steps": [{"action": "teleport"}]})).unwrap_err();
    assert!(err
        .to_string()
        .contains("Step #0 has unsupported action `teleport`"));
    assert!(err.to_string().contains(
        "act, click, move, scroll, type, key, focus_window, open_app, annotate, wait, wait_for, assert"
    ));
    assert!(
        parse_run_steps_plan(&json!({"steps": [{"tool": "desktop.click"}]}))
            .unwrap_err()
            .to_string()
            .contains("Step #0 (click)")
    );
    assert!(parse_run_steps_plan(&json!({"steps": [{"action": "  "}]}))
        .unwrap_err()
        .to_string()
        .contains("missing required `action`"));
    assert!(parse_run_steps_plan(&json!({"steps": ["nope"]}))
        .unwrap_err()
        .to_string()
        .contains("JSON object"));

    for (step, needle) in [
        (json!({"action": "click"}), "Missing coordinates"),
        (json!({"action": "move"}), "Missing coordinates"),
        (json!({"action": "type"}), "`text`"),
        (json!({"action": "key"}), "`keys`"),
        (json!({"action": "focus_window"}), "window_id"),
        (json!({"action": "open_app"}), "`app`"),
        (json!({"action": "wait_for"}), "at least one condition"),
        (json!({"action": "assert"}), "at least one condition"),
        (
            json!({"action": "assert", "frame_change": true}),
            "assert supports",
        ),
        (json!({"action": "act"}), "needs a target"),
        (
            json!({"action": "act", "act": "set_value", "ref": "e1"}),
            "`value`",
        ),
        (
            json!({"action": "act", "act": "warp", "ref": "e1"}),
            "Invalid desktop.act action",
        ),
        (
            json!({"action": "act", "act": "scroll", "x": 1, "y": 2, "direction": "sideways"}),
            "Invalid scroll direction",
        ),
        (
            json!({"action": "act", "act": "click", "x": 1}),
            "Missing coordinates",
        ),
        (
            json!({"action": "act", "act": "click", "ref": "e1", "return_state": "gif"}),
            "Invalid return_state",
        ),
        (
            json!({"action": "wait", "seconds": "soon"}),
            "`seconds` must be a number",
        ),
    ] {
        let err = parse_run_steps_plan(&json!({"steps": [step]}))
            .unwrap_err()
            .to_string();
        assert!(err.contains(needle), "expected `{needle}` in `{err}`");
    }

    // Every supported action validates and keeps its parameters and index.
    let plan = parse_run_steps_plan(&json!({
        "return_state": "diff",
        "capture_after": true,
        "steps": [
            {"action": "act", "act": "click", "ref": "e3"},
            {"action": "act", "act": "set_value", "ref": "e5", "value": "hi"},
            {"action": "click", "x": 10, "y": 20},
            {"action": "move", "x": 1, "y": 2, "drag_to_x": 3, "drag_to_y": 4},
            {"action": "scroll", "direction": "down", "amount": 2},
            {"action": "type", "text": "hello", "enter": true},
            {"action": "key", "keys": "ctrl+s"},
            {"action": "focus_window", "title": "Settings"},
            {"action": "open_app", "app": "Firefox"},
            {"action": "wait", "seconds": 0.1},
            {"action": "wait_for", "element": "role:button && name:OK", "timeout_secs": 3},
            {"action": "assert", "text": "Saved"}
        ]
    }))
    .unwrap();
    assert_eq!(
        plan.return_state,
        ReturnState::Diff,
        "return_state wins over capture_after"
    );
    assert_eq!(plan.steps.len(), 12);
    for (i, step) in plan.steps.iter().enumerate() {
        assert_eq!(step.index, i);
        assert_eq!(
            step.action.is_mutating(),
            !matches!(
                step.action,
                StepAction::Wait | StepAction::WaitFor | StepAction::Assert
            )
        );
    }
    assert_eq!(plan.steps[0].action, StepAction::Act);
    assert_eq!(plan.steps[0].params["act"], "click");
    assert_eq!(plan.steps[11].action, StepAction::Assert);
    assert_eq!(plan.steps[11].params["text"], "Saved");

    // Legacy capture_after mapping when return_state is omitted.
    let legacy =
        parse_run_steps_plan(&json!({"steps": [{"action": "wait"}], "capture_after": true}))
            .unwrap();
    assert_eq!(legacy.return_state, ReturnState::Screenshot);
    let legacy =
        parse_run_steps_plan(&json!({"steps": [{"action": "wait"}], "capture_after": false}))
            .unwrap();
    assert_eq!(legacy.return_state, ReturnState::None);
    let legacy = parse_run_steps_plan(&json!({"steps": [{"action": "wait"}]})).unwrap();
    assert_eq!(
        legacy.return_state,
        ReturnState::Screenshot,
        "capture_after defaults to true"
    );
    assert!(
        parse_run_steps_plan(&json!({"steps": [{"action": "wait"}], "return_state": "gif"}))
            .is_err()
    );
    assert_eq!(ReturnState::parse(None).unwrap(), ReturnState::None);
    assert_eq!(
        ReturnState::parse(Some(&Value::Null)).unwrap(),
        ReturnState::None
    );
    assert_eq!(
        ReturnState::parse(Some(&json!("tree"))).unwrap(),
        ReturnState::Tree
    );
    assert_eq!(
        ActAction::parse(&json!({"action": "act", "act": "focus"})).unwrap(),
        ActAction::Focus
    );
    assert_eq!(
        ActAction::parse(&json!({"action": "double_click"})).unwrap(),
        ActAction::DoubleClick
    );
}

#[tokio::test]
async fn run_steps_executes_in_order_with_timing_and_no_capture() {
    let desktop = BuiltInDesktop::new(Some(&hermetic_env()));
    let out = desktop
        .call_tool(
            "desktop.run_steps",
            &json!({
                "steps": [
                    {"action": "wait", "seconds": 0.01},
                    {"action": "wait", "seconds": 0.01}
                ],
                "return_state": "none"
            }),
            cancel(),
        )
        .await
        .unwrap();
    assert!(!out.is_error, "{}", out.text);
    assert!(out.media.is_empty());
    let first = out.text.lines().next().unwrap();
    assert!(first.starts_with("1. [wait] Waited 0.01s. ("), "{first}");
    assert!(first.ends_with("ms)"), "{first}");
    assert!(
        out.text
            .lines()
            .nth(1)
            .unwrap()
            .starts_with("2. [wait] Waited 0.01s. ("),
        "{}",
        out.text
    );

    // A failing step stops the batch with is_error and keeps the log.
    let out = desktop
        .call_tool(
            "desktop.run_steps",
            &json!({
                "steps": [
                    {"action": "wait", "seconds": 0.01},
                    {"action": "assert", "text": "definitely-not-on-screen"},
                    {"action": "wait", "seconds": 0.01}
                ],
                "return_state": "none"
            }),
            cancel(),
        )
        .await
        .unwrap();
    assert!(out.is_error);
    assert!(
        out.text.starts_with("Stopped at step #2 (assert)"),
        "{}",
        out.text
    );
    assert!(out.text.contains("1. [wait]"));
    assert!(out.text.contains("2. [assert] FAILED"));
    assert!(
        !out.text.contains("3. [wait]"),
        "no step runs after a failure"
    );
}

// ---------------------------------------------------------------------------
// P0.5 — descriptors & read-only classification
// ---------------------------------------------------------------------------

#[tokio::test]
async fn tool_descriptors_and_read_only_classification_are_complete() {
    let descriptors = BuiltInDesktop::tool_descriptors();
    let names: Vec<&str> = descriptors
        .iter()
        .map(|d| d["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, DESKTOP_TOOL_NAMES);
    assert_eq!(names.len(), 20);
    let by_name = |n: &str| descriptors.iter().find(|d| d["name"] == n).unwrap();
    assert_eq!(
        by_name("desktop.annotate")["annotations"]["readOnlyHint"],
        true
    );
    assert!(mused_acp::desktop::is_desktop_tool_read_only(
        "desktop.annotate",
        &json!({"caption": "Live statement"})
    ));
    assert!(by_name("desktop.annotate")["inputSchema"]["properties"]
        .get("statement")
        .is_some());
    assert_eq!(
        by_name("desktop.request_permissions")["annotations"]["readOnlyHint"],
        false
    );
    assert!(
        by_name("desktop.request_permissions")["inputSchema"]["properties"]
            .get("mode")
            .is_some()
    );
    assert!(mused_acp::desktop::is_desktop_tool_read_only(
        "desktop.request_permissions",
        &json!({})
    ));
    assert!(!mused_acp::desktop::is_desktop_tool_read_only(
        "desktop.request_permissions",
        &json!({"mode": "request"})
    ));
    assert_eq!(
        by_name("desktop.listen")["annotations"]["readOnlyHint"],
        false
    );
    assert!(!mused_acp::desktop::is_desktop_tool_read_only(
        "desktop.listen",
        &json!({"source": "system"})
    ));
    assert_eq!(
        by_name("desktop.observe")["annotations"]["readOnlyHint"],
        true
    );
    assert_eq!(
        by_name("desktop.wait_for")["annotations"]["readOnlyHint"],
        true
    );
    assert_eq!(by_name("desktop.act")["annotations"]["readOnlyHint"], false);
    assert_eq!(
        by_name("desktop.open_app")["annotations"]["readOnlyHint"],
        false
    );
    assert_eq!(
        by_name("desktop.screenshot")["annotations"]["readOnlyHint"],
        true
    );
    assert!(by_name("desktop.observe")["inputSchema"]["properties"]
        .get("max_elements")
        .is_some());
    assert!(by_name("desktop.act")["inputSchema"]["properties"]
        .get("selector")
        .is_some());
    assert_eq!(
        by_name("desktop.screenshot")["inputSchema"]["properties"]["if_changed_since"]["type"],
        "string"
    );
    assert!(by_name("desktop.type")["inputSchema"]["properties"]
        .get("paste_shortcut")
        .is_some());
    assert!(by_name("desktop.open_app")["inputSchema"]["properties"]
        .get("desktop_entry")
        .is_some());
    for d in &descriptors {
        assert!(d["inputSchema"].is_object(), "{}", d["name"]);
    }

    assert!(mused_acp::desktop::is_desktop_tool("desktop.observe"));
    assert!(mused_acp::desktop::is_desktop_tool("act"));
    assert!(mused_acp::desktop::is_desktop_tool("open_app"));
    assert!(mused_acp::desktop::is_desktop_tool("wait_for"));
    assert!(!mused_acp::desktop::is_desktop_tool("desktop.explode"));
    assert!(mused_acp::desktop::is_desktop_tool_read_only(
        "desktop.observe",
        &json!({"include_screenshot": true})
    ));
    assert!(mused_acp::desktop::is_desktop_tool_read_only(
        "wait_for",
        &json!({"frame_change": true})
    ));
    assert!(!mused_acp::desktop::is_desktop_tool_read_only(
        "desktop.act",
        &json!({"action": "focus"})
    ));
    assert!(!mused_acp::desktop::is_desktop_tool_read_only(
        "desktop.open_app",
        &json!({"url": "https://x"})
    ));

    // Pure-Rust PCM WAV analysis + trailing silence trimming (desktop.listen)
    {
        use mused_acp::desktop::{
            analyze_wav_pcm16, encode_wav_pcm16, trim_wav_trailing_silence, AudioFormat,
            ListenSource,
        };
        assert_eq!(ListenSource::parse(None).unwrap(), ListenSource::System);
        assert_eq!(ListenSource::parse(Some("mic")).unwrap(), ListenSource::Mic);
        assert_eq!(
            ListenSource::parse(Some("both")).unwrap(),
            ListenSource::Both
        );
        assert!(ListenSource::parse(Some("bogus")).is_err());
        assert_eq!(AudioFormat::parse(Some("ogg")).unwrap(), AudioFormat::Ogg);
        assert!(AudioFormat::parse(Some("flac")).is_err());

        // 1 second of silence @ 16kHz mono
        let silent_pcm = vec![0u8; 16_000 * 2];
        let silent_wav = encode_wav_pcm16(16_000, 1, &silent_pcm);
        let st_silent = analyze_wav_pcm16(&silent_wav).unwrap();
        assert_eq!(st_silent.duration_ms, 1000);
        assert!(st_silent.is_silent);
        assert!(trim_wav_trailing_silence(&silent_wav).is_none());

        // 0.5s tone followed by 1.0s trailing silence -> trimmed to ~0.75s (0.5s + 250ms tail)
        let mut mixed_pcm = Vec::with_capacity(24_000 * 2);
        for i in 0..8_000usize {
            let sample: i16 = if i % 2 == 0 { 16_000 } else { -16_000 };
            mixed_pcm.extend_from_slice(&sample.to_le_bytes());
        }
        mixed_pcm.resize(24_000 * 2, 0);
        let mixed_wav = encode_wav_pcm16(16_000, 1, &mixed_pcm);
        let st_mixed = analyze_wav_pcm16(&mixed_wav).unwrap();
        assert_eq!(st_mixed.duration_ms, 1500);
        assert!(!st_mixed.is_silent);
        assert!(st_mixed.peak_dbfs > -10.0);

        let trimmed = trim_wav_trailing_silence(&mixed_wav).unwrap();
        let st_trimmed = analyze_wav_pcm16(&trimmed).unwrap();
        assert_eq!(st_trimmed.duration_ms, 750);
        assert!(!st_trimmed.is_silent);
    }

    let instructions = BuiltInDesktop::server_instructions();
    assert!(instructions.contains("desktop.observe"));
    assert!(instructions.contains("desktop.act"));
    assert!(instructions.contains("desktop.open_app"));
    assert!(
        instructions.contains("return_state: \"diff\""),
        "{instructions}"
    );
    assert!(instructions.contains("[Attached image: <path>]"));
    assert!(instructions.contains("desktop.wait_for"));
    assert!(instructions.len() < 6_000, "{} chars", instructions.len());
    assert!(instructions.find("desktop.observe") < instructions.find("desktop.screenshot"));

    assert_eq!(ATSPI_ROLE_NAMES.len(), 130);
    assert_eq!(ATSPI_ROLE_NAMES[43], "push_button");
    assert_eq!(ATSPI_ROLE_NAMES[79], "entry");
    assert_eq!(ATSPI_ROLE_NAMES[23], "frame");
    assert_eq!(ATSPI_ROLE_NAMES[40], "password_text");
    assert_eq!(ATSPI_ROLE_NAMES[75], "application");

    let desktop = BuiltInDesktop::new(None);
    assert_eq!(
        desktop
            .call_tool("desktop.explode", &json!({}), cancel())
            .await
            .unwrap_err()
            .to_string(),
        "Unknown built-in desktop tool: desktop.explode"
    );
    // Invalid max_elements falls back to the default instead of failing the call.
    let opts =
        ObserveOptions::parse(&json!({"max_elements": "lots", "interactive_only": "no"})).unwrap();
    assert_eq!(opts.max_elements, 500);
    assert!(!opts.interactive_only);
    let opts = ObserveOptions::parse(&json!({ "max_elements": 99_999, "window": "  " })).unwrap();
    assert_eq!(opts.max_elements, 2000);
    assert_eq!(opts.window, None);
    assert!(
        ObserveOptions::parse(&json!({"interactive_only": []}))
            .unwrap()
            .interactive_only
    );
}

// ---------------------------------------------------------------------------
// Script bridge output (macOS JXA / Windows UIA) -> raw tree
// ---------------------------------------------------------------------------

#[test]
fn json_line_trees_from_script_bridges_are_assembled_in_document_order() {
    use mused_acp::desktop::parse_json_line_tree;

    // Captured from the macOS JXA walker (BFS order, one JSON object per line).
    const JXA: &str = r#"{"app":"MockApp","window":"Mock Window","window_id":"pid:4242#w0"}
{"p":"","r":"AXWindow","n":"Mock Window","v":"","b":[0,32,800,600],"f":"enabled","a":"","l":"pid:4242#w0"}
{"p":"0","r":"AXGroup","n":"","v":"","b":[0,32,800,600],"f":"enabled","a":"","l":"pid:4242#w0/0"}
{"p":"1","r":"AXTextField","n":"Search","v":"hello","b":[10,60,200,24],"f":"enabled,focused,editable","a":"","l":"pid:4242#w0/1"}
{"p":"0/0","r":"AXButton","n":"OK","v":"","b":[120,340,80,24],"f":"enabled","a":"AXPress","l":"pid:4242#w0/0/0"}
{"p":"0/1","r":"AXButton","n":"Cancel","v":"","b":[210,340,80,24],"f":"enabled","a":"AXPress","l":"pid:4242#w0/0/1"}
{"truncated":false}
"#;
    let tree = parse_json_line_tree(JXA).expect("jxa tree");
    assert_eq!(tree.app, "MockApp");
    assert_eq!(tree.window_title, "Mock Window");
    assert_eq!(tree.window_id, "pid:4242#w0");
    assert!(!tree.truncated);
    assert_eq!(tree.root.el.role, "window");
    assert_eq!(tree.root.children.len(), 2);
    let group = &tree.root.children[0];
    assert_eq!(group.el.role, "panel");
    assert_eq!(group.children.len(), 2);
    assert_eq!(group.children[0].el.role, "push_button");
    assert_eq!(group.children[0].el.actions, vec!["press"]);
    assert_eq!(group.children[0].el.locator, "pid:4242#w0/0/0");
    let search = &tree.root.children[1];
    assert_eq!(search.el.role, "entry");
    assert_eq!(search.el.value.as_deref(), Some("hello"));
    assert_eq!(
        search.el.bounds.map(|b| b.to_array()),
        Some([10, 60, 200, 24])
    );
    assert!(search.el.states.contains(&"focused".to_string()));
    let snap = build_snapshot(
        tree,
        &ObserveOptions::default(),
        1,
        "macos-ax",
        Duration::ZERO,
    );
    let names: Vec<&str> = snap.elements.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["Mock Window", "OK", "Cancel", "Search"]);
    assert!(render_tree(&snap).contains("  [e2] push_button \"OK\" @(120,340,80,24) actions=press"));

    // UI Automation (PowerShell) style output: string bounds, password redaction, truncation.
    const UIA: &str = r#"{"app":"notepad","window":"Untitled - Notepad","window_id":"65542"}
{"p":"","r":"ControlType.Window","n":"Untitled - Notepad","v":"","b":"0,0,800,600","f":"enabled,focusable","a":"","id":"","l":"65542#"}
{"p":"0","r":"ControlType.Edit","n":"Text Editor","v":"hello world","b":"0,40,800,560","f":"enabled,focused,focusable","a":"set_value","id":"15","l":"65542#0"}
{"p":"1","r":"ControlType.Button","n":"OK","v":"","b":"700,560,80,24","f":"disabled","a":"press","id":"okButton","l":"65542#1"}
{"p":"2","r":"ControlType.Edit","n":"PIN","v":"[redacted]","b":"0,0,10,10","f":"enabled,password","a":"set_value","id":"","l":"65542#2"}
{"truncated":true}
"#;
    let tree = parse_json_line_tree(UIA).expect("uia tree");
    assert!(tree.truncated);
    assert_eq!(tree.root.children[0].el.id, "15");
    assert_eq!(tree.root.children[1].el.role, "push_button");
    assert_eq!(tree.root.children[1].el.locator, "65542#1");
    assert_eq!(tree.root.children[2].el.role, "entry");
    let snap = build_snapshot(
        tree,
        &ObserveOptions::default(),
        2,
        "windows-uia",
        Duration::ZERO,
    );
    let ok = snap.find("e3").unwrap();
    assert!(ok.states.contains(&"disabled".to_string()));
    assert_eq!(
        snap.find("e2").unwrap().value.as_deref(),
        Some("hello world")
    );

    // Malformed output yields no tree; a lone header yields no tree either.
    assert!(parse_json_line_tree("not json").is_none());
    assert!(parse_json_line_tree("{\"app\":\"x\"}\n").is_none());
    assert!(parse_json_line_tree("").is_none());
}

// ---------------------------------------------------------------------------
// P0.1/P0.2 — end-to-end against a mock AT-SPI registry on a private D-Bus session (Linux)
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod atspi_mock {
    use std::str::FromStr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::process::Command;
    use zbus::connection::Builder;
    use zbus::zvariant::OwnedObjectPath;
    use zbus::Address;

    pub const ROOT: &str = "/org/a11y/atspi/accessible/root";

    #[derive(Clone, Debug)]
    pub struct NodeSpec {
        pub path: String,
        pub name: String,
        pub role: u32,
        pub ifaces: Vec<&'static str>,
        pub states: Vec<u32>,
        pub bounds: (i32, i32, i32, i32),
        pub text: String,
    }

    #[derive(Default, Debug)]
    pub struct Tree {
        pub nodes: Vec<NodeSpec>,
        pub calls: Vec<String>,
        /// Unique bus name of the application connection (child references point at it).
        pub app_name: String,
        /// Registry `GetChildren` calls. With a stub `hyprctl` returning `[]` (so
        /// `query_windows` never falls back to AT-SPI enumeration), each tree walk
        /// (`observe_tree`) issues exactly one registry call from `pick_root`, so
        /// this counts walks deterministically.
        pub registry_children: usize,
        /// Artificial per-walk delay applied in the registry `GetChildren` handler.
        pub registry_delay_ms: u64,
        /// Artificial per-call delay (ms) for app/window property+method
        /// handlers, modelling a real AT-SPI app answering over D-Bus.
        pub call_delay_ms: u64,
        pub name_calls: usize,
        pub role_calls: usize,
        pub state_calls: usize,
        pub extents_calls: usize,
        pub children_calls: usize,
        /// (app root path, unique bus name) per registered application;
        /// more than one entry models a multi-app registry.
        pub apps: Vec<(String, String)>,
        /// AccessibleId property values by node path (default empty).
        pub ids: std::collections::BTreeMap<String, String>,
        /// Value.CurrentValue property values by node path (default empty).
        pub values: std::collections::BTreeMap<String, String>,
        /// GetState behaviour by app root: 1 = UnknownMethod (GetStateSet
        /// still works), 2 = hang past the client call timeout,
        /// 3 = generic Failed error. Absent = normal GetState.
        pub state_modes: std::collections::BTreeMap<String, u8>,
        /// Paths whose next GetExtents fails once (second-extents retry).
        pub extents_fail_once: std::collections::BTreeSet<String>,
        pub child_count_calls: usize,
        pub accessible_id_calls: usize,
        pub interfaces_calls: usize,
        pub actions_calls: usize,
        pub text_calls: usize,
        pub text_full_calls: usize,
        pub text_chars: usize,
        pub text_bytes: usize,
        pub value_calls: usize,
        pub state_set_calls: usize,
    }

    pub type Shared = Arc<Mutex<Tree>>;

    /// ENABLED(8) | FOCUSABLE(11) | SHOWING(25) | ACTIVE(1)
    pub fn base_states() -> Vec<u32> {
        vec![(1 << 8) | (1 << 11) | (1 << 25) | 1, 0]
    }

    /// EDITABLE(7) | ENABLED(8) | FOCUSABLE(11) | FOCUSED(12) | SHOWING(25)
    pub fn focused_editable() -> Vec<u32> {
        vec![(1 << 7) | (1 << 8) | (1 << 11) | (1 << 12) | (1 << 25), 0]
    }

    pub fn button_spec(path: String, name: &str, x: i32) -> NodeSpec {
        NodeSpec {
            path,
            name: name.into(),
            role: 43,
            ifaces: vec!["Component", "Action"],
            states: base_states(),
            bounds: (x, 340, 80, 24),
            text: String::new(),
        }
    }

    pub fn default_nodes() -> Vec<NodeSpec> {
        vec![
            NodeSpec {
                path: ROOT.to_string(),
                name: "mock-app".into(),
                role: 75,
                ifaces: vec!["Component"],
                states: base_states(),
                bounds: (0, 32, 800, 600),
                text: String::new(),
            },
            NodeSpec {
                path: format!("{ROOT}/f1"),
                name: "Mock Window".into(),
                role: 23,
                ifaces: vec!["Component"],
                states: base_states(),
                bounds: (0, 32, 800, 600),
                text: String::new(),
            },
            button_spec(format!("{ROOT}/f1/b1"), "OK", 120),
            button_spec(format!("{ROOT}/f1/b2"), "Cancel", 210),
            NodeSpec {
                path: format!("{ROOT}/f1/e1"),
                name: "Search".into(),
                role: 79,
                ifaces: vec!["Component", "Text", "EditableText"],
                states: focused_editable(),
                bounds: (10, 60, 200, 24),
                text: "hello".into(),
            },
        ]
    }

    fn dest_for(tree: &Tree, path: &str) -> String {
        tree.apps
            .iter()
            .filter(|(root, _)| path == root || path.starts_with(&format!("{root}/")))
            .max_by_key(|(root, _)| root.len())
            .map(|(_, dest)| dest.clone())
            .unwrap_or_else(|| tree.app_name.clone())
    }

    fn children_of(tree: &Shared, parent: &str) -> Vec<(String, String)> {
        let guard = tree.lock().unwrap();
        let prefix = format!("{parent}/");
        guard
            .nodes
            .iter()
            .filter(|n| n.path.starts_with(&prefix) && !n.path[prefix.len()..].contains('/'))
            .map(|n| (dest_for(&guard, &n.path), n.path.clone()))
            .collect()
    }

    fn has_iface(tree: &Shared, path: &str, iface: &str) -> bool {
        lookup(tree, path).is_some_and(|n| n.ifaces.contains(&iface))
    }

    fn unknown_method() -> zbus::fdo::Error {
        zbus::fdo::Error::UnknownMethod("mock: unknown method".into())
    }

    fn lookup(tree: &Shared, path: &str) -> Option<NodeSpec> {
        tree.lock()
            .unwrap()
            .nodes
            .iter()
            .find(|n| n.path == path)
            .cloned()
    }

    #[derive(Clone)]
    struct Node {
        path: String,
        tree: Shared,
    }

    struct Acc(Node);
    struct Comp(Node);
    struct Act(Node);
    struct Editable(Node);
    struct TextIface(Node);
    struct ValueIface(Node);

    macro_rules! deref_node {
        ($($t:ident),*) => {$(
            impl std::ops::Deref for $t {
                type Target = Node;
                fn deref(&self) -> &Node {
                    &self.0
                }
            }
        )*};
    }
    deref_node!(Acc, Comp, Act, Editable, TextIface, ValueIface);

    async fn mock_call_delay(tree: &Shared, counter: fn(&mut Tree) -> &mut usize) {
        let delay_ms = {
            let mut t = tree.lock().unwrap();
            *counter(&mut t) += 1;
            t.call_delay_ms
        };
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
    }

    #[zbus::interface(name = "org.a11y.atspi.Accessible")]
    impl Acc {
        #[zbus(property)]
        async fn name(&self) -> String {
            mock_call_delay(&self.0.tree, |t| &mut t.name_calls).await;
            lookup(&self.0.tree, &self.0.path)
                .map(|n| n.name)
                .unwrap_or_default()
        }
        #[zbus(property, name = "AccessibleId")]
        async fn accessible_id(&self) -> String {
            mock_call_delay(&self.0.tree, |t| &mut t.accessible_id_calls).await;
            self.0
                .tree
                .lock()
                .unwrap()
                .ids
                .get(&self.0.path)
                .cloned()
                .unwrap_or_default()
        }
        async fn get_role(&self) -> u32 {
            mock_call_delay(&self.0.tree, |t| &mut t.role_calls).await;
            lookup(&self.0.tree, &self.0.path)
                .map(|n| n.role)
                .unwrap_or(0)
        }
        #[zbus(property)]
        async fn child_count(&self) -> i32 {
            mock_call_delay(&self.0.tree, |t| &mut t.child_count_calls).await;
            children_of(&self.0.tree, &self.0.path).len() as i32
        }
        async fn get_children(&self) -> Vec<(String, OwnedObjectPath)> {
            mock_call_delay(&self.0.tree, |t| &mut t.children_calls).await;
            children_of(&self.0.tree, &self.0.path)
                .into_iter()
                .map(|(dest, p)| (dest, OwnedObjectPath::try_from(p.as_str()).unwrap()))
                .collect()
        }
        async fn get_state(&self) -> Result<Vec<u32>, zbus::fdo::Error> {
            mock_call_delay(&self.0.tree, |t| &mut t.state_calls).await;
            let mode = {
                let t = self.0.tree.lock().unwrap();
                t.state_modes
                    .iter()
                    .filter(|(root, _)| {
                        self.0.path == **root || self.0.path.starts_with(&format!("{root}/"))
                    })
                    .max_by_key(|(root, _)| root.len())
                    .map(|(_, m)| *m)
                    .unwrap_or(0)
            };
            match mode {
                1 => Err(unknown_method()),
                2 => {
                    tokio::time::sleep(Duration::from_millis(3_000)).await;
                    Ok(lookup(&self.0.tree, &self.0.path)
                        .map(|n| n.states)
                        .unwrap_or_default())
                }
                3 => Err(zbus::fdo::Error::Failed("mock: get_state failed".into())),
                _ => Ok(lookup(&self.0.tree, &self.0.path)
                    .map(|n| n.states)
                    .unwrap_or_default()),
            }
        }
        async fn get_state_set(&self) -> Result<Vec<u32>, zbus::fdo::Error> {
            mock_call_delay(&self.0.tree, |t| &mut t.state_set_calls).await;
            Ok(lookup(&self.0.tree, &self.0.path)
                .map(|n| n.states)
                .unwrap_or_default())
        }
        async fn get_interfaces(&self) -> Vec<String> {
            mock_call_delay(&self.0.tree, |t| &mut t.interfaces_calls).await;
            lookup(&self.0.tree, &self.0.path)
                .map(|n| {
                    n.ifaces
                        .iter()
                        .map(|i| format!("org.a11y.atspi.{i}"))
                        .collect()
                })
                .unwrap_or_default()
        }
    }

    #[zbus::interface(name = "org.a11y.atspi.Component")]
    impl Comp {
        async fn get_extents(
            &self,
            coord_type: u32,
        ) -> Result<(i32, i32, i32, i32), zbus::fdo::Error> {
            assert_eq!(coord_type, 0, "screen coordinates requested");
            mock_call_delay(&self.0.tree, |t| &mut t.extents_calls).await;
            if !has_iface(&self.0.tree, &self.0.path, "Component") {
                return Err(unknown_method());
            }
            if self
                .0
                .tree
                .lock()
                .unwrap()
                .extents_fail_once
                .remove(&self.0.path)
            {
                return Err(zbus::fdo::Error::Failed("mock: extents failed once".into()));
            }
            Ok(lookup(&self.0.tree, &self.0.path)
                .map(|n| n.bounds)
                .unwrap_or((0, 0, 0, 0)))
        }
        fn grab_focus(&self) -> Result<bool, zbus::fdo::Error> {
            if !has_iface(&self.0.tree, &self.0.path, "Component") {
                return Err(unknown_method());
            }
            self.0
                .tree
                .lock()
                .unwrap()
                .calls
                .push(format!("grab_focus:{}", self.0.path));
            Ok(true)
        }
    }

    #[zbus::interface(name = "org.a11y.atspi.Action")]
    impl Act {
        #[zbus(property, name = "nActions")]
        fn n_actions(&self) -> i32 {
            1
        }
        async fn get_actions(&self) -> Result<Vec<(String, String, String)>, zbus::fdo::Error> {
            mock_call_delay(&self.0.tree, |t| &mut t.actions_calls).await;
            if !has_iface(&self.0.tree, &self.0.path, "Action") {
                return Err(unknown_method());
            }
            Ok(vec![("click".into(), "Click".into(), String::new())])
        }
        fn do_action(&self, index: i32) -> Result<bool, zbus::fdo::Error> {
            if !has_iface(&self.0.tree, &self.0.path, "Action") {
                return Err(unknown_method());
            }
            self.0
                .tree
                .lock()
                .unwrap()
                .calls
                .push(format!("do_action:{index}:{}", self.0.path));
            Ok(true)
        }
    }

    #[zbus::interface(name = "org.a11y.atspi.EditableText")]
    impl Editable {
        fn set_text_contents(&self, text: String) -> Result<bool, zbus::fdo::Error> {
            if !has_iface(&self.0.tree, &self.0.path, "EditableText") {
                return Err(unknown_method());
            }
            let mut tree = self.0.tree.lock().unwrap();
            tree.calls.push(format!("set_text:{text}:{}", self.0.path));
            if let Some(n) = tree.nodes.iter_mut().find(|n| n.path == self.0.path) {
                n.text = text;
            }
            Ok(true)
        }
    }

    #[zbus::interface(name = "org.a11y.atspi.Text")]
    impl TextIface {
        /// AT-SPI character offsets: `end == -1` means to the end of the
        /// text; otherwise the half-open range [start, end) in chars.
        async fn get_text(&self, start: i32, end: i32) -> Result<String, zbus::fdo::Error> {
            mock_call_delay(&self.0.tree, |t| &mut t.text_calls).await;
            if !has_iface(&self.0.tree, &self.0.path, "Text") {
                return Err(unknown_method());
            }
            let full = lookup(&self.0.tree, &self.0.path)
                .map(|n| n.text)
                .unwrap_or_default();
            let start = start.max(0) as usize;
            let out: String = if end < 0 {
                full.chars().skip(start).collect()
            } else {
                full.chars()
                    .skip(start)
                    .take((end.max(0) as usize).saturating_sub(start))
                    .collect()
            };
            {
                let mut t = self.0.tree.lock().unwrap();
                if end < 0 {
                    t.text_full_calls += 1;
                }
                t.text_chars += out.chars().count();
                t.text_bytes += out.len();
            }
            Ok(out)
        }
    }

    #[zbus::interface(name = "org.a11y.atspi.Value")]
    impl ValueIface {
        #[zbus(property, name = "CurrentValue")]
        async fn current_value(&self) -> Result<String, zbus::fdo::Error> {
            mock_call_delay(&self.0.tree, |t| &mut t.value_calls).await;
            if !has_iface(&self.0.tree, &self.0.path, "Value") {
                return Err(unknown_method());
            }
            Ok(self
                .0
                .tree
                .lock()
                .unwrap()
                .values
                .get(&self.0.path)
                .cloned()
                .unwrap_or_default())
        }
    }

    struct BusIface {
        addr: String,
    }

    #[zbus::interface(name = "org.a11y.Bus")]
    impl BusIface {
        fn get_address(&self) -> String {
            self.addr.clone()
        }
    }

    struct StatusIface {
        enabled: Arc<AtomicBool>,
    }

    #[zbus::interface(name = "org.a11y.Status")]
    impl StatusIface {
        #[zbus(property)]
        fn is_enabled(&self) -> bool {
            self.enabled.load(Ordering::SeqCst)
        }
        #[zbus(property)]
        fn set_is_enabled(&mut self, v: bool) {
            self.enabled.store(v, Ordering::SeqCst);
        }
    }

    struct Registry {
        app: String,
        tree: Shared,
    }

    #[zbus::interface(name = "org.a11y.atspi.Accessible")]
    impl Registry {
        #[zbus(property)]
        fn name(&self) -> String {
            "main".into()
        }
        #[zbus(property)]
        fn role(&self) -> u32 {
            75
        }
        #[zbus(property)]
        fn child_count(&self) -> i32 {
            self.tree.lock().unwrap().apps.len().max(1) as i32
        }
        fn get_children(&self) -> Vec<(String, OwnedObjectPath)> {
            let delay_ms = {
                let mut t = self.tree.lock().unwrap();
                t.registry_children += 1;
                t.registry_delay_ms
            };
            if delay_ms > 0 {
                std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            }
            let apps = self.tree.lock().unwrap().apps.clone();
            if apps.is_empty() {
                return vec![(self.app.clone(), OwnedObjectPath::try_from(ROOT).unwrap())];
            }
            apps.into_iter()
                .map(|(root, dest)| (dest, OwnedObjectPath::try_from(root.as_str()).unwrap()))
                .collect()
        }
        fn get_state(&self) -> Vec<u32> {
            vec![0, 0]
        }
        fn get_interfaces(&self) -> Vec<String> {
            vec!["org.a11y.atspi.Registry".into()]
        }
    }

    pub struct Mock {
        pub app: zbus::Connection,
        pub apps: Vec<zbus::Connection>,
        pub _bus: zbus::Connection,
        pub tree: Shared,
        pub status: Arc<AtomicBool>,
    }

    impl Mock {
        pub async fn serve_node(conn: &zbus::Connection, tree: &Shared, path: &str) {
            let node = Node {
                path: path.to_string(),
                tree: Arc::clone(tree),
            };
            let server = conn.object_server();
            server.at(path, Acc(node.clone())).await.unwrap();
            server.at(path, Comp(node.clone())).await.unwrap();
            server.at(path, Act(node.clone())).await.unwrap();
            server.at(path, Editable(node.clone())).await.unwrap();
            server.at(path, TextIface(node.clone())).await.unwrap();
            server.at(path, ValueIface(node)).await.unwrap();
        }

        /// Serves a fake `org.a11y.Bus` + registry (well-known names) and an application tree
        /// (unique name) on the given session bus.
        pub async fn start(bus_addr: &str, nodes: Vec<NodeSpec>) -> Mock {
            Self::start_multi(bus_addr, vec![nodes]).await
        }

        /// Multi-app variant: each inner vec is one application (its first
        /// node is the app root) on its own connection / unique bus name;
        /// the registry lists every app root in order.
        pub async fn start_multi(bus_addr: &str, app_nodes: Vec<Vec<NodeSpec>>) -> Mock {
            let nodes: Vec<NodeSpec> = app_nodes.iter().flatten().cloned().collect();
            let tree: Shared = Arc::new(Mutex::new(Tree {
                nodes,
                ..Tree::default()
            }));
            let address = Address::from_str(bus_addr).unwrap();
            let mut conns = Vec::new();
            let mut apps: Vec<(String, String)> = Vec::new();
            for nodes in &app_nodes {
                let conn = Builder::address(address.clone())
                    .unwrap()
                    .build()
                    .await
                    .unwrap();
                let mut paths: Vec<String> = nodes.iter().map(|n| n.path.clone()).collect();
                paths.sort_by_key(|p| p.len());
                for p in paths {
                    Self::serve_node(&conn, &tree, &p).await;
                }
                let dest = conn.unique_name().unwrap().to_string();
                let root = nodes
                    .first()
                    .map(|n| n.path.clone())
                    .unwrap_or_else(|| ROOT.to_string());
                apps.push((root, dest));
                conns.push(conn);
            }
            let app_name = apps.first().map(|(_, d)| d.clone()).unwrap_or_default();
            {
                let mut t = tree.lock().unwrap();
                t.app_name = app_name.clone();
                t.apps = apps;
            }
            let status = Arc::new(AtomicBool::new(false));
            let bus = Builder::address(address)
                .unwrap()
                .name("org.a11y.Bus")
                .unwrap()
                .serve_at(
                    "/org/a11y/bus",
                    BusIface {
                        addr: bus_addr.to_string(),
                    },
                )
                .unwrap()
                .serve_at(
                    "/org/a11y/bus",
                    StatusIface {
                        enabled: Arc::clone(&status),
                    },
                )
                .unwrap()
                .serve_at(
                    ROOT,
                    Registry {
                        app: app_name,
                        tree: Arc::clone(&tree),
                    },
                )
                .unwrap()
                .build()
                .await
                .unwrap();
            bus.request_name("org.a11y.atspi.Registry").await.unwrap();
            Mock {
                app: conns.first().cloned().unwrap(),
                apps: conns,
                _bus: bus,
                tree,
                status,
            }
        }

        /// Adds a node to the live tree (serving it on the application connection).
        pub async fn add_node(&self, node: NodeSpec) {
            let idx = {
                let t = self.tree.lock().unwrap();
                t.apps
                    .iter()
                    .position(|(root, _)| {
                        node.path == *root || node.path.starts_with(&format!("{root}/"))
                    })
                    .unwrap_or(0)
            };
            Self::serve_node(&self.apps[idx], &self.tree, &node.path).await;
            self.tree.lock().unwrap().nodes.push(node);
        }

        pub fn remove_node(&self, path: &str) {
            self.tree.lock().unwrap().nodes.retain(|n| n.path != path);
        }

        pub fn calls(&self) -> Vec<String> {
            self.tree.lock().unwrap().calls.clone()
        }

        /// Registry `GetChildren` count; one per tree walk when `query_windows`
        /// is stubbed to `[]` (see `Tree::registry_children`).
        pub fn walks(&self) -> usize {
            self.tree.lock().unwrap().registry_children
        }

        pub fn reset_walks(&self) {
            self.tree.lock().unwrap().registry_children = 0;
        }

        pub fn set_registry_delay_ms(&self, delay_ms: u64) {
            self.tree.lock().unwrap().registry_delay_ms = delay_ms;
        }

        pub fn set_call_delay_ms(&self, delay_ms: u64) {
            self.tree.lock().unwrap().call_delay_ms = delay_ms;
        }

        pub fn set_id(&self, path: &str, id: &str) {
            self.tree
                .lock()
                .unwrap()
                .ids
                .insert(path.to_string(), id.to_string());
        }

        pub fn set_value(&self, path: &str, value: &str) {
            self.tree
                .lock()
                .unwrap()
                .values
                .insert(path.to_string(), value.to_string());
        }

        /// mode: 1 UnknownMethod, 2 hang, 3 generic Failed (see Tree).
        pub fn set_get_state_mode(&self, app_root: &str, mode: u8) {
            self.tree
                .lock()
                .unwrap()
                .state_modes
                .insert(app_root.to_string(), mode);
        }

        pub fn fail_extents_once(&self, path: &str) {
            self.tree
                .lock()
                .unwrap()
                .extents_fail_once
                .insert(path.to_string());
        }

        pub fn reset_counts(&self) {
            let mut t = self.tree.lock().unwrap();
            t.registry_children = 0;
            t.name_calls = 0;
            t.role_calls = 0;
            t.state_calls = 0;
            t.extents_calls = 0;
            t.children_calls = 0;
            t.child_count_calls = 0;
            t.accessible_id_calls = 0;
            t.interfaces_calls = 0;
            t.actions_calls = 0;
            t.text_calls = 0;
            t.text_full_calls = 0;
            t.text_chars = 0;
            t.text_bytes = 0;
            t.value_calls = 0;
            t.state_set_calls = 0;
        }

        pub fn counts(&self) -> serde_json::Value {
            let t = self.tree.lock().unwrap();
            let total = t.registry_children
                + t.name_calls
                + t.child_count_calls
                + t.accessible_id_calls
                + t.role_calls
                + t.state_calls
                + t.state_set_calls
                + t.interfaces_calls
                + t.children_calls
                + t.extents_calls
                + t.actions_calls
                + t.text_calls
                + t.value_calls;
            serde_json::json!({
                "registry": t.registry_children,
                "name": t.name_calls,
                "child_count": t.child_count_calls,
                "accessible_id": t.accessible_id_calls,
                "role": t.role_calls,
                "state": t.state_calls,
                "state_set": t.state_set_calls,
                "interfaces": t.interfaces_calls,
                "children": t.children_calls,
                "extents": t.extents_calls,
                "actions": t.actions_calls,
                "text": t.text_calls,
                "text_full": t.text_full_calls,
                "text_chars": t.text_chars,
                "text_bytes": t.text_bytes,
                "value": t.value_calls,
                "total": total,
            })
        }
    }

    /// Starts a private session bus and returns its address and the daemon handle.
    pub async fn private_bus() -> (String, tokio::process::Child) {
        let mut child = Command::new("dbus-daemon")
            .args(["--session", "--print-address", "--nofork", "--nopidfile"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("dbus-daemon");
        use tokio::io::{AsyncBufReadExt, BufReader};
        let stdout = child.stdout.take().unwrap();
        let mut lines = BufReader::new(stdout).lines();
        let addr = tokio::time::timeout(Duration::from_secs(10), lines.next_line())
            .await
            .expect("dbus-daemon prints its address")
            .expect("stdout")
            .expect("utf8 address");
        (addr, child)
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_observe_act_and_wait_for_against_a_mock_atspi_registry() {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Instant;

    use atspi_mock::*;
    if which("dbus-daemon").is_none() {
        eprintln!("skipping: dbus-daemon is not installed");
        return;
    }
    let (bus_addr, mut daemon) = private_bus().await;
    let mock = Mock::start(&bus_addr, default_nodes()).await;

    let mut env = hermetic_env();
    env.insert("DBUS_SESSION_BUS_ADDRESS".to_string(), bus_addr.clone());
    let desktop = BuiltInDesktop::new(Some(&env));

    // Observe: the registry is walked, refs are assigned, values/bounds/actions are read.
    let out = desktop
        .call_tool("desktop.observe", &json!({}), cancel())
        .await
        .expect("observe succeeds");
    assert!(!out.is_error, "{}", out.text);
    assert!(out.text.contains("\"backend\":\"atspi\""), "{}", out.text);
    assert!(out.text.contains("\"app\":\"mock-app\""), "{}", out.text);
    assert!(
        out.text.contains("\"window\":\"Mock Window\""),
        "{}",
        out.text
    );
    assert!(out.text.contains("\"epoch\":1"), "{}", out.text);
    assert!(
        out.text
            .contains("[e2] push_button \"OK\" @(120,340,80,24) actions=click"),
        "{}",
        out.text
    );
    assert!(
        out.text
            .contains("[e4] entry \"Search\" =\"hello\" @(10,60,200,24) editable focused"),
        "{}",
        out.text
    );
    assert!(
        mock.status.load(Ordering::SeqCst),
        "IsEnabled was switched on"
    );

    // Targeting by app/window needle works too; unknown needles list what is available.
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"window": "mock window"}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(
        out.text.contains("\"window\":\"Mock Window\""),
        "{}",
        out.text
    );
    let out = desktop
        .call_tool("desktop.observe", &json!({"app": "no-such-app"}), cancel())
        .await
        .unwrap();
    assert!(
        out.text.contains("\"status\":\"unavailable\""),
        "{}",
        out.text
    );
    assert!(
        out.text.contains("no accessible window matches"),
        "{}",
        out.text
    );
    assert!(
        out.text.contains("\"Mock Window\" (mock-app)"),
        "{}",
        out.text
    );
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"app": "mock-app", "root_ref": "e1", "max_elements": 2}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(out.text.contains("\"truncated\":true"), "{}", out.text);
    let out = desktop
        .call_tool("desktop.observe", &json!({"root_ref": "e99"}), cancel())
        .await
        .unwrap_err()
        .to_string();
    assert!(out.contains("STALE_REF"), "{out}");
    // A full observation refreshes the refs after the truncated subtree walk.
    let out = desktop
        .call_tool("desktop.observe", &json!({}), cancel())
        .await
        .unwrap();
    assert!(out.text.contains("[e4] entry \"Search\""), "{}", out.text);

    // Act by ref: the native AT-SPI action is used, no pointer input is needed.
    let out = desktop
        .call_tool(
            "desktop.act",
            &json!({"ref": "e2", "action": "click"}),
            cancel(),
        )
        .await
        .expect("act by ref");
    assert!(
        out.text
            .contains("Clicked [e2] push_button \"OK\" at (160,352)"),
        "{}",
        out.text
    );
    assert!(
        out.text.contains("via native action `click`"),
        "{}",
        out.text
    );
    assert!(out.text.contains("settle "), "{}", out.text);
    assert!(
        mock.calls()
            .iter()
            .any(|c| c == "do_action:0:/org/a11y/atspi/accessible/root/f1/b1"),
        "{:?}",
        mock.calls()
    );

    // Act by selector: set_value through EditableText with a diff, focus through Component.
    let out = desktop
        .call_tool(
            "desktop.act",
            &json!({
                "selector": "role:entry && name:Search",
                "action": "set_value",
                "value": "mused",
                "return_state": "diff"
            }),
            cancel(),
        )
        .await
        .expect("act by selector");
    assert!(
        out.text
            .contains("Set value of [e4] entry \"Search\" at (110,72) to \"mused\""),
        "{}",
        out.text
    );
    assert!(out.text.contains("native set_value"), "{}", out.text);
    assert!(out.text.contains("diff epoch"), "{}", out.text);
    assert!(
        out.text.contains("value \"hello\"\u{2192}\"mused\""),
        "{}",
        out.text
    );
    assert!(
        mock.calls()
            .iter()
            .any(|c| c.starts_with("set_text:mused:")),
        "{:?}",
        mock.calls()
    );
    let out = desktop
        .call_tool(
            "desktop.act",
            &json!({"selector": "name=Search", "action": "focus", "return_state": "tree"}),
            cancel(),
        )
        .await
        .expect("focus by selector");
    assert!(
        out.text
            .contains("Focused [e4] entry \"Search\" at (110,72)"),
        "{}",
        out.text
    );
    assert!(out.text.contains("native focus"), "{}", out.text);
    assert!(out.text.contains("[e2] push_button \"OK\""), "{}", out.text);

    // Ambiguous selector -> structured error listing the candidates, nothing is clicked.
    mock.add_node(button_spec(format!("{ROOT}/f1/b3"), "OK", 300))
        .await;
    let out = desktop
        .call_tool("desktop.observe", &json!({}), cancel())
        .await
        .unwrap();
    assert!(
        out.text
            .contains("[e5] push_button \"OK\" @(300,340,80,24)"),
        "{}",
        out.text
    );
    let calls_before = mock.calls().len();
    let err = desktop
        .call_tool(
            "desktop.act",
            &json!({"selector": "name=OK", "action": "click"}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("AMBIGUOUS_TARGET"), "{err}");
    assert!(err.contains("[e2]") && err.contains("[e5]"), "{err}");
    assert_eq!(
        mock.calls().len(),
        calls_before,
        "no native action on ambiguity"
    );

    // Stale ref: after the Cancel button disappears from the live tree, its old ref is refused.
    mock.remove_node(&format!("{ROOT}/f1/b2"));
    let out = desktop
        .call_tool("desktop.observe", &json!({}), cancel())
        .await
        .unwrap();
    assert!(!out.text.contains("Cancel"), "{}", out.text);
    let calls_before = mock.calls().len();
    let err = desktop
        .call_tool(
            "desktop.act",
            &json!({"ref": "e3", "action": "click"}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("STALE_REF"), "{err}");
    assert!(err.contains("Cancel"), "{err}");
    assert_eq!(
        mock.calls().len(),
        calls_before,
        "no native action on a stale ref"
    );

    // Acting on a ref from the current epoch works; the element is still there.
    let out = desktop
        .call_tool(
            "desktop.act",
            &json!({"ref": "e4", "action": "focus"}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(
        out.text.contains("Focused [e4] entry \"Search\""),
        "{}",
        out.text
    );

    // Live re-validation: wait past the trust window, remove the target, then act.
    tokio::time::sleep(Duration::from_millis(1300)).await;
    mock.remove_node(&format!("{ROOT}/f1/e1"));
    let calls_before = mock.calls().len();
    let err = desktop
        .call_tool(
            "desktop.act",
            &json!({"ref": "e4", "action": "focus"}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("STALE_REF"), "{err}");
    assert_eq!(mock.calls().len(), calls_before);

    // wait_for: a button that appears 400ms later is detected; timeouts are reported.
    let later = button_spec(format!("{ROOT}/f1/late"), "Later", 400);
    let started = Instant::now();
    let mock_tree = Arc::clone(&mock.tree);
    let app = mock.app.clone();
    let spawner = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        Mock::serve_node(&app, &mock_tree, &later.path).await;
        mock_tree.lock().unwrap().nodes.push(later);
    });
    let out = desktop
        .call_tool(
            "desktop.wait_for",
            &json!({"element": "role:button && name:Later", "timeout_secs": 10.0}),
            cancel(),
        )
        .await
        .expect("wait_for finds the late element");
    assert!(out.text.contains("\"status\":\"ok\""), "{}", out.text);
    assert!(
        out.text.contains("element [e6] push_button \"Later\""),
        "{}",
        out.text
    );
    assert!(started.elapsed() >= Duration::from_millis(400));
    spawner.await.unwrap();

    let err = desktop
        .call_tool(
            "desktop.wait_for",
            &json!({"text": "never-appears", "timeout_secs": 0.5}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.starts_with("Timed out after"), "{err}");
    assert!(err.contains("backend atspi"), "{err}");

    // run_steps chains ref actions, waits and asserts with per-step timing.
    let err = desktop
        .call_tool(
            "desktop.run_steps",
            &json!({"steps": [{"action": "observe"}], "return_state": "none"}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("unsupported action `observe`"), "{err}");
    let out = desktop
        .call_tool(
            "desktop.run_steps",
            &json!({
                "steps": [
                    {"action": "act", "selector": "name=Later", "act": "click"},
                    {"action": "assert", "text": "Later"},
                    {"action": "wait", "seconds": 0.01}
                ],
                "return_state": "diff"
            }),
            cancel(),
        )
        .await
        .expect("run_steps");
    assert!(!out.is_error, "{}", out.text);
    assert!(
        out.text
            .contains("1. [act] Clicked [e6] push_button \"Later\""),
        "{}",
        out.text
    );
    assert!(
        out.text.contains("via native action `click`"),
        "{}",
        out.text
    );
    assert!(
        out.text.contains("2. [assert] Assertion passed"),
        "{}",
        out.text
    );
    assert!(out.text.contains("3. [wait] Waited 0.01s."), "{}", out.text);
    assert!(out.text.contains("diff epoch"), "{}", out.text);
    assert!(
        mock.calls()
            .iter()
            .any(|c| c.starts_with("do_action:0:") && c.ends_with("/late")),
        "{:?}",
        mock.calls()
    );

    // Doctor reports the accessibility backend, timings and the in-process encoder.
    let out = desktop
        .call_tool("desktop.doctor", &json!({}), cancel())
        .await
        .unwrap();
    let report: Value = serde_json::from_str(&out.text).expect("doctor returns JSON");
    assert_eq!(report["backends"]["image_encode"], "in-process-rust");
    assert_eq!(report["backends"]["atspi_available"], true);
    assert_eq!(report["backends"]["observe_backend"], "atspi");
    assert_eq!(report["backends"]["observe_available"], true);
    assert_eq!(report["backends"]["uinput_persistent_ready"], false);
    assert!(report["timings_ms"]["observe"].is_u64());
    assert!(report["timings_ms"]["displays"].is_u64());
    assert!(report["timings_ms"]["windows"].is_u64());

    daemon.kill().await.ok();
}

/// Stub `hyprctl`/`xdotool` bin dir for settle walk-count tests. `hyprctl` returning `[]`
/// keeps `query_windows` from falling back to AT-SPI enumeration, so one registry
/// `GetChildren` == one tree walk. `xdotool` only logs and exits 0: with `PATH` set to
/// this dir alone, `XDG_SESSION_TYPE=x11`, and no `WAYLAND_DISPLAY` in the process env,
/// the pointer plan picks the stub before any real backend, so click steps never touch
/// the real desktop.
#[cfg(target_os = "linux")]
struct SettleStubBin {
    dir: std::path::PathBuf,
    xdotool_log: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
impl SettleStubBin {
    fn create() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let unique = format!(
            "mused-settle-stub-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&dir).unwrap();
        let xdotool_log = dir.join("xdotool.log");
        let hyprctl = dir.join("hyprctl");
        std::fs::write(&hyprctl, "#!/bin/sh\necho '[]'\n").unwrap();
        let xdotool = dir.join("xdotool");
        std::fs::write(
            &xdotool,
            format!(
                "#!/bin/sh\necho \"$@\" >> '{}'\nexit 0\n",
                xdotool_log.display()
            ),
        )
        .unwrap();
        for p in [&hyprctl, &xdotool] {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        Self { dir, xdotool_log }
    }

    fn xdotool_calls(&self) -> usize {
        std::fs::read_to_string(&self.xdotool_log)
            .map(|s| s.lines().count())
            .unwrap_or(0)
    }

    fn env(&self, bus_addr: &str) -> BTreeMap<String, String> {
        let mut env = hermetic_env();
        env.insert("DBUS_SESSION_BUS_ADDRESS".to_string(), bus_addr.to_string());
        env.insert("PATH".to_string(), self.dir.to_string_lossy().to_string());
        env.insert("XDG_SESSION_TYPE".to_string(), "x11".to_string());
        env.insert("DISPLAY".to_string(), ":99".to_string());
        env
    }
}

#[cfg(target_os = "linux")]
impl Drop for SettleStubBin {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The click scenarios are only safe when the pointer plan cannot reach a real backend:
/// Wayland would put uinput first, and a process-env AT-SPI address would bypass the mock.
#[cfg(target_os = "linux")]
fn settle_click_safety_ok() -> bool {
    std::env::var_os("WAYLAND_DISPLAY").is_none_or(|v| v.is_empty())
        && std::env::var_os("AT_SPI_BUS_ADDRESS").is_none_or(|v| v.is_empty())
}

#[cfg(target_os = "linux")]
fn settle_diff_hash(text: &str) -> String {
    let diff = text
        .split("diff epoch")
        .nth(1)
        .map(|rest| format!("diff epoch{rest}"))
        .unwrap_or_default();
    // FNV-1a over the diff with digit runs normalized (epoch numbers legitimately shrink
    // when walks are removed; everything else must be byte-identical).
    let mut hash: u64 = 0xcbf29ce484222325;
    let mut in_digits = false;
    for b in diff.bytes() {
        let b = if b.is_ascii_digit() {
            if in_digits {
                continue;
            }
            in_digits = true;
            b'#'
        } else {
            in_digits = false;
            b
        };
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

#[cfg(target_os = "linux")]
async fn settle_scenario(
    mock: &atspi_mock::Mock,
    env: &BTreeMap<String, String>,
    stub: &SettleStubBin,
    tool: &str,
    args: &Value,
) -> (usize, f64, String, bool, usize) {
    let desktop = BuiltInDesktop::new(Some(env));
    let out = desktop
        .call_tool("desktop.observe", &json!({}), cancel())
        .await
        .expect("setup observe succeeds");
    assert!(!out.is_error, "setup observe: {}", out.text);
    assert!(out.text.contains("\"backend\":\"atspi\""), "{}", out.text);
    mock.reset_walks();
    let xdotool_before = stub.xdotool_calls();
    let started = std::time::Instant::now();
    let out = desktop
        .call_tool(tool, args, cancel())
        .await
        .expect("scenario call succeeds");
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    (
        mock.walks(),
        ms,
        out.text,
        out.is_error,
        stub.xdotool_calls() - xdotool_before,
    )
}

#[cfg(target_os = "linux")]
fn settle_act_steps(n: usize) -> Value {
    json!({
        "steps": (0..n).map(|_| json!({"action": "act", "selector": "name=OK", "act": "click"})).collect::<Vec<_>>(),
        "return_state": "diff"
    })
}

#[cfg(target_os = "linux")]
fn settle_click_steps(n: usize) -> Value {
    json!({
        "steps": (0..n).map(|_| json!({"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"})).collect::<Vec<_>>(),
        "return_state": "diff"
    })
}

/// Typical short form-fill batch: coordinate click, type, coordinate click.
#[cfg(target_os = "linux")]
fn settle_typical3_steps() -> Value {
    json!({
        "steps": [
            {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"},
            {"action": "type", "text": "hello"},
            {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"}
        ],
        "return_state": "diff"
    })
}

/// Measurement harness for scripts/10wh/desktop-settle.py. Ignored in normal runs;
/// prints one DESKTOP_SETTLE_JSON line with walk counts, wall ms, errors, and a
/// digit-normalized diff hash per scenario. UI is unchanged in every scenario.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/desktop-settle.py"]
async fn linux_desktop_settle_bench() {
    use atspi_mock::*;
    assert!(
        settle_click_safety_ok(),
        "bench must run with WAYLAND_DISPLAY and AT_SPI_BUS_ADDRESS unset"
    );
    assert!(which("dbus-daemon").is_some(), "dbus-daemon required");
    let (bus_addr, mut daemon) = private_bus().await;
    let mock = Mock::start(&bus_addr, default_nodes()).await;
    mock.set_registry_delay_ms(3);
    let stub = SettleStubBin::create();
    let env = stub.env(&bus_addr);

    let scenarios: Vec<(&str, &str, Value)> = vec![
        ("act30_diff", "desktop.run_steps", settle_act_steps(30)),
        ("click30_diff", "desktop.run_steps", settle_click_steps(30)),
        (
            "typical3_diff",
            "desktop.run_steps",
            settle_typical3_steps(),
        ),
        (
            "act1_diff",
            "desktop.act",
            json!({"selector": "name=OK", "action": "click", "return_state": "diff"}),
        ),
        (
            "act_expect_diff",
            "desktop.run_steps",
            json!({
                "steps": [{"action": "act", "selector": "name=OK", "act": "click",
                            "expect": {"text": "OK", "timeout_secs": 2.0}}],
                "return_state": "diff"
            }),
        ),
    ];
    let mut results = serde_json::Map::new();
    for (name, tool, args) in &scenarios {
        let (walks, ms, text, is_error, xdotool_calls) =
            settle_scenario(&mock, &env, &stub, tool, args).await;
        assert!(!is_error, "{name}: {text}");
        assert!(text.contains("diff epoch"), "{name}: {text}");
        results.insert(
            name.to_string(),
            json!({
                "walks": walks,
                "ms": ms,
                "errors": 0,
                "diff_hash": settle_diff_hash(&text),
                "xdotool_calls": xdotool_calls,
            }),
        );
    }
    println!("DESKTOP_SETTLE_JSON {}", json!({"scenarios": results}));
    daemon.kill().await.ok();
}

/// Walk-count regression: act steps settle once (inside tool_act), non-act mutating
/// steps micro-settle, coordinate click/type steps pay a full settle before acting
/// when the previous step only micro-settled, one final settle runs before the diff
/// render, and render reuses settle's final snapshot instead of walking again.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_settle_walk_counts_and_diff_reuse() {
    use atspi_mock::*;
    if which("dbus-daemon").is_none() || !settle_click_safety_ok() {
        eprintln!("skipping: needs dbus-daemon and no WAYLAND_DISPLAY/AT_SPI_BUS_ADDRESS");
        return;
    }
    let (bus_addr, mut daemon) = private_bus().await;
    let mock = Mock::start(&bus_addr, default_nodes()).await;
    let stub = SettleStubBin::create();
    let env = stub.env(&bus_addr);

    // Single act+diff: settle's 2 walks at most (validated root cache can
    // drop registry walks to 0), render reuses the final snapshot (was 3).
    let (walks, _ms, text, is_error, _) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.act",
        &json!({"selector": "name=OK", "action": "click", "return_state": "diff"}),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 2, "act+diff walks {walks}: {text}");
    assert!(text.contains("+0 -0 ~0 (no visible changes)"), "{text}");

    // Act steps: no redundant run_steps settle (3 steps = 3*2 settle + 1 final render).
    let (walks, _ms, text, is_error, _) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &settle_act_steps(3),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 7, "act steps walks {walks}: {text}");
    for line in text.lines().filter(|l| l.contains("[act]")) {
        assert_eq!(line.matches(", settle").count(), 1, "{line}");
    }
    assert!(text.contains("+0 -0 ~0 (no visible changes)"), "{text}");

    // Click steps: each click after the first pays a full pre-settle (2 walks,
    // unchanged-tree shortcut) because the previous click only micro-settled,
    // plus one final settle before the diff render: 2 + 2 + 2 = 6 walks.
    // Clicks go to the xdotool stub only.
    let (walks, _ms, text, is_error, xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &settle_click_steps(3),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 6, "click steps walks {walks}: {text}");
    assert_eq!(xdotool_calls, 3, "clicks must hit the stub: {text}");
    assert_eq!(text.matches(", pre-settle ").count(), 2, "{text}");
    assert!(
        text.contains(", settle 25ms") || text.contains(", settle 2"),
        "{text}"
    );
    assert!(text.contains("+0 -0 ~0 (no visible changes)"), "{text}");

    // Typical form fill (click, type, click): pre-settle before type and before
    // the second click, plus the final settle: 6 walks.
    let (walks, _ms, text, is_error, xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &settle_typical3_steps(),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 6, "typical3 walks {walks}: {text}");
    assert_eq!(text.matches(", pre-settle ").count(), 2, "{text}");
    assert!(xdotool_calls >= 3, "click/type must hit the stub: {text}");
    assert!(text.contains("+0 -0 ~0 (no visible changes)"), "{text}");

    // Pre-settle applies regardless of return_state (screenshot/none plans are
    // exactly the coordinate-driven ones): click x3 with return_state=none is
    // 2 pre-settles and no final settle/render walks.
    let (walks, _ms, text, is_error, xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &json!({
            "steps": [
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"},
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"},
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"}
            ],
            "return_state": "none"
        }),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 4, "click steps return none walks {walks}: {text}");
    assert_eq!(xdotool_calls, 3, "{text}");
    assert_eq!(text.matches(", pre-settle ").count(), 2, "{text}");

    // A key step only micro-settles, so the following click pre-settles:
    // pre-settle 2 walks + final settle 2 walks.
    let (walks, _ms, text, is_error, _xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &json!({
            "steps": [
                {"action": "key", "keys": "Tab"},
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"}
            ],
            "return_state": "diff"
        }),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 4, "key+click walks {walks}: {text}");
    assert_eq!(text.matches(", pre-settle ").count(), 1, "{text}");

    // Semantic act after a click needs no pre-settle (it revalidates its
    // target): act settle 2 walks + final render 1 walk.
    let (walks, _ms, text, is_error, _xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &json!({
            "steps": [
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"},
                {"action": "act", "selector": "name=OK", "act": "click"}
            ],
            "return_state": "diff"
        }),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 3, "click+act walks {walks}: {text}");
    assert_eq!(text.matches(", pre-settle ").count(), 0, "{text}");

    // Point act is a coordinate click, so it pre-settles after a click step:
    // pre-settle 2 + act settle (quiet window, 3-4 walks) + final render 1.
    let (walks, _ms, text, is_error, _xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &json!({
            "steps": [
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"},
                {"action": "act", "x": 160, "y": 352, "coordinate_space": "screen", "act": "click"}
            ],
            "return_state": "diff"
        }),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 7, "click+point-act walks={walks}: {text}");
    assert_eq!(text.matches(", pre-settle ").count(), 1, "{text}");

    // Act+expect: act settle (2) + one wait_for poll + final render; no second settle.
    let (walks, _ms, text, is_error, _) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &json!({
            "steps": [{"action": "act", "selector": "name=OK", "act": "click",
                        "expect": {"text": "OK", "timeout_secs": 2.0}}],
            "return_state": "diff"
        }),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 4, "act+expect walks {walks}: {text}");
    assert!(text.contains("expect ok"), "{text}");

    // Expect steps keep their per-step tree settle, so the following click
    // needs no pre-settle: expect settle (quiet window, 3-4 walks) + one
    // wait_for poll + final settle (2 walks, render reuses it).
    let (walks, _ms, text, is_error, _xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &json!({
            "steps": [
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen",
                 "expect": {"text": "OK", "timeout_secs": 2.0}},
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"}
            ],
            "return_state": "diff"
        }),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 7, "click+expect+click walks={walks}: {text}");
    assert!(text.contains("expect ok"), "{text}");
    assert_eq!(text.matches(", pre-settle ").count(), 0, "{text}");

    // Expect failure keeps the per-step tree settle and renders the failure diff fresh.
    let (_walks, _ms, text, is_error, xdotool_calls) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.run_steps",
        &json!({
            "steps": [
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen",
                 "expect": {"text": "never-present-text", "timeout_secs": 0.2}},
                {"action": "click", "x": 160, "y": 352, "coordinate_space": "screen"}
            ],
            "return_state": "diff"
        }),
    )
    .await;
    assert!(is_error, "{text}");
    assert!(text.contains("EXPECT FAILED"), "{text}");
    assert!(text.contains("diff epoch"), "{text}");
    assert!(text.contains("+0 -0 ~0 (no visible changes)"), "{text}");
    assert_eq!(xdotool_calls, 1, "batch stops at the failed step: {text}");

    // Identical diff content when the tree actually changes (value edit). Settle polls
    // until the quiet window (3-4 walks), and render reuses its final snapshot: the
    // diff epoch advances by exactly the settle walks, with no extra render walk.
    let (walks, _ms, text, is_error, _) = settle_scenario(
        &mock,
        &env,
        &stub,
        "desktop.act",
        &json!({"selector": "name=Search", "action": "set_value", "value": "mused",
                "return_state": "diff"}),
    )
    .await;
    assert!(!is_error, "{text}");
    assert!(walks <= 4, "set_value walks={walks}: {text}");
    assert!(text.contains("diff epoch 1\u{2192}"), "{text}");
    assert!(text.contains(": +0 -0 ~1"), "{text}");
    assert!(text.contains("value \"hello\"\u{2192}\"mused\""), "{text}");

    daemon.kill().await.ok();
}

#[cfg(target_os = "linux")]
fn which(program: &str) -> Option<std::path::PathBuf> {
    let path = std::env::var_os("PATH")?;
    std::env::split_paths(&path)
        .map(|dir| dir.join(program))
        .find(|p| p.is_file())
}

#[test]
fn desktop_permissions_helpers_extract_bundle_parse_plist_and_settings_urls() {
    use mused_acp::desktop::{
        extract_app_bundle_from_exec_path, macos_settings_url_for, parse_xml_plist_strings,
        UsageDescriptions,
    };

    assert_eq!(
        extract_app_bundle_from_exec_path("/Applications/T3 Code.app/Contents/MacOS/T3 Code"),
        Some("/Applications/T3 Code.app".to_string())
    );
    assert_eq!(
        extract_app_bundle_from_exec_path("/usr/local/bin/mused"),
        None
    );

    let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
    <plist version="1.0">
    <dict>
        <key>CFBundleIdentifier</key>
        <string>dev.t3.code</string>
        <key>CFBundleDisplayName</key>
        <string>T3 Code &amp; Studio</string>
        <key>NSMicrophoneUsageDescription</key>
        <string>Record voice input</string>
        <key>NSAudioCaptureUsageDescription</key>
        <string>Capture system audio</string>
        <key>NSScreenCaptureUsageDescription</key>
        <string>   </string>
    </dict>
    </plist>"#;
    let parsed = parse_xml_plist_strings(xml);
    assert_eq!(
        parsed.get("CFBundleIdentifier").map(String::as_str),
        Some("dev.t3.code")
    );
    assert_eq!(
        parsed.get("CFBundleDisplayName").map(String::as_str),
        Some("T3 Code & Studio")
    );
    let usage = UsageDescriptions::from_plist_map(&parsed);
    assert_eq!(usage.microphone.as_deref(), Some("Record voice input"));
    assert_eq!(usage.audio_capture.as_deref(), Some("Capture system audio"));
    assert_eq!(usage.screen_capture, None);

    assert_eq!(
        macos_settings_url_for("accessibility"),
        Some("x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility")
    );
    assert_eq!(
        macos_settings_url_for("post_event"),
        Some("x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility")
    );
    assert_eq!(
        macos_settings_url_for("screen_capture"),
        Some("x-apple.systempreferences:com.apple.preference.security?Privacy_ScreenCapture")
    );
    assert_eq!(
        macos_settings_url_for("system_audio"),
        Some("x-apple.systempreferences:com.apple.preference.security?Privacy_AudioCapture")
    );
    assert_eq!(
        macos_settings_url_for("input_monitoring"),
        Some("x-apple.systempreferences:com.apple.preference.security?Privacy_ListenEvent")
    );
    assert_eq!(
        macos_settings_url_for("microphone"),
        Some("x-apple.systempreferences:com.apple.preference.security?Privacy_Microphone")
    );
    assert_eq!(macos_settings_url_for("nonexistent"), None);
}

#[test]
fn desktop_permissions_args_parsing_validation_and_clamping() {
    use mused_acp::desktop::{PermissionMode, PermissionRequestArgs};

    let def = PermissionRequestArgs::from_json(&json!({})).unwrap();
    assert_eq!(def.mode, PermissionMode::Check);
    assert_eq!(def.wait_secs, 0);
    assert!(!def.open_settings);
    assert!(def.is_read_only());
    assert_eq!(
        def.resolve_permissions_for_os("macos").unwrap(),
        vec!["accessibility", "post_event", "screen_capture"]
    );
    assert_eq!(
        def.resolve_permissions_for_os("linux").unwrap(),
        vec!["uinput", "atspi", "audio"]
    );
    assert_eq!(
        def.resolve_permissions_for_os("windows").unwrap(),
        vec!["uia", "audio"]
    );

    let clamped = PermissionRequestArgs::from_json(&json!({
        "permissions": ["accessibility", "input_monitoring"],
        "mode": "request",
        "wait_secs": 999,
        "open_settings": true
    }))
    .unwrap();
    assert_eq!(clamped.mode, PermissionMode::Request);
    assert_eq!(clamped.wait_secs, 30);
    assert!(clamped.open_settings);
    assert!(!clamped.is_read_only());
    assert_eq!(
        clamped.resolve_permissions_for_os("macos").unwrap(),
        vec!["accessibility", "input_monitoring"]
    );

    let err = clamped
        .resolve_permissions_for_os("linux")
        .unwrap_err()
        .to_string();
    assert!(err.contains("Unknown linux desktop permission"), "{err}");

    let slash = PermissionRequestArgs::from_slash_args(
        "--request accessibility,screen_capture --open-settings --wait 45",
    )
    .unwrap();
    assert_eq!(slash.mode, PermissionMode::Request);
    assert!(slash.open_settings);
    assert_eq!(slash.wait_secs, 30);
    assert_eq!(
        slash.permissions,
        Some(vec![
            "accessibility".to_string(),
            "screen_capture".to_string()
        ])
    );

    let slash_open =
        PermissionRequestArgs::from_slash_args("--open-settings screen_capture").unwrap();
    assert_eq!(slash_open.mode, PermissionMode::OpenSettings);
    assert!(slash_open.open_settings);
    assert_eq!(
        slash_open.permissions,
        Some(vec!["screen_capture".to_string()])
    );

    let cli =
        PermissionRequestArgs::from_cli_flags(Some("uinput,audio".to_string()), None, 50).unwrap();
    assert_eq!(cli.mode, PermissionMode::Request);
    assert_eq!(cli.wait_secs, 30);
    assert_eq!(
        cli.permissions,
        Some(vec!["uinput".to_string(), "audio".to_string()])
    );
}

#[test]
fn desktop_permissions_markdown_format_cli_attribution_and_zero_ansi() {
    use mused_acp::desktop::{
        DesktopPermissionsReport, PermissionEntry, ResponsibleAppInfo, UsageDescriptions,
        MACOS_CLI_HOST_ATTRIBUTION_WARNING,
    };

    let report = DesktopPermissionsReport {
        os: "macos".into(),
        mode: "check".into(),
        all_granted: false,
        screen_locked: false,
        responsible_app: Some(ResponsibleAppInfo {
            inferred: true,
            pid: 4242,
            executable_path: "/Applications/Zed.app/Contents/MacOS/zed".into(),
            bundle_path: Some("/Applications/Zed.app".into()),
            bundle_id: Some("dev.zed.Zed".into()),
            bundle_name: Some("Zed".into()),
            usage_descriptions: UsageDescriptions::default(),
        }),
        permissions: vec![PermissionEntry {
            id: "post_event".into(),
            status: "denied".into(),
            granted: Some(false),
            relaunch: Some("child_then_host".into()),
            settings_url: Some(
                "x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility"
                    .into(),
            ),
            usage_description_present: None,
            detail: "CGEvent posting access NOT granted".into(),
            next_action: Some("Enable Accessibility and relaunch.".into()),
        }],
        opened_settings: Vec::new(),
        waited_secs: 0.0,
        warnings: vec![MACOS_CLI_HOST_ATTRIBUTION_WARNING.into()],
        next_steps: vec!["Enable Accessibility and relaunch.".into()],
    };

    let cli_md = report.format_markdown(true);
    assert!(!cli_md.contains('\x1b'));
    assert!(cli_md.contains(MACOS_CLI_HOST_ATTRIBUTION_WARNING));
    assert!(cli_md.contains("Zed (`dev.zed.Zed`)"));
    assert!(cli_md.contains("| `post_event` | `denied` | `child_then_host` |"));

    let slash_md = report.format_markdown(false);
    assert!(!slash_md.contains('\x1b'));
    assert!(slash_md.contains("### Desktop Permissions (macos, mode: `check`)"));
}

#[tokio::test]
async fn desktop_request_permissions_tool_executes_check_and_validates_unknown() {
    let desktop = BuiltInDesktop::new(Some(&hermetic_env()));
    assert!(DESKTOP_TOOL_NAMES.contains(&"desktop.request_permissions"));

    let out = desktop
        .call_tool(
            "desktop.request_permissions",
            &json!({"mode": "check"}),
            cancel(),
        )
        .await
        .expect("check mode must succeed");
    assert!(!out.is_error, "{}", out.text);
    let parsed: Value = serde_json::from_str(&out.text).expect("valid JSON report");
    assert!(parsed["os"].is_string());
    assert_eq!(parsed["mode"], "check");
    assert!(parsed["all_granted"].is_boolean());
    assert!(parsed["screen_locked"].is_boolean());
    assert!(parsed["permissions"].is_array());
    assert!(!parsed["permissions"].as_array().unwrap().is_empty());
    assert!(parsed["opened_settings"].is_array());
    assert!(parsed["warnings"].is_array());
    assert!(parsed["next_steps"].is_array());

    let err = desktop
        .call_tool(
            "desktop.request_permissions",
            &json!({"permissions": ["not_a_real_perm"]}),
            cancel(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("Unknown"), "{err}");
}

// ---------------------------------------------------------------------------
// Wayland foreign-toplevel wire helpers & window matching
// ---------------------------------------------------------------------------

#[test]
fn wayland_wire_pack_unpack_and_window_matching() {
    use mused_acp::desktop::wayland::{
        match_window_score, normalize_app_key, pack_wl_message, pack_wl_string, unpack_wl_string,
        unpack_wl_u32_array, WaylandWindow,
    };

    // Wayland strings are 4-byte padded with trailing NUL.
    let packed = pack_wl_string("hello");
    assert_eq!(packed.len(), 12); // 4 len + 6 ("hello\0") + 2 pad
    assert_eq!(
        unpack_wl_string(&packed, 0),
        Some(("hello".to_string(), 12))
    );

    let empty = pack_wl_string("");
    assert_eq!(empty.len(), 8); // 4 len + 1 ("\0") + 3 pad
    assert_eq!(unpack_wl_string(&empty, 0), Some((String::new(), 8)));

    let msg = pack_wl_message(7, 3, &[1, 2, 3, 4]);
    assert_eq!(msg.len(), 12);
    assert_eq!(u32::from_le_bytes(msg[0..4].try_into().unwrap()), 7);
    assert_eq!(u16::from_le_bytes(msg[4..6].try_into().unwrap()), 3);
    assert_eq!(u16::from_le_bytes(msg[6..8].try_into().unwrap()), 12);

    // Packed u32 array (COSMIC/wlr toplevel states).
    let mut arr = Vec::new();
    arr.extend_from_slice(&8u32.to_le_bytes()); // byte length = 2 * u32
    arr.extend_from_slice(&0u32.to_le_bytes());
    arr.extend_from_slice(&2u32.to_le_bytes());
    assert_eq!(unpack_wl_u32_array(&arr, 0), vec![0, 2]);

    // Normalized app key matches desktop aliases across Flatpak/WMClass/display names.
    assert_eq!(normalize_app_key("Google Chrome"), "googlechrome");
    assert_eq!(normalize_app_key("google-chrome"), "googlechrome");
    assert_eq!(normalize_app_key("com.google.Chrome"), "googlechrome");
    assert_eq!(normalize_app_key("com.system76.CosmicTerm"), "cosmicterm");

    let chrome_active = WaylandWindow {
        window_id: "wl:chrome-1".to_string(),
        title: "Google — Google Chrome".to_string(),
        app_id: "google-chrome".to_string(),
        focused: true,
        minimized: false,
        maximized: true,
        fullscreen: false,
        bounds: Some([0, 0, 1920, 1080]),
    };
    let chrome_min = WaylandWindow {
        window_id: "wl:chrome-2".to_string(),
        minimized: true,
        focused: false,
        ..chrome_active.clone()
    };
    let term = WaylandWindow {
        window_id: "wl:term-1".to_string(),
        title: "COSMIC Terminal".to_string(),
        app_id: "com.system76.CosmicTerm".to_string(),
        focused: false,
        minimized: false,
        maximized: false,
        fullscreen: false,
        bounds: None,
    };

    assert!(match_window_score(&chrome_active, Some("wl:chrome-1"), None, None) >= 1000);
    assert!(
        match_window_score(&chrome_active, None, None, Some("Google Chrome"))
            > match_window_score(&chrome_min, None, None, Some("Google Chrome"))
    );
    assert_eq!(
        match_window_score(&term, None, None, Some("Google Chrome")),
        0
    );
    assert!(match_window_score(&term, None, None, Some("CosmicTerm")) > 0);
}

#[test]
fn window_matches_handles_app_aliases_and_open_app_combines_app_and_url() {
    use mused_acp::desktop::apps::window_matches;
    use mused_acp::desktop::WindowInfo;

    let req = apps::LaunchRequest::parse(&json!({
        "app": "Google Chrome",
        "url": "https://example.com",
        "args": ["--new-window"]
    }))
    .unwrap();
    assert_eq!(req.app.as_deref(), Some("Google Chrome"));
    assert_eq!(req.url.as_deref(), Some("https://example.com"));
    assert_eq!(req.args, vec!["--new-window"]);

    let win = WindowInfo {
        window_id: "wl:1".into(),
        title: "Example Domain - Google Chrome".into(),
        app: "google-chrome".into(),
        focused: false,
        bounds: None,
    };
    assert!(window_matches(&win, &["google chrome".into()]));
    assert!(window_matches(&win, &["com.google.chrome".into()]));
    assert!(!window_matches(&win, &["firefox".into()]));
}

// ---------------------------------------------------------------------------
// Live cross-platform desktop.annotate — parsing, scaling, refs, rendering
// ---------------------------------------------------------------------------

#[test]
fn annotate_parses_all_live_primitives_maps_coords_and_resolves_refs() {
    use mused_acp::desktop::{
        composite_annotations_on_bytes, composite_annotations_on_image, parse_annotation_items,
        parse_hex_color, AnnotationItem, ScreenshotMapping,
    };

    assert_eq!(parse_hex_color("#22c55e"), (0x22, 0xc5, 0x5e));
    assert_eq!(parse_hex_color("amber"), (0xf5, 0x9e, 0x0b));
    assert_eq!(parse_hex_color("highlight"), (0xfa, 0xcc, 0x15));

    // Screenshot 1000x500 mapped onto screen 2000x1000 at origin (100, 50) -> 2x scale + offset.
    let mapping = ScreenshotMapping {
        origin_x: 100,
        origin_y: 50,
        screen_width: 2000,
        screen_height: 1000,
        image_width: 1000,
        image_height: 500,
        scale_x: 2.0,
        scale_y: 2.0,
    };

    let args = json!({
        "statement": "Step 1: Live QA Walkthrough",
        "caption_position": "top_left",
        "items": [
            {"type": "box", "ref": "e12", "label": "Login", "badge": "1", "color": "#22c55e"},
            {"type": "highlight", "rect": [50, 40, 120, 30], "color": "yellow", "label": "Important"},
            {"type": "highlight", "points": [[20, 20], [80, 20], [140, 40]], "color": "#facc15"},
            {"type": "circle", "x": 200, "y": 150, "radius": 25, "label": "Target"},
            {"type": "ellipse", "cx": 300, "cy": 200, "rx": 60, "ry": 30, "color": "cyan"},
            {"type": "polygon", "points": [[400, 100], [460, 180], [340, 180]], "color": "purple"},
            {"type": "line", "from": [10, 10], "to": [100, 50], "dashed": true, "color": "orange"},
            {"type": "arrow", "from": [120, 120], "to_ref": "e12", "label": "Click here"},
            {"type": "draw", "points": [[50, 250], [90, 270], [130, 240], [180, 280]], "color": "#ef4444", "stroke_width": 6},
            {"type": "callout", "x": 450, "y": 60, "text": "Live note callout\nLine 2"},
            {"type": "spotlight", "rect": [500, 200, 150, 80], "label": "Focus"},
            {"type": "pass", "x": 600, "y": 100, "label": "OK"},
            {"type": "fail", "x": 660, "y": 100, "label": "Err"},
            {"type": "step", "x": 720, "y": 100, "text": "2", "label": "Next"},
            {"type": "click_pulse", "x": 100, "y": 100}
        ]
    });

    let items = parse_annotation_items(&args, Some(mapping), |ref_id| {
        (ref_id == "e12").then_some([600.0, 300.0, 160.0, 48.0])
    })
    .expect("parse all annotation primitives");
    // 1 top-level statement + 15 items = 16
    assert_eq!(items.len(), 16);

    // Check ref-resolved box stayed in screen space (not double-mapped).
    assert!(matches!(
        &items[1],
        AnnotationItem::Box { rect, .. } if *rect == [600.0, 300.0, 160.0, 48.0]
    ));
    // Check screenshot-space highlight rect was scaled 2x + shifted by (100, 50).
    assert!(matches!(
        &items[2],
        AnnotationItem::Highlight { rect, .. } if *rect == [200.0, 130.0, 240.0, 60.0]
    ));
    // Check marker highlight path became a translucent thick Draw stroke.
    assert!(matches!(
        &items[3],
        AnnotationItem::Draw { points, alpha, .. } if points.len() == 3 && *alpha < 0.6
    ));
    // Check arrow to_ref targeted the center of e12: (600+80, 300+24) = (680, 324).
    assert!(matches!(
        &items[8],
        AnnotationItem::Arrow { x2, y2, .. } if (*x2 - 680.0).abs() < 0.1 && (*y2 - 324.0).abs() < 0.1
    ));

    // Render all 16 primitives onto a transparent RGBA canvas via the pure-Rust engine.
    let mut canvas = image::RgbaImage::from_pixel(1000, 500, image::Rgba([0, 0, 0, 0]));
    composite_annotations_on_image(&mut canvas, &items, (100, 50), (2000, 1000));
    let non_transparent = canvas.pixels().filter(|p| p[3] > 0).count();
    assert!(
        non_transparent > 10_000,
        "expected rich rendered pixels, got only {non_transparent}"
    );

    // Also test compositing onto an encoded PNG screenshot via composite_annotations_on_bytes.
    let base_png = gradient_png(640, 360);
    let opts = EncodeOptions {
        region: None,
        crop: false,
        max_width: 640,
        quality: 0,
    };
    let annotated =
        composite_annotations_on_bytes(&base_png, &items[..3], (100, 50), (2000, 1000), &opts)
            .expect("composite onto png bytes");
    assert_ne!(annotated, base_png);
    assert!(annotated.starts_with(b"\x89PNG\r\n\x1a\n"));
}

#[tokio::test]
async fn annotate_tool_lifecycle_and_run_steps_validation() {
    // Hermetic env has no Wayland socket so tool_annotate cleanly falls back to in-memory state.
    let desktop = BuiltInDesktop::new(Some(&hermetic_env()));

    let set_out = desktop
        .call_tool(
            "desktop.annotate",
            &json!({
                "statement": "Highlighting header",
                "items": [
                    {"type": "highlight", "rect": [10, 10, 200, 40]},
                    {"type": "draw", "points": [[10, 80], [60, 120], [110, 90]]}
                ]
            }),
            cancel(),
        )
        .await
        .expect("annotate set succeeds even when headless");
    assert!(!set_out.is_error);
    assert!(set_out.text.contains("3"), "{}", set_out.text);

    let add_out = desktop
        .call_tool(
            "desktop.annotate",
            &json!({
                "action": "add",
                "items": [{"type": "checkmark", "x": 100, "y": 100, "label": "Done"}]
            }),
            cancel(),
        )
        .await
        .expect("annotate add");
    assert!(add_out.text.contains("4"), "{}", add_out.text);

    let status_out = desktop
        .call_tool("desktop.annotate", &json!({"action": "status"}), cancel())
        .await
        .expect("annotate status");
    let st: Value = serde_json::from_str(&status_out.text).unwrap();
    assert_eq!(st["active_items"], 4);

    let clear_out = desktop
        .call_tool("desktop.annotate", &json!({"action": "clear"}), cancel())
        .await
        .expect("annotate clear");
    assert!(clear_out.text.contains("Cleared"));

    let status_after = desktop
        .call_tool("desktop.annotate", &json!({"action": "status"}), cancel())
        .await
        .unwrap();
    let st2: Value = serde_json::from_str(&status_after.text).unwrap();
    assert_eq!(st2["active_items"], 0);

    // run_steps accepts valid annotate steps and rejects empty set/add steps.
    let plan = parse_run_steps_plan(&json!({
        "steps": [
            {"action": "annotate", "statement": "Step 1"},
            {"action": "annotate", "op": "clear"}
        ]
    }))
    .expect("valid annotate run_steps");
    assert_eq!(plan.steps.len(), 2);
    assert_eq!(plan.steps[0].action, StepAction::Annotate);
    assert!(!plan.steps[0].action.is_mutating());

    assert!(parse_run_steps_plan(&json!({
        "steps": [{"action": "annotate"}]
    }))
    .is_err());
}

#[tokio::test]
#[ignore = "exercises the live host desktop compositor (run manually with -- --ignored --nocapture)"]
async fn live_desktop_wayland_toplevel_and_overlay_smoke() {
    let desktop = BuiltInDesktop::new(None);

    let doc = desktop
        .call_tool("desktop.doctor", &json!({}), cancel())
        .await
        .expect("desktop.doctor");
    println!("=== DOCTOR ===\n{}", doc.text);

    let wins_before = desktop
        .call_tool("desktop.list_windows", &json!({}), cancel())
        .await
        .expect("list_windows before");
    println!("=== WINDOWS BEFORE ===\n{}", wins_before.text);
    let parsed_wins: Vec<Value> = serde_json::from_str(&wins_before.text).unwrap_or_default();
    assert!(
        !parsed_wins.is_empty(),
        "expected live Wayland/desktop windows"
    );
    let focused_before = parsed_wins
        .iter()
        .find(|w| w["focused"] == true)
        .and_then(|w| w["window_id"].as_str())
        .map(str::to_string);

    // Baseline screenshot before live overlay.
    let shot_before = desktop
        .call_tool("desktop.screenshot", &json!({"max_width": 1280}), cancel())
        .await
        .expect("screenshot before");
    println!("=== SHOT BEFORE ===\n{}", shot_before.text);

    // Draw rich live annotations (statement, highlight, shapes, freehand drawing) on live desktop.
    let ann = desktop
        .call_tool(
            "desktop.annotate",
            &json!({
                "statement": "Mused Live Overlay: Zero-External-Tool Test (Click-Through)",
                "caption_color": "#16a34a",
                "items": [
                    {"type": "highlight", "rect": [80, 90, 340, 56], "color": "yellow", "label": "Highlight"},
                    {"type": "box", "rect": [460, 120, 260, 130], "color": "#22c55e", "badge": "1", "label": "Live Box"},
                    {"type": "ellipse", "cx": 900, "cy": 200, "rx": 110, "ry": 55, "color": "cyan", "label": "Ellipse"},
                    {"type": "arrow", "from": [320, 260], "to": [460, 185], "color": "#ef4444", "label": "Arrow"},
                    {"type": "draw", "points": [[120, 380], [220, 340], [320, 420], [440, 360], [560, 410]], "color": "#f59e0b", "stroke_width": 8, "label": "Freehand"},
                    {"type": "checkmark", "x": 1100, "y": 190, "size": 28, "label": "Live OK"}
                ]
            }),
            cancel(),
        )
        .await
        .expect("desktop.annotate set");
    println!("=== ANNOTATE SET ===\n{}", ann.text);
    assert!(
        ann.text.contains("wayland-layer-shell-rust")
            || ann.text.contains("macos-appkit-overlay")
            || ann.text.contains("windows-win32-layered-rust"),
        "expected native live overlay backend: {}",
        ann.text
    );

    tokio::time::sleep(Duration::from_millis(350)).await;

    let st = desktop
        .call_tool("desktop.annotate", &json!({"action": "status"}), cancel())
        .await
        .expect("annotate status");
    println!("=== ANNOTATE STATUS ===\n{}", st.text);
    let st_v: Value = serde_json::from_str(&st.text).unwrap();
    assert_eq!(st_v["live_overlay_running"], true);
    assert_eq!(st_v["active_items"], 7);

    // Focus must NOT have been stolen by the live overlay.
    let wins_during = desktop
        .call_tool("desktop.list_windows", &json!({}), cancel())
        .await
        .expect("list_windows during");
    let parsed_during: Vec<Value> = serde_json::from_str(&wins_during.text).unwrap_or_default();
    let focused_during = parsed_during
        .iter()
        .find(|w| w["focused"] == true)
        .and_then(|w| w["window_id"].as_str())
        .map(str::to_string);
    assert_eq!(
        focused_before, focused_during,
        "live overlay must not steal focus"
    );

    // Capture screenshot while live overlay is displayed to confirm pixels hit the screen!
    let shot_during = desktop
        .call_tool("desktop.screenshot", &json!({"max_width": 1280}), cancel())
        .await
        .expect("screenshot during");
    println!("=== SHOT DURING ===\n{}", shot_during.text);
    if let Some(meta) = desktop.last_screenshot() {
        let _ = std::fs::copy(&meta.path, "/tmp/mused-live-overlay-verify.jpg");
        println!("Saved verification screenshot to /tmp/mused-live-overlay-verify.jpg");
    }

    // Tear down live overlay cleanly.
    let hide = desktop
        .call_tool("desktop.annotate", &json!({"action": "hide"}), cancel())
        .await
        .expect("annotate hide");
    println!("=== ANNOTATE HIDE ===\n{}", hide.text);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let st_after = desktop
        .call_tool("desktop.annotate", &json!({"action": "status"}), cancel())
        .await
        .expect("annotate status after hide");
    let st_after_v: Value = serde_json::from_str(&st_after.text).unwrap();
    assert_eq!(st_after_v["live_overlay_running"], false);
    assert_eq!(st_after_v["active_items"], 0);
}

// ---------------------------------------------------------------------------
// Dedicated desktop execution lanes (annotating / screen_capture / computer_use / audio)
// ---------------------------------------------------------------------------

#[test]
fn desktop_lanes_route_annotating_capture_computer_use_and_audio_separately() {
    use mused_acp::desktop::{desktop_execution_lane_key, desktop_tool_lane, DesktopLane};

    assert_eq!(
        desktop_tool_lane("desktop.annotate"),
        DesktopLane::Annotating
    );
    assert_eq!(desktop_tool_lane("annotate"), DesktopLane::Annotating);
    assert_eq!(
        desktop_tool_lane("desktop.screenshot"),
        DesktopLane::ScreenCapture
    );
    assert_eq!(desktop_tool_lane("screenshot"), DesktopLane::ScreenCapture);
    assert_eq!(desktop_tool_lane("desktop.listen"), DesktopLane::Audio);

    for cu_tool in [
        "desktop.click",
        "desktop.move",
        "desktop.scroll",
        "desktop.type",
        "desktop.key",
        "desktop.observe",
        "desktop.act",
        "desktop.focus_window",
        "desktop.open_app",
        "desktop.run_steps",
        "desktop.clipboard",
        "desktop.wait",
        "desktop.wait_for",
        "desktop.list_windows",
        "desktop.list_displays",
    ] {
        assert_eq!(
            desktop_tool_lane(cu_tool),
            DesktopLane::ComputerUse,
            "expected ComputerUse lane for {cu_tool}"
        );
    }

    assert_eq!(
        desktop_execution_lane_key("desktop", "annotate"),
        "desktop:annotating"
    );
    assert_eq!(
        desktop_execution_lane_key("desktop", "screenshot"),
        "desktop:screen_capture"
    );
    assert_eq!(
        desktop_execution_lane_key("desktop", "click"),
        "desktop:computer_use"
    );
    assert_eq!(
        desktop_execution_lane_key("desktop", "listen"),
        "desktop:audio"
    );
    assert_eq!(
        desktop_execution_lane_key("workspace", "read_file"),
        "workspace"
    );
    assert_eq!(
        desktop_execution_lane_key("t3-code", "tool_call"),
        "t3-code"
    );
}

#[tokio::test]
async fn desktop_lanes_execute_concurrently_on_distinct_os_threads_without_blocking() {
    use std::sync::{Arc, Barrier, Mutex as StdMutex};

    use mused_acp::desktop::DesktopLane;

    let desktop = Arc::new(BuiltInDesktop::new(Some(&hermetic_env())));
    let barrier = Arc::new(Barrier::new(3));

    // If any two of Annotating / ScreenCapture / ComputerUse shared a thread or serialized
    // against each other, this 3-party barrier would deadlock.
    let d1 = Arc::clone(&desktop);
    let b1 = Arc::clone(&barrier);
    let f_ann = async move {
        d1.lanes()
            .run_blocking(DesktopLane::Annotating, move || {
                b1.wait();
                std::thread::current()
                    .name()
                    .unwrap_or_default()
                    .to_string()
            })
            .await
            .unwrap()
    };

    let d2 = Arc::clone(&desktop);
    let b2 = Arc::clone(&barrier);
    let f_cap = async move {
        d2.lanes()
            .run_blocking(DesktopLane::ScreenCapture, move || {
                b2.wait();
                std::thread::current()
                    .name()
                    .unwrap_or_default()
                    .to_string()
            })
            .await
            .unwrap()
    };

    let d3 = Arc::clone(&desktop);
    let b3 = Arc::clone(&barrier);
    let f_cu = async move {
        d3.lanes()
            .run_blocking(DesktopLane::ComputerUse, move || {
                b3.wait();
                std::thread::current()
                    .name()
                    .unwrap_or_default()
                    .to_string()
            })
            .await
            .unwrap()
    };

    let (t_ann, t_cap, t_cu) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(f_ann, f_cap, f_cu)
    })
    .await
    .expect("all 3 desktop lanes must execute concurrently without head-of-line blocking");

    assert_eq!(t_ann, "mused-annotate-lane");
    assert_eq!(t_cap, "mused-capture-lane");
    assert_eq!(t_cu, "mused-computer-use-lane");

    // Two jobs on the SAME lane stay strictly FIFO serialized on that lane's worker.
    let order = Arc::new(StdMutex::new(Vec::new()));
    let o1 = Arc::clone(&order);
    let o2 = Arc::clone(&order);
    let ((), ()) = tokio::join!(
        async {
            desktop
                .lanes()
                .run_blocking(DesktopLane::ComputerUse, move || {
                    std::thread::sleep(Duration::from_millis(30));
                    o1.lock().unwrap().push(1);
                })
                .await
                .unwrap();
        },
        async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            desktop
                .lanes()
                .run_blocking(DesktopLane::ComputerUse, move || {
                    o2.lock().unwrap().push(2);
                })
                .await
                .unwrap();
        }
    );
    assert_eq!(*order.lock().unwrap(), vec![1, 2]);

    // Verify `desktop.annotate` increments the annotating lane and `desktop.doctor` reports
    // all 4 separate lanes with live worker state and counters.
    let _ = desktop
        .call_tool("desktop.annotate", &json!({"action": "status"}), cancel())
        .await
        .unwrap();
    let doc = desktop
        .call_tool("desktop.doctor", &json!({}), cancel())
        .await
        .unwrap();
    let report: Value = serde_json::from_str(&doc.text).unwrap();
    assert_eq!(
        report["lanes"]["annotating"]["lane_id"],
        "desktop:annotating"
    );
    assert_eq!(
        report["lanes"]["annotating"]["worker_thread"],
        "mused-annotate-lane"
    );
    assert_eq!(report["lanes"]["annotating"]["worker_started"], true);
    assert!(report["lanes"]["annotating"]["completed"].as_u64().unwrap() >= 1);
    assert_eq!(
        report["lanes"]["screen_capture"]["lane_id"],
        "desktop:screen_capture"
    );
    assert_eq!(
        report["lanes"]["screen_capture"]["worker_thread"],
        "mused-capture-lane"
    );
    assert_eq!(report["lanes"]["screen_capture"]["worker_started"], true);
    assert_eq!(
        report["lanes"]["computer_use"]["lane_id"],
        "desktop:computer_use"
    );
    assert_eq!(
        report["lanes"]["computer_use"]["worker_thread"],
        "mused-computer-use-lane"
    );
    assert_eq!(report["lanes"]["computer_use"]["worker_started"], true);
    assert_eq!(report["lanes"]["audio"]["lane_id"], "desktop:audio");
}

#[tokio::test]
async fn desktop_efficiency_sop_batching_forgiving_args_zoom_and_delta_observe() {
    // 1. Forgiving wait durations: seconds, duration_secs, ms, duration_ms, and duration (>60 = ms).
    assert_eq!(parse_wait_duration_secs(&json!({})).unwrap(), None);
    assert!(
        (parse_wait_duration_secs(&json!({"seconds": 0.5}))
            .unwrap()
            .unwrap()
            - 0.5)
            .abs()
            < 1e-6
    );
    assert!(
        (parse_wait_duration_secs(&json!({"duration_secs": 1.25}))
            .unwrap()
            .unwrap()
            - 1.25)
            .abs()
            < 1e-6
    );
    assert!(
        (parse_wait_duration_secs(&json!({"ms": 600}))
            .unwrap()
            .unwrap()
            - 0.6)
            .abs()
            < 1e-6
    );
    assert!(
        (parse_wait_duration_secs(&json!({"duration_ms": 800}))
            .unwrap()
            .unwrap()
            - 0.8)
            .abs()
            < 1e-6
    );
    assert!(
        (parse_wait_duration_secs(&json!({"duration": 600}))
            .unwrap()
            .unwrap()
            - 0.6)
            .abs()
            < 1e-6
    );
    assert!(
        (parse_wait_duration_secs(&json!({"duration": 2.5}))
            .unwrap()
            .unwrap()
            - 2.5)
            .abs()
            < 1e-6
    );
    assert!(parse_wait_duration_secs(&json!({"duration": "later"})).is_err());
    assert!(parse_wait_duration_secs(&json!({"ms": "fast"})).is_err());

    // 2. WaitCondition stable + changed alias.
    let cond = WaitCondition::parse(&json!({"stable": true})).unwrap();
    assert!(cond.stable);
    assert_eq!(cond.stable_ms, DEFAULT_STABLE_MS);
    assert!(cond.describe().contains("screen stable"));
    let cond_changed =
        WaitCondition::parse(&json!({"changed": true, "stable": true, "stable_ms": 250})).unwrap();
    assert!(cond_changed.frame_change);
    assert!(cond_changed.stable);
    assert_eq!(cond_changed.stable_ms, 250);

    // 3. observe(since) epoch parser.
    assert_eq!(parse_since_epoch(None).unwrap(), None);
    assert_eq!(parse_since_epoch(Some(&json!(3))).unwrap(), Some(3));
    assert_eq!(parse_since_epoch(Some(&json!("e4"))).unwrap(), Some(4));
    assert_eq!(parse_since_epoch(Some(&json!("epoch:7"))).unwrap(), Some(7));
    assert_eq!(parse_since_epoch(Some(&json!("obs_9"))).unwrap(), Some(9));
    assert!(parse_since_epoch(Some(&json!(0))).is_err());
    assert!(parse_since_epoch(Some(&json!("bad"))).is_err());

    // 4. zoom_region_for_bounds padding + display layout clamping.
    let zoomed = zoom_region_for_bounds(
        ElementBounds {
            x: 10,
            y: 12,
            w: 120,
            h: 40,
        },
        24,
        Some((0, 0, 1920, 1080)),
    );
    assert_eq!(zoomed, [0, 0, 154, 76]);
    let zoomed_clamped = zoom_region_for_bounds(
        ElementBounds {
            x: 1850,
            y: 1050,
            w: 100,
            h: 60,
        },
        30,
        Some((0, 0, 1920, 1080)),
    );
    assert_eq!(zoomed_clamped, [1820, 1020, 100, 60]);

    // 5. run_steps SOP plan: capture="window", aliases (wait_for_text, wait_for_stable,
    // set_target, key.text, wait.duration), and inline expect validation.
    let plan = parse_run_steps_plan(&json!({
        "capture": "window",
        "steps": [
            {"action": "set_target", "target": "Google Chrome"},
            {"action": "key", "text": "ctrl+l"},
            {"action": "type", "text": "http://localhost:3100/sales-orders"},
            {"action": "key", "keys": "Return", "expect": {"text": "Sales Orders", "changed": true}},
            {"action": "wait", "duration": 600},
            {"action": "wait_for_text", "text": "Ready"},
            {"action": "wait_for_stable", "stable_ms": 300}
        ]
    }))
    .unwrap();
    assert_eq!(plan.return_state, ReturnState::Screenshot);
    assert!(plan.capture_window);
    assert_eq!(plan.steps[0].action, StepAction::FocusWindow);
    assert_eq!(plan.steps[1].action, StepAction::Key);
    assert!(plan.steps[3].expect.is_some());
    assert_eq!(plan.steps[3].expect.as_ref().unwrap()["timeout_secs"], 5.0);
    assert_eq!(plan.steps[5].action, StepAction::WaitFor);
    assert_eq!(plan.steps[6].action, StepAction::WaitFor);
    assert_eq!(plan.steps[6].params["stable"], true);

    assert!(parse_run_steps_plan(&json!({
        "capture": "invalid_mode",
        "steps": [{"action": "wait", "ms": 10}]
    }))
    .is_err());
    assert!(parse_run_steps_plan(&json!({
        "steps": [{"action": "wait", "ms": 10, "expect": {}}]
    }))
    .is_err());
    assert!(parse_run_steps_plan(&json!({
        "steps": [{"action": "assert", "stable": true}]
    }))
    .is_err());

    // 6. Live execution: run_steps with duration/ms + inline expect failure halts immediately.
    let desktop = BuiltInDesktop::new(Some(&hermetic_env()));
    let ok_wait = desktop
        .call_tool(
            "desktop.run_steps",
            &json!({
                "capture": "none",
                "steps": [
                    {"action": "wait", "ms": 10},
                    {"action": "wait", "duration": 100}
                ]
            }),
            cancel(),
        )
        .await
        .unwrap();
    assert!(!ok_wait.is_error, "{}", ok_wait.text);
    assert!(ok_wait.text.contains("Waited 0.01s"));
    assert!(ok_wait.text.contains("Waited 0.10s"));

    let fail_expect = desktop
        .call_tool(
            "desktop.run_steps",
            &json!({
                "return_state": "none",
                "steps": [
                    {"action": "wait", "ms": 10, "expect": {"text": "never-present", "timeout_secs": 0.2}},
                    {"action": "wait", "ms": 10}
                ]
            }),
            cancel(),
        )
        .await
        .unwrap();
    assert!(fail_expect.is_error);
    assert!(fail_expect
        .text
        .contains("Stopped at step #1 (wait) expectation check"));
    assert!(!fail_expect.text.contains("2. [wait]"));

    // 7. Instructions & descriptors advertise batching SOP and new parameters.
    let instructions = BuiltInDesktop::server_instructions();
    assert!(instructions.contains("BATCHING SOP"));
    assert!(instructions.contains("capture: \"window\""));
    assert!(instructions.contains("since: <epoch>"));
    let descs = BuiltInDesktop::tool_descriptors();
    let find_desc = |name: &str| descs.iter().find(|d| d["name"] == name).unwrap();
    assert!(find_desc("desktop.observe")["inputSchema"]["properties"]["since"].is_object());
    assert!(find_desc("desktop.wait_for")["inputSchema"]["properties"]["stable"].is_object());
    assert!(find_desc("desktop.screenshot")["inputSchema"]["properties"]["ref"].is_object());
    assert!(find_desc("desktop.screenshot")["inputSchema"]["properties"]["window"].is_object());
    assert!(find_desc("desktop.wait")["inputSchema"]["properties"]["duration"].is_object());
    assert!(find_desc("desktop.run_steps")["inputSchema"]["properties"]["capture"].is_object());
}

#[test]
fn wait_for_poll_sleep_decays_period_and_bounds_duty() {
    // Period decays (sleep grows) toward the cap, never past 1s.
    let sleeps: Vec<Duration> = (0..12)
        .map(|a| wait_for_poll_sleep(Duration::from_millis(10), a))
        .collect();
    assert!(sleeps.windows(2).all(|w| w[1] >= w[0]), "{sleeps:?}");
    assert_eq!(*sleeps.last().unwrap(), Duration::from_millis(590));
    // Duty bound: sleep >= 2x poll cost, so polling <= ~1/3 of wall time.
    for cost_ms in [1u64, 40, 80, 200, 400] {
        for attempt in 0..12 {
            let sleep = wait_for_poll_sleep(Duration::from_millis(cost_ms), attempt);
            assert!(sleep >= Duration::from_millis(cost_ms * 2).min(Duration::from_secs(1)));
            assert!(sleep <= Duration::from_secs(1));
        }
    }
    // Simulated 15s wait, 80ms polls: far fewer polls than the old fixed
    // clamp(max_poll,120ms,1s)=120ms sleep schedule, same final timeout.
    let simulate = |new: bool| {
        let (mut t, mut polls, mut attempt) = (0u64, 0u64, 0u32);
        while t < 15_000 {
            polls += 1;
            t += 80;
            let sleep = if new {
                wait_for_poll_sleep(Duration::from_millis(80), attempt).as_millis() as u64
            } else {
                120
            };
            attempt += 1;
            t += sleep;
        }
        (polls, t)
    };
    let (old_polls, _) = simulate(false);
    let (new_polls, _) = simulate(true);
    assert!(new_polls * 2 < old_polls, "old {old_polls} new {new_polls}");
}

#[test]
fn typing_pace_total_and_auto_paste_routing() {
    assert_eq!(typing_pace_ms(0), 4);
    assert_eq!(typing_pace_ms(2), 4);
    assert_eq!(typing_pace_ms(4), 4);
    assert_eq!(typing_pace_ms(12), 12);
    // auto: >256 chars pastes, 256 types; explicit methods never reroute.
    assert!(!typing_auto_paste("auto", 256));
    assert!(typing_auto_paste("auto", 257));
    assert!(typing_auto_paste("auto", 1000));
    assert!(!typing_auto_paste("type", 100_000));
    assert!(!typing_auto_paste("paste", 100_000));
    // Final-text mock: keystroke-by-keystroke and paste land identical text.
    let text: String = (0..1000).map(|i| (b'a' + (i % 26) as u8) as char).collect();
    let mut typed = String::new();
    for ch in text.chars() {
        typed.push(ch);
    }
    let pasted = text.clone();
    assert_eq!(frame_hash(typed.as_bytes()), frame_hash(pasted.as_bytes()));
}

#[tokio::test]
async fn screenshot_raw_hash_cache_and_single_encode_annotations() {
    use mused_acp::desktop::annotate::AnnotationItem;
    let desktop = BuiltInDesktop::new(Some(&hermetic_env()));
    let frame = CapturedFrame {
        raw: gradient_png(640, 360),
        backend: "test",
        region: None,
        crop: false,
        layout: Some((0, 0, 640, 360)),
        capture_ms: 1,
    };
    let opts = EncodeOptions {
        region: None,
        crop: false,
        max_width: 1280,
        quality: 80,
    };
    let first = desktop
        .process_captured_frame(frame.clone(), opts, None)
        .await
        .unwrap();
    // Unchanged raw frame: identical media bytes/hash, encode skipped (cache hit).
    let second = desktop
        .process_captured_frame(frame.clone(), opts, None)
        .await
        .unwrap();
    assert_eq!(first.media[0].data_base64, second.media[0].data_base64);
    assert_eq!(desktop.last_screenshot().unwrap().hash.len(), 64);
    // Different encode options must not reuse the cached bytes.
    let png_opts = EncodeOptions { quality: 0, ..opts };
    let png = desktop
        .process_captured_frame(frame.clone(), png_opts, None)
        .await
        .unwrap();
    assert_eq!(png.media[0].mime_type, "image/png");
    assert_ne!(png.media[0].data_base64, first.media[0].data_base64);
    // Single-encode annotations: PNG bytes identical to the old
    // encode -> decode -> composite -> encode path.
    let items = vec![AnnotationItem::Box {
        rect: [10.0, 10.0, 100.0, 50.0],
        label: Some("OK".into()),
        badge: None,
        color: "#ff0000".into(),
        stroke_width: 3.0,
        fill_alpha: 0.1,
    }];
    let single =
        process_image_with_annotations(&frame.raw, &png_opts, Some((&items, (0, 0), (640, 360))))
            .expect("single encode");
    let plain_png = process_image(&frame.raw, &png_opts).expect("plain png");
    let double = mused_acp::desktop::annotate::composite_annotations_on_bytes(
        &plain_png.bytes,
        &items,
        (0, 0),
        (640, 360),
        &png_opts,
    )
    .expect("double encode");
    assert_eq!(
        single.bytes, double,
        "PNG single-encode must be byte-identical"
    );
    assert_eq!((single.width, single.height), (640, 360));
    // Annotated frame through the pipeline, then plain again: no cache cross-serving.
    let annotated = desktop
        .process_captured_frame_annotated(frame.clone(), opts, None, items, (0, 0), (640, 360))
        .await
        .unwrap();
    assert_ne!(annotated.media[0].data_base64, first.media[0].data_base64);
    let plain_again = desktop
        .process_captured_frame(frame, opts, None)
        .await
        .unwrap();
    assert_eq!(plain_again.media[0].data_base64, first.media[0].data_base64);
}

// ---------------------------------------------------------------------------
// R4 desktop bench: settle / screenshot / annotate bursts (typical + extreme)
// Driven by scripts/10wh/desktop-r4.py. Uses only public API present at
// base 3f0acb0 so the same harness builds the before binary there.
// Faked: mock AT-SPI on a private bus (3ms registry delay), stub
// hyprctl/xdotool (settle), stub xrandr/cosmic-screenshot(fails after
// 20ms)/grim(copies a generated PNG fixture) for screenshot+annotate.
// No live desktop, compositor, or input is touched.
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
struct R4StubBin {
    dir: std::path::PathBuf,
    log: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
impl R4StubBin {
    fn create(width: u32, height: u32) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let unique = format!(
            "mused-r4-stub-{}-{}-{width}x{height}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("calls.log");
        let fixture = dir.join("fixture.png");
        std::fs::write(&fixture, gradient_png(width, height)).unwrap();
        let scripts: Vec<(&str, String)> = vec![
            (
                "xrandr",
                format!("#!/bin/sh\necho xrandr >> '{}'\n/usr/bin/sleep 0.005\necho 'DP-1 connected primary {width}x{height}+0+0 527mm x 296mm'\n", log.display()),
            ),
            (
                "cosmic-screenshot",
                format!("#!/bin/sh\necho cosmic >> '{}'\n/usr/bin/sleep 0.02\necho 'no cosmic compositor' >&2\nexit 1\n", log.display()),
            ),
            (
                "grim",
                format!("#!/bin/sh\necho grim >> '{}'\n/bin/cp '{}' \"$1\"\n", log.display(), fixture.display()),
            ),
        ];
        for (name, body) in scripts {
            let p = dir.join(name);
            std::fs::write(&p, body).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        Self { dir, log }
    }

    fn env(&self) -> BTreeMap<String, String> {
        let mut env = hermetic_env();
        env.insert("PATH".to_string(), self.dir.to_string_lossy().to_string());
        env.insert("WAYLAND_DISPLAY".to_string(), "wayland-9".to_string());
        env.insert("XDG_SESSION_TYPE".to_string(), "wayland".to_string());
        env.insert(
            "XDG_RUNTIME_DIR".to_string(),
            self.dir.to_string_lossy().to_string(),
        );
        env
    }

    fn counts(&self) -> Value {
        let text = std::fs::read_to_string(&self.log).unwrap_or_default();
        let count = |name: &str| text.lines().filter(|l| *l == name).count();
        json!({"xrandr": count("xrandr"), "cosmic": count("cosmic"), "grim": count("grim")})
    }
}

#[cfg(target_os = "linux")]
impl Drop for R4StubBin {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[cfg(target_os = "linux")]
fn r4_hash(text: &str, media: &[mused_acp::mcp_bridge::McpToolMedia]) -> String {
    // Digit runs normalized (timings/epochs legitimately differ); media bytes exact.
    let mut hash: u64 = 0xcbf29ce484222325;
    let mut mix = |bytes: &[u8]| {
        for b in bytes {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(0x100000001b3);
        }
    };
    let mut in_digits = false;
    for b in text.bytes() {
        if b.is_ascii_digit() {
            if in_digits {
                continue;
            }
            in_digits = true;
            mix(b"#");
        } else {
            in_digits = false;
            mix(&[b]);
        }
    }
    for m in media {
        mix(m.mime_type.as_bytes());
        mix(m.data_base64.as_bytes());
    }
    format!("{hash:016x}")
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/desktop-r4.py"]
async fn linux_desktop_r4_bench() {
    use atspi_mock::*;
    assert!(
        settle_click_safety_ok(),
        "bench must run with WAYLAND_DISPLAY and AT_SPI_BUS_ADDRESS unset in process env"
    );
    assert!(which("dbus-daemon").is_some(), "dbus-daemon required");
    let mut results = serde_json::Map::new();

    // Typical settle: click + type + click with diff (mock AT-SPI, 3ms/walk).
    {
        let (bus_addr, mut daemon) = private_bus().await;
        let mock = Mock::start(&bus_addr, default_nodes()).await;
        mock.set_registry_delay_ms(3);
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let (walks, ms, text, is_error, _) = settle_scenario(
            &mock,
            &env,
            &stub,
            "desktop.run_steps",
            &settle_typical3_steps(),
        )
        .await;
        assert!(!is_error, "settle_typical3: {text}");
        results.insert(
            "settle_typical3".to_string(),
            json!({"ms": ms, "errors": 0, "hash": settle_diff_hash(&text),
                   "counts": {"walks": walks}}),
        );
        daemon.kill().await.ok();
    }

    // Extreme many windows: 64 top-level windows, observe burst x12.
    {
        let (bus_addr, mut daemon) = private_bus().await;
        let mut nodes = vec![NodeSpec {
            path: ROOT.to_string(),
            name: "mock-app".into(),
            role: 75,
            ifaces: vec!["Component"],
            states: base_states(),
            bounds: (0, 32, 800, 600),
            text: String::new(),
        }];
        for i in 0..64 {
            nodes.push(NodeSpec {
                path: format!("{ROOT}/f{i}"),
                name: format!("Window {i}"),
                role: 23,
                ifaces: vec!["Component"],
                states: base_states(),
                bounds: (0, 32, 800, 600),
                text: String::new(),
            });
            nodes.push(button_spec(format!("{ROOT}/f{i}/b1"), "OK", 120));
        }
        let mock = Mock::start(&bus_addr, nodes).await;
        mock.set_registry_delay_ms(3);
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let desktop = BuiltInDesktop::new(Some(&env));
        mock.reset_walks();
        let started = std::time::Instant::now();
        let mut last = String::new();
        for _ in 0..12 {
            let out = desktop
                .call_tool("desktop.observe", &json!({}), cancel())
                .await
                .expect("observe burst");
            assert!(!out.is_error, "observe_many: {}", out.text);
            last = out.text;
        }
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        results.insert(
            "observe_many_windows".to_string(),
            json!({"ms": ms, "errors": 0, "hash": r4_hash(&last, &[]),
                   "counts": {"walks": mock.walks()}}),
        );
        daemon.kill().await.ok();
    }

    // Screenshot + annotate bursts at 1080p (typical) and 4K (extreme).
    for (label, w, h, shots, anns, items) in [
        ("1080", 1920u32, 1080u32, 10usize, 10usize, 5usize),
        ("4k", 3840, 2160, 5, 5, 50),
    ] {
        let stub = R4StubBin::create(w, h);
        let env = stub.env();
        let desktop = BuiltInDesktop::new(Some(&env));
        let started = std::time::Instant::now();
        let mut last_text = String::new();
        let mut last_media = Vec::new();
        for _ in 0..shots {
            let out = desktop
                .call_tool("desktop.screenshot", &json!({"quality": 70}), cancel())
                .await
                .expect("screenshot burst");
            assert!(!out.is_error, "screenshot {label}: {}", out.text);
            assert_eq!(out.media.len(), 1);
            last_text = out.text;
            last_media = out.media;
        }
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        results.insert(
            format!("screenshot_burst_{label}"),
            json!({"ms": ms, "errors": 0, "hash": r4_hash(&last_text, &last_media),
                   "counts": stub.counts()}),
        );

        let stub = R4StubBin::create(w, h);
        let env = stub.env();
        let desktop = BuiltInDesktop::new(Some(&env));
        let boxes: Vec<Value> = (0..items)
            .map(|i| json!({"type": "box", "rect": [10 + i * 8, 10 + i * 4, 120, 40], "label": format!("B{i}")}))
            .collect();
        let started = std::time::Instant::now();
        let mut last_text = String::new();
        let mut last_media = Vec::new();
        for _ in 0..anns {
            let out = desktop
                .call_tool(
                    "desktop.annotate",
                    &json!({"statement": "Step", "items": boxes, "return_screenshot": true,
                            "coordinate_space": "screen"}),
                    cancel(),
                )
                .await
                .expect("annotate burst");
            assert!(!out.is_error, "annotate {label}: {}", out.text);
            last_text = out.text;
            last_media = out.media;
        }
        let ms = started.elapsed().as_secs_f64() * 1000.0;
        results.insert(
            format!("annotate_burst_{label}"),
            json!({"ms": ms, "errors": 0, "hash": r4_hash(&last_text, &last_media),
                   "counts": stub.counts()}),
        );
    }

    println!("DESKTOP_R4_JSON {}", json!({"scenarios": results}));
}

// ---------------------------------------------------------------------------
// R5 desktop bench: parallel lite list_windows + shared query flight,
// live-viewer screenshot ETag/cache/singleflight, screenshot LRU/base64.
// Fake/mock only: mock AT-SPI on a private D-Bus (2ms per app/window call),
// stub grim/xrandr as the ONLY PATH entries, fake live-browser backend
// (15ms remote fetch). No live desktop, no GetAll, no network beyond
// loopback. Public API present at base 0d933c1 only.
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
async fn r5_windows_scenario(windows: usize, seq: usize, conc: usize) -> Value {
    use atspi_mock::*;
    let (bus_addr, mut daemon) = private_bus().await;
    let mut nodes = vec![NodeSpec {
        path: ROOT.to_string(),
        name: "mock-app".into(),
        role: 75,
        ifaces: vec!["Component"],
        states: base_states(),
        bounds: (0, 32, 800, 600),
        text: String::new(),
    }];
    for i in 0..windows {
        nodes.push(NodeSpec {
            path: format!("{ROOT}/f{i}"),
            name: format!("Window {i}"),
            role: 23,
            ifaces: vec!["Component"],
            // ACTIVE(1) | ENABLED(8) | FOCUSABLE(11) | SHOWING(25)
            states: vec![(1 << 1) | (1 << 8) | (1 << 11) | (1 << 25), 0],
            bounds: ((i * 10) as i32, 32, 800, 600),
            text: String::new(),
        });
    }
    let mock = Mock::start(&bus_addr, nodes).await;
    mock.set_call_delay_ms(2);
    // Empty PATH dir: no hyprctl/wmctrl/xdotool, so query_windows falls
    // through wayland (no WAYLAND_DISPLAY) to the mock AT-SPI registry.
    let stub_dir =
        std::env::temp_dir().join(format!("mused-r5-empty-{}-{windows}", std::process::id()));
    std::fs::create_dir_all(&stub_dir).unwrap();
    let mut env = hermetic_env();
    env.insert("DBUS_SESSION_BUS_ADDRESS".to_string(), bus_addr.clone());
    env.insert("PATH".to_string(), stub_dir.to_string_lossy().to_string());
    env.insert("XDG_SESSION_TYPE".to_string(), "x11".to_string());
    env.insert("DISPLAY".to_string(), ":99".to_string());
    let desktop = BuiltInDesktop::new(Some(&env));
    let check = |text: &str| {
        let arr: Vec<Value> = serde_json::from_str(text).expect("list_windows JSON array");
        assert_eq!(arr.len(), windows, "window count: {text}");
        for (i, w) in arr.iter().enumerate() {
            assert_eq!(w["title"], format!("Window {i}"), "order preserved");
            assert_eq!(w["app"], "mock-app");
            assert_eq!(w["focused"], true);
            assert_eq!(w["bounds"], json!([(i * 10) as i32, 32, 800, 600]));
        }
    };
    // Warmup: bus connect + strategy cache, outside the measured window.
    let warm = desktop
        .call_tool("desktop.list_windows", &json!({}), cancel())
        .await
        .expect("warmup list_windows");
    assert!(!warm.is_error, "warmup: {}", warm.text);
    check(&warm.text);
    mock.reset_counts();
    let started = std::time::Instant::now();
    let mut last = String::new();
    for _ in 0..seq {
        let out = desktop
            .call_tool("desktop.list_windows", &json!({}), cancel())
            .await
            .expect("seq list_windows");
        assert!(!out.is_error, "seq: {}", out.text);
        check(&out.text);
        last = out.text;
    }
    let args = json!({});
    let outs = futures_util::future::join_all(
        (0..conc).map(|_| desktop.call_tool("desktop.list_windows", &args, cancel())),
    )
    .await;
    for out in outs {
        let out = out.expect("conc list_windows");
        assert!(!out.is_error, "conc: {}", out.text);
        check(&out.text);
        last = out.text;
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let counts = mock.counts();
    daemon.kill().await.ok();
    let _ = std::fs::remove_dir_all(&stub_dir);
    json!({"ms": ms, "errors": 0, "hash": r4_hash(&last, &[]), "counts": counts})
}

#[cfg(target_os = "linux")]
struct R5ViewerBackend {
    fetches: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    bytes: Vec<u8>,
}

#[cfg(target_os = "linux")]
#[async_trait::async_trait]
impl mused_acp::live_browser::LiveBrowserBackend for R5ViewerBackend {
    async fn browser_task_get(&self, task_id: &str) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"task_id": task_id, "status": "running"}))
    }
    async fn browser_task_present(
        &self,
        task_id: &str,
        _viewer: Option<&Value>,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"presented_task_id": task_id}))
    }
    async fn browser_task_takeover(
        &self,
        task_id: &str,
        _viewer: Option<&Value>,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"task_id": task_id}))
    }
    async fn browser_task_heartbeat(
        &self,
        _task_id: &str,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_release(
        &self,
        _task_id: &str,
        _takeover_id: Option<&str>,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_stop(&self, _task_id: &str) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_close(&self, _task_id: &str) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_viewer(
        &self,
        _task_id: &str,
        _viewer: &Value,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_stream_attach(
        &self,
        _task_id: &str,
    ) -> Result<mused_acp::live_browser::AttachedBrowserStream, mused_core::MusedError> {
        Err(mused_core::MusedError::Validation(
            "no stream in bench".into(),
        ))
    }
    async fn fetch_remote_bytes(
        &self,
        _remote_path: &str,
    ) -> Result<Vec<u8>, mused_core::MusedError> {
        self.fetches
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(15)).await;
        Ok(self.bytes.clone())
    }
}

#[cfg(target_os = "linux")]
async fn r5_viewer_scenario() -> Value {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let bytes = gradient_png(1920, 1080);
    let fetches = Arc::new(AtomicUsize::new(0));
    let backend = Arc::new(R5ViewerBackend {
        fetches: Arc::clone(&fetches),
        bytes: bytes.clone(),
    });
    let server = mused_acp::live_browser::LiveBrowserServer::start(
        backend as Arc<dyn mused_acp::live_browser::LiveBrowserBackend>,
    )
    .await
    .expect("live server starts");
    server
        .register_remote_screenshot(
            "bt-r5",
            "screenshots/bt-12345678/frame-20270102083000123.png".to_string(),
        )
        .await;
    let url = format!(
        "http://127.0.0.1:{}/api/{}/task/bt-r5/screenshot",
        server.addr().port(),
        server.token()
    );
    let http = reqwest::Client::new();
    let started = std::time::Instant::now();
    let mut etag: Option<String> = None;
    for _ in 0..10 {
        let resp = http.get(&url).send().await.expect("viewer seq GET");
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        if etag.is_none() {
            etag = resp
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
        }
        assert_eq!(resp.bytes().await.unwrap().as_ref(), bytes.as_slice());
    }
    let outs = futures_util::future::join_all((0..8).map(|_| http.get(&url).send())).await;
    for resp in outs {
        let resp = resp.expect("viewer conc GET");
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        assert_eq!(resp.bytes().await.unwrap().as_ref(), bytes.as_slice());
    }
    // Conditional revalidation probe: counted, not hashed (304 has no body;
    // the 200 bodies above are the identical-output assertion).
    let mut etag_status = 0u16;
    if let Some(tag) = &etag {
        let resp = http
            .get(&url)
            .header(reqwest::header::IF_NONE_MATCH, tag)
            .send()
            .await
            .expect("viewer etag GET");
        etag_status = resp.status().as_u16();
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let body_hash = {
        let mut h: u64 = 0xcbf29ce484222325;
        for b in &bytes {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x100000001b3);
        }
        format!("{h:016x}")
    };
    server.shutdown().await;
    json!({"ms": ms, "errors": 0, "hash": body_hash,
           "counts": {"fetches": fetches.load(Ordering::SeqCst), "etag_status": etag_status}})
}

#[cfg(target_os = "linux")]
async fn r5_screenshot_4k_scenario() -> Value {
    use std::os::unix::fs::PermissionsExt;
    let unique = format!(
        "mused-r5-stub-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(unique);
    std::fs::create_dir_all(&dir).unwrap();
    let log = dir.join("calls.log");
    let fixture_a = dir.join("fixture-a.png");
    let fixture_b = dir.join("fixture-b.png");
    std::fs::write(&fixture_a, gradient_png(3840, 2160)).unwrap();
    let img_b = image::RgbImage::from_fn(3840, 2160, |x, y| {
        image::Rgb([
            ((x * 7 + y) % 256) as u8,
            ((y * 3) % 256) as u8,
            ((x + y * 5) % 256) as u8,
        ])
    });
    let mut buf_b = std::io::Cursor::new(Vec::new());
    img_b.write_to(&mut buf_b, image::ImageFormat::Png).unwrap();
    std::fs::write(&fixture_b, buf_b.into_inner()).unwrap();
    let counter = dir.join("counter");
    let scripts: Vec<(&str, String)> = vec![
        (
            "xrandr",
            format!("#!/bin/sh\necho xrandr >> '{}'\necho 'DP-1 connected primary 3840x2160+0+0 527mm x 296mm'\n", log.display()),
        ),
        (
            // Alternating A/B frames: a single-entry cache misses every
            // shot; an LRU hits after the first pair.
            "grim",
            format!(
                "#!/bin/sh\necho grim >> '{}'\nn=0; read n < '{}' 2>/dev/null || n=0\nn=$((n+1))\necho $n > '{}'\nif [ $((n % 2)) -eq 1 ]; then /bin/cp '{}' \"$1\"; else /bin/cp '{}' \"$1\"; fi\n",
                log.display(), counter.display(), counter.display(), fixture_a.display(), fixture_b.display()
            ),
        ),
    ];
    for (name, body) in scripts {
        let p = dir.join(name);
        std::fs::write(&p, body).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut env = hermetic_env();
    env.insert("PATH".to_string(), dir.to_string_lossy().to_string());
    env.insert("WAYLAND_DISPLAY".to_string(), "wayland-9".to_string());
    env.insert("XDG_SESSION_TYPE".to_string(), "wayland".to_string());
    env.insert(
        "XDG_RUNTIME_DIR".to_string(),
        dir.to_string_lossy().to_string(),
    );
    let desktop = BuiltInDesktop::new(Some(&env));
    let started = std::time::Instant::now();
    let mut hashes = Vec::new();
    for _ in 0..10 {
        let out = desktop
            .call_tool(
                "desktop.screenshot",
                &json!({"quality": 80, "max_width": 1920}),
                cancel(),
            )
            .await
            .expect("4k screenshot");
        assert!(!out.is_error, "4k: {}", out.text);
        assert_eq!(out.media.len(), 1);
        hashes.push(r4_hash(&out.text, &out.media));
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(hashes[0], hashes[2], "frame A stable");
    assert_eq!(hashes[1], hashes[3], "frame B stable");
    assert_ne!(hashes[0], hashes[1], "frames differ");
    let log_text = std::fs::read_to_string(&log).unwrap_or_default();
    let count = |name: &str| log_text.lines().filter(|l| *l == name).count();
    let counts = json!({"xrandr": count("xrandr"), "grim": count("grim")});
    let _ = std::fs::remove_dir_all(&dir);
    json!({"ms": ms, "errors": 0, "hash": format!("{}-{}", hashes[0], hashes[1]), "counts": counts})
}

/// Measurement harness for scripts/10wh/desktop-r5.py.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/desktop-r5.py"]
async fn linux_desktop_r5_bench() {
    assert!(
        settle_click_safety_ok(),
        "bench must run with WAYLAND_DISPLAY and AT_SPI_BUS_ADDRESS unset in process env"
    );
    assert!(which("dbus-daemon").is_some(), "dbus-daemon required");
    let mut results = serde_json::Map::new();
    results.insert(
        "windows_w10_typical".to_string(),
        r5_windows_scenario(10, 5, 8).await,
    );
    results.insert("viewer_typical".to_string(), r5_viewer_scenario().await);
    results.insert(
        "windows_w50_extreme".to_string(),
        r5_windows_scenario(50, 5, 8).await,
    );
    results.insert(
        "screenshot_4k_extreme".to_string(),
        r5_screenshot_4k_scenario().await,
    );
    println!("DESKTOP_R5_JSON {}", json!({"scenarios": results}));
}

// ---------------------------------------------------------------------------
// Linux native region capture (grim -g / scrot -a) with full-capture
// fallback. Stub backends only: PATH is a temp dir with xrandr/grim/scrot/
// spectacle shell stubs recording argv and copying fixture PNGs; the
// region fixture is the exact crop of the full fixture, so native-region
// output must be byte-identical to full capture + in-process crop.
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod region_capture_stub {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    #[derive(Clone, Copy, PartialEq)]
    pub enum RegionMode {
        Exact,
        Fail,
        Scaled,
    }

    pub struct RegionStub {
        dir: PathBuf,
        pub log: PathBuf,
    }

    impl RegionStub {
        /// `displays` is the xrandr geometry list, e.g. `["1920x1080+0+0"]`
        /// or a negative-origin pair. `backends` names which capture stubs
        /// exist. The full fixture is `full_w`x`full_h`; the region fixture
        /// is its exact crop at `crop` = (x, y, w, h) in image pixels.
        pub fn create(
            displays: &[&str],
            backends: &[&str],
            full_w: u32,
            full_h: u32,
            crop: (u32, u32, u32, u32),
            mode: RegionMode,
        ) -> Self {
            let dir = std::env::temp_dir().join(format!(
                "mused-region-stub-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let log = dir.join("calls.log");
            let full = image::load_from_memory(&gradient_png(full_w, full_h)).unwrap();
            let full_fixture = dir.join("full.png");
            full.save(&full_fixture).unwrap();
            let region_img = full.crop_imm(crop.0, crop.1, crop.2, crop.3);
            let region_img = if mode == RegionMode::Scaled {
                region_img.resize(crop.2 * 2, crop.3 * 2, image::imageops::FilterType::Nearest)
            } else {
                region_img
            };
            let region_fixture = dir.join("region.png");
            region_img.save(&region_fixture).unwrap();
            let write = |name: &str, body: String| {
                let p = dir.join(name);
                std::fs::write(&p, body).unwrap();
                std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
            };
            let mut xrandr = String::from("#!/bin/sh\n");
            for (i, geom) in displays.iter().enumerate() {
                xrandr.push_str(&format!(
                    "echo 'DP-{i} connected {}{geom} 527mm x 296mm'\n",
                    if i == 0 { "primary " } else { "" }
                ));
            }
            write("xrandr", xrandr);
            for backend in backends {
                let flag = match *backend {
                    "grim" => Some("-g"),
                    "scrot" => Some("-a"),
                    _ => None,
                };
                let region_action = match mode {
                    RegionMode::Fail => "echo 'region unsupported' >&2; exit 1".to_string(),
                    _ => format!("/bin/cp '{}' \"$last\"", region_fixture.display()),
                };
                let body = match flag {
                    Some(flag) => format!(
                        "#!/bin/sh\necho \"{backend} $*\" >> '{}'\nfor last; do :; done\ncase \" $* \" in *\" {flag} \"*) {region_action} ;; *) /bin/cp '{}' \"$last\" ;; esac\n",
                        log.display(),
                        full_fixture.display()
                    ),
                    None => format!(
                        "#!/bin/sh\necho \"{backend} $*\" >> '{}'\nfor last; do :; done\n/bin/cp '{}' \"$last\"\n",
                        log.display(),
                        full_fixture.display()
                    ),
                };
                write(backend, body);
            }
            Self { dir, log }
        }

        pub fn desktop(&self, wayland: bool) -> BuiltInDesktop {
            let mut env = hermetic_env();
            env.insert("PATH".to_string(), self.dir.to_string_lossy().to_string());
            env.insert(
                "XDG_RUNTIME_DIR".to_string(),
                self.dir.to_string_lossy().to_string(),
            );
            if wayland {
                env.insert("WAYLAND_DISPLAY".to_string(), "wayland-9".to_string());
                env.insert("XDG_SESSION_TYPE".to_string(), "wayland".to_string());
            } else {
                env.insert("DISPLAY".to_string(), ":99".to_string());
                env.insert("XDG_SESSION_TYPE".to_string(), "x11".to_string());
            }
            BuiltInDesktop::new(Some(&env))
        }

        pub fn calls(&self) -> Vec<String> {
            std::fs::read_to_string(&self.log)
                .unwrap_or_default()
                .lines()
                .map(str::to_string)
                .collect()
        }

        pub fn region_calls(&self) -> usize {
            self.calls()
                .iter()
                .filter(|c| c.contains(" -g ") || c.contains(" -a "))
                .count()
        }

        pub fn full_calls(&self) -> usize {
            self.calls().len() - self.region_calls()
        }
    }

    impl Drop for RegionStub {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    pub async fn region_shot(
        desktop: &BuiltInDesktop,
        region: [i32; 4],
    ) -> mused_acp::mcp_bridge::McpCallOutput {
        let out = desktop
            .call_tool(
                "desktop.screenshot",
                &json!({"region": region, "quality": 80}),
                cancel(),
            )
            .await
            .expect("screenshot call");
        assert!(!out.is_error, "screenshot failed: {}", out.text);
        assert_eq!(out.media.len(), 1, "one image: {}", out.text);
        out
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn grim_native_region_matches_full_crop_output() {
    use region_capture_stub::*;
    // Native region capture.
    let native = RegionStub::create(
        &["1920x1080+0+0"],
        &["grim"],
        1920,
        1080,
        (800, 400, 250, 100),
        RegionMode::Exact,
    );
    let desktop = native.desktop(true);
    let out = region_shot(&desktop, [800, 400, 250, 100]).await;
    let calls = native.calls();
    assert_eq!(calls.len(), 1, "one capture: {calls:?}");
    assert!(
        calls[0].starts_with("grim -g 800,400 250x100 "),
        "grim geometry argv: {calls:?}"
    );
    let mapping = desktop.last_mapping().expect("mapping recorded");
    assert_eq!((mapping.origin_x, mapping.origin_y), (800, 400));
    assert_eq!((mapping.screen_width, mapping.screen_height), (250, 100));
    assert_eq!((mapping.image_width, mapping.image_height), (250, 100));
    assert_eq!((mapping.scale_x, mapping.scale_y), (1.0, 1.0));
    let meta = desktop.last_screenshot().expect("shot meta");
    assert_eq!((meta.width, meta.height), (250, 100));

    // Same pixels through full capture + in-process crop (region argv
    // fails, so the shot falls back): media and hash must be identical.
    let fallback = RegionStub::create(
        &["1920x1080+0+0"],
        &["grim"],
        1920,
        1080,
        (800, 400, 250, 100),
        RegionMode::Fail,
    );
    let desktop2 = fallback.desktop(true);
    let out2 = region_shot(&desktop2, [800, 400, 250, 100]).await;
    assert_eq!(out.media[0].mime_type, out2.media[0].mime_type);
    assert_eq!(out.media[0].data_base64, out2.media[0].data_base64);
    assert_eq!(
        desktop.last_screenshot().unwrap().hash,
        desktop2.last_screenshot().unwrap().hash
    );
    let mapping2 = desktop2.last_mapping().unwrap();
    assert_eq!(
        (mapping2.origin_x, mapping2.origin_y, mapping2.screen_width),
        (800, 400, 250)
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn scrot_native_region_argv_on_x11() {
    use region_capture_stub::*;
    let stub = RegionStub::create(
        &["1920x1080+0+0"],
        &["scrot"],
        1920,
        1080,
        (800, 400, 250, 100),
        RegionMode::Exact,
    );
    let desktop = stub.desktop(false);
    let _ = region_shot(&desktop, [800, 400, 250, 100]).await;
    let calls = stub.calls();
    assert_eq!(calls.len(), 1, "one capture: {calls:?}");
    assert!(
        calls[0].starts_with("scrot -a 800,400,250,100 "),
        "scrot geometry argv: {calls:?}"
    );
    let meta = desktop.last_screenshot().unwrap();
    assert_eq!((meta.width, meta.height), (250, 100));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn region_failure_falls_back_once_then_caches() {
    use region_capture_stub::*;
    let stub = RegionStub::create(
        &["1920x1080+0+0"],
        &["grim"],
        1920,
        1080,
        (800, 400, 250, 100),
        RegionMode::Fail,
    );
    let desktop = stub.desktop(true);
    for _ in 0..3 {
        let _ = region_shot(&desktop, [800, 400, 250, 100]).await;
    }
    // One failed region attempt, then full capture only (capability cache):
    // no region+full double capture on later shots.
    assert_eq!(stub.region_calls(), 1, "calls: {:?}", stub.calls());
    assert_eq!(stub.full_calls(), 3, "calls: {:?}", stub.calls());
    let meta = desktop.last_screenshot().unwrap();
    assert_eq!((meta.width, meta.height), (250, 100));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn region_scaled_dims_fall_back_to_crop() {
    use region_capture_stub::*;
    // HiDPI-style: region capture returns 500x200 for a 250x100 region.
    // Accepting it would change dimensions/mapping/hash vs the crop path,
    // so the shot must fall back to full capture + crop and cache that.
    let stub = RegionStub::create(
        &["1920x1080+0+0"],
        &["grim"],
        1920,
        1080,
        (800, 400, 250, 100),
        RegionMode::Scaled,
    );
    let desktop = stub.desktop(true);
    for _ in 0..3 {
        let _ = region_shot(&desktop, [800, 400, 250, 100]).await;
    }
    assert_eq!(stub.region_calls(), 1, "calls: {:?}", stub.calls());
    assert_eq!(stub.full_calls(), 3, "calls: {:?}", stub.calls());
    let meta = desktop.last_screenshot().unwrap();
    assert_eq!((meta.width, meta.height), (250, 100));
    let mapping = desktop.last_mapping().unwrap();
    assert_eq!((mapping.screen_width, mapping.screen_height), (250, 100));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn grim_region_negative_origin_layout() {
    use region_capture_stub::*;
    // Two 1920x1080 displays, layout origin (-1920, 0); region fully inside
    // the left (negative-origin) display. Grim geometry carries the
    // negative layout coordinates verbatim; mapping origin is unchanged.
    let stub = RegionStub::create(
        &["1920x1080+-1920+0", "1920x1080+0+0"],
        &["grim"],
        3840,
        1080,
        (220, 200, 250, 100),
        RegionMode::Exact,
    );
    let desktop = stub.desktop(true);
    let _ = region_shot(&desktop, [-1700, 200, 250, 100]).await;
    let calls = stub.calls();
    assert_eq!(calls.len(), 1, "one capture: {calls:?}");
    assert!(
        calls[0].starts_with("grim -g -1700,200 250x100 "),
        "negative geometry argv: {calls:?}"
    );
    let mapping = desktop.last_mapping().unwrap();
    assert_eq!((mapping.origin_x, mapping.origin_y), (-1700, 200));
    assert_eq!((mapping.screen_width, mapping.screen_height), (250, 100));
    let meta = desktop.last_screenshot().unwrap();
    assert_eq!((meta.width, meta.height), (250, 100));
    assert_eq!(meta.origin, [-1700, 200]);
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn region_partially_outside_layout_keeps_crop_clamping() {
    use region_capture_stub::*;
    // Region sticks out of the 1920x1080 layout on the right: native
    // capture is not attempted; full capture + crop_rect clamping applies
    // exactly as before (1800..2050 clamps to 1800..1920 = 120 wide).
    let stub = RegionStub::create(
        &["1920x1080+0+0"],
        &["grim"],
        1920,
        1080,
        (800, 400, 250, 100),
        RegionMode::Exact,
    );
    let desktop = stub.desktop(true);
    let _ = region_shot(&desktop, [1800, 400, 250, 100]).await;
    assert_eq!(stub.region_calls(), 0, "calls: {:?}", stub.calls());
    assert_eq!(stub.full_calls(), 1, "calls: {:?}", stub.calls());
    let meta = desktop.last_screenshot().unwrap();
    assert_eq!((meta.width, meta.height), (120, 100));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn spectacle_stays_full_capture() {
    use region_capture_stub::*;
    // No grim/cosmic in PATH: spectacle is reached and must keep its exact
    // full-capture argv (no region flag assumed), cropping in-process.
    let stub = RegionStub::create(
        &["1920x1080+0+0"],
        &["spectacle"],
        1920,
        1080,
        (800, 400, 250, 100),
        RegionMode::Exact,
    );
    let desktop = stub.desktop(true);
    let _ = region_shot(&desktop, [800, 400, 250, 100]).await;
    let calls = stub.calls();
    assert_eq!(calls.len(), 1, "one capture: {calls:?}");
    assert!(
        calls[0].starts_with("spectacle -b -n -o "),
        "spectacle argv unchanged: {calls:?}"
    );
    let meta = desktop.last_screenshot().unwrap();
    assert_eq!((meta.width, meta.height), (250, 100));
}

// R6 AT-SPI observe: equivalence tests + bench harness
// (scripts/10wh/desktop-r6-atspi.py). Mock AT-SPI on a private bus only;
// no live desktop, no Properties.GetAll.
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
fn r6_spec(
    path: &str,
    name: &str,
    role: u32,
    ifaces: Vec<&'static str>,
    states: Vec<u32>,
    bounds: (i32, i32, i32, i32),
    text: &str,
) -> atspi_mock::NodeSpec {
    atspi_mock::NodeSpec {
        path: path.to_string(),
        name: name.to_string(),
        role,
        ifaces,
        states,
        bounds,
        text: text.to_string(),
    }
}

#[cfg(target_os = "linux")]
fn r6_inactive_states() -> Vec<u32> {
    // enabled | focusable | showing | visible (no active)
    vec![8, 11, 25, 30]
}

/// Snapshot hash with only epoch/elapsed_ms normalized; every other byte
/// (names, values, bounds, actions, refs, element count) must match.
#[cfg(target_os = "linux")]
fn r6_hash(text: &str) -> String {
    let (head, rest) = text.split_once('\n').unwrap_or((text, ""));
    let mut obj: Value = serde_json::from_str(head).unwrap_or(Value::Null);
    if let Value::Object(map) = &mut obj {
        map.remove("epoch");
        map.remove("elapsed_ms");
    }
    let canon = format!("{}\n{}", obj, rest);
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in canon.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

#[cfg(target_os = "linux")]
fn r6_line<'a>(text: &'a str, needle: &str) -> &'a str {
    text.lines()
        .find(|l| l.contains(needle))
        .unwrap_or_else(|| panic!("no line containing {needle:?} in:\n{text}"))
}

/// Enrich equivalence: missing interfaces, spin text->value overwrite,
/// password redaction, second-extents retry, multibyte text truncation,
/// and id= selector behaviour with interactive_only true and false.
/// Must produce the identical snapshot before and after the R6 changes
/// (bounded stream enrich, speculative enrich without GetInterfaces,
/// AccessibleId deferred to the kept set, bounded GetText).
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_atspi_enrich_equivalence_missing_interfaces_and_id_selector() {
    assert!(settle_click_safety_ok());
    let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
    let root = atspi_mock::ROOT;
    let f = format!("{root}/f1");
    let comp = vec!["Component"];
    let comp_act = vec!["Component", "Action"];
    let nodes = vec![
        r6_spec(
            root,
            "mock-app",
            75,
            comp.clone(),
            r6_inactive_states(),
            (0, 0, 800, 600),
            "",
        ),
        r6_spec(
            &f,
            "Equiv Window",
            23,
            comp.clone(),
            atspi_mock::base_states(),
            (0, 0, 800, 600),
            "",
        ),
        r6_spec(
            &format!("{f}/bok"),
            "OkBtn",
            43,
            comp_act.clone(),
            atspi_mock::base_states(),
            (10, 10, 80, 30),
            "",
        ),
        r6_spec(
            &format!("{f}/bnoact"),
            "NoActBtn",
            43,
            comp.clone(),
            atspi_mock::base_states(),
            (10, 50, 80, 30),
            "",
        ),
        r6_spec(
            &format!("{f}/bnocomp"),
            "NoCompBtn",
            43,
            vec!["Action"],
            atspi_mock::base_states(),
            (10, 90, 80, 30),
            "",
        ),
        r6_spec(
            &format!("{f}/bbare"),
            "BareBtn",
            43,
            vec![],
            atspi_mock::base_states(),
            (10, 130, 80, 30),
            "",
        ),
        r6_spec(
            &format!("{f}/e1"),
            "Search",
            79,
            vec!["Component", "Text", "EditableText"],
            atspi_mock::base_states(),
            (100, 10, 200, 30),
            &"\u{e9}".repeat(300),
        ),
        r6_spec(
            &format!("{f}/enotext"),
            "NoTextEntry",
            79,
            comp.clone(),
            atspi_mock::base_states(),
            (100, 50, 200, 30),
            "secret-text",
        ),
        r6_spec(
            &format!("{f}/spin"),
            "Spin",
            52,
            vec!["Component", "Text", "Value"],
            atspi_mock::base_states(),
            (100, 90, 120, 30),
            "7 items",
        ),
        r6_spec(
            &format!("{f}/spinnv"),
            "SpinNoValue",
            52,
            vec!["Component", "Text"],
            atspi_mock::base_states(),
            (100, 130, 120, 30),
            "3 items",
        ),
        r6_spec(
            &format!("{f}/slider"),
            "Speed",
            51,
            vec!["Component", "Value"],
            atspi_mock::base_states(),
            (100, 170, 200, 30),
            "",
        ),
        r6_spec(
            &format!("{f}/slidernv"),
            "SpeedNoValue",
            51,
            comp.clone(),
            atspi_mock::base_states(),
            (100, 210, 200, 30),
            "",
        ),
        r6_spec(
            &format!("{f}/pw"),
            "Password",
            40,
            vec!["Component", "Text"],
            atspi_mock::base_states(),
            (100, 250, 200, 30),
            "hunter2",
        ),
        r6_spec(
            &format!("{f}/labelall"),
            "LabelAll",
            29,
            vec!["Component", "Action", "Text", "Value"],
            r6_inactive_states(),
            (300, 10, 120, 20),
            "labeltext",
        ),
        r6_spec(
            &format!("{f}/combo"),
            "Combo",
            11,
            vec!["Component", "Text"],
            atspi_mock::base_states(),
            (300, 50, 160, 30),
            "Choice",
        ),
        r6_spec(
            &format!("{f}/term"),
            "Term",
            60,
            vec!["Component", "Text"],
            atspi_mock::base_states(),
            (300, 90, 300, 100),
            "termout",
        ),
        r6_spec(
            &format!("{f}/tedit"),
            "EditText",
            61,
            vec!["Component", "Text"],
            vec![8, 10, 11, 25, 30],
            (300, 200, 300, 60),
            "editable text",
        ),
        r6_spec(
            &format!("{f}/tplain"),
            "PlainText",
            61,
            vec!["Component", "Text"],
            vec![25, 30],
            (300, 270, 300, 60),
            "plain text",
        ),
        r6_spec(
            &format!("{f}/panel"),
            "Panel",
            39,
            comp.clone(),
            r6_inactive_states(),
            (0, 350, 800, 200),
            "",
        ),
        r6_spec(
            &format!("{f}/panel/inner"),
            "InnerLabel",
            29,
            comp.clone(),
            r6_inactive_states(),
            (10, 360, 120, 20),
            "",
        ),
    ];
    let mock = atspi_mock::Mock::start(&bus_addr, nodes).await;
    mock.set_id(&format!("{f}/bok"), "ok-btn");
    mock.set_id(&format!("{f}/panel/inner"), "inner-label");
    mock.set_id(&format!("{f}/e1"), "search-box");
    mock.set_value(&format!("{f}/spin"), "7");
    mock.set_value(&format!("{f}/slider"), "42");
    mock.set_value(&format!("{f}/labelall"), "labelvalue");
    // First extents for OkBtn fails; the second-extents retry (after a
    // successful actions fetch) must still land its bounds.
    mock.fail_extents_once(&format!("{f}/bok"));
    let stub = SettleStubBin::create();
    let env = stub.env(&bus_addr);
    let desktop = BuiltInDesktop::new(Some(&env));

    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"interactive_only": false, "max_elements": 250}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(out.text.contains("\"backend\":\"atspi\""), "{}", out.text);
    let t = &out.text;
    assert!(r6_line(t, "OkBtn").contains("@(10,10,80,30)"), "{t}");
    assert!(r6_line(t, "OkBtn").contains("actions=click"), "{t}");
    let noact = r6_line(t, "NoActBtn");
    assert!(noact.contains("@(10,50,80,30)"), "{t}");
    assert!(!noact.contains("actions="), "{t}");
    let nocomp = r6_line(t, "NoCompBtn");
    assert!(!nocomp.contains("@("), "{t}");
    assert!(nocomp.contains("actions=click"), "{t}");
    let bare = r6_line(t, "BareBtn");
    assert!(!bare.contains("@(") && !bare.contains("actions="), "{t}");
    // Multibyte text: value truncated to 240 chars, rendered to 120.
    assert_eq!(r6_line(t, "Search").matches('\u{e9}').count(), 120, "{t}");
    assert!(!t.contains("secret-text"), "{t}");
    assert!(!r6_line(t, "NoTextEntry").contains("=\""), "{t}");
    // Spin: CurrentValue overwrites the text value.
    assert!(r6_line(t, "\"Spin\"").contains("=\"7\""), "{t}");
    assert!(r6_line(t, "SpinNoValue").contains("=\"3 items\""), "{t}");
    assert!(r6_line(t, "\"Speed\"").contains("=\"42\""), "{t}");
    assert!(!r6_line(t, "SpeedNoValue").contains("=\""), "{t}");
    assert!(r6_line(t, "Password").contains("=\"[redacted]\""), "{t}");
    assert!(!t.contains("hunter2"), "{t}");
    let label = r6_line(t, "LabelAll");
    assert!(label.contains("@(300,10,120,20)"), "{t}");
    assert!(!label.contains("actions="), "{t}");
    assert!(!t.contains("labeltext") && !t.contains("labelvalue"), "{t}");
    assert!(r6_line(t, "Combo").contains("=\"Choice\""), "{t}");
    assert!(r6_line(t, "Term").contains("=\"termout\""), "{t}");
    assert!(r6_line(t, "EditText").contains("=\"editable text\""), "{t}");
    assert!(r6_line(t, "PlainText").contains("=\"plain text\""), "{t}");
    assert!(t.contains("InnerLabel"), "{t}");

    // id= selector resolves a kept interactive element.
    let out = desktop
        .call_tool(
            "desktop.act",
            &json!({"selector": "id=ok-btn", "action": "click"}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(!out.is_error, "{}", out.text);
    assert!(
        mock.calls()
            .iter()
            .any(|c| c == &format!("do_action:0:{f}/bok")),
        "{:?}",
        mock.calls()
    );

    // interactive_only=true drops the label; its id= must not resolve.
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"interactive_only": true, "max_elements": 500}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(!out.text.contains("InnerLabel"), "{}", out.text);
    assert!(!out.text.contains("PlainText"), "{}", out.text);
    assert!(out.text.contains("OkBtn"), "{}", out.text);
    let err = desktop
        .call_tool(
            "desktop.act",
            &json!({"selector": "id=inner-label", "action": "click"}),
            cancel(),
        )
        .await;
    assert!(
        err.is_err(),
        "id=inner-label must not resolve under interactive_only=true"
    );

    // interactive_only=false keeps the label and id= resolves it again.
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"interactive_only": false, "max_elements": 500}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(out.text.contains("InnerLabel"), "{}", out.text);
    // act reuses the latest snapshot opts (interactive_only=false), so
    // the kept label resolves by id= and is clicked at its bounds.
    let out = desktop
        .call_tool(
            "desktop.act",
            &json!({"selector": "id=inner-label", "action": "click"}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(!out.is_error, "{}", out.text);
    assert!(stub.xdotool_calls() > 0, "pointer click via stub xdotool");
    daemon.kill().await.ok();
}

/// Window-like fallback: no focused title, no active window. The first
/// window-like role in candidate order wins; sensitive candidates are
/// skipped. With no window-like role at all, the first non-sensitive
/// candidate wins.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_atspi_window_like_fallback_order_and_sensitive_skip() {
    assert!(settle_click_safety_ok());
    let comp = vec!["Component"];
    for (windows, expect) in [
        (
            vec![
                ("w0", "1Password Vault", 23),
                ("w1", "Panel Win", 39),
                ("w2", "Label Win", 29),
                ("w3", "Frame Win", 23),
                ("w4", "Later Frame", 23),
            ],
            "Frame Win",
        ),
        (
            vec![
                ("w0", "1Password Vault", 23),
                ("w1", "Panel Win", 39),
                ("w2", "Label Win", 29),
            ],
            "Panel Win",
        ),
    ] {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let root = atspi_mock::ROOT;
        let mut nodes = vec![r6_spec(
            root,
            "mock-app",
            75,
            comp.clone(),
            r6_inactive_states(),
            (0, 0, 800, 600),
            "",
        )];
        for (seg, title, role) in &windows {
            nodes.push(r6_spec(
                &format!("{root}/{seg}"),
                title,
                *role,
                comp.clone(),
                r6_inactive_states(),
                (0, 0, 800, 600),
                "",
            ));
            nodes.push(r6_spec(
                &format!("{root}/{seg}/b"),
                "Btn",
                43,
                vec!["Component", "Action"],
                atspi_mock::base_states(),
                (10, 10, 80, 30),
                "",
            ));
        }
        let _mock = atspi_mock::Mock::start(&bus_addr, nodes).await;
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let desktop = BuiltInDesktop::new(Some(&env));
        let out = desktop
            .call_tool(
                "desktop.observe",
                &json!({"interactive_only": true}),
                cancel(),
            )
            .await
            .unwrap();
        assert!(
            out.text.contains(&format!("\"window\":\"{expect}\"")),
            "expected {expect}: {}",
            out.text
        );
        assert!(!out.text.contains("redacted"), "{}", out.text);
        daemon.kill().await.ok();
    }
}

/// GetState UnknownMethod falls back to GetStateSet and the snapshot
/// still carries the real states (active window is picked).
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_atspi_get_state_unknown_method_falls_back_to_get_state_set() {
    assert!(settle_click_safety_ok());
    let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
    let root = atspi_mock::ROOT;
    let f = format!("{root}/f1");
    let nodes = vec![
        r6_spec(
            root,
            "mock-app",
            75,
            vec!["Component"],
            r6_inactive_states(),
            (0, 0, 800, 600),
            "",
        ),
        r6_spec(
            &f,
            "StateSet Window",
            23,
            vec!["Component"],
            atspi_mock::base_states(),
            (0, 0, 800, 600),
            "",
        ),
        r6_spec(
            &format!("{f}/b"),
            "Btn",
            43,
            vec!["Component", "Action"],
            atspi_mock::base_states(),
            (10, 10, 80, 30),
            "",
        ),
    ];
    let mock = atspi_mock::Mock::start(&bus_addr, nodes).await;
    mock.set_get_state_mode(root, 1);
    let stub = SettleStubBin::create();
    let env = stub.env(&bus_addr);
    let desktop = BuiltInDesktop::new(Some(&env));
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"interactive_only": true}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(
        out.text.contains("\"window\":\"StateSet Window\""),
        "{}",
        out.text
    );
    assert!(out.text.contains("Btn"), "{}", out.text);
    let counts = mock.counts();
    assert!(counts["state_set"].as_u64().unwrap() > 0, "{counts}");
    daemon.kill().await.ok();
}

#[cfg(target_os = "linux")]
type R6RichApp = (
    Vec<atspi_mock::NodeSpec>,
    Vec<(String, String)>,
    Vec<(String, String)>,
);

#[cfg(target_os = "linux")]
fn r6_rich_app() -> R6RichApp {
    let root = atspi_mock::ROOT;
    let f = format!("{root}/f1");
    let mut nodes = vec![
        r6_spec(
            root,
            "rich-app",
            75,
            vec!["Component"],
            r6_inactive_states(),
            (0, 0, 1200, 900),
            "",
        ),
        r6_spec(
            &f,
            "Rich Window",
            23,
            vec!["Component"],
            atspi_mock::base_states(),
            (0, 0, 1200, 900),
            "",
        ),
        r6_spec(
            &format!("{root}/f2"),
            "Rich Second",
            23,
            vec!["Component"],
            r6_inactive_states(),
            (0, 0, 800, 600),
            "",
        ),
        r6_spec(
            &format!("{root}/f2/b"),
            "SecondBtn",
            43,
            vec!["Component", "Action"],
            atspi_mock::base_states(),
            (10, 10, 80, 30),
            "",
        ),
    ];
    let mut ids = Vec::new();
    let mut values = Vec::new();
    for panel in 0..4 {
        let p = format!("{f}/p{panel}");
        nodes.push(r6_spec(
            &p,
            &format!("Panel{panel}"),
            39,
            vec!["Component"],
            r6_inactive_states(),
            (0, panel * 200, 1200, 200),
            "",
        ));
        ids.push((p.clone(), format!("panel-{panel}")));
        for i in 0..12 {
            let path = format!("{p}/n{i}");
            let (name, role, ifaces, text): (String, u32, Vec<&'static str>, String) =
                match (panel, i) {
                    (0, 0) => (
                        "Spin".into(),
                        52,
                        vec!["Component", "Text", "Value"],
                        "7 items".into(),
                    ),
                    (0, 1) => (
                        "Speed".into(),
                        51,
                        vec!["Component", "Value"],
                        String::new(),
                    ),
                    (1, 0) => (
                        "Password".into(),
                        40,
                        vec!["Component", "Text"],
                        "hunter2".into(),
                    ),
                    (_, 2) => (
                        format!("Entry{panel}"),
                        79,
                        vec!["Component", "Text", "EditableText"],
                        "hello world".into(),
                    ),
                    (_, 3) => (
                        format!("NoAct{panel}"),
                        43,
                        vec!["Component"],
                        String::new(),
                    ),
                    (_, 4) => (format!("NoComp{panel}"), 43, vec!["Action"], String::new()),
                    (_, 5) => (
                        format!("Combo{panel}"),
                        11,
                        vec!["Component", "Text"],
                        "Choice".into(),
                    ),
                    _ if i % 2 == 0 => (
                        format!("Btn{panel}-{i}"),
                        43,
                        vec!["Component", "Action"],
                        String::new(),
                    ),
                    _ => (
                        format!("Label{panel}-{i}"),
                        29,
                        vec!["Component"],
                        String::new(),
                    ),
                };
            let states = if role == 29 {
                r6_inactive_states()
            } else {
                atspi_mock::base_states()
            };
            nodes.push(r6_spec(
                &path,
                &name,
                role,
                ifaces,
                states,
                (10 + i * 90, 10 + panel * 200, 80, 30),
                &text,
            ));
            ids.push((path.clone(), format!("id-{panel}-{i}")));
            if role == 52 {
                values.push((path.clone(), "7".to_string()));
            }
            if role == 51 {
                values.push((path, "42".to_string()));
            }
        }
    }
    (nodes, ids, values)
}

#[cfg(target_os = "linux")]
fn r6_other_app(idx: usize, windows: usize) -> Vec<atspi_mock::NodeSpec> {
    let root = format!("/org/a11y/atspi/accessible/root{idx}");
    let mut nodes = vec![r6_spec(
        &root,
        &format!("app{idx}"),
        75,
        vec!["Component"],
        r6_inactive_states(),
        (0, 0, 800, 600),
        "",
    )];
    for w in 0..windows {
        let f = format!("{root}/w{w}");
        nodes.push(r6_spec(
            &f,
            &format!("Other Window {idx}-{w}"),
            23,
            vec!["Component"],
            r6_inactive_states(),
            (0, 0, 800, 600),
            "",
        ));
        nodes.push(r6_spec(
            &format!("{f}/b"),
            "OtherBtn",
            43,
            vec!["Component", "Action"],
            atspi_mock::base_states(),
            (10, 10, 80, 30),
            "",
        ));
        nodes.push(r6_spec(
            &format!("{f}/e"),
            "OtherEntry",
            79,
            vec!["Component", "Text"],
            atspi_mock::base_states(),
            (10, 50, 200, 30),
            "other",
        ));
    }
    nodes
}

#[cfg(target_os = "linux")]
async fn r6_observe_burst(desktop: &BuiltInDesktop, args_list: &[Value]) -> (f64, usize, String) {
    let started = std::time::Instant::now();
    let mut errors = 0usize;
    let mut last = String::new();
    for args in args_list {
        let out = desktop
            .call_tool("desktop.observe", args, cancel())
            .await
            .expect("observe");
        if out.is_error || !out.text.contains("\"backend\":\"atspi\"") {
            errors += 1;
        }
        last = out.text;
    }
    (
        started.elapsed().as_secs_f64() * 1000.0,
        errors,
        r6_hash(&last),
    )
}

/// Measurement harness for scripts/10wh/desktop-r6-atspi.py.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/desktop-r6-atspi.py"]
async fn linux_desktop_r6_bench() {
    assert!(
        settle_click_safety_ok(),
        "bench must run with WAYLAND_DISPLAY and AT_SPI_BUS_ADDRESS unset in process env"
    );
    assert!(which("dbus-daemon").is_some(), "dbus-daemon required");
    let mut results = serde_json::Map::new();

    // Typical observe/settle burst: 6 apps, 12 windows, rich active
    // window (~57 nodes), 1ms per AT-SPI call, 3 observes (first pick,
    // then root-cache validation; burst stays inside the 600ms root
    // cache TTL so call counts are deterministic).
    {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let (rich, ids, values) = r6_rich_app();
        let mut apps = vec![rich];
        for i in 1..6 {
            apps.push(r6_other_app(i, 2));
        }
        let mock = atspi_mock::Mock::start_multi(&bus_addr, apps).await;
        for (p, id) in &ids {
            mock.set_id(p, id);
        }
        for (p, v) in &values {
            mock.set_value(p, v);
        }
        mock.set_call_delay_ms(1);
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let desktop = BuiltInDesktop::new(Some(&env));
        mock.reset_counts();
        let args: Vec<Value> = (0..3)
            .map(|_| json!({"interactive_only": true, "max_elements": 500}))
            .collect();
        let (ms, errors, hash) = r6_observe_burst(&desktop, &args).await;
        results.insert(
            "observe_burst_typical".into(),
            json!({"ms": ms, "errors": errors, "hash": hash, "counts": mock.counts()}),
        );
        // Alternating window needle forces pick_root every observe.
        let desktop = BuiltInDesktop::new(Some(&env));
        mock.reset_counts();
        let args: Vec<Value> = (0..8)
            .map(|i| {
                if i % 2 == 0 {
                    json!({"window": "Rich Window", "interactive_only": true, "max_elements": 500})
                } else {
                    json!({"window": "Other Window 1-0", "interactive_only": true, "max_elements": 500})
                }
            })
            .collect();
        let (ms, errors, hash) = r6_observe_burst(&desktop, &args).await;
        results.insert(
            "pick_alternating_typical".into(),
            json!({"ms": ms, "errors": errors, "hash": hash, "counts": mock.counts()}),
        );
        daemon.kill().await.ok();
    }

    // Window-like fallback: no active window, sensitive first.
    {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let root = atspi_mock::ROOT;
        let mut nodes = vec![r6_spec(
            root,
            "mock-app",
            75,
            vec!["Component"],
            r6_inactive_states(),
            (0, 0, 800, 600),
            "",
        )];
        for (seg, title, role) in [
            ("w0", "1Password Vault", 23),
            ("w1", "Panel Win", 39),
            ("w2", "Label Win", 29),
            ("w3", "Frame Win", 23),
            ("w4", "Later Frame", 23),
        ] {
            nodes.push(r6_spec(
                &format!("{root}/{seg}"),
                title,
                role,
                vec!["Component"],
                r6_inactive_states(),
                (0, 0, 800, 600),
                "",
            ));
            nodes.push(r6_spec(
                &format!("{root}/{seg}/b"),
                "Btn",
                43,
                vec!["Component", "Action"],
                atspi_mock::base_states(),
                (10, 10, 80, 30),
                "",
            ));
        }
        let mock = atspi_mock::Mock::start(&bus_addr, nodes).await;
        mock.set_call_delay_ms(1);
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let desktop = BuiltInDesktop::new(Some(&env));
        mock.reset_counts();
        let args: Vec<Value> = (0..4)
            .map(|_| json!({"interactive_only": true, "max_elements": 500}))
            .collect();
        let (ms, errors, hash) = r6_observe_burst(&desktop, &args).await;
        results.insert(
            "fallback_window_like".into(),
            json!({"ms": ms, "errors": errors, "hash": hash, "counts": mock.counts()}),
        );
        daemon.kill().await.ok();
    }

    // GetStateSet-only app (GetState = UnknownMethod), rich window.
    {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let (rich, ids, values) = r6_rich_app();
        let mock = atspi_mock::Mock::start(&bus_addr, rich).await;
        for (p, id) in &ids {
            mock.set_id(p, id);
        }
        for (p, v) in &values {
            mock.set_value(p, v);
        }
        mock.set_get_state_mode(atspi_mock::ROOT, 1);
        mock.set_call_delay_ms(1);
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let desktop = BuiltInDesktop::new(Some(&env));
        mock.reset_counts();
        let args: Vec<Value> = (0..3)
            .map(|_| json!({"interactive_only": true, "max_elements": 500}))
            .collect();
        let (ms, errors, hash) = r6_observe_burst(&desktop, &args).await;
        results.insert(
            "state_set_fallback".into(),
            json!({"ms": ms, "errors": errors, "hash": hash, "counts": mock.counts()}),
        );
        daemon.kill().await.ok();
    }

    // Extreme: 64 windows (8 apps x 8), capped tree (visited cap 1000 at
    // max_elements=250, ~1200 nodes available), 1MB entry text,
    // interactive_only=false.
    {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let root = atspi_mock::ROOT;
        let f = format!("{root}/w0");
        let mut app0 = vec![r6_spec(
            root,
            "huge-app",
            75,
            vec!["Component"],
            r6_inactive_states(),
            (0, 0, 1600, 1200),
            "",
        )];
        app0.push(r6_spec(
            &f,
            "Huge Window",
            23,
            vec!["Component"],
            atspi_mock::base_states(),
            (0, 0, 1600, 1200),
            "",
        ));
        let big_text = "abcdefghij".repeat(100_000);
        let mut ids = Vec::new();
        for panel in 0..20 {
            let p = format!("{f}/p{panel}");
            app0.push(r6_spec(
                &p,
                &format!("Panel{panel}"),
                39,
                vec!["Component"],
                r6_inactive_states(),
                (0, panel * 30, 1600, 30),
                "",
            ));
            ids.push((p.clone(), format!("panel-{panel}")));
            for i in 0..60 {
                let path = format!("{p}/n{i}");
                let (name, role, ifaces, text): (String, u32, Vec<&'static str>, String) =
                    if panel == 0 && i == 0 {
                        (
                            "BigEntry".into(),
                            79,
                            vec!["Component", "Text", "EditableText"],
                            big_text.clone(),
                        )
                    } else if i % 10 == 0 {
                        (
                            format!("Entry{panel}-{i}"),
                            79,
                            vec!["Component", "Text"],
                            "entry text".into(),
                        )
                    } else if i % 10 == 5 {
                        (
                            format!("Spin{panel}-{i}"),
                            52,
                            vec!["Component", "Text", "Value"],
                            "3 items".into(),
                        )
                    } else if i % 4 == 1 {
                        (
                            format!("NoCompBtn{panel}-{i}"),
                            43,
                            vec!["Action"],
                            String::new(),
                        )
                    } else if i % 2 == 0 {
                        (
                            format!("Btn{panel}-{i}"),
                            43,
                            vec!["Component", "Action"],
                            String::new(),
                        )
                    } else {
                        (
                            format!("Label{panel}-{i}"),
                            29,
                            vec!["Component"],
                            String::new(),
                        )
                    };
                let states = if role == 29 {
                    r6_inactive_states()
                } else {
                    atspi_mock::base_states()
                };
                app0.push(r6_spec(
                    &path,
                    &name,
                    role,
                    ifaces,
                    states,
                    (i * 20, panel * 30, 18, 24),
                    &text,
                ));
                ids.push((path, format!("id-{panel}-{i}")));
            }
        }
        for w in 1..8 {
            let wf = format!("{root}/w{w}");
            app0.push(r6_spec(
                &wf,
                &format!("Huge Other {w}"),
                23,
                vec!["Component"],
                r6_inactive_states(),
                (0, 0, 800, 600),
                "",
            ));
            app0.push(r6_spec(
                &format!("{wf}/b"),
                "OtherBtn",
                43,
                vec!["Component", "Action"],
                atspi_mock::base_states(),
                (10, 10, 80, 30),
                "",
            ));
        }
        let mut apps = vec![app0];
        for i in 1..8 {
            apps.push(r6_other_app(i, 8));
        }
        let mock = atspi_mock::Mock::start_multi(&bus_addr, apps).await;
        for (p, id) in &ids {
            mock.set_id(p, id);
        }
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let desktop = BuiltInDesktop::new(Some(&env));
        mock.reset_counts();
        let args: Vec<Value> = (0..1)
            .map(|_| json!({"interactive_only": false, "max_elements": 500}))
            .collect();
        let (ms, errors, hash) = r6_observe_burst(&desktop, &args).await;
        results.insert(
            "extreme_capped_64win_1mb".into(),
            json!({"ms": ms, "errors": errors, "hash": hash, "counts": mock.counts()}),
        );
        daemon.kill().await.ok();
    }

    println!("DESKTOP_R6_JSON {}", json!({"scenarios": results}));
}

/// Bounded GetText(0, 240) with character offsets, no GetInterfaces,
/// AccessibleId only for the kept set, no per-window GetRole on the
/// active pick.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_atspi_bounded_text_and_preselect_counts() {
    assert!(settle_click_safety_ok());
    let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
    let root = atspi_mock::ROOT;
    let f = format!("{root}/f1");
    let nodes = vec![
        r6_spec(
            root,
            "mock-app",
            75,
            vec!["Component"],
            r6_inactive_states(),
            (0, 0, 800, 600),
            "",
        ),
        r6_spec(
            &f,
            "Counts Window",
            23,
            vec!["Component"],
            vec![(1 << 1) | (1 << 8) | (1 << 11) | (1 << 25), 0],
            (0, 0, 800, 600),
            "",
        ),
        r6_spec(
            &format!("{f}/e"),
            "Entry",
            79,
            vec!["Component", "Text"],
            atspi_mock::base_states(),
            (10, 10, 200, 30),
            &"\u{e9}".repeat(300),
        ),
        r6_spec(
            &format!("{f}/b"),
            "Btn",
            43,
            vec!["Component", "Action"],
            atspi_mock::base_states(),
            (10, 50, 80, 30),
            "",
        ),
        r6_spec(
            &format!("{f}/l"),
            "Lbl",
            29,
            vec!["Component"],
            atspi_mock::base_states(),
            (10, 90, 80, 30),
            "",
        ),
    ];
    let mock = atspi_mock::Mock::start(&bus_addr, nodes).await;
    let stub = SettleStubBin::create();
    let env = stub.env(&bus_addr);
    let desktop = BuiltInDesktop::new(Some(&env));
    mock.reset_counts();
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"interactive_only": true}),
            cancel(),
        )
        .await
        .unwrap();
    assert!(!out.is_error, "{}", out.text);
    let counts = mock.counts();
    assert_eq!(counts["text_full"], 0, "{counts}");
    assert_eq!(counts["text_chars"], 240, "{counts}");
    assert_eq!(counts["text_bytes"], 480, "{counts}");
    assert_eq!(counts["interfaces"], 0, "{counts}");
    // Kept set is frame + entry + button; the label's id is not fetched.
    assert_eq!(counts["accessible_id"], 3, "{counts}");
    // Roles only for walked nodes (frame/entry/button/label), none for
    // window picking.
    assert_eq!(counts["role"], 4, "{counts}");
    daemon.kill().await.ok();
}

/// GetStateSet fallback is cached per destination: a second app still
/// tries GetState first, a cached destination never retries it.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_atspi_state_set_cache_is_per_destination() {
    assert!(settle_click_safety_ok());
    let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
    let root_a = atspi_mock::ROOT;
    let root_b = "/org/a11y/atspi/accessible/root1";
    let app = |root: &str, name: &str, window: &str, active: bool| {
        let f = format!("{root}/f1");
        vec![
            r6_spec(
                root,
                name,
                75,
                vec!["Component"],
                r6_inactive_states(),
                (0, 0, 800, 600),
                "",
            ),
            r6_spec(
                &f,
                window,
                23,
                vec!["Component"],
                if active {
                    atspi_mock::base_states()
                } else {
                    r6_inactive_states()
                },
                (0, 0, 800, 600),
                "",
            ),
            r6_spec(
                &format!("{f}/b"),
                "Btn",
                43,
                vec!["Component", "Action"],
                atspi_mock::base_states(),
                (10, 10, 80, 30),
                "",
            ),
        ]
    };
    let mock = atspi_mock::Mock::start_multi(
        &bus_addr,
        vec![
            app(root_a, "app-a", "A Window", true),
            app(root_b, "app-b", "B Window", false),
        ],
    )
    .await;
    mock.set_get_state_mode(root_a, 1);
    mock.set_get_state_mode(root_b, 1);
    let stub = SettleStubBin::create();
    let env = stub.env(&bus_addr);
    let desktop = BuiltInDesktop::new(Some(&env));
    let observe = |args: Value| {
        let desktop = &desktop;
        async move {
            desktop
                .call_tool("desktop.observe", &args, cancel())
                .await
                .unwrap()
        }
    };
    let out = observe(json!({"interactive_only": true, "window": "A Window"})).await;
    assert!(out.text.contains("A Window"), "{}", out.text);
    let state_a = mock.counts()["state"].as_u64().unwrap();
    assert!(state_a > 0 && mock.counts()["state_set"].as_u64().unwrap() > 0);
    let out = observe(json!({"interactive_only": true, "window": "B Window"})).await;
    assert!(out.text.contains("B Window"), "{}", out.text);
    let state_b = mock.counts()["state"].as_u64().unwrap();
    assert!(
        state_b > state_a,
        "new destination must try GetState: {state_a} -> {state_b}"
    );
    let out = observe(json!({"interactive_only": true, "window": "B Window"})).await;
    assert!(out.text.contains("B Window"), "{}", out.text);
    assert_eq!(
        mock.counts()["state"].as_u64().unwrap(),
        state_b,
        "cached destination must not retry GetState"
    );
    daemon.kill().await.ok();
}

/// Generic GetState errors and timeouts never fall back to
/// GetStateSet and never populate the cache.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_atspi_state_generic_error_and_timeout_do_not_fall_back() {
    assert!(settle_click_safety_ok());
    for mode in [3u8, 2] {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let root = atspi_mock::ROOT;
        let f = format!("{root}/f1");
        let nodes = vec![
            r6_spec(
                root,
                "mock-app",
                75,
                vec!["Component"],
                r6_inactive_states(),
                (0, 0, 800, 600),
                "",
            ),
            r6_spec(
                &f,
                "Mode Window",
                23,
                vec!["Component"],
                atspi_mock::base_states(),
                (0, 0, 800, 600),
                "",
            ),
            r6_spec(
                &format!("{f}/b"),
                "Btn",
                43,
                vec!["Component", "Action"],
                atspi_mock::base_states(),
                (10, 10, 80, 30),
                "",
            ),
        ];
        let mock = atspi_mock::Mock::start(&bus_addr, nodes).await;
        mock.set_get_state_mode(root, mode);
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let desktop = BuiltInDesktop::new(Some(&env));
        let out = desktop
            .call_tool(
                "desktop.observe",
                &json!({"interactive_only": true}),
                cancel(),
            )
            .await
            .unwrap();
        assert!(out.text.contains("Btn"), "mode {mode}: {}", out.text);
        let counts = mock.counts();
        assert_eq!(counts["state_set"], 0, "mode {mode}: {counts}");
        assert!(
            counts["state"].as_u64().unwrap() > 0,
            "mode {mode}: {counts}"
        );
        // Cache was not populated: with GetState working again it is
        // used directly and GetStateSet is still never called.
        mock.set_get_state_mode(root, 0);
        mock.reset_counts();
        let out = desktop
            .call_tool(
                "desktop.observe",
                &json!({"interactive_only": true}),
                cancel(),
            )
            .await
            .unwrap();
        assert!(out.text.contains("Btn"), "mode {mode}: {}", out.text);
        let counts = mock.counts();
        assert_eq!(counts["state_set"], 0, "mode {mode}: {counts}");
        assert!(
            counts["state"].as_u64().unwrap() > 0,
            "mode {mode}: {counts}"
        );
        daemon.kill().await.ok();
    }
}

// ---------------------------------------------------------------------------
// R7 bench harness: AT-SPI app-needle preselect + viewer ETag ticks +
// screenshot process/base64 micro. Driven by scripts/10wh/desktop-r7.py.
// Uses only public API present at base ec917cb so the same file builds
// the before binary. Fake only: mock AT-SPI on a private bus, loopback
// live-browser server with a local frame file, synthetic gradient PNGs.
// No live desktop, no Properties.GetAll.
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
fn r7_target_app(titles: &[&str]) -> Vec<atspi_mock::NodeSpec> {
    let root = atspi_mock::ROOT;
    let mut nodes = vec![r6_spec(
        root,
        "target-app",
        75,
        vec!["Component"],
        r6_inactive_states(),
        (0, 0, 800, 600),
        "",
    )];
    for (w, title) in titles.iter().enumerate() {
        let f = format!("{root}/w{w}");
        nodes.push(r6_spec(
            &f,
            title,
            23,
            vec!["Component"],
            atspi_mock::base_states(),
            (0, 0, 800, 600),
            "",
        ));
        nodes.push(r6_spec(
            &format!("{f}/b"),
            "TargetBtn",
            43,
            vec!["Component", "Action"],
            atspi_mock::base_states(),
            (10, 10, 80, 30),
            "",
        ));
    }
    nodes
}

#[cfg(target_os = "linux")]
async fn r7_pick_scenario(
    apps: Vec<Vec<atspi_mock::NodeSpec>>,
    needles: &[&str],
) -> (f64, usize, String, Value) {
    let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
    let mock = atspi_mock::Mock::start_multi(&bus_addr, apps).await;
    mock.set_call_delay_ms(1);
    let stub = SettleStubBin::create();
    let env = stub.env(&bus_addr);
    let desktop = BuiltInDesktop::new(Some(&env));
    mock.reset_counts();
    let args: Vec<Value> = needles
        .iter()
        .map(|n| json!({"app": n, "interactive_only": true, "max_elements": 500}))
        .collect();
    let (ms, errors, hash) = r6_observe_burst(&desktop, &args).await;
    let counts = mock.counts();
    daemon.kill().await.ok();
    (ms, errors, hash, counts)
}

#[cfg(target_os = "linux")]
fn r7_shot_scenario(raw: &[u8], opts: EncodeOptions, iters: usize) -> (f64, usize, String, Value) {
    let started = std::time::Instant::now();
    let mut errors = 0usize;
    let mut hash = String::new();
    let mut counts = json!({});
    for _ in 0..iters {
        match process_image(raw, &opts) {
            Ok(out) => {
                let b64 = base64_encode(&out.bytes);
                hash = format!("{}:{}:{}", frame_hash(&out.bytes), b64.len(), out.width);
                counts = json!({"total": out.bytes.len(), "b64": b64.len(), "width": out.width});
            }
            Err(_) => errors += 1,
        }
    }
    (
        started.elapsed().as_secs_f64() * 1000.0,
        errors,
        hash,
        counts,
    )
}

#[cfg(target_os = "linux")]
struct R7BenchBackend;

#[cfg(target_os = "linux")]
#[async_trait::async_trait]
impl mused_acp::live_browser::LiveBrowserBackend for R7BenchBackend {
    async fn browser_task_get(&self, task_id: &str) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"task_id": task_id, "status": "running"}))
    }
    async fn browser_task_present(
        &self,
        task_id: &str,
        _viewer: Option<&Value>,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"presented_task_id": task_id}))
    }
    async fn browser_task_takeover(
        &self,
        task_id: &str,
        _viewer: Option<&Value>,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"task_id": task_id}))
    }
    async fn browser_task_heartbeat(
        &self,
        _task_id: &str,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_release(
        &self,
        _task_id: &str,
        _takeover_id: Option<&str>,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_stop(&self, _task_id: &str) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_close(&self, _task_id: &str) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_task_viewer(
        &self,
        _task_id: &str,
        _viewer: &Value,
    ) -> Result<Value, mused_core::MusedError> {
        Ok(json!({"ok": true}))
    }
    async fn browser_stream_attach(
        &self,
        _task_id: &str,
    ) -> Result<mused_acp::live_browser::AttachedBrowserStream, mused_core::MusedError> {
        Err(mused_core::MusedError::Validation("no stream".into()))
    }
}

/// Measurement harness for scripts/10wh/desktop-r7.py. The viewer
/// scenarios model the two standby-poll client behaviours against the
/// real loopback screenshot endpoint (unchanged frame): old = cache-
/// buster query, no validator, full body every tick; new = stored
/// ETag sent as If-None-Match, 304 empty body on unchanged ticks.
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/desktop-r7.py"]
async fn linux_desktop_r7_bench() {
    assert!(
        settle_click_safety_ok(),
        "bench must run with WAYLAND_DISPLAY and AT_SPI_BUS_ADDRESS unset in process env"
    );
    assert!(which("dbus-daemon").is_some(), "dbus-daemon required");
    let mut results = serde_json::Map::new();
    let mut put = |name: &str, ms: f64, errors: usize, hash: String, counts: Value| {
        results.insert(
            name.to_string(),
            json!({"ms": ms, "errors": errors, "hash": hash, "counts": counts}),
        );
    };

    // Typical app-needle pick: 12 apps, target 2 windows, others 3 each,
    // alternating needles force pick_root on every observe.
    {
        let mut apps = vec![r7_target_app(&["Target Window", "Target Second"])];
        for i in 1..12 {
            apps.push(r6_other_app(i, 3));
        }
        let needles = [
            "target-app",
            "app3",
            "target-app",
            "app3",
            "target-app",
            "app3",
            "target-app",
            "app3",
        ];
        let (ms, e, h, c) = r7_pick_scenario(apps, &needles).await;
        put("pick_app_typical", ms, e, h, c);
    }

    // Extreme app-needle pick: 32 apps, others 6 windows each (188 windows).
    {
        let mut apps = vec![r7_target_app(&["Target Window", "Target Second"])];
        for i in 1..32 {
            apps.push(r6_other_app(i, 6));
        }
        let needles = [
            "target-app",
            "app7",
            "target-app",
            "app7",
            "target-app",
            "app7",
            "target-app",
            "app7",
        ];
        let (ms, e, h, c) = r7_pick_scenario(apps, &needles).await;
        put("pick_app_extreme", ms, e, h, c);
    }

    // Title-only app needle (score 80, no name match): full-load control.
    {
        let mut apps = vec![r7_target_app(&["Target Window", "Target Second"])];
        for i in 1..12 {
            apps.push(r6_other_app(i, 3));
        }
        let needles = [
            "Other Window 2-1",
            "Other Window 5-0",
            "Other Window 2-1",
            "Other Window 5-0",
        ];
        let (ms, e, h, c) = r7_pick_scenario(apps, &needles).await;
        put("pick_title_fallback", ms, e, h, c);
    }

    // Name-matching app whose only window is sensitive, plus a non-
    // sensitive title match elsewhere (80): winner must be the title
    // match, so preselect must fall through to the full load.
    {
        let mut apps = vec![r7_target_app(&["1Password Vault"])];
        let mut app1 = r6_other_app(1, 2);
        for n in &mut app1 {
            if n.name == "Other Window 1-0" {
                n.name = "target-app notes".to_string();
            }
        }
        apps.push(app1);
        for i in 2..12 {
            apps.push(r6_other_app(i, 3));
        }
        let needles = ["app3", "target-app", "app3", "target-app"];
        let (ms, e, h, c) = r7_pick_scenario(apps, &needles).await;
        put("pick_sensitive_fallthrough", ms, e, h, c);
    }

    // Screenshot process + base64, byte-identical output required.
    {
        let raw = gradient_png(1920, 1080);
        let (ms, e, h, c) = r7_shot_scenario(
            &raw,
            EncodeOptions {
                region: None,
                crop: false,
                max_width: 1280,
                quality: 80,
            },
            30,
        );
        put("shot_1080_jpeg", ms, e, h, c);
        let (ms, e, h, c) = r7_shot_scenario(
            &raw,
            EncodeOptions {
                region: None,
                crop: false,
                max_width: 1920,
                quality: 0,
            },
            20,
        );
        put("shot_1080_png", ms, e, h, c);
        let raw4k = gradient_png(3840, 2160);
        let (ms, e, h, c) = r7_shot_scenario(
            &raw4k,
            EncodeOptions {
                region: None,
                crop: false,
                max_width: 1920,
                quality: 80,
            },
            10,
        );
        put("shot_4k_jpeg", ms, e, h, c);
    }

    // Viewer unchanged-frame standby ticks against the real endpoint.
    {
        use mused_acp::live_browser::LiveBrowserServer;
        let tmp = tempfile::tempdir().unwrap();
        let frame_path = tmp.path().join("frame.jpg");
        let frame: Vec<u8> = (0..300_000usize).map(|i| ((i * 31) % 251) as u8).collect();
        std::fs::write(&frame_path, &frame).unwrap();
        let server = LiveBrowserServer::start(std::sync::Arc::new(R7BenchBackend))
            .await
            .expect("server starts");
        server.register_screenshot("bench", frame_path).await;
        let url = format!(
            "http://127.0.0.1:{}/api/{}/task/bench/screenshot",
            server.addr().port(),
            server.token()
        );
        let http = reqwest::Client::new();
        // Old client: cache-buster, no validator.
        let started = std::time::Instant::now();
        let mut errors = 0usize;
        let mut body_bytes = 0usize;
        let mut hash = String::new();
        for i in 0..40 {
            let resp = http.get(format!("{url}?t={i}")).send().await.unwrap();
            if resp.status() != reqwest::StatusCode::OK {
                errors += 1;
            }
            let body = resp.bytes().await.unwrap();
            body_bytes += body.len();
            hash = frame_hash(&body);
        }
        put(
            "viewer_unchanged_old",
            started.elapsed().as_secs_f64() * 1000.0,
            errors,
            hash,
            json!({"total": body_bytes, "fetches": 40, "not_modified": 0}),
        );
        // New client: stored ETag revalidated each tick.
        let started = std::time::Instant::now();
        let mut errors = 0usize;
        let mut body_bytes = 0usize;
        let mut not_modified = 0usize;
        let first = http.get(&url).send().await.unwrap();
        let etag = first.headers()["etag"].to_str().unwrap().to_string();
        let body = first.bytes().await.unwrap();
        body_bytes += body.len();
        let hash = frame_hash(&body);
        for _ in 1..40 {
            let resp = http
                .get(&url)
                .header(reqwest::header::IF_NONE_MATCH, &etag)
                .send()
                .await
                .unwrap();
            if resp.status() == reqwest::StatusCode::NOT_MODIFIED {
                not_modified += 1;
            } else {
                errors += 1;
            }
            body_bytes += resp.bytes().await.unwrap().len();
        }
        put(
            "viewer_unchanged_new",
            started.elapsed().as_secs_f64() * 1000.0,
            errors,
            hash,
            json!({"total": body_bytes, "fetches": 40, "not_modified": not_modified}),
        );
        server.shutdown().await;
    }

    println!(
        "DESKTOP_R7_JSON {}",
        json!({"scenarios": Value::Object(results)})
    );
}

#[cfg(target_os = "linux")]
async fn r7_observe_once(
    mock: &atspi_mock::Mock,
    env: &BTreeMap<String, String>,
    needle: &str,
) -> (String, bool, Value) {
    let desktop = BuiltInDesktop::new(Some(env));
    mock.reset_counts();
    let out = desktop
        .call_tool(
            "desktop.observe",
            &json!({"app": needle, "interactive_only": true, "max_elements": 500}),
            cancel(),
        )
        .await
        .expect("observe");
    (out.text, out.is_error, mock.counts())
}

/// R7 preselect: app-needle pick fetches children/titles only for the
/// name-matching app; sensitive matching falls through to the full load
/// (identical call counts, 80-point title match wins); no-match and
/// refused-only outcomes are unchanged.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn linux_atspi_app_needle_preselect_and_fallthrough() {
    if !settle_click_safety_ok() || which("dbus-daemon").is_none() {
        return;
    }
    // Fast path: 12 apps, target matches by name.
    {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let mut apps = vec![r7_target_app(&["Target Window", "Target Second"])];
        for i in 1..12 {
            apps.push(r6_other_app(i, 3));
        }
        let mock = atspi_mock::Mock::start_multi(&bus_addr, apps).await;
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let (text, is_error, counts) = r7_observe_once(&mock, &env, "target-app").await;
        assert!(!is_error, "{text}");
        assert!(text.contains("Target Window"), "{text}");
        // children: 1 matching app in pick + 1 walk level. Names: 12 app
        // names (stage 1) + 2 matching titles + 2 walked nodes.
        assert_eq!(counts["children"], 2, "{counts}");
        assert_eq!(counts["name"], 16, "{counts}");
        // No-match: fallthrough loads everything, Empty lists seen windows.
        let (text, _, counts) = r7_observe_once(&mock, &env, "no-such-app").await;
        assert!(text.contains("no accessible window matches"), "{text}");
        assert!(text.contains("Target Window"), "{text}");
        assert_eq!(counts["children"], 12, "{counts}");
        daemon.kill().await.ok();
    }
    // Sensitive name match + non-sensitive title match elsewhere: the
    // title match (80) must win over refused; counts equal the full load.
    {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let mut apps = vec![r7_target_app(&["1Password Vault"])];
        let mut app1 = r6_other_app(1, 2);
        for n in &mut app1 {
            if n.name == "Other Window 1-0" {
                n.name = "target-app notes".to_string();
            }
        }
        apps.push(app1);
        for i in 2..12 {
            apps.push(r6_other_app(i, 3));
        }
        let mock = atspi_mock::Mock::start_multi(&bus_addr, apps).await;
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let (text, is_error, counts) = r7_observe_once(&mock, &env, "target-app").await;
        assert!(!is_error, "{text}");
        assert!(text.contains("target-app notes"), "{text}");
        assert!(!text.contains("redacted"), "{text}");
        // Full load reused, nothing fetched twice: 12 pick children +
        // 1 walk level.
        assert_eq!(counts["children"], 13, "{counts}");
        daemon.kill().await.ok();
    }
    // Refused only: sensitive name match, no other candidate.
    {
        let (bus_addr, mut daemon) = atspi_mock::private_bus().await;
        let mut apps = vec![r7_target_app(&["1Password Vault"])];
        for i in 1..4 {
            apps.push(r6_other_app(i, 2));
        }
        let mock = atspi_mock::Mock::start_multi(&bus_addr, apps).await;
        let stub = SettleStubBin::create();
        let env = stub.env(&bus_addr);
        let (text, _, counts) = r7_observe_once(&mock, &env, "target-app").await;
        assert!(text.contains("\"status\":\"redacted\""), "{text}");
        assert_eq!(counts["children"], 4, "{counts}");
        daemon.kill().await.ok();
    }
}

#[test]
fn base64_encode_known_vectors() {
    assert_eq!(base64_encode(b""), "");
    assert_eq!(base64_encode(b"f"), "Zg==");
    assert_eq!(base64_encode(b"fo"), "Zm8=");
    assert_eq!(base64_encode(b"foo"), "Zm9v");
    assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
    assert_eq!(base64_encode(&[0xff, 0xee, 0xdd]), "/+7d");
}
