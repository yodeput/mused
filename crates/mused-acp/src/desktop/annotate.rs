//! Built-in, zero-external-tool cross-platform live desktop annotation engine (`desktop.annotate`).
//!
//! Renders statements/captions, highlights, spotlights, shapes (box, circle, ellipse, polygon,
//! line, arrow, checkmark, cross, badge), freehand drawings/paths, callout notes, and live click
//! pulses directly onto a transparent, click-through, always-on-top overlay without stealing
//! keyboard or mouse focus from the browser/app being operated:
//!
//! - **Linux (Wayland — COSMIC, Sway, Hyprland, Labwc, Niri, Wayfire):** 100% pure-Rust
//!   in-process thread speaking `wl_compositor` + `wl_shm` (`memfd_create` + `SCM_RIGHTS`) +
//!   `zwlr_layer_shell_v1` (`LAYER_OVERLAY`, `keyboard_interactivity = NONE`, empty `wl_region`
//!   click-through). Zero Python, zero GTK, zero external packages, static `musl` compatible.
//! - **Windows:** 100% pure-Rust in-process thread using Win32 `user32.dll` + `gdi32.dll` FFI
//!   (`WS_EX_LAYERED | WS_EX_TRANSPARENT | WS_EX_TOPMOST | WS_EX_NOACTIVATE | WS_EX_TOOLWINDOW` +
//!   `UpdateLayeredWindow` with per-pixel premultiplied alpha). Zero PowerShell, zero external tools.
//! - **macOS:** Built-in `AppKit` borderless `NSWindow` (`ignoresMouseEvents = true`,
//!   `NSApplicationActivationPolicyAccessory`, `level = 1000`, `orderFrontRegardless`) displaying
//!   the exact same pure-Rust RGBA image buffer with per-pixel alpha. Zero third-party installs.
//! - **Screenshot Compositor:** The exact same pure-Rust vector + bitmap-font renderer also
//!   composites directly onto screenshots (`return_screenshot=true` / `include_annotations=true`).

use std::io::Cursor;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use image::{Rgba, RgbaImage};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use mused_core::MusedError;

use crate::mcp_bridge::McpCallOutput;

use super::{
    parse_bool_forgiving, parse_f64_forgiving, parse_str_arg, BuiltInDesktop, DesktopLane,
    EncodeOptions, ScreenshotMapping,
};

pub const MAX_ANNOTATIONS: usize = 96;
pub const MAX_PATH_POINTS: usize = 512;
pub const MAX_TTL_SECS: f64 = 300.0;

/// Supported annotation actions for `desktop.annotate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnnotateAction {
    Set,
    Add,
    Clear,
    Hide,
    Status,
}

impl AnnotateAction {
    pub fn parse(raw: Option<&str>) -> Result<Self, MusedError> {
        match raw
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("set")
            .to_ascii_lowercase()
            .as_str()
        {
            "set" | "show" | "draw" | "update" => Ok(Self::Set),
            "add" | "append" => Ok(Self::Add),
            "clear" | "reset" => Ok(Self::Clear),
            "hide" | "stop" | "close" | "off" => Ok(Self::Hide),
            "status" | "info" => Ok(Self::Status),
            other => Err(MusedError::Validation(format!(
                "Invalid `action` '{other}'; expected set, add, clear, hide, or status."
            ))),
        }
    }
}

/// Normalized screen-space annotation primitive. Coordinates are in logical screen pixels.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AnnotationItem {
    Box {
        rect: [f64; 4],
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        badge: Option<String>,
        color: String,
        stroke_width: f64,
        fill_alpha: f64,
    },
    Highlight {
        rect: [f64; 4],
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
        alpha: f64,
    },
    Circle {
        x: f64,
        y: f64,
        radius: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        badge: Option<String>,
        color: String,
        stroke_width: f64,
        fill_alpha: f64,
    },
    Ellipse {
        rect: [f64; 4],
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        badge: Option<String>,
        color: String,
        stroke_width: f64,
        fill_alpha: f64,
    },
    Polygon {
        points: Vec<[f64; 2]>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
        stroke_width: f64,
        fill_alpha: f64,
    },
    Line {
        x1: f64,
        y1: f64,
        x2: f64,
        y2: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
        stroke_width: f64,
        dashed: bool,
    },
    Arrow {
        x1: f64,
        y1: f64,
        x2: f64,
        y2: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
        stroke_width: f64,
    },
    Draw {
        points: Vec<[f64; 2]>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
        stroke_width: f64,
        alpha: f64,
        closed: bool,
    },
    Text {
        x: f64,
        y: f64,
        text: String,
        color: String,
        bg: String,
        font_size: f64,
    },
    Caption {
        text: String,
        color: String,
        position: String,
    },
    Spotlight {
        rect: [f64; 4],
        dim_alpha: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
    },
    Checkmark {
        x: f64,
        y: f64,
        size: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
    },
    Cross {
        x: f64,
        y: f64,
        size: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
    },
    Badge {
        x: f64,
        y: f64,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        color: String,
    },
    ClickPulse {
        x: f64,
        y: f64,
        color: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
}

/// Frame update sent to the platform live overlay thread/process.
#[derive(Debug, Clone)]
struct OverlayFrame {
    origin: (i32, i32),
    screen: (u32, u32),
    items: Vec<AnnotationItem>,
    expires_at: Option<Instant>,
}

#[derive(Debug, Clone)]
enum OverlayMsg {
    Render(OverlayFrame),
    Clear,
    Quit,
}

/// Coalesces an annotate burst: given the first queued message, drains
/// everything already queued and keeps only the latest Render/Clear, so
/// intermediate frames never pay a full-canvas render (4K especially).
/// Quit always wins. Messages arriving after the drain render normally.
fn drain_latest_overlay(
    rx: &std::sync::mpsc::Receiver<OverlayMsg>,
    first: OverlayMsg,
) -> OverlayMsg {
    let mut latest = first;
    while let Ok(msg) = rx.try_recv() {
        if matches!(msg, OverlayMsg::Quit) {
            return OverlayMsg::Quit;
        }
        latest = msg;
    }
    latest
}

trait LiveOverlayBackend: Send + Sync {
    fn backend_name(&self) -> &'static str;
    fn is_alive(&self) -> bool;
    fn send(&self, msg: OverlayMsg) -> Result<(), String>;
    fn shutdown(&self);
}

#[derive(Default)]
pub(crate) struct AnnotateState {
    items: Mutex<Vec<AnnotationItem>>,
    expires_at: Mutex<Option<Instant>>,
    overlay: Mutex<Option<Arc<dyn LiveOverlayBackend>>>,
}

impl Drop for AnnotateState {
    fn drop(&mut self) {
        if let Ok(mut g) = self.overlay.lock() {
            if let Some(ov) = g.take() {
                ov.shutdown();
            }
        }
    }
}

impl AnnotateState {
    pub(crate) fn active_items(&self) -> Vec<AnnotationItem> {
        if let Ok(mut exp) = self.expires_at.lock() {
            if exp.is_some_and(|t| Instant::now() >= t) {
                *exp = None;
                if let Ok(mut items) = self.items.lock() {
                    items.clear();
                }
            }
        }
        self.items.lock().map(|g| g.clone()).unwrap_or_default()
    }

    pub(crate) fn has_live_overlay(&self) -> bool {
        self.overlay
            .lock()
            .ok()
            .and_then(|g| g.as_ref().map(|ov| ov.is_alive()))
            .unwrap_or(false)
    }

    pub(crate) fn overlay_backend(&self) -> Option<&'static str> {
        self.overlay.lock().ok().and_then(|g| {
            g.as_ref()
                .filter(|ov| ov.is_alive())
                .map(|ov| ov.backend_name())
        })
    }
}

/// Parses a `#RRGGBB`, `#RGB`, or named color into `(r, g, b)`.
pub fn parse_hex_color(raw: &str) -> (u8, u8, u8) {
    let s = raw.trim().to_ascii_lowercase();
    match s.as_str() {
        "red" => return (255, 59, 48),
        "green" => return (22, 163, 74),
        "blue" => return (37, 99, 235),
        "yellow" | "highlight" | "highlighter" => return (250, 204, 21),
        "lime" => return (132, 204, 22),
        "amber" | "orange" => return (245, 158, 11),
        "pink" | "magenta" => return (236, 72, 153),
        "purple" | "violet" | "indigo" => return (147, 51, 234),
        "cyan" | "teal" => return (6, 182, 212),
        "white" => return (255, 255, 255),
        "gray" | "grey" => return (107, 114, 128),
        "black" => return (17, 24, 39),
        _ => {}
    }
    let hex = s.strip_prefix('#').unwrap_or(&s);
    if hex.len() == 6 {
        if let (Ok(r), Ok(g), Ok(b)) = (
            u8::from_str_radix(&hex[0..2], 16),
            u8::from_str_radix(&hex[2..4], 16),
            u8::from_str_radix(&hex[4..6], 16),
        ) {
            return (r, g, b);
        }
    } else if hex.len() == 3 {
        let expand = |c: &str| u8::from_str_radix(c, 16).ok().map(|v| v * 17);
        if let (Some(r), Some(g), Some(b)) =
            (expand(&hex[0..1]), expand(&hex[1..2]), expand(&hex[2..3]))
        {
            return (r, g, b);
        }
    }
    (255, 59, 48)
}

fn canonical_hex(raw: Option<&str>, default: &str) -> String {
    let (r, g, b) = parse_hex_color(raw.unwrap_or(default));
    format!("#{r:02x}{g:02x}{b:02x}")
}

fn parse_num_pair(val: Option<&Value>) -> Option<(f64, f64)> {
    let arr = val?.as_array()?;
    if arr.len() < 2 {
        return None;
    }
    Some((
        parse_f64_forgiving(arr.first())?,
        parse_f64_forgiving(arr.get(1))?,
    ))
}

fn parse_point_list(
    val: Option<&Value>,
    space: &str,
    mapping: Option<ScreenshotMapping>,
) -> Option<Vec<[f64; 2]>> {
    let arr = val?.as_array()?;
    if arr.is_empty() {
        return None;
    }
    let mut pts = Vec::with_capacity(arr.len().min(MAX_PATH_POINTS));
    // Support either `[[x1, y1], [x2, y2], ...]` or `[{x, y}, ...]` or flat `[x1, y1, x2, y2, ...]`.
    if arr.first().is_some_and(|v| v.is_number() || v.is_string()) {
        for chunk in arr.chunks_exact(2).take(MAX_PATH_POINTS) {
            let x = parse_f64_forgiving(Some(&chunk[0]))?;
            let y = parse_f64_forgiving(Some(&chunk[1]))?;
            let (sx, sy) = map_point(x, y, space, mapping);
            pts.push([sx, sy]);
        }
    } else {
        for item in arr.iter().take(MAX_PATH_POINTS) {
            let (x, y) = if let Some(pair) = item.as_array() {
                if pair.len() < 2 {
                    return None;
                }
                (
                    parse_f64_forgiving(pair.first())?,
                    parse_f64_forgiving(pair.get(1))?,
                )
            } else {
                let obj = item.as_object()?;
                (
                    parse_f64_forgiving(obj.get("x"))?,
                    parse_f64_forgiving(obj.get("y"))?,
                )
            };
            let (sx, sy) = map_point(x, y, space, mapping);
            pts.push([sx, sy]);
        }
    }
    (!pts.is_empty()).then_some(pts)
}

fn parse_rect4(val: Option<&Value>) -> Option<[f64; 4]> {
    let v = val?;
    if let Some(arr) = v.as_array() {
        if arr.len() >= 4 {
            let x = parse_f64_forgiving(arr.first())?;
            let y = parse_f64_forgiving(arr.get(1))?;
            let w = parse_f64_forgiving(arr.get(2))?;
            let h = parse_f64_forgiving(arr.get(3))?;
            if w > 0.0 && h > 0.0 {
                return Some([x, y, w, h]);
            }
        }
    } else if let Some(obj) = v.as_object() {
        let x = parse_f64_forgiving(obj.get("x"))?;
        let y = parse_f64_forgiving(obj.get("y"))?;
        let w = parse_f64_forgiving(obj.get("width").or_else(|| obj.get("w")))?;
        let h = parse_f64_forgiving(obj.get("height").or_else(|| obj.get("h")))?;
        if w > 0.0 && h > 0.0 {
            return Some([x, y, w, h]);
        }
    }
    None
}

fn map_point(x: f64, y: f64, space: &str, mapping: Option<ScreenshotMapping>) -> (f64, f64) {
    if space == "screen" {
        return (x, y);
    }
    if let Some(m) = mapping {
        return (
            m.origin_x as f64 + x * m.scale_x,
            m.origin_y as f64 + y * m.scale_y,
        );
    }
    (x, y)
}

fn map_rect([x, y, w, h]: [f64; 4], space: &str, mapping: Option<ScreenshotMapping>) -> [f64; 4] {
    if space == "screen" {
        return [x, y, w, h];
    }
    if let Some(m) = mapping {
        return [
            m.origin_x as f64 + x * m.scale_x,
            m.origin_y as f64 + y * m.scale_y,
            w * m.scale_x,
            h * m.scale_y,
        ];
    }
    [x, y, w, h]
}

fn map_radius(r: f64, space: &str, mapping: Option<ScreenshotMapping>) -> f64 {
    if space == "screen" {
        return r;
    }
    if let Some(m) = mapping {
        return r * ((m.scale_x + m.scale_y) * 0.5);
    }
    r
}

fn normalize_position(raw: Option<String>) -> String {
    match raw
        .unwrap_or_else(|| "bottom".to_string())
        .trim()
        .to_ascii_lowercase()
        .replace('-', "_")
        .as_str()
    {
        "top" => "top".to_string(),
        "top_left" | "topleft" => "top_left".to_string(),
        "top_right" | "topright" => "top_right".to_string(),
        "bottom_left" | "bottomleft" => "bottom_left".to_string(),
        "bottom_right" | "bottomright" => "bottom_right".to_string(),
        _ => "bottom".to_string(),
    }
}

/// Parses an annotation payload (`items` + optional top-level `caption`/`statement`) into
/// screen-space [`AnnotationItem`] entries.
pub fn parse_annotation_items<F>(
    args: &Value,
    mapping: Option<ScreenshotMapping>,
    resolve_ref_bounds: F,
) -> Result<Vec<AnnotationItem>, MusedError>
where
    F: Fn(&str) -> Option<[f64; 4]>,
{
    let space = parse_str_arg(args.get("coordinate_space"))
        .unwrap_or_else(|| "screenshot".to_string())
        .to_ascii_lowercase();
    let mut out = Vec::new();

    if let Some(caption) = parse_str_arg(args.get("caption").or_else(|| args.get("statement"))) {
        let color = canonical_hex(
            parse_str_arg(args.get("caption_color"))
                .or_else(|| parse_str_arg(args.get("color")))
                .as_deref(),
            "#16a34a",
        );
        let position = normalize_position(parse_str_arg(
            args.get("caption_position")
                .or_else(|| args.get("position")),
        ));
        out.push(AnnotationItem::Caption {
            text: caption,
            color,
            position,
        });
    }

    let items_val = args.get("items").or_else(|| args.get("annotations"));
    if let Some(Value::Array(arr)) = items_val {
        for (idx, raw) in arr.iter().enumerate() {
            if out.len() >= MAX_ANNOTATIONS {
                break;
            }
            let Some(obj) = raw.as_object() else {
                return Err(MusedError::Validation(format!(
                    "Annotation item #{idx} must be a JSON object."
                )));
            };
            let item_space = parse_str_arg(obj.get("coordinate_space"))
                .unwrap_or_else(|| space.clone())
                .to_ascii_lowercase();
            let kind = parse_str_arg(obj.get("type").or_else(|| obj.get("kind")))
                .unwrap_or_else(|| {
                    if obj.contains_key("rect") || obj.contains_key("ref") {
                        "box".to_string()
                    } else if obj.contains_key("from") || obj.contains_key("to") {
                        "arrow".to_string()
                    } else if obj.contains_key("points") {
                        "draw".to_string()
                    } else if obj.contains_key("radius") {
                        "circle".to_string()
                    } else if obj.contains_key("text") && !obj.contains_key("x") {
                        "caption".to_string()
                    } else {
                        "text".to_string()
                    }
                })
                .to_ascii_lowercase();
            let label = parse_str_arg(obj.get("label"));
            let badge = parse_str_arg(obj.get("badge")).or_else(|| {
                obj.get("badge")
                    .and_then(|v| v.as_i64())
                    .map(|n| n.to_string())
            });
            let stroke_width = parse_f64_forgiving(obj.get("stroke_width"))
                .unwrap_or(4.0)
                .clamp(1.0, 32.0);

            let resolve_rect_or_ref = |idx: usize,
                                       kind_name: &str|
             -> Result<[f64; 4], MusedError> {
                if let Some(ref_id) = parse_str_arg(obj.get("ref")) {
                    resolve_ref_bounds(&ref_id).ok_or_else(|| {
                        MusedError::Validation(format!(
                            "Annotation item #{idx}: element ref `{ref_id}` not found in latest observe snapshot."
                        ))
                    })
                } else if let Some(r) =
                    parse_rect4(obj.get("rect")).or_else(|| parse_rect4(Some(raw)))
                {
                    Ok(map_rect(r, &item_space, mapping))
                } else {
                    Err(MusedError::Validation(format!(
                        "Annotation item #{idx} ({kind_name}) needs `rect: [x, y, w, h]` (or `x, y, width, height`, or `ref`)."
                    )))
                }
            };

            let resolve_point_or_ref = |idx: usize,
                                        kind_name: &str|
             -> Result<(f64, f64), MusedError> {
                if let Some(ref_id) = parse_str_arg(obj.get("ref")) {
                    let [rx, ry, rw, rh] = resolve_ref_bounds(&ref_id).ok_or_else(|| {
                        MusedError::Validation(format!(
                            "Annotation item #{idx}: element ref `{ref_id}` not found in latest observe snapshot."
                        ))
                    })?;
                    return Ok((rx + rw * 0.5, ry + rh * 0.5));
                }
                let (px, py) = match (
                    parse_f64_forgiving(obj.get("x")),
                    parse_f64_forgiving(obj.get("y")),
                ) {
                    (Some(x), Some(y)) => (x, y),
                    _ => parse_num_pair(obj.get("at").or_else(|| obj.get("center")))
                        .ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx} ({kind_name}) needs `x`/`y` (or `at: [x, y]` or `ref`)."
                            ))
                        })?,
                };
                Ok(map_point(px, py, &item_space, mapping))
            };

            match kind.as_str() {
                "box" | "rect" | "rectangle" => {
                    let rect = resolve_rect_or_ref(idx, "box")?;
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#ff3b30");
                    let fill_alpha = parse_f64_forgiving(obj.get("fill_alpha"))
                        .unwrap_or(0.14)
                        .clamp(0.0, 0.85);
                    out.push(AnnotationItem::Box {
                        rect,
                        label,
                        badge,
                        color,
                        stroke_width,
                        fill_alpha,
                    });
                }
                "highlight" | "marker" => {
                    if let Some(pts) = parse_point_list(obj.get("points"), &item_space, mapping) {
                        let color =
                            canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#facc15");
                        let alpha =
                            parse_f64_forgiving(obj.get("alpha").or_else(|| obj.get("fill_alpha")))
                                .unwrap_or(0.38)
                                .clamp(0.08, 0.85);
                        out.push(AnnotationItem::Draw {
                            points: pts,
                            label,
                            color,
                            stroke_width: stroke_width.max(16.0),
                            alpha,
                            closed: false,
                        });
                    } else {
                        let rect = resolve_rect_or_ref(idx, "highlight")?;
                        let color =
                            canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#facc15");
                        let alpha =
                            parse_f64_forgiving(obj.get("alpha").or_else(|| obj.get("fill_alpha")))
                                .unwrap_or(0.34)
                                .clamp(0.08, 0.85);
                        out.push(AnnotationItem::Highlight {
                            rect,
                            label,
                            color,
                            alpha,
                        });
                    }
                }
                "circle" | "ring" | "dot" => {
                    let (x, y, radius) = if let Some(ref_id) = parse_str_arg(obj.get("ref")) {
                        let [rx, ry, rw, rh] = resolve_ref_bounds(&ref_id).ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx}: element ref `{ref_id}` not found in latest observe snapshot."
                            ))
                        })?;
                        let r = parse_f64_forgiving(obj.get("radius"))
                            .map(|rv| map_radius(rv, &item_space, mapping))
                            .unwrap_or_else(|| (rw.max(rh) * 0.55).clamp(16.0, 200.0));
                        (rx + rw * 0.5, ry + rh * 0.5, r)
                    } else {
                        let (sx, sy) = resolve_point_or_ref(idx, "circle")?;
                        let r = map_radius(
                            parse_f64_forgiving(obj.get("radius"))
                                .unwrap_or(28.0)
                                .clamp(6.0, 450.0),
                            &item_space,
                            mapping,
                        );
                        (sx, sy, r)
                    };
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#ff3b30");
                    let fill_alpha = parse_f64_forgiving(obj.get("fill_alpha"))
                        .unwrap_or(0.14)
                        .clamp(0.0, 0.85);
                    out.push(AnnotationItem::Circle {
                        x,
                        y,
                        radius,
                        label,
                        badge,
                        color,
                        stroke_width,
                        fill_alpha,
                    });
                }
                "ellipse" | "oval" => {
                    let rect = if let (Some(cx), Some(cy), Some(rx), Some(ry)) = (
                        parse_f64_forgiving(obj.get("cx").or_else(|| obj.get("x"))),
                        parse_f64_forgiving(obj.get("cy").or_else(|| obj.get("y"))),
                        parse_f64_forgiving(obj.get("rx").or_else(|| obj.get("radius_x"))),
                        parse_f64_forgiving(obj.get("ry").or_else(|| obj.get("radius_y"))),
                    ) {
                        map_rect([cx - rx, cy - ry, rx * 2.0, ry * 2.0], &item_space, mapping)
                    } else {
                        resolve_rect_or_ref(idx, "ellipse")?
                    };
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#3b82f6");
                    let fill_alpha = parse_f64_forgiving(obj.get("fill_alpha"))
                        .unwrap_or(0.14)
                        .clamp(0.0, 0.85);
                    out.push(AnnotationItem::Ellipse {
                        rect,
                        label,
                        badge,
                        color,
                        stroke_width,
                        fill_alpha,
                    });
                }
                "polygon" | "triangle" | "diamond" | "shape" => {
                    let points = parse_point_list(obj.get("points"), &item_space, mapping)
                        .filter(|p| p.len() >= 3)
                        .ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx} ({kind}) needs `points` with at least 3 [x, y] vertices."
                            ))
                        })?;
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#9333ea");
                    let fill_alpha = parse_f64_forgiving(obj.get("fill_alpha"))
                        .unwrap_or(0.18)
                        .clamp(0.0, 0.85);
                    out.push(AnnotationItem::Polygon {
                        points,
                        label,
                        color,
                        stroke_width,
                        fill_alpha,
                    });
                }
                "line" => {
                    let (x1, y1, x2, y2) = if let Some(pts) =
                        parse_point_list(obj.get("points"), &item_space, mapping)
                    {
                        if pts.len() < 2 {
                            return Err(MusedError::Validation(format!(
                                "Annotation item #{idx} (line) needs 2 points."
                            )));
                        }
                        (pts[0][0], pts[0][1], pts[1][0], pts[1][1])
                    } else {
                        let (fx, fy) = parse_num_pair(obj.get("from")).ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx} (line) needs `from`/`to` or `points`."
                            ))
                        })?;
                        let (tx, ty) = parse_num_pair(obj.get("to")).ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx} (line) needs `to`."
                            ))
                        })?;
                        let (sx1, sy1) = map_point(fx, fy, &item_space, mapping);
                        let (sx2, sy2) = map_point(tx, ty, &item_space, mapping);
                        (sx1, sy1, sx2, sy2)
                    };
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#38bdf8");
                    let dashed = parse_bool_forgiving(obj.get("dashed"), false);
                    out.push(AnnotationItem::Line {
                        x1,
                        y1,
                        x2,
                        y2,
                        label,
                        color,
                        stroke_width,
                        dashed,
                    });
                }
                "arrow" | "pointer" => {
                    let (x1, y1, x2, y2) = if let Some(pts) =
                        parse_point_list(obj.get("points"), &item_space, mapping)
                    {
                        if pts.len() < 2 {
                            return Err(MusedError::Validation(format!(
                                "Annotation item #{idx} (arrow) `points` needs at least 2 points."
                            )));
                        }
                        let last = pts[pts.len() - 1];
                        (pts[0][0], pts[0][1], last[0], last[1])
                    } else {
                        let (sx2, sy2) = if let Some(ref_id) =
                            parse_str_arg(obj.get("to_ref").or_else(|| obj.get("ref")))
                        {
                            let [rx, ry, rw, rh] = resolve_ref_bounds(&ref_id).ok_or_else(|| {
                                MusedError::Validation(format!(
                                    "Annotation item #{idx}: element ref `{ref_id}` not found in latest observe snapshot."
                                ))
                            })?;
                            (rx + rw * 0.5, ry + rh * 0.5)
                        } else {
                            let (tx, ty) = parse_num_pair(obj.get("to")).ok_or_else(|| {
                                MusedError::Validation(format!(
                                    "Annotation item #{idx} (arrow) needs `from`/`to` or `points`."
                                ))
                            })?;
                            map_point(tx, ty, &item_space, mapping)
                        };
                        let (sx1, sy1) = if let Some((fx, fy)) = parse_num_pair(obj.get("from")) {
                            map_point(fx, fy, &item_space, mapping)
                        } else {
                            ((sx2 - 110.0).max(16.0), (sy2 - 70.0).max(16.0))
                        };
                        (sx1, sy1, sx2, sy2)
                    };
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#f59e0b");
                    out.push(AnnotationItem::Arrow {
                        x1,
                        y1,
                        x2,
                        y2,
                        label,
                        color,
                        stroke_width: stroke_width.max(4.0),
                    });
                }
                "draw" | "path" | "freehand" | "polyline" | "pen" | "brush" | "sketch" => {
                    let points = parse_point_list(obj.get("points"), &item_space, mapping)
                        .filter(|p| p.len() >= 2)
                        .ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx} ({kind}) needs `points` with at least 2 [x, y] points."
                            ))
                        })?;
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#ff3b30");
                    let alpha = parse_f64_forgiving(obj.get("alpha"))
                        .unwrap_or(1.0)
                        .clamp(0.08, 1.0);
                    let closed = parse_bool_forgiving(obj.get("closed"), false);
                    out.push(AnnotationItem::Draw {
                        points,
                        label,
                        color,
                        stroke_width,
                        alpha,
                        closed,
                    });
                }
                "text" | "callout" | "note" | "label" => {
                    let text = parse_str_arg(obj.get("text").or_else(|| obj.get("label")))
                        .ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx} ({kind}) requires non-empty `text`."
                            ))
                        })?;
                    let (sx, sy) = resolve_point_or_ref(idx, &kind)?;
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#ffffff");
                    let bg = canonical_hex(parse_str_arg(obj.get("bg")).as_deref(), "#111827");
                    let font_size = parse_f64_forgiving(obj.get("font_size"))
                        .unwrap_or(22.0)
                        .clamp(12.0, 56.0);
                    out.push(AnnotationItem::Text {
                        x: sx,
                        y: sy,
                        text,
                        color,
                        bg,
                        font_size,
                    });
                }
                "caption" | "statement" | "banner" => {
                    let text = parse_str_arg(obj.get("text").or_else(|| obj.get("label")))
                        .ok_or_else(|| {
                            MusedError::Validation(format!(
                                "Annotation item #{idx} ({kind}) requires non-empty `text`."
                            ))
                        })?;
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#16a34a");
                    let position = normalize_position(parse_str_arg(obj.get("position")));
                    let duplicate = out.iter().any(|existing| {
                        matches!(
                            existing,
                            AnnotationItem::Caption {
                                text: existing_text,
                                position: existing_pos,
                                ..
                            } if existing_text.trim().eq_ignore_ascii_case(text.trim())
                                && existing_pos == &position
                        )
                    });
                    if !duplicate {
                        out.push(AnnotationItem::Caption {
                            text,
                            color,
                            position,
                        });
                    }
                }
                "spotlight" | "focus" => {
                    let rect = resolve_rect_or_ref(idx, "spotlight")?;
                    let dim_alpha = parse_f64_forgiving(obj.get("dim_alpha"))
                        .unwrap_or(0.45)
                        .clamp(0.05, 0.85);
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#38bdf8");
                    out.push(AnnotationItem::Spotlight {
                        rect,
                        dim_alpha,
                        label,
                        color,
                    });
                }
                "checkmark" | "check" | "pass" => {
                    let (sx, sy) = resolve_point_or_ref(idx, "checkmark")?;
                    let size = map_radius(
                        parse_f64_forgiving(obj.get("size"))
                            .unwrap_or(22.0)
                            .clamp(10.0, 120.0),
                        &item_space,
                        mapping,
                    );
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#16a34a");
                    out.push(AnnotationItem::Checkmark {
                        x: sx,
                        y: sy,
                        size,
                        label,
                        color,
                    });
                }
                "cross" | "fail" | "x" => {
                    let (sx, sy) = resolve_point_or_ref(idx, "cross")?;
                    let size = map_radius(
                        parse_f64_forgiving(obj.get("size"))
                            .unwrap_or(22.0)
                            .clamp(10.0, 120.0),
                        &item_space,
                        mapping,
                    );
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#ef4444");
                    out.push(AnnotationItem::Cross {
                        x: sx,
                        y: sy,
                        size,
                        label,
                        color,
                    });
                }
                "badge" | "step" => {
                    let (sx, sy) = resolve_point_or_ref(idx, "badge")?;
                    let text = parse_str_arg(obj.get("text"))
                        .or_else(|| badge.clone())
                        .unwrap_or_else(|| (idx + 1).to_string());
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#2563eb");
                    out.push(AnnotationItem::Badge {
                        x: sx,
                        y: sy,
                        text,
                        label,
                        color,
                    });
                }
                "click_pulse" | "pulse" | "target" => {
                    let (sx, sy) = resolve_point_or_ref(idx, "click_pulse")?;
                    let color =
                        canonical_hex(parse_str_arg(obj.get("color")).as_deref(), "#22c55e");
                    out.push(AnnotationItem::ClickPulse {
                        x: sx,
                        y: sy,
                        color,
                        label,
                    });
                }
                other => {
                    return Err(MusedError::Validation(format!(
                        "Annotation item #{idx} has unsupported type `{other}`; allowed: box, highlight, circle, ellipse, polygon, line, arrow, draw, text, caption/statement, spotlight, checkmark, cross, badge, click_pulse."
                    )));
                }
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Built-in pure-Rust 5x7 crisp bitmap font (printable ASCII 0x20..=0x7E)
// ---------------------------------------------------------------------------

fn glyph_5x7(ch: char) -> [u8; 7] {
    // Normalize common accented/typographic chars into crisp ASCII glyphs.
    let c = match ch {
        '—' | '–' | '−' => '-',
        '→' => '>',
        '←' => '<',
        '•' | '·' => '*',
        '‘' | '’' => '\'',
        '“' | '”' => '"',
        '✓' | '✔' => 'v',
        '✗' | '✘' => 'X',
        other if other.is_ascii() => other,
        _ => '?',
    };
    match c {
        ' ' => [0, 0, 0, 0, 0, 0, 0],
        '!' => [0x04, 0x04, 0x04, 0x04, 0x04, 0x00, 0x04],
        '"' => [0x0a, 0x0a, 0x00, 0x00, 0x00, 0x00, 0x00],
        '#' => [0x0a, 0x1f, 0x0a, 0x0a, 0x1f, 0x0a, 0x00],
        '$' => [0x04, 0x0f, 0x14, 0x0e, 0x05, 0x1e, 0x04],
        '%' => [0x18, 0x19, 0x02, 0x04, 0x08, 0x13, 0x03],
        '&' => [0x0c, 0x12, 0x14, 0x08, 0x15, 0x12, 0x0d],
        '\'' => [0x04, 0x04, 0x08, 0x00, 0x00, 0x00, 0x00],
        '(' => [0x02, 0x04, 0x08, 0x08, 0x08, 0x04, 0x02],
        ')' => [0x08, 0x04, 0x02, 0x02, 0x02, 0x04, 0x08],
        '*' => [0x00, 0x04, 0x15, 0x0e, 0x15, 0x04, 0x00],
        '+' => [0x00, 0x04, 0x04, 0x1f, 0x04, 0x04, 0x00],
        ',' => [0x00, 0x00, 0x00, 0x00, 0x04, 0x04, 0x08],
        '-' => [0x00, 0x00, 0x00, 0x1f, 0x00, 0x00, 0x00],
        '.' => [0x00, 0x00, 0x00, 0x00, 0x00, 0x0c, 0x0c],
        '/' => [0x01, 0x02, 0x02, 0x04, 0x08, 0x08, 0x10],
        '0' => [0x0e, 0x11, 0x13, 0x15, 0x19, 0x11, 0x0e],
        '1' => [0x04, 0x0c, 0x04, 0x04, 0x04, 0x04, 0x0e],
        '2' => [0x0e, 0x11, 0x01, 0x06, 0x08, 0x10, 0x1f],
        '3' => [0x1f, 0x02, 0x04, 0x06, 0x01, 0x11, 0x0e],
        '4' => [0x02, 0x06, 0x0a, 0x12, 0x1f, 0x02, 0x02],
        '5' => [0x1f, 0x10, 0x1e, 0x01, 0x01, 0x11, 0x0e],
        '6' => [0x06, 0x08, 0x10, 0x1e, 0x11, 0x11, 0x0e],
        '7' => [0x1f, 0x01, 0x02, 0x04, 0x08, 0x08, 0x08],
        '8' => [0x0e, 0x11, 0x11, 0x0e, 0x11, 0x11, 0x0e],
        '9' => [0x0e, 0x11, 0x11, 0x0f, 0x01, 0x02, 0x0c],
        ':' => [0x00, 0x0c, 0x0c, 0x00, 0x0c, 0x0c, 0x00],
        ';' => [0x00, 0x0c, 0x0c, 0x00, 0x04, 0x04, 0x08],
        '<' => [0x02, 0x04, 0x08, 0x10, 0x08, 0x04, 0x02],
        '=' => [0x00, 0x00, 0x1f, 0x00, 0x1f, 0x00, 0x00],
        '>' => [0x08, 0x04, 0x02, 0x01, 0x02, 0x04, 0x08],
        '?' => [0x0e, 0x11, 0x01, 0x02, 0x04, 0x00, 0x04],
        '@' => [0x0e, 0x11, 0x17, 0x15, 0x17, 0x10, 0x0e],
        'A' => [0x0e, 0x11, 0x11, 0x1f, 0x11, 0x11, 0x11],
        'B' => [0x1e, 0x11, 0x11, 0x1e, 0x11, 0x11, 0x1e],
        'C' => [0x0e, 0x11, 0x10, 0x10, 0x10, 0x11, 0x0e],
        'D' => [0x1c, 0x12, 0x11, 0x11, 0x11, 0x12, 0x1c],
        'E' => [0x1f, 0x10, 0x10, 0x1e, 0x10, 0x10, 0x1f],
        'F' => [0x1f, 0x10, 0x10, 0x1e, 0x10, 0x10, 0x10],
        'G' => [0x0e, 0x11, 0x10, 0x17, 0x11, 0x11, 0x0f],
        'H' => [0x11, 0x11, 0x11, 0x1f, 0x11, 0x11, 0x11],
        'I' => [0x0e, 0x04, 0x04, 0x04, 0x04, 0x04, 0x0e],
        'J' => [0x07, 0x02, 0x02, 0x02, 0x02, 0x12, 0x0c],
        'K' => [0x11, 0x12, 0x14, 0x18, 0x14, 0x12, 0x11],
        'L' => [0x10, 0x10, 0x10, 0x10, 0x10, 0x10, 0x1f],
        'M' => [0x11, 0x1b, 0x15, 0x15, 0x11, 0x11, 0x11],
        'N' => [0x11, 0x19, 0x15, 0x13, 0x11, 0x11, 0x11],
        'O' => [0x0e, 0x11, 0x11, 0x11, 0x11, 0x11, 0x0e],
        'P' => [0x1e, 0x11, 0x11, 0x1e, 0x10, 0x10, 0x10],
        'Q' => [0x0e, 0x11, 0x11, 0x11, 0x15, 0x12, 0x0d],
        'R' => [0x1e, 0x11, 0x11, 0x1e, 0x14, 0x12, 0x11],
        'S' => [0x0f, 0x10, 0x10, 0x0e, 0x01, 0x01, 0x1e],
        'T' => [0x1f, 0x04, 0x04, 0x04, 0x04, 0x04, 0x04],
        'U' => [0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x0e],
        'V' => [0x11, 0x11, 0x11, 0x11, 0x11, 0x0a, 0x04],
        'W' => [0x11, 0x11, 0x11, 0x15, 0x15, 0x1b, 0x11],
        'X' => [0x11, 0x11, 0x0a, 0x04, 0x0a, 0x11, 0x11],
        'Y' => [0x11, 0x11, 0x0a, 0x04, 0x04, 0x04, 0x04],
        'Z' => [0x1f, 0x01, 0x02, 0x04, 0x08, 0x10, 0x1f],
        '[' => [0x0e, 0x08, 0x08, 0x08, 0x08, 0x08, 0x0e],
        '\\' => [0x10, 0x08, 0x08, 0x04, 0x02, 0x02, 0x01],
        ']' => [0x0e, 0x02, 0x02, 0x02, 0x02, 0x02, 0x0e],
        '^' => [0x04, 0x0a, 0x11, 0x00, 0x00, 0x00, 0x00],
        '_' => [0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x1f],
        '`' => [0x08, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00],
        'a' => [0x00, 0x00, 0x0e, 0x01, 0x0f, 0x11, 0x0f],
        'b' => [0x10, 0x10, 0x1e, 0x11, 0x11, 0x11, 0x1e],
        'c' => [0x00, 0x00, 0x0e, 0x10, 0x10, 0x11, 0x0e],
        'd' => [0x01, 0x01, 0x0f, 0x11, 0x11, 0x11, 0x0f],
        'e' => [0x00, 0x00, 0x0e, 0x11, 0x1f, 0x10, 0x0e],
        'f' => [0x06, 0x08, 0x1e, 0x08, 0x08, 0x08, 0x08],
        'g' => [0x00, 0x00, 0x0f, 0x11, 0x0f, 0x01, 0x0e],
        'h' => [0x10, 0x10, 0x1e, 0x11, 0x11, 0x11, 0x11],
        'i' => [0x04, 0x00, 0x0c, 0x04, 0x04, 0x04, 0x0e],
        'j' => [0x02, 0x00, 0x06, 0x02, 0x02, 0x12, 0x0c],
        'k' => [0x10, 0x10, 0x12, 0x14, 0x18, 0x14, 0x12],
        'l' => [0x0c, 0x04, 0x04, 0x04, 0x04, 0x04, 0x0e],
        'm' => [0x00, 0x00, 0x1a, 0x15, 0x15, 0x11, 0x11],
        'n' => [0x00, 0x00, 0x1e, 0x11, 0x11, 0x11, 0x11],
        'o' => [0x00, 0x00, 0x0e, 0x11, 0x11, 0x11, 0x0e],
        'p' => [0x00, 0x00, 0x1e, 0x11, 0x1e, 0x10, 0x10],
        'q' => [0x00, 0x00, 0x0f, 0x11, 0x0f, 0x01, 0x01],
        'r' => [0x00, 0x00, 0x16, 0x19, 0x10, 0x10, 0x10],
        's' => [0x00, 0x00, 0x0f, 0x10, 0x0e, 0x01, 0x1e],
        't' => [0x08, 0x08, 0x1e, 0x08, 0x08, 0x09, 0x06],
        'u' => [0x00, 0x00, 0x11, 0x11, 0x11, 0x13, 0x0d],
        'v' => [0x00, 0x00, 0x11, 0x11, 0x11, 0x0a, 0x04],
        'w' => [0x00, 0x00, 0x11, 0x11, 0x15, 0x15, 0x0a],
        'x' => [0x00, 0x00, 0x11, 0x0a, 0x04, 0x0a, 0x11],
        'y' => [0x00, 0x00, 0x11, 0x11, 0x0f, 0x01, 0x0e],
        'z' => [0x00, 0x00, 0x1f, 0x02, 0x04, 0x08, 0x1f],
        '{' => [0x02, 0x04, 0x04, 0x08, 0x04, 0x04, 0x02],
        '|' => [0x04, 0x04, 0x04, 0x04, 0x04, 0x04, 0x04],
        '}' => [0x08, 0x04, 0x04, 0x02, 0x04, 0x04, 0x08],
        '~' => [0x00, 0x00, 0x08, 0x15, 0x02, 0x00, 0x00],
        _ => [0x0e, 0x11, 0x01, 0x02, 0x04, 0x00, 0x04],
    }
}

fn measure_text_px(text: &str, scale: i32) -> (i32, i32) {
    let chars = text.chars().count() as i32;
    if chars == 0 {
        return (0, 7 * scale);
    }
    ((chars * 6 - 1) * scale, 7 * scale)
}

fn wrap_text_lines(text: &str, max_chars: usize) -> Vec<String> {
    let max_chars = max_chars.max(12);
    let mut lines = Vec::new();
    for para in text.lines() {
        let mut cur = String::new();
        for word in para.split_whitespace() {
            if cur.is_empty() {
                cur.push_str(word);
            } else if cur.chars().count() + 1 + word.chars().count() <= max_chars {
                cur.push(' ');
                cur.push_str(word);
            } else {
                lines.push(std::mem::take(&mut cur));
                cur.push_str(word);
            }
        }
        if !cur.is_empty() || lines.is_empty() {
            lines.push(cur);
        }
    }
    lines
}

// ---------------------------------------------------------------------------
// Pure-Rust RGBA vector + text renderer (powers ALL platforms & screenshots)
// ---------------------------------------------------------------------------

fn blend_pixel(img: &mut RgbaImage, x: i32, y: i32, src: Rgba<u8>) {
    if x < 0 || y < 0 || x >= img.width() as i32 || y >= img.height() as i32 || src[3] == 0 {
        return;
    }
    let dst = img.get_pixel_mut(x as u32, y as u32);
    if src[3] == 255 {
        *dst = src;
        return;
    }
    let sa = src[3] as f32 / 255.0;
    let da = dst[3] as f32 / 255.0;
    let out_a = sa + da * (1.0 - sa);
    if out_a <= 1e-6 {
        return;
    }
    let r = (src[0] as f32 * sa + dst[0] as f32 * da * (1.0 - sa)) / out_a;
    let g = (src[1] as f32 * sa + dst[1] as f32 * da * (1.0 - sa)) / out_a;
    let b = (src[2] as f32 * sa + dst[2] as f32 * da * (1.0 - sa)) / out_a;
    *dst = Rgba([
        r.round().clamp(0.0, 255.0) as u8,
        g.round().clamp(0.0, 255.0) as u8,
        b.round().clamp(0.0, 255.0) as u8,
        (out_a * 255.0).round().clamp(0.0, 255.0) as u8,
    ]);
}

fn fill_rect_alpha(img: &mut RgbaImage, x: i32, y: i32, w: i32, h: i32, color: Rgba<u8>) {
    let x0 = x.max(0);
    let y0 = y.max(0);
    let x1 = (x + w).min(img.width() as i32);
    let y1 = (y + h).min(img.height() as i32);
    for py in y0..y1 {
        for px in x0..x1 {
            blend_pixel(img, px, py, color);
        }
    }
}

fn fill_rounded_rect(
    img: &mut RgbaImage,
    x: i32,
    y: i32,
    w: i32,
    h: i32,
    radius: i32,
    color: Rgba<u8>,
) {
    if w <= 0 || h <= 0 {
        return;
    }
    let r = radius.clamp(0, (w / 2).min(h / 2));
    if r == 0 {
        fill_rect_alpha(img, x, y, w, h, color);
        return;
    }
    let x0 = x.max(0);
    let y0 = y.max(0);
    let x1 = (x + w).min(img.width() as i32);
    let y1 = (y + h).min(img.height() as i32);
    let r2 = (r * r) as f32;
    for py in y0..y1 {
        for px in x0..x1 {
            let lx = px - x;
            let ly = py - y;
            let inside = if lx < r && ly < r {
                let dx = (r - 1 - lx) as f32;
                let dy = (r - 1 - ly) as f32;
                dx * dx + dy * dy <= r2
            } else if lx >= w - r && ly < r {
                let dx = (lx - (w - r)) as f32;
                let dy = (r - 1 - ly) as f32;
                dx * dx + dy * dy <= r2
            } else if lx < r && ly >= h - r {
                let dx = (r - 1 - lx) as f32;
                let dy = (ly - (h - r)) as f32;
                dx * dx + dy * dy <= r2
            } else if lx >= w - r && ly >= h - r {
                let dx = (lx - (w - r)) as f32;
                let dy = (ly - (h - r)) as f32;
                dx * dx + dy * dy <= r2
            } else {
                true
            };
            if inside {
                blend_pixel(img, px, py, color);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn stroke_rounded_rect(
    img: &mut RgbaImage,
    x: i32,
    y: i32,
    w: i32,
    h: i32,
    radius: i32,
    thickness: i32,
    color: Rgba<u8>,
) {
    if w <= 0 || h <= 0 {
        return;
    }
    let t = thickness.max(1);
    let r = radius.clamp(0, (w / 2).min(h / 2));
    let x0 = x.max(0);
    let y0 = y.max(0);
    let x1 = (x + w).min(img.width() as i32);
    let y1 = (y + h).min(img.height() as i32);
    let outer_r = r as f32;
    let inner_r = (r - t).max(0) as f32;
    for py in y0..y1 {
        for px in x0..x1 {
            let lx = px - x;
            let ly = py - y;
            let on_edge = if lx < r && ly < r {
                let d = (((r - lx) as f32).powi(2) + ((r - ly) as f32).powi(2)).sqrt();
                d <= outer_r && d >= inner_r
            } else if lx >= w - r && ly < r {
                let d = (((lx - (w - 1 - r)) as f32).powi(2) + ((r - ly) as f32).powi(2)).sqrt();
                d <= outer_r && d >= inner_r
            } else if lx < r && ly >= h - r {
                let d = (((r - lx) as f32).powi(2) + ((ly - (h - 1 - r)) as f32).powi(2)).sqrt();
                d <= outer_r && d >= inner_r
            } else if lx >= w - r && ly >= h - r {
                let d = (((lx - (w - 1 - r)) as f32).powi(2) + ((ly - (h - 1 - r)) as f32).powi(2))
                    .sqrt();
                d <= outer_r && d >= inner_r
            } else {
                lx < t || lx >= w - t || ly < t || ly >= h - t
            };
            if on_edge {
                blend_pixel(img, px, py, color);
            }
        }
    }
}

fn draw_filled_circle(img: &mut RgbaImage, cx: i32, cy: i32, radius: i32, color: Rgba<u8>) {
    let r2 = (radius * radius) as f32;
    for dy in -radius..=radius {
        for dx in -radius..=radius {
            if (dx * dx + dy * dy) as f32 <= r2 {
                blend_pixel(img, cx + dx, cy + dy, color);
            }
        }
    }
}

fn draw_circle_ring(
    img: &mut RgbaImage,
    cx: i32,
    cy: i32,
    radius: i32,
    thickness: i32,
    color: Rgba<u8>,
) {
    let outer = (radius + thickness / 2).max(1);
    let inner = (outer - thickness.max(1)).max(0);
    let o2 = outer * outer;
    let i2 = inner * inner;
    for dy in -outer..=outer {
        for dx in -outer..=outer {
            let d2 = dx * dx + dy * dy;
            if d2 <= o2 && d2 >= i2 {
                blend_pixel(img, cx + dx, cy + dy, color);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn draw_ellipse(
    img: &mut RgbaImage,
    cx: f64,
    cy: f64,
    rx: f64,
    ry: f64,
    thickness: f64,
    fill: Option<Rgba<u8>>,
    stroke: Rgba<u8>,
) {
    if rx < 1.0 || ry < 1.0 {
        return;
    }
    let pad = thickness.ceil() as i32 + 2;
    let x0 = ((cx - rx) as i32 - pad).max(0);
    let y0 = ((cy - ry) as i32 - pad).max(0);
    let x1 = ((cx + rx) as i32 + pad).min(img.width() as i32 - 1);
    let y1 = ((cy + ry) as i32 + pad).min(img.height() as i32 - 1);
    let half_t = thickness * 0.5;
    let rx_in = (rx - half_t).max(0.5);
    let ry_in = (ry - half_t).max(0.5);
    let rx_out = rx + half_t;
    let ry_out = ry + half_t;
    for py in y0..=y1 {
        for px in x0..=x1 {
            let dx = px as f64 - cx;
            let dy = py as f64 - cy;
            let d_out = (dx * dx) / (rx_out * rx_out) + (dy * dy) / (ry_out * ry_out);
            let d_in = (dx * dx) / (rx_in * rx_in) + (dy * dy) / (ry_in * ry_in);
            if d_out <= 1.0 && d_in >= 1.0 {
                blend_pixel(img, px, py, stroke);
            } else if d_in < 1.0 {
                if let Some(f) = fill {
                    blend_pixel(img, px, py, f);
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn draw_thick_line(
    img: &mut RgbaImage,
    x1: f64,
    y1: f64,
    x2: f64,
    y2: f64,
    thickness: i32,
    dashed: bool,
    color: Rgba<u8>,
) {
    let dist = ((x2 - x1).powi(2) + (y2 - y1).powi(2)).sqrt().max(1.0);
    let steps = (dist * 1.5).ceil() as i32;
    let rad = (thickness / 2).max(1);
    let dash_len = (thickness.max(4) * 3) as f64;
    for i in 0..=steps {
        let t = i as f64 / steps as f64;
        if dashed && ((t * dist) / dash_len).floor() as i32 % 2 == 1 {
            continue;
        }
        let px = (x1 + (x2 - x1) * t).round() as i32;
        let py = (y1 + (y2 - y1) * t).round() as i32;
        draw_filled_circle(img, px, py, rad, color);
    }
}

fn fill_polygon(img: &mut RgbaImage, pts: &[(f64, f64)], color: Rgba<u8>) {
    if pts.len() < 3 || color[3] == 0 {
        return;
    }
    let min_y = pts
        .iter()
        .map(|p| p.1.floor() as i32)
        .min()
        .unwrap_or(0)
        .max(0);
    let max_y = pts
        .iter()
        .map(|p| p.1.ceil() as i32)
        .max()
        .unwrap_or(0)
        .min(img.height() as i32 - 1);
    let mut xs = Vec::new();
    for y in min_y..=max_y {
        xs.clear();
        let yf = y as f64 + 0.5;
        for i in 0..pts.len() {
            let (x1, y1) = pts[i];
            let (x2, y2) = pts[(i + 1) % pts.len()];
            if (y1 <= yf && y2 > yf) || (y2 <= yf && y1 > yf) {
                let x = x1 + (yf - y1) * (x2 - x1) / (y2 - y1);
                xs.push(x);
            }
        }
        xs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        for pair in xs.chunks_exact(2) {
            let x0 = (pair[0].floor() as i32).max(0);
            let x1 = (pair[1].ceil() as i32).min(img.width() as i32 - 1);
            for x in x0..=x1 {
                blend_pixel(img, x, y, color);
            }
        }
    }
}

fn draw_text_scaled(
    img: &mut RgbaImage,
    x: i32,
    y: i32,
    text: &str,
    scale: i32,
    color: Rgba<u8>,
    shadow: bool,
) {
    let scale = scale.max(1);
    let mut cx = x;
    for ch in text.chars() {
        let rows = glyph_5x7(ch);
        for (ry, &bits) in rows.iter().enumerate() {
            for rx in 0..5 {
                if (bits >> (4 - rx)) & 1 != 0 {
                    let px = cx + rx * scale;
                    let py = y + ry as i32 * scale;
                    if shadow {
                        fill_rect_alpha(img, px + 1, py + 1, scale, scale, Rgba([0, 0, 0, 150]));
                    }
                    fill_rect_alpha(img, px, py, scale, scale, color);
                }
            }
        }
        cx += 6 * scale;
    }
}

fn draw_label_pill(
    img: &mut RgbaImage,
    x: i32,
    y: i32,
    text: &str,
    badge: Option<&str>,
    color: (u8, u8, u8),
    scale: i32,
) {
    let full = match (badge.map(str::trim).filter(|b| !b.is_empty()), text.trim()) {
        (Some(b), t) if !t.is_empty() && !b.eq_ignore_ascii_case(t) => format!("{b}  {t}"),
        (Some(b), _) => b.to_string(),
        (None, t) if !t.is_empty() => t.to_string(),
        (None, _) => return,
    };
    let (tw, th) = measure_text_px(&full, scale);
    let pad_x = 10 * scale / 2 + 4;
    let pad_y = 6 * scale / 2 + 2;
    let pw = tw + pad_x * 2;
    let ph = th + pad_y * 2;
    let lx = x.clamp(6, (img.width() as i32 - pw - 6).max(6));
    let ly = (y - ph - 6).clamp(6, (img.height() as i32 - ph - 6).max(6));
    fill_rounded_rect(img, lx + 2, ly + 2, pw, ph, 7, Rgba([0, 0, 0, 145]));
    fill_rounded_rect(
        img,
        lx,
        ly,
        pw,
        ph,
        7,
        Rgba([color.0, color.1, color.2, 245]),
    );
    let luma = 0.299 * color.0 as f32 + 0.587 * color.1 as f32 + 0.114 * color.2 as f32;
    let (fg, use_shadow) = if luma > 180.0 {
        (Rgba([15, 23, 42, 255]), false)
    } else {
        (Rgba([255, 255, 255, 255]), true)
    };
    draw_text_scaled(img, lx + pad_x, ly + pad_y, &full, scale, fg, use_shadow);
}

/// Composites normalized screen-space [`AnnotationItem`]s onto an `RgbaImage` representing
/// `(origin_x, origin_y, screen_w, screen_h)`. Pure Rust, zero external fonts/dependencies.
pub fn composite_annotations_on_image(
    img: &mut RgbaImage,
    items: &[AnnotationItem],
    screen_origin: (i32, i32),
    screen_size: (u32, u32),
) {
    if items.is_empty() || screen_size.0 == 0 || screen_size.1 == 0 {
        return;
    }
    let sx = img.width() as f64 / screen_size.0 as f64;
    let sy = img.height() as f64 / screen_size.1 as f64;
    let avg_s = (sx + sy) * 0.5;
    let ox = screen_origin.0 as f64;
    let oy = screen_origin.1 as f64;
    let to_img = |x: f64, y: f64| -> (f64, f64) { ((x - ox) * sx, (y - oy) * sy) };
    let text_scale = if img.width() >= 1600 { 3 } else { 2 };

    for item in items {
        match item {
            AnnotationItem::Spotlight {
                rect,
                dim_alpha,
                label,
                color,
            } => {
                let (x, y) = to_img(rect[0], rect[1]);
                let rx0 = x.round() as i32;
                let ry0 = y.round() as i32;
                let rw = (rect[2] * sx).round().max(2.0) as i32;
                let rh = (rect[3] * sy).round().max(2.0) as i32;
                let dim = Rgba([0, 0, 0, (*dim_alpha * 255.0).round() as u8]);
                let iw = img.width() as i32;
                let ih = img.height() as i32;
                fill_rect_alpha(img, 0, 0, iw, ry0, dim);
                fill_rect_alpha(img, 0, ry0 + rh, iw, ih - (ry0 + rh), dim);
                fill_rect_alpha(img, 0, ry0, rx0, rh, dim);
                fill_rect_alpha(img, rx0 + rw, ry0, iw - (rx0 + rw), rh, dim);
                let c = parse_hex_color(color);
                stroke_rounded_rect(img, rx0, ry0, rw, rh, 10, 4, Rgba([c.0, c.1, c.2, 255]));
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(img, rx0, ry0, lab, None, c, text_scale);
                }
            }
            AnnotationItem::Highlight {
                rect,
                label,
                color,
                alpha,
            } => {
                let (x, y) = to_img(rect[0], rect[1]);
                let rx0 = x.round() as i32;
                let ry0 = y.round() as i32;
                let rw = (rect[2] * sx).round().max(4.0) as i32;
                let rh = (rect[3] * sy).round().max(4.0) as i32;
                let c = parse_hex_color(color);
                let a = (*alpha * 255.0).round().clamp(16.0, 220.0) as u8;
                fill_rounded_rect(img, rx0, ry0, rw, rh, 6, Rgba([c.0, c.1, c.2, a]));
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(img, rx0, ry0, lab, None, c, text_scale);
                }
            }
            AnnotationItem::Box {
                rect,
                label,
                badge,
                color,
                stroke_width,
                fill_alpha,
            } => {
                let (x, y) = to_img(rect[0], rect[1]);
                let rx0 = x.round() as i32;
                let ry0 = y.round() as i32;
                let rw = (rect[2] * sx).round().max(4.0) as i32;
                let rh = (rect[3] * sy).round().max(4.0) as i32;
                let c = parse_hex_color(color);
                let fa = (*fill_alpha * 255.0).round() as u8;
                if fa > 0 {
                    fill_rounded_rect(img, rx0, ry0, rw, rh, 8, Rgba([c.0, c.1, c.2, fa]));
                }
                let lw = (*stroke_width * avg_s).round().max(2.0) as i32;
                stroke_rounded_rect(
                    img,
                    rx0 + 1,
                    ry0 + 1,
                    rw,
                    rh,
                    8,
                    lw + 2,
                    Rgba([0, 0, 0, 110]),
                );
                stroke_rounded_rect(img, rx0, ry0, rw, rh, 8, lw, Rgba([c.0, c.1, c.2, 250]));
                if label.is_some() || badge.is_some() {
                    draw_label_pill(
                        img,
                        rx0,
                        ry0,
                        label.as_deref().unwrap_or(""),
                        badge.as_deref(),
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Circle {
                x,
                y,
                radius,
                label,
                badge,
                color,
                stroke_width,
                fill_alpha,
            } => {
                let (cx, cy) = to_img(*x, *y);
                let rad = (*radius * avg_s).round().max(5.0) as i32;
                let c = parse_hex_color(color);
                let fa = (*fill_alpha * 255.0).round() as u8;
                if fa > 0 {
                    draw_filled_circle(
                        img,
                        cx.round() as i32,
                        cy.round() as i32,
                        rad,
                        Rgba([c.0, c.1, c.2, fa]),
                    );
                }
                let lw = (*stroke_width * avg_s).round().max(2.0) as i32;
                draw_circle_ring(
                    img,
                    cx.round() as i32 + 1,
                    cy.round() as i32 + 1,
                    rad,
                    lw + 2,
                    Rgba([0, 0, 0, 110]),
                );
                draw_circle_ring(
                    img,
                    cx.round() as i32,
                    cy.round() as i32,
                    rad,
                    lw,
                    Rgba([c.0, c.1, c.2, 250]),
                );
                if label.is_some() || badge.is_some() {
                    draw_label_pill(
                        img,
                        cx.round() as i32 - rad,
                        cy.round() as i32 - rad,
                        label.as_deref().unwrap_or(""),
                        badge.as_deref(),
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Ellipse {
                rect,
                label,
                badge,
                color,
                stroke_width,
                fill_alpha,
            } => {
                let (x, y) = to_img(rect[0], rect[1]);
                let w = rect[2] * sx;
                let h = rect[3] * sy;
                let c = parse_hex_color(color);
                let fa = (*fill_alpha * 255.0).round() as u8;
                let fill = (fa > 0).then_some(Rgba([c.0, c.1, c.2, fa]));
                draw_ellipse(
                    img,
                    x + w * 0.5,
                    y + h * 0.5,
                    w * 0.5,
                    h * 0.5,
                    (*stroke_width * avg_s).max(2.0),
                    fill,
                    Rgba([c.0, c.1, c.2, 250]),
                );
                if label.is_some() || badge.is_some() {
                    draw_label_pill(
                        img,
                        x.round() as i32,
                        y.round() as i32,
                        label.as_deref().unwrap_or(""),
                        badge.as_deref(),
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Polygon {
                points,
                label,
                color,
                stroke_width,
                fill_alpha,
            } => {
                let mapped: Vec<(f64, f64)> = points.iter().map(|p| to_img(p[0], p[1])).collect();
                let c = parse_hex_color(color);
                let fa = (*fill_alpha * 255.0).round() as u8;
                if fa > 0 {
                    fill_polygon(img, &mapped, Rgba([c.0, c.1, c.2, fa]));
                }
                let lw = (*stroke_width * avg_s).round().max(2.0) as i32;
                for i in 0..mapped.len() {
                    let (x1, y1) = mapped[i];
                    let (x2, y2) = mapped[(i + 1) % mapped.len()];
                    draw_thick_line(img, x1, y1, x2, y2, lw, false, Rgba([c.0, c.1, c.2, 250]));
                }
                if let (Some(lab), Some(&(fx, fy))) = (label.as_deref(), mapped.first()) {
                    draw_label_pill(
                        img,
                        fx.round() as i32,
                        fy.round() as i32,
                        lab,
                        None,
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Line {
                x1,
                y1,
                x2,
                y2,
                label,
                color,
                stroke_width,
                dashed,
            } => {
                let (ax1, ay1) = to_img(*x1, *y1);
                let (ax2, ay2) = to_img(*x2, *y2);
                let c = parse_hex_color(color);
                let lw = (*stroke_width * avg_s).round().max(2.0) as i32;
                draw_thick_line(
                    img,
                    ax1,
                    ay1,
                    ax2,
                    ay2,
                    lw,
                    *dashed,
                    Rgba([c.0, c.1, c.2, 250]),
                );
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(
                        img,
                        ((ax1 + ax2) * 0.5).round() as i32,
                        ((ay1 + ay2) * 0.5).round() as i32,
                        lab,
                        None,
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Arrow {
                x1,
                y1,
                x2,
                y2,
                label,
                color,
                stroke_width,
            } => {
                let (ax1, ay1) = to_img(*x1, *y1);
                let (ax2, ay2) = to_img(*x2, *y2);
                let c = parse_hex_color(color);
                let lw = (*stroke_width * avg_s).round().max(3.0) as i32;
                let ang = (ay2 - ay1).atan2(ax2 - ax1);
                let head = (lw as f64 * 3.6).max(16.0);
                let bx = ax2 - head * 0.78 * ang.cos();
                let by = ay2 - head * 0.78 * ang.sin();
                draw_thick_line(
                    img,
                    ax1 + 1.0,
                    ay1 + 1.0,
                    bx + 1.0,
                    by + 1.0,
                    lw + 2,
                    false,
                    Rgba([0, 0, 0, 120]),
                );
                draw_thick_line(img, ax1, ay1, bx, by, lw, false, Rgba([c.0, c.1, c.2, 255]));
                let tri = [
                    (ax2, ay2),
                    (
                        ax2 - head * (ang - 0.48).cos(),
                        ay2 - head * (ang - 0.48).sin(),
                    ),
                    (
                        ax2 - head * (ang + 0.48).cos(),
                        ay2 - head * (ang + 0.48).sin(),
                    ),
                ];
                fill_polygon(img, &tri, Rgba([c.0, c.1, c.2, 255]));
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(
                        img,
                        ax1.round() as i32,
                        ay1.round() as i32,
                        lab,
                        None,
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Draw {
                points,
                label,
                color,
                stroke_width,
                alpha,
                closed,
            } => {
                let mapped: Vec<(f64, f64)> = points.iter().map(|p| to_img(p[0], p[1])).collect();
                if mapped.len() >= 2 {
                    let c = parse_hex_color(color);
                    let a = (*alpha * 255.0).round().clamp(16.0, 255.0) as u8;
                    let lw = (*stroke_width * avg_s).round().max(2.0) as i32;
                    for pair in mapped.windows(2) {
                        draw_thick_line(
                            img,
                            pair[0].0,
                            pair[0].1,
                            pair[1].0,
                            pair[1].1,
                            lw,
                            false,
                            Rgba([c.0, c.1, c.2, a]),
                        );
                    }
                    if *closed && mapped.len() >= 3 {
                        let first = mapped[0];
                        let last = mapped[mapped.len() - 1];
                        draw_thick_line(
                            img,
                            last.0,
                            last.1,
                            first.0,
                            first.1,
                            lw,
                            false,
                            Rgba([c.0, c.1, c.2, a]),
                        );
                    }
                    if let Some(lab) = label.as_deref() {
                        draw_label_pill(
                            img,
                            mapped[0].0.round() as i32,
                            mapped[0].1.round() as i32,
                            lab,
                            None,
                            c,
                            text_scale,
                        );
                    }
                }
            }
            AnnotationItem::Text {
                x,
                y,
                text,
                color,
                bg,
                font_size,
            } => {
                let (tx, ty) = to_img(*x, *y);
                let c = parse_hex_color(color);
                let bgc = parse_hex_color(bg);
                let sc = ((*font_size * avg_s) / 9.0).round().clamp(2.0, 5.0) as i32;
                let lines = wrap_text_lines(text, 48);
                let line_h = 7 * sc + 6;
                let max_w = lines
                    .iter()
                    .map(|l| measure_text_px(l, sc).0)
                    .max()
                    .unwrap_or(40);
                let pad_x = 14;
                let pad_y = 10;
                let pw = max_w + pad_x * 2;
                let ph = lines.len() as i32 * line_h - 6 + pad_y * 2;
                let bx = (tx.round() as i32).clamp(8, (img.width() as i32 - pw - 8).max(8));
                let by = (ty.round() as i32).clamp(8, (img.height() as i32 - ph - 8).max(8));
                fill_rounded_rect(img, bx + 2, by + 2, pw, ph, 10, Rgba([0, 0, 0, 140]));
                fill_rounded_rect(img, bx, by, pw, ph, 10, Rgba([bgc.0, bgc.1, bgc.2, 232]));
                stroke_rounded_rect(img, bx, by, pw, ph, 10, 2, Rgba([c.0, c.1, c.2, 240]));
                for (li, line) in lines.iter().enumerate() {
                    draw_text_scaled(
                        img,
                        bx + pad_x,
                        by + pad_y + li as i32 * line_h,
                        line,
                        sc,
                        Rgba([c.0, c.1, c.2, 255]),
                        true,
                    );
                }
            }
            AnnotationItem::Caption {
                text,
                color,
                position,
            } => {
                let c = parse_hex_color(color);
                let sc = text_scale;
                let max_chars = ((img.width() as i32 - 120) / (6 * sc)).max(24) as usize;
                let lines = wrap_text_lines(text, max_chars);
                let line_h = 7 * sc + 8;
                let max_w = lines
                    .iter()
                    .map(|l| measure_text_px(l, sc).0)
                    .max()
                    .unwrap_or(100);
                let pad_x = 24;
                let pad_y = 14;
                let pw = (max_w + pad_x * 2).min(img.width() as i32 - 32);
                let ph = lines.len() as i32 * line_h - 8 + pad_y * 2;
                let iw = img.width() as i32;
                let ih = img.height() as i32;
                let (bx, by) = match position.as_str() {
                    "top" => ((iw - pw) / 2, 48),
                    "top_left" => (28, 48),
                    "top_right" => ((iw - pw - 28).max(16), 48),
                    "bottom_left" => (28, (ih - ph - 82).max(16)),
                    "bottom_right" => ((iw - pw - 28).max(16), (ih - ph - 82).max(16)),
                    _ => ((iw - pw) / 2, (ih - ph - 82).max(16)),
                };
                fill_rounded_rect(img, bx + 3, by + 3, pw, ph, 14, Rgba([0, 0, 0, 150]));
                fill_rounded_rect(img, bx, by, pw, ph, 14, Rgba([12, 15, 24, 234]));
                stroke_rounded_rect(img, bx, by, pw, ph, 14, 3, Rgba([c.0, c.1, c.2, 248]));
                for (li, line) in lines.iter().enumerate() {
                    draw_text_scaled(
                        img,
                        bx + pad_x,
                        by + pad_y + li as i32 * line_h,
                        line,
                        sc,
                        Rgba([255, 255, 255, 255]),
                        true,
                    );
                }
            }
            AnnotationItem::Checkmark {
                x,
                y,
                size,
                label,
                color,
            } => {
                let (cx, cy) = to_img(*x, *y);
                let sz = (*size * avg_s).max(12.0);
                let c = parse_hex_color(color);
                draw_filled_circle(
                    img,
                    cx.round() as i32,
                    cy.round() as i32,
                    (sz * 0.9).round() as i32,
                    Rgba([c.0, c.1, c.2, 235]),
                );
                let lw = (sz * 0.2).round().max(3.0) as i32;
                draw_thick_line(
                    img,
                    cx - sz * 0.42,
                    cy + sz * 0.02,
                    cx - sz * 0.1,
                    cy + sz * 0.36,
                    lw,
                    false,
                    Rgba([255, 255, 255, 255]),
                );
                draw_thick_line(
                    img,
                    cx - sz * 0.1,
                    cy + sz * 0.36,
                    cx + sz * 0.46,
                    cy - sz * 0.34,
                    lw,
                    false,
                    Rgba([255, 255, 255, 255]),
                );
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(
                        img,
                        (cx + sz).round() as i32,
                        cy.round() as i32,
                        lab,
                        None,
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Cross {
                x,
                y,
                size,
                label,
                color,
            } => {
                let (cx, cy) = to_img(*x, *y);
                let sz = (*size * avg_s).max(12.0);
                let c = parse_hex_color(color);
                draw_filled_circle(
                    img,
                    cx.round() as i32,
                    cy.round() as i32,
                    (sz * 0.9).round() as i32,
                    Rgba([c.0, c.1, c.2, 235]),
                );
                let lw = (sz * 0.2).round().max(3.0) as i32;
                let d = sz * 0.38;
                draw_thick_line(
                    img,
                    cx - d,
                    cy - d,
                    cx + d,
                    cy + d,
                    lw,
                    false,
                    Rgba([255, 255, 255, 255]),
                );
                draw_thick_line(
                    img,
                    cx + d,
                    cy - d,
                    cx - d,
                    cy + d,
                    lw,
                    false,
                    Rgba([255, 255, 255, 255]),
                );
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(
                        img,
                        (cx + sz).round() as i32,
                        cy.round() as i32,
                        lab,
                        None,
                        c,
                        text_scale,
                    );
                }
            }
            AnnotationItem::Badge {
                x,
                y,
                text,
                label,
                color,
            } => {
                let (cx, cy) = to_img(*x, *y);
                let c = parse_hex_color(color);
                let (tw, th) = measure_text_px(text, text_scale);
                let rad = (tw.max(th) / 2 + 10).max(16);
                let ix = cx.round() as i32;
                let iy = cy.round() as i32;
                draw_filled_circle(img, ix + 2, iy + 2, rad, Rgba([0, 0, 0, 130]));
                draw_filled_circle(img, ix, iy, rad, Rgba([c.0, c.1, c.2, 248]));
                draw_circle_ring(img, ix, iy, rad, 2, Rgba([255, 255, 255, 230]));
                draw_text_scaled(
                    img,
                    ix - tw / 2,
                    iy - th / 2,
                    text,
                    text_scale,
                    Rgba([255, 255, 255, 255]),
                    true,
                );
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(img, ix + rad + 6, iy + th / 2, lab, None, c, text_scale);
                }
            }
            AnnotationItem::ClickPulse { x, y, color, label } => {
                let (cx, cy) = to_img(*x, *y);
                let c = parse_hex_color(color);
                let ix = cx.round() as i32;
                let iy = cy.round() as i32;
                draw_filled_circle(img, ix, iy, 26, Rgba([c.0, c.1, c.2, 56]));
                draw_circle_ring(img, ix, iy, 18, 4, Rgba([c.0, c.1, c.2, 250]));
                draw_filled_circle(img, ix, iy, 5, Rgba([c.0, c.1, c.2, 255]));
                if let Some(lab) = label.as_deref() {
                    draw_label_pill(img, ix + 20, iy - 6, lab, None, c, text_scale);
                }
            }
        }
    }
}

/// Renders an [`OverlayFrame`] onto a fresh transparent `RgbaImage` of `(width, height)`.
fn render_overlay_canvas(width: u32, height: u32, frame: &OverlayFrame) -> RgbaImage {
    let mut img = RgbaImage::from_pixel(width.max(1), height.max(1), Rgba([0, 0, 0, 0]));
    composite_annotations_on_image(&mut img, &frame.items, frame.origin, frame.screen);
    img
}

/// Converts an `RgbaImage` into premultiplied BGRA (Wayland `WL_SHM_FORMAT_ARGB8888` on
/// little-endian and Win32 `UpdateLayeredWindow` 32bpp DIB).
#[cfg(any(target_os = "linux", target_os = "windows"))]
fn rgba_to_premul_bgra(img: &RgbaImage, dst: &mut [u8]) {
    let raw = img.as_raw();
    let count = (raw.len() / 4).min(dst.len() / 4);
    for i in 0..count {
        let r = raw[i * 4] as u32;
        let g = raw[i * 4 + 1] as u32;
        let b = raw[i * 4 + 2] as u32;
        let a = raw[i * 4 + 3] as u32;
        if a == 0 {
            dst[i * 4..i * 4 + 4].fill(0);
        } else if a == 255 {
            dst[i * 4] = b as u8;
            dst[i * 4 + 1] = g as u8;
            dst[i * 4 + 2] = r as u8;
            dst[i * 4 + 3] = 255;
        } else {
            dst[i * 4] = ((b * a + 127) / 255) as u8;
            dst[i * 4 + 1] = ((g * a + 127) / 255) as u8;
            dst[i * 4 + 2] = ((r * a + 127) / 255) as u8;
            dst[i * 4 + 3] = a as u8;
        }
    }
}

// ---------------------------------------------------------------------------
// Linux: 100% pure-Rust Wayland zwlr_layer_shell_v1 + wl_shm live overlay
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod linux_overlay {
    use std::collections::{BTreeMap, HashMap};
    use std::io::{Read, Write};
    use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use super::super::wayland::{
        pack_wl_message, pack_wl_string, resolve_wayland_socket, unpack_wl_string,
    };
    use super::*;

    const WL_DISPLAY_ID: u32 = 1;
    const WL_DISPLAY_OP_SYNC: u16 = 0;
    const WL_DISPLAY_OP_GET_REGISTRY: u16 = 1;
    const WL_DISPLAY_EV_ERROR: u16 = 0;
    const WL_REGISTRY_OP_BIND: u16 = 0;
    const WL_REGISTRY_EV_GLOBAL: u16 = 0;
    const WL_CALLBACK_EV_DONE: u16 = 0;

    const WL_COMPOSITOR_OP_CREATE_SURFACE: u16 = 0;
    const WL_COMPOSITOR_OP_CREATE_REGION: u16 = 1;
    const WL_SURFACE_OP_ATTACH: u16 = 1;
    const WL_SURFACE_OP_DAMAGE: u16 = 2;
    const WL_SURFACE_OP_SET_INPUT_REGION: u16 = 5;
    const WL_SURFACE_OP_COMMIT: u16 = 6;
    const WL_SHM_OP_CREATE_POOL: u16 = 0;
    const WL_SHM_POOL_OP_CREATE_BUFFER: u16 = 0;
    const WL_SHM_POOL_OP_DESTROY: u16 = 1;
    const WL_BUFFER_OP_DESTROY: u16 = 0;
    const WL_SHM_FORMAT_ARGB8888: u32 = 0;

    const LAYER_SHELL_OP_GET_SURFACE: u16 = 0;
    const LAYER_OVERLAY: u32 = 3;
    const LAYER_SURFACE_OP_SET_SIZE: u16 = 0;
    const LAYER_SURFACE_OP_SET_ANCHOR: u16 = 1;
    const LAYER_SURFACE_OP_SET_EXCLUSIVE_ZONE: u16 = 2;
    const LAYER_SURFACE_OP_SET_KEYBOARD_INTERACTIVITY: u16 = 4;
    const LAYER_SURFACE_OP_ACK_CONFIGURE: u16 = 6;
    const LAYER_SURFACE_EV_CONFIGURE: u16 = 0;
    const LAYER_SURFACE_EV_CLOSED: u16 = 1;

    /// Sends a Wayland message carrying one file descriptor via `SCM_RIGHTS`.
    fn send_with_fd(sock_fd: RawFd, data: &[u8], attach_fd: RawFd) -> Result<(), String> {
        let mut iov = libc::iovec {
            iov_base: data.as_ptr() as *mut libc::c_void,
            iov_len: data.len(),
        };
        let mut cmsg_buf = [0usize; 8];
        let cmsg_space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize;
        let cmsg_len = unsafe { libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) } as usize;
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = cmsg_buf.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = cmsg_space as _;
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            if cmsg.is_null() {
                return Err("CMSG_FIRSTHDR returned null".into());
            }
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = cmsg_len as _;
            std::ptr::copy_nonoverlapping(
                &attach_fd as *const RawFd as *const u8,
                libc::CMSG_DATA(cmsg),
                std::mem::size_of::<RawFd>(),
            );
            let sent = libc::sendmsg(sock_fd, &msg, libc::MSG_NOSIGNAL);
            if sent < 0 {
                return Err(format!(
                    "sendmsg failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
        }
        Ok(())
    }

    /// Creates an anonymous shared-memory file backed by `memfd_create` (with `/dev/shm` fallback).
    struct ShmBuffer {
        fd: OwnedFd,
        ptr: *mut u8,
        len: usize,
    }

    // SAFETY: `ShmBuffer` exclusively owns its anonymous mmap region and unmaps it on drop.
    unsafe impl Send for ShmBuffer {}

    impl ShmBuffer {
        fn allocate(width: u32, height: u32) -> Result<Self, String> {
            let len = (width as usize)
                .checked_mul(height as usize)
                .and_then(|n| n.checked_mul(4))
                .ok_or_else(|| "shm buffer size overflow".to_string())?;
            let raw_fd = unsafe {
                let name = b"mused-overlay\0";
                let fd = libc::syscall(
                    libc::SYS_memfd_create,
                    name.as_ptr() as *const libc::c_char,
                    libc::MFD_CLOEXEC,
                ) as RawFd;
                if fd >= 0 {
                    fd
                } else {
                    let path = format!(
                        "/dev/shm/mused-overlay-{}-{}\0",
                        std::process::id(),
                        uuid::Uuid::new_v4().simple()
                    );
                    let f = libc::open(
                        path.as_ptr() as *const libc::c_char,
                        libc::O_RDWR | libc::O_CREAT | libc::O_EXCL | libc::O_CLOEXEC,
                        0o600,
                    );
                    if f >= 0 {
                        libc::unlink(path.as_ptr() as *const libc::c_char);
                    }
                    f
                }
            };
            if raw_fd < 0 {
                return Err(format!(
                    "failed allocating shm fd: {}",
                    std::io::Error::last_os_error()
                ));
            }
            let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
            let tr = unsafe { libc::ftruncate(fd.as_raw_fd(), len as libc::off_t) };
            if tr < 0 {
                return Err(format!(
                    "ftruncate shm failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED,
                    fd.as_raw_fd(),
                    0,
                )
            };
            if ptr == libc::MAP_FAILED || ptr.is_null() {
                return Err(format!(
                    "mmap shm failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
            Ok(Self {
                fd,
                ptr: ptr as *mut u8,
                len,
            })
        }

        fn as_mut_slice(&mut self) -> &mut [u8] {
            unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
        }
    }

    impl Drop for ShmBuffer {
        fn drop(&mut self) {
            unsafe {
                libc::munmap(self.ptr as *mut libc::c_void, self.len);
            }
        }
    }

    struct WlOverlayConn {
        stream: UnixStream,
        next_id: u32,
        buf: Vec<u8>,
        surface_id: u32,
        shm_id: u32,
        layer_surface_id: u32,
        width: u32,
        height: u32,
        cur_buffer_id: Option<u32>,
        cur_shm: Option<ShmBuffer>,
    }

    impl WlOverlayConn {
        fn connect(env: &BTreeMap<String, String>) -> Result<Self, String> {
            let path = resolve_wayland_socket(env)
                .ok_or_else(|| "Wayland socket not found".to_string())?;
            let stream = UnixStream::connect(&path)
                .map_err(|e| format!("Wayland overlay connect failed: {e}"))?;
            let _ = stream.set_read_timeout(Some(Duration::from_millis(40)));
            let _ = stream.set_write_timeout(Some(Duration::from_millis(200)));

            let mut conn = Self {
                stream,
                next_id: 2,
                buf: Vec::with_capacity(8192),
                surface_id: 0,
                shm_id: 0,
                layer_surface_id: 0,
                width: 1920,
                height: 1080,
                cur_buffer_id: None,
                cur_shm: None,
            };

            let reg_id = conn.alloc_id();
            conn.send(
                WL_DISPLAY_ID,
                WL_DISPLAY_OP_GET_REGISTRY,
                &reg_id.to_le_bytes(),
            )?;
            let mut globals: HashMap<String, (u32, u32)> = HashMap::new();
            for (oid, op, payload) in conn.roundtrip(Duration::from_millis(400))? {
                if oid == reg_id && op == WL_REGISTRY_EV_GLOBAL && payload.len() >= 8 {
                    let name = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                    if let Some((iface, consumed)) = unpack_wl_string(&payload, 4) {
                        let vo = 4 + consumed;
                        if vo + 4 <= payload.len() {
                            let ver = u32::from_le_bytes(
                                payload[vo..vo + 4].try_into().unwrap_or([0; 4]),
                            );
                            globals.insert(iface, (name, ver));
                        }
                    }
                }
            }

            let bind = |c: &mut Self, iface: &str, max_v: u32| -> Result<u32, String> {
                let &(name, ver) = globals
                    .get(iface)
                    .ok_or_else(|| format!("Wayland compositor missing `{iface}`"))?;
                let chosen = ver.min(max_v).max(1);
                let nid = c.alloc_id();
                let mut p = Vec::new();
                p.extend_from_slice(&name.to_le_bytes());
                p.extend_from_slice(&pack_wl_string(iface));
                p.extend_from_slice(&chosen.to_le_bytes());
                p.extend_from_slice(&nid.to_le_bytes());
                c.send(reg_id, WL_REGISTRY_OP_BIND, &p)?;
                Ok(nid)
            };

            let comp_id = bind(&mut conn, "wl_compositor", 4)?;
            let shm_id = bind(&mut conn, "wl_shm", 1)?;
            let shell_id = bind(&mut conn, "zwlr_layer_shell_v1", 4)?;
            conn.shm_id = shm_id;

            let surface_id = conn.alloc_id();
            conn.send(
                comp_id,
                WL_COMPOSITOR_OP_CREATE_SURFACE,
                &surface_id.to_le_bytes(),
            )?;
            conn.surface_id = surface_id;

            // Empty wl_region = 100% compositor-native click-through!
            let empty_region_id = conn.alloc_id();
            conn.send(
                comp_id,
                WL_COMPOSITOR_OP_CREATE_REGION,
                &empty_region_id.to_le_bytes(),
            )?;
            conn.send(
                surface_id,
                WL_SURFACE_OP_SET_INPUT_REGION,
                &empty_region_id.to_le_bytes(),
            )?;

            // Create zwlr_layer_surface_v1 on LAYER_OVERLAY anchored to all 4 edges.
            let ls_id = conn.alloc_id();
            let mut get_ls = Vec::new();
            get_ls.extend_from_slice(&ls_id.to_le_bytes());
            get_ls.extend_from_slice(&surface_id.to_le_bytes());
            get_ls.extend_from_slice(&0u32.to_le_bytes()); // output = null (active output)
            get_ls.extend_from_slice(&LAYER_OVERLAY.to_le_bytes());
            get_ls.extend_from_slice(&pack_wl_string("mused-annotate"));
            conn.send(shell_id, LAYER_SHELL_OP_GET_SURFACE, &get_ls)?;
            conn.layer_surface_id = ls_id;

            // size(0, 0), anchor(15 = T|B|L|R), exclusive_zone(-1), keyboard_interactivity(0 = NONE)
            conn.send(ls_id, LAYER_SURFACE_OP_SET_SIZE, &[0u8; 8])?;
            conn.send(ls_id, LAYER_SURFACE_OP_SET_ANCHOR, &15u32.to_le_bytes())?;
            conn.send(
                ls_id,
                LAYER_SURFACE_OP_SET_EXCLUSIVE_ZONE,
                &(-1i32).to_le_bytes(),
            )?;
            conn.send(
                ls_id,
                LAYER_SURFACE_OP_SET_KEYBOARD_INTERACTIVITY,
                &0u32.to_le_bytes(),
            )?;
            conn.send(surface_id, WL_SURFACE_OP_COMMIT, &[])?;

            // Wait for initial configure event (contains compositor-chosen width & height).
            let evs = conn.roundtrip(Duration::from_millis(500))?;
            for (oid, op, payload) in evs {
                if oid == ls_id && op == LAYER_SURFACE_EV_CONFIGURE && payload.len() >= 12 {
                    let serial = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                    let w = u32::from_le_bytes(payload[4..8].try_into().unwrap_or([0; 4]));
                    let h = u32::from_le_bytes(payload[8..12].try_into().unwrap_or([0; 4]));
                    if w > 0 && h > 0 {
                        conn.width = w;
                        conn.height = h;
                    }
                    conn.send(ls_id, LAYER_SURFACE_OP_ACK_CONFIGURE, &serial.to_le_bytes())?;
                }
            }
            Ok(conn)
        }

        fn alloc_id(&mut self) -> u32 {
            let id = self.next_id;
            self.next_id += 1;
            id
        }

        fn send(&mut self, oid: u32, op: u16, payload: &[u8]) -> Result<(), String> {
            let msg = pack_wl_message(oid, op, payload);
            self.stream
                .write_all(&msg)
                .map_err(|e| format!("Wayland overlay write error: {e}"))
        }

        fn roundtrip(&mut self, timeout: Duration) -> Result<Vec<(u32, u16, Vec<u8>)>, String> {
            let cb_id = self.alloc_id();
            self.send(WL_DISPLAY_ID, WL_DISPLAY_OP_SYNC, &cb_id.to_le_bytes())?;
            let _ = self.stream.flush();
            let deadline = Instant::now() + timeout;
            let mut out = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let mut done = false;
                let mut cursor = 0usize;
                while cursor + 8 <= self.buf.len() {
                    let oid = u32::from_le_bytes(
                        self.buf[cursor..cursor + 4].try_into().unwrap_or([0; 4]),
                    );
                    let op = u16::from_le_bytes(
                        self.buf[cursor + 4..cursor + 6]
                            .try_into()
                            .unwrap_or([0; 2]),
                    );
                    let sz = u16::from_le_bytes(
                        self.buf[cursor + 6..cursor + 8]
                            .try_into()
                            .unwrap_or([0; 2]),
                    ) as usize;
                    if sz < 8 {
                        return Err("corrupt Wayland frame".into());
                    }
                    if cursor + sz > self.buf.len() {
                        break;
                    }
                    let payload = self.buf[cursor + 8..cursor + sz].to_vec();
                    cursor += sz;
                    if oid == WL_DISPLAY_ID && op == WL_DISPLAY_EV_ERROR && payload.len() >= 12 {
                        let msg = unpack_wl_string(&payload, 8)
                            .map(|(s, _)| s)
                            .unwrap_or_default();
                        return Err(format!("Wayland overlay error: {msg}"));
                    }
                    if oid == cb_id && op == WL_CALLBACK_EV_DONE {
                        done = true;
                        continue;
                    }
                    out.push((oid, op, payload));
                }
                if cursor > 0 {
                    self.buf.drain(..cursor);
                }
                if done || Instant::now() >= deadline {
                    break;
                }
                match self.stream.read(&mut tmp) {
                    Ok(0) => return Err("Wayland compositor closed connection".into()),
                    Ok(n) => self.buf.extend_from_slice(&tmp[..n]),
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) =>
                    {
                        continue;
                    }
                    Err(e) => return Err(format!("Wayland overlay read error: {e}")),
                }
            }
            Ok(out)
        }

        fn drain_incoming(&mut self) -> Result<bool, String> {
            let mut tmp = [0u8; 4096];
            match self.stream.read(&mut tmp) {
                Ok(0) => return Ok(false),
                Ok(n) => self.buf.extend_from_slice(&tmp[..n]),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(e) => return Err(e.to_string()),
            }
            let mut cursor = 0usize;
            while cursor + 8 <= self.buf.len() {
                let oid =
                    u32::from_le_bytes(self.buf[cursor..cursor + 4].try_into().unwrap_or([0; 4]));
                let op = u16::from_le_bytes(
                    self.buf[cursor + 4..cursor + 6]
                        .try_into()
                        .unwrap_or([0; 2]),
                );
                let sz = u16::from_le_bytes(
                    self.buf[cursor + 6..cursor + 8]
                        .try_into()
                        .unwrap_or([0; 2]),
                ) as usize;
                if sz < 8 || cursor + sz > self.buf.len() {
                    break;
                }
                let payload = self.buf[cursor + 8..cursor + sz].to_vec();
                cursor += sz;
                if oid == self.layer_surface_id && op == LAYER_SURFACE_EV_CLOSED {
                    return Ok(false);
                }
                if oid == self.layer_surface_id
                    && op == LAYER_SURFACE_EV_CONFIGURE
                    && payload.len() >= 12
                {
                    let serial = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                    let w = u32::from_le_bytes(payload[4..8].try_into().unwrap_or([0; 4]));
                    let h = u32::from_le_bytes(payload[8..12].try_into().unwrap_or([0; 4]));
                    if w > 0 && h > 0 {
                        self.width = w;
                        self.height = h;
                    }
                    let _ = self.send(
                        self.layer_surface_id,
                        LAYER_SURFACE_OP_ACK_CONFIGURE,
                        &serial.to_le_bytes(),
                    );
                }
            }
            if cursor > 0 {
                self.buf.drain(..cursor);
            }
            Ok(true)
        }

        fn commit_canvas(&mut self, img: &RgbaImage) -> Result<(), String> {
            let w = self.width.max(1);
            let h = self.height.max(1);
            let mut shm = ShmBuffer::allocate(w, h)?;
            rgba_to_premul_bgra(img, shm.as_mut_slice());

            let pool_id = self.alloc_id();
            let mut pool_payload = Vec::with_capacity(8);
            pool_payload.extend_from_slice(&pool_id.to_le_bytes());
            pool_payload.extend_from_slice(&(shm.len as i32).to_le_bytes());
            let pool_msg = pack_wl_message(self.shm_id, WL_SHM_OP_CREATE_POOL, &pool_payload);
            send_with_fd(self.stream.as_raw_fd(), &pool_msg, shm.fd.as_raw_fd())?;

            let buf_id = self.alloc_id();
            let stride = (w * 4) as i32;
            let mut buf_payload = Vec::with_capacity(24);
            buf_payload.extend_from_slice(&buf_id.to_le_bytes());
            buf_payload.extend_from_slice(&0i32.to_le_bytes()); // offset
            buf_payload.extend_from_slice(&(w as i32).to_le_bytes());
            buf_payload.extend_from_slice(&(h as i32).to_le_bytes());
            buf_payload.extend_from_slice(&stride.to_le_bytes());
            buf_payload.extend_from_slice(&WL_SHM_FORMAT_ARGB8888.to_le_bytes());
            self.send(pool_id, WL_SHM_POOL_OP_CREATE_BUFFER, &buf_payload)?;
            self.send(pool_id, WL_SHM_POOL_OP_DESTROY, &[])?;

            let mut attach = Vec::with_capacity(12);
            attach.extend_from_slice(&buf_id.to_le_bytes());
            attach.extend_from_slice(&0i32.to_le_bytes());
            attach.extend_from_slice(&0i32.to_le_bytes());
            self.send(self.surface_id, WL_SURFACE_OP_ATTACH, &attach)?;

            let mut dmg = Vec::with_capacity(16);
            dmg.extend_from_slice(&0i32.to_le_bytes());
            dmg.extend_from_slice(&0i32.to_le_bytes());
            dmg.extend_from_slice(&(w as i32).to_le_bytes());
            dmg.extend_from_slice(&(h as i32).to_le_bytes());
            self.send(self.surface_id, WL_SURFACE_OP_DAMAGE, &dmg)?;
            self.send(self.surface_id, WL_SURFACE_OP_COMMIT, &[])?;

            if let Some(old_buf) = self.cur_buffer_id.replace(buf_id) {
                let _ = self.send(old_buf, WL_BUFFER_OP_DESTROY, &[]);
            }
            let prev_shm = self.cur_shm.replace(shm);
            let _ = self.roundtrip(Duration::from_millis(200));
            drop(prev_shm);
            Ok(())
        }
    }

    pub(super) struct WaylandLayerOverlay {
        tx: Mutex<Option<mpsc::Sender<OverlayMsg>>>,
        alive: Arc<AtomicBool>,
    }

    impl WaylandLayerOverlay {
        pub(super) fn start(
            env: &BTreeMap<String, String>,
        ) -> Result<Arc<dyn LiveOverlayBackend>, String> {
            let mut conn = WlOverlayConn::connect(env)?;
            let (tx, rx) = mpsc::channel::<OverlayMsg>();
            let alive = Arc::new(AtomicBool::new(true));
            let alive_bg = Arc::clone(&alive);

            std::thread::Builder::new()
                .name("mused-wl-overlay".to_string())
                .spawn(move || {
                    let mut expires_at: Option<Instant> = None;
                    let mut last_frame: Option<OverlayFrame> = None;
                    let mut prev_size = (conn.width, conn.height);

                    loop {
                        let wait = match expires_at {
                            Some(exp) => exp
                                .saturating_duration_since(Instant::now())
                                .min(Duration::from_millis(120)),
                            None => Duration::from_millis(120),
                        };
                        match rx.recv_timeout(wait) {
                            Ok(msg) => match drain_latest_overlay(&rx, msg) {
                                OverlayMsg::Quit => break,
                                OverlayMsg::Clear => {
                                    expires_at = None;
                                    last_frame = None;
                                    let empty = RgbaImage::from_pixel(
                                        conn.width.max(1),
                                        conn.height.max(1),
                                        Rgba([0, 0, 0, 0]),
                                    );
                                    if conn.commit_canvas(&empty).is_err() {
                                        break;
                                    }
                                }
                                OverlayMsg::Render(frame) => {
                                    expires_at = frame.expires_at;
                                    let canvas =
                                        render_overlay_canvas(conn.width, conn.height, &frame);
                                    last_frame = Some(frame);
                                    if conn.commit_canvas(&canvas).is_err() {
                                        break;
                                    }
                                }
                            },
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            Err(mpsc::RecvTimeoutError::Timeout) => {}
                        }
                        if expires_at.is_some_and(|t| Instant::now() >= t) {
                            expires_at = None;
                            last_frame = None;
                            let empty = RgbaImage::from_pixel(
                                conn.width.max(1),
                                conn.height.max(1),
                                Rgba([0, 0, 0, 0]),
                            );
                            if conn.commit_canvas(&empty).is_err() {
                                break;
                            }
                        }
                        match conn.drain_incoming() {
                            Ok(true) => {
                                if (conn.width, conn.height) != prev_size {
                                    prev_size = (conn.width, conn.height);
                                    if let Some(ref f) = last_frame {
                                        let canvas =
                                            render_overlay_canvas(conn.width, conn.height, f);
                                        if conn.commit_canvas(&canvas).is_err() {
                                            break;
                                        }
                                    }
                                }
                            }
                            Ok(false) | Err(_) => break,
                        }
                    }
                    alive_bg.store(false, Ordering::SeqCst);
                })
                .map_err(|e| format!("failed spawning Wayland overlay thread: {e}"))?;

            Ok(Arc::new(Self {
                tx: Mutex::new(Some(tx)),
                alive,
            }))
        }
    }

    impl LiveOverlayBackend for WaylandLayerOverlay {
        fn backend_name(&self) -> &'static str {
            "wayland-layer-shell-rust"
        }
        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }
        fn send(&self, msg: OverlayMsg) -> Result<(), String> {
            let guard = self
                .tx
                .lock()
                .map_err(|_| "overlay lock poisoned".to_string())?;
            let Some(ref tx) = *guard else {
                return Err("overlay closed".to_string());
            };
            tx.send(msg)
                .map_err(|e| format!("overlay channel closed: {e}"))
        }
        fn shutdown(&self) {
            if let Ok(mut g) = self.tx.lock() {
                if let Some(tx) = g.take() {
                    let _ = tx.send(OverlayMsg::Quit);
                }
            }
            self.alive.store(false, Ordering::SeqCst);
        }
    }
}

// ---------------------------------------------------------------------------
// Windows: 100% pure-Rust Win32 layered click-through topmost overlay
// ---------------------------------------------------------------------------

#[cfg(target_os = "windows")]
mod windows_overlay {
    use std::ffi::c_void;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use super::*;

    type Hwnd = *mut c_void;
    type Hdc = *mut c_void;
    type Hbitmap = *mut c_void;
    type Hinstance = *mut c_void;
    type Lresult = isize;

    const WS_POPUP: u32 = 0x8000_0000;
    const WS_EX_TOPMOST: u32 = 0x0000_0008;
    const WS_EX_TRANSPARENT: u32 = 0x0000_0020;
    const WS_EX_TOOLWINDOW: u32 = 0x0000_0080;
    const WS_EX_LAYERED: u32 = 0x0008_0000;
    const WS_EX_NOACTIVATE: u32 = 0x0800_0000;
    const SW_SHOWNOACTIVATE: i32 = 4;
    const SM_XVIRTUALSCREEN: i32 = 76;
    const SM_YVIRTUALSCREEN: i32 = 77;
    const SM_CXVIRTUALSCREEN: i32 = 78;
    const SM_CYVIRTUALSCREEN: i32 = 79;
    const ULW_ALPHA: u32 = 0x0000_0002;
    const PM_REMOVE: u32 = 0x0001;
    const BI_RGB: u32 = 0;
    const DIB_RGB_COLORS: u32 = 0;

    #[repr(C)]
    struct Point {
        x: i32,
        y: i32,
    }
    #[repr(C)]
    struct Size {
        cx: i32,
        cy: i32,
    }
    #[repr(C)]
    struct BlendFunction {
        blend_op: u8,
        blend_flags: u8,
        source_constant_alpha: u8,
        alpha_format: u8,
    }
    #[repr(C)]
    struct BitmapInfoHeader {
        bi_size: u32,
        bi_width: i32,
        bi_height: i32,
        bi_planes: u16,
        bi_bit_count: u16,
        bi_compression: u32,
        bi_size_image: u32,
        bi_x_pels_per_meter: i32,
        bi_y_pels_per_meter: i32,
        bi_clr_used: u32,
        bi_clr_important: u32,
    }
    #[repr(C)]
    struct BitmapInfo {
        bmi_header: BitmapInfoHeader,
        bmi_colors: [u32; 1],
    }
    #[repr(C)]
    struct Msg {
        hwnd: Hwnd,
        message: u32,
        w_param: usize,
        l_param: isize,
        time: u32,
        pt: Point,
    }
    #[repr(C)]
    struct WndClassExW {
        cb_size: u32,
        style: u32,
        lpfn_wnd_proc: unsafe extern "system" fn(Hwnd, u32, usize, isize) -> Lresult,
        cb_cls_extra: i32,
        cb_wnd_extra: i32,
        h_instance: Hinstance,
        h_icon: *mut c_void,
        h_cursor: *mut c_void,
        hbr_background: *mut c_void,
        lpsz_menu_name: *const u16,
        lpsz_class_name: *const u16,
        h_icon_sm: *mut c_void,
    }

    #[link(name = "user32")]
    extern "system" {
        fn GetSystemMetrics(index: i32) -> i32;
        fn RegisterClassExW(wc: *const WndClassExW) -> u16;
        fn CreateWindowExW(
            ex_style: u32,
            class_name: *const u16,
            window_name: *const u16,
            style: u32,
            x: i32,
            y: i32,
            w: i32,
            h: i32,
            parent: Hwnd,
            menu: *mut c_void,
            instance: Hinstance,
            param: *mut c_void,
        ) -> Hwnd;
        fn DefWindowProcW(hwnd: Hwnd, msg: u32, wp: usize, lp: isize) -> Lresult;
        fn ShowWindow(hwnd: Hwnd, cmd: i32) -> i32;
        fn DestroyWindow(hwnd: Hwnd) -> i32;
        fn GetDC(hwnd: Hwnd) -> Hdc;
        fn ReleaseDC(hwnd: Hwnd, hdc: Hdc) -> i32;
        fn UpdateLayeredWindow(
            hwnd: Hwnd,
            hdc_dst: Hdc,
            ppt_dst: *const Point,
            psize: *const Size,
            hdc_src: Hdc,
            ppt_src: *const Point,
            cr_key: u32,
            pblend: *const BlendFunction,
            flags: u32,
        ) -> i32;
        fn PeekMessageW(msg: *mut Msg, hwnd: Hwnd, min: u32, max: u32, remove: u32) -> i32;
        fn TranslateMessage(msg: *const Msg) -> i32;
        fn DispatchMessageW(msg: *const Msg) -> Lresult;
    }

    #[link(name = "gdi32")]
    extern "system" {
        fn CreateCompatibleDC(hdc: Hdc) -> Hdc;
        fn DeleteDC(hdc: Hdc) -> i32;
        fn CreateDIBSection(
            hdc: Hdc,
            pbmi: *const BitmapInfo,
            usage: u32,
            ppv_bits: *mut *mut c_void,
            section: *mut c_void,
            offset: u32,
        ) -> Hbitmap;
        fn SelectObject(hdc: Hdc, obj: *mut c_void) -> *mut c_void;
        fn DeleteObject(obj: *mut c_void) -> i32;
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn GetModuleHandleW(name: *const u16) -> Hinstance;
    }

    unsafe extern "system" fn wnd_proc(hwnd: Hwnd, msg: u32, wp: usize, lp: isize) -> Lresult {
        unsafe { DefWindowProcW(hwnd, msg, wp, lp) }
    }

    fn update_hwnd_with_canvas(hwnd: Hwnd, ox: i32, oy: i32, img: &RgbaImage) {
        let w = img.width() as i32;
        let h = img.height() as i32;
        unsafe {
            let screen_dc = GetDC(std::ptr::null_mut());
            let mem_dc = CreateCompatibleDC(screen_dc);
            let bmi = BitmapInfo {
                bmi_header: BitmapInfoHeader {
                    bi_size: std::mem::size_of::<BitmapInfoHeader>() as u32,
                    bi_width: w,
                    bi_height: -h, // top-down DIB
                    bi_planes: 1,
                    bi_bit_count: 32,
                    bi_compression: BI_RGB,
                    bi_size_image: 0,
                    bi_x_pels_per_meter: 0,
                    bi_y_pels_per_meter: 0,
                    bi_clr_used: 0,
                    bi_clr_important: 0,
                },
                bmi_colors: [0],
            };
            let mut bits: *mut c_void = std::ptr::null_mut();
            let bmp = CreateDIBSection(
                screen_dc,
                &bmi,
                DIB_RGB_COLORS,
                &mut bits,
                std::ptr::null_mut(),
                0,
            );
            if !bmp.is_null() && !bits.is_null() {
                let dst = std::slice::from_raw_parts_mut(bits as *mut u8, (w * h * 4) as usize);
                rgba_to_premul_bgra(img, dst);
                let old = SelectObject(mem_dc, bmp);
                let pt_dst = Point { x: ox, y: oy };
                let sz = Size { cx: w, cy: h };
                let pt_src = Point { x: 0, y: 0 };
                let blend = BlendFunction {
                    blend_op: 0, // AC_SRC_OVER
                    blend_flags: 0,
                    source_constant_alpha: 255,
                    alpha_format: 1, // AC_SRC_ALPHA
                };
                UpdateLayeredWindow(
                    hwnd, screen_dc, &pt_dst, &sz, mem_dc, &pt_src, 0, &blend, ULW_ALPHA,
                );
                SelectObject(mem_dc, old);
                DeleteObject(bmp);
            }
            DeleteDC(mem_dc);
            ReleaseDC(std::ptr::null_mut(), screen_dc);
        }
    }

    pub(super) struct Win32LayeredOverlay {
        tx: Mutex<Option<mpsc::Sender<OverlayMsg>>>,
        alive: Arc<AtomicBool>,
    }

    impl Win32LayeredOverlay {
        pub(super) fn start() -> Result<Arc<dyn LiveOverlayBackend>, String> {
            let (tx, rx) = mpsc::channel::<OverlayMsg>();
            let (ready_tx, ready_rx) = mpsc::channel::<Result<(), String>>();
            let alive = Arc::new(AtomicBool::new(true));
            let alive_bg = Arc::clone(&alive);

            std::thread::Builder::new()
                .name("mused-win32-overlay".to_string())
                .spawn(move || {
                    let class_name: Vec<u16> = "MusedAnnotateOverlay\0".encode_utf16().collect();
                    let title: Vec<u16> = "mused-annotate\0".encode_utf16().collect();
                    let (hwnd, vx, vy, vw, vh) = unsafe {
                        let hinst = GetModuleHandleW(std::ptr::null());
                        let wc = WndClassExW {
                            cb_size: std::mem::size_of::<WndClassExW>() as u32,
                            style: 0,
                            lpfn_wnd_proc: wnd_proc,
                            cb_cls_extra: 0,
                            cb_wnd_extra: 0,
                            h_instance: hinst,
                            h_icon: std::ptr::null_mut(),
                            h_cursor: std::ptr::null_mut(),
                            hbr_background: std::ptr::null_mut(),
                            lpsz_menu_name: std::ptr::null(),
                            lpsz_class_name: class_name.as_ptr(),
                            h_icon_sm: std::ptr::null_mut(),
                        };
                        RegisterClassExW(&wc);
                        let vx = GetSystemMetrics(SM_XVIRTUALSCREEN);
                        let vy = GetSystemMetrics(SM_YVIRTUALSCREEN);
                        let vw = GetSystemMetrics(SM_CXVIRTUALSCREEN).max(1);
                        let vh = GetSystemMetrics(SM_CYVIRTUALSCREEN).max(1);
                        let hwnd = CreateWindowExW(
                            WS_EX_LAYERED
                                | WS_EX_TRANSPARENT
                                | WS_EX_TOPMOST
                                | WS_EX_NOACTIVATE
                                | WS_EX_TOOLWINDOW,
                            class_name.as_ptr(),
                            title.as_ptr(),
                            WS_POPUP,
                            vx,
                            vy,
                            vw,
                            vh,
                            std::ptr::null_mut(),
                            std::ptr::null_mut(),
                            hinst,
                            std::ptr::null_mut(),
                        );
                        (hwnd, vx, vy, vw as u32, vh as u32)
                    };
                    if hwnd.is_null() {
                        let _ = ready_tx.send(Err("CreateWindowExW failed".into()));
                        alive_bg.store(false, Ordering::SeqCst);
                        return;
                    }
                    unsafe {
                        ShowWindow(hwnd, SW_SHOWNOACTIVATE);
                    }
                    let _ = ready_tx.send(Ok(()));

                    let mut expires_at: Option<Instant> = None;
                    let mut cur_origin = (vx, vy);
                    let mut cur_size = (vw, vh);
                    loop {
                        unsafe {
                            let mut msg: Msg = std::mem::zeroed();
                            while PeekMessageW(&mut msg, hwnd, 0, 0, PM_REMOVE) != 0 {
                                TranslateMessage(&msg);
                                DispatchMessageW(&msg);
                            }
                        }
                        match rx.recv_timeout(Duration::from_millis(40)) {
                            Ok(msg) => match drain_latest_overlay(&rx, msg) {
                                OverlayMsg::Quit => break,
                                OverlayMsg::Clear => {
                                    expires_at = None;
                                    let empty = RgbaImage::from_pixel(
                                        cur_size.0,
                                        cur_size.1,
                                        Rgba([0, 0, 0, 0]),
                                    );
                                    update_hwnd_with_canvas(
                                        hwnd,
                                        cur_origin.0,
                                        cur_origin.1,
                                        &empty,
                                    );
                                }
                                OverlayMsg::Render(frame) => {
                                    expires_at = frame.expires_at;
                                    cur_origin = frame.origin;
                                    cur_size = (frame.screen.0.max(1), frame.screen.1.max(1));
                                    let canvas =
                                        render_overlay_canvas(cur_size.0, cur_size.1, &frame);
                                    update_hwnd_with_canvas(
                                        hwnd,
                                        cur_origin.0,
                                        cur_origin.1,
                                        &canvas,
                                    );
                                }
                            },
                            Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            Err(mpsc::RecvTimeoutError::Timeout) => {}
                        }
                        if expires_at.is_some_and(|t| Instant::now() >= t) {
                            expires_at = None;
                            let empty =
                                RgbaImage::from_pixel(cur_size.0, cur_size.1, Rgba([0, 0, 0, 0]));
                            update_hwnd_with_canvas(hwnd, cur_origin.0, cur_origin.1, &empty);
                        }
                    }
                    unsafe {
                        DestroyWindow(hwnd);
                    }
                    alive_bg.store(false, Ordering::SeqCst);
                })
                .map_err(|e| format!("failed spawning Win32 overlay thread: {e}"))?;

            ready_rx
                .recv_timeout(Duration::from_secs(2))
                .map_err(|_| "Win32 overlay startup timed out".to_string())??;

            Ok(Arc::new(Self {
                tx: Mutex::new(Some(tx)),
                alive,
            }))
        }
    }

    impl LiveOverlayBackend for Win32LayeredOverlay {
        fn backend_name(&self) -> &'static str {
            "windows-win32-layered-rust"
        }
        fn is_alive(&self) -> bool {
            self.alive.load(Ordering::SeqCst)
        }
        fn send(&self, msg: OverlayMsg) -> Result<(), String> {
            let guard = self
                .tx
                .lock()
                .map_err(|_| "overlay lock poisoned".to_string())?;
            let Some(ref tx) = *guard else {
                return Err("overlay closed".to_string());
            };
            tx.send(msg)
                .map_err(|e| format!("overlay channel closed: {e}"))
        }
        fn shutdown(&self) {
            if let Ok(mut g) = self.tx.lock() {
                if let Some(tx) = g.take() {
                    let _ = tx.send(OverlayMsg::Quit);
                }
            }
            self.alive.store(false, Ordering::SeqCst);
        }
    }
}

// ---------------------------------------------------------------------------
// macOS: built-in AppKit click-through floating NSWindow displaying our
// exact pure-Rust RGBA image buffer (zero third-party tools/installs)
// ---------------------------------------------------------------------------

#[cfg(target_os = "macos")]
mod macos_overlay {
    use std::collections::BTreeMap;
    use std::io::Write;
    use std::path::PathBuf;
    use std::process::{Child, ChildStdin, Command as StdCommand, Stdio};

    use super::*;

    const MACOS_OVERLAY_JXA: &str = r#"
ObjC.import('AppKit');
ObjC.import('Foundation');

var app = $.NSApplication.sharedApplication;
app.setActivationPolicy($.NSApplicationActivationPolicyAccessory);

var screenFrame = ($.NSScreen.screens.count > 0 ? $.NSScreen.screens.objectAtIndex(0) : $.NSScreen.mainScreen).frame;
var win = $.NSWindow.alloc.initWithContentRectStyleMaskBackingDefer(
  screenFrame, $.NSWindowStyleMaskBorderless, $.NSBackingStoreBuffered, false
);
win.setBackgroundColor($.NSColor.clearColor);
win.setOpaque(false);
win.setHasShadow(false);
win.setIgnoresMouseEvents(true);
win.setLevel(1000);
win.setCollectionBehavior((1 << 0) | (1 << 4) | (1 << 6) | (1 << 8));

var iv = $.NSImageView.alloc.initWithFrame($.NSMakeRect(0, 0, screenFrame.size.width, screenFrame.size.height));
iv.setImageScaling($.NSImageScaleAxesIndependently);
win.setContentView(iv);
win.orderFrontRegardless;

var clearTimer = null;
function cancelTimer() {
  if (clearTimer) { clearTimer.invalidate; clearTimer = null; }
}

var stdinHandle = $.NSFileHandle.fileHandleWithStandardInput;
var buf = '';
$.NSNotificationCenter.defaultCenter.addObserverForNameObjectQueueUsingBlock(
  $.NSFileHandleReadCompletionNotification, stdinHandle, $.NSOperationQueue.mainQueue,
  function(note) {
    var data = note.userInfo.objectForKey($.NSFileHandleNotificationDataItem);
    if (!data || data.length === 0) { app.terminate(null); return; }
    buf += ObjC.unwrap($.NSString.alloc.initWithDataEncoding(data, $.NSUTF8StringEncoding)) || '';
    var lines = buf.split('\n');
    buf = lines.pop();
    for (var i = 0; i < lines.length; i++) {
      var l = lines[i].trim();
      if (!l) continue;
      try {
        var msg = JSON.parse(l);
        if (msg.cmd === 'quit') { cancelTimer(); app.terminate(null); return; }
        if (msg.cmd === 'clear') { cancelTimer(); iv.setImage(null); }
        else if (msg.png_path) {
          cancelTimer();
          var img = $.NSImage.alloc.initWithContentsOfFile($(msg.png_path));
          iv.setImage(img);
          if (msg.ttl_ms && msg.ttl_ms > 0) {
            clearTimer = $.NSTimer.scheduledTimerWithTimeIntervalRepeatsBlock(
              msg.ttl_ms / 1000.0, false, function() { iv.setImage(null); clearTimer = null; }
            );
          }
        }
        win.orderFrontRegardless;
      } catch (e) {}
    }
    stdinHandle.readInBackgroundAndNotify;
  }
);
stdinHandle.readInBackgroundAndNotify;
app.run;
"#;

    struct Inner {
        child: Child,
        stdin: ChildStdin,
        png_path: PathBuf,
    }

    pub(super) struct MacosAppKitOverlay {
        inner: Mutex<Option<Inner>>,
    }

    impl MacosAppKitOverlay {
        pub(super) fn start(
            env: &BTreeMap<String, String>,
        ) -> Result<Arc<dyn LiveOverlayBackend>, String> {
            let mut child = StdCommand::new("osascript")
                .args(["-l", "JavaScript", "-e", MACOS_OVERLAY_JXA])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .envs(env)
                .spawn()
                .map_err(|e| format!("failed spawning macOS AppKit overlay: {e}"))?;
            let stdin = child
                .stdin
                .take()
                .ok_or_else(|| "overlay stdin unavailable".to_string())?;
            let png_path = std::env::temp_dir().join(format!(
                "mused-overlay-{}.png",
                uuid::Uuid::new_v4().simple()
            ));
            Ok(Arc::new(Self {
                inner: Mutex::new(Some(Inner {
                    child,
                    stdin,
                    png_path,
                })),
            }))
        }
    }

    impl LiveOverlayBackend for MacosAppKitOverlay {
        fn backend_name(&self) -> &'static str {
            "macos-appkit-overlay"
        }
        fn is_alive(&self) -> bool {
            self.inner
                .lock()
                .ok()
                .and_then(|mut g| g.as_mut().map(|i| matches!(i.child.try_wait(), Ok(None))))
                .unwrap_or(false)
        }
        fn send(&self, msg: OverlayMsg) -> Result<(), String> {
            let mut g = self
                .inner
                .lock()
                .map_err(|_| "overlay lock poisoned".to_string())?;
            let Some(inner) = g.as_mut() else {
                return Err("overlay closed".to_string());
            };
            let line = match msg {
                OverlayMsg::Quit => "{\"cmd\":\"quit\"}\n".to_string(),
                OverlayMsg::Clear => "{\"cmd\":\"clear\"}\n".to_string(),
                OverlayMsg::Render(frame) => {
                    let canvas = render_overlay_canvas(frame.screen.0, frame.screen.1, &frame);
                    let mut buf = Vec::new();
                    image::DynamicImage::ImageRgba8(canvas)
                        .write_to(&mut Cursor::new(&mut buf), image::ImageFormat::Png)
                        .map_err(|e| format!("encode overlay PNG: {e}"))?;
                    std::fs::write(&inner.png_path, &buf)
                        .map_err(|e| format!("write overlay PNG: {e}"))?;
                    let ttl_ms = frame
                        .expires_at
                        .map(|t| t.saturating_duration_since(Instant::now()).as_millis() as u64)
                        .unwrap_or(0);
                    format!(
                        "{}\n",
                        json!({"png_path": inner.png_path.display().to_string(), "ttl_ms": ttl_ms})
                    )
                }
            };
            inner
                .stdin
                .write_all(line.as_bytes())
                .and_then(|()| inner.stdin.flush())
                .map_err(|e| format!("write macOS overlay stdin: {e}"))
        }
        fn shutdown(&self) {
            if let Ok(mut g) = self.inner.lock() {
                if let Some(mut inner) = g.take() {
                    let _ = inner.stdin.write_all(b"{\"cmd\":\"quit\"}\n");
                    let _ = inner.child.kill();
                    let _ = inner.child.wait();
                    let _ = std::fs::remove_file(&inner.png_path);
                }
            }
        }
    }
}

impl BuiltInDesktop {
    async fn send_to_live_overlay(&self, msg: OverlayMsg) -> Result<&'static str, String> {
        {
            if let Ok(mut guard) = self.annotate.overlay.lock() {
                if let Some(ov) = guard.as_ref() {
                    if ov.is_alive() && ov.send(msg.clone()).is_ok() {
                        return Ok(ov.backend_name());
                    }
                    *guard = None;
                }
            }
        }

        let env = self.desktop_env().await;
        let started: Arc<dyn LiveOverlayBackend> = self
            .lanes
            .run_blocking(DesktopLane::Annotating, move || {
                #[cfg(target_os = "linux")]
                {
                    linux_overlay::WaylandLayerOverlay::start(&env)
                }
                #[cfg(target_os = "macos")]
                {
                    macos_overlay::MacosAppKitOverlay::start(&env)
                }
                #[cfg(target_os = "windows")]
                {
                    let _ = env;
                    windows_overlay::Win32LayeredOverlay::start()
                }
            })
            .await
            .map_err(|e| format!("annotate lane worker failed: {e}"))??;

        let backend = started.backend_name();
        started.send(msg)?;
        if let Ok(mut guard) = self.annotate.overlay.lock() {
            *guard = Some(started);
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        Ok(backend)
    }

    /// Best-effort, zero-wait live click target pulse pushed directly onto the annotating
    /// overlay thread's channel so `computer_use` clicks never wait on the annotating lane.
    pub(crate) async fn flash_live_click_pulse(&self, screen_x: i32, screen_y: i32) {
        let ov = match self.annotate.overlay.lock() {
            Ok(g) => g.as_ref().filter(|o| o.is_alive()).cloned(),
            Err(_) => None,
        };
        let Some(ov) = ov else {
            return;
        };
        let mut items = self.annotate.active_items();
        items.retain(|it| !matches!(it, AnnotationItem::ClickPulse { .. }));
        items.push(AnnotationItem::ClickPulse {
            x: screen_x as f64,
            y: screen_y as f64,
            color: "#22c55e".to_string(),
            label: None,
        });
        let (ox, oy, sw, sh) = self.fast_overlay_screen_geometry();
        let _ = ov.send(OverlayMsg::Render(OverlayFrame {
            origin: (ox, oy),
            screen: (sw, sh),
            items,
            expires_at: self.annotate.expires_at.lock().ok().and_then(|g| *g),
        }));
    }

    /// Zero-subprocess display geometry lookup used by the annotating lane to avoid blocking on
    /// `xrandr`/`osascript`/PowerShell.
    fn fast_overlay_screen_geometry(&self) -> (i32, i32, u32, u32) {
        if let Some(geom) = self.cached_primary_display() {
            return geom;
        }
        if let Some(m) = self.last_mapping() {
            return (m.origin_x, m.origin_y, m.screen_width, m.screen_height);
        }
        (0, 0, 1920, 1080)
    }

    async fn overlay_screen_geometry(&self) -> (i32, i32, u32, u32) {
        if let Some(geom) = self.cached_primary_display() {
            return geom;
        }
        if let Some(m) = self.last_mapping() {
            return (m.origin_x, m.origin_y, m.screen_width, m.screen_height);
        }
        if let Ok(displays) = self.query_displays().await {
            if let Some(d) = displays
                .iter()
                .find(|d| d.primary)
                .or_else(|| displays.first())
            {
                return (d.x, d.y, d.width, d.height);
            }
        }
        (0, 0, 1920, 1080)
    }

    pub(super) async fn tool_annotate(&self, args: &Value) -> Result<McpCallOutput, MusedError> {
        let (mut out, follow_up_shot) = self.tool_annotate_on_lane(args).await?;
        if let Some(shot_args) = follow_up_shot {
            if let Ok(shot) = self.tool_screenshot(&shot_args).await {
                out.text.push('\n');
                out.text.push_str(&shot.text);
                out.media = shot.media;
            }
        }
        Ok(out)
    }

    pub(super) async fn tool_annotate_on_lane(
        &self,
        args: &Value,
    ) -> Result<(McpCallOutput, Option<Value>), MusedError> {
        let op_arg = parse_str_arg(args.get("op").or_else(|| args.get("mode"))).or_else(|| {
            let a = parse_str_arg(args.get("action"));
            if a.as_deref() == Some("annotate") {
                None
            } else {
                a
            }
        });
        let action = AnnotateAction::parse(op_arg.as_deref())?;
        let return_screenshot = parse_bool_forgiving(args.get("return_screenshot"), false);

        match action {
            AnnotateAction::Status => {
                let items = self.annotate.active_items();
                let backend = self.annotate.overlay_backend();
                let report = json!({
                    "live_overlay_running": backend.is_some(),
                    "overlay_backend": backend,
                    "active_items": items.len(),
                    "items": items,
                });
                return Ok((
                    McpCallOutput {
                        text: serde_json::to_string_pretty(&report)
                            .unwrap_or_else(|_| report.to_string()),
                        is_error: false,
                        media: Vec::new(),
                    },
                    None,
                ));
            }
            AnnotateAction::Clear => {
                if let Ok(mut g) = self.annotate.items.lock() {
                    g.clear();
                }
                if let Ok(mut e) = self.annotate.expires_at.lock() {
                    *e = None;
                }
                if self.annotate.has_live_overlay() {
                    let _ = self.send_to_live_overlay(OverlayMsg::Clear).await;
                }
                return Ok((
                    McpCallOutput {
                        text: "Cleared all desktop annotations.".to_string(),
                        is_error: false,
                        media: Vec::new(),
                    },
                    None,
                ));
            }
            AnnotateAction::Hide => {
                if let Ok(mut g) = self.annotate.items.lock() {
                    g.clear();
                }
                if let Ok(mut e) = self.annotate.expires_at.lock() {
                    *e = None;
                }
                if let Ok(mut ov) = self.annotate.overlay.lock() {
                    if let Some(backend) = ov.take() {
                        backend.shutdown();
                    }
                }
                return Ok((
                    McpCallOutput {
                        text: "Closed the live desktop annotation overlay and cleared all annotations."
                            .to_string(),
                        is_error: false,
                        media: Vec::new(),
                    },
                    None,
                ));
            }
            AnnotateAction::Set | AnnotateAction::Add => {}
        }

        let mapping = self.last_mapping();
        let latest_snap = self.observe.latest();
        let parsed = parse_annotation_items(args, mapping, |ref_id| {
            let snap = latest_snap.as_ref()?;
            let el = snap.find(ref_id)?;
            let b = el.bounds?;
            Some([b.x as f64, b.y as f64, b.w as f64, b.h as f64])
        })?;
        if parsed.is_empty() {
            return Err(MusedError::Validation(
                "desktop.annotate (set/add) needs `caption`/`statement` or at least one item in `items` (box, highlight, circle, ellipse, polygon, line, arrow, draw, text, caption, spotlight, checkmark, cross, badge, click_pulse)."
                    .into(),
            ));
        }

        let ttl_secs = parse_f64_forgiving(args.get("ttl_secs"))
            .unwrap_or(0.0)
            .clamp(0.0, MAX_TTL_SECS);
        let expires_at =
            (ttl_secs > 0.0).then(|| Instant::now() + Duration::from_secs_f64(ttl_secs));

        let active = {
            let mut g = self
                .annotate
                .items
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if action == AnnotateAction::Set {
                *g = parsed;
            } else {
                g.extend(parsed);
                if g.len() > MAX_ANNOTATIONS {
                    let drop_n = g.len() - MAX_ANNOTATIONS;
                    g.drain(..drop_n);
                }
            }
            g.clone()
        };
        if let Ok(mut exp) = self.annotate.expires_at.lock() {
            *exp = expires_at;
        }

        let (ox, oy, sw, sh) = self.overlay_screen_geometry().await;
        let overlay_res = self
            .send_to_live_overlay(OverlayMsg::Render(OverlayFrame {
                origin: (ox, oy),
                screen: (sw, sh),
                items: active.clone(),
                expires_at,
            }))
            .await;

        let msg = match &overlay_res {
            Ok(backend) => format!(
                "Rendered {} live desktop annotation(s) via `{backend}` (zero-dependency, click-through, always-on-top{}).",
                active.len(),
                if ttl_secs > 0.0 {
                    format!(", auto-clear in {ttl_secs:.1}s")
                } else {
                    String::new()
                }
            ),
            Err(err) => format!(
                "Stored {} annotation(s) (live overlay unavailable: {err}; annotations composite onto screenshots with `return_screenshot=true`).",
                active.len()
            ),
        };

        let follow_up_shot = if return_screenshot {
            let mut shot_args = json!({});
            if overlay_res.is_err() {
                shot_args["include_annotations"] = json!(true);
            }
            Some(shot_args)
        } else {
            None
        };

        Ok((
            McpCallOutput {
                text: msg,
                is_error: false,
                media: Vec::new(),
            },
            follow_up_shot,
        ))
    }

    pub(crate) fn active_annotations_for_screenshot(&self) -> Vec<AnnotationItem> {
        self.annotate.active_items()
    }
}

/// Validates a `desktop.annotate` step inside `desktop.run_steps`.
pub fn validate_annotate_step(step: &Value) -> Result<(), MusedError> {
    let op = parse_str_arg(step.get("op").or_else(|| step.get("mode")));
    let action = AnnotateAction::parse(op.as_deref())?;
    if matches!(action, AnnotateAction::Set | AnnotateAction::Add) {
        let has_caption =
            parse_str_arg(step.get("caption").or_else(|| step.get("statement"))).is_some();
        let has_items = step
            .get("items")
            .or_else(|| step.get("annotations"))
            .and_then(|v| v.as_array())
            .is_some_and(|a| !a.is_empty());
        if !has_caption && !has_items {
            return Err(MusedError::Validation(
                "annotate step needs `caption`/`statement` or non-empty `items` (or `op: \"clear\"|\"hide\"`)."
                    .into(),
            ));
        }
    }
    Ok(())
}

/// Renders active annotations onto raw image bytes when requested via `include_annotations=true`.
pub fn composite_annotations_on_bytes(
    raw_bytes: &[u8],
    items: &[AnnotationItem],
    origin: (i32, i32),
    screen: (u32, u32),
    opts: &EncodeOptions,
) -> Result<Vec<u8>, String> {
    if items.is_empty() {
        return Ok(raw_bytes.to_vec());
    }
    let mut rgba = image::load_from_memory(raw_bytes)
        .map_err(|e| format!("decode image for annotation compositing: {e}"))?
        .to_rgba8();
    composite_annotations_on_image(&mut rgba, items, origin, screen);
    let mut out = Vec::new();
    let dyn_img = image::DynamicImage::ImageRgba8(rgba);
    if opts.quality == 0 {
        dyn_img
            .write_to(&mut Cursor::new(&mut out), image::ImageFormat::Png)
            .map_err(|e| format!("encode annotated PNG: {e}"))?;
    } else {
        let rgb = dyn_img.to_rgb8();
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut out, opts.quality.clamp(1, 100))
            .encode(
                rgb.as_raw(),
                rgb.width(),
                rgb.height(),
                image::ExtendedColorType::Rgb8,
            )
            .map_err(|e| format!("encode annotated JPEG: {e}"))?;
    }
    Ok(out)
}

#[cfg(test)]
mod drain_tests {
    use super::*;
    use std::sync::mpsc;

    fn frame(n: usize) -> OverlayMsg {
        OverlayMsg::Render(OverlayFrame {
            origin: (0, 0),
            screen: (3840, 2160),
            items: (0..n)
                .map(|_| AnnotationItem::Caption {
                    text: "x".into(),
                    color: "#ffffff".into(),
                    position: "top_left".into(),
                })
                .collect(),
            expires_at: None,
        })
    }

    fn items(msg: &OverlayMsg) -> usize {
        match msg {
            OverlayMsg::Render(f) => f.items.len(),
            _ => usize::MAX,
        }
    }

    #[test]
    fn drain_keeps_only_latest_render() {
        let (tx, rx) = mpsc::channel();
        tx.send(frame(2)).unwrap();
        tx.send(frame(3)).unwrap();
        let first = rx.recv().unwrap();
        assert_eq!(items(&drain_latest_overlay(&rx, frame(1))), 3);
        drop(first);
    }

    #[test]
    fn drain_clear_and_quit_precedence() {
        let (tx, rx) = mpsc::channel();
        tx.send(OverlayMsg::Clear).unwrap();
        assert!(matches!(
            drain_latest_overlay(&rx, frame(1)),
            OverlayMsg::Clear
        ));
        tx.send(frame(9)).unwrap();
        tx.send(OverlayMsg::Quit).unwrap();
        tx.send(frame(10)).unwrap();
        assert!(matches!(
            drain_latest_overlay(&rx, OverlayMsg::Clear),
            OverlayMsg::Quit
        ));
        // Render after Clear wins (latest), empty queue keeps first.
        tx.send(frame(4)).unwrap();
        assert_eq!(items(&drain_latest_overlay(&rx, OverlayMsg::Clear)), 4);
        assert_eq!(items(&drain_latest_overlay(&rx, frame(5))), 5);
    }
}
