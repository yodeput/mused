//! Ignored release bench harness for Linux native region capture
//! (grim `-g` / scrot `-a`) vs full capture + in-process crop.
//!
//! Driven by `scripts/10wh/region-capture.py`, which builds this test
//! binary before and after the change and interleaves runs of both.
//! Only public API present at base 8a51418 is used
//! (`BuiltInDesktop::call_tool("desktop.screenshot", ..)`), so the same
//! file compiles in a base checkout for the "before" binary.
//!
//! Stub backends only: a temp dir is the ONLY PATH entry, containing
//! `xrandr` (fixed layout), `grim` and `scrot` shell stubs that record
//! their argv to a log and copy a fixture PNG to the output path: the
//! region fixture (the exact crop of the full fixture at the requested
//! region) when argv carries `-g`/`-a`, else the full fixture. The
//! failure stub exits 1 on region argv; the scale stub returns a 2x
//! region fixture (HiDPI-style dims mismatch). No live desktop,
//! compositor, or input is touched.
//!
//! Scenarios (env `MUSED_REGION_CAPTURE_SCENARIO`):
//! - `typical-grim-1080p` / `typical-scrot-1080p`: ref-zoom region
//!   250x100 at (800,400) on a 1920x1080 layout, 20 shots.
//! - `extreme-grim-4k`: small region 120x60 on 3840x2160, 20 shots.
//! - `full-frame-control`: no region, 1920x1080, 10 shots.
//! - `failure-fallback`: grim `-g` fails, full succeeds, 10 shots.
//! - `scale-mismatch-fallback`: grim `-g` returns 500x200 for a
//!   250x100 region, 10 shots.
//!
//! JPEG quality cycles per shot so the processed-frame LRU cannot hide
//! the decode/crop/encode work; the checksum covers every shot's media
//! bytes plus the final coordinate mapping and shot metadata, so
//! before/after must produce byte-identical output. Backend argv
//! counts are reported separately (they differ by design).

#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use mused_acp::desktop::BuiltInDesktop;

fn cancel() -> CancellationToken {
    CancellationToken::new()
}

/// Deterministic photo-ish fixture: 4x4-block splitmix noise over a
/// gradient, so PNG size/decode cost resemble a real screenshot more
/// than a smooth gradient does.
fn fixture_image(width: u32, height: u32) -> image::RgbImage {
    image::RgbImage::from_fn(width, height, |x, y| {
        let mut z = u64::from(x / 4) << 32 | u64::from(y / 4);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        image::Rgb([
            ((x % 256) as u8).wrapping_add((z & 0x3f) as u8),
            ((y % 256) as u8).wrapping_add(((z >> 8) & 0x3f) as u8),
            (((x + y) % 256) as u8).wrapping_add(((z >> 16) & 0x3f) as u8),
        ])
    })
}

fn encode_png(img: &image::RgbImage) -> Vec<u8> {
    use image::ImageEncoder;
    let mut buf = Vec::new();
    image::codecs::png::PngEncoder::new_with_quality(
        &mut buf,
        image::codecs::png::CompressionType::Fast,
        image::codecs::png::FilterType::Adaptive,
    )
    .write_image(
        img.as_raw(),
        img.width(),
        img.height(),
        image::ExtendedColorType::Rgb8,
    )
    .expect("encode png fixture");
    buf
}

struct StubBin {
    dir: PathBuf,
    log: PathBuf,
    full_bytes: usize,
    region_bytes: usize,
}

#[derive(Clone, Copy, PartialEq)]
enum RegionMode {
    /// Region argv copies the exact-crop region fixture.
    Exact,
    /// Region argv exits 1 (backend without working region support).
    Fail,
    /// Region argv copies a 2x-scaled region fixture (dims mismatch).
    Scaled,
}

impl StubBin {
    fn create(width: u32, height: u32, region: Option<[i32; 4]>, mode: RegionMode) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let unique = format!(
            "mused-region-stub-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("calls.log");
        let full = fixture_image(width, height);
        let full_png = encode_png(&full);
        let full_fixture = dir.join("full.png");
        std::fs::write(&full_fixture, &full_png).unwrap();
        let (region_fixture, region_bytes) = match region {
            Some([rx, ry, rw, rh]) => {
                let crop =
                    image::imageops::crop_imm(&full, rx as u32, ry as u32, rw as u32, rh as u32)
                        .to_image();
                let crop = if mode == RegionMode::Scaled {
                    image::imageops::resize(
                        &crop,
                        (rw * 2) as u32,
                        (rh * 2) as u32,
                        image::imageops::FilterType::Nearest,
                    )
                } else {
                    crop
                };
                let png = encode_png(&crop);
                let path = dir.join("region.png");
                std::fs::write(&path, &png).unwrap();
                (path, png.len())
            }
            None => (full_fixture.clone(), 0),
        };
        // Stub: record argv, then copy region/full fixture to the last
        // argument (the output path for both grim and scrot argv shapes).
        let stub = |name: &str, flag: &str| -> String {
            let region_action = match mode {
                RegionMode::Fail => "echo 'region unsupported' >&2; exit 1".to_string(),
                _ => format!("/bin/cp '{}' \"$last\"", region_fixture.display()),
            };
            format!(
                "#!/bin/sh\necho \"{name} $*\" >> '{}'\nfor last; do :; done\ncase \" $* \" in *\" {flag} \"*) {region_action} ;; *) /bin/cp '{}' \"$last\" ;; esac\n",
                log.display(),
                full_fixture.display()
            )
        };
        let scripts: Vec<(&str, String)> = vec![
            (
                "xrandr",
                format!(
                    "#!/bin/sh\necho 'DP-1 connected primary {width}x{height}+0+0 527mm x 296mm'\n"
                ),
            ),
            ("grim", stub("grim", "-g")),
            ("scrot", stub("scrot", "-a")),
        ];
        for (name, body) in scripts {
            let p = dir.join(name);
            std::fs::write(&p, body).unwrap();
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        Self {
            dir,
            log,
            full_bytes: full_png.len(),
            region_bytes,
        }
    }

    fn env(&self, wayland: bool) -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        env.insert(
            "DBUS_SESSION_BUS_ADDRESS".to_string(),
            "unix:path=/nonexistent/mused-desktop-test-bus".to_string(),
        );
        env.insert("MUSED_MCP_INHERIT_DESKTOP_ENV".to_string(), "0".to_string());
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
        env
    }

    fn clear_log(&self) {
        let _ = std::fs::remove_file(&self.log);
    }

    /// (region_argv_calls, full_calls, distinct argv shapes sans output path)
    fn counts(&self) -> (usize, usize, Vec<String>) {
        let text = std::fs::read_to_string(&self.log).unwrap_or_default();
        let mut region_calls = 0usize;
        let mut full_calls = 0usize;
        let mut shapes: Vec<String> = Vec::new();
        for line in text.lines() {
            if line.contains(" -g ") || line.contains(" -a ") {
                region_calls += 1;
            } else {
                full_calls += 1;
            }
            // Drop the trailing output-path token (temp dir differs per run).
            let shape = line.rsplit_once(' ').map_or(line, |(head, _)| head);
            if !shapes.iter().any(|s| s == shape) {
                shapes.push(shape.to_string());
            }
        }
        (region_calls, full_calls, shapes)
    }
}

impl Drop for StubBin {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

struct Scenario {
    width: u32,
    height: u32,
    region: Option<[i32; 4]>,
    wayland: bool,
    mode: RegionMode,
    shots: usize,
}

fn scenario(name: &str) -> Scenario {
    match name {
        "typical-grim-1080p" => Scenario {
            width: 1920,
            height: 1080,
            region: Some([800, 400, 250, 100]),
            wayland: true,
            mode: RegionMode::Exact,
            shots: 20,
        },
        "typical-scrot-1080p" => Scenario {
            width: 1920,
            height: 1080,
            region: Some([800, 400, 250, 100]),
            wayland: false,
            mode: RegionMode::Exact,
            shots: 20,
        },
        "extreme-grim-4k" => Scenario {
            width: 3840,
            height: 2160,
            region: Some([3200, 1800, 120, 60]),
            wayland: true,
            mode: RegionMode::Exact,
            shots: 20,
        },
        "full-frame-control" => Scenario {
            width: 1920,
            height: 1080,
            region: None,
            wayland: true,
            mode: RegionMode::Exact,
            shots: 10,
        },
        "failure-fallback" => Scenario {
            width: 1920,
            height: 1080,
            region: Some([800, 400, 250, 100]),
            wayland: true,
            mode: RegionMode::Fail,
            shots: 10,
        },
        "scale-mismatch-fallback" => Scenario {
            width: 1920,
            height: 1080,
            region: Some([800, 400, 250, 100]),
            wayland: true,
            mode: RegionMode::Scaled,
            shots: 10,
        },
        other => panic!("unknown scenario {other}"),
    }
}

#[tokio::test]
#[ignore = "bench harness driven by scripts/10wh/region-capture.py"]
async fn region_capture_bench() {
    assert!(
        std::env::var_os("WAYLAND_DISPLAY").is_none_or(|v| v.is_empty()),
        "bench must run with WAYLAND_DISPLAY unset in process env"
    );
    let name = std::env::var("MUSED_REGION_CAPTURE_SCENARIO")
        .unwrap_or_else(|_| "typical-grim-1080p".to_string());
    let sc = scenario(&name);
    let stub = StubBin::create(sc.width, sc.height, sc.region, sc.mode);
    let env = stub.env(sc.wayland);
    let desktop = BuiltInDesktop::new(Some(&env));

    // Warmup: one full-frame shot (backend/env/display caches), then
    // clear the argv log so counts cover only the timed shots. A region
    // warmup would consume the failure scenario's one region attempt.
    let warm = desktop
        .call_tool("desktop.screenshot", &json!({"quality": 70}), cancel())
        .await
        .expect("warmup screenshot");
    assert!(!warm.is_error, "warmup: {}", warm.text);
    stub.clear_log();

    let mut hash: u64 = 0xcbf29ce484222325;
    let mut mix = |bytes: &[u8]| {
        for b in bytes {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(0x100000001b3);
        }
    };
    let mut errors = 0usize;
    let started = Instant::now();
    for i in 0..sc.shots {
        let mut args = json!({"quality": 70 + (i % 10)});
        if let Some([x, y, w, h]) = sc.region {
            args["region"] = json!([x, y, w, h]);
        }
        match desktop
            .call_tool("desktop.screenshot", &args, cancel())
            .await
        {
            Ok(out) if !out.is_error && out.media.len() == 1 => {
                mix(out.media[0].mime_type.as_bytes());
                mix(out.media[0].data_base64.as_bytes());
            }
            Ok(out) => {
                errors += 1;
                eprintln!("shot {i} error: {}", out.text);
            }
            Err(e) => {
                errors += 1;
                eprintln!("shot {i} failed: {e}");
            }
        }
    }
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    // Final coordinate mapping + shot metadata must match exactly too.
    if let Some(m) = desktop.last_mapping() {
        mix(format!(
            "map {}x{} screen {}x{} origin {},{} scale {:.6},{:.6}",
            m.image_width,
            m.image_height,
            m.screen_width,
            m.screen_height,
            m.origin_x,
            m.origin_y,
            m.scale_x,
            m.scale_y
        )
        .as_bytes());
    }
    if let Some(meta) = desktop.last_screenshot() {
        mix(format!(
            "meta {} {}x{} origin {:?} screen {:?}",
            meta.hash, meta.width, meta.height, meta.origin, meta.screen
        )
        .as_bytes());
    }
    let (region_calls, full_calls, shapes) = stub.counts();
    let result: Value = json!({
        "scenario": name,
        "ms": ms,
        "ms_per_op": ms / sc.shots as f64,
        "iters": sc.shots,
        "errors": errors,
        "checksum": format!("{hash:016x}"),
        "counts": {"region_calls": region_calls, "full_calls": full_calls, "argv": shapes},
        "fixture_bytes": stub.full_bytes,
        "region_fixture_bytes": stub.region_bytes,
    });
    println!("REGION_CAPTURE_JSON {result}");
}
