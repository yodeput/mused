//! Native pure-Rust Wayland foreign-toplevel client for Linux compositors.
//!
//! Speaks the Wayland wire protocol directly over `$XDG_RUNTIME_DIR/$WAYLAND_DISPLAY`
//! with zero external C libraries or crates (100% static-musl compatible):
//! - **COSMIC (`cosmic-comp`)**: `ext_foreign_toplevel_list_v1` + `zcosmic_toplevel_info_v1`
//!   + `zcosmic_toplevel_manager_v1` + `wl_seat`.
//! - **wlroots (Sway, Hyprland, Labwc, Niri, Wayfire)**: `zwlr_foreign_toplevel_manager_v1`
//!   + `wl_seat`.
//!
//! Enables reliable window enumeration, raising/focusing (`unset_minimized` + `activate`),
//! and maximizing on native Wayland windows (including Flatpak browsers like Google Chrome)
//! where X11 `wmctrl` returns empty and AT-SPI trees may be absent.

use std::collections::BTreeMap;

use super::WindowInfo;

/// Extended Wayland window metadata (converted to [`WindowInfo`] for `desktop.list_windows`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaylandWindow {
    pub window_id: String,
    pub app_id: String,
    pub title: String,
    pub focused: bool,
    pub minimized: bool,
    pub maximized: bool,
    pub fullscreen: bool,
    pub bounds: Option<[i32; 4]>,
}

impl WaylandWindow {
    pub fn into_window_info(self) -> WindowInfo {
        WindowInfo {
            window_id: self.window_id,
            title: self.title,
            app: self.app_id,
            focused: self.focused,
            bounds: self.bounds,
        }
    }
}

/// Normalizes an application or window identifier for fuzzy cross-format matching
/// (e.g. `"Google Chrome"`, `"google-chrome"`, `"com.google.Chrome"` all produce `"googlechrome"`,
/// and `"com.system76.CosmicTerm"` produces `"cosmicterm"`).
pub fn normalize_app_key(raw: &str) -> String {
    let lower = raw.trim().to_ascii_lowercase();
    let base = lower.strip_suffix(".desktop").unwrap_or(&lower);
    let stripped = if base.contains('.') {
        let parts: Vec<&str> = base.split('.').filter(|p| !p.is_empty()).collect();
        if parts.len() >= 3
            && matches!(
                parts[0],
                "com" | "org" | "io" | "net" | "dev" | "app" | "me" | "sh"
            )
        {
            if matches!(
                parts[1],
                "system76" | "mozilla" | "gnome" | "kde" | "freedesktop" | "github" | "flatpak"
            ) {
                parts[2..].join(".")
            } else {
                parts[1..].join(".")
            }
        } else {
            base.to_string()
        }
    } else {
        base.to_string()
    };
    stripped
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect()
}

/// Scores how well a window matches `(wid, title, app)` filters (`0` = no match).
/// Higher scores win: exact `window_id` > exact `app_id`/normalized alias > exact `title` >
/// substring on `title`/`app_id`. Non-minimized windows get a small tie-breaker bonus.
pub fn match_window_score(
    win: &WaylandWindow,
    wid: Option<&str>,
    title: Option<&str>,
    app: Option<&str>,
) -> u32 {
    if let Some(target_id) = wid.map(str::trim).filter(|s| !s.is_empty()) {
        if win.window_id == target_id
            || win
                .window_id
                .strip_prefix("wl:")
                .is_some_and(|id| id == target_id)
            || win
                .window_id
                .strip_prefix("wlr:")
                .is_some_and(|id| id == target_id)
        {
            return 1000;
        }
        return 0;
    }

    let w_app = win.app_id.to_lowercase();
    let w_app_norm = normalize_app_key(&win.app_id);
    let w_title = win.title.to_lowercase();
    let w_title_norm = normalize_app_key(&win.title);

    let mut score = 0u32;

    if let Some(q_app) = app.map(str::trim).filter(|s| !s.is_empty()) {
        let qa = q_app.to_lowercase();
        let qa_norm = normalize_app_key(q_app);
        let app_score = if w_app == qa {
            300
        } else if !qa_norm.is_empty() && w_app_norm == qa_norm {
            280
        } else if w_app.ends_with(&format!(".{qa}")) || w_app.contains(&qa) {
            220
        } else if !qa_norm.is_empty() && w_app_norm.contains(&qa_norm) {
            200
        } else if w_title.contains(&qa) || (!qa_norm.is_empty() && w_title_norm.contains(&qa_norm))
        {
            150
        } else {
            return 0;
        };
        score += app_score;
    }

    if let Some(q_title) = title.map(str::trim).filter(|s| !s.is_empty()) {
        let qt = q_title.to_lowercase();
        let qt_norm = normalize_app_key(q_title);
        let title_score = if w_title == qt {
            300
        } else if w_title.contains(&qt) {
            210
        } else if !qt_norm.is_empty() && w_title_norm.contains(&qt_norm) {
            180
        } else if app.is_none()
            && (w_app.contains(&qt) || (!qt_norm.is_empty() && w_app_norm.contains(&qt_norm)))
        {
            140
        } else {
            return 0;
        };
        score += title_score;
    }

    if score > 0 && !win.minimized {
        score += 5;
    }
    score
}

/// Encodes a Wayland string (`u32 len including NUL` + UTF-8 bytes + NUL + 4-byte zero padding).
pub fn pack_wl_string(s: &str) -> Vec<u8> {
    let bytes = s.as_bytes();
    let len_with_nul = bytes.len() + 1;
    let pad = (4 - (len_with_nul % 4)) % 4;
    let mut out = Vec::with_capacity(4 + len_with_nul + pad);
    out.extend_from_slice(&(len_with_nul as u32).to_le_bytes());
    out.extend_from_slice(bytes);
    out.push(0);
    out.resize(out.len() + pad, 0);
    out
}

/// Decodes a Wayland string from `payload[offset..]`, returning `(text, bytes_consumed)`.
pub fn unpack_wl_string(payload: &[u8], offset: usize) -> Option<(String, usize)> {
    if offset + 4 > payload.len() {
        return None;
    }
    let slen = u32::from_le_bytes(payload[offset..offset + 4].try_into().ok()?) as usize;
    let padded = (slen + 3) & !3;
    if offset + 4 + padded > payload.len() {
        return None;
    }
    let raw = if slen > 0 {
        &payload[offset + 4..offset + 4 + slen - 1]
    } else {
        &[]
    };
    Some((String::from_utf8_lossy(raw).into_owned(), 4 + padded))
}

/// Decodes a Wayland `array` of `u32` elements from `payload[offset..]`.
pub fn unpack_wl_u32_array(payload: &[u8], offset: usize) -> Vec<u32> {
    if offset + 4 > payload.len() {
        return Vec::new();
    }
    let byte_len =
        u32::from_le_bytes(payload[offset..offset + 4].try_into().unwrap_or([0; 4])) as usize;
    let start = offset + 4;
    let end = (start + byte_len).min(payload.len());
    payload[start..end]
        .chunks_exact(4)
        .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
        .collect()
}

/// Packs one Wayland wire message (`object_id: u32`, `opcode: u16`, `size: u16`, `payload`).
pub fn pack_wl_message(object_id: u32, opcode: u16, payload: &[u8]) -> Vec<u8> {
    let size = (8 + payload.len()) as u16;
    let mut out = Vec::with_capacity(size as usize);
    out.extend_from_slice(&object_id.to_le_bytes());
    out.extend_from_slice(&opcode.to_le_bytes());
    out.extend_from_slice(&size.to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// Resolves the Wayland display Unix socket path from `env` (falling back to process env).
pub fn resolve_wayland_socket(env: &BTreeMap<String, String>) -> Option<std::path::PathBuf> {
    let display = env
        .get("WAYLAND_DISPLAY")
        .cloned()
        .or_else(|| std::env::var("WAYLAND_DISPLAY").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let path = std::path::PathBuf::from(&display);
    if path.is_absolute() {
        return path.exists().then_some(path);
    }
    let runtime_dir = env
        .get("XDG_RUNTIME_DIR")
        .cloned()
        .or_else(|| std::env::var("XDG_RUNTIME_DIR").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let full = std::path::PathBuf::from(runtime_dir).join(display);
    full.exists().then_some(full)
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::HashMap;
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;
    use std::time::{Duration, Instant};

    use super::*;

    const WL_DISPLAY_ID: u32 = 1;
    const WL_DISPLAY_OP_SYNC: u16 = 0;
    const WL_DISPLAY_OP_GET_REGISTRY: u16 = 1;
    const WL_DISPLAY_EV_ERROR: u16 = 0;
    const WL_REGISTRY_OP_BIND: u16 = 0;
    const WL_REGISTRY_EV_GLOBAL: u16 = 0;
    const WL_CALLBACK_EV_DONE: u16 = 0;

    // COSMIC / ext_foreign_toplevel_list_v1 opcodes
    const EXT_LIST_EV_TOPLEVEL: u16 = 0;
    const EXT_HANDLE_EV_CLOSED: u16 = 0;
    const EXT_HANDLE_EV_TITLE: u16 = 2;
    const EXT_HANDLE_EV_APP_ID: u16 = 3;
    const EXT_HANDLE_EV_IDENTIFIER: u16 = 4;

    const COSMIC_INFO_EV_TOPLEVEL: u16 = 0;
    const COSMIC_HANDLE_EV_CLOSED: u16 = 0;
    const COSMIC_HANDLE_EV_TITLE: u16 = 2;
    const COSMIC_HANDLE_EV_APP_ID: u16 = 3;
    const COSMIC_HANDLE_EV_STATE: u16 = 8;
    const COSMIC_HANDLE_EV_GEOMETRY: u16 = 9;

    const COSMIC_MGR_OP_ACTIVATE: u16 = 2;
    const COSMIC_MGR_OP_SET_MAXIMIZED: u16 = 3;
    const COSMIC_MGR_OP_UNSET_MAXIMIZED: u16 = 4;
    const COSMIC_MGR_OP_UNSET_MINIMIZED: u16 = 6;
    const COSMIC_MGR_OP_SET_FULLSCREEN: u16 = 7;
    const COSMIC_MGR_OP_UNSET_FULLSCREEN: u16 = 8;

    // wlroots zwlr_foreign_toplevel_manager_v1 opcodes
    const WLR_MGR_EV_TOPLEVEL: u16 = 0;
    const WLR_HANDLE_EV_TITLE: u16 = 0;
    const WLR_HANDLE_EV_APP_ID: u16 = 1;
    const WLR_HANDLE_EV_STATE: u16 = 4;
    const WLR_HANDLE_EV_CLOSED: u16 = 6;
    const WLR_HANDLE_OP_SET_MAXIMIZED: u16 = 0;
    const WLR_HANDLE_OP_UNSET_MAXIMIZED: u16 = 1;
    const WLR_HANDLE_OP_UNSET_MINIMIZED: u16 = 3;
    const WLR_HANDLE_OP_ACTIVATE: u16 = 4;
    const WLR_HANDLE_OP_SET_FULLSCREEN: u16 = 7;
    const WLR_HANDLE_OP_UNSET_FULLSCREEN: u16 = 8;

    // Shared toplevel state enum values (identical for cosmic & wlr)
    const STATE_MAXIMIZED: u32 = 0;
    const STATE_MINIMIZED: u32 = 1;
    const STATE_ACTIVATED: u32 = 2;
    const STATE_FULLSCREEN: u32 = 3;

    struct WlClient {
        stream: UnixStream,
        next_id: u32,
        buf: Vec<u8>,
        globals: HashMap<String, (u32, u32)>,
        registry_id: u32,
    }

    impl WlClient {
        fn connect(env: &BTreeMap<String, String>) -> Result<Self, String> {
            let path = resolve_wayland_socket(env)
                .ok_or_else(|| "Wayland socket not found".to_string())?;
            let stream = UnixStream::connect(&path)
                .map_err(|e| format!("failed connecting to {}: {e}", path.display()))?;
            let _ = stream.set_read_timeout(Some(Duration::from_millis(80)));
            let _ = stream.set_write_timeout(Some(Duration::from_millis(200)));

            let mut client = Self {
                stream,
                next_id: 2,
                buf: Vec::with_capacity(8192),
                globals: HashMap::new(),
                registry_id: 0,
            };
            let reg_id = client.alloc_id();
            client.registry_id = reg_id;
            client.send(
                WL_DISPLAY_ID,
                WL_DISPLAY_OP_GET_REGISTRY,
                &reg_id.to_le_bytes(),
            )?;
            let events = client.roundtrip(Duration::from_millis(450))?;
            for (oid, op, payload) in events {
                if oid == reg_id && op == WL_REGISTRY_EV_GLOBAL && payload.len() >= 8 {
                    let name = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                    if let Some((iface, consumed)) = unpack_wl_string(&payload, 4) {
                        let ver_off = 4 + consumed;
                        if ver_off + 4 <= payload.len() {
                            let ver = u32::from_le_bytes(
                                payload[ver_off..ver_off + 4].try_into().unwrap_or([0; 4]),
                            );
                            client.globals.insert(iface, (name, ver));
                        }
                    }
                }
            }
            Ok(client)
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
                .map_err(|e| format!("Wayland write error: {e}"))
        }

        fn bind(&mut self, iface: &str, max_version: u32) -> Result<Option<(u32, u32)>, String> {
            let Some(&(name, ver)) = self.globals.get(iface) else {
                return Ok(None);
            };
            let chosen = ver.min(max_version).max(1);
            let new_id = self.alloc_id();
            let mut payload = Vec::new();
            payload.extend_from_slice(&name.to_le_bytes());
            payload.extend_from_slice(&pack_wl_string(iface));
            payload.extend_from_slice(&chosen.to_le_bytes());
            payload.extend_from_slice(&new_id.to_le_bytes());
            self.send(self.registry_id, WL_REGISTRY_OP_BIND, &payload)?;
            Ok(Some((new_id, chosen)))
        }

        fn roundtrip(&mut self, timeout: Duration) -> Result<Vec<(u32, u16, Vec<u8>)>, String> {
            let cb_id = self.alloc_id();
            self.send(WL_DISPLAY_ID, WL_DISPLAY_OP_SYNC, &cb_id.to_le_bytes())?;
            let _ = self.stream.flush();

            let deadline = Instant::now() + timeout;
            let mut out = Vec::new();
            let mut tmp = [0u8; 8192];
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
                        return Err("corrupt Wayland frame size".to_string());
                    }
                    if cursor + sz > self.buf.len() {
                        break;
                    }
                    let payload = self.buf[cursor + 8..cursor + sz].to_vec();
                    cursor += sz;
                    if oid == WL_DISPLAY_ID && op == WL_DISPLAY_EV_ERROR && payload.len() >= 12 {
                        let err_oid =
                            u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                        let code = u32::from_le_bytes(payload[4..8].try_into().unwrap_or([0; 4]));
                        let msg = unpack_wl_string(&payload, 8)
                            .map(|(s, _)| s)
                            .unwrap_or_default();
                        return Err(format!("Wayland protocol error ({err_oid}/{code}): {msg}"));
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
                    Ok(0) => break,
                    Ok(n) => self.buf.extend_from_slice(&tmp[..n]),
                    Err(e)
                        if matches!(
                            e.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                        ) =>
                    {
                        continue;
                    }
                    Err(e) => return Err(format!("Wayland read error: {e}")),
                }
            }
            Ok(out)
        }
    }

    #[derive(Default)]
    struct RawEntry {
        ext_handle: u32,
        cosmic_handle: Option<u32>,
        wlr_handle: Option<u32>,
        identifier: String,
        app_id: String,
        title: String,
        focused: bool,
        minimized: bool,
        maximized: bool,
        fullscreen: bool,
        bounds: Option<[i32; 4]>,
        closed: bool,
    }

    impl RawEntry {
        fn to_window(&self) -> WaylandWindow {
            let window_id = if !self.identifier.is_empty() {
                format!("wl:{}", self.identifier)
            } else if let Some(h) = self.wlr_handle {
                format!("wlr:{h}")
            } else if let Some(c) = self.cosmic_handle {
                format!("wl:{c}")
            } else {
                format!("wl:{}", self.ext_handle)
            };
            WaylandWindow {
                window_id,
                app_id: self.app_id.clone(),
                title: self.title.clone(),
                focused: self.focused,
                minimized: self.minimized,
                maximized: self.maximized,
                fullscreen: self.fullscreen,
                bounds: self.bounds,
            }
        }

        fn apply_states(&mut self, states: &[u32]) {
            self.maximized = states.contains(&STATE_MAXIMIZED);
            self.minimized = states.contains(&STATE_MINIMIZED);
            self.focused = states.contains(&STATE_ACTIVATED);
            self.fullscreen = states.contains(&STATE_FULLSCREEN);
        }
    }

    enum ToplevelSession {
        Cosmic {
            client: WlClient,
            manager_id: Option<u32>,
            seat_id: Option<u32>,
            entries: Vec<RawEntry>,
        },
        Wlr {
            client: WlClient,
            seat_id: Option<u32>,
            entries: Vec<RawEntry>,
        },
    }

    impl ToplevelSession {
        fn open(env: &BTreeMap<String, String>) -> Result<Self, String> {
            let mut client = WlClient::connect(env)?;

            // Prefer COSMIC (`zcosmic_toplevel_info_v1` v1 + optional `ext_foreign_toplevel_list_v1`
            // for stable identifiers). Binding `zcosmic_toplevel_info_v1` at v1 makes `cosmic-comp`
            // emit every window's live `state` (focused/minimized/maximized/fullscreen), `title`,
            // and `app_id` immediately in one roundtrip (whereas v2/v3 `get_cosmic_toplevel` defers
            // state delivery until a later state change).
            if client.globals.contains_key("zcosmic_toplevel_info_v1") {
                let (info_id, _) = client
                    .bind("zcosmic_toplevel_info_v1", 1)?
                    .ok_or_else(|| "missing zcosmic_toplevel_info_v1".to_string())?;
                let list_id = client
                    .bind("ext_foreign_toplevel_list_v1", 1)?
                    .map(|(id, _)| id);
                let manager_id = client
                    .bind("zcosmic_toplevel_manager_v1", 4)?
                    .map(|(id, _)| id);
                let seat_id = client.bind("wl_seat", 9)?.map(|(id, _)| id);

                let evs = client.roundtrip(Duration::from_millis(450))?;
                let mut by_cosmic: HashMap<u32, RawEntry> = HashMap::new();
                let mut order: Vec<u32> = Vec::new();
                let mut by_ext: HashMap<u32, (String, String, String, bool)> = HashMap::new();
                let mut ext_order: Vec<u32> = Vec::new();

                for (oid, op, payload) in evs {
                    if oid == info_id && op == COSMIC_INFO_EV_TOPLEVEL && payload.len() >= 4 {
                        let cid = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                        order.push(cid);
                        by_cosmic.insert(
                            cid,
                            RawEntry {
                                cosmic_handle: Some(cid),
                                ..Default::default()
                            },
                        );
                    } else if list_id == Some(oid)
                        && op == EXT_LIST_EV_TOPLEVEL
                        && payload.len() >= 4
                    {
                        let hid = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                        ext_order.push(hid);
                        by_ext.insert(hid, (String::new(), String::new(), String::new(), false));
                    } else if let Some(entry) = by_cosmic.get_mut(&oid) {
                        match op {
                            COSMIC_HANDLE_EV_CLOSED => entry.closed = true,
                            COSMIC_HANDLE_EV_TITLE => {
                                if let Some((t, _)) = unpack_wl_string(&payload, 0) {
                                    entry.title = t;
                                }
                            }
                            COSMIC_HANDLE_EV_APP_ID => {
                                if let Some((a, _)) = unpack_wl_string(&payload, 0) {
                                    entry.app_id = a;
                                }
                            }
                            COSMIC_HANDLE_EV_STATE => {
                                let states = unpack_wl_u32_array(&payload, 0);
                                entry.apply_states(&states);
                            }
                            COSMIC_HANDLE_EV_GEOMETRY if payload.len() >= 20 => {
                                let x =
                                    i32::from_le_bytes(payload[4..8].try_into().unwrap_or([0; 4]));
                                let y =
                                    i32::from_le_bytes(payload[8..12].try_into().unwrap_or([0; 4]));
                                let w = i32::from_le_bytes(
                                    payload[12..16].try_into().unwrap_or([0; 4]),
                                );
                                let h = i32::from_le_bytes(
                                    payload[16..20].try_into().unwrap_or([0; 4]),
                                );
                                if w > 0 && h > 0 {
                                    entry.bounds = Some([x, y, w, h]);
                                }
                            }
                            _ => {}
                        }
                    } else if let Some(ext) = by_ext.get_mut(&oid) {
                        match op {
                            EXT_HANDLE_EV_CLOSED => ext.3 = true,
                            EXT_HANDLE_EV_TITLE => {
                                if let Some((t, _)) = unpack_wl_string(&payload, 0) {
                                    ext.0 = t;
                                }
                            }
                            EXT_HANDLE_EV_APP_ID => {
                                if let Some((a, _)) = unpack_wl_string(&payload, 0) {
                                    ext.1 = a;
                                }
                            }
                            EXT_HANDLE_EV_IDENTIFIER => {
                                if let Some((id, _)) = unpack_wl_string(&payload, 0) {
                                    ext.2 = id;
                                }
                            }
                            _ => {}
                        }
                    }
                }

                // Pair stable `ext_foreign_toplevel_list_v1` identifiers onto the matching
                // `zcosmic_toplevel_handle_v1` entries (1-to-1 by app_id + title).
                let mut ext_pool: Vec<(String, String, String)> = ext_order
                    .into_iter()
                    .filter_map(|id| by_ext.remove(&id))
                    .filter(|(_, _, ident, closed)| !*closed && !ident.is_empty())
                    .map(|(title, app_id, ident, _)| (title, app_id, ident))
                    .collect();

                let mut entries: Vec<RawEntry> = order
                    .into_iter()
                    .filter_map(|id| by_cosmic.remove(&id))
                    .filter(|e| !e.closed && (!e.title.is_empty() || !e.app_id.is_empty()))
                    .collect();

                for entry in &mut entries {
                    if let Some(pos) = ext_pool
                        .iter()
                        .position(|(t, a, _)| *a == entry.app_id && *t == entry.title)
                        .or_else(|| ext_pool.iter().position(|(_, a, _)| *a == entry.app_id))
                    {
                        entry.identifier = ext_pool.remove(pos).2;
                    }
                }

                return Ok(ToplevelSession::Cosmic {
                    client,
                    manager_id,
                    seat_id,
                    entries,
                });
            }

            // Read-only `ext_foreign_toplevel_list_v1` fallback (compositors without COSMIC info).
            if client.globals.contains_key("ext_foreign_toplevel_list_v1") {
                let (list_id, _) = client
                    .bind("ext_foreign_toplevel_list_v1", 1)?
                    .ok_or_else(|| "missing ext_foreign_toplevel_list_v1".to_string())?;
                let seat_id = client.bind("wl_seat", 9)?.map(|(id, _)| id);
                let evs1 = client.roundtrip(Duration::from_millis(450))?;
                let mut by_ext: HashMap<u32, RawEntry> = HashMap::new();
                let mut order: Vec<u32> = Vec::new();
                for (oid, op, payload) in evs1 {
                    if oid == list_id && op == EXT_LIST_EV_TOPLEVEL && payload.len() >= 4 {
                        let hid = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                        order.push(hid);
                        by_ext.insert(
                            hid,
                            RawEntry {
                                ext_handle: hid,
                                ..Default::default()
                            },
                        );
                    } else if let Some(entry) = by_ext.get_mut(&oid) {
                        match op {
                            EXT_HANDLE_EV_CLOSED => entry.closed = true,
                            EXT_HANDLE_EV_TITLE => {
                                if let Some((t, _)) = unpack_wl_string(&payload, 0) {
                                    entry.title = t;
                                }
                            }
                            EXT_HANDLE_EV_APP_ID => {
                                if let Some((a, _)) = unpack_wl_string(&payload, 0) {
                                    entry.app_id = a;
                                }
                            }
                            EXT_HANDLE_EV_IDENTIFIER => {
                                if let Some((id, _)) = unpack_wl_string(&payload, 0) {
                                    entry.identifier = id;
                                }
                            }
                            _ => {}
                        }
                    }
                }
                let entries = order
                    .into_iter()
                    .filter_map(|id| by_ext.remove(&id))
                    .filter(|e| !e.closed && (!e.title.is_empty() || !e.app_id.is_empty()))
                    .collect();
                return Ok(ToplevelSession::Cosmic {
                    client,
                    manager_id: None,
                    seat_id,
                    entries,
                });
            }

            // Fallback: wlroots `zwlr_foreign_toplevel_manager_v1`.
            if client
                .globals
                .contains_key("zwlr_foreign_toplevel_manager_v1")
            {
                let (mgr_id, _) = client
                    .bind("zwlr_foreign_toplevel_manager_v1", 3)?
                    .ok_or_else(|| "missing zwlr_foreign_toplevel_manager_v1".to_string())?;
                let seat_id = client.bind("wl_seat", 9)?.map(|(id, _)| id);
                let evs = client.roundtrip(Duration::from_millis(450))?;
                let mut by_wlr: HashMap<u32, RawEntry> = HashMap::new();
                let mut order: Vec<u32> = Vec::new();
                for (oid, op, payload) in evs {
                    if oid == mgr_id && op == WLR_MGR_EV_TOPLEVEL && payload.len() >= 4 {
                        let hid = u32::from_le_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                        order.push(hid);
                        by_wlr.insert(
                            hid,
                            RawEntry {
                                wlr_handle: Some(hid),
                                ..Default::default()
                            },
                        );
                    } else if let Some(entry) = by_wlr.get_mut(&oid) {
                        match op {
                            WLR_HANDLE_EV_TITLE => {
                                if let Some((t, _)) = unpack_wl_string(&payload, 0) {
                                    entry.title = t;
                                }
                            }
                            WLR_HANDLE_EV_APP_ID => {
                                if let Some((a, _)) = unpack_wl_string(&payload, 0) {
                                    entry.app_id = a;
                                }
                            }
                            WLR_HANDLE_EV_STATE => {
                                let states = unpack_wl_u32_array(&payload, 0);
                                entry.apply_states(&states);
                            }
                            WLR_HANDLE_EV_CLOSED => entry.closed = true,
                            _ => {}
                        }
                    }
                }
                let entries = order
                    .into_iter()
                    .filter_map(|id| by_wlr.remove(&id))
                    .filter(|e| !e.closed && (!e.title.is_empty() || !e.app_id.is_empty()))
                    .collect();
                return Ok(ToplevelSession::Wlr {
                    client,
                    seat_id,
                    entries,
                });
            }

            Err("compositor exposes neither ext_foreign_toplevel_list_v1 nor zwlr_foreign_toplevel_manager_v1".to_string())
        }
    }

    pub fn probe_backend(env: &BTreeMap<String, String>) -> Option<&'static str> {
        let client = WlClient::connect(env).ok()?;
        if client.globals.contains_key("ext_foreign_toplevel_list_v1") {
            if client.globals.contains_key("zcosmic_toplevel_manager_v1") {
                return Some("wayland-cosmic-toplevel");
            }
            return Some("wayland-ext-toplevel");
        }
        if client
            .globals
            .contains_key("zwlr_foreign_toplevel_manager_v1")
        {
            return Some("wayland-wlr-toplevel");
        }
        None
    }

    pub fn list_windows(env: &BTreeMap<String, String>) -> Result<Vec<WaylandWindow>, String> {
        let session = ToplevelSession::open(env)?;
        let entries = match session {
            ToplevelSession::Cosmic { entries, .. } | ToplevelSession::Wlr { entries, .. } => {
                entries
            }
        };
        Ok(entries.into_iter().map(|e| e.to_window()).collect())
    }

    pub fn focus_window(
        env: &BTreeMap<String, String>,
        wid: Option<&str>,
        title: Option<&str>,
        app: Option<&str>,
        maximize: Option<bool>,
        fullscreen: Option<bool>,
    ) -> Result<WaylandWindow, String> {
        let session = ToplevelSession::open(env)?;
        match session {
            ToplevelSession::Cosmic {
                mut client,
                manager_id,
                seat_id,
                entries,
            } => {
                let mgr = manager_id.ok_or_else(|| {
                    "compositor does not expose zcosmic_toplevel_manager_v1".to_string()
                })?;
                let seat =
                    seat_id.ok_or_else(|| "compositor does not expose wl_seat".to_string())?;
                let best = entries
                    .iter()
                    .filter_map(|e| {
                        let w = e.to_window();
                        let s = match_window_score(&w, wid, title, app);
                        (s > 0).then_some((s, e, w))
                    })
                    .max_by_key(|(s, _, _)| *s)
                    .ok_or_else(|| {
                        let avail: Vec<String> = entries
                            .iter()
                            .take(8)
                            .map(|e| format!("\"{}\" ({})", e.title, e.app_id))
                            .collect();
                        format!(
                            "no Wayland window matching `{}`. Open windows: {}",
                            wid.or(title).or(app).unwrap_or(""),
                            if avail.is_empty() {
                                "(none)".to_string()
                            } else {
                                avail.join(", ")
                            }
                        )
                    })?;

                let (_, entry, mut win) = best;
                let cid = entry
                    .cosmic_handle
                    .ok_or_else(|| "missing zcosmic_toplevel_handle_v1 for window".to_string())?;
                if entry.minimized {
                    client.send(mgr, COSMIC_MGR_OP_UNSET_MINIMIZED, &cid.to_le_bytes())?;
                }
                let mut act_payload = Vec::with_capacity(8);
                act_payload.extend_from_slice(&cid.to_le_bytes());
                act_payload.extend_from_slice(&seat.to_le_bytes());
                client.send(mgr, COSMIC_MGR_OP_ACTIVATE, &act_payload)?;
                if let Some(max) = maximize {
                    let op = if max {
                        COSMIC_MGR_OP_SET_MAXIMIZED
                    } else {
                        COSMIC_MGR_OP_UNSET_MAXIMIZED
                    };
                    client.send(mgr, op, &cid.to_le_bytes())?;
                    win.maximized = max;
                }
                if let Some(fs) = fullscreen {
                    if fs {
                        let mut p = Vec::with_capacity(8);
                        p.extend_from_slice(&cid.to_le_bytes());
                        p.extend_from_slice(&0u32.to_le_bytes()); // output = null (compositor chooses)
                        client.send(mgr, COSMIC_MGR_OP_SET_FULLSCREEN, &p)?;
                    } else {
                        client.send(mgr, COSMIC_MGR_OP_UNSET_FULLSCREEN, &cid.to_le_bytes())?;
                    }
                    win.fullscreen = fs;
                }
                let _ = client.roundtrip(Duration::from_millis(300));
                win.focused = true;
                win.minimized = false;
                Ok(win)
            }
            ToplevelSession::Wlr {
                mut client,
                seat_id,
                entries,
            } => {
                let seat =
                    seat_id.ok_or_else(|| "compositor does not expose wl_seat".to_string())?;
                let best = entries
                    .iter()
                    .filter_map(|e| {
                        let w = e.to_window();
                        let s = match_window_score(&w, wid, title, app);
                        (s > 0).then_some((s, e, w))
                    })
                    .max_by_key(|(s, _, _)| *s)
                    .ok_or_else(|| {
                        format!(
                            "no Wayland window matching `{}`",
                            wid.or(title).or(app).unwrap_or("")
                        )
                    })?;
                let (_, entry, mut win) = best;
                let hid = entry
                    .wlr_handle
                    .ok_or_else(|| "missing wlr handle".to_string())?;
                if entry.minimized {
                    client.send(hid, WLR_HANDLE_OP_UNSET_MINIMIZED, &[])?;
                }
                client.send(hid, WLR_HANDLE_OP_ACTIVATE, &seat.to_le_bytes())?;
                if let Some(max) = maximize {
                    client.send(
                        hid,
                        if max {
                            WLR_HANDLE_OP_SET_MAXIMIZED
                        } else {
                            WLR_HANDLE_OP_UNSET_MAXIMIZED
                        },
                        &[],
                    )?;
                    win.maximized = max;
                }
                if let Some(fs) = fullscreen {
                    if fs {
                        client.send(hid, WLR_HANDLE_OP_SET_FULLSCREEN, &0u32.to_le_bytes())?;
                    } else {
                        client.send(hid, WLR_HANDLE_OP_UNSET_FULLSCREEN, &[])?;
                    }
                    win.fullscreen = fs;
                }
                let _ = client.roundtrip(Duration::from_millis(300));
                win.focused = true;
                win.minimized = false;
                Ok(win)
            }
        }
    }
}

#[cfg(target_os = "linux")]
pub use linux::{focus_window, list_windows, probe_backend};
