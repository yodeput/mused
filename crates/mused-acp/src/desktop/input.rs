//! Desktop input backends.
//!
//! - **Linux**: a persistent in-process `/dev/uinput` composite virtual device (absolute pointer
//!   with buttons and wheels plus a full evdev keyboard) created once per session, so clicks,
//!   scrolls, keys and typing are a handful of `write(2)` calls instead of a helper process.
//!   `xdotool`, `ydotool` and `wtype` remain as fallbacks when `/dev/uinput` is not writable.
//! - **macOS**: `cliclick` / `osascript` (System Events).
//! - **Windows**: Win32 `mouse_event` / `SendKeys` through PowerShell.
//!
//! Clipboard backends and the clipboard-paste typing fast path live here as well.

#[cfg(target_os = "linux")]
use std::sync::Arc;

use serde_json::Value;

use mused_core::MusedError;

use crate::mcp_bridge::McpCallOutput;

use super::{
    parse_bool_forgiving, parse_f64_forgiving, parse_str_arg, parse_xy_forgiving, BuiltInDesktop,
};

pub const DEFAULT_TYPE_DELAY_MS: u32 = 2;
pub const MAX_DIRECT_TYPE_CHARS: usize = 10_000;
/// In `method: "auto"`, text longer than this is pasted via the clipboard instead of
/// typed keystroke by keystroke (1000 chars at the 4ms pace floor is ~4s of typing;
/// a paste is ~0.3s). Explicit `method: "type"` / `"paste"` are never rerouted.
pub const AUTO_PASTE_MIN_CHARS: usize = 257;

/// Total per-character typing pace: `max(delay_ms, 4ms)` for the whole keystroke
/// (press + hold + release + gap), not per phase. The old uinput path slept the pace
/// twice per character (plus 3ms for shift), so the default cost ~8-11ms/char.
pub fn typing_pace_ms(delay_ms: u32) -> u32 {
    delay_ms.max(4)
}

/// Whether `desktop.type` should take the clipboard-paste route up front.
/// Only `auto` with long text; explicit methods keep their exact old routing.
pub fn typing_auto_paste(method: &str, chars: usize) -> bool {
    method == "auto" && chars >= AUTO_PASTE_MIN_CHARS
}

/// Serializes multi-event input sequences and owns the persistent Linux virtual device.
#[derive(Default)]
pub(crate) struct InputState {
    pub lock: tokio::sync::Mutex<()>,
    #[cfg(target_os = "linux")]
    pub uinput: std::sync::Mutex<Option<Arc<uinput::UinputDevice>>>,
}

// ---------------------------------------------------------------------------
// Evdev key mapping (US layout) and chord parsing — pure data, tested on every platform.
// ---------------------------------------------------------------------------

pub mod keys {
    pub const KEY_ESC: u16 = 1;
    pub const KEY_1: u16 = 2;
    pub const KEY_0: u16 = 11;
    pub const KEY_MINUS: u16 = 12;
    pub const KEY_EQUAL: u16 = 13;
    pub const KEY_BACKSPACE: u16 = 14;
    pub const KEY_TAB: u16 = 15;
    pub const KEY_Q: u16 = 16;
    pub const KEY_P: u16 = 25;
    pub const KEY_A: u16 = 30;
    pub const KEY_Z: u16 = 44;
    pub const KEY_ENTER: u16 = 28;
    pub const KEY_LEFTCTRL: u16 = 29;
    pub const KEY_LEFTSHIFT: u16 = 42;
    pub const KEY_LEFTALT: u16 = 56;
    pub const KEY_SPACE: u16 = 57;
    pub const KEY_CAPSLOCK: u16 = 58;
    pub const KEY_F1: u16 = 59;
    pub const KEY_F10: u16 = 68;
    pub const KEY_F11: u16 = 87;
    pub const KEY_F12: u16 = 88;
    pub const KEY_F13: u16 = 183;
    pub const KEY_KPENTER: u16 = 96;
    pub const KEY_RIGHTCTRL: u16 = 97;
    pub const KEY_SYSRQ: u16 = 99;
    pub const KEY_RIGHTALT: u16 = 100;
    pub const KEY_HOME: u16 = 102;
    pub const KEY_UP: u16 = 103;
    pub const KEY_PAGEUP: u16 = 104;
    pub const KEY_LEFT: u16 = 105;
    pub const KEY_RIGHT: u16 = 106;
    pub const KEY_END: u16 = 107;
    pub const KEY_DOWN: u16 = 108;
    pub const KEY_PAGEDOWN: u16 = 109;
    pub const KEY_INSERT: u16 = 110;
    pub const KEY_DELETE: u16 = 111;
    pub const KEY_PAUSE: u16 = 119;
    pub const KEY_LEFTMETA: u16 = 125;
    pub const KEY_RIGHTMETA: u16 = 126;
    pub const KEY_COMPOSE: u16 = 127;
    pub const KEY_RIGHTSHIFT: u16 = 54;
    pub const KEY_GRAVE: u16 = 41;
    pub const KEY_LEFTBRACE: u16 = 26;
    pub const KEY_RIGHTBRACE: u16 = 27;
    pub const KEY_BACKSLASH: u16 = 43;
    pub const KEY_SEMICOLON: u16 = 39;
    pub const KEY_APOSTROPHE: u16 = 40;
    pub const KEY_COMMA: u16 = 51;
    pub const KEY_DOT: u16 = 52;
    pub const KEY_SLASH: u16 = 53;
    pub const KEY_MAX: u16 = 0x2ff;

    /// Evdev keycodes for `a`..=`z` (QWERTY order; they are not alphabetical).
    pub const LETTER_CODES: [u16; 26] = [
        30, 48, 46, 32, 18, 33, 34, 35, 23, 36, 37, 38, 50, 49, 24, 25, 16, 19, 31, 20, 22, 47, 17,
        45, 21, 44,
    ];

    /// `(keycode, needs_shift)` for a printable ASCII character on a US layout.
    pub const fn evdev_key_for_char(c: char) -> Option<(u16, bool)> {
        if c.is_ascii_lowercase() {
            return Some((LETTER_CODES[c as usize - 'a' as usize], false));
        }
        if c.is_ascii_uppercase() {
            return Some((LETTER_CODES[c as usize - 'A' as usize], true));
        }
        Some(match c {
            '1'..='9' => (KEY_1 + (c as u8 - b'1') as u16, false),
            '0' => (KEY_0, false),
            '!' => (KEY_1, true),
            '@' => (3, true),
            '#' => (4, true),
            '$' => (5, true),
            '%' => (6, true),
            '^' => (7, true),
            '&' => (8, true),
            '*' => (9, true),
            '(' => (10, true),
            ')' => (KEY_0, true),
            ' ' => (KEY_SPACE, false),
            '\n' | '\r' => (KEY_ENTER, false),
            '\t' => (KEY_TAB, false),
            '-' => (KEY_MINUS, false),
            '_' => (KEY_MINUS, true),
            '=' => (KEY_EQUAL, false),
            '+' => (KEY_EQUAL, true),
            '[' => (KEY_LEFTBRACE, false),
            '{' => (KEY_LEFTBRACE, true),
            ']' => (KEY_RIGHTBRACE, false),
            '}' => (KEY_RIGHTBRACE, true),
            '\\' => (KEY_BACKSLASH, false),
            '|' => (KEY_BACKSLASH, true),
            ';' => (KEY_SEMICOLON, false),
            ':' => (KEY_SEMICOLON, true),
            '\'' => (KEY_APOSTROPHE, false),
            '"' => (KEY_APOSTROPHE, true),
            '`' => (KEY_GRAVE, false),
            '~' => (KEY_GRAVE, true),
            ',' => (KEY_COMMA, false),
            '<' => (KEY_COMMA, true),
            '.' => (KEY_DOT, false),
            '>' => (KEY_DOT, true),
            '/' => (KEY_SLASH, false),
            '?' => (KEY_SLASH, true),
            _ => return None,
        })
    }

    const fn f_key(n: u16) -> u16 {
        if n <= 10 {
            KEY_F1 + (n - 1)
        } else if n <= 12 {
            KEY_F11 + (n - 11)
        } else {
            KEY_F13 + (n - 13)
        }
    }

    fn is_modifier(name: &str) -> bool {
        matches!(
            name,
            "ctrl"
                | "control"
                | "alt"
                | "option"
                | "opt"
                | "shift"
                | "super"
                | "meta"
                | "cmd"
                | "command"
                | "win"
                | "windows"
                | "logo"
                | "rightctrl"
                | "rctrl"
                | "rightalt"
                | "ralt"
                | "altgr"
                | "rightshift"
                | "rshift"
                | "rightmeta"
                | "rmeta"
                | "rwin"
        )
    }

    /// Resolves a key token (case-insensitive) into `(keycode, needs_shift)`. Single characters
    /// use the US map; named keys (`Return`, `ctrl`, `Page_Up`, `f5`) use evdev names.
    pub fn evdev_key_by_name(token: &str) -> Option<(u16, bool)> {
        let raw = token.trim().to_ascii_lowercase();
        if raw.chars().count() == 1 {
            return evdev_key_for_char(raw.chars().next()?);
        }
        let t = raw.replace(['_', '-', ' '], "");
        if let Some(n) = t.strip_prefix('f').and_then(|s| s.parse::<u16>().ok()) {
            if (1..=24).contains(&n) {
                return Some((f_key(n), false));
            }
        }
        Some(match t.as_str() {
            "ctrl" | "control" => (KEY_LEFTCTRL, false),
            "alt" | "option" | "opt" => (KEY_LEFTALT, false),
            "shift" => (KEY_LEFTSHIFT, false),
            "super" | "meta" | "cmd" | "command" | "win" | "windows" | "logo" => {
                (KEY_LEFTMETA, false)
            }
            "rightctrl" | "rctrl" => (KEY_RIGHTCTRL, false),
            "rightalt" | "ralt" | "altgr" => (KEY_RIGHTALT, false),
            "rightshift" | "rshift" => (KEY_RIGHTSHIFT, false),
            "rightmeta" | "rmeta" | "rwin" => (KEY_RIGHTMETA, false),
            "enter" | "return" | "ret" => (KEY_ENTER, false),
            "kpenter" => (KEY_KPENTER, false),
            "esc" | "escape" => (KEY_ESC, false),
            "tab" => (KEY_TAB, false),
            "backspace" => (KEY_BACKSPACE, false),
            "del" | "delete" => (KEY_DELETE, false),
            "insert" | "ins" => (KEY_INSERT, false),
            "space" => (KEY_SPACE, false),
            "up" => (KEY_UP, false),
            "down" => (KEY_DOWN, false),
            "left" => (KEY_LEFT, false),
            "right" => (KEY_RIGHT, false),
            "home" => (KEY_HOME, false),
            "end" => (KEY_END, false),
            "pageup" | "pgup" | "prior" => (KEY_PAGEUP, false),
            "pagedown" | "pgdn" | "next" => (KEY_PAGEDOWN, false),
            "capslock" | "caps" => (KEY_CAPSLOCK, false),
            "print" | "prtsc" | "printscreen" | "sysrq" => (KEY_SYSRQ, false),
            "pause" | "break" => (KEY_PAUSE, false),
            "menu" | "contextmenu" | "compose" | "apps" => (KEY_COMPOSE, false),
            "minus" => (KEY_MINUS, false),
            "underscore" => (KEY_MINUS, true),
            "equal" => (KEY_EQUAL, false),
            "plus" => (KEY_EQUAL, true),
            "grave" | "backtick" => (KEY_GRAVE, false),
            "tilde" => (KEY_GRAVE, true),
            "leftbrace" | "bracketleft" => (KEY_LEFTBRACE, false),
            "rightbrace" | "bracketright" => (KEY_RIGHTBRACE, false),
            "backslash" => (KEY_BACKSLASH, false),
            "semicolon" => (KEY_SEMICOLON, false),
            "apostrophe" | "quoteright" => (KEY_APOSTROPHE, false),
            "quotedbl" => (KEY_APOSTROPHE, true),
            "comma" | "less" => (KEY_COMMA, false),
            "period" | "dot" | "greater" => (KEY_DOT, false),
            "slash" | "question" => (KEY_SLASH, false),
            _ => return None,
        })
    }

    /// A parsed key chord: modifiers are held while the main key is tapped.
    #[derive(Debug, Clone, PartialEq, Eq, Default)]
    pub struct KeyChord {
        pub modifiers: Vec<u16>,
        pub key: Option<(u16, bool)>,
    }

    /// Parses `"+`"-joined chords such as `Return`, `ctrl+shift+p`, `ctrl++` (ctrl and plus).
    pub fn parse_key_chord(chord: &str) -> Result<KeyChord, String> {
        let trimmed = chord.trim();
        if trimmed.is_empty() {
            return Err("empty key chord".to_string());
        }
        let normalized = if trimmed == "+" {
            "plus".to_string()
        } else if let Some(prefix) = trimmed.strip_suffix('+') {
            format!("{prefix}plus")
        } else {
            trimmed.to_string()
        };
        let mut modifiers = Vec::new();
        let mut key = None;
        for part in normalized.split('+') {
            let p = part.trim();
            if p.is_empty() {
                continue;
            }
            let (code, shift) = evdev_key_by_name(p).ok_or_else(|| format!("unknown key `{p}`"))?;
            if is_modifier(p) {
                if !modifiers.contains(&code) {
                    modifiers.push(code);
                }
            } else {
                key = Some((code, shift));
            }
        }
        if modifiers.is_empty() && key.is_none() {
            return Err(format!("empty key chord `{chord}`"));
        }
        Ok(KeyChord { modifiers, key })
    }

    /// Whether every character can be typed directly with US evdev keycodes.
    pub fn text_is_typeable(text: &str) -> bool {
        text.chars()
            .all(|c| c == '\n' || c == '\t' || evdev_key_for_char(c).is_some())
    }
}

// ---------------------------------------------------------------------------
// Linux: persistent /dev/uinput composite device
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
pub mod uinput {
    use std::fs::{File, OpenOptions};
    use std::io::{self, Write};
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::io::AsRawFd;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use super::keys::{self, KeyChord};

    pub const UINPUT_MAX_NAME_SIZE: usize = 80;
    pub const EV_SYN: u16 = 0x00;
    pub const EV_KEY: u16 = 0x01;
    pub const EV_REL: u16 = 0x02;
    pub const EV_ABS: u16 = 0x03;
    pub const SYN_REPORT: u16 = 0;
    pub const BTN_LEFT: u16 = 0x110;
    pub const BTN_RIGHT: u16 = 0x111;
    pub const BTN_MIDDLE: u16 = 0x112;
    pub const BTN_SIDE: u16 = 0x113;
    pub const BTN_EXTRA: u16 = 0x114;
    pub const REL_WHEEL: u16 = 0x08;
    pub const REL_HWHEEL: u16 = 0x06;
    pub const ABS_X: u16 = 0x00;
    pub const ABS_Y: u16 = 0x01;
    pub const INPUT_PROP_POINTER: u16 = 0x00;
    pub const BUS_USB: u16 = 0x03;
    pub const ABS_MAX: i32 = 65535;

    #[repr(C)]
    #[derive(Debug, Clone, Copy)]
    pub struct InputAbsinfo {
        pub value: i32,
        pub minimum: i32,
        pub maximum: i32,
        pub fuzz: i32,
        pub flat: i32,
        pub resolution: i32,
    }

    #[repr(C)]
    #[derive(Debug, Clone, Copy)]
    pub struct UinputAbsSetup {
        pub code: u16,
        pub absinfo_pad: u16,
        pub absinfo: InputAbsinfo,
    }

    #[repr(C)]
    #[derive(Debug, Clone, Copy)]
    pub struct InputId {
        pub bustype: u16,
        pub vendor: u16,
        pub product: u16,
        pub version: u16,
    }

    #[repr(C)]
    pub struct UinputUserDevSetup {
        pub id: InputId,
        pub name: [u8; UINPUT_MAX_NAME_SIZE],
        pub ff_effects_max: u32,
    }

    #[repr(C)]
    #[derive(Debug, Clone, Copy)]
    pub struct InputEvent {
        pub time_sec: i64,
        pub time_usec: i64,
        pub kind: u16,
        pub code: u16,
        pub value: i32,
    }

    const _: () = {
        assert!(std::mem::size_of::<UinputUserDevSetup>() == 92);
        assert!(std::mem::size_of::<UinputAbsSetup>() == 28);
        assert!(std::mem::size_of::<InputAbsinfo>() == 24);
        assert!(std::mem::size_of::<InputEvent>() == 24);
        assert!(std::mem::size_of::<InputId>() == 8);
    };

    const fn ioc(dir: u64, typ: u8, nr: u8, size: usize) -> libc::c_ulong {
        ((dir << 30) | ((size as u64) << 16) | ((typ as u64) << 8) | nr as u64) as libc::c_ulong
    }

    pub const UI_SET_EVBIT: libc::c_ulong = ioc(1, b'U', 100, 4);
    pub const UI_SET_KEYBIT: libc::c_ulong = ioc(1, b'U', 101, 4);
    pub const UI_SET_RELBIT: libc::c_ulong = ioc(1, b'U', 102, 4);
    pub const UI_SET_ABSBIT: libc::c_ulong = ioc(1, b'U', 103, 4);
    pub const UI_SET_PROPBIT: libc::c_ulong = ioc(1, b'U', 110, 4);
    pub const UI_DEV_CREATE: libc::c_ulong = ioc(0, b'U', 1, 0);
    pub const UI_DEV_DESTROY: libc::c_ulong = ioc(0, b'U', 2, 0);
    pub const UI_DEV_SETUP: libc::c_ulong =
        ioc(1, b'U', 3, std::mem::size_of::<UinputUserDevSetup>());
    pub const UI_ABS_SETUP: libc::c_ulong = ioc(1, b'U', 4, std::mem::size_of::<UinputAbsSetup>());
    /// `UI_GET_SYSNAME(len)`: reads the kernel input device name (e.g. `input23`).
    pub const UI_GET_SYSNAME: libc::c_ulong = ioc(2, b'U', 44, 48);

    pub const DEVICE_NAME: &str = "mused-virtual-pointer";
    pub const KEYBOARD_DEVICE_NAME: &str = "mused-virtual-keyboard";

    /// Maps one logical coordinate (`v`, relative to the screen origin `base`, across `len`
    /// pixels) onto the 0..=65535 range of a uinput absolute axis.
    pub fn abs_axis(v: i32, base: i32, len: u32) -> i32 {
        let len = len.max(2) as f64;
        (((v - base) as f64) * (ABS_MAX as f64) / (len - 1.0))
            .round()
            .clamp(0.0, ABS_MAX as f64) as i32
    }

    /// Persistent pair of dedicated virtual devices:
    /// - `pointer_fd`: absolute pointer (`ABS_X`/`ABS_Y` 0..=65535, `BTN_LEFT`/`RIGHT`/`MIDDLE`,
    ///   `REL_WHEEL`/`REL_HWHEEL`, without `INPUT_PROP_POINTER` so `libinput` treats it as an
    ///   absolute tablet/pointer rather than a finger-touchpad).
    /// - `keyboard_fd`: dedicated virtual keyboard (`EV_KEY` only), so `udev`/`libinput`
    ///   classifies it cleanly as `ID_INPUT_KEYBOARD`.
    pub struct UinputDevice {
        pointer_fd: File,
        keyboard_fd: File,
        /// `(origin_x, origin_y, width, height)` of the virtual screen in logical pixels.
        pub bounds: (i32, i32, u32, u32),
    }

    impl std::fmt::Debug for UinputDevice {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("UinputDevice")
                .field("bounds", &self.bounds)
                .finish_non_exhaustive()
        }
    }

    fn ioctl_value(
        fd: std::os::unix::io::RawFd,
        req: libc::c_ulong,
        value: libc::c_int,
    ) -> io::Result<()> {
        // SAFETY: `req` is one of the uinput ioctl requests above, all of which take a plain
        // integer argument, and `fd` is a live `/dev/uinput` descriptor owned by this struct.
        let r = unsafe { libc::ioctl(fd, req as _, value) };
        if r < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn ioctl_ptr<T>(
        fd: std::os::unix::io::RawFd,
        req: libc::c_ulong,
        arg: *const T,
    ) -> io::Result<()> {
        // SAFETY: each `req` is paired with the struct type the kernel expects for it.
        let r = unsafe { libc::ioctl(fd, req as _, arg) };
        if r < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    impl UinputDevice {
        /// Whether `/dev/uinput` can be opened for writing right now.
        pub fn is_available() -> bool {
            OpenOptions::new().write(true).open("/dev/uinput").is_ok()
        }

        /// Creates the dedicated pointer and keyboard virtual devices. Call [`Self::settle`]
        /// once afterwards so the compositor attaches both event nodes before the first event.
        pub fn create(bounds: (i32, i32, u32, u32)) -> io::Result<Self> {
            // 1. Dedicated absolute pointer + wheel device (no INPUT_PROP_POINTER, no KEY_*).
            let pointer_fd = OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC)
                .open("/dev/uinput")?;
            let praw = pointer_fd.as_raw_fd();
            for ev in [EV_KEY, EV_REL, EV_ABS] {
                ioctl_value(praw, UI_SET_EVBIT, ev as libc::c_int)?;
            }
            for btn in [BTN_LEFT, BTN_RIGHT, BTN_MIDDLE] {
                ioctl_value(praw, UI_SET_KEYBIT, btn as libc::c_int)?;
            }
            for rel in [REL_WHEEL, REL_HWHEEL] {
                ioctl_value(praw, UI_SET_RELBIT, rel as libc::c_int)?;
            }
            for axis in [ABS_X, ABS_Y] {
                ioctl_value(praw, UI_SET_ABSBIT, axis as libc::c_int)?;
                let abs = UinputAbsSetup {
                    code: axis,
                    absinfo_pad: 0,
                    absinfo: InputAbsinfo {
                        value: 0,
                        minimum: 0,
                        maximum: ABS_MAX,
                        fuzz: 0,
                        flat: 0,
                        resolution: 0,
                    },
                };
                ioctl_ptr(praw, UI_ABS_SETUP, &abs)?;
            }
            let mut pname = [0u8; UINPUT_MAX_NAME_SIZE];
            let pbytes = DEVICE_NAME.as_bytes();
            pname[..pbytes.len().min(UINPUT_MAX_NAME_SIZE - 1)]
                .copy_from_slice(&pbytes[..pbytes.len().min(UINPUT_MAX_NAME_SIZE - 1)]);
            let psetup = UinputUserDevSetup {
                id: InputId {
                    bustype: BUS_USB,
                    vendor: 0x1234,
                    product: 0x5678,
                    version: 1,
                },
                name: pname,
                ff_effects_max: 0,
            };
            ioctl_ptr(praw, UI_DEV_SETUP, &psetup)?;
            ioctl_value(praw, UI_DEV_CREATE, 0)?;

            // 2. Dedicated virtual keyboard device (EV_KEY only).
            let keyboard_fd = match OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC)
                .open("/dev/uinput")
            {
                Ok(f) => f,
                Err(e) => {
                    let _ = ioctl_value(praw, UI_DEV_DESTROY, 0);
                    return Err(e);
                }
            };
            let kraw = keyboard_fd.as_raw_fd();
            let setup_kb = (|| -> io::Result<()> {
                ioctl_value(kraw, UI_SET_EVBIT, EV_KEY as libc::c_int)?;
                for key in 1..=keys::KEY_MAX {
                    ioctl_value(kraw, UI_SET_KEYBIT, key as libc::c_int)?;
                }
                let mut kname = [0u8; UINPUT_MAX_NAME_SIZE];
                let kbytes = KEYBOARD_DEVICE_NAME.as_bytes();
                kname[..kbytes.len().min(UINPUT_MAX_NAME_SIZE - 1)]
                    .copy_from_slice(&kbytes[..kbytes.len().min(UINPUT_MAX_NAME_SIZE - 1)]);
                let ksetup = UinputUserDevSetup {
                    id: InputId {
                        bustype: BUS_USB,
                        vendor: 0x1234,
                        product: 0x5679,
                        version: 1,
                    },
                    name: kname,
                    ff_effects_max: 0,
                };
                ioctl_ptr(kraw, UI_DEV_SETUP, &ksetup)?;
                ioctl_value(kraw, UI_DEV_CREATE, 0)?;
                Ok(())
            })();
            if let Err(e) = setup_kb {
                let _ = ioctl_value(praw, UI_DEV_DESTROY, 0);
                return Err(e);
            }

            Ok(Self {
                pointer_fd,
                keyboard_fd,
                bounds,
            })
        }

        /// Waits until the kernel exposes both event nodes, then gives the compositor time
        /// to open both devices so early clicks and keystrokes are never dropped.
        pub async fn settle(&self) {
            let started = Instant::now();
            let names: Vec<String> = [
                Self::sysname_for(&self.pointer_fd),
                Self::sysname_for(&self.keyboard_fd),
            ]
            .into_iter()
            .flatten()
            .collect();
            if !names.is_empty() {
                while started.elapsed() < Duration::from_millis(500) {
                    let all_exposed = names.iter().all(|sysname| {
                        std::fs::read_dir(format!("/sys/class/input/{sysname}"))
                            .map(|rd| {
                                rd.filter_map(|e| e.ok())
                                    .any(|e| e.file_name().to_string_lossy().starts_with("event"))
                            })
                            .unwrap_or(false)
                    });
                    if all_exposed {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(160)).await;
        }

        fn sysname_for(fd: &File) -> Option<String> {
            let mut buf = [0u8; 48];
            // SAFETY: UI_GET_SYSNAME writes at most 48 bytes into the provided buffer.
            let r = unsafe { libc::ioctl(fd.as_raw_fd(), UI_GET_SYSNAME as _, buf.as_mut_ptr()) };
            if r < 0 {
                return None;
            }
            let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
            String::from_utf8(buf[..end].to_vec()).ok()
        }

        fn emit_on(mut fd: &File, kind: u16, code: u16, value: i32) -> io::Result<()> {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let ev = InputEvent {
                time_sec: now.as_secs() as i64,
                time_usec: now.subsec_micros() as i64,
                kind,
                code,
                value,
            };
            // SAFETY: InputEvent is plain old data without padding.
            let bytes = unsafe {
                std::slice::from_raw_parts(
                    (&ev as *const InputEvent).cast::<u8>(),
                    std::mem::size_of::<InputEvent>(),
                )
            };
            fd.write_all(bytes)
        }

        pub fn emit(&self, kind: u16, code: u16, value: i32) -> io::Result<()> {
            Self::emit_on(&self.pointer_fd, kind, code, value)
        }

        pub fn syn(&self) -> io::Result<()> {
            Self::emit_on(&self.pointer_fd, EV_SYN, SYN_REPORT, 0)
        }

        fn key_emit(&self, code: u16, value: i32) -> io::Result<()> {
            Self::emit_on(&self.keyboard_fd, EV_KEY, code, value)
        }

        fn key_syn(&self) -> io::Result<()> {
            Self::emit_on(&self.keyboard_fd, EV_SYN, SYN_REPORT, 0)
        }

        /// Maps a logical screen coordinate onto the 0..=65535 absolute axis range.
        pub fn to_abs(&self, x: i32, y: i32) -> (i32, i32) {
            let (bx, by, bw, bh) = self.bounds;
            (abs_axis(x, bx, bw), abs_axis(y, by, bh))
        }

        pub fn move_to(&self, x: i32, y: i32) -> io::Result<()> {
            let (ax, ay) = self.to_abs(x, y);
            Self::emit_on(&self.pointer_fd, EV_ABS, ABS_X, ax)?;
            Self::emit_on(&self.pointer_fd, EV_ABS, ABS_Y, ay)?;
            self.syn()
        }

        /// Evdev button code for `"left"` / `"right"` / `"middle"`.
        pub fn button_code(name: &str) -> u16 {
            match name {
                "right" => BTN_RIGHT,
                "middle" => BTN_MIDDLE,
                _ => BTN_LEFT,
            }
        }

        pub fn button(&self, btn: u16, down: bool) -> io::Result<()> {
            Self::emit_on(&self.pointer_fd, EV_KEY, btn, i32::from(down))?;
            self.syn()
        }

        /// Positive notches scroll up / right; negative scroll down / left.
        pub fn wheel(&self, horizontal: bool, notches: i32) -> io::Result<()> {
            for _ in 0..notches.abs() {
                Self::emit_on(
                    &self.pointer_fd,
                    EV_REL,
                    if horizontal { REL_HWHEEL } else { REL_WHEEL },
                    if notches > 0 { 1 } else { -1 },
                )?;
                self.syn()?;
            }
            Ok(())
        }

        pub fn key(&self, code: u16, down: bool) -> io::Result<()> {
            self.key_emit(code, i32::from(down))?;
            self.key_syn()
        }

        /// Presses a chord, releasing every pressed key (also on failure) so modifiers never
        /// stick. Blocks for `delay` between press and release, so run it off the async runtime.
        pub fn press(&self, chord: &KeyChord, delay: Duration) -> io::Result<()> {
            let hold = delay.max(Duration::from_millis(12));
            let mut pressed: Vec<u16> = Vec::new();
            let mut result = Ok(());
            for m in &chord.modifiers {
                if result.is_ok() {
                    result = self.key(*m, true);
                }
                pressed.push(*m);
            }
            if !chord.modifiers.is_empty() {
                std::thread::sleep(Duration::from_millis(8));
            }
            if let Some((code, needs_shift)) = chord.key {
                if needs_shift {
                    if result.is_ok() {
                        result = self.key(keys::KEY_LEFTSHIFT, true);
                    }
                    pressed.push(keys::KEY_LEFTSHIFT);
                    std::thread::sleep(Duration::from_millis(6));
                }
                if result.is_ok() {
                    result = self.key(code, true);
                }
                pressed.push(code);
                if result.is_ok() {
                    std::thread::sleep(hold);
                }
                if result.is_ok() {
                    result = self.key(code, false);
                }
            }
            for code in pressed.iter().rev() {
                let _ = self.key(*code, false);
            }
            result
        }

        /// Types ASCII text as US-layout keystrokes, one press per character. Blocks between
        /// keys, so run it off the async runtime.
        pub fn type_text(&self, text: &str, delay: Duration) -> io::Result<()> {
            // One pace slot per character total: shift+key go down together, the key
            // is held for the slot, then released; the next character starts at once.
            let pace = delay.max(Duration::from_millis(4));
            for ch in text.chars() {
                let Some((code, needs_shift)) = keys::evdev_key_for_char(ch) else {
                    continue;
                };
                let mut result = Ok(());
                if needs_shift {
                    result = self.key(keys::KEY_LEFTSHIFT, true);
                }
                if result.is_ok() {
                    result = self.key(code, true);
                }
                std::thread::sleep(pace);
                let _ = self.key(code, false);
                if needs_shift {
                    let _ = self.key(keys::KEY_LEFTSHIFT, false);
                }
                result?;
            }
            Ok(())
        }

        /// Releases anything that could still be held before the devices disappear.
        fn release_all(&self) {
            for btn in [BTN_LEFT, BTN_RIGHT, BTN_MIDDLE] {
                let _ = Self::emit_on(&self.pointer_fd, EV_KEY, btn, 0);
            }
            let _ = self.syn();
            for code in [
                keys::KEY_LEFTSHIFT,
                keys::KEY_RIGHTSHIFT,
                keys::KEY_LEFTCTRL,
                keys::KEY_RIGHTCTRL,
                keys::KEY_LEFTALT,
                keys::KEY_RIGHTALT,
                keys::KEY_LEFTMETA,
                keys::KEY_RIGHTMETA,
            ] {
                let _ = self.key_emit(code, 0);
            }
            let _ = self.key_syn();
        }
    }

    impl Drop for UinputDevice {
        fn drop(&mut self) {
            self.release_all();
            let _ = ioctl_value(self.pointer_fd.as_raw_fd(), UI_DEV_DESTROY, 0);
            let _ = ioctl_value(self.keyboard_fd.as_raw_fd(), UI_DEV_DESTROY, 0);
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn ioctl_request_numbers_match_kernel_uapi() {
            assert_eq!(UI_SET_EVBIT, 0x40045564);
            assert_eq!(UI_SET_KEYBIT, 0x40045565);
            assert_eq!(UI_SET_RELBIT, 0x40045566);
            assert_eq!(UI_SET_ABSBIT, 0x40045567);
            assert_eq!(UI_SET_PROPBIT, 0x4004556e);
            assert_eq!(UI_DEV_CREATE, 0x5501);
            assert_eq!(UI_DEV_DESTROY, 0x5502);
            assert_eq!(UI_DEV_SETUP, 0x405c5503);
            assert_eq!(UI_ABS_SETUP, 0x401c5504);
            assert_eq!(UI_GET_SYSNAME, 0x8030552c);
        }
    }
}

// ---------------------------------------------------------------------------
// Backend selection plans (pure, so ordering rules are unit-tested on every platform)
// ---------------------------------------------------------------------------

/// Availability of the Linux typing backends.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TypingCaps {
    pub wayland: bool,
    pub uinput: bool,
    pub wtype: bool,
    pub xdotool: bool,
    pub ydotool: bool,
}

impl TypingCaps {
    fn has(&self, backend: &str) -> bool {
        match backend {
            "uinput" => self.uinput,
            "wtype" => self.wtype,
            "xdotool" => self.xdotool,
            "ydotool" => self.ydotool,
            _ => false,
        }
    }
}

/// Ordered typing backends. ASCII text prefers the persistent in-process device on Wayland (no
/// helper process, no terminal paste quirks); non-ASCII text skips it because US evdev keycodes
/// cannot express those characters.
pub fn typing_plan(caps: TypingCaps, ascii: bool) -> Vec<&'static str> {
    let mut order: Vec<&'static str> = if caps.wayland {
        vec!["uinput", "wtype", "xdotool", "ydotool"]
    } else {
        vec!["xdotool", "uinput", "wtype", "ydotool"]
    };
    if !ascii {
        order.retain(|b| *b != "uinput");
    }
    order.into_iter().filter(|b| caps.has(b)).collect()
}

/// Ordered pointer backends: the persistent device first on Wayland, `xdotool` first on X11.
pub fn pointer_plan(
    wayland: bool,
    uinput: bool,
    xdotool: bool,
    ydotool: bool,
) -> Vec<&'static str> {
    let mut plan: Vec<&'static str> = if wayland {
        vec!["uinput", "xdotool", "ydotool"]
    } else {
        vec!["xdotool", "uinput", "ydotool"]
    };
    if !uinput {
        plan.retain(|b| *b != "uinput");
    }
    if !xdotool {
        plan.retain(|b| *b != "xdotool");
    }
    if !ydotool {
        plan.retain(|b| *b != "ydotool");
    }
    plan
}

/// Ordered keyboard backends for key chords.
pub fn key_plan(wayland: bool, uinput: bool, xdotool: bool, ydotool: bool) -> Vec<&'static str> {
    let mut plan: Vec<&'static str> = if wayland {
        vec!["uinput", "ydotool", "xdotool"]
    } else {
        vec!["xdotool", "uinput", "ydotool"]
    };
    if !uinput {
        plan.retain(|b| *b != "uinput");
    }
    if !xdotool {
        plan.retain(|b| *b != "xdotool");
    }
    if !ydotool {
        plan.retain(|b| *b != "ydotool");
    }
    plan
}

// ---------------------------------------------------------------------------
// Tool entry points shared by every platform
// ---------------------------------------------------------------------------

fn is_window_switch_chord(keys: &str) -> bool {
    let lower = keys.trim().to_ascii_lowercase();
    lower.contains("tab")
        && (lower.contains("alt")
            || lower.contains("cmd")
            || lower.contains("super")
            || lower.contains("meta"))
        || lower.starts_with("super+")
        || lower.starts_with("meta+")
        || lower == "super"
}

impl BuiltInDesktop {
    pub(super) async fn tool_click(&self, args: &Value) -> Result<McpCallOutput, MusedError> {
        self.ensure_target_frontmost(false).await;
        self.check_sensitive_frontmost().await?;
        let (x, y) = parse_xy_forgiving(args)?;
        let button = args
            .get("button")
            .and_then(|v| v.as_str())
            .unwrap_or("left")
            .trim()
            .to_ascii_lowercase();
        if !matches!(button.as_str(), "left" | "right" | "middle") {
            return Err(MusedError::Validation(format!(
                "Invalid button '{button}'; expected left, right, or middle."
            )));
        }
        let count = parse_f64_forgiving(args.get("count"))
            .map(|v| (v.round() as u32).clamp(1, 3))
            .unwrap_or(1);
        let space = args.get("coordinate_space").and_then(|v| v.as_str());
        let ((sx, sy), resolved_space) = self.resolve_coordinates(x, y, space);

        self.flash_live_click_pulse(sx, sy).await;
        let _guard = self.input.lock.lock().await;
        self.exec_click(sx, sy, &button, count).await?;
        Ok(McpCallOutput {
            text: format!(
                "Clicked {button} x{count} at screen ({sx}, {sy}) [from {resolved_space} ({x:.0}, {y:.0})]."
            ),
            is_error: false,
            media: Vec::new(),
        })
    }

    pub(super) async fn tool_move(&self, args: &Value) -> Result<McpCallOutput, MusedError> {
        self.check_sensitive_frontmost().await?;
        let (x, y) = parse_xy_forgiving(args)?;
        let space = args.get("coordinate_space").and_then(|v| v.as_str());
        let ((sx, sy), resolved_space) = self.resolve_coordinates(x, y, space);
        let drag_x = parse_f64_forgiving(args.get("drag_to_x"));
        let drag_y = parse_f64_forgiving(args.get("drag_to_y"));
        let button = args
            .get("button")
            .and_then(|v| v.as_str())
            .unwrap_or("left")
            .trim()
            .to_ascii_lowercase();

        let _guard = self.input.lock.lock().await;
        if let (Some(dx), Some(dy)) = (drag_x, drag_y) {
            let ((dsx, dsy), _) = self.resolve_coordinates(dx, dy, space);
            self.exec_drag(sx, sy, dsx, dsy, &button).await?;
            return Ok(McpCallOutput {
                text: format!(
                    "Dragged {button} from screen ({sx}, {sy}) to ({dsx}, {dsy}) [from {resolved_space}]."
                ),
                is_error: false,
                media: Vec::new(),
            });
        }

        self.exec_move(sx, sy).await?;
        Ok(McpCallOutput {
            text: format!(
                "Moved cursor to screen ({sx}, {sy}) [from {resolved_space} ({x:.0}, {y:.0})]."
            ),
            is_error: false,
            media: Vec::new(),
        })
    }

    pub(super) async fn tool_scroll(&self, args: &Value) -> Result<McpCallOutput, MusedError> {
        self.ensure_target_frontmost(false).await;
        self.check_sensitive_frontmost().await?;
        let space = args.get("coordinate_space").and_then(|v| v.as_str());
        let mut at = None;
        if let (Some(x), Some(y)) = (
            parse_f64_forgiving(args.get("x")),
            parse_f64_forgiving(args.get("y")),
        ) {
            let ((sx, sy), _) = self.resolve_coordinates(x, y, space);
            at = Some((sx, sy));
        }
        let direction = args
            .get("direction")
            .and_then(|v| v.as_str())
            .unwrap_or("down")
            .trim()
            .to_ascii_lowercase();
        if !matches!(direction.as_str(), "up" | "down" | "left" | "right") {
            return Err(MusedError::Validation(format!(
                "Invalid scroll direction '{direction}'; expected up, down, left, or right."
            )));
        }
        let amount = parse_f64_forgiving(args.get("amount"))
            .map(|v| (v.round() as u32).clamp(1, 50))
            .unwrap_or(3);

        let _guard = self.input.lock.lock().await;
        self.exec_scroll(&direction, amount, at).await?;
        Ok(McpCallOutput {
            text: format!("Scrolled {direction} by {amount}."),
            is_error: false,
            media: Vec::new(),
        })
    }

    pub(super) async fn tool_key(&self, args: &Value) -> Result<McpCallOutput, MusedError> {
        let keys = args
            .get("keys")
            .or_else(|| args.get("key"))
            .or_else(|| args.get("text"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| MusedError::Validation("Missing required `keys` parameter.".into()))?;
        self.ensure_target_frontmost(is_window_switch_chord(keys))
            .await;
        self.check_sensitive_frontmost().await?;
        let _guard = self.input.lock.lock().await;
        self.exec_key(keys).await?;
        Ok(McpCallOutput {
            text: format!("Pressed key chord `{keys}`."),
            is_error: false,
            media: Vec::new(),
        })
    }

    pub(super) async fn tool_type(&self, args: &Value) -> Result<McpCallOutput, MusedError> {
        self.ensure_target_frontmost(false).await;
        self.check_sensitive_frontmost().await?;
        let text = args
            .get("text")
            .and_then(|v| v.as_str())
            .ok_or_else(|| MusedError::Validation("Missing required `text` parameter.".into()))?;
        if text.len() > MAX_DIRECT_TYPE_CHARS * 4 {
            return Err(MusedError::Validation(format!(
                "`text` is too long ({} bytes); split it into smaller desktop.type calls.",
                text.len()
            )));
        }
        let clear = parse_bool_forgiving(args.get("clear"), false);
        let enter = parse_bool_forgiving(args.get("enter"), false);
        let delay_ms = parse_f64_forgiving(args.get("delay_ms"))
            .map(|v| (v.round() as u32).clamp(0, 200))
            .unwrap_or(DEFAULT_TYPE_DELAY_MS);
        let method = parse_str_arg(args.get("method"))
            .map(|mut m| {
                m.make_ascii_lowercase();
                m
            })
            .unwrap_or_else(|| "auto".to_string());
        if !matches!(method.as_str(), "auto" | "type" | "paste") {
            return Err(MusedError::Validation(format!(
                "Invalid method '{method}'; expected auto, type or paste."
            )));
        }
        let paste_shortcut = parse_str_arg(args.get("paste_shortcut"));
        let _guard = self.input.lock.lock().await;
        if clear {
            self.select_all().await?;
            self.exec_key("BackSpace").await?;
        }
        let via = self
            .type_text(text, &method, paste_shortcut.as_deref(), delay_ms)
            .await?;
        if enter {
            self.exec_key("Return").await?;
        }
        Ok(McpCallOutput {
            text: format!(
                "Typed {} chars{}{} via {via}.",
                text.chars().count(),
                if clear { " (cleared first)" } else { "" },
                if enter { " + Return" } else { "" }
            ),
            is_error: false,
            media: Vec::new(),
        })
    }

    pub(super) async fn tool_clipboard(&self, args: &Value) -> Result<McpCallOutput, MusedError> {
        let action = args
            .get("action")
            .and_then(|v| v.as_str())
            .unwrap_or("read")
            .trim()
            .to_ascii_lowercase();
        match action.as_str() {
            "read" | "get" => {
                let _guard = self.input.lock.lock().await;
                let text = self.clipboard_read().await?;
                Ok(McpCallOutput {
                    text,
                    is_error: false,
                    media: Vec::new(),
                })
            }
            "write" | "set" => {
                let content = args.get("text").and_then(|v| v.as_str()).ok_or_else(|| {
                    MusedError::Validation(
                        "Missing `text` parameter for desktop.clipboard(action=\"write\").".into(),
                    )
                })?;
                let _guard = self.input.lock.lock().await;
                self.clipboard_write(content).await?;
                Ok(McpCallOutput {
                    text: format!("Copied {} chars to clipboard.", content.chars().count()),
                    is_error: false,
                    media: Vec::new(),
                })
            }
            other => Err(MusedError::Validation(format!(
                "Invalid clipboard action '{other}'; expected \"read\" or \"write\"."
            ))),
        }
    }
}

// ---------------------------------------------------------------------------
// Linux
// ---------------------------------------------------------------------------

#[cfg(target_os = "linux")]
mod linux_impl {
    use std::process::Stdio;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::io::AsyncWriteExt;
    use tokio::process::Command;

    use mused_core::MusedError;

    use super::super::BuiltInDesktop;
    use super::keys;
    use super::uinput::UinputDevice;

    impl BuiltInDesktop {
        pub(in super::super) async fn linux_is_wayland(&self) -> bool {
            let env_map = self.desktop_env().await;
            env_map.contains_key("WAYLAND_DISPLAY")
                || std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty())
                || env_map
                    .get("XDG_SESSION_TYPE")
                    .is_some_and(|v| v.eq_ignore_ascii_case("wayland"))
        }

        pub(in super::super) fn linux_ydotool_socket() -> bool {
            std::path::Path::new("/tmp/.ydotool_socket").exists()
                || std::env::var("XDG_RUNTIME_DIR")
                    .ok()
                    .filter(|rt| !rt.is_empty())
                    .is_some_and(|rt| std::path::Path::new(&rt).join(".ydotool_socket").exists())
        }

        async fn linux_virtual_bounds(&self) -> (i32, i32, u32, u32) {
            if let Ok(displays) = self.query_displays().await {
                if !displays.is_empty() {
                    let min_x = displays.iter().map(|d| d.x).min().unwrap_or(0);
                    let min_y = displays.iter().map(|d| d.y).min().unwrap_or(0);
                    let max_x = displays
                        .iter()
                        .map(|d| d.x + d.width as i32)
                        .max()
                        .unwrap_or(1920);
                    let max_y = displays
                        .iter()
                        .map(|d| d.y + d.height as i32)
                        .max()
                        .unwrap_or(1080);
                    let w = (max_x - min_x).max(1) as u32;
                    let h = (max_y - min_y).max(1) as u32;
                    return (min_x, min_y, w, h);
                }
            }
            if let Some(m) = self.last_mapping() {
                return (
                    m.origin_x,
                    m.origin_y,
                    m.screen_width.max(1),
                    m.screen_height.max(1),
                );
            }
            (0, 0, 1920, 1080)
        }

        /// Returns the session's persistent virtual device, creating and settling it on first use.
        pub(in super::super) async fn linux_uinput(&self) -> Option<Arc<UinputDevice>> {
            let existing = self.input.uinput.lock().ok().and_then(|g| g.clone());
            if let Some(dev) = existing {
                return Some(dev);
            }
            if !UinputDevice::is_available() {
                return None;
            }
            let bounds = self.linux_virtual_bounds().await;
            let created = self
                .lanes
                .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                    UinputDevice::create(bounds).map(Arc::new)
                })
                .await
                .ok()?
                .ok()?;
            created.settle().await;
            if let Ok(mut slot) = self.input.uinput.lock() {
                *slot = Some(created.clone());
            }
            Some(created)
        }

        /// Whether the persistent virtual input device is alive in this session.
        pub(in super::super) fn linux_uinput_ready(&self) -> bool {
            self.input
                .uinput
                .lock()
                .map(|g| g.is_some())
                .unwrap_or(false)
        }

        async fn linux_pointer_plan(&self) -> Vec<&'static str> {
            let wayland = self.linux_is_wayland().await;
            super::pointer_plan(
                wayland,
                UinputDevice::is_available(),
                self.bin_exists("xdotool").await,
                self.bin_exists("ydotool").await && Self::linux_ydotool_socket(),
            )
        }

        async fn linux_key_plan(&self) -> Vec<&'static str> {
            let wayland = self.linux_is_wayland().await;
            super::key_plan(
                wayland,
                UinputDevice::is_available(),
                self.bin_exists("xdotool").await,
                self.bin_exists("ydotool").await && Self::linux_ydotool_socket(),
            )
        }

        async fn linux_typing_caps(&self) -> super::TypingCaps {
            let wayland = self.linux_is_wayland().await;
            let xdotool = self.bin_exists("xdotool").await;
            let ydotool = self.bin_exists("ydotool").await && Self::linux_ydotool_socket();
            // Probe wtype only on Wayland; it is useless on X11.
            let wtype = wayland && self.bin_exists("wtype").await;
            super::TypingCaps {
                wayland,
                uinput: UinputDevice::is_available(),
                wtype,
                xdotool,
                ydotool,
            }
        }

        pub(in super::super) async fn exec_click(
            &self,
            sx: i32,
            sy: i32,
            button: &str,
            count: u32,
        ) -> Result<(), MusedError> {
            for backend in self.linux_pointer_plan().await {
                match backend {
                    "uinput" => {
                        let Some(dev) = self.linux_uinput().await else {
                            continue;
                        };
                        let btn = match button {
                            "right" => UinputDevice::button_code("right"),
                            "middle" => UinputDevice::button_code("middle"),
                            _ => UinputDevice::button_code("left"),
                        };
                        let res = self
                            .lanes
                            .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                                dev.move_to(sx, sy)?;
                                std::thread::sleep(Duration::from_millis(25));
                                for _ in 0..count {
                                    dev.button(btn, true)?;
                                    std::thread::sleep(Duration::from_millis(35));
                                    dev.button(btn, false)?;
                                    std::thread::sleep(Duration::from_millis(50));
                                }
                                Ok::<(), std::io::Error>(())
                            })
                            .await
                            .map_err(|e| {
                                MusedError::Validation(format!("uinput click task failed: {e}"))
                            })?;
                        match res {
                            Ok(()) => return Ok(()),
                            Err(e) => {
                                tracing::debug!("uinput click failed: {e}");
                                continue;
                            }
                        }
                    }
                    "xdotool" | "ydotool" => {
                        let clicked = if backend == "xdotool" {
                            self.xdotool_click(sx, sy, button, count).await
                        } else {
                            self.ydotool_click(sx, sy, button, count).await
                        };
                        if clicked {
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
            Err(MusedError::Validation(
                "No Linux pointer input backend ready. Grant rw access to `/dev/uinput` (Wayland) or install `xdotool` (X11/XWayland)."
                    .into(),
            ))
        }

        async fn ydotool_click(&self, sx: i32, sy: i32, button: &str, count: u32) -> bool {
            let moved = self
                .run_cmd(
                    "ydotool",
                    &["mousemove", "-a", &sx.to_string(), &sy.to_string()],
                    None,
                    Duration::from_secs(4),
                )
                .await
                .map(|(ok, _, _)| ok)
                .unwrap_or(false);
            if !moved {
                return false;
            }
            let code = match button {
                "right" => "0xC1",
                "middle" => "0xC2",
                _ => "0xC0",
            };
            (0..count).all(|_| {
                futures_util::FutureExt::now_or_never(async {
                    self.run_cmd("ydotool", &["click", code], None, Duration::from_secs(4))
                        .await
                        .map(|(ok, _, _)| ok)
                        .unwrap_or(false)
                })
                .unwrap_or(false)
            })
        }

        async fn xdotool_click(&self, sx: i32, sy: i32, button: &str, count: u32) -> bool {
            let btn = match button {
                "right" => "3",
                "middle" => "2",
                _ => "1",
            };
            self.run_cmd(
                "xdotool",
                &[
                    "mousemove",
                    "--sync",
                    &sx.to_string(),
                    &sy.to_string(),
                    "click",
                    "--repeat",
                    &count.to_string(),
                    "--delay",
                    "60",
                    btn,
                ],
                None,
                Duration::from_secs(6),
            )
            .await
            .is_ok_and(|(ok, _, _)| ok)
        }

        pub(in super::super) async fn exec_move(&self, sx: i32, sy: i32) -> Result<(), MusedError> {
            for backend in self.linux_pointer_plan().await {
                match backend {
                    "uinput" => {
                        let Some(dev) = self.linux_uinput().await else {
                            continue;
                        };
                        let moved = self
                            .lanes
                            .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                                dev.move_to(sx, sy)
                            })
                            .await
                            .map_err(|e| {
                                MusedError::Validation(format!("uinput move task failed: {e}"))
                            })?;
                        match moved {
                            Ok(()) => return Ok(()),
                            Err(e) => {
                                tracing::debug!("uinput move failed: {e}");
                                continue;
                            }
                        }
                    }
                    "xdotool" => {
                        let (ok, _, _) = self
                            .run_cmd(
                                "xdotool",
                                &["mousemove", "--sync", &sx.to_string(), &sy.to_string()],
                                None,
                                Duration::from_secs(5),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok(());
                        }
                    }
                    "ydotool" => {
                        let (ok, _, _) = self
                            .run_cmd(
                                "ydotool",
                                &["mousemove", "-a", &sx.to_string(), &sy.to_string()],
                                None,
                                Duration::from_secs(5),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
            Err(MusedError::Validation(
                "No Linux pointer input backend ready. Grant rw access to `/dev/uinput` (Wayland) or install `xdotool` (X11/XWayland)."
                    .into(),
            ))
        }

        pub(in super::super) async fn exec_drag(
            &self,
            sx: i32,
            sy: i32,
            dsx: i32,
            dsy: i32,
            button: &str,
        ) -> Result<(), MusedError> {
            for backend in self.linux_pointer_plan().await {
                match backend {
                    "uinput" => {
                        let Some(dev) = self.linux_uinput().await else {
                            continue;
                        };
                        let btn = UinputDevice::button_code(button);
                        let res = self
                            .lanes
                            .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                                dev.move_to(sx, sy)?;
                                std::thread::sleep(Duration::from_millis(40));
                                dev.button(btn, true)?;
                                std::thread::sleep(Duration::from_millis(50));
                                let steps = 8;
                                for i in 1..=steps {
                                    let t = i as f64 / steps as f64;
                                    let ix = sx as f64 + (dsx - sx) as f64 * t;
                                    let iy = sy as f64 + (dsy - sy) as f64 * t;
                                    dev.move_to(ix.round() as i32, iy.round() as i32)?;
                                    std::thread::sleep(Duration::from_millis(15));
                                }
                                dev.button(btn, false)?;
                                Ok::<(), std::io::Error>(())
                            })
                            .await
                            .map_err(|e| {
                                MusedError::Validation(format!("uinput drag task failed: {e}"))
                            })?;
                        match res {
                            Ok(()) => return Ok(()),
                            Err(e) => {
                                tracing::debug!("uinput drag failed: {e}");
                                continue;
                            }
                        }
                    }
                    "xdotool" => {
                        let btn = match button {
                            "right" => "3",
                            "middle" => "2",
                            _ => "1",
                        };
                        let (ok, _, _) = self
                            .run_cmd(
                                "xdotool",
                                &[
                                    "mousemove",
                                    "--sync",
                                    &sx.to_string(),
                                    &sy.to_string(),
                                    "mousedown",
                                    btn,
                                    "sleep",
                                    "0.05",
                                    "mousemove",
                                    "--sync",
                                    &dsx.to_string(),
                                    &dsy.to_string(),
                                    "sleep",
                                    "0.05",
                                    "mouseup",
                                    btn,
                                ],
                                None,
                                Duration::from_secs(8),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok(());
                        }
                    }
                    "ydotool" => {
                        let code = match button {
                            "right" => "0xC1",
                            "middle" => "0xC2",
                            _ => "0xC0",
                        };
                        let steps: [(&str, Vec<String>); 4] = [
                            (
                                "mousemove",
                                vec!["-a".into(), sx.to_string(), sy.to_string()],
                            ),
                            ("mousedown", vec![code.into()]),
                            (
                                "mousemove",
                                vec!["-a".into(), dsx.to_string(), dsy.to_string()],
                            ),
                            ("mouseup", vec![code.into()]),
                        ];
                        let mut ok_all = true;
                        for (sub, args) in steps {
                            let mut argv: Vec<&str> = vec![sub];
                            argv.extend(args.iter().map(String::as_str));
                            if !self
                                .run_cmd("ydotool", &argv, None, Duration::from_secs(4))
                                .await
                                .is_ok_and(|(ok, _, _)| ok)
                            {
                                ok_all = false;
                                break;
                            }
                        }
                        if ok_all {
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
            Err(MusedError::Validation(
                "No Linux pointer input backend ready. Grant rw access to `/dev/uinput` (Wayland) or install `xdotool` (X11/XWayland)."
                    .into(),
            ))
        }

        pub(in super::super) async fn exec_scroll(
            &self,
            direction: &str,
            amount: u32,
            at: Option<(i32, i32)>,
        ) -> Result<(), MusedError> {
            for backend in self.linux_pointer_plan().await {
                match backend {
                    "uinput" => {
                        let Some(dev) = self.linux_uinput().await else {
                            continue;
                        };
                        let horizontal = matches!(direction, "left" | "right");
                        let positive = matches!(direction, "up" | "right");
                        let notches = if positive {
                            amount as i32
                        } else {
                            -(amount as i32)
                        };
                        let res = self
                            .lanes
                            .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                                if let Some((x, y)) = at {
                                    dev.move_to(x, y)?;
                                    std::thread::sleep(Duration::from_millis(25));
                                }
                                dev.wheel(horizontal, notches)
                            })
                            .await
                            .map_err(|e| {
                                MusedError::Validation(format!("uinput scroll task failed: {e}"))
                            })?;
                        match res {
                            Ok(()) => return Ok(()),
                            Err(e) => {
                                tracing::debug!("uinput scroll failed: {e}");
                                continue;
                            }
                        }
                    }
                    "xdotool" => {
                        if let Some((x, y)) = at {
                            self.exec_move(x, y).await?;
                        }
                        let btn = match direction {
                            "up" => "4",
                            "down" => "5",
                            "left" => "6",
                            _ => "7",
                        };
                        let (ok, _, _) = self
                            .run_cmd(
                                "xdotool",
                                &[
                                    "click",
                                    "--repeat",
                                    &amount.to_string(),
                                    "--delay",
                                    "30",
                                    btn,
                                ],
                                None,
                                Duration::from_secs(6),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
            Err(MusedError::Validation(
                "No Linux scroll backend ready. Grant rw access to `/dev/uinput` (Wayland) or install `xdotool` (X11/XWayland)."
                    .into(),
            ))
        }

        pub(in super::super) async fn exec_key(&self, keys_str: &str) -> Result<(), MusedError> {
            let plan = self.linux_key_plan().await;
            let chord = keys::parse_key_chord(keys_str);
            for backend in plan {
                match backend {
                    "uinput" => {
                        let Ok(chord) = &chord else {
                            continue;
                        };
                        let Some(dev) = self.linux_uinput().await else {
                            continue;
                        };
                        let chord = chord.clone();
                        let res = self
                            .lanes
                            .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                                dev.press(&chord, Duration::from_millis(4))
                            })
                            .await
                            .map_err(|e| {
                                MusedError::Validation(format!("uinput key task failed: {e}"))
                            })?;
                        match res {
                            Ok(()) => return Ok(()),
                            Err(e) => {
                                tracing::debug!("uinput key failed: {e}");
                                continue;
                            }
                        }
                    }
                    "ydotool" => {
                        let normalized = normalize_ydotool_keys(keys_str);
                        let (ok, _, _) = self
                            .run_cmd(
                                "ydotool",
                                &["key", "--delay", "180", &normalized],
                                None,
                                Duration::from_secs(6),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok(());
                        }
                    }
                    "xdotool" => {
                        let normalized = normalize_xdotool_keys(keys_str);
                        let (ok, _, _) = self
                            .run_cmd(
                                "xdotool",
                                &["key", "--clearmodifiers", &normalized],
                                None,
                                Duration::from_secs(6),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok(());
                        }
                    }
                    _ => {}
                }
            }
            Err(MusedError::Validation(match &chord {
                Err(e) => format!("Cannot press key chord: {e}."),
                Ok(_) => {
                    "No keyboard input backend ready. Grant rw access to `/dev/uinput` (Wayland) or install `xdotool` (X11/XWayland)."
                        .to_string()
                }
            }))
        }

        pub(in super::super) async fn select_all(&self) -> Result<(), MusedError> {
            self.exec_key("ctrl+a").await
        }

        /// Types `text` with the requested method; returns a short description of the path used.
        pub(in super::super) async fn type_text(
            &self,
            text: &str,
            method: &str,
            paste_shortcut: Option<&str>,
            delay_ms: u32,
        ) -> Result<String, MusedError> {
            if method == "paste" {
                return self.clipboard_paste(text, paste_shortcut).await;
            }
            if super::typing_auto_paste(method, text.chars().count()) {
                match self.clipboard_paste(text, paste_shortcut).await {
                    Ok(via) => return Ok(via),
                    Err(e) => tracing::debug!("auto paste failed, typing instead: {e}"),
                }
            }
            let caps = self.linux_typing_caps().await;
            let typeable = keys::text_is_typeable(text);
            let plan = super::typing_plan(caps, typeable);
            if method == "type" && !typeable && plan.is_empty() {
                return Err(MusedError::Validation(
                    "Text contains characters that US keycodes cannot type and no Unicode-capable typing tool (wtype/xdotool) is installed; use method=\"paste\"."
                        .into(),
                ));
            }
            for backend in plan {
                match backend {
                    "uinput" => {
                        let Some(dev) = self.linux_uinput().await else {
                            continue;
                        };
                        let text = text.to_string();
                        let delay = Duration::from_millis(delay_ms as u64);
                        let res = self
                            .lanes
                            .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                                dev.type_text(&text, delay)
                            })
                            .await
                            .map_err(|e| {
                                MusedError::Validation(format!("uinput typing task failed: {e}"))
                            })?;
                        match res {
                            Ok(()) => {
                                return Ok(format!("uinput keystrokes ({delay_ms}ms/key)"));
                            }
                            Err(e) => {
                                return Err(MusedError::Validation(format!(
                                    "uinput typing failed after partial input: {e}"
                                )));
                            }
                        }
                    }
                    "wtype" => {
                        let (ok, _, err) = self
                            .run_cmd("wtype", &["--", text], None, Duration::from_secs(15))
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok("wtype".to_string());
                        }
                        tracing::debug!("wtype failed: {}", err.trim());
                    }
                    "xdotool" => {
                        let d = super::typing_pace_ms(delay_ms).to_string();
                        let (ok, _, err) = self
                            .run_cmd(
                                "xdotool",
                                &["type", "--clearmodifiers", "--delay", &d, "--", text],
                                None,
                                Duration::from_secs(15),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok("xdotool type".to_string());
                        }
                        tracing::debug!("xdotool type failed: {}", err.trim());
                    }
                    "ydotool" => {
                        let d = super::typing_pace_ms(delay_ms).to_string();
                        let (ok, _, err) = self
                            .run_cmd(
                                "ydotool",
                                &["type", "--delay", &d, "--key-delay", "0", "--file", "-"],
                                Some(text.as_bytes()),
                                Duration::from_secs(15),
                            )
                            .await
                            .map_err(MusedError::Validation)?;
                        if ok {
                            return Ok("ydotool type".to_string());
                        }
                        tracing::debug!("ydotool type failed: {}", err.trim());
                    }
                    _ => {}
                }
            }
            if method == "auto" {
                return self.clipboard_paste(text, paste_shortcut).await;
            }
            Err(MusedError::Validation(
                "No typing backend available. Install `ydotool` / `wtype` (Wayland) or `xdotool` (X11/XWayland), or use method=\"paste\"."
                    .into(),
            ))
        }

        pub(in super::super) async fn clipboard_read(&self) -> Result<String, MusedError> {
            let env_map = self.desktop_env().await;
            let is_wayland = env_map.contains_key("WAYLAND_DISPLAY")
                || std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty());
            if is_wayland && self.bin_exists("wl-paste").await {
                let (ok, out, err) = self
                    .run_cmd("wl-paste", &["--no-newline"], None, Duration::from_secs(4))
                    .await
                    .map_err(MusedError::Validation)?;
                if ok {
                    return Ok(out);
                }
                if err.to_ascii_lowercase().contains("nothing is copied") {
                    return Ok(String::new());
                }
                return Err(MusedError::Validation(format!(
                    "wl-paste failed: {}",
                    err.trim()
                )));
            }
            for (program, args) in [
                ("xclip", vec!["-o", "-selection", "clipboard"]),
                ("xsel", vec!["--clipboard", "--output"]),
            ] {
                if self.bin_exists(program).await {
                    let (ok, out, err) = self
                        .run_cmd(program, &args, None, Duration::from_secs(4))
                        .await
                        .map_err(MusedError::Validation)?;
                    if ok {
                        return Ok(out);
                    }
                    return Err(MusedError::Validation(format!(
                        "{program} failed: {}",
                        err.trim()
                    )));
                }
            }
            Err(MusedError::Validation(
                "No clipboard utility found. Install `wl-clipboard` (Wayland) or `xclip`/`xsel` (X11)."
                    .into(),
            ))
        }

        /// Hands the clipboard to a background owner process (`wl-copy --foreground`, `xclip -i`,
        /// `xsel`) and returns without waiting for it: these tools must keep running to serve
        /// the selection, so awaiting their exit would block until the clipboard changes.
        pub(in super::super) async fn clipboard_write_detached(
            &self,
            content: &str,
        ) -> Result<(), MusedError> {
            let env_map = self.desktop_env().await;
            let is_wayland = env_map.contains_key("WAYLAND_DISPLAY")
                || std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty());
            let (program, args): (&str, Vec<&str>) = if is_wayland
                && self.bin_exists("wl-copy").await
            {
                ("wl-copy", vec!["--foreground"])
            } else if self.bin_exists("xclip").await {
                ("xclip", vec!["-selection", "clipboard", "-i"])
            } else if self.bin_exists("xsel").await {
                ("xsel", vec!["--clipboard", "--input"])
            } else {
                return Err(MusedError::Validation(
                    "No clipboard utility found. Install `wl-clipboard` (Wayland) or `xclip`/`xsel` (X11)."
                        .into(),
                ));
            };
            let mut cmd = Command::new(program);
            cmd.args(&args)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .envs(&env_map);
            let mut child = cmd
                .spawn()
                .map_err(|e| MusedError::Validation(format!("failed to spawn `{program}`: {e}")))?;
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(content.as_bytes()).await;
                let _ = stdin.shutdown().await;
            }
            drop(child);
            Ok(())
        }

        pub(in super::super) async fn clipboard_write(
            &self,
            content: &str,
        ) -> Result<(), MusedError> {
            self.clipboard_write_detached(content).await
        }

        /// Clipboard-paste fast path: save the current clipboard, copy the text, press the paste
        /// chord and restore the previous content afterwards.
        pub(in super::super) async fn clipboard_paste(
            &self,
            text: &str,
            paste_shortcut: Option<&str>,
        ) -> Result<String, MusedError> {
            let shortcut = paste_shortcut.unwrap_or("ctrl+v");
            let previous = self.clipboard_read().await.ok().filter(|s| !s.is_empty());
            self.clipboard_write_detached(text).await?;
            tokio::time::sleep(Duration::from_millis(60)).await;
            self.exec_key(shortcut).await?;
            tokio::time::sleep(Duration::from_millis(250)).await;
            let restored = if let Some(prev) = previous {
                self.clipboard_write_detached(&prev).await.is_ok()
            } else {
                false
            };
            Ok(format!(
                "clipboard paste ({shortcut}{})",
                if restored { ", clipboard restored" } else { "" }
            ))
        }
    }

    #[cfg(target_os = "linux")]
    pub(in super::super) fn normalize_ydotool_keys(keys: &str) -> String {
        keys.split('+')
            .map(|raw| {
                let p = raw.trim();
                match p.to_ascii_lowercase().as_str() {
                    "ctrl" | "control" => "ctrl".to_string(),
                    "alt" | "option" => "alt".to_string(),
                    "shift" => "shift".to_string(),
                    "super" | "meta" | "cmd" | "command" | "win" => "leftmeta".to_string(),
                    "enter" | "return" => "enter".to_string(),
                    "esc" | "escape" => "esc".to_string(),
                    "tab" => "tab".to_string(),
                    "backspace" => "backspace".to_string(),
                    "del" | "delete" => "delete".to_string(),
                    "space" => "space".to_string(),
                    "up" => "up".to_string(),
                    "down" => "down".to_string(),
                    "left" => "left".to_string(),
                    "right" => "right".to_string(),
                    "home" => "home".to_string(),
                    "end" => "end".to_string(),
                    "pageup" | "pgup" => "pageup".to_string(),
                    "pagedown" | "pgdn" => "pagedown".to_string(),
                    other => other.to_string(),
                }
            })
            .collect::<Vec<_>>()
            .join("+")
    }

    #[cfg(target_os = "linux")]
    pub(in super::super) fn normalize_xdotool_keys(keys: &str) -> String {
        keys.split('+')
            .map(|raw| {
                let p = raw.trim();
                match p.to_ascii_lowercase().as_str() {
                    "ctrl" | "control" => "ctrl".to_string(),
                    "alt" | "option" => "alt".to_string(),
                    "shift" => "shift".to_string(),
                    "super" | "meta" | "cmd" | "command" | "win" => "super".to_string(),
                    "enter" | "return" => "Return".to_string(),
                    "esc" | "escape" => "Escape".to_string(),
                    "tab" => "Tab".to_string(),
                    "backspace" => "BackSpace".to_string(),
                    "del" | "delete" => "Delete".to_string(),
                    "space" => "space".to_string(),
                    "up" => "Up".to_string(),
                    "down" => "Down".to_string(),
                    "left" => "Left".to_string(),
                    "right" => "Right".to_string(),
                    "home" => "Home".to_string(),
                    "end" => "End".to_string(),
                    "pageup" | "pgup" => "Prior".to_string(),
                    "pagedown" | "pgdn" => "Next".to_string(),
                    _ => p.to_string(),
                }
            })
            .collect::<Vec<_>>()
            .join("+")
    }
}

// ---------------------------------------------------------------------------
// macOS
// ---------------------------------------------------------------------------

#[cfg(target_os = "macos")]
mod macos_impl {
    use std::ffi::c_void;
    use std::process::Stdio;
    use std::time::Duration;

    use tokio::io::AsyncWriteExt;
    use tokio::process::Command;

    use super::super::BuiltInDesktop;

    use mused_core::MusedError;

    const K_CG_HID_EVENT_TAP: u32 = 0;
    const K_CG_SCROLL_EVENT_UNIT_LINE: u32 = 1;
    const K_CG_EVENT_FLAG_MASK_SHIFT: u64 = 1 << 17;
    const K_CG_EVENT_FLAG_MASK_CONTROL: u64 = 1 << 18;
    const K_CG_EVENT_FLAG_MASK_ALTERNATE: u64 = 1 << 19;
    const K_CG_EVENT_FLAG_MASK_COMMAND: u64 = 1 << 20;

    #[link(name = "CoreGraphics", kind = "framework")]
    extern "C" {
        fn CGEventCreateKeyboardEvent(
            source: *const c_void,
            virtual_key: u16,
            key_down: bool,
        ) -> *mut c_void;
        fn CGEventKeyboardSetUnicodeString(
            event: *mut c_void,
            string_length: usize,
            unicode_string: *const u16,
        );
        fn CGEventSetFlags(event: *mut c_void, flags: u64);
        fn CGEventCreateScrollWheelEvent(
            source: *const c_void,
            units: u32,
            wheel_count: u32,
            wheel1: i32,
            ...
        ) -> *mut c_void;
        fn CGEventPost(tap: u32, event: *mut c_void);
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    extern "C" {
        fn CFRelease(cf: *const c_void);
    }

    fn macos_virtual_keycode(key: &str) -> Option<(u16, u64)> {
        let lower = key.trim().to_ascii_lowercase();
        let code = match lower.as_str() {
            "a" => 0,
            "s" => 1,
            "d" => 2,
            "f" => 3,
            "h" => 4,
            "g" => 5,
            "z" => 6,
            "x" => 7,
            "c" => 8,
            "v" => 9,
            "b" => 11,
            "q" => 12,
            "w" => 13,
            "e" => 14,
            "r" => 15,
            "y" => 16,
            "t" => 17,
            "1" => 18,
            "2" => 19,
            "3" => 20,
            "4" => 21,
            "6" => 22,
            "5" => 23,
            "=" | "equal" => 24,
            "9" => 25,
            "7" => 26,
            "-" | "minus" => 27,
            "8" => 28,
            "0" => 29,
            "]" => 30,
            "o" => 31,
            "u" => 32,
            "[" => 33,
            "i" => 34,
            "p" => 35,
            "return" | "enter" => 36,
            "l" => 37,
            "j" => 38,
            "'" => 39,
            "k" => 40,
            ";" => 41,
            "\\" => 42,
            "," => 43,
            "/" => 44,
            "n" => 45,
            "m" => 46,
            "." => 47,
            "tab" => 48,
            "space" | " " => 49,
            "`" => 50,
            "backspace" | "delete" => 51,
            "esc" | "escape" => 53,
            "cmd" | "command" | "super" | "meta" | "win" => 55,
            "shift" => 56,
            "alt" | "option" => 58,
            "ctrl" | "control" => 59,
            "f5" => 96,
            "f6" => 97,
            "f7" => 98,
            "f3" => 99,
            "f8" => 100,
            "f9" => 101,
            "f11" => 103,
            "f10" => 109,
            "f12" => 111,
            "home" => 115,
            "pageup" | "page_up" => 116,
            "forwarddelete" | "fwd_delete" => 117,
            "f4" => 118,
            "end" => 119,
            "f2" => 120,
            "pagedown" | "page_down" => 121,
            "f1" => 122,
            "left" | "arrowleft" => 123,
            "right" | "arrowright" => 124,
            "down" | "arrowdown" => 125,
            "up" | "arrowup" => 126,
            _ => return None,
        };
        let extra = if key.len() == 1 && key.chars().next().is_some_and(|c| c.is_ascii_uppercase())
        {
            K_CG_EVENT_FLAG_MASK_SHIFT
        } else {
            0
        };
        Some((code, extra))
    }

    fn post_cgevent_key(virtual_key: u16, flags: u64) -> Result<(), MusedError> {
        unsafe {
            let down = CGEventCreateKeyboardEvent(std::ptr::null(), virtual_key, true);
            let up = CGEventCreateKeyboardEvent(std::ptr::null(), virtual_key, false);
            if down.is_null() || up.is_null() {
                if !down.is_null() {
                    CFRelease(down);
                }
                if !up.is_null() {
                    CFRelease(up);
                }
                return Err(MusedError::Validation(
                    "CoreGraphics CGEventCreateKeyboardEvent returned null.".into(),
                ));
            }
            if flags != 0 {
                CGEventSetFlags(down, flags);
                CGEventSetFlags(up, flags);
            }
            CGEventPost(K_CG_HID_EVENT_TAP, down);
            std::thread::sleep(Duration::from_millis(4));
            CGEventPost(K_CG_HID_EVENT_TAP, up);
            CFRelease(down);
            CFRelease(up);
        }
        Ok(())
    }

    fn post_cgevent_unicode(text: &str, delay_ms: u32) -> Result<(), MusedError> {
        let units: Vec<u16> = text.encode_utf16().collect();
        let pace = Duration::from_millis(super::typing_pace_ms(delay_ms) as u64);
        // macOS CGEventKeyboardSetUnicodeString safely accepts up to 16 UTF-16 code units per event.
        for chunk in units.chunks(16) {
            unsafe {
                let down = CGEventCreateKeyboardEvent(std::ptr::null(), 0, true);
                let up = CGEventCreateKeyboardEvent(std::ptr::null(), 0, false);
                if down.is_null() || up.is_null() {
                    if !down.is_null() {
                        CFRelease(down);
                    }
                    if !up.is_null() {
                        CFRelease(up);
                    }
                    return Err(MusedError::Validation(
                        "CoreGraphics CGEventCreateKeyboardEvent returned null.".into(),
                    ));
                }
                CGEventKeyboardSetUnicodeString(down, chunk.len(), chunk.as_ptr());
                CGEventKeyboardSetUnicodeString(up, chunk.len(), chunk.as_ptr());
                CGEventPost(K_CG_HID_EVENT_TAP, down);
                CGEventPost(K_CG_HID_EVENT_TAP, up);
                CFRelease(down);
                CFRelease(up);
            }
            std::thread::sleep(pace);
        }
        Ok(())
    }

    fn post_cgevent_scroll(direction: &str, amount: u32) -> Result<(), MusedError> {
        let steps = amount.clamp(1, 100) as i32;
        let (dy, dx) = match direction {
            "up" => (steps, 0),
            "down" => (-steps, 0),
            "left" => (0, steps),
            _ => (0, -steps),
        };
        unsafe {
            let ev = CGEventCreateScrollWheelEvent(
                std::ptr::null(),
                K_CG_SCROLL_EVENT_UNIT_LINE,
                2,
                dy,
                dx,
            );
            if ev.is_null() {
                return Err(MusedError::Validation(
                    "CoreGraphics CGEventCreateScrollWheelEvent returned null.".into(),
                ));
            }
            CGEventPost(K_CG_HID_EVENT_TAP, ev);
            CFRelease(ev);
        }
        Ok(())
    }

    impl BuiltInDesktop {
        async fn ensure_macos_accessibility(&self, action: &str) -> Result<(), MusedError> {
            if self.macos_accessibility_trusted().await == Some(false) {
                return Err(MusedError::Validation(format!(
                    "macOS Accessibility permission is not granted for the host app running mused; `{action}` would be silently dropped by macOS. Enable Accessibility in System Settings > Privacy & Security > Accessibility, then retry."
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn exec_click(
            &self,
            sx: i32,
            sy: i32,
            button: &str,
            count: u32,
        ) -> Result<(), MusedError> {
            self.ensure_macos_accessibility("desktop.click").await?;
            if self.bin_exists("cliclick").await {
                let prefix = match (button, count) {
                    ("right", _) => "rc",
                    ("left", 2) => "dc",
                    ("left", 3) => "tc",
                    _ => "c",
                };
                let arg = format!("{prefix}:{sx},{sy}");
                let (ok, _, err) = self
                    .run_cmd("cliclick", &[&arg], None, Duration::from_secs(6))
                    .await
                    .map_err(MusedError::Validation)?;
                if ok {
                    return Ok(());
                }
                return Err(MusedError::Validation(format!(
                    "cliclick failed: {}",
                    err.trim()
                )));
            }
            Err(MusedError::Validation(
                "Install `cliclick` (`brew install cliclick`) for macOS pointer clicks.".into(),
            ))
        }

        pub(in super::super) async fn exec_move(&self, sx: i32, sy: i32) -> Result<(), MusedError> {
            self.ensure_macos_accessibility("desktop.move").await?;
            let arg = format!("m:{sx},{sy}");
            let (ok, _, err) = self
                .run_cmd("cliclick", &[&arg], None, Duration::from_secs(5))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "cliclick move failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn exec_drag(
            &self,
            sx: i32,
            sy: i32,
            dsx: i32,
            dsy: i32,
            _button: &str,
        ) -> Result<(), MusedError> {
            self.ensure_macos_accessibility("desktop.drag").await?;
            let dd = format!("dd:{sx},{sy}");
            let du = format!("du:{dsx},{dsy}");
            let (ok, _, err) = self
                .run_cmd("cliclick", &[&dd, &du], None, Duration::from_secs(6))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "cliclick drag failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn exec_scroll(
            &self,
            direction: &str,
            amount: u32,
            at: Option<(i32, i32)>,
        ) -> Result<(), MusedError> {
            self.ensure_macos_accessibility("desktop.scroll").await?;
            if let Some((sx, sy)) = at {
                let _ = self.exec_move(sx, sy).await;
            }
            post_cgevent_scroll(direction, amount)
        }

        pub(in super::super) async fn exec_key(&self, keys: &str) -> Result<(), MusedError> {
            self.ensure_macos_accessibility("desktop.key").await?;
            let parts: Vec<&str> = keys
                .split('+')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if parts.is_empty() {
                return Ok(());
            }
            let mut flags: u64 = 0;
            let main_key = *parts.last().unwrap_or(&"");
            for &m in &parts[..parts.len().saturating_sub(1)] {
                match m.to_ascii_lowercase().as_str() {
                    "cmd" | "command" | "super" | "meta" | "win" => {
                        flags |= K_CG_EVENT_FLAG_MASK_COMMAND;
                    }
                    "ctrl" | "control" => flags |= K_CG_EVENT_FLAG_MASK_CONTROL,
                    "alt" | "option" => flags |= K_CG_EVENT_FLAG_MASK_ALTERNATE,
                    "shift" => flags |= K_CG_EVENT_FLAG_MASK_SHIFT,
                    _ => {}
                }
            }
            if let Some((vk, extra)) = macos_virtual_keycode(main_key) {
                let flags = flags | extra;
                self.lanes
                    .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                        post_cgevent_key(vk, flags)
                    })
                    .await
                    .map_err(|e| MusedError::Validation(format!("key task failed: {e}")))??;
                return Ok(());
            }
            // Fallback for unrecognized exotic key names.
            let script = osascript_key_script(keys);
            let (ok, _, err) = self
                .run_cmd("osascript", &["-e", &script], None, Duration::from_secs(6))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "osascript key `{keys}` failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn select_all(&self) -> Result<(), MusedError> {
            self.exec_key("cmd+a").await
        }

        pub(in super::super) async fn type_text(
            &self,
            text: &str,
            method: &str,
            paste_shortcut: Option<&str>,
            delay_ms: u32,
        ) -> Result<String, MusedError> {
            self.ensure_macos_accessibility("desktop.type").await?;
            if super::typing_auto_paste(method, text.chars().count()) {
                match self.clipboard_paste(text, paste_shortcut).await {
                    Ok(via) => return Ok(via),
                    Err(e) => tracing::debug!("auto paste failed, typing instead: {e}"),
                }
            }
            if method != "paste" {
                let owned = text.to_string();
                let res = self
                    .lanes
                    .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                        post_cgevent_unicode(&owned, delay_ms)
                    })
                    .await
                    .map_err(|e| MusedError::Validation(format!("type task failed: {e}")))?;
                if res.is_ok() {
                    return Ok("CoreGraphics-CGEvent".to_string());
                }
                if method == "type" {
                    return res.map(|()| "CoreGraphics-CGEvent".to_string());
                }
            }
            self.clipboard_paste(text, paste_shortcut).await
        }

        pub(in super::super) async fn clipboard_read(&self) -> Result<String, MusedError> {
            let (ok, out, err) = self
                .run_cmd("pbpaste", &[], None, Duration::from_secs(4))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "pbpaste failed: {}",
                    err.trim()
                )));
            }
            Ok(out)
        }

        pub(in super::super) async fn clipboard_write_detached(
            &self,
            content: &str,
        ) -> Result<(), MusedError> {
            // pbcopy serves the pasteboard from its own process, so it must outlive this call.
            let mut child = Command::new("pbcopy")
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|e| MusedError::Validation(format!("failed to spawn `pbcopy`: {e}")))?;
            if let Some(mut stdin) = child.stdin.take() {
                let _ = stdin.write_all(content.as_bytes()).await;
                let _ = stdin.shutdown().await;
            }
            drop(child);
            Ok(())
        }

        pub(in super::super) async fn clipboard_write(
            &self,
            content: &str,
        ) -> Result<(), MusedError> {
            self.clipboard_write_detached(content).await
        }

        pub(in super::super) async fn clipboard_paste(
            &self,
            text: &str,
            paste_shortcut: Option<&str>,
        ) -> Result<String, MusedError> {
            let shortcut = paste_shortcut.unwrap_or("cmd+v");
            let previous = self.clipboard_read().await.ok().filter(|s| !s.is_empty());
            self.clipboard_write_detached(text).await?;
            tokio::time::sleep(Duration::from_millis(60)).await;
            self.exec_key(shortcut).await?;
            tokio::time::sleep(Duration::from_millis(250)).await;
            let restored = if let Some(prev) = previous {
                self.clipboard_write_detached(&prev).await.is_ok()
            } else {
                false
            };
            Ok(format!(
                "clipboard paste ({shortcut}{})",
                if restored { ", clipboard restored" } else { "" }
            ))
        }
    }

    /// Builds the System Events `key code` / `keystroke` statement for a chord.
    pub(in super::super) fn osascript_key_script(keys: &str) -> String {
        let parts: Vec<String> = keys
            .split('+')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        let mut mods = Vec::new();
        let mut main_key = String::new();
        for p in parts {
            match p.as_str() {
                "cmd" | "command" | "super" | "meta" => mods.push("command down"),
                "ctrl" | "control" => mods.push("control down"),
                "alt" | "option" => mods.push("option down"),
                "shift" => mods.push("shift down"),
                other => main_key = other.to_string(),
            }
        }
        let using_clause = if mods.is_empty() {
            String::new()
        } else {
            format!(" using {{{}}}", mods.join(", "))
        };
        let key_codes: &[(&str, u32)] = &[
            ("return", 36),
            ("enter", 36),
            ("tab", 48),
            ("escape", 53),
            ("esc", 53),
            ("backspace", 51),
            ("delete", 51),
            ("del", 51),
            ("forwarddelete", 117),
            ("space", 49),
            ("up", 126),
            ("down", 125),
            ("left", 123),
            ("right", 124),
            ("home", 115),
            ("end", 119),
            ("pageup", 116),
            ("pgup", 116),
            ("pagedown", 121),
            ("pgdn", 121),
            ("f1", 122),
            ("f2", 120),
            ("f3", 99),
            ("f4", 118),
            ("f5", 96),
            ("f6", 97),
            ("f7", 98),
            ("f8", 100),
            ("f9", 101),
            ("f10", 109),
            ("f11", 103),
            ("f12", 111),
        ];
        let action = match key_codes.iter().find(|(n, _)| *n == main_key) {
            Some((_, code)) => format!("key code {code}{using_clause}"),
            None => format!(
                "keystroke \"{}\"{using_clause}",
                main_key.replace('"', "\\\"")
            ),
        };
        format!("tell application \"System Events\" to {action}")
    }
}

// ---------------------------------------------------------------------------
// Windows
// ---------------------------------------------------------------------------

#[cfg(target_os = "windows")]
mod windows_impl {
    use std::time::Duration;

    use mused_core::MusedError;

    use super::super::BuiltInDesktop;

    impl BuiltInDesktop {
        async fn powershell(
            &self,
            script: &str,
            timeout: Duration,
        ) -> Result<(bool, String, String), String> {
            self.run_cmd(
                "powershell",
                &["-NoProfile", "-NonInteractive", "-Command", script],
                None,
                timeout,
            )
            .await
        }

        pub(in super::super) async fn exec_click(
            &self,
            sx: i32,
            sy: i32,
            button: &str,
            count: u32,
        ) -> Result<(), MusedError> {
            let (down, up) = mouse_button_flags(button);
            let ps = format!(
                "Add-Type 'using System.Runtime.InteropServices; public class M {{ \
                 [DllImport(\"user32.dll\")] public static extern bool SetCursorPos(int X, int Y); \
                 [DllImport(\"user32.dll\")] public static extern void mouse_event(uint f, uint dx, uint dy, uint d, int e); }}'; \
                 if (-not [M]::SetCursorPos({sx}, {sy})) {{ throw 'SetCursorPos rejected'; }} \
                 for ($i=0; $i -lt {count}; $i++) {{ [M]::mouse_event({down},0,0,0,0); [M]::mouse_event({up},0,0,0,0); Start-Sleep -Milliseconds 50; }}"
            );
            let (ok, _, err) = self
                .powershell(&ps, Duration::from_secs(8))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Windows click failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn exec_move(&self, sx: i32, sy: i32) -> Result<(), MusedError> {
            let ps = format!(
                "Add-Type 'using System.Runtime.InteropServices; public class M {{ [DllImport(\"user32.dll\")] public static extern bool SetCursorPos(int X, int Y); }}'; \
                 if (-not [M]::SetCursorPos({sx}, {sy})) {{ throw 'SetCursorPos rejected'; }}"
            );
            let (ok, _, err) = self
                .powershell(&ps, Duration::from_secs(6))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Windows move failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn exec_drag(
            &self,
            sx: i32,
            sy: i32,
            dsx: i32,
            dsy: i32,
            button: &str,
        ) -> Result<(), MusedError> {
            let (down, up) = mouse_button_flags(button);
            let ps = format!(
                "Add-Type 'using System.Runtime.InteropServices; public class M {{ \
                 [DllImport(\"user32.dll\")] public static extern bool SetCursorPos(int X, int Y); \
                 [DllImport(\"user32.dll\")] public static extern void mouse_event(uint f, uint dx, uint dy, uint d, int e); }}'; \
                 [void][M]::SetCursorPos({sx},{sy}); [M]::mouse_event({down},0,0,0,0); Start-Sleep -Milliseconds 60; \
                 [void][M]::SetCursorPos({dsx},{dsy}); Start-Sleep -Milliseconds 60; [M]::mouse_event({up},0,0,0,0);"
            );
            let (ok, _, err) = self
                .powershell(&ps, Duration::from_secs(8))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Windows drag failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn exec_scroll(
            &self,
            direction: &str,
            amount: u32,
            at: Option<(i32, i32)>,
        ) -> Result<(), MusedError> {
            if let Some((x, y)) = at {
                self.exec_move(x, y).await?;
            }
            let (flag, delta) = match direction {
                "up" => ("0x0800", (amount as i32) * 120),
                "down" => ("0x0800", -((amount as i32) * 120)),
                "right" => ("0x1000", (amount as i32) * 120),
                _ => ("0x1000", -((amount as i32) * 120)),
            };
            let ps = format!(
                "Add-Type 'using System.Runtime.InteropServices; public class M {{ [DllImport(\"user32.dll\")] public static extern void mouse_event(uint f, uint dx, uint dy, int d, int e); }}'; \
                 [M]::mouse_event({flag},0,0,{delta},0);"
            );
            let (ok, _, err) = self
                .powershell(&ps, Duration::from_secs(6))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Windows scroll failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        async fn send_keys(&self, keys: &str) -> Result<(), MusedError> {
            let sk = normalize_sendkeys_chord(keys);
            let ps = format!(
                "Add-Type -AssemblyName System.Windows.Forms; [System.Windows.Forms.SendKeys]::SendWait('{}')",
                sk.replace('\'', "''")
            );
            let (ok, _, err) = self
                .powershell(&ps, Duration::from_secs(6))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Windows key `{keys}` failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn exec_key(&self, keys: &str) -> Result<(), MusedError> {
            self.send_keys(keys).await
        }

        pub(in super::super) async fn select_all(&self) -> Result<(), MusedError> {
            self.exec_key("ctrl+a").await
        }

        pub(in super::super) async fn type_text(
            &self,
            text: &str,
            method: &str,
            paste_shortcut: Option<&str>,
            _delay_ms: u32,
        ) -> Result<String, MusedError> {
            if super::typing_auto_paste(method, text.chars().count()) {
                match self.clipboard_paste(text, paste_shortcut).await {
                    Ok(via) => return Ok(via),
                    Err(e) => tracing::debug!("auto paste failed, typing instead: {e}"),
                }
            }
            if method != "paste" && text.is_ascii() {
                // Escape SendKeys special characters: + ^ % ~ ( ) { } [ ]
                let mut escaped = String::with_capacity(text.len() * 2);
                for ch in text.chars() {
                    match ch {
                        '+' | '^' | '%' | '~' | '(' | ')' | '{' | '}' | '[' | ']' => {
                            escaped.push('{');
                            escaped.push(ch);
                            escaped.push('}');
                        }
                        '\'' => escaped.push_str("''"),
                        c => escaped.push(c),
                    }
                }
                let ps = format!(
                    "Add-Type -AssemblyName System.Windows.Forms; [System.Windows.Forms.SendKeys]::SendWait('{escaped}')"
                );
                let (ok, _, err) = self
                    .powershell(&ps, Duration::from_secs(10))
                    .await
                    .map_err(MusedError::Validation)?;
                if ok {
                    return Ok("SendKeys".to_string());
                }
                if method == "type" {
                    return Err(MusedError::Validation(format!(
                        "Windows SendKeys failed: {}",
                        err.trim()
                    )));
                }
            }
            self.clipboard_paste(text, paste_shortcut).await
        }

        pub(in super::super) async fn clipboard_read(&self) -> Result<String, MusedError> {
            let (ok, out, err) = self
                .powershell("Get-Clipboard -Raw", Duration::from_secs(5))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Get-Clipboard failed: {}",
                    err.trim()
                )));
            }
            Ok(out)
        }

        pub(in super::super) async fn clipboard_write_detached(
            &self,
            content: &str,
        ) -> Result<(), MusedError> {
            self.clipboard_write(content).await
        }

        pub(in super::super) async fn clipboard_write(
            &self,
            content: &str,
        ) -> Result<(), MusedError> {
            let escaped = content.replace('\'', "''");
            let ps = format!("Set-Clipboard -Value '{escaped}'");
            let (ok, _, err) = self
                .powershell(&ps, Duration::from_secs(5))
                .await
                .map_err(MusedError::Validation)?;
            if !ok {
                return Err(MusedError::Validation(format!(
                    "Set-Clipboard failed: {}",
                    err.trim()
                )));
            }
            Ok(())
        }

        pub(in super::super) async fn clipboard_paste(
            &self,
            text: &str,
            paste_shortcut: Option<&str>,
        ) -> Result<String, MusedError> {
            let shortcut = paste_shortcut.unwrap_or("ctrl+v");
            let previous = self.clipboard_read().await.ok().filter(|s| !s.is_empty());
            self.clipboard_write(text).await?;
            tokio::time::sleep(Duration::from_millis(60)).await;
            self.exec_key(shortcut).await?;
            tokio::time::sleep(Duration::from_millis(250)).await;
            let restored = if let Some(prev) = previous {
                self.clipboard_write(&prev).await.is_ok()
            } else {
                false
            };
            Ok(format!(
                "clipboard paste ({shortcut}{})",
                if restored { ", clipboard restored" } else { "" }
            ))
        }
    }

    fn mouse_button_flags(button: &str) -> (&'static str, &'static str) {
        match button {
            "right" => ("0x0008", "0x0010"),
            "middle" => ("0x0020", "0x0040"),
            _ => ("0x0002", "0x0004"),
        }
    }

    /// Converts a chord into SendKeys syntax (`ctrl+shift+p` -> `^+p`).
    pub(in super::super) fn normalize_sendkeys_chord(keys: &str) -> String {
        let mut prefix = String::new();
        let mut main = String::new();
        for raw in keys.split('+') {
            let p = raw.trim();
            match p.to_ascii_lowercase().as_str() {
                "ctrl" | "control" => prefix.push('^'),
                "alt" => prefix.push('%'),
                "shift" => prefix.push('+'),
                "win" | "super" | "meta" | "cmd" | "command" => {}
                "enter" | "return" => main = "{ENTER}".to_string(),
                "esc" | "escape" => main = "{ESC}".to_string(),
                "tab" => main = "{TAB}".to_string(),
                "backspace" => main = "{BACKSPACE}".to_string(),
                "del" | "delete" => main = "{DELETE}".to_string(),
                "insert" | "ins" => main = "{INSERT}".to_string(),
                "up" => main = "{UP}".to_string(),
                "down" => main = "{DOWN}".to_string(),
                "left" => main = "{LEFT}".to_string(),
                "right" => main = "{RIGHT}".to_string(),
                "home" => main = "{HOME}".to_string(),
                "end" => main = "{END}".to_string(),
                "pageup" | "pgup" => main = "{PGUP}".to_string(),
                "pagedown" | "pgdn" => main = "{PGDN}".to_string(),
                "space" => main = " ".to_string(),
                other => main = other.to_string(),
            }
        }
        format!("{prefix}{main}")
    }
}
