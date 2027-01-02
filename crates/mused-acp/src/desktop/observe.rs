//! Semantic accessibility observation (`desktop.observe`), identity-proof element refs,
//! selector matching, ref revalidation for `desktop.act`, tree diffing and `desktop.wait_for`.
//!
//! Every platform backend funnels its output into the same [`RawTree`] shape, so ref
//! assignment, interactive filtering, identity keys, selectors and diffs are plain Rust that
//! is unit-tested on every CI platform. Only tree *acquisition* is platform specific:
//! AT-SPI over a pure-Rust D-Bus connection on Linux, the Accessibility API through
//! `osascript -l JavaScript` on macOS, and UI Automation through PowerShell on Windows.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use mused_core::MusedError;

use crate::mcp_bridge::{McpCallOutput, McpToolMedia};

use super::{
    allow_sensitive_apps, is_sensitive_text, parse_bool_forgiving, parse_f64_forgiving,
    parse_str_arg, parse_xy_forgiving, BuiltInDesktop,
};

pub const OBSERVE_BACKEND_NONE: &str = "none";
pub const OBSERVE_BACKEND_ATSPI: &str = "atspi";
pub const OBSERVE_BACKEND_MACOS_AX: &str = "macos-ax";
pub const OBSERVE_BACKEND_WINDOWS_UIA: &str = "windows-uia";

pub const DEFAULT_MAX_ELEMENTS: usize = 500;
pub const MAX_OBSERVE_ELEMENTS: usize = 2000;
const SNAPSHOT_HISTORY: usize = 8;
/// Refs from a snapshot younger than this are trusted without a live re-observation when the
/// backend is slow to walk (script bridges). Fast backends use a much shorter window.
const SLOW_BACKEND_TRUST: Duration = Duration::from_secs(15);
const FAST_BACKEND_TRUST: Duration = Duration::from_millis(1200);
pub const MAX_WAIT_FOR_TIMEOUT_SECS: f64 = 120.0;
const WAIT_FOR_MIN_TIMEOUT_SECS: f64 = 0.1;
pub const DEFAULT_STABLE_MS: u64 = 500;
const MIN_STABLE_MS: u64 = 100;
const MAX_STABLE_MS: u64 = 5_000;
/// Quiet window and cap for the post-action settle poll.
pub const SETTLE_QUIET: Duration = Duration::from_millis(150);
pub const SETTLE_CAP: Duration = Duration::from_millis(1500);
const SETTLE_FALLBACK: Duration = Duration::from_millis(120);

/// States that are rendered inline in the compact tree.
pub const FLAG_STATES: &[&str] = &[
    "focused",
    "disabled",
    "offscreen",
    "checked",
    "pressed",
    "selected",
    "expanded",
    "collapsed",
    "editable",
    "password",
    "modal",
    "read_only",
    "indeterminate",
    "default",
];

/// Roles that describe something the user can directly operate. `text` is handled separately
/// (interactive only when editable or focusable).
pub const INTERACTIVE_ROLES: &[&str] = &[
    "push_button",
    "button",
    "toggle_button",
    "check_box",
    "radio_button",
    "check_menu_item",
    "radio_menu_item",
    "menu_item",
    "tearoff_menu_item",
    "push_button_menu",
    "menu_button",
    "link",
    "hyperlink",
    "combo_box",
    "entry",
    "password_text",
    "search_field",
    "spin_button",
    "slider",
    "list_item",
    "table_cell",
    "tree_item",
    "table_row",
    "page_tab",
    "menu",
    "popup_menu",
    "dial",
    "date_editor",
    "calendar",
    "color_chooser",
    "font_chooser",
    "file_chooser",
    "terminal",
    "image_map",
    "level_bar",
    "autocomplete",
    "editbar",
];

/// Action names (after normalization) that perform the primary/default activation of a control.
pub const CLICK_ACTIONS: &[&str] = &[
    "click",
    "press",
    "invoke",
    "activate",
    "jump",
    "open",
    "toggle",
    "default",
    "do_default",
    "press_button",
];

/// Canonical AT-SPI role names indexed by the numeric role id (`GetRoleName` order).
pub const ATSPI_ROLE_NAMES: &[&str] = &[
    "invalid",
    "accelerator_label",
    "alert",
    "animation",
    "arrow",
    "calendar",
    "canvas",
    "check_box",
    "check_menu_item",
    "color_chooser",
    "column_header",
    "combo_box",
    "date_editor",
    "desktop_icon",
    "desktop_frame",
    "dial",
    "dialog",
    "directory_pane",
    "drawing_area",
    "file_chooser",
    "filler",
    "focus_traversable",
    "font_chooser",
    "frame",
    "glass_pane",
    "html_container",
    "icon",
    "image",
    "internal_frame",
    "label",
    "layered_pane",
    "list",
    "list_item",
    "menu",
    "menu_bar",
    "menu_item",
    "option_pane",
    "page_tab",
    "page_tab_list",
    "panel",
    "password_text",
    "popup_menu",
    "progress_bar",
    "push_button",
    "radio_button",
    "radio_menu_item",
    "root_pane",
    "row_header",
    "scroll_bar",
    "scroll_pane",
    "separator",
    "slider",
    "spin_button",
    "split_pane",
    "status_bar",
    "table",
    "table_cell",
    "table_column_header",
    "table_row_header",
    "tearoff_menu_item",
    "terminal",
    "text",
    "toggle_button",
    "tool_bar",
    "tool_tip",
    "tree",
    "tree_table",
    "unknown",
    "viewport",
    "window",
    "extended",
    "header",
    "footer",
    "paragraph",
    "ruler",
    "application",
    "autocomplete",
    "editbar",
    "embedded",
    "entry",
    "chart",
    "caption",
    "document_frame",
    "heading",
    "page",
    "section",
    "redundant_object",
    "form",
    "link",
    "input_method_window",
    "table_row",
    "tree_item",
    "document_spreadsheet",
    "document_presentation",
    "document_text",
    "document_web",
    "document_email",
    "comment",
    "list_box",
    "grouping",
    "image_map",
    "notification",
    "info_bar",
    "level_bar",
    "title_bar",
    "block_quote",
    "audio",
    "video",
    "definition",
    "article",
    "landmark",
    "log",
    "marquee",
    "math",
    "rating",
    "timer",
    "static",
    "math_fraction",
    "math_root",
    "subscript",
    "superscript",
    "description_list",
    "description_term",
    "description_value",
    "footnote",
    "content_deletion",
    "content_insertion",
    "mark",
    "suggestion",
    "push_button_menu",
];

// ---------------------------------------------------------------------------
// Core data types
// ---------------------------------------------------------------------------

/// Screen-space rectangle of an observed element.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ElementBounds {
    pub x: i32,
    pub y: i32,
    pub w: i32,
    pub h: i32,
}

impl ElementBounds {
    pub fn from_array([x, y, w, h]: [i32; 4]) -> Self {
        Self { x, y, w, h }
    }

    pub fn to_array(self) -> [i32; 4] {
        [self.x, self.y, self.w, self.h]
    }

    pub fn center(&self) -> (i32, i32) {
        ((self.x * 2 + self.w + 1) / 2, (self.y * 2 + self.h + 1) / 2)
    }

    pub fn is_valid(&self) -> bool {
        self.w > 0 && self.h > 0 && self.x > -10_000 && self.y > -10_000
    }
}

/// One element of an observed tree, carrying everything needed to re-prove its identity later.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservedElement {
    pub ref_id: String,
    pub role: String,
    pub name: String,
    pub value: Option<String>,
    pub id: String,
    pub bounds: Option<ElementBounds>,
    pub states: Vec<String>,
    pub actions: Vec<String>,
    pub app: String,
    pub window_title: String,
    pub interactive: bool,
    /// Number of *included* ancestors (used for compact indentation).
    pub depth: usize,
    /// Child indices from the root, i.e. document order.
    pub path: Vec<usize>,
    /// `role:name` chain of every ancestor between the root (exclusive) and this element.
    pub ancestor_path: Vec<String>,
    /// Opaque backend handle used for native semantic actions.
    #[serde(skip)]
    pub locator: String,
}

impl ObservedElement {
    /// Identity used to re-prove a ref: the element is the same only when every field matches.
    pub fn identity(&self) -> ElementIdentity {
        ElementIdentity {
            app: self.app.clone(),
            window_title: self.window_title.clone(),
            role: self.role.clone(),
            name: self.name.clone(),
            ancestor_path: self.ancestor_path.clone(),
            bounds: self.bounds,
            actions: self.actions.clone(),
        }
    }

    pub fn is_visible(&self) -> bool {
        !self.states.iter().any(|s| s == "offscreen")
    }

    pub fn is_enabled(&self) -> bool {
        !self.states.iter().any(|s| s == "disabled")
    }

    pub fn summary(&self) -> String {
        let mut s = format!("[{}] {}", self.ref_id, self.role);
        if !self.name.is_empty() {
            s.push_str(&format!(" \"{}\"", escape_inline(&self.name, 60)));
        }
        s
    }

    /// Index of the action that performs the control's primary activation.
    pub fn click_action_index(&self) -> Option<usize> {
        self.actions
            .iter()
            .position(|a| CLICK_ACTIONS.contains(&a.as_str()))
            .or_else(|| (!self.actions.is_empty()).then_some(0))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElementIdentity {
    pub app: String,
    pub window_title: String,
    pub role: String,
    pub name: String,
    pub ancestor_path: Vec<String>,
    pub bounds: Option<ElementBounds>,
    pub actions: Vec<String>,
}

impl ElementIdentity {
    /// Same element, allowing it to have moved or been resized.
    pub fn same_element_ignoring_bounds(&self, other: &ElementIdentity) -> bool {
        self.app == other.app
            && self.window_title == other.window_title
            && self.role == other.role
            && self.name == other.name
            && self.ancestor_path == other.ancestor_path
    }
}

/// A complete observation result for one window, cached for ref lookup and diffing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObserveSnapshot {
    pub epoch: u64,
    pub backend: &'static str,
    pub app: String,
    pub window_title: String,
    pub window_id: String,
    pub root_ref: Option<String>,
    pub interactive_only: bool,
    pub truncated: bool,
    pub elements: Vec<ObservedElement>,
    pub elapsed_ms: u64,
    pub bounds_note: Option<&'static str>,
    pub(crate) opts: ObserveOptions,
    created: Instant,
}

impl ObserveSnapshot {
    pub fn find(&self, ref_id: &str) -> Option<&ObservedElement> {
        let wanted = normalize_ref(ref_id)?;
        self.elements.iter().find(|e| e.ref_id == wanted)
    }

    pub fn matches<'a>(&'a self, selector: &ElementSelector) -> Vec<&'a ObservedElement> {
        self.elements
            .iter()
            .filter(|e| selector.matches(e))
            .collect()
    }

    pub fn age(&self) -> Duration {
        self.created.elapsed()
    }

    /// Window (or application) a follow-up observation should target to see the same UI.
    pub fn describe_target(&self) -> String {
        if !self.window_title.is_empty() {
            self.window_title.clone()
        } else {
            self.app.clone()
        }
    }

    /// Stable signature of the whole tree (structure + visible state) used for settle polling.
    pub fn signature(&self) -> u64 {
        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
        for el in &self.elements {
            for part in [
                Some(el.role.as_str()),
                Some(el.name.as_str()),
                el.value.as_deref(),
                Some(el.states.join(",").as_str()),
            ]
            .into_iter()
            .flatten()
            {
                h = fnv_mix(h, part.as_bytes());
            }
            if let Some(b) = el.bounds {
                for v in b.to_array() {
                    h = fnv_mix(h, &v.to_le_bytes());
                }
            }
        }
        h
    }
}

fn fnv_mix(mut h: u64, bytes: &[u8]) -> u64 {
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// Normalizes `"e12"`, `"E12"` or `"ref:e12"` into `"e12"`.
pub fn normalize_ref(input: &str) -> Option<String> {
    let s = input.trim();
    let s = s.strip_prefix("ref:").unwrap_or(s).trim();
    if s.len() < 2 || !s.starts_with(['e', 'E']) {
        return None;
    }
    if !s[1..].bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut out = String::with_capacity(s.len());
    out.push('e');
    out.push_str(&s[1..]);
    Some(out)
}

pub fn is_ref(input: &str) -> bool {
    normalize_ref(input).is_some()
}

// ---------------------------------------------------------------------------
// Selectors
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SelectorField {
    Role,
    Name,
    Text,
    Value,
    Id,
    App,
    Window,
    State,
    Action,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchOp {
    Contains,
    Equals,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectorClause {
    pub field: Option<SelectorField>,
    pub op: MatchOp,
    pub value: String,
}

/// Simple selector grammar: `role:Button && name:Submit`. A bare term matches role, name or
/// value; `:` is a case-insensitive substring match and `=` an exact (normalized) match.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ElementSelector {
    pub clauses: Vec<SelectorClause>,
}

impl ElementSelector {
    pub fn matches(&self, el: &ObservedElement) -> bool {
        self.clauses.iter().all(|c| clause_matches(c, el))
    }
}

fn norm(value: &str) -> String {
    value.trim().to_lowercase()
}

/// Folds platform spellings (`AXButton`, `ControlType.Button`, `push button`) onto the same
/// shape as the canonical snake_case roles, ignoring separators.
fn norm_role(value: &str) -> String {
    clean_role(value).replace([' ', '-', '_'], "")
}

fn compare(haystack: &str, needle: &str, role: bool, op: MatchOp) -> bool {
    let a = if role {
        norm_role(haystack)
    } else {
        norm(haystack)
    };
    let b = if role {
        norm_role(needle)
    } else {
        norm(needle)
    };
    match op {
        MatchOp::Equals => a == b,
        MatchOp::Contains => a.contains(&b),
    }
}

fn clause_matches(c: &SelectorClause, el: &ObservedElement) -> bool {
    let cmp = |haystack: &str, role: bool| compare(haystack, &c.value, role, c.op);
    match c.field {
        Some(SelectorField::Role) => cmp(&el.role, true),
        Some(SelectorField::Name) => cmp(&el.name, false),
        Some(SelectorField::Text) => {
            cmp(&el.name, false) || el.value.as_deref().is_some_and(|v| cmp(v, false))
        }
        Some(SelectorField::Value) => el.value.as_deref().is_some_and(|v| cmp(v, false)),
        Some(SelectorField::Id) => cmp(&el.id, false),
        Some(SelectorField::App) => cmp(&el.app, false),
        Some(SelectorField::Window) => cmp(&el.window_title, false),
        Some(SelectorField::State) => el.states.iter().any(|s| cmp(s, false)),
        Some(SelectorField::Action) => el.actions.iter().any(|a| cmp(a, false)),
        None => {
            cmp(&el.role, true)
                || cmp(&el.name, false)
                || el.value.as_deref().is_some_and(|v| cmp(v, false))
        }
    }
}

pub fn parse_selector(input: &str) -> Result<ElementSelector, String> {
    let mut clauses = Vec::new();
    for raw in input.split("&&") {
        let part = raw.trim();
        if part.is_empty() {
            continue;
        }
        let (key, op, value) = if let Some((k, v)) = part.split_once(':') {
            (k.trim(), MatchOp::Contains, v.trim())
        } else if let Some((k, v)) = part.split_once('=') {
            (k.trim(), MatchOp::Equals, v.trim())
        } else {
            ("", MatchOp::Contains, part)
        };
        if value.is_empty() {
            return Err(format!("selector clause `{part}` has an empty value"));
        }
        let field = if key.is_empty() {
            None
        } else {
            Some(match norm(key).as_str() {
                "role" | "type" | "controltype" => SelectorField::Role,
                "name" | "title" | "label" | "description" => SelectorField::Name,
                "text" | "content" => SelectorField::Text,
                "value" => SelectorField::Value,
                "id" | "automationid" | "auto_id" => SelectorField::Id,
                "app" | "application" | "process" => SelectorField::App,
                "window" => SelectorField::Window,
                "state" | "flag" => SelectorField::State,
                "action" => SelectorField::Action,
                other => return Err(format!("unknown selector field `{other}` in `{part}`")),
            })
        };
        clauses.push(SelectorClause {
            field,
            op,
            value: value.to_string(),
        });
    }
    if clauses.is_empty() {
        return Err("selector is empty".to_string());
    }
    Ok(ElementSelector { clauses })
}

/// Normalizes a backend action name (`AXPress`, `Invoke`, `jump`, `doAction`) into snake_case.
pub fn normalize_action(raw: &str) -> String {
    let mut s = raw.trim().to_string();
    if s.len() > 2 && s.starts_with("AX") && s.as_bytes()[2].is_ascii_uppercase() {
        s = s[2..].to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut prev_lower = false;
    for ch in s.chars() {
        if ch.is_ascii_uppercase() {
            if prev_lower {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
            prev_lower = false;
        } else {
            prev_lower = ch.is_ascii_lowercase();
            if ch == ' ' || ch == '-' {
                out.push('_');
            } else {
                out.push(ch);
            }
        }
    }
    match out.as_str() {
        "invoke" | "do_action" | "doaction" => "press".to_string(),
        "activate" => "click".to_string(),
        other => other.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Raw platform tree
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct RawElement {
    pub role: String,
    pub name: String,
    pub value: Option<String>,
    pub id: String,
    pub bounds: Option<ElementBounds>,
    pub states: Vec<String>,
    pub actions: Vec<String>,
    pub locator: String,
}

#[derive(Debug, Clone, Default)]
pub struct RawNode {
    pub el: RawElement,
    pub children: Vec<RawNode>,
}

#[derive(Debug, Clone, Default)]
pub struct RawTree {
    pub app: String,
    pub window_title: String,
    pub window_id: String,
    pub root: RawNode,
    pub truncated: bool,
    pub bounds_note: Option<&'static str>,
}

#[derive(Debug, Clone)]
pub(crate) enum RawOutcome {
    Tree(Box<RawTree>),
    Unavailable {
        backend: &'static str,
        reason: String,
        hint: String,
        /// The underlying connection is presumed dead and should be re-established.
        broken: bool,
    },
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    Redacted {
        app: String,
        window_title: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObserveOptions {
    pub window: Option<String>,
    pub app: Option<String>,
    pub root_ref: Option<String>,
    pub interactive_only: bool,
    pub max_elements: usize,
}

impl Default for ObserveOptions {
    fn default() -> Self {
        Self {
            window: None,
            app: None,
            root_ref: None,
            interactive_only: true,
            max_elements: DEFAULT_MAX_ELEMENTS,
        }
    }
}

impl ObserveOptions {
    pub fn parse(args: &Value) -> Result<Self, MusedError> {
        let max_elements = parse_f64_forgiving(args.get("max_elements"))
            .map(|v| (v.round() as usize).clamp(1, MAX_OBSERVE_ELEMENTS))
            .unwrap_or(DEFAULT_MAX_ELEMENTS);
        Ok(Self {
            window: parse_str_arg(args.get("window")),
            app: parse_str_arg(args.get("app")),
            root_ref: parse_str_arg(args.get("root_ref")),
            interactive_only: parse_bool_forgiving(args.get("interactive_only"), true),
            max_elements,
        })
    }

    pub fn for_window(app: Option<String>, window: Option<String>) -> Self {
        Self {
            app,
            window,
            ..Self::default()
        }
    }
}

/// Visited-node budget for a walk that should yield at most `max_elements` kept nodes.
pub(crate) fn visited_cap(max_elements: usize) -> usize {
    (max_elements.saturating_mul(4)).clamp(400, 4_000)
}

/// Window the backend should walk, with needles already resolved against the window manager list.
#[derive(Debug, Clone, Default)]
pub(crate) struct ObserveTarget {
    pub window: Option<String>,
    pub app: Option<String>,
    pub root: Option<String>,
}

/// Visited-node budget for a walk that should yield at most `max_elements` kept nodes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WalkBudget {
    pub visited_cap: usize,
    pub per_parent_cap: usize,
    pub max_depth: usize,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub deadline: Duration,
}

impl WalkBudget {
    pub fn for_options(opts: &ObserveOptions) -> Self {
        Self {
            visited_cap: (opts.max_elements.saturating_mul(4)).clamp(400, 4_000),
            per_parent_cap: 120,
            max_depth: 60,
            deadline: Duration::from_millis(4_000),
        }
    }
}

pub fn is_interactive(role: &str, states: &[String], actions: &[String]) -> bool {
    let has = |s: &str| states.iter().any(|x| x == s);
    if !actions.is_empty() || INTERACTIVE_ROLES.contains(&role) {
        return true;
    }
    role == "text" && (has("editable") || has("focusable"))
}

/// Folds platform role spellings (`AXButton`, `ControlType.Button`, `push button`) into the
/// canonical snake_case vocabulary used by selectors and tests. Matching is done on a compact
/// form (case-insensitive, separators removed, `AX`/`ControlType` prefix stripped), so canonical
/// names pass through unchanged.
pub fn clean_role(raw: &str) -> String {
    let compact = raw.trim().replace([' ', '-', '_', '.'], "").to_lowercase();
    let s = compact
        .strip_prefix("controltype")
        .or_else(|| compact.strip_prefix("ax"))
        .unwrap_or(&compact);
    let canonical = match s {
        "button" | "pushbutton" | "splitbutton" | "semanticzoom" => "push_button",
        "checkbox" => "check_box",
        "menubutton" => "menu_button",
        "textfield" | "edit" => "entry",
        "securetextfield" | "passwordtext" => "password_text",
        "textarea" => "text",
        "statictext" | "text" => "label",
        "group" | "layoutarea" | "layoutitem" | "handle" | "matte" | "broker" | "pane" => "panel",
        "window" | "standardwindow" | "floatingwindow" => "window",
        "sheet" | "dialog" | "systemdialog" => "dialog",
        "webarea" | "html" => "document_web",
        "scrollarea" => "scroll_pane",
        "toolbar" | "appbar" => "tool_bar",
        "slider" | "levelindicator" | "thumb" => "slider",
        "popupbutton" | "combobox" => "combo_box",
        "row" | "tablerow" => "table_row",
        "cell" | "dataitem" | "tablecell" => "table_cell",
        "outline" | "browser" => "tree",
        "listitem" => "list_item",
        "treeitem" => "tree_item",
        "progressindicator" | "busyindicator" | "relevanceindicator" | "progressbar" => {
            "progress_bar"
        }
        "disclosuretriangle" => "toggle_button",
        "incrementor" | "spinner" | "spinbutton" => "spin_button",
        "splitgroup" | "splitter" | "splitpane" => "split_pane",
        "tabgroup" | "pagetablist" => "page_tab_list",
        "tabitem" | "pagetab" => "page_tab",
        "helptag" | "tooltip" => "tool_tip",
        "headeritem" | "columnheader" => "column_header",
        "datagrid" | "treetable" => "tree_table",
        "titlebar" => "title_bar",
        "hyperlink" => "link",
        "menubar" => "menu_bar",
        "menuitem" => "menu_item",
        "checkmenuitem" => "check_menu_item",
        "radiomenuitem" => "radio_menu_item",
        "tearoffmenuitem" => "tearoff_menu_item",
        "radiobutton" => "radio_button",
        "togglebutton" => "toggle_button",
        "statusbar" => "status_bar",
        "document" | "documentframe" => "document_frame",
        "documentweb" => "document_web",
        "scrollpane" => "scroll_pane",
        "infobar" => "info_bar",
        "levelbar" => "level_bar",
        "imagemap" => "image_map",
        "listbox" => "list_box",
        "popupmenu" => "popup_menu",
        "scrollbar" => "scroll_bar",
        "acceleratorlabel" => "accelerator_label",
        "colorchooser" => "color_chooser",
        "fontchooser" => "font_chooser",
        "filechooser" => "file_chooser",
        "dateeditor" => "date_editor",
        "directorypane" => "directory_pane",
        "drawingarea" => "drawing_area",
        "internalframe" => "internal_frame",
        "layeredpane" => "layered_pane",
        "tablecolumnheader" => "table_column_header",
        "tablerowheader" => "table_row_header",
        "pushbuttonmenu" => "push_button_menu",
        other => other,
    };
    canonical.to_string()
}

/// Sensitive password-manager trees are refused exactly like their window titles are redacted.
pub fn sensitive_reason(app: &str, title: &str) -> Option<&'static str> {
    if is_sensitive_text(app) || is_sensitive_text(title) {
        return Some("sensitive password/credential application");
    }
    None
}

pub fn escape_inline(text: &str, max_chars: usize) -> String {
    let mut out = String::with_capacity(text.len().min(max_chars * 2));
    for ch in text.chars() {
        if ch == '"' || ch == '\\' {
            out.push('\\');
            out.push(ch);
        } else if ch.is_control() {
            out.push(' ');
        } else {
            out.push(ch);
        }
        if out.chars().count() >= max_chars {
            out.push('\u{2026}');
            break;
        }
    }
    out
}

/// Session-stable ref allocator: an element keeps its ref across epochs while its identity
/// (app, window, role, name, ancestors and occurrence among identical siblings) is unchanged,
/// and a number is never handed to a different element during the session.
/// Identity used to keep refs stable: window, role, name, ancestors and the element's index
/// among identical siblings.
type RefKey = ((String, String, String, String, Vec<String>), usize);

fn ref_identity(el: &ObservedElement) -> (String, String, String, String, Vec<String>) {
    (
        el.app.clone(),
        el.window_title.clone(),
        el.role.clone(),
        el.name.clone(),
        el.ancestor_path.clone(),
    )
}

#[derive(Debug, Default)]
pub struct RefAllocator {
    next: usize,
    known: HashMap<RefKey, String>,
}

impl RefAllocator {
    fn assign(&mut self, el: &ObservedElement, occurrence: usize) -> String {
        let key = (ref_identity(el), occurrence);
        if let Some(r) = self.known.get(&key) {
            return r.clone();
        }
        self.next += 1;
        let r = format!("e{}", self.next);
        self.known.insert(key, r.clone());
        r
    }
}

/// Converts a platform tree into a ref'd, filtered, capped snapshot in document order with
/// fresh `e1..eN` numbering.
pub fn build_snapshot(
    tree: RawTree,
    opts: &ObserveOptions,
    epoch: u64,
    backend: &'static str,
    elapsed: Duration,
) -> ObserveSnapshot {
    build_snapshot_with(
        tree,
        opts,
        epoch,
        backend,
        elapsed,
        &mut RefAllocator::default(),
    )
}

/// [`build_snapshot`] with session-stable refs from `refs`.
pub fn build_snapshot_with(
    tree: RawTree,
    opts: &ObserveOptions,
    epoch: u64,
    backend: &'static str,
    elapsed: Duration,
    refs: &mut RefAllocator,
) -> ObserveSnapshot {
    struct Flat {
        el: RawElement,
        path: Vec<usize>,
        ancestors: Vec<String>,
        parent: Option<usize>,
        interactive: bool,
    }
    let cap = visited_cap(opts.max_elements);
    let mut flat: Vec<Flat> = Vec::new();
    let mut truncated = tree.truncated;
    type StackItem = (RawNode, Vec<usize>, Vec<String>, Option<usize>);
    let mut stack: Vec<StackItem> = vec![(tree.root, Vec::new(), Vec::new(), None)];
    while let Some((node, path, ancestors, parent)) = stack.pop() {
        if flat.len() >= cap {
            truncated = true;
            break;
        }
        let interactive = is_interactive(&node.el.role, &node.el.states, &node.el.actions);
        let idx = flat.len();
        flat.push(Flat {
            el: node.el,
            interactive,
            parent,
            path: path.clone(),
            ancestors: ancestors.clone(),
        });
        let mut child_ancestors = ancestors;
        child_ancestors.push(format!(
            "{}:{}",
            flat[idx].el.role,
            escape_inline(&flat[idx].el.name, 40)
        ));
        for (ci, child) in node.children.into_iter().enumerate().rev() {
            if flat.len() + stack.len() >= cap {
                truncated = true;
                break;
            }
            let mut child_path = path.clone();
            child_path.push(ci);
            stack.push((child, child_path, child_ancestors.clone(), Some(idx)));
        }
    }

    // Select nodes: the root always survives; interactive nodes win when the cap bites.
    let mut keep = vec![false; flat.len()];
    let mut kept = 0usize;
    if !flat.is_empty() {
        keep[0] = true;
        kept = 1;
    }
    let interactive_total = flat.iter().filter(|f| f.interactive).count();
    for pass in 0..2 {
        if kept >= opts.max_elements {
            break;
        }
        for (i, f) in flat.iter().enumerate() {
            if kept >= opts.max_elements {
                break;
            }
            if keep[i] {
                continue;
            }
            let wanted = if pass == 0 {
                f.interactive
            } else {
                !opts.interactive_only
            };
            if wanted {
                keep[i] = true;
                kept += 1;
            }
        }
    }
    if kept < interactive_total || (!opts.interactive_only && kept < flat.len()) {
        truncated = true;
    }

    let mut depth_of = vec![0usize; flat.len()];
    for i in 0..flat.len() {
        if let Some(p) = flat[i].parent {
            depth_of[i] = depth_of[p] + usize::from(keep[p]);
        }
    }

    let mut elements = Vec::with_capacity(kept);
    let mut occurrences: HashMap<(String, String, String, String, Vec<String>), usize> =
        HashMap::new();

    for (i, f) in flat.iter().enumerate() {
        if !keep[i] {
            continue;
        }
        let mut states = f.el.states.clone();
        states.retain(|s| s != "disabled" && s != "password");
        if f.interactive && !states.iter().any(|s| s == "enabled") {
            states.push("disabled".to_string());
        }
        if f.el.role == "password_text" {
            states.push("password".to_string());
        }
        states.dedup();
        let value = if f.el.role == "password_text" {
            Some("[redacted]".to_string())
        } else {
            f.el.value.as_deref().map(|v| escape_inline(v, 240))
        };
        let mut element = ObservedElement {
            ref_id: String::new(),
            role: f.el.role.clone(),
            name: escape_inline(&f.el.name, 200),
            value,
            id: f.el.id.clone(),
            bounds: f.el.bounds.filter(|b| b.is_valid()),
            states,
            actions: f.el.actions.clone(),
            app: tree.app.clone(),
            window_title: tree.window_title.clone(),
            interactive: f.interactive,
            depth: depth_of[i],
            path: f.path.clone(),
            ancestor_path: f.ancestors.clone(),
            locator: f.el.locator.clone(),
        };
        let occurrence_key = ref_identity(&element);
        let occurrence = *occurrences.entry(occurrence_key.clone()).or_insert(0);
        occurrences.insert(occurrence_key, occurrence + 1);
        element.ref_id = refs.assign(&element, occurrence);
        elements.push(element);
    }

    ObserveSnapshot {
        epoch,
        backend,
        app: tree.app,
        window_title: tree.window_title,
        window_id: tree.window_id,
        root_ref: elements.first().map(|e| e.ref_id.clone()),
        interactive_only: opts.interactive_only,
        truncated,
        elements,
        elapsed_ms: elapsed.as_millis() as u64,
        bounds_note: tree.bounds_note,
        opts: opts.clone(),
        created: Instant::now(),
    }
}

pub fn header_json(snapshot: &ObserveSnapshot) -> String {
    let mut obj = json!({
        "epoch": snapshot.epoch,
        "backend": snapshot.backend,
        "app": snapshot.app,
        "window": snapshot.window_title,
        "elements": snapshot.elements.len(),
        "truncated": snapshot.truncated,
        "interactive_only": snapshot.interactive_only,
        "elapsed_ms": snapshot.elapsed_ms,
    });
    if let Some(root) = &snapshot.root_ref {
        obj["root_ref"] = Value::String(root.clone());
    }
    if !snapshot.window_id.is_empty() {
        obj["window_id"] = Value::String(snapshot.window_id.clone());
    }
    if let Some(note) = snapshot.bounds_note {
        obj["bounds"] = Value::String(note.to_string());
    }
    obj.to_string()
}

pub const TREE_LEGEND: &str =
    "Tree ([ref] role \"name\" =\"value\" @(x,y,w,h screen px) flags actions=...):";

/// Compact tree rendering: `[e7] push_button "Open" @(x,y,w,h) focused actions=click`.
pub fn render_tree(snapshot: &ObserveSnapshot) -> String {
    let mut out = String::new();
    for el in &snapshot.elements {
        out.push_str(&render_element(el));
        out.push('\n');
    }
    out
}

pub fn render_element(el: &ObservedElement) -> String {
    let indent = "  ".repeat(el.depth.min(60));
    let mut line = format!("{indent}[{}] {}", el.ref_id, el.role);
    if !el.name.is_empty() {
        line.push_str(&format!(" \"{}\"", escape_inline(&el.name, 80)));
    }
    if let Some(v) = &el.value {
        line.push_str(&format!(" =\"{}\"", escape_inline(v, 120)));
    }
    if let Some(b) = el.bounds {
        line.push_str(&format!(" @({},{},{},{})", b.x, b.y, b.w, b.h));
    }
    let flags: Vec<&str> = el
        .states
        .iter()
        .map(String::as_str)
        .filter(|s| FLAG_STATES.contains(s))
        .collect();
    if !flags.is_empty() {
        line.push(' ');
        line.push_str(&flags.join(" "));
    }
    if !el.actions.is_empty() {
        line.push_str(" actions=");
        line.push_str(&el.actions.join(","));
    }
    line
}

// ---------------------------------------------------------------------------
// Tree diff
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TreeDiff {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub changed: Vec<String>,
    pub unchanged: usize,
}

impl TreeDiff {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty() && self.changed.is_empty()
    }

    pub fn render(&self, before_epoch: u64, after_epoch: u64) -> String {
        let mut out = format!(
            "diff epoch {before_epoch}\u{2192}{after_epoch}: +{} -{} ~{}",
            self.added.len(),
            self.removed.len(),
            self.changed.len()
        );
        if self.is_empty() {
            out.push_str(" (no visible changes)");
            return out;
        }
        for l in self.added.iter().chain(&self.removed).chain(&self.changed) {
            out.push('\n');
            out.push_str(l);
        }
        out
    }
}

type DiffKey = (String, String, String, Vec<String>);

fn diff_key(el: &ObservedElement) -> DiffKey {
    (
        el.app.clone(),
        el.window_title.clone(),
        format!("{}\u{1}{}", el.role, el.name),
        el.ancestor_path.clone(),
    )
}

fn flag_states(el: &ObservedElement) -> Vec<&str> {
    el.states
        .iter()
        .map(String::as_str)
        .filter(|s| FLAG_STATES.contains(s))
        .collect()
}

fn value_change(a: &ObservedElement, b: &ObservedElement) -> Option<String> {
    let mut parts = Vec::new();
    if a.value != b.value {
        parts.push(format!(
            "value \"{}\"\u{2192}\"{}\"",
            a.value.as_deref().unwrap_or(""),
            b.value.as_deref().unwrap_or("")
        ));
    }
    if a.bounds != b.bounds {
        if let (Some(x), Some(y)) = (a.bounds, b.bounds) {
            parts.push(format!(
                "({},{},{},{})\u{2192}({},{},{},{})",
                x.x, x.y, x.w, x.h, y.x, y.y, y.w, y.h
            ));
        }
    }
    let sa = flag_states(a);
    let sb = flag_states(b);
    if sa != sb {
        parts.push(format!("flags [{}\u{2192}{}]", sa.join(","), sb.join(",")));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("; "))
    }
}

fn with_occurrences(elements: &[ObservedElement]) -> Vec<(DiffKey, usize, &ObservedElement)> {
    let mut seen: HashMap<DiffKey, usize> = HashMap::new();
    elements
        .iter()
        .map(|el| {
            let key = diff_key(el);
            let n = seen.entry(key.clone()).or_insert(0);
            let occ = *n;
            *n += 1;
            (key, occ, el)
        })
        .collect()
}

/// Structural diff of two snapshots keyed by identity (ignoring bounds so moved elements are
/// reported as changed rather than removed + added). Repeated identical elements pair up in
/// document order.
pub fn diff_snapshots(before: &ObserveSnapshot, after: &ObserveSnapshot) -> TreeDiff {
    let b = with_occurrences(&before.elements);
    let a = with_occurrences(&after.elements);
    let index = |items: &[(DiffKey, usize, &ObservedElement)]| -> HashMap<DiffKey, Vec<usize>> {
        let mut m: HashMap<DiffKey, Vec<usize>> = HashMap::new();
        for (i, (k, _, _)) in items.iter().enumerate() {
            m.entry(k.clone()).or_default().push(i);
        }
        m
    };
    let after_idx = index(&a);
    let before_idx = index(&b);

    let mut added = Vec::new();
    let mut removed = Vec::new();
    let mut changed = Vec::new();
    let mut unchanged = 0usize;
    for (k, occ, old) in &b {
        match after_idx.get(k).and_then(|v| v.get(*occ)) {
            Some(&ai) => {
                let new = a[ai].2;
                match value_change(old, new) {
                    Some(desc) => changed.push(format!("~ {} \u{2014} {}", new.summary(), desc)),
                    None => unchanged += 1,
                }
            }
            None => removed.push(format!("- {}", old.summary())),
        }
    }
    for (k, occ, new) in &a {
        let known = before_idx.get(k).is_some_and(|v| v.len() > *occ);
        if !known {
            let mut parts = Vec::new();
            if let Some(b) = new.bounds {
                parts.push(format!("@({},{},{},{})", b.x, b.y, b.w, b.h));
            }
            parts.extend(flag_states(new).into_iter().map(str::to_string));
            let mut line = format!("+ {}", new.summary());
            if !parts.is_empty() {
                line.push(' ');
                line.push_str(&parts.join(" "));
            }
            added.push(line);
        }
    }
    TreeDiff {
        added,
        removed,
        changed,
        unchanged,
    }
}

// ---------------------------------------------------------------------------
// Snapshot cache
// ---------------------------------------------------------------------------

#[derive(Default)]
pub(crate) struct ObserveState {
    inner: Mutex<ObserveHistory>,
    /// Serializes observe\u{2192}act sequences so concurrent calls cannot interleave.
    pub run_lock: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct ObserveHistory {
    next_epoch: u64,
    snapshots: VecDeque<Arc<ObserveSnapshot>>,
    refs: RefAllocator,
}

impl ObserveState {
    /// Builds the snapshot with session-stable refs and records it as the newest epoch.
    fn record(
        &self,
        tree: RawTree,
        opts: &ObserveOptions,
        backend: &'static str,
        elapsed: Duration,
    ) -> Arc<ObserveSnapshot> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.next_epoch += 1;
        // Shared, never deep-cloned: history, outcome, settle and act all
        // hold the same Arc; only the element clones in ref resolution copy.
        let snapshot = Arc::new(build_snapshot_with(
            tree,
            opts,
            g.next_epoch,
            backend,
            elapsed,
            &mut g.refs,
        ));
        g.snapshots.push_back(Arc::clone(&snapshot));
        while g.snapshots.len() > SNAPSHOT_HISTORY {
            g.snapshots.pop_front();
        }
        snapshot
    }

    pub(crate) fn latest(&self) -> Option<Arc<ObserveSnapshot>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshots
            .back()
            .cloned()
    }

    /// Newest first.
    pub(crate) fn history(&self) -> Vec<Arc<ObserveSnapshot>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshots
            .iter()
            .rev()
            .cloned()
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Ref resolution
// ---------------------------------------------------------------------------

/// Outcome of a ref lookup across the snapshot history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RefResolution {
    /// Found in the latest snapshot, either directly or re-proved by identity.
    Found {
        element: Box<ObservedElement>,
        by_identity: bool,
        moved: bool,
    },
    /// The element the ref pointed to is gone or changed in the live tree.
    Stale {
        ref_id: String,
        reason: String,
        candidates: Vec<String>,
    },
    /// Identity matches several live elements.
    Ambiguous {
        ref_id: String,
        candidates: Vec<String>,
    },
    /// Never observed in this session.
    Unknown { ref_id: String },
}

impl RefResolution {
    pub fn error_message(&self) -> String {
        match self {
            RefResolution::Found { element, .. } => format!(
                "{} resolved to a live element (not an error)",
                element.summary()
            ),
            RefResolution::Stale {
                ref_id,
                reason,
                candidates,
            } => {
                let mut m = format!("STALE_REF: {ref_id} is stale \u{2014} {reason}. Re-run desktop.observe and use a fresh ref.");
                if !candidates.is_empty() {
                    m.push_str(" Similar elements now: ");
                    m.push_str(&candidates.join(", "));
                    m.push('.');
                }
                m
            }
            RefResolution::Ambiguous { ref_id, candidates } => format!(
                "AMBIGUOUS_TARGET: the element behind {ref_id} now matches several live elements: {}. Re-observe and pick a specific ref.",
                candidates.join(", ")
            ),
            RefResolution::Unknown { ref_id } => format!(
                "STALE_REF: `{ref_id}` is not a valid element ref (expected e<number> from desktop.observe). Call desktop.observe first."
            ),
        }
    }
}

fn candidate_hints(latest: &ObserveSnapshot, like: &ObservedElement) -> Vec<String> {
    latest
        .elements
        .iter()
        .filter(|e| {
            !e.name.is_empty()
                && (norm(&e.name) == norm(&like.name)
                    || norm_role(&e.role) == norm_role(&like.role))
        })
        .take(6)
        .map(ObservedElement::summary)
        .collect()
}

/// Looks `ref_id` up in `history` (newest first) and re-proves its identity against the newest
/// snapshot, so a changed UI yields a structured error instead of a blind click.
pub fn resolve_ref(history: &[ObserveSnapshot], ref_input: &str) -> RefResolution {
    resolve_ref_inner(history, ref_input)
}

pub(crate) fn resolve_ref_arc(history: &[Arc<ObserveSnapshot>], ref_input: &str) -> RefResolution {
    resolve_ref_inner(history, ref_input)
}

fn resolve_ref_inner<T: std::borrow::Borrow<ObserveSnapshot>>(
    history: &[T],
    ref_input: &str,
) -> RefResolution {
    let Some(ref_id) = normalize_ref(ref_input) else {
        return RefResolution::Unknown {
            ref_id: ref_input.trim().to_string(),
        };
    };
    let Some((latest, older)) = history.split_first() else {
        return RefResolution::Unknown { ref_id };
    };
    let latest: &ObserveSnapshot = latest.borrow();
    if let Some(element) = latest.find(&ref_id) {
        return RefResolution::Found {
            element: Box::new(element.clone()),
            by_identity: false,
            moved: false,
        };
    }
    let Some((source_epoch, element)) = older.iter().find_map(|s| {
        let s: &ObserveSnapshot = s.borrow();
        s.find(&ref_id).map(|e| (s.epoch, e.clone()))
    }) else {
        return RefResolution::Stale {
            ref_id: ref_id.clone(),
            reason: format!(
                "it is not part of the current tree (epoch {}) and no earlier observation in this session contained it",
                latest.epoch
            ),
            candidates: Vec::new(),
        };
    };
    let identity = element.identity();
    let strict: Vec<&ObservedElement> = latest
        .elements
        .iter()
        .filter(|e| e.identity() == identity)
        .collect();
    if strict.len() == 1 {
        return RefResolution::Found {
            element: Box::new(strict[0].clone()),
            by_identity: true,
            moved: false,
        };
    }
    let loose: Vec<&ObservedElement> = latest
        .elements
        .iter()
        .filter(|e| identity.same_element_ignoring_bounds(&e.identity()))
        .collect();
    match loose.len() {
        1 => RefResolution::Found {
            element: Box::new(loose[0].clone()),
            by_identity: true,
            moved: true,
        },
        0 => RefResolution::Stale {
            ref_id,
            reason: format!(
                "the element it pointed to ({} from epoch {}) no longer exists in the live tree (epoch {})",
                element.summary(),
                source_epoch,
                latest.epoch
            ),
            candidates: candidate_hints(latest, &element),
        },
        _ => RefResolution::Ambiguous {
            ref_id,
            candidates: loose
                .iter()
                .take(8)
                .map(|e| e.summary())
                .collect(),
        },
    }
}

/// Picks the single best match for a selector, preferring visible enabled elements.
pub fn pick_selector_match(matches: Vec<&ObservedElement>) -> Result<&ObservedElement, String> {
    if matches.is_empty() {
        return Err(
            "NOT_FOUND: no element matches the selector in the current tree. Re-observe (desktop.observe) and use a returned `ref`, or refine the selector (role:Button && name:Submit)."
                .to_string(),
        );
    }
    if matches.len() == 1 {
        return Ok(matches[0]);
    }
    let visible: Vec<&ObservedElement> = matches
        .iter()
        .copied()
        .filter(|e| e.is_visible() && e.is_enabled())
        .collect();
    if visible.len() == 1 {
        return Ok(visible[0]);
    }
    let pool: Vec<&ObservedElement> = if visible.is_empty() { matches } else { visible };
    let list = pool
        .iter()
        .take(8)
        .map(|e| e.summary())
        .collect::<Vec<_>>()
        .join(", ");
    Err(format!(
        "AMBIGUOUS_TARGET: {} elements match ({list}). Disambiguate with a tighter selector (name=..., id=..., state:focused) or act by `ref`.",
        pool.len()
    ))
}

/// Resolves a selector against the most recent snapshot.
pub fn resolve_selector(
    history: &[ObserveSnapshot],
    selector_input: &str,
) -> Result<ObservedElement, String> {
    resolve_selector_inner(history, selector_input)
}

pub(crate) fn resolve_selector_arc(
    history: &[Arc<ObserveSnapshot>],
    selector_input: &str,
) -> Result<ObservedElement, String> {
    resolve_selector_inner(history, selector_input)
}

fn resolve_selector_inner<T: std::borrow::Borrow<ObserveSnapshot>>(
    history: &[T],
    selector_input: &str,
) -> Result<ObservedElement, String> {
    let selector = parse_selector(selector_input)?;
    let Some(latest) = history.first().map(|s| s.borrow()) else {
        return Err("NOT_FOUND: no observation yet; call desktop.observe first.".to_string());
    };
    pick_selector_match(latest.matches(&selector)).map(|e| (*e).clone())
}

// ---------------------------------------------------------------------------
// Act / return-state types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActAction {
    Click,
    DoubleClick,
    RightClick,
    SetValue,
    Focus,
    Scroll,
}

impl ActAction {
    pub fn parse(args: &Value) -> Result<Self, MusedError> {
        let raw = args
            .get("action")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty() && !s.trim().eq_ignore_ascii_case("act"))
            .or_else(|| args.get("act").and_then(|v| v.as_str()))
            .ok_or_else(|| {
                MusedError::Validation(
                    "Missing `action` for desktop.act: expected click, double_click, right_click, set_value, focus or scroll."
                        .into(),
                )
            })?;
        match raw.trim().to_ascii_lowercase().as_str() {
            "click" => Ok(ActAction::Click),
            "double_click" | "doubleclick" | "dblclick" => Ok(ActAction::DoubleClick),
            "right_click" | "rightclick" => Ok(ActAction::RightClick),
            "set_value" | "setvalue" | "set_text" | "type" | "type_text" => Ok(ActAction::SetValue),
            "focus" => Ok(ActAction::Focus),
            "scroll" => Ok(ActAction::Scroll),
            other => Err(MusedError::Validation(format!(
                "Invalid desktop.act action `{other}`; expected click, double_click, right_click, set_value, focus or scroll."
            ))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            ActAction::Click => "click",
            ActAction::DoubleClick => "double_click",
            ActAction::RightClick => "right_click",
            ActAction::SetValue => "set_value",
            ActAction::Focus => "focus",
            ActAction::Scroll => "scroll",
        }
    }

    pub fn verb(&self) -> &'static str {
        match self {
            ActAction::Click => "Clicked",
            ActAction::DoubleClick => "Double-clicked",
            ActAction::RightClick => "Right-clicked",
            ActAction::SetValue => "Set value of",
            ActAction::Focus => "Focused",
            ActAction::Scroll => "Scrolled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReturnState {
    None,
    Diff,
    Tree,
    Screenshot,
}

impl ReturnState {
    pub fn parse(val: Option<&Value>) -> Result<Self, MusedError> {
        let Some(v) = val else {
            return Ok(Self::None);
        };
        if v.is_null() {
            return Ok(Self::None);
        }
        match v.as_str().map(str::trim).map(str::to_ascii_lowercase) {
            Some(s) if s.is_empty() || s == "none" => Ok(Self::None),
            Some(s) if s == "diff" => Ok(Self::Diff),
            Some(s) if s == "tree" => Ok(Self::Tree),
            Some(s) if s == "screenshot" => Ok(Self::Screenshot),
            Some(other) => Err(MusedError::Validation(format!(
                "Invalid return_state `{other}`; expected none, diff, tree or screenshot."
            ))),
            None => Err(MusedError::Validation(
                "return_state must be a string: none, diff, tree or screenshot.".into(),
            )),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Diff => "diff",
            Self::Tree => "tree",
            Self::Screenshot => "screenshot",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct ScrollParams {
    pub direction: Option<String>,
    pub amount: Option<u32>,
}

impl ScrollParams {
    pub fn parse(args: &Value) -> Result<Self, MusedError> {
        let direction = parse_str_arg(args.get("direction")).map(|mut d| {
            d.make_ascii_lowercase();
            d
        });
        if let Some(d) = &direction {
            if !matches!(d.as_str(), "up" | "down" | "left" | "right") {
                return Err(MusedError::Validation(format!(
                    "Invalid scroll direction '{d}'; expected up, down, left, or right."
                )));
            }
        }
        let amount =
            parse_f64_forgiving(args.get("amount")).map(|v| (v.round() as u32).clamp(1, 50));
        Ok(Self { direction, amount })
    }

    pub fn direction_str(&self) -> &str {
        self.direction.as_deref().unwrap_or("down")
    }

    pub fn amount_val(&self) -> u32 {
        self.amount.unwrap_or(3)
    }
}

/// How an act target was specified.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ActSpec {
    Ref(String),
    Selector(String),
    Point {
        x: f64,
        y: f64,
        space: Option<String>,
    },
}

impl ActSpec {
    pub fn parse(args: &Value) -> Result<Self, MusedError> {
        if let Some(r) = parse_str_arg(args.get("ref")) {
            return Ok(Self::Ref(r));
        }
        if let Some(s) = parse_str_arg(args.get("selector")) {
            return Ok(Self::Selector(s));
        }
        if args.get("x").is_some() || args.get("y").is_some() || args.get("loc").is_some() {
            let (x, y) = parse_xy_forgiving(args)?;
            return Ok(Self::Point {
                x,
                y,
                space: parse_str_arg(args.get("coordinate_space")),
            });
        }
        Err(MusedError::Validation(
            "desktop.act needs a target: pass `ref` (e.g. \"e12\"), `selector` (e.g. \"role:Button && name:Submit\") or `x`/`y` coordinates."
                .into(),
        ))
    }
}

/// A resolved act target together with the (pre-action) snapshot it came from.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedTarget {
    pub element: Option<ObservedElement>,
    pub point: Option<(i32, i32, &'static str, (f64, f64))>,
    pub snapshot: Option<Arc<ObserveSnapshot>>,
    /// The ref was re-proved by identity after the element moved or was resized.
    pub moved: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NativeAction {
    Click { index: usize },
    Focus,
    SetValue { value: String },
}

// ---------------------------------------------------------------------------
// wait_for conditions
// ---------------------------------------------------------------------------

/// Parses an optional `since` observation epoch (`3`, `"3"`, `"e3"`, `"epoch:3"`, `"obs_3"`).
pub fn parse_since_epoch(val: Option<&Value>) -> Result<Option<u64>, MusedError> {
    let Some(v) = val.filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let parsed = match v {
        Value::Number(n) => n.as_u64().or_else(|| {
            n.as_f64()
                .filter(|f| *f >= 1.0 && f.fract() == 0.0)
                .map(|f| f as u64)
        }),
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            let stripped = trimmed
                .strip_prefix("epoch:")
                .or_else(|| trimmed.strip_prefix("obs_"))
                .or_else(|| trimmed.strip_prefix("obs:"))
                .or_else(|| trimmed.strip_prefix('#'))
                .or_else(|| trimmed.strip_prefix('e'))
                .or_else(|| trimmed.strip_prefix('E'))
                .unwrap_or(trimmed)
                .trim();
            stripped.parse::<u64>().ok()
        }
        _ => None,
    };
    match parsed.filter(|&e| e >= 1) {
        Some(epoch) => Ok(Some(epoch)),
        None => Err(MusedError::Validation(
            "Invalid `since` epoch: expected a positive integer epoch from a previous desktop.observe header."
                .into(),
        )),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WaitCondition {
    pub element: Option<String>,
    pub text: Option<String>,
    pub window: Option<String>,
    pub frame_change: bool,
    pub stable: bool,
    pub stable_ms: u64,
    pub timeout_secs: f64,
}

impl WaitCondition {
    pub fn parse(args: &Value) -> Result<Self, MusedError> {
        let cond = Self {
            element: parse_str_arg(args.get("element"))
                .or_else(|| parse_str_arg(args.get("selector"))),
            text: parse_str_arg(args.get("text")),
            window: parse_str_arg(args.get("window")),
            frame_change: parse_bool_forgiving(
                args.get("frame_change").or_else(|| args.get("changed")),
                false,
            ),
            stable: parse_bool_forgiving(args.get("stable"), false),
            stable_ms: parse_f64_forgiving(args.get("stable_ms"))
                .map(|v| (v.round() as u64).clamp(MIN_STABLE_MS, MAX_STABLE_MS))
                .unwrap_or(DEFAULT_STABLE_MS),
            timeout_secs: parse_f64_forgiving(args.get("timeout_secs"))
                .unwrap_or(15.0)
                .clamp(WAIT_FOR_MIN_TIMEOUT_SECS, MAX_WAIT_FOR_TIMEOUT_SECS),
        };
        if cond.element.is_none()
            && cond.text.is_none()
            && cond.window.is_none()
            && !cond.frame_change
            && !cond.stable
        {
            return Err(MusedError::Validation(
                "desktop.wait_for needs at least one condition: `element` (selector or ref), `text`, `window`, `frame_change: true` or `stable: true`."
                    .into(),
            ));
        }
        Ok(cond)
    }

    pub fn needs_tree(&self) -> bool {
        self.element.is_some() || self.text.is_some()
    }

    pub fn describe(&self) -> String {
        let mut parts = Vec::new();
        if let Some(e) = &self.element {
            parts.push(format!("element `{e}`"));
        }
        if let Some(t) = &self.text {
            parts.push(format!("text `{t}`"));
        }
        if let Some(w) = &self.window {
            parts.push(format!("window `{w}`"));
        }
        if self.frame_change {
            parts.push("a screen frame change".to_string());
        }
        if self.stable {
            parts.push(format!("screen stable for {}ms", self.stable_ms));
        }
        parts.join(" and ")
    }

    fn element_matches(&self, snapshot: &ObserveSnapshot) -> Vec<ObservedElement> {
        let Some(spec) = &self.element else {
            return Vec::new();
        };
        if is_ref(spec) {
            match resolve_ref(std::slice::from_ref(snapshot), spec) {
                RefResolution::Found { element, .. } => vec![*element],
                _ => Vec::new(),
            }
        } else {
            match parse_selector(spec) {
                Ok(sel) => snapshot.matches(&sel).into_iter().cloned().collect(),
                Err(_) => Vec::new(),
            }
        }
    }

    fn text_matches(&self, snapshot: &ObserveSnapshot) -> Vec<ObservedElement> {
        let Some(needle) = &self.text else {
            return Vec::new();
        };
        let n = norm(needle);
        snapshot
            .elements
            .iter()
            .filter(|e| {
                norm(&e.name).contains(&n)
                    || e.value.as_deref().is_some_and(|v| norm(v).contains(&n))
            })
            .cloned()
            .collect()
    }
}

/// Sleep between `desktop.wait_for` polls. The target period starts at 150ms (a target
/// that appears immediately is still caught fast) and the poll frequency decays by
/// 1.3x per attempt up to a 600ms period, so a long wait stops hammering the
/// accessibility tree / screen capture at a fixed rate. Duty is bounded: the sleep is
/// at least twice the measured cost of the last poll, so polling never occupies more
/// than ~1/3 of wall time however expensive a tree walk is, and never more than 1s,
/// so detection latency stays bounded. (The old schedule slept `clamp(max_poll, 120ms,
/// 1s)` after every poll: ~50% duty forever, and one slow poll slowed every later poll.)
pub fn wait_for_poll_sleep(poll_cost: Duration, attempt: u32) -> Duration {
    let target_ms = (150.0 * 1.3f64.powi(attempt.min(12) as i32)).min(600.0);
    let target = Duration::from_secs_f64(target_ms / 1000.0);
    let duty_bound = poll_cost.saturating_mul(2);
    target
        .saturating_sub(poll_cost)
        .max(duty_bound)
        .min(Duration::from_millis(1_000))
}

// ---------------------------------------------------------------------------
// Platform-agnostic implementation on BuiltInDesktop
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub(crate) enum ObserveOutcome {
    Snapshot(Arc<ObserveSnapshot>),
    Unavailable {
        backend: &'static str,
        reason: String,
        hint: String,
    },
    Redacted {
        app: String,
        window_title: String,
    },
}

pub(crate) fn observe_backend_name() -> &'static str {
    #[cfg(target_os = "linux")]
    {
        OBSERVE_BACKEND_ATSPI
    }
    #[cfg(target_os = "macos")]
    {
        OBSERVE_BACKEND_MACOS_AX
    }
    #[cfg(target_os = "windows")]
    {
        OBSERVE_BACKEND_WINDOWS_UIA
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        OBSERVE_BACKEND_NONE
    }
}

/// How long a snapshot from `backend` may be trusted before an act by ref re-observes.
pub fn snapshot_trust(backend: &str) -> Duration {
    match backend {
        OBSERVE_BACKEND_ATSPI => FAST_BACKEND_TRUST,
        _ => SLOW_BACKEND_TRUST,
    }
}

/// Placeholder for platforms without an accessibility bridge.
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
pub(crate) struct A11yState;

/// Placeholder for platforms without an accessibility bridge.
#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
impl Default for A11yState {
    fn default() -> Self {
        Self
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
impl BuiltInDesktop {
    pub(crate) async fn raw_observe(
        &self,
        _target: &ObserveTarget,
        _opts: &ObserveOptions,
        _cancel: &CancellationToken,
    ) -> Result<RawOutcome, MusedError> {
        Ok(RawOutcome::Unavailable {
            backend: OBSERVE_BACKEND_NONE,
            reason: "semantic observation is not supported on this platform".to_string(),
            hint: "Use desktop.screenshot with coordinate_space=\"screenshot\".".to_string(),
            broken: false,
        })
    }

    pub(crate) async fn raw_native_action(
        &self,
        _locator: &str,
        _action: &NativeAction,
    ) -> Result<bool, String> {
        Ok(false)
    }
}

impl BuiltInDesktop {
    /// Observes the target window and records the snapshot as the newest epoch.
    pub(crate) async fn observe_tree(
        &self,
        opts: &ObserveOptions,
        cancel: &CancellationToken,
    ) -> Result<ObserveOutcome, MusedError> {
        if cancel.is_cancelled() {
            return Err(MusedError::Validation("Cancelled".into()));
        }
        if !allow_sensitive_apps(self.env()) {
            if let Some(app) = opts.app.as_deref() {
                if sensitive_reason(app, "").is_some() {
                    return Ok(ObserveOutcome::Redacted {
                        app: app.to_string(),
                        window_title: opts.window.clone().unwrap_or_default(),
                    });
                }
            }
            if let Some(w) = opts.window.as_deref() {
                if sensitive_reason("", w).is_some() {
                    return Ok(ObserveOutcome::Redacted {
                        app: opts.app.clone().unwrap_or_default(),
                        window_title: w.to_string(),
                    });
                }
            }
        }
        let mut target = ObserveTarget {
            window: opts.window.clone(),
            app: opts.app.clone(),
            root: None,
        };
        if let Some(root_ref) = opts.root_ref.as_deref() {
            match resolve_ref_arc(&self.observe.history(), root_ref) {
                RefResolution::Found { element, .. } => {
                    target.root = Some(element.locator.clone());
                    // Keep the window identity so refs stay stable below the subtree.
                    target.app.get_or_insert(element.app.clone());
                    target
                        .window
                        .get_or_insert_with(|| element.window_title.clone());
                }
                other => return Err(MusedError::Validation(other.error_message())),
            }
        }
        let started = Instant::now();
        let outcome = self.raw_observe(&target, opts, cancel).await?;
        let elapsed = started.elapsed();
        match outcome {
            RawOutcome::Tree(tree) => {
                let snapshot = self
                    .observe
                    .record(*tree, opts, observe_backend_name(), elapsed);
                Ok(ObserveOutcome::Snapshot(snapshot))
            }
            RawOutcome::Unavailable {
                backend,
                reason,
                hint,
                broken,
            } => {
                if broken {
                    self.a11y_mark_broken().await;
                }
                Ok(ObserveOutcome::Unavailable {
                    backend,
                    reason,
                    hint,
                })
            }
            RawOutcome::Redacted { app, window_title } => {
                Ok(ObserveOutcome::Redacted { app, window_title })
            }
        }
    }

    /// Re-observes when the latest snapshot is too old to trust for a ref/selector action.
    pub(crate) async fn snapshot_for_act(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Arc<ObserveSnapshot>, MusedError> {
        let latest = self.observe.latest();
        let stale = latest
            .as_ref()
            .is_none_or(|s| s.age() > snapshot_trust(s.backend));
        if let Some(fresh) = latest.as_ref().filter(|_| !stale) {
            return Ok(Arc::clone(fresh));
        }
        let opts = latest.as_ref().map(|s| s.opts.clone()).unwrap_or_default();
        match self.observe_tree(&opts, cancel).await? {
            ObserveOutcome::Snapshot(s) => Ok(s),
            ObserveOutcome::Redacted { .. } => Err(MusedError::Validation(
                "Refused to read the accessibility tree of a sensitive password/credential application."
                    .into(),
            )),
            ObserveOutcome::Unavailable { backend, reason, hint } => {
                if let Some(s) = latest.filter(|s| s.age() < SLOW_BACKEND_TRUST) {
                    return Ok(s);
                }
                Err(MusedError::Validation(format!(
                    "observe backend `{backend}` unavailable: {reason}. {hint}"
                )))
            }
        }
    }

    pub(super) async fn tool_observe(
        &self,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<McpCallOutput, MusedError> {
        let opts = ObserveOptions::parse(args)?;
        let since_epoch = parse_since_epoch(args.get("since"))?;
        let include_screenshot = parse_bool_forgiving(args.get("include_screenshot"), false);
        let _guard = self.observe.run_lock.lock().await;
        let prev_for_since =
            since_epoch.and_then(|ep| self.observe.history().into_iter().find(|s| s.epoch == ep));
        let outcome = self.observe_tree(&opts, &cancel).await?;
        let mut text = match outcome {
            ObserveOutcome::Snapshot(snap) => {
                let mut t = header_json(&snap);
                t.push('\n');
                if let Some(prev) = prev_for_since.as_ref() {
                    t.push_str(&diff_snapshots(prev, &snap).render(prev.epoch, snap.epoch));
                    t.push('\n');
                } else {
                    if let Some(ep) = since_epoch {
                        t.push_str(&format!(
                            "Note: previous epoch {ep} is not in session history; returning full tree.\n"
                        ));
                    }
                    t.push_str(TREE_LEGEND);
                    t.push('\n');
                    t.push_str(&render_tree(&snap));
                }
                if let Some(note) = snap.bounds_note {
                    t.push_str(&format!("Note: {note}.\n"));
                }
                t.push_str(
                    "Act with desktop.act(ref=\"eN\", action=...). Refs are re-validated against the live tree before acting (STALE_REF / AMBIGUOUS_TARGET instead of misclicks).\n",
                );
                t
            }
            ObserveOutcome::Unavailable {
                backend,
                reason,
                hint,
            } => {
                let windows = self.window_summary_lines(12).await;
                let mut t = format!(
                    "{}\nAccessibility tree unavailable (backend: {backend}): {reason}\nFix: {hint}\nFallback: desktop.screenshot + coordinate_space=\"screenshot\" clicks.\n",
                    json!({"status": "unavailable", "backend": backend, "reason": reason})
                );
                if !windows.is_empty() {
                    t.push_str("Open windows:\n");
                    t.push_str(&windows);
                }
                t
            }
            ObserveOutcome::Redacted { app, window_title } => format!(
                "{}\nRefused to read the accessibility tree of a sensitive password/credential application. Ask the user to handle it directly.\n",
                json!({"status": "redacted", "app": app, "window": window_title})
            ),
        };
        let mut media = Vec::new();
        if include_screenshot {
            match self.tool_screenshot(&json!({ "quality": 70 })).await {
                Ok(shot) => {
                    text.push('\n');
                    text.push_str(&shot.text);
                    media = shot.media;
                }
                Err(e) => text.push_str(&format!("\n[Screenshot unavailable: {e}]")),
            }
        }
        Ok(McpCallOutput {
            text,
            is_error: false,
            media,
        })
    }

    pub(super) async fn tool_act(
        &self,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<McpCallOutput, MusedError> {
        let action = ActAction::parse(args)?;
        let return_state = ReturnState::parse(args.get("return_state"))?;
        let scroll = ScrollParams::parse(args)?;
        let value = args
            .get("value")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        if action == ActAction::SetValue && value.as_deref().is_none_or(str::is_empty) {
            return Err(MusedError::Validation(
                "desktop.act(action=\"set_value\") requires a non-empty string `value`.".into(),
            ));
        }
        let spec = ActSpec::parse(args)?;
        let _guard = self.observe.run_lock.lock().await;
        self.check_sensitive_frontmost().await?;

        let started = Instant::now();
        let mut resolved = ResolvedTarget {
            element: None,
            point: None,
            snapshot: None,
            moved: false,
        };
        match &spec {
            ActSpec::Point { x, y, space } => {
                let ((sx, sy), used) = self.resolve_coordinates(*x, *y, space.as_deref());
                resolved.point = Some((sx, sy, used, (*x, *y)));
            }
            ActSpec::Ref(r) => {
                // Malformed refs are rejected before any backend is consulted.
                if !is_ref(r) {
                    return Err(MusedError::Validation(
                        RefResolution::Unknown { ref_id: r.clone() }.error_message(),
                    ));
                }
                let snapshot = self.snapshot_for_act(&cancel).await?;
                let history = self.observe.history();
                match resolve_ref_arc(&history, r) {
                    RefResolution::Found { element, moved, .. } => {
                        resolved.element = Some(*element);
                        resolved.snapshot = Some(snapshot);
                        resolved.moved = moved;
                    }
                    other => return Err(MusedError::Validation(other.error_message())),
                }
            }
            ActSpec::Selector(s) => {
                let snapshot = self.snapshot_for_act(&cancel).await?;
                let history = self.observe.history();
                let element = resolve_selector_arc(&history, s).map_err(MusedError::Validation)?;
                resolved.element = Some(element);
                resolved.snapshot = Some(snapshot);
            }
        }
        let pre_sig = resolved.snapshot.as_deref().map(ObserveSnapshot::signature);
        let opts = resolved
            .snapshot
            .as_ref()
            .map(|s| s.opts.clone())
            .unwrap_or_default();

        // Input backends serialize internally per call; hold the input lock across the whole
        // action so click + select-all + type sequences stay atomic.
        let (summary, method) = {
            let _input_guard = self.input.lock.lock().await;
            self.perform_act_action(&action, &resolved, value.as_deref(), &scroll, &cancel)
                .await?
        };
        let act_ms = started.elapsed().as_millis();
        let (settle_ms, settled) = self.settle(pre_sig, &opts, &cancel).await;
        let mut text = format!("{summary} via {method} (act {act_ms}ms, settle {settle_ms}ms).");
        if resolved.moved {
            text.push_str(" Element moved since it was observed; acted on its current bounds.");
        }
        let (extra, media) = self
            .render_return_state(
                return_state,
                resolved.snapshot.as_deref(),
                settled.as_deref(),
                &opts,
                &cancel,
            )
            .await;
        if !extra.is_empty() {
            text.push('\n');
            text.push_str(&extra);
        }
        Ok(McpCallOutput {
            text,
            is_error: false,
            media,
        })
    }

    /// Performs the action, preferring the native semantic action and falling back to pointer
    /// input at the element's center when the native path fails.
    async fn perform_act_action(
        &self,
        action: &ActAction,
        resolved: &ResolvedTarget,
        value: Option<&str>,
        scroll: &ScrollParams,
        cancel: &CancellationToken,
    ) -> Result<(String, String), MusedError> {
        if cancel.is_cancelled() {
            return Err(MusedError::Validation("Cancelled".into()));
        }
        let element = resolved.element.as_ref();
        let describe = |method: &str| -> String {
            match element {
                Some(el) => {
                    let mut s = format!("{} {}", action.verb(), el.summary());
                    if let Some(b) = el.bounds {
                        let (cx, cy) = b.center();
                        s.push_str(&format!(" at ({cx},{cy})"));
                    }
                    let _ = method;
                    s
                }
                None => {
                    let (sx, sy, space, (fx, fy)) =
                        resolved.point.unwrap_or((0, 0, "screen", (0.0, 0.0)));
                    match action {
                        ActAction::Scroll => format!(
                            "{} {} {} at screen ({sx}, {sy})",
                            action.verb(),
                            scroll.direction_str(),
                            scroll.amount_val()
                        ),
                        _ => format!(
                            "{} at screen ({sx}, {sy}) [from {space} ({fx:.0}, {fy:.0})]",
                            action.verb()
                        ),
                    }
                }
            }
        };
        let center = element
            .and_then(|el| el.bounds.map(|b| b.center()))
            .or(resolved.point.map(|(sx, sy, _, _)| (sx, sy)));

        match action {
            ActAction::Click | ActAction::DoubleClick | ActAction::RightClick => {
                if let Some(el) = element {
                    if *action == ActAction::Click {
                        if let Some(index) = el.click_action_index() {
                            let native = self
                                .raw_native_action(&el.locator, &NativeAction::Click { index })
                                .await;
                            match native {
                                Ok(true) => {
                                    return Ok((
                                        describe("native"),
                                        format!("native action `{}`", el.actions[index]),
                                    ));
                                }
                                Ok(false) => {
                                    tracing::debug!("native click on {} returned false", el.ref_id);
                                }
                                Err(e) => {
                                    tracing::debug!("native click on {} failed: {e}", el.ref_id);
                                }
                            }
                        }
                    }
                }
                let Some((cx, cy)) = center else {
                    return Err(MusedError::Validation(
                        "The element has no usable screen bounds and no native click action; re-observe with include_screenshot=true and click by coordinates."
                            .into(),
                    ));
                };
                let (button, count) = match action {
                    ActAction::DoubleClick => ("left", 2),
                    ActAction::RightClick => ("right", 1),
                    _ => ("left", 1),
                };
                self.exec_click(cx, cy, button, count).await?;
                Ok((
                    describe("pointer"),
                    "pointer click at element center".to_string(),
                ))
            }
            ActAction::Focus => {
                if let Some(el) = element {
                    if self
                        .raw_native_action(&el.locator, &NativeAction::Focus)
                        .await
                        .unwrap_or(false)
                    {
                        return Ok((describe("native"), "native focus".to_string()));
                    }
                }
                let Some((cx, cy)) = center else {
                    return Err(MusedError::Validation(
                        "The element has no usable screen bounds to click for focusing.".into(),
                    ));
                };
                self.exec_click(cx, cy, "left", 1).await?;
                Ok((describe("pointer"), "pointer click to focus".to_string()))
            }
            ActAction::SetValue => {
                let value = value.unwrap_or_default();
                if let Some(el) = element {
                    match self
                        .raw_native_action(
                            &el.locator,
                            &NativeAction::SetValue {
                                value: value.to_string(),
                            },
                        )
                        .await
                    {
                        Ok(true) => {
                            return Ok((
                                format!("{} to \"{value}\"", describe("native")),
                                "native set_value".to_string(),
                            ))
                        }
                        Ok(false) => {
                            tracing::debug!("native set_value on {} returned false", el.ref_id)
                        }
                        Err(e) => tracing::debug!("native set_value on {} failed: {e}", el.ref_id),
                    }
                }
                let Some((cx, cy)) = center else {
                    return Err(MusedError::Validation(
                        "The element has no usable screen bounds to click before typing the value."
                            .into(),
                    ));
                };
                self.exec_click(cx, cy, "left", 1).await?;
                self.select_all().await?;
                self.type_text(value, "auto", None, 2).await?;
                Ok((
                    format!("{} to \"{value}\"", describe("pointer")),
                    "click + select-all + type".to_string(),
                ))
            }
            ActAction::Scroll => {
                self.exec_scroll(scroll.direction_str(), scroll.amount_val(), center)
                    .await?;
                Ok((describe("pointer"), "pointer scroll".to_string()))
            }
        }
    }

    /// Renders the requested post-action state (`diff`, `tree` or `screenshot`).
    /// `post` is settle's final quiesced snapshot when the caller just settled with the
    /// same `opts`; rendering from it avoids one more tree walk (and epoch record).
    pub(crate) async fn render_return_state(
        &self,
        state: ReturnState,
        pre: Option<&ObserveSnapshot>,
        post: Option<&ObserveSnapshot>,
        opts: &ObserveOptions,
        cancel: &CancellationToken,
    ) -> (String, Vec<McpToolMedia>) {
        self.render_return_state_ex(state, false, pre, post, opts, cancel)
            .await
    }

    pub(crate) async fn render_return_state_ex(
        &self,
        state: ReturnState,
        capture_window: bool,
        pre: Option<&ObserveSnapshot>,
        post: Option<&ObserveSnapshot>,
        opts: &ObserveOptions,
        cancel: &CancellationToken,
    ) -> (String, Vec<McpToolMedia>) {
        match state {
            ReturnState::None => (String::new(), Vec::new()),
            ReturnState::Screenshot => {
                let shot_args = if capture_window {
                    json!({ "quality": 70, "capture": "window" })
                } else {
                    json!({ "quality": 70 })
                };
                let shot_res = {
                    let _cap_guard = self.lanes.acquire(super::DesktopLane::ScreenCapture).await;
                    self.tool_screenshot(&shot_args).await
                };
                match shot_res {
                    Ok(shot) => (shot.text, shot.media),
                    Err(e) => (format!("[Screenshot unavailable: {e}]"), Vec::new()),
                }
            }
            ReturnState::Diff | ReturnState::Tree => {
                let want_diff = state == ReturnState::Diff;
                // Reuse settle's final snapshot when supplied: it is exactly the tree a
                // fresh observe here would return, minus the walk and epoch record.
                let fresh;
                let post = match post {
                    Some(post) => post,
                    None => match self.observe_tree(opts, cancel).await {
                        Ok(ObserveOutcome::Snapshot(snapshot)) => {
                            fresh = snapshot;
                            &fresh
                        }
                        Ok(ObserveOutcome::Unavailable { reason, .. }) => {
                            return (
                                format!("[observe unavailable after action: {reason}]"),
                                Vec::new(),
                            );
                        }
                        Ok(ObserveOutcome::Redacted { .. }) => {
                            return (
                                "[observe refused for a sensitive application]".to_string(),
                                Vec::new(),
                            );
                        }
                        Err(e) => {
                            return (format!("[observe failed after action: {e}]"), Vec::new());
                        }
                    },
                };
                let mut out = String::new();
                match pre.filter(|_| want_diff) {
                    Some(pre_snap) => {
                        out.push_str(
                            &diff_snapshots(pre_snap, post).render(pre_snap.epoch, post.epoch),
                        );
                    }
                    None => {
                        out.push_str(&header_json(post));
                        out.push('\n');
                        out.push_str(TREE_LEGEND);
                        out.push('\n');
                        out.push_str(&render_tree(post));
                    }
                }
                if let Some(note) = post.bounds_note {
                    out.push_str(&format!("\nNote: {note}."));
                }
                (out, Vec::new())
            }
        }
    }

    /// Short quiet-window settle: polls the tree until it stops changing for [`SETTLE_QUIET`]
    /// (hard-capped at [`SETTLE_CAP`]); falls back to a brief fixed sleep without a tree backend.
    /// Returns the elapsed ms plus the final snapshot when the tree quiesced (quiet window
    /// reached or unchanged from `pre_sig`), so callers can render diff/tree from it instead
    /// of walking again. `None` on fallback sleep, observe failure, cancellation, or cap
    /// expiry while still changing: rendering then re-observes and reports as before.
    pub(crate) async fn settle(
        &self,
        pre_sig: Option<u64>,
        opts: &ObserveOptions,
        cancel: &CancellationToken,
    ) -> (u64, Option<Arc<ObserveSnapshot>>) {
        let started = Instant::now();
        let remaining = || SETTLE_CAP.saturating_sub(started.elapsed());
        let first = match tokio::time::timeout(remaining(), self.observe_tree(opts, cancel)).await {
            Ok(Ok(ObserveOutcome::Snapshot(s))) => s,
            _ => {
                let wait = SETTLE_FALLBACK.min(remaining());
                if !wait.is_zero() {
                    tokio::select! {
                        biased;
                        _ = cancel.cancelled() => {}
                        _ = tokio::time::sleep(wait) => {}
                    }
                }
                return (started.elapsed().as_millis() as u64, None);
            }
        };
        let mut last_snapshot = first;
        let mut last = last_snapshot.signature();
        let mut last_change = started;
        let mut quiesced = false;
        loop {
            let rem = remaining();
            if rem.is_zero() {
                break;
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(60).min(rem)) => {}
            }
            let rem = remaining();
            if rem.is_zero() {
                break;
            }
            match tokio::time::timeout(rem, self.observe_tree(opts, cancel)).await {
                Ok(Ok(ObserveOutcome::Snapshot(s))) => {
                    let sig = s.signature();
                    if sig != last {
                        last = sig;
                        last_change = Instant::now();
                    }
                    last_snapshot = s;
                }
                _ => break,
            }
            let unchanged = pre_sig == Some(last) && last_change == started;
            if last_change.elapsed() >= SETTLE_QUIET || unchanged {
                quiesced = true;
                break;
            }
            if started.elapsed() >= SETTLE_CAP {
                break;
            }
        }
        (
            started.elapsed().as_millis() as u64,
            quiesced.then_some(last_snapshot),
        )
    }

    pub(crate) async fn a11y_mark_broken(&self) {
        #[cfg(target_os = "linux")]
        {
            self.a11y.clear();
        }
    }

    /// Waits for an element, text, window, frame change, or visual stability.
    pub(super) async fn tool_wait_for(
        &self,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<McpCallOutput, MusedError> {
        self.tool_wait_for_with_baseline(args, None, cancel).await
    }

    pub(crate) async fn tool_wait_for_with_baseline(
        &self,
        args: &Value,
        initial_frame_hash: Option<String>,
        cancel: CancellationToken,
    ) -> Result<McpCallOutput, MusedError> {
        let cond = WaitCondition::parse(args)?;
        let started = Instant::now();
        let deadline = started + Duration::from_secs_f64(cond.timeout_secs);
        let mut baseline_frame: Option<String> = initial_frame_hash;
        let mut last_stable_hash: Option<String> = None;
        let mut stable_since: Option<Instant> = None;
        let mut attempt: u32 = 0;
        let tree_opts = ObserveOptions::for_window(None, cond.window.clone());
        let mut reported_unavailable: Option<String> = None;
        loop {
            if cancel.is_cancelled() {
                return Err(MusedError::Validation("Cancelled".into()));
            }
            let poll_started = Instant::now();
            let mut matched = String::new();
            let mut ok = true;
            if let Some(w) = &cond.window {
                let windows = self.query_windows().await.unwrap_or_default();
                let n = norm(w);
                match windows
                    .iter()
                    .find(|x| norm(&x.title).contains(&n) || norm(&x.app).contains(&n))
                {
                    Some(win) => {
                        matched.push_str(&format!(
                            "window \"{}\" (app: `{}`, id: `{}`)",
                            win.title, win.app, win.window_id
                        ));
                    }
                    None => ok = false,
                }
            }
            if cond.frame_change || cond.stable {
                match self.capture_frame_hash(&cancel).await {
                    Ok(hash) => {
                        if cond.frame_change {
                            match &baseline_frame {
                                None => {
                                    baseline_frame = Some(hash.clone());
                                    ok = false;
                                }
                                Some(base) if &hash == base => ok = false,
                                Some(_) => {
                                    if !matched.is_empty() {
                                        matched.push_str(" and ");
                                    }
                                    matched.push_str("screen frame changed");
                                }
                            }
                        }
                        if cond.stable {
                            if last_stable_hash.as_deref() == Some(hash.as_str()) {
                                let elapsed_stable =
                                    stable_since.map(|s| s.elapsed()).unwrap_or(Duration::ZERO);
                                if elapsed_stable >= Duration::from_millis(cond.stable_ms) {
                                    if !matched.is_empty() {
                                        matched.push_str(" and ");
                                    }
                                    matched.push_str(&format!(
                                        "screen stable for {}ms",
                                        cond.stable_ms
                                    ));
                                } else {
                                    ok = false;
                                }
                            } else {
                                last_stable_hash = Some(hash);
                                stable_since = Some(Instant::now());
                                ok = false;
                            }
                        }
                    }
                    Err(e) => {
                        return Err(MusedError::Validation(format!(
                            "desktop.wait_for(frame_change/stable) could not capture the screen: {e}"
                        )));
                    }
                }
            }
            if cond.needs_tree() {
                match self.observe_tree(&tree_opts, &cancel).await {
                    Ok(ObserveOutcome::Snapshot(snap)) => {
                        let mut hits = cond.element_matches(&snap);
                        if let Some(t) = cond.text.as_ref() {
                            let text_hits = cond.text_matches(&snap);
                            if !text_hits.is_empty() {
                                if !matched.is_empty() {
                                    matched.push_str(" and ");
                                }
                                let first = &text_hits[0];
                                matched.push_str(&format!("text \"{t}\" in {}", first.summary()));
                                if cond.element.is_some() {
                                    hits.retain(|h| text_hits.iter().any(|t| t.ref_id == h.ref_id));
                                }
                            } else {
                                ok = false;
                            }
                        }
                        if cond.element.is_some() {
                            match hits.first() {
                                Some(h) => {
                                    if !matched.is_empty() {
                                        matched.push_str(" and ");
                                    }
                                    matched.push_str(&format!("element {}", h.summary()));
                                }
                                None => ok = false,
                            }
                        }
                    }
                    Ok(ObserveOutcome::Redacted { .. }) => {
                        return Err(MusedError::Validation(
                            "Refused to observe a sensitive password/credential application."
                                .into(),
                        ));
                    }
                    Ok(ObserveOutcome::Unavailable {
                        backend,
                        reason,
                        hint,
                    }) => {
                        let msg = format!(
                            "observe backend `{backend}` unavailable: {reason}. {hint} Use `window` or `frame_change: true` conditions instead of element/text."
                        );
                        match self.observe.latest() {
                            Some(s) if s.age() < SLOW_BACKEND_TRUST => {
                                reported_unavailable = Some(msg);
                                ok = false;
                            }
                            _ => return Err(MusedError::Validation(msg)),
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
            if ok {
                let mut text = format!(
                    "{}\nMatched {} after {}ms.",
                    json!({"status": "ok", "elapsed_ms": started.elapsed().as_millis(), "condition": cond.describe()}),
                    if matched.is_empty() {
                        cond.describe()
                    } else {
                        matched.clone()
                    },
                    started.elapsed().as_millis()
                );
                if let Some(note) = reported_unavailable {
                    text.push_str(&format!(
                        "\nNote: live tree polling was unavailable ({note}); matched against the last observation."
                    ));
                }
                return Ok(McpCallOutput {
                    text,
                    is_error: false,
                    media: Vec::new(),
                });
            }
            if Instant::now() >= deadline {
                let last = self.observe.latest();
                let detail = match &last {
                    Some(s) => format!(
                        " Last observation (epoch {}): {} elements, backend {}.",
                        s.epoch,
                        s.elements.len(),
                        s.backend
                    ),
                    None => String::new(),
                };
                return Err(MusedError::Validation(format!(
                    "Timed out after {:.1}s waiting for {}.{detail}",
                    cond.timeout_secs,
                    cond.describe()
                )));
            }
            let sleep_for = wait_for_poll_sleep(poll_started.elapsed(), attempt)
                .min(deadline.saturating_duration_since(Instant::now()));
            attempt = attempt.saturating_add(1);
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(MusedError::Validation("Cancelled".into())),
                _ = tokio::time::sleep(sleep_for) => {}
            }
        }
    }
}

/// Cached accessibility connection state (platform specific).
#[cfg(target_os = "linux")]
pub(crate) use atspi::A11yState;
#[cfg(target_os = "linux")]
pub(crate) fn atspi_hint() -> &'static str {
    atspi::hint()
}
#[cfg(target_os = "macos")]
pub(crate) use macos::A11yState;
#[cfg(target_os = "macos")]
pub(crate) fn macos_hint() -> &'static str {
    macos::HINT
}
#[cfg(target_os = "windows")]
pub(crate) use uia::A11yState;
#[cfg(target_os = "windows")]
pub(crate) fn uia_hint() -> &'static str {
    uia::HINT
}

#[cfg(target_os = "linux")]
mod atspi {
    //! AT-SPI2 accessibility tree access over a pure-Rust D-Bus connection (zbus). Only plain
    //! method calls are used, pipelined with bounded concurrency, so walking a window costs a
    //! few round trips per level instead of spawning helper processes.
    use std::collections::{BTreeMap, HashSet, VecDeque};
    use std::str::FromStr;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use futures_util::future::join_all;
    use futures_util::stream::{FuturesUnordered, StreamExt};
    use serde::Serialize;
    use tokio_util::sync::CancellationToken;
    use zbus::connection::Builder;
    use zbus::zvariant::{OwnedObjectPath, OwnedValue, Type, Value};
    use zbus::{Address, Connection};

    use super::{
        is_interactive, normalize_action, ObserveOptions, ObserveTarget, RawOutcome, RawTree,
        WalkBudget, ATSPI_ROLE_NAMES, OBSERVE_BACKEND_ATSPI,
    };
    use crate::desktop::{is_sensitive_text, BuiltInDesktop, WindowInfo};

    const A11Y_BUS_NAME: &str = "org.a11y.Bus";
    const A11Y_BUS_PATH: &str = "/org/a11y/bus";
    const A11Y_STATUS_IFACE: &str = "org.a11y.Status";
    const REGISTRY_NAME: &str = "org.a11y.atspi.Registry";
    const ROOT_PATH: &str = "/org/a11y/atspi/accessible/root";
    const PROPS_IFACE: &str = "org.freedesktop.DBus.Properties";
    const IFACE_ACCESSIBLE: &str = "org.a11y.atspi.Accessible";
    const IFACE_COMPONENT: &str = "org.a11y.atspi.Component";
    const IFACE_ACTION: &str = "org.a11y.atspi.Action";
    const IFACE_TEXT: &str = "org.a11y.atspi.Text";
    const IFACE_EDITABLE_TEXT: &str = "org.a11y.atspi.EditableText";
    const IFACE_VALUE: &str = "org.a11y.atspi.Value";
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(4);
    const CALL_TIMEOUT: Duration = Duration::from_millis(2_500);
    /// Concurrent in-flight D-Bus calls per chunk while walking.
    const CHUNK: usize = 24;
    // AT-SPI state bits (AtspiStateType).
    const STATE_ACTIVE: u32 = 1;
    const STATE_SHOWING: u32 = 25;
    const STATE_VISIBLE: u32 = 30;
    const ROLE_FRAME: u32 = 23;
    const ROLE_PASSWORD_TEXT: u32 = 40;

    pub(crate) type BusResult<T> = Result<T, BusError>;

    #[derive(Debug)]
    pub(crate) enum BusError {
        Timeout,
        Zbus(zbus::Error),
        Fatal(String),
    }

    impl std::fmt::Display for BusError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                BusError::Timeout => write!(f, "timed out talking to the accessibility bus"),
                BusError::Zbus(e) => write!(f, "D-Bus call failed: {e}"),
                BusError::Fatal(m) => write!(f, "{m}"),
            }
        }
    }

    pub(crate) fn hint() -> &'static str {
        "Install & enable AT-SPI (at-spi2-core + `gsettings set org.gnome.desktop.interface toolkit-accessibility true`), run inside the desktop session (DBUS_SESSION_BUS_ADDRESS), and relaunch apps after enabling accessibility: desktop.open_app adds `--force-renderer-accessibility` to Chromium/Electron apps automatically. Apps started before accessibility was enabled expose empty trees until restarted."
    }

    /// Cached accessibility-bus connection (successes are kept for the session; failures are
    /// retried after a short delay so polling loops stay cheap).
    type CachedBus = Option<(Instant, Result<Arc<AtspiBus>, String>)>;

    /// How long a validated root pick may be reused. Covers settle polling
    /// (60ms) and observe bursts; validation runs on every reuse, so a
    /// focus move, new dialog, title change, or a window turning sensitive
    /// invalidates immediately rather than at TTL expiry.
    pub(crate) const ROOT_CACHE_TTL: Duration = Duration::from_millis(600);

    #[derive(Clone)]
    pub(crate) struct CachedRoot {
        pub app_needle: Option<String>,
        pub window_needle: Option<String>,
        pub allow_sensitive: bool,
        pub picked: PickedRoot,
        pub at: Instant,
    }

    #[derive(Default)]
    pub(crate) struct A11yState {
        cached: Mutex<CachedBus>,
        root_cache: Mutex<Option<CachedRoot>>,
    }

    impl A11yState {
        pub(crate) fn clear(&self) {
            *self.cached.lock().unwrap_or_else(|e| e.into_inner()) = None;
            self.clear_root_cache();
        }

        pub(crate) fn clear_root_cache(&self) {
            *self.root_cache.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }

        pub(crate) fn cached_root(
            &self,
            target: &ObserveTarget,
            allow_sensitive: bool,
        ) -> Option<CachedRoot> {
            let g = self.root_cache.lock().unwrap_or_else(|e| e.into_inner());
            let cached = g.as_ref()?;
            if cached.at.elapsed() >= ROOT_CACHE_TTL
                || cached.app_needle != target.app
                || cached.window_needle != target.window
                || cached.allow_sensitive != allow_sensitive
            {
                return None;
            }
            Some(cached.clone())
        }

        pub(crate) fn store_root(
            &self,
            target: &ObserveTarget,
            allow_sensitive: bool,
            picked: &PickedRoot,
        ) {
            if !picked.cacheable {
                return;
            }
            *self.root_cache.lock().unwrap_or_else(|e| e.into_inner()) = Some(CachedRoot {
                app_needle: target.app.clone(),
                window_needle: target.window.clone(),
                allow_sensitive,
                picked: picked.clone(),
                at: Instant::now(),
            });
        }
    }

    /// Revalidates a cached root pick against the live tree with four cheap
    /// calls (window title, app name, app window set, active state) instead
    /// of enumerating every app/window. `None` = invalidate and re-pick;
    /// a window/app that turned sensitive redacts instead of walking.
    pub(crate) async fn validate_cached_root(
        bus: &AtspiBus,
        cached: &CachedRoot,
        allow_sensitive: bool,
    ) -> Option<Pick> {
        let picked = &cached.picked;
        let root = &picked.root;
        // All reads are independent, so issue them concurrently; the
        // checks below still run in the original order (title, app,
        // sensitive-redact, window set, active state) and no tree walk
        // happens before the sensitive check.
        let sibling_futs = picked
            .siblings
            .iter()
            .filter(|(d, p)| !(d == &root.dest && p == &root.path))
            .map(|(d, p)| bus.state_set(d, p))
            .collect::<Vec<_>>();
        let (title_res, app_res, children_res, root_state_res, sibling_states) = tokio::join!(
            bus.get_name(&root.dest, &root.path),
            bus.get_name(&picked.app_dest, &picked.app_path),
            bus.get_children(&picked.app_dest, &picked.app_path),
            async {
                if picked.require_active {
                    Some(bus.state_set(&root.dest, &root.path).await)
                } else {
                    None
                }
            },
            async {
                if picked.require_no_active_sibling {
                    join_all(sibling_futs).await
                } else {
                    Vec::new()
                }
            }
        );
        let title = title_res.ok()?;
        if title != root.window_title {
            return None;
        }
        let app_name = app_res.ok()?;
        if app_name != root.app {
            return None;
        }
        if !allow_sensitive && (is_sensitive_text(&app_name) || is_sensitive_text(&title)) {
            return Some(Pick::Redacted {
                app: app_name,
                window_title: title,
            });
        }
        let mut children: Vec<(String, String)> = children_res
            .ok()?
            .into_iter()
            .map(|(d, p)| (d, p.to_string()))
            .collect();
        let mut siblings = picked.siblings.clone();
        children.sort();
        siblings.sort();
        if children != siblings {
            return None;
        }
        if let Some(states) = root_state_res {
            let states = states.ok()?;
            if !has_state(&states)(STATE_ACTIVE) {
                return None;
            }
        }
        if sibling_states
            .iter()
            .any(|s| matches!(s, Ok(bits) if has_state(bits)(STATE_ACTIVE)))
        {
            return None;
        }
        Some(Pick::Root(picked.clone()))
    }

    pub(crate) struct AtspiBus {
        conn: Connection,
        /// Destinations (unique bus names) whose `GetState` proved to be
        /// an unknown method, so `GetStateSet` is called directly.
        /// Only unknown-method errors populate this; timeouts and other
        /// errors never do. A restarted app gets a new unique name, so
        /// stale entries cannot shadow a fixed implementation.
        state_set_only: Mutex<HashSet<String>>,
    }

    impl AtspiBus {
        fn new(conn: Connection) -> Self {
            Self {
                conn,
                state_set_only: Mutex::new(HashSet::new()),
            }
        }

        pub(crate) async fn connect(env: &BTreeMap<String, String>) -> Result<Self, String> {
            let process = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
            let direct = env
                .get("AT_SPI_BUS_ADDRESS")
                .cloned()
                .or_else(|| process("AT_SPI_BUS_ADDRESS"));
            if let Some(a) = direct {
                return connect_address(Some(&a)).await.map(Self::new);
            }
            let session_addr = env
                .get("DBUS_SESSION_BUS_ADDRESS")
                .cloned()
                .or_else(|| process("DBUS_SESSION_BUS_ADDRESS"));
            let session =
                tokio::time::timeout(CONNECT_TIMEOUT, connect_address(session_addr.as_deref()))
                    .await
                    .map_err(|_| "timed out connecting to the D-Bus session bus".to_string())?
                    .map_err(|e| format!("no D-Bus session bus available ({e})"))?;
            // Best effort: switch accessibility on so that apps expose their trees.
            let enable_body = (A11Y_STATUS_IFACE, "IsEnabled", Value::from(true));
            let enable = session.call_method(
                Some(A11Y_BUS_NAME),
                A11Y_BUS_PATH,
                Some(PROPS_IFACE),
                "Set",
                &enable_body,
            );
            let _ = tokio::time::timeout(Duration::from_millis(800), enable).await;
            let get_addr = session.call_method(
                Some(A11Y_BUS_NAME),
                A11Y_BUS_PATH,
                Some(A11Y_BUS_NAME),
                "GetAddress",
                &(),
            );
            let reply = match tokio::time::timeout(CONNECT_TIMEOUT, get_addr).await {
                Ok(Ok(m)) => m,
                Ok(Err(zbus::Error::MethodError(name, _, _)))
                    if name.as_str().contains("ServiceUnknown") =>
                {
                    return Err("the accessibility bus launcher (org.a11y.Bus, part of at-spi2-core) is not installed or not running".to_string());
                }
                Ok(Err(e)) => return Err(format!("accessibility bus is unavailable ({e})")),
                Err(_) => {
                    return Err(
                        "timed out asking org.a11y.Bus for the accessibility bus address"
                            .to_string(),
                    );
                }
            };
            let addr: String = reply
                .body()
                .deserialize()
                .map_err(|e| format!("invalid org.a11y.Bus.GetAddress reply: {e}"))?;
            if addr.trim().is_empty() {
                return Err("accessibility bus address is empty".to_string());
            }
            connect_address(Some(&addr)).await.map(Self::new)
        }

        pub(crate) async fn call<B, T>(
            &self,
            dest: &str,
            path: &str,
            iface: &str,
            member: &str,
            body: &B,
        ) -> BusResult<T>
        where
            B: Serialize + Type + Sync,
            T: serde::de::DeserializeOwned + Type,
        {
            let fut = self
                .conn
                .call_method(Some(dest), path, Some(iface), member, body);
            match tokio::time::timeout(CALL_TIMEOUT, fut).await {
                Err(_) => Err(BusError::Timeout),
                Ok(Ok(msg)) => {
                    let body = msg.body();
                    body.deserialize().map_err(BusError::Zbus)
                }
                Ok(Err(e)) => Err(BusError::Zbus(e)),
            }
        }

        /// Reads one D-Bus property via `org.freedesktop.DBus.Properties.Get`.
        /// Never calls `Properties.GetAll("org.a11y.atspi.Accessible")`: on Chromium/Electron's
        /// `libatk-bridge-2.0`, `GetAll` triggers an upstream `g_value_type_compatible` /
        /// malformed `a{sv}` assertion that kills Chrome with `SIGABRT`.
        async fn get_prop(
            &self,
            dest: &str,
            path: &str,
            iface: &str,
            prop: &str,
        ) -> BusResult<OwnedValue> {
            self.call::<_, OwnedValue>(dest, path, PROPS_IFACE, "Get", &(iface, prop))
                .await
        }

        async fn get_name(&self, dest: &str, path: &str) -> BusResult<String> {
            self.get_prop(dest, path, IFACE_ACCESSIBLE, "Name")
                .await
                .map(|v| String::try_from(v).unwrap_or_default())
        }

        async fn get_child_count(&self, dest: &str, path: &str) -> BusResult<i32> {
            self.get_prop(dest, path, IFACE_ACCESSIBLE, "ChildCount")
                .await
                .map(|v| i32::try_from(v).unwrap_or(0))
        }

        async fn get_accessible_id(&self, dest: &str, path: &str) -> BusResult<String> {
            self.get_prop(dest, path, IFACE_ACCESSIBLE, "AccessibleId")
                .await
                .map(|v| String::try_from(v).unwrap_or_default())
        }

        async fn get_children(
            &self,
            dest: &str,
            path: &str,
        ) -> BusResult<Vec<(String, OwnedObjectPath)>> {
            self.call(dest, path, IFACE_ACCESSIBLE, "GetChildren", &())
                .await
        }

        async fn get_role(&self, dest: &str, path: &str) -> BusResult<u32> {
            self.call(dest, path, IFACE_ACCESSIBLE, "GetRole", &())
                .await
        }

        async fn state_set(&self, dest: &str, path: &str) -> BusResult<Vec<u32>> {
            if self
                .state_set_only
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(dest)
            {
                return self
                    .call(dest, path, IFACE_ACCESSIBLE, "GetStateSet", &())
                    .await;
            }
            match self
                .call::<_, Vec<u32>>(dest, path, IFACE_ACCESSIBLE, "GetState", &())
                .await
            {
                Ok(bits) => Ok(bits),
                Err(BusError::Zbus(zbus::Error::MethodError(name, _, _)))
                    if name.as_str() == "org.freedesktop.DBus.Error.UnknownMethod" =>
                {
                    {
                        let mut cache = self
                            .state_set_only
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if cache.len() >= 512 {
                            cache.clear();
                        }
                        cache.insert(dest.to_string());
                    }
                    self.call(dest, path, IFACE_ACCESSIBLE, "GetStateSet", &())
                        .await
                }
                // Timeouts and other errors never fall back and never
                // populate the cache: a hung app must not be retried
                // with a second call, and a transient failure must not
                // pin the destination to GetStateSet.
                Err(e) => Err(e),
            }
        }

        async fn extents(&self, dest: &str, path: &str) -> BusResult<(i32, i32, i32, i32)> {
            // 0 = ATSPI_COORD_TYPE_SCREEN
            self.call(dest, path, IFACE_COMPONENT, "GetExtents", &0u32)
                .await
        }

        async fn actions(&self, dest: &str, path: &str) -> BusResult<Vec<String>> {
            let acts: Vec<(String, String, String)> = self
                .call(dest, path, IFACE_ACTION, "GetActions", &())
                .await?;
            let mut out: Vec<String> = Vec::new();
            for (name, _, _) in acts {
                let n = normalize_action(&name);
                if !n.is_empty() && !out.contains(&n) {
                    out.push(n);
                }
            }
            Ok(out)
        }

        async fn text(&self, dest: &str, path: &str) -> BusResult<String> {
            // AT-SPI text offsets are character offsets; only the first
            // 240 characters are ever kept, so never transfer more.
            self.call(dest, path, IFACE_TEXT, "GetText", &(0i32, 240i32))
                .await
        }

        async fn current_value(&self, dest: &str, path: &str) -> BusResult<String> {
            let v = self
                .get_prop(dest, path, IFACE_VALUE, "CurrentValue")
                .await?;
            Ok(owned_value_to_string(&v).unwrap_or_default())
        }
    }

    async fn connect_address(addr: Option<&str>) -> Result<Connection, String> {
        match addr {
            Some(a) => {
                let address =
                    Address::from_str(a).map_err(|e| format!("invalid bus address `{a}`: {e}"))?;
                let builder = Builder::address(address).map_err(|e| e.to_string())?;
                tokio::time::timeout(CONNECT_TIMEOUT, builder.build())
                    .await
                    .map_err(|_| format!("timed out connecting to bus `{a}`"))?
                    .map_err(|e| format!("could not connect to bus `{a}`: {e}"))
            }
            None => tokio::time::timeout(CONNECT_TIMEOUT, Connection::session())
                .await
                .map_err(|_| "timed out connecting to the D-Bus session bus".to_string())?
                .map_err(|e| format!("no D-Bus session bus available ({e})")),
        }
    }

    fn owned_value_to_string(v: &OwnedValue) -> Option<String> {
        if let Ok(s) = String::try_from(v.clone()) {
            return Some(s);
        }
        if let Ok(b) = bool::try_from(v.clone()) {
            return Some(b.to_string());
        }
        if let Ok(f) = f64::try_from(v.clone()) {
            return Some(format!("{f}"));
        }
        if let Ok(i) = i64::try_from(v.clone()) {
            return Some(i.to_string());
        }
        if let Ok(u) = u32::try_from(v.clone()) {
            return Some(u.to_string());
        }
        None
    }

    pub(crate) fn role_name(role: u32) -> &'static str {
        ATSPI_ROLE_NAMES
            .get(role as usize)
            .copied()
            .unwrap_or("unknown")
    }

    /// Maps an AT-SPI state bitmask onto the canonical state vocabulary.
    pub(crate) fn state_names(bits: &[u32]) -> Vec<String> {
        const NAMES: &[(u32, &str)] = &[
            (1, "active"),
            (4, "checked"),
            (5, "collapsed"),
            (7, "editable"),
            (8, "enabled"),
            (10, "expanded"),
            (11, "focusable"),
            (12, "focused"),
            (16, "modal"),
            (17, "multi_line"),
            (20, "pressed"),
            (22, "selectable"),
            (23, "selected"),
            (25, "showing"),
            (30, "visible"),
            (32, "indeterminate"),
            (33, "required"),
            (38, "default"),
            (39, "visited"),
            (40, "checkable"),
            (42, "has_popup"),
            (43, "read_only"),
        ];
        let has = has_state(bits);
        let mut out: Vec<String> = NAMES
            .iter()
            .filter(|(bit, _)| has(*bit))
            .map(|(_, n)| n.to_string())
            .collect();
        if !has(STATE_SHOWING) && !has(STATE_VISIBLE) {
            out.push("offscreen".to_string());
        }
        out
    }

    fn has_state(bits: &[u32]) -> impl Fn(u32) -> bool + '_ {
        move |bit: u32| {
            bits.get((bit / 32) as usize)
                .is_some_and(|w| w & (1u32 << (bit % 32)) != 0)
        }
    }

    #[derive(Debug, Clone, Default)]
    pub(crate) struct Node {
        pub dest: String,
        pub path: String,
        pub parent: Option<usize>,
        pub depth: usize,
        pub role: u32,
        pub name: String,
        pub id: String,
        pub child_count: i32,
        pub states: Vec<u32>,
        pub failed: bool,
        pub bounds: Option<[i32; 4]>,
        pub actions: Vec<String>,
        pub value: Option<String>,
    }

    impl Node {
        fn candidate(&self) -> bool {
            is_interactive(
                role_name(self.role),
                &state_names(&self.states),
                &self.actions,
            )
        }
    }

    #[derive(Clone)]
    pub(crate) struct RootPick {
        pub dest: String,
        pub path: String,
        pub app: String,
        pub window_title: String,
        pub window_id: String,
    }

    /// A picked root plus everything needed to revalidate it cheaply:
    /// the owning app locator and its full top-level window set at pick
    /// time. `cacheable` is false for known-root and last-resort picks;
    /// `require_active` is set for focus-following (no-needle) picks.
    #[derive(Clone)]
    pub(crate) struct PickedRoot {
        pub root: RootPick,
        pub app_dest: String,
        pub app_path: String,
        pub siblings: Vec<(String, String)>,
        pub require_active: bool,
        /// Window-like fallback pick (nothing was active): reuse only while
        /// no sibling window has become active in the meantime.
        pub require_no_active_sibling: bool,
        pub cacheable: bool,
    }

    pub(crate) enum Pick {
        Root(PickedRoot),
        Empty(String),
        Redacted { app: String, window_title: String },
    }

    struct WinEntry {
        dest: String,
        path: String,
        title: String,
    }

    struct AppEntry {
        dest: String,
        path: String,
        name: String,
        wins: Vec<WinEntry>,
    }

    pub(crate) fn split_locator(locator: &str) -> (&str, &str) {
        match locator.split_once('\u{1f}') {
            Some((d, p)) => (d, p),
            None => (locator, ROOT_PATH),
        }
    }

    fn needle_matches(needle: &str, text: &str) -> bool {
        if needle.is_empty() {
            return false;
        }
        text.to_lowercase().contains(&needle.to_lowercase())
    }

    /// Loads one app and its top-level window titles. Window roles are
    /// deliberately not fetched here: only `pick_root`'s window-like
    /// fallback needs them, and it fetches them lazily there. Failure
    /// semantics: app-name failure drops the app, children failure
    /// means no windows, a child whose name fails is skipped, order
    /// preserved.
    async fn load_wins(bus: &AtspiBus, children: &[(String, OwnedObjectPath)]) -> Vec<WinEntry> {
        let futs = children.iter().take(64).map(|(d, p)| async {
            let title = bus.get_name(d, p.as_str()).await.ok()?;
            Some(WinEntry {
                dest: d.clone(),
                path: p.to_string(),
                title,
            })
        });
        join_all(futs).await.into_iter().flatten().collect()
    }

    async fn load_app(bus: &AtspiBus, dest: &str, path: &str) -> Option<AppEntry> {
        let (name_res, children_res) =
            tokio::join!(bus.get_name(dest, path), bus.get_children(dest, path));
        let name = name_res.ok()?;
        let children = children_res.unwrap_or_default();
        let wins = load_wins(bus, &children).await;
        Some(AppEntry {
            dest: dest.to_string(),
            path: path.to_string(),
            name,
            wins,
        })
    }

    /// `load_app` with the app name already fetched (preselect stage 1):
    /// children failure still means no windows, order preserved.
    async fn load_app_with_name(bus: &AtspiBus, dest: &str, path: &str, name: String) -> AppEntry {
        let children = bus.get_children(dest, path).await.unwrap_or_default();
        let wins = load_wins(bus, &children).await;
        AppEntry {
            dest: dest.to_string(),
            path: path.to_string(),
            name,
            wins,
        }
    }

    fn entry_is_sensitive(app: &AppEntry, wi: usize, allow_sensitive: bool) -> bool {
        !allow_sensitive && (is_sensitive_text(&app.name) || is_sensitive_text(&app.wins[wi].title))
    }

    fn pick_from_entry(
        app: &AppEntry,
        wi: usize,
        windows: &[WindowInfo],
        allow_sensitive: bool,
        cacheable: bool,
        require_active: bool,
        require_no_active_sibling: bool,
    ) -> Pick {
        let win = &app.wins[wi];
        if entry_is_sensitive(app, wi, allow_sensitive) {
            return Pick::Redacted {
                app: app.name.clone(),
                window_title: win.title.clone(),
            };
        }
        Pick::Root(PickedRoot {
            root: RootPick {
                dest: win.dest.clone(),
                path: win.path.clone(),
                app: app.name.clone(),
                window_title: win.title.clone(),
                window_id: windows
                    .iter()
                    .find(|w| {
                        needle_matches(&win.title, &w.title)
                            || (win.title.is_empty() && needle_matches(&app.name, &w.app))
                    })
                    .map(|w| w.window_id.clone())
                    .unwrap_or_default(),
            },
            app_dest: app.dest.clone(),
            app_path: app.path.clone(),
            siblings: app
                .wins
                .iter()
                .map(|w| (w.dest.clone(), w.path.clone()))
                .collect(),
            require_active,
            require_no_active_sibling,
            cacheable,
        })
    }

    /// Enumerates visible top-level windows directly from the AT-SPI accessibility registry.
    /// Used as a native Wayland fallback when `wmctrl` returns empty.
    pub(crate) async fn list_windows(bus: &AtspiBus) -> Vec<WindowInfo> {
        let Ok(apps) = bus.get_children(REGISTRY_NAME, ROOT_PATH).await else {
            return Vec::new();
        };
        let mut entries = Vec::new();
        for chunk in apps.chunks(16) {
            let futs = chunk
                .iter()
                .map(|(dest, path)| load_app(bus, dest, path.as_str()));
            entries.extend(join_all(futs).await.into_iter().flatten());
        }
        // Flatten first so the state/extents tail parallelizes across apps
        // too, in bounded chunks; join_all preserves app/window order and
        // the per-window defaults (state failure = unfocused, extents
        // failure = no bounds) are unchanged.
        let flat: Vec<(String, WinEntry)> = entries
            .into_iter()
            .flat_map(|app| {
                let name = app.name;
                app.wins.into_iter().map(move |win| (name.clone(), win))
            })
            .collect();
        let mut out = Vec::with_capacity(flat.len());
        for chunk in flat.chunks(32) {
            let futs = chunk.iter().map(|(app_name, win)| async {
                let (states_res, extents_res) = tokio::join!(
                    bus.state_set(&win.dest, &win.path),
                    bus.extents(&win.dest, &win.path)
                );
                let states = states_res.unwrap_or_default();
                let focused = has_state(&states)(STATE_ACTIVE);
                WindowInfo {
                    window_id: format!("{}\u{1f}{}", win.dest, win.path),
                    title: win.title.clone(),
                    app: app_name.clone(),
                    focused,
                    bounds: extents_res.ok().map(|(x, y, w, h)| [x, y, w, h]),
                }
            });
            out.extend(join_all(futs).await);
        }
        out
    }

    pub(crate) async fn focus_window_by_match(
        bus: &AtspiBus,
        wid: Option<&str>,
        title: Option<&str>,
        app: Option<&str>,
    ) -> Option<String> {
        if let Some(id) = wid {
            if id.contains('\u{1f}') {
                let (dest, path) = split_locator(id);
                if bus
                    .call::<_, bool>(dest, path, IFACE_COMPONENT, "GrabFocus", &())
                    .await
                    .is_ok()
                {
                    return Some(id.to_string());
                }
            }
        }
        let windows = list_windows(bus).await;
        let matched = windows.into_iter().find(|w| {
            wid.is_some_and(|id| w.window_id == id)
                || title.is_some_and(|t| needle_matches(t, &w.title))
                || app.is_some_and(|a| needle_matches(a, &w.app))
        })?;
        let (dest, path) = split_locator(&matched.window_id);
        bus.call::<_, bool>(dest, path, IFACE_COMPONENT, "GrabFocus", &())
            .await
            .ok()?;
        let label = if matched.title.is_empty() {
            matched.app
        } else {
            matched.title
        };
        Some(label)
    }

    /// Finds the application/window pair to walk: the requested one when needles are given,
    /// otherwise the focused/active window (cross-checked with the window manager list).
    pub(crate) async fn pick_root(
        bus: &AtspiBus,
        target: &ObserveTarget,
        windows: &[WindowInfo],
        allow_sensitive: bool,
        cancel: &CancellationToken,
    ) -> BusResult<Pick> {
        if let Some(root) = &target.root {
            let (dest, path) = split_locator(root);
            return Ok(Pick::Root(PickedRoot {
                root: RootPick {
                    dest: dest.to_string(),
                    path: path.to_string(),
                    app: target.app.clone().unwrap_or_default(),
                    window_title: target.window.clone().unwrap_or_default(),
                    window_id: String::new(),
                },
                app_dest: dest.to_string(),
                app_path: path.to_string(),
                siblings: Vec::new(),
                require_active: false,
                require_no_active_sibling: false,
                cacheable: false,
            }));
        }
        let apps = bus.get_children(REGISTRY_NAME, ROOT_PATH).await?;
        if apps.is_empty() {
            return Ok(Pick::Empty(
                "the AT-SPI registry lists no accessible applications (accessibility is disabled, or no accessibility-aware app is running yet)"
                    .to_string(),
            ));
        }
        // Resolve a window-manager id (e.g. 0x3c00007) into its title/app
        // first; pure, so it can gate the load strategy below.
        let mut app_needle = target.app.clone().unwrap_or_default();
        let mut win_needle = target.window.clone().unwrap_or_default();
        if let Some(w) = windows.iter().find(|w| w.window_id == win_needle) {
            win_needle = w.title.clone();
            if app_needle.is_empty() {
                app_needle = w.app.clone();
            }
        }

        // Two-stage preselect, provable case only: app needle set, window
        // needle empty. Scoring below gives a name-matching window >= 90
        // (90 name, +80 title) while a non-name-matching app can reach at
        // most 80 (title only), so when a non-sensitive name-matching
        // window exists the winner is provably among name-matching apps
        // with identical scores and first-max tie-breaking; children and
        // titles of every other app are never fetched. Any other outcome
        // (no name match, matching windows all sensitive/windowless,
        // errors) falls through to the full load, reusing the names and
        // matching entries already fetched, and the unchanged scoring /
        // refused / Empty logic decides. A refused (sensitive) candidate
        // is never returned from the fast stage: an 80-point non-sensitive
        // title match elsewhere must still beat it.
        let mut entries: Vec<AppEntry> = Vec::new();
        if !app_needle.is_empty() && win_needle.is_empty() {
            let mut names: Vec<Option<String>> = Vec::with_capacity(apps.len());
            for chunk in apps.chunks(16) {
                if cancel.is_cancelled() {
                    return Err(BusError::Fatal("cancelled".into()));
                }
                let futs = chunk
                    .iter()
                    .map(|(dest, path)| bus.get_name(dest, path.as_str()));
                names.extend(join_all(futs).await.into_iter().map(|r| r.ok()));
            }
            let matching: Vec<usize> = names
                .iter()
                .enumerate()
                .filter(|(_, n)| n.as_ref().is_some_and(|n| needle_matches(&app_needle, n)))
                .map(|(i, _)| i)
                .collect();
            let mut loaded: Vec<Option<AppEntry>> = (0..apps.len()).map(|_| None).collect();
            for chunk in matching.chunks(16) {
                if cancel.is_cancelled() {
                    return Err(BusError::Fatal("cancelled".into()));
                }
                let futs = chunk.iter().map(|&i| {
                    let (dest, path) = &apps[i];
                    load_app_with_name(
                        bus,
                        dest,
                        path.as_str(),
                        names[i].clone().unwrap_or_default(),
                    )
                });
                for (&i, entry) in chunk.iter().zip(join_all(futs).await) {
                    loaded[i] = Some(entry);
                }
            }
            let mut best: Option<(u32, usize, usize)> = None;
            for &i in &matching {
                let app = loaded[i].as_ref().expect("matching app loaded");
                for (wi, win) in app.wins.iter().enumerate() {
                    if entry_is_sensitive(app, wi, allow_sensitive) {
                        continue;
                    }
                    let mut score = 90u32;
                    if needle_matches(&app_needle, &win.title) {
                        score += 80;
                    }
                    if best.is_none_or(|(b, _, _)| score > b) {
                        best = Some((score, i, wi));
                    }
                }
            }
            if let Some((_, i, wi)) = best {
                let app = loaded[i].as_ref().expect("matching app loaded");
                return Ok(pick_from_entry(
                    app,
                    wi,
                    windows,
                    allow_sensitive,
                    true,
                    false,
                    false,
                ));
            }
            // Fall through: load the remaining named apps, reusing stage
            // 1 names and the matching entries; original order preserved,
            // name-failed apps dropped exactly as `load_app` drops them.
            let rest: Vec<usize> = (0..apps.len())
                .filter(|&i| names[i].is_some() && loaded[i].is_none())
                .collect();
            for chunk in rest.chunks(16) {
                if cancel.is_cancelled() {
                    return Err(BusError::Fatal("cancelled".into()));
                }
                let futs = chunk.iter().map(|&i| {
                    let (dest, path) = &apps[i];
                    load_app_with_name(
                        bus,
                        dest,
                        path.as_str(),
                        names[i].clone().unwrap_or_default(),
                    )
                });
                for (&i, entry) in chunk.iter().zip(join_all(futs).await) {
                    loaded[i] = Some(entry);
                }
            }
            entries = loaded.into_iter().flatten().collect();
        } else {
            for chunk in apps.chunks(16) {
                if cancel.is_cancelled() {
                    return Err(BusError::Fatal("cancelled".into()));
                }
                let futs = chunk
                    .iter()
                    .map(|(dest, path)| load_app(bus, dest, path.as_str()));
                entries.extend(join_all(futs).await.into_iter().flatten());
            }
        }
        let mut candidates: Vec<(usize, usize)> = Vec::new();
        for (ai, app) in entries.iter().enumerate() {
            for (wi, _) in app.wins.iter().enumerate() {
                candidates.push((ai, wi));
            }
        }
        let is_sensitive = |ai: usize, wi: usize| -> bool {
            !allow_sensitive
                && (is_sensitive_text(&entries[ai].name)
                    || is_sensitive_text(&entries[ai].wins[wi].title))
        };
        let into_pick = |ai: usize,
                         wi: usize,
                         cacheable: bool,
                         require_active: bool,
                         require_no_active_sibling: bool|
         -> Pick {
            pick_from_entry(
                &entries[ai],
                wi,
                windows,
                allow_sensitive,
                cacheable,
                require_active,
                require_no_active_sibling,
            )
        };

        if !app_needle.is_empty() || !win_needle.is_empty() {
            let mut best: Option<(u32, usize, usize)> = None;
            let mut refused: Option<(usize, usize)> = None;
            for (ai, app) in entries.iter().enumerate() {
                for (wi, win) in app.wins.iter().enumerate() {
                    let mut score = 0u32;
                    if needle_matches(&win_needle, &win.title) {
                        score += 100;
                    }
                    if needle_matches(&app_needle, &app.name) {
                        score += 90;
                    }
                    if needle_matches(&app_needle, &win.title) {
                        score += 80;
                    }
                    if needle_matches(&win_needle, &app.name) {
                        score += 70;
                    }
                    if score == 0 {
                        continue;
                    }
                    if is_sensitive(ai, wi) {
                        refused = Some((ai, wi));
                        continue;
                    }
                    if best.is_none_or(|(b, _, _)| score > b) {
                        best = Some((score, ai, wi));
                    }
                }
            }
            if let Some((_, ai, wi)) = best {
                return Ok(into_pick(ai, wi, true, false, false));
            }
            if let Some((ai, wi)) = refused {
                return Ok(into_pick(ai, wi, false, false, false));
            }
            let mut seen = Vec::new();
            for app in &entries {
                for win in &app.wins {
                    let label = if win.title.is_empty() {
                        app.name.clone()
                    } else {
                        format!("\"{}\" ({})", win.title, app.name)
                    };
                    if !seen.contains(&label) {
                        seen.push(label);
                    }
                }
            }
            return Ok(Pick::Empty(format!(
                "no accessible window matches app `{}` / window `{}`. Accessible windows now: {}",
                target.app.as_deref().unwrap_or(""),
                target.window.as_deref().unwrap_or(""),
                if seen.is_empty() {
                    "none (the accessibility registry only lists application roots without windows)"
                        .to_string()
                } else {
                    seen.iter().take(12).cloned().collect::<Vec<_>>().join(", ")
                }
            )));
        }

        // No needles: follow focus. Prefer the window-manager's focused title, then the AT-SPI
        // `active` state, then any top-level window.
        if candidates.is_empty() {
            return Ok(Pick::Empty(format!(
                "the accessibility registry lists {} application(s) ({}), but none exposes a top-level window yet",
                entries.len(),
                entries
                    .iter()
                    .map(|e| e.name.as_str())
                    .filter(|n| !n.is_empty())
                    .take(8)
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        let focused_title = windows.iter().find(|w| w.focused).map(|w| w.title.clone());
        if let Some(title) = focused_title.filter(|t| !t.is_empty()) {
            if let Some(&(ai, wi)) = candidates.iter().find(|(ai, wi)| {
                needle_matches(&title, &entries[*ai].wins[*wi].title)
                    || needle_matches(&entries[*ai].wins[*wi].title, &title)
            }) {
                return Ok(into_pick(ai, wi, true, true, false));
            }
        }
        let futs = candidates.iter().map(|(ai, wi)| {
            let w = &entries[*ai].wins[*wi];
            bus.state_set(&w.dest, &w.path)
        });
        let states = join_all(futs).await;
        if let Some(idx) = states
            .iter()
            .position(|s| matches!(s, Ok(bits) if has_state(bits)(STATE_ACTIVE)))
        {
            let (ai, wi) = candidates[idx];
            return Ok(into_pick(ai, wi, true, true, false));
        }
        // Window-like fallback: the only place window roles matter.
        // Fetch them lazily, in parallel chunks, for non-sensitive
        // candidates only; role failure defaults to 0 and candidate
        // order/selection match the eager-role behavior exactly.
        let non_sensitive: Vec<(usize, usize)> = candidates
            .iter()
            .copied()
            .filter(|(ai, wi)| !is_sensitive(*ai, *wi))
            .collect();
        let mut window_like: Option<(usize, usize)> = None;
        for chunk in non_sensitive.chunks(CHUNK) {
            let roles = join_all(chunk.iter().map(|(ai, wi)| {
                let w = &entries[*ai].wins[*wi];
                bus.get_role(&w.dest, &w.path)
            }))
            .await;
            for (k, role) in roles.into_iter().enumerate() {
                if matches!(role.unwrap_or(0), ROLE_FRAME | 69 | 16 | 19 | 2 | 28 | 14) {
                    window_like = Some(chunk[k]);
                    break;
                }
            }
            if window_like.is_some() {
                break;
            }
        }
        let window_like = window_like.or_else(|| non_sensitive.first().copied());
        match window_like {
            Some((ai, wi)) => Ok(into_pick(ai, wi, true, false, true)),
            None => {
                let (ai, wi) = candidates[0];
                Ok(into_pick(ai, wi, false, false, false))
            }
        }
    }

    struct Core {
        role: u32,
        name: String,
        child_count: i32,
        states: Vec<u32>,
    }

    async fn fetch_core(bus: &AtspiBus, n: &Node) -> BusResult<Core> {
        // AccessibleId is deferred to the kept set after the walk, and
        // GetInterfaces is not fetched at all: enrich gates on
        // role/candidate and treats a missing-interface error exactly
        // like the old interface gate did (no bounds/actions/text/value).
        let (name_res, child_count_res, role_res, states) = tokio::join!(
            bus.get_name(&n.dest, &n.path),
            bus.get_child_count(&n.dest, &n.path),
            bus.get_role(&n.dest, &n.path),
            bus.state_set(&n.dest, &n.path)
        );
        let name = name_res?;
        Ok(Core {
            role: role_res.unwrap_or(67),
            name,
            child_count: child_count_res.unwrap_or(0),
            states: states.unwrap_or_default(),
        })
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum EnrichKind {
        Bounds,
        Actions,
        Text,
        Value,
    }

    enum EnrichResult {
        Bounds(Option<[i32; 4]>),
        Actions(Option<Vec<String>>),
        Text(Option<String>),
        Value(Option<String>),
    }

    /// One bounded stream for every enrich phase instead of sequential
    /// phase chunks: at most `CHUNK` calls in flight, jobs launched in
    /// phase order (bounds, actions, text, value), no new job launched
    /// after the deadline (in-flight jobs still land). Dependencies:
    /// a spin_button's value job is queued only after its text job
    /// completes so value overwrites text exactly as the phased
    /// version did; a bounds retry is queued when actions succeed but
    /// bounds are still missing (the old second-extents phase, which
    /// rescues a transient first-extents failure).
    async fn enrich(bus: &AtspiBus, nodes: &mut [Node], interactive_only: bool, deadline: Instant) {
        let candidate: Vec<bool> = nodes.iter().map(|n| !n.failed && n.candidate()).collect();
        let mut queue: VecDeque<(usize, EnrichKind)> = VecDeque::new();
        for (i, node) in nodes.iter().enumerate() {
            if !node.failed && (!interactive_only || candidate[i]) {
                queue.push_back((i, EnrichKind::Bounds));
            }
        }
        for (i, &is_candidate) in candidate.iter().enumerate() {
            if is_candidate {
                queue.push_back((i, EnrichKind::Actions));
            }
        }
        for (i, node) in nodes.iter().enumerate() {
            if !node.failed
                && node.role != ROLE_PASSWORD_TEXT
                && matches!(
                    role_name(node.role),
                    "entry" | "text" | "spin_button" | "combo_box" | "terminal"
                )
            {
                queue.push_back((i, EnrichKind::Text));
            }
        }
        // spin_button value waits for its text job; other value roles
        // queue now.
        let mut spin_value_pending = vec![false; nodes.len()];
        for (i, node) in nodes.iter().enumerate() {
            if !node.failed
                && matches!(
                    role_name(node.role),
                    "slider" | "progress_bar" | "spin_button" | "level_bar"
                )
            {
                if role_name(node.role) == "spin_button" {
                    spin_value_pending[i] = true;
                } else {
                    queue.push_back((i, EnrichKind::Value));
                }
            }
        }

        let mut bounds_attempts = vec![0u8; nodes.len()];
        let mut actions_done = vec![false; nodes.len()];
        let mut inflight = FuturesUnordered::new();
        loop {
            while inflight.len() < CHUNK {
                if Instant::now() >= deadline {
                    queue.clear();
                    break;
                }
                let Some((i, kind)) = queue.pop_front() else {
                    break;
                };
                if kind == EnrichKind::Bounds {
                    bounds_attempts[i] += 1;
                }
                let dest = nodes[i].dest.clone();
                let path = nodes[i].path.clone();
                inflight.push(async move {
                    let result = match kind {
                        EnrichKind::Bounds => EnrichResult::Bounds(
                            bus.extents(&dest, &path)
                                .await
                                .ok()
                                .map(|(x, y, w, h)| [x, y, w, h]),
                        ),
                        EnrichKind::Actions => {
                            EnrichResult::Actions(bus.actions(&dest, &path).await.ok())
                        }
                        EnrichKind::Text => EnrichResult::Text(bus.text(&dest, &path).await.ok()),
                        EnrichKind::Value => {
                            EnrichResult::Value(bus.current_value(&dest, &path).await.ok())
                        }
                    };
                    (i, kind, result)
                });
            }
            let Some((i, kind, result)) = inflight.next().await else {
                break;
            };
            match (kind, result) {
                (EnrichKind::Bounds, EnrichResult::Bounds(bounds)) => {
                    if let Some(bounds) = bounds {
                        nodes[i].bounds = Some(bounds);
                    } else if actions_done[i]
                        && !nodes[i].actions.is_empty()
                        && bounds_attempts[i] == 1
                    {
                        queue.push_front((i, EnrichKind::Bounds));
                    }
                }
                (EnrichKind::Actions, EnrichResult::Actions(actions)) => {
                    actions_done[i] = true;
                    if let Some(actions) = actions {
                        nodes[i].actions = actions;
                    }
                    if nodes[i].bounds.is_none()
                        && !nodes[i].actions.is_empty()
                        && bounds_attempts[i] == 1
                    {
                        queue.push_front((i, EnrichKind::Bounds));
                    }
                }
                (EnrichKind::Text, EnrichResult::Text(text)) => {
                    if let Some(t) = text {
                        let t: String = t.chars().take(240).collect();
                        if !t.is_empty() {
                            nodes[i].value = Some(t);
                        }
                    }
                    if spin_value_pending[i] {
                        spin_value_pending[i] = false;
                        queue.push_back((i, EnrichKind::Value));
                    }
                }
                (EnrichKind::Value, EnrichResult::Value(value)) => {
                    if let Some(v) = value {
                        nodes[i].value = Some(v);
                    }
                }
                _ => unreachable!("enrich kind/result mismatch"),
            }
        }

        for n in nodes.iter_mut() {
            if n.role == ROLE_PASSWORD_TEXT {
                n.value = Some("[redacted]".to_string());
            }
        }
    }

    /// Node indices the snapshot will keep, replicating
    /// `build_snapshot_with` exactly: DFS flatten capped at the visited
    /// cap, root always kept, interactive pass first, then (only when
    /// `interactive_only` is false) the remaining nodes, both in
    /// document order up to `max_elements`.
    fn kept_indices(
        nodes: &[Node],
        interactive_only: bool,
        max_elements: usize,
        visited_cap: usize,
    ) -> Vec<usize> {
        let mut children: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
        for (i, n) in nodes.iter().enumerate() {
            if let Some(p) = n.parent {
                if !n.failed {
                    children[p].push(i);
                }
            }
        }
        let mut flat: Vec<usize> = Vec::new();
        let mut stack: Vec<usize> = vec![0];
        while let Some(i) = stack.pop() {
            if flat.len() >= visited_cap {
                break;
            }
            flat.push(i);
            for &c in children[i].iter().rev() {
                if flat.len() + stack.len() >= visited_cap {
                    break;
                }
                stack.push(c);
            }
        }
        let mut keep = vec![false; nodes.len()];
        let mut kept = 0usize;
        if let Some(&root) = flat.first() {
            keep[root] = true;
            kept = 1;
        }
        for pass in 0..2 {
            if kept >= max_elements {
                break;
            }
            for &i in &flat {
                if kept >= max_elements {
                    break;
                }
                if keep[i] {
                    continue;
                }
                let wanted = if pass == 0 {
                    nodes[i].candidate()
                } else {
                    !interactive_only
                };
                if wanted {
                    keep[i] = true;
                    kept += 1;
                }
            }
        }
        flat.into_iter().filter(|&i| keep[i]).collect()
    }

    /// Fetches `AccessibleId` only for nodes the snapshot keeps (the
    /// only place `id` is observable, via the snapshot and `id=`
    /// selectors); failure defaults to empty, as in the old core fetch.
    async fn fetch_kept_ids(
        bus: &AtspiBus,
        nodes: &mut [Node],
        interactive_only: bool,
        max_elements: usize,
        visited_cap: usize,
    ) {
        let kept = kept_indices(nodes, interactive_only, max_elements, visited_cap);
        for chunk in kept.chunks(CHUNK) {
            let results = join_all(
                chunk
                    .iter()
                    .map(|&i| bus.get_accessible_id(&nodes[i].dest, &nodes[i].path)),
            )
            .await;
            for (k, res) in results.into_iter().enumerate() {
                nodes[chunk[k]].id = res.unwrap_or_default();
            }
        }
    }

    /// Breadth-first walk of a subtree with bounded depth, breadth, per-parent children and
    /// wall-clock time. Returns the nodes (index 0 = root) and whether anything was cut off.
    pub(crate) async fn walk(
        bus: &AtspiBus,
        root: &RootPick,
        budget: &WalkBudget,
        interactive_only: bool,
        max_elements: usize,
        cancel: &CancellationToken,
    ) -> BusResult<(Vec<Node>, bool)> {
        let mut nodes = vec![Node {
            dest: root.dest.clone(),
            path: root.path.clone(),
            ..Node::default()
        }];
        let deadline = Instant::now() + budget.deadline;
        let mut frontier: Vec<usize> = vec![0];
        let mut truncated = false;
        while !frontier.is_empty() {
            if cancel.is_cancelled() {
                return Err(BusError::Fatal("cancelled".into()));
            }
            if Instant::now() >= deadline {
                truncated = true;
                break;
            }
            let mut next = Vec::new();
            for chunk in frontier.chunks(CHUNK) {
                let results = join_all(chunk.iter().map(|&i| fetch_core(bus, &nodes[i]))).await;
                for (k, res) in results.into_iter().enumerate() {
                    let i = chunk[k];
                    match res {
                        Ok(core) => {
                            let n = &mut nodes[i];
                            n.role = core.role;
                            n.name = core.name;
                            n.child_count = core.child_count;
                            n.states = core.states;
                        }
                        Err(e) => {
                            tracing::debug!("atspi: node {} unreachable: {e}", nodes[i].path);
                            nodes[i].failed = true;
                        }
                    }
                }
                let parents: Vec<usize> = chunk
                    .iter()
                    .copied()
                    .filter(|&i| !nodes[i].failed && nodes[i].child_count > 0)
                    .collect();
                if parents.is_empty() {
                    continue;
                }
                let results = join_all(
                    parents
                        .iter()
                        .map(|&i| bus.get_children(&nodes[i].dest, &nodes[i].path)),
                )
                .await;
                for (k, res) in results.into_iter().enumerate() {
                    let p = parents[k];
                    let children = match res {
                        Ok(c) => c,
                        Err(_) => {
                            nodes[p].failed = true;
                            continue;
                        }
                    };
                    for (ci, (dest, path)) in children.into_iter().enumerate() {
                        if ci >= budget.per_parent_cap
                            || nodes.len() >= budget.visited_cap
                            || nodes[p].depth + 1 > budget.max_depth
                        {
                            truncated = true;
                            break;
                        }
                        let depth = nodes[p].depth + 1;
                        nodes.push(Node {
                            dest,
                            path: path.to_string(),
                            parent: Some(p),
                            depth,
                            ..Node::default()
                        });
                        next.push(nodes.len() - 1);
                    }
                }
            }
            frontier = next;
        }
        if nodes[0].failed {
            return Err(BusError::Fatal(
                "the application stopped responding on the accessibility bus".to_string(),
            ));
        }
        enrich(bus, &mut nodes, interactive_only, deadline).await;
        fetch_kept_ids(
            bus,
            &mut nodes,
            interactive_only,
            max_elements,
            budget.visited_cap,
        )
        .await;
        Ok((nodes, truncated))
    }

    pub(crate) fn to_raw_tree(
        root: &RootPick,
        nodes: Vec<Node>,
        truncated: bool,
        bounds_note: Option<&'static str>,
    ) -> RawTree {
        let mut children: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
        for (i, n) in nodes.iter().enumerate() {
            if let Some(p) = n.parent {
                if !n.failed {
                    children[p].push(i);
                }
            }
        }
        fn build(nodes: &[Node], children: &[Vec<usize>], i: usize) -> super::RawNode {
            let n = &nodes[i];
            super::RawNode {
                el: super::RawElement {
                    role: role_name(n.role).to_string(),
                    name: n.name.clone(),
                    value: n.value.clone(),
                    id: n.id.clone(),
                    bounds: n.bounds.map(super::ElementBounds::from_array),
                    states: state_names(&n.states),
                    actions: n.actions.clone(),
                    locator: format!("{}\u{1f}{}", n.dest, n.path),
                },
                children: children[i]
                    .iter()
                    .map(|&c| build(nodes, children, c))
                    .collect(),
            }
        }
        RawTree {
            app: root.app.clone(),
            window_title: root.window_title.clone(),
            window_id: root.window_id.clone(),
            root: build(&nodes, &children, 0),
            truncated,
            bounds_note,
        }
    }

    pub(crate) async fn native_action(
        bus: &AtspiBus,
        locator: &str,
        action: &super::NativeAction,
    ) -> Result<bool, String> {
        let (dest, path) = split_locator(locator);
        match action {
            super::NativeAction::Click { index } => bus
                .call::<_, bool>(dest, path, IFACE_ACTION, "DoAction", &(*index as i32))
                .await
                .map_err(|e| e.to_string()),
            super::NativeAction::Focus => bus
                .call::<_, bool>(dest, path, IFACE_COMPONENT, "GrabFocus", &())
                .await
                .map_err(|e| e.to_string()),
            super::NativeAction::SetValue { value } => bus
                .call::<_, bool>(
                    dest,
                    path,
                    IFACE_EDITABLE_TEXT,
                    "SetTextContents",
                    &value.as_str(),
                )
                .await
                .map_err(|e| e.to_string()),
        }
    }

    impl BuiltInDesktop {
        pub(crate) async fn atspi_bus(&self) -> Result<Arc<AtspiBus>, String> {
            let cached = self
                .a11y
                .cached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some((at, res)) = cached {
                match res {
                    Ok(bus) => return Ok(bus),
                    Err(e) => {
                        if at.elapsed() < Duration::from_secs(20) {
                            return Err(e);
                        }
                    }
                }
            }
            let env = self.desktop_env().await;
            let result = AtspiBus::connect(&env).await.map(Arc::new);
            *self.a11y.cached.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((Instant::now(), result.clone()));
            result
        }

        pub(crate) async fn atspi_list_windows(&self) -> Vec<WindowInfo> {
            match self.atspi_bus().await {
                Ok(bus) => list_windows(&bus).await,
                Err(_) => Vec::new(),
            }
        }

        pub(crate) async fn atspi_focus_window(
            &self,
            wid: Option<&str>,
            title: Option<&str>,
            app: Option<&str>,
        ) -> Option<String> {
            let bus = self.atspi_bus().await.ok()?;
            focus_window_by_match(&bus, wid, title, app).await
        }

        pub(crate) async fn raw_observe(
            &self,
            target: &ObserveTarget,
            opts: &ObserveOptions,
            cancel: &CancellationToken,
        ) -> Result<RawOutcome, mused_core::MusedError> {
            let bus = match self.atspi_bus().await {
                Ok(b) => b,
                Err(reason) => {
                    return Ok(RawOutcome::Unavailable {
                        backend: OBSERVE_BACKEND_ATSPI,
                        reason,
                        hint: hint().to_string(),
                        broken: false,
                    });
                }
            };
            let allow_sensitive = super::super::allow_sensitive_apps(self.env());
            // Known root: pick_root ignores the window list, so querying it
            // (subprocesses / Wayland enumeration) is pure waste. Validated
            // root-cache hit: validation replaces both the window query and
            // the full app/window enumeration.
            let cached_pick = if target.root.is_none() {
                match self.a11y.cached_root(target, allow_sensitive) {
                    Some(cached) => {
                        let validated = validate_cached_root(&bus, &cached, allow_sensitive).await;
                        if validated.is_none() {
                            self.a11y.clear_root_cache();
                        }
                        validated
                    }
                    None => None,
                }
            } else {
                None
            };
            let pick = match cached_pick {
                Some(pick) => Ok(pick),
                None => {
                    let windows = if target.root.is_some() {
                        Vec::new()
                    } else {
                        self.query_windows().await.unwrap_or_default()
                    };
                    let picked = pick_root(&bus, target, &windows, allow_sensitive, cancel).await;
                    if let Ok(Pick::Root(picked_root)) = &picked {
                        self.a11y.store_root(target, allow_sensitive, picked_root);
                    }
                    picked
                }
            };
            let pick = match pick {
                Ok(p) => p,
                Err(e) => {
                    let broken = !matches!(e, BusError::Fatal(_));
                    return Ok(RawOutcome::Unavailable {
                        backend: OBSERVE_BACKEND_ATSPI,
                        reason: e.to_string(),
                        hint: hint().to_string(),
                        broken,
                    });
                }
            };
            match pick {
                Pick::Redacted { app, window_title } => {
                    self.a11y.clear_root_cache();
                    Ok(RawOutcome::Redacted { app, window_title })
                }
                Pick::Empty(reason) => Ok(RawOutcome::Unavailable {
                    backend: OBSERVE_BACKEND_ATSPI,
                    reason,
                    hint: hint().to_string(),
                    broken: false,
                }),
                Pick::Root(picked) => {
                    let root = &picked.root;
                    let budget = WalkBudget::for_options(opts);
                    let (nodes, truncated) = match walk(
                        &bus,
                        root,
                        &budget,
                        opts.interactive_only,
                        opts.max_elements,
                        cancel,
                    )
                    .await
                    {
                        Ok(v) => v,
                        Err(e) => {
                            // Stale locator: never reuse this root again.
                            self.a11y.clear_root_cache();
                            return Ok(RawOutcome::Unavailable {
                                backend: OBSERVE_BACKEND_ATSPI,
                                reason: format!("walking \"{}\" failed: {e}", root.window_title),
                                hint: hint().to_string(),
                                broken: !matches!(e, BusError::Fatal(_)),
                            });
                        }
                    };
                    let bounds_note = if self.linux_is_wayland().await
                        && nodes[0].bounds.is_some_and(|b| b[0] <= 0 && b[1] <= 0)
                    {
                        Some("Wayland apps report window-relative bounds; desktop.act prefers native actions")
                    } else {
                        None
                    };
                    Ok(RawOutcome::Tree(Box::new(to_raw_tree(
                        root,
                        nodes,
                        truncated,
                        bounds_note,
                    ))))
                }
            }
        }

        pub(crate) async fn raw_native_action(
            &self,
            locator: &str,
            action: &super::NativeAction,
        ) -> Result<bool, String> {
            let bus = self
                .atspi_bus()
                .await
                .map_err(|e| format!("accessibility bus unavailable: {e}"))?;
            native_action(&bus, locator, action).await
        }
    }
}

#[cfg(target_os = "macos")]
mod macos {
    //! Native macOS Accessibility tree and semantic actions via `ApplicationServices.framework`
    //! (`AXUIElement*`) and `CoreFoundation.framework` FFI.
    //!
    //! Avoids `System Events` AppleEvents (which stall on Automation TCC) and JXA BridgeSupport
    //! type-conversion bugs; walks the live AX tree in-process in milliseconds and enables
    //! `AXEnhancedUserInterface` so Chromium/Electron windows expose their web DOM controls.

    use std::collections::VecDeque;
    use std::ffi::c_void;
    use std::time::{Duration, Instant};

    use serde_json::Value;
    use tokio_util::sync::CancellationToken;

    use mused_core::MusedError;

    use super::{
        ElementBounds, NativeAction, ObserveOptions, ObserveTarget, RawElement, RawNode,
        RawOutcome, RawTree, WalkBudget, OBSERVE_BACKEND_MACOS_AX,
    };
    use crate::desktop::{allow_sensitive_apps, is_sensitive_text, BuiltInDesktop};

    /// macOS AX calls are direct in-process IPC per call; no persistent handle needed.
    #[derive(Default)]
    pub(crate) struct A11yState;

    pub(crate) const HINT: &str = "grant Accessibility (and Screen Recording) permission to the host app running mused in System Settings > Privacy & Security > Accessibility, then retry";

    type CFTypeRef = *const c_void;
    type CFIndex = isize;
    type CFTypeID = usize;
    type AXError = i32;

    const K_AX_ERROR_SUCCESS: AXError = 0;
    const K_AX_ERROR_API_DISABLED: AXError = -25211;
    const K_CF_STRING_ENCODING_UTF8: u32 = 0x0800_0100;
    const K_CF_NUMBER_FLOAT64_TYPE: i32 = 6;
    const K_AX_VALUE_TYPE_CG_POINT: i32 = 1;
    const K_AX_VALUE_TYPE_CG_SIZE: i32 = 2;

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct CGPoint {
        x: f64,
        y: f64,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    struct CGSize {
        width: f64,
        height: f64,
    }

    #[link(name = "CoreFoundation", kind = "framework")]
    extern "C" {
        static kCFBooleanTrue: CFTypeRef;
        fn CFRetain(cf: CFTypeRef) -> CFTypeRef;
        fn CFRelease(cf: CFTypeRef);
        fn CFGetTypeID(cf: CFTypeRef) -> CFTypeID;
        fn CFStringGetTypeID() -> CFTypeID;
        fn CFBooleanGetTypeID() -> CFTypeID;
        fn CFNumberGetTypeID() -> CFTypeID;
        fn CFArrayGetTypeID() -> CFTypeID;
        fn CFStringCreateWithBytes(
            alloc: CFTypeRef,
            bytes: *const u8,
            num_bytes: CFIndex,
            encoding: u32,
            is_external: u8,
        ) -> CFTypeRef;
        fn CFStringGetLength(the_string: CFTypeRef) -> CFIndex;
        fn CFStringGetMaximumSizeForEncoding(length: CFIndex, encoding: u32) -> CFIndex;
        fn CFStringGetCString(
            the_string: CFTypeRef,
            buffer: *mut u8,
            buffer_size: CFIndex,
            encoding: u32,
        ) -> u8;
        fn CFBooleanGetValue(boolean: CFTypeRef) -> u8;
        fn CFNumberGetValue(number: CFTypeRef, the_type: i32, value_ptr: *mut c_void) -> u8;
        fn CFArrayGetCount(the_array: CFTypeRef) -> CFIndex;
        fn CFArrayGetValueAtIndex(the_array: CFTypeRef, idx: CFIndex) -> CFTypeRef;
    }

    #[link(name = "ApplicationServices", kind = "framework")]
    extern "C" {
        fn AXIsProcessTrusted() -> u8;
        fn AXUIElementCreateApplication(pid: i32) -> CFTypeRef;
        fn AXUIElementSetMessagingTimeout(element: CFTypeRef, timeout_in_seconds: f32) -> AXError;
        fn AXUIElementCopyAttributeValue(
            element: CFTypeRef,
            attribute: CFTypeRef,
            value: *mut CFTypeRef,
        ) -> AXError;
        fn AXUIElementCopyActionNames(element: CFTypeRef, names: *mut CFTypeRef) -> AXError;
        fn AXUIElementPerformAction(element: CFTypeRef, action: CFTypeRef) -> AXError;
        fn AXUIElementSetAttributeValue(
            element: CFTypeRef,
            attribute: CFTypeRef,
            value: CFTypeRef,
        ) -> AXError;
        fn AXValueGetTypeID() -> CFTypeID;
        fn AXValueGetValue(value: CFTypeRef, the_type: i32, value_ptr: *mut c_void) -> u8;
    }

    /// RAII wrapper around an owned CoreFoundation / AXUIElement reference.
    struct CfRef(CFTypeRef);

    impl CfRef {
        /// Takes ownership of a `+1` reference returned by a `Create`/`Copy` API.
        fn take(ptr: CFTypeRef) -> Option<Self> {
            if ptr.is_null() {
                None
            } else {
                Some(Self(ptr))
            }
        }

        /// Retains a borrowed `+0` reference (e.g. from `CFArrayGetValueAtIndex`).
        fn retain(ptr: CFTypeRef) -> Option<Self> {
            if ptr.is_null() {
                None
            } else {
                unsafe { CFRetain(ptr) };
                Some(Self(ptr))
            }
        }

        fn as_ptr(&self) -> CFTypeRef {
            self.0
        }
    }

    impl Drop for CfRef {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { CFRelease(self.0) };
            }
        }
    }

    fn cf_str(s: &str) -> Option<CfRef> {
        let ptr = unsafe {
            CFStringCreateWithBytes(
                std::ptr::null(),
                s.as_ptr(),
                s.len() as CFIndex,
                K_CF_STRING_ENCODING_UTF8,
                0,
            )
        };
        CfRef::take(ptr)
    }

    fn cf_to_string(v: &CfRef) -> Option<String> {
        let tid = unsafe { CFGetTypeID(v.as_ptr()) };
        if tid == unsafe { CFStringGetTypeID() } {
            let len = unsafe { CFStringGetLength(v.as_ptr()) };
            if len <= 0 {
                return Some(String::new());
            }
            let max = unsafe { CFStringGetMaximumSizeForEncoding(len, K_CF_STRING_ENCODING_UTF8) };
            let cap = (max.max(0) as usize) + 1;
            let mut buf = vec![0u8; cap];
            let ok = unsafe {
                CFStringGetCString(
                    v.as_ptr(),
                    buf.as_mut_ptr(),
                    cap as CFIndex,
                    K_CF_STRING_ENCODING_UTF8,
                )
            };
            if ok != 0 {
                let nul = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
                return Some(String::from_utf8_lossy(&buf[..nul]).into_owned());
            }
            return None;
        }
        if tid == unsafe { CFBooleanGetTypeID() } {
            return Some(if unsafe { CFBooleanGetValue(v.as_ptr()) } != 0 {
                "true".to_string()
            } else {
                "false".to_string()
            });
        }
        if tid == unsafe { CFNumberGetTypeID() } {
            let mut num = 0.0f64;
            let ok = unsafe {
                CFNumberGetValue(
                    v.as_ptr(),
                    K_CF_NUMBER_FLOAT64_TYPE,
                    (&mut num as *mut f64).cast::<c_void>(),
                )
            };
            if ok != 0 && num.is_finite() {
                return if num.fract() == 0.0 {
                    Some(format!("{}", num as i64))
                } else {
                    Some(format!("{num}"))
                };
            }
        }
        None
    }

    fn cf_to_bool(v: &CfRef) -> Option<bool> {
        let tid = unsafe { CFGetTypeID(v.as_ptr()) };
        if tid == unsafe { CFBooleanGetTypeID() } {
            return Some(unsafe { CFBooleanGetValue(v.as_ptr()) } != 0);
        }
        if tid == unsafe { CFNumberGetTypeID() } {
            let mut num = 0.0f64;
            let ok = unsafe {
                CFNumberGetValue(
                    v.as_ptr(),
                    K_CF_NUMBER_FLOAT64_TYPE,
                    (&mut num as *mut f64).cast::<c_void>(),
                )
            };
            if ok != 0 {
                return Some(num != 0.0);
            }
        }
        None
    }

    fn cf_to_vec(v: &CfRef, limit: usize) -> Vec<CfRef> {
        let tid = unsafe { CFGetTypeID(v.as_ptr()) };
        if tid != unsafe { CFArrayGetTypeID() } {
            return Vec::new();
        }
        let count = unsafe { CFArrayGetCount(v.as_ptr()) }.max(0) as usize;
        let take = count.min(limit);
        let mut out = Vec::with_capacity(take);
        for i in 0..take {
            let item = unsafe { CFArrayGetValueAtIndex(v.as_ptr(), i as CFIndex) };
            if let Some(owned) = CfRef::retain(item) {
                out.push(owned);
            }
        }
        out
    }

    fn ax_attr_raw(el: &CfRef, attr: &str) -> Result<CfRef, AXError> {
        let Some(name) = cf_str(attr) else {
            return Err(-1);
        };
        let mut out: CFTypeRef = std::ptr::null();
        let err = unsafe { AXUIElementCopyAttributeValue(el.as_ptr(), name.as_ptr(), &mut out) };
        if err != K_AX_ERROR_SUCCESS {
            return Err(err);
        }
        CfRef::take(out).ok_or(-1)
    }

    fn ax_attr(el: &CfRef, attr: &str) -> Option<CfRef> {
        ax_attr_raw(el, attr).ok()
    }

    fn ax_str(el: &CfRef, attr: &str) -> String {
        ax_attr(el, attr)
            .and_then(|v| cf_to_string(&v))
            .unwrap_or_default()
    }

    fn ax_bool(el: &CfRef, attr: &str) -> Option<bool> {
        ax_attr(el, attr).and_then(|v| cf_to_bool(&v))
    }

    fn ax_bounds(el: &CfRef) -> Option<ElementBounds> {
        let pos_val = ax_attr(el, "AXPosition")?;
        let size_val = ax_attr(el, "AXSize")?;
        let ax_val_tid = unsafe { AXValueGetTypeID() };
        if unsafe { CFGetTypeID(pos_val.as_ptr()) } != ax_val_tid
            || unsafe { CFGetTypeID(size_val.as_ptr()) } != ax_val_tid
        {
            return None;
        }
        let mut pt = CGPoint::default();
        let mut sz = CGSize::default();
        let ok_p = unsafe {
            AXValueGetValue(
                pos_val.as_ptr(),
                K_AX_VALUE_TYPE_CG_POINT,
                (&mut pt as *mut CGPoint).cast::<c_void>(),
            )
        };
        let ok_s = unsafe {
            AXValueGetValue(
                size_val.as_ptr(),
                K_AX_VALUE_TYPE_CG_SIZE,
                (&mut sz as *mut CGSize).cast::<c_void>(),
            )
        };
        if ok_p == 0 || ok_s == 0 || sz.width < 0.0 || sz.height < 0.0 {
            return None;
        }
        Some(ElementBounds {
            x: pt.x.round() as i32,
            y: pt.y.round() as i32,
            w: sz.width.round() as i32,
            h: sz.height.round() as i32,
        })
    }

    fn ax_actions(el: &CfRef) -> Vec<String> {
        let mut out: CFTypeRef = std::ptr::null();
        let err = unsafe { AXUIElementCopyActionNames(el.as_ptr(), &mut out) };
        if err != K_AX_ERROR_SUCCESS {
            return Vec::new();
        }
        let Some(arr) = CfRef::take(out) else {
            return Vec::new();
        };
        cf_to_vec(&arr, 32)
            .iter()
            .filter_map(cf_to_string)
            .filter(|s| !s.is_empty())
            .collect()
    }

    /// `pid:4321#w0/2/1` -> (pid, window index, path below the window).
    fn split_locator(locator: &str) -> (String, usize, String) {
        let (pid, rest) = locator.split_once('#').unwrap_or((locator, ""));
        let pid = pid.trim_start_matches("pid:").to_string();
        let (win, path) = match rest.split_once('/') {
            Some((w, p)) => (w, p),
            None => (rest, ""),
        };
        let win = win.trim_start_matches('w').parse::<usize>().unwrap_or(0);
        (pid, win, path.to_string())
    }

    struct ResolvedProc {
        pid: i32,
        app: String,
    }

    /// Walks an application's live AX tree synchronously using `ApplicationServices.framework`.
    #[allow(clippy::too_many_arguments)]
    fn walk_ax_tree_blocking(
        pid: i32,
        app_name: String,
        want_window: Option<String>,
        root_win_hint: Option<usize>,
        root_path: String,
        budget: WalkBudget,
        allow_sensitive: bool,
        cancel: CancellationToken,
    ) -> RawOutcome {
        if unsafe { AXIsProcessTrusted() } == 0 {
            return RawOutcome::Unavailable {
                backend: OBSERVE_BACKEND_MACOS_AX,
                reason: "macOS Accessibility permission is not granted (`AXIsProcessTrusted() == false`)"
                    .to_string(),
                hint: HINT.to_string(),
                broken: false,
            };
        }
        let Some(app_el) = CfRef::take(unsafe { AXUIElementCreateApplication(pid) }) else {
            return RawOutcome::Unavailable {
                backend: OBSERVE_BACKEND_MACOS_AX,
                reason: format!("AXUIElementCreateApplication({pid}) returned null"),
                hint: HINT.to_string(),
                broken: false,
            };
        };
        unsafe {
            AXUIElementSetMessagingTimeout(app_el.as_ptr(), 1.0);
            // Ask Chromium/Electron apps to populate their web-content accessibility tree.
            if let Some(attr) = cf_str("AXEnhancedUserInterface") {
                let _ =
                    AXUIElementSetAttributeValue(app_el.as_ptr(), attr.as_ptr(), kCFBooleanTrue);
            }
        }

        let wins = match ax_attr_raw(&app_el, "AXWindows") {
            Ok(arr) => cf_to_vec(&arr, 64),
            Err(K_AX_ERROR_API_DISABLED) => {
                return RawOutcome::Unavailable {
                    backend: OBSERVE_BACKEND_MACOS_AX,
                    reason: "macOS Accessibility API disabled (-25211)".to_string(),
                    hint: HINT.to_string(),
                    broken: false,
                };
            }
            Err(_) => Vec::new(),
        };
        if wins.is_empty() {
            return RawOutcome::Unavailable {
                backend: OBSERVE_BACKEND_MACOS_AX,
                reason: format!("no accessible windows exposed for `{app_name}` (pid {pid})"),
                hint: HINT.to_string(),
                broken: false,
            };
        }

        let want_lower = want_window.as_deref().map(str::to_lowercase);
        let mut win_idx: Option<usize> = root_win_hint.filter(|&i| i < wins.len());
        if win_idx.is_none() {
            if let Some(ref needle) = want_lower {
                for (i, w) in wins.iter().enumerate() {
                    if ax_str(w, "AXTitle").to_lowercase().contains(needle) {
                        win_idx = Some(i);
                        break;
                    }
                }
            }
        }
        if win_idx.is_none() && want_lower.is_none() {
            let main_title = ax_attr(&app_el, "AXMainWindow")
                .or_else(|| ax_attr(&app_el, "AXFocusedWindow"))
                .map(|w| ax_str(&w, "AXTitle"));
            if let Some(ref mt) = main_title {
                for (i, w) in wins.iter().enumerate() {
                    if &ax_str(w, "AXTitle") == mt && ax_str(w, "AXRole") == "AXWindow" {
                        win_idx = Some(i);
                        break;
                    }
                }
            }
            if win_idx.is_none() {
                // Prefer a visible standard AXWindow over non-window/sheet/proxy entries.
                win_idx = wins
                    .iter()
                    .position(|w| {
                        ax_str(w, "AXRole") == "AXWindow"
                            && ax_str(w, "AXSubrole") == "AXStandardWindow"
                            && ax_bounds(w).is_some_and(|b| b.w > 50 && b.h > 50)
                    })
                    .or_else(|| wins.iter().position(|w| ax_str(w, "AXRole") == "AXWindow"))
                    .or(Some(0));
            }
        }
        let Some(win_index) = win_idx else {
            return RawOutcome::Unavailable {
                backend: OBSERVE_BACKEND_MACOS_AX,
                reason: "no matching window".to_string(),
                hint: HINT.to_string(),
                broken: false,
            };
        };

        let mut root_el = match CfRef::retain(wins[win_index].as_ptr()) {
            Some(r) => r,
            None => {
                return RawOutcome::Unavailable {
                    backend: OBSERVE_BACKEND_MACOS_AX,
                    reason: "window reference vanished".to_string(),
                    hint: HINT.to_string(),
                    broken: false,
                };
            }
        };
        let window_title = ax_str(&root_el, "AXTitle");
        if !allow_sensitive && (is_sensitive_text(&app_name) || is_sensitive_text(&window_title)) {
            return RawOutcome::Redacted {
                app: app_name,
                window_title,
            };
        }

        let window_id = format!("pid:{pid}#w{win_index}");
        let prefix = if root_path.is_empty() {
            window_id.clone()
        } else {
            format!("{window_id}/{root_path}")
        };
        if !root_path.is_empty() {
            for step in root_path.split('/').filter(|s| !s.is_empty()) {
                let Ok(idx) = step.parse::<usize>() else {
                    return RawOutcome::Unavailable {
                        backend: OBSERVE_BACKEND_MACOS_AX,
                        reason: "invalid subtree path".to_string(),
                        hint: HINT.to_string(),
                        broken: false,
                    };
                };
                let kids = ax_attr(&root_el, "AXChildren")
                    .map(|a| cf_to_vec(&a, idx + 1))
                    .unwrap_or_default();
                let Some(next) = kids.into_iter().nth(idx) else {
                    return RawOutcome::Unavailable {
                        backend: OBSERVE_BACKEND_MACOS_AX,
                        reason: "subtree root no longer exists".to_string(),
                        hint: HINT.to_string(),
                        broken: false,
                    };
                };
                root_el = next;
            }
        }

        let started = Instant::now();
        let mut flat: Vec<(Option<usize>, RawElement)> = Vec::new();
        let mut queue: VecDeque<(Option<usize>, CfRef, String, usize)> = VecDeque::new();
        queue.push_back((None, root_el, String::new(), 0));
        let mut truncated = false;

        while let Some((parent_idx, el, path, depth)) = queue.pop_front() {
            if cancel.is_cancelled() || started.elapsed() >= budget.deadline {
                truncated = true;
                break;
            }
            if flat.len() >= budget.visited_cap {
                truncated = true;
                break;
            }

            let role = ax_str(&el, "AXRole");
            let title = ax_str(&el, "AXTitle");
            let desc = ax_str(&el, "AXDescription");
            let name = if !title.is_empty() { title } else { desc };
            let id = ax_str(&el, "AXIdentifier");
            let value_roles = matches!(
                role.as_str(),
                "AXTextField"
                    | "AXTextArea"
                    | "AXStaticText"
                    | "AXComboBox"
                    | "AXPopUpButton"
                    | "AXRadioButton"
                    | "AXCheckBox"
                    | "AXSlider"
                    | "AXSearchField"
            );
            let value = if value_roles {
                let s = ax_str(&el, "AXValue");
                if s.is_empty() {
                    None
                } else {
                    Some(s)
                }
            } else {
                None
            };
            let bounds = ax_bounds(&el);
            let mut states = Vec::new();
            match ax_bool(&el, "AXEnabled") {
                Some(true) => states.push("enabled".to_string()),
                Some(false) => states.push("disabled".to_string()),
                None => {}
            }
            if ax_bool(&el, "AXFocused") == Some(true) {
                states.push("focused".to_string());
            }
            if ax_bool(&el, "AXSelected") == Some(true) {
                states.push("selected".to_string());
            }
            match ax_bool(&el, "AXExpanded") {
                Some(true) => states.push("expanded".to_string()),
                Some(false) => states.push("collapsed".to_string()),
                None => {}
            }
            if matches!(
                role.as_str(),
                "AXTextField" | "AXTextArea" | "AXComboBox" | "AXSearchField"
            ) {
                states.push("editable".to_string());
            }
            let actions = ax_actions(&el);
            let locator = if path.is_empty() {
                prefix.clone()
            } else {
                format!("{prefix}/{path}")
            };

            let is_menu_bar = matches!(role.as_str(), "AXMenuBar" | "AXMenu");
            let my_idx = flat.len();
            flat.push((
                parent_idx,
                RawElement {
                    role: if role.is_empty() {
                        "AXUnknown".to_string()
                    } else {
                        role
                    },
                    name,
                    value,
                    id,
                    bounds,
                    states,
                    actions,
                    locator,
                },
            ));

            // Don't let macOS top menu-bar hierarchies consume the element budget before
            // actual window content / web-area controls are walked.
            if depth >= budget.max_depth || (depth > 0 && is_menu_bar) {
                continue;
            }
            if let Some(arr) = ax_attr(&el, "AXChildren") {
                let total = unsafe {
                    if CFGetTypeID(arr.as_ptr()) == CFArrayGetTypeID() {
                        CFArrayGetCount(arr.as_ptr()).max(0) as usize
                    } else {
                        0
                    }
                };
                if total > budget.per_parent_cap {
                    truncated = true;
                }
                let kids = cf_to_vec(&arr, budget.per_parent_cap);
                for (i, child) in kids.into_iter().enumerate() {
                    let child_path = if path.is_empty() {
                        i.to_string()
                    } else {
                        format!("{path}/{i}")
                    };
                    queue.push_back((Some(my_idx), child, child_path, depth + 1));
                }
            }
        }

        if flat.is_empty() {
            return RawOutcome::Unavailable {
                backend: OBSERVE_BACKEND_MACOS_AX,
                reason: "the accessibility tree came back empty".to_string(),
                hint: HINT.to_string(),
                broken: false,
            };
        }

        // Fold flat BFS array back-to-front into a nested RawNode tree.
        let mut nodes: Vec<Option<RawNode>> = flat
            .iter()
            .map(|(_, el)| {
                Some(RawNode {
                    el: el.clone(),
                    children: Vec::new(),
                })
            })
            .collect();
        for i in (1..flat.len()).rev() {
            if let Some(parent_idx) = flat[i].0 {
                if let Some(child) = nodes[i].take() {
                    if let Some(parent) = nodes[parent_idx].as_mut() {
                        parent.children.push(child);
                    }
                }
            }
        }
        fn reverse_children(node: &mut RawNode) {
            node.children.reverse();
            for c in &mut node.children {
                reverse_children(c);
            }
        }
        let mut root = nodes[0].take().unwrap_or_default();
        reverse_children(&mut root);

        RawOutcome::Tree(Box::new(RawTree {
            app: app_name,
            window_title,
            window_id,
            root,
            truncated,
            bounds_note: None,
        }))
    }

    fn perform_ax_action_blocking(
        pid: i32,
        win_index: usize,
        path: &str,
        action: &NativeAction,
    ) -> Result<bool, String> {
        if unsafe { AXIsProcessTrusted() } == 0 {
            return Err(
                "macOS Accessibility permission is not granted (`AXIsProcessTrusted() == false`)"
                    .to_string(),
            );
        }
        let app_el = CfRef::take(unsafe { AXUIElementCreateApplication(pid) })
            .ok_or_else(|| format!("AXUIElementCreateApplication({pid}) returned null"))?;
        unsafe {
            AXUIElementSetMessagingTimeout(app_el.as_ptr(), 1.5);
        }
        let wins = ax_attr(&app_el, "AXWindows")
            .map(|a| cf_to_vec(&a, win_index + 1))
            .unwrap_or_default();
        let mut el = wins
            .into_iter()
            .nth(win_index)
            .ok_or_else(|| "window gone".to_string())?;
        for step in path.split('/').filter(|s| !s.is_empty()) {
            let idx = step
                .parse::<usize>()
                .map_err(|_| "invalid element path".to_string())?;
            let kids = ax_attr(&el, "AXChildren")
                .map(|a| cf_to_vec(&a, idx + 1))
                .unwrap_or_default();
            el = kids
                .into_iter()
                .nth(idx)
                .ok_or_else(|| "element path lost".to_string())?;
        }
        let err = match action {
            NativeAction::Click { .. } => {
                let press = cf_str("AXPress").ok_or("cf_str failed")?;
                let first = unsafe { AXUIElementPerformAction(el.as_ptr(), press.as_ptr()) };
                if first == K_AX_ERROR_SUCCESS {
                    first
                } else if let Some(show) = cf_str("AXShowMenu") {
                    unsafe { AXUIElementPerformAction(el.as_ptr(), show.as_ptr()) }
                } else {
                    first
                }
            }
            NativeAction::Focus => {
                let attr = cf_str("AXFocused").ok_or("cf_str failed")?;
                unsafe { AXUIElementSetAttributeValue(el.as_ptr(), attr.as_ptr(), kCFBooleanTrue) }
            }
            NativeAction::SetValue { value } => {
                let attr = cf_str("AXValue").ok_or("cf_str failed")?;
                let val = cf_str(value).ok_or("cf_str failed")?;
                unsafe { AXUIElementSetAttributeValue(el.as_ptr(), attr.as_ptr(), val.as_ptr()) }
            }
        };
        Ok(err == K_AX_ERROR_SUCCESS)
    }

    impl BuiltInDesktop {
        /// Resolves target `(pid, app_name)` via `CGWindowList` + `NSWorkspace` (~50ms,
        /// zero `System Events` Automation dependency).
        async fn resolve_macos_target_proc(
            &self,
            pid_hint: Option<i32>,
            app_needle: Option<&str>,
            window_needle: Option<&str>,
        ) -> Option<ResolvedProc> {
            let app_json =
                serde_json::to_string(app_needle.unwrap_or("")).unwrap_or("\"%\"".into());
            let win_json =
                serde_json::to_string(window_needle.unwrap_or("")).unwrap_or("\"\"".into());
            let pid_num = pid_hint.unwrap_or(0);
            let jxa = format!(
                r#"ObjC.import("CoreGraphics");
ObjC.import("AppKit");
var pidHint = {pid_num};
var wantApp = ({app_json}).toLowerCase();
var wantWin = ({win_json}).toLowerCase();
if (pidHint > 0) {{
  var ra = $.NSRunningApplication.runningApplicationWithProcessIdentifier(pidHint);
  JSON.stringify({{pid: pidHint, app: ra ? (ObjC.unwrap(ra.localizedName) || "") : ""}});
}} else {{
  var found = null;
  if (wantApp || wantWin) {{
    var raw = ObjC.castRefToObject($.CGWindowListCopyWindowInfo(
      $.kCGWindowListOptionOnScreenOnly | $.kCGWindowListExcludeDesktopElements, 0
    ));
    var arr = ObjC.deepUnwrap(raw) || [];
    for (var i = 0; i < arr.length; i++) {{
      var w = arr[i];
      if (w.kCGWindowLayer !== 0) continue;
      var a = String(w.kCGWindowOwnerName || "");
      var t = String(w.kCGWindowName || "");
      var okApp = !wantApp || a.toLowerCase().indexOf(wantApp) !== -1;
      var okWin = !wantWin || t.toLowerCase().indexOf(wantWin) !== -1;
      if (okApp && okWin && w.kCGWindowOwnerPID > 0) {{
        found = {{pid: Number(w.kCGWindowOwnerPID), app: a}};
        break;
      }}
    }}
  }}
  if (!found && wantApp) {{
    var apps = ObjC.unwrap($.NSWorkspace.sharedWorkspace.runningApplications);
    for (var j = 0; j < apps.length; j++) {{
      var nm = ObjC.unwrap(apps[j].localizedName) || "";
      var bid = ObjC.unwrap(apps[j].bundleIdentifier) || "";
      if (nm.toLowerCase().indexOf(wantApp) !== -1 || bid.toLowerCase() === wantApp) {{
        found = {{pid: Number(apps[j].processIdentifier), app: nm}};
        break;
      }}
    }}
  }}
  if (!found) {{
    var front = $.NSWorkspace.sharedWorkspace.frontmostApplication;
    if (front) found = {{pid: Number(front.processIdentifier), app: ObjC.unwrap(front.localizedName) || ""}};
  }}
  JSON.stringify(found || {{pid: 0, app: ""}});
}}"#
            );
            let (ok, out, _) = self
                .run_cmd(
                    "osascript",
                    &["-l", "JavaScript", "-e", &jxa],
                    None,
                    Duration::from_secs(3),
                )
                .await
                .ok()?;
            if !ok {
                return None;
            }
            let v: Value = serde_json::from_str(out.trim()).ok()?;
            let pid = v.get("pid").and_then(Value::as_i64).unwrap_or(0) as i32;
            let app = v
                .get("app")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            if pid > 0 {
                Some(ResolvedProc { pid, app })
            } else {
                None
            }
        }

        pub(crate) async fn raw_observe(
            &self,
            target: &ObserveTarget,
            opts: &ObserveOptions,
            cancel: &CancellationToken,
        ) -> Result<RawOutcome, MusedError> {
            let budget = WalkBudget::for_options(opts);
            let (root_pid_str, root_win, root_path) = target
                .root
                .as_deref()
                .map(split_locator)
                .unwrap_or_default();
            let pid_hint = root_pid_str.parse::<i32>().ok().filter(|&p| p > 0);
            let win_hint = if pid_hint.is_some() {
                Some(root_win)
            } else {
                None
            };
            let Some(proc) = self
                .resolve_macos_target_proc(
                    pid_hint,
                    target.app.as_deref(),
                    target.window.as_deref(),
                )
                .await
            else {
                return Ok(RawOutcome::Unavailable {
                    backend: OBSERVE_BACKEND_MACOS_AX,
                    reason: "no matching running application found".to_string(),
                    hint: HINT.to_string(),
                    broken: false,
                });
            };
            let allow_sensitive = allow_sensitive_apps(self.env());
            let want_window = target.window.clone();
            let cancel_clone = cancel.clone();
            let outcome = self
                .lanes
                .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                    walk_ax_tree_blocking(
                        proc.pid,
                        proc.app,
                        want_window,
                        win_hint,
                        root_path,
                        budget,
                        allow_sensitive,
                        cancel_clone,
                    )
                })
                .await
                .unwrap_or_else(|e| RawOutcome::Unavailable {
                    backend: OBSERVE_BACKEND_MACOS_AX,
                    reason: format!("macOS AX worker failed: {e}"),
                    hint: HINT.to_string(),
                    broken: false,
                });
            Ok(outcome)
        }

        pub(crate) async fn raw_native_action(
            &self,
            locator: &str,
            action: &NativeAction,
        ) -> Result<bool, String> {
            let (pid_str, win_index, path) = split_locator(locator);
            let pid = pid_str
                .parse::<i32>()
                .map_err(|_| format!("invalid macOS locator `{locator}`"))?;
            let action = action.clone();
            self.lanes
                .run_blocking(super::super::DesktopLane::ComputerUse, move || {
                    perform_ax_action_blocking(pid, win_index, &path, &action)
                })
                .await
                .map_err(|e| format!("macOS AX action worker failed: {e}"))?
        }
    }
}

#[cfg(target_os = "windows")]
mod uia {
    //! Windows UI Automation tree through PowerShell (`System.Windows.Automation`), walked
    //! breadth-first with a bounded element budget, and native actions via UIA patterns.
    use std::time::Duration;

    use serde_json::{json, Value};
    use tokio_util::sync::CancellationToken;

    use mused_core::MusedError;

    use super::{
        parse_json_line_tree, NativeAction, ObserveOptions, ObserveTarget, RawOutcome, WalkBudget,
        OBSERVE_BACKEND_WINDOWS_UIA,
    };
    use crate::desktop::BuiltInDesktop;

    /// Windows keeps no persistent accessibility connection; scripts are spawned per call.
    #[derive(Default)]
    pub(crate) struct A11yState;

    pub(crate) const HINT: &str = "UI Automation is built into Windows; run mused inside the interactive desktop session of the user who owns the windows (not as a service or different account).";

    const OBSERVE_PS: &str = r#"
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch {}
Add-Type -AssemblyName UIAutomationClient
Add-Type -AssemblyName UIAutomationTypes
$o = ConvertFrom-Json '__OPTS__'
$walker = [System.Windows.Automation.TreeWalker]::ControlViewWalker
$root = $null
if ($o.handle) {
  $root = [System.Windows.Automation.AutomationElement]::FromHandle([IntPtr]([int64]$o.handle))
}
if (-not $root) {
  $tops = [System.Windows.Automation.AutomationElement]::RootElement.FindAll([System.Windows.Automation.TreeScope]::Children, [System.Windows.Automation.Condition]::TrueCondition)
  foreach ($t in $tops) {
    $c = $t.Current
    $hit = $false
    if ($o.window) { if ($c.Name -and $c.Name.IndexOf([string]$o.window, [StringComparison]::OrdinalIgnoreCase) -ge 0) { $hit = $true } }
    elseif ($o.app) { if ($c.ProcessName -and $c.ProcessName -eq [string]$o.app) { $hit = $true } }
    if ($hit) { $root = $t; break }
  }
}
if (-not $root) {
  $el = [System.Windows.Automation.AutomationElement]::FocusedElement
  while ($el -and $el.Current.ControlType -ne [System.Windows.Automation.ControlType]::Window) {
    $p = $walker.GetParent($el)
    if (-not $p -or $p -eq $el) { break }
    $el = $p
  }
  if ($el -and $el.Current.ControlType -eq [System.Windows.Automation.ControlType]::Window) { $root = $el }
}
if (-not $root) { Write-Output '{"error":"no window found"}'; exit 0 }
$base = ''
if ($o.rootPath) {
  $base = [string]$o.rootPath + '/'
  foreach ($i in ([string]$o.rootPath -split '/')) {
    if ($i -eq '') { continue }
    $child = $walker.GetFirstChild($root)
    $n = [int]$i
    while ($n -gt 0 -and $child) { $child = $walker.GetNextSibling($child); $n-- }
    if (-not $child) { Write-Output '{"error":"subtree root lost"}'; exit 0 }
    $root = $child
  }
}
$handle = [string]$root.Current.NativeWindowHandle
Write-Output ((@{ app = $rc.ProcessName; window = $rc.Name; window_id = $handle } | ConvertTo-Json -Compress))
$q = New-Object System.Collections.Queue
$q.Enqueue(@($root, '', 0))
$count = 0
$truncated = $false
while ($q.Count -gt 0) {
  if ($count -ge $o.maxNodes) { $truncated = $true; break }
  $item = $q.Dequeue()
  $el = $item[0]
  $p = [string]$item[1]
  $d = [int]$item[2]
  $count++
  $c = $el.Current
  $r = $c.BoundingRectangle
  $flags = @()
  if ($c.IsEnabled) { $flags += 'enabled' } else { $flags += 'disabled' }
  if ($c.HasKeyboardFocus) { $flags += 'focused' }
  if ($c.IsKeyboardFocusable) { $flags += 'focusable' }
  if ($c.IsOffscreen) { $flags += 'offscreen' }
  $v = ''
  $acts = @()
  foreach ($pt in $el.GetSupportedPatterns()) {
    $n = $pt.ProgrammaticName
    if ($n -like 'Invoke*') { $acts += 'press' }
    elseif ($n -like 'Toggle*') { $acts += 'toggle' }
    elseif ($n -like 'SelectionItem*') { $acts += 'select'; try { $sp = $el.GetCurrentPattern([System.Windows.Automation.SelectionItemPattern]::Pattern); if ($sp.Current.IsSelected) { $flags += 'selected' } } catch {} }
    elseif ($n -like 'ExpandCollapse*') { $acts += 'expand_collapse' }
    elseif ($n -like 'Value*') { $acts += 'set_value'; try { $vp = $el.GetCurrentPattern([System.Windows.Automation.ValuePattern]::Pattern); $v = [string]$vp.Current.Value } catch {} }
  }
  if ($c.IsPassword) { $v = '[redacted]'; $flags += 'password' }
  $b = ''
  if (-not $r.IsEmpty) { $b = '' + [int]$r.X + ',' + [int]$r.Y + ',' + [int]$r.Width + ',' + [int]$r.Height }
  $line = @{ p = $p; r = $c.ControlType.ProgrammaticName; n = $c.Name; v = $v; b = $b; f = ($flags -join ','); a = ($acts -join ','); id = $c.AutomationId; l = ($handle + '#' + $base + $p) } | ConvertTo-Json -Compress
  Write-Output $line
  if ($d -ge $o.maxDepth) { continue }
  $child = $walker.GetFirstChild($el)
  $n = 0
  while ($child) {
    if ($n -ge $o.maxChildren) { $truncated = $true; break }
    if ($p -eq '') { $cp = '' + $n } else { $cp = $p + '/' + $n }
    $q.Enqueue(@($child, $cp, ($d + 1)))
    $n++
    $child = $walker.GetNextSibling($child)
  }
}
Write-Output ('{"truncated":' + $(if ($truncated) { 'true' } else { 'false' }) + '}')
"#;

    const ACT_PS: &str = r#"
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch {}
Add-Type -AssemblyName UIAutomationClient
Add-Type -AssemblyName UIAutomationTypes
$o = ConvertFrom-Json '__OPTS__'
try {
  $root = [System.Windows.Automation.AutomationElement]::FromHandle([IntPtr]([int64]$o.handle))
  $walker = [System.Windows.Automation.TreeWalker]::ControlViewWalker
  $el = $root
  foreach ($i in ([string]$o.path -split '/')) {
    if ($i -eq '') { continue }
    $child = $walker.GetFirstChild($el)
    $n = [int]$i
    while ($n -gt 0 -and $child) { $child = $walker.GetNextSibling($child); $n-- }
    if (-not $child) { Write-Output '{"ok":false,"error":"path lost"}'; exit 0 }
    $el = $child
  }
  if ($o.action -eq 'click') {
    $pat = $null
    if ($el.TryGetCurrentPattern([System.Windows.Automation.InvokePattern]::Pattern, [ref]$pat)) { $pat.Invoke(); Write-Output '{"ok":true,"via":"invoke"}' }
    elseif ($el.TryGetCurrentPattern([System.Windows.Automation.TogglePattern]::Pattern, [ref]$pat)) { $pat.Toggle(); Write-Output '{"ok":true,"via":"toggle"}' }
    elseif ($el.TryGetCurrentPattern([System.Windows.Automation.SelectionItemPattern]::Pattern, [ref]$pat)) { $pat.Select(); Write-Output '{"ok":true,"via":"select"}' }
    else { Write-Output '{"ok":false,"error":"no invoke-capable pattern"}' }
  }
  elseif ($o.action -eq 'set_value') {
    $pat = $null
    if (-not $el.TryGetCurrentPattern([System.Windows.Automation.ValuePattern]::Pattern, [ref]$pat)) { Write-Output '{"ok":false,"error":"no ValuePattern"}' }
    elseif ($pat.Current.IsReadOnly) { Write-Output '{"ok":false,"error":"read-only"}' }
    else { $pat.SetValue([string]$o.value); Write-Output '{"ok":true,"via":"value"}' }
  }
  elseif ($o.action -eq 'focus') { $el.SetFocus(); Write-Output '{"ok":true,"via":"focus"}' }
  else { Write-Output '{"ok":false,"error":"unsupported action"}' }
}
catch { Write-Output ('{"ok":false,"error":' + (ConvertTo-Json -Compress ([string]$_.Exception.Message)) + '}') }
"#;

    fn ps_literal(json: &str) -> String {
        json.replace('\'', "''")
    }

    /// `12345#0/2/1` -> (window handle, path below the window).
    fn split_locator(locator: &str) -> (String, String) {
        match locator.split_once('#') {
            Some((h, p)) => (h.to_string(), p.to_string()),
            None => (locator.to_string(), String::new()),
        }
    }

    impl BuiltInDesktop {
        async fn run_ps(
            &self,
            script: &str,
            opts: &Value,
            timeout: Duration,
        ) -> Result<String, String> {
            let ps = script.replace("__OPTS__", &ps_literal(&opts.to_string()));
            match self
                .run_cmd(
                    "powershell",
                    &["-NoProfile", "-NonInteractive", "-Command", &ps],
                    None,
                    timeout,
                )
                .await
            {
                Ok((true, out, _)) => Ok(out),
                Ok((false, out, err)) => {
                    let detail = if err.trim().is_empty() {
                        out.trim().to_string()
                    } else {
                        err.trim().to_string()
                    };
                    Err(if detail.is_empty() {
                        "PowerShell exited with an error".to_string()
                    } else {
                        detail
                    })
                }
                Err(e) => Err(e),
            }
        }

        pub(crate) async fn raw_observe(
            &self,
            target: &ObserveTarget,
            opts: &ObserveOptions,
            _cancel: &CancellationToken,
        ) -> Result<RawOutcome, MusedError> {
            let budget = WalkBudget::for_options(opts);
            let (root_handle, root_path) = target
                .root
                .as_deref()
                .map(split_locator)
                .unwrap_or_default();
            let handle = if !root_handle.is_empty() {
                root_handle
            } else {
                self.resolve_window_handle(target).await
            };
            let o = json!({
                "handle": handle,
                "rootPath": root_path,
                "window": if handle.is_empty() { target.window.clone() } else { None },
                "app": if handle.is_empty() { target.app.clone() } else { None },
                "maxNodes": budget.visited_cap,
                "maxDepth": budget.max_depth,
                "maxChildren": budget.per_parent_cap,
            });
            let out = match self.run_ps(OBSERVE_PS, &o, Duration::from_secs(25)).await {
                Ok(out) => out,
                Err(e) => {
                    return Ok(RawOutcome::Unavailable {
                        backend: OBSERVE_BACKEND_WINDOWS_UIA,
                        reason: e,
                        hint: HINT.to_string(),
                        broken: false,
                    });
                }
            };
            if let Some(err) = first_json_error(&out) {
                return Ok(RawOutcome::Unavailable {
                    backend: OBSERVE_BACKEND_WINDOWS_UIA,
                    reason: err,
                    hint: HINT.to_string(),
                    broken: false,
                });
            }
            match parse_json_line_tree(&out) {
                Some(tree) => Ok(RawOutcome::Tree(Box::new(tree))),
                None => Ok(RawOutcome::Unavailable {
                    backend: OBSERVE_BACKEND_WINDOWS_UIA,
                    reason: "the UI Automation tree came back empty".to_string(),
                    hint: HINT.to_string(),
                    broken: false,
                }),
            }
        }

        /// Resolves a title/app needle to a top-level window handle through the process list.
        async fn resolve_window_handle(&self, target: &ObserveTarget) -> String {
            if target.window.is_none() && target.app.is_none() {
                return String::new();
            }
            let windows = self.query_windows().await.unwrap_or_default();
            let needle = target
                .window
                .as_deref()
                .or(target.app.as_deref())
                .unwrap_or("")
                .to_lowercase();
            windows
                .iter()
                .find(|w| {
                    w.title.to_lowercase().contains(&needle)
                        || w.app.to_lowercase().contains(&needle)
                        || w.window_id == needle
                })
                .map(|w| w.window_id.clone())
                .unwrap_or_default()
        }

        pub(crate) async fn raw_native_action(
            &self,
            locator: &str,
            action: &NativeAction,
        ) -> Result<bool, String> {
            let (handle, path) = split_locator(locator);
            let (kind, value) = match action {
                NativeAction::Click { .. } => ("click", String::new()),
                NativeAction::Focus => ("focus", String::new()),
                NativeAction::SetValue { value } => ("set_value", value.clone()),
            };
            let o = json!({ "handle": handle, "path": path, "action": kind, "value": value });
            let out = self.run_ps(ACT_PS, &o, Duration::from_secs(10)).await?;
            let v: Value = serde_json::from_str(out.trim())
                .map_err(|e| format!("invalid script reply: {e}"))?;
            Ok(v.get("ok").and_then(Value::as_bool).unwrap_or(false))
        }
    }

    fn first_json_error(out: &str) -> Option<String> {
        let line = out.lines().find(|l| l.trim().starts_with('{'))?;
        let v: Value = serde_json::from_str(line.trim()).ok()?;
        v.get("error")?.as_str().map(str::to_string)
    }
}

/// Parses newline-delimited JSON node records (`{"p":"0/2",...}`) into a raw tree. Parents
/// always precede their children, so a single pass can assemble the hierarchy.
pub fn parse_json_line_tree(stdout: &str) -> Option<RawTree> {
    let mut tree = RawTree::default();
    let mut arena: Vec<(RawElement, Vec<usize>)> = vec![(RawElement::default(), Vec::new())];
    let mut index: HashMap<String, usize> = HashMap::new();
    index.insert(String::new(), 0);
    for line in stdout.lines().map(str::trim).filter(|l| !l.is_empty()) {
        let v: Value = serde_json::from_str(line).ok()?;
        if v.get("p").is_none() {
            if let Some(t) = v.get("truncated") {
                tree.truncated = t.as_bool().unwrap_or(false);
                continue;
            }
            tree.app = v
                .get("app")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            tree.window_title = v
                .get("window")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            tree.window_id = v
                .get("window_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            continue;
        }
        let path = v.get("p").and_then(Value::as_str).unwrap_or("").to_string();
        let el = RawElement {
            role: clean_role(v.get("r").and_then(Value::as_str).unwrap_or("unknown")),
            name: v
                .get("n")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            value: v
                .get("v")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            id: v
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            bounds: parse_bounds(v.get("b")),
            states: v
                .get("f")
                .and_then(Value::as_str)
                .unwrap_or("")
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect(),
            actions: v
                .get("a")
                .and_then(Value::as_str)
                .unwrap_or("")
                .split(',')
                .map(normalize_action)
                .filter(|s| !s.is_empty())
                .collect(),
            locator: v
                .get("l")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
        };
        let (parent_path, _) = path.rsplit_once('/').unwrap_or(("", path.as_str()));
        let parent = *index.get(parent_path)?;
        let idx = arena.len();
        arena.push((el, Vec::new()));
        arena[parent].1.push(idx);
        index.insert(path, idx);
    }
    let &root_idx = arena[0].1.first()?;
    if arena[0].1.len() > 1 {
        tree.truncated = true;
    }
    fn build(arena: &[(RawElement, Vec<usize>)], i: usize) -> RawNode {
        RawNode {
            el: arena[i].0.clone(),
            children: arena[i].1.iter().map(|&c| build(arena, c)).collect(),
        }
    }
    tree.root = build(&arena, root_idx);
    Some(tree)
}

fn parse_bounds(v: Option<&Value>) -> Option<ElementBounds> {
    let arr: Option<Vec<i64>> = match v {
        Some(Value::Array(a)) => a
            .iter()
            .map(|x| x.as_i64().or_else(|| x.as_f64().map(|f| f.round() as i64)))
            .collect(),
        Some(Value::String(s)) => s.split(',').map(|p| p.trim().parse::<i64>().ok()).collect(),
        _ => None,
    };
    let arr = arr?;
    if arr.len() != 4 {
        return None;
    }
    Some(ElementBounds {
        x: arr[0] as i32,
        y: arr[1] as i32,
        w: arr[2] as i32,
        h: arr[3] as i32,
    })
}
