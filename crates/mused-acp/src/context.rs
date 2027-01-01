//! Compaction-aware per-session context window meter & token estimator.
//!
//! Muse exposes the model's exact `context_window_tokens` via `model.get`
//! (e.g. `350_000` for `auto/auto`) and emits `compaction` events when a
//! thread is compacted, but does not currently return a server-side per-thread
//! `used` token counter. This module:
//! 1. Automatically prefers exact server-reported token counts if Muse ever
//!    includes them on turn/history payloads.
//! 2. Otherwise computes a fast, zero-dependency estimate across messages since
//!    the latest Muse `compaction` event (weighted slightly denser for code and
//!    JSON, plus a fixed per-image estimate).

use std::collections::BTreeMap;

use serde_json::Value;

use mused_core::media::{
    event_text_ref, is_commentary_payload, parse_resources, resources_maybe_present,
};

pub const DEFAULT_CONTEXT_WINDOW_TOKENS: u64 = 350_000;
pub const IMAGE_TOKEN_ESTIMATE: u64 = 1_000;
pub const HIGH_CONTEXT_WARNING_PERCENT: f64 = 80.0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextCategoryBreakdown {
    pub user_tokens: u64,
    pub assistant_tokens: u64,
    pub thought_tokens: u64,
    pub mcp_tokens: u64,
    pub attachment_tokens: u64,
    pub image_count: u64,
    pub compaction_count: u64,
    pub upstream_exact_used: Option<u64>,
    pub window_size: u64,
    pub preamble_blocks: BTreeMap<String, u64>,
}

impl Default for ContextCategoryBreakdown {
    fn default() -> Self {
        Self::new(DEFAULT_CONTEXT_WINDOW_TOKENS)
    }
}

impl ContextCategoryBreakdown {
    pub fn new(window_size: u64) -> Self {
        Self {
            user_tokens: 0,
            assistant_tokens: 0,
            thought_tokens: 0,
            mcp_tokens: 0,
            attachment_tokens: 0,
            image_count: 0,
            compaction_count: 0,
            upstream_exact_used: None,
            window_size: if window_size > 0 {
                window_size
            } else {
                DEFAULT_CONTEXT_WINDOW_TOKENS
            },
            preamble_blocks: BTreeMap::new(),
        }
    }

    pub fn set_preamble_blocks(&mut self, blocks: BTreeMap<String, u64>) {
        self.preamble_blocks = blocks;
    }

    pub fn preamble_total_tokens(&self) -> u64 {
        self.preamble_blocks
            .values()
            .copied()
            .fold(0u64, u64::saturating_add)
    }

    pub fn set_window_size(&mut self, window_size: u64) {
        if window_size > 0 {
            self.window_size = window_size;
        }
    }

    pub fn estimated_total(&self) -> u64 {
        self.user_tokens
            .saturating_add(self.assistant_tokens)
            .saturating_add(self.thought_tokens)
            .saturating_add(self.mcp_tokens)
            .saturating_add(self.attachment_tokens)
    }

    pub fn used_tokens(&self) -> u64 {
        self.upstream_exact_used
            .unwrap_or_else(|| self.estimated_total())
    }

    pub fn is_exact(&self) -> bool {
        self.upstream_exact_used.is_some()
    }

    pub fn percent_used(&self) -> f64 {
        let size = self.window_size.max(1) as f64;
        (self.used_tokens() as f64 / size) * 100.0
    }

    pub fn is_high(&self) -> bool {
        self.percent_used() >= HIGH_CONTEXT_WARNING_PERCENT
    }

    pub fn record_user_message(&mut self, text: &str) {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return;
        }
        // Clear any stale upstream exact value until the next turn reports a fresh one.
        self.upstream_exact_used = None;
        let tok = estimate_text_tokens(trimmed);
        if is_mcp_bridge_message(trimmed) {
            self.mcp_tokens = self.mcp_tokens.saturating_add(tok);
        } else {
            self.user_tokens = self.user_tokens.saturating_add(tok);
        }
        let attached_imgs = count_inline_attached_image_markers(trimmed);
        if attached_imgs > 0 {
            self.record_images(attached_imgs);
        }
    }

    pub fn record_mcp_text(&mut self, text: &str) {
        let tok = estimate_text_tokens(text);
        if tok > 0 {
            self.upstream_exact_used = None;
            self.mcp_tokens = self.mcp_tokens.saturating_add(tok);
        }
    }

    pub fn record_assistant_text(&mut self, text: &str) {
        let tok = estimate_text_tokens(text);
        if tok > 0 {
            self.assistant_tokens = self.assistant_tokens.saturating_add(tok);
        }
    }

    pub fn record_thought_text(&mut self, text: &str) {
        let tok = estimate_text_tokens(text);
        if tok > 0 {
            self.thought_tokens = self.thought_tokens.saturating_add(tok);
        }
    }

    pub fn record_images(&mut self, count: u64) {
        if count > 0 {
            self.image_count = self.image_count.saturating_add(count);
            self.attachment_tokens = self
                .attachment_tokens
                .saturating_add(count.saturating_mul(IMAGE_TOKEN_ESTIMATE));
        }
    }

    pub fn record_compaction(&mut self, summary_text: Option<&str>) {
        self.compaction_count = self.compaction_count.saturating_add(1);
        self.user_tokens = 0;
        self.assistant_tokens = summary_text.map(estimate_text_tokens).unwrap_or(0);
        self.thought_tokens = 0;
        self.mcp_tokens = 0;
        self.attachment_tokens = 0;
        self.image_count = 0;
        self.upstream_exact_used = None;
    }

    pub fn record_upstream_used(&mut self, used: u64) {
        if used > 0 {
            self.upstream_exact_used = Some(used);
        }
    }

    /// Concise single-line summary for `/status`.
    pub fn format_short_summary(&self) -> String {
        let used = format_compact_tokens(self.used_tokens());
        let size = format_compact_tokens(self.window_size);
        let pct = self.percent_used();
        let mode_label = if self.is_exact() { "exact" } else { "est." };
        let prefix = if self.is_exact() { "" } else { "~" };
        let warn = if self.is_high() {
            " — high usage, consider starting a new session"
        } else {
            ""
        };
        format!("{prefix}{used} / {size} tokens ({pct:.1}%, {mode_label}){warn}")
    }

    /// Detailed Markdown bullet breakdown for `/context`.
    pub fn format_detailed_markdown(&self) -> String {
        let used = format_compact_tokens(self.used_tokens());
        let size = format_compact_tokens(self.window_size);
        let pct = self.percent_used();
        let mode_label = if self.is_exact() {
            "exact (upstream)"
        } else {
            "estimated"
        };
        let prefix = if self.is_exact() { "" } else { "~" };

        let mut lines = vec![
            format!(
                "- **Context window:** {prefix}{used} / {size} tokens ({pct:.1}%, {mode_label})"
            ),
            format!(
                "- **User prompts:** ~{} tokens",
                format_compact_tokens(self.user_tokens)
            ),
            format!(
                "- **Assistant replies:** ~{} tokens",
                format_compact_tokens(self.assistant_tokens)
            ),
            format!(
                "- **Thoughts & commentary:** ~{} tokens",
                format_compact_tokens(self.thought_tokens)
            ),
            format!(
                "- **Local MCP catalog & results:** ~{} tokens",
                format_compact_tokens(self.mcp_tokens)
            ),
            format!(
                "- **Image attachments ({}):** ~{} tokens",
                self.image_count,
                format_compact_tokens(self.attachment_tokens)
            ),
            format!("- **Muse compactions detected:** {}", self.compaction_count),
        ];

        if !self.preamble_blocks.is_empty() {
            lines.push(format!(
                "- **Preamble breakdown (~{} tokens):**",
                format_compact_tokens(self.preamble_total_tokens())
            ));
            for (block_name, tokens) in &self.preamble_blocks {
                lines.push(format!(
                    "  - `{block_name}`: ~{} tokens",
                    format_compact_tokens(*tokens)
                ));
            }
        }

        if self.is_high() {
            lines.push(
                "- **Warning:** Context window is >= 80% full; consider starting a fresh session if Muse has not auto-compacted yet."
                    .to_string(),
            );
        }

        lines.join("\n")
    }
}

pub fn format_compact_tokens(tokens: u64) -> String {
    if tokens >= 1_000_000 {
        let m = tokens as f64 / 1_000_000.0;
        if (m - m.round()).abs() < 0.05 {
            format!("{}M", m.round() as u64)
        } else {
            format!("{m:.1}M")
        }
    } else if tokens >= 1_000 {
        let k = tokens as f64 / 1_000.0;
        if (k - k.round()).abs() < 0.05 {
            format!("{}k", k.round() as u64)
        } else {
            format!("{k:.1}k")
        }
    } else {
        tokens.to_string()
    }
}

/// Fast zero-dependency token estimator (~4 chars/token for prose, ~3.3 chars/token for code/JSON).
pub fn estimate_text_tokens(text: &str) -> u64 {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return 0;
    }
    let mut total_chars: u64 = 0;
    let mut symbol_chars: u64 = 0;
    for ch in trimmed.chars() {
        total_chars += 1;
        if matches!(
            ch,
            '{' | '}'
                | '['
                | ']'
                | '('
                | ')'
                | ':'
                | ';'
                | '"'
                | '\''
                | '='
                | '<'
                | '>'
                | '/'
                | '\\'
        ) {
            symbol_chars += 1;
        }
    }
    // Code/JSON payloads tokenize denser than natural prose.
    let is_code_heavy = symbol_chars.saturating_mul(10) >= total_chars;
    let weighted = if is_code_heavy {
        // ceil(total_chars * 10 / 34)
        total_chars.saturating_mul(10).div_ceil(34)
    } else {
        // ceil(total_chars / 4)
        total_chars.div_ceil(4)
    };
    weighted.max(1)
}

fn is_mcp_bridge_message(text: &str) -> bool {
    text.starts_with("[Local MCP Tools]") || text.starts_with("[Local MCP Tool Results]")
}

fn count_inline_attached_image_markers(text: &str) -> u64 {
    text.matches("[Attached image:").count() as u64
}

/// ASCII case-insensitive substring check without allocating a
/// lowercased copy (`needle` must already be lowercase ASCII).
fn contains_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    !needle.is_empty()
        && haystack.len() >= needle.len()
        && haystack
            .as_bytes()
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle.as_bytes()))
}

/// Detect whether a Muse event or history entry marks a VM context compaction boundary.
pub fn is_compaction_event(ev: &Value) -> bool {
    let ev_name = ev
        .get("event_name")
        .or_else(|| ev.get("event"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    if contains_ignore_ascii_case(ev_name, "compaction")
        || ev_name.eq_ignore_ascii_case("context.compacted")
    {
        return true;
    }

    let payload = ev.get("payload").unwrap_or(ev);
    for container in [ev, payload] {
        if container.get("compaction").is_some_and(|v| !v.is_null()) {
            return true;
        }
        if let Some(meta) = container.get("metadata").and_then(|v| v.as_object()) {
            if meta.get("compaction").is_some_and(|v| !v.is_null()) {
                return true;
            }
            if let Some(mk) = meta.get("message_kind").and_then(|v| v.as_str()) {
                if contains_ignore_ascii_case(mk.trim(), "compaction") {
                    return true;
                }
            }
        }
        if let Some(kind) = container.get("kind").and_then(|v| v.as_str()) {
            if contains_ignore_ascii_case(kind.trim(), "compaction") {
                return true;
            }
        }
    }
    false
}

/// Extract upstream server-side token usage `(input_tokens, output_tokens, context_or_total_tokens)`
/// if present anywhere on a Muse event or payload.
pub fn extract_upstream_token_usage(ev: &Value) -> Option<(Option<u64>, Option<u64>, Option<u64>)> {
    let payload = ev.get("payload").unwrap_or(ev);
    let mut input_tokens: Option<u64> = None;
    let mut output_tokens: Option<u64> = None;
    let mut context_tokens: Option<u64> = None;

    // Same candidate order as before (ev, payload, then each root's
    // usage-like children), walked in place instead of collected.
    let mut check = |obj: &Value| {
        if input_tokens.is_none() {
            for k in [
                "input_tokens",
                "inputTokens",
                "prompt_tokens",
                "promptTokens",
            ] {
                if let Some(n) = obj.get(k).and_then(|v| v.as_u64()).filter(|&n| n > 0) {
                    input_tokens = Some(n);
                    break;
                }
            }
        }
        if output_tokens.is_none() {
            for k in [
                "output_tokens",
                "outputTokens",
                "completion_tokens",
                "completionTokens",
            ] {
                if let Some(n) = obj.get(k).and_then(|v| v.as_u64()).filter(|&n| n > 0) {
                    output_tokens = Some(n);
                    break;
                }
            }
        }
        if context_tokens.is_none() {
            for k in [
                "context_tokens",
                "contextTokens",
                "used_tokens",
                "usedTokens",
                "context_used_tokens",
                "total_tokens",
                "totalTokens",
            ] {
                if let Some(n) = obj.get(k).and_then(|v| v.as_u64()).filter(|&n| n > 0) {
                    context_tokens = Some(n);
                    break;
                }
            }
        }
    };

    check(ev);
    check(payload);
    for root in [ev, payload] {
        for key in ["usage", "token_usage", "tokenUsage", "metrics"] {
            if let Some(obj) = root.get(key) {
                check(obj);
            }
        }
        if let Some(meta) = root.get("metadata") {
            check(meta);
            for key in ["usage", "token_usage", "tokenUsage"] {
                if let Some(obj) = meta.get(key) {
                    check(obj);
                }
            }
        }
    }

    if input_tokens.is_some() || output_tokens.is_some() || context_tokens.is_some() {
        Some((input_tokens, output_tokens, context_tokens))
    } else {
        None
    }
}

/// Compute compaction-aware context usage breakdown from a Muse `chat.history` event slice.
pub fn compute_context_from_history(
    events: &[Value],
    window_size: u64,
) -> ContextCategoryBreakdown {
    let mut breakdown = ContextCategoryBreakdown::new(window_size);

    for ev in events {
        let payload = ev.get("payload").unwrap_or(ev);
        let ev_name = ev
            .get("event_name")
            .or_else(|| ev.get("event"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();

        if is_compaction_event(ev) {
            let summary = event_text_ref(ev);
            let summary_opt = if summary.trim().is_empty() {
                None
            } else {
                Some(summary)
            };
            breakdown.record_compaction(summary_opt);
            continue;
        }

        if ev_name.eq_ignore_ascii_case("delta.presentation") {
            let kind = payload
                .get("kind")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .trim();
            if kind.eq_ignore_ascii_case("browser_task") {
                continue;
            }
            let res = if resources_maybe_present(ev) {
                parse_resources(ev)
            } else {
                Vec::new()
            };
            let imgs = res
                .iter()
                .filter(|r| {
                    r.get("kind").and_then(|v| v.as_str()) == Some("image")
                        || r.get("mime_type")
                            .and_then(|v| v.as_str())
                            .is_some_and(|m| m.starts_with("image/"))
                })
                .count() as u64;
            if imgs > 0 {
                breakdown.record_images(imgs);
            }
            continue;
        }

        let role = ev
            .get("role")
            .or_else(|| payload.get("role"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        let text = event_text_ref(ev);

        if ev_name.eq_ignore_ascii_case("message.user") || role.eq_ignore_ascii_case("user") {
            breakdown.record_user_message(text);
        } else if ev_name.eq_ignore_ascii_case("message.assistant")
            || role.eq_ignore_ascii_case("assistant")
        {
            if is_commentary_payload(payload) {
                breakdown.record_thought_text(text);
            } else {
                breakdown.record_assistant_text(text);
            }
            let res = if resources_maybe_present(ev) {
                parse_resources(ev)
            } else {
                Vec::new()
            };
            let imgs = res
                .iter()
                .filter(|r| {
                    r.get("kind").and_then(|v| v.as_str()) == Some("image")
                        || r.get("mime_type")
                            .and_then(|v| v.as_str())
                            .is_some_and(|m| m.starts_with("image/"))
                })
                .count() as u64;
            if imgs > 0 {
                breakdown.record_images(imgs);
            }
        }

        if let Some((in_tok, out_tok, ctx_tok)) = extract_upstream_token_usage(ev) {
            if let Some(used) = ctx_tok.or_else(|| match (in_tok, out_tok) {
                (Some(i), Some(o)) => Some(i.saturating_add(o)),
                (Some(i), None) => Some(i),
                _ => None,
            }) {
                breakdown.record_upstream_used(used);
            }
        }
    }

    breakdown
}
