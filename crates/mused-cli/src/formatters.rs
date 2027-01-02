//! Strictly plain-text formatters and redacted JSON serializer for the `mused` CLI.
//!
//! Zero TUI widgets, zero ANSI escape sequences, zero Unicode progress-bar art.

use chrono::{DateTime, Utc};
use mused_core::{
    extract_widget_choices, format_reset_countdown, format_size, has_sensitive_keys,
    redact_sensitive, redact_sensitive_in_place, replace_widget_tokens,
};
use serde_json::Value;

/// Serialize `data` as indented UTF-8 JSON with credential-like keys redacted.
pub fn format_json(data: &Value) -> String {
    // Most payloads carry no credential-like keys: serialize the borrowed
    // tree directly instead of cloning it just to redact nothing.
    if !has_sensitive_keys(data) {
        return serde_json::to_string_pretty(data).unwrap_or_else(|_| "{}".to_string());
    }
    let redacted = redact_sensitive(data);
    serde_json::to_string_pretty(&redacted).unwrap_or_else(|_| "{}".to_string())
}

/// Owned form of [`format_json`]: redacts in place, never clones the tree.
pub fn format_json_owned(mut data: Value) -> String {
    redact_sensitive_in_place(&mut data);
    serde_json::to_string_pretty(&data).unwrap_or_else(|_| "{}".to_string())
}

/// Render a strictly plain-ASCII progress bar (`0%` to `100%`), e.g. `[=====>    ]  50%`.
pub fn render_ascii_progress_bar(percent: u8, width: usize, label: Option<&str>) -> String {
    let pct = percent.min(100);
    let w = width.max(1);
    let filled = ((pct as usize) * w) / 100;
    let bar = if filled == 0 {
        " ".repeat(w)
    } else if filled >= w {
        "=".repeat(w)
    } else {
        format!("{}>{}", "=".repeat(filled - 1), " ".repeat(w - filled))
    };
    match label.map(str::trim).filter(|s| !s.is_empty()) {
        Some(lbl) => format!("{lbl} [{bar}] {pct:>3}%"),
        None => format!("[{bar}] {pct:>3}%"),
    }
}

fn format_kv(rows: &[(&str, String)]) -> String {
    let filtered: Vec<(&str, &str)> = rows
        .iter()
        .filter(|(_, v)| !v.is_empty())
        .map(|(k, v)| (*k, v.as_str()))
        .collect();
    if filtered.is_empty() {
        return String::new();
    }
    let width = filtered.iter().map(|(k, _)| k.len() + 1).max().unwrap_or(0);
    filtered
        .into_iter()
        .map(|(k, v)| {
            let label = format!("{k}:");
            format!("{label:<width$} {v}")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn format_kv_owned(rows: &[(String, String)]) -> String {
    let refs: Vec<(&str, String)> = rows.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
    format_kv(&refs)
}

fn format_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (idx, cell) in row.iter().enumerate() {
            if idx < widths.len() {
                widths[idx] = widths[idx].max(cell.len());
            }
        }
    }
    let mut lines = Vec::with_capacity(rows.len() + 1);
    let header_line = headers
        .iter()
        .enumerate()
        .map(|(i, h)| format!("{h:<w$}", w = widths[i]))
        .collect::<Vec<_>>()
        .join("  ");
    lines.push(header_line.trim_end().to_string());

    for row in rows {
        let row_line = (0..headers.len())
            .map(|i| {
                let cell = row.get(i).map(String::as_str).unwrap_or("");
                format!("{cell:<w$}", w = widths[i])
            })
            .collect::<Vec<_>>()
            .join("  ");
        lines.push(row_line.trim_end().to_string());
    }
    lines.join("\n")
}

fn val_str(v: Option<&Value>) -> String {
    match v {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        _ => String::new(),
    }
}

fn extract_reset_date(
    status_subtitle: Option<&Value>,
    resets_at: Option<&Value>,
) -> Option<String> {
    if let Some(sub) = status_subtitle.and_then(|v| v.as_str()) {
        if let Some(idx) = sub.find(" on ") {
            let candidate = sub[idx + 4..].trim().trim_end_matches('.');
            if !candidate.is_empty() {
                return Some(candidate.to_string());
            }
        }
    }
    if let Some(mut ts) = resets_at.and_then(|v| v.as_f64()) {
        if ts > 1e12 {
            ts /= 1000.0;
        }
        let secs = ts as i64;
        if let Some(dt) = DateTime::<Utc>::from_timestamp(secs, 0) {
            return Some(format!("{} {}", dt.format("%b"), dt.format("%-d")));
        }
    }
    None
}

fn plan_display(data: &Value) -> String {
    let tier_name = data
        .get("tier")
        .and_then(|t| t.get("name"))
        .and_then(|v| v.as_str());
    let plan_name = data
        .get("plan_name")
        .and_then(|v| v.as_str())
        .or(tier_name)
        .or_else(|| data.get("subscription_type").and_then(|v| v.as_str()))
        .unwrap_or("Unknown");
    if let Some(sub_type) = data.get("subscription_type").and_then(|v| v.as_str()) {
        if !sub_type.trim().eq_ignore_ascii_case(plan_name.trim()) {
            return format!("{plan_name} ({sub_type})");
        }
    }
    plan_name.to_string()
}

fn usage_detail_display(data: &Value) -> String {
    let usage = data.get("usage").and_then(|v| v.as_object());
    let value_label = data
        .get("usage_row_value_label")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let mut base = if let Some(lbl) = value_label {
        lbl.to_string()
    } else if let Some(pct) = usage
        .and_then(|u| u.get("percent_used"))
        .filter(|v| !v.is_null())
    {
        format!("{}% used", val_str(Some(pct)))
    } else if let Some(state) = usage
        .and_then(|u| u.get("state"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        state.to_string()
    } else {
        "Unknown".to_string()
    };

    if let Some(qs) = usage
        .and_then(|u| u.get("quota_status"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        base = format!("{base} ({qs})");
    }

    let resets_at = usage.and_then(|u| u.get("resets_at"));
    let resets_in = usage
        .and_then(|u| u.get("resets_in"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            resets_at
                .and_then(|v| v.as_f64())
                .and_then(|ts| format_reset_countdown(Some(ts), Utc::now()))
        });

    let status_subtitle = data.get("status_subtitle");
    if let Some(ri) = resets_in {
        if let Some(date_hint) = extract_reset_date(status_subtitle, resets_at) {
            base = format!("{base} - resets in {ri} ({date_hint})");
        } else {
            base = format!("{base} - resets in {ri}");
        }
    } else if let Some(sub) = status_subtitle
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        base = format!("{base} - {sub}");
    }

    base
}

fn topup_display(data: &Value) -> Option<(String, String)> {
    let topup = data.get("topup").and_then(|v| v.as_object())?;
    let label = topup
        .get("label")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("Additional tokens")
        .to_string();
    if let Some(vl) = topup
        .get("value_label")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some((label, vl.to_string()));
    }
    let balance = topup.get("balance").filter(|v| !v.is_null());
    let total = topup.get("total").filter(|v| !v.is_null());
    match (balance, total) {
        (Some(b), Some(t)) => Some((
            label,
            format!("{} / {} remaining", val_str(Some(b)), val_str(Some(t))),
        )),
        (Some(b), None) => Some((label, format!("{} remaining", val_str(Some(b))))),
        _ => None,
    }
}

fn format_disk_display(data: &Value) -> Option<String> {
    if let Some(disk_val) = data.get("disk").filter(|v| v.is_object()) {
        if let Ok(disk) = serde_json::from_value::<mused_core::DiskInfo>(disk_val.clone()) {
            return Some(disk.format_summary());
        }
    }
    data.get("health")
        .and_then(mused_core::extract_disk_info)
        .map(|d| d.format_summary())
}

fn format_activity_display(data: &Value) -> Option<String> {
    if let Some(act_val) = data.get("activity").filter(|v| v.is_object()) {
        if let Ok(act) = serde_json::from_value::<mused_core::VmActivitySummary>(act_val.clone()) {
            return Some(act.format_short_summary());
        }
    }
    data.get("health")
        .and_then(mused_core::extract_vm_activity)
        .map(|a| a.format_short_summary())
}

pub fn format_activity_text(data: &Value) -> String {
    let Ok(snap) = serde_json::from_value::<mused_core::ActivitySnapshot>(data.clone()) else {
        return format_generic_text(data);
    };

    let mut sections: Vec<String> = Vec::new();
    let mut header_rows: Vec<(&str, String)> = Vec::new();
    if let Some(ref vm_id) = snap.vm_id {
        header_rows.push(("VM ID", vm_id.clone()));
    }
    header_rows.push(("VM status", snap.vm_status.clone()));
    header_rows.push(("Activity", snap.summary.format_short_summary()));

    let mut budget_parts = Vec::new();
    if let Some(ref c) = snap.summary.cron_runs {
        budget_parts.push(format!("cron {}/{}", c.in_flight, c.limit));
    }
    if let Some(ref h) = snap.summary.hook_polls {
        budget_parts.push(format!("hooks {}/{}", h.in_flight, h.limit));
    }
    if let Some(ref m) = snap.summary.maintenance_runs {
        budget_parts.push(format!("maintenance {}/{}", m.in_flight, m.limit));
    }
    if !budget_parts.is_empty() {
        header_rows.push(("Background", budget_parts.join(" | ")));
    }
    if let Some(ref disk) = snap.disk {
        header_rows.push(("Cloud disk", disk.format_summary()));
    }
    header_rows.push(("Checked at", snap.checked_at.clone()));
    sections.push(format_kv(&header_rows));

    if !snap.active_threads.is_empty() {
        let mut lines = vec![format!("Active chats ({}):", snap.active_threads.len())];
        for t in &snap.active_threads {
            lines.push(format!("  - [{}] {} ({})", t.status, t.title, t.session_id));
        }
        sections.push(lines.join("\n"));
    }

    if !snap.subagents.is_empty() {
        let mut lines = vec![format!("Subagents ({}):", snap.subagents.len())];
        for s in &snap.subagents {
            match &s.detail {
                Some(d) => lines.push(format!("  - [{}] {} — {}", s.status, s.name, d)),
                None => lines.push(format!("  - [{}] {}", s.status, s.name)),
            }
        }
        sections.push(lines.join("\n"));
    }

    if !snap.recent_threads.is_empty() {
        let mut lines = vec![format!("Recent chats ({}):", snap.recent_threads.len())];
        for t in &snap.recent_threads {
            lines.push(format!("  - [{}] {} ({})", t.status, t.title, t.session_id));
        }
        sections.push(lines.join("\n"));
    }

    if !snap.scheduled_jobs.is_empty() {
        let mut lines = vec![format!("Scheduled jobs ({}):", snap.scheduled_jobs.len())];
        for j in &snap.scheduled_jobs {
            let state = if j.enabled { "enabled" } else { "paused" };
            let next = j
                .next_run_in
                .as_deref()
                .map(|n| format!(" — next in {n}"))
                .unwrap_or_default();
            lines.push(format!(
                "  - [{}] {} ({}){}",
                state, j.name, j.schedule, next
            ));
        }
        sections.push(lines.join("\n"));
    }

    sections.join("\n\n")
}

pub fn format_usage_text(data: &Value) -> String {
    let usage_label = data
        .get("usage_row_label")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("Usage")
        .to_string();
    let mut rows = vec![
        ("Plan".to_string(), plan_display(data)),
        (usage_label, usage_detail_display(data)),
    ];
    if let Some(topup_row) = topup_display(data) {
        rows.push(topup_row);
    }
    if let Some(disk_line) = format_disk_display(data) {
        rows.push(("Cloud disk".to_string(), disk_line));
    }
    format_kv_owned(&rows)
}

pub fn format_usage_summary_line(data: &Value) -> String {
    let mut parts = vec![plan_display(data), usage_detail_display(data)];
    if let Some((k, v)) = topup_display(data) {
        parts.push(format!("{k}: {v}"));
    }
    parts.join(" | ")
}

fn format_identity(identity: Option<&Value>) -> String {
    match identity {
        Some(Value::Object(obj)) => {
            let name = obj
                .get("name")
                .or_else(|| obj.get("display_name"))
                .or_else(|| obj.get("username"))
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            let email = obj
                .get("email")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty());
            match (name, email) {
                (Some(n), Some(e)) => format!("{n} <{e}>"),
                (Some(n), None) => n.to_string(),
                (None, Some(e)) => e.to_string(),
                (None, None) => obj
                    .get("id")
                    .or_else(|| obj.get("user_id"))
                    .map(|v| val_str(Some(v)))
                    .unwrap_or_default(),
            }
        }
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

pub fn format_doctor_text(data: &Value) -> String {
    let authenticated = data
        .get("authenticated")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let auth_error = data
        .get("auth_error")
        .and_then(|v| v.as_str())
        .unwrap_or("not authenticated");
    let auth_text = if authenticated {
        "OK".to_string()
    } else {
        format!("FAILED ({auth_error})")
    };

    let cookies_path = val_str(data.get("cookies_path"));
    let vm_status = data
        .get("vm_status")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    let vm_status_text = match data.get("vm_error").and_then(|v| v.as_str()) {
        Some(err) if !err.is_empty() => format!("{vm_status} ({err})"),
        _ => vm_status.to_string(),
    };

    let mut rows: Vec<(&str, String)> = vec![("Auth", auth_text), ("Cookies", cookies_path)];
    if let Some(vm_id) = data
        .get("vm_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        rows.push(("VM ID", vm_id.to_string()));
    }
    rows.push(("VM status", vm_status_text));

    let identity_text = format_identity(data.get("identity"));
    if !identity_text.is_empty() {
        rows.push(("Identity", identity_text));
    }

    if let Some(tc) = data.get("thread_count").and_then(|v| v.as_u64()) {
        rows.push(("Active threads", tc.to_string()));
    }

    if let Some(disk_line) = format_disk_display(data) {
        rows.push(("Cloud disk", disk_line));
    }

    if let Some(activity_line) = format_activity_display(data) {
        rows.push(("Activity", activity_line));
    }

    if let Some(usage) = data.get("usage").filter(|v| v.is_object()) {
        rows.push(("Usage", format_usage_summary_line(usage)));
    } else if let Some(uerr) = data
        .get("usage_error")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        rows.push(("Usage", format!("unavailable ({uerr})")));
    }

    format_kv(&rows)
}

pub fn format_login_text(data: &Value) -> String {
    let header = match data
        .get("vm_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        Some(vm_id) => format!("Authenticated (vm: {vm_id})"),
        None => "Authenticated".to_string(),
    };
    let cookies_path = data
        .get("cookies_path")
        .or_else(|| data.get("auth_file"))
        .map(|v| val_str(Some(v)))
        .unwrap_or_default();
    let mut rows: Vec<(&str, String)> = vec![
        ("Status", header),
        (
            "Method",
            data.get("method")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string(),
        ),
        ("Cookies", cookies_path),
    ];
    if let Some(cc) = data.get("cookie_count").and_then(|v| v.as_u64()) {
        rows.push(("Saved cookies", cc.to_string()));
    }
    if data.get("verified").and_then(|v| v.as_bool()) == Some(false) {
        rows.push(("Verification", "skipped (--no-verify)".to_string()));
    }
    format_kv(&rows)
}

pub fn format_refresh_text(data: &Value) -> String {
    let persisted = data
        .get("persisted")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let refreshed = data
        .get("refreshed")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let status = if persisted {
        "Refreshed and saved to disk"
    } else if refreshed {
        "Valid (session cookies unchanged)"
    } else {
        "Valid (no new Set-Cookie returned)"
    };
    let cookies_path = data
        .get("auth_file")
        .map(|v| val_str(Some(v)))
        .unwrap_or_default();
    let mut rows: Vec<(&str, String)> =
        vec![("Status", status.to_string()), ("Cookies", cookies_path)];
    if let Some(arr) = data.get("updated_cookies").and_then(|v| v.as_array()) {
        let names: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
        if !names.is_empty() {
            rows.push(("Rotated", names.join(", ")));
        }
    }
    if let Some(exp) = data
        .get("expires_at")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        let label = match data.get("expires_in_days").and_then(|v| v.as_f64()) {
            Some(days) => format!("{exp} ({days:.1}d remaining)"),
            None => exp.to_string(),
        };
        rows.push(("Expires", label));
    }
    format_kv(&rows)
}

pub fn format_logout_text(data: &Value) -> String {
    let cookies_path = data
        .get("cookies_path")
        .or_else(|| data.get("auth_file"))
        .map(|v| val_str(Some(v)))
        .unwrap_or_default();
    let mut lines = Vec::new();
    if data.get("removed").and_then(|v| v.as_bool()) == Some(true) {
        lines.push(format!("Removed saved Muse session: {cookies_path}"));
    } else {
        lines.push(format!("No saved Muse session found at: {cookies_path}"));
    }
    if data.get("removed_backup").and_then(|v| v.as_bool()) == Some(true) {
        lines.push(format!("Removed backup cookies file: {cookies_path}.bak"));
    }
    lines.join("\n")
}

pub fn format_wake_text(data: &Value) -> String {
    let ready = data.get("ready").and_then(|v| v.as_bool()).unwrap_or(false);
    let wake_req = data
        .get("wake_requested")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    format_kv(&[
        (
            "VM ID",
            data.get("vm_id")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string(),
        ),
        (
            "Wake requested",
            if wake_req { "yes" } else { "no" }.to_string(),
        ),
        ("Status", if ready { "ready" } else { "waking" }.to_string()),
    ])
}

pub fn format_update_text(data: &Value) -> String {
    let mut rows: Vec<(&str, String)> = vec![
        ("Current version", val_str(data.get("current_version"))),
        ("Latest version", val_str(data.get("latest_version"))),
        (
            "Channel",
            data.get("channel")
                .and_then(|v| v.as_str())
                .unwrap_or("stable")
                .to_string(),
        ),
        (
            "Install method",
            data.get("install_method")
                .or_else(|| data.get("install_kind"))
                .map(|v| val_str(Some(v)))
                .unwrap_or_else(|| "unknown".to_string()),
        ),
        ("Status", val_str(data.get("status"))),
    ];
    if let Some(url) = data
        .get("release_url")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        rows.push(("Release", url.to_string()));
    }
    if let Some(msg) = data
        .get("message")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        rows.push(("Message", msg.to_string()));
    }
    format_kv(&rows)
}

pub fn format_threads_text(threads: &[Value]) -> String {
    if threads.is_empty() {
        return "No threads found.".to_string();
    }
    let mut rows = Vec::with_capacity(threads.len());
    for item in threads {
        let sid = item
            .get("session_id")
            .or_else(|| item.get("id"))
            .map(|v| val_str(Some(v)))
            .unwrap_or_default();
        let title = item
            .get("title")
            .or_else(|| item.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("(untitled)")
            .replace('\n', " ");
        let mut flags = Vec::new();
        if item.get("pinned").and_then(|v| v.as_bool()) == Some(true)
            || item.get("is_pinned").and_then(|v| v.as_bool()) == Some(true)
        {
            flags.push("pinned");
        }
        if item.get("archived").and_then(|v| v.as_bool()) == Some(true)
            || item.get("is_archived").and_then(|v| v.as_bool()) == Some(true)
            || item
                .get("status")
                .and_then(|v| v.as_str())
                .is_some_and(|s| s.eq_ignore_ascii_case("archived"))
        {
            flags.push("archived");
        }
        let state = if flags.is_empty() {
            "active".to_string()
        } else {
            flags.join(",")
        };
        rows.push(vec![sid, title, state]);
    }
    format_table(&["ID", "TITLE", "STATE"], &rows)
}

pub fn format_send_text(data: &Value) -> String {
    let status = data.get("status").and_then(|v| v.as_str()).unwrap_or("");
    if status == "completed" {
        let mut lines = Vec::new();
        if let Some(text) = data
            .get("text")
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            lines.push(text.to_string());
        }
        if let Some(resources) = data
            .get("resources")
            .and_then(|v| v.as_array())
            .filter(|a| !a.is_empty())
        {
            if !lines.is_empty() {
                lines.push(String::new());
            }
            lines.push("Attachments:".to_string());
            for res in resources {
                let loc = res
                    .get("local_path")
                    .or_else(|| res.get("path"))
                    .or_else(|| res.get("remote_path"))
                    .map(|v| val_str(Some(v)))
                    .unwrap_or_else(|| res.to_string());
                lines.push(format!("  - {loc}"));
            }
        }
        if lines.is_empty() {
            lines.push("(empty reply)".to_string());
        }
        return lines.join("\n");
    }

    let mut rows: Vec<(&str, String)> = vec![(
        "Status",
        if status.is_empty() {
            "still_running".to_string()
        } else {
            status.to_string()
        },
    )];
    if let Some(sid) = data
        .get("session_id")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        rows.push(("Thread", sid.to_string()));
    }
    if let Some(b) = data.get("baseline").and_then(|v| v.as_i64()) {
        rows.push(("Baseline", b.to_string()));
    }
    if let Some(c) = data
        .get("last_commentary")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        rows.push(("Last update", c.to_string()));
    }
    if let Some(p) = data
        .get("partial_text")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        rows.push(("Partial text", p.to_string()));
    }
    format_kv(&rows)
}

fn extract_event_role(event: &Value) -> String {
    for key in ["role", "sender", "author"] {
        if let Some(s) = event
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return s.to_string();
        }
    }
    if let Some(payload) = event.get("payload") {
        for key in ["role", "sender", "author"] {
            if let Some(s) = payload
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return s.to_string();
            }
        }
    }
    if let Some(t) = event
        .get("type")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return t.to_string();
    }
    "event".to_string()
}

fn extract_event_text(event: &Value) -> String {
    for key in ["text", "content", "message"] {
        if let Some(s) = event
            .get(key)
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return s.to_string();
        }
    }
    if let Some(payload) = event.get("payload") {
        for key in ["text", "content", "message"] {
            if let Some(s) = payload
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return s.to_string();
            }
        }
        if let Some(parts) = payload.get("parts").and_then(|v| v.as_array()) {
            let chunks: Vec<String> = parts
                .iter()
                .filter_map(|p| {
                    p.as_str()
                        .or_else(|| p.get("text").and_then(|v| v.as_str()))
                        .or_else(|| p.get("content").and_then(|v| v.as_str()))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .collect();
            if !chunks.is_empty() {
                return chunks.join("\n");
            }
        }
    }
    String::new()
}

pub fn format_history_text(events: &[Value]) -> String {
    if events.is_empty() {
        return "No messages found.".to_string();
    }
    events
        .iter()
        .map(|ev| {
            let role = extract_event_role(ev);
            let mut text = extract_event_text(ev);
            if role != "user" {
                text = replace_widget_tokens(&text, &extract_widget_choices(ev));
            }
            let prefix = match ev.get("seq").and_then(|v| v.as_i64()) {
                Some(seq) => format!("[{seq}] {role}"),
                None => role,
            };
            if text.is_empty() {
                format!("{prefix}: (no text)")
            } else {
                format!("{prefix}: {text}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn extract_items<'a>(data: &'a Value, keys: &[&str]) -> Option<&'a [Value]> {
    if let Some(arr) = data.as_array() {
        return Some(arr.as_slice());
    }
    if let Some(obj) = data.as_object() {
        for key in keys {
            if let Some(arr) = obj.get(*key).and_then(|v| v.as_array()) {
                return Some(arr.as_slice());
            }
        }
    }
    None
}

pub fn format_memory_text(data: &Value) -> String {
    if let Some(s) = data.as_str() {
        return s.to_string();
    }
    if let Some(items) = extract_items(data, &["results", "matches", "items", "entries"]) {
        if items.is_empty() {
            return "No memory entries found.".to_string();
        }
        return items
            .iter()
            .map(|entry| {
                if let Some(obj) = entry.as_object() {
                    let path = obj
                        .get("path")
                        .or_else(|| obj.get("id"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("(entry)");
                    let header = match obj.get("score").and_then(|v| v.as_f64()) {
                        Some(sc) => format!("{path} (score: {sc:.2})"),
                        None => path.to_string(),
                    };
                    let snippet = obj
                        .get("snippet")
                        .or_else(|| obj.get("content"))
                        .or_else(|| obj.get("text"))
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .unwrap_or("");
                    if snippet.is_empty() {
                        format!("- {header}")
                    } else {
                        format!("- {header}: {snippet}")
                    }
                } else {
                    format!("- {entry}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
    }
    if let Some(content) = data
        .get("content")
        .or_else(|| data.get("text"))
        .and_then(|v| v.as_str())
    {
        if let Some(path) = data.get("path").and_then(|v| v.as_str()) {
            return format!("Path: {path}\n\n{}", content.trim_end());
        }
        return content.trim_end().to_string();
    }
    format_generic_text(data)
}

pub fn format_tasks_text(data: &Value) -> String {
    let Some(items) = extract_items(data, &["schedules", "tasks", "jobs", "items"]) else {
        return format_generic_text(data);
    };
    if items.is_empty() {
        return "No scheduled tasks found.".to_string();
    }
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|item| {
            let job_id = val_str(item.get("job_id").or_else(|| item.get("id")));
            let name = item
                .get("name")
                .or_else(|| item.get("title"))
                .and_then(|v| v.as_str())
                .unwrap_or("(unnamed)")
                .to_string();
            let sched = val_str(item.get("schedule").or_else(|| item.get("cron")));
            let state = match item.get("enabled").and_then(|v| v.as_bool()) {
                Some(true) => "enabled".to_string(),
                Some(false) => "disabled".to_string(),
                None => val_str(item.get("status")),
            };
            vec![job_id, name, sched, state]
        })
        .collect();
    format_table(&["JOB ID", "NAME", "SCHEDULE", "STATE"], &rows)
}

pub fn format_task_runs_text(data: &Value) -> String {
    let Some(items) = extract_items(data, &["runs", "items"]) else {
        return format_generic_text(data);
    };
    if items.is_empty() {
        return "No task runs found.".to_string();
    }
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|item| {
            vec![
                val_str(item.get("run_id").or_else(|| item.get("id"))),
                val_str(item.get("job_id")),
                val_str(item.get("status")),
                val_str(item.get("started_at").or_else(|| item.get("created_at"))),
            ]
        })
        .collect();
    format_table(&["RUN ID", "JOB ID", "STATUS", "STARTED"], &rows)
}

pub fn format_permissions_text(data: &Value, mode: &str) -> String {
    if mode == "approvals" {
        let Some(items) = extract_items(data, &["approvals", "history", "items"]) else {
            return format_generic_text(data);
        };
        if items.is_empty() {
            return "No egress approvals found.".to_string();
        }
        let rows: Vec<Vec<String>> = items
            .iter()
            .map(|item| {
                let aid = val_str(item.get("approval_id").or_else(|| item.get("id")));
                let domain = val_str(
                    item.get("domain")
                        .or_else(|| item.get("host"))
                        .or_else(|| item.get("target")),
                );
                let status = item
                    .get("status")
                    .or_else(|| item.get("decision"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("pending")
                    .to_string();
                vec![aid, domain, status]
            })
            .collect();
        return format_table(&["APPROVAL ID", "TARGET", "STATUS"], &rows);
    }

    let Some(items) = extract_items(data, &["permissions", "rules", "items"]) else {
        return format_generic_text(data);
    };
    if items.is_empty() {
        return "No egress permission rules found.".to_string();
    }
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|item| {
            vec![
                val_str(item.get("rule_id").or_else(|| item.get("id"))),
                val_str(
                    item.get("domain")
                        .or_else(|| item.get("host"))
                        .or_else(|| item.get("pattern")),
                ),
                val_str(item.get("action").or_else(|| item.get("decision"))),
                val_str(item.get("scope")),
            ]
        })
        .collect();
    format_table(&["RULE ID", "DOMAIN", "ACTION", "SCOPE"], &rows)
}

pub fn format_files_text(data: &Value) -> String {
    let Some(items) = extract_items(data, &["entries", "files", "items"]) else {
        return format_generic_text(data);
    };
    if items.is_empty() {
        return "Directory is empty.".to_string();
    }
    let rows: Vec<Vec<String>> = items
        .iter()
        .map(|item| {
            let kind = item
                .get("type")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| {
                    if item.get("is_dir").and_then(|v| v.as_bool()) == Some(true) {
                        "dir".to_string()
                    } else {
                        "file".to_string()
                    }
                });
            let size_str = if kind == "dir" {
                "-".to_string()
            } else {
                item.get("size")
                    .and_then(|v| v.as_u64())
                    .map(format_size)
                    .unwrap_or_else(|| "-".to_string())
            };
            let name = val_str(item.get("path").or_else(|| item.get("name")));
            vec![kind, size_str, name]
        })
        .collect();
    format_table(&["TYPE", "SIZE", "PATH"], &rows)
}

pub fn format_transfer_text(data: &Value, action: &str) -> String {
    let mut rows: Vec<(&str, String)> = vec![
        ("Action", action.to_string()),
        ("Local path", val_str(data.get("local_path"))),
        ("Remote path", val_str(data.get("remote_path"))),
    ];
    if let Some(sz) = data.get("size_bytes").and_then(|v| v.as_u64()) {
        rows.push(("Size", format_size(sz)));
    }
    format_kv(&rows)
}

pub fn format_config_text(data: &Value) -> String {
    let mut rows: Vec<(String, String)> = Vec::new();
    if let Some(model) = data.get("model") {
        if let Some(obj) = model.as_object() {
            for key in [
                "model",
                "thought_level",
                "reasoning_effort",
                "default_model",
            ] {
                if let Some(val) = obj.get(key).filter(|v| !v.is_null()) {
                    let mut label = key.replace('_', " ");
                    if let Some(first) = label.get_mut(0..1) {
                        first.make_ascii_uppercase();
                    }
                    rows.push((label, val_str(Some(val))));
                }
            }
        } else if !model.is_null() {
            rows.push(("Model".to_string(), val_str(Some(model))));
        }
    }
    if let Some(cfg) = data.get("config").and_then(|v| v.as_object()) {
        let mut keys: Vec<&String> = cfg.keys().collect();
        keys.sort();
        for key in keys {
            let val = &cfg[key];
            if val.is_null() {
                continue;
            }
            let rendered = if val.is_object() || val.is_array() {
                serde_json::to_string(val).unwrap_or_default()
            } else {
                val_str(Some(val))
            };
            rows.push((format!("config.{key}"), rendered));
        }
    }
    if rows.is_empty() {
        return format_generic_text(data);
    }
    format_kv_owned(&rows)
}

pub fn format_skills_text(data: &Value) -> String {
    if let Some(skills) = data.get("skills").and_then(|v| v.as_array()) {
        if skills.is_empty() {
            return "No local skills found.".to_string();
        }
        let rows: Vec<Vec<String>> = skills
            .iter()
            .map(|s| vec![val_str(s.get("name")), val_str(s.get("path"))])
            .collect();
        return format_table(&["SKILL", "PATH"], &rows);
    }

    let synced: Vec<String> = data
        .get("synced")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().map(|v| val_str(Some(v))).collect())
        .unwrap_or_default();
    let missing: Vec<String> = data
        .get("missing")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().map(|v| val_str(Some(v))).collect())
        .unwrap_or_default();
    let errors_len = data
        .get("errors")
        .and_then(|v| v.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    let bytes = data
        .get("bytes_uploaded")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let count = |key: &str| {
        data.get(key)
            .and_then(|v| v.as_u64())
            .unwrap_or(0)
            .to_string()
    };

    let mut rows: Vec<(&str, String)> = vec![
        ("Remote root", val_str(data.get("remote_root"))),
        (
            "Synced skills",
            if synced.is_empty() {
                "none".to_string()
            } else {
                synced.join(", ")
            },
        ),
        ("Files uploaded", count("files_uploaded")),
        ("Files deleted", count("files_deleted")),
        ("Files unchanged", count("files_unchanged")),
        ("Bytes uploaded", format_size(bytes)),
    ];
    if !missing.is_empty() {
        rows.push(("Missing skills", missing.join(", ")));
    }
    if errors_len > 0 {
        rows.push(("Errors", errors_len.to_string()));
    }
    format_kv(&rows)
}

pub fn format_push_cwd_dry_run_text(data: &Value) -> String {
    let files = data
        .get("files")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let total_bytes = data
        .get("total_bytes")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let header = format_kv(&[
        ("Workspace", val_str(data.get("cwd"))),
        (
            "Files",
            data.get("total_files")
                .and_then(|v| v.as_u64())
                .unwrap_or(files.len() as u64)
                .to_string(),
        ),
        ("Total size", format_size(total_bytes)),
    ]);
    let mut lines = vec![
        "Dry run: no files were uploaded.".to_string(),
        header,
        String::new(),
        "Files that would be uploaded:".to_string(),
    ];
    if files.is_empty() {
        lines.push("  (none)".to_string());
    } else {
        for item in &files {
            let p = val_str(item.get("path"));
            let sz = item.get("size").and_then(|v| v.as_u64()).unwrap_or(0);
            lines.push(format!("  {p}  ({})", format_size(sz)));
        }
    }
    lines.join("\n")
}

pub fn format_push_cwd_text(data: &Value) -> String {
    let uploaded = data
        .get("uploaded")
        .and_then(|v| v.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    let deleted = data
        .get("deleted")
        .and_then(|v| v.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    let errors = data
        .get("errors")
        .and_then(|v| v.as_array())
        .map(|a| a.len())
        .unwrap_or(0);
    let bytes = data
        .get("bytes_uploaded")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let mut rows: Vec<(&str, String)> = vec![
        ("Workspace", val_str(data.get("cwd"))),
        ("Remote root", val_str(data.get("remote_root"))),
        (
            "Total files",
            data.get("total_files")
                .and_then(|v| v.as_u64())
                .unwrap_or(0)
                .to_string(),
        ),
        ("Uploaded", uploaded.to_string()),
        ("Deleted", deleted.to_string()),
        (
            "Unchanged",
            data.get("unchanged")
                .and_then(|v| v.as_u64())
                .unwrap_or(0)
                .to_string(),
        ),
        ("Bytes uploaded", format_size(bytes)),
    ];
    if errors > 0 {
        rows.push(("Errors", errors.to_string()));
    }
    format_kv(&rows)
}

pub fn format_generic_text(data: &Value) -> String {
    match data {
        Value::Null => "OK".to_string(),
        Value::String(s) => s.clone(),
        Value::Object(obj) => {
            let rows: Vec<(String, String)> = obj
                .iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| {
                    let rendered = if v.is_object() || v.is_array() {
                        serde_json::to_string(v).unwrap_or_default()
                    } else {
                        val_str(Some(v))
                    };
                    (k.clone(), rendered)
                })
                .collect();
            if rows.is_empty() {
                "OK".to_string()
            } else {
                format_kv_owned(&rows)
            }
        }
        Value::Array(arr) => {
            if arr.is_empty() {
                "(empty)".to_string()
            } else {
                arr.iter()
                    .map(|v| v.to_string())
                    .collect::<Vec<_>>()
                    .join("\n")
            }
        }
        other => other.to_string(),
    }
}

#[cfg(test)]
mod format_json_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn borrowed_and_owned_json_are_identical_and_redacted() {
        for value in [
            json!({"ok": true, "skills": [{"name": "a", "path": "/x"}]}),
            json!({"access_token": "secret", "nested": [{"cookie": "c"}], "safe": 1}),
        ] {
            let borrowed = format_json(&value);
            let owned = format_json_owned(value.clone());
            assert_eq!(borrowed, owned);
            assert!(!borrowed.contains("secret"));
            assert!(!borrowed.contains("\"c\""));
        }
    }
}

#[cfg(test)]
mod skills_sync_text_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn sync_shows_deleted_and_unchanged_files() {
        let text = format_skills_text(&json!({
            "ok": true,
            "synced": ["alpha", "beta"],
            "missing": [],
            "files_uploaded": 1,
            "files_unchanged": 4,
            "files_deleted": 2,
            "bytes_uploaded": 10,
            "errors": [],
            "remote_root": "workspace/custom-skills",
        }));
        let value = |label: &str| {
            text.lines()
                .find(|line| line.trim_start().starts_with(label))
                .and_then(|line| line.split_whitespace().last())
                .map(str::to_string)
        };
        assert_eq!(value("Files uploaded").as_deref(), Some("1"), "{text}");
        assert_eq!(value("Files deleted").as_deref(), Some("2"), "{text}");
        assert_eq!(value("Files unchanged").as_deref(), Some("4"), "{text}");
    }
}

#[cfg(test)]
mod history_text_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn history_shows_choices_as_a_list() {
        let text = format_history_text(&[
            json!({
                "seq": 7,
                "event_name": "message.assistant",
                "payload": {
                    "role": "assistant",
                    "content": "Which drink?\n\n[[hatch_widget:widget-0123456789ab]]",
                    "widgets": [{
                        "widget_id": "widget-0123456789ab",
                        "kind": "option",
                        "data": { "options": ["Tea", "Coffee"] }
                    }]
                }
            }),
            json!({
                "seq": 8,
                "event_name": "message.user",
                "payload": { "role": "user", "content": "What is [[hatch_widget:x]]?" }
            }),
        ]);
        assert_eq!(
            text,
            "[7] assistant: Which drink?\n\n**Choices:**\n1. Tea\n2. Coffee\n\n\
             Reply with a number or the choice text.\n\
             [8] user: What is [[hatch_widget:x]]?"
        );
    }
}
