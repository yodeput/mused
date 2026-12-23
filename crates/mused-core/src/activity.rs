//! Live Muse VM activity snapshot (0-token telemetry from `vm.health`, `sessions.list`,
//! `subagents.status`, and `tasks.list`).

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::usage::{extract_disk_info, format_reset_countdown, DiskInfo};

/// In-flight vs limit budget counter for a background work class.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BudgetClass {
    pub in_flight: u64,
    pub limit: u64,
}

/// Real-time VM runtime work & background budget counters extracted from `vm.health`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct VmActivitySummary {
    pub active_turns: u64,
    pub root_turn_active: bool,
    pub active_user_facing: u64,
    pub active_internal: u64,
    pub active_subagents: u64,
    pub active_tool_calls: u64,
    pub active_subprocesses: u64,
    pub active_browser_tasks: u64,
    pub active_memory_flushes: u64,
    pub eager_compactions: u64,
    pub phases: BTreeMap<String, u64>,
    pub subphases: BTreeMap<String, u64>,
    pub cron_runs: Option<BudgetClass>,
    pub hook_polls: Option<BudgetClass>,
    pub maintenance_runs: Option<BudgetClass>,
}

impl VmActivitySummary {
    pub fn is_busy(&self) -> bool {
        self.active_turns > 0
            || self.root_turn_active
            || self.active_user_facing > 0
            || self.active_subagents > 0
            || self.active_tool_calls > 0
            || self.active_subprocesses > 0
            || self.active_browser_tasks > 0
            || self.active_memory_flushes > 0
            || self.cron_runs.as_ref().is_some_and(|b| b.in_flight > 0)
            || self.hook_polls.as_ref().is_some_and(|b| b.in_flight > 0)
            || self
                .maintenance_runs
                .as_ref()
                .is_some_and(|b| b.in_flight > 0)
    }

    /// Compact single-line activity summary suitable for `mused doctor` and ACP `/status`.
    pub fn format_short_summary(&self) -> String {
        let mut parts: Vec<String> = Vec::new();
        if self.active_turns > 0 {
            parts.push(format!(
                "{} {}",
                self.active_turns,
                if self.active_turns == 1 {
                    "turn"
                } else {
                    "turns"
                }
            ));
        }
        if self.active_subagents > 0 {
            parts.push(format!(
                "{} {}",
                self.active_subagents,
                if self.active_subagents == 1 {
                    "subagent"
                } else {
                    "subagents"
                }
            ));
        }
        if self.active_tool_calls > 0 {
            parts.push(format!(
                "{} {}",
                self.active_tool_calls,
                if self.active_tool_calls == 1 {
                    "tool call"
                } else {
                    "tool calls"
                }
            ));
        }
        if self.active_subprocesses > 0 {
            parts.push(format!(
                "{} {}",
                self.active_subprocesses,
                if self.active_subprocesses == 1 {
                    "subprocess"
                } else {
                    "subprocesses"
                }
            ));
        }
        if self.active_browser_tasks > 0 {
            parts.push(format!(
                "{} {}",
                self.active_browser_tasks,
                if self.active_browser_tasks == 1 {
                    "browser task"
                } else {
                    "browser tasks"
                }
            ));
        }
        if let Some(ref c) = self.cron_runs {
            if c.in_flight > 0 {
                parts.push(format!("cron {}/{}", c.in_flight, c.limit));
            }
        }
        if let Some(ref h) = self.hook_polls {
            if h.in_flight > 0 {
                parts.push(format!("hooks {}/{}", h.in_flight, h.limit));
            }
        }
        if let Some(ref m) = self.maintenance_runs {
            if m.in_flight > 0 {
                parts.push(format!("maintenance {}/{}", m.in_flight, m.limit));
            }
        }
        if self.active_memory_flushes > 0 {
            parts.push(format!("{} memory flush", self.active_memory_flushes));
        }

        let mut base = if parts.is_empty() {
            "idle (0 active turns, 0 subagents)".to_string()
        } else {
            format!("active: {}", parts.join(", "))
        };

        if !self.phases.is_empty() {
            let phase_list: Vec<String> = self
                .phases
                .iter()
                .map(|(k, v)| {
                    if *v > 1 {
                        format!("{k}×{v}")
                    } else {
                        k.clone()
                    }
                })
                .collect();
            base.push_str(&format!(" [phase: {}]", phase_list.join(", ")));
        }
        base
    }
}

/// Thread/chat entry in an [`ActivitySnapshot`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActivityThread {
    pub session_id: String,
    pub title: String,
    pub status: String,
    pub is_active: bool,
    pub updated_at: Option<String>,
}

/// Subagent entry reported by `subagents.status` / `subagents.list`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActivitySubagent {
    pub id: String,
    pub name: String,
    pub status: String,
    pub detail: Option<String>,
}

/// Scheduled cron / heartbeat job entry from `tasks.list`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ActivityJob {
    pub id: String,
    pub name: String,
    pub schedule: String,
    pub enabled: bool,
    pub next_run_in: Option<String>,
    pub next_run_at_utc: Option<i64>,
}

/// Complete live 0-token Muse VM activity snapshot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ActivitySnapshot {
    pub checked_at: String,
    pub vm_status: String,
    pub vm_id: Option<String>,
    pub summary: VmActivitySummary,
    pub disk: Option<DiskInfo>,
    pub active_threads: Vec<ActivityThread>,
    pub recent_threads: Vec<ActivityThread>,
    pub subagents: Vec<ActivitySubagent>,
    pub scheduled_jobs: Vec<ActivityJob>,
}

fn parse_budget_class(classes: &serde_json::Map<String, Value>, key: &str) -> Option<BudgetClass> {
    let obj = classes.get(key)?.as_object()?;
    let in_flight = obj.get("in_flight").and_then(|v| v.as_u64()).unwrap_or(0);
    let limit = obj.get("limit").and_then(|v| v.as_u64()).unwrap_or(0);
    Some(BudgetClass { in_flight, limit })
}

fn parse_u64_map(val: Option<&Value>) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    let Some(obj) = val.and_then(|v| v.as_object()) else {
        return out;
    };
    for (k, v) in obj {
        if let Some(n) = v.as_u64() {
            if n > 0 {
                out.insert(k.clone(), n);
            }
        }
    }
    out
}

/// Extract real-time VM activity counters from a `vm.health` JSON response.
pub fn extract_vm_activity(health: &Value) -> Option<VmActivitySummary> {
    let obj = health.as_object()?;
    let has_any_signal = obj.contains_key("active_turn_count")
        || obj.contains_key("runtime_work")
        || obj.contains_key("background_budget")
        || obj.contains_key("root_turn_active");
    if !has_any_signal {
        return None;
    }

    let rw = obj.get("runtime_work").and_then(|v| v.as_object());
    let children = rw
        .and_then(|m| m.get("active_children"))
        .and_then(|v| v.as_object());

    let active_turns = obj
        .get("active_turn_count")
        .and_then(|v| v.as_u64())
        .or_else(|| {
            rw.and_then(|m| m.get("active_count"))
                .and_then(|v| v.as_u64())
        })
        .unwrap_or(0);
    let root_turn_active = obj
        .get("root_turn_active")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let active_user_facing = rw
        .and_then(|m| m.get("active_user_facing"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let active_internal = rw
        .and_then(|m| m.get("active_internal"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let active_subagents = obj
        .get("active_subagent_count")
        .and_then(|v| v.as_u64())
        .or_else(|| {
            children
                .and_then(|c| c.get("subagent"))
                .and_then(|v| v.as_u64())
        })
        .unwrap_or(0);
    let active_tool_calls = children
        .and_then(|c| c.get("tool_call"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let active_subprocesses = children
        .and_then(|c| c.get("tracked_subprocess"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let eager_compactions = children
        .and_then(|c| c.get("eager_compaction"))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let active_browser_tasks = obj
        .get("deployment_blocking_browser_task_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let active_memory_flushes = obj
        .get("active_memory_flush_count")
        .and_then(|v| v.as_u64())
        .unwrap_or(0);

    let phases = parse_u64_map(rw.and_then(|m| m.get("by_phase")));
    let subphases = parse_u64_map(rw.and_then(|m| m.get("by_subphase")));

    let classes = obj
        .get("background_budget")
        .and_then(|v| v.get("classes"))
        .and_then(|v| v.as_object());

    Some(VmActivitySummary {
        active_turns,
        root_turn_active,
        active_user_facing,
        active_internal,
        active_subagents,
        active_tool_calls,
        active_subprocesses,
        active_browser_tasks,
        active_memory_flushes,
        eager_compactions,
        phases,
        subphases,
        cron_runs: classes.and_then(|c| parse_budget_class(c, "cron_runs")),
        hook_polls: classes.and_then(|c| parse_budget_class(c, "hook_polls")),
        maintenance_runs: classes.and_then(|c| parse_budget_class(c, "maintenance_runs")),
    })
}

fn is_active_status(status: &str) -> bool {
    matches!(
        status.trim().to_ascii_lowercase().as_str(),
        "running"
            | "in_progress"
            | "in-progress"
            | "streaming"
            | "thinking"
            | "busy"
            | "pending"
            | "queued"
            | "starting"
            | "executing"
    )
}

fn is_archived_item(obj: &serde_json::Map<String, Value>) -> bool {
    if obj.get("archived").and_then(|v| v.as_bool()) == Some(true)
        || obj.get("is_archived").and_then(|v| v.as_bool()) == Some(true)
    {
        return true;
    }
    if obj
        .get("archived_at")
        .and_then(|v| v.as_str())
        .is_some_and(|s| !s.is_empty())
    {
        return true;
    }
    matches!(
        obj.get("state")
            .and_then(|v| v.as_str())
            .map(|s| s.to_ascii_lowercase())
            .as_deref(),
        Some("archived" | "deleted")
    )
}

/// Partition `sessions.list` payload into currently active threads and top `recent_limit` recent threads.
pub fn extract_activity_threads(
    sessions_val: &Value,
    recent_limit: usize,
) -> (Vec<ActivityThread>, Vec<ActivityThread>) {
    let items: Vec<&Value> = match sessions_val {
        Value::Array(arr) => arr.iter().collect(),
        Value::Object(obj) => ["sessions", "items", "threads", "data"]
            .iter()
            .find_map(|k| obj.get(*k).and_then(|v| v.as_array()))
            .map(|arr| arr.iter().collect())
            .unwrap_or_default(),
        _ => Vec::new(),
    };

    let mut active = Vec::new();
    let mut recent = Vec::new();

    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        if is_archived_item(obj) {
            continue;
        }
        let session_id = obj
            .get("session_id")
            .or_else(|| obj.get("id"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if session_id.is_empty() {
            continue;
        }
        let title = obj
            .get("title")
            .or_else(|| obj.get("name"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("(untitled)")
            .to_string();
        let status = obj
            .get("status")
            .or_else(|| obj.get("turn_status"))
            .or_else(|| obj.get("state"))
            .and_then(|v| v.as_str())
            .unwrap_or("idle")
            .to_string();
        let flag_active = obj.get("has_active_turn").and_then(|v| v.as_bool()) == Some(true)
            || obj.get("is_running").and_then(|v| v.as_bool()) == Some(true);
        let is_active = flag_active || is_active_status(&status);
        let updated_at = obj
            .get("updated_at")
            .or_else(|| obj.get("last_message_at"))
            .or_else(|| obj.get("updatedAt"))
            .and_then(|v| match v {
                Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
                Value::Number(n) => Some(n.to_string()),
                _ => None,
            });

        let entry = ActivityThread {
            session_id,
            title,
            status,
            is_active,
            updated_at,
        };
        if is_active {
            active.push(entry);
        } else if recent.len() < recent_limit {
            recent.push(entry);
        }
    }

    (active, recent)
}

/// Extract subagent entries from `subagents.status` or `subagents.list`.
pub fn extract_activity_subagents(val: &Value) -> Vec<ActivitySubagent> {
    let items: Vec<&Value> = match val {
        Value::Array(arr) => arr.iter().collect(),
        Value::Object(obj) => ["subagents", "active", "items", "runs", "tasks"]
            .iter()
            .find_map(|k| obj.get(*k).and_then(|v| v.as_array()))
            .map(|arr| arr.iter().collect())
            .unwrap_or_default(),
        _ => Vec::new(),
    };

    let mut out = Vec::new();
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let id = obj
            .get("id")
            .or_else(|| obj.get("subagent_id"))
            .or_else(|| obj.get("task_id"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let name = obj
            .get("name")
            .or_else(|| obj.get("title"))
            .or_else(|| obj.get("role"))
            .or_else(|| obj.get("goal"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(if id.is_empty() { "subagent" } else { &id })
            .to_string();
        let status = obj
            .get("status")
            .or_else(|| obj.get("state"))
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string();
        let detail = obj
            .get("detail")
            .or_else(|| obj.get("stage"))
            .or_else(|| obj.get("current_step"))
            .or_else(|| obj.get("summary"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        out.push(ActivitySubagent {
            id,
            name,
            status,
            detail,
        });
    }
    out
}

/// Extract scheduled cron / heartbeat jobs from `tasks.list`.
pub fn extract_activity_jobs(val: &Value, now: DateTime<Utc>) -> Vec<ActivityJob> {
    let items: Vec<&Value> = match val {
        Value::Array(arr) => arr.iter().collect(),
        Value::Object(obj) => ["schedules", "tasks", "jobs", "items"]
            .iter()
            .find_map(|k| obj.get(*k).and_then(|v| v.as_array()))
            .map(|arr| arr.iter().collect())
            .unwrap_or_default(),
        _ => Vec::new(),
    };

    let mut out = Vec::new();
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let id = obj
            .get("id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        let name = obj
            .get("title")
            .or_else(|| obj.get("name"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(if id.is_empty() { "job" } else { &id })
            .to_string();
        let schedule = obj
            .get("schedule_key")
            .or_else(|| obj.get("schedule"))
            .or_else(|| obj.get("cron"))
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .or_else(|| {
                obj.get("cadence")
                    .and_then(|c| c.get("interval_seconds"))
                    .and_then(|v| v.as_u64())
                    .map(|secs| format!("every {}m", (secs / 60).max(1)))
            })
            .unwrap_or_else(|| "scheduled".to_string());
        let enabled = obj.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true);
        let next_run_at_utc = obj.get("next_run_at_utc").and_then(|v| v.as_i64());
        let next_run_in =
            next_run_at_utc.and_then(|ts| format_reset_countdown(Some(ts as f64), now));
        out.push(ActivityJob {
            id,
            name,
            schedule,
            enabled,
            next_run_in,
            next_run_at_utc,
        });
    }
    out
}

/// Assemble a complete [`ActivitySnapshot`] from raw gateway responses.
pub fn build_activity_snapshot(
    vm_id: Option<String>,
    health: &Value,
    sessions: Option<&Value>,
    subagents: Option<&Value>,
    tasks: Option<&Value>,
    recent_limit: usize,
    now: DateTime<Utc>,
) -> ActivitySnapshot {
    let summary = extract_vm_activity(health).unwrap_or_default();
    let disk = extract_disk_info(health);
    let (active_threads, recent_threads) = sessions
        .map(|s| extract_activity_threads(s, recent_limit))
        .unwrap_or_default();
    let subagent_list = subagents
        .map(extract_activity_subagents)
        .unwrap_or_default();
    let scheduled_jobs = tasks
        .map(|t| extract_activity_jobs(t, now))
        .unwrap_or_default();
    let vm_status = health
        .get("all_healthy")
        .or_else(|| health.get("status"))
        .and_then(|v| v.as_str())
        .unwrap_or("online")
        .to_string();

    ActivitySnapshot {
        checked_at: now.to_rfc3339(),
        vm_status,
        vm_id,
        summary,
        disk,
        active_threads,
        recent_threads,
        subagents: subagent_list,
        scheduled_jobs,
    }
}
