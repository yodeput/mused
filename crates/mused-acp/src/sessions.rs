//! Persistent ACP session store (`accounts/default/sessions.json`) and native ACP modes.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use mused_core::config::{
    atomic_write_text, cached_json_store_read, cached_json_store_update, resolve_paths,
    CachedStoreDisposition, EnvMap,
};
use mused_core::MusedError;

use crate::protocol::{SessionMode, SessionModeState};

const SCHEMA_VERSION: u32 = 1;

/// Native ACP permission modes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AcpMode {
    Ask,
    AutoEdits,
    FullAuto,
}

impl AcpMode {
    pub const ALL: [AcpMode; 3] = [AcpMode::Ask, AcpMode::AutoEdits, AcpMode::FullAuto];

    pub fn as_str(&self) -> &'static str {
        match self {
            AcpMode::Ask => "ask",
            AcpMode::AutoEdits => "auto_edits",
            AcpMode::FullAuto => "full_auto",
        }
    }

    pub fn display_name(&self) -> &'static str {
        match self {
            AcpMode::Ask => "Ask before actions",
            AcpMode::AutoEdits => "Auto-sync & apply",
            AcpMode::FullAuto => "Full auto",
        }
    }

    pub fn description(&self) -> &'static str {
        match self {
            AcpMode::Ask => {
                "Prompt before syncing workspace files, editing or patching local files, \
                 running local MCP tools, or approving Muse network egress."
            }
            AcpMode::AutoEdits => {
                "Auto-approve workspace sync, confined local file edits, and validated git \
                 patches; still prompt for local MCP tools and Muse egress approvals."
            }
            AcpMode::FullAuto => {
                "Auto-approve workspace sync, local file edits, validated patches, and local \
                 MCP tool calls; still prompt for Muse cloud Sentinel egress approvals."
            }
        }
    }

    /// Parse strictly, returning `Err` for unsupported mode strings.
    pub fn parse_strict(raw: &str) -> Result<Self, MusedError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "ask" => Ok(AcpMode::Ask),
            "auto_edits" => Ok(AcpMode::AutoEdits),
            "full_auto" => Ok(AcpMode::FullAuto),
            _ => Err(MusedError::Validation(format!(
                "Unsupported mode: {raw:?}; expected one of ask, auto_edits, full_auto"
            ))),
        }
    }

    /// Normalize a mode string with a safe fallback (`ask` if fallback is also invalid).
    pub fn normalize(raw: Option<&str>, fallback: AcpMode) -> Self {
        raw.and_then(|s| Self::parse_strict(s).ok())
            .unwrap_or(fallback)
    }

    /// Read `MUSED_DEFAULT_MODE` from env (defaulting to `AcpMode::Ask`).
    pub fn from_env(env: Option<&EnvMap>) -> Self {
        let raw = match env {
            Some(map) => map.get("MUSED_DEFAULT_MODE").cloned(),
            None => std::env::var("MUSED_DEFAULT_MODE").ok(),
        };
        Self::normalize(raw.as_deref(), AcpMode::Ask)
    }

    pub fn to_mode_state(self) -> SessionModeState {
        SessionModeState {
            current_mode_id: self.as_str().to_string(),
            available_modes: Self::ALL
                .iter()
                .map(|m| SessionMode {
                    id: m.as_str().to_string(),
                    name: m.display_name().to_string(),
                    description: m.description().to_string(),
                })
                .collect(),
        }
    }
}

/// Persistent record for a single ACP session <-> Muse thread mapping.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionRecord {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub muse_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub archived: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preamble_hash: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub preamble_block_hashes: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_delivered_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_chat_event_seq: Option<i64>,
    #[serde(default)]
    pub created_at: f64,
    #[serde(default)]
    pub updated_at: f64,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Atomic `0600` file-locked store for `accounts/default/sessions.json`.
#[derive(Debug, Clone)]
pub struct SessionStore {
    pub path: PathBuf,
    lock_path: PathBuf,
}

impl SessionStore {
    pub fn new(path: PathBuf) -> Self {
        let lock_name = format!(
            ".{}.lock",
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("sessions.json")
        );
        let lock_path = path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(lock_name);
        Self { path, lock_path }
    }

    pub fn from_env(env: Option<&EnvMap>) -> Self {
        Self::new(resolve_paths(env).sessions_file)
    }

    fn load(bytes: &[u8]) -> BTreeMap<String, Value> {
        let Some(Value::Object(mut root)) = serde_json::from_slice(bytes).ok() else {
            return BTreeMap::new();
        };
        let raw_sessions = if matches!(root.get("sessions"), Some(Value::Object(_))) {
            match root.remove("sessions") {
                Some(Value::Object(map)) => map,
                _ => unreachable!("checked object above"),
            }
        } else {
            root
        };
        let mut sessions = BTreeMap::new();
        for (key, val) in raw_sessions {
            let Value::Object(mut entry) = val else {
                continue;
            };
            let sid = entry
                .get("session_id")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| key.trim())
                .to_string();
            if sid.is_empty() {
                continue;
            }
            entry.insert("session_id".to_string(), Value::String(sid.clone()));
            sessions.insert(sid, Value::Object(entry));
        }
        sessions
    }

    fn save_unlocked(
        &self,
        sessions: &BTreeMap<String, Value>,
    ) -> Result<CachedStoreDisposition, MusedError> {
        #[derive(Serialize)]
        struct Payload<'a> {
            version: u32,
            sessions: &'a BTreeMap<String, Value>,
        }
        let mut content = serde_json::to_string(&Payload {
            version: SCHEMA_VERSION,
            sessions,
        })
        .map_err(|e| MusedError::Config(format!("failed to serialize sessions JSON: {e}")))?;
        content.push('\n');
        let disposition = CachedStoreDisposition::saved_bytes(content.as_bytes());
        atomic_write_text(&self.path, &content, true)?;
        Ok(disposition)
    }

    fn decode(val: &Value) -> Result<SessionRecord, MusedError> {
        SessionRecord::deserialize(val)
            .map_err(|e| MusedError::Config(format!("failed to decode session record: {e}")))
    }

    /// Create or merge session metadata for `session_id` atomically at `0600`.
    pub fn upsert(
        &self,
        session_id: &str,
        fields: Map<String, Value>,
    ) -> Result<SessionRecord, MusedError> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Err(MusedError::Validation(
                "session_id must be a non-empty string".into(),
            ));
        }
        let now = now_secs();
        cached_json_store_update(
            "sessions",
            &self.path,
            &self.lock_path,
            Self::load,
            |sessions| {
                let existed = sessions.contains_key(sid);
                let changed = !existed
                    || fields.is_empty()
                    || fields.iter().any(|(k, v)| {
                        sessions
                            .get(sid)
                            .and_then(|r| r.as_object())
                            .and_then(|o| o.get(k))
                            != Some(v)
                    });
                if !changed {
                    let record = Self::decode(&sessions[sid])?;
                    return Ok((record, CachedStoreDisposition::Unchanged));
                }
                let entry = sessions
                    .entry(sid.to_string())
                    .or_insert_with(|| Value::Object(Map::new()));
                if !entry.is_object() {
                    *entry = Value::Object(Map::new());
                }
                let record = entry.as_object_mut().expect("object checked above");
                for (k, v) in fields {
                    record.insert(k, v);
                }
                record.insert("session_id".to_string(), Value::String(sid.to_string()));
                record.entry("created_at".to_string()).or_insert(json!(now));
                record.insert("updated_at".to_string(), json!(now));
                let disposition = self.save_unlocked(sessions)?;
                let record = Self::decode(&sessions[sid])?;
                Ok((record, disposition))
            },
        )
    }

    /// Return stored metadata for `session_id` or `None` if absent.
    pub fn get(&self, session_id: &str) -> Result<Option<SessionRecord>, MusedError> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Ok(None);
        }
        cached_json_store_read(
            "sessions",
            &self.path,
            &self.lock_path,
            Self::load,
            |sessions| match sessions.get(sid) {
                Some(val) => SessionRecord::deserialize(val)
                    .map(Some)
                    .map_err(|e| MusedError::Config(format!("invalid session record: {e}"))),
                None => Ok(None),
            },
        )
    }

    /// Return all stored ACP session records.
    pub fn all(&self) -> Result<BTreeMap<String, SessionRecord>, MusedError> {
        cached_json_store_read(
            "sessions",
            &self.path,
            &self.lock_path,
            Self::load,
            |sessions| {
                let mut out = BTreeMap::new();
                for (sid, val) in sessions {
                    if let Ok(rec) = Self::decode(val) {
                        out.insert(sid.clone(), rec);
                    }
                }
                Ok(out)
            },
        )
    }

    /// Remove the stored record for `session_id`. Returns `true` if removed.
    pub fn remove(&self, session_id: &str) -> Result<bool, MusedError> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Ok(false);
        }
        cached_json_store_update(
            "sessions",
            &self.path,
            &self.lock_path,
            Self::load,
            |sessions| {
                if sessions.remove(sid).is_none() {
                    return Ok((false, CachedStoreDisposition::Unchanged));
                }
                let disposition = self.save_unlocked(sessions)?;
                Ok((true, disposition))
            },
        )
    }

    /// Return the most recently updated ACP session bound to `muse_session_id`.
    pub fn find_by_muse_session(
        &self,
        muse_session_id: &str,
    ) -> Result<Option<SessionRecord>, MusedError> {
        let target = muse_session_id.trim();
        if target.is_empty() {
            return Ok(None);
        }
        // Scan the cached map and decode only matches instead of cloning
        // and decoding every record via `all()`.
        cached_json_store_read(
            "sessions",
            &self.path,
            &self.lock_path,
            Self::load,
            |sessions| {
                let mut matches: Vec<SessionRecord> = sessions
                    .values()
                    .filter(|val| {
                        val.get("muse_session_id")
                            .and_then(|v| v.as_str())
                            .map(str::trim)
                            .is_some_and(|m| m == target)
                    })
                    .filter_map(|val| Self::decode(val).ok())
                    .collect();
                matches.sort_by(|a, b| {
                    b.updated_at
                        .partial_cmp(&a.updated_at)
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
                Ok(matches.into_iter().next())
            },
        )
    }
}
