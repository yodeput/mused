//! Cross-platform directory-to-Muse-thread binding registry (`accounts/default/projects.json`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::{
    atomic_write_text, cached_json_store_read, cached_json_store_update, resolve_paths,
    CachedStoreDisposition, EnvMap,
};
use crate::error::MusedError;

const SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ProjectEntry {
    pub path: String,
    pub session_id: String,
    pub title: String,
    pub created_at: f64,
    pub updated_at: f64,
}

fn normcase(s: &str) -> String {
    #[cfg(target_os = "windows")]
    {
        s.replace('/', "\\").to_ascii_lowercase()
    }
    #[cfg(not(target_os = "windows"))]
    {
        s.to_string()
    }
}

fn normalize_dir(dir: &Path) -> (String, String) {
    let resolved = dir.canonicalize().unwrap_or_else(|_| dir.to_path_buf());
    let display = resolved.display().to_string();
    (normcase(&display), display)
}

fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Persistent mapping between local project directories and Muse thread IDs.
#[derive(Debug, Clone)]
pub struct ProjectStore {
    pub path: PathBuf,
    lock_path: PathBuf,
}

impl ProjectStore {
    pub fn new(path: PathBuf) -> Self {
        let lock_name = format!(
            ".{}.lock",
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("projects.json")
        );
        let lock_path = path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(lock_name);
        Self { path, lock_path }
    }

    pub fn from_env(env: Option<&EnvMap>) -> Self {
        Self::new(resolve_paths(env).projects_file)
    }

    /// Parse project entries from the exact store bytes. Invalid or
    /// session-less records are skipped and keys are normalized from
    /// each entry's `path`, exactly as the uncached loader did; a
    /// missing/malformed file loads as empty.
    fn load(bytes: &[u8]) -> BTreeMap<String, ProjectEntry> {
        let Some(Value::Object(root)) = serde_json::from_slice(bytes).ok() else {
            return BTreeMap::new();
        };
        let raw_projects = root
            .get("projects")
            .and_then(|v| v.as_object())
            .unwrap_or(&root);

        let mut entries = BTreeMap::new();
        for (raw_key, val) in raw_projects {
            let Some(obj) = val.as_object() else {
                continue;
            };
            let Some(sid) = obj
                .get("session_id")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let path_str = obj
                .get("path")
                .and_then(|v| v.as_str())
                .unwrap_or(raw_key)
                .to_string();
            let title = obj
                .get("title")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| {
                    Path::new(&path_str)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("project")
                        .to_string()
                });
            let created_at = obj
                .get("created_at")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let updated_at = obj
                .get("updated_at")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0);
            let norm_key = normcase(&path_str);
            entries.insert(
                norm_key,
                ProjectEntry {
                    path: path_str,
                    session_id: sid.to_string(),
                    title,
                    created_at,
                    updated_at,
                },
            );
        }
        entries
    }

    fn save_unlocked(
        &self,
        entries: &BTreeMap<String, ProjectEntry>,
    ) -> Result<CachedStoreDisposition, MusedError> {
        #[derive(Serialize)]
        struct Payload<'a> {
            version: u32,
            projects: &'a BTreeMap<String, ProjectEntry>,
        }
        // Compact instead of pretty: machine state rewritten on bind;
        // readers parse either form, so an existing pretty file is
        // rewritten compactly on its next change (same as the
        // sessions/workspace stores).
        let mut content = serde_json::to_string(&Payload {
            version: SCHEMA_VERSION,
            projects: entries,
        })
        .map_err(|e| MusedError::Config(format!("failed to serialize projects JSON: {e}")))?;
        content.push('\n');
        let disposition = CachedStoreDisposition::saved_bytes(content.as_bytes());
        atomic_write_text(&self.path, &content, true)?;
        Ok(disposition)
    }

    /// Bind a local directory to a Muse thread `session_id`.
    pub fn bind(
        &self,
        directory: &Path,
        session_id: &str,
        title: Option<&str>,
    ) -> Result<ProjectEntry, MusedError> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Err(MusedError::Validation(
                "session_id must be a non-empty string".into(),
            ));
        }
        let (key, display) = normalize_dir(directory);
        let now = now_secs();

        cached_json_store_update(
            "projects",
            &self.path,
            &self.lock_path,
            Self::load,
            |entries| {
                let existing = entries.get(&key);
                let resolved_title = title
                    .map(str::to_string)
                    .or_else(|| existing.map(|e| e.title.clone()))
                    .unwrap_or_else(|| {
                        Path::new(&display)
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("project")
                            .to_string()
                    });
                // Unchanged re-bind (same directory, session, title):
                // skip the whole-store rewrite; `updated_at` keeps the
                // last real change instead of bumping on every resume.
                if let Some(existing) = existing {
                    if existing.path == display
                        && existing.session_id == sid
                        && existing.title == resolved_title
                    {
                        return Ok((existing.clone(), CachedStoreDisposition::Unchanged));
                    }
                }
                let entry = ProjectEntry {
                    path: display,
                    session_id: sid.to_string(),
                    title: resolved_title,
                    created_at: existing.map(|e| e.created_at).unwrap_or(now),
                    updated_at: now,
                };
                entries.insert(key, entry.clone());
                let disposition = self.save_unlocked(entries)?;
                Ok((entry, disposition))
            },
        )
    }

    /// Alias for [`Self::bind`].
    pub fn init_project(
        &self,
        directory: &Path,
        session_id: &str,
        title: Option<&str>,
    ) -> Result<ProjectEntry, MusedError> {
        self.bind(directory, session_id, title)
    }

    /// Remove an exact directory binding. Returns `true` if an entry was removed.
    pub fn unbind(&self, directory: &Path) -> Result<bool, MusedError> {
        let (key, _) = normalize_dir(directory);
        cached_json_store_update(
            "projects",
            &self.path,
            &self.lock_path,
            Self::load,
            |entries| {
                if entries.remove(&key).is_none() {
                    return Ok((false, CachedStoreDisposition::Unchanged));
                }
                let disposition = self.save_unlocked(entries)?;
                Ok((true, disposition))
            },
        )
    }

    /// Remove every directory binding referencing `session_id` and return removed paths.
    pub fn unbind_by_session(&self, session_id: &str) -> Result<Vec<String>, MusedError> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Ok(Vec::new());
        }
        cached_json_store_update(
            "projects",
            &self.path,
            &self.lock_path,
            Self::load,
            |entries| {
                let removed_keys: Vec<String> = entries
                    .iter()
                    .filter(|(_, v)| v.session_id == sid)
                    .map(|(k, _)| k.clone())
                    .collect();
                if removed_keys.is_empty() {
                    return Ok((Vec::new(), CachedStoreDisposition::Unchanged));
                }
                let mut removed_paths = Vec::new();
                for k in removed_keys {
                    if let Some(entry) = entries.remove(&k) {
                        removed_paths.push(entry.path);
                    }
                }
                removed_paths.sort();
                let disposition = self.save_unlocked(entries)?;
                Ok((removed_paths, disposition))
            },
        )
    }

    /// Return the binding entry for `directory` (walking parent directories unless `exact == true`).
    pub fn entry_for(
        &self,
        directory: &Path,
        exact: bool,
    ) -> Result<Option<ProjectEntry>, MusedError> {
        let target = directory
            .canonicalize()
            .unwrap_or_else(|_| directory.to_path_buf());
        // Walk inside the cached map and clone only the match, instead
        // of re-reading/parsing/cloning every entry per lookup.
        cached_json_store_read(
            "projects",
            &self.path,
            &self.lock_path,
            Self::load,
            |entries| {
                if entries.is_empty() {
                    return Ok(None);
                }
                if exact {
                    let key = normcase(&target.display().to_string());
                    return Ok(entries.get(&key).cloned());
                }
                let mut cur: Option<&Path> = Some(target.as_path());
                while let Some(p) = cur {
                    let key = normcase(&p.display().to_string());
                    if let Some(entry) = entries.get(&key) {
                        return Ok(Some(entry.clone()));
                    }
                    cur = p.parent();
                }
                Ok(None)
            },
        )
    }

    /// Resolve the bound Muse `session_id` for `directory` (walking parent directories).
    pub fn resolve_project(&self, directory: &Path) -> Result<Option<ProjectEntry>, MusedError> {
        self.entry_for(directory, false)
    }

    /// Return all bound project entries sorted deterministically by path.
    pub fn list_projects(&self) -> Result<Vec<ProjectEntry>, MusedError> {
        let mut out = cached_json_store_read(
            "projects",
            &self.path,
            &self.lock_path,
            Self::load,
            |entries| Ok(entries.values().cloned().collect::<Vec<ProjectEntry>>()),
        )?;
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }
}
