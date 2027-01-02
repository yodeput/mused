//! Workspace scanning (`.gitignore`-aware, ZERO filename secret denylist), delta sync,
//! sensitive root checks, and validated `git apply` patch workflow.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{stream, StreamExt};
use ignore::WalkBuilder;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::config::{
    atomic_write_text, cached_json_store_read, cached_json_store_update, env_float, env_int,
    home_from_env, resolve_paths, CachedStoreDisposition, EnvMap,
};
use crate::error::MusedError;
use crate::gateway::Gateway;
use crate::hash::{sha256_files_parallel_with_identity, sha256_hex, FileIdentity};
use crate::media::{
    format_size, normalize_remote_path, upload_bytes_chunked, DEFAULT_UPLOAD_CHUNK_BYTES,
};

pub const DEFAULT_AUTO_PUSH_MAX_MB: f64 = 25.0;
pub const DEFAULT_DIRECT_SYNC_LIMIT: usize = 25;
/// Max distinct workspace files uploaded/deleted in flight during one
/// `push-cwd`. Each file still uploads its 48 KiB chunks sequentially;
/// only distinct remote paths overlap.
pub const PUSH_CWD_CONCURRENCY: usize = 12;

pub const DEFAULT_EXCLUDED_DIRS: &[&str] = &[
    ".git",
    ".hg",
    ".svn",
    ".venv",
    "venv",
    "node_modules",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    "dist",
    "build",
    "target",
];

pub const SENSITIVE_HOME_SUBDIRS: &[&str] = &[".ssh", ".aws", ".gnupg", ".config"];
const SENSITIVE_HOME_TREES: &[&str] = &[".ssh", ".aws", ".gnupg"];

const NON_SYNCABLE_POSIX_ROOTS: &[&str] = &[
    "/",
    "/bin",
    "/boot",
    "/dev",
    "/etc",
    "/lib",
    "/lib64",
    "/opt",
    "/proc",
    "/root",
    "/run",
    "/sbin",
    "/srv",
    "/sys",
    "/tmp",
    "/usr",
    "/var",
    "/System",
    "/Applications",
    "/Library",
];

fn slug_clean_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[^a-z0-9]+").unwrap())
}

fn diff_git_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?m)^diff --git a/(.+?) b/(.+)$").unwrap())
}

fn diff_header_plus_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?m)^\+\+\+ (?:b/)?([^\t\r\n]+)").unwrap())
}

fn diff_header_minus_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?m)^--- (?:a/)?([^\t\r\n]+)").unwrap())
}

fn hunk_header_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"(?m)^@@ -\d+(?:,\d+)? \+\d+(?:,\d+)? @@").unwrap())
}

fn windows_drive_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Za-z]:").unwrap())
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

/// Build a deterministic, VM-safe project slug for a local working directory.
pub fn project_slug(cwd: &Path) -> String {
    let resolved = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
    let name_lower = resolved
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("workspace")
        .to_ascii_lowercase();
    let cleaned = slug_clean_re().replace_all(&name_lower, "-");
    let base = cleaned.trim_matches('-');
    let base = if base.is_empty() { "workspace" } else { base };
    let base_prefix: String = base.chars().take(48).collect();

    let digest = sha256_hex(resolved.display().to_string().as_bytes());
    format!("{base_prefix}-{}", &digest[..8])
}

/// Return `true` for a filesystem root (`/` or drive root), `$HOME`, or sensitive home
/// subdirectories (`~/.ssh`, `~/.aws`, `~/.gnupg`, `~/.config`).
///
/// Note: `~/.ssh/**`, `~/.aws/**`, `~/.gnupg/**` are refused recursively, whereas
/// `~/.config` is refused directly while allowing `~/.config/<app>` dotfiles projects.
pub fn is_sensitive_root(path: &Path, env: Option<&EnvMap>) -> bool {
    let resolved = match path.canonicalize() {
        Ok(p) => p,
        Err(_) => {
            if path.is_absolute() {
                path.to_path_buf()
            } else {
                return true;
            }
        }
    };

    // Filesystem root: `/` or `C:\`
    if resolved.parent().is_none() || resolved.parent() == Some(resolved.as_path()) {
        return true;
    }

    let home_raw = home_from_env(env);
    let home = home_raw.canonicalize().unwrap_or(home_raw);

    let key = normcase(&resolved.display().to_string());
    let home_key = normcase(&home.display().to_string());
    if key == home_key {
        return true;
    }
    for name in SENSITIVE_HOME_SUBDIRS {
        let sub = home.join(name);
        let sub_canon = sub.canonicalize().unwrap_or(sub);
        if key == normcase(&sub_canon.display().to_string()) {
            return true;
        }
    }
    let sep = std::path::MAIN_SEPARATOR;
    for name in SENSITIVE_HOME_TREES {
        let sub = home.join(name);
        let sub_canon = sub.canonicalize().unwrap_or(sub);
        let prefix = format!("{}{sep}", normcase(&sub_canon.display().to_string()));
        if key.starts_with(&prefix) {
            return true;
        }
    }
    false
}

/// Return `true` if `cwd` is a normal local project directory safe to sync.
pub fn is_syncable_project_dir(cwd: &Path, env: Option<&EnvMap>) -> bool {
    let Ok(resolved) = cwd.canonicalize() else {
        return false;
    };
    if !resolved.is_dir() {
        return false;
    }
    if is_sensitive_root(&resolved, env) {
        return false;
    }
    #[cfg(not(target_os = "windows"))]
    {
        if let Some(s) = resolved.to_str() {
            if NON_SYNCABLE_POSIX_ROOTS.contains(&s) {
                return false;
            }
        }
    }
    true
}

pub fn get_auto_push_max_bytes(env: Option<&EnvMap>) -> u64 {
    let mb = env_float("MUSED_AUTO_PUSH_MAX_MB", DEFAULT_AUTO_PUSH_MAX_MB, env);
    (mb.max(0.0) * 1024.0 * 1024.0) as u64
}

pub fn get_direct_sync_limit(env: Option<&EnvMap>) -> usize {
    env_int(
        "MUSED_DIRECT_SYNC_LIMIT",
        DEFAULT_DIRECT_SYNC_LIMIT as i64,
        env,
    )
    .max(1) as usize
}

/// Persistent hash store for delta-syncing local workspaces (`accounts/default/workspaces.json`).
#[derive(Debug, Clone)]
pub struct WorkspaceStateStore {
    pub path: PathBuf,
    lock_path: PathBuf,
}

impl WorkspaceStateStore {
    pub fn new(path: PathBuf) -> Self {
        let lock_name = format!(
            ".{}.lock",
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("workspaces.json")
        );
        let lock_path = path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(lock_name);
        Self { path, lock_path }
    }

    pub fn from_env(env: Option<&EnvMap>) -> Self {
        Self::new(resolve_paths(env).workspaces_file)
    }

    fn load(bytes: &[u8]) -> serde_json::Map<String, Value> {
        let Some(Value::Object(mut root)) = serde_json::from_slice(bytes).ok() else {
            return serde_json::Map::new();
        };
        if matches!(root.get("workspaces"), Some(Value::Object(_))) {
            if let Some(Value::Object(ws)) = root.remove("workspaces") {
                return ws;
            }
        }
        root
    }

    fn save_unlocked(
        &self,
        workspaces: &serde_json::Map<String, Value>,
    ) -> Result<CachedStoreDisposition, MusedError> {
        #[derive(Serialize)]
        struct Payload<'a> {
            version: u32,
            workspaces: &'a serde_json::Map<String, Value>,
        }
        // Compact instead of pretty: this file is machine state rewritten
        // on every local edit; readers parse either form, so an existing
        // pretty file is rewritten compactly on its next change.
        let mut content = serde_json::to_string(&Payload {
            version: 1,
            workspaces,
        })
        .map_err(|e| MusedError::Config(format!("failed to serialize workspaces JSON: {e}")))?;
        content.push('\n');
        let disposition = CachedStoreDisposition::saved_bytes(content.as_bytes());
        atomic_write_text(&self.path, &content, true)?;
        Ok(disposition)
    }

    fn key_for(cwd: &Path) -> String {
        let resolved = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
        normcase(&resolved.display().to_string())
    }

    pub fn get(&self, cwd: &Path) -> Result<Value, MusedError> {
        let key = Self::key_for(cwd);
        let raw_key = cwd.display().to_string();
        cached_json_store_read(
            "workspaces",
            &self.path,
            &self.lock_path,
            Self::load,
            |ws| {
                Ok(ws
                    .get(&key)
                    .or_else(|| ws.get(&raw_key))
                    .cloned()
                    .unwrap_or_else(|| json!({})))
            },
        )
    }

    pub fn set(&self, cwd: &Path, state: Value) -> Result<(), MusedError> {
        let key = Self::key_for(cwd);
        cached_json_store_update(
            "workspaces",
            &self.path,
            &self.lock_path,
            Self::load,
            |ws| {
                if ws.get(&key) == Some(&state) {
                    return Ok(((), CachedStoreDisposition::Unchanged));
                }
                ws.insert(key, state);
                let disposition = self.save_unlocked(ws)?;
                Ok(((), disposition))
            },
        )
    }

    /// Update a single file's SHA-256 hash in the stored workspace state (used by ACP local FS edits).
    pub fn update_file_hash(
        &self,
        cwd: &Path,
        rel_posix: &str,
        sha256_hex: &str,
        size: u64,
    ) -> Result<(), MusedError> {
        let key = Self::key_for(cwd);
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        cached_json_store_update(
            "workspaces",
            &self.path,
            &self.lock_path,
            Self::load,
            |ws| {
                let entry = ws
                    .entry(key)
                    .or_insert_with(|| json!({ "cwd": cwd.display().to_string(), "files": {} }));
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert("updated_at".into(), json!(now));
                    let files = obj.entry("files").or_insert_with(|| json!({}));
                    if let Some(fmap) = files.as_object_mut() {
                        fmap.insert(
                            rel_posix.to_string(),
                            json!({
                                "sha256": sha256_hex,
                                "size": size,
                            }),
                        );
                    }
                }
                let disposition = self.save_unlocked(ws)?;
                Ok(((), disposition))
            },
        )
    }

    pub fn delete(&self, cwd: &Path) -> Result<bool, MusedError> {
        let key = Self::key_for(cwd);
        let raw_key = cwd.display().to_string();
        cached_json_store_update(
            "workspaces",
            &self.path,
            &self.lock_path,
            Self::load,
            |ws| {
                let removed = ws.remove(&key).is_some() | ws.remove(&raw_key).is_some();
                if removed {
                    let disposition = self.save_unlocked(ws)?;
                    Ok((true, disposition))
                } else {
                    Ok((false, CachedStoreDisposition::Unchanged))
                }
            },
        )
    }
}

/// Scanned workspace file metadata.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceFile {
    pub path: String,
    pub abs_path: PathBuf,
    pub size: u64,
    pub sha256: String,
}

/// Scanned workspace file metadata without a content hash, for
/// preview / dry-run listings that only show paths and sizes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspacePreviewFile {
    pub path: String,
    pub abs_path: PathBuf,
    pub size: u64,
}

fn is_excluded_dir_name(name: &str) -> bool {
    DEFAULT_EXCLUDED_DIRS.contains(&name) || name.ends_with(".egg-info")
}

/// Walk + sort + cap-select candidates. Caps are applied here, in
/// sorted path order from metadata alone, so the selected set is
/// deterministic and identical for preview and hashed scans; hashing
/// (parallel, completion order varies) can never change which files
/// fit under the caps. A file that later fails to hash keeps its cap
/// slot instead of letting a later file in.
struct WorkspaceCandidate {
    preview: WorkspacePreviewFile,
    /// Identity snapshot from the selection `stat` (hashed_at unused).
    identity: Option<FileIdentity>,
}

fn select_workspace_candidates(
    cwd: &Path,
    max_file_bytes: u64,
    max_total_bytes: u64,
) -> Result<Vec<WorkspaceCandidate>, MusedError> {
    let root = cwd.canonicalize().map_err(|e| {
        MusedError::Validation(format!(
            "workspace directory not found {}: {e}",
            cwd.display()
        ))
    })?;
    if !root.is_dir() {
        return Err(MusedError::Validation(format!(
            "workspace directory not found: {}",
            root.display()
        )));
    }
    let walker = WalkBuilder::new(&root)
        .hidden(false)
        .git_ignore(true)
        .git_global(false)
        .git_exclude(true)
        .require_git(false)
        .parents(false)
        .follow_links(false)
        .filter_entry(|entry| {
            if entry.depth() == 0 {
                return true;
            }
            let name = entry.file_name().to_str().unwrap_or("");
            if entry.file_type().is_some_and(|ft| ft.is_dir()) {
                return !is_excluded_dir_name(name);
            }
            name != ".DS_Store"
        })
        .build();
    let mut candidates: Vec<(String, PathBuf)> = Vec::new();
    for entry in walker.flatten() {
        if entry.depth() == 0 {
            continue;
        }
        let path = entry.path();
        if path.is_symlink() {
            let Ok(target) = path.canonicalize() else {
                continue;
            };
            if !target.starts_with(&root) || !target.is_file() {
                continue;
            }
        } else if !path.is_file() {
            continue;
        }
        if let Ok(rel) = path.strip_prefix(&root) {
            let rel_posix = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            candidates.push((rel_posix, path.to_path_buf()));
        }
    }
    candidates.sort_by(|a, b| a.0.cmp(&b.0));
    let mut selected = Vec::new();
    let mut cumulative: u64 = 0;
    for (rel_posix, abs_path) in candidates {
        let Ok(meta) = fs::metadata(&abs_path) else {
            continue;
        };
        let size = meta.len();
        if size > max_file_bytes {
            continue;
        }
        if cumulative.saturating_add(size) > max_total_bytes {
            continue;
        }
        cumulative += size;
        selected.push(WorkspaceCandidate {
            identity: FileIdentity::from_metadata(&meta, 0),
            preview: WorkspacePreviewFile {
                path: rel_posix,
                abs_path,
                size,
            },
        });
    }
    Ok(selected)
}

/// Preview scan: same walk, exclusions, sort, and caps as
/// [`scan_workspace_files`], but reads no file contents and computes
/// no hashes. For dry-run / permission-preview listings only.
pub fn scan_workspace_preview(
    cwd: &Path,
    max_file_bytes: u64,
    max_total_bytes: u64,
) -> Result<Vec<WorkspacePreviewFile>, MusedError> {
    Ok(
        select_workspace_candidates(cwd, max_file_bytes, max_total_bytes)?
            .into_iter()
            .map(|c| c.preview)
            .collect(),
    )
}

/// Scan a workspace respecting `.gitignore` rules (via `ignore` crate), standard VCS/build dir
/// excludes, and size caps ONLY.
///
/// **Intentionally applies ZERO filename-based secret denylist**: dotfiles such as `.env` are
/// included unless excluded by `.gitignore`.
///
/// Selected files are hashed with bounded parallelism
/// ([`crate::hash::HASH_CONCURRENCY`]); results stay in sorted path
/// order. Files that fail to hash are dropped (their cap slot is not
/// reused, keeping selection deterministic).
pub fn scan_workspace_files(
    cwd: &Path,
    max_file_bytes: u64,
    max_total_bytes: u64,
) -> Result<Vec<WorkspaceFile>, MusedError> {
    Ok(scan_workspace_files_with_reuse(cwd, max_file_bytes, max_total_bytes, None)?.0)
}

/// Recorded hash + identity from a previous push, keyed by rel path.
struct ReuseEntry {
    sha256: String,
    size: u64,
    identity: FileIdentity,
}

/// Scan like [`scan_workspace_files`], but a candidate whose snapshot
/// identity exactly matches a recorded non-racily-clean identity (see
/// [`FileIdentity`]) reuses the recorded hash without reading the
/// file. Everything else is hashed (bounded-parallel, sorted order).
/// Returns the files plus, per file, the identity to persist beside
/// its hash (`None` when unavailable or the file changed mid-hash).
fn scan_workspace_files_with_reuse(
    cwd: &Path,
    max_file_bytes: u64,
    max_total_bytes: u64,
    reuse: Option<&BTreeMap<String, ReuseEntry>>,
) -> Result<(Vec<WorkspaceFile>, Vec<Option<FileIdentity>>), MusedError> {
    let selected = select_workspace_candidates(cwd, max_file_bytes, max_total_bytes)?;
    // Partition: identity-reused slots are filled now, the rest hash.
    let mut slots: Vec<Option<(String, Option<FileIdentity>)>> = Vec::with_capacity(selected.len());
    let mut hash_idx: Vec<usize> = Vec::new();
    for (i, candidate) in selected.iter().enumerate() {
        let reused = reuse
            .and_then(|map| map.get(&candidate.preview.path))
            .filter(|entry| {
                entry.size == candidate.preview.size
                    && entry.identity.size == entry.size
                    && entry.identity.reusable_against(candidate.identity.as_ref())
            });
        match reused {
            Some(entry) => slots.push(Some((entry.sha256.clone(), Some(entry.identity)))),
            None => {
                slots.push(None);
                hash_idx.push(i);
            }
        }
    }
    let paths: Vec<PathBuf> = hash_idx
        .iter()
        .map(|&i| selected[i].preview.abs_path.clone())
        .collect();
    let sizes: Vec<u64> = hash_idx.iter().map(|&i| selected[i].preview.size).collect();
    let hashes = sha256_files_parallel_with_identity(&paths, &sizes);
    for (&i, hashed) in hash_idx.iter().zip(hashes) {
        if let Ok(hashed) = hashed {
            slots[i] = Some((hashed.sha256, hashed.identity));
        }
    }
    let mut files = Vec::with_capacity(selected.len());
    let mut identities = Vec::with_capacity(selected.len());
    for (candidate, slot) in selected.into_iter().zip(slots) {
        let Some((sha256, identity)) = slot else {
            continue;
        };
        files.push(WorkspaceFile {
            path: candidate.preview.path,
            abs_path: candidate.preview.abs_path,
            size: candidate.preview.size,
            sha256,
        });
        identities.push(identity);
    }
    Ok((files, identities))
}

pub fn build_repo_map(files: &[WorkspaceFile], max_entries: usize, max_chars: usize) -> String {
    if files.is_empty() {
        return "(empty workspace)".to_string();
    }
    let mut lines = Vec::new();
    let mut used = 0usize;
    let mut shown = 0usize;
    for f in files {
        if shown >= max_entries {
            break;
        }
        let line = format!("- {} ({})", f.path, format_size(f.size));
        if used + line.len() + 1 > max_chars && !lines.is_empty() {
            break;
        }
        used += line.len() + 1;
        lines.push(line);
        shown += 1;
    }
    if files.len() > shown {
        lines.push(format!("... (+{} more files)", files.len() - shown));
    }
    lines.join("\n")
}

/// Validate `cwd`, delta-sync changed files to the Muse VM, and attach a plain-text repo map.
pub async fn push_cwd_to_vm(
    gw: &Gateway,
    cwd: &Path,
    store: Option<&WorkspaceStateStore>,
    remote_root: Option<&str>,
    max_bytes: Option<u64>,
    force: bool,
    env: Option<&EnvMap>,
) -> Result<Value, MusedError> {
    if !is_syncable_project_dir(cwd, env) {
        return Err(MusedError::Validation(format!(
            "directory is not a syncable project workspace: {}",
            cwd.display()
        )));
    }
    let resolved = cwd.canonicalize()?;
    let slug = project_slug(&resolved);
    let target_root = match remote_root {
        Some(r) => normalize_remote_path(r)?,
        None => format!("workspace/projects/{slug}"),
    };

    let owned_store;
    let state_store = match store {
        Some(s) => s,
        None => {
            owned_store = WorkspaceStateStore::from_env(env);
            &owned_store
        }
    };

    let prev_state = state_store.get(&resolved)?;
    let prev_files: BTreeMap<String, Value> = prev_state
        .get("files")
        .and_then(|v| v.as_object())
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();

    let cap = max_bytes.unwrap_or_else(|| get_auto_push_max_bytes(env));
    // Recorded identities let the scan reuse hashes for unchanged
    // files on a stat match (racily-clean entries re-hash; see
    // `FileIdentity`). Entries without an identity (older state,
    // ACP edits) hash once and are upgraded in the persisted state.
    let reuse: BTreeMap<String, ReuseEntry> = prev_files
        .iter()
        .filter_map(|(path, v)| {
            let identity: FileIdentity = serde_json::from_value(v.get("identity")?.clone()).ok()?;
            Some((
                path.clone(),
                ReuseEntry {
                    sha256: v.get("sha256")?.as_str()?.to_string(),
                    size: v.get("size")?.as_u64()?,
                    identity,
                },
            ))
        })
        .collect();
    let (current, identities) = scan_workspace_files_with_reuse(&resolved, cap, cap, Some(&reuse))?;
    let current_set: HashSet<&str> = current.iter().map(|f| f.path.as_str()).collect();

    let mut to_upload: Vec<(&WorkspaceFile, Option<FileIdentity>)> = Vec::new();
    let mut unchanged = 0usize;
    for (f, identity) in current.iter().zip(&identities) {
        let prev_hash = prev_files
            .get(&f.path)
            .and_then(|v| v.get("sha256"))
            .and_then(|v| v.as_str());
        if !force && prev_hash == Some(f.sha256.as_str()) {
            unchanged += 1;
        } else {
            to_upload.push((f, *identity));
        }
    }

    let to_delete: Vec<String> = prev_files
        .keys()
        .filter(|k| !current_set.contains(k.as_str()))
        .cloned()
        .collect();

    // Changed uploads and deletes run bounded-parallel over distinct
    // remote paths (uploads are current files, deletes are prior-only
    // files, so the sets cannot overlap). Results are reordered to the
    // original upload-then-delete order, so `uploaded`, `deleted`, and
    // `errors` stay deterministic regardless of completion order, and
    // `next_files` (the persisted hash state) advances only for
    // operations that actually succeeded.
    enum PushOp {
        Upload {
            path: String,
            abs_path: PathBuf,
            sha256: String,
            size: u64,
            identity: Option<FileIdentity>,
        },
        Delete {
            path: String,
        },
    }
    let mut ops: Vec<PushOp> = to_upload
        .iter()
        .map(|(f, identity)| PushOp::Upload {
            path: f.path.clone(),
            abs_path: f.abs_path.clone(),
            sha256: f.sha256.clone(),
            size: f.size,
            identity: *identity,
        })
        .collect();
    for rel in &to_delete {
        ops.push(PushOp::Delete { path: rel.clone() });
    }

    let mut results: Vec<(usize, PushOp, Result<usize, String>)> =
        stream::iter(ops.into_iter().enumerate().map(|(idx, op)| {
            let target_root = &target_root;
            async move {
                let result = match &op {
                    PushOp::Upload {
                        path,
                        abs_path,
                        sha256,
                        size,
                        ..
                    } => match fs::read(abs_path) {
                        Ok(raw) if raw.len() as u64 == *size && sha256_hex(&raw) == *sha256 => {
                            let fname = abs_path
                                .file_name()
                                .and_then(|n| n.to_str())
                                .unwrap_or("file");
                            let remote_path = format!("{target_root}/{path}");
                            upload_bytes_chunked(
                                gw,
                                &raw,
                                fname,
                                Some(&remote_path),
                                true,
                                DEFAULT_UPLOAD_CHUNK_BYTES,
                            )
                            .await
                            .map(|_| raw.len())
                            .map_err(|e| e.to_string())
                        }
                        Ok(_) => Err(format!("file changed during sync: {path}")),
                        Err(e) => Err(e.to_string()),
                    },
                    PushOp::Delete { path } => {
                        let remote_path = format!("{target_root}/{path}");
                        match gw
                            .request(
                                "fs.delete",
                                None,
                                Some(&json!({ "path": remote_path })),
                                None,
                                Duration::from_secs(30),
                            )
                            .await
                        {
                            Ok(_) => Ok(0),
                            Err(MusedError::Gateway { status: 404, .. }) => Ok(0),
                            Err(e) => Err(e.to_string()),
                        }
                    }
                };
                (idx, op, result)
            }
        }))
        .buffer_unordered(PUSH_CWD_CONCURRENCY)
        .collect()
        .await;
    results.sort_by_key(|(idx, _, _)| *idx);

    let mut uploaded = Vec::new();
    let mut deleted = Vec::new();
    let mut errors = Vec::new();
    let mut bytes_uploaded = 0usize;
    let mut next_files = prev_files.clone();
    // Identity upgrades: a file whose hash still matches the recorded
    // baseline gets its fresh identity (first capture, or a refreshed
    // `hashed_at` after racily-clean revalidation) persisted even when
    // nothing uploads, so the next push can reuse on stat alone.
    for (f, identity) in current.iter().zip(&identities) {
        let Some(entry) = next_files.get_mut(&f.path) else {
            continue;
        };
        if entry.get("sha256").and_then(|v| v.as_str()) != Some(f.sha256.as_str()) {
            continue;
        }
        if let Some(obj) = entry.as_object_mut() {
            match identity {
                Some(id) => {
                    obj.insert(
                        "identity".into(),
                        serde_json::to_value(id).unwrap_or(Value::Null),
                    );
                }
                None => {
                    obj.remove("identity");
                }
            }
        }
    }
    for (_, op, result) in results {
        match (op, result) {
            (
                PushOp::Upload {
                    path,
                    sha256,
                    size,
                    identity,
                    ..
                },
                Ok(bytes),
            ) => {
                uploaded.push(path.clone());
                bytes_uploaded += bytes;
                let mut entry = json!({ "sha256": sha256, "size": size });
                if let Some(id) = identity {
                    entry["identity"] = serde_json::to_value(id).unwrap_or(Value::Null);
                }
                next_files.insert(path, entry);
            }
            (PushOp::Upload { path, .. }, Err(error)) => {
                errors.push(json!({ "op": "upload", "path": path, "error": error }));
            }
            (PushOp::Delete { path }, Ok(_)) => {
                next_files.remove(&path);
                deleted.push(path);
            }
            (PushOp::Delete { path }, Err(error)) => {
                errors.push(json!({ "op": "delete", "path": path, "error": error }));
            }
        }
    }

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    if !uploaded.is_empty()
        || !deleted.is_empty()
        || prev_files.is_empty()
        || next_files != prev_files
    {
        state_store.set(
            &resolved,
            json!({
                "cwd": resolved.display().to_string(),
                "slug": slug,
                "remote_root": target_root,
                "updated_at": now,
                "files": next_files,
            }),
        )?;
    }

    let repo_map = build_repo_map(&current, 200, 12000);
    Ok(json!({
        "ok": errors.is_empty(),
        "cwd": resolved.display().to_string(),
        "slug": slug,
        "remote_root": target_root,
        "total_files": current.len(),
        "uploaded": uploaded,
        "deleted": deleted,
        "unchanged": unchanged,
        "bytes_uploaded": bytes_uploaded,
        "errors": errors,
        "repo_map": repo_map,
    }))
}

/// Report returned by [`validate_and_apply_patch`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PatchReport {
    pub ok: bool,
    pub checked: bool,
    pub applied: bool,
    pub files: Vec<String>,
    pub touches_git: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub fn looks_like_unified_diff(text: &str) -> bool {
    if text.trim().is_empty() {
        return false;
    }
    let has_diff_git = diff_git_re().is_match(text);
    let has_headers = diff_header_minus_re().is_match(text) && diff_header_plus_re().is_match(text);
    let has_hunk = hunk_header_re().is_match(text);
    (has_headers && has_hunk) || (has_diff_git && (has_hunk || has_headers))
}

fn clean_diff_path(raw: &str) -> Option<String> {
    let mut cleaned = raw.trim().trim_matches('"');
    if cleaned.is_empty() || cleaned == "/dev/null" {
        return None;
    }
    if let Some(rest) = cleaned
        .strip_prefix("a/")
        .or_else(|| cleaned.strip_prefix("b/"))
    {
        cleaned = rest;
    }
    Some(cleaned.to_string())
}

/// Extract all source (`a/`, `---`) and target (`b/`, `+++`) paths touched by a unified diff.
pub fn parse_unified_diff_paths(diff_text: &str) -> Vec<String> {
    let mut paths = Vec::new();
    let mut seen = HashSet::new();
    let mut add = |raw: &str| {
        if let Some(cleaned) = clean_diff_path(raw) {
            if seen.insert(cleaned.clone()) {
                paths.push(cleaned);
            }
        }
    };
    for caps in diff_git_re().captures_iter(diff_text) {
        add(&caps[1]);
        add(&caps[2]);
    }
    for caps in diff_header_minus_re().captures_iter(diff_text) {
        add(&caps[1]);
    }
    for caps in diff_header_plus_re().captures_iter(diff_text) {
        add(&caps[1]);
    }
    paths
}

pub fn patch_touches_git(paths: &[String]) -> bool {
    paths
        .iter()
        .any(|p| p.split('/').any(|seg| seg.eq_ignore_ascii_case(".git")))
}

fn validate_patch_paths_confined(root: &Path, rel_paths: &[String]) -> Result<(), String> {
    if rel_paths.is_empty() {
        return Err("patch does not specify any target file paths".to_string());
    }
    for raw in rel_paths {
        if raw.contains('\0') || raw.contains('\\') {
            return Err(format!("invalid path in patch: {raw:?}"));
        }
        if raw.starts_with('/') || windows_drive_re().is_match(raw) {
            return Err(format!("absolute path rejected in patch: {raw:?}"));
        }
        let parts: Vec<&str> = raw
            .split('/')
            .filter(|p| !p.is_empty() && *p != ".")
            .collect();
        if parts.is_empty() || parts.contains(&"..") {
            return Err(format!("path traversal rejected in patch: {raw:?}"));
        }
        let mut candidate = root.to_path_buf();
        for p in &parts {
            candidate.push(p);
        }
        // Check symlinks along existing ancestors
        let mut cur = candidate.as_path();
        while !cur.exists() {
            match cur.parent() {
                Some(parent) => cur = parent,
                None => break,
            }
        }
        if let Ok(canon) = cur.canonicalize() {
            if !canon.starts_with(root) {
                return Err(format!("patch path escapes workspace root: {raw:?}"));
            }
        }
    }
    Ok(())
}

/// Validate a unified diff (checking `a/`, `b/`, `---`, `+++` for confinement, flagging `.git/**`
/// targets, and never probing multiline/NUL strings as filesystem paths) and optionally apply it
/// with `git apply`.
pub fn validate_and_apply_patch(
    cwd: &Path,
    patch_input: &str,
    apply: bool,
) -> Result<PatchReport, MusedError> {
    let root = match cwd.canonicalize() {
        Ok(p) if p.is_dir() => p,
        _ => {
            return Ok(PatchReport {
                ok: false,
                checked: false,
                applied: false,
                files: Vec::new(),
                touches_git: false,
                error: Some(format!("workspace not found: {}", cwd.display())),
            });
        }
    };

    // Never probe multiline or NUL-containing strings as filesystem paths!
    let diff_text = if looks_like_unified_diff(patch_input)
        || patch_input.contains('\n')
        || patch_input.contains('\r')
        || patch_input.contains('\0')
    {
        patch_input.to_string()
    } else {
        let maybe_file = Path::new(patch_input);
        if maybe_file.is_file() {
            fs::read_to_string(maybe_file).unwrap_or_else(|_| patch_input.to_string())
        } else {
            patch_input.to_string()
        }
    };

    if !looks_like_unified_diff(&diff_text) {
        return Ok(PatchReport {
            ok: false,
            checked: false,
            applied: false,
            files: Vec::new(),
            touches_git: false,
            error: Some("input is not a valid unified diff".to_string()),
        });
    }

    let files = parse_unified_diff_paths(&diff_text);
    let touches_git = patch_touches_git(&files);
    if let Err(err) = validate_patch_paths_confined(&root, &files) {
        return Ok(PatchReport {
            ok: false,
            checked: false,
            applied: false,
            files,
            touches_git,
            error: Some(err),
        });
    }

    let run_git_apply = |extra_args: &[&str]| -> Result<(), String> {
        let mut child = Command::new("git")
            .arg("apply")
            .args(extra_args)
            .arg("-p1")
            .current_dir(&root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("failed to run git apply: {e}"))?;
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(diff_text.as_bytes());
        }
        let output = child
            .wait_with_output()
            .map_err(|e| format!("git apply failed: {e}"))?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
            let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
            let detail = if !stderr.is_empty() { stderr } else { stdout };
            return Err(if detail.is_empty() {
                format!("git apply exited with status {}", output.status)
            } else {
                detail
            });
        }
        Ok(())
    };

    if let Err(err) = run_git_apply(&["--check"]) {
        return Ok(PatchReport {
            ok: false,
            checked: false,
            applied: false,
            files,
            touches_git,
            error: Some(err),
        });
    }

    if !apply {
        return Ok(PatchReport {
            ok: true,
            checked: true,
            applied: false,
            files,
            touches_git,
            error: None,
        });
    }

    if let Err(err) = run_git_apply(&[]) {
        return Ok(PatchReport {
            ok: false,
            checked: true,
            applied: false,
            files,
            touches_git,
            error: Some(err),
        });
    }

    Ok(PatchReport {
        ok: true,
        checked: true,
        applied: true,
        files,
        touches_git,
        error: None,
    })
}
