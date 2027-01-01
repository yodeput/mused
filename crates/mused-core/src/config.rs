//! Cross-platform paths, environment overrides, file locking, and atomic 0600 storage.

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use fs2::FileExt;
use rand::RngCore;
use serde::Serialize;
use serde_json::{Map, Value};
use tempfile::Builder as TempFileBuilder;

use crate::error::MusedError;

/// Default account folder name under `<config_dir>/accounts/`.
pub const DEFAULT_ACCOUNT: &str = "default";

/// Injectable environment variable map for deterministic, thread-safe path resolution.
pub type EnvMap = BTreeMap<String, String>;

/// Resolved filesystem paths for `mused` configuration, state, caches, and downloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MusedPaths {
    pub config_dir: PathBuf,
    pub data_dir: PathBuf,
    pub state_dir: PathBuf,
    pub cache_dir: PathBuf,
    pub download_dir: PathBuf,
    pub config_file: PathBuf,
    pub accounts_dir: PathBuf,
    pub account_dir: PathBuf,
    pub auth_file: PathBuf,
    pub cookies_file: PathBuf,
    pub legacy_cookies_file: PathBuf,
    pub sessions_file: PathBuf,
    pub workspaces_file: PathBuf,
    pub projects_file: PathBuf,
}

fn get_env(env: Option<&EnvMap>, name: &str) -> Option<String> {
    let raw = match env {
        Some(map) => map.get(name).cloned(),
        None => env::var(name).ok(),
    }?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

pub(crate) fn home_from_env(env: Option<&EnvMap>) -> PathBuf {
    if let Some(val) = get_env(env, "HOME").or_else(|| get_env(env, "USERPROFILE")) {
        return PathBuf::from(val);
    }
    dirs::home_dir().unwrap_or_else(|| PathBuf::from("."))
}

pub(crate) fn expand_tilde(raw: &str, home: &Path) -> PathBuf {
    if raw == "~" {
        return home.to_path_buf();
    }
    if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        return home.join(rest);
    }
    PathBuf::from(raw)
}

/// Resolve all `mused` paths using `MUSED_*` -> `XDG_*` -> home defaults.
pub fn resolve_paths(env: Option<&EnvMap>) -> MusedPaths {
    let home = home_from_env(env);

    let config_dir = if let Some(v) = get_env(env, "MUSED_CONFIG_DIR") {
        expand_tilde(&v, &home)
    } else if let Some(v) = get_env(env, "XDG_CONFIG_HOME") {
        expand_tilde(&v, &home).join("mused")
    } else {
        home.join(".config").join("mused")
    };

    let data_dir = if let Some(v) = get_env(env, "MUSED_DATA_DIR") {
        expand_tilde(&v, &home)
    } else if let Some(v) = get_env(env, "XDG_DATA_HOME") {
        expand_tilde(&v, &home).join("mused")
    } else {
        home.join(".local").join("share").join("mused")
    };

    let state_dir = if let Some(v) = get_env(env, "XDG_STATE_HOME") {
        expand_tilde(&v, &home).join("mused")
    } else {
        home.join(".local").join("state").join("mused")
    };

    let cache_dir = if let Some(v) = get_env(env, "XDG_CACHE_HOME") {
        expand_tilde(&v, &home).join("mused")
    } else {
        home.join(".cache").join("mused")
    };

    let download_dir = if let Some(v) = get_env(env, "MUSED_DOWNLOAD_DIR") {
        expand_tilde(&v, &home)
    } else {
        data_dir.join("downloads")
    };

    let accounts_dir = config_dir.join("accounts");
    let account_dir = accounts_dir.join(DEFAULT_ACCOUNT);

    let auth_file = if let Some(v) =
        get_env(env, "MUSED_AUTH_FILE").or_else(|| get_env(env, "MUSED_COOKIES_FILE"))
    {
        expand_tilde(&v, &home)
    } else {
        account_dir.join("auth.json")
    };

    let legacy_cookies_file = config_dir.join("cookies.txt");

    MusedPaths {
        config_file: config_dir.join("config.json"),
        sessions_file: account_dir.join("sessions.json"),
        workspaces_file: account_dir.join("workspaces.json"),
        projects_file: account_dir.join("projects.json"),
        cookies_file: auth_file.clone(),
        auth_file,
        legacy_cookies_file,
        accounts_dir,
        account_dir,
        config_dir,
        data_dir,
        state_dir,
        cache_dir,
        download_dir,
    }
}

/// Return the active auth/cookies path (defaulting to `accounts/default/auth.json`).
///
/// If no explicit `MUSED_AUTH_FILE` / `MUSED_COOKIES_FILE` override is set and
/// `accounts/default/auth.json` does not exist yet, falls back read-only to a
/// legacy `<config_dir>/cookies.txt` if present.
pub fn resolve_auth_path(env: Option<&EnvMap>) -> PathBuf {
    let resolved = resolve_paths(env);
    resolve_cookies_path(Some(&resolved), env)
}

/// Companion helper matching the Python `resolve_cookies_path(paths, env)` signature.
pub fn resolve_cookies_path(paths: Option<&MusedPaths>, env: Option<&EnvMap>) -> PathBuf {
    let owned;
    let resolved = match paths {
        Some(p) => p,
        None => {
            owned = resolve_paths(env);
            &owned
        }
    };
    let explicit =
        get_env(env, "MUSED_AUTH_FILE").is_some() || get_env(env, "MUSED_COOKIES_FILE").is_some();
    if !explicit
        && resolved.auth_file == resolved.account_dir.join("auth.json")
        && !resolved.auth_file.exists()
        && resolved.legacy_cookies_file.exists()
    {
        return resolved.legacy_cookies_file.clone();
    }
    resolved.auth_file.clone()
}

/// Create `path` (and missing parents) and apply POSIX `0700` permissions.
pub fn ensure_private_dir(path: &Path) -> Result<(), MusedError> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

/// Acquire an exclusive advisory file lock on `<path>` (or `<path>.lock` if a target file is passed)
/// and execute `f` while holding it.
pub fn file_lock<T>(
    path: &Path,
    f: impl FnOnce() -> Result<T, MusedError>,
) -> Result<T, MusedError> {
    let lock_path = if path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e == "lock")
    {
        path.to_path_buf()
    } else {
        let mut s = path.as_os_str().to_os_string();
        s.push(".lock");
        PathBuf::from(s)
    };

    if let Some(parent) = lock_path.parent() {
        if !parent.as_os_str().is_empty() {
            ensure_private_dir(parent)?;
        }
    }

    let mut opts = OpenOptions::new();
    opts.create(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(&lock_path)?;
    FileExt::lock_exclusive(&file)?;

    struct UnlockGuard<'a>(&'a fs::File);
    impl Drop for UnlockGuard<'_> {
        fn drop(&mut self) {
            let _ = FileExt::unlock(self.0);
        }
    }
    let _guard = UnlockGuard(&file);
    f()
}

/// Write UTF-8 text atomically via a same-directory temporary file, `sync_all`, and rename.
pub fn atomic_write_text(path: &Path, content: &str, mode_0600: bool) -> Result<(), MusedError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    if !parent.as_os_str().is_empty() {
        ensure_private_dir(parent)?;
    }

    let mut tmp = TempFileBuilder::new()
        .prefix(".mused-tmp-")
        .tempfile_in(parent)?;

    #[cfg(unix)]
    if mode_0600 {
        use std::os::unix::fs::PermissionsExt;
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = mode_0600;

    tmp.as_file_mut().write_all(content.as_bytes())?;
    tmp.as_file_mut().sync_all()?;
    tmp.persist(path).map_err(|e| MusedError::Io(e.error))?;

    #[cfg(unix)]
    if mode_0600 {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }

    Ok(())
}

/// Serialize `value` as pretty JSON with trailing newline and write atomically.
pub fn atomic_write_json<T: Serialize>(
    path: &Path,
    value: &T,
    mode_0600: bool,
) -> Result<(), MusedError> {
    let mut content = serde_json::to_string_pretty(value)
        .map_err(|e| MusedError::Config(format!("failed to serialize JSON: {e}")))?;
    content.push('\n');
    atomic_write_text(path, &content, mode_0600)
}

/// Read and parse a JSON file, returning `None` if missing or malformed.
pub fn read_json_file(path: &Path) -> Option<Value> {
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

/// What an update closure did to a cached JSON store; see
/// [`cached_json_store_update`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CachedStoreDisposition {
    /// Data was not mutated (read-only or no-op update); keep the cache.
    Unchanged,
    /// Data was mutated and written through to disk before returning;
    /// the cache identity is refreshed from the file just written.
    Saved,
    /// Data may have been mutated without a matching write; drop the cache
    /// so the next access reloads from disk.
    Discard,
}

/// Identity of a store file, revalidated by `stat` under the store's file
/// lock on every access. An external writer is seen whenever it changes
/// the inode (atomic rename), size, mtime, or ctime. ctime cannot be
/// reset with `utimens`, so the only residual blind spot is an in-place,
/// same-size rewrite that lands within one timestamp tick of the cached
/// write on a coarse-granularity filesystem. Where no identity is
/// available (non-Unix), the cache is never served and every access
/// reloads, exactly as before caching existed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StoreFileIdentity {
    Missing,
    Present {
        dev: u64,
        ino: u64,
        size: u64,
        mtime: (i64, i64),
        ctime: (i64, i64),
    },
    Unavailable,
}

fn store_file_identity(path: &Path) -> StoreFileIdentity {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        match fs::metadata(path) {
            Ok(m) => StoreFileIdentity::Present {
                dev: m.dev(),
                ino: m.ino(),
                size: m.len(),
                mtime: (m.mtime(), m.mtime_nsec()),
                ctime: (m.ctime(), m.ctime_nsec()),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => StoreFileIdentity::Missing,
            Err(_) => StoreFileIdentity::Unavailable,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        StoreFileIdentity::Unavailable
    }
}

struct CachedStoreEntry {
    identity: Option<StoreFileIdentity>,
    data: Option<Box<dyn std::any::Any + Send>>,
}

type StoreCacheRegistry = std::collections::HashMap<
    (&'static str, PathBuf),
    std::sync::Arc<std::sync::Mutex<CachedStoreEntry>>,
>;

fn store_cache_entry(
    kind: &'static str,
    path: &Path,
) -> std::sync::Arc<std::sync::Mutex<CachedStoreEntry>> {
    static REGISTRY: std::sync::OnceLock<std::sync::Mutex<StoreCacheRegistry>> =
        std::sync::OnceLock::new();
    // Key by canonical path so differently-spelled references to the same
    // store share one entry; a not-yet-created store keys by its canonical
    // parent plus file name.
    let key_path =
        path.canonicalize()
            .unwrap_or_else(|_| match (path.parent(), path.file_name()) {
                (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => parent
                    .canonicalize()
                    .map(|p| p.join(name))
                    .unwrap_or_else(|_| path.to_path_buf()),
                _ => path.to_path_buf(),
            });
    let registry = REGISTRY.get_or_init(|| std::sync::Mutex::new(StoreCacheRegistry::new()));
    let mut guard = registry.lock().unwrap_or_else(|p| p.into_inner());
    guard
        .entry((kind, key_path))
        .or_insert_with(|| {
            std::sync::Arc::new(std::sync::Mutex::new(CachedStoreEntry {
                identity: None,
                data: None,
            }))
        })
        .clone()
}

/// Run `f` against the parsed contents of a JSON state store, serving an
/// in-process cache when the file identity is unchanged.
///
/// The store's exclusive file lock is held for the whole access and the
/// file is `stat`-revalidated under it, so a write by another process is
/// picked up on the next access. `load` parses the file (moving values
/// out of the parsed root) only on a cache miss. Lock ordering is always
/// file lock, then the per-store cache lock.
pub fn cached_json_store_read<T, R>(
    kind: &'static str,
    path: &Path,
    lock_path: &Path,
    load: impl FnOnce(&Path) -> T,
    f: impl FnOnce(&T) -> Result<R, MusedError>,
) -> Result<R, MusedError>
where
    T: std::any::Any + Send,
{
    cached_json_store(kind, path, lock_path, load, |data| {
        f(data).map(|r| (r, CachedStoreDisposition::Unchanged))
    })
}

/// Mutable variant of [`cached_json_store_read`]. The closure must report
/// honestly via [`CachedStoreDisposition`]: mutate-and-write-through is
/// `Saved` (durability is unchanged; there is no write-behind), a no-op
/// that mutated nothing is `Unchanged`, anything else is `Discard`. An
/// error return always drops the cache.
pub fn cached_json_store_update<T, R>(
    kind: &'static str,
    path: &Path,
    lock_path: &Path,
    load: impl FnOnce(&Path) -> T,
    f: impl FnOnce(&mut T) -> Result<(R, CachedStoreDisposition), MusedError>,
) -> Result<R, MusedError>
where
    T: std::any::Any + Send,
{
    cached_json_store(kind, path, lock_path, load, f)
}

fn cached_json_store<T, R>(
    kind: &'static str,
    path: &Path,
    lock_path: &Path,
    load: impl FnOnce(&Path) -> T,
    f: impl FnOnce(&mut T) -> Result<(R, CachedStoreDisposition), MusedError>,
) -> Result<R, MusedError>
where
    T: std::any::Any + Send,
{
    file_lock(lock_path, || {
        let entry = store_cache_entry(kind, path);
        let mut guard = match entry.lock() {
            Ok(g) => g,
            Err(poisoned) => {
                // A previous closure panicked mid-access; its mutation
                // state is unknown, so reload rather than trust the data.
                let mut g = poisoned.into_inner();
                g.identity = None;
                g.data = None;
                g
            }
        };
        let identity = store_file_identity(path);
        let hit = identity != StoreFileIdentity::Unavailable
            && guard.identity == Some(identity)
            && guard.data.as_ref().is_some_and(|d| d.is::<T>());
        if !hit {
            guard.data = Some(Box::new(load(path)));
            guard.identity = match identity {
                StoreFileIdentity::Unavailable => None,
                id => Some(id),
            };
        }
        let data = guard
            .data
            .as_mut()
            .and_then(|d| d.downcast_mut::<T>())
            .expect("cached store data type matches its kind");
        match f(data) {
            Ok((result, CachedStoreDisposition::Unchanged)) => Ok(result),
            Ok((result, CachedStoreDisposition::Saved)) => {
                guard.identity = match store_file_identity(path) {
                    StoreFileIdentity::Unavailable => None,
                    id => Some(id),
                };
                Ok(result)
            }
            Ok((result, CachedStoreDisposition::Discard)) => {
                guard.identity = None;
                guard.data = None;
                Ok(result)
            }
            Err(e) => {
                guard.identity = None;
                guard.data = None;
                Err(e)
            }
        }
    })
}

fn generate_node_id() -> String {
    let mut bytes = [0u8; 8];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// Load `config.json`, initializing a persistent 16-hex `node_id` on first run.
pub fn load_config(env: Option<&EnvMap>) -> Result<Map<String, Value>, MusedError> {
    let paths = resolve_paths(env);
    load_config_at(&paths, env)
}

/// Load `config.json` from an explicit `MusedPaths`.
pub fn load_config_at(
    paths: &MusedPaths,
    env: Option<&EnvMap>,
) -> Result<Map<String, Value>, MusedError> {
    let lock_path = paths.config_dir.join(".config.lock");
    let mut cfg = file_lock(&lock_path, || {
        let raw = read_json_file(&paths.config_file);
        let mut dirty = !paths.config_file.exists();
        let mut map = match raw {
            Some(Value::Object(m)) => m,
            _ => {
                dirty = true;
                Map::new()
            }
        };

        let needs_node_id = match map.get("node_id") {
            Some(Value::String(s)) => s.trim().is_empty(),
            _ => true,
        };
        if needs_node_id {
            map.insert("node_id".to_string(), Value::String(generate_node_id()));
            dirty = true;
        }

        if dirty {
            atomic_write_json(&paths.config_file, &map, true)?;
        }
        Ok(map)
    })?;

    if let Some(node_id) = get_env(env, "MUSED_NODE_ID") {
        cfg.insert("node_id".to_string(), Value::String(node_id));
    }
    if let Some(vm_id) = get_env(env, "MUSED_VM_ID") {
        cfg.insert("vm_id".to_string(), Value::String(vm_id));
    }
    Ok(cfg)
}

/// Persist `config.json` atomically under the config file lock with `0600` mode.
pub fn save_config(cfg: &Map<String, Value>, env: Option<&EnvMap>) -> Result<(), MusedError> {
    let paths = resolve_paths(env);
    save_config_at(cfg, &paths)
}

/// Persist `config.json` at an explicit `MusedPaths`.
pub fn save_config_at(cfg: &Map<String, Value>, paths: &MusedPaths) -> Result<(), MusedError> {
    let lock_path = paths.config_dir.join(".config.lock");
    file_lock(&lock_path, || {
        atomic_write_json(&paths.config_file, cfg, true)
    })
}

/// Parse a boolean environment variable.
pub fn env_bool(name: &str, default: bool, env: Option<&EnvMap>) -> bool {
    match get_env(env, name).map(|s| s.to_ascii_lowercase()) {
        Some(ref v) if matches!(v.as_str(), "1" | "true" | "yes" | "on") => true,
        Some(ref v) if matches!(v.as_str(), "0" | "false" | "no" | "off") => false,
        _ => default,
    }
}

/// Parse an integer environment variable, falling back to `default` on error.
pub fn env_int(name: &str, default: i64, env: Option<&EnvMap>) -> i64 {
    get_env(env, name)
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(default)
}

/// Parse a float environment variable, falling back to `default` on error.
pub fn env_float(name: &str, default: f64, env: Option<&EnvMap>) -> f64 {
    get_env(env, name)
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(default)
}
