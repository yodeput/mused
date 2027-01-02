//! Cross-platform paths, environment overrides, file locking, and atomic 0600 storage.

use std::collections::BTreeMap;
use std::env;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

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

/// Config directory only (`MUSED_CONFIG_DIR` -> `XDG_CONFIG_HOME` ->
/// home default), for hot paths that need no other resolved path.
pub(crate) fn config_dir_from_env(env: Option<&EnvMap>, home: &Path) -> PathBuf {
    if let Some(v) = get_env(env, "MUSED_CONFIG_DIR") {
        expand_tilde(&v, home)
    } else if let Some(v) = get_env(env, "XDG_CONFIG_HOME") {
        expand_tilde(&v, home).join("mused")
    } else {
        home.join(".config").join("mused")
    }
}

/// Resolve all `mused` paths using `MUSED_*` -> `XDG_*` -> home defaults.
pub fn resolve_paths(env: Option<&EnvMap>) -> MusedPaths {
    let home = home_from_env(env);

    let config_dir = config_dir_from_env(env, &home);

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

/// Fast 128-bit content hash used only to revalidate a racily-clean
/// cache entry (see [`cached_json_store_read`]). It is not a security
/// boundary: anyone who can rewrite the store file can already replace
/// its contents outright. Two independent 64-bit lanes make an accidental
/// same-size collision negligible while staying far cheaper than parsing.
pub type StoreContentHash = [u8; 16];

/// What an update closure did to a cached JSON store; see
/// [`cached_json_store_update`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CachedStoreDisposition {
    /// Data was not mutated (read-only or no-op update); keep the cache.
    Unchanged,
    /// Data was mutated and written through to disk before returning;
    /// the cache identity is refreshed from the file just written. The
    /// hash, when supplied via [`CachedStoreDisposition::saved_bytes`],
    /// is the hash of the exact bytes written and lets a racily-clean
    /// entry be revalidated without re-parsing. `None` forces a reload
    /// on the next access while the entry is racily-clean.
    Saved(Option<StoreContentHash>),
    /// Data may have been mutated without a matching write; drop the cache
    /// so the next access reloads from disk.
    Discard,
}

impl CachedStoreDisposition {
    /// `Saved` disposition carrying the hash of the exact bytes written.
    pub fn saved_bytes(content: &[u8]) -> Self {
        Self::Saved(Some(store_content_hash(content)))
    }

    /// `Saved` disposition without a content hash; a racily-clean entry
    /// reloads on its next access instead of hash-revalidating.
    pub fn saved_unknown() -> Self {
        Self::Saved(None)
    }
}

struct StoreContentHasher {
    lane1: u64,
    lane2: u64,
    total: u64,
    pending: [u8; 8],
    pending_len: usize,
}

impl StoreContentHasher {
    const MULT1: u64 = 0x517c_c1b7_2722_0a95;
    const MULT2: u64 = 0x9e37_79b9_7f4a_7c15;

    fn new() -> Self {
        Self {
            lane1: 0x243f_6a88_85a3_08d3,
            lane2: 0x1319_8a2e_0370_7344,
            total: 0,
            pending: [0; 8],
            pending_len: 0,
        }
    }

    fn absorb(&mut self, chunk: u64) {
        self.lane1 = (self.lane1.rotate_left(5) ^ chunk).wrapping_mul(Self::MULT1);
        self.lane2 = (self.lane2.rotate_left(11) ^ chunk.swap_bytes()).wrapping_mul(Self::MULT2);
    }

    fn update(&mut self, mut bytes: &[u8]) {
        self.total = self.total.wrapping_add(bytes.len() as u64);
        if self.pending_len > 0 {
            let take = (8 - self.pending_len).min(bytes.len());
            self.pending[self.pending_len..self.pending_len + take].copy_from_slice(&bytes[..take]);
            self.pending_len += take;
            bytes = &bytes[take..];
            if self.pending_len == 8 {
                let chunk = u64::from_le_bytes(self.pending);
                self.absorb(chunk);
                self.pending = [0; 8];
                self.pending_len = 0;
            }
        }
        let mut chunks = bytes.chunks_exact(8);
        for chunk in &mut chunks {
            self.absorb(u64::from_le_bytes(chunk.try_into().expect("8-byte chunk")));
        }
        let rest = chunks.remainder();
        if !rest.is_empty() {
            self.pending[..rest.len()].copy_from_slice(rest);
            self.pending_len = rest.len();
        }
    }

    fn finalize(mut self) -> StoreContentHash {
        if self.pending_len > 0 {
            // Length-tagged tail so trailing zero bytes cannot alias a
            // shorter input with the same final chunk.
            self.pending[self.pending_len] = 0x80;
            let chunk =
                u64::from_le_bytes(self.pending) ^ (self.pending_len as u64).rotate_left(56);
            self.absorb(chunk);
        }
        self.absorb(self.total ^ 0xa409_3822_299f_31d0);
        fn avalanche(mut x: u64) -> u64 {
            x ^= x >> 30;
            x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x ^= x >> 27;
            x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
            x ^ (x >> 31)
        }
        let mut out = [0; 16];
        out[..8].copy_from_slice(&avalanche(self.lane1).to_le_bytes());
        out[8..].copy_from_slice(&avalanche(self.lane2).to_le_bytes());
        out
    }
}

fn store_content_hash(bytes: &[u8]) -> StoreContentHash {
    let mut hasher = StoreContentHasher::new();
    hasher.update(bytes);
    hasher.finalize()
}

fn hash_store_file(path: &Path) -> Option<StoreContentHash> {
    let mut file = fs::File::open(path).ok()?;
    let mut hasher = StoreContentHasher::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        match file.read(&mut buf) {
            Ok(0) => return Some(hasher.finalize()),
            Ok(n) => hasher.update(&buf[..n]),
            Err(_) => return None,
        }
    }
}

/// Identity of a store file, revalidated by `stat` under the store's file
/// lock on every access. An external writer is seen whenever it changes
/// the inode (atomic rename), size, mtime, or ctime. ctime cannot be
/// reset with `utimens`, so the residual blind spot is an in-place,
/// same-size rewrite that lands within one timestamp tick of the cached
/// read/write on a coarse-granularity filesystem, leaving the whole
/// identity unchanged. That is closed with git's racily-clean rule: an
/// entry whose mtime or ctime falls in the same one-second tick as (or
/// after) the instant it was read is not trusted on identity alone;
/// its content hash is revalidated on every access until a revalidation
/// happens in a later tick than both timestamps, after which identity
/// alone is trusted again. A freshly written own file is therefore
/// racily-clean for the remainder of its tick, during which reads and
/// no-op updates pay one streaming hash of the file instead of a parse.
/// Where no identity is available (non-Unix), the cache is never served
/// and every access reloads, exactly as before caching existed.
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

/// `(unix_seconds, nanoseconds)` instant an entry was read or revalidated.
type StoreTimestamp = (i64, i64);

fn store_now() -> StoreTimestamp {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.as_secs() as i64, d.subsec_nanos() as i64))
        .unwrap_or((0, 0))
}

impl StoreFileIdentity {
    /// Git racily-clean test at one-second tick granularity: the entry
    /// is racy unless both timestamps are strictly older than the tick
    /// in which the content was read. Comparing whole seconds (not the
    /// exact nanosecond instant) is what makes a same-tick rewrite on a
    /// coarse-granularity filesystem detectable: its timestamps can
    /// compare equal to the cached identity even though it landed after
    /// the read.
    fn is_racy_at(self, read_at: StoreTimestamp) -> bool {
        match self {
            StoreFileIdentity::Present { mtime, ctime, .. } => {
                mtime.0 >= read_at.0 || ctime.0 >= read_at.0
            }
            StoreFileIdentity::Missing | StoreFileIdentity::Unavailable => false,
        }
    }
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
    /// Instant the cached content was read or last hash-revalidated.
    read_at: Option<StoreTimestamp>,
    /// Hash of the exact bytes `data` was parsed from (or written as),
    /// kept only while the entry is racily-clean.
    content_hash: Option<StoreContentHash>,
    data: Option<Box<dyn std::any::Any + Send>>,
}

impl CachedStoreEntry {
    fn clear(&mut self) {
        self.identity = None;
        self.read_at = None;
        self.content_hash = None;
        self.data = None;
    }
}

/// Cache-slot registry plus memoized canonical keys.
///
/// The memos only choose which cache slot an access uses; they never
/// decide what content is served. Every access still takes the store's
/// file lock, `stat`-revalidates the identity of the *actual* path it
/// was given (with racily-clean hash revalidation), and loads/writes
/// that actual path. A stale memo (symlink repointed, parent replaced,
/// file created after a miss) therefore cannot serve another file's
/// contents: the identity check misses and the entry reloads from the
/// path actually requested. The worst case is two slots for one file
/// (extra parses, each identity-validated) or one slot shared by two
/// files (reload on every switch), never wrong data beyond the
/// identity blind spots already documented on `StoreFileIdentity`.
/// Both memos and the slot registry are pruned at a fixed cap so a
/// long-lived process touching many temp stores stays bounded;
/// pruning a slot only forces a re-parse on its next access.
#[derive(Default)]
struct StoreCacheRegistry {
    entries: std::collections::HashMap<
        (&'static str, PathBuf),
        std::sync::Arc<std::sync::Mutex<CachedStoreEntry>>,
    >,
    /// (kind, raw path as given) -> slot, skipping canonicalization.
    memo: std::collections::HashMap<
        (&'static str, PathBuf),
        std::sync::Arc<std::sync::Mutex<CachedStoreEntry>>,
    >,
    /// Raw path as given -> canonical key path.
    canonical_memo: std::collections::HashMap<PathBuf, PathBuf>,
}

const STORE_CACHE_MEMO_CAP: usize = 128;
const STORE_CACHE_ENTRY_CAP: usize = 64;

fn store_cache_registry() -> &'static std::sync::Mutex<StoreCacheRegistry> {
    static REGISTRY: std::sync::OnceLock<std::sync::Mutex<StoreCacheRegistry>> =
        std::sync::OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(StoreCacheRegistry::default()))
}

/// Canonical key for a store path, memoized by the raw spelling.
/// Differently-spelled references to the same store share one key; a
/// not-yet-created store keys by its canonical parent plus file name.
/// See `StoreCacheRegistry` for why a stale memo is safe.
pub(crate) fn canonical_store_path(path: &Path) -> PathBuf {
    {
        let guard = store_cache_registry()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(key) = guard.canonical_memo.get(path) {
            return key.clone();
        }
    }
    let key_path =
        path.canonicalize()
            .unwrap_or_else(|_| match (path.parent(), path.file_name()) {
                (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => parent
                    .canonicalize()
                    .map(|p| p.join(name))
                    .unwrap_or_else(|_| path.to_path_buf()),
                _ => path.to_path_buf(),
            });
    let mut guard = store_cache_registry()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if guard.canonical_memo.len() >= STORE_CACHE_MEMO_CAP {
        guard.canonical_memo.clear();
    }
    guard
        .canonical_memo
        .entry(path.to_path_buf())
        .or_insert_with(|| key_path.clone());
    key_path
}

fn store_cache_entry(
    kind: &'static str,
    path: &Path,
) -> std::sync::Arc<std::sync::Mutex<CachedStoreEntry>> {
    {
        let guard = store_cache_registry()
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(entry) = guard.memo.get(&(kind, path.to_path_buf())) {
            return entry.clone();
        }
    }
    let key_path = canonical_store_path(path);
    let mut guard = store_cache_registry()
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    if let Some(entry) = guard.memo.get(&(kind, path.to_path_buf())) {
        return entry.clone();
    }
    if guard.memo.len() >= STORE_CACHE_MEMO_CAP {
        guard.memo.clear();
    }
    if guard.entries.len() >= STORE_CACHE_ENTRY_CAP {
        // Prune slots nobody is holding; in-flight accesses keep theirs
        // alive through their `Arc` clone and stay identity-validated.
        guard
            .entries
            .retain(|_, entry| std::sync::Arc::strong_count(entry) > 1);
    }
    let entry = guard
        .entries
        .entry((kind, key_path))
        .or_insert_with(|| {
            std::sync::Arc::new(std::sync::Mutex::new(CachedStoreEntry {
                identity: None,
                read_at: None,
                content_hash: None,
                data: None,
            }))
        })
        .clone();
    guard.memo.insert((kind, path.to_path_buf()), entry.clone());
    entry
}

/// Run `f` against the parsed contents of a JSON state store, serving an
/// in-process cache when the file identity is unchanged.
///
/// The store's exclusive file lock is held for the whole access and the
/// file is `stat`-revalidated under it, so a write by another process is
/// picked up on the next access. `load` parses the exact bytes read
/// (moving values out of the parsed root) only on a cache miss or a
/// failed racily-clean revalidation; a missing or unreadable file loads
/// from empty bytes, preserving the old malformed-file behavior. An
/// entry read in the same one-second tick as the file's mtime/ctime is
/// racily-clean and is hash-revalidated on every access until a
/// revalidation lands in a later tick (see `StoreFileIdentity`). Lock
/// ordering is always file lock, then the per-store cache lock.
pub fn cached_json_store_read<T, R>(
    kind: &'static str,
    path: &Path,
    lock_path: &Path,
    load: impl FnOnce(&[u8]) -> T,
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
    load: impl FnOnce(&[u8]) -> T,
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
    load: impl FnOnce(&[u8]) -> T,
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
                g.clear();
                g
            }
        };
        let access_at = store_now();
        let identity = store_file_identity(path);
        let identity_matches = identity != StoreFileIdentity::Unavailable
            && guard.identity == Some(identity)
            && guard.data.as_ref().is_some_and(|d| d.is::<T>());
        // Racily-clean: identity matches but the content was read in the
        // same tick as (or before) the file timestamps, so an in-place
        // same-size rewrite could have left the identity unchanged.
        // Revalidate by content hash; only a mismatch (or an unknown
        // hash) pays a re-parse. Updating `read_at` on every successful
        // revalidation is what lets the entry age out: once a
        // revalidation lands in a later tick than both timestamps, the
        // hash is dropped and identity alone is trusted again. The
        // first access after the tick still revalidates, because the
        // rewrite could have landed inside the racy window.
        let racy = identity_matches
            && guard
                .read_at
                .is_none_or(|read_at| identity.is_racy_at(read_at));
        if !identity_matches {
            let bytes = fs::read(path).unwrap_or_default();
            guard.data = Some(Box::new(load(&bytes)));
            guard.identity = match identity {
                StoreFileIdentity::Unavailable => None,
                id => Some(id),
            };
            guard.read_at = match identity {
                StoreFileIdentity::Unavailable => None,
                _ => Some(access_at),
            };
            guard.content_hash = if identity.is_racy_at(access_at) {
                Some(store_content_hash(&bytes))
            } else {
                None
            };
        } else if racy {
            let current_hash = hash_store_file(path);
            if current_hash.is_none() || current_hash != guard.content_hash {
                let bytes = fs::read(path).unwrap_or_default();
                guard.data = Some(Box::new(load(&bytes)));
                guard.content_hash = if identity.is_racy_at(access_at) {
                    Some(store_content_hash(&bytes))
                } else {
                    None
                };
            } else if !identity.is_racy_at(access_at) {
                guard.content_hash = None;
            }
            guard.read_at = Some(access_at);
        }
        let data = guard
            .data
            .as_mut()
            .and_then(|d| d.downcast_mut::<T>())
            .expect("cached store data type matches its kind");
        match f(data) {
            Ok((result, CachedStoreDisposition::Unchanged)) => Ok(result),
            Ok((result, CachedStoreDisposition::Saved(saved_hash))) => {
                let saved_at = store_now();
                let identity = store_file_identity(path);
                guard.identity = match identity {
                    StoreFileIdentity::Unavailable => None,
                    id => Some(id),
                };
                guard.read_at = match identity {
                    StoreFileIdentity::Unavailable => None,
                    _ => Some(saved_at),
                };
                // A freshly written own file is racily-clean for the
                // remainder of its tick; keep the written-bytes hash so
                // the next accesses revalidate by hash, not by parse.
                guard.content_hash = if identity.is_racy_at(saved_at) {
                    saved_hash
                } else {
                    None
                };
                Ok(result)
            }
            Ok((result, CachedStoreDisposition::Discard)) => {
                guard.clear();
                Ok(result)
            }
            Err(e) => {
                guard.clear();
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
    // Read-only fast path: a well-formed config with a node_id needs no
    // file lock and no write. Atomic rename means unlocked readers see a
    // complete old or new file, never a torn one.
    let mut cfg = match read_json_file(&paths.config_file) {
        Some(Value::Object(map)) if matches!(map.get("node_id"), Some(Value::String(s)) if !s.trim().is_empty()) => {
            map
        }
        _ => {
            // Slow path under the lock, double-checking: another process
            // may have initialized the config since the unlocked read, and
            // two first runs must not generate different node_ids.
            let lock_path = paths.config_dir.join(".config.lock");
            file_lock(&lock_path, || {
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
            })?
        }
    };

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

#[cfg(test)]
mod store_cache_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn content_hash_is_streaming_stable_and_sees_same_size_changes() {
        let mut bytes = vec![b'a'; 100_003];
        bytes[50_000] = b'b';
        let one_shot = store_content_hash(&bytes);
        let mut hasher = StoreContentHasher::new();
        for chunk in bytes.chunks(7) {
            hasher.update(chunk);
        }
        assert_eq!(hasher.finalize(), one_shot);
        for offset in [0, 7, 8, 50_000, 100_002] {
            let mut changed = bytes.clone();
            changed[offset] = if changed[offset] == b'a' { b'z' } else { b'a' };
            assert_eq!(changed.len(), bytes.len());
            assert_ne!(store_content_hash(&changed), one_shot, "offset {offset}");
        }
        assert_ne!(store_content_hash(b"AAAA"), store_content_hash(b"BBBB"));
        assert_ne!(store_content_hash(b""), store_content_hash(b"\0"));
    }

    #[test]
    fn racily_clean_tick_rule() {
        let present = |mtime: (i64, i64), ctime: (i64, i64)| StoreFileIdentity::Present {
            dev: 1,
            ino: 2,
            size: 4,
            mtime,
            ctime,
        };
        // Same tick as the read: racy even when the exact timestamp
        // instant is before the exact read instant (coarse-granularity
        // rewrite inside the tick can reproduce this identity).
        assert!(present((100, 0), (99, 0)).is_racy_at((100, 900_000_000)));
        assert!(present((99, 0), (100, 0)).is_racy_at((100, 900_000_000)));
        // Future timestamps are racy until time passes their tick.
        assert!(present((101, 0), (99, 0)).is_racy_at((100, 0)));
        // Both timestamps strictly older than the read tick: trusted.
        assert!(!present((99, 900_000_000), (99, 900_000_000)).is_racy_at((100, 0)));
        assert!(!StoreFileIdentity::Missing.is_racy_at((100, 0)));
    }

    #[cfg(unix)]
    #[test]
    fn racy_entry_revalidates_by_hash_when_identity_is_unchanged() {
        let tmp = tempfile::TempDir::new().unwrap();
        let path = tmp.path().join("store.json");
        let lock = tmp.path().join(".store.json.lock");
        let old = b"{\"title\":\"AAAA\"}";
        let new = b"{\"title\":\"BBBB\"}";
        assert_eq!(old.len(), new.len());
        fs::write(&path, new).unwrap();

        // Simulate the coarse-tick blind spot exactly: the cached data
        // and hash are from the old bytes, but the cached identity is
        // byte-for-byte the current file identity and the read instant
        // is in the same tick as its timestamps. Identity alone would
        // serve AAAA; hash revalidation must see BBBB.
        let identity = store_file_identity(&path);
        let read_at = match identity {
            StoreFileIdentity::Present { mtime, ctime, .. } => (mtime.0.max(ctime.0), 0),
            other => panic!("expected present identity, got {other:?}"),
        };
        let seed = |data: &[u8], hash: Option<StoreContentHash>| {
            let entry = store_cache_entry("test-racy-collision", &path);
            let mut guard = entry.lock().unwrap();
            guard.identity = Some(identity);
            guard.read_at = Some(read_at);
            guard.content_hash = hash;
            guard.data = Some(Box::new(String::from_utf8_lossy(data).into_owned()));
        };
        let loads = AtomicUsize::new(0);
        let read = |loads: &AtomicUsize| {
            cached_json_store_read(
                "test-racy-collision",
                &path,
                &lock,
                |bytes| {
                    loads.fetch_add(1, Ordering::SeqCst);
                    String::from_utf8_lossy(bytes).into_owned()
                },
                |data: &String| Ok(data.clone()),
            )
            .unwrap()
        };

        seed(old, Some(store_content_hash(old)));
        assert!(read(&loads).contains("BBBB"));
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        // A matching hash (or an aged-out entry) serves without parsing.
        assert!(read(&loads).contains("BBBB"));
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        // An unknown hash while racy forces a reload, never stale data.
        seed(old, None);
        assert!(read(&loads).contains("BBBB"));
        assert_eq!(loads.load(Ordering::SeqCst), 2);
    }
}

#[cfg(test)]
mod load_config_fast_path_tests {
    use super::*;

    fn paths_in(dir: &Path) -> MusedPaths {
        let mut env = EnvMap::new();
        env.insert("HOME".into(), dir.to_string_lossy().into_owned());
        env.insert(
            "MUSED_CONFIG_DIR".into(),
            dir.join("config").to_string_lossy().into_owned(),
        );
        resolve_paths(Some(&env))
    }

    #[test]
    fn existing_node_id_loads_without_rewrite_and_missing_initializes() {
        let tmp = tempfile::TempDir::new().unwrap();
        let paths = paths_in(tmp.path());
        fs::create_dir_all(&paths.config_dir).unwrap();
        let original = "{\"node_id\":\"0123456789abcdef\",\"extra\":1}\n";
        fs::write(&paths.config_file, original).unwrap();
        let cfg = load_config_at(&paths, None).unwrap();
        assert_eq!(cfg["node_id"], Value::String("0123456789abcdef".into()));
        // Fast path: file untouched, no lock file created.
        assert_eq!(fs::read_to_string(&paths.config_file).unwrap(), original);
        assert!(!paths.config_dir.join(".config.lock").exists());

        // Missing node_id initializes under lock and persists.
        fs::write(&paths.config_file, "{\"extra\":2}").unwrap();
        let cfg = load_config_at(&paths, None).unwrap();
        let node_id = cfg["node_id"].as_str().unwrap().to_string();
        assert_eq!(node_id.len(), 16);
        let cfg2 = load_config_at(&paths, None).unwrap();
        assert_eq!(cfg2["node_id"], Value::String(node_id));
    }
}
