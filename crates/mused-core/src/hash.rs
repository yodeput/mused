//! Shared SHA-256 helpers: one streaming implementation for workspace,
//! skills, updater, and ACP local-fs hashing (previously four copies,
//! one of them a hand-rolled scalar implementation).

use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Max files hashed concurrently. Hashing is CPU+page-cache bound;
/// more threads than this only thrash. Also capped by CPU count.
pub const HASH_CONCURRENCY: usize = 8;

type HashSlot<T> = std::sync::Mutex<Option<io::Result<T>>>;

/// Persistent identity of a local file whose content hash is recorded
/// in delta-sync state (workspace push / skills sync), so an unchanged
/// repeat sync can reuse the recorded SHA-256 on a `stat` match
/// instead of re-reading and re-hashing every file.
///
/// The identity is `(dev, ino, size, mtime, ctime)` at nanosecond
/// resolution plus `hashed_at`, the whole-second tick in which the
/// content was hashed. Reuse requires an exact identity match *and*
/// the git racily-clean rule: an entry whose mtime or ctime falls in
/// the same one-second tick as (or after) `hashed_at` is not trusted
/// on identity alone, because an in-place same-size rewrite inside
/// that tick on a coarse-granularity filesystem could leave the whole
/// identity unchanged. Such an entry is re-hashed on every sync until
/// a revalidation lands in a later tick than both timestamps (the
/// refreshed `hashed_at` is persisted), after which identity alone is
/// trusted again. A forged mtime cannot alias: `utimens` cannot reset
/// ctime, so forging mtime moves ctime and breaks the match. An inode
/// replacement breaks `dev`/`ino` even with size and mtime forged
/// equal. Where no identity is available (non-Unix), callers always
/// hash, exactly as before identity reuse existed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct FileIdentity {
    pub(crate) dev: u64,
    pub(crate) ino: u64,
    pub(crate) size: u64,
    pub(crate) mtime: i64,
    pub(crate) mtime_nsec: i64,
    pub(crate) ctime: i64,
    pub(crate) ctime_nsec: i64,
    /// Whole-second Unix tick in which the recorded hash was computed
    /// (or last revalidated by hashing).
    pub(crate) hashed_at: i64,
}

pub(crate) fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

impl FileIdentity {
    pub(crate) fn from_metadata(meta: &fs::Metadata, hashed_at: i64) -> Option<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Some(Self {
                dev: meta.dev(),
                ino: meta.ino(),
                size: meta.len(),
                mtime: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
                hashed_at,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (meta, hashed_at);
            None
        }
    }

    fn capture(path: &Path, hashed_at: i64) -> Option<Self> {
        fs::metadata(path)
            .ok()
            .and_then(|meta| Self::from_metadata(&meta, hashed_at))
    }

    /// Same file state, ignoring when it was hashed.
    fn same_file(&self, other: &Self) -> bool {
        self.dev == other.dev
            && self.ino == other.ino
            && self.size == other.size
            && self.mtime == other.mtime
            && self.mtime_nsec == other.mtime_nsec
            && self.ctime == other.ctime
            && self.ctime_nsec == other.ctime_nsec
    }

    /// Git racily-clean test at one-second tick granularity (see the
    /// type docs): racy unless both timestamps are strictly older
    /// than the tick in which the content was hashed.
    pub(crate) fn is_racily_clean(&self) -> bool {
        self.mtime >= self.hashed_at || self.ctime >= self.hashed_at
    }

    /// True when the recorded hash may be reused without reading the
    /// file: exact identity match and not racily-clean. `current` was
    /// captured from the same scan that selected the file, so no
    /// second `stat` is needed. Its `hashed_at` is ignored.
    pub(crate) fn reusable_against(&self, current: Option<&Self>) -> bool {
        !self.is_racily_clean() && current.is_some_and(|cur| self.same_file(cur))
    }
}

/// One hashed file plus the identity to persist beside its hash.
/// `identity` is `None` when unavailable (non-Unix) or when the file
/// changed while it was being hashed (pre/post identity mismatch or
/// byte-count drift), in which case the hash must not be trusted on
/// identity later and the next sync re-hashes.
pub(crate) struct HashedFile {
    pub(crate) sha256: String,
    pub(crate) size: u64,
    pub(crate) identity: Option<FileIdentity>,
}

fn hash_file_with_identity(path: &Path) -> io::Result<HashedFile> {
    // `hashed_at` is the tick hashing starts: a rewrite landing during
    // or after the read moves ctime into that tick or later, which
    // either breaks the pre/post identity match or leaves the entry
    // racily-clean for the next sync.
    let hashed_at = now_unix_secs();
    let pre = FileIdentity::capture(path, hashed_at);
    let (sha256, size) = sha256_file(path)?;
    let post = FileIdentity::capture(path, hashed_at);
    let identity = match (pre, post) {
        (Some(a), Some(b)) if a.same_file(&b) && b.size == size => Some(b),
        _ => None,
    };
    Ok(HashedFile {
        sha256,
        size,
        identity,
    })
}

const HASH_BUF_BYTES: usize = 64 * 1024;
/// Below this many files / bytes, thread spawn costs more than it saves.
const PARALLEL_MIN_FILES: usize = 4;
const PARALLEL_MIN_BYTES: u64 = 256 * 1024;

/// Incremental SHA-256 (streaming, O(1) memory).
#[derive(Clone)]
pub struct Sha256Stream {
    inner: Sha256,
}

impl Sha256Stream {
    pub fn new() -> Self {
        Self {
            inner: Sha256::new(),
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    pub fn finalize_hex(self) -> String {
        hex::encode(self.inner.finalize())
    }
}

impl Default for Sha256Stream {
    fn default() -> Self {
        Self::new()
    }
}

/// SHA-256 hex digest of an in-memory slice.
pub fn sha256_hex(raw: &[u8]) -> String {
    hex::encode(Sha256::digest(raw))
}

/// Stream a file through SHA-256, returning `(hex, bytes_read)`.
/// Never holds the file in memory.
pub fn sha256_file(path: &Path) -> io::Result<(String, u64)> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256Stream::new();
    let mut buf = [0u8; HASH_BUF_BYTES];
    let mut size = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        size += n as u64;
    }
    Ok((hasher.finalize_hex(), size))
}

fn hash_workers(file_count: usize, total_bytes: u64) -> usize {
    if file_count < PARALLEL_MIN_FILES || total_bytes < PARALLEL_MIN_BYTES {
        return 1;
    }
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    cpus.min(HASH_CONCURRENCY).min(file_count).max(1)
}

/// Hash `paths` (with metadata `sizes` for the parallelism gate) with
/// bounded concurrency. Results are preassigned to input slots, so the
/// returned vector is in exact input order regardless of completion
/// order. Callers apply size caps deterministically in input order
/// before calling, so caps never depend on which hash finishes first.
pub fn sha256_files_parallel(paths: &[PathBuf], sizes: &[u64]) -> Vec<io::Result<(String, u64)>> {
    parallel_hash(paths, sizes, &sha256_file)
}

/// [`sha256_files_parallel`] that also captures each file's
/// [`FileIdentity`] for persistence beside the hash.
pub(crate) fn sha256_files_parallel_with_identity(
    paths: &[PathBuf],
    sizes: &[u64],
) -> Vec<io::Result<HashedFile>> {
    parallel_hash(paths, sizes, &hash_file_with_identity)
}

fn parallel_hash<T: Send>(
    paths: &[PathBuf],
    sizes: &[u64],
    hash_one: &(dyn Fn(&Path) -> io::Result<T> + Sync),
) -> Vec<io::Result<T>> {
    debug_assert_eq!(paths.len(), sizes.len());
    let total: u64 = sizes.iter().copied().sum();
    let workers = hash_workers(paths.len(), total);
    if workers <= 1 {
        return paths.iter().map(|p| hash_one(p)).collect();
    }
    let next = AtomicUsize::new(0);
    let slots: Vec<HashSlot<T>> = (0..paths.len())
        .map(|_| std::sync::Mutex::new(None))
        .collect();
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                let idx = next.fetch_add(1, Ordering::Relaxed);
                let Some(path) = paths.get(idx) else { break };
                let result = hash_one(path);
                *slots[idx].lock().expect("hash slot poisoned") = Some(result);
            });
        }
    });
    slots
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .expect("hash slot poisoned")
                .expect("every slot hashed")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let mut s = Sha256Stream::new();
        for chunk in [b"a".as_slice(), b"b", b"c"] {
            s.update(chunk);
        }
        assert_eq!(s.finalize_hex(), sha256_hex(b"abc"));
    }

    fn identity(mtime: i64, ctime: i64, hashed_at: i64) -> FileIdentity {
        FileIdentity {
            dev: 7,
            ino: 42,
            size: 10,
            mtime,
            mtime_nsec: 5,
            ctime,
            ctime_nsec: 6,
            hashed_at,
        }
    }

    #[test]
    fn racily_clean_tick_rule() {
        // Both timestamps strictly older than the hash tick: trusted.
        assert!(!identity(100, 100, 101).is_racily_clean());
        // Same tick as the hash: racy, whichever timestamp it is.
        assert!(identity(101, 100, 101).is_racily_clean());
        assert!(identity(100, 101, 101).is_racily_clean());
        // Future timestamps (clock skew / forged ahead): racy.
        assert!(identity(200, 100, 101).is_racily_clean());
        assert!(identity(100, 200, 101).is_racily_clean());
    }

    #[test]
    fn same_file_ignores_hashed_at_but_not_inode_or_ctime() {
        let a = identity(100, 100, 101);
        assert!(a.same_file(&identity(100, 100, 999)));
        let mut replaced = a;
        replaced.ino = 43;
        assert!(!a.same_file(&replaced));
        let mut forged_mtime = a;
        forged_mtime.ctime = 500;
        assert!(!a.same_file(&forged_mtime));
    }
}
