//! Shared SHA-256 helpers: one streaming implementation for workspace,
//! skills, updater, and ACP local-fs hashing (previously four copies,
//! one of them a hand-rolled scalar implementation).

use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use sha2::{Digest, Sha256};

/// Max files hashed concurrently. Hashing is CPU+page-cache bound;
/// more threads than this only thrash. Also capped by CPU count.
pub const HASH_CONCURRENCY: usize = 8;

type HashSlot = std::sync::Mutex<Option<io::Result<(String, u64)>>>;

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
    debug_assert_eq!(paths.len(), sizes.len());
    let total: u64 = sizes.iter().copied().sum();
    let workers = hash_workers(paths.len(), total);
    if workers <= 1 {
        return paths.iter().map(|p| sha256_file(p)).collect();
    }
    let next = AtomicUsize::new(0);
    let slots: Vec<HashSlot> = (0..paths.len())
        .map(|_| std::sync::Mutex::new(None))
        .collect();
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                let idx = next.fetch_add(1, Ordering::Relaxed);
                let Some(path) = paths.get(idx) else { break };
                let result = sha256_file(path);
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
}
