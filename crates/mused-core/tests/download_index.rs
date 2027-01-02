//! Per-replay download index: identical links to the per-resource
//! rescan it replaces (newest bucket, recorded remote->leaf mapping,
//! legacy plain-leaf fallback, recorded-but-gone negatives), plus
//! memo/snapshot semantics. Temp dirs only.

use std::fs;
use std::path::{Path, PathBuf};

use mused_core::media::{
    find_downloaded_file, find_downloaded_file_for_remote, DownloadedFileIndex,
};
use tempfile::TempDir;

const SESSION: &str = "muse-sess-1"; // bucket leaf truncates to muse-ses

fn bucket(root: &Path, day: &str) -> PathBuf {
    let dir = root.join(day).join("muse-ses");
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write(dir: &Path, leaf: &str, body: &str) -> PathBuf {
    let path = dir.join(leaf);
    fs::write(&path, body).unwrap();
    path
}

fn record(dir: &Path, pairs: &[(&str, &str)]) {
    let map: serde_json::Map<String, serde_json::Value> = pairs
        .iter()
        .map(|(remote, leaf)| (remote.to_string(), serde_json::json!(leaf)))
        .collect();
    fs::write(
        dir.join(".mused-downloads.json"),
        serde_json::Value::Object(map).to_string(),
    )
    .unwrap();
}

#[test]
fn plain_leaf_newest_bucket_wins_and_non_files_are_skipped() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let older = bucket(root, "2027-01-01");
    let newer = bucket(root, "2027-01-03");
    let middle = bucket(root, "2027-01-02");
    write(&older, "report.png", "old");
    let expected = write(&middle, "report.png", "middle");
    // Newest bucket holds a directory with the leaf name: not a file,
    // so the search continues to older buckets, as the rescan did.
    fs::create_dir_all(newer.join("report.png")).unwrap();
    // Another session's bucket never matches.
    let other = root.join("2027-01-04").join("other-se");
    fs::create_dir_all(&other).unwrap();
    write(&other, "report.png", "other session");

    let mut index = DownloadedFileIndex::new(root.to_path_buf(), SESSION);
    assert_eq!(index.find("report.png"), Some(expected.clone()));
    assert_eq!(index.find("report.png"), Some(expected.clone()));
    assert_eq!(
        find_downloaded_file(root, SESSION, "report.png"),
        Some(expected)
    );
    assert_eq!(index.find("missing.png"), None);
    assert_eq!(index.find("missing.png"), None);
}

#[test]
fn recorded_mapping_wins_newest_recorded_copy_and_never_steals_sibling() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let older = bucket(root, "2027-01-01");
    let newer = bucket(root, "2027-01-02");
    // Same leaf, two remotes, both days. Newer day: b's copy deleted.
    write(&older, "report.png", "a old");
    write(&older, "report-2.png", "b old");
    record(
        &older,
        &[
            ("workspace/a/report.png", "report.png"),
            ("workspace/b/report.png", "report-2.png"),
        ],
    );
    write(&newer, "report.png", "a new");
    record(
        &newer,
        &[
            ("workspace/a/report.png", "report.png"),
            ("workspace/b/report.png", "report-2.png"),
            ("workspace/gone/report.png", "report-3.png"),
        ],
    );

    let mut index = DownloadedFileIndex::new(root.to_path_buf(), SESSION);
    // Newest recorded copy for a; b falls back to its older recorded
    // copy, not to a's plain leaf in the newer bucket.
    assert_eq!(
        index.find_for_remote("workspace/a/report.png", "report.png"),
        Some(newer.join("report.png"))
    );
    assert_eq!(
        index.find_for_remote("workspace/b/report.png", "report.png"),
        Some(older.join("report-2.png"))
    );
    // Recorded but every copy gone: None, never the plain sibling.
    assert_eq!(
        index.find_for_remote("workspace/gone/report.png", "report.png"),
        None
    );
    assert_eq!(
        index.find_for_remote("workspace/gone/report.png", "report.png"),
        None
    );
    // Sandbox-prefixed remote normalizes to the recorded key.
    assert_eq!(
        index.find_for_remote("sandbox://workspace/b/report.png", "report.png"),
        Some(older.join("report-2.png"))
    );
    // One-shot helper agrees.
    assert_eq!(
        find_downloaded_file_for_remote(root, SESSION, "workspace/b/report.png", "report.png"),
        Some(older.join("report-2.png"))
    );
}

#[test]
fn legacy_and_malformed_index_fall_back_to_plain_leaf() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let older = bucket(root, "2027-01-01");
    let newer = bucket(root, "2027-01-02");
    let legacy = write(&older, "legacy.png", "legacy");
    // Malformed index in the newer bucket reads as empty (legacy).
    fs::write(newer.join(".mused-downloads.json"), "{not json").unwrap();
    // Invalid recorded leaf (path escape) is filtered out.
    record(&older, &[("workspace/x/evil.png", "../evil.png")]);
    write(&older, "evil.png", "evil plain");

    let mut index = DownloadedFileIndex::new(root.to_path_buf(), SESSION);
    assert_eq!(
        index.find_for_remote("workspace/x/legacy.png", "legacy.png"),
        Some(legacy)
    );
    assert_eq!(
        index.find_for_remote("workspace/x/evil.png", "evil.png"),
        Some(older.join("evil.png"))
    );
}

#[test]
fn memo_and_snapshot_hold_for_index_life_fresh_index_sees_changes() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let day = bucket(root, "2027-01-02");
    let present = write(&day, "here.png", "here");

    let mut index = DownloadedFileIndex::new(root.to_path_buf(), SESSION);
    assert_eq!(index.find("here.png"), Some(present.clone()));
    assert_eq!(
        index.find_for_remote("workspace/x/late.png", "late.png"),
        None
    );

    // Changes after the snapshot/memo are invisible to this index...
    fs::remove_file(&present).unwrap();
    write(&day, "late.png", "late");
    assert_eq!(index.find("here.png"), Some(present));
    assert_eq!(
        index.find_for_remote("workspace/x/late.png", "late.png"),
        None
    );
    assert_eq!(index.find("late.png"), None);

    // ...but a fresh index (next replay / one-shot) sees them.
    let mut fresh = DownloadedFileIndex::new(root.to_path_buf(), SESSION);
    assert_eq!(fresh.find("here.png"), None);
    assert_eq!(
        fresh.find_for_remote("workspace/x/late.png", "late.png"),
        Some(day.join("late.png"))
    );
}

#[test]
fn path_shaped_filename_keeps_bucket_join_semantics() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let older = bucket(root, "2027-01-01");
    let newer = bucket(root, "2027-01-02");
    fs::create_dir_all(older.join("sub")).unwrap();
    fs::create_dir_all(newer.join("sub")).unwrap();
    write(&older, "sub/nested.png", "old");
    let expected = write(&newer, "sub/nested.png", "new");

    let mut index = DownloadedFileIndex::new(root.to_path_buf(), SESSION);
    assert_eq!(index.find("sub/nested.png"), Some(expected));
    assert_eq!(index.find(""), None);
    assert_eq!(index.find(".."), None);
}

#[cfg(unix)]
#[test]
fn symlink_leaf_counts_only_when_target_is_a_file() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    let older = bucket(root, "2027-01-01");
    let newer = bucket(root, "2027-01-02");
    let expected = write(&older, "linked.png", "old");
    std::os::unix::fs::symlink(root.join("no-such-target"), newer.join("linked.png")).unwrap();

    let mut index = DownloadedFileIndex::new(root.to_path_buf(), SESSION);
    assert_eq!(index.find("linked.png"), Some(expected));
}
