//! Cache-correctness tests for the sessions and workspace JSON stores:
//! external writers must be seen on the next access, malformed files keep
//! their old behavior, and write-through durability/permissions are kept.

use std::sync::Arc;

use mused_acp::sessions::SessionStore;
use mused_core::workspace::WorkspaceStateStore;
use serde_json::{json, Map};
use tempfile::TempDir;

fn fields(pairs: &[(&str, serde_json::Value)]) -> Map<String, serde_json::Value> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// Replace `path` the way another process using atomic writes would.
fn external_atomic_replace(path: &std::path::Path, content: &str) {
    let tmp = path.with_extension("external-tmp");
    std::fs::write(&tmp, content).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

#[test]
fn sessions_see_external_writes_including_same_size() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("sessions.json");
    let store = SessionStore::new(path.clone());
    store
        .upsert("acp-1", fields(&[("title", json!("AAAA"))]))
        .unwrap();
    assert_eq!(
        store.get("acp-1").unwrap().unwrap().title.as_deref(),
        Some("AAAA")
    );

    // Same-size content via atomic rename (new inode).
    let raw = std::fs::read_to_string(&path).unwrap();
    let replaced = raw.replace("AAAA", "BBBB");
    assert_eq!(raw.len(), replaced.len());
    external_atomic_replace(&path, &replaced);
    assert_eq!(
        store.get("acp-1").unwrap().unwrap().title.as_deref(),
        Some("BBBB")
    );

    // Same-size content via in-place rewrite (same inode, new ctime/mtime).
    let raw = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, raw.replace("BBBB", "CCCC")).unwrap();
    assert_eq!(
        store.get("acp-1").unwrap().unwrap().title.as_deref(),
        Some("CCCC")
    );

    // External deletion and recreation.
    std::fs::remove_file(&path).unwrap();
    assert!(store.get("acp-1").unwrap().is_none());
    external_atomic_replace(
        &path,
        r#"{"version":1,"sessions":{"acp-2":{"session_id":"acp-2","title":"back"}}}"#,
    );
    assert_eq!(
        store.get("acp-2").unwrap().unwrap().title.as_deref(),
        Some("back")
    );

    // A second store instance on the same path shares the truth.
    let other = SessionStore::new(path.clone());
    other
        .upsert("acp-3", fields(&[("title", json!("third"))]))
        .unwrap();
    assert_eq!(
        store.get("acp-3").unwrap().unwrap().title.as_deref(),
        Some("third")
    );
    assert_eq!(store.all().unwrap().len(), 2);
}

#[cfg(unix)]
#[test]
fn sessions_see_same_size_rewrite_with_mtime_forced_equal_while_racy() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("sessions.json");
    let store = SessionStore::new(path.clone());
    let set_mtime = |when: std::time::SystemTime| {
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(when)
            .unwrap();
    };

    // A future mtime makes the loaded entry racily-clean: its identity
    // timestamps are not strictly older than the read instant.
    external_atomic_replace(
        &path,
        r#"{"version":1,"sessions":{"acp-1":{"session_id":"acp-1","title":"AAAA"}}}"#,
    );
    let future = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
    set_mtime(future);
    assert_eq!(
        store.get("acp-1").unwrap().unwrap().title.as_deref(),
        Some("AAAA")
    );

    // In-place same-size rewrite with the mtime forced back to exactly
    // the cached value (utimens via set_modified) must still be seen.
    let raw = std::fs::read_to_string(&path).unwrap();
    let replaced = raw.replace("AAAA", "BBBB");
    assert_eq!(raw.len(), replaced.len());
    std::fs::write(&path, replaced).unwrap();
    set_mtime(future);
    assert_eq!(
        store.get("acp-1").unwrap().unwrap().title.as_deref(),
        Some("BBBB")
    );

    // Same forced-equal mtime after an own write (freshly written entry
    // is racily-clean for its tick).
    store
        .upsert("acp-1", fields(&[("title", json!("CCCC"))]))
        .unwrap();
    let own_mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    let raw = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, raw.replace("CCCC", "DDDD")).unwrap();
    set_mtime(own_mtime);
    assert_eq!(
        store.get("acp-1").unwrap().unwrap().title.as_deref(),
        Some("DDDD")
    );
}

#[test]
fn sessions_malformed_file_behavior_is_preserved() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("sessions.json");
    let store = SessionStore::new(path.clone());
    store
        .upsert("acp-1", fields(&[("title", json!("ok"))]))
        .unwrap();
    assert!(store.get("acp-1").unwrap().is_some());

    // Malformed replacement is not masked by the cache.
    external_atomic_replace(&path, "{not json");
    assert!(store.get("acp-1").unwrap().is_none());
    assert!(store.all().unwrap().is_empty());

    // Upsert over a malformed file rewrites it, as before.
    store
        .upsert("acp-9", fields(&[("title", json!("fresh"))]))
        .unwrap();
    assert_eq!(
        store.get("acp-9").unwrap().unwrap().title.as_deref(),
        Some("fresh")
    );
    let raw: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(raw["sessions"]["acp-9"]["title"], json!("fresh"));
}

#[test]
fn sessions_extra_fields_round_trip_and_find_skips_invalid() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("sessions.json");
    external_atomic_replace(
        &path,
        r#"{"version":1,"sessions":{
            "old":{"session_id":"old","muse_session_id":"m-1","updated_at":10.0,
                   "future_field":{"nested":[1,2,3]}},
            "broken":{"session_id":"broken","muse_session_id":"m-1","updated_at":99.0,
                        "archived":"yes"}
        }}"#,
    );
    let store = SessionStore::new(path.clone());
    // Most-recent *valid* match wins; the invalid newer record is skipped.
    let found = store.find_by_muse_session("m-1").unwrap().unwrap();
    assert_eq!(found.session_id, "old");
    assert_eq!(found.extra["future_field"], json!({"nested": [1, 2, 3]}));

    store
        .upsert("old", fields(&[("title", json!("renamed"))]))
        .unwrap();
    let raw: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(
        raw["sessions"]["old"]["future_field"],
        json!({"nested": [1, 2, 3]}),
        "unknown fields must survive a changed upsert"
    );
    assert_eq!(raw["sessions"]["broken"]["archived"], json!("yes"));
}

#[test]
fn concurrent_upserts_lose_no_records() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("sessions.json");
    let store = Arc::new(SessionStore::new(path.clone()));
    let mut handles = Vec::new();
    for t in 0..8 {
        let store = Arc::clone(&store);
        handles.push(std::thread::spawn(move || {
            // Separate instance per thread, same path.
            let store = SessionStore::new(store.path.clone());
            for i in 0..25 {
                store
                    .upsert(
                        &format!("acp-{t}-{i}"),
                        fields(&[("last_delivered_seq", json!(i))]),
                    )
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(store.all().unwrap().len(), 200);
    let raw: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(raw["sessions"].as_object().unwrap().len(), 200);
}

#[test]
fn workspace_pretty_file_reads_then_rewrites_compact() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().join("ws");
    std::fs::create_dir_all(&cwd).unwrap();
    let path = tmp.path().join("workspaces.json");
    let key = cwd.canonicalize().unwrap().display().to_string();
    let pretty = serde_json::to_string_pretty(&json!({
        "version": 1,
        "workspaces": {
            key.clone(): {
                "cwd": cwd.display().to_string(),
                "files": {"a.rs": {"sha256": "aa", "size": 1}},
                "future_field": {"keep": true}
            }
        }
    }))
    .unwrap();
    std::fs::write(&path, format!("{pretty}\n")).unwrap();

    let store = WorkspaceStateStore::new(path.clone());
    assert_eq!(
        store.get(&cwd).unwrap()["files"]["a.rs"]["sha256"],
        json!("aa")
    );

    store.update_file_hash(&cwd, "a.rs", "bb", 2).unwrap();
    let raw = std::fs::read_to_string(&path).unwrap();
    assert!(
        !raw.trim_end().contains('\n'),
        "store must now be compact: {raw}"
    );
    let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        parsed["workspaces"][&key]["files"]["a.rs"]["sha256"],
        json!("bb")
    );
    assert_eq!(
        parsed["workspaces"][&key]["future_field"],
        json!({"keep": true}),
        "unknown fields must survive"
    );

    // External same-size hash change is never served stale.
    std::fs::write(&path, raw.replace("\"bb\"", "\"cc\"")).unwrap();
    assert_eq!(
        store.get(&cwd).unwrap()["files"]["a.rs"]["sha256"],
        json!("cc")
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        store.update_file_hash(&cwd, "a.rs", "dd", 3).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[test]
fn workspace_set_noop_and_absent_delete_skip_writes() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().join("ws");
    std::fs::create_dir_all(&cwd).unwrap();
    let path = tmp.path().join("workspaces.json");
    let store = WorkspaceStateStore::new(path.clone());
    let state = json!({"cwd": cwd.display().to_string(), "files": {}});
    store.set(&cwd, state.clone()).unwrap();
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    store.set(&cwd, state).unwrap();
    assert!(!store.delete(&tmp.path().join("never-seen")).unwrap());
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
}

#[test]
fn concurrent_workspace_hash_updates_lose_no_files() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().join("ws");
    std::fs::create_dir_all(&cwd).unwrap();
    let path = tmp.path().join("workspaces.json");
    let mut handles = Vec::new();
    for t in 0..8 {
        let path = path.clone();
        let cwd = cwd.clone();
        handles.push(std::thread::spawn(move || {
            let store = WorkspaceStateStore::new(path);
            for i in 0..25 {
                store
                    .update_file_hash(&cwd, &format!("f-{t}-{i}.rs"), &format!("{t}{i}"), 1)
                    .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let store = WorkspaceStateStore::new(path);
    let state = store.get(&cwd).unwrap();
    assert_eq!(state["files"].as_object().unwrap().len(), 200);
}

#[test]
fn workspace_malformed_file_behavior_is_preserved() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().join("ws");
    std::fs::create_dir_all(&cwd).unwrap();
    let path = tmp.path().join("workspaces.json");
    let store = WorkspaceStateStore::new(path.clone());
    store.update_file_hash(&cwd, "a.rs", "aa", 1).unwrap();
    external_atomic_replace(&path, "{broken");
    assert_eq!(store.get(&cwd).unwrap(), json!({}));
    store.update_file_hash(&cwd, "a.rs", "bb", 2).unwrap();
    assert_eq!(
        store.get(&cwd).unwrap()["files"]["a.rs"]["sha256"],
        json!("bb")
    );
}
