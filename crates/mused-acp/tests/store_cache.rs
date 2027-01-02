//! Cache-correctness tests for the sessions, workspace, and projects
//! JSON stores:
//! external writers must be seen on the next access, malformed files keep
//! their old behavior, and write-through durability/permissions are kept.

use std::sync::Arc;

use mused_acp::sessions::SessionStore;
use mused_core::projects::ProjectStore;
use mused_core::workspace::WorkspaceStateStore;
use serde_json::{json, Map};
use tempfile::TempDir;


/// Store keys are canonicalized then normcased (lowercased on
/// Windows, where canonicalize also adds a \\[?]\\ prefix);
/// fixtures must build the same key the store looks up.
fn store_key(dir: &std::path::Path) -> String {
    let display = dir.canonicalize().unwrap().display().to_string();
    #[cfg(target_os = "windows")]
    {
        display.replace('/', "\\").to_ascii_lowercase()
    }
    #[cfg(not(target_os = "windows"))]
    {
        display
    }
}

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
    let key = store_key(&cwd);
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
    // Hash updates coalesce; the flush boundary makes them durable.
    store.flush_pending().unwrap();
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
        store.flush_pending().unwrap();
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

#[test]
fn workspace_hash_updates_coalesce_prune_and_skip_unchanged() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().join("ws");
    std::fs::create_dir_all(&cwd).unwrap();
    let path = tmp.path().join("workspaces.json");
    let store = WorkspaceStateStore::new(path.clone());

    // A burst of edits: same file superseded repeatedly, plus others.
    for i in 0..10 {
        store
            .update_file_hash(&cwd, "a.rs", &format!("hash-{i}"), i)
            .unwrap();
    }
    store.update_file_hash(&cwd, "b.rs", "bb", 2).unwrap();
    // Read-your-writes at the get boundary; only the last hash survives.
    let state = store.get(&cwd).unwrap();
    assert_eq!(state["files"]["a.rs"]["sha256"], json!("hash-9"));
    assert_eq!(state["files"]["b.rs"]["sha256"], json!("bb"));
    let updated_at = state["updated_at"].clone();

    // Unchanged hash+size skips the write and the updated_at bump.
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    store.update_file_hash(&cwd, "a.rs", "hash-9", 9).unwrap();
    store.flush_pending().unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    assert_eq!(store.get(&cwd).unwrap()["updated_at"], updated_at);

    // Duplicate non-canonical workspace keys are pruned on flush.
    let key = store_key(&cwd);
    let raw_key = tmp.path().join("ws/../ws").display().to_string();
    let fixture = json!({
        "version": 1,
        "workspaces": {
            key.clone(): {"cwd": cwd.display().to_string(),
                          "files": {"a.rs": {"sha256": "hash-9", "size": 9}}},
            raw_key.clone(): {"cwd": raw_key,
                              "files": {"stale.rs": {"sha256": "old", "size": 1}}}
        }
    });
    external_atomic_replace(&path, &fixture.to_string());
    store.update_file_hash(&cwd, "c.rs", "cc", 3).unwrap();
    store.flush_pending().unwrap();
    let parsed: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let workspaces = parsed["workspaces"].as_object().unwrap();
    assert_eq!(workspaces.len(), 1, "duplicate key pruned: {parsed}");
    assert_eq!(workspaces[&key]["files"]["c.rs"]["sha256"], json!("cc"));
}

#[test]
fn workspace_pending_hash_never_resurrects_deleted_or_replaced_store() {
    let tmp = TempDir::new().unwrap();
    let cwd = tmp.path().join("ws");
    std::fs::create_dir_all(&cwd).unwrap();
    let path = tmp.path().join("workspaces.json");
    let store = WorkspaceStateStore::new(path.clone());

    // Pending hash, then delete: the entry stays deleted.
    store.update_file_hash(&cwd, "a.rs", "aa", 1).unwrap();
    assert!(store.delete(&cwd).unwrap());
    assert_eq!(store.get(&cwd).unwrap(), json!({}));

    // Pending hash, then an external writer replaces the whole store:
    // the batch queued against the old generation is pruned, not
    // merged into the replacement.
    store.update_file_hash(&cwd, "a.rs", "aa", 1).unwrap();
    let other = json!({
        "version": 1,
        "workspaces": {"/elsewhere": {"cwd": "/elsewhere", "files": {}}}
    });
    external_atomic_replace(&path, &other.to_string());
    assert_eq!(store.get(&cwd).unwrap(), json!({}));
    let parsed: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(parsed["workspaces"].as_object().unwrap().len(), 1);
    assert!(parsed["workspaces"].get("/elsewhere").is_some());
}

#[test]
fn projects_cached_store_external_unchanged_and_malformed() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("proj");
    std::fs::create_dir_all(dir.join("sub")).unwrap();
    let path = tmp.path().join("projects.json");
    let store = ProjectStore::new(path.clone());

    let bound = store.bind(&dir, "thread-1", Some("Proj")).unwrap();
    assert_eq!(bound.session_id, "thread-1");
    assert_eq!(
        store.entry_for(&dir, true).unwrap().unwrap().session_id,
        "thread-1"
    );
    // Parent walk for a subdirectory.
    assert_eq!(
        store
            .entry_for(&dir.join("sub"), false)
            .unwrap()
            .unwrap()
            .session_id,
        "thread-1"
    );
    assert_eq!(store.list_projects().unwrap().len(), 1);

    // Unchanged re-bind skips the write and keeps updated_at.
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    let rebound = store.bind(&dir, "thread-1", Some("Proj")).unwrap();
    assert_eq!(rebound.updated_at, bound.updated_at);
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    // Title-less re-bind is also unchanged (keeps the stored title).
    let rebound = store.bind(&dir, "thread-1", None).unwrap();
    assert_eq!(rebound.title, "Proj");
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);

    // A real change rewrites compactly.
    store.bind(&dir, "thread-2", Some("Proj")).unwrap();
    let raw = std::fs::read_to_string(&path).unwrap();
    assert!(!raw.trim_end().contains('\n'), "compact: {raw}");
    assert_eq!(
        store.entry_for(&dir, true).unwrap().unwrap().session_id,
        "thread-2"
    );

    // External replacement is seen on the next access.
    let key = store_key(&dir);
    let external = json!({
        "version": 1,
        "projects": {key.clone(): {
            "path": key, "session_id": "thread-ext", "title": "Ext",
            "created_at": 1.0, "updated_at": 2.0
        }}
    });
    external_atomic_replace(&path, &serde_json::to_string_pretty(&external).unwrap());
    assert_eq!(
        store.entry_for(&dir, true).unwrap().unwrap().session_id,
        "thread-ext"
    );

    // Malformed file: empty reads, bind recovers (old behavior).
    external_atomic_replace(&path, "{broken");
    assert!(store.list_projects().unwrap().is_empty());
    assert!(store.entry_for(&dir, true).unwrap().is_none());
    store.bind(&dir, "thread-3", None).unwrap();
    assert_eq!(
        store.entry_for(&dir, true).unwrap().unwrap().session_id,
        "thread-3"
    );

    // Absent unbind skips the write.
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(20));
    assert!(!store.unbind(&tmp.path().join("never")).unwrap());
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    assert!(store.unbind(&dir).unwrap());
    assert!(store.list_projects().unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn store_canonical_memo_symlink_repoint_is_seen() {
    // The canonical-path memo only picks a cache slot; identity
    // revalidation on the actual path must see a repointed symlink.
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("proj");
    std::fs::create_dir_all(&dir).unwrap();
    let key = store_key(&dir);
    let fixture = |sid: &str| {
        json!({
            "version": 1,
            "projects": {key.clone(): {
                "path": key, "session_id": sid, "title": "P",
                "created_at": 1.0, "updated_at": 2.0
            }}
        })
        .to_string()
    };
    let target1 = tmp.path().join("projects-1.json");
    let target2 = tmp.path().join("projects-2.json");
    std::fs::write(&target1, fixture("thread-one")).unwrap();
    std::fs::write(&target2, fixture("thread-two")).unwrap();
    let link = tmp.path().join("projects.json");
    std::os::unix::fs::symlink(&target1, &link).unwrap();
    let store = ProjectStore::new(link.clone());
    assert_eq!(
        store.entry_for(&dir, true).unwrap().unwrap().session_id,
        "thread-one"
    );
    // Repeat access exercises the memoized slot, then repoint.
    assert_eq!(
        store.entry_for(&dir, true).unwrap().unwrap().session_id,
        "thread-one"
    );
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&target2, &link).unwrap();
    assert_eq!(
        store.entry_for(&dir, true).unwrap().unwrap().session_id,
        "thread-two",
        "repointed symlink must not serve the old file from the memo slot"
    );

    // Same for the workspace store, including a not-yet-created store
    // that appears later at the memoized path.
    let ws_path = tmp.path().join("workspaces.json");
    let ws = WorkspaceStateStore::new(ws_path.clone());
    assert_eq!(ws.get(&dir).unwrap(), json!({}));
    let ws_fixture = json!({
        "version": 1,
        "workspaces": {key.clone(): {
            "cwd": key, "files": {"a.rs": {"sha256": "aa", "size": 1}}
        }}
    });
    external_atomic_replace(&ws_path, &ws_fixture.to_string());
    assert_eq!(
        ws.get(&dir).unwrap()["files"]["a.rs"]["sha256"],
        json!("aa")
    );
}
