use std::fs;
use std::sync::Arc;
use std::thread;

use mused_core::{
    atomic_write_json, atomic_write_text, file_lock, load_config, read_json_file,
    resolve_auth_path, resolve_paths, save_config, EnvMap,
};
use serde_json::{json, Value};
use tempfile::TempDir;

#[test]
fn resolve_paths_respects_mused_and_xdg_env_overrides() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());
    env.insert("XDG_CONFIG_HOME".into(), "~/xdg-cfg".into());
    env.insert("XDG_DATA_HOME".into(), "~/xdg-data".into());

    let paths = resolve_paths(Some(&env));
    assert_eq!(paths.config_dir, home.join("xdg-cfg").join("mused"));
    assert_eq!(paths.data_dir, home.join("xdg-data").join("mused"));
    assert_eq!(
        paths.auth_file,
        home.join("xdg-cfg")
            .join("mused")
            .join("accounts")
            .join("default")
            .join("auth.json")
    );

    env.insert("MUSED_CONFIG_DIR".into(), "~/custom-mused".into());
    env.insert("MUSED_AUTH_FILE".into(), "~/explicit-auth.json".into());
    let paths2 = resolve_paths(Some(&env));
    assert_eq!(paths2.config_dir, home.join("custom-mused"));
    assert_eq!(paths2.auth_file, home.join("explicit-auth.json"));

    env.remove("MUSED_AUTH_FILE");
    env.insert("MUSED_COOKIES_FILE".into(), "~/explicit-cookies.txt".into());
    let paths3 = resolve_paths(Some(&env));
    assert_eq!(paths3.auth_file, home.join("explicit-cookies.txt"));
}

#[test]
fn resolve_auth_path_falls_back_read_only_to_legacy_cookies_txt() {
    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());

    let paths = resolve_paths(Some(&env));
    // Neither primary nor legacy exists -> returns primary auth.json
    assert_eq!(resolve_auth_path(Some(&env)), paths.auth_file);

    // Create legacy cookies.txt -> falls back to it when primary auth.json is absent
    fs::write(&paths.legacy_cookies_file, "hatch_sess=legacy123\n").unwrap();
    assert_eq!(resolve_auth_path(Some(&env)), paths.legacy_cookies_file);

    // Create primary auth.json -> takes precedence over legacy
    atomic_write_text(&paths.auth_file, "{\"version\":1,\"cookies\":[]}\n", true).unwrap();
    assert_eq!(resolve_auth_path(Some(&env)), paths.auth_file);
}

#[test]
fn atomic_write_text_sets_0600_and_0700_dirs_on_unix_and_cleans_up_temp() {
    let tmp = TempDir::new().unwrap();
    let nested_dir = tmp.path().join("private_dir");
    let target = nested_dir.join("secret.json");

    atomic_write_text(&target, "{\"ok\":true}\n", true).unwrap();
    assert_eq!(fs::read_to_string(&target).unwrap(), "{\"ok\":true}\n");

    // Ensure no leftover .mused-tmp-* files
    let leftover: Vec<_> = fs::read_dir(&nested_dir)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with(".mused-tmp-"))
        .collect();
    assert!(
        leftover.is_empty(),
        "found leftover temp files: {leftover:?}"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let file_mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        let dir_mode = fs::metadata(&nested_dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(file_mode, 0o600);
        assert_eq!(dir_mode, 0o700);
    }
}

#[test]
fn file_lock_serializes_concurrent_threads_and_preserves_json_integrity() {
    let tmp = TempDir::new().unwrap();
    let target = Arc::new(tmp.path().join("counter.json"));
    atomic_write_json(&target, &json!({ "count": 0 }), true).unwrap();

    let mut handles = Vec::new();
    for _ in 0..8 {
        let p = Arc::clone(&target);
        handles.push(thread::spawn(move || {
            for _ in 0..10 {
                file_lock(&p, || {
                    let cur = read_json_file(&p)
                        .and_then(|v| v.get("count").and_then(|c| c.as_u64()))
                        .unwrap_or(0);
                    atomic_write_json(&p, &json!({ "count": cur + 1 }), true)
                })
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let final_val = read_json_file(&target).unwrap();
    assert_eq!(final_val["count"].as_u64(), Some(80));
}

#[test]
fn load_and_save_config_roundtrip() {
    let tmp = TempDir::new().unwrap();
    let mut env = EnvMap::new();
    env.insert("MUSED_CONFIG_DIR".into(), tmp.path().display().to_string());

    let mut cfg = load_config(Some(&env)).unwrap();
    let node_id = cfg
        .get("node_id")
        .and_then(Value::as_str)
        .expect("node_id must be auto-initialized")
        .to_string();
    assert_eq!(node_id.len(), 16);

    cfg.insert("custom_key".into(), json!("preserved"));
    save_config(&cfg, Some(&env)).unwrap();

    let reloaded = load_config(Some(&env)).unwrap();
    assert_eq!(
        reloaded.get("node_id").and_then(Value::as_str),
        Some(node_id.as_str())
    );
    assert_eq!(
        reloaded.get("custom_key").and_then(Value::as_str),
        Some("preserved")
    );
}
