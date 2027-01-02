use std::fs;
use std::path::Path;

use mused_core::{
    build_append_prompt, build_context_files_prompt, build_skills_catalog_prompt,
    discover_context_files, discover_local_skills, extract_skill_description_from_str,
    is_sensitive_root, redact_sensitive, resolve_append_prompt, scan_workspace_files,
    validate_and_apply_patch, EnvMap, ProjectStore, DEFAULT_APPEND_PROMPT_MAX_CHARS,
};
use serde_json::json;
use tempfile::TempDir;

#[test]
fn project_store_init_resolve_and_list_roundtrip() {
    let tmp = TempDir::new().unwrap();
    let store = ProjectStore::new(tmp.path().join("projects.json"));

    let proj_dir = tmp.path().join("my-app");
    let sub_dir = proj_dir.join("src").join("nested");
    fs::create_dir_all(&sub_dir).unwrap();

    let entry = store
        .init_project(&proj_dir, "sess-123", Some("My App"))
        .unwrap();
    assert_eq!(entry.session_id, "sess-123");
    assert_eq!(entry.title, "My App");

    // Parent-walking resolution from nested subdir
    let resolved = store.resolve_project(&sub_dir).unwrap().unwrap();
    assert_eq!(resolved.session_id, "sess-123");

    let list = store.list_projects().unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].session_id, "sess-123");

    let removed = store.unbind_by_session("sess-123").unwrap();
    assert_eq!(removed.len(), 1);
    assert!(store.list_projects().unwrap().is_empty());
}

#[test]
fn discover_local_skills_finds_project_and_user_skill_md() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let proj = tmp.path().join("project");

    let user_skill = home.join(".agents").join("skills").join("user-skill");
    let proj_skill = proj.join(".agents").join("skills").join("proj-skill");
    fs::create_dir_all(&user_skill).unwrap();
    fs::create_dir_all(&proj_skill).unwrap();
    fs::write(user_skill.join("SKILL.md"), "# User Skill\n").unwrap();
    fs::write(proj_skill.join("SKILL.md"), "# Project Skill\n").unwrap();

    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        home.join(".config").join("mused").display().to_string(),
    );

    let found = discover_local_skills(Some(&proj), Some(&env));
    let names: Vec<&str> = found.iter().map(|s| s.name.as_str()).collect();
    assert!(
        names.contains(&"user-skill"),
        "missing user-skill in {names:?}"
    );
    assert!(
        names.contains(&"proj-skill"),
        "missing proj-skill in {names:?}"
    );
}

#[test]
fn scan_workspace_files_respects_gitignore_and_includes_env_dotfiles_without_secret_denylist() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();

    fs::write(root.join(".gitignore"), "ignored.log\nsecret_dir/\n").unwrap();
    fs::write(root.join(".env"), "API_KEY=not-blocked-by-denylist\n").unwrap();
    fs::write(root.join("main.rs"), "fn main() {}\n").unwrap();
    fs::write(root.join("ignored.log"), "skip me\n").unwrap();
    fs::create_dir_all(root.join("secret_dir")).unwrap();
    fs::write(root.join("secret_dir").join("a.txt"), "skip dir\n").unwrap();
    fs::create_dir_all(root.join("node_modules")).unwrap();
    fs::write(
        root.join("node_modules").join("pkg.js"),
        "skip node_modules\n",
    )
    .unwrap();

    let files = scan_workspace_files(root, 1024 * 1024, 10 * 1024 * 1024).unwrap();
    let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();

    assert!(
        paths.contains(&".env"),
        "ZERO secret denylist: .env must be included when not in .gitignore; got {paths:?}"
    );
    assert!(paths.contains(&"main.rs"));
    assert!(
        !paths.contains(&"ignored.log"),
        ".gitignore must exclude ignored.log"
    );
    assert!(
        !paths.iter().any(|p| p.starts_with("secret_dir/")),
        ".gitignore must exclude secret_dir/"
    );
    assert!(
        !paths.iter().any(|p| p.starts_with("node_modules/")),
        "standard excluded dir node_modules must be skipped"
    );
}

#[test]
fn is_sensitive_root_blocks_root_home_ssh_aws_gnupg_and_config() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    for sub in [".ssh", ".aws", ".gnupg", ".config", "projects/app"] {
        fs::create_dir_all(home.join(sub)).unwrap();
    }
    fs::create_dir_all(home.join(".ssh").join("keys")).unwrap();
    fs::create_dir_all(home.join(".config").join("nvim")).unwrap();

    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());

    #[cfg(unix)]
    assert!(is_sensitive_root(Path::new("/"), Some(&env)));
    assert!(is_sensitive_root(&home, Some(&env)));
    assert!(is_sensitive_root(&home.join(".ssh"), Some(&env)));
    assert!(is_sensitive_root(
        &home.join(".ssh").join("keys"),
        Some(&env)
    ));
    assert!(is_sensitive_root(&home.join(".aws"), Some(&env)));
    assert!(is_sensitive_root(&home.join(".gnupg"), Some(&env)));
    assert!(is_sensitive_root(&home.join(".config"), Some(&env)));

    // Normal project dirs (and ~/.config/<app> dotfiles) are allowed
    assert!(!is_sensitive_root(
        &home.join("projects").join("app"),
        Some(&env)
    ));
    assert!(!is_sensitive_root(
        &home.join(".config").join("nvim"),
        Some(&env)
    ));
}

#[test]
fn validate_patch_rejects_traversal_in_minus_and_plus_headers_and_flags_git_targets() {
    let tmp = TempDir::new().unwrap();

    // Traversal in --- header
    let bad_minus = "\
--- a/../../etc/passwd
+++ b/safe.txt
@@ -1,1 +1,1 @@
-old
+new
";
    let rep1 = validate_and_apply_patch(tmp.path(), bad_minus, false).unwrap();
    assert!(!rep1.ok);
    assert!(rep1.error.as_deref().unwrap_or("").contains("traversal"));

    // Traversal in +++ header
    let bad_plus = "\
--- a/safe.txt
+++ b/../escape.txt
@@ -1,1 +1,1 @@
-old
+new
";
    let rep2 = validate_and_apply_patch(tmp.path(), bad_plus, false).unwrap();
    assert!(!rep2.ok);
    assert!(rep2.error.as_deref().unwrap_or("").contains("traversal"));

    // .git/** target detection
    let git_patch = "\
diff --git a/.git/config b/.git/config
--- a/.git/config
+++ b/.git/config
@@ -1,1 +1,1 @@
-old
+new
";
    let rep3 = validate_and_apply_patch(tmp.path(), git_patch, false).unwrap();
    assert!(
        rep3.touches_git,
        "patch targeting .git/config must set touches_git = true"
    );
}

#[test]
fn validate_patch_does_not_probe_long_multiline_non_diff_as_filepath() {
    let tmp = TempDir::new().unwrap();
    let long_multiline = format!("{}\nsecond line with \0 nul", "x".repeat(5000));
    let rep = validate_and_apply_patch(tmp.path(), &long_multiline, false).unwrap();
    assert!(!rep.ok);
    assert_eq!(
        rep.error.as_deref(),
        Some("input is not a valid unified diff")
    );
}

#[test]
fn redact_sensitive_recursively_masks_tokens_cookies_and_secrets() {
    let input = json!({
        "access_token": "secret-access",
        "hatch_sess": "secret-session",
        "cookies_path": "/safe/path/auth.json",
        "token_count": 1234,
        "auth_ok": true,
        "nested": {
            "authorization": "Bearer xyz",
            "apiKey": "sk-123",
            "client_secret": "shh",
            "safe_field": "visible"
        },
        "list": [
            { "password": "pw", "name": "ok" }
        ]
    });

    let out = redact_sensitive(&input);
    assert_eq!(out["access_token"], "[REDACTED]");
    assert_eq!(out["hatch_sess"], "[REDACTED]");
    assert_eq!(out["cookies_path"], "/safe/path/auth.json");
    assert_eq!(out["token_count"], 1234);
    assert_eq!(out["auth_ok"], true);
    assert_eq!(out["nested"]["authorization"], "[REDACTED]");
    assert_eq!(out["nested"]["apiKey"], "[REDACTED]");
    assert_eq!(out["nested"]["client_secret"], "[REDACTED]");
    assert_eq!(out["nested"]["safe_field"], "visible");
    assert_eq!(out["list"][0]["password"], "[REDACTED]");
    assert_eq!(out["list"][0]["name"], "ok");
}

#[test]
fn skill_description_scope_and_auto_catalog_cover_workspace_and_user_space() {
    // 1. Description parser: inline, quoted, multiline folded, and prose fallback.
    assert_eq!(
        extract_skill_description_from_str(
            "---\nname: a\ndescription: \"Quoted summary\"\n---\nBody"
        ),
        Some("Quoted summary".to_string())
    );
    assert_eq!(
        extract_skill_description_from_str(
            "---\nname: b\ndescription: >\n  First folded line\n  second line.\nother: x\n---\n"
        ),
        Some("First folded line second line.".to_string())
    );
    assert_eq!(
        extract_skill_description_from_str("# Heading Only\n\nFallback prose summary line.\n"),
        Some("Fallback prose summary line.".to_string())
    );

    // 2. Scope detection + workspace-overrides-user precedence + catalog formatting.
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let proj = tmp.path().join("project");

    let ws_skill = proj.join(".agents").join("skills").join("proj-only");
    let ws_override = proj.join("skills").join("shared-skill");
    let user_override = home
        .join(".gemini")
        .join("config")
        .join("skills")
        .join("shared-skill");
    let user_only = home
        .join(".gemini")
        .join("config")
        .join("skills")
        .join("user-only");
    for d in [&ws_skill, &ws_override, &user_override, &user_only] {
        fs::create_dir_all(d).unwrap();
    }
    fs::write(
        ws_skill.join("SKILL.md"),
        "---\nname: proj-only\ndescription: Workspace build conventions.\n---\n# Body\n",
    )
    .unwrap();
    fs::write(
        ws_override.join("SKILL.md"),
        "---\ndescription: Workspace override wins.\n---\n",
    )
    .unwrap();
    fs::write(
        user_override.join("SKILL.md"),
        "---\ndescription: User version should lose.\n---\n",
    )
    .unwrap();
    fs::write(
        user_only.join("SKILL.md"),
        "---\ndescription: >\n  Global user skill\n  from gemini config.\n---\n",
    )
    .unwrap();

    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        home.join(".config").join("mused").display().to_string(),
    );

    let found = discover_local_skills(Some(&proj), Some(&env));
    let by_name: std::collections::HashMap<_, _> =
        found.iter().map(|s| (s.name.as_str(), s)).collect();
    assert_eq!(by_name["proj-only"].scope, "workspace");
    assert_eq!(
        by_name["proj-only"].description.as_deref(),
        Some("Workspace build conventions.")
    );
    assert_eq!(by_name["shared-skill"].scope, "workspace");
    assert_eq!(
        by_name["shared-skill"].description.as_deref(),
        Some("Workspace override wins.")
    );
    assert_eq!(by_name["user-only"].scope, "user");
    assert_eq!(
        by_name["user-only"].description.as_deref(),
        Some("Global user skill from gemini config.")
    );

    let catalog = build_skills_catalog_prompt(Some(&proj), Some(&env), true);
    assert!(catalog.contains("[Available Local Skills]"));
    assert!(catalog.contains("workspace.read_skill"));
    assert!(catalog.contains("### Workspace Skills"));
    assert!(catalog.contains("### User Skills"));
    assert!(catalog.contains("- `proj-only`: Workspace build conventions."));
    assert!(catalog.contains("- `user-only`: Global user skill from gemini config."));
    let ws_pos = catalog.find("### Workspace Skills").unwrap();
    let user_pos = catalog.find("### User Skills").unwrap();
    assert!(
        ws_pos < user_pos,
        "workspace skills must appear before user skills"
    );

    // 3. Respects MUSED_AUTO_SKILLS_MAX and prioritizes workspace skills when capping.
    let mut capped_env = env.clone();
    capped_env.insert("MUSED_AUTO_SKILLS_MAX".into(), "2".into());
    let capped = build_skills_catalog_prompt(Some(&proj), Some(&capped_env), true);
    assert!(capped.contains("`proj-only`"));
    assert!(capped.contains("`shared-skill`"));
    assert!(!capped.contains("`user-only`"));
    assert!(capped.contains("... and 1 more skills"));

    // 4. Respects MUSED_AUTO_SKILLS_CATALOG=0 opt-out.
    let mut off_env = env;
    off_env.insert("MUSED_AUTO_SKILLS_CATALOG".into(), "0".into());
    assert!(build_skills_catalog_prompt(Some(&proj), Some(&off_env), true).is_empty());
}

#[test]
fn context_files_walkup_precedence_and_user_ordering() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let config_dir = home.join(".config").join("mused");
    let outer = tmp.path().join("outer");
    let repo = outer.join("repo");
    let pkg = repo.join("packages").join("web");
    let leaf = pkg.join("src");

    for d in [&config_dir, &repo.join(".git"), &leaf] {
        fs::create_dir_all(d).unwrap();
    }

    // Above repo root (.git boundary): must NOT be loaded
    fs::write(outer.join("AGENTS.md"), "OUTER SHOULD NOT LOAD").unwrap();
    // User-level default (lowest precedence -> first)
    fs::write(config_dir.join("AGENTS.md"), "User default rules.").unwrap();
    // Repo root has BOTH AGENTS.md and CLAUDE.md -> AGENTS.md wins
    fs::write(repo.join("AGENTS.md"), "Repo root AGENTS rules.").unwrap();
    fs::write(
        repo.join("CLAUDE.md"),
        "Repo root CLAUDE should be skipped.",
    )
    .unwrap();
    // Intermediate dir has only CLAUDE.md -> fallback loads it
    fs::write(pkg.join("CLAUDE.md"), "Web package CLAUDE rules.").unwrap();
    // Leaf dir has AGENTS.md -> deepest (highest precedence -> last)
    fs::write(leaf.join("AGENTS.md"), "Leaf src AGENTS rules.").unwrap();

    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());

    let found = discover_context_files(Some(&leaf), Some(&env));
    assert_eq!(found.len(), 4, "expected 4 context files, got {found:?}");

    assert_eq!(found[0].scope, "user");
    assert_eq!(found[0].display_path, "~/.config/mused/AGENTS.md");
    assert_eq!(found[0].content, "User default rules.");

    assert_eq!(found[1].scope, "project");
    assert_eq!(found[1].display_path, "AGENTS.md");
    assert_eq!(found[1].content, "Repo root AGENTS rules.");

    assert_eq!(found[2].scope, "project");
    assert_eq!(found[2].display_path, "packages/web/CLAUDE.md");
    assert_eq!(found[2].content, "Web package CLAUDE rules.");

    assert_eq!(found[3].scope, "project");
    assert_eq!(found[3].display_path, "packages/web/src/AGENTS.md");
    assert_eq!(found[3].content, "Leaf src AGENTS rules.");

    let prompt = build_context_files_prompt(Some(&leaf), Some(&env));
    assert!(prompt.contains("[Project & User Context Files]"));
    assert!(prompt.contains("### [user] ~/.config/mused/AGENTS.md"));
    assert!(prompt.contains("### [project] AGENTS.md"));
    assert!(prompt.contains("### [project] packages/web/CLAUDE.md"));
    assert!(prompt.contains("### [project] packages/web/src/AGENTS.md"));
    assert!(!prompt.contains("OUTER SHOULD NOT LOAD"));
    assert!(!prompt.contains("Repo root CLAUDE should be skipped."));

    let pos_user = prompt.find("User default rules.").unwrap();
    let pos_root = prompt.find("Repo root AGENTS rules.").unwrap();
    let pos_pkg = prompt.find("Web package CLAUDE rules.").unwrap();
    let pos_leaf = prompt.find("Leaf src AGENTS rules.").unwrap();
    assert!(pos_user < pos_root && pos_root < pos_pkg && pos_pkg < pos_leaf);
}

#[test]
fn context_files_skips_escaping_symlinks_and_binary_files() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let config_dir = home.join(".config").join("mused");
    let outside = tmp.path().join("outside-secret.md");
    let repo = tmp.path().join("repo");
    let sub = repo.join("sub");

    for d in [&config_dir, &repo.join(".git"), &sub] {
        fs::create_dir_all(d).unwrap();
    }
    fs::write(&outside, "SECRET OUTSIDE REPO").unwrap();

    // Binary AGENTS.md in sub (contains NUL bytes) -> skipped, falls back to valid CLAUDE.md
    fs::write(sub.join("AGENTS.md"), b"binary\x00content\x00here").unwrap();
    fs::write(sub.join("CLAUDE.md"), "Valid fallback CLAUDE in sub.").unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        // User symlink escaping home/config_dir -> skipped
        symlink(&outside, config_dir.join("AGENTS.md")).unwrap();
        // Repo root symlink escaping repo root -> skipped
        symlink(&outside, repo.join("AGENTS.md")).unwrap();
    }

    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());

    let found = discover_context_files(Some(&sub), Some(&env));
    assert_eq!(
        found.len(),
        1,
        "expected only valid fallback file: {found:?}"
    );
    assert_eq!(found[0].display_path, "sub/CLAUDE.md");
    assert_eq!(found[0].content, "Valid fallback CLAUDE in sub.");
}

#[test]
fn context_files_respects_env_disable_and_max_chars_truncation() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let repo = tmp.path().join("repo");
    fs::create_dir_all(home.join(".config").join("mused")).unwrap();
    fs::create_dir_all(repo.join(".git")).unwrap();

    fs::write(repo.join("AGENTS.md"), "A".repeat(400)).unwrap();

    let mut env_off = EnvMap::new();
    env_off.insert("HOME".into(), home.display().to_string());
    env_off.insert("MUSED_AUTO_CONTEXT_FILES".into(), "0".into());
    assert!(discover_context_files(Some(&repo), Some(&env_off)).is_empty());
    assert!(build_context_files_prompt(Some(&repo), Some(&env_off)).is_empty());

    let mut env_cap = EnvMap::new();
    env_cap.insert("HOME".into(), home.display().to_string());
    env_cap.insert("MUSED_CONTEXT_FILES_MAX_CHARS".into(), "80".into());
    let capped = discover_context_files(Some(&repo), Some(&env_cap));
    assert_eq!(capped.len(), 1);
    assert!(capped[0].truncated);
    assert!(capped[0].content.ends_with("\n... [truncated]"));
    assert!(
        capped[0].content.chars().count() <= 80,
        "truncated content must fit within cap, got {} chars",
        capped[0].content.chars().count()
    );
}

#[test]
fn append_prompt_merges_user_project_env_cli_and_enforces_cap() {
    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let config_dir = home.join(".config").join("mused");
    let repo = tmp.path().join("repo");
    let extra_env_file = tmp.path().join("env-note.md");
    let extra_cli_file = tmp.path().join("cli-note.md");

    fs::create_dir_all(&config_dir).unwrap();
    fs::create_dir_all(repo.join(".mused")).unwrap();
    fs::write(config_dir.join("append.md"), "User append rule.").unwrap();
    fs::write(
        repo.join(".mused").join("APPEND.md"),
        "Project append rule.",
    )
    .unwrap();
    fs::write(&extra_env_file, "Env file rule.").unwrap();
    fs::write(&extra_cli_file, "CLI file rule.").unwrap();

    // 1. Literal env + literal cli
    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());
    env.insert("MUSED_APPEND_PROMPT".into(), "Env literal rule.".into());

    let res = resolve_append_prompt(Some(&repo), Some("CLI literal rule."), Some(&env));
    assert!(!res.truncated);
    assert_eq!(
        res.sources,
        vec![
            "user:~/.config/mused/append.md",
            "project:.mused/APPEND.md",
            "env:MUSED_APPEND_PROMPT",
            "cli:--append-prompt",
        ]
    );
    assert!(res.content.contains("User append rule."));
    assert!(res.content.contains("Project append rule."));
    assert!(res.content.contains("Env literal rule."));
    assert!(res.content.contains("CLI literal rule."));

    let built = build_append_prompt(Some(&repo), Some("CLI literal rule."), Some(&env));
    assert!(built.starts_with("[Custom Instructions]\n"));
    assert!(built.contains("CLI literal rule."));

    // 2. File paths for both env and cli
    let mut env_files = EnvMap::new();
    env_files.insert("HOME".into(), home.display().to_string());
    env_files.insert(
        "MUSED_APPEND_PROMPT".into(),
        extra_env_file.display().to_string(),
    );
    let cli_path_str = extra_cli_file.display().to_string();
    let res_files = resolve_append_prompt(Some(&repo), Some(&cli_path_str), Some(&env_files));
    assert!(!res_files.truncated);
    assert!(res_files.content.contains("Env file rule."));
    assert!(res_files.content.contains("CLI file rule."));

    // 3. Total budget truncation at DEFAULT_APPEND_PROMPT_MAX_CHARS
    let huge_cli = "Z".repeat(DEFAULT_APPEND_PROMPT_MAX_CHARS + 500);
    let res_huge = resolve_append_prompt(None, Some(&huge_cli), Some(&env_files));
    assert!(res_huge.truncated);
    assert!(res_huge.content.ends_with("\n... [truncated]"));
    assert!(res_huge.content.chars().count() <= DEFAULT_APPEND_PROMPT_MAX_CHARS);
}

#[test]
fn scan_preview_matches_hashed_scan_selection_and_caps() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path();
    // Sorted order a,b,c; total cap fits a+b only, deterministically,
    // for both the no-hash preview and the hashed scan.
    for (name, size) in [("a.bin", 100usize), ("b.bin", 100), ("c.bin", 100)] {
        fs::write(root.join(name), vec![7u8; size]).unwrap();
    }
    let preview = mused_core::scan_workspace_preview(root, 1024, 250).unwrap();
    let hashed = scan_workspace_files(root, 1024, 250).unwrap();
    let preview_paths: Vec<(&str, u64)> =
        preview.iter().map(|f| (f.path.as_str(), f.size)).collect();
    let hashed_paths: Vec<(&str, u64)> = hashed.iter().map(|f| (f.path.as_str(), f.size)).collect();
    assert_eq!(preview_paths, vec![("a.bin", 100), ("b.bin", 100)]);
    assert_eq!(preview_paths, hashed_paths);
    assert!(hashed.iter().all(|f| f.sha256.len() == 64));
}
