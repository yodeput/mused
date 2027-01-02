//! Cached preamble skills catalog: identical repeat attaches, env/root
//! key changes, `/reload` invalidation, concurrent singleflight, and
//! descriptions read only for shown skills. Fake/temp skills only.
//!
//! Tests in this binary serialize on one lock because the catalog cache
//! is process-global and the reload test clears it; each test still uses
//! its own temp cwd/HOME so cache keys never collide.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier, Mutex, OnceLock};

use mused_core::{
    build_skills_catalog_prompt, build_skills_catalog_prompt_arc, clear_local_skills_cache,
    discover_local_skills_cached, discover_local_skills_cached_limited,
    discover_local_skills_cached_metadata_arc, EnvMap,
};
use tempfile::TempDir;

fn serial() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct Fixture {
    _tmp: TempDir,
    home: PathBuf,
    project: PathBuf,
    env: EnvMap,
}

fn write_skill(root: &Path, name: &str, description: &str) {
    let dir = root.join(name);
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("SKILL.md"),
        format!("---\nname: {name}\ndescription: {description}\n---\n# {name}\n"),
    )
    .unwrap();
}

impl Fixture {
    fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let home = tmp.path().join("home");
        let project = tmp.path().join("project");
        fs::create_dir_all(project.join(".git")).unwrap();
        fs::create_dir_all(&home).unwrap();
        let mut env = EnvMap::new();
        env.insert("HOME".into(), home.display().to_string());
        env.insert(
            "MUSED_CONFIG_DIR".into(),
            home.join(".config").join("mused").display().to_string(),
        );
        Self {
            _tmp: tmp,
            home,
            project,
            env,
        }
    }

    fn workspace_root(&self) -> PathBuf {
        self.project.join(".agents").join("skills")
    }

    fn user_root(&self) -> PathBuf {
        self.home.join(".agents").join("skills")
    }

    fn catalog(&self, env: &EnvMap) -> Arc<str> {
        build_skills_catalog_prompt_arc(Some(&self.project), Some(env), true)
    }
}

#[test]
fn repeat_attach_returns_identical_catalog_arc() {
    let _guard = serial();
    let fx = Fixture::new();
    write_skill(&fx.workspace_root(), "beta", "Beta workspace skill.");
    write_skill(&fx.workspace_root(), "alpha", "Alpha workspace skill.");
    write_skill(&fx.user_root(), "gamma", "Gamma user skill.");

    let first = fx.catalog(&fx.env);
    let expected = "[Available Local Skills]\n\
        Local `SKILL.md` skills are available from this workspace and the user's environment.\n\
        When a listed skill matches the user's task, load its full instructions FIRST by calling `workspace.read_skill` with `{\"name\": \"<skill_name>\"}` inside a ```mused-tool-call``` block. Do NOT guess a skill's instructions without loading it first.\n\n\
        ### Workspace Skills\n\
        - `alpha`: Alpha workspace skill.\n\
        - `beta`: Beta workspace skill.\n\n\
        ### User Skills\n\
        - `gamma`: Gamma user skill.";
    assert_eq!(&*first, expected);
    assert_eq!(
        build_skills_catalog_prompt(Some(&fx.project), Some(&fx.env), true),
        expected
    );

    // Mutations within the TTL do not leak into a repeat attach: the same
    // rendered Arc and metadata Arc are served, byte-identical.
    write_skill(&fx.workspace_root(), "alpha", "Changed description.");
    write_skill(&fx.workspace_root(), "delta", "New skill.");
    let second = fx.catalog(&fx.env);
    assert!(Arc::ptr_eq(&first, &second), "repeat attach must reuse Arc");
    assert_eq!(&*second, expected);

    let metadata_a = discover_local_skills_cached_metadata_arc(Some(&fx.project), Some(&fx.env));
    let metadata_b = discover_local_skills_cached_metadata_arc(Some(&fx.project), Some(&fx.env));
    assert!(Arc::ptr_eq(&metadata_a, &metadata_b));
    let display_names: Vec<&str> = metadata_a.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(display_names, ["alpha", "beta", "gamma"]);
    assert!(metadata_a.iter().all(|s| s.description.is_none()));

    // Full cached discovery keeps historical name order + descriptions;
    // limited discovery is display order with shown descriptions only.
    let all = discover_local_skills_cached(Some(&fx.project), Some(&fx.env));
    let all_names: Vec<&str> = all.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(all_names, ["alpha", "beta", "gamma"]);
    assert_eq!(
        all[0].description.as_deref(),
        Some("Alpha workspace skill.")
    );
    let limited = discover_local_skills_cached_limited(Some(&fx.project), Some(&fx.env), 2);
    let limited_names: Vec<&str> = limited.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(limited_names, ["alpha", "beta"]);
    assert!(limited.iter().all(|s| s.description.is_some()));
}

#[test]
fn env_change_rescans_but_unrelated_env_does_not() {
    let _guard = serial();
    let fx = Fixture::new();
    write_skill(&fx.workspace_root(), "alpha", "Alpha workspace skill.");
    write_skill(&fx.user_root(), "gamma", "Gamma user skill.");
    let base = fx.catalog(&fx.env);
    assert!(base.contains("`gamma`"));

    // Unrelated variables are not part of the fingerprint.
    let mut unrelated = fx.env.clone();
    unrelated.insert("SOME_UNRELATED_VAR".into(), "changed".into());
    assert!(Arc::ptr_eq(&base, &fx.catalog(&unrelated)));

    // MUSED_SKILLS_DIRS adds a root: immediate rescan, no TTL wait.
    let extra_root = fx.home.join("extra-skills");
    write_skill(&extra_root, "extra", "Extra root skill.");
    let mut with_extra = fx.env.clone();
    with_extra.insert("MUSED_SKILLS_DIRS".into(), extra_root.display().to_string());
    let extra_catalog = fx.catalog(&with_extra);
    assert!(!Arc::ptr_eq(&base, &extra_catalog));
    assert!(extra_catalog.contains("- `extra`: Extra root skill."));
    assert!(Arc::ptr_eq(&extra_catalog, &fx.catalog(&with_extra)));

    // HOME change swaps the user roots.
    let other_home = fx.home.join("other-home");
    write_skill(
        &other_home.join(".agents").join("skills"),
        "omega",
        "Omega user skill.",
    );
    let mut other_env = fx.env.clone();
    other_env.insert("HOME".into(), other_home.display().to_string());
    let other_catalog = fx.catalog(&other_env);
    assert!(other_catalog.contains("- `omega`: Omega user skill."));
    assert!(!other_catalog.contains("`gamma`"));

    // Render-only env selects a variant of the same catalog: cap and
    // opt-out change the string without poisoning the cached entry.
    let mut capped = fx.env.clone();
    capped.insert("MUSED_AUTO_SKILLS_MAX".into(), "1".into());
    let capped_catalog = fx.catalog(&capped);
    assert!(capped_catalog.contains("`alpha`"));
    assert!(!capped_catalog.contains("`gamma`"));
    assert!(capped_catalog.contains("... and 1 more skills"));
    let mut off = fx.env.clone();
    off.insert("MUSED_AUTO_SKILLS_CATALOG".into(), "0".into());
    assert!(fx.catalog(&off).is_empty());
    assert!(Arc::ptr_eq(&base, &fx.catalog(&fx.env)));
}

#[test]
fn reload_clear_invalidates_catalog() {
    let _guard = serial();
    let fx = Fixture::new();
    write_skill(&fx.workspace_root(), "alpha", "Alpha workspace skill.");
    let before = fx.catalog(&fx.env);
    assert!(!before.contains("`delta`"));

    write_skill(&fx.workspace_root(), "alpha", "Alpha updated.");
    write_skill(&fx.workspace_root(), "delta", "Delta new skill.");
    // Still cached until invalidation (the /reload contract).
    assert!(Arc::ptr_eq(&before, &fx.catalog(&fx.env)));

    clear_local_skills_cache();
    let after = fx.catalog(&fx.env);
    assert!(!Arc::ptr_eq(&before, &after));
    assert!(after.contains("- `alpha`: Alpha updated."));
    assert!(after.contains("- `delta`: Delta new skill."));
    assert!(Arc::ptr_eq(&after, &fx.catalog(&fx.env)));
}

#[test]
fn concurrent_attach_shares_one_scan_and_render() {
    let _guard = serial();
    let fx = Fixture::new();
    for i in 0..60 {
        write_skill(
            &fx.workspace_root(),
            &format!("skill-{i:03}"),
            "Concurrent catalog skill.",
        );
    }
    clear_local_skills_cache();

    let run_wave = |fx: &Fixture| -> Vec<(Arc<str>, Arc<[mused_core::SkillInfo]>)> {
        let barrier = Arc::new(Barrier::new(16));
        let project = fx.project.clone();
        let env = fx.env.clone();
        let handles: Vec<_> = (0..16)
            .map(|_| {
                let barrier = Arc::clone(&barrier);
                let project = project.clone();
                let env = env.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    (
                        build_skills_catalog_prompt_arc(Some(&project), Some(&env), true),
                        discover_local_skills_cached_metadata_arc(Some(&project), Some(&env)),
                    )
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    };

    // Every concurrent caller receives the same rendered Arc and the same
    // metadata Arc: one scan built the catalog they all share. Separate
    // scans would allocate separate Arcs.
    let wave = run_wave(&fx);
    for (catalog, metadata) in &wave[1..] {
        assert!(Arc::ptr_eq(&wave[0].0, catalog));
        assert!(Arc::ptr_eq(&wave[0].1, metadata));
        assert_eq!(&**catalog, &*wave[0].0);
    }
    assert_eq!(wave[0].1.len(), 60);

    // After a reload clear, a concurrent wave again shares one new scan.
    clear_local_skills_cache();
    let wave2 = run_wave(&fx);
    for (catalog, metadata) in &wave2[1..] {
        assert!(Arc::ptr_eq(&wave2[0].0, catalog));
        assert!(Arc::ptr_eq(&wave2[0].1, metadata));
    }
    assert!(!Arc::ptr_eq(&wave[0].0, &wave2[0].0));
    assert_eq!(&*wave[0].0, &*wave2[0].0);
}

#[test]
fn descriptions_are_read_only_for_shown_skills() {
    let _guard = serial();
    let fx = Fixture::new();
    write_skill(&fx.workspace_root(), "a-first", "A original.");
    write_skill(&fx.workspace_root(), "b-second", "B original.");
    write_skill(&fx.workspace_root(), "c-third", "C original.");

    let mut capped = fx.env.clone();
    capped.insert("MUSED_AUTO_SKILLS_MAX".into(), "1".into());
    let one = fx.catalog(&capped);
    assert!(one.contains("- `a-first`: A original."));
    assert!(one.contains("... and 2 more skills"));

    // b-second was beyond the cap, so its description was never read:
    // raising the cap on the same cached catalog sees the new text,
    // while the already-shown a-first keeps its cached description.
    write_skill(&fx.workspace_root(), "a-first", "A changed.");
    write_skill(&fx.workspace_root(), "b-second", "B updated after cap.");
    let mut raised = fx.env.clone();
    raised.insert("MUSED_AUTO_SKILLS_MAX".into(), "2".into());
    let two = fx.catalog(&raised);
    assert!(two.contains("- `a-first`: A original."), "{two}");
    assert!(two.contains("- `b-second`: B updated after cap."), "{two}");
    assert!(two.contains("... and 1 more skills"));

    // Same for the limited picker path: c-third is read only when shown.
    write_skill(&fx.workspace_root(), "c-third", "C updated after cap.");
    let limited = discover_local_skills_cached_limited(Some(&fx.project), Some(&fx.env), 3);
    assert_eq!(limited[2].name, "c-third");
    assert_eq!(
        limited[2].description.as_deref(),
        Some("C updated after cap.")
    );
}

#[test]
fn different_cwd_gets_its_own_catalog() {
    let _guard = serial();
    let fx = Fixture::new();
    write_skill(&fx.workspace_root(), "alpha", "Alpha workspace skill.");
    let other_project = fx.home.join("other-project");
    fs::create_dir_all(other_project.join(".git")).unwrap();
    write_skill(
        &other_project.join(".agents").join("skills"),
        "omega",
        "Omega workspace skill.",
    );

    let first = fx.catalog(&fx.env);
    let other = build_skills_catalog_prompt_arc(Some(&other_project), Some(&fx.env), true);
    assert!(first.contains("`alpha`") && !first.contains("`omega`"));
    assert!(other.contains("`omega`") && !other.contains("`alpha`"));
    assert!(Arc::ptr_eq(&first, &fx.catalog(&fx.env)));
    assert!(Arc::ptr_eq(
        &other,
        &build_skills_catalog_prompt_arc(Some(&other_project), Some(&fx.env), true)
    ));
}

#[test]
fn parallel_scan_keeps_first_root_wins_direct_root_and_skips() {
    let _guard = serial();
    let fixture = Fixture::new();
    let workspace_root = fixture.project.join(".agents").join("skills");
    let user_root = fixture.home.join(".agents").join("skills");
    // 40 skills per root crosses the parallel-scan threshold; the user
    // root shadows every name and must lose to the workspace root.
    for i in 0..40 {
        let name = format!("skill-{i:02}");
        write_skill(&workspace_root, &name, "workspace wins");
        write_skill(&user_root, &name, "user shadowed");
    }
    write_skill(&workspace_root, ".hidden", "hidden");
    write_skill(&workspace_root, "node_modules", "skipped");
    // A root that directly contains SKILL.md is itself one skill and its
    // children are ignored.
    let direct_root = fixture.home.join("direct-skill");
    fs::create_dir_all(direct_root.join("child")).unwrap();
    fs::write(
        direct_root.join("SKILL.md"),
        "---\nname: direct-skill\ndescription: direct root\n---\n",
    )
    .unwrap();
    fs::write(
        direct_root.join("child").join("SKILL.md"),
        "---\nname: child\ndescription: ignored\n---\n",
    )
    .unwrap();

    let skills = mused_core::discover_local_skills_with_extras(
        Some(&fixture.project),
        &[direct_root],
        Some(&fixture.env),
    );
    assert_eq!(skills.len(), 41, "{skills:?}");
    assert!(skills
        .iter()
        .all(|s| s.name != ".hidden" && s.name != "node_modules" && s.name != "child"));
    let first = &skills[0];
    assert_eq!(first.name, "direct-skill");
    assert_eq!(first.description.as_deref(), Some("direct root"));
    for skill in &skills[1..] {
        assert_eq!(skill.scope, "workspace", "{}", skill.name);
        assert_eq!(skill.description.as_deref(), Some("workspace wins"));
    }
    let names: Vec<&str> = skills.iter().map(|s| s.name.as_str()).collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    assert_eq!(names, sorted, "name order preserved");
}
