//! Ignored bench harness for the preamble skills catalog.
//!
//! Uses only public API present at base 0348a28 (`build_skills_catalog_prompt`,
//! `clear_local_skills_cache`, `EnvMap`) so the same file builds the "before"
//! binary in a base checkout and the "after" binary here. Fake/temp skills
//! only: every fixture lives under a fresh `TempDir` with an isolated HOME,
//! config dir, and project cwd; no real skills, account, or network.
//!
//! Driven by `scripts/10wh/skill-catalog.py` via
//! `MUSED_SKILL_CATALOG_BENCH_SCENARIO`:
//!   typical-100-repeat | typical-100-cold |
//!   extreme-1000-repeat | extreme-1000-cold
//! "repeat" warms once (unmeasured) then measures repeat attaches;
//! "cold" clears the cache before every measured attach. Prints one
//! `BENCH_JSON {...}` line with total ms, ms/op, a checksum of every
//! rendered catalog, and an error count (empty/changed catalog).

use std::fs;
use std::time::Instant;

use mused_core::{build_skills_catalog_prompt, clear_local_skills_cache, EnvMap};
use tempfile::TempDir;

fn fnv1a(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn write_skill(root: &std::path::Path, name: &str, scope: &str) {
    let dir = root.join(name);
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("SKILL.md"),
        format!(
            "---\nname: {name}\ndescription: {scope} skill {name} for catalog benchmarking with a realistic one-line summary.\n---\n# {name}\n\nBody text that the catalog must never need to read beyond the description.\n"
        ),
    )
    .unwrap();
}

#[test]
#[ignore = "bench harness driven by scripts/10wh/skill-catalog.py"]
fn skill_catalog_bench() {
    let scenario = std::env::var("MUSED_SKILL_CATALOG_BENCH_SCENARIO")
        .unwrap_or_else(|_| "typical-100-repeat".to_string());
    let (skills, iters, cold) = match scenario.as_str() {
        "typical-100-repeat" => (100usize, 200usize, false),
        "typical-100-cold" => (100, 100, true),
        "extreme-1000-repeat" => (1000, 50, false),
        "extreme-1000-cold" => (1000, 30, true),
        other => panic!("unknown scenario {other}"),
    };

    let tmp = TempDir::new().unwrap();
    let home = tmp.path().join("home");
    let project = tmp.path().join("project");
    fs::create_dir_all(project.join(".git")).unwrap();
    let workspace_root = project.join(".agents").join("skills");
    let user_root = home.join(".agents").join("skills");
    fs::create_dir_all(&workspace_root).unwrap();
    fs::create_dir_all(&user_root).unwrap();
    for i in 0..skills {
        let name = format!("skill-{i:04}");
        if i % 2 == 0 {
            write_skill(&workspace_root, &name, "Workspace");
        } else {
            write_skill(&user_root, &name, "User");
        }
    }

    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.display().to_string());
    env.insert(
        "MUSED_CONFIG_DIR".into(),
        home.join(".config").join("mused").display().to_string(),
    );
    env.insert("MUSED_AUTO_SKILLS_MAX".into(), "60".into());

    clear_local_skills_cache();
    let warm = build_skills_catalog_prompt(Some(&project), Some(&env), true);
    assert!(!warm.is_empty(), "warm catalog must not be empty");
    let expected = fnv1a(warm.as_bytes());
    let catalog_bytes = warm.len();

    let mut errors = 0usize;
    let mut checksum: u64 = 0;
    let started = Instant::now();
    for _ in 0..iters {
        if cold {
            clear_local_skills_cache();
        }
        let catalog = build_skills_catalog_prompt(Some(&project), Some(&env), true);
        let hash = fnv1a(catalog.as_bytes());
        if catalog.is_empty() || hash != expected {
            errors += 1;
        }
        checksum = checksum.wrapping_add(hash);
    }
    let elapsed = started.elapsed();
    let ms = elapsed.as_secs_f64() * 1000.0;
    println!(
        "BENCH_JSON {}",
        serde_json::json!({
            "scenario": scenario,
            "skills": skills,
            "iters": iters,
            "ms": ms,
            "ms_per_op": ms / iters as f64,
            "checksum": format!("{checksum:016x}"),
            "catalog_bytes": catalog_bytes,
            "errors": errors,
        })
    );
    assert_eq!(errors, 0);
}
