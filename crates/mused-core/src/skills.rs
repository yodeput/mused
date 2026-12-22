//! Local `SKILL.md` discovery and synchronization to the Muse VM (`workspace/custom-skills/`).

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::config::{home_from_env, resolve_paths, EnvMap};
use crate::error::MusedError;
use crate::gateway::Gateway;
use crate::media::{upload_bytes_chunked, DEFAULT_UPLOAD_CHUNK_BYTES};

pub const REMOTE_SKILLS_ROOT: &str = "workspace/custom-skills";
const MAX_SKILL_FILE_BYTES: u64 = 5 * 1024 * 1024;
const SKIP_DIR_NAMES: &[&str] = &[
    ".git",
    ".hg",
    ".svn",
    ".venv",
    "venv",
    "node_modules",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    ".mypy_cache",
    "dist",
    "build",
    "target",
];

fn safe_skill_name_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"[^A-Za-z0-9._-]+").unwrap())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SkillInfo {
    pub name: String,
    pub path: PathBuf,
    pub dir: PathBuf,
}

fn should_skip_dir(name: &str) -> bool {
    SKIP_DIR_NAMES.contains(&name) || name.ends_with(".egg-info")
}

fn skill_search_dirs(
    cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<PathBuf> {
    let home = home_from_env(env);
    let paths = resolve_paths(env);

    let mut raw_dirs: Vec<PathBuf> = Vec::new();
    raw_dirs.extend(extra_dirs.iter().cloned());

    if let Some(c) = cwd {
        raw_dirs.push(c.join(".agents").join("skills"));
        raw_dirs.push(c.join(".claude").join("skills"));
        raw_dirs.push(c.join("skills"));
    }

    let env_dirs = match env {
        Some(m) => m.get("MUSED_SKILLS_DIRS").cloned(),
        None => std::env::var("MUSED_SKILLS_DIRS").ok(),
    };
    if let Some(val) = env_dirs {
        for p in std::env::split_paths(&val) {
            if !p.as_os_str().is_empty() {
                raw_dirs.push(p);
            }
        }
    }

    raw_dirs.push(paths.config_dir.join("skills"));
    raw_dirs.push(home.join(".agents").join("skills"));
    raw_dirs.push(home.join(".claude").join("skills"));
    raw_dirs.push(home.join(".codex").join("skills"));
    raw_dirs.push(home.join(".gemini").join("config").join("skills"));

    let mut deduped = Vec::new();
    let mut seen = HashSet::new();
    for d in raw_dirs {
        let resolved = d.canonicalize().unwrap_or(d);
        let key = resolved.display().to_string();
        if seen.insert(key) {
            deduped.push(resolved);
        }
    }
    deduped
}

/// Discover local `SKILL.md` files across project, configured, and standard user skill directories.
pub fn discover_local_skills(cwd: Option<&Path>, env: Option<&EnvMap>) -> Vec<SkillInfo> {
    discover_local_skills_with_extras(cwd, &[], env)
}

pub fn discover_local_skills_with_extras(
    cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<SkillInfo> {
    let mut skills: BTreeMap<String, SkillInfo> = BTreeMap::new();
    for root in skill_search_dirs(cwd, extra_dirs, env) {
        if !root.is_dir() {
            continue;
        }
        let direct = root.join("SKILL.md");
        if direct.is_file() {
            if let Some(name) = root.file_name().and_then(|n| n.to_str()) {
                skills.entry(name.to_string()).or_insert_with(|| SkillInfo {
                    name: name.to_string(),
                    path: direct.canonicalize().unwrap_or(direct),
                    dir: root.clone(),
                });
            }
            continue;
        }

        let Ok(rd) = fs::read_dir(&root) else {
            continue;
        };
        let mut children: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
        children.sort();

        for child in children {
            if !child.is_dir() {
                continue;
            }
            let Some(name) = child
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
            else {
                continue;
            };
            if name.starts_with('.') || should_skip_dir(&name) {
                continue;
            }
            let skill_md = child.join("SKILL.md");
            if skill_md.is_file() {
                skills.entry(name.clone()).or_insert_with(|| SkillInfo {
                    name,
                    path: skill_md.canonicalize().unwrap_or(skill_md),
                    dir: child,
                });
            }
        }
    }
    skills.into_values().collect()
}

pub fn load_local_skill_text(
    name: &str,
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
) -> Option<String> {
    let target = name.trim();
    if target.is_empty() {
        return None;
    }
    let skills = discover_local_skills(cwd, env);
    let found = skills
        .iter()
        .find(|s| s.name == target)
        .or_else(|| skills.iter().find(|s| s.name.eq_ignore_ascii_case(target)))?;
    fs::read_to_string(&found.path).ok()
}

fn safe_skill_slug(name: &str) -> String {
    let cleaned = safe_skill_name_re().replace_all(name.trim(), "-");
    let trimmed = cleaned.trim_matches(['.', '-']);
    if trimmed.is_empty() {
        "skill".to_string()
    } else {
        trimmed.to_string()
    }
}

fn collect_skill_files(skill_dir: &Path) -> Vec<(String, PathBuf)> {
    let Ok(root) = skill_dir.canonicalize() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
        let Ok(rd) = fs::read_dir(dir) else {
            return;
        };
        let mut entries: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
        entries.sort();
        for p in entries {
            let Some(name) = p.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name == ".DS_Store" {
                continue;
            }
            if p.is_symlink() {
                let Ok(resolved) = p.canonicalize() else {
                    continue;
                };
                if !resolved.starts_with(root) {
                    continue;
                }
            }
            if p.is_dir() {
                if name.starts_with('.') || should_skip_dir(name) {
                    continue;
                }
                walk(root, &p, out);
            } else if p.is_file() {
                let Ok(meta) = fs::metadata(&p) else {
                    continue;
                };
                if meta.len() > MAX_SKILL_FILE_BYTES {
                    continue;
                }
                if let Ok(rel) = p.strip_prefix(root) {
                    let rel_posix = rel
                        .components()
                        .map(|c| c.as_os_str().to_string_lossy().into_owned())
                        .collect::<Vec<_>>()
                        .join("/");
                    out.push((rel_posix, p));
                }
            }
        }
    }
    walk(&root, &root, &mut out);
    out
}

/// Upload local skill folders (`SKILL.md` and companion files) to `workspace/custom-skills/`.
pub async fn sync_skills_to_vm(
    gw: &Gateway,
    cwd: Option<&Path>,
    names: Option<&[String]>,
    env: Option<&EnvMap>,
) -> Result<Value, MusedError> {
    let discovered = discover_local_skills(cwd, env);
    let mut missing = Vec::new();
    let mut selected: Vec<SkillInfo> = Vec::new();

    if let Some(wanted_list) = names {
        let mut seen = HashSet::new();
        for raw in wanted_list {
            let wanted = raw.trim();
            if wanted.is_empty() {
                continue;
            }
            let found = discovered.iter().find(|s| s.name == wanted).or_else(|| {
                discovered
                    .iter()
                    .find(|s| s.name.eq_ignore_ascii_case(wanted))
            });
            match found {
                Some(skill) => {
                    if seen.insert(skill.name.clone()) {
                        selected.push(skill.clone());
                    }
                }
                None => missing.push(wanted.to_string()),
            }
        }
    } else {
        selected = discovered;
    }

    let mut synced = Vec::new();
    let mut errors = Vec::new();
    let mut files_uploaded = 0usize;
    let mut bytes_uploaded = 0usize;

    for skill in selected {
        let slug = safe_skill_slug(&skill.name);
        let files = collect_skill_files(&skill.dir);
        let mut skill_ok = true;
        for (rel_posix, local_file) in files {
            let remote_path = format!("{REMOTE_SKILLS_ROOT}/{slug}/{rel_posix}");
            match fs::read(&local_file) {
                Ok(raw) => {
                    let fname = local_file
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("file");
                    match upload_bytes_chunked(
                        gw,
                        &raw,
                        fname,
                        Some(&remote_path),
                        true,
                        DEFAULT_UPLOAD_CHUNK_BYTES,
                    )
                    .await
                    {
                        Ok(_) => {
                            files_uploaded += 1;
                            bytes_uploaded += raw.len();
                        }
                        Err(e) => {
                            skill_ok = false;
                            errors.push(json!({
                                "skill": skill.name,
                                "file": rel_posix,
                                "error": e.to_string(),
                            }));
                        }
                    }
                }
                Err(e) => {
                    skill_ok = false;
                    errors.push(json!({
                        "skill": skill.name,
                        "file": rel_posix,
                        "error": e.to_string(),
                    }));
                }
            }
        }
        if skill_ok {
            synced.push(skill.name);
        }
    }

    Ok(json!({
        "ok": errors.is_empty(),
        "synced": synced,
        "missing": missing,
        "files_uploaded": files_uploaded,
        "bytes_uploaded": bytes_uploaded,
        "errors": errors,
        "remote_root": REMOTE_SKILLS_ROOT,
    }))
}
