//! Local `SKILL.md` discovery and synchronization to the Muse VM (`workspace/custom-skills/`).

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::config::{env_bool, env_int, home_from_env, resolve_paths, EnvMap};
use crate::error::MusedError;
use crate::gateway::Gateway;
use crate::media::{upload_bytes_chunked, DEFAULT_UPLOAD_CHUNK_BYTES};

pub const REMOTE_SKILLS_ROOT: &str = "workspace/custom-skills";
pub const DEFAULT_AUTO_SKILLS_MAX: usize = 60;
const MAX_SKILL_FILE_BYTES: u64 = 5 * 1024 * 1024;
const MAX_DESC_READ_BYTES: u64 = 16 * 1024;
const MAX_DESC_CHARS: usize = 180;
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
    /// Origin scope: `"workspace"` (inside active project `cwd`) or `"user"`.
    #[serde(default)]
    pub scope: String,
    /// One-line summary parsed from YAML frontmatter `description:` or the first prose line.
    #[serde(default)]
    pub description: Option<String>,
}

fn should_skip_dir(name: &str) -> bool {
    SKIP_DIR_NAMES.contains(&name) || name.ends_with(".egg-info")
}

fn strip_matching_quotes(s: &str) -> &str {
    let trimmed = s.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    }
}

fn normalize_and_truncate_desc(raw: &str) -> Option<String> {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let trimmed = collapsed.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.chars().count() <= MAX_DESC_CHARS {
        return Some(trimmed.to_string());
    }
    let mut out: String = trimmed.chars().take(MAX_DESC_CHARS - 3).collect();
    // Avoid cutting mid-word if there's a space near the end.
    if let Some(last_space) = out.rfind(' ') {
        if last_space > MAX_DESC_CHARS / 2 {
            out.truncate(last_space);
        }
    }
    out.push_str("...");
    Some(out)
}

/// Extract a concise 1-line description from a `SKILL.md` file's YAML frontmatter
/// (`description:` inline or folded/literal block scalar) or fall back to its first prose line.
pub fn extract_skill_description_from_str(content: &str) -> Option<String> {
    let content = content.strip_prefix('\u{feff}').unwrap_or(content);
    let lines: Vec<&str> = content.lines().collect();
    let mut body_start = 0usize;

    if lines.first().map(|l| l.trim()) == Some("---") {
        if let Some(end_idx) = lines
            .iter()
            .enumerate()
            .skip(1)
            .find(|(_, l)| matches!(l.trim(), "---" | "..."))
            .map(|(i, _)| i)
        {
            body_start = end_idx + 1;
            let fm = &lines[1..end_idx];
            let mut i = 0usize;
            while i < fm.len() {
                let line = fm[i];
                let trimmed = line.trim_start();
                if let Some(rest) = trimmed.strip_prefix("description:") {
                    let val = rest.trim();
                    if matches!(val, ">" | ">-" | ">+" | "|" | "|-" | "|+") {
                        let base_indent = line.len() - trimmed.len();
                        let mut block = Vec::new();
                        let mut j = i + 1;
                        while j < fm.len() {
                            let next = fm[j];
                            if next.trim().is_empty() {
                                j += 1;
                                continue;
                            }
                            let next_indent = next.len() - next.trim_start().len();
                            if next_indent <= base_indent {
                                break;
                            }
                            block.push(next.trim());
                            j += 1;
                        }
                        if let Some(desc) = normalize_and_truncate_desc(&block.join(" ")) {
                            return Some(desc);
                        }
                        i = j;
                        continue;
                    } else if !val.is_empty() {
                        let unquoted = strip_matching_quotes(val);
                        if let Some(desc) = normalize_and_truncate_desc(unquoted) {
                            return Some(desc);
                        }
                    }
                }
                i += 1;
            }
        }
    }

    let mut in_fence = false;
    for line in lines.iter().skip(body_start) {
        let t = line.trim();
        if t.starts_with("```") || t.starts_with("~~~") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence
            || t.is_empty()
            || t.starts_with('#')
            || t.starts_with("<!--")
            || t == "---"
            || t == "***"
        {
            continue;
        }
        if let Some(desc) = normalize_and_truncate_desc(t) {
            return Some(desc);
        }
    }
    None
}

fn read_skill_description(path: &Path) -> Option<String> {
    let file = fs::File::open(path).ok()?;
    let mut buf = String::new();
    let _ = file.take(MAX_DESC_READ_BYTES).read_to_string(&mut buf);
    extract_skill_description_from_str(&buf)
}

fn skill_search_dirs(
    cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<(PathBuf, &'static str)> {
    let home = home_from_env(env);
    let paths = resolve_paths(env);
    let resolved_cwd = cwd.map(|c| c.canonicalize().unwrap_or_else(|_| c.to_path_buf()));

    let mut raw_dirs: Vec<(PathBuf, &'static str)> = Vec::new();
    for extra in extra_dirs {
        let resolved = extra.canonicalize().unwrap_or_else(|_| extra.clone());
        let scope = if resolved_cwd
            .as_ref()
            .is_some_and(|rc| resolved.starts_with(rc))
        {
            "workspace"
        } else {
            "user"
        };
        raw_dirs.push((resolved, scope));
    }

    if let Some(c) = cwd {
        // Walk up from cwd to repository root (`.git`) so monorepo subdirectories
        // inherit repo-root `.agents/skills` (closest directory takes highest priority).
        let mut cursor = Some(c.canonicalize().unwrap_or_else(|_| c.to_path_buf()));
        let mut depth = 0usize;
        while let Some(dir) = cursor {
            raw_dirs.push((dir.join(".agents").join("skills"), "workspace"));
            if depth == 0 {
                raw_dirs.push((dir.join(".claude").join("skills"), "workspace"));
                raw_dirs.push((dir.join(".codex").join("skills"), "workspace"));
                raw_dirs.push((dir.join(".gemini").join("skills"), "workspace"));
                raw_dirs.push((dir.join("skills"), "workspace"));
            }
            if dir.join(".git").exists() || depth >= 12 {
                break;
            }
            cursor = dir.parent().map(Path::to_path_buf);
            depth += 1;
        }
    }

    let env_dirs = match env {
        Some(m) => m.get("MUSED_SKILLS_DIRS").cloned(),
        None => std::env::var("MUSED_SKILLS_DIRS").ok(),
    };
    if let Some(val) = env_dirs {
        for p in std::env::split_paths(&val) {
            if !p.as_os_str().is_empty() {
                let resolved = p.canonicalize().unwrap_or(p);
                let scope = if resolved_cwd
                    .as_ref()
                    .is_some_and(|rc| resolved.starts_with(rc))
                {
                    "workspace"
                } else {
                    "user"
                };
                raw_dirs.push((resolved, scope));
            }
        }
    }

    raw_dirs.push((paths.config_dir.join("skills"), "user"));
    raw_dirs.push((home.join(".agents").join("skills"), "user"));
    raw_dirs.push((home.join(".claude").join("skills"), "user"));
    raw_dirs.push((home.join(".codex").join("skills"), "user"));
    raw_dirs.push((home.join(".gemini").join("config").join("skills"), "user"));
    raw_dirs.push((home.join(".gemini").join("skills"), "user"));

    let mut deduped = Vec::new();
    let mut seen = HashSet::new();
    for (d, scope) in raw_dirs {
        let resolved = d.canonicalize().unwrap_or(d);
        let key = resolved.display().to_string();
        if seen.insert(key) {
            deduped.push((resolved, scope));
        }
    }
    deduped
}

/// Discover local `SKILL.md` files across project, configured, and standard user skill directories.
pub fn discover_local_skills(cwd: Option<&Path>, env: Option<&EnvMap>) -> Vec<SkillInfo> {
    discover_local_skills_with_extras(cwd, &[], env)
}

const SKILLS_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(30);

type SkillsCacheMap = std::collections::HashMap<String, (std::time::Instant, Vec<SkillInfo>)>;

fn skills_cache() -> &'static std::sync::Mutex<SkillsCacheMap> {
    static CACHE: std::sync::OnceLock<std::sync::Mutex<SkillsCacheMap>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

/// Clear the short-lived local skill discovery cache (called on `/reload` or skill changes).
pub fn clear_local_skills_cache() {
    if let Ok(mut map) = skills_cache().lock() {
        map.clear();
    }
}

/// Cached variant of [`discover_local_skills`] (30 s TTL, bypassed when custom `env` overrides
/// are supplied in tests) to avoid repeated filesystem walks on every `$` prompt or session event.
pub fn discover_local_skills_cached(cwd: Option<&Path>, env: Option<&EnvMap>) -> Vec<SkillInfo> {
    if env.is_some() {
        return discover_local_skills(cwd, env);
    }
    let key = cwd
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "<none>".to_string());
    if let Ok(map) = skills_cache().lock() {
        if let Some((ts, cached)) = map.get(&key) {
            if ts.elapsed() < SKILLS_CACHE_TTL {
                return cached.clone();
            }
        }
    }
    let fresh = discover_local_skills(cwd, None);
    if let Ok(mut map) = skills_cache().lock() {
        if map.len() > 32 {
            map.retain(|_, (ts, _)| ts.elapsed() < SKILLS_CACHE_TTL);
        }
        map.insert(key, (std::time::Instant::now(), fresh.clone()));
    }
    fresh
}

/// Safely read a relative sub-file (e.g. `references/guide.md`) inside a discovered skill directory.
/// Rejects absolute paths, traversal (`..`), NUL bytes, symlinks escaping the skill root, and
/// files exceeding [`MAX_SKILL_FILE_BYTES`].
pub fn read_skill_subfile(skill: &SkillInfo, sub_path: &str) -> Result<String, MusedError> {
    let trimmed = sub_path.trim().replace('\\', "/");
    if trimmed.is_empty() {
        return Err(MusedError::Validation(
            "skill sub_path cannot be empty".into(),
        ));
    }
    if trimmed.starts_with('/') || trimmed.contains('\0') {
        return Err(MusedError::Validation(format!(
            "Invalid skill sub_path {sub_path:?}: must be relative to the skill directory"
        )));
    }
    let rel = Path::new(&trimmed);
    for comp in rel.components() {
        if matches!(
            comp,
            std::path::Component::ParentDir
                | std::path::Component::RootDir
                | std::path::Component::Prefix(_)
        ) {
            return Err(MusedError::Validation(format!(
                "Invalid skill sub_path {sub_path:?}: path traversal is not allowed"
            )));
        }
    }
    let root = skill
        .dir
        .canonicalize()
        .unwrap_or_else(|_| skill.dir.clone());
    let candidate = root.join(rel);
    let resolved = candidate.canonicalize().map_err(|_| {
        MusedError::Validation(format!(
            "Skill file `{trimmed}` not found inside skill `{}`",
            skill.name
        ))
    })?;
    if !resolved.starts_with(&root) || !resolved.is_file() {
        return Err(MusedError::Validation(format!(
            "Skill file `{trimmed}` escapes skill `{}` directory",
            skill.name
        )));
    }
    let meta = fs::metadata(&resolved)?;
    if meta.len() > MAX_SKILL_FILE_BYTES {
        return Err(MusedError::Validation(format!(
            "Skill file `{trimmed}` exceeds size limit ({} bytes)",
            MAX_SKILL_FILE_BYTES
        )));
    }
    Ok(fs::read_to_string(&resolved)?)
}

pub fn discover_local_skills_with_extras(
    cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<SkillInfo> {
    let mut skills: BTreeMap<String, SkillInfo> = BTreeMap::new();
    for (root, scope) in skill_search_dirs(cwd, extra_dirs, env) {
        if !root.is_dir() {
            continue;
        }
        let direct = root.join("SKILL.md");
        if direct.is_file() {
            if let Some(name) = root.file_name().and_then(|n| n.to_str()) {
                skills.entry(name.to_string()).or_insert_with(|| {
                    let path = direct.canonicalize().unwrap_or(direct);
                    let description = read_skill_description(&path);
                    SkillInfo {
                        name: name.to_string(),
                        path,
                        dir: root.clone(),
                        scope: scope.to_string(),
                        description,
                    }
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
                skills.entry(name.clone()).or_insert_with(|| {
                    let path = skill_md.canonicalize().unwrap_or(skill_md);
                    let description = read_skill_description(&path);
                    SkillInfo {
                        name,
                        path,
                        dir: child,
                        scope: scope.to_string(),
                        description,
                    }
                });
            }
        }
    }
    skills.into_values().collect()
}

/// Build a compact `[Available Local Skills]` catalog block for the Turn 1 ACP preamble.
///
/// Discovers both workspace-scoped and user-scoped `SKILL.md` files (workspace skills listed
/// first so project conventions take priority). Controlled by `MUSED_AUTO_SKILLS_CATALOG`
/// (default `true`) and `MUSED_AUTO_SKILLS_MAX` (default `60`).
pub fn build_skills_catalog_prompt(
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
    can_read_skill_tool: bool,
) -> String {
    if !env_bool("MUSED_AUTO_SKILLS_CATALOG", true, env) {
        return String::new();
    }
    let max_skills =
        env_int("MUSED_AUTO_SKILLS_MAX", DEFAULT_AUTO_SKILLS_MAX as i64, env).max(0) as usize;
    if max_skills == 0 {
        return String::new();
    }

    let mut skills = discover_local_skills(cwd, env);
    if skills.is_empty() {
        return String::new();
    }

    // Prioritize workspace skills first, then user skills, sorted alphabetically within each scope.
    skills.sort_by(|a, b| {
        let a_rank = if a.scope == "workspace" { 0u8 } else { 1u8 };
        let b_rank = if b.scope == "workspace" { 0u8 } else { 1u8 };
        a_rank
            .cmp(&b_rank)
            .then_with(|| {
                a.name
                    .to_ascii_lowercase()
                    .cmp(&b.name.to_ascii_lowercase())
            })
            .then_with(|| a.name.cmp(&b.name))
    });

    let total = skills.len();
    let shown: Vec<SkillInfo> = skills.into_iter().take(max_skills).collect();
    let omitted = total.saturating_sub(shown.len());

    let workspace_skills: Vec<&SkillInfo> =
        shown.iter().filter(|s| s.scope == "workspace").collect();
    let user_skills: Vec<&SkillInfo> = shown.iter().filter(|s| s.scope != "workspace").collect();

    let mut lines = Vec::new();
    lines.push("[Available Local Skills]".to_string());
    if can_read_skill_tool {
        lines.push(
            "Local `SKILL.md` skills are available from this workspace and the user's environment."
                .to_string(),
        );
        lines.push(
            "When a listed skill matches the user's task, load its full instructions FIRST by calling `workspace.read_skill` with `{\"name\": \"<skill_name>\"}` inside a ```mused-tool-call``` block. Do NOT guess a skill's instructions without loading it first."
                .to_string(),
        );
    } else {
        lines.push(
            "Local `SKILL.md` skills are available in this environment (the user can inject one with `/skill <name>`)."
                .to_string(),
        );
    }

    let format_entry = |s: &SkillInfo| -> String {
        match s.description.as_deref() {
            Some(desc) if !desc.is_empty() => format!("- `{}`: {desc}", s.name),
            _ => format!("- `{}`", s.name),
        }
    };

    if !workspace_skills.is_empty() {
        lines.push(String::new());
        lines.push("### Workspace Skills".to_string());
        for s in workspace_skills {
            lines.push(format_entry(s));
        }
    }
    if !user_skills.is_empty() {
        lines.push(String::new());
        lines.push("### User Skills".to_string());
        for s in user_skills {
            lines.push(format_entry(s));
        }
    }
    if omitted > 0 {
        lines.push(String::new());
        lines.push(format!(
            "... and {omitted} more skills (use `/skill` to list all or `workspace.read_skill` by name)."
        ));
    }

    lines.join("\n")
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
