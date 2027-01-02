//! Local `SKILL.md` discovery and synchronization to the Muse VM (`workspace/custom-skills/`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{stream, StreamExt};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::config::{
    atomic_write_text, config_dir_from_env, env_bool, env_int, file_lock, home_from_env,
    resolve_paths, EnvMap,
};
use crate::error::MusedError;
use crate::gateway::Gateway;
use crate::hash::{sha256_files_parallel_with_identity, sha256_hex, FileIdentity};
use crate::media::{upload_bytes_chunked, DEFAULT_UPLOAD_CHUNK_BYTES};

pub const REMOTE_SKILLS_ROOT: &str = "workspace/custom-skills";
/// Remote manifest recording the hash of every file the last validated
/// skills sync established under [`REMOTE_SKILLS_ROOT`]. A repeat sync
/// fetches only this file (1 RPC) when nothing changed locally.
pub const REMOTE_SKILLS_MANIFEST: &str = "workspace/custom-skills/.mused-manifest.json";
/// Max distinct skill files uploaded/deleted in flight during one sync.
/// Each file still uploads its 48 KiB chunks sequentially; only distinct
/// remote paths overlap, so no two in-flight writes share a path.
pub const SKILLS_SYNC_CONCURRENCY: usize = 24;
pub const DEFAULT_AUTO_SKILLS_MAX: usize = 60;
const SKILLS_STATE_FILE: &str = "skills.json";
const MAX_MANIFEST_BYTES: u64 = 4 * 1024 * 1024;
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

/// Canonicalize only when the path exists: `canonicalize` on a missing
/// path always errors (and the caller keeps the raw path), but still
/// walks every component. One `symlink_metadata` proves absence (or a
/// broken symlink, which also fails canonicalize) far more cheaply.
/// This runs on every cached-catalog hit, where most roots are absent.
fn canonicalize_if_present(path: PathBuf) -> PathBuf {
    if fs::symlink_metadata(&path).is_err() {
        return path;
    }
    path.canonicalize().unwrap_or(path)
}

fn skill_search_dirs(
    cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<(PathBuf, &'static str)> {
    let resolved_cwd = cwd.map(|c| c.canonicalize().unwrap_or_else(|_| c.to_path_buf()));
    skill_search_dirs_resolved(resolved_cwd.as_deref(), extra_dirs, env)
}

/// [`skill_search_dirs`] with an already-canonicalized cwd, so the
/// cached-catalog key path canonicalizes the cwd once, not twice.
fn skill_search_dirs_resolved(
    resolved_cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<(PathBuf, &'static str)> {
    let home = home_from_env(env);
    let config_dir = config_dir_from_env(env, &home);

    // `(dir, scope, already_canonical)`; extra/env dirs are resolved
    // for the scope check and must not be canonicalized a second time
    // by the dedupe pass below.
    let mut raw_dirs: Vec<(PathBuf, &'static str, bool)> = Vec::new();
    for extra in extra_dirs {
        let resolved = canonicalize_if_present(extra.clone());
        let scope = if resolved_cwd.is_some_and(|rc| resolved.starts_with(rc)) {
            "workspace"
        } else {
            "user"
        };
        raw_dirs.push((resolved, scope, true));
    }

    if let Some(resolved_cwd) = resolved_cwd {
        // Walk up from cwd to repository root (`.git`) so monorepo subdirectories
        // inherit repo-root `.agents/skills` (closest directory takes highest priority).
        let mut cursor = Some(resolved_cwd.to_path_buf());
        let mut depth = 0usize;
        while let Some(dir) = cursor {
            raw_dirs.push((dir.join(".agents").join("skills"), "workspace", false));
            if depth == 0 {
                raw_dirs.push((dir.join(".claude").join("skills"), "workspace", false));
                raw_dirs.push((dir.join(".codex").join("skills"), "workspace", false));
                raw_dirs.push((dir.join(".gemini").join("skills"), "workspace", false));
                raw_dirs.push((dir.join("skills"), "workspace", false));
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
                let resolved = canonicalize_if_present(p);
                let scope = if resolved_cwd.is_some_and(|rc| resolved.starts_with(rc)) {
                    "workspace"
                } else {
                    "user"
                };
                raw_dirs.push((resolved, scope, true));
            }
        }
    }

    raw_dirs.push((config_dir.join("skills"), "user", false));
    raw_dirs.push((home.join(".agents").join("skills"), "user", false));
    raw_dirs.push((home.join(".claude").join("skills"), "user", false));
    raw_dirs.push((home.join(".codex").join("skills"), "user", false));
    raw_dirs.push((
        home.join(".gemini").join("config").join("skills"),
        "user",
        false,
    ));
    raw_dirs.push((home.join(".gemini").join("skills"), "user", false));

    let mut deduped = Vec::new();
    let mut seen = HashSet::new();
    for (d, scope, canonical) in raw_dirs {
        let resolved = if canonical {
            d
        } else {
            canonicalize_if_present(d)
        };
        if seen.insert(resolved.clone()) {
            deduped.push((resolved, scope));
        }
    }
    deduped
}

/// Discover local `SKILL.md` files across project, configured, and standard user skill directories.
///
/// Uncached and fresh on every call, with a description read for every
/// skill. Hot attach/reload paths use the cached catalog below instead;
/// explicit listings that show every description keep this freshness.
pub fn discover_local_skills(cwd: Option<&Path>, env: Option<&EnvMap>) -> Vec<SkillInfo> {
    discover_local_skills_with_extras(cwd, &[], env)
}

/// Fresh discovery without reading any `SKILL.md` description
/// (`description` is always `None`), in name order. For callers that only
/// need name/path/scope, such as loading one skill by name.
pub fn discover_local_skills_metadata(cwd: Option<&Path>, env: Option<&EnvMap>) -> Vec<SkillInfo> {
    scan_skill_roots(&skill_search_dirs(cwd, &[], env), false)
}

/// Shared TTL for the slash-command skill cache and the preamble skills
/// catalog: both read the same cached catalog, so they can never disagree
/// about which skills exist within one attach.
const SKILLS_CACHE_TTL: Duration = Duration::from_secs(30);

/// One catalog entry. `info.description` stays `None`; the description is
/// read at most once, and only when a caller actually shows this skill
/// (catalog/command cap), never for skills beyond the cap.
struct CatalogSkill {
    info: SkillInfo,
    description: OnceLock<Option<String>>,
}

impl CatalogSkill {
    fn description(&self) -> Option<&str> {
        self.description
            .get_or_init(|| read_skill_description(&self.info.path))
            .as_deref()
    }

    fn with_description(&self) -> SkillInfo {
        let mut info = self.info.clone();
        info.description = self.description().map(str::to_string);
        info
    }
}

/// A scanned skill catalog in display order (workspace skills first, then
/// user skills, each sorted by lowercased name then name), shared by `Arc`
/// across attach, slash commands, `$skill` expansion, and `/reload`
/// counting. Rendered catalog strings are cached per (cap, read-skill
/// tool) variant, so a repeat attach clones an `Arc<str>` instead of
/// rescanning roots, re-reading descriptions, re-sorting, or re-rendering.
/// One rendered catalog variant, filled singleflight by its first caller.
type RenderedCatalogSlot = Arc<OnceLock<Arc<str>>>;

struct SkillsCatalog {
    created: Instant,
    skills: Vec<CatalogSkill>,
    metadata: OnceLock<Arc<[SkillInfo]>>,
    rendered: Mutex<HashMap<(usize, bool), RenderedCatalogSlot>>,
}

impl SkillsCatalog {
    fn new(scanned: Vec<SkillInfo>) -> Self {
        // Precompute each sort key (scope rank + lowercased name) once,
        // instead of allocating a lowercase name per sort comparison.
        let mut decorated: Vec<(u8, String, SkillInfo)> = scanned
            .into_iter()
            .map(|info| {
                let rank = if info.scope == "workspace" { 0u8 } else { 1u8 };
                let lower = info.name.to_ascii_lowercase();
                (rank, lower, info)
            })
            .collect();
        decorated.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.name.cmp(&b.2.name))
        });
        Self {
            created: Instant::now(),
            skills: decorated
                .into_iter()
                .map(|(_, _, info)| CatalogSkill {
                    info,
                    description: OnceLock::new(),
                })
                .collect(),
            metadata: OnceLock::new(),
            rendered: Mutex::new(HashMap::new()),
        }
    }

    fn is_fresh(&self) -> bool {
        self.created.elapsed() < SKILLS_CACHE_TTL
    }

    /// Display-order metadata (`description: None`), built once on demand.
    fn metadata(&self) -> Arc<[SkillInfo]> {
        self.metadata
            .get_or_init(|| {
                self.skills
                    .iter()
                    .map(|s| s.info.clone())
                    .collect::<Vec<_>>()
                    .into()
            })
            .clone()
    }

    fn render(&self, max_skills: usize, can_read_skill_tool: bool) -> Arc<str> {
        if self.skills.is_empty() || max_skills == 0 {
            return empty_catalog_arc();
        }
        // Singleflight per variant: concurrent renders of the same
        // (cap, tool) pair share one `OnceLock`; other variants render in
        // parallel instead of queueing behind this one.
        let slot = {
            let mut rendered = self
                .rendered
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            Arc::clone(
                rendered
                    .entry((max_skills, can_read_skill_tool))
                    .or_insert_with(|| Arc::new(OnceLock::new())),
            )
        };
        slot.get_or_init(|| Arc::from(render_skills_catalog(self, max_skills, can_read_skill_tool)))
            .clone()
    }
}

fn empty_catalog_arc() -> Arc<str> {
    static EMPTY: OnceLock<Arc<str>> = OnceLock::new();
    EMPTY.get_or_init(|| Arc::from("")).clone()
}

/// Render the `[Available Local Skills]` block for one catalog variant.
/// Byte-identical to the historical line-joined rendering; descriptions
/// are read only for the shown prefix.
fn render_skills_catalog(
    catalog: &SkillsCatalog,
    max_skills: usize,
    can_read_skill_tool: bool,
) -> String {
    let total = catalog.skills.len();
    let shown = &catalog.skills[..max_skills.min(total)];
    let omitted = total - shown.len();

    let mut capacity = 512usize;
    for skill in shown {
        capacity += skill.info.name.len() + skill.description().map_or(0, str::len) + 8;
    }
    let mut out = String::with_capacity(capacity);
    out.push_str("[Available Local Skills]");
    if can_read_skill_tool {
        out.push_str("\nLocal `SKILL.md` skills are available from this workspace and the user's environment.");
        out.push_str("\nWhen a listed skill matches the user's task, load its full instructions FIRST by calling `workspace.read_skill` with `{\"name\": \"<skill_name>\"}` inside a ```mused-tool-call``` block. Do NOT guess a skill's instructions without loading it first.");
    } else {
        out.push_str("\nLocal `SKILL.md` skills are available in this environment (the user can inject one with `/skill <name>`).");
    }
    // Display order is workspace-first, so one pass emits both sections in
    // the historical order.
    let mut section: Option<bool> = None;
    for skill in shown {
        let workspace = skill.info.scope == "workspace";
        if section != Some(workspace) {
            section = Some(workspace);
            out.push_str(if workspace {
                "\n\n### Workspace Skills"
            } else {
                "\n\n### User Skills"
            });
        }
        out.push_str("\n- `");
        out.push_str(&skill.info.name);
        out.push('`');
        if let Some(desc) = skill.description().filter(|d| !d.is_empty()) {
            out.push_str(": ");
            out.push_str(desc);
        }
    }
    if omitted > 0 {
        out.push_str(&format!(
            "\n\n... and {omitted} more skills (use `/skill` to list all or `workspace.read_skill` by name)."
        ));
    }
    out
}

/// Environment variables that determine the skill roots. Render-only
/// variables (`MUSED_AUTO_SKILLS_CATALOG`, `MUSED_AUTO_SKILLS_MAX`) are
/// deliberately excluded: they select a rendered variant of the same
/// catalog instead of forcing a rescan, so raising the cap later reads
/// only the newly shown descriptions.
const SKILLS_ENV_KEYS: &[&str] = &[
    "HOME",
    "USERPROFILE",
    "MUSED_CONFIG_DIR",
    "XDG_CONFIG_HOME",
    "MUSED_SKILLS_DIRS",
];

/// Exact fingerprint of the root-determining environment, normalized the
/// way path resolution reads it (trimmed, empty means unset), except
/// `MUSED_SKILLS_DIRS`, which is split raw. Unrelated variables cannot
/// change the catalog, so they cannot bust the cache either; the resolved
/// roots in the key additionally capture home-directory fallbacks.
fn skills_env_fingerprint(env: Option<&EnvMap>) -> Vec<Option<String>> {
    SKILLS_ENV_KEYS
        .iter()
        .map(|name| {
            let raw = match env {
                Some(map) => map.get(*name).cloned(),
                None => std::env::var(name).ok(),
            }?;
            if *name == "MUSED_SKILLS_DIRS" {
                Some(raw)
            } else {
                let trimmed = raw.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            }
        })
        .collect()
}

/// Cache identity: canonical cwd, the exact ordered search roots (with
/// scopes) that cwd/env resolve to, and the env fingerprint above. A
/// changed root set (new `.git` boundary, retargeted root symlink, env
/// change) is a different key and rescans immediately, TTL or not.
#[derive(Clone, PartialEq, Eq, Hash)]
struct SkillsCacheKey {
    cwd: Option<PathBuf>,
    roots: Vec<(PathBuf, &'static str)>,
    env_fingerprint: Vec<Option<String>>,
}

/// One in-flight or completed scan. Concurrent callers for one key share
/// the slot, so exactly one of them scans (`OnceLock` singleflight) and
/// the rest wait for the same `Arc` catalog.
type SkillsCacheSlot = Arc<OnceLock<Arc<SkillsCatalog>>>;

/// FxHash-style hasher for the catalog cache map: keys are long path
/// lists hashed on every hit, and SipHash is needlessly slow for a
/// process-local, non-adversarial map.
#[derive(Default)]
struct SkillsKeyHasher {
    hash: u64,
}

impl std::hash::Hasher for SkillsKeyHasher {
    fn finish(&self) -> u64 {
        self.hash
    }

    fn write(&mut self, bytes: &[u8]) {
        const SEED: u64 = 0x51_7c_c1_b7_27_22_0a_95;
        for &byte in bytes {
            self.hash = (self.hash.rotate_left(5) ^ u64::from(byte)).wrapping_mul(SEED);
        }
    }

    fn write_usize(&mut self, n: usize) {
        self.write(&n.to_le_bytes());
    }

    fn write_u8(&mut self, n: u8) {
        self.write(&[n]);
    }
}

type SkillsCacheMap =
    HashMap<SkillsCacheKey, SkillsCacheSlot, std::hash::BuildHasherDefault<SkillsKeyHasher>>;

fn skills_cache() -> &'static Mutex<SkillsCacheMap> {
    static CACHE: OnceLock<Mutex<SkillsCacheMap>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::default()))
}

fn lock_skills_cache() -> std::sync::MutexGuard<'static, SkillsCacheMap> {
    skills_cache()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Clear the short-lived local skill catalog cache (called on `/reload`
/// or skill changes). A scan already in flight fills only its orphaned
/// slot: its pre-clear waiters still get that catalog, but the next
/// caller after the clear rescans instead of inheriting stale results.
pub fn clear_local_skills_cache() {
    lock_skills_cache().clear();
}

fn skills_catalog_cached(cwd: Option<&Path>, env: Option<&EnvMap>) -> Arc<SkillsCatalog> {
    let resolved_cwd = cwd.map(|c| c.canonicalize().unwrap_or_else(|_| c.to_path_buf()));
    let key = SkillsCacheKey {
        roots: skill_search_dirs_resolved(resolved_cwd.as_deref(), &[], env),
        cwd: resolved_cwd,
        env_fingerprint: skills_env_fingerprint(env),
    };
    loop {
        let slot = {
            let mut map = lock_skills_cache();
            match map.get(&key) {
                Some(slot) if slot.get().is_none_or(|catalog| catalog.is_fresh()) => {
                    Arc::clone(slot)
                }
                _ => {
                    if map.len() > 32 {
                        map.retain(|_, slot| slot.get().is_none_or(|catalog| catalog.is_fresh()));
                    }
                    let slot: SkillsCacheSlot = Arc::new(OnceLock::new());
                    map.insert(key.clone(), Arc::clone(&slot));
                    slot
                }
            }
        };
        let catalog =
            slot.get_or_init(|| Arc::new(SkillsCatalog::new(scan_skill_roots(&key.roots, false))));
        if catalog.is_fresh() {
            return Arc::clone(catalog);
        }
        // Expired at the boundary while this caller waited: drop the slot
        // only if it is still ours, then retry against a fresh scan.
        let mut map = lock_skills_cache();
        if map
            .get(&key)
            .is_some_and(|current| Arc::ptr_eq(current, &slot))
        {
            map.remove(&key);
        }
    }
}

/// Cached variant of [`discover_local_skills`] (30 s TTL, singleflight,
/// keyed by cwd/roots/env fingerprint, including when custom `env`
/// overrides are supplied). Returns every skill with its description, in
/// the historical name order; prefer the limited/metadata variants on hot
/// paths so descriptions beyond the shown cap are never read.
pub fn discover_local_skills_cached(cwd: Option<&Path>, env: Option<&EnvMap>) -> Vec<SkillInfo> {
    let catalog = skills_catalog_cached(cwd, env);
    let mut skills: Vec<SkillInfo> = catalog
        .skills
        .iter()
        .map(CatalogSkill::with_description)
        .collect();
    skills.sort_by(|a, b| a.name.cmp(&b.name));
    skills
}

/// Cached catalog metadata in display order (`description: None`), shared
/// by `Arc` with no per-call cloning and no description reads. For
/// counting, name lookup, and `$skill` expansion.
pub fn discover_local_skills_cached_metadata_arc(
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
) -> Arc<[SkillInfo]> {
    skills_catalog_cached(cwd, env).metadata()
}

/// First `max_skills` cached skills in display order, with descriptions
/// read only for those shown. For the slash-command `$skill` picker,
/// which advertises at most its cap no matter how many skills exist.
pub fn discover_local_skills_cached_limited(
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
    max_skills: usize,
) -> Vec<SkillInfo> {
    skills_catalog_cached(cwd, env)
        .skills
        .iter()
        .take(max_skills)
        .map(CatalogSkill::with_description)
        .collect()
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

/// Scan ordered skill roots, first root winning per skill name, returning
/// name order. Descriptions are read only when `with_descriptions` is set;
/// the cached catalog scans metadata-only and reads descriptions lazily
/// for shown skills.
///
/// Candidates are collected in root order and probed in parallel; the
/// merge replays candidate order, so shadowing and ordering match the
/// historical sequential scan exactly. Canonicalization and description
/// reads happen only for merge winners, also in parallel.
const SKILL_SCAN_PARALLEL_MIN: usize = 32;

/// Map `f` over `0..len`, in parallel when `len` is large enough.
/// Results come back in index order, so callers merge deterministically
/// regardless of completion order.
fn parallel_index_map<R: Send>(len: usize, f: impl Fn(usize) -> R + Sync) -> Vec<R> {
    parallel_index_map_min(len, SKILL_SCAN_PARALLEL_MIN, f)
}

/// [`parallel_index_map`] with a caller-chosen serial threshold.
/// Workers are always bounded by CPU count and 8; results stay in
/// index order.
fn parallel_index_map_min<R: Send>(
    len: usize,
    min_parallel: usize,
    f: impl Fn(usize) -> R + Sync,
) -> Vec<R> {
    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(8)
        .min(len);
    if len < min_parallel || workers <= 1 {
        return (0..len).map(f).collect();
    }
    let slots: Vec<Mutex<Option<R>>> = (0..len).map(|_| Mutex::new(None)).collect();
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| loop {
                let idx = next.fetch_add(1, Ordering::Relaxed);
                if idx >= len {
                    break;
                }
                *slots[idx].lock().expect("skill scan slot poisoned") = Some(f(idx));
            });
        }
    });
    slots
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .expect("skill scan slot poisoned")
                .expect("every index mapped")
        })
        .collect()
}

struct SkillCandidate {
    scope: &'static str,
    root: PathBuf,
    /// Child directory to probe, or `None` when the root itself is the
    /// skill directory (it directly contains `SKILL.md`).
    child: Option<PathBuf>,
}

/// Probe one candidate with the historical checks. The returned `path`
/// is not yet canonicalized; that (and the description read) happens
/// only for merge winners, as in the sequential scan.
fn probe_skill_candidate(candidate: &SkillCandidate) -> Option<SkillInfo> {
    match &candidate.child {
        None => {
            let name = candidate.root.file_name()?.to_str()?.to_string();
            Some(SkillInfo {
                name,
                path: candidate.root.join("SKILL.md"),
                dir: candidate.root.clone(),
                scope: candidate.scope.to_string(),
                description: None,
            })
        }
        Some(child) => {
            if !child.is_dir() {
                return None;
            }
            let name = child.file_name()?.to_str()?.to_string();
            if name.starts_with('.') || should_skip_dir(&name) {
                return None;
            }
            let skill_md = child.join("SKILL.md");
            if !skill_md.is_file() {
                return None;
            }
            Some(SkillInfo {
                name,
                path: skill_md,
                dir: child.clone(),
                scope: candidate.scope.to_string(),
                description: None,
            })
        }
    }
}

fn scan_skill_roots(roots: &[(PathBuf, &'static str)], with_descriptions: bool) -> Vec<SkillInfo> {
    let mut candidates: Vec<SkillCandidate> = Vec::new();
    for (root, scope) in roots {
        if !root.is_dir() {
            continue;
        }
        if root.join("SKILL.md").is_file() {
            candidates.push(SkillCandidate {
                scope,
                root: root.clone(),
                child: None,
            });
            continue;
        }
        let Ok(entries) = fs::read_dir(root) else {
            continue;
        };
        // No child sort: names are unique within a root and precedence is
        // first-root-wins, so child order is unobservable in the BTreeMap
        // result; display order is applied once by the catalog.
        for entry in entries.flatten() {
            candidates.push(SkillCandidate {
                scope,
                root: root.clone(),
                child: Some(entry.path()),
            });
        }
    }
    let probed = parallel_index_map(candidates.len(), |idx| {
        probe_skill_candidate(&candidates[idx])
    });
    let mut by_name: BTreeMap<String, SkillInfo> = BTreeMap::new();
    for skill in probed.into_iter().flatten() {
        by_name.entry(skill.name.clone()).or_insert(skill);
    }
    let mut winners: Vec<SkillInfo> = by_name.into_values().collect();
    let resolved = parallel_index_map(winners.len(), |idx| {
        let skill_md = &winners[idx].path;
        let canonical = skill_md.canonicalize().unwrap_or_else(|_| skill_md.clone());
        let description = if with_descriptions {
            read_skill_description(&canonical)
        } else {
            None
        };
        (canonical, description)
    });
    for (skill, (canonical, description)) in winners.iter_mut().zip(resolved) {
        skill.path = canonical;
        skill.description = description;
    }
    winners
}

pub fn discover_local_skills_with_extras(
    cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<SkillInfo> {
    scan_skill_roots(&skill_search_dirs(cwd, extra_dirs, env), true)
}

/// Like [`discover_local_skills_with_extras`] but without reading any
/// `SKILL.md` description (`description` is always `None`), in name
/// order. For listings that only show name/path, so the per-skill
/// description read+parse is never paid for output that discards it.
pub fn discover_local_skills_metadata_with_extras(
    cwd: Option<&Path>,
    extra_dirs: &[PathBuf],
    env: Option<&EnvMap>,
) -> Vec<SkillInfo> {
    scan_skill_roots(&skill_search_dirs(cwd, extra_dirs, env), false)
}

/// Build a compact `[Available Local Skills]` catalog block for the Turn 1 ACP preamble.
///
/// Discovers both workspace-scoped and user-scoped `SKILL.md` files (workspace skills listed
/// first so project conventions take priority). Controlled by `MUSED_AUTO_SKILLS_CATALOG`
/// (default `true`) and `MUSED_AUTO_SKILLS_MAX` (default `60`).
///
/// Served from the shared 30 s singleflight catalog cache (same entry as
/// the slash-command picker): a repeat attach within the TTL, with the
/// same cwd/roots/env fingerprint, clones the cached rendered `Arc<str>`
/// instead of rescanning roots and re-reading every description.
/// `/reload` clears the cache, so the next attach rescans exactly once.
pub fn build_skills_catalog_prompt_arc(
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
    can_read_skill_tool: bool,
) -> Arc<str> {
    if !env_bool("MUSED_AUTO_SKILLS_CATALOG", true, env) {
        return empty_catalog_arc();
    }
    let max_skills =
        env_int("MUSED_AUTO_SKILLS_MAX", DEFAULT_AUTO_SKILLS_MAX as i64, env).max(0) as usize;
    if max_skills == 0 {
        return empty_catalog_arc();
    }
    skills_catalog_cached(cwd, env).render(max_skills, can_read_skill_tool)
}

/// String form of [`build_skills_catalog_prompt_arc`].
pub fn build_skills_catalog_prompt(
    cwd: Option<&Path>,
    env: Option<&EnvMap>,
    can_read_skill_tool: bool,
) -> String {
    build_skills_catalog_prompt_arc(cwd, env, can_read_skill_tool).to_string()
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
    let skills = discover_local_skills_metadata(cwd, env);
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

type SkillFileEntry = (String, PathBuf, u64, Option<FileIdentity>);

enum SkillWalkEntry {
    Dir(PathBuf),
    File(SkillFileEntry),
}

/// Classify one walk entry with the historical checks, in the
/// historical order: UTF-8 name, `.DS_Store`, symlink containment
/// inside the canonical skill root, skipped/hidden directories,
/// then regular-file size cap. `None` skips the entry silently,
/// exactly as the sequential walk did; collect never errors, so
/// unreadable files surface later at hash time in pending order.
fn classify_skill_entry(root: &Path, p: PathBuf) -> Option<SkillWalkEntry> {
    let name = p.file_name().and_then(|n| n.to_str())?;
    if name == ".DS_Store" {
        return None;
    }
    if p.is_symlink() {
        let resolved = p.canonicalize().ok()?;
        if !resolved.starts_with(root) {
            return None;
        }
    }
    if p.is_dir() {
        if name.starts_with('.') || should_skip_dir(name) {
            return None;
        }
        Some(SkillWalkEntry::Dir(p))
    } else if p.is_file() {
        let meta = fs::metadata(&p).ok()?;
        if meta.len() > MAX_SKILL_FILE_BYTES {
            return None;
        }
        let rel = p.strip_prefix(root).ok()?;
        let rel_posix = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        Some(SkillWalkEntry::File((
            rel_posix,
            p,
            meta.len(),
            FileIdentity::from_metadata(&meta, 0),
        )))
    } else {
        None
    }
}

fn read_sorted_skill_dir(dir: &Path) -> Vec<PathBuf> {
    let Ok(rd) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut entries: Vec<PathBuf> = rd.flatten().map(|e| e.path()).collect();
    entries.sort();
    entries
}

/// Sequential collect walk: sorted depth-first order. This is the
/// reference order every parallel path must reproduce exactly.
fn collect_skill_files_serial(skill_dir: &Path) -> Vec<SkillFileEntry> {
    let Ok(root) = skill_dir.canonicalize() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    fn walk(root: &Path, dir: &Path, out: &mut Vec<SkillFileEntry>) {
        for p in read_sorted_skill_dir(dir) {
            match classify_skill_entry(root, p) {
                Some(SkillWalkEntry::Dir(sub)) => walk(root, &sub, out),
                Some(SkillWalkEntry::File(entry)) => out.push(entry),
                None => {}
            }
        }
    }
    walk(&root, &root, &mut out);
    out
}

/// Parallel collect walk for one skill: directory frontiers are
/// read and their entries classified (read_dir + symlink/dir/file
/// stats + metadata) with bounded parallelism (<= 8 workers via
/// [`parallel_index_map_min`]). The merge sorts by relative-path
/// components, which is exactly the sequential sorted depth-first
/// order: two files first differ at sibling entries under their
/// common ancestor, and the serial walk visits those siblings in
/// sorted order (no file is an ancestor of another). Skip/error
/// semantics are per-entry identical to the serial walk.
fn collect_skill_files_parallel(skill_dir: &Path) -> Vec<SkillFileEntry> {
    let Ok(root) = skill_dir.canonicalize() else {
        return Vec::new();
    };
    let mut out: Vec<SkillFileEntry> = Vec::new();
    let mut frontier: Vec<PathBuf> = vec![root.clone()];
    while !frontier.is_empty() {
        let per_dir = parallel_index_map_min(frontier.len(), 4, |idx| {
            read_sorted_skill_dir(&frontier[idx])
        });
        let entries: Vec<PathBuf> = per_dir.into_iter().flatten().collect();
        let classified = parallel_index_map_min(entries.len(), SKILL_SCAN_PARALLEL_MIN, |idx| {
            classify_skill_entry(&root, entries[idx].clone())
        });
        frontier = Vec::new();
        for entry in classified.into_iter().flatten() {
            match entry {
                SkillWalkEntry::Dir(sub) => frontier.push(sub),
                SkillWalkEntry::File(file) => out.push(file),
            }
        }
    }
    out.sort_by(|a, b| {
        let rel_a = a.1.strip_prefix(&root).unwrap_or(&a.1);
        let rel_b = b.1.strip_prefix(&root).unwrap_or(&b.1);
        rel_a.cmp(rel_b)
    });
    out
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ManifestFile {
    sha256: String,
    size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct SkillsManifest {
    version: u32,
    #[serde(default)]
    files: BTreeMap<String, ManifestFile>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
struct SkillsStateEntry {
    sha256: String,
    size: u64,
    #[serde(default)]
    skill: String,
    #[serde(default)]
    slug: String,
    #[serde(default)]
    scope: String,
    #[serde(default)]
    rel: String,
    /// Local file identity beside the hash, for stat-only reuse on
    /// repeat syncs (see `FileIdentity`). Absent in older state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    identity: Option<FileIdentity>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct SkillsState {
    version: u32,
    #[serde(default)]
    files: BTreeMap<String, SkillsStateEntry>,
}

#[derive(Debug, Clone)]
struct CurrentSkillFile {
    skill: String,
    slug: String,
    scope: String,
    rel: String,
    local: PathBuf,
    remote: String,
    sha256: String,
    size: u64,
    identity: Option<FileIdentity>,
}

fn skills_state_path(env: Option<&EnvMap>) -> PathBuf {
    resolve_paths(env).account_dir.join(SKILLS_STATE_FILE)
}

fn load_skills_state(path: &Path) -> SkillsState {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str::<SkillsState>(&text).ok())
        .filter(|state| state.version == 1)
        .unwrap_or(SkillsState {
            version: 1,
            files: BTreeMap::new(),
        })
}

fn save_skills_state(path: &Path, state: &SkillsState) -> Result<(), MusedError> {
    let mut content = serde_json::to_string(state)
        .map_err(|e| MusedError::Config(format!("failed to serialize skills state: {e}")))?;
    content.push('\n');
    file_lock(path, || atomic_write_text(path, &content, true))
}

fn manifest_matches_state(manifest: &SkillsManifest, state: &SkillsState) -> bool {
    manifest.files.len() == state.files.len()
        && manifest.files.iter().all(|(path, mf)| {
            state
                .files
                .get(path)
                .is_some_and(|entry| entry.sha256 == mf.sha256 && entry.size == mf.size)
        })
}

/// Split a remote skill path into `(slug, rel)`, rejecting anything that is
/// not a plain file under a skill directory (manifest entries are remote
/// input, so deletes must never be aimed outside the skills root).
fn split_remote_skill_path(remote: &str) -> Option<(&str, &str)> {
    if remote == REMOTE_SKILLS_MANIFEST {
        return None;
    }
    let rest = remote.strip_prefix(REMOTE_SKILLS_ROOT)?.strip_prefix('/')?;
    let (slug, rel) = rest.split_once('/')?;
    if slug.is_empty()
        || slug.starts_with('.')
        || rel.is_empty()
        || rest
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return None;
    }
    Some((slug, rel))
}

struct LocalSkillScan {
    state: SkillsState,
    current: BTreeMap<String, CurrentSkillFile>,
    errors: Vec<Value>,
    failed_skills: HashSet<String>,
    unreadable_remotes: HashSet<String>,
}

/// Collect, dedupe by remote path (slug collisions keep the last
/// file, matching sequential overwrite order), then hash the
/// survivors with bounded parallelism. A file whose snapshot identity
/// exactly matches a recorded non-racily-clean identity (see
/// `FileIdentity`) reuses the recorded hash without being read;
/// racily-clean or identity-less entries hash and carry a fresh
/// identity to persist. Results stay in deterministic collection
/// order regardless of hash completion order.
fn scan_current_skill_files(selected: &[SkillInfo], state_path: &Path) -> LocalSkillScan {
    let state = load_skills_state(state_path);
    struct PendingSkillFile {
        skill: String,
        slug: String,
        scope: String,
        rel: String,
        local: PathBuf,
        remote: String,
        size: u64,
        snapshot: Option<FileIdentity>,
    }
    // Collect walk, bounded-parallel (<= 8 workers) but never
    // nested: with many selected skills the walk parallelizes
    // across skills (each walk serial); with few, each skill's
    // walk parallelizes internally and skills run sequentially.
    // Either way `collected` is in selected order and each skill's
    // files in exact serial walk order, so the dedupe below
    // (slug collisions, last wins) and later error order match
    // the historical sequential scan exactly.
    let collected: Vec<Vec<SkillFileEntry>> = if selected.len() >= SKILL_SCAN_PARALLEL_MIN {
        parallel_index_map(selected.len(), |idx| {
            collect_skill_files_serial(&selected[idx].dir)
        })
    } else {
        selected
            .iter()
            .map(|skill| collect_skill_files_parallel(&skill.dir))
            .collect()
    };
    let mut pending: Vec<PendingSkillFile> = Vec::new();
    let mut pending_slot: HashMap<String, usize> = HashMap::new();
    for (skill, files) in selected.iter().zip(collected) {
        let slug = safe_skill_slug(&skill.name);
        for (rel_posix, local_file, size, snapshot) in files {
            let remote_path = format!("{REMOTE_SKILLS_ROOT}/{slug}/{rel_posix}");
            let entry = PendingSkillFile {
                skill: skill.name.clone(),
                slug: slug.clone(),
                scope: skill.scope.clone(),
                rel: rel_posix,
                local: local_file,
                remote: remote_path.clone(),
                size,
                snapshot,
            };
            match pending_slot.get(&remote_path) {
                Some(&slot) => pending[slot] = entry,
                None => {
                    pending_slot.insert(remote_path, pending.len());
                    pending.push(entry);
                }
            }
        }
    }
    // Partition: identity-reused slots fill now, the rest hash.
    type HashSlot = Option<Result<(String, u64, Option<FileIdentity>), String>>;
    let mut slots: Vec<HashSlot> = Vec::with_capacity(pending.len());
    let mut hash_idx: Vec<usize> = Vec::new();
    for (i, file) in pending.iter().enumerate() {
        let reused = state.files.get(&file.remote).filter(|entry| {
            entry.size == file.size
                && entry.identity.is_some_and(|id| {
                    id.size == entry.size && id.reusable_against(file.snapshot.as_ref())
                })
        });
        match reused {
            Some(entry) => slots.push(Some(Ok((entry.sha256.clone(), entry.size, entry.identity)))),
            None => {
                slots.push(None);
                hash_idx.push(i);
            }
        }
    }
    let paths: Vec<PathBuf> = hash_idx.iter().map(|&i| pending[i].local.clone()).collect();
    let sizes: Vec<u64> = hash_idx.iter().map(|&i| pending[i].size).collect();
    let hashes = sha256_files_parallel_with_identity(&paths, &sizes);
    for (&i, hashed) in hash_idx.iter().zip(hashes) {
        slots[i] = Some(
            hashed
                .map(|h| (h.sha256, h.size, h.identity))
                .map_err(|e| e.to_string()),
        );
    }
    let mut current: BTreeMap<String, CurrentSkillFile> = BTreeMap::new();
    let mut errors: Vec<Value> = Vec::new();
    let mut failed_skills: HashSet<String> = HashSet::new();
    let mut unreadable_remotes: HashSet<String> = HashSet::new();
    for (file, slot) in pending.into_iter().zip(slots) {
        match slot.expect("every pending file resolved") {
            Ok((sha256, size, identity)) => {
                current.insert(
                    file.remote.clone(),
                    CurrentSkillFile {
                        skill: file.skill,
                        slug: file.slug,
                        scope: file.scope,
                        rel: file.rel,
                        local: file.local,
                        remote: file.remote,
                        sha256,
                        size,
                        identity,
                    },
                );
            }
            Err(error) => {
                failed_skills.insert(file.skill.clone());
                unreadable_remotes.insert(file.remote.clone());
                errors.push(json!({
                    "op": "read",
                    "skill": file.skill,
                    "file": file.rel,
                    "error": error,
                }));
            }
        }
    }
    LocalSkillScan {
        state,
        current,
        errors,
        failed_skills,
        unreadable_remotes,
    }
}

/// Upload local skill folders (`SKILL.md` and companion files) to `workspace/custom-skills/`.
///
/// Delta sync: local files are collected and hashed (unchanged files
/// reuse their recorded hash on a racily-clean-checked identity match,
/// see `crate::hash::FileIdentity`) while the remote manifest
/// ([`REMOTE_SKILLS_MANIFEST`]) is fetched concurrently (1 RPC,
/// overlapped with the local scan) and validated against the local
/// hash state. When the manifest matches local state, only changed
/// files upload and removed files delete; an unchanged repeat sync costs
/// that single manifest fetch and no file reads. Identity upgrades are
/// persisted even on an otherwise unchanged sync. A missing/corrupt/mismatched manifest (remote
/// wiped, synced from another machine, tampered) distrusts the delta
/// baseline and re-uploads every selected file in full. Changed files and
/// deletes run bounded-parallel over distinct remote paths
/// ([`SKILLS_SYNC_CONCURRENCY`]); errors are collected in deterministic
/// (remote-path) order, and the manifest/local state are rewritten only to
/// reflect operations that actually succeeded, so a retry redoes exactly
/// the failed files.
///
/// Deletes are scoped: files removed from a selected skill are deleted
/// remotely, and on a full sync a removed *user* skill is deleted too.
/// A workspace skill absent from this cwd (it may belong to another
/// project) is preserved, as are skills outside a named subset.
pub async fn sync_skills_to_vm(
    gw: &Gateway,
    cwd: Option<&Path>,
    names: Option<&[String]>,
    env: Option<&EnvMap>,
) -> Result<Value, MusedError> {
    let discovered = discover_local_skills_metadata(cwd, env);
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
        selected = discovered.clone();
    }

    // A named subset that matched nothing can neither upload nor delete;
    // preserve the old zero-RPC behaviour and never touch state/manifest.
    if names.is_some() && selected.is_empty() {
        return Ok(json!({
            "ok": true,
            "synced": [],
            "missing": missing,
            "files_uploaded": 0,
            "files_unchanged": 0,
            "files_deleted": 0,
            "deleted": [],
            "bytes_uploaded": 0,
            "errors": [],
            "manifest_status": "skipped",
            "manifest_validated": false,
            "remote_root": REMOTE_SKILLS_ROOT,
        }));
    }

    let discovered_slugs: HashSet<String> = discovered
        .iter()
        .map(|s| safe_skill_slug(&s.name))
        .collect();
    let selected_slugs: HashSet<String> =
        selected.iter().map(|s| safe_skill_slug(&s.name)).collect();

    let state_path = skills_state_path(env);
    let selected_for_scan = selected.clone();
    let state_path_for_scan = state_path.clone();
    // Manifest overlap: the remote manifest fetch (1 RPC) runs
    // concurrently with the local collect/stat/hash scan on a
    // blocking thread, instead of serially after it. Neither side
    // depends on the other; validation joins them below.
    let (local, manifest_result) = tokio::join!(
        tokio::task::spawn_blocking(move || {
            scan_current_skill_files(&selected_for_scan, &state_path_for_scan)
        }),
        gw.download_raw_bytes(
            REMOTE_SKILLS_MANIFEST,
            Some(MAX_MANIFEST_BYTES),
            Duration::from_secs(30),
        )
    );
    let local = local.map_err(|e| MusedError::Config(format!("skills scan task failed: {e}")))?;
    let LocalSkillScan {
        state,
        current,
        mut errors,
        mut failed_skills,
        unreadable_remotes,
    } = local;

    let (manifest, mut manifest_status) = match manifest_result {
        Ok(bytes) => match serde_json::from_slice::<SkillsManifest>(&bytes) {
            Ok(manifest) if manifest.version == 1 => (Some(manifest), "mismatch"),
            _ => (None, "mismatch"),
        },
        Err(MusedError::Gateway { status: 404, .. }) => (None, "missing"),
        Err(_) => (None, "unavailable"),
    };
    let validated = manifest
        .as_ref()
        .is_some_and(|m| manifest_matches_state(m, &state));
    if validated {
        manifest_status = "validated";
    }

    // Next manifest/state starts from the remote manifest (preserving
    // skills outside this sync's scope), with local metadata overlaid.
    // Operations then apply only their own success to it.
    let mut next_files: BTreeMap<String, SkillsStateEntry> = BTreeMap::new();
    if let Some(manifest) = &manifest {
        for (remote, mf) in &manifest.files {
            let Some((slug, rel)) = split_remote_skill_path(remote) else {
                continue;
            };
            let prior = state.files.get(remote);
            next_files.insert(
                remote.clone(),
                SkillsStateEntry {
                    sha256: mf.sha256.clone(),
                    size: mf.size,
                    skill: prior.map(|p| p.skill.clone()).unwrap_or_default(),
                    slug: prior
                        .map(|p| p.slug.clone())
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| slug.to_string()),
                    scope: prior.map(|p| p.scope.clone()).unwrap_or_default(),
                    rel: prior
                        .map(|p| p.rel.clone())
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| rel.to_string()),
                    // Identity only carries when it was recorded
                    // beside exactly this manifest hash/size.
                    identity: prior
                        .filter(|p| p.sha256 == mf.sha256 && p.size == mf.size)
                        .and_then(|p| p.identity),
                },
            );
        }
    }

    // Deletes: baseline files in scope that no longer exist locally.
    // Unreadable local files are never treated as deleted.
    let mut delete_candidates: Vec<(String, SkillsStateEntry)> = Vec::new();
    for (remote, entry) in &next_files {
        if current.contains_key(remote) || unreadable_remotes.contains(remote) {
            continue;
        }
        let slug = if entry.slug.is_empty() {
            split_remote_skill_path(remote).map(|(slug, _)| slug.to_string())
        } else {
            Some(entry.slug.clone())
        };
        let Some(slug) = slug else { continue };
        let in_selected = selected_slugs.contains(&slug);
        let removed_user_skill =
            names.is_none() && entry.scope == "user" && !discovered_slugs.contains(&slug);
        if in_selected || removed_user_skill {
            delete_candidates.push((remote.clone(), entry.clone()));
        }
    }

    let uploads: Vec<CurrentSkillFile> = current
        .values()
        .filter(|file| {
            !validated
                || state
                    .files
                    .get(&file.remote)
                    .is_none_or(|entry| entry.sha256 != file.sha256 || entry.size != file.size)
        })
        .cloned()
        .collect();
    let files_unchanged = current.len() - uploads.len();
    // Identity upgrades for unchanged files: persist the fresh
    // identity (first capture from older state, or refreshed
    // `hashed_at` after racily-clean revalidation) even though
    // nothing uploads and the manifest does not change. The state
    // save below fires on the entry diff; a failed manifest write
    // still leaves the old state in place.
    {
        let upload_remotes: HashSet<&str> = uploads.iter().map(|f| f.remote.as_str()).collect();
        for file in current.values() {
            if upload_remotes.contains(file.remote.as_str()) {
                continue;
            }
            if let Some(entry) = next_files.get_mut(&file.remote) {
                if entry.sha256 == file.sha256 && entry.size == file.size {
                    entry.identity = file.identity;
                    entry.skill = file.skill.clone();
                    entry.slug = file.slug.clone();
                    entry.scope = file.scope.clone();
                    entry.rel = file.rel.clone();
                }
            }
        }
    }

    enum SkillOp {
        Upload(CurrentSkillFile),
        Delete {
            remote: String,
            skill: String,
            rel: String,
        },
    }
    let mut ops: Vec<SkillOp> = uploads.into_iter().map(SkillOp::Upload).collect();
    for (remote, entry) in delete_candidates {
        ops.push(SkillOp::Delete {
            rel: if entry.rel.is_empty() {
                split_remote_skill_path(&remote)
                    .map(|(_, rel)| rel.to_string())
                    .unwrap_or_default()
            } else {
                entry.rel.clone()
            },
            skill: if entry.skill.is_empty() {
                entry.slug.clone()
            } else {
                entry.skill.clone()
            },
            remote,
        });
    }

    let mut results: Vec<(usize, SkillOp, Result<usize, String>)> =
        stream::iter(ops.into_iter().enumerate().map(|(idx, op)| async move {
            let result = match &op {
                SkillOp::Upload(file) => match fs::read(&file.local) {
                    Ok(raw) if raw.len() as u64 == file.size && sha256_hex(&raw) == file.sha256 => {
                        let fname = file
                            .local
                            .file_name()
                            .and_then(|n| n.to_str())
                            .unwrap_or("file");
                        upload_bytes_chunked(
                            gw,
                            &raw,
                            fname,
                            Some(&file.remote),
                            true,
                            DEFAULT_UPLOAD_CHUNK_BYTES,
                        )
                        .await
                        .map(|_| raw.len())
                        .map_err(|e| e.to_string())
                    }
                    Ok(_) => Err(format!("file changed during sync: {}", file.rel)),
                    Err(e) => Err(e.to_string()),
                },
                SkillOp::Delete { remote, .. } => match gw
                    .request(
                        "fs.delete",
                        None,
                        Some(&json!({ "path": remote })),
                        None,
                        Duration::from_secs(30),
                    )
                    .await
                {
                    Ok(_) => Ok(0),
                    Err(MusedError::Gateway { status: 404, .. }) => Ok(0),
                    Err(e) => Err(e.to_string()),
                },
            };
            (idx, op, result)
        }))
        .buffer_unordered(SKILLS_SYNC_CONCURRENCY)
        .collect()
        .await;
    results.sort_by_key(|(idx, _, _)| *idx);

    let mut files_uploaded = 0usize;
    let mut bytes_uploaded = 0usize;
    let mut deleted: Vec<String> = Vec::new();
    for (_, op, result) in results {
        match (op, result) {
            (SkillOp::Upload(file), Ok(bytes)) => {
                files_uploaded += 1;
                bytes_uploaded += bytes;
                next_files.insert(
                    file.remote.clone(),
                    SkillsStateEntry {
                        sha256: file.sha256.clone(),
                        size: file.size,
                        skill: file.skill.clone(),
                        slug: file.slug.clone(),
                        scope: file.scope.clone(),
                        rel: file.rel.clone(),
                        identity: file.identity,
                    },
                );
            }
            (SkillOp::Upload(file), Err(error)) => {
                failed_skills.insert(file.skill.clone());
                if !validated {
                    // The baseline was distrusted; do not let a failed
                    // full re-upload keep claiming the manifest hash.
                    next_files.remove(&file.remote);
                }
                errors.push(json!({
                    "op": "upload",
                    "skill": file.skill,
                    "file": file.rel,
                    "error": error,
                }));
            }
            (SkillOp::Delete { remote, .. }, Ok(_)) => {
                next_files.remove(&remote);
                deleted.push(remote);
            }
            (SkillOp::Delete { remote, skill, rel }, Err(error)) => {
                if !skill.is_empty() {
                    failed_skills.insert(skill.clone());
                }
                errors.push(json!({
                    "op": "delete",
                    "skill": skill,
                    "file": rel,
                    "path": remote,
                    "error": error,
                }));
            }
        }
    }
    if !validated {
        for remote in &unreadable_remotes {
            if !current.contains_key(remote) {
                next_files.remove(remote);
            }
        }
    }

    // Rewrite the manifest only when it would change, and local state only
    // after the manifest is established: a failed manifest write leaves
    // the old state in place, so the next sync revalidates or redoes the
    // delta instead of believing hashes the remote never recorded.
    let next_manifest = SkillsManifest {
        version: 1,
        files: next_files
            .iter()
            .map(|(remote, entry)| {
                (
                    remote.clone(),
                    ManifestFile {
                        sha256: entry.sha256.clone(),
                        size: entry.size,
                    },
                )
            })
            .collect(),
    };
    let manifest_needs_write = manifest
        .as_ref()
        .is_none_or(|m| m.files != next_manifest.files);
    let mut manifest_written = !manifest_needs_write;
    if manifest_needs_write {
        match serde_json::to_vec(&next_manifest) {
            Ok(bytes) => {
                match upload_bytes_chunked(
                    gw,
                    &bytes,
                    ".mused-manifest.json",
                    Some(REMOTE_SKILLS_MANIFEST),
                    true,
                    DEFAULT_UPLOAD_CHUNK_BYTES,
                )
                .await
                {
                    Ok(_) => manifest_written = true,
                    Err(e) => errors.push(json!({
                        "op": "manifest",
                        "skill": "",
                        "file": ".mused-manifest.json",
                        "error": e.to_string(),
                    })),
                }
            }
            Err(e) => errors.push(json!({
                "op": "manifest",
                "skill": "",
                "file": ".mused-manifest.json",
                "error": e.to_string(),
            })),
        }
    }
    if manifest_written && (next_files != state.files || !state_path.exists()) {
        let next_state = SkillsState {
            version: 1,
            files: next_files,
        };
        if let Err(e) = save_skills_state(&state_path, &next_state) {
            errors.push(json!({
                "op": "state",
                "skill": "",
                "file": SKILLS_STATE_FILE,
                "error": e.to_string(),
            }));
        }
    }

    let synced: Vec<String> = selected
        .iter()
        .filter(|skill| !failed_skills.contains(&skill.name))
        .map(|skill| skill.name.clone())
        .collect();

    Ok(json!({
        "ok": errors.is_empty(),
        "synced": synced,
        "missing": missing,
        "files_uploaded": files_uploaded,
        "files_unchanged": files_unchanged,
        "files_deleted": deleted.len(),
        "deleted": deleted,
        "bytes_uploaded": bytes_uploaded,
        "errors": errors,
        "manifest_status": manifest_status,
        "manifest_validated": validated,
        "remote_root": REMOTE_SKILLS_ROOT,
    }))
}

#[cfg(test)]
mod collect_walk_tests {
    use super::*;

    fn write(path: &Path, text: &str) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn rels(entries: &[SkillFileEntry]) -> Vec<(&str, u64)> {
        entries.iter().map(|e| (e.0.as_str(), e.2)).collect()
    }

    #[test]
    fn parallel_collect_matches_serial_order_and_skips() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("skill");
        // Interleaved dir/file names where string sort of the posix
        // rel path would differ from component/depth-first order.
        for rel in [
            "SKILL.md",
            "a/z.md",
            "a.txt",
            "a-b/c.md",
            "a-b.md",
            "b/deep/deeper/x.md",
            "b.md",
            ".hidden/secret.md",
            "node_modules/pkg/index.js",
            ".DS_Store",
        ] {
            write(&root.join(rel), rel);
        }
        #[cfg(unix)]
        {
            let outside = tmp.path().join("outside.md");
            fs::write(&outside, "outside").unwrap();
            std::os::unix::fs::symlink(&outside, root.join("escape.md")).unwrap();
            std::os::unix::fs::symlink(root.join("a"), root.join("alias")).unwrap();
            std::os::unix::fs::symlink(root.join("b.md"), root.join("link.md")).unwrap();
        }
        // Enough entries in one frontier to cross the parallel gate.
        for i in 0..40 {
            write(&root.join(format!("many/f{i:02}.md")), "x");
        }
        let serial = collect_skill_files_serial(&root);
        let parallel = collect_skill_files_parallel(&root);
        assert_eq!(rels(&serial), rels(&parallel));
        let names: Vec<&str> = serial.iter().map(|e| e.0.as_str()).collect();
        assert!(!names.iter().any(|n| n.contains("hidden")
            || n.contains("node_modules")
            || n.contains("escape")
            || n.contains("DS_Store")));
        // Depth-first component order, not posix-string order
        // (string sort would put a.txt before a/z.md and a-b.md
        // before a-b/c.md).
        let pos = |n: &str| names.iter().position(|x| *x == n).unwrap();
        assert!(pos("a/z.md") < pos("a-b/c.md"));
        assert!(pos("a-b/c.md") < pos("a-b.md"));
        assert!(pos("a-b.md") < pos("a.txt"));
    }

    fn skill_info(name: &str, dir: PathBuf) -> SkillInfo {
        SkillInfo {
            name: name.to_string(),
            path: dir.join("SKILL.md"),
            dir,
            scope: "workspace".to_string(),
            description: None,
        }
    }

    #[test]
    fn scan_dedupe_last_wins_and_unreadable_error_order() {
        let tmp = tempfile::tempdir().unwrap();
        let first = tmp.path().join("first");
        let second = tmp.path().join("second");
        write(&first.join("SKILL.md"), "first");
        write(&second.join("SKILL.md"), "second-longer");
        // Both names slugify to `dup-skill`; the later selected
        // skill must win the shared remote path in both branches.
        let dup_a = skill_info("Dup Skill", first);
        let dup_b = skill_info("dup-skill", second);
        let state_path = tmp.path().join("state.json");

        // Few-skills branch (parallel walk inside each skill).
        let scan = scan_current_skill_files(&[dup_a.clone(), dup_b.clone()], &state_path);
        let winner = &scan.current["workspace/custom-skills/dup-skill/SKILL.md"];
        assert_eq!(winner.skill, "dup-skill");
        assert_eq!(winner.size, "second-longer".len() as u64);
        assert!(scan.errors.is_empty());

        // Many-skills branch (parallel across skills), with two
        // unreadable files whose hash errors must stay in selected
        // order regardless of collect completion order.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut selected = vec![dup_a, dup_b];
            for i in 0..38 {
                let dir = tmp.path().join(format!("filler-{i:02}"));
                write(&dir.join("SKILL.md"), "filler");
                if i == 3 || i == 30 {
                    let secret = dir.join("secret.md");
                    write(&secret, "secret");
                    fs::set_permissions(&secret, fs::Permissions::from_mode(0o000)).unwrap();
                }
                selected.push(skill_info(&format!("filler-{i:02}"), dir));
            }
            let scan = scan_current_skill_files(&selected, &state_path);
            let winner = &scan.current["workspace/custom-skills/dup-skill/SKILL.md"];
            assert_eq!(winner.skill, "dup-skill");
            assert_eq!(winner.size, "second-longer".len() as u64);
            let error_skills: Vec<&str> = scan
                .errors
                .iter()
                .map(|e| e["skill"].as_str().unwrap())
                .collect();
            assert_eq!(error_skills, ["filler-03", "filler-30"]);
            assert!(scan.failed_skills.contains("filler-03"));
            assert!(scan
                .unreadable_remotes
                .contains("workspace/custom-skills/filler-30/secret.md"));
            for i in [3, 30] {
                let secret = tmp.path().join(format!("filler-{i:02}/secret.md"));
                fs::set_permissions(&secret, fs::Permissions::from_mode(0o644)).unwrap();
            }
        }
    }
}
