//! 25-tool Muse MCP registry with local path confinement and opt-in `muse_raw`.

use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use mused_core::{MuseClient, MusedError, SendOptions};
use serde_json::{json, Value};

use crate::protocol::McpToolDefinition;

/// Caller-limit clamps, enforced server-side and mirrored as `maximum` /
/// `maxItems` in the tool schemas below. A caller asking for more gets
/// the cap instead of an unbounded (potentially tens-of-megabytes)
/// result or a multi-day wait; values inside the range are unchanged.
///
/// Maximum `limit` for list/search tools (`muse_threads`, `muse_history`,
/// `muse_feed`, `muse_memory_search`, `muse_task_runs`).
pub const MAX_TOOL_LIMIT: usize = 1_000;
/// Maximum caller `timeout` in seconds for wake/send/wait/raw tools.
pub const MAX_TIMEOUT_SECS: f64 = 3_600.0;
/// Maximum lines returned by one `muse_memory_get` call.
pub const MAX_MEMORY_LINES: usize = 10_000;
/// Maximum `files` / `images` entries accepted by one `muse_send` call.
pub const MAX_ATTACHMENTS: usize = 100;

/// Confines MCP local file paths to the server working directory and download directory
/// unless `allow_any_path` is explicitly enabled.
///
/// Intentionally applies ZERO filename-based secret denylist.
#[derive(Debug, Clone)]
pub struct LocalPathGuard {
    cwd: PathBuf,
    roots: Vec<PathBuf>,
    allow_any_path: bool,
}

impl LocalPathGuard {
    pub fn new(cwd: PathBuf, download_dir: PathBuf, allow_any_path: bool) -> Self {
        let mut roots = Vec::new();
        for raw_root in [&cwd, &download_dir] {
            let expanded = expand_tilde(raw_root);
            let resolved = canonicalize_or_lexical(&expanded);
            if !roots.contains(&resolved) {
                roots.push(resolved);
            }
        }
        let resolved_cwd = roots
            .first()
            .cloned()
            .unwrap_or_else(|| canonicalize_or_lexical(&cwd));
        Self {
            cwd: resolved_cwd,
            roots,
            allow_any_path,
        }
    }

    pub fn allow_any_path(&self) -> bool {
        self.allow_any_path
    }

    pub fn roots(&self) -> &[PathBuf] {
        &self.roots
    }

    /// Validate `raw` against allowed roots. Returns `Some(error_json)` if rejected, else `None`.
    pub fn rejection(&self, raw: Option<&str>, label: &str) -> Option<Value> {
        if self.allow_any_path {
            return None;
        }
        let raw_str = raw?;
        if raw_str.contains('\0') || raw_str.trim().is_empty() {
            return Some(self.build_error(raw_str, label));
        }

        match self.resolve_checked(raw_str) {
            Some(resolved) if self.is_within_roots(&resolved) => None,
            _ => Some(self.build_error(raw_str, label)),
        }
    }

    pub fn first_rejection(&self, values: &[String], label: &str) -> Option<Value> {
        if self.allow_any_path {
            return None;
        }
        for item in values {
            if let Some(err) = self.rejection(Some(item.as_str()), label) {
                return Some(err);
            }
        }
        None
    }

    fn is_within_roots(&self, candidate: &Path) -> bool {
        self.roots
            .iter()
            .any(|root| path_is_within(candidate, root))
    }

    fn resolve_checked(&self, raw_str: &str) -> Option<PathBuf> {
        let expanded = expand_tilde(Path::new(raw_str));
        let joined = if expanded.is_absolute() {
            expanded
        } else {
            self.cwd.join(&expanded)
        };

        // First check if the direct path is a symlink or exists on disk.
        if let Ok(meta) = fs::symlink_metadata(&joined) {
            if meta.file_type().is_symlink() {
                // Reject dangling symlinks (canonicalize fails) or escaping symlinks.
                let canonical = fs::canonicalize(&joined).ok()?;
                return Some(canonical);
            }
            if let Ok(canonical) = fs::canonicalize(&joined) {
                return Some(canonical);
            }
        }

        // For non-existent targets (e.g. muse_download destination), walk up to the deepest
        // existing ancestor, verifying no component along the way is a dangling symlink.
        let lexical = lexical_normalize(&joined)?;
        let mut cursor = lexical.as_path();
        let mut tail: Vec<std::ffi::OsString> = Vec::new();
        loop {
            match fs::symlink_metadata(cursor) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        // Dangling symlink fails canonicalize -> returns None (rejected).
                        let canonical = fs::canonicalize(cursor).ok()?;
                        let mut out = canonical;
                        for part in tail.into_iter().rev() {
                            out.push(part);
                        }
                        return Some(out);
                    }
                    let canonical = fs::canonicalize(cursor).ok()?;
                    let mut out = canonical;
                    for part in tail.into_iter().rev() {
                        out.push(part);
                    }
                    return Some(out);
                }
                Err(_) => {
                    let name = cursor.file_name()?;
                    tail.push(name.to_os_string());
                    cursor = cursor.parent()?;
                }
            }
        }
    }

    fn build_error(&self, raw: &str, label: &str) -> Value {
        let allowed = if self.roots.is_empty() {
            "(none)".to_string()
        } else {
            self.roots
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        };
        json!({
            "ok": false,
            "code": "path_not_allowed",
            "error": format!(
                "{label} {raw:?} resolves outside the allowed directories ({allowed}). Local paths are confined to the MCP server working directory and the mused download directory."
            ),
            "hint": "Restart the server with `mused mcp --allow-any-path` or set MUSED_MCP_ALLOW_ANY_PATH=1 to allow any local path."
        })
    }
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

fn expand_tilde(path: &Path) -> PathBuf {
    let Some(s) = path.to_str() else {
        return path.to_path_buf();
    };
    if s == "~" {
        return home_dir().unwrap_or_else(|| path.to_path_buf());
    }
    if let Some(rest) = s.strip_prefix("~/").or_else(|| s.strip_prefix("~\\")) {
        if let Some(home) = home_dir() {
            return home.join(rest);
        }
    }
    path.to_path_buf()
}

fn lexical_normalize(path: &Path) -> Option<PathBuf> {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    return None;
                }
            }
            Component::Normal(p) => out.push(p),
        }
    }
    Some(out)
}

fn canonicalize_or_lexical(path: &Path) -> PathBuf {
    if let Ok(canon) = fs::canonicalize(path) {
        return canon;
    }
    if let Some(norm) = lexical_normalize(path) {
        // Resolve the deepest existing ancestor so symlinked temp dirs (e.g. /var -> /private/var) match.
        let mut cursor = norm.as_path();
        let mut tail = Vec::new();
        while let Some(name) = cursor.file_name() {
            if let Ok(canon) = fs::canonicalize(cursor) {
                let mut out = canon;
                for part in tail.into_iter().rev() {
                    out.push(part);
                }
                return out;
            }
            tail.push(name.to_os_string());
            let Some(parent) = cursor.parent() else {
                break;
            };
            cursor = parent;
        }
        return norm;
    }
    path.to_path_buf()
}

fn path_is_within(path: &Path, root: &Path) -> bool {
    #[cfg(target_os = "windows")]
    {
        let p = path.display().to_string().to_ascii_lowercase();
        let r = root.display().to_string().to_ascii_lowercase();
        p == r || p.starts_with(&format!("{r}\\")) || p.starts_with(&format!("{r}/"))
    }
    #[cfg(not(target_os = "windows"))]
    {
        path.starts_with(root)
    }
}

/// Registry holding the 25 Muse MCP tools, `MuseClient`, path guard, and `muse_raw` gate.
pub struct McpToolRegistry {
    client: Arc<MuseClient>,
    path_guard: LocalPathGuard,
    enable_raw: bool,
    definitions: Vec<McpToolDefinition>,
    /// Serialized `tools/list` result, built once on first use: the
    /// definitions are fixed for the registry's lifetime, so repeat
    /// requests reuse the exact same bytes instead of re-serializing
    /// every schema.
    tools_list_cache: OnceLock<Arc<str>>,
}

impl McpToolRegistry {
    pub fn new(
        client: Arc<MuseClient>,
        cwd: PathBuf,
        download_dir: PathBuf,
        enable_raw: bool,
        allow_any_path: bool,
    ) -> Self {
        let path_guard = LocalPathGuard::new(cwd, download_dir, allow_any_path);
        let definitions = build_tool_definitions();
        Self {
            client,
            path_guard,
            enable_raw,
            definitions,
            tools_list_cache: OnceLock::new(),
        }
    }

    pub fn list_tools(&self) -> &[McpToolDefinition] {
        &self.definitions
    }

    /// Cached serialized `tools/list` result. `build` runs at most once,
    /// on the first call, with this registry's definitions; every call
    /// returns the same shared bytes.
    pub fn tools_list_json(
        &self,
        build: impl FnOnce(&[McpToolDefinition]) -> Arc<str>,
    ) -> Arc<str> {
        Arc::clone(
            self.tools_list_cache
                .get_or_init(|| build(&self.definitions)),
        )
    }

    pub fn has_tool(&self, name: &str) -> bool {
        self.definitions.iter().any(|t| t.name == name)
    }

    pub fn path_guard(&self) -> &LocalPathGuard {
        &self.path_guard
    }

    pub fn enable_raw(&self) -> bool {
        self.enable_raw
    }

    pub async fn call_tool(&self, name: &str, args: Value) -> Value {
        match name {
            "muse_status" => self.tool_status(&args).await,
            "muse_usage" => self.tool_usage().await,
            "muse_wake" => self.tool_wake(&args).await,
            "muse_threads" => self.tool_threads(&args).await,
            "muse_thread_create" => self.tool_thread_create(&args).await,
            "muse_thread_rename" => self.tool_thread_rename(&args).await,
            "muse_thread_archive" => self.tool_thread_archive(&args).await,
            "muse_thread_pin" => self.tool_thread_pin(&args).await,
            "muse_thread_delete" => self.tool_thread_delete(&args).await,
            "muse_send" => self.tool_send(&args).await,
            "muse_wait_reply" => self.tool_wait_reply(&args).await,
            "muse_history" => self.tool_history(&args).await,
            "muse_feed" => self.tool_feed(&args).await,
            "muse_memory_search" => self.tool_memory_search(&args).await,
            "muse_memory_get" => self.tool_memory_get(&args).await,
            "muse_tasks" => self.tool_tasks().await,
            "muse_task_runs" => self.tool_task_runs(&args).await,
            "muse_task_delete" => self.tool_task_delete(&args).await,
            "muse_files" => self.tool_files(&args).await,
            "muse_upload" => self.tool_upload(&args).await,
            "muse_download" => self.tool_download(&args).await,
            "muse_raw" => self.tool_raw(&args).await,
            "muse_project_init" => self.tool_project_init(&args).await,
            "muse_project_resolve" => self.tool_project_resolve(&args).await,
            "muse_project_list" => self.tool_project_list().await,
            other => json!({
                "ok": false,
                "code": "invalid_arguments",
                "error": format!("Unknown tool: {other}")
            }),
        }
    }

    async fn tool_status(&self, args: &Value) -> Value {
        let check_vm = arg_bool(args, "check_vm", true);
        let include_usage = arg_bool(args, "include_usage", false);
        self.client.status(check_vm, include_usage).await
    }

    async fn tool_usage(&self) -> Value {
        match self.client.usage().await {
            Ok(info) => serde_json::to_value(info).unwrap_or_else(|_| json!({"ok": true})),
            Err(e) => map_error(e),
        }
    }

    async fn tool_wake(&self, args: &Value) -> Value {
        let wait_ready = arg_bool(args, "wait_ready", true);
        let timeout = arg_timeout(args, 60.0, 0.1);
        match self.client.wake(wait_ready, Some(timeout)).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_threads(&self, args: &Value) -> Value {
        let include_archived = arg_bool(args, "include_archived", false);
        let limit = arg_limit(args);
        match self.client.threads(include_archived, limit).await {
            Ok(items) => json!({
                "ok": true,
                "count": items.len(),
                "threads": items,
            }),
            Err(e) => map_error(e),
        }
    }

    async fn tool_thread_create(&self, args: &Value) -> Value {
        let title = arg_str(args, "title");
        match self.client.thread_create(title).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_thread_rename(&self, args: &Value) -> Value {
        let Some(session_id) = arg_str(args, "session_id") else {
            return missing_arg("session_id");
        };
        let Some(title) = arg_str(args, "title") else {
            return missing_arg("title");
        };
        match self.client.thread_rename(session_id, title).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_thread_archive(&self, args: &Value) -> Value {
        let Some(session_id) = arg_str(args, "session_id") else {
            return missing_arg("session_id");
        };
        let archived = arg_bool(args, "archived", true);
        match self.client.thread_archive(session_id, archived).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_thread_pin(&self, args: &Value) -> Value {
        let Some(session_id) = arg_str(args, "session_id") else {
            return missing_arg("session_id");
        };
        let pinned = arg_bool(args, "pinned", true);
        match self.client.thread_pin(session_id, pinned).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_thread_delete(&self, args: &Value) -> Value {
        let Some(session_id) = arg_str(args, "session_id") else {
            return missing_arg("session_id");
        };
        match self.client.thread_delete(session_id).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_send(&self, args: &Value) -> Value {
        let message = arg_str(args, "message").unwrap_or("");
        let session_id = arg_str(args, "session_id").map(str::to_string);
        let files = arg_string_vec(args, "files");
        let images = arg_string_vec(args, "images");
        let download_dir = arg_str(args, "download_dir");

        if message.trim().is_empty() && files.is_empty() && images.is_empty() {
            return json!({
                "ok": false,
                "code": "invalid_arguments",
                "error": "Provide a non-empty message or at least one file/image path."
            });
        }

        if let Some(err) = self
            .path_guard
            .first_rejection(&files, "File")
            .or_else(|| self.path_guard.first_rejection(&images, "Image"))
            .or_else(|| {
                self.path_guard
                    .rejection(download_dir, "Download directory")
            })
        {
            return err;
        }

        let timeout = arg_timeout(args, 120.0, 0.0);
        let wait = arg_bool(args, "wait", true);
        let download_media = arg_bool(args, "download_media", true);

        let opts = SendOptions {
            session_id,
            files: files.into_iter().map(PathBuf::from).collect(),
            images: images.into_iter().map(PathBuf::from).collect(),
            timeout,
            wait,
            download_media,
            download_dir: download_dir.map(PathBuf::from),
            ..SendOptions::default()
        };

        match self.client.send(message, opts).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_wait_reply(&self, args: &Value) -> Value {
        let session_id = arg_str(args, "session_id");
        let baseline = args
            .get("baseline")
            .and_then(|v| v.as_i64())
            .unwrap_or(0)
            .max(0);
        let timeout = arg_timeout(args, 120.0, 0.0);
        let download_media = arg_bool(args, "download_media", true);
        let download_dir = arg_str(args, "download_dir");

        if let Some(err) = self
            .path_guard
            .rejection(download_dir, "Download directory")
        {
            return err;
        }

        match self
            .client
            .wait_reply(
                session_id,
                baseline,
                timeout,
                Duration::from_millis(1500),
                download_media,
                download_dir.map(Path::new),
            )
            .await
        {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_history(&self, args: &Value) -> Value {
        let session_id = arg_str(args, "session_id");
        let limit = arg_limit(args).unwrap_or(20);
        match self.client.history(session_id, limit).await {
            Ok(events) => json!({
                "ok": true,
                "session_id": session_id,
                "count": events.len(),
                "events": events,
            }),
            Err(e) => map_error(e),
        }
    }

    async fn tool_feed(&self, args: &Value) -> Value {
        let limit = arg_limit(args);
        match self.client.feed(limit).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_memory_search(&self, args: &Value) -> Value {
        let Some(query) = arg_str(args, "query") else {
            return missing_arg("query");
        };
        let limit = arg_limit(args);
        match self.client.memory_search(query, limit).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_memory_get(&self, args: &Value) -> Value {
        let Some(path) = arg_str(args, "path") else {
            return missing_arg("path");
        };
        let (start_line, end_line) =
            clamp_memory_range(arg_usize(args, "start_line"), arg_usize(args, "end_line"));
        match self.client.memory_get(path, start_line, end_line).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_tasks(&self) -> Value {
        match self.client.tasks().await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_task_runs(&self, args: &Value) -> Value {
        let job_id = arg_str(args, "job_id");
        let limit = arg_limit(args);
        match self.client.task_runs(job_id, limit).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_task_delete(&self, args: &Value) -> Value {
        let Some(job_id) = arg_str(args, "job_id") else {
            return missing_arg("job_id");
        };
        match self.client.task_delete(job_id).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_files(&self, args: &Value) -> Value {
        let path = arg_str(args, "path").unwrap_or("workspace");
        match self.client.files(path).await {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_upload(&self, args: &Value) -> Value {
        let Some(local_path) = arg_str(args, "local_path") else {
            return missing_arg("local_path");
        };
        if let Some(err) = self.path_guard.rejection(Some(local_path), "Local path") {
            return err;
        }
        let remote_path = arg_str(args, "remote_path");
        let overwrite = arg_bool(args, "overwrite", true);
        match self
            .client
            .upload(Path::new(local_path), remote_path, overwrite)
            .await
        {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_download(&self, args: &Value) -> Value {
        let Some(remote_path) = arg_str(args, "remote_path") else {
            return missing_arg("remote_path");
        };
        let dest_path = arg_str(args, "dest_path");
        if let Some(err) = self.path_guard.rejection(dest_path, "Destination path") {
            return err;
        }
        match self
            .client
            .download(remote_path, dest_path.map(Path::new), None)
            .await
        {
            Ok(v) => normalize_result(v),
            Err(e) => map_error(e),
        }
    }

    async fn tool_raw(&self, args: &Value) -> Value {
        if !self.enable_raw {
            return json!({
                "ok": false,
                "code": "raw_disabled",
                "error": "muse_raw is disabled by default. Start the server with `mused mcp --enable-raw` or set MUSED_MCP_ENABLE_RAW=1 to enable it."
            });
        }
        let Some(method) = arg_str(args, "method") else {
            return missing_arg("method");
        };
        let path_params: Option<HashMap<String, String>> = args
            .get("path_params")
            .and_then(|v| v.as_object())
            .map(|obj| {
                obj.iter()
                    .map(|(k, v)| {
                        let s = match v {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        };
                        (k.clone(), s)
                    })
                    .collect()
            });
        let body = args.get("body").filter(|v| !v.is_null());
        let query: Option<Vec<(String, String)>> =
            args.get("query").and_then(|v| v.as_object()).map(|obj| {
                obj.iter()
                    .map(|(k, v)| {
                        let s = match v {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        };
                        (k.clone(), s)
                    })
                    .collect()
            });
        let timeout = arg_timeout(args, 30.0, 0.1);

        // Security invariant: muse_raw ALWAYS forces redact = true.
        match self
            .client
            .raw(
                method,
                path_params.as_ref(),
                body,
                query.as_deref(),
                timeout,
                true,
            )
            .await
        {
            Ok(res) => json!({
                "ok": true,
                "method": method,
                "result": res,
            }),
            Err(e) => map_error(e),
        }
    }

    async fn tool_project_init(&self, args: &Value) -> Value {
        let Some(directory) = arg_str(args, "directory") else {
            return missing_arg("directory");
        };
        let title = arg_str(args, "title");
        let explicit_session = arg_str(args, "session_id");
        let force_new = arg_bool(args, "force_new", false);
        let dir_path = Path::new(directory);

        if !force_new && explicit_session.is_none() {
            match self.client.projects.entry_for(dir_path, true) {
                Ok(Some(existing)) => {
                    return json!({
                        "ok": true,
                        "created": false,
                        "project": existing,
                    });
                }
                Ok(None) => {}
                Err(e) => return map_error(e),
            }
        }

        let (session_id, created) = if let Some(sid) = explicit_session {
            (sid.to_string(), false)
        } else {
            let fallback_title = title.map(str::to_string).or_else(|| {
                dir_path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(str::to_string)
            });
            match self.client.thread_create(fallback_title.as_deref()).await {
                Ok(created_res) => {
                    let sid = created_res
                        .get("session_id")
                        .or_else(|| created_res.get("id"))
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    match sid {
                        Some(s) => (s, true),
                        None => {
                            return json!({
                                "ok": false,
                                "code": "gateway_error",
                                "error": "Muse did not return a session_id for the new thread."
                            });
                        }
                    }
                }
                Err(e) => return map_error(e),
            }
        };

        match self.client.projects.bind(dir_path, &session_id, title) {
            Ok(entry) => json!({
                "ok": true,
                "created": created,
                "project": entry,
            }),
            Err(e) => map_error(e),
        }
    }

    async fn tool_project_resolve(&self, args: &Value) -> Value {
        let Some(directory) = arg_str(args, "directory") else {
            return missing_arg("directory");
        };
        match self.client.projects.resolve_project(Path::new(directory)) {
            Ok(entry) => json!({
                "ok": true,
                "found": entry.is_some(),
                "project": entry,
            }),
            Err(e) => map_error(e),
        }
    }

    async fn tool_project_list(&self) -> Value {
        match self.client.projects.list_projects() {
            Ok(items) => json!({
                "ok": true,
                "count": items.len(),
                "projects": items,
            }),
            Err(e) => map_error(e),
        }
    }
}

fn normalize_result(v: Value) -> Value {
    if v.is_object() {
        v
    } else {
        json!({ "ok": true, "result": v })
    }
}

fn missing_arg(name: &str) -> Value {
    json!({
        "ok": false,
        "code": "invalid_arguments",
        "error": format!("Missing required argument '{name}'.")
    })
}

fn map_error(err: MusedError) -> Value {
    match err {
        MusedError::Auth(msg)
        | MusedError::BrowserNotFound(msg)
        | MusedError::HeadlessEnvironment(msg) => json!({
            "ok": false,
            "code": "auth_error",
            "error": msg,
            "hint": "Run `mused login` to authenticate with Muse."
        }),
        MusedError::VMUnavailable(msg) => json!({
            "ok": false,
            "code": "vm_unavailable",
            "error": msg,
            "hint": "Call `muse_wake` or run `mused wake` to wake the Muse VM."
        }),
        MusedError::Gateway { status, payload } => json!({
            "ok": false,
            "code": "gateway_error",
            "status_code": status,
            "error": format!("gateway status={status} payload={payload}")
        }),
        MusedError::Validation(msg) => json!({
            "ok": false,
            "code": "invalid_arguments",
            "error": msg
        }),
        MusedError::Timeout(msg) => json!({
            "ok": false,
            "code": "timeout",
            "error": msg
        }),
        MusedError::Config(msg) => json!({
            "ok": false,
            "code": "config_error",
            "error": msg
        }),
        MusedError::Io(e) => json!({
            "ok": false,
            "code": "io_error",
            "error": e.to_string()
        }),
    }
}

fn arg_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key).and_then(|v| v.as_str())
}

fn arg_bool(args: &Value, key: &str, default: bool) -> bool {
    args.get(key).and_then(|v| v.as_bool()).unwrap_or(default)
}

fn arg_usize(args: &Value, key: &str) -> Option<usize> {
    args.get(key)
        .and_then(|v| v.as_u64())
        .and_then(|n| usize::try_from(n).ok())
}

/// Caller `limit`, clamped to `1..=MAX_TOOL_LIMIT`.
fn arg_limit(args: &Value) -> Option<usize> {
    arg_usize(args, "limit").map(|n| n.clamp(1, MAX_TOOL_LIMIT))
}

/// Caller `timeout` seconds as a [`Duration`], clamped to
/// `min_secs..=MAX_TIMEOUT_SECS`. Non-finite input cannot reach
/// `Duration::from_secs_f64` (which panics on it): NaN falls back to
/// the default, infinities clamp to the range ends.
fn arg_timeout(args: &Value, default_secs: f64, min_secs: f64) -> Duration {
    let raw = args
        .get("timeout")
        .and_then(|v| v.as_f64())
        .unwrap_or(default_secs);
    let secs = if raw.is_nan() {
        default_secs
    } else {
        raw.clamp(min_secs, MAX_TIMEOUT_SECS)
    };
    Duration::from_secs_f64(secs)
}

/// Clamp a `muse_memory_get` line range to at most [`MAX_MEMORY_LINES`]
/// lines. An open-ended range is closed at the cap; a reversed range is
/// passed through unchanged for the gateway to reject/empty.
fn clamp_memory_range(
    start_line: Option<usize>,
    end_line: Option<usize>,
) -> (Option<usize>, Option<usize>) {
    match (start_line, end_line) {
        (Some(start), Some(end)) if end >= start && end - start >= MAX_MEMORY_LINES => (
            Some(start),
            Some(start.saturating_add(MAX_MEMORY_LINES - 1)),
        ),
        (Some(start), None) => (
            Some(start),
            Some(start.saturating_add(MAX_MEMORY_LINES - 1)),
        ),
        (None, Some(end)) if end > MAX_MEMORY_LINES => (None, Some(MAX_MEMORY_LINES)),
        other => other,
    }
}

fn arg_string_vec(args: &Value, key: &str) -> Vec<String> {
    let mut out = match args.get(key) {
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect::<Vec<_>>(),
        Some(Value::String(s)) => vec![s.clone()],
        _ => Vec::new(),
    };
    out.truncate(MAX_ATTACHMENTS);
    out
}

fn tool_def(name: &str, description: &str, input_schema: Value) -> McpToolDefinition {
    McpToolDefinition {
        name: name.to_string(),
        description: description.to_string(),
        input_schema,
    }
}

fn build_tool_definitions() -> Vec<McpToolDefinition> {
    vec![
        tool_def(
            "muse_status",
            "Check Muse authentication status, cloud VM health, identity, and active thread count.",
            json!({
                "type": "object",
                "properties": {
                    "check_vm": { "type": "boolean", "default": true },
                    "include_usage": { "type": "boolean", "default": false }
                }
            }),
        ),
        tool_def(
            "muse_usage",
            "Fetch live Muse plan tier, quota percentage used, reset countdown, and top-up balance.",
            json!({
                "type": "object",
                "properties": {}
            }),
        ),
        tool_def(
            "muse_wake",
            "Wake a sleeping personal Muse cloud VM and optionally wait until it is online.",
            json!({
                "type": "object",
                "properties": {
                    "wait_ready": { "type": "boolean", "default": true },
                    "timeout": { "type": "number", "default": 60.0, "minimum": 0.0, "maximum": 3600.0 }
                }
            }),
        ),
        tool_def(
            "muse_threads",
            "List Muse conversation threads (active only by default).",
            json!({
                "type": "object",
                "properties": {
                    "include_archived": { "type": "boolean", "default": false },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                }
            }),
        ),
        tool_def(
            "muse_thread_create",
            "Create a new persistent Muse conversation thread.",
            json!({
                "type": "object",
                "properties": {
                    "title": { "type": "string" },
                    "origin": { "type": "string", "default": "fresh" },
                    "lifecycle": { "type": "string", "default": "persistent" }
                }
            }),
        ),
        tool_def(
            "muse_thread_rename",
            "Rename an existing Muse thread.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "title": { "type": "string" }
                },
                "required": ["session_id", "title"]
            }),
        ),
        tool_def(
            "muse_thread_archive",
            "Archive or unarchive a Muse thread.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "archived": { "type": "boolean", "default": true }
                },
                "required": ["session_id"]
            }),
        ),
        tool_def(
            "muse_thread_pin",
            "Pin or unpin a Muse thread.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "pinned": { "type": "boolean", "default": true }
                },
                "required": ["session_id"]
            }),
        ),
        tool_def(
            "muse_thread_delete",
            "Delete a Muse thread and clean up any local project bindings pointing to it.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" }
                },
                "required": ["session_id"]
            }),
        ),
        tool_def(
            "muse_send",
            "Send a prompt (and optional local files/images) to a Muse thread and wait for the reply.",
            json!({
                "type": "object",
                "properties": {
                    "message": { "type": "string", "default": "" },
                    "session_id": { "type": "string" },
                    "files": { "type": "array", "items": { "type": "string" }, "maxItems": 100 },
                    "images": { "type": "array", "items": { "type": "string" }, "maxItems": 100 },
                    "timeout": { "type": "number", "default": 120.0, "minimum": 0.0, "maximum": 3600.0 },
                    "wait": { "type": "boolean", "default": true },
                    "download_media": { "type": "boolean", "default": true },
                    "download_dir": { "type": "string" }
                }
            }),
        ),
        tool_def(
            "muse_wait_reply",
            "Continue waiting for an in-progress Muse turn using the thread ID and baseline cursor.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "baseline": { "type": "integer", "default": 0 },
                    "timeout": { "type": "number", "default": 120.0, "minimum": 0.0, "maximum": 3600.0 },
                    "download_media": { "type": "boolean", "default": true },
                    "download_dir": { "type": "string" }
                }
            }),
        ),
        tool_def(
            "muse_history",
            "Fetch recent message history events from a Muse thread.",
            json!({
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "limit": { "type": "integer", "default": 20, "minimum": 1, "maximum": 1000 }
                }
            }),
        ),
        tool_def(
            "muse_feed",
            "Fetch Muse feed items (goals, ideas, and updates).",
            json!({
                "type": "object",
                "properties": {
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 },
                    "query": { "type": "object" }
                }
            }),
        ),
        tool_def(
            "muse_memory_search",
            "Search Muse's long-term personal memory.",
            json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                },
                "required": ["query"]
            }),
        ),
        tool_def(
            "muse_memory_get",
            "Read a specific Muse long-term memory entry.",
            json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "start_line": { "type": "integer", "minimum": 1 },
                    "end_line": { "type": "integer", "minimum": 1, "description": "At most 10000 lines are returned per call; wider ranges are clamped." }
                },
                "required": ["path"]
            }),
        ),
        tool_def(
            "muse_tasks",
            "List scheduled Muse tasks.",
            json!({
                "type": "object",
                "properties": {}
            }),
        ),
        tool_def(
            "muse_task_runs",
            "Inspect recent scheduled task runs.",
            json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 }
                }
            }),
        ),
        tool_def(
            "muse_task_delete",
            "Delete a scheduled Muse task by job ID.",
            json!({
                "type": "object",
                "properties": {
                    "job_id": { "type": "string" }
                },
                "required": ["job_id"]
            }),
        ),
        tool_def(
            "muse_files",
            "List files inside the Muse VM workspace.",
            json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "default": "workspace" }
                }
            }),
        ),
        tool_def(
            "muse_upload",
            "Upload a local file to the Muse VM.",
            json!({
                "type": "object",
                "properties": {
                    "local_path": { "type": "string" },
                    "remote_path": { "type": "string" },
                    "overwrite": { "type": "boolean", "default": true }
                },
                "required": ["local_path"]
            }),
        ),
        tool_def(
            "muse_download",
            "Download a remote file or media artifact from the Muse VM to local disk.",
            json!({
                "type": "object",
                "properties": {
                    "remote_path": { "type": "string" },
                    "dest_path": { "type": "string" }
                },
                "required": ["remote_path"]
            }),
        ),
        tool_def(
            "muse_raw",
            "Invoke a named Muse gateway route (opt-in via --enable-raw or MUSED_MCP_ENABLE_RAW=1).",
            json!({
                "type": "object",
                "properties": {
                    "method": { "type": "string" },
                    "path_params": { "type": "object" },
                    "body": {},
                    "query": { "type": "object" },
                    "timeout": { "type": "number", "default": 30.0, "minimum": 0.0, "maximum": 3600.0 }
                },
                "required": ["method"]
            }),
        ),
        tool_def(
            "muse_project_init",
            "Bind a local project directory to a Muse thread, creating a thread if needed.",
            json!({
                "type": "object",
                "properties": {
                    "directory": { "type": "string" },
                    "title": { "type": "string" },
                    "session_id": { "type": "string" },
                    "force_new": { "type": "boolean", "default": false }
                },
                "required": ["directory"]
            }),
        ),
        tool_def(
            "muse_project_resolve",
            "Resolve the bound Muse thread for a local directory (walking parent directories).",
            json!({
                "type": "object",
                "properties": {
                    "directory": { "type": "string" }
                },
                "required": ["directory"]
            }),
        ),
        tool_def(
            "muse_project_list",
            "List all local directory-to-Muse-thread bindings.",
            json!({
                "type": "object",
                "properties": {}
            }),
        ),
    ]
}

#[cfg(test)]
mod clamp_tests {
    use super::*;

    #[test]
    fn limit_is_clamped_to_documented_range() {
        assert_eq!(arg_limit(&json!({})), None);
        assert_eq!(arg_limit(&json!({ "limit": 0 })), Some(1));
        assert_eq!(arg_limit(&json!({ "limit": 20 })), Some(20));
        assert_eq!(arg_limit(&json!({ "limit": 1000 })), Some(1000));
        assert_eq!(
            arg_limit(&json!({ "limit": 999_999_999u64 })),
            Some(MAX_TOOL_LIMIT)
        );
    }

    #[test]
    fn timeout_is_clamped_and_non_finite_input_cannot_panic() {
        assert_eq!(
            arg_timeout(&json!({}), 120.0, 0.0),
            Duration::from_secs(120)
        );
        assert_eq!(
            arg_timeout(&json!({ "timeout": 30.0 }), 120.0, 0.0),
            Duration::from_secs(30)
        );
        assert_eq!(
            arg_timeout(&json!({ "timeout": -5.0 }), 120.0, 0.1),
            Duration::from_secs_f64(0.1)
        );
        assert_eq!(
            arg_timeout(&json!({ "timeout": 1e300 }), 120.0, 0.0),
            Duration::from_secs_f64(MAX_TIMEOUT_SECS)
        );
        // Out-of-range JSON numbers (1e999) are rejected by serde_json
        // before reaching here; the is_nan/clamp guard above keeps any
        // non-finite f64 from panicking Duration::from_secs_f64.
    }

    #[test]
    fn memory_range_is_clamped_to_max_lines() {
        assert_eq!(clamp_memory_range(None, None), (None, None));
        assert_eq!(clamp_memory_range(Some(5), Some(9)), (Some(5), Some(9)));
        assert_eq!(
            clamp_memory_range(Some(1), Some(999_999)),
            (Some(1), Some(MAX_MEMORY_LINES))
        );
        assert_eq!(
            clamp_memory_range(Some(50), None),
            (Some(50), Some(50 + MAX_MEMORY_LINES - 1))
        );
        assert_eq!(
            clamp_memory_range(None, Some(999_999)),
            (None, Some(MAX_MEMORY_LINES))
        );
        // Reversed ranges pass through for the gateway to handle.
        assert_eq!(clamp_memory_range(Some(9), Some(5)), (Some(9), Some(5)));
    }

    #[test]
    fn attachments_are_truncated_to_max() {
        let files: Vec<String> = (0..500).map(|i| format!("f{i}.txt")).collect();
        let args = json!({ "files": files });
        assert_eq!(arg_string_vec(&args, "files").len(), MAX_ATTACHMENTS);
        assert_eq!(
            arg_string_vec(&json!({ "files": "one.txt" }), "files"),
            vec!["one.txt".to_string()]
        );
    }

    #[test]
    fn schemas_document_the_clamps() {
        for tool in build_tool_definitions() {
            let props = &tool.input_schema["properties"];
            if let Some(limit) = props.get("limit") {
                assert_eq!(limit["maximum"], json!(MAX_TOOL_LIMIT), "{}", tool.name);
            }
            if let Some(timeout) = props.get("timeout") {
                assert_eq!(timeout["maximum"], json!(MAX_TIMEOUT_SECS), "{}", tool.name);
            }
            for key in ["files", "images"] {
                if let Some(arr) = props.get(key) {
                    assert_eq!(arr["maxItems"], json!(MAX_ATTACHMENTS), "{}", tool.name);
                }
            }
        }
    }
}
