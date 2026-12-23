use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use mused_acp::local_fs::{
    ClientFsCaps, ClientFsError, ClientFsRequester, ConfinedWorkspaceFS, DEFAULT_READ_MAX_BYTES,
    DEFAULT_READ_MAX_LINES, FILE_HASH_PREFIX_LEN,
};
use mused_acp::permissions::{PermissionGate, PermissionRequestError, PermissionRequester};
use mused_acp::protocol::{
    FsReadTextFileParams, FsWriteTextFileParams, RequestPermissionParams, RequestPermissionResult,
};
use mused_acp::sessions::AcpMode;
use mused_core::workspace::WorkspaceStateStore;

struct RecordingPermissionRequester {
    requests: Mutex<Vec<RequestPermissionParams>>,
    decision: RequestPermissionResult,
}

impl RecordingPermissionRequester {
    fn new(decision: RequestPermissionResult) -> Self {
        Self {
            requests: Mutex::new(Vec::new()),
            decision,
        }
    }
}

#[async_trait]
impl PermissionRequester for RecordingPermissionRequester {
    async fn request_permission(
        &self,
        params: RequestPermissionParams,
    ) -> Result<RequestPermissionResult, PermissionRequestError> {
        self.requests.lock().await.push(params);
        Ok(self.decision.clone())
    }
}

struct MockClientFs {
    reads: Mutex<Vec<String>>,
    writes: Mutex<Vec<(String, String)>>,
    files: Mutex<BTreeMap<String, String>>,
}

impl MockClientFs {
    fn new() -> Self {
        Self {
            reads: Mutex::new(Vec::new()),
            writes: Mutex::new(Vec::new()),
            files: Mutex::new(BTreeMap::new()),
        }
    }
}

#[async_trait]
impl ClientFsRequester for MockClientFs {
    async fn read_text_file(&self, params: FsReadTextFileParams) -> Result<String, ClientFsError> {
        self.reads.lock().await.push(params.path.clone());
        self.files
            .lock()
            .await
            .get(&params.path)
            .cloned()
            .ok_or(ClientFsError::NotFound)
    }

    async fn write_text_file(&self, params: FsWriteTextFileParams) -> Result<(), ClientFsError> {
        self.writes
            .lock()
            .await
            .push((params.path.clone(), params.content.clone()));
        self.files.lock().await.insert(params.path, params.content);
        Ok(())
    }
}

#[test]
fn rejects_sensitive_roots_as_workspace_cwd() {
    let tmp = TempDir::new().unwrap();
    let fake_home = tmp.path().join("home");
    fs::create_dir_all(fake_home.join(".ssh")).unwrap();
    fs::create_dir_all(fake_home.join(".aws")).unwrap();
    fs::create_dir_all(fake_home.join(".gnupg")).unwrap();
    fs::create_dir_all(fake_home.join(".config")).unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), fake_home.display().to_string());

    let gate = Arc::new(PermissionGate::new(Some(AcpMode::Ask), Some(&env)));

    for sensitive in [
        std::path::PathBuf::from("/"),
        fake_home.clone(),
        fake_home.join(".ssh"),
        fake_home.join(".aws"),
        fake_home.join(".gnupg"),
        fake_home.join(".config"),
    ] {
        let res = ConfinedWorkspaceFS::new(
            "s1",
            sensitive.clone(),
            Some(&env),
            ClientFsCaps::default(),
            None,
            None,
            Arc::clone(&gate),
            None,
        );
        assert!(
            res.is_err(),
            "expected sensitive root {} to be rejected",
            sensitive.display()
        );
    }
}

#[test]
fn resolve_confined_path_blocks_traversal_absolute_nul_and_escaping_or_dangling_symlinks() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&outside).unwrap();
    fs::write(outside.join("secret.txt"), "nope").unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    // Traversal, outside absolute, NUL, drive-relative, empty
    assert!(wfs.resolve_confined_path("../outside/secret.txt").is_err());
    assert!(wfs
        .resolve_confined_path(&outside.join("secret.txt").display().to_string())
        .is_err());
    assert!(wfs.resolve_confined_path("foo\0bar.txt").is_err());
    assert!(wfs.resolve_confined_path("C:relative.txt").is_err());
    assert!(wfs.resolve_confined_path("   ").is_err());

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        // Existing symlink escaping cwd
        symlink(outside.join("secret.txt"), ws.join("escape_file")).unwrap();
        assert!(wfs.resolve_confined_path("escape_file").is_err());

        // Dangling symlink pointing outside cwd
        symlink(outside.join("does_not_exist.txt"), ws.join("dangling")).unwrap();
        assert!(wfs.resolve_confined_path("dangling").is_err());

        // Directory symlink escaping cwd
        symlink(&outside, ws.join("escape_dir")).unwrap();
        assert!(wfs.resolve_confined_path("escape_dir/new.txt").is_err());
    }

    // Valid confined path succeeds
    assert!(wfs.resolve_confined_path("src/lib.rs").is_ok());
}

#[tokio::test]
async fn allows_dotfiles_like_env_without_filename_secret_denylist() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join(".env"), "API_KEY=local_dev\n").unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    let (content, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": ".env" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        content.starts_with("API_KEY=local_dev\n"),
        "unexpected content: {content}"
    );
    assert!(
        content.contains("[file_hash: "),
        "read_file must include [file_hash: ...]: {content}"
    );

    let (listed, _) = wfs
        .call_tool(
            "workspace.list_files",
            &json!({ "path": "." }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(listed.contains(".env"), "list_files must include .env");

    let (edit_msg, diff) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({ "path": ".env", "old_text": "local_dev", "new_text": "updated_dev" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(edit_msg.contains("Edited .env"));
    assert!(diff.is_some());
    assert_eq!(
        fs::read_to_string(ws.join(".env")).unwrap(),
        "API_KEY=updated_dev\n"
    );
}

#[tokio::test]
async fn edit_and_write_emit_diff_preview_gate_permissions_and_update_workspace_hash() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("hello.txt"), "hello world\n").unwrap();

    let ws_store = WorkspaceStateStore::new(tmp.path().join("workspaces.json"));
    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());

    let gate = Arc::new(PermissionGate::new(Some(AcpMode::Ask), Some(&env)));
    let perm_req = Arc::new(RecordingPermissionRequester::new(
        RequestPermissionResult::selected("allow_once"),
    ));

    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        Some(Arc::clone(&perm_req) as Arc<dyn PermissionRequester>),
        gate,
        Some(ws_store.clone()),
    )
    .unwrap();

    let (_msg, diff) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "hello.txt",
                "old_text": "world",
                "new_text": "rust"
            }),
            Some("tc-1".into()),
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let diff = diff.expect("edit_file must return diff preview");
    assert_eq!(diff.old_text.as_deref(), Some("hello world\n"));
    assert_eq!(diff.new_text, "hello rust\n");
    assert!(diff
        .unified_diff
        .as_deref()
        .unwrap_or("")
        .contains("-hello world"));
    assert!(diff
        .unified_diff
        .as_deref()
        .unwrap_or("")
        .contains("+hello rust"));

    assert_eq!(perm_req.requests.lock().await.len(), 1);

    // Workspace hash must be updated in WorkspaceStateStore
    let stored = ws_store.get(&ws).unwrap();
    let sha = stored
        .pointer("/files/hello.txt/sha256")
        .and_then(|v| v.as_str())
        .unwrap_or("");
    assert_eq!(sha.len(), 64, "workspace hash must be updated after edit");
}

#[tokio::test]
async fn routes_through_native_acp_fs_rpc_when_client_supports_it() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    let resolved_file = ws.canonicalize().unwrap().join("notes.md");

    let client_fs = Arc::new(MockClientFs::new());
    client_fs
        .files
        .lock()
        .await
        .insert(resolved_file.display().to_string(), "from client\n".into());

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));

    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps {
            read_text_file: true,
            write_text_file: true,
        },
        Some(Arc::clone(&client_fs) as Arc<dyn ClientFsRequester>),
        None,
        gate,
        None,
    )
    .unwrap();

    let read_out = wfs.read_file("notes.md", None, None).await.unwrap();
    assert!(
        read_out.starts_with("from client\n"),
        "unexpected read_out: {read_out}"
    );
    assert!(
        read_out.contains("[file_hash: "),
        "client-routed unsliced read_file must include [file_hash: ...]: {read_out}"
    );
    assert_eq!(client_fs.reads.lock().await.len(), 1);

    let (wmsg, _diff) = wfs
        .write_file(
            "notes.md",
            "updated via client\n",
            None,
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        wmsg.contains("[file_hash: "),
        "write_file must return updated [file_hash: ...]: {wmsg}"
    );
    assert_eq!(client_fs.writes.lock().await.len(), 1);
    assert_eq!(client_fs.writes.lock().await[0].1, "updated via client\n");
    // File was written through client RPC, not directly to disk
    assert!(!resolved_file.exists());
}

#[tokio::test]
async fn read_file_supports_start_line_end_line_and_run_command_executes_confined() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    let sub = ws.join("subdir");
    fs::create_dir_all(&sub).unwrap();
    fs::write(
        ws.join("lines.txt"),
        "line1\nline2\nline3\nline4\nline5\nline6\n",
    )
    .unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    // 1. start_line + end_line (inclusive) slicing
    let (chunk, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "lines.txt", "start_line": 2, "end_line": 4 }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        chunk.starts_with("line2\nline3\nline4\n"),
        "unexpected chunk: {chunk}"
    );
    assert!(
        chunk.contains(
            "[Showing lines 2-4 of 6 — call workspace.read_file with start_line=5 to continue]"
        ),
        "missing slice continuation footer: {chunk}"
    );
    assert!(
        chunk.contains("[file_hash: "),
        "missing file_hash tag: {chunk}"
    );

    // 2. end_line < start_line returns validation error
    let bad = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "lines.txt", "start_line": 5, "end_line": 2 }),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(bad.is_err());

    // 3. workspace.run_command & workspace.exec alias execute confined in cwd
    let (out, _) = wfs
        .call_tool(
            "workspace.run_command",
            &json!({ "command": "pwd", "cwd": "subdir" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(out.contains("[exit_code: 0]"), "unexpected out: {out}");
    let normalized_out = out.replace('\\', "/");
    assert!(
        normalized_out.contains("/project/subdir"),
        "must run inside subdir: {out}"
    );

    let (exec_out, _) = wfs
        .call_tool(
            "workspace.exec",
            &json!({ "command": "echo hi-alias" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(exec_out.contains("hi-alias"));

    // 4. Escaping cwd in run_command is rejected
    let escape = wfs
        .call_tool(
            "workspace.run_command",
            &json!({ "command": "pwd", "cwd": "../../" }),
            None,
            CancellationToken::new(),
        )
        .await;
    assert!(escape.is_err());
}

#[tokio::test]
async fn standard_acp_tools_grep_glob_move_delete_and_short_aliases_work_confined() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(ws.join("src").join("nested")).unwrap();
    fs::write(
        ws.join("src").join("nested").join("engine.py"),
        "alpha = 1\ndef render_glossy():\n    return 'HERO_TOKEN'\nomega = 2\n",
    )
    .unwrap();
    fs::write(ws.join("src").join("notes.md"), "hero_token in markdown\n").unwrap();
    fs::write(
        ws.join("src").join("bin.dat"),
        b"\x00\x01\x02HERO_TOKEN\x00",
    )
    .unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    // 1. workspace.glob with `**` recursive pattern
    let (glob_out, _) = wfs
        .call_tool(
            "workspace.glob",
            &json!({ "pattern": "src/**/*.py" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(glob_out.trim(), "src/nested/engine.py");

    // 2. workspace.grep with regex, case_sensitive=false, glob filter, context_lines, binary skip
    let (grep_py, _) = wfs
        .call_tool(
            "workspace.grep",
            &json!({
                "pattern": "HERO_TOKEN",
                "glob": "**/*.py",
                "context_lines": 1
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(grep_py.contains("src/nested/engine.py:3:     return 'HERO_TOKEN'"));
    assert!(grep_py.contains("src/nested/engine.py:2- def render_glossy():"));
    assert!(!grep_py.contains("bin.dat"));
    assert!(!grep_py.contains("notes.md"));

    // 3. Short aliases (`workspace.search`, `workspace.find`, `workspace.bash`, `workspace.read`)
    let (grep_ci, _) = wfs
        .call_tool(
            "workspace.search",
            &json!({ "pattern": "hero_token", "case_sensitive": false }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(grep_ci.contains("src/notes.md:1:"));
    assert!(grep_ci.contains("src/nested/engine.py:3:"));

    let (bash_out, _) = wfs
        .call_tool(
            "workspace.bash",
            &json!({ "command": "echo alias-bash-ok" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(bash_out.contains("alias-bash-ok"));

    // 4. workspace.move_file & workspace.delete_file
    let (mv_out, _) = wfs
        .call_tool(
            "workspace.move_file",
            &json!({ "from": "src/notes.md", "to": "src/moved_notes.md" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(mv_out.contains("Moved src/notes.md -> src/moved_notes.md"));
    assert!(!ws.join("src").join("notes.md").exists());
    assert!(ws.join("src").join("moved_notes.md").exists());

    let (del_out, del_diff) = wfs
        .call_tool(
            "workspace.delete_file",
            &json!({ "path": "src/moved_notes.md" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(del_out.contains("Deleted src/moved_notes.md"));
    assert!(del_diff.is_some());
    assert!(!ws.join("src").join("moved_notes.md").exists());
}

fn extract_file_hash(output: &str) -> String {
    let marker = "[file_hash: ";
    let start = output
        .rfind(marker)
        .unwrap_or_else(|| panic!("missing {marker} in output: {output}"))
        + marker.len();
    let rest = &output[start..];
    let end = rest
        .find(']')
        .unwrap_or_else(|| panic!("unterminated [file_hash: ...] in output: {output}"));
    let hash = &rest[..end];
    assert_eq!(
        hash.len(),
        FILE_HASH_PREFIX_LEN,
        "expected {FILE_HASH_PREFIX_LEN}-char hash, got {hash:?}"
    );
    assert!(
        hash.bytes().all(|b| b.is_ascii_hexdigit()),
        "expected hex hash, got {hash:?}"
    );
    hash.to_string()
}

#[tokio::test]
async fn bounded_streaming_read_file_truncates_at_line_and_byte_caps_with_continuation() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    // 1. File exceeding DEFAULT_READ_MAX_LINES (2,500 lines)
    let mut many_lines = String::new();
    for i in 1..=2_500 {
        many_lines.push_str(&format!("row-{i:04}\n"));
    }
    fs::write(ws.join("many.txt"), &many_lines).unwrap();

    // 2. File exceeding DEFAULT_READ_MAX_BYTES (600 lines x ~600 bytes ~= 360 KB)
    let mut big_bytes = String::new();
    let pad = "x".repeat(580);
    for i in 1..=600 {
        big_bytes.push_str(&format!("b{i:04}:{pad}\n"));
    }
    assert!(big_bytes.len() > DEFAULT_READ_MAX_BYTES);
    fs::write(ws.join("big.txt"), &big_bytes).unwrap();

    // 3. Single minified line > DEFAULT_READ_MAX_BYTES
    let huge_single = "a".repeat(DEFAULT_READ_MAX_BYTES + 1024);
    fs::write(ws.join("minified.txt"), &huge_single).unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    // Line cap truncation + continuation
    let (part1, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "many.txt" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(part1.starts_with("row-0001\n"));
    assert!(part1.contains(&format!("row-{DEFAULT_READ_MAX_LINES:04}\n")));
    assert!(!part1.contains("row-2001\n"));
    assert!(part1.contains(&format!(
        "[Showing lines 1-{DEFAULT_READ_MAX_LINES} of 2500 (truncated at line cap) — call workspace.read_file with start_line={} to continue]",
        DEFAULT_READ_MAX_LINES + 1
    )));
    let hash1 = extract_file_hash(&part1);

    let (part2, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "many.txt", "start_line": DEFAULT_READ_MAX_LINES + 1 }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(part2.starts_with("row-2001\n"));
    assert!(part2.contains("row-2500\n"));
    assert!(part2.contains("[Showing lines 2001-2500 of 2500]"));
    assert!(!part2.contains("to continue"));
    assert_eq!(extract_file_hash(&part2), hash1);

    // edit_file on a >2,000-line file must edit line 2450 without truncating the file
    let (edit_msg, _) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "many.txt",
                "old_text": "row-2450",
                "new_text": "row-2450-updated",
                "expected_hash": hash1
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(edit_msg.contains("Edited many.txt (1 replacement)."));
    let after_edit = fs::read_to_string(ws.join("many.txt")).unwrap();
    assert_eq!(after_edit.lines().count(), 2_500);
    assert!(after_edit.contains("row-2450-updated\n"));
    assert!(!after_edit.contains("[file_hash:"));

    // Byte cap truncation + continuation
    let (b1, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "big.txt" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(b1.contains("(truncated at byte cap)"));
    assert!(b1.contains("start_line="));
    let marker = "start_line=";
    let s_idx = b1.rfind(marker).unwrap() + marker.len();
    let next_line: usize = b1[s_idx..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .unwrap();
    assert!(next_line > 1 && next_line < 600);

    let (b2, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "big.txt", "start_line": next_line }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(b2.starts_with(&format!("b{next_line:04}:")));

    // Single huge line > 256 KB never returns empty
    let (m1, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "minified.txt" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(m1.starts_with("aaaa"));
    assert!(m1.contains("(truncated at byte cap)"));
}

#[tokio::test]
async fn binary_file_detection_returns_metadata_and_blocks_edit() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    let png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01";
    fs::write(ws.join("logo.png"), png_bytes).unwrap();
    fs::write(ws.join("data.bin"), b"\x00\x01\x02\x03binary\x00").unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    let (png_out, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "logo.png" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        png_out,
        format!(
            "[Binary file: logo.png ({} bytes, detected: image/png) — cannot display as UTF-8 text]",
            png_bytes.len()
        )
    );

    let (bin_out, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "data.bin" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(bin_out.starts_with("[Binary file: data.bin ("));
    assert!(bin_out.contains("detected: application/octet-stream"));

    // Editing a binary file fails cleanly without corrupting it
    let edit_err = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({ "path": "logo.png", "old_text": "PNG", "new_text": "JPG" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(edit_err.to_string().contains("Cannot edit binary file"));
    assert_eq!(fs::read(ws.join("logo.png")).unwrap(), png_bytes);
}

#[tokio::test]
async fn expected_hash_prevents_stale_edits_and_writes_before_permission_prompt() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(ws.join("config.toml"), "version = 1\n").unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::Ask), Some(&env)));
    let perm_req = Arc::new(RecordingPermissionRequester::new(
        RequestPermissionResult::selected("allow_once"),
    ));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        Some(Arc::clone(&perm_req) as Arc<dyn PermissionRequester>),
        gate,
        None,
    )
    .unwrap();

    // 1. Read file and extract [file_hash: ...]
    let (read_out, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "config.toml" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let h1 = extract_file_hash(&read_out);

    // 2. Edit succeeds with matching expected_hash and returns new hash
    let (edit_out, _) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "config.toml",
                "old_text": "version = 1",
                "new_text": "version = 2",
                "expected_hash": h1
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let h2 = extract_file_hash(&edit_out);
    assert_ne!(h1, h2);
    assert_eq!(perm_req.requests.lock().await.len(), 1);

    // 3. External modification makes h2 stale
    fs::write(ws.join("config.toml"), "version = 99\n").unwrap();

    // 4. Stale edit_file FAILS FAST without invoking PermissionRequester or modifying disk
    let stale_edit = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "config.toml",
                "old_text": "version = 99",
                "new_text": "version = 3",
                "expected_hash": h2
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let stale_msg = stale_edit.to_string();
    assert!(stale_msg.contains("Stale file: config.toml has changed"));
    assert!(stale_msg.contains("[file_hash: "));
    assert_eq!(
        perm_req.requests.lock().await.len(),
        1,
        "stale edit must fail before permission prompt"
    );
    assert_eq!(
        fs::read_to_string(ws.join("config.toml")).unwrap(),
        "version = 99\n"
    );

    // 5. Stale write_file FAILS FAST without invoking PermissionRequester or modifying disk
    let stale_write = wfs
        .call_tool(
            "workspace.write_file",
            &json!({
                "path": "config.toml",
                "content": "version = 100\n",
                "expected_hash": h2
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(stale_write
        .to_string()
        .contains("Stale file: config.toml has changed"));
    assert_eq!(
        perm_req.requests.lock().await.len(),
        1,
        "stale write must fail before permission prompt"
    );

    // 6. write_file with fresh hash succeeds and returns updated hash
    let (re_read, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": "config.toml" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let h3 = extract_file_hash(&re_read);
    let (write_ok, _) = wfs
        .call_tool(
            "workspace.write_file",
            &json!({
                "path": "config.toml",
                "content": "version = 100\n",
                "expected_hash": h3
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let h4 = extract_file_hash(&write_ok);
    assert_ne!(h3, h4);
    assert_eq!(perm_req.requests.lock().await.len(), 2);

    // 7. write_file on missing file with expected_hash fails fast
    let missing_write = wfs
        .call_tool(
            "workspace.write_file",
            &json!({
                "path": "does_not_exist.toml",
                "content": "hi\n",
                "expected_hash": h4
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(missing_write.to_string().contains("does not exist yet"));
    assert_eq!(perm_req.requests.lock().await.len(), 2);

    // 8. Invalid expected_hash format is rejected
    let bad_hash = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "config.toml",
                "old_text": "100",
                "new_text": "101",
                "expected_hash": "zzzz"
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(bad_hash.to_string().contains("Invalid expected_hash"));
}

#[tokio::test]
async fn fuzzy_edit_file_whitespace_normalized_fallback_and_ambiguous_line_numbers() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();

    // File with CRLF, trailing spaces, and tab indentation
    fs::write(
        ws.join("fuzzy.rs"),
        "fn main() {\r\n\tlet   alpha  =  1;   \r\n    let beta = 2;\r\n}\r\n",
    )
    .unwrap();

    // File with duplicate exact AND duplicate normalized matches
    fs::write(
        ws.join("dup.rs"),
        "fn a() {\n    let x = 1;\n}\nfn b() {\n\tlet   x  =  1;  \n}\n",
    )
    .unwrap();

    fs::write(
        ws.join("exact_dup.rs"),
        "one\nrepeat\nthree\nfour\nrepeat\nsix\n",
    )
    .unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    // 1. Unique whitespace-normalized fallback succeeds and preserves CRLF
    let (msg, diff) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "fuzzy.rs",
                "old_text": "  let alpha = 1;\n  let beta = 2;",
                "new_text": "    let alpha = 42;\n    let beta = 2;"
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        msg.contains("(matched via whitespace-normalized fallback)"),
        "expected fuzzy fallback notice: {msg}"
    );
    assert!(msg.contains("[file_hash: "));
    assert!(diff.is_some());
    assert_eq!(
        fs::read_to_string(ws.join("fuzzy.rs")).unwrap(),
        "fn main() {\r\n    let alpha = 42;\r\n    let beta = 2;\r\n}\r\n"
    );

    // 2. Exact ambiguous match reports exact 1-based line numbers
    let exact_err = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "exact_dup.rs",
                "old_text": "repeat",
                "new_text": "changed"
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let exact_msg = exact_err.to_string();
    assert!(
        exact_msg.contains("at lines 2, 5"),
        "expected exact ambiguous line numbers: {exact_msg}"
    );

    // 3. Whitespace-normalized ambiguous match NEVER guesses and reports line numbers
    let norm_err = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "dup.rs",
                "old_text": "let x = 1;   ",
                "new_text": "let x = 2;"
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let norm_msg = norm_err.to_string();
    assert!(
        norm_msg.contains("at lines 2, 5"),
        "expected normalized ambiguous line numbers: {norm_msg}"
    );
}

#[tokio::test]
async fn edit_file_not_found_returns_closest_region_with_line_numbers() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    fs::create_dir_all(&ws).unwrap();
    fs::write(
        ws.join("service.rs"),
        "fn init() {}\n\nfn process_order(id: u64) {\n    validate_order(id);\n    save_order(id);\n}\n\nfn shutdown() {}\n",
    )
    .unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        None,
        gate,
        None,
    )
    .unwrap();

    let err = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": "service.rs",
                "old_text": "fn process_order(id: u64) {\n    validate_order(id);\n    delete_order(id);\n}",
                "new_text": "fn process_order(id: u64) {}"
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("exact and whitespace-normalized search both found 0 matches"));
    assert!(msg.contains("Closest region (lines 3-6):"), "msg: {msg}");
    assert!(msg.contains("L3: fn process_order(id: u64) {"));
    assert!(msg.contains("L5:     save_order(id);"));
}

#[tokio::test]
async fn security_git_config_still_forces_prompt_and_symlink_escape_rejected_before_read_or_hash() {
    let tmp = TempDir::new().unwrap();
    let ws = tmp.path().join("project");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(ws.join(".git")).unwrap();
    fs::create_dir_all(&outside).unwrap();
    fs::write(ws.join(".git").join("config"), "[core]\n\tbare = false\n").unwrap();
    fs::write(outside.join("secret.txt"), "top-secret\n").unwrap();

    let mut env = BTreeMap::new();
    env.insert("HOME".into(), tmp.path().join("home").display().to_string());
    // FullAuto mode: normal edits auto-approve, but .git/** MUST still force prompt!
    let gate = Arc::new(PermissionGate::new(Some(AcpMode::FullAuto), Some(&env)));
    let perm_req = Arc::new(RecordingPermissionRequester::new(
        RequestPermissionResult::selected("allow_once"),
    ));
    let wfs = ConfinedWorkspaceFS::new(
        "s1",
        ws.clone(),
        Some(&env),
        ClientFsCaps::default(),
        None,
        Some(Arc::clone(&perm_req) as Arc<dyn PermissionRequester>),
        gate,
        None,
    )
    .unwrap();

    let (git_read, _) = wfs
        .call_tool(
            "workspace.read_file",
            &json!({ "path": ".git/config" }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let git_hash = extract_file_hash(&git_read);

    // Fuzzy edit + expected_hash on .git/config MUST still force permission prompt
    let (git_edit_msg, _) = wfs
        .call_tool(
            "workspace.edit_file",
            &json!({
                "path": ".git/config",
                "old_text": "  bare = false  ",
                "new_text": "\tbare = true",
                "expected_hash": git_hash
            }),
            None,
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(git_edit_msg.contains("(matched via whitespace-normalized fallback)"));
    assert_eq!(
        perm_req.requests.lock().await.len(),
        1,
        ".git/config edit must still force permission prompt in FullAuto mode"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(outside.join("secret.txt"), ws.join("escape.txt")).unwrap();

        let read_err = wfs
            .call_tool(
                "workspace.read_file",
                &json!({ "path": "escape.txt" }),
                None,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(read_err
            .to_string()
            .contains("Path escapes session workspace root"));

        let edit_err = wfs
            .call_tool(
                "workspace.edit_file",
                &json!({
                    "path": "escape.txt",
                    "old_text": "top-secret",
                    "new_text": "pwned",
                    "expected_hash": "deadbeef1234"
                }),
                None,
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(edit_err
            .to_string()
            .contains("Path escapes session workspace root"));
        assert_eq!(
            perm_req.requests.lock().await.len(),
            1,
            "symlink escape must fail before any read, hash, or permission prompt"
        );
    }
}
